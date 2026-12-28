use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::Ordering;

use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};

use crate::api::handlers::AppState;
use crate::db::sqlite::{CandidateAccountRow, unix_now};
use crate::engine::quotas::{monthly_window_key, rolling_24h_cutoff_key};

const PROM_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

fn esc_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

fn ratio_opt(used: i64, limit: Option<i64>) -> Option<f64> {
    match limit {
        Some(lim) if lim > 0 => Some((used.max(0) as f64) / (lim as f64)),
        _ => None,
    }
}

fn storage_used_ratio(c: &CandidateAccountRow) -> f64 {
    if c.quota_total_bytes <= 0 {
        return 0.0;
    }
    let managed_free = c
        .quota_total_bytes
        .saturating_sub(c.managed_used_bytes)
        .saturating_sub(c.quota_reserved_bytes);
    let effective_free = match c.remote_free_bytes {
        Some(rf) => managed_free.min(rf),
        None => managed_free,
    };
    let ratio = 1.0 - (effective_free as f64) / (c.quota_total_bytes as f64);
    ratio.max(0.0)
}

fn monthly_max_ratio(c: &CandidateAccountRow) -> f64 {
    [
        ratio_opt(c.monthly_bytes_uploaded, c.monthly_ingress_bytes),
        ratio_opt(c.monthly_bytes_downloaded, c.monthly_egress_bytes),
        ratio_opt(c.monthly_ops_class_a, c.monthly_class_a_ops),
        ratio_opt(c.monthly_ops_class_b, c.monthly_class_b_ops),
    ]
    .into_iter()
    .flatten()
    .fold(0.0f64, f64::max)
}

/// Renders all 10 Prometheus metrics specified in Section 11 of the architecture plan.
pub async fn metrics_handler(State(st): State<AppState>) -> Response {
    let body = render_metrics(&st).await;
    let mut resp = (StatusCode::OK, body).into_response();
    resp.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(PROM_CONTENT_TYPE));
    resp
}

pub async fn render_metrics(st: &AppState) -> String {
    let pool = st.db.read_pool();
    let mut out = String::with_capacity(4096);

    // 1. backup_proxy_objects_total{repo, state}
    let _ = writeln!(out, "# HELP backup_proxy_objects_total Number of Restic objects by repository and state.");
    let _ = writeln!(out, "# TYPE backup_proxy_objects_total gauge");
    let obj_rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT repo_id, state, COUNT(*) FROM objects GROUP BY repo_id, state ORDER BY repo_id, state",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    for (repo, state, count) in obj_rows {
        let _ = writeln!(
            out,
            "backup_proxy_objects_total{{repo=\"{}\",state=\"{}\"}} {}",
            esc_label(&repo),
            esc_label(&state),
            count
        );
    }

    // 2. backup_proxy_fallback_rs_objects_total{repo}
    let _ = writeln!(out, "# HELP backup_proxy_fallback_rs_objects_total Objects placed using fallback_rs (100% Tier B).");
    let _ = writeln!(out, "# TYPE backup_proxy_fallback_rs_objects_total counter");
    let mut fallback_map: BTreeMap<String, u64> = BTreeMap::new();
    let repo_ids: Vec<String> = sqlx::query_scalar("SELECT id FROM repositories ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap_or_default();
    for r in repo_ids {
        fallback_map.entry(r).or_insert(0);
    }
    let fb_db_rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT repo_id, COUNT(*) FROM objects WHERE used_fallback_rs = 1 GROUP BY repo_id ORDER BY repo_id",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    for (repo, cnt) in fb_db_rows {
        let e = fallback_map.entry(repo).or_insert(0);
        *e = (*e).max(cnt.max(0) as u64);
    }
    for entry in st.metrics.fallback_rs_objects.iter() {
        let val = entry.value().load(Ordering::Acquire);
        let e = fallback_map.entry(entry.key().clone()).or_insert(0);
        *e = (*e).max(val);
    }
    for (repo, cnt) in fallback_map {
        let _ = writeln!(
            out,
            "backup_proxy_fallback_rs_objects_total{{repo=\"{}\"}} {}",
            esc_label(&repo),
            cnt
        );
    }

    // 3. backup_proxy_jobs_total{job_type, status}
    let _ = writeln!(out, "# HELP backup_proxy_jobs_total Number of background jobs by type and status.");
    let _ = writeln!(out, "# TYPE backup_proxy_jobs_total gauge");
    let job_rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT job_type, status, COUNT(*) FROM background_jobs GROUP BY job_type, status ORDER BY job_type, status",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    for (jt, status, count) in job_rows {
        let _ = writeln!(
            out,
            "backup_proxy_jobs_total{{job_type=\"{}\",status=\"{}\"}} {}",
            esc_label(&jt),
            esc_label(&status),
            count
        );
    }

    // 4. backup_proxy_heal_throttled_by_quota
    let _ = writeln!(out, "# HELP backup_proxy_heal_throttled_by_quota Priority-2 HEAL_OBJECT jobs deferred due to quota cap.");
    let _ = writeln!(out, "# TYPE backup_proxy_heal_throttled_by_quota gauge");
    let _ = writeln!(
        out,
        "backup_proxy_heal_throttled_by_quota {}",
        st.metrics.heal_throttled_by_quota.load(Ordering::Acquire)
    );

    // 5. backup_proxy_accounts_total{status}
    let _ = writeln!(out, "# HELP backup_proxy_accounts_total Number of storage accounts by status.");
    let _ = writeln!(out, "# TYPE backup_proxy_accounts_total gauge");
    let acct_status_rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT status, COUNT(*) FROM accounts GROUP BY status ORDER BY status",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    for (status, count) in acct_status_rows {
        let _ = writeln!(
            out,
            "backup_proxy_accounts_total{{status=\"{}\"}} {}",
            esc_label(&status),
            count
        );
    }

    // 6. backup_proxy_db_backup_last_success_timestamp_seconds
    let _ = writeln!(out, "# HELP backup_proxy_db_backup_last_success_timestamp_seconds Unix timestamp of last successful catalog.db backup.");
    let _ = writeln!(out, "# TYPE backup_proxy_db_backup_last_success_timestamp_seconds gauge");
    let _ = writeln!(
        out,
        "backup_proxy_db_backup_last_success_timestamp_seconds {}",
        st.metrics.db_backup_last_success_ts.load(Ordering::Acquire)
    );

    // 7. backup_proxy_vault_sync_errors_total
    let _ = writeln!(out, "# HELP backup_proxy_vault_sync_errors_total Total HashiCorp Vault authentication or CAS sync errors.");
    let _ = writeln!(out, "# TYPE backup_proxy_vault_sync_errors_total counter");
    let _ = writeln!(
        out,
        "backup_proxy_vault_sync_errors_total {}",
        st.metrics.vault_sync_errors_total.load(Ordering::Acquire)
    );

    // 8. backup_proxy_scrub_gc_dry_run
    let _ = writeln!(out, "# HELP backup_proxy_scrub_gc_dry_run Whether scrub orphan GC dry-run mode is active (1 or 0).");
    let _ = writeln!(out, "# TYPE backup_proxy_scrub_gc_dry_run gauge");
    let dry_run = u8::from(st.metrics.scrub_gc_dry_run.load(Ordering::Acquire));
    let _ = writeln!(out, "backup_proxy_scrub_gc_dry_run {dry_run}");

    // 9. backup_proxy_sidecar_unavailable
    let _ = writeln!(out, "# HELP backup_proxy_sidecar_unavailable Whether the rclone-rcd sidecar is currently unavailable (1 or 0).");
    let _ = writeln!(out, "# TYPE backup_proxy_sidecar_unavailable gauge");
    let sidecar_down = u8::from(st.metrics.sidecar_unavailable.load(Ordering::Acquire));
    let _ = writeln!(out, "backup_proxy_sidecar_unavailable {sidecar_down}");

    // 10. backup_proxy_account_quota_ratio{account, window}
    let _ = writeln!(out, "# HELP backup_proxy_account_quota_ratio Quota consumption ratio per active account and window.");
    let _ = writeln!(out, "# TYPE backup_proxy_account_quota_ratio gauge");
    let now = unix_now();
    let mut active_accts: Vec<CandidateAccountRow> = sqlx::query_as(
        "SELECT a.id, a.provider_id, p.tier, a.rclone_remote, a.rclone_base_path, \
         a.quota_total_bytes, a.managed_used_bytes, a.remote_free_bytes, a.quota_reserved_bytes, \
         a.max_file_size_bytes, p.tier_a_meta_reserve, \
         a.monthly_egress_bytes, a.monthly_ingress_bytes, a.rolling_24h_egress_bytes, \
         a.monthly_class_a_ops, a.monthly_class_b_ops, a.quota_reset_day, a.consecutive_errors \
         FROM accounts a JOIN providers p ON p.id = a.provider_id \
         WHERE a.status NOT IN ('DEAD', 'RETIRED') ORDER BY a.id ASC",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default();

    if !active_accts.is_empty() {
        let monthly_rows: Vec<(String, String, i64, i64, i64, i64)> = sqlx::query_as(
            "SELECT account_id, window_key, bytes_uploaded, bytes_downloaded, ops_class_a, ops_class_b \
             FROM account_usage_windows WHERE window_type = 'MONTHLY'",
        )
        .fetch_all(pool)
        .await
        .unwrap_or_default();
        let mut monthly_map: BTreeMap<(String, String), (i64, i64, i64, i64)> = BTreeMap::new();
        for (aid, wkey, up, down, oa, ob) in monthly_rows {
            monthly_map.insert((aid, wkey), (up, down, oa, ob));
        }

        let cutoff_24h = rolling_24h_cutoff_key(now);
        let rolling_rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT account_id, COALESCE(SUM(bytes_downloaded), 0) \
             FROM account_usage_windows WHERE window_type = 'HOURLY' AND window_key >= ? \
             GROUP BY account_id",
        )
        .bind(&cutoff_24h)
        .fetch_all(pool)
        .await
        .unwrap_or_default();
        let rolling_map: BTreeMap<String, i64> = rolling_rows.into_iter().collect();

        for acct in &mut active_accts {
            let mkey = monthly_window_key(now, acct.quota_reset_day);
            if let Some(&(up, down, oa, ob)) = monthly_map.get(&(acct.id.clone(), mkey)) {
                acct.monthly_bytes_uploaded = up;
                acct.monthly_bytes_downloaded = down;
                acct.monthly_ops_class_a = oa;
                acct.monthly_ops_class_b = ob;
            }
            if let Some(&r24) = rolling_map.get(&acct.id) {
                acct.rolling_24h_bytes_downloaded = r24;
            }

            let label_acct = esc_label(&acct.id);
            let _ = writeln!(
                out,
                "backup_proxy_account_quota_ratio{{account=\"{label_acct}\",window=\"storage\"}} {:.6}",
                storage_used_ratio(acct)
            );
            let _ = writeln!(
                out,
                "backup_proxy_account_quota_ratio{{account=\"{label_acct}\",window=\"monthly\"}} {:.6}",
                monthly_max_ratio(acct)
            );
            if let Some(r24) = ratio_opt(acct.rolling_24h_bytes_downloaded, acct.rolling_24h_egress_bytes) {
                let _ = writeln!(
                    out,
                    "backup_proxy_account_quota_ratio{{account=\"{label_acct}\",window=\"rolling_24h\"}} {r24:.6}"
                );
            }
        }
    }

    out
}

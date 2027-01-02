use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use serde::Serialize;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::db::sqlite::unix_now;
use crate::engine::quotas::{UsageDelta, monthly_window_key, read_quota_ratio, record_usage};
use crate::maintenance::{
    DeleteRemoteShardPayload, MaintenanceContext, MaintenanceError, enqueue_delete_shard_in_tx,
    mark_account_suspended, recompute_object_state_in_tx,
};
use crate::storage::{AccountRef, StorageError};

#[derive(Debug, Clone, Default, Serialize)]
pub struct LightScrubReport {
    pub accounts_scanned: usize,
    pub prefixes_scanned: usize,
    pub verified_shards: u64,
    pub missing_shards: u64,
    pub orphan_jobs_enqueued: u64,
    pub dry_run_orphans: u64,
    pub suspended_accounts: usize,
    pub aborted_sidecar: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct DeepScrubReport {
    pub verified_shards: u64,
    pub bytes_verified: u64,
    pub corrupt_shards: u64,
    pub missing_shards: u64,
    pub suspended_accounts: usize,
    pub aborted_sidecar: bool,
}

#[derive(Debug, sqlx::FromRow)]
struct ExpectedShardRow {
    id: i64,
    object_id: i64,
    remote_path: String,
    size_bytes: i64,
}

#[derive(Debug, sqlx::FromRow)]
struct DeepShardRow {
    shard_id: i64,
    object_id: i64,
    account_id: String,
    provider_id: String,
    rclone_remote: String,
    rclone_base_path: String,
    remote_path: String,
    sha256: String,
    size_bytes: i64,
    quota_reset_day: i64,
}

struct TempFileGuard(PathBuf);
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

async fn increment_account_error(ctx: &MaintenanceContext, account_id: &str) -> i64 {
    if let Ok(mut tx) = ctx.db.begin_write().await {
        let _ = sqlx::query("UPDATE accounts SET consecutive_errors = consecutive_errors + 1 WHERE id = ?")
            .bind(account_id)
            .execute(&mut *tx)
            .await;
        let count: i64 = sqlx::query_scalar("SELECT consecutive_errors FROM accounts WHERE id = ?")
            .bind(account_id)
            .fetch_optional(&mut *tx)
            .await
            .ok()
            .flatten()
            .unwrap_or(0);
        let _ = tx.commit().await;
        return count;
    }
    0
}

pub async fn run_light_scrub(ctx: &MaintenanceContext) -> Result<LightScrubReport, MaintenanceError> {
    let cfg = ctx.current_config();
    let now = unix_now();
    let dry_run = ctx.metrics.scrub_gc_dry_run.load(Ordering::Acquire);
    let mut report = LightScrubReport::default();

    let repo_ids: Vec<String> = sqlx::query_scalar("SELECT id FROM repositories ORDER BY id ASC")
        .fetch_all(ctx.db.read_pool())
        .await?;
    let accounts = ctx.db.list_all_accounts().await?;

    for acct in accounts {
        if !matches!(acct.status.as_str(), "ACTIVE" | "DRAINING") {
            continue;
        }
        report.accounts_scanned += 1;
        let acct_ref: AccountRef = (&acct).into();
        let mut suspend_reason: Option<String> = None;

        // Preload all tracked shards on this account for fast orphan detection.
        let tracked_paths: HashSet<String> = sqlx::query_scalar::<_, String>(
            "SELECT remote_path FROM object_shards \
             WHERE account_id = ? AND state IN ('PENDING', 'PRESENT', 'MIGRATING', 'ORPHANED')",
        )
        .bind(&acct.id)
        .fetch_all(ctx.db.read_pool())
        .await?
        .into_iter()
        .collect();

        'repos: for repo_id in &repo_ids {
            // 1) Scan all 256 hex shard prefixes {00..ff}.
            for b in 0u8..=255u8 {
                let prefix = format!("{b:02x}");
                let dir = format!("{repo_id}/shards/{prefix}");
                let like_pat = format!("{repo_id}/shards/{prefix}/%");
                report.prefixes_scanned += 1;

                let expected: Vec<ExpectedShardRow> = sqlx::query_as(
                    "SELECT s.id, s.object_id, s.remote_path, s.size_bytes \
                     FROM object_shards s \
                     JOIN objects o ON o.id = s.object_id \
                     WHERE s.account_id = ? AND s.state = 'PRESENT' \
                     AND o.state IN ('COMMITTED', 'DEGRADED') \
                     AND s.remote_path LIKE ?",
                )
                .bind(&acct.id)
                .bind(&like_pat)
                .fetch_all(ctx.db.read_pool())
                .await?;

                match ctx.storage.list_dir(&acct_ref, &dir).await {
                    Err(StorageError::SidecarUnavailable(_)) => {
                        report.aborted_sidecar = true;
                        return Ok(report);
                    }
                    Err(StorageError::AuthFailed(e)) => {
                        let errs = increment_account_error(ctx, &acct.id).await;
                        if errs >= cfg.maintenance.suspend_error_threshold {
                            suspend_reason = Some(format!("light scrub auth failure: {e}"));
                        }
                        break 'repos;
                    }
                    Err(StorageError::NotFound(_)) => {
                        // Missing-directory guard (Section 8):
                        // Only treat as empty if SQLite expects 0 shards in this prefix.
                        if expected.is_empty() {
                            continue;
                        }
                        match ctx.storage.list_dir(&acct_ref, "").await {
                            Err(StorageError::SidecarUnavailable(_)) => {
                                report.aborted_sidecar = true;
                                return Ok(report);
                            }
                            _ => {
                                let _ = increment_account_error(ctx, &acct.id).await;
                                suspend_reason = Some(format!(
                                    "directory '{dir}' missing while {} PRESENT shards expected",
                                    expected.len()
                                ));
                                break 'repos;
                            }
                        }
                    }
                    Err(e) => {
                        let errs = increment_account_error(ctx, &acct.id).await;
                        if errs >= cfg.maintenance.suspend_error_threshold {
                            suspend_reason = Some(format!("light scrub error on {dir}: {e}"));
                        }
                        break 'repos;
                    }
                    Ok(entries) => {
                        let remote_by_path: HashMap<String, u64> = entries
                            .iter()
                            .map(|e| (format!("{dir}/{}", e.name), e.size))
                            .collect();

                        let mut tx = ctx.db.begin_write().await?;
                        let mut impacted_objs = HashSet::new();
                        for sh in &expected {
                            match remote_by_path.get(&sh.remote_path) {
                                Some(&sz) if sz as i64 == sh.size_bytes => {
                                    sqlx::query("UPDATE object_shards SET last_verified_at = ? WHERE id = ?")
                                        .bind(now)
                                        .bind(sh.id)
                                        .execute(&mut *tx)
                                        .await?;
                                    report.verified_shards += 1;
                                }
                                _ => {
                                    sqlx::query("UPDATE object_shards SET state = 'MISSING' WHERE id = ? AND state = 'PRESENT'")
                                        .bind(sh.id)
                                        .execute(&mut *tx)
                                        .await?;
                                    sqlx::query(
                                        "UPDATE accounts SET managed_used_bytes = MAX(0, managed_used_bytes - ?) WHERE id = ?",
                                    )
                                    .bind(sh.size_bytes)
                                    .bind(&acct.id)
                                    .execute(&mut *tx)
                                    .await?;
                                    impacted_objs.insert(sh.object_id);
                                    report.missing_shards += 1;
                                }
                            }
                        }
                        for oid in impacted_objs {
                            let _ = recompute_object_state_in_tx(&mut tx, oid, now, true).await?;
                        }

                        // Detect orphan remote files not tracked in SQLite.
                        for rpath in remote_by_path.keys() {
                            if !tracked_paths.contains(rpath) {
                                if dry_run {
                                    report.dry_run_orphans += 1;
                                    tracing::info!(account_id = %acct.id, remote_path = %rpath, "light scrub dry-run orphan detected");
                                } else {
                                    let payload = DeleteRemoteShardPayload {
                                        shard_id: None,
                                        object_id: None,
                                        account_id: acct.id.clone(),
                                        provider_id: acct.provider_id.clone(),
                                        rclone_remote: acct.rclone_remote.clone(),
                                        rclone_base_path: acct.rclone_base_path.clone(),
                                        remote_path: rpath.clone(),
                                        size_bytes: remote_by_path[rpath] as i64,
                                        quota_reset_day: acct.quota_reset_day,
                                        source: Some("scrub_orphan".to_owned()),
                                    };
                                    if enqueue_delete_shard_in_tx(&mut tx, &payload, now, now).await? {
                                        report.orphan_jobs_enqueued += 1;
                                    }
                                }
                            }
                        }
                        tx.commit().await?;
                    }
                }
            }

            // 2) Verify meta/{file_type} directories for accounts holding REPLICA metadata shards.
            for ft in ["config", "keys", "snapshots", "index"] {
                let dir = format!("{repo_id}/meta/{ft}");
                let like_pat = format!("{dir}/%");
                let expected: Vec<ExpectedShardRow> = sqlx::query_as(
                    "SELECT s.id, s.object_id, s.remote_path, s.size_bytes \
                     FROM object_shards s \
                     JOIN objects o ON o.id = s.object_id \
                     WHERE s.account_id = ? AND s.state = 'PRESENT' \
                     AND o.state IN ('COMMITTED', 'DEGRADED') \
                     AND s.remote_path LIKE ?",
                )
                .bind(&acct.id)
                .bind(&like_pat)
                .fetch_all(ctx.db.read_pool())
                .await?;
                if expected.is_empty() {
                    continue;
                }
                match ctx.storage.list_dir(&acct_ref, &dir).await {
                    Err(StorageError::SidecarUnavailable(_)) => {
                        report.aborted_sidecar = true;
                        return Ok(report);
                    }
                    Err(StorageError::AuthFailed(e)) => {
                        let errs = increment_account_error(ctx, &acct.id).await;
                        if errs >= cfg.maintenance.suspend_error_threshold {
                            suspend_reason = Some(format!("light scrub meta auth failure: {e}"));
                        }
                        break 'repos;
                    }
                    Err(StorageError::NotFound(_)) => {
                        let _ = increment_account_error(ctx, &acct.id).await;
                        suspend_reason = Some(format!(
                            "meta directory '{dir}' missing while {} PRESENT replicas expected",
                            expected.len()
                        ));
                        break 'repos;
                    }
                    Err(e) => {
                        tracing::warn!(account_id = %acct.id, dir = %dir, error = %e, "light scrub meta list failed");
                    }
                    Ok(entries) => {
                        let remote_by_path: HashMap<String, u64> = entries
                            .iter()
                            .map(|e| (format!("{dir}/{}", e.name), e.size))
                            .collect();
                        let mut tx = ctx.db.begin_write().await?;
                        let mut impacted_objs = HashSet::new();
                        for sh in &expected {
                            match remote_by_path.get(&sh.remote_path) {
                                Some(&sz) if sz as i64 == sh.size_bytes => {
                                    sqlx::query("UPDATE object_shards SET last_verified_at = ? WHERE id = ?")
                                        .bind(now)
                                        .bind(sh.id)
                                        .execute(&mut *tx)
                                        .await?;
                                    report.verified_shards += 1;
                                }
                                _ => {
                                    sqlx::query("UPDATE object_shards SET state = 'MISSING' WHERE id = ? AND state = 'PRESENT'")
                                        .bind(sh.id)
                                        .execute(&mut *tx)
                                        .await?;
                                    impacted_objs.insert(sh.object_id);
                                    report.missing_shards += 1;
                                }
                            }
                        }
                        for oid in impacted_objs {
                            let _ = recompute_object_state_in_tx(&mut tx, oid, now, true).await?;
                        }
                        tx.commit().await?;
                    }
                }
            }
        }

        if let Some(reason) = suspend_reason {
            let srep = mark_account_suspended(&ctx.db, &acct.id, &reason).await?;
            if srep.transitioned {
                report.suspended_accounts += 1;
            }
        }
    }

    Ok(report)
}

pub async fn run_deep_scrub(
    ctx: &MaintenanceContext,
    budget_override: Option<u64>,
) -> Result<DeepScrubReport, MaintenanceError> {
    let cfg = ctx.current_config();
    let now = unix_now();
    let mut report = DeepScrubReport::default();

    let monthly_budget = budget_override.unwrap_or_else(|| {
        (cfg.maintenance.deep_scrub_monthly_budget_gib.max(0.0) * 1024.0 * 1024.0 * 1024.0) as u64
    });
    let month_key = monthly_window_key(now, 1);
    let already_used = ctx.metrics.current_deep_scrub_bytes(&month_key);
    if already_used >= monthly_budget {
        return Ok(report);
    }
    let mut remaining_budget = monthly_budget - already_used;

    let candidates: Vec<DeepShardRow> = sqlx::query_as(
        "SELECT s.id AS shard_id, s.object_id, a.id AS account_id, a.provider_id, \
         a.rclone_remote, a.rclone_base_path, s.remote_path, s.sha256, s.size_bytes, a.quota_reset_day \
         FROM object_shards s \
         JOIN accounts a ON a.id = s.account_id \
         JOIN objects o ON o.id = s.object_id \
         WHERE s.state = 'PRESENT' AND a.status = 'ACTIVE' AND o.state IN ('COMMITTED', 'DEGRADED') \
         ORDER BY COALESCE(s.last_hash_verified_at, 0) ASC, s.id ASC",
    )
    .fetch_all(ctx.db.read_pool())
    .await?;

    let acct_ids: Vec<String> = candidates.iter().map(|c| c.account_id.clone()).collect();
    let usage_map = ctx.db.list_accounts_usage_map(&acct_ids).await?;
    let bg_cap = cfg.quotas.background_job_budget_cap;

    std::fs::create_dir_all(&cfg.cache.staging_dir)
        .map_err(|e| MaintenanceError::Other(e.into()))?;

    let mut suspended_set: HashSet<String> = HashSet::new();

    for sh in candidates {
        if suspended_set.contains(&sh.account_id) {
            continue;
        }
        let sz_u64 = sh.size_bytes.max(0) as u64;
        if sz_u64 > remaining_budget {
            continue;
        }
        if let Some(u) = usage_map.get(&sh.account_id)
            && read_quota_ratio(u, sh.size_bytes) >= bg_cap
        {
            continue;
        }

        let tmp_path = cfg.cache.staging_dir.join(format!("deepscrub-{}-{}.part", sh.shard_id, Uuid::new_v4()));
        let _guard = TempFileGuard(tmp_path.clone());
        let acct_ref = AccountRef {
            id: sh.account_id.clone(),
            provider_id: sh.provider_id.clone(),
            rclone_remote: sh.rclone_remote.clone(),
            rclone_base_path: sh.rclone_base_path.clone(),
        };

        // Bypass LRU: download directly from remote storage to verify true on-cloud bytes.
        match ctx.storage.get_file(&acct_ref, &sh.remote_path, &tmp_path).await {
            Err(StorageError::SidecarUnavailable(_)) => {
                report.aborted_sidecar = true;
                break;
            }
            Err(StorageError::AuthFailed(e)) => {
                let errs = increment_account_error(ctx, &sh.account_id).await;
                if errs >= cfg.maintenance.suspend_error_threshold {
                    let srep = mark_account_suspended(&ctx.db, &sh.account_id, &format!("deep scrub auth failed: {e}")).await?;
                    if srep.transitioned {
                        report.suspended_accounts += 1;
                    }
                    suspended_set.insert(sh.account_id.clone());
                }
            }
            Err(StorageError::NotFound(_)) => {
                let mut tx = ctx.db.begin_write().await?;
                sqlx::query("UPDATE object_shards SET state = 'MISSING' WHERE id = ? AND state = 'PRESENT'")
                    .bind(sh.shard_id)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("UPDATE accounts SET managed_used_bytes = MAX(0, managed_used_bytes - ?) WHERE id = ?")
                    .bind(sh.size_bytes)
                    .bind(&sh.account_id)
                    .execute(&mut *tx)
                    .await?;
                let _ = recompute_object_state_in_tx(&mut tx, sh.object_id, now, true).await?;
                tx.commit().await?;
                report.missing_shards += 1;
            }
            Err(e) => {
                tracing::warn!(shard_id = sh.shard_id, error = %e, "deep scrub fetch failed");
            }
            Ok(()) => {
                let bytes = match tokio::fs::read(&tmp_path).await {
                    Ok(b) => b,
                    Err(e) => {
                        tracing::warn!(shard_id = sh.shard_id, error = %e, "deep scrub read tmp failed");
                        continue;
                    }
                };
                let dl_bytes = bytes.len() as u64;
                remaining_budget = remaining_budget.saturating_sub(dl_bytes);
                report.bytes_verified = report.bytes_verified.saturating_add(dl_bytes);
                ctx.metrics.add_deep_scrub_bytes(&month_key, dl_bytes);
                let _ = record_usage(
                    &ctx.db,
                    &sh.account_id,
                    sh.quota_reset_day,
                    now,
                    UsageDelta {
                        bytes_uploaded: 0,
                        bytes_downloaded: dl_bytes as i64,
                        ops_class_a: 0,
                        ops_class_b: 1,
                    },
                )
                .await;

                let actual_sha = hex::encode(Sha256::digest(&bytes));
                if dl_bytes as i64 != sh.size_bytes || actual_sha != sh.sha256 {
                    tracing::error!(
                        shard_id = sh.shard_id,
                        object_id = sh.object_id,
                        account_id = %sh.account_id,
                        expected_sha = %sh.sha256,
                        actual_sha = %actual_sha,
                        "BITROT detected by deep scrub; marking CORRUPT and scheduling heal"
                    );
                    ctx.cache.remove(&sh.sha256).await;
                    let mut tx = ctx.db.begin_write().await?;
                    sqlx::query("UPDATE object_shards SET state = 'CORRUPT' WHERE id = ? AND state = 'PRESENT'")
                        .bind(sh.shard_id)
                        .execute(&mut *tx)
                        .await?;
                    sqlx::query("UPDATE accounts SET managed_used_bytes = MAX(0, managed_used_bytes - ?) WHERE id = ?")
                        .bind(sh.size_bytes)
                        .bind(&sh.account_id)
                        .execute(&mut *tx)
                        .await?;
                    let payload = DeleteRemoteShardPayload {
                        shard_id: Some(sh.shard_id),
                        object_id: None,
                        account_id: sh.account_id.clone(),
                        provider_id: sh.provider_id.clone(),
                        rclone_remote: sh.rclone_remote.clone(),
                        rclone_base_path: sh.rclone_base_path.clone(),
                        remote_path: sh.remote_path.clone(),
                        size_bytes: sh.size_bytes,
                        quota_reset_day: sh.quota_reset_day,
                        source: Some("deep_scrub_bitrot".to_owned()),
                    };
                    enqueue_delete_shard_in_tx(&mut tx, &payload, now, now).await?;
                    let _ = recompute_object_state_in_tx(&mut tx, sh.object_id, now, true).await?;
                    tx.commit().await?;
                    ctx.metrics.mark_db_dirty();
                    report.corrupt_shards += 1;
                } else {
                    let mut tx = ctx.db.begin_write().await?;
                    sqlx::query(
                        "UPDATE object_shards SET last_verified_at = ?, last_hash_verified_at = ? WHERE id = ?",
                    )
                    .bind(now)
                    .bind(now)
                    .bind(sh.shard_id)
                    .execute(&mut *tx)
                    .await?;
                    tx.commit().await?;
                    report.verified_shards += 1;
                }
            }
        }
    }

    Ok(report)
}

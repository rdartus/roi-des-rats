use sqlx::{Sqlite, Transaction};

use crate::config::AppConfig;
use crate::db::sqlite::{CandidateAccountRow, Database, unix_now};
use crate::storage::{AccountRef, StorageBackend};

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QuotaPolicy {
    pub soft_limit_ratio: f64,
    pub hard_limit_ratio: f64,
    pub emergency_restore_mode: bool,
}

impl Default for QuotaPolicy {
    fn default() -> Self {
        Self {
            soft_limit_ratio: 0.85,
            hard_limit_ratio: 0.95,
            emergency_restore_mode: false,
        }
    }
}

impl QuotaPolicy {
    pub fn from_config(config: &AppConfig) -> Self {
        Self {
            soft_limit_ratio: config.quotas.soft_limit_ratio,
            hard_limit_ratio: config.quotas.hard_limit_ratio,
            emergency_restore_mode: config.server.emergency_restore_mode,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UsageDelta {
    pub bytes_uploaded: i64,
    pub bytes_downloaded: i64,
    pub ops_class_a: i64,
    pub ops_class_b: i64,
}

/// Converts a Unix timestamp (seconds since 1970-01-01T00:00:00Z) to UTC `(year, month, day, hour)`
/// using Howard Hinnant's civil-from-days algorithm.
pub fn unix_to_utc_ymdh(unix_secs: i64) -> (i32, u8, u8, u8) {
    let days = unix_secs.div_euclid(86_400);
    let secs_of_day = unix_secs.rem_euclid(86_400);
    let hour = (secs_of_day / 3_600) as u8;

    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = if m <= 2 { y + 1 } else { y };
    (year as i32, m as u8, d as u8, hour)
}

pub fn monthly_window_key(unix_secs: i64, quota_reset_day: i64) -> String {
    let (year, month, day, _) = unix_to_utc_ymdh(unix_secs);
    let reset_day = quota_reset_day.clamp(1, 28) as u8;
    let (wy, wm) = if day >= reset_day {
        (year, month)
    } else if month == 1 {
        (year - 1, 12)
    } else {
        (year, month - 1)
    };
    format!("{wy:04}-{wm:02}-{reset_day:02}")
}

pub fn daily_window_key(unix_secs: i64) -> String {
    let (year, month, day, _) = unix_to_utc_ymdh(unix_secs);
    format!("{year:04}-{month:02}-{day:02}")
}

pub fn hourly_window_key(unix_secs: i64) -> String {
    let (year, month, day, hour) = unix_to_utc_ymdh(unix_secs);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}")
}

pub fn rolling_24h_cutoff_key(unix_secs: i64) -> String {
    hourly_window_key(unix_secs.saturating_sub(23 * 3_600))
}

fn ratio_if_limited(used: i64, add: i64, limit: Option<i64>) -> f64 {
    match limit {
        Some(lim) if lim > 0 => (used.saturating_add(add.max(0)).max(0) as f64) / (lim as f64),
        _ => 0.0,
    }
}

pub fn write_quota_ratio(c: &CandidateAccountRow, additional_bytes: i64) -> f64 {
    let ingress = ratio_if_limited(c.monthly_bytes_uploaded, additional_bytes, c.monthly_ingress_bytes);
    let class_a = ratio_if_limited(c.monthly_ops_class_a, 1, c.monthly_class_a_ops);
    ingress.max(class_a)
}

pub fn read_quota_ratio(c: &CandidateAccountRow, additional_bytes: i64) -> f64 {
    let monthly_egress = ratio_if_limited(c.monthly_bytes_downloaded, additional_bytes, c.monthly_egress_bytes);
    let rolling_egress = ratio_if_limited(c.rolling_24h_bytes_downloaded, additional_bytes, c.rolling_24h_egress_bytes);
    let class_b = ratio_if_limited(c.monthly_ops_class_b, 1, c.monthly_class_b_ops);
    monthly_egress.max(rolling_egress).max(class_b)
}

pub fn max_quota_ratio(c: &CandidateAccountRow, additional_write_bytes: i64, additional_read_bytes: i64) -> f64 {
    write_quota_ratio(c, additional_write_bytes).max(read_quota_ratio(c, additional_read_bytes))
}

pub fn is_write_hard_blocked(c: &CandidateAccountRow, additional_bytes: i64, policy: &QuotaPolicy) -> bool {
    write_quota_ratio(c, additional_bytes) >= policy.hard_limit_ratio
}

pub fn is_read_hard_blocked(c: &CandidateAccountRow, additional_bytes: i64, policy: &QuotaPolicy) -> bool {
    !policy.emergency_restore_mode && read_quota_ratio(c, additional_bytes) >= policy.hard_limit_ratio
}

pub async fn record_usage_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    account_id: &str,
    quota_reset_day: i64,
    now: i64,
    delta: UsageDelta,
) -> Result<(), sqlx::Error> {
    if delta.bytes_uploaded == 0
        && delta.bytes_downloaded == 0
        && delta.ops_class_a == 0
        && delta.ops_class_b == 0
    {
        return Ok(());
    }
    let windows = [
        ("MONTHLY", monthly_window_key(now, quota_reset_day)),
        ("DAILY", daily_window_key(now)),
        ("HOURLY", hourly_window_key(now)),
    ];
    for (wtype, wkey) in windows {
        sqlx::query(
            "INSERT INTO account_usage_windows (account_id, window_type, window_key, bytes_uploaded, bytes_downloaded, ops_class_a, ops_class_b, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT(account_id, window_type, window_key) DO UPDATE SET \
               bytes_uploaded = bytes_uploaded + excluded.bytes_uploaded, \
               bytes_downloaded = bytes_downloaded + excluded.bytes_downloaded, \
               ops_class_a = ops_class_a + excluded.ops_class_a, \
               ops_class_b = ops_class_b + excluded.ops_class_b, \
               updated_at = excluded.updated_at",
        )
        .bind(account_id)
        .bind(wtype)
        .bind(wkey)
        .bind(delta.bytes_uploaded.max(0))
        .bind(delta.bytes_downloaded.max(0))
        .bind(delta.ops_class_a.max(0))
        .bind(delta.ops_class_b.max(0))
        .bind(now)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

pub async fn record_usage(
    db: &Database,
    account_id: &str,
    quota_reset_day: i64,
    now: i64,
    delta: UsageDelta,
) -> Result<(), sqlx::Error> {
    let mut tx = db.begin_write().await?;
    record_usage_in_tx(&mut tx, account_id, quota_reset_day, now, delta).await?;
    tx.commit().await
}

/// Queries `storage.about()` for each active account and updates `accounts.remote_free_bytes`
/// and `accounts.last_about_sync_at` (best-effort; leaves `remote_free_bytes` NULL when unsupported).
pub async fn sync_accounts_about(db: &Database, storage: &dyn StorageBackend) -> usize {
    let accounts: Vec<(String, String, String, String)> = match sqlx::query_as(
        "SELECT id, provider_id, rclone_remote, rclone_base_path FROM accounts WHERE status IN ('ACTIVE', 'COOLDOWN')",
    )
    .fetch_all(db.read_pool())
    .await
    {
        Ok(rows) => rows,
        Err(e) => {
            tracing::warn!(error = %e, "failed to load accounts for about sync");
            return 0;
        }
    };

    let mut synced = 0usize;
    let now = unix_now();
    for (id, provider_id, rclone_remote, rclone_base_path) in accounts {
        let acct_ref = AccountRef { id: id.clone(), provider_id, rclone_remote, rclone_base_path };
        match storage.about(&acct_ref).await {
            Ok(Some(quota)) => {
                let free = quota.free_bytes.and_then(|v| i64::try_from(v).ok());
                if let Ok(mut tx) = db.begin_write().await {
                    let _ = sqlx::query(
                        "UPDATE accounts SET remote_free_bytes = ?, last_about_sync_at = ? WHERE id = ?",
                    )
                    .bind(free)
                    .bind(now)
                    .bind(&id)
                    .execute(&mut *tx)
                    .await;
                    let _ = tx.commit().await;
                    synced += 1;
                }
            }
            Ok(None) => {
                if let Ok(mut tx) = db.begin_write().await {
                    let _ = sqlx::query(
                        "UPDATE accounts SET remote_free_bytes = NULL, last_about_sync_at = ? WHERE id = ?",
                    )
                    .bind(now)
                    .bind(&id)
                    .execute(&mut *tx)
                    .await;
                    let _ = tx.commit().await;
                }
            }
            Err(e) => {
                tracing::debug!(account_id = %id, error = %e, "operations/about sync skipped");
            }
        }
    }
    synced
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate() -> CandidateAccountRow {
        CandidateAccountRow {
            id: "a1".to_owned(),
            provider_id: "p1".to_owned(),
            tier: "B".to_owned(),
            rclone_remote: "r1".to_owned(),
            rclone_base_path: String::new(),
            quota_total_bytes: 10_000,
            managed_used_bytes: 0,
            remote_free_bytes: None,
            quota_reserved_bytes: 0,
            max_file_size_bytes: None,
            tier_a_meta_reserve: 0.0,
            monthly_egress_bytes: Some(1_000),
            monthly_ingress_bytes: Some(1_000),
            rolling_24h_egress_bytes: Some(500),
            monthly_class_a_ops: Some(100),
            monthly_class_b_ops: Some(100),
            quota_reset_day: 15,
            consecutive_errors: 0,
            monthly_bytes_uploaded: 0,
            monthly_bytes_downloaded: 0,
            monthly_ops_class_a: 0,
            monthly_ops_class_b: 0,
            rolling_24h_bytes_downloaded: 0,
        }
    }

    #[test]
    fn utc_ymdh_and_window_keys_handle_boundaries_and_leap_years() {
        // 1970-01-01T00:00:00Z
        assert_eq!(unix_to_utc_ymdh(0), (1970, 1, 1, 0));
        // 2024-02-29T15:30:00Z (leap year)
        let feb29_2024 = 1_709_220_600;
        assert_eq!(unix_to_utc_ymdh(feb29_2024), (2024, 2, 29, 15));
        assert_eq!(daily_window_key(feb29_2024), "2024-02-29");
        assert_eq!(hourly_window_key(feb29_2024), "2024-02-29T15");
        assert_eq!(rolling_24h_cutoff_key(feb29_2024), "2024-02-28T16");

        // 2027-01-05T03:00:00Z with reset_day = 15 wraps to 2026-12-15
        let jan05_2027 = 1_799_118_000;
        assert_eq!(unix_to_utc_ymdh(jan05_2027), (2027, 1, 5, 3));
        assert_eq!(monthly_window_key(jan05_2027, 15), "2026-12-15");
        assert_eq!(monthly_window_key(jan05_2027, 5), "2027-01-05");
        assert_eq!(monthly_window_key(jan05_2027, 1), "2027-01-01");
    }

    #[test]
    fn quota_ratios_and_emergency_restore_behave_accurately() {
        let policy = QuotaPolicy::default();
        let mut c = candidate();
        c.monthly_bytes_uploaded = 800;
        assert!((write_quota_ratio(&c, 100) - 0.90).abs() < 1e-9);
        assert!(!is_write_hard_blocked(&c, 100, &policy));
        assert!(is_write_hard_blocked(&c, 150, &policy));

        // Rolling 24h egress triggers hard block on read unless emergency_restore_mode = true.
        c.rolling_24h_bytes_downloaded = 470;
        assert!(read_quota_ratio(&c, 10) >= 0.95);
        assert!(is_read_hard_blocked(&c, 10, &policy));

        let emergency = QuotaPolicy { emergency_restore_mode: true, ..policy };
        assert!(!is_read_hard_blocked(&c, 10, &emergency));

        // Class A ops limit also blocks writes at >= 95%.
        let mut c2 = candidate();
        c2.monthly_ops_class_a = 95;
        assert!(is_write_hard_blocked(&c2, 0, &policy));
    }
}

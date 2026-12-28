use std::path::PathBuf;

use serde::Serialize;
use uuid::Uuid;

use crate::db::sqlite::unix_now;
use crate::engine::quotas::{UsageDelta, record_usage};
use crate::maintenance::{MaintenanceContext, MaintenanceError};
use crate::storage::{AccountRef, StorageError};

#[derive(Debug, Clone, Default, Serialize)]
pub struct KeepAliveReport {
    pub checked_accounts: usize,
    pub touched_accounts: usize,
    pub skipped_accounts: usize,
    pub failed_accounts: usize,
    pub aborted_sidecar: bool,
}

pub async fn run_keepalive(ctx: &MaintenanceContext, force: bool) -> Result<KeepAliveReport, MaintenanceError> {
    let cfg = ctx.current_config();
    let interval_secs = (cfg.maintenance.keepalive_interval_days as i64).saturating_mul(86_400);
    let now = unix_now();
    let mut report = KeepAliveReport::default();

    let accounts = ctx.db.list_all_accounts().await?;
    std::fs::create_dir_all(&cfg.cache.staging_dir)
        .map_err(|e| MaintenanceError::Other(e.into()))?;

    for acct in accounts {
        if acct.status != "ACTIVE" {
            continue;
        }
        report.checked_accounts += 1;
        let due = force
            || acct.last_keepalive_at.is_none()
            || now.saturating_sub(acct.last_keepalive_at.unwrap_or(0)) >= interval_secs;
        if !due {
            report.skipped_accounts += 1;
            continue;
        }

        let marker = format!("{now}\n");
        let tmp_path: PathBuf = cfg
            .cache
            .staging_dir
            .join(format!("keepalive-{}-{}.tmp", acct.id, Uuid::new_v4()));
        if let Err(e) = tokio::fs::write(&tmp_path, marker.as_bytes()).await {
            tracing::warn!(account_id = %acct.id, error = %e, "keepalive temp write failed");
            report.failed_accounts += 1;
            continue;
        }

        let acct_ref: AccountRef = (&acct).into();
        let remote_path = format!("_system/keepalive/{}.txt", acct.id);
        let put_res = ctx.storage.put_file(&acct_ref, &tmp_path, &remote_path).await;
        let _ = tokio::fs::remove_file(&tmp_path).await;

        match put_res {
            Ok(()) => {
                let mut tx = ctx.db.begin_write().await?;
                sqlx::query("UPDATE accounts SET last_keepalive_at = ? WHERE id = ?")
                    .bind(now)
                    .bind(&acct.id)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                let _ = record_usage(
                    &ctx.db,
                    &acct.id,
                    acct.quota_reset_day,
                    now,
                    UsageDelta {
                        bytes_uploaded: marker.len() as i64,
                        bytes_downloaded: 0,
                        ops_class_a: 1,
                        ops_class_b: 0,
                    },
                )
                .await;
                report.touched_accounts += 1;
            }
            Err(StorageError::SidecarUnavailable(_)) => {
                report.aborted_sidecar = true;
                break;
            }
            Err(e) => {
                tracing::warn!(account_id = %acct.id, error = %e, "keepalive upload failed");
                report.failed_accounts += 1;
            }
        }
    }

    Ok(report)
}

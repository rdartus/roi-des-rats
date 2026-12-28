use std::collections::HashSet;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::db::sqlite::{CandidateAccountRow, unix_now};
use crate::engine::placement::{effective_free_bytes, pick_failover_account};
use crate::engine::quotas::{QuotaPolicy, UsageDelta, max_quota_ratio, record_usage, record_usage_in_tx};
use crate::maintenance::{
    DeleteRemoteShardPayload, MaintenanceContext, MaintenanceError, enqueue_delete_shard_in_tx,
    maybe_delete_retired_remote,
};
use crate::storage::{AccountRef, StorageError};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum DrainOutcome {
    Retired { migrated_shards: u64, intra_provider_migrations: u64 },
    WaitingCapacity { migrated_shards: u64 },
    RetryableError(String),
}

#[derive(Debug, sqlx::FromRow)]
struct DrainShardRow {
    shard_id: i64,
    object_id: i64,
    object_file_type: String,
    shard_index: i64,
    shard_role: String,
    account_id: String,
    remote_path: String,
    sha256: String,
    size_bytes: i64,
}

struct TempFileGuard(PathBuf);
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn pseudo_jitter_secs(min_s: u64, max_s: u64) -> u64 {
    if max_s <= min_s {
        return min_s;
    }
    let span = max_s - min_s + 1;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos() as u64;
    let rand_mix = nanos ^ (Uuid::new_v4().as_u128() as u64);
    min_s + (rand_mix % span)
}

/// Drains all `PRESENT` shards off `account_id` sequentially (concurrency 1) with ZERO RS decoding.
/// Prefers another provider outside `used_providers`; falls back to another `ACTIVE` sub-account
/// of the same `provider_id` with random jitter `[min, max]` between read and write.
pub async fn drain_account(
    ctx: &MaintenanceContext,
    account_id: &str,
    job_id: i64,
) -> Result<DrainOutcome, MaintenanceError> {
    let cfg = ctx.current_config();
    let Some(src_acct) = ctx.db.get_account(account_id).await? else {
        let mut tx = ctx.db.begin_write().await?;
        sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(DrainOutcome::Retired { migrated_shards: 0, intra_provider_migrations: 0 });
    };

    if src_acct.status == "RETIRED" {
        let mut tx = ctx.db.begin_write().await?;
        sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
        tx.commit().await?;
        ctx.metrics.mark_db_dirty();
        maybe_delete_retired_remote(ctx, account_id).await;
        return Ok(DrainOutcome::Retired { migrated_shards: 0, intra_provider_migrations: 0 });
    }
    if src_acct.status == "DEAD" {
        let mut tx = ctx.db.begin_write().await?;
        sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(DrainOutcome::Retired { migrated_shards: 0, intra_provider_migrations: 0 });
    }

    let bg_policy = QuotaPolicy {
        soft_limit_ratio: cfg.quotas.soft_limit_ratio.min(cfg.quotas.background_job_budget_cap),
        hard_limit_ratio: cfg.quotas.background_job_budget_cap,
        emergency_restore_mode: false,
    };

    let shards: Vec<DrainShardRow> = sqlx::query_as(
        "SELECT s.id AS shard_id, s.object_id, o.file_type AS object_file_type, \
         s.shard_index, s.shard_role, s.account_id, s.remote_path, s.sha256, s.size_bytes \
         FROM object_shards s \
         JOIN objects o ON o.id = s.object_id \
         WHERE s.account_id = ? AND s.state = 'PRESENT' AND o.state NOT IN ('UPLOADING', 'DELETING') \
         ORDER BY s.id ASC",
    )
    .bind(account_id)
    .fetch_all(ctx.db.read_pool())
    .await?;

    let src_ref: AccountRef = (&src_acct).into();
    let mut migrated = 0u64;
    let mut intra_migrations = 0u64;
    std::fs::create_dir_all(&cfg.cache.staging_dir)
        .map_err(|e| MaintenanceError::Other(e.into()))?;

    for s in shards {
        let candidates = ctx.db.list_active_candidates().await?;
        let used_providers: HashSet<String> = sqlx::query_scalar::<_, String>(
            "SELECT DISTINCT provider_id FROM object_shards \
             WHERE object_id = ? AND state IN ('PENDING', 'PRESENT', 'MIGRATING')",
        )
        .bind(s.object_id)
        .fetch_all(ctx.db.read_pool())
        .await?
        .into_iter()
        .collect();

        let is_meta = s.object_file_type != "data";
        let prefer_tier = if src_acct.tier == "A" { Some("A") } else { None };
        let excluded_self = HashSet::from([account_id.to_owned()]);

        // 1) Prefer a different provider outside used_providers.
        let mut dst_opt: Option<(CandidateAccountRow, bool)> = pick_failover_account(
            &candidates,
            &used_providers,
            &excluded_self,
            s.size_bytes,
            prefer_tier,
            None,
            is_meta,
            &bg_policy,
        )
        .map(|c| (c, false));

        // 2) Fallback: migrate to another ACTIVE sub-account of the SAME provider_id (intra-provider).
        if dst_opt.is_none() {
            dst_opt = candidates
                .iter()
                .filter(|c| c.provider_id == src_acct.provider_id && c.id != account_id)
                .filter(|c| effective_free_bytes(c, is_meta) >= s.size_bytes)
                .filter(|c| max_quota_ratio(c, s.size_bytes, 0) < bg_policy.hard_limit_ratio)
                .max_by_key(|c| effective_free_bytes(c, is_meta))
                .cloned()
                .map(|c| (c, true));
        }

        let Some((dst, is_intra)) = dst_opt else {
            let mut tx = ctx.db.begin_write().await?;
            sqlx::query(
                "UPDATE background_jobs SET status = 'WAITING_CAPACITY', locked_until = NULL, \
                 last_error = 'no eligible destination provider or intra-provider sub-account' WHERE id = ?",
            )
            .bind(job_id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(DrainOutcome::WaitingCapacity { migrated_shards: migrated });
        };

        // Read raw shard bytes (LRU cache hit or direct download). ZERO RS decoding!
        let tmp_path = cfg.cache.staging_dir.join(format!("drain-{}-{}.part", s.shard_id, Uuid::new_v4()));
        let _tmp_guard = TempFileGuard(tmp_path.clone());
        let local_src = if let Some(cached) = ctx.cache.get_path(&s.sha256) {
            cached
        } else {
            match ctx.storage.get_file(&src_ref, &s.remote_path, &tmp_path).await {
                Ok(()) => {
                    let _ = record_usage(
                        &ctx.db,
                        account_id,
                        src_acct.quota_reset_day,
                        unix_now(),
                        UsageDelta {
                            bytes_uploaded: 0,
                            bytes_downloaded: s.size_bytes,
                            ops_class_a: 0,
                            ops_class_b: 1,
                        },
                    )
                    .await;
                    tmp_path.clone()
                }
                Err(StorageError::SidecarUnavailable(msg)) => {
                    return Ok(DrainOutcome::RetryableError(format!("sidecar unavailable: {msg}")));
                }
                Err(e) => {
                    return Ok(DrainOutcome::RetryableError(format!("drain read shard {}: {e}", s.shard_id)));
                }
            }
        };

        let raw_bytes = tokio::fs::read(&local_src)
            .await
            .map_err(|e| MaintenanceError::Other(e.into()))?;
        if raw_bytes.len() as i64 != s.size_bytes || hex::encode(Sha256::digest(&raw_bytes)) != s.sha256 {
            ctx.cache.remove(&s.sha256).await;
            return Ok(DrainOutcome::RetryableError(format!(
                "drain shard {} checksum/size mismatch on source",
                s.shard_id
            )));
        }

        // Phase 1 (BEGIN IMMEDIATE): mark old shard MIGRATING first to free unique partial indexes,
        // then insert PENDING destination shard and reserve destination quota.
        let p1_now = unix_now();
        let new_shard_id: Option<i64> = {
            let mut tx = ctx.db.begin_write().await?;
            let obj_state: Option<String> = sqlx::query_scalar("SELECT state FROM objects WHERE id = ?")
                .bind(s.object_id)
                .fetch_optional(&mut *tx)
                .await?;
            if !matches!(obj_state.as_deref(), Some("COMMITTED" | "DEGRADED")) {
                None
            } else {
                let updated = sqlx::query(
                    "UPDATE object_shards SET state = 'MIGRATING' WHERE id = ? AND state = 'PRESENT'",
                )
                .bind(s.shard_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
                if updated == 0 {
                    None
                } else {
                    let nid = sqlx::query(
                        "INSERT INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, \
                         remote_path, sha256, size_bytes, state) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PENDING')",
                    )
                    .bind(s.object_id)
                    .bind(s.shard_index)
                    .bind(&s.shard_role)
                    .bind(&dst.provider_id)
                    .bind(&dst.id)
                    .bind(&s.remote_path)
                    .bind(&s.sha256)
                    .bind(s.size_bytes)
                    .execute(&mut *tx)
                    .await?
                    .last_insert_rowid();
                    sqlx::query("UPDATE accounts SET quota_reserved_bytes = quota_reserved_bytes + ? WHERE id = ?")
                        .bind(s.size_bytes)
                        .bind(&dst.id)
                        .execute(&mut *tx)
                        .await?;
                    tx.commit().await?;
                    Some(nid)
                }
            }
        };
        let Some(new_shard_id) = new_shard_id else {
            continue;
        };

        // Anti-correlation IP jitter for intra-provider sub-account migration.
        if is_intra {
            let jitter = pseudo_jitter_secs(
                cfg.maintenance.drain_intra_provider_jitter_min_secs,
                cfg.maintenance.drain_intra_provider_jitter_max_secs,
            );
            if jitter > 0 {
                tracing::debug!(
                    src = %account_id,
                    dst = %dst.id,
                    jitter_secs = jitter,
                    "intra-provider drain jitter between read and write"
                );
                tokio::time::sleep(Duration::from_secs(jitter)).await;
            }
        }

        let dst_ref: AccountRef = (&dst).into();
        if let Err(e) = ctx.storage.put_file(&dst_ref, &local_src, &s.remote_path).await {
            let rnow = unix_now();
            if let Ok(mut tx) = ctx.db.begin_write().await {
                let _ = sqlx::query("UPDATE object_shards SET state = 'ORPHANED' WHERE id = ?")
                    .bind(new_shard_id)
                    .execute(&mut *tx)
                    .await;
                let _ = sqlx::query(
                    "UPDATE accounts SET quota_reserved_bytes = MAX(0, quota_reserved_bytes - ?) WHERE id = ?",
                )
                .bind(s.size_bytes)
                .bind(&dst.id)
                .execute(&mut *tx)
                .await;
                let _ = sqlx::query("UPDATE object_shards SET state = 'PRESENT' WHERE id = ? AND state = 'MIGRATING'")
                    .bind(s.shard_id)
                    .execute(&mut *tx)
                    .await;
                let payload = DeleteRemoteShardPayload {
                    shard_id: Some(new_shard_id),
                    object_id: None,
                    account_id: dst.id.clone(),
                    provider_id: dst.provider_id.clone(),
                    rclone_remote: dst.rclone_remote.clone(),
                    rclone_base_path: dst.rclone_base_path.clone(),
                    remote_path: s.remote_path.clone(),
                    size_bytes: s.size_bytes,
                    quota_reset_day: dst.quota_reset_day,
                    source: Some("drain_rollback".to_owned()),
                };
                let _ = enqueue_delete_shard_in_tx(&mut tx, &payload, rnow, rnow).await;
                let _ = tx.commit().await;
            }
            return Ok(DrainOutcome::RetryableError(format!("drain upload to {} failed: {e}", dst.id)));
        }

        // Phase 2 (BEGIN IMMEDIATE): anti-race DELETE check + atomic swap.
        let p2_now = unix_now();
        let mut tx = ctx.db.begin_write().await?;
        let obj_state: Option<String> = sqlx::query_scalar("SELECT state FROM objects WHERE id = ?")
            .bind(s.object_id)
            .fetch_optional(&mut *tx)
            .await?;

        if !matches!(obj_state.as_deref(), Some("COMMITTED" | "DEGRADED")) {
            sqlx::query("UPDATE object_shards SET state = 'ORPHANED' WHERE id = ?")
                .bind(new_shard_id)
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "UPDATE accounts SET quota_reserved_bytes = MAX(0, quota_reserved_bytes - ?) WHERE id = ?",
            )
            .bind(s.size_bytes)
            .bind(&dst.id)
            .execute(&mut *tx)
            .await?;
            sqlx::query("UPDATE object_shards SET state = 'ORPHANED' WHERE id = ?")
                .bind(s.shard_id)
                .execute(&mut *tx)
                .await?;
            let payload = DeleteRemoteShardPayload {
                shard_id: Some(new_shard_id),
                object_id: None,
                account_id: dst.id.clone(),
                provider_id: dst.provider_id.clone(),
                rclone_remote: dst.rclone_remote.clone(),
                rclone_base_path: dst.rclone_base_path.clone(),
                remote_path: s.remote_path.clone(),
                size_bytes: s.size_bytes,
                quota_reset_day: dst.quota_reset_day,
                source: Some("drain_abort_deleting".to_owned()),
            };
            enqueue_delete_shard_in_tx(&mut tx, &payload, p2_now, p2_now).await?;
            tx.commit().await?;
            continue;
        }

        sqlx::query(
            "UPDATE object_shards SET state = 'PRESENT', last_verified_at = ?, last_hash_verified_at = ? WHERE id = ?",
        )
        .bind(p2_now)
        .bind(p2_now)
        .bind(new_shard_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE accounts SET quota_reserved_bytes = MAX(0, quota_reserved_bytes - ?), \
             managed_used_bytes = managed_used_bytes + ? WHERE id = ?",
        )
        .bind(s.size_bytes)
        .bind(s.size_bytes)
        .bind(&dst.id)
        .execute(&mut *tx)
        .await?;
        record_usage_in_tx(
            &mut tx,
            &dst.id,
            dst.quota_reset_day,
            p2_now,
            UsageDelta {
                bytes_uploaded: s.size_bytes,
                bytes_downloaded: 0,
                ops_class_a: 1,
                ops_class_b: 0,
            },
        )
        .await?;

        sqlx::query("UPDATE object_shards SET state = 'ORPHANED' WHERE id = ?")
            .bind(s.shard_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE accounts SET managed_used_bytes = MAX(0, managed_used_bytes - ?) WHERE id = ?")
            .bind(s.size_bytes)
            .bind(&s.account_id)
            .execute(&mut *tx)
            .await?;

        let cleanup_payload = DeleteRemoteShardPayload {
            shard_id: Some(s.shard_id),
            object_id: None,
            account_id: src_acct.id.clone(),
            provider_id: src_acct.provider_id.clone(),
            rclone_remote: src_acct.rclone_remote.clone(),
            rclone_base_path: src_acct.rclone_base_path.clone(),
            remote_path: s.remote_path.clone(),
            size_bytes: s.size_bytes,
            quota_reset_day: src_acct.quota_reset_day,
            source: Some("drain_cleanup".to_owned()),
        };
        enqueue_delete_shard_in_tx(&mut tx, &cleanup_payload, p2_now, p2_now).await?;
        tx.commit().await?;
        ctx.metrics.mark_db_dirty();

        let _ = p1_now;
        migrated += 1;
        if is_intra {
            intra_migrations += 1;
        }
    }

    // Check if zero active shards remain on this account -> RETIRED.
    let remaining: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM object_shards WHERE account_id = ? AND state IN ('PRESENT', 'MIGRATING', 'PENDING')",
    )
    .bind(account_id)
    .fetch_one(ctx.db.read_pool())
    .await?;

    if remaining == 0 {
        let mut tx = ctx.db.begin_write().await?;
        sqlx::query("UPDATE accounts SET status = 'RETIRED', quota_reserved_bytes = 0 WHERE id = ?")
            .bind(account_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
        tx.commit().await?;
        ctx.metrics.mark_db_dirty();
        maybe_delete_retired_remote(ctx, account_id).await;
        return Ok(DrainOutcome::Retired {
            migrated_shards: migrated,
            intra_provider_migrations: intra_migrations,
        });
    }

    Ok(DrainOutcome::RetryableError(format!(
        "drain finished loop with {remaining} active shards still remaining"
    )))
}

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio::sync::{Semaphore, broadcast};

use crate::db::sqlite::unix_now;
use crate::engine::quotas::{UsageDelta, record_usage_in_tx, sync_accounts_about};
use crate::maintenance::drainer::{DrainOutcome, drain_account};
use crate::maintenance::healer::{HealOutcome, heal_object, sync_tier_a_mirror};
use crate::maintenance::keepalive::run_keepalive;
use crate::maintenance::scrubber::run_light_scrub;
use crate::maintenance::{DeleteRemoteShardPayload, MaintenanceContext, maybe_delete_retired_remote};
use crate::recovery::backup::run_db_backup;
use crate::recovery::tombstones::{FlushTombstonePayload, flush_single_tombstone_job};
use crate::storage::StorageError;

const LEASE_SECS: i64 = 300;
const MAX_ATTEMPTS: i64 = 10;

#[derive(Debug, sqlx::FromRow)]
struct JobRow {
    id: i64,
    job_type: String,
    target_id: String,
    payload: Option<String>,
    priority: i64,
    attempts: i64,
}

pub struct JobScheduler {
    ctx: MaintenanceContext,
    heal_sem: Arc<Semaphore>,
}

impl JobScheduler {
    pub fn new(ctx: MaintenanceContext) -> Self {
        let max_heal = ctx.current_config().maintenance.heal_max_parallel_jobs.max(1);
        Self {
            ctx,
            heal_sem: Arc::new(Semaphore::new(max_heal)),
        }
    }

    pub async fn run(self, mut shutdown_rx: broadcast::Receiver<()>) {
        let poll_ms = self.ctx.current_config().maintenance.scheduler_poll_interval_ms.max(50);
        let poll_dur = Duration::from_millis(poll_ms);
        let scrub_dur = Duration::from_secs(self.ctx.current_config().maintenance.scrub_interval_hours.max(1) * 3600);
        let backup_dur = Duration::from_secs(self.ctx.current_config().maintenance.db_backup_interval_hours.max(1) * 3600);
        let keepalive_dur = Duration::from_secs(3600);
        let about_dur = Duration::from_secs(3600);

        let mut last_scrub = Instant::now();
        let mut last_backup = Instant::now();
        let mut last_keepalive = Instant::now();
        let mut last_about = Instant::now();

        loop {
            let _ = self.run_once().await;

            if last_scrub.elapsed() >= scrub_dur {
                let _ = run_light_scrub(&self.ctx).await;
                last_scrub = Instant::now();
            }
            if last_backup.elapsed() >= backup_dur {
                let is_dirty = self.ctx.metrics.db_dirty.load(Ordering::Acquire);
                let never_backed_up = self.ctx.metrics.db_backup_last_success_ts.load(Ordering::Acquire) == 0;
                if (is_dirty || never_backed_up) && let Some(kr) = self.ctx.current_key_ring() {
                    let cfg = self.ctx.current_config();
                    match run_db_backup(
                        &self.ctx.db,
                        Arc::clone(&self.ctx.storage),
                        &cfg,
                        &kr,
                        &cfg.cache.staging_dir,
                        None,
                        None,
                        "scheduled",
                    )
                    .await
                    {
                        Ok(rep) => self.ctx.metrics.record_db_backup_success(rep.t0),
                        Err(e) => tracing::warn!(error = %e, "scheduled BACKUP_DB failed"),
                    }
                }
                last_backup = Instant::now();
            }
            if last_keepalive.elapsed() >= keepalive_dur {
                let _ = run_keepalive(&self.ctx, false).await;
                last_keepalive = Instant::now();
            }
            if last_about.elapsed() >= about_dur {
                let _ = sync_accounts_about(&self.ctx.db, self.ctx.storage.as_ref()).await;
                last_about = Instant::now();
            }

            tokio::select! {
                _ = shutdown_rx.recv() => {
                    tracing::info!("job scheduler stopping gracefully");
                    break;
                }
                () = tokio::time::sleep(poll_dur) => {}
            }
        }
    }

    /// Executes one deterministic scheduling tick across eligible `PENDING` jobs.
    /// Returns the number of jobs processed.
    pub async fn run_once(&self) -> usize {
        let now = unix_now();
        if let Ok(mut tx) = self.ctx.db.begin_write().await {
            let _ = sqlx::query(
                "UPDATE background_jobs SET status = 'PENDING', locked_until = NULL \
                 WHERE status = 'RUNNING' AND (locked_until IS NULL OR locked_until < ?)",
            )
            .bind(now)
            .execute(&mut *tx)
            .await;
            let _ = tx.commit().await;
        }

        let mut processed = 0usize;
        let max_batch = 32usize;
        while processed < max_batch {
            let Some(job) = self.claim_next_job().await else {
                break;
            };
            processed += 1;
            self.dispatch_job(job).await;
        }
        processed
    }

    async fn claim_next_job(&self) -> Option<JobRow> {
        let now = unix_now();
        let mut tx = self.ctx.db.begin_write().await.ok()?;
        let row: Option<JobRow> = sqlx::query_as(
            "SELECT id, job_type, target_id, payload, priority, attempts \
             FROM background_jobs \
             WHERE status = 'PENDING' AND run_after <= ? \
             AND job_type IN ('HEAL_OBJECT', 'DELETE_REMOTE_SHARD', 'DRAIN_ACCOUNT', 'SYNC_TIER_A_MIRROR', 'BACKUP_DB', 'FLUSH_TOMBSTONES') \
             ORDER BY priority ASC, id ASC LIMIT 1",
        )
        .bind(now)
        .fetch_optional(&mut *tx)
        .await
        .ok()?;
        let row = row?;
        let updated = sqlx::query(
            "UPDATE background_jobs SET status = 'RUNNING', locked_until = ? WHERE id = ? AND status = 'PENDING'",
        )
        .bind(now + LEASE_SECS)
        .bind(row.id)
        .execute(&mut *tx)
        .await
        .ok()?
        .rows_affected();
        tx.commit().await.ok()?;
        if updated == 1 { Some(row) } else { None }
    }

    async fn dispatch_job(&self, job: JobRow) {
        match job.job_type.as_str() {
            "HEAL_OBJECT" => {
                let Ok(_permit) = self.heal_sem.clone().acquire_owned().await else { return; };
                let Ok(obj_id) = job.target_id.parse::<i64>() else {
                    self.fail_permanently(job.id, "invalid object_id target_id").await;
                    return;
                };
                match heal_object(&self.ctx, obj_id, job.id, job.priority).await {
                    Ok(HealOutcome::RetryableError(err)) => {
                        self.retry_with_backoff(job.id, job.attempts, &err).await;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        self.retry_with_backoff(job.id, job.attempts, &e.to_string()).await;
                    }
                }
            }
            "DRAIN_ACCOUNT" => match drain_account(&self.ctx, &job.target_id, job.id).await {
                Ok(DrainOutcome::RetryableError(err)) => {
                    self.retry_with_backoff(job.id, job.attempts, &err).await;
                }
                Ok(_) => {}
                Err(e) => {
                    self.retry_with_backoff(job.id, job.attempts, &e.to_string()).await;
                }
            },
            "DELETE_REMOTE_SHARD" => {
                self.execute_delete_remote_shard(job).await;
            }
            "SYNC_TIER_A_MIRROR" => match sync_tier_a_mirror(&self.ctx, &job.target_id).await {
                Ok(_) => {
                    self.ctx.metrics.mark_db_dirty();
                    if let Ok(mut tx) = self.ctx.db.begin_write().await {
                        let _ = sqlx::query("DELETE FROM background_jobs WHERE id = ?")
                            .bind(job.id)
                            .execute(&mut *tx)
                            .await;
                        let _ = tx.commit().await;
                    }
                }
                Err(e) => {
                    self.retry_with_backoff(job.id, job.attempts, &e.to_string()).await;
                }
            },
            "BACKUP_DB" => {
                let Some(kr) = self.ctx.current_key_ring() else {
                    self.fail_permanently(job.id, "DB_BACKUP_KEYS not configured").await;
                    return;
                };
                let cfg = self.ctx.current_config();
                match run_db_backup(
                    &self.ctx.db,
                    Arc::clone(&self.ctx.storage),
                    &cfg,
                    &kr,
                    &cfg.cache.staging_dir,
                    None,
                    None,
                    "job",
                )
                .await
                {
                    Ok(rep) => {
                        self.ctx.metrics.record_db_backup_success(rep.t0);
                        if let Ok(mut tx) = self.ctx.db.begin_write().await {
                            let _ = sqlx::query("DELETE FROM background_jobs WHERE id = ?")
                                .bind(job.id)
                                .execute(&mut *tx)
                                .await;
                            let _ = tx.commit().await;
                        }
                    }
                    Err(e) => {
                        self.retry_with_backoff(job.id, job.attempts, &e.to_string()).await;
                    }
                }
            }
            "FLUSH_TOMBSTONES" => {
                let Some(payload_str) = job.payload.as_deref() else {
                    self.fail_permanently(job.id, "missing FLUSH_TOMBSTONES payload").await;
                    return;
                };
                let payload: FlushTombstonePayload = match serde_json::from_str(payload_str) {
                    Ok(p) => p,
                    Err(e) => {
                        self.fail_permanently(job.id, &format!("invalid FLUSH_TOMBSTONES payload: {e}")).await;
                        return;
                    }
                };
                let cfg = self.ctx.current_config();
                match flush_single_tombstone_job(self.ctx.storage.as_ref(), &cfg.cache.staging_dir, &payload).await {
                    Ok(()) => {
                        if let Ok(mut tx) = self.ctx.db.begin_write().await {
                            let _ = sqlx::query("DELETE FROM background_jobs WHERE id = ?")
                                .bind(job.id)
                                .execute(&mut *tx)
                                .await;
                            let _ = tx.commit().await;
                        }
                    }
                    Err(StorageError::SidecarUnavailable(m)) => {
                        self.release_no_attempt(job.id, unix_now() + 10, &format!("sidecar unavailable: {m}")).await;
                    }
                    Err(e) => {
                        self.retry_with_backoff(job.id, job.attempts, &e.to_string()).await;
                    }
                }
            }
            _ => {
                self.release_no_attempt(job.id, unix_now() + 60, "unsupported job_type").await;
            }
        }
    }

    async fn execute_delete_remote_shard(&self, job: JobRow) {
        let Some(payload_str) = job.payload.as_deref() else {
            self.fail_permanently(job.id, "missing DELETE_REMOTE_SHARD payload").await;
            return;
        };
        let payload: DeleteRemoteShardPayload = match serde_json::from_str(payload_str) {
            Ok(p) => p,
            Err(e) => {
                self.fail_permanently(job.id, &format!("invalid DELETE_REMOTE_SHARD payload: {e}")).await;
                return;
            }
        };

        // Guard: if scrub_gc_dry_run is enabled, never delete scrub-discovered orphans.
        if payload.source.as_deref() == Some("scrub_orphan")
            && self.ctx.metrics.scrub_gc_dry_run.load(Ordering::Acquire)
        {
            self.release_no_attempt(job.id, unix_now() + 60, "deferred: scrub_gc_dry_run active").await;
            return;
        }

        // Bitrot-repair safety check: never delete a remote path currently referenced by an active shard.
        let active_ref: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM object_shards \
             WHERE account_id = ? AND remote_path = ? AND state IN ('PENDING', 'PRESENT', 'MIGRATING')",
        )
        .bind(&payload.account_id)
        .bind(&payload.remote_path)
        .fetch_one(self.ctx.db.read_pool())
        .await
        .unwrap_or(0);
        if active_ref > 0 {
            tracing::info!(
                account_id = %payload.account_id,
                remote_path = %payload.remote_path,
                "skipping stale DELETE_REMOTE_SHARD because path is active"
            );
            if let Ok(mut tx) = self.ctx.db.begin_write().await {
                let _ = sqlx::query("DELETE FROM background_jobs WHERE id = ?")
                    .bind(job.id)
                    .execute(&mut *tx)
                    .await;
                let _ = tx.commit().await;
            }
            return;
        }

        // Check account status; skip remote RPC if account is already DEAD.
        let acct_status: Option<String> = sqlx::query_scalar("SELECT status FROM accounts WHERE id = ?")
            .bind(&payload.account_id)
            .fetch_optional(self.ctx.db.read_pool())
            .await
            .ok()
            .flatten();

        let skip_remote = acct_status.as_deref() == Some("DEAD");
        if !skip_remote {
            let acct_ref = payload.account_ref();
            match self.ctx.storage.delete_file(&acct_ref, &payload.remote_path).await {
                Ok(()) | Err(StorageError::NotFound(_)) => {}
                Err(StorageError::SidecarUnavailable(m)) => {
                    // Never increment attempts on sidecar outage.
                    self.release_no_attempt(job.id, unix_now() + 10, &format!("sidecar unavailable: {m}")).await;
                    return;
                }
                Err(e) => {
                    self.retry_with_backoff(job.id, job.attempts, &e.to_string()).await;
                    return;
                }
            }
        }

        let now = unix_now();
        if let Ok(mut tx) = self.ctx.db.begin_write().await {
            if !skip_remote {
                let _ = record_usage_in_tx(
                    &mut tx,
                    &payload.account_id,
                    payload.quota_reset_day,
                    now,
                    UsageDelta { bytes_uploaded: 0, bytes_downloaded: 0, ops_class_a: 1, ops_class_b: 0 },
                )
                .await;
            }
            if let Some(sid) = payload.shard_id {
                let _ = sqlx::query("DELETE FROM object_shards WHERE id = ? AND state = 'ORPHANED'")
                    .bind(sid)
                    .execute(&mut *tx)
                    .await;
            }
            let _ = sqlx::query("DELETE FROM background_jobs WHERE id = ?")
                .bind(job.id)
                .execute(&mut *tx)
                .await;
            if let Some(oid) = payload.object_id {
                let rem: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM object_shards WHERE object_id = ?")
                    .bind(oid)
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap_or(1);
                if rem == 0 {
                    let _ = sqlx::query("DELETE FROM objects WHERE id = ? AND state = 'DELETING'")
                        .bind(oid)
                        .execute(&mut *tx)
                        .await;
                }
            }
            let _ = tx.commit().await;
            self.ctx.metrics.mark_db_dirty();
        }

        // Only delete the retired remote from rclone-rcd once all its GC jobs are finished.
        maybe_delete_retired_remote(&self.ctx, &payload.account_id).await;
    }

    async fn release_no_attempt(&self, job_id: i64, run_after: i64, reason: &str) {
        if let Ok(mut tx) = self.ctx.db.begin_write().await {
            let _ = sqlx::query(
                "UPDATE background_jobs SET status = 'PENDING', run_after = ?, locked_until = NULL, last_error = ? WHERE id = ?",
            )
            .bind(run_after)
            .bind(reason)
            .bind(job_id)
            .execute(&mut *tx)
            .await;
            let _ = tx.commit().await;
        }
    }

    async fn retry_with_backoff(&self, job_id: i64, attempts: i64, err: &str) {
        let next_attempts = attempts + 1;
        let now = unix_now();
        if let Ok(mut tx) = self.ctx.db.begin_write().await {
            if next_attempts >= MAX_ATTEMPTS {
                let _ = sqlx::query(
                    "UPDATE background_jobs SET status = 'FAILED', attempts = ?, locked_until = NULL, last_error = ? WHERE id = ?",
                )
                .bind(next_attempts)
                .bind(err)
                .bind(job_id)
                .execute(&mut *tx)
                .await;
            } else {
                let exp = 1i64.checked_shl(next_attempts.min(10) as u32).unwrap_or(1024);
                let delay = (15 * exp).min(3600);
                let _ = sqlx::query(
                    "UPDATE background_jobs SET status = 'PENDING', attempts = ?, run_after = ?, locked_until = NULL, last_error = ? WHERE id = ?",
                )
                .bind(next_attempts)
                .bind(now + delay)
                .bind(err)
                .bind(job_id)
                .execute(&mut *tx)
                .await;
            }
            let _ = tx.commit().await;
        }
    }

    async fn fail_permanently(&self, job_id: i64, err: &str) {
        if let Ok(mut tx) = self.ctx.db.begin_write().await {
            let _ = sqlx::query(
                "UPDATE background_jobs SET status = 'FAILED', locked_until = NULL, last_error = ? WHERE id = ?",
            )
            .bind(err)
            .bind(job_id)
            .execute(&mut *tx)
            .await;
            let _ = tx.commit().await;
        }
    }
}

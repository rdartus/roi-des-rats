pub mod drainer;
pub mod healer;
pub mod keepalive;
pub mod scheduler;
pub mod scrubber;
pub mod vault;

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use dashmap::DashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Sqlite, Transaction};
use thiserror::Error;

use crate::api::auth::{AuthState, parse_htpasswd};
use crate::config::{AppConfig, AccountConfig};
use crate::db::reconcile::reconcile_config;
use crate::db::sqlite::{Database, unix_now};
use crate::engine::cache::DiskLruCache;
use crate::engine::codec::RsCodec;
use crate::engine::reader::ObjectReader;
use crate::recovery::crypto::BackupKeyRing;
use crate::recovery::tombstones::TombstoneManager;
use crate::maintenance::vault::{VaultClient, VaultTokenSyncer, reconcile_remotes_with_vault};
use crate::storage::limiter::StorageLimiter;
use crate::storage::{AccountRef, RemoteConfigManager, StorageBackend};

#[derive(Debug, Error)]
pub enum MaintenanceError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("error: {0}")]
    Other(#[from] anyhow::Error),
}

#[derive(Debug)]
pub struct MaintenanceMetrics {
    pub scrub_gc_dry_run: AtomicBool,
    pub heal_throttled_by_quota: AtomicU64,
    pub deep_scrub_bytes_month: AtomicU64,
    pub deep_scrub_month_key: Mutex<String>,
    pub rs_decode_count: AtomicU64,
    pub db_dirty: Arc<AtomicBool>,
    pub db_backup_last_success_ts: AtomicI64,
    pub vault_sync_errors_total: AtomicU64,
    pub sidecar_unavailable: AtomicBool,
    pub sidecar_resync_pending: AtomicBool,
    pub vault_watchdog_active: AtomicBool,
    pub fallback_rs_objects: DashMap<String, AtomicU64>,
}

impl MaintenanceMetrics {
    pub fn new(scrub_gc_dry_run: bool) -> Self {
        Self::with_dirty(scrub_gc_dry_run, Arc::new(AtomicBool::new(false)))
    }

    pub fn with_dirty(scrub_gc_dry_run: bool, db_dirty: Arc<AtomicBool>) -> Self {
        Self {
            scrub_gc_dry_run: AtomicBool::new(scrub_gc_dry_run),
            heal_throttled_by_quota: AtomicU64::new(0),
            deep_scrub_bytes_month: AtomicU64::new(0),
            deep_scrub_month_key: Mutex::new(String::new()),
            rs_decode_count: AtomicU64::new(0),
            db_dirty,
            db_backup_last_success_ts: AtomicI64::new(0),
            vault_sync_errors_total: AtomicU64::new(0),
            sidecar_unavailable: AtomicBool::new(false),
            sidecar_resync_pending: AtomicBool::new(false),
            vault_watchdog_active: AtomicBool::new(false),
            fallback_rs_objects: DashMap::new(),
        }
    }

    pub fn inc_vault_sync_errors(&self) {
        self.vault_sync_errors_total.fetch_add(1, Ordering::AcqRel);
    }

    pub fn set_sidecar_unavailable(&self, unavailable: bool) {
        self.sidecar_unavailable.store(unavailable, Ordering::Release);
    }

    pub fn inc_fallback_rs(&self, repo: &str) {
        if let Some(entry) = self.fallback_rs_objects.get(repo) {
            entry.fetch_add(1, Ordering::AcqRel);
        } else {
            self.fallback_rs_objects
                .entry(repo.to_owned())
                .or_insert_with(|| AtomicU64::new(0))
                .fetch_add(1, Ordering::AcqRel);
        }
    }

    pub fn fallback_rs_count(&self, repo: &str) -> u64 {
        self.fallback_rs_objects
            .get(repo)
            .map(|v| v.load(Ordering::Acquire))
            .unwrap_or(0)
    }

    pub fn mark_db_dirty(&self) {
        self.db_dirty.store(true, Ordering::Release);
    }

    pub fn record_db_backup_success(&self, t0: i64) {
        self.db_dirty.store(false, Ordering::Release);
        self.db_backup_last_success_ts.store(t0, Ordering::Release);
    }

    pub fn add_deep_scrub_bytes(&self, month_key: &str, bytes: u64) {
        let mut cur_key = self.deep_scrub_month_key.lock().unwrap_or_else(|e| e.into_inner());
        if *cur_key != month_key {
            *cur_key = month_key.to_owned();
            self.deep_scrub_bytes_month.store(bytes, Ordering::Release);
        } else {
            self.deep_scrub_bytes_month.fetch_add(bytes, Ordering::AcqRel);
        }
    }

    pub fn current_deep_scrub_bytes(&self, month_key: &str) -> u64 {
        let cur_key = self.deep_scrub_month_key.lock().unwrap_or_else(|e| e.into_inner());
        if *cur_key == month_key {
            self.deep_scrub_bytes_month.load(Ordering::Acquire)
        } else {
            0
        }
    }
}

#[derive(Clone)]
pub struct MaintenanceContext {
    pub db: Database,
    pub storage: Arc<dyn StorageBackend>,
    pub codec: RsCodec,
    pub cache: Arc<DiskLruCache>,
    pub reader: Arc<ObjectReader>,
    pub config: Arc<RwLock<AppConfig>>,
    pub auth: Arc<AuthState>,
    pub limiter: Option<Arc<StorageLimiter>>,
    pub remote_config: Option<Arc<dyn RemoteConfigManager>>,
    pub config_path: Option<PathBuf>,
    pub htpasswd_file: Option<PathBuf>,
    pub rclone_conf_path: Option<PathBuf>,
    pub key_ring: Arc<RwLock<Option<Arc<BackupKeyRing>>>>,
    pub tombstones: Option<Arc<TombstoneManager>>,
    pub vault: Option<Arc<VaultClient>>,
    pub vault_syncer: Option<Arc<VaultTokenSyncer>>,
    pub metrics: Arc<MaintenanceMetrics>,
}

impl MaintenanceContext {
    pub fn current_config(&self) -> AppConfig {
        self.config.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn current_key_ring(&self) -> Option<Arc<BackupKeyRing>> {
        self.key_ring.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn set_key_ring(&self, kr: Option<Arc<BackupKeyRing>>) {
        let mut guard = self.key_ring.write().unwrap_or_else(|e| e.into_inner());
        *guard = kr;
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteRemoteShardPayload {
    #[serde(default)]
    pub shard_id: Option<i64>,
    #[serde(default)]
    pub object_id: Option<i64>,
    pub account_id: String,
    pub provider_id: String,
    pub rclone_remote: String,
    #[serde(default)]
    pub rclone_base_path: String,
    pub remote_path: String,
    #[serde(default)]
    pub size_bytes: i64,
    #[serde(default = "default_reset_day")]
    pub quota_reset_day: i64,
    #[serde(default)]
    pub source: Option<String>,
}

fn default_reset_day() -> i64 {
    1
}

impl DeleteRemoteShardPayload {
    pub fn account_ref(&self) -> AccountRef {
        AccountRef {
            id: self.account_id.clone(),
            provider_id: self.provider_id.clone(),
            rclone_remote: self.rclone_remote.clone(),
            rclone_base_path: self.rclone_base_path.clone(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct MarkDeadReport {
    pub target_id: String,
    pub dead_accounts: usize,
    pub missing_shards: u64,
    pub objects_degraded_p0: u64,
    pub objects_degraded_p2: u64,
    pub objects_unrecoverable: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SuspendReport {
    pub account_id: String,
    pub transitioned: bool,
    pub preventive_heals_enqueued: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct DrainStartReport {
    pub account_id: String,
    pub job_enqueued: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ReloadReport {
    pub activated_accounts: Vec<String>,
    pub failed_accounts: BTreeMap<String, String>,
    pub woken_jobs: u64,
    pub mirror_sync_jobs: u64,
    pub auth_reloaded: bool,
    pub auth_cache_purged: bool,
}

/// Inserts a `HEAL_OBJECT` job or escalates an existing active job if `priority` is strictly higher (smaller number).
/// Escalation resets `status = 'PENDING'` and `run_after = now`, immediately lifting any P2 quota throttle or `WAITING_CAPACITY`.
pub async fn enqueue_heal_job_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    object_id: i64,
    priority: i64,
    now: i64,
) -> Result<bool, sqlx::Error> {
    let dedup_key = format!("HEAL_OBJECT:{object_id}");
    let existing: Option<(i64, i64, String)> = sqlx::query_as(
        "SELECT id, priority, status FROM background_jobs \
         WHERE dedup_key = ? AND status IN ('PENDING', 'RUNNING', 'WAITING_CAPACITY')",
    )
    .bind(&dedup_key)
    .fetch_optional(&mut **tx)
    .await?;

    if let Some((job_id, cur_prio, cur_status)) = existing {
        if priority < cur_prio {
            sqlx::query(
                "UPDATE background_jobs SET priority = ?, status = CASE WHEN status = 'RUNNING' THEN 'RUNNING' ELSE 'PENDING' END, \
                 run_after = ?, last_error = NULL WHERE id = ?",
            )
            .bind(priority)
            .bind(now)
            .bind(job_id)
            .execute(&mut **tx)
            .await?;
            return Ok(true);
        }
        if cur_status == "WAITING_CAPACITY" && priority <= cur_prio {
            // Keep WAITING_CAPACITY untouched until capacity changes.
            return Ok(false);
        }
        return Ok(false);
    }

    let res = sqlx::query(
        "INSERT OR IGNORE INTO background_jobs \
         (dedup_key, job_type, target_id, payload, status, priority, attempts, run_after, created_at) \
         VALUES (?, 'HEAL_OBJECT', ?, NULL, 'PENDING', ?, 0, ?, ?)",
    )
    .bind(dedup_key)
    .bind(object_id.to_string())
    .bind(priority)
    .bind(now)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn enqueue_delete_shard_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    payload: &DeleteRemoteShardPayload,
    run_after: i64,
    now: i64,
) -> Result<bool, sqlx::Error> {
    let dedup_key = format!("DELETE_REMOTE_SHARD:{}:{}", payload.account_id, payload.remote_path);
    let json = serde_json::to_string(payload).unwrap_or_else(|_| "{}".to_owned());
    let target_id = payload
        .shard_id
        .map(|s| s.to_string())
        .unwrap_or_else(|| payload.remote_path.clone());
    let res = sqlx::query(
        "INSERT OR IGNORE INTO background_jobs \
         (dedup_key, job_type, target_id, payload, status, priority, attempts, run_after, created_at) \
         VALUES (?, 'DELETE_REMOTE_SHARD', ?, ?, 'PENDING', 15, 0, ?, ?)",
    )
    .bind(dedup_key)
    .bind(target_id)
    .bind(json)
    .bind(run_after)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Evaluates an object's surviving readable shards (excluding `DEAD` and `SUSPENDED` accounts)
/// and updates its state + enqueues `HEAL_OBJECT` (P0 or P2) inside the given write transaction.
/// Returns `Some(0)` if P0 enqueued/degraded, `Some(2)` if P2, `Some(-1)` if `UNRECOVERABLE`, `None` if healthy/skipped.
pub async fn recompute_object_state_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    object_id: i64,
    now: i64,
    exclude_suspended_in_count: bool,
) -> Result<Option<i64>, sqlx::Error> {
    let obj: Option<(String, i64, i64, String)> = sqlx::query_as(
        "SELECT storage_mode, rs_k, rs_m, state FROM objects WHERE id = ?",
    )
    .bind(object_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((storage_mode, rs_k, rs_m, state)) = obj else {
        return Ok(None);
    };
    if matches!(state.as_str(), "UPLOADING" | "DELETING") {
        return Ok(None);
    }

    let surviving: i64 = if exclude_suspended_in_count {
        sqlx::query_scalar(
            "SELECT COUNT(DISTINCT s.shard_index) FROM object_shards s \
             JOIN accounts a ON a.id = s.account_id \
             WHERE s.object_id = ? AND s.state IN ('PRESENT', 'MIGRATING') \
             AND a.status NOT IN ('DEAD', 'SUSPENDED')",
        )
        .bind(object_id)
        .fetch_one(&mut **tx)
        .await?
    } else {
        sqlx::query_scalar(
            "SELECT COUNT(DISTINCT s.shard_index) FROM object_shards s \
             JOIN accounts a ON a.id = s.account_id \
             WHERE s.object_id = ? AND s.state IN ('PRESENT', 'MIGRATING') \
             AND a.status != 'DEAD'",
        )
        .bind(object_id)
        .fetch_one(&mut **tx)
        .await?
    };

    if storage_mode == "RS" {
        let total = rs_k + rs_m;
        if surviving < rs_k {
            sqlx::query("UPDATE objects SET state = 'UNRECOVERABLE', updated_at = ? WHERE id = ?")
                .bind(now)
                .bind(object_id)
                .execute(&mut **tx)
                .await?;
            return Ok(Some(-1));
        }
        if surviving == rs_k && rs_m > 0 {
            sqlx::query("UPDATE objects SET state = 'DEGRADED', updated_at = ? WHERE id = ?")
                .bind(now)
                .bind(object_id)
                .execute(&mut **tx)
                .await?;
            enqueue_heal_job_in_tx(tx, object_id, 0, now).await?;
            return Ok(Some(0));
        }
        if surviving < total {
            sqlx::query("UPDATE objects SET state = 'DEGRADED', updated_at = ? WHERE id = ?")
                .bind(now)
                .bind(object_id)
                .execute(&mut **tx)
                .await?;
            enqueue_heal_job_in_tx(tx, object_id, 2, now).await?;
            return Ok(Some(2));
        }
        sqlx::query("UPDATE objects SET state = 'COMMITTED', updated_at = ? WHERE id = ?")
            .bind(now)
            .bind(object_id)
            .execute(&mut **tx)
            .await?;
        Ok(None)
    } else {
        // MIRROR mode
        let active_tier_a: i64 = sqlx::query_scalar(
            "SELECT COUNT(DISTINCT a.provider_id) FROM accounts a \
             JOIN providers p ON p.id = a.provider_id \
             WHERE p.tier = 'A' AND p.status = 'ACTIVE' AND a.status IN ('ACTIVE', 'COOLDOWN')",
        )
        .fetch_one(&mut **tx)
        .await?;
        let desired = active_tier_a.max(1);
        if surviving == 0 {
            sqlx::query("UPDATE objects SET state = 'UNRECOVERABLE', updated_at = ? WHERE id = ?")
                .bind(now)
                .bind(object_id)
                .execute(&mut **tx)
                .await?;
            return Ok(Some(-1));
        }
        if surviving == 1 && desired > 1 {
            sqlx::query("UPDATE objects SET state = 'DEGRADED', updated_at = ? WHERE id = ?")
                .bind(now)
                .bind(object_id)
                .execute(&mut **tx)
                .await?;
            enqueue_heal_job_in_tx(tx, object_id, 0, now).await?;
            return Ok(Some(0));
        }
        if surviving < desired {
            sqlx::query("UPDATE objects SET state = 'DEGRADED', updated_at = ? WHERE id = ?")
                .bind(now)
                .bind(object_id)
                .execute(&mut **tx)
                .await?;
            enqueue_heal_job_in_tx(tx, object_id, 2, now).await?;
            return Ok(Some(2));
        }
        sqlx::query("UPDATE objects SET state = 'COMMITTED', updated_at = ? WHERE id = ?")
            .bind(now)
            .bind(object_id)
            .execute(&mut **tx)
            .await?;
        Ok(None)
    }
}

async fn mark_accounts_dead_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    account_ids: &[String],
    now: i64,
    report: &mut MarkDeadReport,
) -> Result<(), sqlx::Error> {
    let mut impacted: HashSet<i64> = HashSet::new();
    for acct_id in account_ids {
        let obj_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT object_id FROM object_shards \
             WHERE account_id = ? AND state IN ('PENDING', 'PRESENT', 'MIGRATING')",
        )
        .bind(acct_id)
        .fetch_all(&mut **tx)
        .await?;
        impacted.extend(obj_ids);

        let missing = sqlx::query(
            "UPDATE object_shards SET state = 'MISSING' \
             WHERE account_id = ? AND state IN ('PENDING', 'PRESENT', 'MIGRATING')",
        )
        .bind(acct_id)
        .execute(&mut **tx)
        .await?
        .rows_affected();
        report.missing_shards = report.missing_shards.saturating_add(missing);

        sqlx::query(
            "UPDATE accounts SET status = 'DEAD', quota_reserved_bytes = 0, managed_used_bytes = 0 \
             WHERE id = ?",
        )
        .bind(acct_id)
        .execute(&mut **tx)
        .await?;
        report.dead_accounts += 1;
    }

    let mut impacted_sorted: Vec<i64> = impacted.into_iter().collect();
    impacted_sorted.sort_unstable();
    for oid in impacted_sorted {
        match recompute_object_state_in_tx(tx, oid, now, true).await? {
            Some(-1) => report.objects_unrecoverable += 1,
            Some(0) => report.objects_degraded_p0 += 1,
            Some(2) => report.objects_degraded_p2 += 1,
            _ => {}
        }
    }
    Ok(())
}

pub async fn mark_account_dead(db: &Database, account_id: &str) -> Result<MarkDeadReport, MaintenanceError> {
    let now = unix_now();
    let mut tx = db.begin_write().await?;
    let exists: Option<i64> = sqlx::query_scalar("SELECT 1 FROM accounts WHERE id = ?")
        .bind(account_id)
        .fetch_optional(&mut *tx)
        .await?;
    if exists.is_none() {
        return Err(MaintenanceError::NotFound(format!("account '{account_id}'")));
    }

    let mut report = MarkDeadReport {
        target_id: account_id.to_owned(),
        ..Default::default()
    };
    mark_accounts_dead_in_tx(&mut tx, &[account_id.to_owned()], now, &mut report).await?;
    tx.commit().await?;
    tracing::warn!(
        account_id = %account_id,
        missing_shards = report.missing_shards,
        p0 = report.objects_degraded_p0,
        p2 = report.objects_degraded_p2,
        unrecoverable = report.objects_unrecoverable,
        "account marked DEAD"
    );
    Ok(report)
}

pub async fn mark_provider_dead(db: &Database, provider_id: &str) -> Result<MarkDeadReport, MaintenanceError> {
    let now = unix_now();
    let mut tx = db.begin_write().await?;
    let exists: Option<i64> = sqlx::query_scalar("SELECT 1 FROM providers WHERE id = ?")
        .bind(provider_id)
        .fetch_optional(&mut *tx)
        .await?;
    if exists.is_none() {
        return Err(MaintenanceError::NotFound(format!("provider '{provider_id}'")));
    }

    sqlx::query("UPDATE providers SET status = 'DEAD', updated_at = ? WHERE id = ?")
        .bind(now)
        .bind(provider_id)
        .execute(&mut *tx)
        .await?;
    let account_ids: Vec<String> = sqlx::query_scalar("SELECT id FROM accounts WHERE provider_id = ?")
        .bind(provider_id)
        .fetch_all(&mut *tx)
        .await?;

    let mut report = MarkDeadReport {
        target_id: provider_id.to_owned(),
        ..Default::default()
    };
    mark_accounts_dead_in_tx(&mut tx, &account_ids, now, &mut report).await?;
    tx.commit().await?;
    tracing::warn!(
        provider_id = %provider_id,
        dead_accounts = report.dead_accounts,
        missing_shards = report.missing_shards,
        p0 = report.objects_degraded_p0,
        p2 = report.objects_degraded_p2,
        unrecoverable = report.objects_unrecoverable,
        "provider marked DEAD"
    );
    Ok(report)
}

/// Non-destructive suspension: transitions `ACTIVE`/`COOLDOWN` -> `SUSPENDED` (NEVER `DEAD`, NEVER marks shards `MISSING`).
/// Enqueues preventive `HEAL_OBJECT` P0 ONLY for objects whose surviving readable shards dropped to `== rs_k` (or `== 1` for MIRROR).
pub async fn mark_account_suspended(
    db: &Database,
    account_id: &str,
    reason: &str,
) -> Result<SuspendReport, MaintenanceError> {
    let now = unix_now();
    let mut tx = db.begin_write().await?;
    let res = sqlx::query(
        "UPDATE accounts SET status = 'SUSPENDED' WHERE id = ? AND status IN ('ACTIVE', 'COOLDOWN')",
    )
    .bind(account_id)
    .execute(&mut *tx)
    .await?;
    let transitioned = res.rows_affected() > 0;

    let mut preventive = 0u64;
    if transitioned {
        let obj_ids: Vec<(i64, String, i64, i64)> = sqlx::query_as(
            "SELECT DISTINCT o.id, o.storage_mode, o.rs_k, o.rs_m \
             FROM objects o JOIN object_shards s ON s.object_id = o.id \
             WHERE s.account_id = ? AND s.state IN ('PRESENT', 'MIGRATING') \
             AND o.state NOT IN ('UPLOADING', 'DELETING')",
        )
        .bind(account_id)
        .fetch_all(&mut *tx)
        .await?;

        for (oid, storage_mode, rs_k, rs_m) in obj_ids {
            let readable: i64 = sqlx::query_scalar(
                "SELECT COUNT(DISTINCT s.shard_index) FROM object_shards s \
                 JOIN accounts a ON a.id = s.account_id \
                 WHERE s.object_id = ? AND s.state IN ('PRESENT', 'MIGRATING') \
                 AND a.status NOT IN ('DEAD', 'SUSPENDED')",
            )
            .bind(oid)
            .fetch_one(&mut *tx)
            .await?;
            let critical = if storage_mode == "RS" {
                readable == rs_k && rs_m > 0
            } else {
                readable == 1
            };
            if critical && enqueue_heal_job_in_tx(&mut tx, oid, 0, now).await? {
                preventive += 1;
            }
        }
    }
    tx.commit().await?;

    if transitioned {
        tracing::error!(
            account_id = %account_id,
            reason = %reason,
            preventive_heals_enqueued = preventive,
            "account SUSPENDED (non-destructive; inspect then mark-dead or repair)"
        );
    }
    Ok(SuspendReport {
        account_id: account_id.to_owned(),
        transitioned,
        preventive_heals_enqueued: preventive,
    })
}

pub async fn start_account_drain(db: &Database, account_id: &str) -> Result<DrainStartReport, MaintenanceError> {
    let now = unix_now();
    let mut tx = db.begin_write().await?;
    let status: Option<String> = sqlx::query_scalar("SELECT status FROM accounts WHERE id = ?")
        .bind(account_id)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(status) = status else {
        return Err(MaintenanceError::NotFound(format!("account '{account_id}'")));
    };
    if matches!(status.as_str(), "DEAD" | "RETIRED") {
        return Err(MaintenanceError::Conflict(format!(
            "cannot drain account '{account_id}' in status '{status}'"
        )));
    }
    sqlx::query("UPDATE accounts SET status = 'DRAINING' WHERE id = ?")
        .bind(account_id)
        .execute(&mut *tx)
        .await?;

    let dedup_key = format!("DRAIN_ACCOUNT:{account_id}");
    let res = sqlx::query(
        "INSERT OR IGNORE INTO background_jobs \
         (dedup_key, job_type, target_id, payload, status, priority, attempts, run_after, created_at) \
         VALUES (?, 'DRAIN_ACCOUNT', ?, NULL, 'PENDING', 5, 0, ?, ?)",
    )
    .bind(dedup_key)
    .bind(account_id)
    .bind(now)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    Ok(DrainStartReport {
        account_id: account_id.to_owned(),
        job_enqueued: res.rows_affected() > 0,
    })
}

/// Calls `remote_config.config_delete(rclone_remote)` ONLY when the account is `RETIRED`
/// and has 0 remaining `DELETE_REMOTE_SHARD` jobs targeting it.
pub async fn maybe_delete_retired_remote(ctx: &MaintenanceContext, account_id: &str) {
    let Some(rc) = &ctx.remote_config else {
        return;
    };
    let info: Option<(String, String)> = match sqlx::query_as(
        "SELECT status, rclone_remote FROM accounts WHERE id = ?",
    )
    .bind(account_id)
    .fetch_optional(ctx.db.read_pool())
    .await
    {
        Ok(v) => v,
        Err(_) => return,
    };
    let Some((status, rclone_remote)) = info else {
        return;
    };
    if status != "RETIRED" {
        return;
    }

    let prefix = format!("DELETE_REMOTE_SHARD:{account_id}:%");
    let remaining_gc: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM background_jobs \
         WHERE job_type = 'DELETE_REMOTE_SHARD' AND dedup_key LIKE ?",
    )
    .bind(prefix)
    .fetch_one(ctx.db.read_pool())
    .await
    .unwrap_or(1);
    if remaining_gc > 0 {
        return;
    }

    let remaining_shards: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM object_shards \
         WHERE account_id = ? AND state IN ('PENDING', 'PRESENT', 'MIGRATING', 'ORPHANED')",
    )
    .bind(account_id)
    .fetch_one(ctx.db.read_pool())
    .await
    .unwrap_or(1);
    if remaining_shards > 0 {
        return;
    }

    // Do not delete if another non-RETIRED account shares the same remote name.
    let shared: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM accounts WHERE rclone_remote = ? AND id != ? AND status != 'RETIRED'",
    )
    .bind(&rclone_remote)
    .bind(account_id)
    .fetch_one(ctx.db.read_pool())
    .await
    .unwrap_or(0);
    if shared > 0 {
        return;
    }

    match rc.config_delete(&rclone_remote).await {
        Ok(()) => {
            tracing::info!(account_id = %account_id, remote = %rclone_remote, "deleted retired remote from rclone-rcd after GC");
        }
        Err(e) => {
            tracing::warn!(account_id = %account_id, remote = %rclone_remote, error = %e, "failed to delete retired remote from rclone-rcd");
        }
    }
}

/// Parses a `[remote_name]` INI section from `rclone.conf`, returning `(remote_type, parameters)`.
pub fn parse_rclone_conf_section(content: &str, remote_name: &str) -> Option<(String, Value)> {
    let target_header = format!("[{remote_name}]");
    let mut in_section = false;
    let mut remote_type = None;
    let mut params = serde_json::Map::new();

    for raw in content.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            if in_section {
                break;
            }
            in_section = line == target_header;
            continue;
        }
        if !in_section {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            let key = k.trim();
            let val = v.trim();
            if key == "type" {
                remote_type = Some(val.to_owned());
            } else {
                params.insert(key.to_owned(), Value::String(val.to_owned()));
            }
        }
    }

    remote_type.map(|t| (t, Value::Object(params)))
}

pub async fn reload_config_and_hot_add(
    ctx: &MaintenanceContext,
    force_vault: bool,
) -> Result<ReloadReport, MaintenanceError> {
    let mut report = ReloadReport::default();
    let cfg_path = ctx
        .config_path
        .as_ref()
        .ok_or_else(|| MaintenanceError::Conflict("no config_path configured for reload".to_owned()))?;

    let mut new_cfg = AppConfig::load(cfg_path)?;

    // Reload htpasswd / DB_BACKUP_KEYS from Vault (if active) or htpasswd_file, and always purge Argon2 moka cache.
    if let Some(ref vault) = ctx.vault {
        match vault.read_internal_secrets().await {
            Ok(internal) => {
                if let Some(ref ht) = internal.restic_htpasswd {
                    let entries = parse_htpasswd(ht)?;
                    ctx.auth.reload(entries);
                    report.auth_reloaded = true;
                }
                if let Some(ref keys_spec) = internal.db_backup_keys {
                    let kr = BackupKeyRing::parse(keys_spec)?;
                    ctx.set_key_ring(Some(Arc::new(kr)));
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "failed to reload internal secrets from Vault");
                ctx.metrics.inc_vault_sync_errors();
            }
        }
    } else if let Some(ht_path) = &ctx.htpasswd_file
        && let Ok(content) = std::fs::read_to_string(ht_path)
        && !content.trim().is_empty()
    {
        let entries = parse_htpasswd(&content)?;
        ctx.auth.reload(entries);
        report.auth_reloaded = true;
    }
    ctx.auth.invalidate_cache();
    report.auth_cache_purged = true;

    if let Some(ref vault) = ctx.vault
        && let Some(ref rc) = ctx.remote_config
    {
        match reconcile_remotes_with_vault(
            vault,
            rc.as_ref(),
            &new_cfg.accounts,
            ctx.rclone_conf_path.as_deref(),
            force_vault,
        )
        .await
        {
            Ok(vr) => {
                tracing::info!(
                    created = vr.created.len(),
                    updated = vr.updated_from_vault.len(),
                    pushed = vr.pushed_to_vault.len(),
                    failed = vr.failed.len(),
                    force_vault,
                    "Vault remote reconciliation completed during reload"
                );
                for (r, err) in vr.failed {
                    report.failed_accounts.insert(r, format!("vault reconcile failed: {err}"));
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "Vault remote reconciliation failed during reload");
                ctx.metrics.inc_vault_sync_errors();
            }
        }
        if let Some(ref syncer) = ctx.vault_syncer {
            syncer
                .update_tracked_remotes(new_cfg.accounts.iter().map(|a| a.rclone_remote.clone()))
                .await;
        }
    }

    if let Some(limiter) = &ctx.limiter {
        limiter.sync_providers(&new_cfg.providers);
    }
    ctx.metrics
        .scrub_gc_dry_run
        .store(new_cfg.maintenance.scrub_gc_dry_run, Ordering::Release);

    let existing_accounts: HashSet<String> = sqlx::query_scalar("SELECT id FROM accounts")
        .fetch_all(ctx.db.read_pool())
        .await?
        .into_iter()
        .collect();

    let provider_tiers: BTreeMap<String, String> = new_cfg
        .providers
        .iter()
        .map(|p| (p.id.clone(), p.tier.clone()))
        .collect();

    let rclone_conf_content = ctx
        .rclone_conf_path
        .as_ref()
        .and_then(|p| std::fs::read_to_string(p).ok());

    let mut dump_cache: Option<Value> = None;
    if let Some(rc) = &ctx.remote_config {
        dump_cache = rc.config_dump().await.ok();
    }

    let mut kept_accounts: Vec<AccountConfig> = Vec::with_capacity(new_cfg.accounts.len());
    let mut newly_activated: Vec<(String, String)> = Vec::new(); // (account_id, tier)

    for acct in new_cfg.accounts.drain(..) {
        if existing_accounts.contains(&acct.id) {
            kept_accounts.push(acct);
            continue;
        }

        // Hot-Add path: optionally inject remote into rclone-rcd.
        let mut remote_type: Option<String> = None;
        if let Some(rc) = &ctx.remote_config {
            let exists_in_dump = dump_cache
                .as_ref()
                .and_then(|v| v.as_object())
                .and_then(|m| m.get(&acct.rclone_remote));
            if let Some(entry) = exists_in_dump {
                remote_type = entry.get("type").and_then(|t| t.as_str()).map(str::to_owned);
            }
            if (exists_in_dump.is_none() || (force_vault && ctx.vault.is_none()))
                && let Some(ref conf) = rclone_conf_content
                && let Some((rtype, params)) = parse_rclone_conf_section(conf, &acct.rclone_remote)
            {
                let res = if exists_in_dump.is_some() && force_vault {
                    rc.config_update(&acct.rclone_remote, params).await
                } else {
                    rc.config_create(&acct.rclone_remote, &rtype, params).await
                };
                if let Err(e) = res {
                    report.failed_accounts.insert(acct.id.clone(), format!("config_create failed: {e}"));
                    continue;
                }
                remote_type = Some(rtype);
            }
        }

        // Blocking connectivity test before activating the new account.
        let acct_ref = AccountRef {
            id: acct.id.clone(),
            provider_id: acct.provider_id.clone(),
            rclone_remote: acct.rclone_remote.clone(),
            rclone_base_path: acct.rclone_base_path.clone(),
        };
        if let Err(e) = ctx.storage.mkdir(&acct_ref, "").await {
            tracing::warn!(account_id = %acct.id, error = %e, "hot-add connectivity test failed; skipping activation");
            report.failed_accounts.insert(acct.id.clone(), format!("connectivity check failed: {e}"));
            continue;
        }

        // On Google Drive, sequentially pre-create the 256 hex shard folders to avoid duplicate folder IDs.
        if remote_type.as_deref() == Some("drive") {
            let mut failed_drive = None;
            for repo_id in new_cfg.repositories.keys() {
                for b in 0u8..=255u8 {
                    let dir = format!("{repo_id}/shards/{b:02x}");
                    if let Err(e) = ctx.storage.mkdir(&acct_ref, &dir).await {
                        failed_drive = Some(format!("drive mkdir {dir} failed: {e}"));
                        break;
                    }
                }
                if failed_drive.is_some() {
                    break;
                }
            }
            if let Some(err) = failed_drive {
                report.failed_accounts.insert(acct.id.clone(), err);
                continue;
            }
        }

        let tier = provider_tiers.get(&acct.provider_id).cloned().unwrap_or_else(|| "B".to_owned());
        newly_activated.push((acct.id.clone(), tier));
        report.activated_accounts.push(acct.id.clone());
        kept_accounts.push(acct);
    }

    new_cfg.accounts = kept_accounts;
    reconcile_config(&ctx.db, &new_cfg).await?;
    {
        let mut guard = ctx.config.write().unwrap_or_else(|e| e.into_inner());
        *guard = new_cfg;
    }

    let now = unix_now();
    let mut tx = ctx.db.begin_write().await?;
    let woken = sqlx::query(
        "UPDATE background_jobs SET status = 'PENDING', run_after = ?, last_error = NULL \
         WHERE status = 'WAITING_CAPACITY' AND job_type IN ('HEAL_OBJECT', 'DRAIN_ACCOUNT')",
    )
    .bind(now)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    report.woken_jobs = woken;

    for (acct_id, tier) in &newly_activated {
        if tier == "A" {
            let dedup_key = format!("SYNC_TIER_A_MIRROR:{acct_id}");
            let res = sqlx::query(
                "INSERT OR IGNORE INTO background_jobs \
                 (dedup_key, job_type, target_id, payload, status, priority, attempts, run_after, created_at) \
                 VALUES (?, 'SYNC_TIER_A_MIRROR', ?, NULL, 'PENDING', 8, 0, ?, ?)",
            )
            .bind(dedup_key)
            .bind(acct_id)
            .bind(now)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            report.mirror_sync_jobs += res.rows_affected();
        }
    }
    tx.commit().await?;

    Ok(report)
}

#[allow(dead_code)]
fn _assert_path_ref(_p: &Path) {}

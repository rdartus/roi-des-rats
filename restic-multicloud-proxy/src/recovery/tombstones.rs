use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::AppConfig;
use crate::db::sqlite::{Database, unix_now};
use crate::error::{ProxyError, ProxyResult};
use crate::recovery::{STATE_PROBE_TIMEOUT, resolve_state_provider_accounts};
use crate::storage::{AccountRef, StorageBackend, StorageError};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TombstoneEntry {
    pub ts: i64,
    pub repo: String,
    pub file_type: String,
    pub object_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlushTombstonePayload {
    pub account_id: String,
    pub provider_id: String,
    pub rclone_remote: String,
    #[serde(default)]
    pub rclone_base_path: String,
    pub remote_path: String,
    pub entry: TombstoneEntry,
}

impl FlushTombstonePayload {
    pub fn account_ref(&self) -> AccountRef {
        AccountRef {
            id: self.account_id.clone(),
            provider_id: self.provider_id.clone(),
            rclone_remote: self.rclone_remote.clone(),
            rclone_base_path: self.rclone_base_path.clone(),
        }
    }
}

struct TempFileGuard(PathBuf);
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub fn tombstone_remote_path(repo: &str, ts: i64, id: &Uuid) -> String {
    format!("_system/tombstones/{repo}/{ts}_{id}.log")
}

pub fn parse_tombstone_filename_ts(name: &str) -> Option<i64> {
    let stem = name.strip_suffix(".log")?;
    let (ts_str, _uuid) = stem.split_once('_')?;
    ts_str.parse::<i64>().ok()
}

pub struct TombstoneManager {
    db: Database,
    storage: Arc<dyn StorageBackend>,
    config: Arc<RwLock<AppConfig>>,
    staging_dir: PathBuf,
}

impl TombstoneManager {
    pub fn new(
        db: Database,
        storage: Arc<dyn StorageBackend>,
        config: Arc<RwLock<AppConfig>>,
        staging_dir: PathBuf,
    ) -> Self {
        Self { db, storage, config, staging_dir }
    }

    fn current_config(&self) -> AppConfig {
        self.config.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Flushes a deletion tombstone synchronously to all reachable `recovery.state_providers` (Tier A)
    /// BEFORE returning `200 OK` to Restic.
    /// - Never called for `locks`.
    /// - If `>= 1` state provider accepts the upload, returns `Ok(())` and enqueues `FLUSH_TOMBSTONES`
    ///   for any provider that failed transiently.
    /// - If `0` state providers accept the upload (when `>= 1` was active), returns `503 Service Unavailable`.
    pub async fn record_delete_sync(
        &self,
        repo: &str,
        file_type: &str,
        object_name: &str,
    ) -> ProxyResult<()> {
        if file_type == "locks" {
            return Ok(());
        }

        let cfg = self.current_config();
        let state_accounts = resolve_state_provider_accounts(&cfg, Some(&self.db)).await;
        if state_accounts.is_empty() {
            return Ok(());
        }

        let now = unix_now();
        let entry = TombstoneEntry {
            ts: now,
            repo: repo.to_owned(),
            file_type: file_type.to_owned(),
            object_name: object_name.to_owned(),
        };
        let remote_path = tombstone_remote_path(repo, now, &Uuid::new_v4());

        tokio::fs::create_dir_all(&self.staging_dir).await?;
        let local_path = self.staging_dir.join(format!("tombstone-{}.log", Uuid::new_v4()));
        let _guard = TempFileGuard(local_path.clone());
        let mut line = serde_json::to_string(&entry)
            .map_err(|e| ProxyError::Internal(format!("serialize tombstone: {e}")))?;
        line.push('\n');
        tokio::fs::write(&local_path, line.as_bytes()).await?;

        let storage = Arc::clone(&self.storage);
        let lp = local_path.clone();
        let rp = remote_path.clone();
        let results = join_all(state_accounts.iter().map(|acct| {
            let st = Arc::clone(&storage);
            let a = acct.clone();
            let lp = lp.clone();
            let rp = rp.clone();
            async move {
                let res = tokio::time::timeout(STATE_PROBE_TIMEOUT, st.put_file(&a, &lp, &rp)).await;
                (a, res)
            }
        }))
        .await;

        let mut successes = 0usize;
        let mut failed: Vec<(AccountRef, String)> = Vec::new();
        for (acct, res) in results {
            match res {
                Ok(Ok(())) => successes += 1,
                Ok(Err(e)) => failed.push((acct, e.to_string())),
                Err(_) => failed.push((acct, "tombstone upload timed out".to_owned())),
            }
        }

        if successes == 0 {
            let errs = failed
                .iter()
                .map(|(a, e)| format!("{}: {e}", a.provider_id))
                .collect::<Vec<_>>()
                .join("; ");
            return Err(ProxyError::ServiceUnavailable(format!(
                "failed to flush tombstone to any Tier A state provider ({errs})"
            )));
        }

        if !failed.is_empty()
            && let Ok(mut tx) = self.db.begin_write().await
        {
            for (acct, err) in failed {
                tracing::warn!(
                    provider_id = %acct.provider_id,
                    account_id = %acct.id,
                    error = %err,
                    "tombstone sync failed for one Tier A; enqueueing FLUSH_TOMBSTONES"
                );
                let payload = FlushTombstonePayload {
                    account_id: acct.id.clone(),
                    provider_id: acct.provider_id.clone(),
                    rclone_remote: acct.rclone_remote.clone(),
                    rclone_base_path: acct.rclone_base_path.clone(),
                    remote_path: remote_path.clone(),
                    entry: entry.clone(),
                };
                let dedup_key = format!("FLUSH_TOMBSTONES:{}:{remote_path}", acct.id);
                let payload_json = serde_json::to_string(&payload).unwrap_or_else(|_| "{}".to_owned());
                let _ = sqlx::query(
                    "INSERT OR IGNORE INTO background_jobs \
                     (dedup_key, job_type, target_id, payload, status, priority, attempts, run_after, created_at) \
                     VALUES (?, 'FLUSH_TOMBSTONES', ?, ?, 'PENDING', 5, 0, ?, ?)",
                )
                .bind(dedup_key)
                .bind(&acct.id)
                .bind(payload_json)
                .bind(now + 5)
                .bind(now)
                .execute(&mut *tx)
                .await;
            }
            let _ = tx.commit().await;
        }

        Ok(())
    }
}

/// Uploads a single `FLUSH_TOMBSTONES` job payload. Returns `Ok(())` on success.
pub async fn flush_single_tombstone_job(
    storage: &dyn StorageBackend,
    staging_dir: &Path,
    payload: &FlushTombstonePayload,
) -> Result<(), StorageError> {
    tokio::fs::create_dir_all(staging_dir).await?;
    let local_path = staging_dir.join(format!("tombstone-flush-{}.log", Uuid::new_v4()));
    let _guard = TempFileGuard(local_path.clone());
    let mut line = serde_json::to_string(&payload.entry)
        .map_err(|e| StorageError::Backend(format!("serialize tombstone: {e}")))?;
    line.push('\n');
    tokio::fs::write(&local_path, line.as_bytes()).await?;
    storage.put_file(&payload.account_ref(), &local_path, &payload.remote_path).await
}

/// Flushes all pending `FLUSH_TOMBSTONES` jobs (best-effort, bounded by `timeout`).
pub async fn flush_pending_tombstone_jobs(
    db: &Database,
    storage: &dyn StorageBackend,
    staging_dir: &Path,
    timeout: Duration,
) -> usize {
    let deadline = tokio::time::Instant::now() + timeout;
    let rows: Vec<(i64, Option<String>)> = match sqlx::query_as(
        "SELECT id, payload FROM background_jobs \
         WHERE job_type = 'FLUSH_TOMBSTONES' AND status IN ('PENDING', 'RUNNING') \
         ORDER BY priority ASC, id ASC",
    )
    .fetch_all(db.read_pool())
    .await
    {
        Ok(r) => r,
        Err(_) => return 0,
    };

    let mut flushed = 0usize;
    for (job_id, payload_opt) in rows {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        let Some(p_str) = payload_opt else { continue; };
        let Ok(payload) = serde_json::from_str::<FlushTombstonePayload>(&p_str) else { continue; };
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(rem, flush_single_tombstone_job(storage, staging_dir, &payload)).await {
            Ok(Ok(())) => {
                if let Ok(mut tx) = db.begin_write().await {
                    let _ = sqlx::query("DELETE FROM background_jobs WHERE id = ?")
                        .bind(job_id)
                        .execute(&mut *tx)
                        .await;
                    let _ = tx.commit().await;
                }
                flushed += 1;
            }
            Ok(Err(e)) => {
                tracing::debug!(job_id, error = %e, "flush tombstone job failed");
            }
            Err(_) => break,
        }
    }
    flushed
}

/// Collects the union of tombstones with `ts >= min_ts_inclusive` across all reachable `state_accounts`
/// (in parallel, 15 s best-effort timeout per provider).
pub async fn collect_tombstones_since(
    storage: Arc<dyn StorageBackend>,
    state_accounts: &[AccountRef],
    repo_ids: &[String],
    staging_dir: &Path,
    min_ts_inclusive: i64,
) -> HashSet<(String, String, String)> {
    let _ = tokio::fs::create_dir_all(staging_dir).await;
    let mut union: HashSet<(String, String, String)> = HashSet::new();

    for repo_id in repo_ids {
        let dir = format!("_system/tombstones/{repo_id}");
        let futs = state_accounts.iter().map(|acct| {
            let st = Arc::clone(&storage);
            let a = acct.clone();
            let dir = dir.clone();
            let staging = staging_dir.to_path_buf();
            async move {
                let mut found: Vec<(String, String, String)> = Vec::new();
                let entries = match tokio::time::timeout(STATE_PROBE_TIMEOUT, st.list_dir(&a, &dir)).await {
                    Ok(Ok(e)) => e,
                    Ok(Err(StorageError::NotFound(_))) => return found,
                    Ok(Err(e)) => {
                        tracing::warn!(provider_id = %a.provider_id, dir = %dir, error = %e, "tombstone list failed (best-effort skip)");
                        return found;
                    }
                    Err(_) => {
                        tracing::warn!(provider_id = %a.provider_id, dir = %dir, "tombstone list timed out (best-effort skip)");
                        return found;
                    }
                };

                for ent in entries {
                    let Some(file_ts) = parse_tombstone_filename_ts(&ent.name) else { continue; };
                    // Inclusive comparison prevents same-second race with T0 captured before VACUUM INTO.
                    if file_ts < min_ts_inclusive {
                        continue;
                    }
                    let rpath = format!("{dir}/{}", ent.name);
                    let tmp = staging.join(format!("tomb-dl-{}.log", Uuid::new_v4()));
                    let _guard = TempFileGuard(tmp.clone());
                    let dl = tokio::time::timeout(STATE_PROBE_TIMEOUT, st.get_file(&a, &rpath, &tmp)).await;
                    if let Ok(Ok(())) = dl
                        && let Ok(text) = tokio::fs::read_to_string(&tmp).await
                    {
                        for line in text.lines() {
                            let line = line.trim();
                            if line.is_empty() {
                                continue;
                            }
                            if let Ok(t) = serde_json::from_str::<TombstoneEntry>(line)
                                && t.ts >= min_ts_inclusive
                            {
                                found.push((t.repo, t.file_type, t.object_name));
                            }
                        }
                    }
                }
                found
            }
        });

        for partial in join_all(futs).await {
            union.extend(partial);
        }
    }

    union
}

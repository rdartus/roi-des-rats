use std::path::Path;

use anyhow::Context;
use serde_json::json;

use crate::db::sqlite::{Database, unix_now};
use crate::engine::cache::DiskLruCache;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    pub orphaned_shards: u64,
    pub enqueued_delete_jobs: u64,
    pub cleaned_uploading_objects: u64,
    pub restored_migrating_shards: u64,
    pub released_expired_jobs: u64,
    pub purged_staging_entries: u64,
    pub reindexed_lru_files: usize,
    pub reindexed_lru_bytes: u64,
}

#[derive(Debug, sqlx::FromRow)]
struct PendingShardRow {
    shard_id: i64,
    account_id: String,
    provider_id: String,
    rclone_remote: String,
    rclone_base_path: String,
    remote_path: String,
    size_bytes: i64,
}

/// Cleans up dirty state left by a previous crash (`SIGKILL` / OOM) before marking `/readyz = 200`.
/// Order matters:
/// 1. Enqueue `DELETE_REMOTE_SHARD` jobs with self-sufficient JSON payloads BEFORE `ON DELETE CASCADE`.
/// 2. Transition `PENDING` shards -> `ORPHANED`.
/// 3. Delete aborted `UPLOADING` objects.
/// 4. Restore interrupted `MIGRATING` shards -> `PRESENT` (after step 2 so unique partial indexes cannot conflict).
/// 5. Release expired `RUNNING` background jobs.
/// 6. Recompute `accounts.quota_reserved_bytes` from remaining `PENDING` shards.
/// 7. Purge contents of `staging_dir` (preserving the mount point itself) and reindex `DiskLruCache`.
pub async fn recover_dirty_state(
    db: &Database,
    staging_dir: &Path,
    cache: &DiskLruCache,
) -> anyhow::Result<RecoveryReport> {
    let now = unix_now();
    let mut report = RecoveryReport::default();

    let mut tx = db.begin_write().await.context("begin recovery transaction")?;

    let pending_shards = sqlx::query_as::<_, PendingShardRow>(
        "SELECT s.id AS shard_id, s.account_id, s.provider_id, a.rclone_remote, a.rclone_base_path, \
         s.remote_path, s.size_bytes \
         FROM object_shards s JOIN accounts a ON a.id = s.account_id \
         WHERE s.state = 'PENDING'",
    )
    .fetch_all(&mut *tx)
    .await
    .context("query PENDING shards")?;

    for s in &pending_shards {
        let dedup_key = format!("DELETE_REMOTE_SHARD:{}:{}", s.account_id, s.remote_path);
        let payload = json!({
            "shard_id": s.shard_id,
            "account_id": s.account_id,
            "provider_id": s.provider_id,
            "rclone_remote": s.rclone_remote,
            "rclone_base_path": s.rclone_base_path,
            "remote_path": s.remote_path,
            "size_bytes": s.size_bytes
        })
        .to_string();
        let res = sqlx::query(
            "INSERT OR IGNORE INTO background_jobs \
             (dedup_key, job_type, target_id, payload, status, priority, attempts, run_after, created_at) \
             VALUES (?, 'DELETE_REMOTE_SHARD', ?, ?, 'PENDING', 20, 0, ?, ?)",
        )
        .bind(dedup_key)
        .bind(s.shard_id.to_string())
        .bind(payload)
        .bind(now + 10)
        .bind(now)
        .execute(&mut *tx)
        .await
        .context("enqueue DELETE_REMOTE_SHARD job")?;
        report.enqueued_delete_jobs = report.enqueued_delete_jobs.saturating_add(res.rows_affected());
    }

    report.orphaned_shards = sqlx::query("UPDATE object_shards SET state = 'ORPHANED' WHERE state = 'PENDING'")
        .execute(&mut *tx)
        .await
        .context("mark PENDING shards ORPHANED")?
        .rows_affected();

    report.cleaned_uploading_objects = sqlx::query("DELETE FROM objects WHERE state = 'UPLOADING'")
        .execute(&mut *tx)
        .await
        .context("delete UPLOADING objects")?
        .rows_affected();

    report.restored_migrating_shards = sqlx::query("UPDATE object_shards SET state = 'PRESENT' WHERE state = 'MIGRATING'")
        .execute(&mut *tx)
        .await
        .context("restore MIGRATING shards")?
        .rows_affected();

    report.released_expired_jobs = sqlx::query(
        "UPDATE background_jobs SET status = 'PENDING', locked_until = NULL \
         WHERE status = 'RUNNING' AND (locked_until IS NULL OR locked_until < ?)",
    )
    .bind(now)
    .execute(&mut *tx)
    .await
    .context("release expired background jobs")?
    .rows_affected();

    sqlx::query(
        "UPDATE accounts SET quota_reserved_bytes = COALESCE(\
            (SELECT SUM(s.size_bytes) FROM object_shards s WHERE s.account_id = accounts.id AND s.state = 'PENDING'),\
            0\
         )",
    )
    .execute(&mut *tx)
    .await
    .context("recalculate quota_reserved_bytes")?;

    tx.commit().await.context("commit recovery transaction")?;

    std::fs::create_dir_all(staging_dir)
        .with_context(|| format!("ensure staging dir {}", staging_dir.display()))?;
    for entry in std::fs::read_dir(staging_dir)
        .with_context(|| format!("read staging dir {}", staging_dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            std::fs::remove_dir_all(&path)
                .with_context(|| format!("remove stale staging dir {}", path.display()))?;
        } else {
            std::fs::remove_file(&path)
                .with_context(|| format!("remove stale staging file {}", path.display()))?;
        }
        report.purged_staging_entries = report.purged_staging_entries.saturating_add(1);
    }

    let (files, bytes) = cache.reindex().context("reindex LRU cache")?;
    report.reindexed_lru_files = files;
    report.reindexed_lru_bytes = bytes;

    Ok(report)
}

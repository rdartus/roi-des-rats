use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use serde::Serialize;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::db::sqlite::{CandidateAccountRow, Database, RepoRow, ShardWithAccountRow, unix_now};
use crate::engine::codec::ShardRole;
use crate::engine::placement::{
    metadata_remote_path, pick_failover_account, shard_remote_path,
};
use crate::engine::quotas::{
    QuotaPolicy, UsageDelta, max_quota_ratio, read_quota_ratio, record_usage_in_tx,
};
use crate::maintenance::{
    DeleteRemoteShardPayload, MaintenanceContext, MaintenanceError, enqueue_delete_shard_in_tx,
    recompute_object_state_in_tx,
};
use crate::storage::{AccountRef, StorageError};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum HealOutcome {
    Completed,
    ThrottledByQuota,
    WaitingCapacity,
    AbortedDeleting,
    RetryableError(String),
}

struct StagingGuard(PathBuf);
impl Drop for StagingGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, sqlx::FromRow)]
struct HealObjectRow {
    id: i64,
    repo_id: String,
    file_type: String,
    object_name: String,
    sha256: String,
    size_bytes: i64,
    storage_mode: String,
    rs_k: i64,
    rs_m: i64,
    shard_size_bytes: i64,
    state: String,
}

#[derive(Debug, sqlx::FromRow)]
struct HealShardRow {
    id: i64,
    shard_index: i64,
    shard_role: String,
    provider_id: String,
    provider_tier: String,
    account_id: String,
    account_status: String,
    rclone_remote: String,
    rclone_base_path: String,
    remote_path: String,
    sha256: String,
    size_bytes: i64,
    state: String,
    quota_reset_day: i64,
}

impl HealShardRow {
    fn to_shard_with_account(&self) -> ShardWithAccountRow {
        ShardWithAccountRow {
            shard_id: self.id,
            shard_index: self.shard_index,
            shard_role: self.shard_role.clone(),
            remote_path: self.remote_path.clone(),
            sha256: self.sha256.clone(),
            size_bytes: self.size_bytes,
            state: self.state.clone(),
            account_id: self.account_id.clone(),
            provider_id: self.provider_id.clone(),
            rclone_remote: self.rclone_remote.clone(),
            rclone_base_path: self.rclone_base_path.clone(),
            quota_reset_day: self.quota_reset_day,
        }
    }
}

struct UploadedShard {
    index: usize,
    role: ShardRole,
    dst: CandidateAccountRow,
    remote_path: String,
    sha256: String,
    size_bytes: i64,
    was_suspended_shard_id: Option<i64>,
}

async fn finish_job(db: &Database, job_id: i64) -> Result<(), sqlx::Error> {
    let mut tx = db.begin_write().await?;
    sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
    tx.commit().await
}

async fn mark_waiting_capacity(db: &Database, job_id: i64, reason: &str) -> Result<(), sqlx::Error> {
    let mut tx = db.begin_write().await?;
    sqlx::query(
        "UPDATE background_jobs SET status = 'WAITING_CAPACITY', locked_until = NULL, last_error = ? WHERE id = ?",
    )
    .bind(reason)
    .bind(job_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

async fn defer_throttled(db: &Database, job_id: i64, run_after: i64, reason: &str) -> Result<(), sqlx::Error> {
    let mut tx = db.begin_write().await?;
    // Strictly do NOT increment `attempts` when throttled by quota cap.
    sqlx::query(
        "UPDATE background_jobs SET status = 'PENDING', run_after = ?, locked_until = NULL, last_error = ? WHERE id = ?",
    )
    .bind(run_after)
    .bind(reason)
    .bind(job_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

async fn load_heal_shards(db: &Database, object_id: i64) -> Result<Vec<HealShardRow>, sqlx::Error> {
    sqlx::query_as::<_, HealShardRow>(
        "SELECT s.id, s.shard_index, s.shard_role, s.provider_id, p.tier AS provider_tier, \
         s.account_id, a.status AS account_status, a.rclone_remote, a.rclone_base_path, \
         s.remote_path, s.sha256, s.size_bytes, s.state, a.quota_reset_day \
         FROM object_shards s \
         JOIN accounts a ON a.id = s.account_id \
         JOIN providers p ON p.id = s.provider_id \
         WHERE s.object_id = ? AND s.state IN ('PRESENT', 'MIGRATING', 'MISSING', 'CORRUPT') \
         ORDER BY s.shard_index ASC, s.id ASC",
    )
    .bind(object_id)
    .fetch_all(db.read_pool())
    .await
}

pub async fn heal_object(
    ctx: &MaintenanceContext,
    object_id: i64,
    job_id: i64,
    priority: i64,
) -> Result<HealOutcome, MaintenanceError> {
    let cfg = ctx.current_config();
    let now = unix_now();

    let obj: Option<HealObjectRow> = sqlx::query_as(
        "SELECT id, repo_id, file_type, object_name, sha256, size_bytes, storage_mode, \
         rs_k, rs_m, shard_size_bytes, state FROM objects WHERE id = ?",
    )
    .bind(object_id)
    .fetch_optional(ctx.db.read_pool())
    .await?;
    let Some(obj) = obj else {
        finish_job(&ctx.db, job_id).await?;
        return Ok(HealOutcome::Completed);
    };
    if obj.state == "DELETING" || obj.state == "UPLOADING" {
        finish_job(&ctx.db, job_id).await?;
        return Ok(HealOutcome::AbortedDeleting);
    }

    let Some(repo) = ctx.db.get_repository(&obj.repo_id).await? else {
        finish_job(&ctx.db, job_id).await?;
        return Ok(HealOutcome::Completed);
    };

    let all_shards = load_heal_shards(&ctx.db, object_id).await?;
    if obj.storage_mode == "RS" {
        heal_rs_object(ctx, &cfg, &repo, &obj, &all_shards, job_id, priority, now).await
    } else {
        heal_mirror_object(ctx, &cfg, &obj, &all_shards, job_id, priority, now).await
    }
}

#[allow(clippy::too_many_arguments)]
async fn heal_rs_object(
    ctx: &MaintenanceContext,
    cfg: &crate::config::AppConfig,
    repo: &RepoRow,
    obj: &HealObjectRow,
    all_shards: &[HealShardRow],
    job_id: i64,
    priority: i64,
    now: i64,
) -> Result<HealOutcome, MaintenanceError> {
    let k = usize::try_from(obj.rs_k).unwrap_or(1);
    let m = usize::try_from(obj.rs_m).unwrap_or(0);
    let total = k + m;
    let shard_size = usize::try_from(obj.shard_size_bytes).unwrap_or(2);
    let shard_size_i64 = obj.shard_size_bytes;

    // Readable PRESENT/MIGRATING shards on non-DEAD, non-SUSPENDED accounts.
    let mut readable_by_idx: BTreeMap<usize, &HealShardRow> = BTreeMap::new();
    let mut suspended_by_idx: BTreeMap<usize, &HealShardRow> = BTreeMap::new();
    let mut prev_tier_by_idx: HashMap<usize, &str> = HashMap::new();
    let mut corrupt_accounts_by_idx: HashMap<usize, HashSet<String>> = HashMap::new();

    for s in all_shards {
        let Ok(idx) = usize::try_from(s.shard_index) else { continue; };
        prev_tier_by_idx.entry(idx).or_insert(s.provider_tier.as_str());
        match s.state.as_str() {
            "PRESENT" | "MIGRATING" => {
                if !matches!(s.account_status.as_str(), "DEAD" | "SUSPENDED") {
                    readable_by_idx.entry(idx).or_insert(s);
                } else if s.account_status == "SUSPENDED" {
                    suspended_by_idx.entry(idx).or_insert(s);
                }
            }
            "CORRUPT" => {
                corrupt_accounts_by_idx.entry(idx).or_default().insert(s.account_id.clone());
            }
            _ => {}
        }
    }

    let missing_indices: Vec<usize> = (0..total).filter(|i| !readable_by_idx.contains_key(i)).collect();
    if missing_indices.is_empty() {
        let mut tx = ctx.db.begin_write().await?;
        let _ = recompute_object_state_in_tx(&mut tx, obj.id, now, true).await?;
        sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(HealOutcome::Completed);
    }

    if readable_by_idx.len() < k {
        let mut tx = ctx.db.begin_write().await?;
        sqlx::query("UPDATE objects SET state = 'UNRECOVERABLE', updated_at = ? WHERE id = ?")
            .bind(now)
            .bind(obj.id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(HealOutcome::Completed);
    }

    let normal_policy = QuotaPolicy::from_config(cfg);
    let p2_cap = cfg.quotas.heal_p2_budget_cap;
    let p2_policy = QuotaPolicy {
        soft_limit_ratio: cfg.quotas.soft_limit_ratio.min(p2_cap),
        hard_limit_ratio: p2_cap,
        emergency_restore_mode: false,
    };

    // Priority 2 quota cap check (reserves 85% -> 95% for Restic backups and P0 healing).
    if priority >= 2 {
        let read_ids: Vec<String> = readable_by_idx.values().map(|s| s.account_id.clone()).collect();
        let usage_map = ctx.db.list_accounts_usage_map(&read_ids).await?;
        let unthrottled_reads = readable_by_idx
            .values()
            .filter(|s| {
                if ctx.cache.get_path(&s.sha256).is_some() {
                    return true;
                }
                usage_map
                    .get(&s.account_id)
                    .is_none_or(|c| read_quota_ratio(c, shard_size_i64) < p2_cap)
            })
            .count();
        if unthrottled_reads < k {
            ctx.metrics.heal_throttled_by_quota.fetch_add(1, Ordering::AcqRel);
            defer_throttled(&ctx.db, job_id, now + 60, "throttled by heal_p2_budget_cap (read)").await?;
            return Ok(HealOutcome::ThrottledByQuota);
        }
    }

    let candidates = ctx.db.list_active_candidates().await?;
    let mut used_providers: HashSet<String> = readable_by_idx
        .values()
        .map(|s| s.provider_id.clone())
        .collect();
    let mut current_tier_a = readable_by_idx
        .values()
        .filter(|s| s.provider_tier == "A")
        .count();

    let active_policy = if priority >= 2 { &p2_policy } else { &normal_policy };
    let mut assignments: Vec<(usize, CandidateAccountRow)> = Vec::new();
    let mut throttled_on_write = false;

    for &idx in &missing_indices {
        let role = if idx < k { ShardRole::Data } else { ShardRole::Parity };
        let prev_was_a = prev_tier_by_idx.get(&idx).copied() == Some("A");
        let want_a = prev_was_a
            || (role == ShardRole::Parity && repo.prefer_parity_on_tier_a != 0)
            || (current_tier_a < repo.primary_min_tier_a.max(0) as usize);
        let prefer_tier = if want_a { Some("A") } else { None };
        let excluded = corrupt_accounts_by_idx.get(&idx).cloned().unwrap_or_default();

        // Soft preference: avoid the exact account that had bitrot; fall back if no other provider exists.
        let picked = pick_failover_account(
            &candidates,
            &used_providers,
            &excluded,
            shard_size_i64,
            prefer_tier,
            None,
            false,
            active_policy,
        )
        .or_else(|| {
            if !excluded.is_empty() {
                pick_failover_account(
                    &candidates,
                    &used_providers,
                    &HashSet::new(),
                    shard_size_i64,
                    prefer_tier,
                    None,
                    false,
                    active_policy,
                )
            } else {
                None
            }
        });

        let Some(dst) = picked else {
            if priority >= 2 {
                // Distinguish quota throttling from true missing capacity.
                let would_fit_normal = pick_failover_account(
                    &candidates,
                    &used_providers,
                    &HashSet::new(),
                    shard_size_i64,
                    prefer_tier,
                    None,
                    false,
                    &normal_policy,
                )
                .is_some();
                if would_fit_normal {
                    throttled_on_write = true;
                    break;
                }
            }
            continue;
        };

        used_providers.insert(dst.provider_id.clone());
        if dst.tier == "A" {
            current_tier_a += 1;
        }
        assignments.push((idx, dst));
    }

    if throttled_on_write && assignments.is_empty() {
        ctx.metrics.heal_throttled_by_quota.fetch_add(1, Ordering::AcqRel);
        defer_throttled(&ctx.db, job_id, now + 60, "throttled by heal_p2_budget_cap (write)").await?;
        return Ok(HealOutcome::ThrottledByQuota);
    }

    if assignments.is_empty() {
        mark_waiting_capacity(&ctx.db, job_id, "no eligible provider outside used_providers").await?;
        return Ok(HealOutcome::WaitingCapacity);
    }

    // Fetch >= k verified surviving shards (prefer unthrottled when P2).
    let mut surviving_data: Vec<(usize, Vec<u8>)> = Vec::new();
    let mut surviving_parity: Vec<(usize, Vec<u8>)> = Vec::new();
    let mut sidecar_err = None;

    for (&idx, sh) in &readable_by_idx {
        if surviving_data.len() + surviving_parity.len() >= k {
            break;
        }
        let sref = sh.to_shard_with_account();
        let path = match ctx.reader.fetch_shard_to_lru(&sref).await {
            Ok(p) => p,
            Err(e) => {
                if e.to_ascii_lowercase().contains("sidecar unavailable") {
                    sidecar_err = Some(e);
                    break;
                }
                tracing::warn!(object_id = obj.id, shard_index = idx, error = %e, "healer failed to fetch surviving shard");
                continue;
            }
        };
        let bytes = match tokio::fs::read(&path).await {
            Ok(b) if b.len() == shard_size && hex::encode(Sha256::digest(&b)) == sh.sha256 => b,
            _ => {
                ctx.cache.remove(&sh.sha256).await;
                continue;
            }
        };
        if idx < k {
            surviving_data.push((idx, bytes));
        } else if idx - k < m {
            surviving_parity.push((idx - k, bytes));
        }
    }

    if let Some(e) = sidecar_err {
        return Ok(HealOutcome::RetryableError(format!("sidecar unavailable: {e}")));
    }
    if surviving_data.len() + surviving_parity.len() < k {
        return Ok(HealOutcome::RetryableError(format!(
            "healer fetched only {} surviving shards (need {k})",
            surviving_data.len() + surviving_parity.len()
        )));
    }

    // Reconstruct all k + m shards using the shared RS Semaphore.
    ctx.metrics.rs_decode_count.fetch_add(1, Ordering::Relaxed);
    let all_reconstructed = ctx
        .codec
        .reconstruct_all_shards(k, m, shard_size, surviving_data, surviving_parity)
        .await
        .map_err(|e| MaintenanceError::Other(anyhow::anyhow!("RS reconstruct failed: {e}")))?;

    // Verify full reconstructed object SHA-256 before uploading any healed shard.
    let mut obj_hasher = Sha256::new();
    let mut remaining = obj.size_bytes.max(0) as usize;
    for data_shard in all_reconstructed.iter().take(k) {
        if remaining == 0 {
            break;
        }
        let take = remaining.min(data_shard.len());
        obj_hasher.update(&data_shard[..take]);
        remaining -= take;
    }
    let actual_obj_sha = hex::encode(obj_hasher.finalize());
    if actual_obj_sha != obj.sha256 {
        return Err(MaintenanceError::Other(anyhow::anyhow!(
            "healer reconstructed object {} SHA-256 mismatch: expected {}, got {actual_obj_sha}",
            obj.id,
            obj.sha256
        )));
    }

    let work_dir = cfg.cache.staging_dir.join(format!("heal-{}-{}", obj.id, Uuid::new_v4()));
    std::fs::create_dir_all(&work_dir).map_err(|e| MaintenanceError::Other(e.into()))?;
    let _guard = StagingGuard(work_dir.clone());

    let mut uploaded: Vec<UploadedShard> = Vec::new();
    for (idx, dst) in assignments {
        let role = if idx < k { ShardRole::Data } else { ShardRole::Parity };
        let bytes = &all_reconstructed[idx];
        let shard_sha = hex::encode(Sha256::digest(bytes));
        let remote_path = shard_remote_path(&obj.repo_id, &obj.object_name, k, m, idx, obj.size_bytes as u64, &shard_sha);
        let local_path = work_dir.join(format!("s{idx}.shard"));
        if let Err(e) = tokio::fs::write(&local_path, bytes).await {
            return Ok(HealOutcome::RetryableError(format!("write healed shard: {e}")));
        }

        let dst_ref: AccountRef = (&dst).into();
        match ctx.storage.put_file(&dst_ref, &local_path, &remote_path).await {
            Ok(()) => {
                uploaded.push(UploadedShard {
                    index: idx,
                    role,
                    dst,
                    remote_path,
                    sha256: shard_sha,
                    size_bytes: bytes.len() as i64,
                    was_suspended_shard_id: suspended_by_idx.get(&idx).map(|s| s.id),
                });
            }
            Err(StorageError::SidecarUnavailable(msg)) => {
                // Best-effort cleanup of already uploaded shards.
                for u in &uploaded {
                    let uref: AccountRef = (&u.dst).into();
                    let _ = ctx.storage.delete_file(&uref, &u.remote_path).await;
                }
                return Ok(HealOutcome::RetryableError(format!("sidecar unavailable: {msg}")));
            }
            Err(e) => {
                tracing::warn!(object_id = obj.id, shard_index = idx, dst = %dst.id, error = %e, "healer upload failed");
            }
        }
    }

    if uploaded.is_empty() {
        return Ok(HealOutcome::RetryableError("all healer uploads failed".to_owned()));
    }

    // Final commit with anti-race DELETE vs HEAL verification.
    let cnow = unix_now();
    let mut tx = ctx.db.begin_write().await?;
    let cur_state: Option<String> = sqlx::query_scalar("SELECT state FROM objects WHERE id = ?")
        .bind(obj.id)
        .fetch_optional(&mut *tx)
        .await?;

    if !matches!(cur_state.as_deref(), Some("COMMITTED" | "DEGRADED" | "UNRECOVERABLE")) {
        // Object was deleted or transitioned to DELETING while we uploaded: enqueue GC for newly uploaded shards!
        for u in &uploaded {
            let payload = DeleteRemoteShardPayload {
                shard_id: None,
                object_id: None,
                account_id: u.dst.id.clone(),
                provider_id: u.dst.provider_id.clone(),
                rclone_remote: u.dst.rclone_remote.clone(),
                rclone_base_path: u.dst.rclone_base_path.clone(),
                remote_path: u.remote_path.clone(),
                size_bytes: u.size_bytes,
                quota_reset_day: u.dst.quota_reset_day,
                source: Some("heal_abort_deleting".to_owned()),
            };
            enqueue_delete_shard_in_tx(&mut tx, &payload, cnow, cnow).await?;
        }
        sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(HealOutcome::AbortedDeleting);
    }

    for u in &uploaded {
        // If this index had a PRESENT shard on a SUSPENDED account (preventive P0 heal),
        // transition it to ORPHANED BEFORE inserting the new PRESENT shard to satisfy unique indexes.
        if let Some(susp_id) = u.was_suspended_shard_id {
            sqlx::query("UPDATE object_shards SET state = 'ORPHANED' WHERE id = ? AND state = 'PRESENT'")
                .bind(susp_id)
                .execute(&mut *tx)
                .await?;
        }
        // Also clear any SUSPENDED shard sitting on the same provider_id if present.
        sqlx::query(
            "UPDATE object_shards SET state = 'ORPHANED' \
             WHERE object_id = ? AND provider_id = ? AND state = 'PRESENT' \
             AND account_id IN (SELECT id FROM accounts WHERE status = 'SUSPENDED')",
        )
        .bind(obj.id)
        .bind(&u.dst.provider_id)
        .execute(&mut *tx)
        .await?;

        // Delete stale MISSING/CORRUPT rows for this shard index.
        sqlx::query(
            "DELETE FROM object_shards WHERE object_id = ? AND shard_index = ? AND state IN ('MISSING', 'CORRUPT')",
        )
        .bind(obj.id)
        .bind(u.index as i64)
        .execute(&mut *tx)
        .await?;

        // Cancel any pending DELETE_REMOTE_SHARD targeting this exact (account_id, remote_path)
        // so bitrot repair overwriting the same path never deletes the fresh shard.
        let del_dedup = format!("DELETE_REMOTE_SHARD:{}:{}", u.dst.id, u.remote_path);
        sqlx::query(
            "DELETE FROM background_jobs WHERE job_type = 'DELETE_REMOTE_SHARD' AND dedup_key = ? AND status = 'PENDING'",
        )
        .bind(del_dedup)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, \
             remote_path, sha256, size_bytes, state, last_verified_at, last_hash_verified_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PRESENT', ?, ?)",
        )
        .bind(obj.id)
        .bind(u.index as i64)
        .bind(u.role.as_str())
        .bind(&u.dst.provider_id)
        .bind(&u.dst.id)
        .bind(&u.remote_path)
        .bind(&u.sha256)
        .bind(u.size_bytes)
        .bind(cnow)
        .bind(cnow)
        .execute(&mut *tx)
        .await?;

        sqlx::query("UPDATE accounts SET managed_used_bytes = managed_used_bytes + ? WHERE id = ?")
            .bind(u.size_bytes)
            .bind(&u.dst.id)
            .execute(&mut *tx)
            .await?;
        record_usage_in_tx(
            &mut tx,
            &u.dst.id,
            u.dst.quota_reset_day,
            cnow,
            UsageDelta {
                bytes_uploaded: u.size_bytes,
                bytes_downloaded: 0,
                ops_class_a: 1,
                ops_class_b: 0,
            },
        )
        .await?;
    }

    let readable_after: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT s.shard_index) FROM object_shards s \
         JOIN accounts a ON a.id = s.account_id \
         WHERE s.object_id = ? AND s.state IN ('PRESENT', 'MIGRATING') \
         AND a.status NOT IN ('DEAD', 'SUSPENDED')",
    )
    .bind(obj.id)
    .fetch_one(&mut *tx)
    .await?;

    let fully_healed = readable_after >= (total as i64);
    let outcome = if fully_healed {
        sqlx::query("UPDATE objects SET state = 'COMMITTED', updated_at = ? WHERE id = ?")
            .bind(cnow)
            .bind(obj.id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
        HealOutcome::Completed
    } else if throttled_on_write {
        sqlx::query("UPDATE objects SET state = 'DEGRADED', updated_at = ? WHERE id = ?")
            .bind(cnow)
            .bind(obj.id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE background_jobs SET status = 'PENDING', run_after = ?, locked_until = NULL, \
             last_error = 'partially healed; throttled by heal_p2_budget_cap' WHERE id = ?",
        )
        .bind(cnow + 60)
        .bind(job_id)
        .execute(&mut *tx)
        .await?;
        ctx.metrics.heal_throttled_by_quota.fetch_add(1, Ordering::AcqRel);
        HealOutcome::ThrottledByQuota
    } else {
        sqlx::query("UPDATE objects SET state = 'DEGRADED', updated_at = ? WHERE id = ?")
            .bind(cnow)
            .bind(obj.id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE background_jobs SET status = 'WAITING_CAPACITY', locked_until = NULL, \
             last_error = 'partially healed; awaiting capacity' WHERE id = ?",
        )
        .bind(job_id)
        .execute(&mut *tx)
        .await?;
        HealOutcome::WaitingCapacity
    };
    tx.commit().await?;
    ctx.metrics.mark_db_dirty();

    let _ = max_quota_ratio;
    Ok(outcome)
}

async fn heal_mirror_object(
    ctx: &MaintenanceContext,
    cfg: &crate::config::AppConfig,
    obj: &HealObjectRow,
    all_shards: &[HealShardRow],
    job_id: i64,
    priority: i64,
    now: i64,
) -> Result<HealOutcome, MaintenanceError> {
    let readable: Vec<&HealShardRow> = all_shards
        .iter()
        .filter(|s| {
            matches!(s.state.as_str(), "PRESENT" | "MIGRATING")
                && !matches!(s.account_status.as_str(), "DEAD" | "SUSPENDED")
        })
        .collect();
    let Some(src_shard) = readable.first().copied() else {
        let mut tx = ctx.db.begin_write().await?;
        sqlx::query("UPDATE objects SET state = 'UNRECOVERABLE', updated_at = ? WHERE id = ?")
            .bind(now)
            .bind(obj.id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(HealOutcome::Completed);
    };

    let candidates = ctx.db.list_active_candidates().await?;
    let has_tier_a = candidates.iter().any(|c| c.tier == "A");
    let target_tier = if has_tier_a { "A" } else { "B" };

    let used_providers: HashSet<String> = readable.iter().map(|s| s.provider_id.clone()).collect();
    let missing_targets: Vec<CandidateAccountRow> = candidates
        .iter()
        .filter(|c| c.tier == target_tier && !used_providers.contains(&c.provider_id))
        .cloned()
        .collect();

    if missing_targets.is_empty() {
        let mut tx = ctx.db.begin_write().await?;
        sqlx::query("UPDATE objects SET state = 'COMMITTED', updated_at = ? WHERE id = ?")
            .bind(now)
            .bind(obj.id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(HealOutcome::Completed);
    }

    let normal_policy = QuotaPolicy::from_config(cfg);
    let p2_policy = QuotaPolicy {
        soft_limit_ratio: cfg.quotas.soft_limit_ratio.min(cfg.quotas.heal_p2_budget_cap),
        hard_limit_ratio: cfg.quotas.heal_p2_budget_cap,
        emergency_restore_mode: false,
    };
    let policy = if priority >= 2 { &p2_policy } else { &normal_policy };

    let src_path = ctx
        .reader
        .fetch_shard_to_lru(&src_shard.to_shard_with_account())
        .await
        .map_err(|e| MaintenanceError::Other(anyhow::anyhow!("fetch mirror replica failed: {e}")))?;
    let is_meta = obj.file_type != "data";
    let remote_path = if is_meta {
        metadata_remote_path(&obj.repo_id, &obj.file_type, &obj.object_name)
    } else {
        shard_remote_path(&obj.repo_id, &obj.object_name, 1, 0, 0, obj.size_bytes as u64, &obj.sha256)
    };

    let mut chosen: Vec<CandidateAccountRow> = Vec::new();
    let mut blocked = used_providers;
    while let Some(dst) = pick_failover_account(
        &candidates,
        &blocked,
        &HashSet::new(),
        obj.size_bytes,
        Some(target_tier),
        Some(target_tier),
        is_meta,
        policy,
    ) {
        blocked.insert(dst.provider_id.clone());
        chosen.push(dst);
    }

    if chosen.is_empty() {
        if priority >= 2 {
            ctx.metrics.heal_throttled_by_quota.fetch_add(1, Ordering::AcqRel);
            defer_throttled(&ctx.db, job_id, now + 60, "mirror heal throttled by heal_p2_budget_cap").await?;
            return Ok(HealOutcome::ThrottledByQuota);
        }
        mark_waiting_capacity(&ctx.db, job_id, "no eligible mirror provider").await?;
        return Ok(HealOutcome::WaitingCapacity);
    }

    let mut uploaded: Vec<CandidateAccountRow> = Vec::new();
    for dst in chosen {
        let dst_ref: AccountRef = (&dst).into();
        if let Err(e) = ctx.storage.put_file(&dst_ref, &src_path, &remote_path).await {
            if matches!(e, StorageError::SidecarUnavailable(_)) {
                return Ok(HealOutcome::RetryableError(e.to_string()));
            }
            tracing::warn!(object_id = obj.id, dst = %dst.id, error = %e, "mirror heal upload failed");
            continue;
        }
        uploaded.push(dst);
    }

    if uploaded.is_empty() {
        return Ok(HealOutcome::RetryableError("all mirror heal uploads failed".to_owned()));
    }

    let cnow = unix_now();
    let mut tx = ctx.db.begin_write().await?;
    let cur_state: Option<String> = sqlx::query_scalar("SELECT state FROM objects WHERE id = ?")
        .bind(obj.id)
        .fetch_optional(&mut *tx)
        .await?;
    if !matches!(cur_state.as_deref(), Some("COMMITTED" | "DEGRADED" | "UNRECOVERABLE")) {
        for dst in &uploaded {
            let payload = DeleteRemoteShardPayload {
                shard_id: None,
                object_id: None,
                account_id: dst.id.clone(),
                provider_id: dst.provider_id.clone(),
                rclone_remote: dst.rclone_remote.clone(),
                rclone_base_path: dst.rclone_base_path.clone(),
                remote_path: remote_path.clone(),
                size_bytes: obj.size_bytes,
                quota_reset_day: dst.quota_reset_day,
                source: Some("heal_abort_deleting".to_owned()),
            };
            enqueue_delete_shard_in_tx(&mut tx, &payload, cnow, cnow).await?;
        }
        sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(HealOutcome::AbortedDeleting);
    }

    let next_idx_base: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(shard_index) + 1, 0) FROM object_shards WHERE object_id = ?",
    )
    .bind(obj.id)
    .fetch_one(&mut *tx)
    .await?;

    for (offset, dst) in uploaded.iter().enumerate() {
        sqlx::query(
            "DELETE FROM object_shards WHERE object_id = ? AND provider_id = ? AND state IN ('MISSING', 'CORRUPT')",
        )
        .bind(obj.id)
        .bind(&dst.provider_id)
        .execute(&mut *tx)
        .await?;

        let del_dedup = format!("DELETE_REMOTE_SHARD:{}:{}", dst.id, remote_path);
        sqlx::query(
            "DELETE FROM background_jobs WHERE job_type = 'DELETE_REMOTE_SHARD' AND dedup_key = ? AND status = 'PENDING'",
        )
        .bind(del_dedup)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT OR IGNORE INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, \
             remote_path, sha256, size_bytes, state, last_verified_at, last_hash_verified_at) \
             VALUES (?, ?, 'REPLICA', ?, ?, ?, ?, ?, 'PRESENT', ?, ?)",
        )
        .bind(obj.id)
        .bind(next_idx_base + offset as i64)
        .bind(&dst.provider_id)
        .bind(&dst.id)
        .bind(&remote_path)
        .bind(&obj.sha256)
        .bind(obj.size_bytes)
        .bind(cnow)
        .bind(cnow)
        .execute(&mut *tx)
        .await?;

        sqlx::query("UPDATE accounts SET managed_used_bytes = managed_used_bytes + ? WHERE id = ?")
            .bind(obj.size_bytes)
            .bind(&dst.id)
            .execute(&mut *tx)
            .await?;
        record_usage_in_tx(
            &mut tx,
            &dst.id,
            dst.quota_reset_day,
            cnow,
            UsageDelta {
                bytes_uploaded: obj.size_bytes,
                bytes_downloaded: 0,
                ops_class_a: 1,
                ops_class_b: 0,
            },
        )
        .await?;
    }

    let _ = recompute_object_state_in_tx(&mut tx, obj.id, cnow, true).await?;
    sqlx::query("DELETE FROM background_jobs WHERE id = ?").bind(job_id).execute(&mut *tx).await?;
    tx.commit().await?;
    ctx.metrics.mark_db_dirty();
    Ok(HealOutcome::Completed)
}

/// Copies every `MIRROR` object missing a replica on `target_account_id`'s provider
/// from an existing readable `PRESENT` replica.
pub async fn sync_tier_a_mirror(
    ctx: &MaintenanceContext,
    target_account_id: &str,
) -> Result<u64, MaintenanceError> {
    let Some(dst) = ctx.db.get_account(target_account_id).await? else {
        return Ok(0);
    };
    if dst.status != "ACTIVE" || dst.tier != "A" {
        return Ok(0);
    }

    let objects: Vec<HealObjectRow> = sqlx::query_as(
        "SELECT o.id, o.repo_id, o.file_type, o.object_name, o.sha256, o.size_bytes, o.storage_mode, \
         o.rs_k, o.rs_m, o.shard_size_bytes, o.state \
         FROM objects o \
         WHERE o.storage_mode = 'MIRROR' AND o.state IN ('COMMITTED', 'DEGRADED') \
         AND NOT EXISTS ( \
             SELECT 1 FROM object_shards s \
             WHERE s.object_id = o.id AND s.provider_id = ? AND s.state IN ('PRESENT', 'PENDING', 'MIGRATING') \
         )",
    )
    .bind(&dst.provider_id)
    .fetch_all(ctx.db.read_pool())
    .await?;

    let mut synced = 0u64;
    let dst_ref: AccountRef = (&dst).into();
    for obj in objects {
        let shards = load_heal_shards(&ctx.db, obj.id).await?;
        let Some(src) = shards.iter().find(|s| {
            matches!(s.state.as_str(), "PRESENT" | "MIGRATING")
                && !matches!(s.account_status.as_str(), "DEAD" | "SUSPENDED")
        }) else {
            continue;
        };

        let src_path = match ctx.reader.fetch_shard_to_lru(&src.to_shard_with_account()).await {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(object_id = obj.id, error = %e, "sync_tier_a_mirror fetch failed");
                continue;
            }
        };

        let remote_path = if obj.file_type != "data" {
            metadata_remote_path(&obj.repo_id, &obj.file_type, &obj.object_name)
        } else {
            shard_remote_path(&obj.repo_id, &obj.object_name, 1, 0, 0, obj.size_bytes as u64, &obj.sha256)
        };

        if let Err(e) = ctx.storage.put_file(&dst_ref, &src_path, &remote_path).await {
            if matches!(e, StorageError::SidecarUnavailable(_)) {
                return Err(MaintenanceError::Other(e.into()));
            }
            tracing::warn!(object_id = obj.id, dst = %dst.id, error = %e, "sync_tier_a_mirror upload failed");
            continue;
        }

        let now = unix_now();
        let mut tx = ctx.db.begin_write().await?;
        let cur_state: Option<String> = sqlx::query_scalar("SELECT state FROM objects WHERE id = ?")
            .bind(obj.id)
            .fetch_optional(&mut *tx)
            .await?;
        if !matches!(cur_state.as_deref(), Some("COMMITTED" | "DEGRADED")) {
            let payload = DeleteRemoteShardPayload {
                shard_id: None,
                object_id: None,
                account_id: dst.id.clone(),
                provider_id: dst.provider_id.clone(),
                rclone_remote: dst.rclone_remote.clone(),
                rclone_base_path: dst.rclone_base_path.clone(),
                remote_path,
                size_bytes: obj.size_bytes,
                quota_reset_day: dst.quota_reset_day,
                source: Some("sync_abort_deleting".to_owned()),
            };
            enqueue_delete_shard_in_tx(&mut tx, &payload, now, now).await?;
            tx.commit().await?;
            continue;
        }

        let next_idx: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(shard_index) + 1, 0) FROM object_shards WHERE object_id = ?",
        )
        .bind(obj.id)
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT OR IGNORE INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, \
             remote_path, sha256, size_bytes, state, last_verified_at, last_hash_verified_at) \
             VALUES (?, ?, 'REPLICA', ?, ?, ?, ?, ?, 'PRESENT', ?, ?)",
        )
        .bind(obj.id)
        .bind(next_idx)
        .bind(&dst.provider_id)
        .bind(&dst.id)
        .bind(&remote_path)
        .bind(&obj.sha256)
        .bind(obj.size_bytes)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE accounts SET managed_used_bytes = managed_used_bytes + ? WHERE id = ?")
            .bind(obj.size_bytes)
            .bind(&dst.id)
            .execute(&mut *tx)
            .await?;
        record_usage_in_tx(
            &mut tx,
            &dst.id,
            dst.quota_reset_day,
            now,
            UsageDelta {
                bytes_uploaded: obj.size_bytes,
                bytes_downloaded: 0,
                ops_class_a: 1,
                ops_class_b: 0,
            },
        )
        .await?;
        let _ = recompute_object_state_in_tx(&mut tx, obj.id, now, true).await?;
        tx.commit().await?;
        synced += 1;
    }

    Ok(synced)
}

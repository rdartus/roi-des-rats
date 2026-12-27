use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::http::StatusCode;
use dashmap::DashMap;
use futures_util::StreamExt;
use futures_util::future::join_all;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use crate::db::sqlite::{Database, ObjectRow, ShardWithAccountRow, unix_now};
use crate::engine::codec::{RsCodec, ShardRole};
use crate::engine::placement::{
    PlacementError, metadata_remote_path, plan_data_placement, plan_metadata_placement, shard_remote_path,
};
use crate::error::{ProxyError, ProxyResult};
use crate::storage::{AccountRef, StorageBackend};

struct StagingDirGuard(PathBuf);
impl Drop for StagingDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct CancelShardInfo {
    account_id: String,
    account_ref: AccountRef,
    remote_path: String,
    size_bytes: i64,
}

struct UploadCancelGuard {
    armed: bool,
    db: Database,
    storage: Arc<dyn StorageBackend>,
    obj_id: i64,
    was_unrecoverable: bool,
    shards: Vec<CancelShardInfo>,
}

impl UploadCancelGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for UploadCancelGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let db = self.db.clone();
        let storage = Arc::clone(&self.storage);
        let obj_id = self.obj_id;
        let was_unrecoverable = self.was_unrecoverable;
        let shards = std::mem::take(&mut self.shards);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                for s in &shards {
                    let _ = storage.delete_file(&s.account_ref, &s.remote_path).await;
                }
                if let Ok(mut tx) = db.begin_write().await {
                    for s in &shards {
                        let _ = sqlx::query(
                            "UPDATE accounts SET quota_reserved_bytes = MAX(0, quota_reserved_bytes - ?) WHERE id = ?",
                        )
                        .bind(s.size_bytes)
                        .bind(&s.account_id)
                        .execute(&mut *tx)
                        .await;
                    }
                    if was_unrecoverable {
                        let _ = sqlx::query("DELETE FROM object_shards WHERE object_id = ? AND state = 'PENDING'")
                            .bind(obj_id)
                            .execute(&mut *tx)
                            .await;
                        let _ = sqlx::query("UPDATE objects SET state = 'UNRECOVERABLE', updated_at = ? WHERE id = ?")
                            .bind(unix_now())
                            .bind(obj_id)
                            .execute(&mut *tx)
                            .await;
                    } else {
                        let _ = sqlx::query("DELETE FROM objects WHERE id = ? AND state = 'UPLOADING'")
                            .bind(obj_id)
                            .execute(&mut *tx)
                            .await;
                    }
                    let _ = tx.commit().await;
                }
            });
        }
    }
}

struct PreparedShard {
    index: usize,
    role: ShardRole,
    provider_id: String,
    account_id: String,
    account_ref: AccountRef,
    local_path: PathBuf,
    remote_path: String,
    sha256: String,
    size_bytes: u64,
}

pub struct ObjectWriter {
    db: Database,
    storage: Arc<dyn StorageBackend>,
    codec: RsCodec,
    staging_dir: PathBuf,
    max_upload_bytes: u64,
    in_flight_writes: Arc<DashMap<String, ()>>,
}

impl ObjectWriter {
    pub fn new(
        db: Database,
        storage: Arc<dyn StorageBackend>,
        codec: RsCodec,
        staging_dir: PathBuf,
        max_upload_bytes: u64,
    ) -> Self {
        Self {
            db,
            storage,
            codec,
            staging_dir,
            max_upload_bytes,
            in_flight_writes: Arc::new(DashMap::new()),
        }
    }

    pub async fn put_object(
        &self,
        repo: &str,
        ft: &str,
        name: &str,
        body: Body,
        is_config: bool,
    ) -> ProxyResult<StatusCode> {
        let repo_row = self.db.get_repository(repo).await?.ok_or(ProxyError::NotFound)?;

        let lock_key = format!("{repo}/{ft}/{name}");
        if self.in_flight_writes.insert(lock_key.clone(), ()).is_some() {
            return Err(ProxyError::ServiceUnavailable("concurrent upload in progress".to_owned()));
        }
        let in_flight = Arc::clone(&self.in_flight_writes);
        let _write_guard = scopeguard::guard(lock_key, move |k| {
            in_flight.remove(&k);
        });

        let work_dir = self.staging_dir.join(format!("put-{}", Uuid::new_v4()));
        tokio::fs::create_dir_all(&work_dir).await?;
        let _dir_guard = StagingDirGuard(work_dir.clone());
        let raw_path = work_dir.join("raw");

        let (size, sha) = stream_body_to_file(&raw_path, body, self.max_upload_bytes).await?;
        if !is_config && sha != name {
            return Err(ProxyError::BadRequest("SHA-256 mismatch".to_owned()));
        }

        // Fast pre-check before RS encoding to avoid wasted CPU on idempotent retries / conflicts.
        if let Some(existing) = self.find_object(repo, ft, name).await?
            && let Some(status) = check_existing_state(&existing, &sha, is_config)?
        {
            return Ok(status);
        }

        let candidates = self.db.list_active_candidates().await?;
        let plan = if ft == "data" {
            plan_data_placement(&repo_row, size, &candidates)
        } else {
            plan_metadata_placement(size, &candidates)
        }
        .map_err(|e| match e {
            PlacementError::InsufficientCapacity(m) => ProxyError::ServiceUnavailable(m),
            PlacementError::InvalidPolicy(m) => ProxyError::Internal(m),
        })?;

        let prepared: Vec<PreparedShard> = if plan.storage_mode == "RS" {
            let (_shard_sz, encoded) = self
                .codec
                .encode_file_to_shards(&raw_path, size, plan.rs_k, plan.rs_m, &work_dir)
                .await
                .map_err(|e| ProxyError::Internal(format!("RS encode failed: {e}")))?;

            if encoded.len() != plan.targets.len() {
                return Err(ProxyError::Internal("encoded shard count mismatch".to_owned()));
            }
            encoded
                .into_iter()
                .zip(plan.targets.iter())
                .map(|(enc, tgt)| {
                    let remote_path = shard_remote_path(repo, name, plan.rs_k, plan.rs_m, enc.index, size, &enc.sha256);
                    PreparedShard {
                        index: enc.index,
                        role: tgt.role,
                        provider_id: tgt.account.provider_id.clone(),
                        account_id: tgt.account.id.clone(),
                        account_ref: (&tgt.account).into(),
                        local_path: enc.local_path,
                        remote_path,
                        sha256: enc.sha256,
                        size_bytes: enc.size_bytes,
                    }
                })
                .collect()
        } else {
            plan.targets
                .iter()
                .map(|tgt| {
                    let remote_path = if ft == "data" {
                        shard_remote_path(repo, name, 1, 0, 0, size, &sha)
                    } else {
                        metadata_remote_path(repo, ft, name)
                    };
                    PreparedShard {
                        index: tgt.shard_index,
                        role: tgt.role,
                        provider_id: tgt.account.provider_id.clone(),
                        account_id: tgt.account.id.clone(),
                        account_ref: (&tgt.account).into(),
                        local_path: raw_path.clone(),
                        remote_path,
                        sha256: sha.clone(),
                        size_bytes: size,
                    }
                })
                .collect()
        };

        let now = unix_now();
        let sz_i64 = size as i64;
        let shard_sz_i64 = plan.shard_size as i64;
        let rs_k_i64 = plan.rs_k as i64;
        let rs_m_i64 = plan.rs_m as i64;
        let used_fb_i64 = i64::from(plan.used_fallback_rs);

        // Phase 1: BEGIN IMMEDIATE transaction registering UPLOADING object + PENDING shards + quota reservations.
        let (obj_id, was_unrecoverable, shard_ids) = {
            let mut tx = self.db.begin_write().await?;
            let existing = sqlx::query_as::<_, ObjectRow>(
                "SELECT id, sha256, size_bytes, storage_mode, used_fallback_rs, rs_k, rs_m, shard_size_bytes, state \
                 FROM objects WHERE repo_id = ? AND file_type = ? AND object_name = ?",
            )
            .bind(repo)
            .bind(ft)
            .bind(name)
            .fetch_optional(&mut *tx)
            .await?;

            let (obj_id, was_unrecoverable) = if let Some(o) = existing {
                if let Some(status) = check_existing_state(&o, &sha, is_config)? {
                    return Ok(status);
                }
                // State is guaranteed to be UNRECOVERABLE here.
                let old_present: Vec<(String, i64)> = sqlx::query_as(
                    "SELECT account_id, size_bytes FROM object_shards WHERE object_id = ? AND state = 'PRESENT'",
                )
                .bind(o.id)
                .fetch_all(&mut *tx)
                .await?;
                for (acct_id, old_sz) in old_present {
                    sqlx::query("UPDATE accounts SET managed_used_bytes = MAX(0, managed_used_bytes - ?) WHERE id = ?")
                        .bind(old_sz)
                        .bind(acct_id)
                        .execute(&mut *tx)
                        .await?;
                }
                sqlx::query("DELETE FROM object_shards WHERE object_id = ?")
                    .bind(o.id)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query(
                    "UPDATE objects SET sha256 = ?, size_bytes = ?, storage_mode = ?, used_fallback_rs = ?, \
                     rs_k = ?, rs_m = ?, shard_size_bytes = ?, state = 'UPLOADING', updated_at = ? WHERE id = ?",
                )
                .bind(&sha)
                .bind(sz_i64)
                .bind(plan.storage_mode)
                .bind(used_fb_i64)
                .bind(rs_k_i64)
                .bind(rs_m_i64)
                .bind(shard_sz_i64)
                .bind(now)
                .bind(o.id)
                .execute(&mut *tx)
                .await?;
                (o.id, true)
            } else {
                let id = sqlx::query(
                    "INSERT INTO objects (repo_id, file_type, object_name, sha256, size_bytes, storage_mode, \
                     used_fallback_rs, rs_k, rs_m, shard_size_bytes, state, created_at, updated_at) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'UPLOADING', ?, ?)",
                )
                .bind(repo)
                .bind(ft)
                .bind(name)
                .bind(&sha)
                .bind(sz_i64)
                .bind(plan.storage_mode)
                .bind(used_fb_i64)
                .bind(rs_k_i64)
                .bind(rs_m_i64)
                .bind(shard_sz_i64)
                .bind(now)
                .bind(now)
                .execute(&mut *tx)
                .await?
                .last_insert_rowid();
                (id, false)
            };

            let mut sids = Vec::with_capacity(prepared.len());
            for s in &prepared {
                let sid = sqlx::query(
                    "INSERT INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, \
                     remote_path, sha256, size_bytes, state) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PENDING')",
                )
                .bind(obj_id)
                .bind(s.index as i64)
                .bind(s.role.as_str())
                .bind(&s.provider_id)
                .bind(&s.account_id)
                .bind(&s.remote_path)
                .bind(&s.sha256)
                .bind(s.size_bytes as i64)
                .execute(&mut *tx)
                .await?
                .last_insert_rowid();
                sqlx::query("UPDATE accounts SET quota_reserved_bytes = quota_reserved_bytes + ? WHERE id = ?")
                    .bind(s.size_bytes as i64)
                    .bind(&s.account_id)
                    .execute(&mut *tx)
                    .await?;
                sids.push(sid);
            }
            tx.commit().await?;
            (obj_id, was_unrecoverable, sids)
        };

        // Arm cancellation guard so client aborts mid-upload release quota reservations and remove UPLOADING rows.
        let mut cancel_guard = UploadCancelGuard {
            armed: true,
            db: self.db.clone(),
            storage: Arc::clone(&self.storage),
            obj_id,
            was_unrecoverable,
            shards: prepared
                .iter()
                .map(|s| CancelShardInfo {
                    account_id: s.account_id.clone(),
                    account_ref: s.account_ref.clone(),
                    remote_path: s.remote_path.clone(),
                    size_bytes: s.size_bytes as i64,
                })
                .collect(),
        };

        // Upload all shards/replicas concurrently.
        let storage = Arc::clone(&self.storage);
        let upload_futs = prepared.iter().map(|s| {
            let st = Arc::clone(&storage);
            let acc = s.account_ref.clone();
            let lp = s.local_path.clone();
            let rp = s.remote_path.clone();
            async move { st.put_file(&acc, &lp, &rp).await }
        });
        let results = join_all(upload_futs).await;

        let mut first_err = None;
        let mut uploaded_indices = Vec::new();
        for (idx, res) in results.into_iter().enumerate() {
            match res {
                Ok(()) => uploaded_indices.push(idx),
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }

        if let Some(err) = first_err {
            cancel_guard.disarm();
            // Best-effort cleanup of already-uploaded remote shards.
            for idx in uploaded_indices {
                let s = &prepared[idx];
                let _ = self.storage.delete_file(&s.account_ref, &s.remote_path).await;
            }
            if let Ok(mut tx) = self.db.begin_write().await {
                for s in &prepared {
                    let _ = sqlx::query("UPDATE accounts SET quota_reserved_bytes = MAX(0, quota_reserved_bytes - ?) WHERE id = ?")
                        .bind(s.size_bytes as i64)
                        .bind(&s.account_id)
                        .execute(&mut *tx)
                        .await;
                }
                if was_unrecoverable {
                    let _ = sqlx::query("DELETE FROM object_shards WHERE object_id = ? AND state = 'PENDING'")
                        .bind(obj_id)
                        .execute(&mut *tx)
                        .await;
                    let _ = sqlx::query("UPDATE objects SET state = 'UNRECOVERABLE', updated_at = ? WHERE id = ?")
                        .bind(unix_now())
                        .bind(obj_id)
                        .execute(&mut *tx)
                        .await;
                } else {
                    let _ = sqlx::query("DELETE FROM objects WHERE id = ? AND state = 'UPLOADING'")
                        .bind(obj_id)
                        .execute(&mut *tx)
                        .await;
                }
                let _ = tx.commit().await;
            }
            return Err(ProxyError::Storage(err));
        }

        // Phase 2: COMMITTED + PRESENT + quota reservation -> managed_used_bytes.
        cancel_guard.disarm();
        let cnow = unix_now();
        let mut tx = self.db.begin_write().await?;
        for (sid, s) in shard_ids.iter().zip(prepared.iter()) {
            sqlx::query("UPDATE object_shards SET state = 'PRESENT', last_verified_at = ? WHERE id = ?")
                .bind(cnow)
                .bind(*sid)
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "UPDATE accounts SET quota_reserved_bytes = MAX(0, quota_reserved_bytes - ?), \
                 managed_used_bytes = managed_used_bytes + ? WHERE id = ?",
            )
            .bind(s.size_bytes as i64)
            .bind(s.size_bytes as i64)
            .bind(&s.account_id)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query("UPDATE objects SET state = 'COMMITTED', updated_at = ? WHERE id = ?")
            .bind(cnow)
            .bind(obj_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;

        Ok(StatusCode::OK)
    }

    pub async fn delete_object(&self, repo: &str, ft: &str, name: &str) -> ProxyResult<StatusCode> {
        let r = self.db.get_repository(repo).await?.ok_or(ProxyError::NotFound)?;
        if r.append_only != 0 {
            return Err(ProxyError::Forbidden("repository is append_only".to_owned()));
        }

        let lock_key = format!("{repo}/{ft}/{name}");
        if self.in_flight_writes.insert(lock_key.clone(), ()).is_some() {
            return Err(ProxyError::ServiceUnavailable("object uploading".to_owned()));
        }
        let in_flight = Arc::clone(&self.in_flight_writes);
        let _write_guard = scopeguard::guard(lock_key, move |k| {
            in_flight.remove(&k);
        });

        let (obj_id, shards) = {
            let mut tx = self.db.begin_write().await?;
            let obj = sqlx::query_as::<_, ObjectRow>(
                "SELECT id, sha256, size_bytes, storage_mode, used_fallback_rs, rs_k, rs_m, shard_size_bytes, state \
                 FROM objects WHERE repo_id = ? AND file_type = ? AND object_name = ?",
            )
            .bind(repo)
            .bind(ft)
            .bind(name)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(ProxyError::NotFound)?;
            if obj.state == "UPLOADING" {
                return Err(ProxyError::ServiceUnavailable("object uploading".to_owned()));
            }
            sqlx::query("UPDATE objects SET state = 'DELETING', updated_at = ? WHERE id = ?")
                .bind(unix_now())
                .bind(obj.id)
                .execute(&mut *tx)
                .await?;
            let shards = sqlx::query_as::<_, ShardWithAccountRow>(
                "SELECT s.id AS shard_id, s.shard_index, s.shard_role, s.remote_path, s.sha256, s.size_bytes, s.state, \
                 a.id AS account_id, a.provider_id, a.rclone_remote, a.rclone_base_path \
                 FROM object_shards s JOIN accounts a ON a.id = s.account_id WHERE s.object_id = ?",
            )
            .bind(obj.id)
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            (obj.id, shards)
        };

        for s in &shards {
            self.storage.delete_file(&s.account_ref(), &s.remote_path).await?;
        }

        let mut tx = self.db.begin_write().await?;
        for s in &shards {
            if s.state == "PRESENT" {
                sqlx::query("UPDATE accounts SET managed_used_bytes = MAX(0, managed_used_bytes - ?) WHERE id = ?")
                    .bind(s.size_bytes)
                    .bind(&s.account_id)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        sqlx::query("DELETE FROM objects WHERE id = ?").bind(obj_id).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(StatusCode::OK)
    }

    async fn find_object(&self, repo: &str, ft: &str, name: &str) -> Result<Option<ObjectRow>, sqlx::Error> {
        sqlx::query_as::<_, ObjectRow>(
            "SELECT id, sha256, size_bytes, storage_mode, used_fallback_rs, rs_k, rs_m, shard_size_bytes, state \
             FROM objects WHERE repo_id = ? AND file_type = ? AND object_name = ?",
        )
        .bind(repo)
        .bind(ft)
        .bind(name)
        .fetch_optional(self.db.read_pool())
        .await
    }
}

fn check_existing_state(existing: &ObjectRow, sha: &str, is_config: bool) -> ProxyResult<Option<StatusCode>> {
    match existing.state.as_str() {
        "COMMITTED" | "DEGRADED" => {
            if is_config {
                Err(ProxyError::Conflict("config exists".to_owned()))
            } else if existing.sha256 == sha {
                Ok(Some(StatusCode::OK))
            } else {
                Err(ProxyError::Conflict("digest mismatch".to_owned()))
            }
        }
        "UPLOADING" | "DELETING" => Err(ProxyError::ServiceUnavailable("concurrent op".to_owned())),
        "UNRECOVERABLE" => Ok(None),
        s => Err(ProxyError::Internal(format!("unexpected object state {s}"))),
    }
}

async fn stream_body_to_file(path: &std::path::Path, body: Body, max_bytes: u64) -> ProxyResult<(u64, String)> {
    let mut f = tokio::fs::File::create(path).await?;
    let mut hasher = Sha256::new();
    let mut total = 0u64;
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        let data = chunk.map_err(|e| ProxyError::BadRequest(format!("body read error: {e}")))?;
        total = total.saturating_add(data.len() as u64);
        if total > max_bytes {
            return Err(ProxyError::PayloadTooLarge(max_bytes));
        }
        hasher.update(&data);
        f.write_all(&data).await?;
    }
    f.flush().await?;
    Ok((total, hex::encode(hasher.finalize())))
}

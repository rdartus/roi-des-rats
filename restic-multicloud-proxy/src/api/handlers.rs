use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_stream::try_stream;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use crate::api::range::{RangeError, content_range_header, parse_range_header};
use crate::config::AppConfig;
use crate::db::sqlite::{Database, ListEntryRow, ObjectRow, ShardWithAccountRow, unix_now};
use crate::error::{ProxyError, ProxyResult};
use crate::storage::{AccountRef, ByteRange, StorageBackend};

const V1_MIME: &str = "application/vnd.x.restic.rest.v1";
const V2_MIME: &str = "application/vnd.x.restic.rest.v2";
const MAX_LOCK_BYTES: usize = 1024 * 1024;

#[derive(Clone)]
pub struct AppState {
    pub db: Database,
    pub storage: Arc<dyn StorageBackend>,
    pub config: Arc<AppConfig>,
    pub ready: Arc<AtomicBool>,
}

#[derive(Debug, Deserialize)]
pub struct CreateRepoQuery {
    pub create: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResticType { Keys, Locks, Snapshots, Index, Data }

impl ResticType {
    fn parse(s: &str) -> Option<Self> {
        match s {
            "keys" => Some(Self::Keys),
            "locks" => Some(Self::Locks),
            "snapshots" => Some(Self::Snapshots),
            "index" => Some(Self::Index),
            "data" => Some(Self::Data),
            _ => None,
        }
    }
    fn as_str(self) -> &'static str {
        match self {
            Self::Keys => "keys", Self::Locks => "locks", Self::Snapshots => "snapshots", Self::Index => "index", Self::Data => "data",
        }
    }
}

fn valid_hex64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn wants_v2(h: &HeaderMap) -> bool {
    h.get(header::ACCEPT).and_then(|v| v.to_str().ok()).is_some_and(|v| v.contains(V2_MIME))
}

fn parse_range(h: &HeaderMap, total: u64) -> ProxyResult<Option<ByteRange>> {
    let Some(v) = h.get(header::RANGE) else { return Ok(None); };
    let s = v.to_str().map_err(|_| ProxyError::BadRequest("non-UTF8 Range".to_owned()))?;
    match parse_range_header(s, total) {
        Ok(r) => Ok(Some(r)),
        Err(RangeError::Unsatisfiable) => Err(ProxyError::RangeNotSatisfiable(total)),
        Err(RangeError::InvalidSyntax) => Err(ProxyError::BadRequest("invalid Range".to_owned())),
    }
}

fn remote_path(repo: &str, ft: &str, name: &str, size: u64, sha: &str) -> String {
    if ft == "data" { format!("{repo}/shards/{}/{name}.k1_m0_s0_sz{size}.{sha}", &name[..2]) }
    else { format!("{repo}/meta/{ft}/{name}") }
}

struct StagingGuard(PathBuf);
impl Drop for StagingGuard {
    fn drop(&mut self) { let _ = std::fs::remove_file(&self.0); }
}

async fn write_staging(dir: &std::path::Path, body: Body, max_bytes: u64) -> ProxyResult<(StagingGuard, u64, String)> {
    tokio::fs::create_dir_all(dir).await?;
    let path = dir.join(format!("upload-{}.part", Uuid::new_v4()));
    let guard = StagingGuard(path.clone());
    let mut f = tokio::fs::File::create(&path).await?;
    let (mut hasher, mut total) = (Sha256::new(), 0u64);
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        let data = chunk.map_err(|e| ProxyError::BadRequest(format!("body read error: {e}")))?;
        total = total.saturating_add(data.len() as u64);
        if total > max_bytes { return Err(ProxyError::PayloadTooLarge(max_bytes)); }
        hasher.update(&data);
        f.write_all(&data).await?;
    }
    f.flush().await?;
    Ok((guard, total, hex::encode(hasher.finalize())))
}

pub async fn healthz() -> impl IntoResponse { (StatusCode::OK, "ok") }

pub async fn readyz(State(st): State<AppState>) -> impl IntoResponse {
    if !st.ready.load(Ordering::Acquire) { return (StatusCode::SERVICE_UNAVAILABLE, "not ready"); }
    if st.db.health_check().await.is_err() { return (StatusCode::SERVICE_UNAVAILABLE, "db unavailable"); }
    if st.storage.health_check().await.is_err() { return (StatusCode::SERVICE_UNAVAILABLE, "storage unavailable"); }
    (StatusCode::OK, "ready")
}

pub async fn create_repo(State(st): State<AppState>, Path(repo): Path<String>, Query(q): Query<CreateRepoQuery>) -> ProxyResult<StatusCode> {
    if q.create != Some(true) { return Err(ProxyError::BadRequest("expected ?create=true".to_owned())); }
    let _ = st.db.get_repository(&repo).await?.ok_or(ProxyError::NotFound)?;
    Ok(StatusCode::OK)
}

pub async fn head_config(State(st): State<AppState>, Path(repo): Path<String>) -> ProxyResult<Response> {
    head_obj(&st, &repo, "config", "config").await
}
pub async fn get_config(State(st): State<AppState>, Path(repo): Path<String>, h: HeaderMap) -> ProxyResult<Response> {
    get_obj(&st, &repo, "config", "config", &h).await
}
pub async fn post_config(State(st): State<AppState>, Path(repo): Path<String>, body: Body) -> ProxyResult<StatusCode> {
    put_obj(&st, &repo, "config", "config", body, true).await
}
pub async fn delete_config(State(st): State<AppState>, Path(repo): Path<String>) -> ProxyResult<StatusCode> {
    del_obj(&st, &repo, "config", "config").await
}

pub async fn list_objects(State(st): State<AppState>, Path((repo, ft_raw)): Path<(String, String)>, h: HeaderMap) -> ProxyResult<Response> {
    let ft = ResticType::parse(&ft_raw).ok_or(ProxyError::NotFound)?;
    let _ = st.db.get_repository(&repo).await?.ok_or(ProxyError::NotFound)?;
    let is_v2 = wants_v2(&h);
    let pool = st.db.read_pool().clone();
    let ft_str = ft.as_str().to_owned();

    let stream = try_stream! {
        yield Bytes::from_static(b"[");
        let mut first = true;
        if ft_str == "locks" {
            let mut rows = sqlx::query_as::<_, ListEntryRow>(
                "SELECT lock_name AS name, size_bytes AS size FROM restic_locks WHERE repo_id = ? ORDER BY lock_name ASC"
            ).bind(repo.clone()).fetch(&pool);
            while let Some(r) = rows.try_next().await.map_err(std::io::Error::other)? {
                yield Bytes::from(fmt_item(&r, is_v2, first)?);
                first = false;
            }
        } else {
            let mut rows = sqlx::query_as::<_, ListEntryRow>(
                "SELECT object_name AS name, size_bytes AS size FROM objects WHERE repo_id = ? AND file_type = ? AND state IN ('COMMITTED', 'DEGRADED') ORDER BY object_name ASC"
            ).bind(repo.clone()).bind(ft_str.clone()).fetch(&pool);
            while let Some(r) = rows.try_next().await.map_err(std::io::Error::other)? {
                yield Bytes::from(fmt_item(&r, is_v2, first)?);
                first = false;
            }
        }
        yield Bytes::from_static(b"]");
    };

    let mut resp = Response::new(Body::from_stream(stream.map_err(|e: axum::BoxError| e)));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static(if is_v2 { V2_MIME } else { V1_MIME }));
    Ok(resp)
}

fn fmt_item(r: &ListEntryRow, v2: bool, first: bool) -> Result<String, std::io::Error> {
    let name = serde_json::to_string(&r.name).map_err(std::io::Error::other)?;
    let p = if first { "" } else { "," };
    Ok(if v2 { format!("{p}{{\"name\":{name},\"size\":{}}}", r.size) } else { format!("{p}{name}") })
}

pub async fn head_object(State(st): State<AppState>, Path((repo, ft_raw, name)): Path<(String, String, String)>) -> ProxyResult<Response> {
    let ft = ResticType::parse(&ft_raw).ok_or(ProxyError::NotFound)?;
    if !valid_hex64(&name) { return Err(ProxyError::BadRequest("invalid hex name".to_owned())); }
    if ft == ResticType::Locks {
        let sz: i64 = sqlx::query_scalar("SELECT size_bytes FROM restic_locks WHERE repo_id = ? AND lock_name = ?")
            .bind(&repo).bind(&name).fetch_optional(st.db.read_pool()).await?.ok_or(ProxyError::NotFound)?;
        return head_resp(sz as u64);
    }
    head_obj(&st, &repo, ft.as_str(), &name).await
}

pub async fn get_object(State(st): State<AppState>, Path((repo, ft_raw, name)): Path<(String, String, String)>, h: HeaderMap) -> ProxyResult<Response> {
    let ft = ResticType::parse(&ft_raw).ok_or(ProxyError::NotFound)?;
    if !valid_hex64(&name) { return Err(ProxyError::BadRequest("invalid hex name".to_owned())); }
    if ft == ResticType::Locks {
        let data: Vec<u8> = sqlx::query_scalar("SELECT body FROM restic_locks WHERE repo_id = ? AND lock_name = ?")
            .bind(&repo).bind(&name).fetch_optional(st.db.read_pool()).await?.ok_or(ProxyError::NotFound)?;
        let total = data.len() as u64;
        return if let Some(r) = parse_range(&h, total)? {
            let mut resp = Response::new(Body::from(data[r.start as usize..=r.end as usize].to_vec()));
            *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
            set_get_headers(resp.headers_mut(), r.len(), Some((r, total)));
            Ok(resp)
        } else {
            let mut resp = Response::new(Body::from(data));
            *resp.status_mut() = StatusCode::OK;
            set_get_headers(resp.headers_mut(), total, None);
            Ok(resp)
        };
    }
    get_obj(&st, &repo, ft.as_str(), &name, &h).await
}

pub async fn post_object(State(st): State<AppState>, Path((repo, ft_raw, name)): Path<(String, String, String)>, body: Body) -> ProxyResult<StatusCode> {
    let ft = ResticType::parse(&ft_raw).ok_or(ProxyError::NotFound)?;
    if !valid_hex64(&name) { return Err(ProxyError::BadRequest("invalid hex name".to_owned())); }
    if ft == ResticType::Locks {
        let _ = st.db.get_repository(&repo).await?.ok_or(ProxyError::NotFound)?;
        let bytes = axum::body::to_bytes(body, MAX_LOCK_BYTES).await.map_err(|e| ProxyError::BadRequest(e.to_string()))?;
        if hex::encode(Sha256::digest(&bytes)) != name {
            return Err(ProxyError::BadRequest("lock SHA-256 mismatch".to_owned()));
        }
        let mut tx = st.db.begin_write().await?;
        sqlx::query("INSERT INTO restic_locks (repo_id, lock_name, body, size_bytes, created_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT(repo_id, lock_name) DO NOTHING")
            .bind(&repo).bind(&name).bind(bytes.as_ref()).bind(bytes.len() as i64).bind(unix_now())
            .execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(StatusCode::OK);
    }
    put_obj(&st, &repo, ft.as_str(), &name, body, false).await
}

pub async fn delete_object(State(st): State<AppState>, Path((repo, ft_raw, name)): Path<(String, String, String)>) -> ProxyResult<StatusCode> {
    let ft = ResticType::parse(&ft_raw).ok_or(ProxyError::NotFound)?;
    if !valid_hex64(&name) { return Err(ProxyError::BadRequest("invalid hex name".to_owned())); }
    if ft == ResticType::Locks {
        let mut tx = st.db.begin_write().await?;
        let res = sqlx::query("DELETE FROM restic_locks WHERE repo_id = ? AND lock_name = ?")
            .bind(&repo).bind(&name).execute(&mut *tx).await?;
        tx.commit().await?;
        return if res.rows_affected() == 0 { Err(ProxyError::NotFound) } else { Ok(StatusCode::OK) };
    }
    del_obj(&st, &repo, ft.as_str(), &name).await
}

fn head_resp(sz: u64) -> ProxyResult<Response> {
    let mut resp = Response::new(Body::empty());
    *resp.status_mut() = StatusCode::OK;
    set_get_headers(resp.headers_mut(), sz, None);
    Ok(resp)
}

fn set_get_headers(h: &mut HeaderMap, len: u64, cr: Option<(ByteRange, u64)>) {
    if let Ok(v) = HeaderValue::from_str(&len.to_string()) { h.insert(header::CONTENT_LENGTH, v); }
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
    if let Some((r, total)) = cr && let Ok(v) = HeaderValue::from_str(&content_range_header(r, total)) {
        h.insert(header::CONTENT_RANGE, v);
    }
}

async fn head_obj(st: &AppState, repo: &str, ft: &str, name: &str) -> ProxyResult<Response> {
    let obj = st.db.get_readable_object(repo, ft, name).await?.ok_or(ProxyError::NotFound)?;
    head_resp(obj.size_bytes as u64)
}

async fn get_obj(st: &AppState, repo: &str, ft: &str, name: &str, h: &HeaderMap) -> ProxyResult<Response> {
    let obj = st.db.get_readable_object(repo, ft, name).await?.ok_or(ProxyError::NotFound)?;
    let total = obj.size_bytes as u64;
    let range = parse_range(h, total)?;
    let shard = st.db.get_present_shard(obj.id).await?.ok_or(ProxyError::NotFound)?;
    let stream = st.storage.open_stream(&shard.account_ref(), &shard.remote_path, range).await?;
    let mut resp = Response::new(Body::from_stream(stream));
    if let Some(r) = range {
        *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
        set_get_headers(resp.headers_mut(), r.len(), Some((r, total)));
    } else {
        *resp.status_mut() = StatusCode::OK;
        set_get_headers(resp.headers_mut(), total, None);
    }
    Ok(resp)
}

async fn put_obj(st: &AppState, repo: &str, ft: &str, name: &str, body: Body, is_config: bool) -> ProxyResult<StatusCode> {
    let _ = st.db.get_repository(repo).await?.ok_or(ProxyError::NotFound)?;
    let (guard, size, sha) = write_staging(&st.config.cache.staging_dir, body, st.config.server.max_upload_bytes()).await?;
    if !is_config && sha != name { return Err(ProxyError::BadRequest("SHA-256 mismatch".to_owned())); }

    let acc = st.db.pick_active_account(ft != "data").await?
        .ok_or_else(|| ProxyError::ServiceUnavailable("no active account".to_owned()))?;
    let acc_ref: AccountRef = acc.clone().into();
    let rpath = remote_path(repo, ft, name, size, &sha);
    let (now, sz_i64) = (unix_now(), size as i64);

    let (obj_id, shard_id) = {
        let mut tx = st.db.begin_write().await?;
        let existing = sqlx::query_as::<_, ObjectRow>(
            "SELECT id, sha256, size_bytes, state FROM objects WHERE repo_id = ? AND file_type = ? AND object_name = ?"
        ).bind(repo).bind(ft).bind(name).fetch_optional(&mut *tx).await?;

        let obj_id = if let Some(o) = existing {
            match o.state.as_str() {
                "COMMITTED" | "DEGRADED" => {
                    if is_config { return Err(ProxyError::Conflict("config exists".to_owned())); }
                    if o.sha256 == sha { return Ok(StatusCode::OK); }
                    return Err(ProxyError::Conflict("digest mismatch".to_owned()));
                }
                "UPLOADING" | "DELETING" => return Err(ProxyError::ServiceUnavailable("concurrent op".to_owned())),
                "UNRECOVERABLE" => {
                    sqlx::query("DELETE FROM object_shards WHERE object_id = ?").bind(o.id).execute(&mut *tx).await?;
                    sqlx::query("UPDATE objects SET sha256=?, size_bytes=?, storage_mode='MIRROR', rs_k=1, rs_m=0, shard_size_bytes=?, state='UPLOADING', updated_at=? WHERE id=?")
                        .bind(&sha).bind(sz_i64).bind(sz_i64).bind(now).bind(o.id).execute(&mut *tx).await?;
                    o.id
                }
                s => return Err(ProxyError::Internal(format!("unexpected state {s}"))),
            }
        } else {
            sqlx::query("INSERT INTO objects (repo_id, file_type, object_name, sha256, size_bytes, storage_mode, used_fallback_rs, rs_k, rs_m, shard_size_bytes, state, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'MIRROR', 0, 1, 0, ?, 'UPLOADING', ?, ?)")
                .bind(repo).bind(ft).bind(name).bind(&sha).bind(sz_i64).bind(sz_i64).bind(now).bind(now)
                .execute(&mut *tx).await?.last_insert_rowid()
        };

        let shard_id = sqlx::query("INSERT INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, remote_path, sha256, size_bytes, state) VALUES (?, 0, 'REPLICA', ?, ?, ?, ?, ?, 'PENDING')")
            .bind(obj_id).bind(&acc.provider_id).bind(&acc.id).bind(&rpath).bind(&sha).bind(sz_i64)
            .execute(&mut *tx).await?.last_insert_rowid();
        sqlx::query("UPDATE accounts SET quota_reserved_bytes = quota_reserved_bytes + ? WHERE id = ?")
            .bind(sz_i64).bind(&acc.id).execute(&mut *tx).await?;
        tx.commit().await?;
        (obj_id, shard_id)
    };

    if let Err(err) = st.storage.put_file(&acc_ref, &guard.0, &rpath).await {
        if let Ok(mut tx) = st.db.begin_write().await {
            let _ = sqlx::query("DELETE FROM objects WHERE id = ? AND state = 'UPLOADING'").bind(obj_id).execute(&mut *tx).await;
            let _ = sqlx::query("UPDATE accounts SET quota_reserved_bytes = MAX(0, quota_reserved_bytes - ?) WHERE id = ?").bind(sz_i64).bind(&acc.id).execute(&mut *tx).await;
            let _ = tx.commit().await;
        }
        return Err(ProxyError::Storage(err));
    }

    let cnow = unix_now();
    let mut tx = st.db.begin_write().await?;
    sqlx::query("UPDATE object_shards SET state = 'PRESENT', last_verified_at = ? WHERE id = ?").bind(cnow).bind(shard_id).execute(&mut *tx).await?;
    sqlx::query("UPDATE objects SET state = 'COMMITTED', updated_at = ? WHERE id = ?").bind(cnow).bind(obj_id).execute(&mut *tx).await?;
    sqlx::query("UPDATE accounts SET quota_reserved_bytes = MAX(0, quota_reserved_bytes - ?), managed_used_bytes = managed_used_bytes + ? WHERE id = ?")
        .bind(sz_i64).bind(sz_i64).bind(&acc.id).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(StatusCode::OK)
}

async fn del_obj(st: &AppState, repo: &str, ft: &str, name: &str) -> ProxyResult<StatusCode> {
    let r = st.db.get_repository(repo).await?.ok_or(ProxyError::NotFound)?;
    if r.append_only != 0 { return Err(ProxyError::Forbidden("repository is append_only".to_owned())); }

    let (obj_id, shards) = {
        let mut tx = st.db.begin_write().await?;
        let obj = sqlx::query_as::<_, ObjectRow>(
            "SELECT id, sha256, size_bytes, state FROM objects WHERE repo_id = ? AND file_type = ? AND object_name = ?"
        ).bind(repo).bind(ft).bind(name).fetch_optional(&mut *tx).await?.ok_or(ProxyError::NotFound)?;
        if obj.state == "UPLOADING" { return Err(ProxyError::ServiceUnavailable("object uploading".to_owned())); }
        sqlx::query("UPDATE objects SET state = 'DELETING', updated_at = ? WHERE id = ?").bind(unix_now()).bind(obj.id).execute(&mut *tx).await?;
        let shards = sqlx::query_as::<_, ShardWithAccountRow>(
            "SELECT s.id AS shard_id, s.remote_path, s.size_bytes, a.id AS account_id, a.provider_id, a.rclone_remote, a.rclone_base_path \
             FROM object_shards s JOIN accounts a ON a.id = s.account_id WHERE s.object_id = ?"
        ).bind(obj.id).fetch_all(&mut *tx).await?;
        tx.commit().await?;
        (obj.id, shards)
    };

    for s in &shards { st.storage.delete_file(&s.account_ref(), &s.remote_path).await?; }

    let mut tx = st.db.begin_write().await?;
    for s in &shards {
        sqlx::query("UPDATE accounts SET managed_used_bytes = MAX(0, managed_used_bytes - ?) WHERE id = ?")
            .bind(s.size_bytes).bind(&s.account_id).execute(&mut *tx).await?;
    }
    sqlx::query("DELETE FROM objects WHERE id = ?").bind(obj_id).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(StatusCode::OK)
}

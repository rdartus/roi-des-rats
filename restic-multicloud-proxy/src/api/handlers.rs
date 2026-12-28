use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_stream::try_stream;
use axum::body::Body;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::TryStreamExt;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::api::auth::{AuthContext, AuthRole, AuthState};
use crate::api::range::{RangeError, content_range_header, parse_range_header};
use crate::config::AppConfig;
use crate::db::sqlite::{Database, ListEntryRow, unix_now};
use crate::engine::cache::DiskLruCache;
use crate::engine::codec::RsCodec;
use crate::engine::quotas::QuotaPolicy;
use crate::engine::reader::ObjectReader;
use crate::engine::writer::ObjectWriter;
use crate::error::{ProxyError, ProxyResult};
use crate::maintenance::MaintenanceMetrics;
use crate::recovery::tombstones::TombstoneManager;
use crate::storage::{ByteRange, StorageBackend};

const V1_MIME: &str = "application/vnd.x.restic.rest.v1";
const V2_MIME: &str = "application/vnd.x.restic.rest.v2";
const MAX_LOCK_BYTES: usize = 1024 * 1024;

#[derive(Clone)]
pub struct AppState {
    pub db: Database,
    pub storage: Arc<dyn StorageBackend>,
    pub config: Arc<AppConfig>,
    pub ready: Arc<AtomicBool>,
    pub auth: Arc<AuthState>,
    pub metrics: Arc<MaintenanceMetrics>,
    pub cache: Arc<DiskLruCache>,
    pub codec: RsCodec,
    pub writer: Arc<ObjectWriter>,
    pub reader: Arc<ObjectReader>,
}

impl AppState {
    pub fn new(
        db: Database,
        storage: Arc<dyn StorageBackend>,
        config: Arc<AppConfig>,
        ready: Arc<AtomicBool>,
    ) -> anyhow::Result<Self> {
        Self::with_auth(db, storage, config, ready, Arc::new(AuthState::disabled()))
    }

    pub fn with_auth(
        db: Database,
        storage: Arc<dyn StorageBackend>,
        config: Arc<AppConfig>,
        ready: Arc<AtomicBool>,
        auth: Arc<AuthState>,
    ) -> anyhow::Result<Self> {
        Self::with_auth_and_recovery(
            db,
            storage,
            config,
            ready,
            auth,
            Arc::new(AtomicBool::new(false)),
            None,
        )
    }

    pub fn with_auth_and_recovery(
        db: Database,
        storage: Arc<dyn StorageBackend>,
        config: Arc<AppConfig>,
        ready: Arc<AtomicBool>,
        auth: Arc<AuthState>,
        db_dirty: Arc<AtomicBool>,
        tombstones: Option<Arc<TombstoneManager>>,
    ) -> anyhow::Result<Self> {
        let metrics = Arc::new(MaintenanceMetrics::with_dirty(
            config.maintenance.scrub_gc_dry_run,
            Arc::clone(&db_dirty),
        ));
        Self::with_all(db, storage, config, ready, auth, db_dirty, tombstones, metrics)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_all(
        db: Database,
        storage: Arc<dyn StorageBackend>,
        config: Arc<AppConfig>,
        ready: Arc<AtomicBool>,
        auth: Arc<AuthState>,
        db_dirty: Arc<AtomicBool>,
        tombstones: Option<Arc<TombstoneManager>>,
        metrics: Arc<MaintenanceMetrics>,
    ) -> anyhow::Result<Self> {
        let lru_max_bytes = (config.cache.lru_max_size_gib.max(0.0) * 1024.0 * 1024.0 * 1024.0) as u64;
        let cache = Arc::new(DiskLruCache::open(config.cache.lru_dir.clone(), lru_max_bytes)?);
        let codec = RsCodec::new(config.server.max_concurrent_rs_ops);
        let quota_policy = QuotaPolicy::from_config(&config);
        let writer = Arc::new(
            ObjectWriter::new(
                db.clone(),
                Arc::clone(&storage),
                codec.clone(),
                config.cache.staging_dir.clone(),
                config.server.max_upload_bytes(),
                quota_policy,
            )
            .with_recovery(db_dirty, tombstones)
            .with_metrics(Arc::clone(&metrics)),
        );
        let reader = Arc::new(ObjectReader::new(
            db.clone(),
            Arc::clone(&storage),
            codec.clone(),
            Arc::clone(&cache),
            config.cache.staging_dir.clone(),
            config.server.range_direct_threshold_kib.saturating_mul(1024),
            quota_policy,
        ));
        Ok(Self { db, storage, config, ready, auth, metrics, cache, codec, writer, reader })
    }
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

pub async fn healthz() -> impl IntoResponse { (StatusCode::OK, "ok") }

pub async fn readyz(State(st): State<AppState>) -> impl IntoResponse {
    if !st.ready.load(Ordering::Acquire) { return (StatusCode::SERVICE_UNAVAILABLE, "not ready"); }
    if st.db.health_check().await.is_err() { return (StatusCode::SERVICE_UNAVAILABLE, "db unavailable"); }
    if st.storage.health_check().await.is_err() {
        st.metrics.set_sidecar_unavailable(true);
        if st.metrics.vault_watchdog_active.load(Ordering::Acquire) {
            st.metrics.sidecar_resync_pending.store(true, Ordering::Release);
        }
        return (StatusCode::SERVICE_UNAVAILABLE, "storage unavailable");
    }
    if st.metrics.sidecar_resync_pending.load(Ordering::Acquire) {
        return (StatusCode::SERVICE_UNAVAILABLE, "sidecar resync in progress");
    }
    st.metrics.set_sidecar_unavailable(false);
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
pub async fn delete_config(
    State(st): State<AppState>,
    Path(repo): Path<String>,
    auth_ctx: Option<Extension<AuthContext>>,
) -> ProxyResult<StatusCode> {
    let bypass_append_only = matches!(auth_ctx, Some(Extension(AuthContext::Authenticated(AuthRole::Admin))));
    del_obj(&st, &repo, "config", "config", bypass_append_only).await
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

pub async fn delete_object(
    State(st): State<AppState>,
    Path((repo, ft_raw, name)): Path<(String, String, String)>,
    auth_ctx: Option<Extension<AuthContext>>,
) -> ProxyResult<StatusCode> {
    let ft = ResticType::parse(&ft_raw).ok_or(ProxyError::NotFound)?;
    if !valid_hex64(&name) { return Err(ProxyError::BadRequest("invalid hex name".to_owned())); }
    if ft == ResticType::Locks {
        let mut tx = st.db.begin_write().await?;
        let res = sqlx::query("DELETE FROM restic_locks WHERE repo_id = ? AND lock_name = ?")
            .bind(&repo).bind(&name).execute(&mut *tx).await?;
        tx.commit().await?;
        return if res.rows_affected() == 0 { Err(ProxyError::NotFound) } else { Ok(StatusCode::OK) };
    }
    let bypass_append_only = matches!(auth_ctx, Some(Extension(AuthContext::Authenticated(AuthRole::Admin))));
    del_obj(&st, &repo, ft.as_str(), &name, bypass_append_only).await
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
    let body = st.reader.read_object(&obj, range).await?;
    let mut resp = Response::new(body);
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
    st.writer.put_object(repo, ft, name, body, is_config).await
}

async fn del_obj(st: &AppState, repo: &str, ft: &str, name: &str, bypass_append_only: bool) -> ProxyResult<StatusCode> {
    st.writer.delete_object(repo, ft, name, bypass_append_only).await
}

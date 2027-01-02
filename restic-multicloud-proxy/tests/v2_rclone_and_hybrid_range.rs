use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{Request as AxumRequest, State};
use axum::http::{HeaderValue, Method, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, post};
use axum::{Json, Router};
use bytes::Bytes;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify};
use tower::ServiceExt;

use restic_proxy::api::handlers::AppState;
use restic_proxy::api::router::{build_metrics_router, build_restic_router};
use restic_proxy::config::{
    AccountConfig, AppConfig, CacheConfig, ProviderConfig, QuotasConfig, RepositoryConfig, RsConfig, ServerConfig,
};
use restic_proxy::db::reconcile::reconcile_config;
use restic_proxy::db::sqlite::Database;
use restic_proxy::storage::limiter::LimitedStorageBackend;
use restic_proxy::storage::local_fs::LocalFsBackend;
use restic_proxy::storage::rclone::{RcloneClient, RcloneConfig};
use restic_proxy::storage::{
    AccountRef, BoxedByteStream, ByteRange, RangeData, RemoteEntry, RemoteQuota, StorageBackend, StorageError,
};

#[derive(Clone)]
struct MockRcloneState {
    root: PathBuf,
    pid: Arc<AtomicI64>,
    next_jobid: Arc<AtomicU64>,
    jobs: Arc<Mutex<BTreeMap<u64, MockJob>>>,
    stall_jobs: Arc<AtomicBool>,
    job_started: Arc<Notify>,
    stopped_jobs: Arc<Mutex<Vec<u64>>>,
    config_calls: Arc<Mutex<Vec<(String, Value)>>>,
    about_unsupported: Arc<AtomicBool>,
}

#[derive(Clone)]
struct MockJob {
    finished: bool,
    success: bool,
    error: String,
}

impl MockRcloneState {
    fn new(root: PathBuf, pid: i64) -> Self {
        Self {
            root,
            pid: Arc::new(AtomicI64::new(pid)),
            next_jobid: Arc::new(AtomicU64::new(1)),
            jobs: Arc::new(Mutex::new(BTreeMap::new())),
            stall_jobs: Arc::new(AtomicBool::new(false)),
            job_started: Arc::new(Notify::new()),
            stopped_jobs: Arc::new(Mutex::new(Vec::new())),
            config_calls: Arc::new(Mutex::new(Vec::new())),
            about_unsupported: Arc::new(AtomicBool::new(false)),
        }
    }

    fn remote_path(&self, fs: &str, remote: &str) -> PathBuf {
        let (rname, base) = fs.split_once(':').unwrap_or((fs, ""));
        let mut p = self.root.join(rname);
        if !base.trim_matches('/').is_empty() {
            p = p.join(base.trim_matches('/'));
        }
        if !remote.trim_matches('/').is_empty() {
            p = p.join(remote.trim_matches('/'));
        }
        p
    }
}

async fn mock_core_pid(State(st): State<MockRcloneState>) -> Json<Value> {
    Json(json!({ "pid": st.pid.load(Ordering::SeqCst) }))
}

async fn mock_copyfile(State(st): State<MockRcloneState>, Json(body): Json<Value>) -> (StatusCode, Json<Value>) {
    let is_async = body.get("_async").and_then(Value::as_bool).unwrap_or(false);
    assert!(is_async, "RcloneClient::put_file must pass _async: true");
    let jobid = st.next_jobid.fetch_add(1, Ordering::SeqCst);

    if st.stall_jobs.load(Ordering::SeqCst) {
        st.jobs.lock().await.insert(jobid, MockJob { finished: false, success: false, error: String::new() });
        return (StatusCode::OK, Json(json!({ "jobid": jobid })));
    }

    let src_fs = body["srcFs"].as_str().unwrap_or("");
    let src_remote = body["srcRemote"].as_str().unwrap_or("");
    let dst_fs = body["dstFs"].as_str().unwrap_or("");
    let dst_remote = body["dstRemote"].as_str().unwrap_or("");
    let src = PathBuf::from(src_fs).join(src_remote);
    let dst = st.remote_path(dst_fs, dst_remote);
    let res = (|| -> std::io::Result<()> {
        if let Some(p) = dst.parent() {
            std::fs::create_dir_all(p)?;
        }
        std::fs::copy(&src, &dst)?;
        Ok(())
    })();
    let job = match res {
        Ok(()) => MockJob { finished: true, success: true, error: String::new() },
        Err(e) => MockJob { finished: true, success: false, error: e.to_string() },
    };
    st.jobs.lock().await.insert(jobid, job);
    (StatusCode::OK, Json(json!({ "jobid": jobid })))
}

async fn mock_job_status(State(st): State<MockRcloneState>, Json(body): Json<Value>) -> (StatusCode, Json<Value>) {
    let jobid = body["jobid"].as_u64().unwrap_or(0);
    let jobs = st.jobs.lock().await;
    if let Some(j) = jobs.get(&jobid) {
        if !j.finished {
            st.job_started.notify_waiters();
        }
        (StatusCode::OK, Json(json!({ "finished": j.finished, "success": j.success, "error": j.error })))
    } else {
        (StatusCode::NOT_FOUND, Json(json!({ "error": "job not found" })))
    }
}

async fn mock_job_stop(State(st): State<MockRcloneState>, Json(body): Json<Value>) -> Json<Value> {
    let jobid = body["jobid"].as_u64().unwrap_or(0);
    st.stopped_jobs.lock().await.push(jobid);
    if let Some(j) = st.jobs.lock().await.get_mut(&jobid) {
        j.finished = true;
        j.success = false;
        j.error = "stopped".to_owned();
    }
    Json(json!({}))
}

async fn mock_deletefile(State(st): State<MockRcloneState>, Json(body): Json<Value>) -> (StatusCode, Json<Value>) {
    let p = st.remote_path(body["fs"].as_str().unwrap_or(""), body["remote"].as_str().unwrap_or(""));
    match std::fs::remove_file(p) {
        Ok(()) => (StatusCode::OK, Json(json!({}))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            (StatusCode::NOT_FOUND, Json(json!({ "error": "object not found" })))
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

async fn mock_list(State(st): State<MockRcloneState>, Json(body): Json<Value>) -> (StatusCode, Json<Value>) {
    let dir = st.remote_path(body["fs"].as_str().unwrap_or(""), body["remote"].as_str().unwrap_or(""));
    let rd = match std::fs::read_dir(&dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return (StatusCode::NOT_FOUND, Json(json!({ "error": "directory not found" })));
        }
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    };
    let mut items = Vec::new();
    for entry in rd.flatten() {
        let meta = entry.metadata().unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        items.push(json!({
            "Name": name,
            "Path": name,
            "Size": meta.len() as i64,
            "IsDir": meta.is_dir(),
            "ModTime": "2026-12-27T12:00:00.000000000Z"
        }));
    }
    (StatusCode::OK, Json(json!({ "list": items })))
}

async fn mock_mkdir(State(st): State<MockRcloneState>, Json(body): Json<Value>) -> (StatusCode, Json<Value>) {
    let dir = st.remote_path(body["fs"].as_str().unwrap_or(""), body["remote"].as_str().unwrap_or(""));
    match std::fs::create_dir_all(dir) {
        Ok(()) => (StatusCode::OK, Json(json!({}))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

async fn mock_about(State(st): State<MockRcloneState>) -> (StatusCode, Json<Value>) {
    if st.about_unsupported.load(Ordering::SeqCst) {
        (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "this remote doesn't support about" })))
    } else {
        (StatusCode::OK, Json(json!({ "total": 10000, "used": 2500, "free": 7500 })))
    }
}

async fn mock_config_dump(State(st): State<MockRcloneState>) -> Json<Value> {
    st.config_calls.lock().await.push(("config/dump".to_owned(), json!({})));
    Json(json!({ "mock_a1": { "type": "alias" } }))
}

async fn mock_config_create(State(st): State<MockRcloneState>, Json(body): Json<Value>) -> Json<Value> {
    st.config_calls.lock().await.push(("config/create".to_owned(), body));
    Json(json!({}))
}

async fn mock_config_update(State(st): State<MockRcloneState>, Json(body): Json<Value>) -> Json<Value> {
    st.config_calls.lock().await.push(("config/update".to_owned(), body));
    Json(json!({}))
}

async fn mock_config_delete(State(st): State<MockRcloneState>, Json(body): Json<Value>) -> Json<Value> {
    st.config_calls.lock().await.push(("config/delete".to_owned(), body));
    Json(json!({}))
}

async fn mock_rc_serve(State(st): State<MockRcloneState>, req: AxumRequest) -> Response {
    let raw_path = req.uri().path().trim_start_matches('/');
    let decoded = percent_encoding::percent_decode_str(raw_path).decode_utf8_lossy();
    let Some(rest) = decoded.strip_prefix('[') else {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    };
    let Some((remote_part, file_part)) = rest.split_once(']') else {
        return (StatusCode::NOT_FOUND, "bad bracket path").into_response();
    };
    let file_path = st.remote_path(remote_part, file_part);
    let data = match std::fs::read(&file_path) {
        Ok(d) => d,
        Err(_) => return (StatusCode::NOT_FOUND, "object not found").into_response(),
    };
    if let Some(range_hdr) = req.headers().get(header::RANGE).and_then(|v| v.to_str().ok())
        && let Some(spec) = range_hdr.strip_prefix("bytes=")
        && let Some((s, e)) = spec.split_once('-')
    {
        let start: usize = s.parse().unwrap_or(0);
        let end: usize = e.parse().unwrap_or(data.len().saturating_sub(1)).min(data.len().saturating_sub(1));
        if start > end || start >= data.len() {
            return (StatusCode::RANGE_NOT_SATISFIABLE, "oor").into_response();
        }
        let slice = Bytes::from(data[start..=end].to_vec());
        let mut resp = Response::new(Body::from(slice));
        *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
        resp.headers_mut().insert(
            header::CONTENT_RANGE,
            HeaderValue::from_str(&format!("bytes {start}-{end}/{}", data.len())).unwrap(),
        );
        return resp;
    }
    (StatusCode::OK, Bytes::from(data)).into_response()
}

fn build_mock_rclone(state: MockRcloneState) -> Router {
    Router::new()
        .route("/core/pid", post(mock_core_pid))
        .route("/operations/copyfile", post(mock_copyfile))
        .route("/job/status", post(mock_job_status))
        .route("/job/stop", post(mock_job_stop))
        .route("/operations/deletefile", post(mock_deletefile))
        .route("/operations/list", post(mock_list))
        .route("/operations/mkdir", post(mock_mkdir))
        .route("/operations/about", post(mock_about))
        .route("/config/dump", post(mock_config_dump))
        .route("/config/create", post(mock_config_create))
        .route("/config/update", post(mock_config_update))
        .route("/config/delete", post(mock_config_delete))
        .route("/{*path}", any(mock_rc_serve))
        .with_state(state)
}

async fn spawn_mock_rclone(addr: SocketAddr, state: MockRcloneState) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
    let listener = TcpListener::bind(addr).await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let app = build_mock_rclone(state);
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move { let _ = rx.await; })
            .await;
    });
    (local_addr, tx)
}

fn v2_config(tmp: &TempDir) -> AppConfig {
    let mut repositories = BTreeMap::new();
    repositories.insert(
        "critical".to_owned(),
        RepositoryConfig {
            policy_mode: "HYBRID_RS".to_owned(),
            append_only: true,
            primary_rs: RsConfig { k: 4, m: 2, min_tier_a_shards: 2, prefer_parity_on_tier_a: true },
            fallback_rs: Some(RsConfig { k: 3, m: 3, min_tier_a_shards: 0, prefer_parity_on_tier_a: false }),
        },
    );
    let mut providers = Vec::new();
    let mut accounts = Vec::new();
    for i in 1..=2 {
        let pid = format!("mock-tier-a-{i}");
        providers.push(ProviderConfig {
            id: pid.clone(),
            tier: "A".to_owned(),
            max_concurrency: 4,
            rate_limit_rps: 500.0,
            tier_a_meta_reserve: 0.20,
        });
        accounts.push(AccountConfig {
            id: format!("{pid}-acct"),
            provider_id: pid,
            rclone_remote: format!("mock_a{i}"),
            rclone_base_path: "restic-proxy".to_owned(),
            quota_total_bytes: 1024 * 1024 * 1024,
            max_file_size_bytes: None,
            monthly_egress_bytes: None,
            monthly_ingress_bytes: None,
            rolling_24h_egress_bytes: None,
            monthly_class_a_ops: None,
            monthly_class_b_ops: None,
            quota_reset_day: 1,
        });
    }
    for i in 1..=5 {
        let pid = format!("mock-tier-b-{i}");
        providers.push(ProviderConfig {
            id: pid.clone(),
            tier: "B".to_owned(),
            max_concurrency: 4,
            rate_limit_rps: 500.0,
            tier_a_meta_reserve: 0.0,
        });
        accounts.push(AccountConfig {
            id: format!("{pid}-acct"),
            provider_id: pid,
            rclone_remote: format!("mock_b{i}"),
            rclone_base_path: "restic-proxy".to_owned(),
            quota_total_bytes: 1024 * 1024 * 1024,
            max_file_size_bytes: None,
            monthly_egress_bytes: None,
            monthly_ingress_bytes: None,
            rolling_24h_egress_bytes: None,
            monthly_class_a_ops: None,
            monthly_class_b_ops: None,
            quota_reset_day: 1,
        });
    }
    AppConfig {
        server: ServerConfig {
            bind_addr: "127.0.0.1:0".to_owned(),
            metrics_addr: "127.0.0.1:0".to_owned(),
            admin_addr: "127.0.0.1:0".to_owned(),
            tls_cert_path: None,
            tls_key_path: None,
            max_upload_size_mib: 16,
            max_concurrent_rs_ops: 2,
            range_direct_threshold_kib: 1024,
            rclone_op_timeout_secs: 15,
            emergency_restore_mode: false,
        },
        vault: None,
        cache: CacheConfig {
            lru_dir: tmp.path().join("lru"),
            lru_max_size_gib: 1.0,
            staging_dir: tmp.path().join("staging"),
        },
        quotas: QuotasConfig::default(),
        maintenance: Default::default(),
        recovery: Default::default(),
        repositories,
        providers,
        accounts,
    }
}

fn pseudo_random(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed;
    (0..len)
        .map(|_| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 33) as u8
        })
        .collect()
}

#[tokio::test]
async fn rclone_async_put_get_list_delete_about_and_config_rpcs() {
    let tmp = TempDir::new().unwrap();
    let mock_st = MockRcloneState::new(tmp.path().join("clouds"), 1001);
    let (addr, shutdown) = spawn_mock_rclone("127.0.0.1:0".parse().unwrap(), mock_st.clone()).await;

    let mut rc_cfg = RcloneConfig::new(format!("http://{addr}"), None, None, Duration::from_secs(10));
    rc_cfg.poll_interval = Duration::from_millis(10);
    let client = RcloneClient::new(rc_cfg).unwrap();

    let acc = AccountRef {
        id: "a1".to_owned(),
        provider_id: "pa1".to_owned(),
        rclone_remote: "mock_a1".to_owned(),
        rclone_base_path: "restic-proxy".to_owned(),
    };

    let src = tmp.path().join("sample.bin");
    let dst = tmp.path().join("downloaded.bin");
    let data = pseudo_random(4096, 11);
    std::fs::write(&src, &data).unwrap();

    client.mkdir(&acc, "critical/shards/aa").await.unwrap();
    client.put_file(&acc, &src, "critical/shards/aa/test.shard").await.unwrap();
    client.get_file(&acc, "critical/shards/aa/test.shard", &dst).await.unwrap();
    assert_eq!(std::fs::read(&dst).unwrap(), data);

    let rdata = client.get_range(&acc, "critical/shards/aa/test.shard", ByteRange { start: 10, end: 59 }).await.unwrap();
    assert!(!rdata.is_full_object);
    assert_eq!(rdata.bytes.as_ref(), &data[10..=59]);

    let entries = client.list_dir(&acc, "critical/shards/aa").await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].name, "test.shard");
    assert_eq!(entries[0].size, 4096);
    assert!(entries[0].mod_time.is_some());

    let q = client.about(&acc).await.unwrap().unwrap();
    assert_eq!(q.free_bytes, Some(7500));
    mock_st.about_unsupported.store(true, Ordering::SeqCst);
    assert!(client.about(&acc).await.unwrap().is_none());

    client.delete_file(&acc, "critical/shards/aa/test.shard").await.unwrap();
    client.delete_file(&acc, "critical/shards/aa/nonexistent.shard").await.unwrap();

    let dump = client.config_dump().await.unwrap();
    assert!(dump.get("mock_a1").is_some());
    client.config_create("new_r", "s3", json!({ "access_key_id": "k" })).await.unwrap();
    client.config_update("new_r", json!({ "token": "fresh" })).await.unwrap();
    client.config_delete("new_r").await.unwrap();

    let calls = mock_st.config_calls.lock().await;
    assert_eq!(calls[1].0, "config/create");
    assert_eq!(calls[1].1["opt"]["obscure"], true);
    assert_eq!(calls[1].1["opt"]["nonInteractive"], true);
    assert_eq!(calls[2].0, "config/update");
    assert_eq!(calls[2].1["opt"]["obscure"], true);
    assert_eq!(calls[2].1["opt"]["nonInteractive"], true);
    assert_eq!(calls[3].0, "config/delete");

    let _ = shutdown.send(());
}

#[tokio::test]
async fn client_cancel_during_upload_triggers_job_stop_and_cleans_staging() {
    let tmp = TempDir::new().unwrap();
    let mock_st = MockRcloneState::new(tmp.path().join("clouds"), 2002);
    mock_st.stall_jobs.store(true, Ordering::SeqCst);
    let (addr, shutdown) = spawn_mock_rclone("127.0.0.1:0".parse().unwrap(), mock_st.clone()).await;

    let mut rc_cfg = RcloneConfig::new(format!("http://{addr}"), None, None, Duration::from_secs(10));
    rc_cfg.poll_interval = Duration::from_millis(20);
    let rclone = Arc::new(RcloneClient::new(rc_cfg).unwrap());
    let cfg = Arc::new(v2_config(&tmp));
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let st = AppState::new(db.clone(), rclone.clone(), cfg.clone(), Arc::new(AtomicBool::new(true))).unwrap();
    let app = build_restic_router(st);

    let pack = pseudo_random(8192, 55);
    let hash = hex::encode(Sha256::digest(&pack));
    let h = hash.clone();
    let p = pack.clone();
    let a = app.clone();
    let handle = tokio::spawn(async move {
        let _ = a
            .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{h}")).body(Body::from(p)).unwrap())
            .await;
    });

    mock_st.job_started.notified().await;
    handle.abort();
    let _ = handle.await;

    // Give detached JobStopGuard and UploadCancelGuard a moment to run.
    for _ in 0..40 {
        if !mock_st.stopped_jobs.lock().await.is_empty() {
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM objects WHERE object_name = ?")
                .bind(&hash)
                .fetch_one(db.read_pool())
                .await
                .unwrap();
            if count == 0 {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(!mock_st.stopped_jobs.lock().await.is_empty(), "mock rclone must receive POST /job/stop");
    let staging_entries = std::fs::read_dir(&cfg.cache.staging_dir).unwrap().count();
    assert_eq!(staging_entries, 0, "staging directory must be empty after abort");

    // Disable stall and verify retry upload succeeds cleanly.
    mock_st.stall_jobs.store(false, Ordering::SeqCst);
    let resp = app
        .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack)).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let _ = shutdown.send(());
}

#[tokio::test]
async fn sidecar_unavailable_and_pid_change_preserve_zero_consecutive_errors() {
    let tmp = TempDir::new().unwrap();
    let mock_st = MockRcloneState::new(tmp.path().join("clouds"), 3003);
    let (addr, shutdown1) = spawn_mock_rclone("127.0.0.1:0".parse().unwrap(), mock_st.clone()).await;

    let mut rc_cfg = RcloneConfig::new(format!("http://{addr}"), None, None, Duration::from_secs(5));
    rc_cfg.poll_interval = Duration::from_millis(10);
    rc_cfg.connect_timeout = Duration::from_millis(500);
    let rclone = Arc::new(RcloneClient::new(rc_cfg).unwrap());

    let cfg = Arc::new(v2_config(&tmp));
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(LimitedStorageBackend::new(
        rclone.clone(),
        &cfg.providers,
        Some(db.clone()),
        Duration::from_secs(60),
    ));
    let st = AppState::new(db.clone(), storage, cfg, Arc::new(AtomicBool::new(true))).unwrap();
    let app = build_restic_router(st.clone());
    let metrics = build_metrics_router(st);

    // Baseline: /readyz = 200 and PID recorded.
    assert_eq!(metrics.clone().oneshot(Request::builder().uri("/readyz").body(Body::empty()).unwrap()).await.unwrap().status(), StatusCode::OK);

    // Kill mock rclone-rcd.
    let _ = shutdown1.send(());
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(
        metrics.clone().oneshot(Request::builder().uri("/readyz").body(Body::empty()).unwrap()).await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    let pack = pseudo_random(4096, 88);
    let hash = hex::encode(Sha256::digest(&pack));
    let fail_resp = app
        .clone()
        .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack.clone())).unwrap())
        .await
        .unwrap();
    assert_eq!(fail_resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    let max_errs: i64 = sqlx::query_scalar("SELECT MAX(consecutive_errors) FROM accounts")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(max_errs, 0, "SidecarUnavailable must never increment consecutive_errors");

    // Restart mock rclone-rcd on the same address with a NEW core/pid.
    mock_st.pid.store(4004, Ordering::SeqCst);
    let (_addr2, shutdown2) = spawn_mock_rclone(addr, mock_st).await;
    assert_eq!(
        metrics.oneshot(Request::builder().uri("/readyz").body(Body::empty()).unwrap()).await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(rclone.pid_epoch(), 1);

    let ok_resp = app
        .clone()
        .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack.clone())).unwrap())
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);

    let get_resp = app
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{hash}")).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    assert_eq!(get_resp.into_body().collect().await.unwrap().to_bytes().as_ref(), pack.as_slice());

    let _ = shutdown2.send(());
}

struct Flaky429Backend {
    inner: LocalFsBackend,
    fail_429: AtomicBool,
    in_flight: AtomicUsize,
    max_observed: AtomicUsize,
}

#[async_trait]
impl StorageBackend for Flaky429Backend {
    async fn put_file(&self, a: &AccountRef, lp: &Path, rp: &str) -> Result<(), StorageError> {
        let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_observed.fetch_max(cur, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(40)).await;
        let res = if self.fail_429.load(Ordering::SeqCst) {
            Err(StorageError::RateLimited("429 Too Many Requests".to_owned()))
        } else {
            self.inner.put_file(a, lp, rp).await
        };
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        res
    }
    async fn get_file(&self, a: &AccountRef, rp: &str, dp: &Path) -> Result<(), StorageError> { self.inner.get_file(a, rp, dp).await }
    async fn open_stream(&self, a: &AccountRef, rp: &str, r: Option<ByteRange>) -> Result<BoxedByteStream, StorageError> { self.inner.open_stream(a, rp, r).await }
    async fn get_range(&self, a: &AccountRef, rp: &str, r: ByteRange) -> Result<RangeData, StorageError> { self.inner.get_range(a, rp, r).await }
    async fn delete_file(&self, a: &AccountRef, rp: &str) -> Result<(), StorageError> { self.inner.delete_file(a, rp).await }
    async fn list_dir(&self, a: &AccountRef, rd: &str) -> Result<Vec<RemoteEntry>, StorageError> { self.inner.list_dir(a, rd).await }
    async fn mkdir(&self, a: &AccountRef, rd: &str) -> Result<(), StorageError> { self.inner.mkdir(a, rd).await }
    async fn about(&self, a: &AccountRef) -> Result<Option<RemoteQuota>, StorageError> { self.inner.about(a).await }
    async fn health_check(&self) -> Result<(), StorageError> { self.inner.health_check().await }
}

#[tokio::test]
async fn limiter_enforces_concurrency_and_429_cooldown_without_marking_dead() {
    let tmp = TempDir::new().unwrap();
    let cfg = v2_config(&tmp);
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();

    let flaky = Arc::new(Flaky429Backend {
        inner: LocalFsBackend::new(tmp.path().join("clouds")),
        fail_429: AtomicBool::new(false),
        in_flight: AtomicUsize::new(0),
        max_observed: AtomicUsize::new(0),
    });
    let prov = ProviderConfig {
        id: "mock-tier-a-1".to_owned(),
        tier: "A".to_owned(),
        max_concurrency: 2,
        rate_limit_rps: 500.0,
        tier_a_meta_reserve: 0.2,
    };
    let limited = Arc::new(LimitedStorageBackend::new(flaky.clone(), &[prov], Some(db.clone()), Duration::from_secs(60)));
    let acc = AccountRef {
        id: "mock-tier-a-1-acct".to_owned(),
        provider_id: "mock-tier-a-1".to_owned(),
        rclone_remote: "mock_a1".to_owned(),
        rclone_base_path: "restic-proxy".to_owned(),
    };

    let f = tmp.path().join("x.bin");
    std::fs::write(&f, b"hello").unwrap();
    let mut handles = Vec::new();
    for i in 0..5 {
        let l = Arc::clone(&limited);
        let a = acc.clone();
        let fp = f.clone();
        handles.push(tokio::spawn(async move { l.put_file(&a, &fp, &format!("f{i}.bin")).await }));
    }
    for h in handles {
        h.await.unwrap().unwrap();
    }
    assert!(flaky.max_observed.load(Ordering::SeqCst) <= 2, "semaphore must cap concurrency at 2");

    flaky.fail_429.store(true, Ordering::SeqCst);
    assert!(matches!(limited.put_file(&acc, &f, "rl.bin").await, Err(StorageError::RateLimited(_))));
    let status: String = sqlx::query_scalar("SELECT status FROM accounts WHERE id = 'mock-tier-a-1-acct'")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(status, "COOLDOWN", "429 must set COOLDOWN, never DEAD");
    // Subsequent call fails fast in cooldown without calling inner.
    assert!(matches!(limited.put_file(&acc, &f, "rl2.bin").await, Err(StorageError::RateLimited(_))));
}

struct HybridTestBackend {
    inner: LocalFsBackend,
    return_full_200: AtomicBool,
    range_calls: AtomicUsize,
    get_file_calls: AtomicUsize,
}

#[async_trait]
impl StorageBackend for HybridTestBackend {
    async fn put_file(&self, a: &AccountRef, lp: &Path, rp: &str) -> Result<(), StorageError> { self.inner.put_file(a, lp, rp).await }
    async fn get_file(&self, a: &AccountRef, rp: &str, dp: &Path) -> Result<(), StorageError> {
        self.get_file_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_file(a, rp, dp).await
    }
    async fn open_stream(&self, a: &AccountRef, rp: &str, r: Option<ByteRange>) -> Result<BoxedByteStream, StorageError> { self.inner.open_stream(a, rp, r).await }
    async fn get_range(&self, a: &AccountRef, rp: &str, r: ByteRange) -> Result<RangeData, StorageError> {
        self.range_calls.fetch_add(1, Ordering::SeqCst);
        if self.return_full_200.load(Ordering::SeqCst) {
            let tmp = NamedTmpPath::new();
            self.inner.get_file(a, rp, &tmp.0).await?;
            let bytes = Bytes::from(std::fs::read(&tmp.0)?);
            Ok(RangeData { bytes, is_full_object: true })
        } else {
            self.inner.get_range(a, rp, r).await
        }
    }
    async fn delete_file(&self, a: &AccountRef, rp: &str) -> Result<(), StorageError> { self.inner.delete_file(a, rp).await }
    async fn list_dir(&self, a: &AccountRef, rd: &str) -> Result<Vec<RemoteEntry>, StorageError> { self.inner.list_dir(a, rd).await }
    async fn mkdir(&self, a: &AccountRef, rd: &str) -> Result<(), StorageError> { self.inner.mkdir(a, rd).await }
    async fn about(&self, a: &AccountRef) -> Result<Option<RemoteQuota>, StorageError> { self.inner.about(a).await }
    async fn health_check(&self) -> Result<(), StorageError> { self.inner.health_check().await }
}

struct NamedTmpPath(PathBuf);
impl NamedTmpPath {
    fn new() -> Self { Self(std::env::temp_dir().join(format!("hybrid-test-{}.bin", uuid::Uuid::new_v4()))) }
}
impl Drop for NamedTmpPath {
    fn drop(&mut self) { let _ = std::fs::remove_file(&self.0); }
}

#[tokio::test]
async fn hybrid_range_tolerates_200_ok_and_escalates_bitrot_within_60s() {
    let tmp = TempDir::new().unwrap();
    let clouds = tmp.path().join("clouds");
    let backend = Arc::new(HybridTestBackend {
        inner: LocalFsBackend::new(&clouds),
        return_full_200: AtomicBool::new(false),
        range_calls: AtomicUsize::new(0),
        get_file_calls: AtomicUsize::new(0),
    });

    let cfg = Arc::new(v2_config(&tmp));
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let st = AppState::new(db.clone(), backend.clone(), cfg.clone(), Arc::new(AtomicBool::new(true))).unwrap();
    let app = build_restic_router(st.clone());

    let pack = pseudo_random(8192, 4242);
    let hash = hex::encode(Sha256::digest(&pack));
    assert_eq!(
        app.clone()
            .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack.clone())).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 1) Direct small range (< 1 MiB) uses get_range directly with 0 get_file calls.
    let r1 = app
        .clone()
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{hash}")).header(header::RANGE, "bytes=0-511").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r1.into_body().collect().await.unwrap().to_bytes().as_ref(), &pack[0..512]);
    assert_eq!(backend.range_calls.load(Ordering::SeqCst), 1);
    assert_eq!(backend.get_file_calls.load(Ordering::SeqCst), 0);

    // 2) Backend responding 200 OK full shard on Range request -> verifies SHA-256, caches in LRU, slices 512B.
    backend.return_full_200.store(true, Ordering::SeqCst);
    let r2 = app
        .clone()
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{hash}")).header(header::RANGE, "bytes=100-611").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r2.into_body().collect().await.unwrap().to_bytes().as_ref(), &pack[100..612]);
    assert!(!st.cache.is_empty(), "200 OK fallback must populate DiskLruCache");

    // 3) Bitrot escalation within 60s: fresh cache, corrupt shard 0 on disk, request Range twice.
    std::fs::remove_dir_all(st.cache.lru_dir()).unwrap();
    std::fs::create_dir_all(st.cache.lru_dir()).unwrap();
    let st_fresh = AppState::new(db.clone(), backend.clone(), cfg, Arc::new(AtomicBool::new(true))).unwrap();
    let app_fresh = build_restic_router(st_fresh);
    backend.return_full_200.store(false, Ordering::SeqCst);

    let (s0_remote, s0_path): (String, String) = sqlx::query_as(
        "SELECT a.rclone_remote, s.remote_path FROM object_shards s \
         JOIN objects o ON o.id = s.object_id JOIN accounts a ON a.id = s.account_id \
         WHERE o.object_name = ? AND s.shard_index = 0",
    )
    .bind(&hash)
    .fetch_one(db.read_pool())
    .await
    .unwrap();
    let full_s0 = clouds.join(s0_remote).join("restic-proxy").join(s0_path);
    let mut s0_bytes = std::fs::read(&full_s0).unwrap();
    s0_bytes[5] ^= 0xAA;
    std::fs::write(&full_s0, &s0_bytes).unwrap();

    // First Range returns raw direct bytes (corrupted byte 5).
    let bad = app_fresh
        .clone()
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{hash}")).header(header::RANGE, "bytes=0-511").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::PARTIAL_CONTENT);
    assert_ne!(bad.into_body().collect().await.unwrap().to_bytes().as_ref(), &pack[0..512]);

    // Second identical Range within 60s escalates to full-shard SHA-256 check -> detects bitrot -> RS heals!
    let healed = app_fresh
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{hash}")).header(header::RANGE, "bytes=0-511").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(healed.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(healed.into_body().collect().await.unwrap().to_bytes().as_ref(), &pack[0..512]);
}

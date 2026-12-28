use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::sync::Notify;
use tower::ServiceExt;

use restic_proxy::api::handlers::AppState;
use restic_proxy::api::router::build_restic_router;
use restic_proxy::config::{
    AccountConfig, AppConfig, CacheConfig, ProviderConfig, QuotasConfig, RepositoryConfig, RsConfig, ServerConfig,
};
use restic_proxy::db::reconcile::reconcile_config;
use restic_proxy::db::sqlite::Database;
use restic_proxy::storage::local_fs::LocalFsBackend;
use restic_proxy::storage::{AccountRef, BoxedByteStream, ByteRange, RangeData, RemoteEntry, RemoteQuota, StorageBackend, StorageError};

fn v1_config(tmp: &TempDir, num_tier_b: usize, tier_a_quota: i64, tier_a_reserve: f64) -> AppConfig {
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
    repositories.insert(
        "bulk".to_owned(),
        RepositoryConfig {
            policy_mode: "TIER_B_RS".to_owned(),
            append_only: false,
            primary_rs: RsConfig { k: 4, m: 3, min_tier_a_shards: 0, prefer_parity_on_tier_a: false },
            fallback_rs: None,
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
            rate_limit_rps: 50.0,
            tier_a_meta_reserve: tier_a_reserve,
        });
        accounts.push(AccountConfig {
            id: format!("{pid}-acct"),
            provider_id: pid,
            rclone_remote: format!("mock_a{i}"),
            rclone_base_path: "restic-proxy".to_owned(),
            quota_total_bytes: tier_a_quota,
            max_file_size_bytes: None,
            monthly_egress_bytes: None,
            monthly_ingress_bytes: None,
            rolling_24h_egress_bytes: None,
            monthly_class_a_ops: None,
            monthly_class_b_ops: None,
            quota_reset_day: 1,
        });
    }
    for i in 1..=num_tier_b {
        let pid = format!("mock-tier-b-{i}");
        providers.push(ProviderConfig {
            id: pid.clone(),
            tier: "B".to_owned(),
            max_concurrency: 4,
            rate_limit_rps: 50.0,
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
            rclone_op_timeout_secs: 30,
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

fn flip_one_byte_in_first_file(dir: &Path) -> std::path::PathBuf {
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        for entry in std::fs::read_dir(cur).unwrap() {
            let p = entry.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else if p.is_file() {
                let mut data = std::fs::read(&p).unwrap();
                data[0] ^= 0xFF;
                std::fs::write(&p, data).unwrap();
                return p;
            }
        }
    }
    panic!("no file found under {}", dir.display());
}

fn clear_dir_contents(dir: &Path) {
    if dir.exists() {
        std::fs::remove_dir_all(dir).unwrap();
    }
    std::fs::create_dir_all(dir).unwrap();
}

async fn setup_app(tmp: &TempDir, cfg: AppConfig, storage: Arc<dyn StorageBackend>) -> (AppState, axum::Router) {
    let cfg = Arc::new(cfg);
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let st = AppState::new(db, storage, cfg, Arc::new(AtomicBool::new(true))).unwrap();
    let app = build_restic_router(st.clone());
    (st, app)
}

async fn make_fresh_reader_state(st: &AppState) -> AppState {
    clear_dir_contents(st.cache.lru_dir());
    AppState::new(st.db.clone(), Arc::clone(&st.storage), Arc::clone(&st.config), Arc::clone(&st.ready)).unwrap()
}

fn pseudo_random_bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed;
    (0..len)
        .map(|_| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 33) as u8
        })
        .collect()
}

struct ControlledStorage {
    inner: LocalFsBackend,
    put_started: Arc<Notify>,
    put_gate: Arc<Notify>,
    get_started: Arc<Notify>,
    get_gate: Arc<Notify>,
    get_calls: Arc<AtomicUsize>,
    delay_put: Arc<AtomicBool>,
    delay_get: Arc<AtomicBool>,
}

#[async_trait]
impl StorageBackend for ControlledStorage {
    async fn put_file(&self, account: &AccountRef, local_path: &Path, remote_path: &str) -> Result<(), StorageError> {
        if self.delay_put.load(Ordering::SeqCst) {
            self.put_started.notify_waiters();
            self.put_gate.notified().await;
        }
        self.inner.put_file(account, local_path, remote_path).await
    }

    async fn get_file(&self, account: &AccountRef, remote_path: &str, dest_path: &Path) -> Result<(), StorageError> {
        self.get_calls.fetch_add(1, Ordering::SeqCst);
        if self.delay_get.load(Ordering::SeqCst) {
            self.get_started.notify_waiters();
            self.get_gate.notified().await;
        }
        self.inner.get_file(account, remote_path, dest_path).await
    }

    async fn open_stream(&self, account: &AccountRef, remote_path: &str, range: Option<ByteRange>) -> Result<BoxedByteStream, StorageError> {
        self.inner.open_stream(account, remote_path, range).await
    }

    async fn get_range(&self, account: &AccountRef, remote_path: &str, range: ByteRange) -> Result<RangeData, StorageError> {
        self.inner.get_range(account, remote_path, range).await
    }

    async fn delete_file(&self, account: &AccountRef, remote_path: &str) -> Result<(), StorageError> {
        self.inner.delete_file(account, remote_path).await
    }

    async fn list_dir(&self, account: &AccountRef, remote_dir: &str) -> Result<Vec<RemoteEntry>, StorageError> {
        self.inner.list_dir(account, remote_dir).await
    }

    async fn mkdir(&self, account: &AccountRef, remote_dir: &str) -> Result<(), StorageError> {
        self.inner.mkdir(account, remote_dir).await
    }

    async fn about(&self, account: &AccountRef) -> Result<Option<RemoteQuota>, StorageError> {
        self.inner.about(account).await
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        self.inner.health_check().await
    }
}

#[tokio::test]
async fn rs_upload_metadata_mirror_and_padded_suffix_range() {
    let tmp = TempDir::new().unwrap();
    let clouds = tmp.path().join("clouds");
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(&clouds));
    let (st, app) = setup_app(&tmp, v1_config(&tmp, 5, 1024 * 1024 * 1024, 0.20), storage).await;

    // Upload metadata -> mirrored on both Tier A accounts
    let snap = b"{\"tree\":\"deadbeef\",\"time\":\"2026-12-27T00:00:00Z\"}".to_vec();
    let snap_hash = hex::encode(Sha256::digest(&snap));
    assert_eq!(
        app.clone()
            .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/snapshots/{snap_hash}")).body(Body::from(snap)).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let meta_replicas: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT s.shard_role, p.tier, s.remote_path FROM object_shards s \
         JOIN objects o ON o.id = s.object_id JOIN providers p ON p.id = s.provider_id \
         WHERE o.repo_id = 'critical' AND o.file_type = 'snapshots' AND o.object_name = ?",
    )
    .bind(&snap_hash)
    .fetch_all(st.db.read_pool())
    .await
    .unwrap();
    assert_eq!(meta_replicas.len(), 2);
    for (role, tier, rp) in meta_replicas {
        assert_eq!(role, "REPLICA");
        assert_eq!(tier, "A");
        assert_eq!(rp, format!("critical/meta/snapshots/{snap_hash}"));
    }

    // Upload odd-length pack (2001B -> k=4, shard_size=502, tail padded by 7B) to critical (HYBRID_RS 4+2)
    let pack = pseudo_random_bytes(2001, 42);
    let hash = hex::encode(Sha256::digest(&pack));
    assert_eq!(
        app.clone()
            .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack.clone())).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let shards: Vec<(i64, String, String, String, String)> = sqlx::query_as(
        "SELECT s.shard_index, s.shard_role, p.tier, s.remote_path, s.sha256 FROM object_shards s \
         JOIN objects o ON o.id = s.object_id JOIN providers p ON p.id = s.provider_id \
         WHERE o.repo_id = 'critical' AND o.file_type = 'data' AND o.object_name = ? ORDER BY s.shard_index",
    )
    .bind(&hash)
    .fetch_all(st.db.read_pool())
    .await
    .unwrap();
    assert_eq!(shards.len(), 6);
    for (idx, role, tier, rp, s_sha) in shards {
        let expected_rp = format!("critical/shards/{}/{hash}.k4_m2_s{idx}_sz2001.{s_sha}", &hash[..2]);
        assert_eq!(rp, expected_rp);
        if idx < 4 {
            assert_eq!(role, "DATA");
            assert_eq!(tier, "B");
        } else {
            assert_eq!(role, "PARITY");
            assert_eq!(tier, "A");
        }
    }

    // Range: bytes=-512 spans k-2 (shard 2) and padded k-1 (shard 3)
    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/critical/data/{hash}"))
                .header(header::RANGE, "bytes=-512")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        resp.headers().get(header::CONTENT_RANGE).and_then(|v| v.to_str().ok()),
        Some("bytes 1489-2000/2001")
    );
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.len(), 512);
    assert_eq!(&body[..], &pack[pack.len() - 512..]);
}

#[tokio::test]
async fn chaos_hybrid_rs_survives_loss_of_1_tier_a_and_1_tier_b() {
    let tmp = TempDir::new().unwrap();
    let clouds = tmp.path().join("clouds");
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(&clouds));
    let (st, app) = setup_app(&tmp, v1_config(&tmp, 5, 1024 * 1024 * 1024, 0.20), storage).await;

    let pack = pseudo_random_bytes(131_073, 7);
    let hash = hex::encode(Sha256::digest(&pack));
    assert_eq!(
        app.oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack.clone())).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Find 1 Tier A remote and 1 Tier B remote that hold shards of this object.
    let remotes: Vec<(String, String)> = sqlx::query_as(
        "SELECT DISTINCT p.tier, a.rclone_remote FROM object_shards s \
         JOIN objects o ON o.id = s.object_id JOIN accounts a ON a.id = s.account_id \
         JOIN providers p ON p.id = s.provider_id WHERE o.object_name = ? ORDER BY p.tier, a.rclone_remote",
    )
    .bind(&hash)
    .fetch_all(st.db.read_pool())
    .await
    .unwrap();
    let tier_a_victim = remotes.iter().find(|(t, _)| t == "A").unwrap().1.clone();
    let tier_b_victim = remotes.iter().find(|(t, _)| t == "B").unwrap().1.clone();
    std::fs::remove_dir_all(clouds.join(tier_a_victim)).unwrap();
    std::fs::remove_dir_all(clouds.join(tier_b_victim)).unwrap();

    let st2 = make_fresh_reader_state(&st).await;
    let app2 = build_restic_router(st2);

    let full = app2
        .clone()
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{hash}")).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(full.status(), StatusCode::OK);
    assert_eq!(full.into_body().collect().await.unwrap().to_bytes().as_ref(), pack.as_slice());

    let range_resp = app2
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/critical/data/{hash}"))
                .header(header::RANGE, "bytes=-512")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(range_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(range_resp.into_body().collect().await.unwrap().to_bytes().as_ref(), &pack[pack.len() - 512..]);
}

#[tokio::test]
async fn chaos_tier_b_rs_survives_2_deleted_and_1_bitrot_simultaneously() {
    let tmp = TempDir::new().unwrap();
    let clouds = tmp.path().join("clouds");
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(&clouds));
    let (st, app) = setup_app(&tmp, v1_config(&tmp, 5, 1024 * 1024 * 1024, 0.20), storage).await;

    let pack = pseudo_random_bytes(250_003, 99);
    let hash = hex::encode(Sha256::digest(&pack));
    assert_eq!(
        app.oneshot(Request::builder().method(Method::POST).uri(format!("/bulk/data/{hash}")).body(Body::from(pack.clone())).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let remotes: Vec<(String, String)> = sqlx::query_as(
        "SELECT DISTINCT p.tier, a.rclone_remote FROM object_shards s \
         JOIN objects o ON o.id = s.object_id JOIN accounts a ON a.id = s.account_id \
         JOIN providers p ON p.id = s.provider_id WHERE o.object_name = ? ORDER BY p.tier, a.rclone_remote",
    )
    .bind(&hash)
    .fetch_all(st.db.read_pool())
    .await
    .unwrap();
    let a_victim = remotes.iter().find(|(t, _)| t == "A").unwrap().1.clone();
    let mut b_iter = remotes.iter().filter(|(t, _)| t == "B").map(|(_, r)| r.clone());
    let b_delete = b_iter.next().unwrap();
    let b_corrupt = b_iter.next().unwrap();

    std::fs::remove_dir_all(clouds.join(a_victim)).unwrap();
    std::fs::remove_dir_all(clouds.join(b_delete)).unwrap();
    flip_one_byte_in_first_file(&clouds.join(b_corrupt));

    let st2 = make_fresh_reader_state(&st).await;
    let app2 = build_restic_router(st2);

    let full = app2
        .clone()
        .oneshot(Request::builder().method(Method::GET).uri(format!("/bulk/data/{hash}")).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(full.status(), StatusCode::OK);
    assert_eq!(full.into_body().collect().await.unwrap().to_bytes().as_ref(), pack.as_slice());

    let range_resp = app2
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/bulk/data/{hash}"))
                .header(header::RANGE, "bytes=1000-5000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(range_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(range_resp.into_body().collect().await.unwrap().to_bytes().as_ref(), &pack[1000..=5000]);
}

#[tokio::test]
async fn chaos_metadata_mirror_survives_bitrot_on_one_tier_a() {
    let tmp = TempDir::new().unwrap();
    let clouds = tmp.path().join("clouds");
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(&clouds));
    let (st, app) = setup_app(&tmp, v1_config(&tmp, 5, 1024 * 1024 * 1024, 0.20), storage).await;

    let snap = b"{\"snapshot\":\"healthy-mirror-data\"}".to_vec();
    let hash = hex::encode(Sha256::digest(&snap));
    assert_eq!(
        app.oneshot(Request::builder().method(Method::POST).uri(format!("/critical/snapshots/{hash}")).body(Body::from(snap.clone())).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    flip_one_byte_in_first_file(&clouds.join("mock_a1"));
    let st2 = make_fresh_reader_state(&st).await;
    let app2 = build_restic_router(st2);

    let resp = app2
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/snapshots/{hash}")).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.into_body().collect().await.unwrap().to_bytes().as_ref(), snap.as_slice());
}

#[tokio::test]
async fn concurrent_post_returns_503_and_unrecoverable_can_be_reuploaded() {
    let tmp = TempDir::new().unwrap();
    let clouds = tmp.path().join("clouds");
    let ctrl = Arc::new(ControlledStorage {
        inner: LocalFsBackend::new(&clouds),
        put_started: Arc::new(Notify::new()),
        put_gate: Arc::new(Notify::new()),
        get_started: Arc::new(Notify::new()),
        get_gate: Arc::new(Notify::new()),
        get_calls: Arc::new(AtomicUsize::new(0)),
        delay_put: Arc::new(AtomicBool::new(true)),
        delay_get: Arc::new(AtomicBool::new(false)),
    });
    let (st, app) = setup_app(&tmp, v1_config(&tmp, 5, 1024 * 1024 * 1024, 0.20), ctrl.clone()).await;

    let pack = pseudo_random_bytes(8192, 123);
    let hash = hex::encode(Sha256::digest(&pack));

    let app1 = app.clone();
    let h1 = hash.clone();
    let p1 = pack.clone();
    let t1 = tokio::spawn(async move {
        app1.oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{h1}")).body(Body::from(p1)).unwrap())
            .await
            .unwrap()
    });

    ctrl.put_started.notified().await;

    let r_concurrent = app
        .clone()
        .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack.clone())).unwrap())
        .await
        .unwrap();
    assert_eq!(r_concurrent.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r_concurrent.headers().get(header::RETRY_AFTER).and_then(|v| v.to_str().ok()), Some("5"));

    ctrl.delay_put.store(false, Ordering::SeqCst);
    for _ in 0..6 {
        ctrl.put_gate.notify_waiters();
        tokio::task::yield_now().await;
    }
    assert_eq!(t1.await.unwrap().status(), StatusCode::OK);

    // Idempotent re-POST on COMMITTED returns 200 OK.
    let r_idem = app
        .clone()
        .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack.clone())).unwrap())
        .await
        .unwrap();
    assert_eq!(r_idem.status(), StatusCode::OK);

    // Mark object UNRECOVERABLE and delete remote shards; re-POST must restore COMMITTED and readable bytes.
    let mut tx = st.db.begin_write().await.unwrap();
    sqlx::query("UPDATE objects SET state = 'UNRECOVERABLE' WHERE object_name = ?").bind(&hash).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();

    let r_reupload = app
        .clone()
        .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack.clone())).unwrap())
        .await
        .unwrap();
    assert_eq!(r_reupload.status(), StatusCode::OK);

    let state: String = sqlx::query_scalar("SELECT state FROM objects WHERE object_name = ?")
        .bind(&hash)
        .fetch_one(st.db.read_pool())
        .await
        .unwrap();
    assert_eq!(state, "COMMITTED");

    let get_resp = app
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{hash}")).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    assert_eq!(get_resp.into_body().collect().await.unwrap().to_bytes().as_ref(), pack.as_slice());
}

#[tokio::test]
async fn singleflight_deduplicates_and_survives_client_cancellation_without_leak() {
    let tmp = TempDir::new().unwrap();
    let clouds = tmp.path().join("clouds");
    let ctrl = Arc::new(ControlledStorage {
        inner: LocalFsBackend::new(&clouds),
        put_started: Arc::new(Notify::new()),
        put_gate: Arc::new(Notify::new()),
        get_started: Arc::new(Notify::new()),
        get_gate: Arc::new(Notify::new()),
        get_calls: Arc::new(AtomicUsize::new(0)),
        delay_put: Arc::new(AtomicBool::new(false)),
        delay_get: Arc::new(AtomicBool::new(false)),
    });
    // Disable direct hybrid Range so this test exercises the Singleflight whole-shard-to-LRU path.
    let mut cfg = v1_config(&tmp, 5, 1024 * 1024 * 1024, 0.20);
    cfg.server.range_direct_threshold_kib = 0;
    let (st, app) = setup_app(&tmp, cfg, ctrl.clone()).await;

    let pack = pseudo_random_bytes(4096, 777);
    let hash = hex::encode(Sha256::digest(&pack));
    assert_eq!(
        app.clone()
            .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack.clone())).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Clear LRU and enable gated GET on a single-shard Range (shard 0 only).
    clear_dir_contents(st.cache.lru_dir());
    let st2 = AppState::new(st.db.clone(), ctrl.clone(), Arc::clone(&st.config), Arc::clone(&st.ready)).unwrap();
    let app2 = build_restic_router(st2.clone());
    ctrl.get_calls.store(0, Ordering::SeqCst);
    ctrl.delay_get.store(true, Ordering::SeqCst);

    let req_range = "bytes=0-127";
    let (a1, a2, a3) = (app2.clone(), app2.clone(), app2.clone());
    let (h1, h2, h3) = (hash.clone(), hash.clone(), hash.clone());

    let c1 = tokio::spawn(async move {
        a1.oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{h1}")).header(header::RANGE, req_range).body(Body::empty()).unwrap())
            .await
            .unwrap()
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
    });
    ctrl.get_started.notified().await;

    let c2 = tokio::spawn(async move {
        a2.oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{h2}")).header(header::RANGE, req_range).body(Body::empty()).unwrap())
            .await
            .unwrap()
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
    });
    let c3 = tokio::spawn(async move {
        a3.oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{h3}")).header(header::RANGE, req_range).body(Body::empty()).unwrap())
            .await
            .unwrap()
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
    });

    tokio::time::sleep(Duration::from_millis(50)).await;
    // Cancel client #1 mid-flight.
    c1.abort();
    let _ = c1.await;

    // Release the shared singleflight download.
    ctrl.delay_get.store(false, Ordering::SeqCst);
    ctrl.get_gate.notify_waiters();

    let b2 = c2.await.unwrap();
    let b3 = c3.await.unwrap();
    assert_eq!(b2.as_ref(), &pack[0..128]);
    assert_eq!(b3.as_ref(), &pack[0..128]);
    assert_eq!(ctrl.get_calls.load(Ordering::SeqCst), 1, "singleflight must fetch shard exactly once");
    assert_eq!(st2.reader.in_flight_count(), 0, "singleflight DashMap must not leak");
}

#[tokio::test]
async fn fallback_rs_activates_when_tier_a_saturated() {
    let tmp = TempDir::new().unwrap();
    let clouds = tmp.path().join("clouds");
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(&clouds));
    // Tier A quota = 1000B with 20% meta reserve => 800B data budget before saturation.
    let (st, app) = setup_app(&tmp, v1_config(&tmp, 6, 1000, 0.20), storage).await;

    // Mark Tier A accounts as having used 800B (metadata reserve still intact, data budget = 0).
    let mut tx = st.db.begin_write().await.unwrap();
    sqlx::query("UPDATE accounts SET managed_used_bytes = 800 WHERE provider_id LIKE 'mock-tier-a-%'")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let pack = pseudo_random_bytes(2048, 321);
    let hash = hex::encode(Sha256::digest(&pack));
    assert_eq!(
        app.clone()
            .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack.clone())).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let (used_fb, rs_k, rs_m): (i64, i64, i64) = sqlx::query_as(
        "SELECT used_fallback_rs, rs_k, rs_m FROM objects WHERE repo_id = 'critical' AND object_name = ?",
    )
    .bind(&hash)
    .fetch_one(st.db.read_pool())
    .await
    .unwrap();
    assert_eq!((used_fb, rs_k, rs_m), (1, 3, 3));

    let resp = app
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{hash}")).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.into_body().collect().await.unwrap().to_bytes().as_ref(), pack.as_slice());
}

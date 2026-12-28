use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tower::ServiceExt;

use restic_proxy::api::auth::{AuthRole, AuthState, hash_password, parse_htpasswd};
use restic_proxy::api::handlers::AppState;
use restic_proxy::api::router::{build_metrics_router, build_restic_router};
use restic_proxy::config::{
    AccountConfig, AppConfig, CacheConfig, ProviderConfig, QuotasConfig, RepositoryConfig, RsConfig, ServerConfig,
};
use restic_proxy::db::reconcile::reconcile_config;
use restic_proxy::db::recovery::recover_dirty_state;
use restic_proxy::db::sqlite::{Database, unix_now};
use restic_proxy::engine::quotas::{
    UsageDelta, daily_window_key, hourly_window_key, monthly_window_key, record_usage, sync_accounts_about,
};
use restic_proxy::storage::local_fs::LocalFsBackend;
use restic_proxy::storage::{
    AccountRef, BoxedByteStream, ByteRange, RangeData, RemoteEntry, RemoteQuota, StorageBackend, StorageError,
};

fn v3_config(tmp: &TempDir, num_tier_b: usize, tier_a_quota: i64, emergency_restore_mode: bool) -> AppConfig {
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
            rate_limit_rps: 500.0,
            tier_a_meta_reserve: 0.20,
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
            rclone_op_timeout_secs: 30,
            emergency_restore_mode,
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

fn basic_auth(user: &str, pass: &str) -> String {
    format!("Basic {}", STANDARD.encode(format!("{user}:{pass}")))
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

struct AboutMockBackend {
    inner: LocalFsBackend,
    fail_put_account: Option<String>,
    fail_sidecar: AtomicBool,
    about_free: Option<u64>,
}

#[async_trait]
impl StorageBackend for AboutMockBackend {
    async fn put_file(&self, a: &AccountRef, lp: &Path, rp: &str) -> Result<(), StorageError> {
        if self.fail_sidecar.load(Ordering::SeqCst) {
            return Err(StorageError::SidecarUnavailable("connection refused".to_owned()));
        }
        if self.fail_put_account.as_deref() == Some(a.id.as_str()) {
            return Err(StorageError::RateLimited("429 Too Many Requests".to_owned()));
        }
        self.inner.put_file(a, lp, rp).await
    }
    async fn get_file(&self, a: &AccountRef, rp: &str, dp: &Path) -> Result<(), StorageError> {
        self.inner.get_file(a, rp, dp).await
    }
    async fn open_stream(&self, a: &AccountRef, rp: &str, r: Option<ByteRange>) -> Result<BoxedByteStream, StorageError> {
        self.inner.open_stream(a, rp, r).await
    }
    async fn get_range(&self, a: &AccountRef, rp: &str, r: ByteRange) -> Result<RangeData, StorageError> {
        self.inner.get_range(a, rp, r).await
    }
    async fn delete_file(&self, a: &AccountRef, rp: &str) -> Result<(), StorageError> {
        self.inner.delete_file(a, rp).await
    }
    async fn list_dir(&self, a: &AccountRef, rd: &str) -> Result<Vec<RemoteEntry>, StorageError> {
        self.inner.list_dir(a, rd).await
    }
    async fn mkdir(&self, a: &AccountRef, rd: &str) -> Result<(), StorageError> {
        self.inner.mkdir(a, rd).await
    }
    async fn about(&self, _a: &AccountRef) -> Result<Option<RemoteQuota>, StorageError> {
        Ok(self.about_free.map(|f| RemoteQuota {
            total_bytes: Some(1_000_000),
            used_bytes: Some(1_000_000u64.saturating_sub(f)),
            free_bytes: Some(f),
        }))
    }
    async fn health_check(&self) -> Result<(), StorageError> {
        self.inner.health_check().await
    }
}

#[tokio::test]
async fn usage_windows_about_sync_and_tier_a_saturation_fallback() {
    let tmp = TempDir::new().unwrap();
    let cfg = Arc::new(v3_config(&tmp, 6, 1_000, false));
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();

    // Sync about() and verify remote_free_bytes populated.
    let backend = Arc::new(AboutMockBackend {
        inner: LocalFsBackend::new(tmp.path().join("clouds")),
        fail_put_account: None,
        fail_sidecar: AtomicBool::new(false),
        about_free: Some(150),
    });
    assert_eq!(sync_accounts_about(&db, backend.as_ref()).await, 8);
    let rf: Option<i64> = sqlx::query_scalar("SELECT remote_free_bytes FROM accounts WHERE id = 'mock-tier-a-1-acct'")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(rf, Some(150));

    // Reset remote_free_bytes to NULL (S3/R2 behavior) and set Tier A managed_used_bytes = 800
    // so data reserve is exhausted (1000 - 800 - 200 = 0) while metadata mirror still fits!
    let mut tx = db.begin_write().await.unwrap();
    sqlx::query("UPDATE accounts SET remote_free_bytes = NULL").execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE accounts SET managed_used_bytes = 800 WHERE provider_id LIKE 'mock-tier-a-%'")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let st = AppState::new(db.clone(), backend, cfg, Arc::new(AtomicBool::new(true))).unwrap();
    let app = build_restic_router(st.clone());

    let snap = b"{\"snap\":\"tier-a-meta\"}".to_vec();
    let snap_hash = hex::encode(Sha256::digest(&snap));
    assert_eq!(
        app.clone()
            .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/snapshots/{snap_hash}")).body(Body::from(snap)).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let pack = pseudo_random(2048, 333);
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
    .fetch_one(db.read_pool())
    .await
    .unwrap();
    assert_eq!((used_fb, rs_k, rs_m), (1, 3, 3));

    // Read back to record download usage too.
    let resp = app
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{hash}")).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.into_body().collect().await.unwrap().to_bytes().as_ref(), pack.as_slice());

    // Verify MONTHLY, DAILY, HOURLY usage rows exist and tracked uploads/downloads/ops.
    let now = unix_now();
    for (wtype, wkey) in [
        ("MONTHLY", monthly_window_key(now, 1)),
        ("DAILY", daily_window_key(now)),
        ("HOURLY", hourly_window_key(now)),
    ] {
        let (up, oa): (i64, i64) = sqlx::query_as(
            "SELECT COALESCE(SUM(bytes_uploaded), 0), COALESCE(SUM(ops_class_a), 0) \
             FROM account_usage_windows WHERE window_type = ? AND window_key = ?",
        )
        .bind(wtype)
        .bind(wkey)
        .fetch_one(db.read_pool())
        .await
        .unwrap();
        assert!(up > 0 && oa > 0, "expected upload usage in {wtype}");
    }
    let (down, ob): (i64, i64) = sqlx::query_as(
        "SELECT COALESCE(SUM(bytes_downloaded), 0), COALESCE(SUM(ops_class_b), 0) \
         FROM account_usage_windows WHERE window_type = 'HOURLY'",
    )
    .fetch_one(db.read_pool())
    .await
    .unwrap();
    assert!(down > 0 && ob > 0, "expected download usage in HOURLY");
}

#[tokio::test]
async fn emergency_restore_mode_bypasses_hard_egress_quota_on_read() {
    let tmp = TempDir::new().unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(tmp.path().join("clouds")));
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();

    let cfg_normal = Arc::new(v3_config(&tmp, 5, 1024 * 1024 * 1024, false));
    reconcile_config(&db, &cfg_normal).await.unwrap();
    let st_normal = AppState::new(db.clone(), Arc::clone(&storage), cfg_normal, Arc::new(AtomicBool::new(true))).unwrap();
    let app_normal = build_restic_router(st_normal);

    let snap = b"{\"snap\":\"egress-test\"}".to_vec();
    let hash = hex::encode(Sha256::digest(&snap));
    assert_eq!(
        app_normal
            .clone()
            .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/snapshots/{hash}")).body(Body::from(snap.clone())).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Exhaust rolling 24h egress on all Tier A accounts and clear LRU cache.
    std::fs::remove_dir_all(tmp.path().join("lru")).unwrap();
    std::fs::create_dir_all(tmp.path().join("lru")).unwrap();
    let mut tx = db.begin_write().await.unwrap();
    sqlx::query("UPDATE accounts SET rolling_24h_egress_bytes = 100 WHERE provider_id LIKE 'mock-tier-a-%'")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let now = unix_now();
    for id in ["mock-tier-a-1-acct", "mock-tier-a-2-acct"] {
        record_usage(&db, id, 1, now, UsageDelta { bytes_downloaded: 100, ..Default::default() })
            .await
            .unwrap();
    }

    // Normal mode rejects mirror read because all replicas exceeded hard egress limit.
    let resp_blocked = app_normal
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/snapshots/{hash}")).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp_blocked.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Emergency restore mode bypasses egress hard limit and returns the object.
    let cfg_emergency = Arc::new(v3_config(&tmp, 5, 1024 * 1024 * 1024, true));
    let st_emergency = AppState::new(db, storage, cfg_emergency, Arc::new(AtomicBool::new(true))).unwrap();
    let app_emergency = build_restic_router(st_emergency);
    let resp_ok = app_emergency
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/snapshots/{hash}")).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp_ok.status(), StatusCode::OK);
    assert_eq!(resp_ok.into_body().collect().await.unwrap().to_bytes().as_ref(), snap.as_slice());
}

#[tokio::test]
async fn upload_failover_succeeds_on_tier_b_and_tier_a_and_aborts_on_sidecar_error() {
    let tmp = TempDir::new().unwrap();
    // 2 Tier A + 6 Tier B so there is a spare Tier B provider for 4+2 failover.
    let cfg = Arc::new(v3_config(&tmp, 6, 1024 * 1024 * 1024, false));
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();

    // Fail mock-tier-b-1-acct -> writer must fail over to another Tier B provider and release reservation.
    let backend = Arc::new(AboutMockBackend {
        inner: LocalFsBackend::new(tmp.path().join("clouds")),
        fail_put_account: Some("mock-tier-b-1-acct".to_owned()),
        fail_sidecar: AtomicBool::new(false),
        about_free: None,
    });
    let st = AppState::new(db.clone(), backend.clone(), cfg.clone(), Arc::new(AtomicBool::new(true))).unwrap();
    let app = build_restic_router(st);

    let pack = pseudo_random(4096, 909);
    let hash = hex::encode(Sha256::digest(&pack));
    assert_eq!(
        app.clone()
            .oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack.clone())).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let used_failed_acct: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM object_shards s JOIN objects o ON o.id = s.object_id \
         WHERE o.object_name = ? AND s.account_id = 'mock-tier-b-1-acct'",
    )
    .bind(&hash)
    .fetch_one(db.read_pool())
    .await
    .unwrap();
    assert_eq!(used_failed_acct, 0, "failed account must not hold final committed shard");

    let reserved_sum: i64 = sqlx::query_scalar("SELECT COALESCE(SUM(quota_reserved_bytes), 0) FROM accounts")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(reserved_sum, 0);

    let got = app
        .oneshot(Request::builder().method(Method::GET).uri(format!("/critical/data/{hash}")).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(got.status(), StatusCode::OK);
    assert_eq!(got.into_body().collect().await.unwrap().to_bytes().as_ref(), pack.as_slice());

    // SidecarUnavailable must abort immediately without failover and leave quota_reserved_bytes == 0.
    backend.fail_sidecar.store(true, Ordering::SeqCst);
    let st2 = AppState::new(db.clone(), backend, cfg, Arc::new(AtomicBool::new(true))).unwrap();
    let app2 = build_restic_router(st2);
    let pack2 = pseudo_random(4096, 910);
    let hash2 = hex::encode(Sha256::digest(&pack2));
    assert_eq!(
        app2.oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash2}")).body(Body::from(pack2)).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let reserved_after: i64 = sqlx::query_scalar("SELECT COALESCE(SUM(quota_reserved_bytes), 0) FROM accounts")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(reserved_after, 0);

    // Tier A failover: 3 Tier A accounts, fail mock-tier-a-1-acct -> must fail over to mock-tier-a-3-acct.
    let tmp_a = TempDir::new().unwrap();
    let mut cfg_a = v3_config(&tmp_a, 5, 1024 * 1024 * 1024, false);
    cfg_a.providers.push(ProviderConfig {
        id: "mock-tier-a-3".to_owned(),
        tier: "A".to_owned(),
        max_concurrency: 4,
        rate_limit_rps: 500.0,
        tier_a_meta_reserve: 0.20,
    });
    cfg_a.accounts.push(AccountConfig {
        id: "mock-tier-a-3-acct".to_owned(),
        provider_id: "mock-tier-a-3".to_owned(),
        rclone_remote: "mock_a3".to_owned(),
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
    let cfg_a = Arc::new(cfg_a);
    let db_a = Database::open(&tmp_a.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db_a, &cfg_a).await.unwrap();
    let backend_a = Arc::new(AboutMockBackend {
        inner: LocalFsBackend::new(tmp_a.path().join("clouds")),
        fail_put_account: Some("mock-tier-a-1-acct".to_owned()),
        fail_sidecar: AtomicBool::new(false),
        about_free: None,
    });
    let st_a = AppState::new(db_a.clone(), backend_a, cfg_a, Arc::new(AtomicBool::new(true))).unwrap();
    let app_a = build_restic_router(st_a);
    let pack_a = pseudo_random(4096, 911);
    let hash_a = hex::encode(Sha256::digest(&pack_a));
    assert_eq!(
        app_a.oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash_a}")).body(Body::from(pack_a)).unwrap())
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let tier_a_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM object_shards s JOIN objects o ON o.id = s.object_id \
         JOIN providers p ON p.id = s.provider_id WHERE o.object_name = ? AND p.tier = 'A'",
    )
    .bind(&hash_a)
    .fetch_one(db_a.read_pool())
    .await
    .unwrap();
    assert_eq!(tier_a_count, 2, "Tier A failover must preserve min_tier_a_shards");
}

#[tokio::test]
async fn argon2_basic_auth_rbac_cache_and_reload() {
    let tmp = TempDir::new().unwrap();
    let cfg = Arc::new(v3_config(&tmp, 5, 1024 * 1024 * 1024, false));
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(tmp.path().join("clouds")));

    let h_backup = hash_password("backup-pw").unwrap();
    let h_admin = hash_password("admin-pw").unwrap();
    let htpasswd = format!(
        "critical:backup:backup:{h_backup}\n\
         critical:admin:admin:{h_admin}\n\
         bulk:backup:backup:{h_backup}\n\
         bulk:admin:admin:{h_admin}\n"
    );
    let auth = Arc::new(AuthState::from_htpasswd(&htpasswd).unwrap());
    let st = AppState::with_auth(db, storage, cfg, Arc::new(AtomicBool::new(true)), Arc::clone(&auth)).unwrap();
    let app = build_restic_router(st.clone());
    let metrics = build_metrics_router(st);

    // Health/ready remain unauthenticated.
    assert_eq!(
        metrics.oneshot(Request::builder().uri("/readyz").body(Body::empty()).unwrap()).await.unwrap().status(),
        StatusCode::OK
    );

    // Unauthenticated & wrong password -> 401 with WWW-Authenticate.
    let unauth = app
        .clone()
        .oneshot(Request::builder().method(Method::GET).uri("/bulk/data/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    assert!(unauth.headers().contains_key(header::WWW_AUTHENTICATE));

    let bad_pw = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/bulk/data/")
                .header(header::AUTHORIZATION, basic_auth("backup", "wrong"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_pw.status(), StatusCode::UNAUTHORIZED);

    // Admin initializes repo and config.
    assert_eq!(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/critical/?create=true")
                    .header(header::AUTHORIZATION, basic_auth("admin", "admin-pw"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/critical/config")
                    .header(header::AUTHORIZATION, basic_auth("admin", "admin-pw"))
                    .body(Body::from("restic-config"))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Verify moka/BLAKE3 cache populated.
    assert!(auth.cache_entry_count() >= 1);

    // Backup role: POST data OK, POST config/keys 403, DELETE data 403, POST+DELETE locks OK.
    let pack = b"auth-rbac-pack-payload".to_vec();
    let hash = hex::encode(Sha256::digest(&pack));
    assert_eq!(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/critical/data/{hash}"))
                    .header(header::AUTHORIZATION, basic_auth("backup", "backup-pw"))
                    .body(Body::from(pack))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/bulk/config")
                    .header(header::AUTHORIZATION, basic_auth("backup", "backup-pw"))
                    .body(Body::from("nope"))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/bulk/keys/{}", "a".repeat(64)))
                    .header(header::AUTHORIZATION, basic_auth("backup", "backup-pw"))
                    .body(Body::from("nope"))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::DELETE)
                    .uri(format!("/critical/data/{hash}"))
                    .header(header::AUTHORIZATION, basic_auth("backup", "backup-pw"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    let lock = b"{\"lock\":true}".to_vec();
    let lock_hash = hex::encode(Sha256::digest(&lock));
    assert_eq!(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/critical/locks/{lock_hash}"))
                    .header(header::AUTHORIZATION, basic_auth("backup", "backup-pw"))
                    .body(Body::from(lock))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::DELETE)
                    .uri(format!("/critical/locks/{lock_hash}"))
                    .header(header::AUTHORIZATION, basic_auth("backup", "backup-pw"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Admin can DELETE data even on append_only = true repository.
    assert_eq!(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::DELETE)
                    .uri(format!("/critical/data/{hash}"))
                    .header(header::AUTHORIZATION, basic_auth("admin", "admin-pw"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Reload rotates password & invalidates moka cache immediately.
    let new_h = hash_password("new-backup-pw").unwrap();
    let entries = parse_htpasswd(&format!("critical:backup:backup:{new_h}\n")).unwrap();
    assert_eq!(entries[0].role, AuthRole::Backup);
    auth.reload(entries);
    assert_eq!(auth.cache_entry_count(), 0);
    assert_eq!(
        app.clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/critical/data/")
                    .header(header::AUTHORIZATION, basic_auth("backup", "backup-pw"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        app.oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/critical/data/")
                .header(header::AUTHORIZATION, basic_auth("backup", "new-backup-pw"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
        .status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn recover_dirty_state_cleans_db_staging_and_reindexes_lru() {
    let tmp = TempDir::new().unwrap();
    let cfg = Arc::new(v3_config(&tmp, 5, 1024 * 1024 * 1024, false));
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(tmp.path().join("clouds")));
    let st = AppState::new(db.clone(), storage, Arc::clone(&cfg), Arc::new(AtomicBool::new(false))).unwrap();

    // Seed dirty staging entries and LRU entries (valid shard + stale .tmp.*).
    std::fs::create_dir_all(cfg.cache.staging_dir.join("put-stale")).unwrap();
    std::fs::write(cfg.cache.staging_dir.join("put-stale/raw"), b"partial").unwrap();
    std::fs::write(cfg.cache.staging_dir.join("stray.part"), b"stray").unwrap();

    let lru_payload = b"cached-lru-shard-bytes".to_vec();
    let lru_key = hex::encode(Sha256::digest(&lru_payload));
    let lru_sub = cfg.cache.lru_dir.join(&lru_key[..2]);
    std::fs::create_dir_all(&lru_sub).unwrap();
    std::fs::write(lru_sub.join(&lru_key), &lru_payload).unwrap();
    std::fs::write(cfg.cache.lru_dir.join(".tmp.crash"), b"garbage").unwrap();

    let now = unix_now();
    let mut tx = db.begin_write().await.unwrap();
    // 1) UPLOADING object with PENDING shard + leaked quota_reserved_bytes.
    let up_id = sqlx::query(
        "INSERT INTO objects (repo_id, file_type, object_name, sha256, size_bytes, storage_mode, rs_k, rs_m, shard_size_bytes, state, created_at, updated_at) \
         VALUES ('critical', 'data', ?, ?, 1000, 'RS', 4, 2, 250, 'UPLOADING', ?, ?)",
    )
    .bind("1".repeat(64))
    .bind("1".repeat(64))
    .bind(now)
    .bind(now)
    .execute(&mut *tx)
    .await
    .unwrap()
    .last_insert_rowid();
    sqlx::query(
        "INSERT INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, remote_path, sha256, size_bytes, state) \
         VALUES (?, 0, 'DATA', 'mock-tier-b-1', 'mock-tier-b-1-acct', 'critical/shards/11/orphan', ?, 250, 'PENDING')",
    )
    .bind(up_id)
    .bind("2".repeat(64))
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("UPDATE accounts SET quota_reserved_bytes = 99999 WHERE id = 'mock-tier-b-1-acct'")
        .execute(&mut *tx)
        .await
        .unwrap();

    // 2) COMMITTED object with a MIGRATING shard.
    let cm_id = sqlx::query(
        "INSERT INTO objects (repo_id, file_type, object_name, sha256, size_bytes, storage_mode, rs_k, rs_m, shard_size_bytes, state, created_at, updated_at) \
         VALUES ('critical', 'data', ?, ?, 500, 'MIRROR', 1, 0, 500, 'COMMITTED', ?, ?)",
    )
    .bind("3".repeat(64))
    .bind("3".repeat(64))
    .bind(now)
    .bind(now)
    .execute(&mut *tx)
    .await
    .unwrap()
    .last_insert_rowid();
    sqlx::query(
        "INSERT INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, remote_path, sha256, size_bytes, state) \
         VALUES (?, 0, 'REPLICA', 'mock-tier-a-1', 'mock-tier-a-1-acct', 'critical/meta/snapshots/s1', ?, 500, 'MIGRATING')",
    )
    .bind(cm_id)
    .bind("3".repeat(64))
    .execute(&mut *tx)
    .await
    .unwrap();

    // 3) One expired RUNNING job and one active RUNNING job.
    sqlx::query(
        "INSERT INTO background_jobs (dedup_key, job_type, target_id, status, priority, attempts, run_after, locked_until, created_at) \
         VALUES ('expired-job', 'HEAL_OBJECT', '1', 'RUNNING', 10, 1, ?, ?, ?)",
    )
    .bind(now - 100)
    .bind(now - 10)
    .bind(now - 100)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO background_jobs (dedup_key, job_type, target_id, status, priority, attempts, run_after, locked_until, created_at) \
         VALUES ('active-job', 'HEAL_OBJECT', '2', 'RUNNING', 10, 1, ?, ?, ?)",
    )
    .bind(now - 10)
    .bind(now + 600)
    .bind(now - 10)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let report = recover_dirty_state(&db, &cfg.cache.staging_dir, &st.cache).await.unwrap();
    assert_eq!(report.orphaned_shards, 1);
    assert_eq!(report.enqueued_delete_jobs, 1);
    assert_eq!(report.cleaned_uploading_objects, 1);
    assert_eq!(report.restored_migrating_shards, 1);
    assert_eq!(report.released_expired_jobs, 1);
    assert_eq!(report.purged_staging_entries, 2);
    assert_eq!(report.reindexed_lru_files, 1);
    assert_eq!(report.reindexed_lru_bytes, lru_payload.len() as u64);

    // staging_dir itself must still exist and be empty.
    assert!(cfg.cache.staging_dir.is_dir());
    assert_eq!(std::fs::read_dir(&cfg.cache.staging_dir).unwrap().count(), 0);

    // LRU reindexed and stale temp file removed.
    assert!(!cfg.cache.lru_dir.join(".tmp.crash").exists());
    assert!(st.cache.get_path(&lru_key).is_some());

    // SQLite invariants.
    let uploading: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM objects WHERE state = 'UPLOADING'")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    let pending_or_mig: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM object_shards WHERE state IN ('PENDING', 'MIGRATING')")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    let reserved: i64 = sqlx::query_scalar("SELECT COALESCE(SUM(quota_reserved_bytes), 0) FROM accounts")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!((uploading, pending_or_mig, reserved), (0, 0, 0));

    let payload_str: String = sqlx::query_scalar(
        "SELECT payload FROM background_jobs WHERE job_type = 'DELETE_REMOTE_SHARD' AND status = 'PENDING'",
    )
    .fetch_one(db.read_pool())
    .await
    .unwrap();
    let payload_json: Value = serde_json::from_str(&payload_str).unwrap();
    assert_eq!(payload_json["remote_path"], "critical/shards/11/orphan");
    assert_eq!(payload_json["rclone_remote"], "mock_b1");

    let expired_status: String = sqlx::query_scalar("SELECT status FROM background_jobs WHERE dedup_key = 'expired-job'")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    let active_status: String = sqlx::query_scalar("SELECT status FROM background_jobs WHERE dedup_key = 'active-job'")
        .fetch_one(db.read_pool())
        .await
        .unwrap();
    assert_eq!(expired_status, "PENDING");
    assert_eq!(active_status, "RUNNING");
}

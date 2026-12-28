use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use axum::{body::Body, http::{Method, Request, StatusCode, header}};
use http_body_util::BodyExt;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tower::ServiceExt;

use restic_proxy::api::handlers::AppState;
use restic_proxy::api::router::{build_metrics_router, build_restic_router};
use restic_proxy::config::{AccountConfig, AppConfig, CacheConfig, ProviderConfig, QuotasConfig, RepositoryConfig, RsConfig, ServerConfig};
use restic_proxy::db::reconcile::reconcile_config;
use restic_proxy::db::sqlite::{Database, unix_now};
use restic_proxy::storage::{StorageBackend, local_fs::LocalFsBackend};

fn test_config(tmp: &TempDir) -> AppConfig {
    let mut repositories = BTreeMap::new();
    repositories.insert("bulk".to_owned(), RepositoryConfig {
        policy_mode: "TIER_A_MIRROR".to_owned(),
        append_only: false,
        primary_rs: RsConfig { k: 1, m: 0, min_tier_a_shards: 1, prefer_parity_on_tier_a: false },
        fallback_rs: None,
    });
    AppConfig {
        server: ServerConfig {
            bind_addr: "127.0.0.1:0".to_owned(), metrics_addr: "127.0.0.1:0".to_owned(), admin_addr: "127.0.0.1:0".to_owned(),
            tls_cert_path: None, tls_key_path: None, max_upload_size_mib: 16, max_concurrent_rs_ops: 2,
            range_direct_threshold_kib: 1024, rclone_op_timeout_secs: 30, emergency_restore_mode: false,
        },
        vault: None,
        cache: CacheConfig { lru_dir: tmp.path().join("lru"), lru_max_size_gib: 1.0, staging_dir: tmp.path().join("staging") },
        quotas: QuotasConfig::default(),
        maintenance: Default::default(),
        recovery: Default::default(),
        repositories,
        providers: vec![ProviderConfig { id: "mock-a".to_owned(), tier: "A".to_owned(), max_concurrency: 4, rate_limit_rps: 50.0, tier_a_meta_reserve: 0.15 }],
        accounts: vec![AccountConfig {
            id: "mock-a-1".to_owned(), provider_id: "mock-a".to_owned(), rclone_remote: "mock_a1".to_owned(), rclone_base_path: "proxy".to_owned(),
            quota_total_bytes: 10 * 1024 * 1024 * 1024, max_file_size_bytes: None, monthly_egress_bytes: None,
            monthly_ingress_bytes: None, rolling_24h_egress_bytes: None, monthly_class_a_ops: None, monthly_class_b_ops: None, quota_reset_day: 1,
        }],
    }
}

#[tokio::test]
async fn twenty_concurrent_writes_and_reads_without_sqlite_busy() {
    let tmp = TempDir::new().unwrap();
    let cfg = test_config(&tmp);
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();

    let mut handles = Vec::new();
    for i in 0..20usize {
        let db_w = db.clone();
        handles.push(tokio::spawn(async move {
            let payload = format!("lock-payload-{i}");
            let hash = hex::encode(Sha256::digest(payload.as_bytes()));
            let mut tx = db_w.begin_write().await.expect("no SQLITE_BUSY");
            sqlx::query("INSERT INTO restic_locks (repo_id, lock_name, body, size_bytes, created_at) VALUES ('bulk', ?, ?, ?, ?)")
                .bind(&hash).bind(payload.as_bytes()).bind(payload.len() as i64).bind(unix_now())
                .execute(&mut *tx).await.unwrap();
            tx.commit().await.unwrap();
        }));
        let db_r = db.clone();
        handles.push(tokio::spawn(async move {
            let _: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM restic_locks").fetch_one(db_r.read_pool()).await.unwrap();
        }));
    }
    for h in handles { h.await.unwrap(); }
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM restic_locks").fetch_one(db.read_pool()).await.unwrap();
    assert_eq!(count, 20);
}

#[tokio::test]
async fn restic_rest_v2_router_flow() {
    let tmp = TempDir::new().unwrap();
    let cfg = Arc::new(test_config(&tmp));
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(tmp.path().join("clouds")));
    let st = AppState::new(db, storage, cfg, Arc::new(AtomicBool::new(true))).unwrap();
    let (app, metrics) = (build_restic_router(st.clone()), build_metrics_router(st));

    assert_eq!(metrics.oneshot(Request::builder().uri("/readyz").body(Body::empty()).unwrap()).await.unwrap().status(), StatusCode::OK);
    assert_eq!(app.clone().oneshot(Request::builder().method(Method::POST).uri("/bulk/?create=true").body(Body::empty()).unwrap()).await.unwrap().status(), StatusCode::OK);

    let cfg_body = b"encrypted-restic-config".to_vec();
    assert_eq!(app.clone().oneshot(Request::builder().method(Method::POST).uri("/bulk/config").body(Body::from(cfg_body.clone())).unwrap()).await.unwrap().status(), StatusCode::OK);
    assert_eq!(app.clone().oneshot(Request::builder().method(Method::POST).uri("/bulk/config").body(Body::from(cfg_body)).unwrap()).await.unwrap().status(), StatusCode::CONFLICT);

    let pack = b"0123456789abcdef-restic-pack".to_vec();
    let hash = hex::encode(Sha256::digest(&pack));
    assert_eq!(app.clone().oneshot(Request::builder().method(Method::POST).uri(format!("/bulk/data/{hash}")).body(Body::from(pack.clone())).unwrap()).await.unwrap().status(), StatusCode::OK);

    let resp = app.clone().oneshot(Request::builder().method(Method::GET).uri(format!("/bulk/data/{hash}")).header(header::RANGE, "bytes=10-15").body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(&resp.into_body().collect().await.unwrap().to_bytes()[..], &pack[10..=15]);

    let resp = app.clone().oneshot(Request::builder().method(Method::GET).uri("/bulk/data/").header(header::ACCEPT, "application/vnd.x.restic.rest.v2").body(Body::empty()).unwrap()).await.unwrap();
    let list: serde_json::Value = serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(list[0]["name"], hash);
    assert_eq!(list[0]["size"], pack.len());

    assert_eq!(app.oneshot(Request::builder().method(Method::DELETE).uri(format!("/bulk/data/{hash}")).body(Body::empty()).unwrap()).await.unwrap().status(), StatusCode::OK);
}

#[tokio::test]
async fn restic_locks_stay_local_and_follow_rest_v2() {
    let tmp = TempDir::new().unwrap();
    let cfg = Arc::new(test_config(&tmp));
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let clouds_dir = tmp.path().join("clouds");
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(clouds_dir.clone()));
    let st = AppState::new(db, storage, cfg, Arc::new(AtomicBool::new(true))).unwrap();
    let app = build_restic_router(st);

    let lock = br#"{"time":"2026-12-26T10:00:00Z","exclusive":false}"#.to_vec();
    let hash = hex::encode(Sha256::digest(&lock));
    let wrong_hash = "0".repeat(64);
    let expected_len = lock.len().to_string();

    assert_eq!(
        app.clone().oneshot(Request::builder().method(Method::POST).uri(format!("/bulk/locks/{wrong_hash}")).body(Body::from(lock.clone())).unwrap()).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        app.clone().oneshot(Request::builder().method(Method::POST).uri(format!("/bulk/locks/{hash}")).body(Body::from(lock.clone())).unwrap()).await.unwrap().status(),
        StatusCode::OK
    );
    assert!(!clouds_dir.exists(), "locks must never be written to StorageBackend");

    let head = app.clone().oneshot(Request::builder().method(Method::HEAD).uri(format!("/bulk/locks/{hash}")).body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers().get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()), Some(expected_len.as_str()));

    let get = app.clone().oneshot(Request::builder().method(Method::GET).uri(format!("/bulk/locks/{hash}")).body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(get.status(), StatusCode::OK);
    assert_eq!(&get.into_body().collect().await.unwrap().to_bytes()[..], &lock[..]);

    let list_v2 = app.clone().oneshot(Request::builder().method(Method::GET).uri("/bulk/locks").header(header::ACCEPT, "application/vnd.x.restic.rest.v2").body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(list_v2.status(), StatusCode::OK);
    let body_v2: serde_json::Value = serde_json::from_slice(&list_v2.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body_v2[0]["name"], hash);
    assert_eq!(body_v2[0]["size"], lock.len());

    let list_v1 = app.clone().oneshot(Request::builder().method(Method::GET).uri("/bulk/locks/").body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(list_v1.status(), StatusCode::OK);
    let body_v1: serde_json::Value = serde_json::from_slice(&list_v1.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body_v1[0], hash);

    assert_eq!(
        app.clone().oneshot(Request::builder().method(Method::DELETE).uri(format!("/bulk/locks/{hash}")).body(Body::empty()).unwrap()).await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        app.oneshot(Request::builder().method(Method::GET).uri(format!("/bulk/locks/{hash}")).body(Body::empty()).unwrap()).await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn range_416_idempotency_and_append_only_enforcement() {
    let tmp = TempDir::new().unwrap();
    let mut cfg = test_config(&tmp);
    cfg.repositories.insert("critical".to_owned(), RepositoryConfig {
        policy_mode: "TIER_A_MIRROR".to_owned(),
        append_only: true,
        primary_rs: RsConfig { k: 1, m: 0, min_tier_a_shards: 1, prefer_parity_on_tier_a: false },
        fallback_rs: None,
    });
    let cfg = Arc::new(cfg);
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(tmp.path().join("clouds")));
    let st = AppState::new(db, storage, cfg, Arc::new(AtomicBool::new(true))).unwrap();
    let app = build_restic_router(st);

    let pack = b"restic-pack-payload-for-range-and-idempotency".to_vec();
    let hash = hex::encode(Sha256::digest(&pack));
    let expected_len = pack.len().to_string();
    let expected_cr = format!("bytes */{}", pack.len());

    assert_eq!(
        app.clone().oneshot(Request::builder().method(Method::POST).uri(format!("/bulk/data/{hash}")).body(Body::from("tampered")).unwrap()).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        app.clone().oneshot(Request::builder().method(Method::POST).uri(format!("/bulk/data/{hash}")).body(Body::from(pack.clone())).unwrap()).await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        app.clone().oneshot(Request::builder().method(Method::POST).uri(format!("/bulk/data/{hash}")).body(Body::from(pack.clone())).unwrap()).await.unwrap().status(),
        StatusCode::OK
    );

    let head = app.clone().oneshot(Request::builder().method(Method::HEAD).uri(format!("/bulk/data/{hash}")).body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers().get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()), Some(expected_len.as_str()));

    let oob = app.clone().oneshot(Request::builder().method(Method::GET).uri(format!("/bulk/data/{hash}")).header(header::RANGE, "bytes=9999-10000").body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(oob.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(oob.headers().get(header::CONTENT_RANGE).and_then(|v| v.to_str().ok()), Some(expected_cr.as_str()));

    let full = app.clone().oneshot(Request::builder().method(Method::GET).uri(format!("/bulk/data/{hash}")).body(Body::empty()).unwrap()).await.unwrap();
    assert_eq!(full.status(), StatusCode::OK);
    assert_eq!(&full.into_body().collect().await.unwrap().to_bytes()[..], &pack[..]);

    assert_eq!(
        app.clone().oneshot(Request::builder().method(Method::POST).uri(format!("/critical/data/{hash}")).body(Body::from(pack)).unwrap()).await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        app.oneshot(Request::builder().method(Method::DELETE).uri(format!("/critical/data/{hash}")).body(Body::empty()).unwrap()).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
}

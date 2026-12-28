use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, RwLock};

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use restic_proxy::api::auth::AuthState;
use restic_proxy::api::handlers::AppState;
use restic_proxy::api::router::build_restic_router;
use restic_proxy::config::AppConfig;
use restic_proxy::db::reconcile::reconcile_config;
use restic_proxy::db::sqlite::{Database, unix_now};
use restic_proxy::recovery::backup::{CATALOG_DIR, parse_catalog_snapshot_ts, run_db_backup};
use restic_proxy::recovery::crypto::{
    BackupKeyRing, decrypt_bytes, decrypt_zstd_file, encrypt_bytes, encrypt_zstd_file, inspect_header,
};
use restic_proxy::recovery::dr::{
    parse_shard_filename, rebuild_catalog_scenario_c, recover_scenario_a, recover_scenario_b,
};
use restic_proxy::recovery::inventory::{
    TargetsInventory, pull_inventory_encrypted, push_inventory_encrypted, push_restic_client_cache,
};
use restic_proxy::recovery::resolve_state_provider_accounts;
use restic_proxy::recovery::restore::{
    K8sRestoreOptions, RestoreMode, StandaloneRestoreOptions, StorageClassResolver,
    generate_k8s_restore_manifests, run_standalone_restore,
};
use restic_proxy::recovery::tombstones::TombstoneManager;
use restic_proxy::storage::local_fs::LocalFsBackend;
use restic_proxy::storage::{AccountRef, StorageBackend, StorageError};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tower::ServiceExt;

const KEY1: &str = "1:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const KEY1_AND_2: &str = "1:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef,2:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

fn make_config(tmp: &Path) -> AppConfig {
    let toml_str = format!(
        r#"
[server]
bind_addr = "127.0.0.1:0"
metrics_addr = "127.0.0.1:0"
admin_addr = "127.0.0.1:0"
max_upload_size_mib = 64
max_concurrent_rs_ops = 2
range_direct_threshold_kib = 1024
rclone_op_timeout_secs = 30

[cache]
lru_dir = "{lru}"
lru_max_size_gib = 1.0
staging_dir = "{staging}"

[maintenance]
db_backup_retention_count = 4

[recovery]
state_providers = ["pa1", "pa2"]
sync_restic_client_cache = true
restic_cache_max_mib = 64
max_parallel_restores = 1

[repositories.critical]
policy_mode = "HYBRID_RS"
append_only = false
primary_rs = {{ k = 4, m = 2, min_tier_a_shards = 2, prefer_parity_on_tier_a = true }}
fallback_rs = {{ k = 3, m = 3, min_tier_a_shards = 0 }}

[[providers]]
id = "pa1"
tier = "A"
tier_a_meta_reserve = 0.20
[[providers]]
id = "pa2"
tier = "A"
tier_a_meta_reserve = 0.20
[[providers]]
id = "pb1"
tier = "B"
[[providers]]
id = "pb2"
tier = "B"
[[providers]]
id = "pb3"
tier = "B"
[[providers]]
id = "pb4"
tier = "B"

[[accounts]]
id = "a1"
provider_id = "pa1"
rclone_remote = "mock_a1"
rclone_base_path = "proxy"
quota_total_bytes = 104857600
[[accounts]]
id = "a2"
provider_id = "pa2"
rclone_remote = "mock_a2"
rclone_base_path = "proxy"
quota_total_bytes = 104857600
[[accounts]]
id = "b1"
provider_id = "pb1"
rclone_remote = "mock_b1"
rclone_base_path = "proxy"
quota_total_bytes = 104857600
[[accounts]]
id = "b2"
provider_id = "pb2"
rclone_remote = "mock_b2"
rclone_base_path = "proxy"
quota_total_bytes = 104857600
[[accounts]]
id = "b3"
provider_id = "pb3"
rclone_remote = "mock_b3"
rclone_base_path = "proxy"
quota_total_bytes = 104857600
[[accounts]]
id = "b4"
provider_id = "pb4"
rclone_remote = "mock_b4"
rclone_base_path = "proxy"
quota_total_bytes = 104857600
"#,
        lru = tmp.join("lru").display(),
        staging = tmp.join("staging").display(),
    );
    toml::from_str(&toml_str).unwrap()
}

fn make_router(
    db: Database,
    storage: Arc<dyn StorageBackend>,
    cfg: &AppConfig,
) -> (axum::Router, Arc<AtomicBool>) {
    let dirty = Arc::new(AtomicBool::new(false));
    let shared_cfg = Arc::new(RwLock::new(cfg.clone()));
    let tm = Arc::new(TombstoneManager::new(
        db.clone(),
        Arc::clone(&storage),
        shared_cfg,
        cfg.cache.staging_dir.clone(),
    ));
    let st = AppState::with_auth_and_recovery(
        db,
        storage,
        Arc::new(cfg.clone()),
        Arc::new(AtomicBool::new(true)),
        Arc::new(AuthState::disabled()),
        Arc::clone(&dirty),
        Some(tm),
    )
    .unwrap();
    (build_restic_router(st), dirty)
}

async fn put_obj(app: &axum::Router, ft: &str, name: &str, data: &[u8]) {
    let uri = if ft == "config" {
        "/critical/config".to_owned()
    } else {
        format!("/critical/{ft}/{name}")
    };
    let resp = app
        .clone()
        .oneshot(Request::builder().method(Method::POST).uri(uri).body(Body::from(data.to_vec())).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

async fn get_obj(app: &axum::Router, ft: &str, name: &str) -> (StatusCode, Vec<u8>) {
    let uri = if ft == "config" {
        "/critical/config".to_owned()
    } else {
        format!("/critical/{ft}/{name}")
    };
    let resp = app
        .clone()
        .oneshot(Request::builder().method(Method::GET).uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes().to_vec();
    (status, body)
}

async fn del_obj(app: &axum::Router, ft: &str, name: &str) {
    let uri = format!("/critical/{ft}/{name}");
    let resp = app
        .clone()
        .oneshot(Request::builder().method(Method::DELETE).uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

#[tokio::test]
async fn crypto_streaming_roundtrip_rotation_and_tamper_rejection() {
    let tmp = TempDir::new().unwrap();
    let ring1 = BackupKeyRing::parse(KEY1).unwrap();
    let ring12 = BackupKeyRing::parse(KEY1_AND_2).unwrap();

    // Empty, small, and multi-chunk (> 256 KiB)
    for size in [0usize, 13, 300_000] {
        let data: Vec<u8> = (0..size).map(|i| ((i * 31 + 7) % 251) as u8).collect();
        let src = tmp.path().join(format!("plain-{size}.bin"));
        let enc = tmp.path().join(format!("enc-{size}.bin"));
        let dec = tmp.path().join(format!("dec-{size}.bin"));
        fs::write(&src, &data).unwrap();

        let (kid, _) = encrypt_zstd_file(&src, &enc, &ring1).await.unwrap();
        assert_eq!(kid, 1);
        assert_eq!(inspect_header(&enc).unwrap(), 1);

        // Decryption works with rotated ring containing both key 1 and key 2.
        let used_kid = decrypt_zstd_file(&enc, &dec, &ring12).await.unwrap();
        assert_eq!(used_kid, 1);
        assert_eq!(fs::read(&dec).unwrap(), data);

        // Tamper one ciphertext byte -> rejected.
        let mut tampered = fs::read(&enc).unwrap();
        let idx = tampered.len() - 1;
        tampered[idx] ^= 0xff;
        let bad = tmp.path().join(format!("bad-{size}.bin"));
        fs::write(&bad, &tampered).unwrap();
        assert!(decrypt_zstd_file(&bad, &dec, &ring12).await.is_err());

        // Truncate -> rejected.
        let trunc = tmp.path().join(format!("trunc-{size}.bin"));
        fs::write(&trunc, &tampered[..tampered.len() - 5]).unwrap();
        assert!(decrypt_zstd_file(&trunc, &dec, &ring12).await.is_err());
    }

    // Encrypting with rotated ring uses highest key_id (2) and fails with old ring1.
    let ct = encrypt_bytes(b"secret inventory", true, &ring12).unwrap();
    assert!(decrypt_bytes(&ct, &ring1).is_err());
    assert_eq!(decrypt_bytes(&ct, &ring12).unwrap(), b"secret inventory");
}

#[tokio::test]
async fn backup_db_retention_tombstone_purge_and_premigration_check() {
    let tmp = TempDir::new().unwrap();
    let cfg = make_config(tmp.path());
    let ring = BackupKeyRing::parse(KEY1).unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(tmp.path().join("clouds")));
    let db_path = tmp.path().join("catalog.db");

    // Pre-migration detection on brand new DB before running migrations.
    let raw_db = Database::open_without_migrations(&db_path).await.unwrap();
    assert!(raw_db.has_pending_migrations().await.unwrap());
    raw_db.run_migrations().await.unwrap();
    assert!(!raw_db.has_pending_migrations().await.unwrap());
    reconcile_config(&raw_db, &cfg).await.unwrap();

    // Seed old tombstone (< T0) and verify retention keeps only 4 snapshots.
    let old_ts = unix_now() - 120;
    let old_tomb_rel = format!("_system/tombstones/critical/{old_ts}_11111111-1111-1111-1111-111111111111.log");
    let old_file = tmp.path().join("old.log");
    fs::write(&old_file, "{}\n").unwrap();
    let state_accts = resolve_state_provider_accounts(&cfg, Some(&raw_db)).await;
    for a in &state_accts {
        storage.put_file(a, &old_file, &old_tomb_rel).await.unwrap();
    }

    // Plant 5 older catalog snapshots directly so we don't have to sleep between backups.
    let dummy_enc = tmp.path().join("dummy.enc");
    fs::write(&dummy_enc, b"dummy").unwrap();
    for i in 1..=5 {
        let rp = format!("{CATALOG_DIR}/catalog_{}.db.zst.enc", old_ts - i);
        for a in &state_accts {
            storage.put_file(a, &dummy_enc, &rp).await.unwrap();
        }
    }

    let rep = run_db_backup(
        &raw_db,
        Arc::clone(&storage),
        &cfg,
        &ring,
        &cfg.cache.staging_dir,
        None,
        None,
        "test",
    )
    .await
    .unwrap();
    assert_eq!(rep.uploaded_providers.len(), 2);
    assert!(rep.pruned_backups >= 4); // 2 providers * 2 pruned each
    assert_eq!(rep.pruned_tombstones, 2);

    // No plaintext .db left behind in staging dir.
    let staging_entries: Vec<_> = fs::read_dir(&cfg.cache.staging_dir).unwrap().collect();
    assert!(staging_entries.is_empty(), "staging dir must be clean after BACKUP_DB");

    // Verify retention count == 4 on each Tier A.
    for a in &state_accts {
        let list = storage.list_dir(a, CATALOG_DIR).await.unwrap();
        assert_eq!(list.len(), 4);
        assert!(list.iter().any(|e| parse_catalog_snapshot_ts(&e.name) == Some(rep.t0)));
    }
}

#[tokio::test]
async fn scenario_a_restores_without_resurrecting_deleted_objects_and_clears_locks() {
    let tmp = TempDir::new().unwrap();
    let cfg = make_config(tmp.path());
    let ring = BackupKeyRing::parse(KEY1).unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(tmp.path().join("clouds")));
    let db_path = tmp.path().join("catalog.db");
    let db = Database::open(&db_path).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let (app, dirty) = make_router(db.clone(), Arc::clone(&storage), &cfg);

    let cfg_bytes = br#"{"version":2,"id":"abc"}"#;
    let d1 = vec![0x11u8; 4096];
    let s1 = sha256_hex(&d1);
    let d2 = vec![0x22u8; 5120];
    let s2 = sha256_hex(&d2);
    let lock_body = br#"{"time":"2026-12-28T00:00:00Z"}"#;
    let lock_name = sha256_hex(lock_body);

    put_obj(&app, "config", "config", cfg_bytes).await;
    put_obj(&app, "data", &s1, &d1).await;
    put_obj(&app, "locks", &lock_name, lock_body).await;
    assert!(dirty.load(std::sync::atomic::Ordering::Acquire));

    let _rep = run_db_backup(&db, Arc::clone(&storage), &cfg, &ring, &cfg.cache.staging_dir, None, None, "pre-delete").await.unwrap();

    // Backup #2 + delete #1 (flushes synchronous tombstone to Tier A!).
    put_obj(&app, "data", &s2, &d2).await;
    del_obj(&app, "data", &s1).await;
    drop(app);
    drop(db);

    // Wipe DB completely (simulate lost PVC after SIGKILL).
    fs::remove_file(&db_path).unwrap();

    let (recovered_db, dr_rep) = recover_scenario_a(&db_path, Arc::clone(&storage), &cfg, &ring, &cfg.cache.staging_dir)
        .await
        .unwrap();
    assert_eq!(dr_rep.scenario, "A");
    assert_eq!(dr_rep.locks_purged, 1);
    assert!(dr_rep.tombstones_applied >= 1);
    assert!(dr_rep.scrub_gc_dry_run_forced);

    let lock_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM restic_locks").fetch_one(recovered_db.read_pool()).await.unwrap();
    assert_eq!(lock_count, 0);

    let (app2, _) = make_router(recovered_db, storage, &cfg);
    let (st1, _) = get_obj(&app2, "data", &s1).await;
    assert_eq!(st1, StatusCode::NOT_FOUND, "deleted object #1 must NOT resurrect");
    let (st2, body2) = get_obj(&app2, "data", &s2).await;
    assert_eq!(st2, StatusCode::OK);
    assert_eq!(body2, d2);
}

#[derive(Clone)]
struct FailingAccountStorage {
    inner: Arc<LocalFsBackend>,
    dead_remote: String,
}

#[async_trait::async_trait]
impl StorageBackend for FailingAccountStorage {
    async fn put_file(&self, a: &AccountRef, lp: &Path, rp: &str) -> Result<(), StorageError> {
        if a.rclone_remote == self.dead_remote { return Err(StorageError::Backend("tier A dead".to_owned())); }
        self.inner.put_file(a, lp, rp).await
    }
    async fn get_file(&self, a: &AccountRef, rp: &str, dp: &Path) -> Result<(), StorageError> {
        if a.rclone_remote == self.dead_remote { return Err(StorageError::Backend("tier A dead".to_owned())); }
        self.inner.get_file(a, rp, dp).await
    }
    async fn open_stream(&self, a: &AccountRef, rp: &str, r: Option<restic_proxy::storage::ByteRange>) -> Result<restic_proxy::storage::BoxedByteStream, StorageError> {
        if a.rclone_remote == self.dead_remote { return Err(StorageError::Backend("tier A dead".to_owned())); }
        self.inner.open_stream(a, rp, r).await
    }
    async fn get_range(&self, a: &AccountRef, rp: &str, r: restic_proxy::storage::ByteRange) -> Result<restic_proxy::storage::RangeData, StorageError> {
        if a.rclone_remote == self.dead_remote { return Err(StorageError::Backend("tier A dead".to_owned())); }
        self.inner.get_range(a, rp, r).await
    }
    async fn delete_file(&self, a: &AccountRef, rp: &str) -> Result<(), StorageError> {
        if a.rclone_remote == self.dead_remote { return Err(StorageError::Backend("tier A dead".to_owned())); }
        self.inner.delete_file(a, rp).await
    }
    async fn list_dir(&self, a: &AccountRef, rd: &str) -> Result<Vec<restic_proxy::storage::RemoteEntry>, StorageError> {
        if a.rclone_remote == self.dead_remote { return Err(StorageError::Backend("tier A dead".to_owned())); }
        self.inner.list_dir(a, rd).await
    }
    async fn mkdir(&self, a: &AccountRef, rd: &str) -> Result<(), StorageError> {
        if a.rclone_remote == self.dead_remote { return Err(StorageError::Backend("tier A dead".to_owned())); }
        self.inner.mkdir(a, rd).await
    }
    async fn about(&self, a: &AccountRef) -> Result<Option<restic_proxy::storage::RemoteQuota>, StorageError> {
        self.inner.about(a).await
    }
    async fn health_check(&self) -> Result<(), StorageError> { Ok(()) }
}

#[tokio::test]
async fn scenario_b_tolerates_dead_tier_a_and_pulls_inventory_and_cache() {
    let tmp = TempDir::new().unwrap();
    let cfg = make_config(tmp.path());
    let ring = BackupKeyRing::parse(KEY1).unwrap();
    let local = Arc::new(LocalFsBackend::new(tmp.path().join("clouds")));
    let storage: Arc<dyn StorageBackend> = local.clone();

    let db_path = tmp.path().join("catalog.db");
    let db = Database::open(&db_path).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let (app, _) = make_router(db.clone(), Arc::clone(&storage), &cfg);

    let data = vec![0x33u8; 8192];
    let sha = sha256_hex(&data);
    put_obj(&app, "config", "config", br#"{"version":2}"#).await;
    put_obj(&app, "data", &sha, &data).await;
    run_db_backup(&db, Arc::clone(&storage), &cfg, &ring, &cfg.cache.staging_dir, None, None, "pre-dr-b").await.unwrap();

    // Push encrypted inventory and restic client cache.
    let inv_toml = r#"
[[targets]]
id = "app-data"
repo = "critical"
priority = 1
[targets.standalone]
default_path = "/tmp/out"
"#;
    let state_accts = resolve_state_provider_accounts(&cfg, Some(&db)).await;
    push_inventory_encrypted(inv_toml, Arc::clone(&storage), &state_accts, &ring, &cfg.cache.staging_dir)
        .await
        .unwrap();

    let src_cache = tmp.path().join("src-restic-cache");
    fs::create_dir_all(src_cache.join("index")).unwrap();
    fs::write(src_cache.join("index/item.bin"), b"cached-index").unwrap();
    push_restic_client_cache(&cfg, "critical", &src_cache, Arc::clone(&storage), &ring, &cfg.cache.staging_dir)
        .await
        .unwrap();

    drop(app);
    drop(db);
    fs::remove_file(&db_path).unwrap();

    // Simulate Tier A #1 (mock_a1) totally unreachable!
    let degraded_storage: Arc<dyn StorageBackend> = Arc::new(FailingAccountStorage {
        inner: local,
        dead_remote: "mock_a1".to_owned(),
    });
    let inv_out = tmp.path().join("recovered-targets.toml");
    let dst_cache = tmp.path().join("dst-restic-cache");
    let (rec_db, dr_rep) = recover_scenario_b(
        &db_path,
        Arc::clone(&degraded_storage),
        &cfg,
        &ring,
        &cfg.cache.staging_dir,
        Some(&inv_out),
        Some(&dst_cache),
    )
    .await
    .unwrap();

    assert_eq!(dr_rep.scenario, "B");
    assert_eq!(dr_rep.catalog_source_provider.as_deref(), Some("pa2"));
    assert!(dr_rep.ignored_providers.contains(&"pa1".to_owned()));
    assert!(dr_rep.inventory_pulled);
    assert_eq!(dr_rep.restic_caches_pulled, vec!["critical"]);
    assert_eq!(fs::read(dst_cache.join("critical/index/item.bin")).unwrap(), b"cached-index");

    let pulled = pull_inventory_encrypted(
        degraded_storage.as_ref(),
        &state_accts,
        &ring,
        &cfg.cache.staging_dir,
    )
    .await
    .unwrap()
    .unwrap();
    assert!(pulled.contains("app-data"));

    // RS read still succeeds cleanly (k=4 data shards on Tier B + 1 surviving Tier A parity).
    let (app2, _) = make_router(rec_db, degraded_storage, &cfg);
    let (st, got) = get_obj(&app2, "data", &sha).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(got, data);
}

#[tokio::test]
async fn scenario_c_rebuilds_from_remotes_deduplicating_surplus_shards() {
    let tmp = TempDir::new().unwrap();
    let cfg = make_config(tmp.path());
    let clouds = tmp.path().join("clouds");
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(&clouds));
    let db_path = tmp.path().join("catalog.db");
    let db = Database::open(&db_path).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let (app, _) = make_router(db.clone(), Arc::clone(&storage), &cfg);

    let cfg_bytes = br#"{"version":2,"id":"scenc"}"#;
    let payload = vec![0x7au8; 16_384];
    let sha = sha256_hex(&payload);
    put_obj(&app, "config", "config", cfg_bytes).await;
    put_obj(&app, "data", &sha, &payload).await;

    // Duplicate shard s0 on mock_b2 (same remote filename) and plant a losing geometry (k=3, m=3) shard.
    let (s0_remote, s0_acct): (String, String) = sqlx::query_as(
        "SELECT s.remote_path, a.rclone_remote FROM object_shards s \
         JOIN accounts a ON a.id = s.account_id \
         JOIN objects o ON o.id = s.object_id \
         WHERE o.object_name = ? AND s.shard_index = 0 AND s.state = 'PRESENT'",
    )
    .bind(&sha)
    .fetch_one(db.read_pool())
    .await
    .unwrap();
    let s0_src = clouds.join(&s0_acct).join("proxy").join(&s0_remote);
    let dup_dst = clouds.join("mock_b2/proxy").join(&s0_remote);
    fs::create_dir_all(dup_dst.parent().unwrap()).unwrap();
    fs::copy(&s0_src, &dup_dst).unwrap();

    // Verify filename parser contract.
    let fname = Path::new(&s0_remote).file_name().unwrap().to_str().unwrap();
    let parsed = parse_shard_filename(fname).unwrap();
    assert_eq!((parsed.k, parsed.m, parsed.shard_index), (4, 2, 0));

    let loser_name = format!("{sha}.k3_m3_s0_sz{}.{}", payload.len(), parsed.shard_sha256);
    let loser_dst = clouds.join("mock_b3/proxy/critical/shards").join(&sha[..2]).join(&loser_name);
    fs::create_dir_all(loser_dst.parent().unwrap()).unwrap();
    fs::copy(&s0_src, &loser_dst).unwrap();

    drop(app);
    drop(db);
    fs::remove_file(&db_path).unwrap();

    // Rebuild with ZERO catalog snapshots!
    let (rebuilt_db, rep) = rebuild_catalog_scenario_c(&db_path, Arc::clone(&storage), &cfg, &cfg.cache.staging_dir)
        .await
        .unwrap();
    assert_eq!(rep.scenario, "C");
    assert_eq!(rep.meta_objects_reconciled, 1);
    assert_eq!(rep.data_objects_reconciled, 1);
    assert!(rep.orphaned_shards >= 2, "duplicate s0 and losing geometry must be ORPHANED");
    assert!(rep.scrub_gc_dry_run_forced);

    let (app2, _) = make_router(rebuilt_db, storage, &cfg);
    let (cst, cbody) = get_obj(&app2, "config", "config").await;
    assert_eq!(cst, StatusCode::OK);
    assert_eq!(cbody, cfg_bytes);
    let (dst, dbody) = get_obj(&app2, "data", &sha).await;
    assert_eq!(dst, StatusCode::OK);
    assert_eq!(dbody, payload);
}

#[tokio::test]
async fn k8s_manifests_and_standalone_restore_respect_storage_class_and_concurrency() {
    let inv = TargetsInventory::parse_str(
        r#"
[[targets]]
id = "second"
repo = "bulk"
priority = 2
[targets.k8s]
namespace = "media"
pvc_name = "media-data"
storage_class = "local-path"
size = "50Gi"
[targets.standalone]
default_path = "/tmp/default-second"

[[targets]]
id = "first"
repo = "critical"
priority = 1
[targets.k8s]
namespace = "cloud"
pvc_name = "nc-data"
storage_class = "longhorn"
size = "200Gi"
mount_uid = 33
mount_gid = 33
[targets.standalone]
default_path = "/tmp/default-first"
"#,
    )
    .unwrap();

    // Test --storage-class-map + Swap mode
    let yaml_map = generate_k8s_restore_manifests(
        &inv,
        &K8sRestoreOptions {
            mode: RestoreMode::Swap { timestamp: "20261228".to_owned() },
            sc_resolver: StorageClassResolver {
                override_all: None,
                map: BTreeMap::from([("longhorn".to_owned(), "ceph-rbd".to_owned())]),
            },
            restic_repo_base: "http://proxy:8080".to_owned(),
            restic_image: "restic/restic:0.19.1".to_owned(),
            target_filter: None,
            restic_secret_name: "restic-env".to_owned(),
        },
    )
    .unwrap();
    let idx_first = yaml_map.find("name: nc-data-restored-20261228").unwrap();
    let idx_second = yaml_map.find("name: media-data-restored-20261228").unwrap();
    assert!(idx_first < idx_second, "manifests must be ordered by priority ASC");
    assert!(yaml_map.contains("storageClassName: ceph-rbd"));
    assert!(yaml_map.contains("storageClassName: local-path"));
    assert!(yaml_map.contains("runAsUser: 0"));
    assert!(!yaml_map.contains("fsGroup"));
    assert!(yaml_map.contains("CHOWN"));
    assert!(yaml_map.contains("FOWNER"));
    assert!(yaml_map.contains("DAC_OVERRIDE"));
    assert!(yaml_map.contains("chown -R 33:33 /restore"));

    // Test --override-storage-class overrides map & original
    let yaml_ov = generate_k8s_restore_manifests(
        &inv,
        &K8sRestoreOptions {
            mode: RestoreMode::Dr,
            sc_resolver: StorageClassResolver {
                override_all: Some("zfs-nvme".to_owned()),
                map: BTreeMap::from([("longhorn".to_owned(), "ceph-rbd".to_owned())]),
            },
            restic_repo_base: "http://proxy:8080".to_owned(),
            restic_image: "restic/restic:0.19.1".to_owned(),
            target_filter: None,
            restic_secret_name: "restic-env".to_owned(),
        },
    )
    .unwrap();
    assert_eq!(yaml_ov.matches("storageClassName: zfs-nvme").count(), 2);

    // Test run_standalone_restore with mock script verifying max_parallel_restores = 1 and path_map.
    let tmp = TempDir::new().unwrap();
    let log_file = tmp.path().join("events.log");
    let script = tmp.path().join("mock_restic.sh");
    fs::write(
        &script,
        format!(
            "#!/bin/sh\necho \"START $*\" >> {log}\nsleep 0.1\necho \"END $*\" >> {log}\nexit 0\n",
            log = log_file.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

    let results = run_standalone_restore(
        &inv,
        &StandaloneRestoreOptions {
            repo_base_url: "http://127.0.0.1:8080".to_owned(),
            path_map: BTreeMap::from([
                ("first".to_owned(), tmp.path().join("out1")),
                ("second".to_owned(), tmp.path().join("out2")),
            ]),
            target_filter: None,
            max_parallel_restores: 1,
            restic_bin: script.display().to_string(),
            restic_cache_dir: None,
            dry_run: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|r| r.status == "ok"));

    let events: Vec<String> = fs::read_to_string(&log_file).unwrap().lines().map(str::to_owned).collect();
    assert_eq!(events.len(), 4);
    // Strict sequential execution: START -> END -> START -> END.
    assert!(events[0].starts_with("START ") && events[0].contains("target:first"));
    assert!(events[1].starts_with("END ") && events[1].contains("target:first"));
    assert!(events[2].starts_with("START ") && events[2].contains("target:second"));
    assert!(events[3].starts_with("END ") && events[3].contains("target:second"));
}

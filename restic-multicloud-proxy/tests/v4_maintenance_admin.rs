use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tower::ServiceExt;

use restic_proxy::api::admin::{AdminState, build_admin_router};
use restic_proxy::api::auth::{AuthState, hash_password};
use restic_proxy::api::handlers::AppState;
use restic_proxy::api::router::build_restic_router;
use restic_proxy::config::{
    AccountConfig, AppConfig, CacheConfig, MaintenanceConfig, ProviderConfig, QuotasConfig,
    RepositoryConfig, RsConfig, ServerConfig,
};
use restic_proxy::db::reconcile::reconcile_config;
use restic_proxy::db::sqlite::{Database, unix_now};
use restic_proxy::engine::quotas::{UsageDelta, record_usage};
use restic_proxy::maintenance::healer::{HealOutcome, heal_object};
use restic_proxy::maintenance::keepalive::run_keepalive;
use restic_proxy::maintenance::scheduler::JobScheduler;
use restic_proxy::maintenance::scrubber::{run_deep_scrub, run_light_scrub};
use restic_proxy::maintenance::{
    MaintenanceContext, MaintenanceMetrics, mark_account_dead, reload_config_and_hot_add,
    start_account_drain,
};
use restic_proxy::storage::local_fs::LocalFsBackend;
use restic_proxy::storage::{
    AccountRef, BoxedByteStream, ByteRange, RangeData, RemoteConfigManager, RemoteEntry,
    RemoteQuota, StorageBackend, StorageError,
};

#[derive(Default)]
struct MockRemoteConfig {
    remotes: Mutex<serde_json::Map<String, Value>>,
    deleted: Mutex<Vec<String>>,
    created: Mutex<Vec<String>>,
}

impl MockRemoteConfig {
    fn insert(&self, name: &str, rtype: &str) {
        self.remotes
            .lock()
            .unwrap()
            .insert(name.to_owned(), json!({ "type": rtype }));
    }

    fn deleted_list(&self) -> Vec<String> {
        self.deleted.lock().unwrap().clone()
    }
}

#[async_trait]
impl RemoteConfigManager for MockRemoteConfig {
    async fn config_dump(&self) -> Result<Value, StorageError> {
        Ok(Value::Object(self.remotes.lock().unwrap().clone()))
    }

    async fn config_create(&self, name: &str, remote_type: &str, mut params: Value) -> Result<(), StorageError> {
        if let Some(m) = params.as_object_mut() {
            m.insert("type".to_owned(), Value::String(remote_type.to_owned()));
        }
        self.remotes.lock().unwrap().insert(name.to_owned(), params);
        self.created.lock().unwrap().push(name.to_owned());
        Ok(())
    }

    async fn config_update(&self, name: &str, params: Value) -> Result<(), StorageError> {
        self.remotes.lock().unwrap().insert(name.to_owned(), params);
        Ok(())
    }

    async fn config_delete(&self, name: &str) -> Result<(), StorageError> {
        self.remotes.lock().unwrap().remove(name);
        self.deleted.lock().unwrap().push(name.to_owned());
        Ok(())
    }
}

struct GateStorage {
    inner: LocalFsBackend,
    fail_delete_for: Mutex<Option<String>>,
}

impl GateStorage {
    fn new(root: PathBuf) -> Self {
        Self {
            inner: LocalFsBackend::new(root),
            fail_delete_for: Mutex::new(None),
        }
    }
}

#[async_trait]
impl StorageBackend for GateStorage {
    async fn put_file(&self, a: &AccountRef, lp: &Path, rp: &str) -> Result<(), StorageError> {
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
        if self.fail_delete_for.lock().unwrap().as_deref() == Some(a.id.as_str()) {
            return Err(StorageError::SidecarUnavailable("injected outage".to_owned()));
        }
        self.inner.delete_file(a, rp).await
    }
    async fn list_dir(&self, a: &AccountRef, dir: &str) -> Result<Vec<RemoteEntry>, StorageError> {
        self.inner.list_dir(a, dir).await
    }
    async fn mkdir(&self, a: &AccountRef, dir: &str) -> Result<(), StorageError> {
        self.inner.mkdir(a, dir).await
    }
    async fn about(&self, a: &AccountRef) -> Result<Option<RemoteQuota>, StorageError> {
        self.inner.about(a).await
    }
    async fn health_check(&self) -> Result<(), StorageError> {
        self.inner.health_check().await
    }
}

fn base_config(tmp: &TempDir, providers: Vec<ProviderConfig>, accounts: Vec<AccountConfig>, scrub_gc_dry_run: bool) -> AppConfig {
    let mut repositories = BTreeMap::new();
    repositories.insert(
        "critical".to_owned(),
        RepositoryConfig {
            policy_mode: "HYBRID_RS".to_owned(),
            append_only: false,
            primary_rs: RsConfig {
                k: 4,
                m: 2,
                min_tier_a_shards: 2,
                prefer_parity_on_tier_a: true,
            },
            fallback_rs: None,
        },
    );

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
        maintenance: MaintenanceConfig {
            drain_intra_provider_jitter_min_secs: 0,
            drain_intra_provider_jitter_max_secs: 0,
            suspend_error_threshold: 2,
            scrub_gc_dry_run,
            ..MaintenanceConfig::default()
        },
        recovery: Default::default(),
        repositories,
        providers,
        accounts,
    }
}

fn mk_provider(id: &str, tier: &str) -> ProviderConfig {
    ProviderConfig {
        id: id.to_owned(),
        tier: tier.to_owned(),
        max_concurrency: 4,
        rate_limit_rps: 500.0,
        tier_a_meta_reserve: 0.15,
    }
}

fn mk_account(id: &str, provider_id: &str, remote: &str) -> AccountConfig {
    AccountConfig {
        id: id.to_owned(),
        provider_id: provider_id.to_owned(),
        rclone_remote: remote.to_owned(),
        rclone_base_path: "restic-proxy".to_owned(),
        quota_total_bytes: 1024 * 1024 * 1024,
        max_file_size_bytes: None,
        monthly_egress_bytes: None,
        monthly_ingress_bytes: None,
        rolling_24h_egress_bytes: None,
        monthly_class_a_ops: None,
        monthly_class_b_ops: None,
        quota_reset_day: 1,
    }
}

fn hybrid_2a_4b() -> (Vec<ProviderConfig>, Vec<AccountConfig>) {
    let providers = vec![
        mk_provider("pa1", "A"),
        mk_provider("pa2", "A"),
        mk_provider("pb1", "B"),
        mk_provider("pb2", "B"),
        mk_provider("pb3", "B"),
        mk_provider("pb4", "B"),
    ];
    let accounts = vec![
        mk_account("a1", "pa1", "mock_a1"),
        mk_account("a2", "pa2", "mock_a2"),
        mk_account("b1", "pb1", "mock_b1"),
        mk_account("b2", "pb2", "mock_b2"),
        mk_account("b3", "pb3", "mock_b3"),
        mk_account("b4", "pb4", "mock_b4"),
    ];
    (providers, accounts)
}

async fn setup_stack(
    tmp: &TempDir,
    cfg: AppConfig,
    storage: Arc<dyn StorageBackend>,
    remote_config: Option<Arc<dyn RemoteConfigManager>>,
    auth: Arc<AuthState>,
    config_path: Option<PathBuf>,
    htpasswd_file: Option<PathBuf>,
) -> (AppState, MaintenanceContext) {
    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();
    let cfg_arc = Arc::new(cfg.clone());
    let ready = Arc::new(AtomicBool::new(true));
    let app_state = AppState::with_auth(db.clone(), Arc::clone(&storage), cfg_arc, ready, Arc::clone(&auth)).unwrap();
    let metrics = Arc::new(MaintenanceMetrics::new(cfg.maintenance.scrub_gc_dry_run));
    let ctx = MaintenanceContext {
        db,
        storage,
        codec: app_state.codec.clone(),
        cache: Arc::clone(&app_state.cache),
        reader: Arc::clone(&app_state.reader),
        config: Arc::new(RwLock::new(cfg)),
        auth,
        limiter: None,
        remote_config,
        config_path,
        htpasswd_file,
        rclone_conf_path: None,
        key_ring: Arc::new(RwLock::new(None)),
        tombstones: None,
        vault: None,
        vault_syncer: None,
        metrics,
    };
    (app_state, ctx)
}

async fn put_data(app: &axum::Router, data: &[u8]) -> String {
    let sha = hex::encode(Sha256::digest(data));
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/critical/data/{sha}"))
                .body(Body::from(data.to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    sha
}

async fn get_data(app: &axum::Router, sha: &str) -> Vec<u8> {
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/critical/data/{sha}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    resp.into_body().collect().await.unwrap().to_bytes().to_vec()
}

fn pseudo_payload(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed;
    (0..len)
        .map(|_| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 32) as u8
        })
        .collect()
}

fn flip_first_byte(path: &Path) {
    let mut bytes = std::fs::read(path).unwrap();
    bytes[0] ^= 0xff;
    std::fs::write(path, bytes).unwrap();
}

#[tokio::test]
async fn admin_bearer_auth_fail_closed_and_reload_purges_argon2_cache() {
    let tmp = TempDir::new().unwrap();
    let (providers, accounts) = hybrid_2a_4b();
    let cfg = base_config(&tmp, providers, accounts, false);

    let cfg_path = tmp.path().join("config.toml");
    std::fs::write(
        &cfg_path,
        r#"
[server]
bind_addr = "127.0.0.1:0"
metrics_addr = "127.0.0.1:0"
[cache]
lru_dir = "lru"
staging_dir = "staging"
[repositories.critical]
policy_mode = "HYBRID_RS"
primary_rs = { k = 4, m = 2, min_tier_a_shards = 2, prefer_parity_on_tier_a = true }
"#,
    )
    .unwrap();

    let h = hash_password("pw1").unwrap();
    let ht_path = tmp.path().join("htpasswd");
    let ht_content = format!("critical:backup:backup:{h}\n");
    std::fs::write(&ht_path, &ht_content).unwrap();
    let auth = Arc::new(AuthState::from_htpasswd(&ht_content).unwrap());

    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(tmp.path().join("clouds")));
    let (_app, ctx) = setup_stack(&tmp, cfg, storage, None, Arc::clone(&auth), Some(cfg_path), Some(ht_path)).await;

    // Warm Argon2 moka cache.
    let basic = format!("Basic {}", STANDARD.encode("backup:pw1"));
    assert!(auth.authenticate("critical", &basic).await.is_some());
    assert_eq!(auth.cache_entry_count(), 1);

    // 1) Fail-closed when ADMIN_TOKEN is unset.
    let no_tok_router = build_admin_router(AdminState::new(ctx.clone(), None, Arc::new(AtomicBool::new(true))));
    let r = no_tok_router
        .oneshot(Request::builder().uri("/admin/status").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

    // 2) Reject missing / wrong bearer token; accept valid token.
    let admin_router = build_admin_router(AdminState::new(
        ctx.clone(),
        Some("top-secret-token".to_owned()),
        Arc::new(AtomicBool::new(true)),
    ));
    let r_missing = admin_router
        .clone()
        .oneshot(Request::builder().uri("/admin/status").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(r_missing.status(), StatusCode::UNAUTHORIZED);

    let r_wrong = admin_router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/admin/status")
                .header(header::AUTHORIZATION, "Bearer wrong")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_wrong.status(), StatusCode::UNAUTHORIZED);

    let r_ok = admin_router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/admin/status")
                .header(header::AUTHORIZATION, "Bearer top-secret-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_ok.status(), StatusCode::OK);

    // 3) POST /admin/reload purges Argon2 moka cache.
    let r_reload = admin_router
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/admin/reload")
                .header(header::AUTHORIZATION, "Bearer top-secret-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_reload.status(), StatusCode::OK);
    assert_eq!(auth.cache_entry_count(), 0);
}

#[tokio::test]
async fn mark_dead_waiting_capacity_hot_add_p2_throttle_and_delete_heal_race() {
    let tmp = TempDir::new().unwrap();
    let (providers, accounts) = hybrid_2a_4b();
    let cfg = base_config(&tmp, providers, accounts, false);

    let clouds = tmp.path().join("clouds");
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(&clouds));
    let cfg_path = tmp.path().join("config.toml");
    let prov_d = tmp.path().join("providers.d");
    std::fs::create_dir_all(&prov_d).unwrap();

    // Persist base config so reload_config_and_hot_add can read it.
    let base_toml = format!(
        r#"[server]
bind_addr = "127.0.0.1:0"
metrics_addr = "127.0.0.1:0"
[cache]
lru_dir = "{}"
staging_dir = "{}"
[repositories.critical]
policy_mode = "HYBRID_RS"
append_only = false
primary_rs = {{ k = 4, m = 2, min_tier_a_shards = 2, prefer_parity_on_tier_a = true }}
[[providers]]
id = "pa1"
tier = "A"
[[providers]]
id = "pa2"
tier = "A"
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
rclone_base_path = "restic-proxy"
quota_total_bytes = 1073741824
[[accounts]]
id = "a2"
provider_id = "pa2"
rclone_remote = "mock_a2"
rclone_base_path = "restic-proxy"
quota_total_bytes = 1073741824
[[accounts]]
id = "b1"
provider_id = "pb1"
rclone_remote = "mock_b1"
rclone_base_path = "restic-proxy"
quota_total_bytes = 1073741824
[[accounts]]
id = "b2"
provider_id = "pb2"
rclone_remote = "mock_b2"
rclone_base_path = "restic-proxy"
quota_total_bytes = 1073741824
[[accounts]]
id = "b3"
provider_id = "pb3"
rclone_remote = "mock_b3"
rclone_base_path = "restic-proxy"
quota_total_bytes = 1073741824
[[accounts]]
id = "b4"
provider_id = "pb4"
rclone_remote = "mock_b4"
rclone_base_path = "restic-proxy"
quota_total_bytes = 1073741824
"#,
        tmp.path().join("lru").display(),
        tmp.path().join("staging").display(),
    );
    std::fs::write(&cfg_path, base_toml).unwrap();

    let (app_state, ctx) = setup_stack(
        &tmp,
        cfg,
        storage,
        None,
        Arc::new(AuthState::disabled()),
        Some(cfg_path),
        None,
    )
    .await;
    let restic_app = build_restic_router(app_state);
    let sched = JobScheduler::new(ctx.clone());

    let data = pseudo_payload(16_384, 42);
    let sha = put_data(&restic_app, &data).await;
    let obj_id: i64 = sqlx::query_scalar("SELECT id FROM objects WHERE object_name = ?")
        .bind(&sha)
        .fetch_one(ctx.db.read_pool())
        .await
        .unwrap();

    // Mark Tier A account a1 DEAD (5 surviving shards > k=4 => P2).
    let rep = mark_account_dead(&ctx.db, "a1").await.unwrap();
    assert_eq!(rep.objects_degraded_p2, 1);

    // No spare provider exists outside used_providers => WAITING_CAPACITY.
    let _ = sched.run_once().await;
    let job_status: String = sqlx::query_scalar(
        "SELECT status FROM background_jobs WHERE job_type = 'HEAL_OBJECT' AND target_id = ?",
    )
    .bind(obj_id.to_string())
    .fetch_one(ctx.db.read_pool())
    .await
    .unwrap();
    assert_eq!(job_status, "WAITING_CAPACITY");

    // Hot-Add BOTH a new Tier A provider (pa3) and Tier B provider (pb5), with pa3 having 86% ingress usage
    // so P2 heal is throttled by heal_p2_budget_cap (0.85) without incrementing attempts.
    std::fs::write(
        prov_d.join("hotadd.toml"),
        r#"[[providers]]
id = "pa3"
tier = "A"
[[accounts]]
id = "a3"
provider_id = "pa3"
rclone_remote = "mock_a3"
rclone_base_path = "restic-proxy"
quota_total_bytes = 1073741824
monthly_ingress_bytes = 100000
"#,
    )
    .unwrap();
    let reload_rep = reload_config_and_hot_add(&ctx, false).await.unwrap();
    assert_eq!(reload_rep.activated_accounts, vec!["a3"]);
    assert_eq!(reload_rep.woken_jobs, 1);

    record_usage(
        &ctx.db,
        "a3",
        1,
        unix_now(),
        UsageDelta { bytes_uploaded: 86_000, bytes_downloaded: 0, ops_class_a: 1, ops_class_b: 0 },
    )
    .await
    .unwrap();

    let (job_id, prio): (i64, i64) = sqlx::query_as(
        "SELECT id, priority FROM background_jobs WHERE job_type = 'HEAL_OBJECT' AND target_id = ?",
    )
    .bind(obj_id.to_string())
    .fetch_one(ctx.db.read_pool())
    .await
    .unwrap();
    assert_eq!(prio, 2);

    let outcome = heal_object(&ctx, obj_id, job_id, 2).await.unwrap();
    assert_eq!(outcome, HealOutcome::ThrottledByQuota);
    assert!(ctx.metrics.heal_throttled_by_quota.load(Ordering::Acquire) >= 1);
    let attempts: i64 = sqlx::query_scalar("SELECT attempts FROM background_jobs WHERE id = ?")
        .bind(job_id)
        .fetch_one(ctx.db.read_pool())
        .await
        .unwrap();
    assert_eq!(attempts, 0, "quota throttle must never increment attempts");

    // Lose a second shard (b1) -> surviving == 4 == k -> escalates P2 -> P0 immediately, lifting throttle!
    let rep2 = mark_account_dead(&ctx.db, "b1").await.unwrap();
    assert_eq!(rep2.objects_degraded_p0, 1);

    let new_prio: i64 = sqlx::query_scalar("SELECT priority FROM background_jobs WHERE id = ?")
        .bind(job_id)
        .fetch_one(ctx.db.read_pool())
        .await
        .unwrap();
    assert_eq!(new_prio, 0);

    // Hot-Add pb5 so both missing shards can heal; verify Tier A a3 gets chosen preferentially.
    std::fs::write(
        prov_d.join("hotadd_b5.toml"),
        r#"[[providers]]
id = "pb5"
tier = "B"
[[accounts]]
id = "b5"
provider_id = "pb5"
rclone_remote = "mock_b5"
rclone_base_path = "restic-proxy"
quota_total_bytes = 1073741824
"#,
    )
    .unwrap();
    reload_config_and_hot_add(&ctx, false).await.unwrap();

    let outcome_p0 = heal_object(&ctx, obj_id, job_id, 0).await.unwrap();
    assert_eq!(outcome_p0, HealOutcome::Completed);

    let obj_state: String = sqlx::query_scalar("SELECT state FROM objects WHERE id = ?")
        .bind(obj_id)
        .fetch_one(ctx.db.read_pool())
        .await
        .unwrap();
    assert_eq!(obj_state, "COMMITTED");

    let on_a3: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM object_shards WHERE object_id = ? AND account_id = 'a3' AND state = 'PRESENT'",
    )
    .bind(obj_id)
    .fetch_one(ctx.db.read_pool())
    .await
    .unwrap();
    assert_eq!(on_a3, 1, "healer should prefer Tier A replacement for lost Tier A shard");

    // Verify full data reads cleanly byte-for-byte.
    assert_eq!(get_data(&restic_app, &sha).await, data);

    // Anti-race DELETE vs HEAL: mark object DELETING and invoke heal_object directly -> AbortedDeleting + job removed.
    let mut tx = ctx.db.begin_write().await.unwrap();
    sqlx::query("UPDATE objects SET state = 'DELETING' WHERE id = ?").bind(obj_id).execute(&mut *tx).await.unwrap();
    let race_job_id = sqlx::query(
        "INSERT INTO background_jobs (dedup_key, job_type, target_id, status, priority, attempts, run_after, created_at) \
         VALUES ('HEAL_OBJECT:race', 'HEAL_OBJECT', ?, 'PENDING', 0, 0, 0, 0)",
    )
    .bind(obj_id.to_string())
    .execute(&mut *tx)
    .await
    .unwrap()
    .last_insert_rowid();
    tx.commit().await.unwrap();
    assert_eq!(heal_object(&ctx, obj_id, race_job_id, 0).await.unwrap(), HealOutcome::AbortedDeleting);
}

#[tokio::test]
async fn intra_provider_drain_zero_rs_decode_and_config_delete_post_gc() {
    let tmp = TempDir::new().unwrap();
    let (providers, mut accounts) = hybrid_2a_4b();
    // Second sub-account under the same provider pb1.
    accounts.push(mk_account("b1_2", "pb1", "mock_b1_2"));

    let cfg = base_config(&tmp, providers, accounts, false);
    let gate_storage = Arc::new(GateStorage::new(tmp.path().join("clouds")));
    let mock_rc = Arc::new(MockRemoteConfig::default());
    mock_rc.insert("mock_b1", "alias");
    mock_rc.insert("mock_b1_2", "alias");

    let (app_state, ctx) = setup_stack(
        &tmp,
        cfg,
        gate_storage.clone(),
        Some(mock_rc.clone()),
        Arc::new(AuthState::disabled()),
        None,
        None,
    )
    .await;
    let restic_app = build_restic_router(app_state);
    let sched = JobScheduler::new(ctx.clone());

    let data = pseudo_payload(12_000, 99);
    let sha = put_data(&restic_app, &data).await;
    ctx.metrics.rs_decode_count.store(0, Ordering::Release);

    // Block remote DELETE on b1 so we can prove config_delete does NOT happen until GC finishes!
    *gate_storage.fail_delete_for.lock().unwrap() = Some("b1".to_owned());

    start_account_drain(&ctx.db, "b1").await.unwrap();
    let _ = sched.run_once().await;

    let b1_status: String = sqlx::query_scalar("SELECT status FROM accounts WHERE id = 'b1'")
        .fetch_one(ctx.db.read_pool())
        .await
        .unwrap();
    assert_eq!(b1_status, "RETIRED");
    assert_eq!(ctx.metrics.rs_decode_count.load(Ordering::Acquire), 0, "intra-provider drain must perform 0 RS decodes");

    let on_b1_2: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM object_shards WHERE account_id = 'b1_2' AND state = 'PRESENT'",
    )
    .fetch_one(ctx.db.read_pool())
    .await
    .unwrap();
    assert!(on_b1_2 >= 1, "expected shard migrated intra-provider to b1_2");
    assert!(mock_rc.deleted_list().is_empty(), "config_delete must NOT run before DELETE_REMOTE_SHARD finishes");

    // Unblock DELETE and advance run_after so GC finishes and config_delete fires.
    *gate_storage.fail_delete_for.lock().unwrap() = None;
    let mut tx = ctx.db.begin_write().await.unwrap();
    sqlx::query("UPDATE background_jobs SET run_after = 0 WHERE job_type = 'DELETE_REMOTE_SHARD'")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let _ = sched.run_once().await;
    assert_eq!(mock_rc.deleted_list(), vec!["mock_b1"]);
    assert_eq!(get_data(&restic_app, &sha).await, data);
}

#[tokio::test]
async fn light_scrub_missing_dir_guard_suspends_and_respects_dry_run() {
    let tmp = TempDir::new().unwrap();
    let (providers, accounts) = hybrid_2a_4b();
    let cfg = base_config(&tmp, providers, accounts, true); // dry-run ON
    let clouds = tmp.path().join("clouds");
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(&clouds));

    let (app_state, ctx) = setup_stack(&tmp, cfg, storage, None, Arc::new(AuthState::disabled()), None, None).await;
    let restic_app = build_restic_router(app_state);

    let data = pseudo_payload(8_192, 7);
    let _sha = put_data(&restic_app, &data).await;

    // Plant an untracked orphan shard file on mock_b2.
    let orphan_dir = clouds.join("mock_b2/restic-proxy/critical/shards/ff");
    std::fs::create_dir_all(&orphan_dir).unwrap();
    std::fs::write(orphan_dir.join("untracked_orphan"), b"junk").unwrap();

    // Remove mock_b1's shards directory completely (expects >0 shards!).
    let b1_shards = clouds.join("mock_b1/restic-proxy/critical/shards");
    std::fs::remove_dir_all(&b1_shards).unwrap();

    let rep = run_light_scrub(&ctx).await.unwrap();
    // 5 healthy accounts scan all 256 prefixes; b1 stops early as soon as the missing-dir guard triggers.
    assert!(
        rep.prefixes_scanned > 256 * 5 && rep.prefixes_scanned <= 256 * 6,
        "unexpected prefixes_scanned: {}",
        rep.prefixes_scanned
    );
    assert_eq!(rep.suspended_accounts, 1);
    assert_eq!(rep.dry_run_orphans, 1);
    assert_eq!(rep.orphan_jobs_enqueued, 0, "dry-run must not enqueue orphan deletions");

    // b1 must be SUSPENDED (never DEAD!), and its shards must NOT be marked MISSING en masse.
    let b1_status: String = sqlx::query_scalar("SELECT status FROM accounts WHERE id = 'b1'")
        .fetch_one(ctx.db.read_pool())
        .await
        .unwrap();
    assert_eq!(b1_status, "SUSPENDED");
    let b1_present: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM object_shards WHERE account_id = 'b1' AND state = 'PRESENT'",
    )
    .fetch_one(ctx.db.read_pool())
    .await
    .unwrap();
    assert!(b1_present >= 1, "missing-dir guard must never mark shards MISSING en masse");

    // Disable dry-run and re-scrub -> orphan job enqueued and executed by scheduler.
    ctx.metrics.scrub_gc_dry_run.store(false, Ordering::Release);
    let rep2 = run_light_scrub(&ctx).await.unwrap();
    assert_eq!(rep2.orphan_jobs_enqueued, 1);

    let sched = JobScheduler::new(ctx.clone());
    let _ = sched.run_once().await;
    assert!(!orphan_dir.join("untracked_orphan").exists());
}

#[tokio::test]
async fn deep_scrub_detects_bitrot_and_heals_cleanly() {
    let tmp = TempDir::new().unwrap();
    let (providers, mut accounts) = hybrid_2a_4b();
    providers_push_spare(&mut accounts);
    let mut all_providers = providers;
    all_providers.push(mk_provider("pb5", "B"));
    let cfg = base_config(&tmp, all_providers, accounts, false);

    let clouds = tmp.path().join("clouds");
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(&clouds));
    let (app_state, ctx) = setup_stack(&tmp, cfg, storage, None, Arc::new(AuthState::disabled()), None, None).await;
    let restic_app = build_restic_router(app_state);

    let data = pseudo_payload(10_240, 123);
    let sha = put_data(&restic_app, &data).await;

    // Flip 1 byte in the shard stored on mock_b3.
    let b3_remote: String = sqlx::query_scalar(
        "SELECT remote_path FROM object_shards WHERE account_id = 'b3' AND state = 'PRESENT' LIMIT 1",
    )
    .fetch_one(ctx.db.read_pool())
    .await
    .unwrap();
    let b3_file = clouds.join("mock_b3/restic-proxy").join(&b3_remote);
    flip_first_byte(&b3_file);

    // Trigger Deep Scrub.
    let drep = run_deep_scrub(&ctx, None).await.unwrap();
    assert_eq!(drep.corrupt_shards, 1);

    // Scheduler runs HEAL_OBJECT + DELETE_REMOTE_SHARD -> clean recovery!
    let sched = JobScheduler::new(ctx.clone());
    let _ = sched.run_once().await;

    let obj_state: String = sqlx::query_scalar("SELECT state FROM objects WHERE object_name = ?")
        .bind(&sha)
        .fetch_one(ctx.db.read_pool())
        .await
        .unwrap();
    assert_eq!(obj_state, "COMMITTED");
    assert_eq!(get_data(&restic_app, &sha).await, data);
    assert!(!b3_file.exists(), "corrupt shard file should have been deleted by GC");
}

fn providers_push_spare(accounts: &mut Vec<AccountConfig>) {
    accounts.push(mk_account("b5", "pb5", "mock_b5"));
}

#[tokio::test]
async fn keepalive_touches_active_accounts_and_writes_marker() {
    let tmp = TempDir::new().unwrap();
    let (providers, accounts) = hybrid_2a_4b();
    let cfg = base_config(&tmp, providers, accounts, false);
    let clouds = tmp.path().join("clouds");
    let storage: Arc<dyn StorageBackend> = Arc::new(LocalFsBackend::new(&clouds));
    let (_app, ctx) = setup_stack(&tmp, cfg, storage, None, Arc::new(AuthState::disabled()), None, None).await;

    let rep = run_keepalive(&ctx, false).await.unwrap();
    assert_eq!(rep.touched_accounts, 6);
    assert!(clouds.join("mock_b1/restic-proxy/_system/keepalive/b1.txt").is_file());

    let missing_ts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM accounts WHERE last_keepalive_at IS NULL")
        .fetch_one(ctx.db.read_pool())
        .await
        .unwrap();
    assert_eq!(missing_ts, 0);

    // Second run without force skips all recently touched accounts.
    let rep2 = run_keepalive(&ctx, false).await.unwrap();
    assert_eq!(rep2.touched_accounts, 0);
    assert_eq!(rep2.skipped_accounts, 6);
}

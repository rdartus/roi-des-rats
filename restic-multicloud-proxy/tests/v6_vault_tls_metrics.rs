use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use http_body_util::BodyExt;
use rcgen::{BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, KeyPair};
use rustls::pki_types::ServerName;
use serde_json::{Map, Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_rustls::TlsConnector;
use tower::ServiceExt;

use restic_proxy::api::handlers::AppState;
use restic_proxy::api::router::build_metrics_router;
use restic_proxy::api::tls::{
    HotReloadCertResolver, build_tls_acceptor, ensure_crypto_provider, serve_https,
};
use restic_proxy::config::{AccountConfig, AppConfig, VaultConfig};
use restic_proxy::db::reconcile::reconcile_config;
use restic_proxy::db::sqlite::{Database, unix_now};
use restic_proxy::engine::quotas::{hourly_window_key, monthly_window_key};
use restic_proxy::maintenance::MaintenanceMetrics;
use restic_proxy::maintenance::vault::{
    VaultClient, VaultTokenSyncer, reconcile_remotes_with_vault,
};
use restic_proxy::storage::local_fs::LocalFsBackend;
use restic_proxy::storage::{RemoteConfigManager, StorageError};

#[derive(Clone)]
struct KvEntry {
    version: u64,
    data: Map<String, Value>,
}

struct MockVaultState {
    secrets: Mutex<HashMap<String, KvEntry>>,
    valid_tokens: Mutex<Vec<String>>,
    login_count: AtomicU64,
    renew_count: AtomicU64,
    cas_conflicts: AtomicU64,
    force_403_once: AtomicBool,
    force_500_patch: AtomicBool,
    token_seq: AtomicU64,
    lease_duration_secs: u64,
}

impl MockVaultState {
    fn new(lease_duration_secs: u64) -> Arc<Self> {
        Arc::new(Self {
            secrets: Mutex::new(HashMap::new()),
            valid_tokens: Mutex::new(Vec::new()),
            login_count: AtomicU64::new(0),
            renew_count: AtomicU64::new(0),
            cas_conflicts: AtomicU64::new(0),
            force_403_once: AtomicBool::new(false),
            force_500_patch: AtomicBool::new(false),
            token_seq: AtomicU64::new(0),
            lease_duration_secs,
        })
    }

    fn seed(&self, path: &str, data: Value) -> u64 {
        let mut map = self.secrets.lock().unwrap();
        let ver = map.get(path).map(|e| e.version).unwrap_or(0) + 1;
        map.insert(
            path.to_owned(),
            KvEntry {
                version: ver,
                data: data.as_object().unwrap().clone(),
            },
        );
        ver
    }

    fn get(&self, path: &str) -> Option<(u64, Map<String, Value>)> {
        let map = self.secrets.lock().unwrap();
        map.get(path).map(|e| (e.version, e.data.clone()))
    }

    fn is_authorized(&self, headers: &HeaderMap) -> bool {
        let Some(tok) = headers.get("X-Vault-Token").and_then(|v| v.to_str().ok()) else {
            return false;
        };
        self.valid_tokens.lock().unwrap().iter().any(|t| t == tok)
    }
}

async fn mock_k8s_login(State(st): State<Arc<MockVaultState>>, Json(body): Json<Value>) -> Response {
    if body.get("jwt").and_then(|v| v.as_str()).is_none()
        || body.get("role").and_then(|v| v.as_str()).is_none()
    {
        return (StatusCode::BAD_REQUEST, Json(json!({ "errors": ["missing jwt or role"] }))).into_response();
    }
    st.login_count.fetch_add(1, Ordering::AcqRel);
    let seq = st.token_seq.fetch_add(1, Ordering::AcqRel) + 1;
    let tok = format!("tok-{seq}");
    st.valid_tokens.lock().unwrap().push(tok.clone());
    (
        StatusCode::OK,
        Json(json!({
            "auth": {
                "client_token": tok,
                "lease_duration": st.lease_duration_secs,
                "renewable": true
            }
        })),
    )
        .into_response()
}

async fn mock_renew_self(State(st): State<Arc<MockVaultState>>, headers: HeaderMap) -> Response {
    if !st.is_authorized(&headers) {
        return (StatusCode::FORBIDDEN, Json(json!({ "errors": ["permission denied"] }))).into_response();
    }
    st.renew_count.fetch_add(1, Ordering::AcqRel);
    (
        StatusCode::OK,
        Json(json!({
            "auth": {
                "lease_duration": st.lease_duration_secs,
                "renewable": true
            }
        })),
    )
        .into_response()
}

async fn mock_kv_get(
    State(st): State<Arc<MockVaultState>>,
    Path(path): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !st.is_authorized(&headers) {
        return (StatusCode::FORBIDDEN, Json(json!({ "errors": ["permission denied"] }))).into_response();
    }
    if st.force_403_once.swap(false, Ordering::AcqRel) {
        return (StatusCode::FORBIDDEN, Json(json!({ "errors": ["token expired"] }))).into_response();
    }
    let map = st.secrets.lock().unwrap();
    let Some(entry) = map.get(&path) else {
        return (StatusCode::NOT_FOUND, Json(json!({ "errors": [] }))).into_response();
    };
    (
        StatusCode::OK,
        Json(json!({
            "data": {
                "data": entry.data,
                "metadata": {
                    "version": entry.version,
                    "destroyed": false,
                    "deletion_time": ""
                }
            }
        })),
    )
        .into_response()
}

async fn mock_kv_write(
    State(st): State<Arc<MockVaultState>>,
    Path(path): Path<String>,
    method: Method,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if !st.is_authorized(&headers) {
        return (StatusCode::FORBIDDEN, Json(json!({ "errors": ["permission denied"] }))).into_response();
    }
    if method == Method::PATCH {
        let ct = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !ct.contains("application/merge-patch+json") {
            return (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                Json(json!({ "errors": ["expected application/merge-patch+json"] })),
            )
                .into_response();
        }
        if st.force_500_patch.load(Ordering::Acquire) {
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "errors": ["boom"] }))).into_response();
        }
    }
    let payload: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "errors": [e.to_string()] }))).into_response(),
    };
    let req_cas = payload
        .get("options")
        .and_then(|o| o.get("cas"))
        .and_then(|c| c.as_u64());
    let Some(Value::Object(patch_data)) = payload.get("data") else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "errors": ["missing data object"] }))).into_response();
    };

    let mut map = st.secrets.lock().unwrap();
    let cur_ver = map.get(&path).map(|e| e.version).unwrap_or(0);
    if let Some(cas) = req_cas
        && cas != cur_ver
    {
        st.cas_conflicts.fetch_add(1, Ordering::AcqRel);
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "errors": ["check-and-set parameter did not match the current version"]
            })),
        )
            .into_response();
    }

    let mut merged = if method == Method::PATCH {
        map.get(&path).map(|e| e.data.clone()).unwrap_or_default()
    } else {
        Map::new()
    };
    for (k, v) in patch_data {
        merged.insert(k.clone(), v.clone());
    }
    let new_ver = cur_ver + 1;
    map.insert(
        path,
        KvEntry {
            version: new_ver,
            data: merged,
        },
    );
    (
        StatusCode::OK,
        Json(json!({
            "data": { "version": new_ver }
        })),
    )
        .into_response()
}

async fn spawn_mock_vault(st: Arc<MockVaultState>) -> (String, broadcast::Sender<()>) {
    let router = Router::new()
        .route("/v1/auth/kubernetes/login", post(mock_k8s_login))
        .route("/v1/auth/token/renew-self", post(mock_renew_self))
        .route(
            "/v1/secret/data/{*path}",
            get(mock_kv_get).post(mock_kv_write).patch(mock_kv_write),
        )
        .with_state(st);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut rx) = broadcast::channel::<()>(1);
    tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = rx.recv().await;
            })
            .await;
    });
    (format!("http://{addr}"), tx)
}

fn vault_cfg(addr: String, sa_token_path: PathBuf) -> VaultConfig {
    VaultConfig {
        addr,
        auth_mount: "kubernetes".to_owned(),
        auth_role: "backup-proxy".to_owned(),
        kv_mount: "secret".to_owned(),
        rclone_secret_prefix: "backup-proxy/rclone".to_owned(),
        internal_secret_path: "backup-proxy/internal".to_owned(),
        token_sync_debounce_ms: 80,
        token_sync_poll_secs: 60,
        sa_token_path,
        ca_cert_path: None,
    }
}

#[derive(Default)]
struct MockRcState {
    dump: Mutex<BTreeMap<String, Value>>,
    created: Mutex<Vec<String>>,
    updated: Mutex<Vec<String>>,
}

#[async_trait]
impl RemoteConfigManager for MockRcState {
    async fn config_dump(&self) -> Result<Value, StorageError> {
        let guard = self.dump.lock().unwrap();
        let mut obj = Map::new();
        for (k, v) in guard.iter() {
            obj.insert(k.clone(), v.clone());
        }
        Ok(Value::Object(obj))
    }

    async fn config_create(
        &self,
        name: &str,
        remote_type: &str,
        parameters: Value,
    ) -> Result<(), StorageError> {
        self.created.lock().unwrap().push(name.to_owned());
        let mut obj = parameters.as_object().cloned().unwrap_or_default();
        obj.insert("type".to_owned(), Value::String(remote_type.to_owned()));
        self.dump.lock().unwrap().insert(name.to_owned(), Value::Object(obj));
        Ok(())
    }

    async fn config_update(&self, name: &str, parameters: Value) -> Result<(), StorageError> {
        self.updated.lock().unwrap().push(name.to_owned());
        let mut guard = self.dump.lock().unwrap();
        let entry = guard
            .entry(name.to_owned())
            .or_insert_with(|| Value::Object(Map::new()));
        if let (Some(dst), Some(src)) = (entry.as_object_mut(), parameters.as_object()) {
            for (k, v) in src {
                dst.insert(k.clone(), v.clone());
            }
        }
        Ok(())
    }

    async fn config_delete(&self, name: &str) -> Result<(), StorageError> {
        self.dump.lock().unwrap().remove(name);
        Ok(())
    }
}

fn acct(id: &str, remote: &str) -> AccountConfig {
    AccountConfig {
        id: id.to_owned(),
        provider_id: "p1".to_owned(),
        rclone_remote: remote.to_owned(),
        rclone_base_path: String::new(),
        quota_total_bytes: 1_000_000,
        max_file_size_bytes: None,
        monthly_egress_bytes: None,
        monthly_ingress_bytes: None,
        rolling_24h_egress_bytes: None,
        monthly_class_a_ops: None,
        monthly_class_b_ops: None,
        quota_reset_day: 1,
    }
}

#[tokio::test]
async fn vault_k8s_auth_renew_70pct_and_reauth_on_403() {
    let tmp = TempDir::new().unwrap();
    let sa_path = tmp.path().join("sa.jwt");
    std::fs::write(&sa_path, "dummy-k8s-jwt").unwrap();

    let vst = MockVaultState::new(2);
    vst.seed(
        "backup-proxy/internal",
        json!({ "RESTIC_HTPASSWD": "admin:$argon2id$dummy", "DB_BACKUP_KEYS": "1:aa" }),
    );
    let (addr, shutdown_vault) = spawn_mock_vault(Arc::clone(&vst)).await;
    let metrics = Arc::new(MaintenanceMetrics::new(false));
    let client = Arc::new(VaultClient::new(vault_cfg(addr, sa_path), None, Arc::clone(&metrics)).unwrap());

    client.authenticate().await.unwrap();
    assert_eq!(vst.login_count.load(Ordering::Acquire), 1);

    let (sd_tx, _) = broadcast::channel::<()>(1);
    let renew_h = client.spawn_token_renewer(sd_tx.subscribe());

    // 70% of 2s == 1.4s -> should renew at least once within 2.5s.
    let mut renewed = false;
    for _ in 0..30 {
        if vst.renew_count.load(Ordering::Acquire) >= 1 {
            renewed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(renewed, "expected Vault renew-self to fire around 70% TTL");

    // Force a 403 once on KV read -> client must re-auth and succeed transparently.
    vst.force_403_once.store(true, Ordering::Release);
    let internal = client.read_internal_secrets().await.unwrap();
    assert_eq!(internal.db_backup_keys.as_deref(), Some("1:aa"));
    assert_eq!(vst.login_count.load(Ordering::Acquire), 2);
    assert_eq!(metrics.vault_sync_errors_total.load(Ordering::Acquire), 0);

    let _ = sd_tx.send(());
    let _ = renew_h.await;
    let _ = shutdown_vault.send(());
}

#[tokio::test]
async fn vault_reconcile_startup_expiry_and_force_vault() {
    let tmp = TempDir::new().unwrap();
    let sa_path = tmp.path().join("sa.jwt");
    std::fs::write(&sa_path, "dummy-jwt").unwrap();

    let tok_t1 = r#"{"access_token":"t1","expiry":"2027-01-01T00:00:00Z"}"#;
    let tok_t2 = r#"{"access_token":"t2","expiry":"2027-01-01T02:00:00Z"}"#;
    let tok_t3 = r#"{"access_token":"t3","expiry":"2027-01-01T04:00:00Z"}"#;

    let vst = MockVaultState::new(3600);
    vst.seed("backup-proxy/rclone/r_missing", json!({ "type": "drive", "token": tok_t1 }));
    vst.seed("backup-proxy/rclone/r_local_newer", json!({ "type": "drive", "token": tok_t1 }));
    vst.seed("backup-proxy/rclone/r_vault_newer", json!({ "type": "drive", "token": tok_t2 }));

    let (addr, shutdown_vault) = spawn_mock_vault(Arc::clone(&vst)).await;
    let metrics = Arc::new(MaintenanceMetrics::new(false));
    let client = VaultClient::new(vault_cfg(addr, sa_path), None, metrics).unwrap();
    client.authenticate().await.unwrap();

    let rc = MockRcState::default();
    {
        let mut dump = rc.dump.lock().unwrap();
        dump.insert("r_local_newer".to_owned(), json!({ "type": "drive", "token": tok_t2 }));
        dump.insert("r_vault_newer".to_owned(), json!({ "type": "drive", "token": tok_t1 }));
    }

    let accounts = vec![
        acct("a1", "r_missing"),
        acct("a2", "r_local_newer"),
        acct("a3", "r_vault_newer"),
    ];

    let rep = reconcile_remotes_with_vault(&client, &rc, &accounts, None, false)
        .await
        .unwrap();
    assert_eq!(rep.created, vec!["r_missing"]);
    assert_eq!(rep.pushed_to_vault, vec!["r_local_newer"]);
    assert_eq!(rep.updated_from_vault, vec!["r_vault_newer"]);
    assert!(rep.failed.is_empty());

    // Vault received the fresher local token from r_local_newer.
    let (_, data_local_newer) = vst.get("backup-proxy/rclone/r_local_newer").unwrap();
    assert_eq!(data_local_newer.get("token").and_then(|v| v.as_str()), Some(tok_t2));

    // Local r_vault_newer updated from Vault.
    let dump_after = rc.dump.lock().unwrap().clone();
    assert_eq!(
        dump_after.get("r_vault_newer").and_then(|v| v.get("token")).and_then(|v| v.as_str()),
        Some(tok_t2)
    );
    assert_eq!(
        dump_after.get("r_local_newer").and_then(|v| v.get("token")).and_then(|v| v.as_str()),
        Some(tok_t2)
    );

    // Force overwrite from Vault (with tok_t3 on r_local_newer vs tok_t2 locally — and also older tok_t1 test).
    vst.seed("backup-proxy/rclone/r_local_newer", json!({ "type": "drive", "token": tok_t1 }));
    let rep2 = reconcile_remotes_with_vault(&client, &rc, &accounts[1..2], None, true)
        .await
        .unwrap();
    assert_eq!(rep2.updated_from_vault, vec!["r_local_newer"]);
    assert_eq!(
        rc.dump
            .lock()
            .unwrap()
            .get("r_local_newer")
            .and_then(|v| v.get("token"))
            .and_then(|v| v.as_str()),
        Some(tok_t1)
    );

    // Confirm tok_t3 unused warning silenced cleanly by testing another update.
    vst.seed("backup-proxy/rclone/r_missing", json!({ "type": "drive", "token": tok_t3 }));
    let _ = reconcile_remotes_with_vault(&client, &rc, &accounts[0..1], None, false)
        .await
        .unwrap();
    assert_eq!(
        rc.dump
            .lock()
            .unwrap()
            .get("r_missing")
            .and_then(|v| v.get("token"))
            .and_then(|v| v.as_str()),
        Some(tok_t3)
    );

    let _ = shutdown_vault.send(());
}

#[tokio::test]
async fn vault_watcher_cas_conflict_read_merge_retry_and_error_metric() {
    let tmp = TempDir::new().unwrap();
    let sa_path = tmp.path().join("sa.jwt");
    let conf_dir = tmp.path().join("rclone");
    std::fs::create_dir_all(&conf_dir).unwrap();
    let conf_path = conf_dir.join("rclone.conf");
    std::fs::write(&sa_path, "dummy-jwt").unwrap();

    let tok_t1 = r#"{"access_token":"old","expiry":"2027-01-01T00:00:00Z"}"#;
    let tok_t2 = r#"{"access_token":"new","expiry":"2027-01-01T05:00:00Z"}"#;
    let tok_t3 = r#"{"access_token":"err","expiry":"2027-01-01T06:00:00Z"}"#;

    let vst = MockVaultState::new(3600);
    vst.seed(
        "backup-proxy/rclone/gdrive_a",
        json!({ "type": "drive", "client_id": "cid-1", "token": tok_t1 }),
    );
    let (addr, shutdown_vault) = spawn_mock_vault(Arc::clone(&vst)).await;
    let metrics = Arc::new(MaintenanceMetrics::new(false));
    let client = Arc::new(VaultClient::new(vault_cfg(addr, sa_path), None, Arc::clone(&metrics)).unwrap());
    client.authenticate().await.unwrap();

    // Prime cached CAS version to v1.
    let s = client.read_rclone_secret("gdrive_a").await.unwrap().unwrap();
    assert_eq!(s.version, 1);
    client.remember_synced_token("gdrive_a", tok_t1);

    std::fs::write(&conf_path, format!("[gdrive_a]\ntype = drive\ntoken = {tok_t1}\n")).unwrap();

    // Out-of-band concurrent update bumps Vault secret to v2 with a new field.
    let v2 = vst.seed(
        "backup-proxy/rclone/gdrive_a",
        json!({ "type": "drive", "client_id": "cid-1", "token": tok_t1, "custom_meta": "preserved" }),
    );
    assert_eq!(v2, 2);

    let syncer = Arc::new(VaultTokenSyncer::new(
        Arc::clone(&client),
        conf_path.clone(),
        vec!["gdrive_a".to_owned()],
    ));
    let (sd_tx, _) = broadcast::channel::<()>(1);
    let watch_h = syncer.spawn_watcher(sd_tx.subscribe()).unwrap();

    // Atomic rename write to rclone.conf triggers notify watcher -> CAS conflict (v1 != v2) -> retry -> v3.
    let tmp_conf = conf_dir.join("rclone.conf.tmp");
    std::fs::write(&tmp_conf, format!("[gdrive_a]\ntype = drive\ntoken = {tok_t2}\n")).unwrap();
    std::fs::rename(&tmp_conf, &conf_path).unwrap();

    let mut reached_v3 = false;
    for _ in 0..50 {
        if let Some((ver, _)) = vst.get("backup-proxy/rclone/gdrive_a")
            && ver == 3
        {
            reached_v3 = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(reached_v3, "expected watcher to resolve CAS conflict and commit v3");
    assert!(vst.cas_conflicts.load(Ordering::Acquire) >= 1);
    let (_, merged) = vst.get("backup-proxy/rclone/gdrive_a").unwrap();
    assert_eq!(merged.get("token").and_then(|v| v.as_str()), Some(tok_t2));
    assert_eq!(merged.get("custom_meta").and_then(|v| v.as_str()), Some("preserved"));
    assert_eq!(merged.get("client_id").and_then(|v| v.as_str()), Some("cid-1"));

    // Hard 500 error increments vault_sync_errors_total.
    vst.force_500_patch.store(true, Ordering::Release);
    assert!(client.write_back_token_cas("gdrive_a", tok_t3).await.is_err());
    assert!(metrics.vault_sync_errors_total.load(Ordering::Acquire) >= 1);

    let _ = sd_tx.send(());
    let _ = watch_h.await;
    let _ = shutdown_vault.send(());
}

fn generate_ca_and_leaf(cn: &str, ca: Option<(&rcgen::Certificate, &KeyPair)>) -> (String, String, rcgen::Certificate, KeyPair) {
    let mut params = CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()]).unwrap();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, cn);
    params.distinguished_name = dn;
    let key = KeyPair::generate().unwrap();
    let cert = if let Some((ca_cert, ca_key)) = ca {
        params.signed_by(&key, ca_cert, ca_key).unwrap()
    } else {
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.self_signed(&key).unwrap()
    };
    let cert_pem = cert.pem();
    let key_pem = key.serialize_pem();
    (cert_pem, key_pem, cert, key)
}

async fn fetch_https_peer_cert_and_body(addr: std::net::SocketAddr, ca_pem: &str) -> (Vec<u8>, String) {
    ensure_crypto_provider();
    let mut roots = rustls::RootCertStore::empty();
    for c in rustls_pemfile::certs(&mut std::io::BufReader::new(ca_pem.as_bytes())) {
        roots.add(c.unwrap()).unwrap();
    }
    #[allow(deprecated)]
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(cfg));
    let tcp = TcpStream::connect(addr).await.unwrap();
    let server_name = ServerName::try_from("localhost").unwrap();
    let mut stream = connector.connect(server_name, tcp).await.unwrap();
    let leaf_der = stream
        .get_ref()
        .1
        .peer_certificates()
        .unwrap()[0]
        .as_ref()
        .to_vec();

    stream
        .write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).await.unwrap();
    (leaf_der, resp)
}

#[tokio::test]
async fn tls_hot_reload_atomic_replace_corrupt_and_symlink_swap() {
    ensure_crypto_provider();
    let tmp = TempDir::new().unwrap();
    let (ca_pem, _, ca_cert, ca_key) = generate_ca_and_leaf("test-ca", None);
    let (cert1_pem, key1_pem, cert1, _) = generate_ca_and_leaf("cert-v1", Some((&ca_cert, &ca_key)));
    let (cert2_pem, key2_pem, cert2, _) = generate_ca_and_leaf("cert-v2", Some((&ca_cert, &ca_key)));

    let tls_dir = tmp.path().join("tls");
    std::fs::create_dir_all(&tls_dir).unwrap();
    let crt_path = tls_dir.join("tls.crt");
    let key_path = tls_dir.join("tls.key");
    std::fs::write(&crt_path, &cert1_pem).unwrap();
    std::fs::write(&key_path, &key1_pem).unwrap();

    let resolver = HotReloadCertResolver::new(crt_path.clone(), key_path.clone()).unwrap();
    let acceptor = build_tls_acceptor(Arc::clone(&resolver)).unwrap();
    let (sd_tx, _) = broadcast::channel::<()>(1);
    let watch_h = resolver.spawn_watcher(sd_tx.subscribe()).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().route("/ping", get(|| async { (StatusCode::OK, "pong") }));
    let rx_srv = sd_tx.subscribe();
    let srv_h = tokio::spawn(async move { serve_https(listener, app, acceptor, rx_srv).await });

    // Initial handshake serves cert-v1.
    let (der1, resp1) = fetch_https_peer_cert_and_body(addr, &ca_pem).await;
    assert_eq!(der1, cert1.der().as_ref());
    assert!(resp1.contains("200 OK") && resp1.ends_with("pong"), "unexpected response: {resp1}");

    // Write corrupt PEM -> old cert-v1 must remain active.
    std::fs::write(&crt_path, b"not a valid pem").unwrap();
    tokio::time::sleep(Duration::from_millis(650)).await;
    let (der_corrupt, _) = fetch_https_peer_cert_and_body(addr, &ca_pem).await;
    assert_eq!(der_corrupt, cert1.der().as_ref());
    assert_eq!(resolver.reload_count(), 0);

    // Atomic replacement to cert-v2 -> hot reload serves cert-v2 without restart.
    let tmp_crt = tls_dir.join("tls.crt.new");
    let tmp_key = tls_dir.join("tls.key.new");
    std::fs::write(&tmp_crt, &cert2_pem).unwrap();
    std::fs::write(&tmp_key, &key2_pem).unwrap();
    std::fs::rename(&tmp_key, &key_path).unwrap();
    std::fs::rename(&tmp_crt, &crt_path).unwrap();

    let mut swapped_v2 = false;
    for _ in 0..40 {
        if resolver.reload_count() >= 1 {
            swapped_v2 = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(swapped_v2, "expected hot reload after atomic cert replacement");
    let (der2, resp2) = fetch_https_peer_cert_and_body(addr, &ca_pem).await;
    assert_eq!(der2, cert2.der().as_ref());
    assert!(resp2.contains("200 OK"));

    // Kubernetes-style ..data symlink swap back to cert-v1.
    #[cfg(unix)]
    {
        let k8s_dir = tmp.path().join("k8s-tls");
        let ts1 = k8s_dir.join("..ts1");
        let ts2 = k8s_dir.join("..ts2");
        std::fs::create_dir_all(&ts1).unwrap();
        std::fs::create_dir_all(&ts2).unwrap();
        std::fs::write(ts1.join("tls.crt"), &cert2_pem).unwrap();
        std::fs::write(ts1.join("tls.key"), &key2_pem).unwrap();
        std::fs::write(ts2.join("tls.crt"), &cert1_pem).unwrap();
        std::fs::write(ts2.join("tls.key"), &key1_pem).unwrap();

        let data_link = k8s_dir.join("..data");
        std::os::unix::fs::symlink(&ts1, &data_link).unwrap();
        std::os::unix::fs::symlink(data_link.join("tls.crt"), k8s_dir.join("tls.crt")).unwrap();
        std::os::unix::fs::symlink(data_link.join("tls.key"), k8s_dir.join("tls.key")).unwrap();

        let k8s_resolver =
            HotReloadCertResolver::new(k8s_dir.join("tls.crt"), k8s_dir.join("tls.key")).unwrap();
        let k8s_watch = k8s_resolver.spawn_watcher(sd_tx.subscribe()).unwrap();

        let tmp_link = k8s_dir.join("..data_tmp");
        std::os::unix::fs::symlink(&ts2, &tmp_link).unwrap();
        std::fs::rename(&tmp_link, &data_link).unwrap();

        let mut swapped_k8s = false;
        for _ in 0..40 {
            if k8s_resolver.reload_count() >= 1 {
                swapped_k8s = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(swapped_k8s, "expected hot reload after K8s ..data symlink swap");
        k8s_watch.abort();
    }

    let _ = sd_tx.send(());
    let _ = watch_h.await;
    let _ = srv_h.await;
}

#[tokio::test]
async fn prometheus_metrics_endpoint_exposes_all_10_metrics() {
    let tmp = TempDir::new().unwrap();
    let cfg_toml = format!(
        r#"
[server]
bind_addr = "127.0.0.1:0"
metrics_addr = "127.0.0.1:0"

[cache]
lru_dir = "{lru}"
staging_dir = "{staging}"

[repositories.critical]
policy_mode = "HYBRID_RS"
primary_rs = {{ k = 4, m = 2, min_tier_a_shards = 2, prefer_parity_on_tier_a = true }}

[[providers]]
id = "p1"
tier = "A"

[[providers]]
id = "p2"
tier = "B"

[[accounts]]
id = "acct-a"
provider_id = "p1"
rclone_remote = "ra"
quota_total_bytes = 1000
monthly_ingress_bytes = 500
rolling_24h_egress_bytes = 200
quota_reset_day = 1

[[accounts]]
id = "acct-b"
provider_id = "p2"
rclone_remote = "rb"
quota_total_bytes = 1000
quota_reset_day = 1
"#,
        lru = tmp.path().join("lru").display(),
        staging = tmp.path().join("staging").display(),
    );
    let cfg: AppConfig = toml::from_str(&cfg_toml).unwrap();
    cfg.validate().unwrap();

    let db = Database::open(&tmp.path().join("catalog.db")).await.unwrap();
    reconcile_config(&db, &cfg).await.unwrap();

    let now = unix_now();
    let mkey = monthly_window_key(now, 1);
    let hkey = hourly_window_key(now);
    let mut tx = db.begin_write().await.unwrap();
    sqlx::query("UPDATE accounts SET managed_used_bytes = 250 WHERE id = 'acct-a'")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("UPDATE accounts SET status = 'SUSPENDED' WHERE id = 'acct-b'")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO objects (repo_id, file_type, object_name, sha256, size_bytes, storage_mode, used_fallback_rs, rs_k, rs_m, shard_size_bytes, state, created_at, updated_at) \
         VALUES \
         ('critical', 'data', 'obj1', 's1', 100, 'RS', 1, 3, 3, 34, 'COMMITTED', ?, ?), \
         ('critical', 'data', 'obj2', 's2', 100, 'RS', 0, 4, 2, 26, 'DEGRADED', ?, ?), \
         ('critical', 'data', 'obj3', 's3', 100, 'RS', 0, 4, 2, 26, 'UNRECOVERABLE', ?, ?)",
    )
    .bind(now).bind(now).bind(now).bind(now).bind(now).bind(now)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO background_jobs (dedup_key, job_type, target_id, status, priority, attempts, run_after, created_at) \
         VALUES ('k1', 'HEAL_OBJECT', '2', 'WAITING_CAPACITY', 0, 0, ?, ?)",
    )
    .bind(now).bind(now)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO account_usage_windows (account_id, window_type, window_key, bytes_uploaded, bytes_downloaded, ops_class_a, ops_class_b, updated_at) \
         VALUES ('acct-a', 'MONTHLY', ?, 100, 0, 0, 0, ?), ('acct-a', 'HOURLY', ?, 0, 50, 0, 0, ?)",
    )
    .bind(&mkey).bind(now).bind(&hkey).bind(now)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let metrics = Arc::new(MaintenanceMetrics::new(true));
    metrics.heal_throttled_by_quota.store(3, Ordering::Release);
    metrics.record_db_backup_success(1_700_000_000);
    metrics.inc_vault_sync_errors();
    metrics.set_sidecar_unavailable(true);
    metrics.inc_fallback_rs("critical");

    let storage = Arc::new(LocalFsBackend::new(tmp.path().join("mock")));
    let st = AppState::with_all(
        db,
        storage,
        Arc::new(cfg),
        Arc::new(AtomicBool::new(true)),
        Arc::new(restic_proxy::api::auth::AuthState::disabled()),
        Arc::clone(&metrics.db_dirty),
        None,
        metrics,
    )
    .unwrap();

    let router = build_metrics_router(st);
    let resp = router
        .oneshot(Request::builder().uri("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let ct = resp.headers().get(header::CONTENT_TYPE).unwrap().to_str().unwrap();
    assert!(ct.starts_with("text/plain; version=0.0.4"), "unexpected content-type: {ct}");

    let body = String::from_utf8(resp.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();

    for expected in [
        "backup_proxy_objects_total{repo=\"critical\",state=\"COMMITTED\"} 1",
        "backup_proxy_objects_total{repo=\"critical\",state=\"DEGRADED\"} 1",
        "backup_proxy_objects_total{repo=\"critical\",state=\"UNRECOVERABLE\"} 1",
        "backup_proxy_fallback_rs_objects_total{repo=\"critical\"} 1",
        "backup_proxy_jobs_total{job_type=\"HEAL_OBJECT\",status=\"WAITING_CAPACITY\"} 1",
        "backup_proxy_heal_throttled_by_quota 3",
        "backup_proxy_accounts_total{status=\"ACTIVE\"} 1",
        "backup_proxy_accounts_total{status=\"SUSPENDED\"} 1",
        "backup_proxy_db_backup_last_success_timestamp_seconds 1700000000",
        "backup_proxy_vault_sync_errors_total 1",
        "backup_proxy_scrub_gc_dry_run 1",
        "backup_proxy_sidecar_unavailable 1",
        "backup_proxy_account_quota_ratio{account=\"acct-a\",window=\"storage\"} 0.250000",
        "backup_proxy_account_quota_ratio{account=\"acct-a\",window=\"monthly\"} 0.200000",
        "backup_proxy_account_quota_ratio{account=\"acct-a\",window=\"rolling_24h\"} 0.250000",
    ] {
        assert!(body.contains(expected), "missing metric line '{expected}' in:\n{body}");
    }
}

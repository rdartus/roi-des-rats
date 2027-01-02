use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use dashmap::DashMap;
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};
use reqwest::{Client, Method, StatusCode, header};
use serde::Serialize;
use serde_json::{Map, Value, json};
use tokio::sync::{RwLock, broadcast, mpsc};
use tokio::task::JoinHandle;

use crate::config::{AccountConfig, VaultConfig};
use crate::maintenance::MaintenanceMetrics;
use crate::storage::RemoteConfigManager;

const MAX_CAS_RETRIES: usize = 6;
const NON_RENEWABLE_SLEEP: Duration = Duration::from_secs(300);

#[derive(Debug, Clone)]
struct VaultAuthSession {
    token: String,
    lease_duration_secs: u64,
    renewable: bool,
}

#[derive(Debug, Clone)]
pub struct VaultSecret {
    pub data: Map<String, Value>,
    pub version: u64,
}

#[derive(Debug, Clone, Default)]
pub struct InternalSecrets {
    pub restic_htpasswd: Option<String>,
    pub db_backup_keys: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasWriteOutcome {
    Updated { version: u64, retries: usize },
    SkippedNotNewer,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct VaultReconcileReport {
    pub created: Vec<String>,
    pub updated_from_vault: Vec<String>,
    pub pushed_to_vault: Vec<String>,
    pub skipped_missing_in_vault: Vec<String>,
    pub failed: BTreeMap<String, String>,
}

/// Parses an RFC3339 timestamp with `Z` or `±HH:MM` offset (plus optional fractional seconds) into Unix UTC seconds.
pub fn parse_rfc3339_offset_unix(s: &str) -> Option<i64> {
    let s = s.trim();
    let b = s.as_bytes();
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || (b[10] != b'T' && b[10] != b't' && b[10] != b' ')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let y: i64 = s[0..4].parse().ok()?;
    let mo: i64 = s[5..7].parse().ok()?;
    let d: i64 = s[8..10].parse().ok()?;
    let h: i64 = s[11..13].parse().ok()?;
    let mi: i64 = s[14..16].parse().ok()?;
    let sec: i64 = s[17..19].parse().ok()?;
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || sec > 60 {
        return None;
    }

    let mut rest = &s[19..];
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits = after_dot.bytes().take_while(|c| c.is_ascii_digit()).count();
        if digits == 0 {
            return None;
        }
        rest = &after_dot[digits..];
    }

    let offset_secs: i64 = if rest == "Z" || rest == "z" {
        0
    } else if let Some(tz) = rest.strip_prefix('+') {
        let (hh, mm) = parse_tz_hm(tz)?;
        hh * 3600 + mm * 60
    } else {
        let tz = rest.strip_prefix('-')?;
        let (hh, mm) = parse_tz_hm(tz)?;
        -(hh * 3600 + mm * 60)
    };

    // Howard Hinnant's days-from-civil algorithm.
    let y_adj = if mo <= 2 { y - 1 } else { y };
    let era = y_adj.div_euclid(400);
    let yoe = y_adj - era * 400;
    let m_adj = if mo > 2 { mo - 3 } else { mo + 9 };
    let doy = (153 * m_adj + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let local_unix = days * 86_400 + h * 3_600 + mi * 60 + sec;
    Some(local_unix - offset_secs)
}

fn parse_tz_hm(s: &str) -> Option<(i64, i64)> {
    let (h_str, m_str) = if let Some((h, m)) = s.split_once(':') {
        (h, m)
    } else if s.len() == 4 {
        (&s[0..2], &s[2..4])
    } else {
        return None;
    };
    if h_str.len() != 2 || m_str.len() != 2 {
        return None;
    }
    let hh: i64 = h_str.parse().ok()?;
    let mm: i64 = m_str.parse().ok()?;
    if hh > 23 || mm > 59 {
        return None;
    }
    Some((hh, mm))
}

/// Extracts the `expiry` timestamp (Unix UTC seconds) from an rclone OAuth2 JSON `token` string.
pub fn extract_token_expiry_unix(token_json: &str) -> Option<i64> {
    let val: Value = serde_json::from_str(token_json).ok()?;
    let expiry_str = val.get("expiry")?.as_str()?;
    parse_rfc3339_offset_unix(expiry_str)
}

/// Extracts the non-empty `refresh_token` from an rclone OAuth2 JSON `token` string.
pub fn extract_refresh_token(token_json: &str) -> Option<String> {
    let val: Value = serde_json::from_str(token_json).ok()?;
    val.get("refresh_token")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Decides whether writing `new_token` over `vault_token` should be skipped.
/// Never drops a rotated single-use `refresh_token` (e.g. Box) when `expiry` is equal.
pub fn should_skip_token_update(new_token: &str, vault_token: &str) -> bool {
    if new_token == vault_token {
        return true;
    }
    if let (Some(ne), Some(ve)) = (
        extract_token_expiry_unix(new_token),
        extract_token_expiry_unix(vault_token),
    ) {
        if ne < ve {
            return true;
        }
        if ne == ve {
            let new_rt = extract_refresh_token(new_token);
            let vault_rt = extract_refresh_token(vault_token);
            return new_rt.is_none() || new_rt == vault_rt;
        }
    }
    false
}

/// Parses all `[remote]` sections in `rclone.conf` (read-only) and returns `remote_name -> token`.
pub fn parse_all_rclone_tokens(content: &str) -> BTreeMap<String, String> {
    let mut tokens = BTreeMap::new();
    let mut current_remote: Option<String> = None;

    for raw in content.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(section) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            let name = section.trim();
            current_remote = if name.is_empty() { None } else { Some(name.to_owned()) };
            continue;
        }
        if let Some(ref remote) = current_remote
            && let Some((k, v)) = line.split_once('=')
            && k.trim() == "token"
        {
            let val = v.trim();
            if !val.is_empty() {
                tokens.insert(remote.clone(), val.to_owned());
            }
        }
    }

    tokens
}

pub struct VaultClient {
    config: VaultConfig,
    base_url: String,
    http: Client,
    static_token: Option<String>,
    session: RwLock<Option<VaultAuthSession>>,
    last_known_versions: DashMap<String, u64>,
    last_synced_tokens: DashMap<String, String>,
    metrics: Arc<MaintenanceMetrics>,
}

impl VaultClient {
    pub fn new(
        config: VaultConfig,
        static_token: Option<String>,
        metrics: Arc<MaintenanceMetrics>,
    ) -> anyhow::Result<Self> {
        let mut builder = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15));
        if let Some(ref ca_path) = config.ca_cert_path {
            let pem = std::fs::read(ca_path)
                .with_context(|| format!("read Vault CA cert {}", ca_path.display()))?;
            let cert = reqwest::Certificate::from_pem(&pem)
                .with_context(|| format!("parse Vault CA cert {}", ca_path.display()))?;
            builder = builder.add_root_certificate(cert);
        }
        let http = builder.build().context("build Vault HTTP client")?;
        let base_url = config.addr.trim_end_matches('/').to_owned();
        let static_token = static_token.filter(|t| !t.trim().is_empty());

        Ok(Self {
            config,
            base_url,
            http,
            static_token,
            session: RwLock::new(None),
            last_known_versions: DashMap::new(),
            last_synced_tokens: DashMap::new(),
            metrics,
        })
    }

    pub fn config(&self) -> &VaultConfig {
        &self.config
    }

    pub fn metrics(&self) -> &Arc<MaintenanceMetrics> {
        &self.metrics
    }

    pub fn remember_synced_token(&self, remote_name: &str, token: &str) {
        self.last_synced_tokens
            .insert(remote_name.to_owned(), token.to_owned());
    }

    pub fn last_synced_token(&self, remote_name: &str) -> Option<String> {
        self.last_synced_tokens.get(remote_name).map(|v| v.clone())
    }

    pub fn last_known_version(&self, remote_name: &str) -> Option<u64> {
        self.last_known_versions.get(remote_name).map(|v| *v)
    }

    async fn current_token(&self) -> Option<String> {
        let guard = self.session.read().await;
        guard.as_ref().map(|s| s.token.clone())
    }

    async fn current_lease(&self) -> Option<(u64, bool)> {
        let guard = self.session.read().await;
        guard.as_ref().map(|s| (s.lease_duration_secs, s.renewable))
    }

    fn kv_data_url(&self, secret_path: &str) -> String {
        let mount = self.config.kv_mount.trim_matches('/');
        let path = secret_path.trim_matches('/');
        format!("{}/v1/{mount}/data/{path}", self.base_url)
    }

    pub fn rclone_secret_path(&self, remote_name: &str) -> String {
        let prefix = self.config.rclone_secret_prefix.trim_matches('/');
        if prefix.is_empty() {
            remote_name.to_owned()
        } else {
            format!("{prefix}/{remote_name}")
        }
    }

    /// Authenticates against Vault using `VAULT_TOKEN` (if supplied) or Kubernetes ServiceAccount JWT.
    pub async fn authenticate(&self) -> anyhow::Result<()> {
        if let Some(ref static_tok) = self.static_token {
            let mut lease_duration = 0u64;
            let mut renewable = false;
            // Best-effort lookup-self to discover TTL/renewable for static/scoped tokens.
            let url = format!("{}/v1/auth/token/lookup-self", self.base_url);
            if let Ok(resp) = self.http.get(&url).header("X-Vault-Token", static_tok).send().await
                && resp.status().is_success()
                && let Ok(val) = resp.json::<Value>().await
                && let Some(data) = val.get("data")
            {
                lease_duration = data.get("ttl").and_then(|v| v.as_u64()).unwrap_or(0);
                renewable = data.get("renewable").and_then(|v| v.as_bool()).unwrap_or(false);
            }
            let mut guard = self.session.write().await;
            *guard = Some(VaultAuthSession {
                token: static_tok.clone(),
                lease_duration_secs: lease_duration,
                renewable,
            });
            tracing::info!(ttl_secs = lease_duration, renewable, "authenticated to Vault with token");
            return Ok(());
        }

        let jwt = tokio::fs::read_to_string(&self.config.sa_token_path)
            .await
            .with_context(|| format!("read K8s SA token {}", self.config.sa_token_path.display()))?;
        let jwt = jwt.trim();
        if jwt.is_empty() {
            self.metrics.inc_vault_sync_errors();
            bail!("K8s SA token file {} is empty", self.config.sa_token_path.display());
        }

        let mount = self.config.auth_mount.trim_matches('/');
        let url = format!("{}/v1/auth/{mount}/login", self.base_url);
        let resp = self
            .http
            .post(&url)
            .json(&json!({ "jwt": jwt, "role": self.config.auth_role }))
            .send()
            .await
            .map_err(|e| {
                self.metrics.inc_vault_sync_errors();
                anyhow::anyhow!("Vault Kubernetes login request failed: {e}")
            })?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            self.metrics.inc_vault_sync_errors();
            bail!("Vault Kubernetes login returned HTTP {status}: {body}");
        }
        let val: Value = serde_json::from_str(&body).map_err(|e| {
            self.metrics.inc_vault_sync_errors();
            anyhow::anyhow!("invalid Vault login JSON: {e}")
        })?;
        let auth = val.get("auth").ok_or_else(|| {
            self.metrics.inc_vault_sync_errors();
            anyhow::anyhow!("Vault login response missing 'auth' object")
        })?;
        let client_token = auth
            .get("client_token")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                self.metrics.inc_vault_sync_errors();
                anyhow::anyhow!("Vault login response missing 'auth.client_token'")
            })?
            .to_owned();
        let lease_duration = auth.get("lease_duration").and_then(|v| v.as_u64()).unwrap_or(3600);
        let renewable = auth.get("renewable").and_then(|v| v.as_bool()).unwrap_or(true);

        let mut guard = self.session.write().await;
        *guard = Some(VaultAuthSession {
            token: client_token,
            lease_duration_secs: lease_duration,
            renewable,
        });
        tracing::info!(
            mount = %mount,
            role = %self.config.auth_role,
            lease_duration_secs = lease_duration,
            renewable,
            "authenticated to Vault via Kubernetes auth"
        );
        Ok(())
    }

    /// Renews the current Vault token; falls back to full re-authentication on 403 or failure.
    pub async fn renew_self(&self) -> anyhow::Result<()> {
        let Some(token) = self.current_token().await else {
            return self.authenticate().await;
        };
        let url = format!("{}/v1/auth/token/renew-self", self.base_url);
        let res = self.http.post(&url).header("X-Vault-Token", &token).send().await;
        match res {
            Ok(resp) if resp.status().is_success() => {
                if let Ok(val) = resp.json::<Value>().await
                    && let Some(auth) = val.get("auth")
                {
                    let lease = auth.get("lease_duration").and_then(|v| v.as_u64()).unwrap_or(3600);
                    let renewable = auth.get("renewable").and_then(|v| v.as_bool()).unwrap_or(true);
                    let mut guard = self.session.write().await;
                    if let Some(ref mut s) = *guard {
                        s.lease_duration_secs = lease;
                        s.renewable = renewable;
                    }
                    tracing::debug!(lease_duration_secs = lease, "Vault token renewed");
                }
                Ok(())
            }
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                tracing::warn!(status = %status, body = %body, "Vault renew-self failed; attempting re-auth");
                self.authenticate().await
            }
            Err(e) => {
                tracing::warn!(error = %e, "Vault renew-self transport error; attempting re-auth");
                self.authenticate().await
            }
        }
    }

    /// Spawns a background task renewing the Vault token proactively at 70% of its TTL.
    pub fn spawn_token_renewer(
        self: &Arc<Self>,
        mut shutdown_rx: broadcast::Receiver<()>,
    ) -> JoinHandle<()> {
        let client = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let sleep_dur = match client.current_lease().await {
                    Some((ttl, true)) if ttl > 0 => {
                        let secs = (ttl.saturating_mul(7) / 10).max(1);
                        Duration::from_secs(secs)
                    }
                    Some((_, false)) => NON_RENEWABLE_SLEEP,
                    _ => Duration::from_secs(30),
                };

                tokio::select! {
                    _ = shutdown_rx.recv() => {
                        tracing::debug!("Vault token renewer stopping");
                        break;
                    }
                    () = tokio::time::sleep(sleep_dur) => {
                        if let Some((_, false)) = client.current_lease().await {
                            continue;
                        }
                        if let Err(e) = client.renew_self().await {
                            tracing::error!(error = %e, "Vault token renewal and re-auth failed");
                        }
                    }
                }
            }
        })
    }

    async fn request_with_reauth(
        &self,
        method: Method,
        url: &str,
        content_type: Option<&str>,
        body: Option<Vec<u8>>,
    ) -> anyhow::Result<reqwest::Response> {
        if self.current_token().await.is_none() {
            self.authenticate().await?;
        }
        for attempt in 0..2 {
            let token = self.current_token().await.unwrap_or_default();
            let mut req = self.http.request(method.clone(), url).header("X-Vault-Token", token);
            if let Some(ct) = content_type {
                req = req.header(header::CONTENT_TYPE, ct);
            }
            if let Some(ref b) = body {
                req = req.body(b.clone());
            }
            let resp = req.send().await.map_err(|e| {
                self.metrics.inc_vault_sync_errors();
                anyhow::anyhow!("Vault HTTP {method} {url} failed: {e}")
            })?;
            if resp.status() == StatusCode::FORBIDDEN && attempt == 0 {
                tracing::warn!(url = %url, "Vault returned 403; re-authenticating and retrying once");
                self.authenticate().await?;
                continue;
            }
            return Ok(resp);
        }
        unreachable!("loop returns on attempt 1")
    }

    /// Reads a Vault KV v2 secret. Returns `Ok(None)` if not found or destroyed/deleted.
    pub async fn read_kv_secret(&self, secret_path: &str) -> anyhow::Result<Option<VaultSecret>> {
        let url = self.kv_data_url(secret_path);
        let resp = self.request_with_reauth(Method::GET, &url, None, None).await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            self.metrics.inc_vault_sync_errors();
            bail!("Vault GET {secret_path} returned HTTP {status}: {text}");
        }
        let val: Value = serde_json::from_str(&text).with_context(|| format!("parse Vault KV response for {secret_path}"))?;
        let Some(outer) = val.get("data") else {
            return Ok(None);
        };
        let version = outer
            .get("metadata")
            .and_then(|m| m.get("version"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let destroyed = outer
            .get("metadata")
            .and_then(|m| m.get("destroyed"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let deletion_time = outer
            .get("metadata")
            .and_then(|m| m.get("deletion_time"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if destroyed || !deletion_time.is_empty() {
            return Ok(None);
        }
        let Some(Value::Object(map)) = outer.get("data") else {
            return Ok(None);
        };
        Ok(Some(VaultSecret { data: map.clone(), version }))
    }

    pub async fn read_internal_secrets(&self) -> anyhow::Result<InternalSecrets> {
        let Some(sec) = self.read_kv_secret(&self.config.internal_secret_path).await? else {
            return Ok(InternalSecrets::default());
        };
        let restic_htpasswd = sec
            .data
            .get("RESTIC_HTPASSWD")
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .filter(|s| !s.trim().is_empty());
        let db_backup_keys = sec
            .data
            .get("DB_BACKUP_KEYS")
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .filter(|s| !s.trim().is_empty());
        Ok(InternalSecrets { restic_htpasswd, db_backup_keys })
    }

    pub async fn read_rclone_secret(&self, remote_name: &str) -> anyhow::Result<Option<VaultSecret>> {
        let path = self.rclone_secret_path(remote_name);
        let sec = self.read_kv_secret(&path).await?;
        if let Some(ref s) = sec {
            self.last_known_versions.insert(remote_name.to_owned(), s.version);
        }
        Ok(sec)
    }

    /// Writes back an updated OAuth2 `token` using Vault KV v2 `PATCH` + `CAS` with read-merge-retry.
    pub async fn write_back_token_cas(
        &self,
        remote_name: &str,
        new_token: &str,
    ) -> anyhow::Result<CasWriteOutcome> {
        let secret_path = self.rclone_secret_path(remote_name);
        let url = self.kv_data_url(&secret_path);

        for attempt in 0..MAX_CAS_RETRIES {
            let cached_ver = if attempt == 0 {
                self.last_known_versions.get(remote_name).map(|v| *v).filter(|&v| v > 0)
            } else {
                None
            };

            let cas_version = if let Some(v) = cached_ver {
                v
            } else {
                match self.read_kv_secret(&secret_path).await? {
                    Some(sec) => {
                        self.last_known_versions.insert(remote_name.to_owned(), sec.version);
                        if let Some(vault_tok) = sec.data.get("token").and_then(|v| v.as_str())
                            && should_skip_token_update(new_token, vault_tok)
                        {
                            self.remember_synced_token(remote_name, vault_tok);
                            return Ok(CasWriteOutcome::SkippedNotNewer);
                        }
                        sec.version
                    }
                    None => 0,
                }
            };

            let (method, content_type, payload) = if cas_version > 0 {
                (
                    Method::PATCH,
                    "application/merge-patch+json",
                    json!({
                        "options": { "cas": cas_version },
                        "data": { "token": new_token }
                    }),
                )
            } else {
                (
                    Method::POST,
                    "application/json",
                    json!({
                        "options": { "cas": 0 },
                        "data": { "token": new_token }
                    }),
                )
            };

            let body = serde_json::to_vec(&payload).context("serialize Vault CAS payload")?;
            let resp = self
                .request_with_reauth(method, &url, Some(content_type), Some(body))
                .await?;
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();

            if status.is_success() {
                let new_ver = serde_json::from_str::<Value>(&text)
                    .ok()
                    .and_then(|v| v.get("data").and_then(|d| d.get("version")).and_then(|x| x.as_u64()))
                    .unwrap_or(cas_version + 1);
                self.last_known_versions.insert(remote_name.to_owned(), new_ver);
                self.remember_synced_token(remote_name, new_token);
                tracing::info!(
                    remote = %remote_name,
                    version = new_ver,
                    retries = attempt,
                    "synced refreshed OAuth2 token to Vault via CAS"
                );
                return Ok(CasWriteOutcome::Updated { version: new_ver, retries: attempt });
            }

            let lower = text.to_ascii_lowercase();
            let is_cas_conflict = status == StatusCode::BAD_REQUEST
                && (lower.contains("check-and-set") || lower.contains("cas"));
            if is_cas_conflict {
                tracing::warn!(
                    remote = %remote_name,
                    cas_version,
                    attempt,
                    "Vault CAS conflict detected; reloading latest version and retrying"
                );
                self.last_known_versions.remove(remote_name);
                continue;
            }

            self.metrics.inc_vault_sync_errors();
            bail!("Vault CAS write for {remote_name} failed with HTTP {status}: {text}");
        }

        self.metrics.inc_vault_sync_errors();
        bail!("Vault CAS write for {remote_name} exhausted {MAX_CAS_RETRIES} retries");
    }
}

fn secret_to_rclone_params(data: &Map<String, Value>) -> Option<(String, Value)> {
    let rtype = data.get("type").and_then(|v| v.as_str()).map(str::to_owned)?;
    let mut params = Map::new();
    for (k, v) in data {
        if k == "type" {
            continue;
        }
        let s = match v {
            Value::String(s) => Value::String(s.clone()),
            other => Value::String(other.to_string()),
        };
        params.insert(k.clone(), s);
    }
    Some((rtype, Value::Object(params)))
}

/// Reconciles all configured remotes between Vault KV v2 and `rclone-rcd`.
///
/// Safety rules (Section 2.3):
/// - Never blindly overwrites a strictly fresher local OAuth2 token unless `force_vault == true`.
/// - When local token `expiry` > Vault token `expiry`, pushes local -> Vault via CAS read-merge-retry.
/// - Always uses `config/create` / `config/update` with `opt: { obscure: true, nonInteractive: true }`.
pub async fn reconcile_remotes_with_vault(
    vault: &VaultClient,
    rc: &dyn RemoteConfigManager,
    accounts: &[AccountConfig],
    rclone_conf_path: Option<&Path>,
    force_vault: bool,
) -> anyhow::Result<VaultReconcileReport> {
    let mut report = VaultReconcileReport::default();
    let dump = rc.config_dump().await.map_err(|e| anyhow::anyhow!("config/dump failed: {e}"))?;
    let conf_tokens: BTreeMap<String, String> = rclone_conf_path
        .and_then(|p| std::fs::read_to_string(p).ok())
        .map(|s| parse_all_rclone_tokens(&s))
        .unwrap_or_default();

    let mut seen = HashSet::new();
    for acct in accounts {
        let remote = acct.rclone_remote.as_str();
        if !seen.insert(remote.to_owned()) {
            continue;
        }

        let sec = match vault.read_rclone_secret(remote).await {
            Ok(Some(s)) => s,
            Ok(None) => {
                tracing::warn!(remote = %remote, "remote secret missing in Vault");
                report.skipped_missing_in_vault.push(remote.to_owned());
                continue;
            }
            Err(e) => {
                report.failed.insert(remote.to_owned(), e.to_string());
                continue;
            }
        };

        let Some((vault_type, vault_params)) = secret_to_rclone_params(&sec.data) else {
            report.failed.insert(remote.to_owned(), "Vault secret missing string field 'type'".to_owned());
            continue;
        };
        let vault_token = sec.data.get("token").and_then(|v| v.as_str()).map(str::to_owned);

        let local_entry = dump.as_object().and_then(|m| m.get(remote));
        let Some(local) = local_entry else {
            if let Err(e) = rc.config_create(remote, &vault_type, vault_params).await {
                report.failed.insert(remote.to_owned(), format!("config/create failed: {e}"));
                continue;
            }
            if let Some(ref tok) = vault_token {
                vault.remember_synced_token(remote, tok);
            }
            report.created.push(remote.to_owned());
            continue;
        };

        let local_type = local.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let local_token = local
            .get("token")
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .or_else(|| conf_tokens.get(remote).cloned());

        if !force_vault
            && let Some(ref ltok) = local_token
        {
            let local_exp = extract_token_expiry_unix(ltok);
            let vault_exp = vault_token.as_deref().and_then(extract_token_expiry_unix);
            let local_is_newer = match (local_exp, vault_exp) {
                (Some(le), Some(ve)) => le > ve,
                (Some(_), None) => true,
                _ => false,
            };
            if local_is_newer {
                match vault.write_back_token_cas(remote, ltok).await {
                    Ok(_) => {
                        report.pushed_to_vault.push(remote.to_owned());
                    }
                    Err(e) => {
                        report.failed.insert(remote.to_owned(), format!("CAS push failed: {e}"));
                    }
                }
                continue;
            }
        }

        let res = if local_type != vault_type {
            let _ = rc.config_delete(remote).await;
            rc.config_create(remote, &vault_type, vault_params).await
        } else {
            rc.config_update(remote, vault_params).await
        };
        if let Err(e) = res {
            report.failed.insert(remote.to_owned(), format!("config/update failed: {e}"));
            continue;
        }
        if let Some(ref tok) = vault_token {
            vault.remember_synced_token(remote, tok);
        }
        report.updated_from_vault.push(remote.to_owned());
    }

    Ok(report)
}

/// Watches the directory containing `rclone.conf` (read-only) and syncs changed OAuth2 tokens to Vault via CAS.
pub struct VaultTokenSyncer {
    vault: Arc<VaultClient>,
    rclone_conf_path: PathBuf,
    tracked_remotes: RwLock<HashSet<String>>,
    debounce: Duration,
    poll_interval: Duration,
}

impl VaultTokenSyncer {
    pub fn new(
        vault: Arc<VaultClient>,
        rclone_conf_path: PathBuf,
        remotes: impl IntoIterator<Item = String>,
    ) -> Self {
        let debounce = Duration::from_millis(vault.config().token_sync_debounce_ms.max(50));
        let poll_interval = Duration::from_secs(vault.config().token_sync_poll_secs.max(1));
        Self {
            vault,
            rclone_conf_path,
            tracked_remotes: RwLock::new(remotes.into_iter().collect()),
            debounce,
            poll_interval,
        }
    }

    pub async fn update_tracked_remotes(&self, remotes: impl IntoIterator<Item = String>) {
        let mut guard = self.tracked_remotes.write().await;
        *guard = remotes.into_iter().collect();
    }

    /// Reads `rclone.conf` and pushes any strictly newer/changed OAuth2 token to Vault via CAS.
    /// Never writes to `rclone.conf`.
    pub async fn sync_changed_tokens_once(&self) -> anyhow::Result<usize> {
        let content = match tokio::fs::read_to_string(&self.rclone_conf_path).await {
            Ok(s) => s,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(anyhow::anyhow!("read {}: {e}", self.rclone_conf_path.display())),
        };
        let tokens = parse_all_rclone_tokens(&content);
        let tracked: HashSet<String> = self.tracked_remotes.read().await.clone();

        let mut synced = 0usize;
        for (remote, token) in tokens {
            if !tracked.is_empty() && !tracked.contains(&remote) {
                continue;
            }
            if let Some(prev) = self.vault.last_synced_token(&remote) {
                if prev == token {
                    continue;
                }
                if let (Some(new_exp), Some(prev_exp)) =
                    (extract_token_expiry_unix(&token), extract_token_expiry_unix(&prev))
                    && new_exp < prev_exp
                {
                    tracing::debug!(remote = %remote, "ignoring older local OAuth2 token");
                    continue;
                }
            }
            match self.vault.write_back_token_cas(&remote, &token).await {
                Ok(CasWriteOutcome::Updated { .. }) => synced += 1,
                Ok(CasWriteOutcome::SkippedNotNewer) => {}
                Err(e) => {
                    tracing::warn!(remote = %remote, error = %e, "failed to sync OAuth2 token to Vault");
                }
            }
        }
        Ok(synced)
    }

    /// Spawns the `inotify` watcher on the parent directory of `rclone.conf` with debounce and fallback polling.
    pub fn spawn_watcher(
        self: &Arc<Self>,
        mut shutdown_rx: broadcast::Receiver<()>,
    ) -> anyhow::Result<JoinHandle<()>> {
        let (tx, mut rx) = mpsc::channel::<()>(32);
        let mut watcher: RecommendedWatcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
            if let Ok(event) = res
                && !matches!(event.kind, notify::EventKind::Access(_))
            {
                let _ = tx.try_send(());
            }
        })
        .context("create rclone.conf notify watcher")?;

        let watch_dir = self
            .rclone_conf_path
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        watcher
            .watch(watch_dir, RecursiveMode::NonRecursive)
            .with_context(|| format!("watch rclone conf dir {}", watch_dir.display()))?;

        let syncer = Arc::clone(self);
        let handle = tokio::spawn(async move {
            let _watcher = watcher;
            let mut poll = tokio::time::interval(syncer.poll_interval);
            poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            poll.tick().await;

            loop {
                tokio::select! {
                    _ = shutdown_rx.recv() => {
                        tracing::debug!("Vault OAuth2 token watcher stopping");
                        break;
                    }
                    Some(()) = rx.recv() => {
                        tokio::time::sleep(syncer.debounce).await;
                        while rx.try_recv().is_ok() {}
                        if let Err(e) = syncer.sync_changed_tokens_once().await {
                            tracing::warn!(error = %e, "OAuth2 token sync after fs event failed");
                        }
                    }
                    _ = poll.tick() => {
                        if let Err(e) = syncer.sync_changed_tokens_once().await {
                            tracing::debug!(error = %e, "OAuth2 token fallback poll sync failed");
                        }
                    }
                }
            }
        });

        Ok(handle)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rfc3339_with_offsets_and_fractional_seconds() {
        assert_eq!(parse_rfc3339_offset_unix("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_rfc3339_offset_unix("1970-01-01T01:00:00+01:00"), Some(0));
        assert_eq!(parse_rfc3339_offset_unix("1969-12-31T19:00:00-05:00"), Some(0));
        assert_eq!(
            parse_rfc3339_offset_unix("2026-12-28T12:34:56.789123+02:00"),
            parse_rfc3339_offset_unix("2026-12-28T10:34:56Z")
        );
        assert_eq!(parse_rfc3339_offset_unix("not-a-timestamp"), None);
    }

    #[test]
    fn extracts_oauth2_expiry_and_parses_rclone_conf_tokens() {
        let tok_a = r#"{"access_token":"abc","expiry":"2027-01-01T00:00:00Z"}"#;
        let tok_b = r#"{"access_token":"def","expiry":"2027-01-01T02:00:00+01:00"}"#;
        assert!(extract_token_expiry_unix(tok_b).unwrap() > extract_token_expiry_unix(tok_a).unwrap());

        let conf = format!(
            "# comment\n\
             [gdrive_a]\n\
             type = drive\n\
             token = {tok_a}\n\n\
             [s3_r2]\n\
             type = s3\n\
             provider = Cloudflare\n\n\
             [onedrive_b]\n\
             type = onedrive\n\
             token = {tok_b}\n"
        );
        let parsed = parse_all_rclone_tokens(&conf);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed.get("gdrive_a").map(String::as_str), Some(tok_a));
        assert_eq!(parsed.get("onedrive_b").map(String::as_str), Some(tok_b));
        assert!(!parsed.contains_key("s3_r2"));
    }

    #[test]
    fn skips_stale_or_unchanged_oauth2_tokens_but_keeps_rotated_refresh_token() {
        let base = r#"{"access_token":"a1","refresh_token":"rt1","expiry":"2027-01-02T10:00:00Z"}"#;
        let older = r#"{"access_token":"a0","refresh_token":"rt0","expiry":"2027-01-02T09:59:59Z"}"#;
        let same_exp_same_rt = r#"{"access_token":"a2","refresh_token":"rt1","expiry":"2027-01-02T10:00:00Z"}"#;
        let same_exp_rotated_rt = r#"{"access_token":"a2","refresh_token":"rt2","expiry":"2027-01-02T10:00:00Z"}"#;
        let newer = r#"{"access_token":"a3","refresh_token":"rt1","expiry":"2027-01-02T11:00:00Z"}"#;

        assert!(should_skip_token_update(base, base));
        assert!(should_skip_token_update(older, base));
        assert!(should_skip_token_update(same_exp_same_rt, base));
        assert!(!should_skip_token_update(same_exp_rotated_rt, base));
        assert!(!should_skip_token_update(newer, base));
    }
}

use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, bail};
use argon2::password_hash::rand_core::{OsRng, RngCore};
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::Argon2;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use moka::sync::Cache;

use crate::api::handlers::AppState;

const AUTH_CACHE_TTL: Duration = Duration::from_secs(300);
const AUTH_CACHE_MAX_CAPACITY: u64 = 10_000;
const WWW_AUTH_VALUE: &str = "Basic realm=\"restic-proxy\"";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthRole {
    Backup,
    Admin,
}

impl AuthRole {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "backup" => Some(Self::Backup),
            "admin" => Some(Self::Admin),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Backup => "backup",
            Self::Admin => "admin",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthContext {
    Unauthenticated,
    Authenticated(AuthRole),
}

#[derive(Debug, Clone)]
pub struct CredentialEntry {
    pub repo: String,
    pub username: String,
    pub role: AuthRole,
    pub phc_hash: String,
}

pub fn hash_password(password: &str) -> anyhow::Result<String> {
    let salt = SaltString::generate(&mut OsRng);
    let hash = Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map_err(|e| anyhow::anyhow!("argon2 hash failed: {e}"))?;
    Ok(hash.to_string())
}

/// Parses `RESTIC_HTPASSWD` lines. Supported formats:
/// - `repo:username:role:$argon2...` (`repo` may be `*` for all repos)
/// - `repo:role:$argon2...` (`username` defaults to `role`)
/// - `role:$argon2...` (`repo` defaults to `*`, `username` defaults to `role`)
pub fn parse_htpasswd(content: &str) -> anyhow::Result<Vec<CredentialEntry>> {
    let mut entries = Vec::new();
    for (line_idx, raw) in content.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line_no = line_idx + 1;
        let parts: Vec<&str> = line.splitn(4, ':').collect();
        let (repo, username, role_str, phc_hash) = match parts.as_slice() {
            [r, u, role, h] if h.starts_with("$argon2") => (*r, *u, *role, *h),
            [r, role, h] if h.starts_with("$argon2") => (*r, *role, *role, *h),
            [role, h] if h.starts_with("$argon2") => ("*", *role, *role, *h),
            _ => bail!("invalid htpasswd line {line_no}: expected repo:user:role:$argon2..."),
        };
        let repo = repo.trim();
        let username = username.trim();
        if repo.is_empty() || username.is_empty() {
            bail!("invalid htpasswd line {line_no}: repo and username must be non-empty");
        }
        let role = AuthRole::parse(role_str.trim())
            .with_context(|| format!("invalid role '{role_str}' on htpasswd line {line_no}"))?;
        let parsed = PasswordHash::new(phc_hash)
            .map_err(|e| anyhow::anyhow!("invalid Argon2 PHC hash on htpasswd line {line_no}: {e}"))?;
        if parsed.salt.is_none() || parsed.hash.is_none() {
            bail!("invalid Argon2 PHC hash on htpasswd line {line_no}: missing salt or hash");
        }
        entries.push(CredentialEntry {
            repo: repo.to_owned(),
            username: username.to_owned(),
            role,
            phc_hash: phc_hash.to_owned(),
        });
    }
    Ok(entries)
}

pub struct AuthState {
    enabled: AtomicBool,
    boot_key: [u8; 32],
    entries: RwLock<Vec<CredentialEntry>>,
    cache: Cache<[u8; 32], AuthRole>,
}

impl AuthState {
    pub fn disabled() -> Self {
        let mut boot_key = [0u8; 32];
        OsRng.fill_bytes(&mut boot_key);
        Self {
            enabled: AtomicBool::new(false),
            boot_key,
            entries: RwLock::new(Vec::new()),
            cache: Cache::builder()
                .max_capacity(AUTH_CACHE_MAX_CAPACITY)
                .time_to_live(AUTH_CACHE_TTL)
                .build(),
        }
    }

    pub fn from_htpasswd(content: &str) -> anyhow::Result<Self> {
        let entries = parse_htpasswd(content)?;
        let mut boot_key = [0u8; 32];
        OsRng.fill_bytes(&mut boot_key);
        Ok(Self {
            enabled: AtomicBool::new(true),
            boot_key,
            entries: RwLock::new(entries),
            cache: Cache::builder()
                .max_capacity(AUTH_CACHE_MAX_CAPACITY)
                .time_to_live(AUTH_CACHE_TTL)
                .build(),
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    pub fn invalidate_cache(&self) {
        self.cache.invalidate_all();
    }

    pub fn reload(&self, entries: Vec<CredentialEntry>) {
        let has_entries = !entries.is_empty();
        let mut guard = self.entries.write().unwrap_or_else(|e| e.into_inner());
        *guard = entries;
        drop(guard);
        if has_entries {
            self.enabled.store(true, Ordering::Release);
        }
        self.cache.invalidate_all();
    }

    pub fn cache_entry_count(&self) -> u64 {
        self.cache.run_pending_tasks();
        self.cache.entry_count()
    }

    fn cache_key(&self, repo: &str, auth_header: &str) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&self.boot_key);
        hasher.update(b"\0");
        hasher.update(repo.as_bytes());
        hasher.update(b"\0");
        hasher.update(auth_header.as_bytes());
        *hasher.finalize().as_bytes()
    }

    pub async fn authenticate(&self, repo: &str, auth_header: &str) -> Option<AuthRole> {
        let key = self.cache_key(repo, auth_header);
        if let Some(role) = self.cache.get(&key) {
            return Some(role);
        }

        let b64 = auth_header.strip_prefix("Basic ")?.trim();
        let decoded = STANDARD.decode(b64).ok()?;
        let creds = std::str::from_utf8(&decoded).ok()?;
        let (username, password) = creds.split_once(':')?;

        let candidates: Vec<(AuthRole, String)> = {
            let guard = self.entries.read().unwrap_or_else(|e| e.into_inner());
            guard
                .iter()
                .filter(|e| (e.repo == "*" || e.repo == repo) && e.username == username)
                .map(|e| (e.role, e.phc_hash.clone()))
                .collect()
        };
        if candidates.is_empty() {
            return None;
        }

        let password = password.to_owned();
        let verified = tokio::task::spawn_blocking(move || {
            for (role, phc) in candidates {
                if let Ok(parsed) = PasswordHash::new(&phc)
                    && Argon2::default().verify_password(password.as_bytes(), &parsed).is_ok()
                {
                    return Some(role);
                }
            }
            None
        })
        .await
        .ok()??;

        self.cache.insert(key, verified);
        Some(verified)
    }
}

fn unauthorized_response() -> Response {
    let mut resp = (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    resp.headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static(WWW_AUTH_VALUE));
    resp
}

pub async fn auth_middleware(
    State(st): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    if !st.auth.is_enabled() {
        req.extensions_mut().insert(AuthContext::Unauthenticated);
        return next.run(req).await;
    }

    let path = req.uri().path();
    let mut segs = path.trim_matches('/').split('/').filter(|s| !s.is_empty());
    let Some(repo) = segs.next() else {
        return unauthorized_response();
    };
    let file_type = segs.next();

    let Some(auth_header) = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return unauthorized_response();
    };

    let Some(role) = st.auth.authenticate(repo, auth_header).await else {
        return unauthorized_response();
    };

    if role == AuthRole::Backup {
        let allowed = match *req.method() {
            Method::GET | Method::HEAD => true,
            Method::DELETE => file_type == Some("locks"),
            Method::POST => matches!(file_type, Some("locks" | "snapshots" | "index" | "data")),
            _ => false,
        };
        if !allowed {
            return (StatusCode::FORBIDDEN, "Forbidden for backup role").into_response();
        }
    }

    req.extensions_mut().insert(AuthContext::Authenticated(role));
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_supported_htpasswd_formats_and_rejects_bad_lines() {
        let h_backup = hash_password("bpass").unwrap();
        let h_admin = hash_password("apass").unwrap();
        let content = format!(
            "# comment\n\n\
             critical:ci-backup:backup:{h_backup}\n\
             bulk:admin:{h_admin}\n\
             backup:{h_backup}\n"
        );
        let parsed = parse_htpasswd(&content).unwrap();
        assert_eq!(parsed.len(), 3);
        assert_eq!((parsed[0].repo.as_str(), parsed[0].username.as_str(), parsed[0].role), ("critical", "ci-backup", AuthRole::Backup));
        assert_eq!((parsed[1].repo.as_str(), parsed[1].username.as_str(), parsed[1].role), ("bulk", "admin", AuthRole::Admin));
        assert_eq!((parsed[2].repo.as_str(), parsed[2].username.as_str(), parsed[2].role), ("*", "backup", AuthRole::Backup));

        assert!(parse_htpasswd("badline").is_err());
        assert!(parse_htpasswd(&format!("repo:user:superadmin:{h_admin}")).is_err());
        assert!(parse_htpasswd("repo:user:backup:$argon2id$invalid").is_err());
    }
}

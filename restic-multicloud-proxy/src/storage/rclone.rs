use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dashmap::DashMap;
use futures_util::{StreamExt, TryStreamExt};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::{Client, RequestBuilder, StatusCode, header};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;

use super::{AccountRef, BoxedByteStream, ByteRange, RangeData, RemoteConfigManager, RemoteEntry, RemoteQuota, StorageBackend, StorageError};

const PATH_SEG_ENCODE: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');

#[derive(Debug, Clone)]
pub struct RcloneConfig {
    pub rc_url: String,
    pub rc_user: Option<String>,
    pub rc_pass: Option<String>,
    pub op_timeout: Duration,
    pub poll_interval: Duration,
    pub connect_timeout: Duration,
}

impl RcloneConfig {
    pub fn new(rc_url: impl Into<String>, rc_user: Option<String>, rc_pass: Option<String>, op_timeout: Duration) -> Self {
        let rc_url = rc_url.into().trim_end_matches('/').to_owned();
        Self {
            rc_url,
            rc_user,
            rc_pass,
            op_timeout,
            poll_interval: Duration::from_millis(150),
            connect_timeout: Duration::from_secs(5),
        }
    }
}

pub struct RcloneClient {
    config: RcloneConfig,
    client: Client,
    last_pid: AtomicI64,
    pid_epoch: AtomicU64,
    active_jobs: Arc<DashMap<u64, ()>>,
}

#[derive(Debug, Deserialize)]
struct PidResp {
    pid: i64,
}

#[derive(Debug, Deserialize)]
struct AsyncJobResp {
    jobid: u64,
}

#[derive(Debug, Deserialize)]
struct JobStatusResp {
    #[serde(default)]
    finished: bool,
    #[serde(default)]
    success: bool,
    #[serde(default)]
    error: String,
}

#[derive(Debug, Deserialize)]
struct ListResp {
    #[serde(default)]
    list: Vec<RcloneListItem>,
}

#[derive(Debug, Deserialize)]
struct RcloneListItem {
    #[serde(rename = "Name")]
    name: String,
    #[serde(rename = "Path")]
    path: String,
    #[serde(rename = "Size", default)]
    size: i64,
    #[serde(rename = "IsDir", default)]
    is_dir: bool,
    #[serde(rename = "ModTime")]
    mod_time: Option<String>,
}

#[derive(Debug, Deserialize)]
struct AboutResp {
    total: Option<i64>,
    used: Option<i64>,
    free: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct RcloneErrorBody {
    error: Option<String>,
}

struct JobStopGuard {
    armed: bool,
    jobid: u64,
    client: Client,
    rc_url: String,
    rc_user: Option<String>,
    rc_pass: Option<String>,
    active_jobs: Arc<DashMap<u64, ()>>,
}

impl JobStopGuard {
    fn disarm(&mut self) {
        self.armed = false;
        self.active_jobs.remove(&self.jobid);
    }
}

impl Drop for JobStopGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.active_jobs.remove(&self.jobid);
        let client = self.client.clone();
        let url = format!("{}/job/stop", self.rc_url);
        let user = self.rc_user.clone();
        let pass = self.rc_pass.clone();
        let jobid = self.jobid;
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let mut req = client.post(url).timeout(Duration::from_secs(5)).json(&json!({ "jobid": jobid }));
                if let Some(u) = user {
                    req = req.basic_auth(u, pass);
                }
                if let Err(e) = req.send().await {
                    tracing::debug!(jobid, error = %e, "best-effort job/stop failed on cancellation");
                }
            });
        }
    }
}

impl RcloneClient {
    pub fn new(config: RcloneConfig) -> Result<Self, StorageError> {
        let client = Client::builder()
            .connect_timeout(config.connect_timeout)
            .pool_idle_timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| StorageError::Backend(format!("build reqwest client: {e}")))?;
        Ok(Self {
            config,
            client,
            last_pid: AtomicI64::new(0),
            pid_epoch: AtomicU64::new(0),
            active_jobs: Arc::new(DashMap::new()),
        })
    }

    pub fn active_job_count(&self) -> usize {
        self.active_jobs.len()
    }

    pub fn pid_epoch(&self) -> u64 {
        self.pid_epoch.load(Ordering::Acquire)
    }

    fn with_auth(&self, req: RequestBuilder) -> RequestBuilder {
        if let Some(ref u) = self.config.rc_user {
            req.basic_auth(u, self.config.rc_pass.as_deref())
        } else {
            req
        }
    }

    async fn post_rpc(&self, endpoint: &str, body: &Value, timeout: Duration) -> Result<Value, StorageError> {
        let url = format!("{}/{}", self.config.rc_url, endpoint.trim_start_matches('/'));
        let resp = self
            .with_auth(self.client.post(&url).timeout(timeout).json(body))
            .send()
            .await
            .map_err(classify_reqwest_error)?;
        let status = resp.status();
        let text = resp.text().await.map_err(classify_reqwest_error)?;
        if !status.is_success() {
            return Err(classify_rclone_error(status, &text));
        }
        if text.trim().is_empty() {
            return Ok(Value::Object(serde_json::Map::new()));
        }
        serde_json::from_str(&text).map_err(|e| StorageError::Backend(format!("invalid JSON from {endpoint}: {e}")))
    }

    /// Calls `core/pid` and detects sidecar restarts. Returns `(pid, changed)`.
    pub async fn check_pid(&self) -> Result<(i64, bool), StorageError> {
        let val = self.post_rpc("core/pid", &json!({}), Duration::from_secs(5)).await?;
        let pid_resp: PidResp = serde_json::from_value(val)
            .map_err(|e| StorageError::Backend(format!("invalid core/pid response: {e}")))?;
        let prev = self.last_pid.swap(pid_resp.pid, Ordering::AcqRel);
        if prev != 0 && prev != pid_resp.pid {
            self.active_jobs.clear();
            self.pid_epoch.fetch_add(1, Ordering::AcqRel);
            tracing::warn!(old_pid = prev, new_pid = pid_resp.pid, "rclone-rcd restarted (core/pid changed); invalidated active jobs");
            return Ok((pid_resp.pid, true));
        }
        Ok((pid_resp.pid, false))
    }

    pub async fn stop_job(&self, jobid: u64) -> Result<(), StorageError> {
        self.active_jobs.remove(&jobid);
        let _ = self.post_rpc("job/stop", &json!({ "jobid": jobid }), Duration::from_secs(5)).await?;
        Ok(())
    }

    pub async fn config_dump(&self) -> Result<Value, StorageError> {
        self.post_rpc("config/dump", &json!({}), Duration::from_secs(10)).await
    }

    pub async fn config_create(&self, name: &str, remote_type: &str, parameters: Value) -> Result<(), StorageError> {
        let payload = json!({
            "name": name,
            "type": remote_type,
            "parameters": parameters,
            "opt": { "obscure": true, "nonInteractive": true }
        });
        let _ = self.post_rpc("config/create", &payload, Duration::from_secs(15)).await?;
        Ok(())
    }

    pub async fn config_update(&self, name: &str, parameters: Value) -> Result<(), StorageError> {
        let payload = json!({
            "name": name,
            "parameters": parameters,
            "opt": { "obscure": true, "nonInteractive": true }
        });
        let _ = self.post_rpc("config/update", &payload, Duration::from_secs(15)).await?;
        Ok(())
    }

    pub async fn config_delete(&self, name: &str) -> Result<(), StorageError> {
        let _ = self.post_rpc("config/delete", &json!({ "name": name }), Duration::from_secs(10)).await?;
        Ok(())
    }

    fn dst_fs(account: &AccountRef) -> String {
        let base = account.rclone_base_path.trim_matches('/');
        if base.is_empty() {
            format!("{}:", account.rclone_remote)
        } else {
            format!("{}:{base}", account.rclone_remote)
        }
    }

    fn serve_url(&self, account: &AccountRef, remote_path: &str) -> String {
        let base = account.rclone_base_path.trim_matches('/');
        let rel = remote_path.trim_start_matches('/');
        let mut url = format!("{}/[{}:]", self.config.rc_url, account.rclone_remote);
        for seg in base.split('/').chain(rel.split('/')) {
            if !seg.is_empty() {
                url.push('/');
                url.push_str(&utf8_percent_encode(seg, PATH_SEG_ENCODE).to_string());
            }
        }
        url
    }
}

#[async_trait]
impl StorageBackend for RcloneClient {
    async fn put_file(&self, account: &AccountRef, local_path: &Path, remote_path: &str) -> Result<(), StorageError> {
        let src_fs = local_path
            .parent()
            .ok_or_else(|| StorageError::InvalidPath(local_path.display().to_string()))?
            .to_string_lossy()
            .into_owned();
        let src_remote = local_path
            .file_name()
            .ok_or_else(|| StorageError::InvalidPath(local_path.display().to_string()))?
            .to_string_lossy()
            .into_owned();
        let dst_fs = Self::dst_fs(account);
        let dst_remote = remote_path.trim_start_matches('/');
        validate_safe_remote_path(dst_remote)?;

        let start_epoch = self.pid_epoch.load(Ordering::Acquire);
        let start_val = self
            .post_rpc(
                "operations/copyfile",
                &json!({
                    "srcFs": src_fs,
                    "srcRemote": src_remote,
                    "dstFs": dst_fs,
                    "dstRemote": dst_remote,
                    "_async": true
                }),
                Duration::from_secs(15),
            )
            .await?;
        let job: AsyncJobResp = serde_json::from_value(start_val)
            .map_err(|e| StorageError::Backend(format!("invalid copyfile async response: {e}")))?;

        self.active_jobs.insert(job.jobid, ());
        let mut guard = JobStopGuard {
            armed: true,
            jobid: job.jobid,
            client: self.client.clone(),
            rc_url: self.config.rc_url.clone(),
            rc_user: self.config.rc_user.clone(),
            rc_pass: self.config.rc_pass.clone(),
            active_jobs: Arc::clone(&self.active_jobs),
        };

        let deadline = Instant::now() + self.config.op_timeout;
        loop {
            match self.post_rpc("job/status", &json!({ "jobid": job.jobid }), Duration::from_secs(10)).await {
                Ok(val) => {
                    let st: JobStatusResp = serde_json::from_value(val)
                        .map_err(|e| StorageError::Backend(format!("invalid job/status response: {e}")))?;
                    if st.finished {
                        guard.disarm();
                        if st.success {
                            return Ok(());
                        }
                        return Err(classify_rclone_error(StatusCode::INTERNAL_SERVER_ERROR, &st.error));
                    }
                }
                Err(StorageError::SidecarUnavailable(m)) => {
                    guard.disarm();
                    return Err(StorageError::SidecarUnavailable(m));
                }
                Err(StorageError::NotFound(_)) => {
                    let pid_changed = self.check_pid().await.map(|(_, changed)| changed).unwrap_or(true);
                    if pid_changed || self.pid_epoch.load(Ordering::Acquire) != start_epoch {
                        guard.disarm();
                        return Err(StorageError::SidecarUnavailable(
                            "rclone-rcd restarted (core/pid changed)".to_owned(),
                        ));
                    }
                    guard.disarm();
                    return Err(StorageError::Backend(format!("rclone job {} disappeared", job.jobid)));
                }
                Err(other) => {
                    guard.disarm();
                    return Err(other);
                }
            }

            if Instant::now() >= deadline {
                guard.disarm();
                let _ = self.stop_job(job.jobid).await;
                return Err(StorageError::Backend(format!("rclone copyfile job {} timed out", job.jobid)));
            }
            tokio::time::sleep(self.config.poll_interval).await;
        }
    }

    async fn get_file(&self, account: &AccountRef, remote_path: &str, dest_path: &Path) -> Result<(), StorageError> {
        let url = self.serve_url(account, remote_path);
        let resp = self
            .with_auth(self.client.get(&url).timeout(self.config.op_timeout))
            .send()
            .await
            .map_err(classify_reqwest_error)?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(classify_rclone_error(status, &text));
        }
        if let Some(parent) = dest_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let mut f = tokio::fs::File::create(dest_path).await?;
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let data = chunk.map_err(classify_reqwest_error)?;
            f.write_all(&data).await?;
        }
        f.flush().await?;
        Ok(())
    }

    async fn open_stream(&self, account: &AccountRef, remote_path: &str, range: Option<ByteRange>) -> Result<BoxedByteStream, StorageError> {
        let url = self.serve_url(account, remote_path);
        let mut req = self.with_auth(self.client.get(&url).timeout(self.config.op_timeout));
        if let Some(r) = range {
            req = req.header(header::RANGE, format!("bytes={}-{}", r.start, r.end));
        }
        let resp = req.send().await.map_err(classify_reqwest_error)?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(classify_rclone_error(status, &text));
        }
        let stream = resp.bytes_stream().map_err(std::io::Error::other);
        Ok(Box::pin(stream))
    }

    async fn get_range(&self, account: &AccountRef, remote_path: &str, range: ByteRange) -> Result<RangeData, StorageError> {
        let url = self.serve_url(account, remote_path);
        let resp = self
            .with_auth(
                self.client
                    .get(&url)
                    .timeout(self.config.op_timeout)
                    .header(header::RANGE, format!("bytes={}-{}", range.start, range.end)),
            )
            .send()
            .await
            .map_err(classify_reqwest_error)?;
        let status = resp.status();
        if status == StatusCode::PARTIAL_CONTENT {
            if let Some(cr_hdr) = resp.headers().get(header::CONTENT_RANGE) {
                let cr_str = cr_hdr
                    .to_str()
                    .map_err(|_| StorageError::Backend("non-UTF8 Content-Range from rclone".to_owned()))?;
                validate_content_range(cr_str, range)?;
            }
            let bytes = resp.bytes().await.map_err(classify_reqwest_error)?;
            if bytes.len() as u64 != range.len() {
                return Err(StorageError::Backend(format!(
                    "range length mismatch: expected {}, got {}",
                    range.len(),
                    bytes.len()
                )));
            }
            return Ok(RangeData { bytes, is_full_object: false });
        }
        if status == StatusCode::OK {
            let bytes = resp.bytes().await.map_err(classify_reqwest_error)?;
            return Ok(RangeData { bytes, is_full_object: true });
        }
        let text = resp.text().await.unwrap_or_default();
        Err(classify_rclone_error(status, &text))
    }

    async fn delete_file(&self, account: &AccountRef, remote_path: &str) -> Result<(), StorageError> {
        let fs = Self::dst_fs(account);
        let remote = remote_path.trim_start_matches('/');
        match self.post_rpc("operations/deletefile", &json!({ "fs": fs, "remote": remote }), self.config.op_timeout).await {
            Ok(_) | Err(StorageError::NotFound(_)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    async fn list_dir(&self, account: &AccountRef, remote_dir: &str) -> Result<Vec<RemoteEntry>, StorageError> {
        let fs = Self::dst_fs(account);
        let remote = remote_dir.trim_matches('/');
        let val = self
            .post_rpc("operations/list", &json!({ "fs": fs, "remote": remote }), self.config.op_timeout)
            .await?;
        let parsed: ListResp = serde_json::from_value(val)
            .map_err(|e| StorageError::Backend(format!("invalid operations/list response: {e}")))?;
        Ok(parsed
            .list
            .into_iter()
            .filter(|i| !i.is_dir)
            .map(|i| RemoteEntry {
                name: i.name,
                path: i.path,
                size: i.size.max(0) as u64,
                mod_time: i.mod_time.as_deref().and_then(parse_rfc3339_unix),
            })
            .collect())
    }

    async fn mkdir(&self, account: &AccountRef, remote_dir: &str) -> Result<(), StorageError> {
        let fs = Self::dst_fs(account);
        let remote = remote_dir.trim_matches('/');
        let _ = self
            .post_rpc("operations/mkdir", &json!({ "fs": fs, "remote": remote }), self.config.op_timeout)
            .await?;
        Ok(())
    }

    async fn about(&self, account: &AccountRef) -> Result<Option<RemoteQuota>, StorageError> {
        let fs = Self::dst_fs(account);
        let val = match self.post_rpc("operations/about", &json!({ "fs": fs }), Duration::from_secs(15)).await {
            Ok(v) => v,
            Err(StorageError::Backend(ref m))
                if {
                    let lm = m.to_ascii_lowercase();
                    lm.contains("doesn't support about") || lm.contains("not implemented")
                } =>
            {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let a: AboutResp = serde_json::from_value(val)
            .map_err(|e| StorageError::Backend(format!("invalid operations/about response: {e}")))?;
        Ok(Some(RemoteQuota {
            total_bytes: a.total.and_then(|v| u64::try_from(v).ok()),
            used_bytes: a.used.and_then(|v| u64::try_from(v).ok()),
            free_bytes: a.free.and_then(|v| u64::try_from(v).ok()),
        }))
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        self.check_pid().await.map(|_| ())
    }
}

#[async_trait]
impl RemoteConfigManager for RcloneClient {
    async fn config_dump(&self) -> Result<Value, StorageError> {
        RcloneClient::config_dump(self).await
    }

    async fn config_create(&self, name: &str, remote_type: &str, parameters: Value) -> Result<(), StorageError> {
        RcloneClient::config_create(self, name, remote_type, parameters).await
    }

    async fn config_update(&self, name: &str, parameters: Value) -> Result<(), StorageError> {
        RcloneClient::config_update(self, name, parameters).await
    }

    async fn config_delete(&self, name: &str) -> Result<(), StorageError> {
        RcloneClient::config_delete(self, name).await
    }
}

pub fn classify_reqwest_error(err: reqwest::Error) -> StorageError {
    StorageError::SidecarUnavailable(err.to_string())
}

const BLOCKED_REMOTE_EXTENSIONS: &[&str] = &[
    "bin", "exe", "bat", "cmd", "com", "msi", "scr", "dll", "sh",
];

const SENSITIVE_QUERY_PARAMS: &[&str] = &[
    "key",
    "api_key",
    "apikey",
    "access_token",
    "token",
    "password",
    "pass",
    "secret",
    "auth_token",
    "client_secret",
];

/// Rejects remote filenames whose extension is commonly blocked by cloud providers (e.g. Koofr blocks `.bin`).
pub fn validate_safe_remote_path(remote_path: &str) -> Result<(), StorageError> {
    let filename = remote_path.rsplit('/').next().unwrap_or(remote_path);
    if let Some((_, ext)) = filename.rsplit_once('.') {
        let lower = ext.to_ascii_lowercase();
        if BLOCKED_REMOTE_EXTENSIONS.contains(&lower.as_str()) {
            return Err(StorageError::InvalidPath(format!(
                "blocked remote file extension '.{lower}' in '{remote_path}'"
            )));
        }
    }
    Ok(())
}

/// Redacts sensitive URL query parameter values (e.g. `?key=...`, `&access_token=...`) in error messages.
pub fn redact_sensitive_urls(msg: &str) -> String {
    let mut out = String::with_capacity(msg.len());
    let mut rest = msg;

    while let Some(sep_idx) = rest.find(['?', '&']) {
        let sep_char = rest.as_bytes()[sep_idx] as char;
        out.push_str(&rest[..=sep_idx]);
        let after_sep = &rest[sep_idx + 1..];

        if let Some(eq_idx) = after_sep.find('=') {
            let param_name = &after_sep[..eq_idx];
            let valid_name = !param_name.is_empty()
                && param_name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
            let is_sensitive = valid_name
                && SENSITIVE_QUERY_PARAMS.contains(&param_name.to_ascii_lowercase().as_str());
            if is_sensitive {
                out.push_str(param_name);
                out.push_str("=REDACTED");
                let after_eq = &after_sep[eq_idx + 1..];
                let val_end = after_eq
                    .find(|c: char| {
                        c == '&'
                            || c.is_whitespace()
                            || c == '"'
                            || c == '\''
                            || c == ')'
                            || c == ']'
                            || c == '\\'
                    })
                    .unwrap_or(after_eq.len());
                rest = &after_eq[val_end..];
                continue;
            }
        }
        let _ = sep_char;
        rest = after_sep;
    }

    out.push_str(rest);
    out
}

pub fn classify_rclone_error(status: StatusCode, body: &str) -> StorageError {
    let raw_msg = serde_json::from_str::<RcloneErrorBody>(body)
        .ok()
        .and_then(|b| b.error)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| body.trim().to_owned());
    let msg = redact_sensitive_urls(&raw_msg);
    let lower = msg.to_ascii_lowercase();

    if status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::from_u16(509).unwrap()
        || lower.contains("429")
        || lower.contains("509")
        || lower.contains("rate limit")
        || lower.contains("too many requests")
        || lower.contains("bandwidth limit")
    {
        return StorageError::RateLimited(msg);
    }
    // Provider content-policy blocks (e.g. Koofr HTTP 403 FileBlocked) are not credential failures.
    if lower.contains("fileblocked") || lower.contains("file download restricted") {
        return StorageError::Backend(msg);
    }
    if status == StatusCode::UNAUTHORIZED
        || status == StatusCode::FORBIDDEN
        || lower.contains("401")
        || lower.contains("403")
        || lower.contains("unauthorized")
        || lower.contains("forbidden")
        || lower.contains("access denied")
        || lower.contains("invalid_grant")
    {
        return StorageError::AuthFailed(msg);
    }
    if status == StatusCode::NOT_FOUND
        || lower.contains("not found")
        || lower.contains("object not found")
        || lower.contains("directory not found")
        || lower.contains("no such file")
        || lower.contains("404")
    {
        return StorageError::NotFound(msg);
    }
    StorageError::Backend(msg)
}

/// Validates HTTP `Content-Range: bytes start-end/total` accepting `*` as total.
fn validate_content_range(header_val: &str, expected: ByteRange) -> Result<(), StorageError> {
    let spec = header_val
        .trim()
        .strip_prefix("bytes ")
        .ok_or_else(|| StorageError::Backend(format!("invalid Content-Range: {header_val}")))?;
    let (range_part, total_part) = spec
        .split_once('/')
        .ok_or_else(|| StorageError::Backend(format!("invalid Content-Range: {header_val}")))?;
    let (s_str, e_str) = range_part
        .split_once('-')
        .ok_or_else(|| StorageError::Backend(format!("invalid Content-Range: {header_val}")))?;
    let s: u64 = s_str.trim().parse().map_err(|_| StorageError::Backend(format!("invalid Content-Range start: {header_val}")))?;
    let e: u64 = e_str.trim().parse().map_err(|_| StorageError::Backend(format!("invalid Content-Range end: {header_val}")))?;
    if total_part.trim() != "*" {
        let _: u64 = total_part
            .trim()
            .parse()
            .map_err(|_| StorageError::Backend(format!("invalid Content-Range total: {header_val}")))?;
    }
    if s != expected.start || e != expected.end {
        return Err(StorageError::Backend(format!(
            "Content-Range mismatch: expected {}-{}, got {s}-{e}",
            expected.start, expected.end
        )));
    }
    Ok(())
}

/// Minimal RFC3339 UTC timestamp parser (`YYYY-MM-DDTHH:MM:SS[.frac]Z`) returning Unix seconds.
fn parse_rfc3339_unix(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || (b[10] != b'T' && b[10] != b' ') || b[13] != b':' || b[16] != b':' {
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
    // Howard Hinnant's days-from-civil algorithm.
    let y_adj = if mo <= 2 { y - 1 } else { y };
    let era = y_adj.div_euclid(400);
    let yoe = y_adj - era * 400;
    let m_adj = if mo > 2 { mo - 3 } else { mo + 9 };
    let doy = (153 * m_adj + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + h * 3_600 + mi * 60 + sec)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_content_range_with_star_and_numeric_total() {
        let r = ByteRange { start: 0, end: 511 };
        assert!(validate_content_range("bytes 0-511/*", r).is_ok());
        assert!(validate_content_range("bytes 0-511/4096", r).is_ok());
        assert!(validate_content_range("bytes 1-511/*", r).is_err());
        assert!(validate_content_range("items 0-511/*", r).is_err());
    }

    #[test]
    fn classifies_rclone_errors_accurately() {
        assert!(matches!(classify_rclone_error(StatusCode::TOO_MANY_REQUESTS, "{}"), StorageError::RateLimited(_)));
        assert!(matches!(classify_rclone_error(StatusCode::INTERNAL_SERVER_ERROR, r#"{"error":"509 Bandwidth Limit Exceeded"}"#), StorageError::RateLimited(_)));
        assert!(matches!(classify_rclone_error(StatusCode::UNAUTHORIZED, r#"{"error":"invalid_grant"}"#), StorageError::AuthFailed(_)));
        assert!(matches!(classify_rclone_error(StatusCode::NOT_FOUND, r#"{"error":"object not found"}"#), StorageError::NotFound(_)));
        assert!(matches!(classify_rclone_error(StatusCode::INTERNAL_SERVER_ERROR, r#"{"error":"weird failure"}"#), StorageError::Backend(_)));
    }

    #[test]
    fn parses_rfc3339_timestamps() {
        assert_eq!(parse_rfc3339_unix("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_rfc3339_unix("2026-12-27T00:00:00.123456Z"), Some(1_798_329_600));
        assert_eq!(parse_rfc3339_unix("invalid"), None);
    }

    #[test]
    fn validates_safe_remote_paths() {
        assert!(matches!(validate_safe_remote_path("shards/ab/obj.bin"), Err(StorageError::InvalidPath(_))));
        assert!(matches!(validate_safe_remote_path("foo/bar.BIN"), Err(StorageError::InvalidPath(_))));
        assert!(matches!(validate_safe_remote_path("payload.exe"), Err(StorageError::InvalidPath(_))));
        assert!(validate_safe_remote_path("critical/shards/ab/deadbeef.k4_m2_s0_sz4096.cafebabe").is_ok());
        assert!(validate_safe_remote_path("critical/meta/keys/0123456789abcdef").is_ok());
        assert!(validate_safe_remote_path("_system/keepalive/acct-1.txt").is_ok());
        assert!(validate_safe_remote_path("_system/tombstones/critical/1700_uuid.log").is_ok());
        assert!(validate_safe_remote_path("_system/catalog/catalog_1700.db.zst.enc").is_ok());
    }

    #[test]
    fn classifies_file_blocked_as_backend_and_redacts_query_secrets() {
        let blocked = classify_rclone_error(
            StatusCode::FORBIDDEN,
            r#"{"error":"FileBlocked: File download restricted due to possible dangerous content"}"#,
        );
        assert!(matches!(blocked, StorageError::Backend(_)));

        let raw = r#"Get "https://filelu.com/rclone/account/info?key=RC_secret123&foo=bar&access_token=tok456": timeout"#;
        let redacted = redact_sensitive_urls(raw);
        assert!(!redacted.contains("RC_secret123"));
        assert!(!redacted.contains("tok456"));
        assert!(redacted.contains("?key=REDACTED&foo=bar&access_token=REDACTED"));

        let err = classify_rclone_error(StatusCode::INTERNAL_SERVER_ERROR, raw);
        assert!(!err.to_string().contains("RC_secret123"));
        assert!(err.to_string().contains("key=REDACTED"));
    }
}

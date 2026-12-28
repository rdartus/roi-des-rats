pub mod limiter;
pub mod local_fs;
pub mod rclone;

use std::path::Path;
use std::pin::Pin;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::Stream;
use thiserror::Error;

pub type BoxedByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static>>;

#[derive(Debug, Clone)]
pub struct AccountRef {
    pub id: String,
    pub provider_id: String,
    pub rclone_remote: String,
    pub rclone_base_path: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}

impl ByteRange {
    pub fn len(self) -> u64 { self.end - self.start + 1 }
    pub fn is_empty(self) -> bool { false }
}

#[derive(Debug, Clone)]
pub struct RangeData {
    pub bytes: Bytes,
    pub is_full_object: bool,
}

#[derive(Debug, Clone)]
pub struct RemoteEntry {
    pub name: String,
    pub path: String,
    pub size: u64,
    pub mod_time: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
pub struct RemoteQuota {
    pub total_bytes: Option<u64>,
    pub used_bytes: Option<u64>,
    pub free_bytes: Option<u64>,
}

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("not found: {0}")] NotFound(String),
    #[error("auth failed: {0}")] AuthFailed(String),
    #[error("rate limited: {0}")] RateLimited(String),
    #[error("sidecar unavailable: {0}")] SidecarUnavailable(String),
    #[error("invalid path: {0}")] InvalidPath(String),
    #[error("io error: {0}")] Io(#[from] std::io::Error),
    #[error("backend error: {0}")] Backend(String),
}

/// Trait gelé dès la v0 (LocalFsBackend en v0-v1, RcloneClient dès v2).
#[async_trait]
pub trait StorageBackend: Send + Sync {
    async fn put_file(&self, account: &AccountRef, local_path: &Path, remote_path: &str) -> Result<(), StorageError>;
    async fn get_file(&self, account: &AccountRef, remote_path: &str, dest_path: &Path) -> Result<(), StorageError>;
    async fn open_stream(&self, account: &AccountRef, remote_path: &str, range: Option<ByteRange>) -> Result<BoxedByteStream, StorageError>;
    async fn get_range(&self, account: &AccountRef, remote_path: &str, range: ByteRange) -> Result<RangeData, StorageError>;
    async fn delete_file(&self, account: &AccountRef, remote_path: &str) -> Result<(), StorageError>;
    async fn list_dir(&self, account: &AccountRef, remote_dir: &str) -> Result<Vec<RemoteEntry>, StorageError>;
    async fn mkdir(&self, account: &AccountRef, remote_dir: &str) -> Result<(), StorageError>;
    async fn about(&self, account: &AccountRef) -> Result<Option<RemoteQuota>, StorageError>;
    async fn health_check(&self) -> Result<(), StorageError>;
}

/// Optional dynamic remote management trait (implemented by `RcloneClient` / mocks).
/// Kept separate from `StorageBackend` to preserve the frozen v0 trait contract.
#[async_trait]
pub trait RemoteConfigManager: Send + Sync {
    async fn config_dump(&self) -> Result<serde_json::Value, StorageError>;
    async fn config_create(&self, name: &str, remote_type: &str, parameters: serde_json::Value) -> Result<(), StorageError>;
    async fn config_update(&self, name: &str, parameters: serde_json::Value) -> Result<(), StorageError>;
    async fn config_delete(&self, name: &str) -> Result<(), StorageError>;
}

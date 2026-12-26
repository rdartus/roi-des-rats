use std::io::SeekFrom;
use std::path::{Component, Path, PathBuf};
use std::time::UNIX_EPOCH;
use async_trait::async_trait;
use bytes::Bytes;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use super::{AccountRef, BoxedByteStream, ByteRange, RangeData, RemoteEntry, RemoteQuota, StorageBackend, StorageError};

#[derive(Debug, Clone)]
pub struct LocalFsBackend {
    root: PathBuf,
}

impl LocalFsBackend {
    pub fn new(root: impl Into<PathBuf>) -> Self { Self { root: root.into() } }

    fn push_safe(base: &mut PathBuf, rel: &str) -> Result<(), StorageError> {
        let trimmed = rel.trim_start_matches('/');
        if trimmed.is_empty() { return Ok(()); }
        for comp in Path::new(trimmed).components() {
            match comp {
                Component::Normal(seg) => base.push(seg),
                Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(StorageError::InvalidPath(rel.to_owned()));
                }
            }
        }
        Ok(())
    }

    fn resolve(&self, account: &AccountRef, remote_path: &str) -> Result<PathBuf, StorageError> {
        let mut full = self.root.clone();
        Self::push_safe(&mut full, &account.rclone_remote)?;
        Self::push_safe(&mut full, &account.rclone_base_path)?;
        Self::push_safe(&mut full, remote_path)?;
        Ok(full)
    }
}

#[async_trait]
impl StorageBackend for LocalFsBackend {
    async fn put_file(&self, account: &AccountRef, local_path: &Path, remote_path: &str) -> Result<(), StorageError> {
        let dest = self.resolve(account, remote_path)?;
        let parent = dest.parent().ok_or_else(|| StorageError::InvalidPath(remote_path.to_owned()))?;
        tokio::fs::create_dir_all(parent).await?;
        let tmp = parent.join(format!(".tmp.{}", Uuid::new_v4()));
        if let Err(e) = tokio::fs::copy(local_path, &tmp).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(StorageError::Io(e));
        }
        if let Err(e) = tokio::fs::rename(&tmp, &dest).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(StorageError::Io(e));
        }
        Ok(())
    }

    async fn get_file(&self, account: &AccountRef, remote_path: &str, dest_path: &Path) -> Result<(), StorageError> {
        let src = self.resolve(account, remote_path)?;
        if let Some(p) = dest_path.parent() { tokio::fs::create_dir_all(p).await?; }
        match tokio::fs::copy(&src, dest_path).await {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(StorageError::NotFound(remote_path.to_owned())),
            Err(e) => Err(StorageError::Io(e)),
        }
    }

    async fn open_stream(&self, account: &AccountRef, remote_path: &str, range: Option<ByteRange>) -> Result<BoxedByteStream, StorageError> {
        let src = self.resolve(account, remote_path)?;
        let mut f = match File::open(&src).await {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(StorageError::NotFound(remote_path.to_owned())),
            Err(e) => return Err(StorageError::Io(e)),
        };
        if let Some(r) = range {
            f.seek(SeekFrom::Start(r.start)).await?;
            Ok(Box::pin(ReaderStream::with_capacity(f.take(r.len()), 64 * 1024)))
        } else {
            Ok(Box::pin(ReaderStream::with_capacity(f, 64 * 1024)))
        }
    }

    async fn get_range(&self, account: &AccountRef, remote_path: &str, range: ByteRange) -> Result<RangeData, StorageError> {
        let src = self.resolve(account, remote_path)?;
        let mut f = match File::open(&src).await {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(StorageError::NotFound(remote_path.to_owned())),
            Err(e) => return Err(StorageError::Io(e)),
        };
        f.seek(SeekFrom::Start(range.start)).await?;
        let len = usize::try_from(range.len()).map_err(|_| StorageError::Backend("range exceeds usize".to_owned()))?;
        let mut buf = vec![0u8; len];
        f.read_exact(&mut buf).await?;
        Ok(RangeData { bytes: Bytes::from(buf), is_full_object: false })
    }

    async fn delete_file(&self, account: &AccountRef, remote_path: &str) -> Result<(), StorageError> {
        let target = self.resolve(account, remote_path)?;
        match tokio::fs::remove_file(&target).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(StorageError::Io(e)),
        }
    }

    async fn list_dir(&self, account: &AccountRef, remote_dir: &str) -> Result<Vec<RemoteEntry>, StorageError> {
        let dir = self.resolve(account, remote_dir)?;
        let mut rd = match tokio::fs::read_dir(&dir).await {
            Ok(rd) => rd,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(StorageError::NotFound(remote_dir.to_owned())),
            Err(e) => return Err(StorageError::Io(e)),
        };
        let prefix = remote_dir.trim_matches('/');
        let mut out = Vec::new();
        while let Some(entry) = rd.next_entry().await? {
            let meta = entry.metadata().await?;
            if !meta.is_file() { continue; }
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(".tmp.") { continue; }
            let path = if prefix.is_empty() { name.clone() } else { format!("{prefix}/{name}") };
            let mod_time = meta.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map(|d| d.as_secs() as i64);
            out.push(RemoteEntry { name, path, size: meta.len(), mod_time });
        }
        Ok(out)
    }

    async fn mkdir(&self, account: &AccountRef, remote_dir: &str) -> Result<(), StorageError> {
        tokio::fs::create_dir_all(self.resolve(account, remote_dir)?).await?;
        Ok(())
    }

    async fn about(&self, _account: &AccountRef) -> Result<Option<RemoteQuota>, StorageError> { Ok(None) }

    async fn health_check(&self) -> Result<(), StorageError> {
        tokio::fs::create_dir_all(&self.root).await?;
        Ok(())
    }
}

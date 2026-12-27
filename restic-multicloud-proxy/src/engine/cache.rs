use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::UNIX_EPOCH;

use anyhow::Context;
use uuid::Uuid;

use crate::error::{ProxyError, ProxyResult};

#[derive(Default)]
struct LruIndex {
    clock: u64,
    total_bytes: u64,
    entries: HashMap<String, (u64, u64)>,
    order: BTreeMap<(u64, String), u64>,
}

impl LruIndex {
    fn next_tick(&mut self) -> u64 {
        self.clock = self.clock.saturating_add(1);
        self.clock
    }

    fn touch(&mut self, key: &str) {
        if let Some((old_tick, size)) = self.entries.get(key).copied() {
            self.order.remove(&(old_tick, key.to_owned()));
            let tick = self.next_tick();
            self.entries.insert(key.to_owned(), (tick, size));
            self.order.insert((tick, key.to_owned()), size);
        }
    }

    fn insert(&mut self, key: String, size: u64, max_bytes: u64) -> Vec<String> {
        if let Some((old_tick, old_size)) = self.entries.remove(&key) {
            self.order.remove(&(old_tick, key.clone()));
            self.total_bytes = self.total_bytes.saturating_sub(old_size);
        }
        let tick = self.next_tick();
        self.entries.insert(key.clone(), (tick, size));
        self.order.insert((tick, key.clone()), size);
        self.total_bytes = self.total_bytes.saturating_add(size);

        let mut evicted = Vec::new();
        while self.total_bytes > max_bytes && self.entries.len() > 1 {
            let Some(((oldest_tick, oldest_key), oldest_size)) = self.order.first_key_value().map(|(k, v)| (k.clone(), *v)) else {
                break;
            };
            if oldest_key == key && self.entries.len() == 1 {
                break;
            }
            self.order.remove(&(oldest_tick, oldest_key.clone()));
            self.entries.remove(&oldest_key);
            self.total_bytes = self.total_bytes.saturating_sub(oldest_size);
            evicted.push(oldest_key);
        }
        evicted
    }

    fn remove(&mut self, key: &str) -> bool {
        if let Some((tick, size)) = self.entries.remove(key) {
            self.order.remove(&(tick, key.to_owned()));
            self.total_bytes = self.total_bytes.saturating_sub(size);
            true
        } else {
            false
        }
    }
}

pub struct DiskLruCache {
    lru_dir: PathBuf,
    max_bytes: u64,
    index: Mutex<LruIndex>,
}

impl DiskLruCache {
    pub fn open(lru_dir: PathBuf, max_bytes: u64) -> anyhow::Result<Self> {
        let cache = Self { lru_dir, max_bytes, index: Mutex::new(LruIndex::default()) };
        let _ = cache.reindex()?;
        Ok(cache)
    }

    /// Scans `lru_dir`, removes stale `.tmp.*` files, rebuilds the in-memory LRU index ordered by mtime,
    /// evicts oldest entries if exceeding `max_bytes`, and returns `(file_count, total_bytes)`.
    pub fn reindex(&self) -> anyhow::Result<(usize, u64)> {
        std::fs::create_dir_all(&self.lru_dir)
            .with_context(|| format!("create lru dir {}", self.lru_dir.display()))?;

        let mut discovered: Vec<(u128, String, u64)> = Vec::new();
        for entry in std::fs::read_dir(&self.lru_dir)? {
            let entry = entry?;
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(".tmp.") {
                let _ = std::fs::remove_file(&path);
                continue;
            }
            if !path.is_dir() || name.len() != 2 || !name.bytes().all(|b| b.is_ascii_hexdigit()) {
                continue;
            }
            for sub in std::fs::read_dir(&path)? {
                let sub = sub?;
                let sp = sub.path();
                let sname = sub.file_name().to_string_lossy().into_owned();
                if sname.starts_with(".tmp.") {
                    let _ = std::fs::remove_file(&sp);
                    continue;
                }
                if !is_valid_key(&sname) || !sp.is_file() {
                    continue;
                }
                let meta = sub.metadata()?;
                let mtime = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                discovered.push((mtime, sname, meta.len()));
            }
        }
        discovered.sort_by_key(|(mtime, key, _)| (*mtime, key.clone()));

        let mut index = LruIndex::default();
        let mut evicted_keys = Vec::new();
        for (_, key, size) in discovered {
            let tick = index.next_tick();
            index.entries.insert(key.clone(), (tick, size));
            index.order.insert((tick, key), size);
            index.total_bytes = index.total_bytes.saturating_add(size);
        }
        while index.total_bytes > self.max_bytes {
            let Some(((oldest_tick, oldest_key), oldest_size)) = index.order.first_key_value().map(|(k, v)| (k.clone(), *v)) else {
                break;
            };
            index.order.remove(&(oldest_tick, oldest_key.clone()));
            index.entries.remove(&oldest_key);
            index.total_bytes = index.total_bytes.saturating_sub(oldest_size);
            evicted_keys.push(oldest_key);
        }

        let count = index.entries.len();
        let total = index.total_bytes;
        *self.index.lock().unwrap_or_else(|e| e.into_inner()) = index;
        for k in evicted_keys {
            let _ = std::fs::remove_file(self.key_path_unchecked(&k));
        }
        Ok((count, total))
    }

    pub fn lru_dir(&self) -> &Path {
        &self.lru_dir
    }

    pub fn total_bytes(&self) -> u64 {
        self.index.lock().unwrap_or_else(|e| e.into_inner()).total_bytes
    }

    pub fn len(&self) -> usize {
        self.index.lock().unwrap_or_else(|e| e.into_inner()).entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get_path(&self, sha256: &str) -> Option<PathBuf> {
        if !is_valid_key(sha256) {
            return None;
        }
        let path = self.key_path_unchecked(sha256);
        let in_index = {
            let guard = self.index.lock().unwrap_or_else(|e| e.into_inner());
            guard.entries.contains_key(sha256)
        };
        if !in_index {
            return None;
        }
        if !path.is_file() {
            let mut guard = self.index.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(sha256);
            return None;
        }
        let mut guard = self.index.lock().unwrap_or_else(|e| e.into_inner());
        guard.touch(sha256);
        Some(path)
    }

    pub async fn put_bytes(&self, sha256: &str, data: &[u8]) -> ProxyResult<PathBuf> {
        if !is_valid_key(sha256) {
            return Err(ProxyError::BadRequest("invalid cache key".to_owned()));
        }
        if self.max_bytes == 0 || data.len() as u64 > self.max_bytes {
            return Err(ProxyError::PayloadTooLarge(self.max_bytes));
        }
        let dest = self.key_path_unchecked(sha256);
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let tmp = self.lru_dir.join(format!(".tmp.{}", Uuid::new_v4()));
        if let Err(e) = tokio::fs::write(&tmp, data).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(ProxyError::Io(e));
        }
        if let Err(e) = tokio::fs::rename(&tmp, &dest).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(ProxyError::Io(e));
        }
        let evicted = {
            let mut guard = self.index.lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(sha256.to_owned(), data.len() as u64, self.max_bytes)
        };
        self.delete_evicted(evicted).await;
        Ok(dest)
    }

    pub async fn put_from_file(&self, sha256: &str, src: &Path) -> ProxyResult<PathBuf> {
        if !is_valid_key(sha256) {
            return Err(ProxyError::BadRequest("invalid cache key".to_owned()));
        }
        let size = tokio::fs::metadata(src).await?.len();
        if self.max_bytes == 0 || size > self.max_bytes {
            return Err(ProxyError::PayloadTooLarge(self.max_bytes));
        }
        let dest = self.key_path_unchecked(sha256);
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let tmp = self.lru_dir.join(format!(".tmp.{}", Uuid::new_v4()));
        if let Err(e) = tokio::fs::copy(src, &tmp).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(ProxyError::Io(e));
        }
        if let Err(e) = tokio::fs::rename(&tmp, &dest).await {
            let _ = tokio::fs::remove_file(&tmp).await;
            return Err(ProxyError::Io(e));
        }
        let evicted = {
            let mut guard = self.index.lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(sha256.to_owned(), size, self.max_bytes)
        };
        self.delete_evicted(evicted).await;
        Ok(dest)
    }

    pub async fn remove(&self, sha256: &str) {
        if !is_valid_key(sha256) {
            return;
        }
        {
            let mut guard = self.index.lock().unwrap_or_else(|e| e.into_inner());
            guard.remove(sha256);
        }
        let _ = tokio::fs::remove_file(self.key_path_unchecked(sha256)).await;
    }

    fn key_path_unchecked(&self, sha256: &str) -> PathBuf {
        self.lru_dir.join(&sha256[..2]).join(sha256)
    }

    async fn delete_evicted(&self, keys: Vec<String>) {
        for k in keys {
            let _ = tokio::fs::remove_file(self.key_path_unchecked(&k)).await;
        }
    }
}

fn is_valid_key(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use tempfile::TempDir;

    fn key_of(data: &[u8]) -> String {
        hex::encode(Sha256::digest(data))
    }

    #[tokio::test]
    async fn atomic_write_lru_eviction_and_reopen_reindex() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("lru");
        let cache = DiskLruCache::open(cache_dir.clone(), 25).unwrap();

        let d1 = b"1111111111".to_vec(); // 10B
        let d2 = b"2222222222".to_vec(); // 10B
        let d3 = b"3333333333".to_vec(); // 10B
        let (k1, k2, k3) = (key_of(&d1), key_of(&d2), key_of(&d3));

        let p1 = cache.put_bytes(&k1, &d1).await.unwrap();
        assert_eq!(std::fs::read(&p1).unwrap(), d1);
        cache.put_bytes(&k2, &d2).await.unwrap();
        assert_eq!(cache.total_bytes(), 20);

        // Touch k1 so k2 becomes oldest and gets evicted when k3 arrives.
        assert!(cache.get_path(&k1).is_some());
        cache.put_bytes(&k3, &d3).await.unwrap();
        assert_eq!(cache.total_bytes(), 20);
        assert!(cache.get_path(&k1).is_some());
        assert!(cache.get_path(&k2).is_none());
        assert!(cache.get_path(&k3).is_some());

        // Write a stale .tmp file and reopen -> must clean .tmp and reindex k1 + k3.
        std::fs::write(cache_dir.join(".tmp.stale"), b"garbage").unwrap();
        let reopened = DiskLruCache::open(cache_dir.clone(), 25).unwrap();
        assert!(!cache_dir.join(".tmp.stale").exists());
        assert_eq!(reopened.len(), 2);
        assert_eq!(reopened.total_bytes(), 20);
        assert!(reopened.get_path(&k1).is_some());
        assert!(reopened.get_path(&k3).is_some());
    }
}

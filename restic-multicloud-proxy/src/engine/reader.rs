use std::collections::{BTreeMap, HashMap};
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_stream::stream;
use axum::body::Body;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use futures_util::StreamExt;
use futures_util::future::join_all;
use moka::sync::Cache;
use sha2::{Digest, Sha256};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::broadcast;
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use crate::api::range::{ShardSlice, map_range_to_shards};
use crate::db::sqlite::{Database, ObjectRow, ShardWithAccountRow, unix_now};
use crate::engine::cache::DiskLruCache;
use crate::engine::codec::RsCodec;
use crate::engine::quotas::{QuotaPolicy, UsageDelta, is_read_hard_blocked, read_quota_ratio, record_usage};
use crate::error::{ProxyError, ProxyResult};
use crate::storage::{ByteRange, StorageBackend};

type FetchResult = Result<PathBuf, String>;

struct TempFileGuard(PathBuf);
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

pub struct ObjectReader {
    db: Database,
    storage: Arc<dyn StorageBackend>,
    codec: RsCodec,
    cache: Arc<DiskLruCache>,
    staging_dir: PathBuf,
    range_direct_threshold_bytes: u64,
    quota_policy: QuotaPolicy,
    recent_direct_ranges: Cache<(i64, u64, u64), ()>,
    in_flight_fetches: Arc<DashMap<String, broadcast::Sender<FetchResult>>>,
}

impl ObjectReader {
    pub fn new(
        db: Database,
        storage: Arc<dyn StorageBackend>,
        codec: RsCodec,
        cache: Arc<DiskLruCache>,
        staging_dir: PathBuf,
        range_direct_threshold_bytes: u64,
        quota_policy: QuotaPolicy,
    ) -> Self {
        let recent_direct_ranges = Cache::builder()
            .max_capacity(10_000)
            .time_to_live(Duration::from_secs(60))
            .build();
        Self {
            db,
            storage,
            codec,
            cache,
            staging_dir,
            range_direct_threshold_bytes,
            quota_policy,
            recent_direct_ranges,
            in_flight_fetches: Arc::new(DashMap::new()),
        }
    }

    pub fn in_flight_count(&self) -> usize {
        self.in_flight_fetches.len()
    }

    pub async fn read_object(&self, obj: &ObjectRow, range: Option<ByteRange>) -> ProxyResult<Body> {
        if obj.size_bytes == 0 {
            return Ok(Body::empty());
        }
        let shards = self.db.list_present_shards(obj.id).await?;
        if shards.is_empty() {
            return Err(ProxyError::NotFound);
        }

        if obj.storage_mode == "MIRROR" {
            self.read_mirror(&shards, range).await
        } else {
            self.read_rs(obj, &shards, range).await
        }
    }

    async fn read_mirror(&self, shards: &[ShardWithAccountRow], range: Option<ByteRange>) -> ProxyResult<Body> {
        let ordered_shards = self.prioritize_read_shards(shards).await;
        if ordered_shards.is_empty() {
            return Err(ProxyError::ServiceUnavailable(
                "all mirror replicas are blocked by egress quota".to_owned(),
            ));
        }
        let mut last_err = None;
        for shard in ordered_shards {
            for attempt in 0..2 {
                let path = match self.fetch_shard_to_lru(shard).await {
                    Ok(p) => p,
                    Err(e) => {
                        tracing::warn!(shard_id = shard.shard_id, remote = %shard.remote_path, error = %e, "mirror replica fetch failed");
                        last_err = Some(e);
                        break;
                    }
                };
                match File::open(&path).await {
                    Ok(mut f) => {
                        if let Some(r) = range {
                            f.seek(SeekFrom::Start(r.start)).await?;
                            return Ok(Body::from_stream(ReaderStream::with_capacity(f.take(r.len()), 64 * 1024)));
                        }
                        return Ok(Body::from_stream(ReaderStream::with_capacity(f, 64 * 1024)));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound && attempt == 0 => {
                        // Evicted concurrently right before open; retry fetch once.
                        continue;
                    }
                    Err(e) => {
                        last_err = Some(e.to_string());
                        break;
                    }
                }
            }
        }
        Err(ProxyError::ServiceUnavailable(format!(
            "all mirror replicas failed: {}",
            last_err.unwrap_or_else(|| "unknown error".to_owned())
        )))
    }

    async fn prioritize_read_shards<'a>(&self, shards: &'a [ShardWithAccountRow]) -> Vec<&'a ShardWithAccountRow> {
        if self.quota_policy.emergency_restore_mode {
            return shards.iter().collect();
        }
        let acct_ids: Vec<String> = shards.iter().map(|s| s.account_id.clone()).collect();
        let Ok(usage_map) = self.db.list_accounts_usage_map(&acct_ids).await else {
            return shards.iter().collect();
        };
        let mut eligible: Vec<(&ShardWithAccountRow, bool, f64)> = Vec::new();
        for s in shards {
            if self.cache.get_path(&s.sha256).is_some() {
                eligible.push((s, false, 0.0));
                continue;
            }
            if let Some(c) = usage_map.get(&s.account_id) {
                if is_read_hard_blocked(c, s.size_bytes, &self.quota_policy) {
                    tracing::warn!(account_id = %s.account_id, shard_id = s.shard_id, "skipping shard read due to egress hard quota");
                    continue;
                }
                let ratio = read_quota_ratio(c, s.size_bytes);
                let above_soft = ratio >= self.quota_policy.soft_limit_ratio;
                eligible.push((s, above_soft, ratio));
            } else {
                eligible.push((s, false, 0.0));
            }
        }
        eligible.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.total_cmp(&b.2)));
        eligible.into_iter().map(|(s, _, _)| s).collect()
    }

    async fn read_rs(
        &self,
        obj: &ObjectRow,
        shards: &[ShardWithAccountRow],
        range: Option<ByteRange>,
    ) -> ProxyResult<Body> {
        let k = usize::try_from(obj.rs_k).map_err(|_| ProxyError::Internal("invalid rs_k".to_owned()))?;
        let m = usize::try_from(obj.rs_m).map_err(|_| ProxyError::Internal("invalid rs_m".to_owned()))?;
        let shard_size = u64::try_from(obj.shard_size_bytes)
            .map_err(|_| ProxyError::Internal("invalid shard_size_bytes".to_owned()))?;
        let total = obj.size_bytes as u64;
        let eff_range = range.unwrap_or(ByteRange { start: 0, end: total - 1 });
        let slices = map_range_to_shards(eff_range, shard_size, k)
            .map_err(|_| ProxyError::RangeNotSatisfiable(total))?;

        let data_by_idx: HashMap<usize, &ShardWithAccountRow> = shards
            .iter()
            .filter(|s| s.shard_role == "DATA")
            .filter_map(|s| usize::try_from(s.shard_index).ok().map(|idx| (idx, s)))
            .collect();

        // Hybrid Range path: for small explicit Ranges (< threshold) not yet cached in LRU,
        // try direct HTTP Range unless the exact same Range was retried within 60s (bitrot escalation).
        let all_data_present = slices.iter().all(|sl| data_by_idx.contains_key(&sl.shard_index));
        let usage_map = if self.quota_policy.emergency_restore_mode {
            None
        } else {
            let ids: Vec<String> = shards.iter().map(|s| s.account_id.clone()).collect();
            self.db.list_accounts_usage_map(&ids).await.ok()
        };
        let fast_data_allowed = all_data_present
            && slices.iter().all(|sl| {
                let sh = data_by_idx[&sl.shard_index];
                if self.cache.get_path(&sh.sha256).is_some() {
                    return true;
                }
                match &usage_map {
                    Some(m) => m
                        .get(&sh.account_id)
                        .is_none_or(|c| !is_read_hard_blocked(c, sl.len() as i64, &self.quota_policy)),
                    None => true,
                }
            });

        if range.is_some()
            && eff_range.len() < self.range_direct_threshold_bytes
            && fast_data_allowed
        {
            let range_key = (obj.id, eff_range.start, eff_range.end);
            let cached_paths: Vec<Option<PathBuf>> = slices
                .iter()
                .map(|sl| self.cache.get_path(&data_by_idx[&sl.shard_index].sha256))
                .collect();
            let all_cached = cached_paths.iter().all(Option::is_some);
            if !all_cached {
                if self.recent_direct_ranges.contains_key(&range_key) {
                    self.recent_direct_ranges.invalidate(&range_key);
                    tracing::warn!(
                        object_id = obj.id,
                        start = eff_range.start,
                        end = eff_range.end,
                        "range retried within 60s; escalating to full-shard SHA-256 verification and RS reconstruction"
                    );
                    return self.read_rs_degraded(obj, shards, k, m, shard_size as usize, &slices).await;
                }
                if let Some(bytes) = self.try_direct_range(&data_by_idx, &slices, &cached_paths).await {
                    self.recent_direct_ranges.insert(range_key, ());
                    return Ok(Body::from(bytes));
                }
            }
        }

        // Fast path: all required data shards present, verified, and readable from LRU.
        if fast_data_allowed {
            let fetch_futs = slices.iter().map(|sl| {
                let sh = data_by_idx[&sl.shard_index];
                self.fetch_shard_to_lru(sh)
            });
            let results = join_all(fetch_futs).await;
            if results.iter().all(Result::is_ok) {
                let mut open_files: Vec<(File, ShardSlice)> = Vec::with_capacity(slices.len());
                let mut all_opened = true;
                for (sl, res) in slices.iter().zip(results) {
                    let path = res.unwrap();
                    match File::open(&path).await {
                        Ok(mut f) => {
                            if f.seek(SeekFrom::Start(sl.local_start)).await.is_ok() {
                                open_files.push((f, *sl));
                            } else {
                                all_opened = false;
                                break;
                            }
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            // Evicted mid-open; fall through to degraded/refetch path.
                            all_opened = false;
                            break;
                        }
                        Err(e) => return Err(ProxyError::Io(e)),
                    }
                }
                if all_opened {
                    let s = stream! {
                        'outer: for (f, sl) in open_files {
                            let mut reader = ReaderStream::with_capacity(f.take(sl.len()), 64 * 1024);
                            while let Some(chunk) = reader.next().await {
                                match chunk {
                                    Ok(b) => yield Ok::<_, std::io::Error>(b),
                                    Err(e) => {
                                        yield Err(e);
                                        break 'outer;
                                    }
                                }
                            }
                        }
                    };
                    return Ok(Body::from_stream(s));
                }
            }
        }

        // Degraded RS path: fetch all surviving verified data + parity shards and reconstruct.
        self.read_rs_degraded(obj, shards, k, m, shard_size as usize, &slices).await
    }

    async fn try_direct_range(
        &self,
        data_by_idx: &HashMap<usize, &ShardWithAccountRow>,
        slices: &[ShardSlice],
        cached_paths: &[Option<PathBuf>],
    ) -> Option<Vec<u8>> {
        let total_len: usize = slices.iter().map(|sl| sl.len() as usize).sum();
        let mut out = Vec::with_capacity(total_len);
        for (sl, maybe_path) in slices.iter().zip(cached_paths) {
            if let Some(path) = maybe_path {
                let mut f = File::open(path).await.ok()?;
                f.seek(SeekFrom::Start(sl.local_start)).await.ok()?;
                let mut buf = vec![0u8; sl.len() as usize];
                f.read_exact(&mut buf).await.ok()?;
                out.extend_from_slice(&buf);
                continue;
            }
            let sh = data_by_idx[&sl.shard_index];
            let sub_range = ByteRange { start: sl.local_start, end: sl.local_end };
            let rdata = match self.storage.get_range(&sh.account_ref(), &sh.remote_path, sub_range).await {
                Ok(d) => d,
                Err(e) => {
                    tracing::debug!(remote = %sh.remote_path, error = %e, "direct hybrid range failed; falling back");
                    return None;
                }
            };
            let dl_len = rdata.bytes.len() as i64;
            let _ = record_usage(
                &self.db,
                &sh.account_id,
                sh.quota_reset_day,
                unix_now(),
                UsageDelta { bytes_uploaded: 0, bytes_downloaded: dl_len, ops_class_a: 0, ops_class_b: 1 },
            )
            .await;
            if rdata.is_full_object {
                if rdata.bytes.len() as u64 != sh.size_bytes as u64 {
                    tracing::warn!(remote = %sh.remote_path, "200 OK full shard size mismatch during hybrid range");
                    return None;
                }
                let actual_sha = hex::encode(Sha256::digest(&rdata.bytes));
                if actual_sha != sh.sha256 {
                    tracing::warn!(remote = %sh.remote_path, "200 OK full shard SHA-256 mismatch during hybrid range");
                    return None;
                }
                let _ = self.cache.put_bytes(&sh.sha256, &rdata.bytes).await;
                let (s, e) = (sl.local_start as usize, sl.local_end as usize);
                if e >= rdata.bytes.len() || s > e {
                    return None;
                }
                out.extend_from_slice(&rdata.bytes[s..=e]);
            } else {
                if rdata.bytes.len() as u64 != sl.len() {
                    tracing::warn!(remote = %sh.remote_path, "direct range length mismatch");
                    return None;
                }
                out.extend_from_slice(&rdata.bytes);
            }
        }
        Some(out)
    }

    async fn read_rs_degraded(
        &self,
        obj: &ObjectRow,
        shards: &[ShardWithAccountRow],
        k: usize,
        m: usize,
        shard_size: usize,
        slices: &[ShardSlice],
    ) -> ProxyResult<Body> {
        let candidate_shards = self.prioritize_read_shards(shards).await;
        let fetch_futs = candidate_shards.iter().copied().map(|s| async move {
            let res = self.fetch_shard_to_lru(s).await;
            (s, res)
        });
        let fetched = join_all(fetch_futs).await;

        let mut surviving_data: Vec<(usize, Vec<u8>)> = Vec::new();
        let mut surviving_parity: Vec<(usize, Vec<u8>)> = Vec::new();
        let mut expected_data_hashes: BTreeMap<usize, &str> = BTreeMap::new();

        for s in shards {
            if s.shard_role == "DATA" && let Ok(idx) = usize::try_from(s.shard_index) {
                expected_data_hashes.insert(idx, s.sha256.as_str());
            }
        }

        for (s, res) in fetched {
            let path = match res {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(
                        object_id = obj.id,
                        shard_index = s.shard_index,
                        role = %s.shard_role,
                        error = %e,
                        "shard unavailable during degraded RS read"
                    );
                    continue;
                }
            };
            let bytes = match read_verified_shard_file(&path, shard_size, &s.sha256).await {
                Ok(b) => b,
                Err(e) => {
                    tracing::warn!(shard_index = s.shard_index, error = %e, "cached shard verification failed");
                    self.cache.remove(&s.sha256).await;
                    continue;
                }
            };
            let Ok(idx) = usize::try_from(s.shard_index) else { continue; };
            match s.shard_role.as_str() {
                "DATA" if idx < k => surviving_data.push((idx, bytes)),
                "PARITY" if idx >= k && (idx - k) < m => surviving_parity.push((idx - k, bytes)),
                _ => {}
            }
        }

        if surviving_data.len() + surviving_parity.len() < k {
            return Err(ProxyError::ServiceUnavailable(format!(
                "insufficient surviving shards for object {}: have {}, need {}",
                obj.id,
                surviving_data.len() + surviving_parity.len(),
                k
            )));
        }

        let reconstructed = self
            .codec
            .reconstruct_data_shards(k, m, shard_size, surviving_data, surviving_parity)
            .await
            .map_err(|e| ProxyError::ServiceUnavailable(format!("RS reconstruction failed: {e}")))?;

        // Verify reconstructed full object SHA-256 across exact unpadded object length.
        let total = obj.size_bytes as usize;
        let mut hasher = Sha256::new();
        let mut remaining = total;
        for data_shard in &reconstructed {
            if remaining == 0 {
                break;
            }
            let take = remaining.min(data_shard.len());
            hasher.update(&data_shard[..take]);
            remaining -= take;
        }
        let actual_obj_sha = hex::encode(hasher.finalize());
        if actual_obj_sha != obj.sha256 {
            return Err(ProxyError::ServiceUnavailable(format!(
                "reconstructed object checksum mismatch: expected {}, got {actual_obj_sha}",
                obj.sha256
            )));
        }

        // Verify reconstructed shard hashes (when known) and populate LRU cache for subsequent Range reads.
        for (i, data_shard) in reconstructed.iter().enumerate() {
            let shard_sha = hex::encode(Sha256::digest(data_shard));
            if let Some(&expected_sha) = expected_data_hashes.get(&i) && shard_sha != expected_sha {
                tracing::warn!(object_id = obj.id, shard_index = i, "reconstructed shard hash mismatch with DB");
                continue;
            }
            let _ = self.cache.put_bytes(&shard_sha, data_shard).await;
        }

        let out_cap: usize = slices.iter().map(|sl| sl.len() as usize).sum();
        let mut out = Vec::with_capacity(out_cap);
        for sl in slices {
            let buf = &reconstructed[sl.shard_index];
            out.extend_from_slice(&buf[sl.local_start as usize..=sl.local_end as usize]);
        }
        Ok(Body::from(out))
    }

    pub async fn fetch_shard_to_lru(&self, shard: &ShardWithAccountRow) -> FetchResult {
        if let Some(p) = self.cache.get_path(&shard.sha256) {
            return Ok(p);
        }

        let mut rx = match self.in_flight_fetches.entry(shard.sha256.clone()) {
            Entry::Occupied(occ) => occ.get().subscribe(),
            Entry::Vacant(vac) => {
                // Re-check cache while holding the map shard lock to close completion races.
                if let Some(p) = self.cache.get_path(&shard.sha256) {
                    return Ok(p);
                }
                let (tx, rx) = broadcast::channel::<FetchResult>(1);
                vac.insert(tx.clone());

                let in_flight = Arc::clone(&self.in_flight_fetches);
                let db = self.db.clone();
                let storage = Arc::clone(&self.storage);
                let cache = Arc::clone(&self.cache);
                let staging_dir = self.staging_dir.clone();
                let key = shard.sha256.clone();
                let expected_size = shard.size_bytes as u64;
                let account_id = shard.account_id.clone();
                let quota_reset_day = shard.quota_reset_day;
                let account_ref = shard.account_ref();
                let remote_path = shard.remote_path.clone();

                // Detached task: cancelling one client never cancels the shared download,
                // and scopeguard guarantees the DashMap entry is always removed.
                tokio::spawn(async move {
                    let _cleanup = scopeguard::guard((in_flight, key.clone()), |(m, k)| {
                        m.remove(&k);
                    });

                    let result = async {
                        tokio::fs::create_dir_all(&staging_dir)
                            .await
                            .map_err(|e| format!("create staging dir: {e}"))?;
                        let tmp_path = staging_dir.join(format!("fetch-{}.part", Uuid::new_v4()));
                        let _tmp_guard = TempFileGuard(tmp_path.clone());

                        storage
                            .get_file(&account_ref, &remote_path, &tmp_path)
                            .await
                            .map_err(|e| e.to_string())?;

                        let _ = record_usage(
                            &db,
                            &account_id,
                            quota_reset_day,
                            unix_now(),
                            UsageDelta {
                                bytes_uploaded: 0,
                                bytes_downloaded: expected_size as i64,
                                ops_class_a: 0,
                                ops_class_b: 1,
                            },
                        )
                        .await;

                        verify_file_size_and_sha256(&tmp_path, expected_size, &key).await?;

                        cache
                            .put_from_file(&key, &tmp_path)
                            .await
                            .map_err(|e| e.to_string())
                    }
                    .await;

                    let _ = tx.send(result);
                });

                rx
            }
        };

        match rx.recv().await {
            Ok(res) => res,
            Err(_) => {
                // Sender dropped right after finishing; try cache once more.
                self.cache
                    .get_path(&shard.sha256)
                    .ok_or_else(|| "singleflight fetch dropped unexpectedly".to_owned())
            }
        }
    }
}

async fn verify_file_size_and_sha256(path: &Path, expected_size: u64, expected_sha256: &str) -> Result<(), String> {
    let mut f = File::open(path).await.map_err(|e| format!("open fetched shard: {e}"))?;
    let mut hasher = Sha256::new();
    let mut total = 0u64;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf).await.map_err(|e| format!("read fetched shard: {e}"))?;
        if n == 0 {
            break;
        }
        total = total.saturating_add(n as u64);
        hasher.update(&buf[..n]);
    }
    if total != expected_size {
        return Err(format!("shard size mismatch: expected {expected_size}, got {total}"));
    }
    let actual_sha = hex::encode(hasher.finalize());
    if actual_sha != expected_sha256 {
        return Err(format!("shard checksum mismatch: expected {expected_sha256}, got {actual_sha}"));
    }
    Ok(())
}

async fn read_verified_shard_file(path: &Path, expected_size: usize, expected_sha256: &str) -> Result<Vec<u8>, String> {
    let data = tokio::fs::read(path).await.map_err(|e| format!("read cached shard: {e}"))?;
    if data.len() != expected_size {
        return Err(format!("cached shard size mismatch: expected {expected_size}, got {}", data.len()));
    }
    let actual = hex::encode(Sha256::digest(&data));
    if actual != expected_sha256 {
        return Err(format!("cached shard checksum mismatch: expected {expected_sha256}, got {actual}"));
    }
    Ok(data)
}

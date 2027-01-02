use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use reed_solomon_simd::{ReedSolomonDecoder, ReedSolomonEncoder};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::Semaphore;

#[derive(Debug, Error)]
pub enum CodecError {
    #[error("invalid Reed-Solomon parameters: {0}")]
    InvalidParams(String),
    #[error("insufficient shards for reconstruction: need {needed}, have {available}")]
    InsufficientShards { needed: usize, available: usize },
    #[error("invalid shard size: {0}")]
    InvalidShardSize(String),
    #[error("reed-solomon error: {0}")]
    ReedSolomon(String),
    #[error("RS semaphore closed")]
    SemaphoreClosed,
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("task join error: {0}")]
    Join(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardRole {
    Data,
    Parity,
    Replica,
}

impl ShardRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Data => "DATA",
            Self::Parity => "PARITY",
            Self::Replica => "REPLICA",
        }
    }
}

#[derive(Debug, Clone)]
pub struct EncodedShard {
    pub index: usize,
    pub role: ShardRole,
    pub local_path: PathBuf,
    pub sha256: String,
    pub size_bytes: u64,
}

/// Computes the systematic RS shard length (strictly positive and even for `reed-solomon-simd`).
pub fn compute_shard_size(object_size: u64, k: usize) -> Result<usize, CodecError> {
    if k == 0 {
        return Err(CodecError::InvalidParams("k must be >= 1".to_owned()));
    }
    if object_size == 0 {
        return Ok(2);
    }
    let raw = object_size.div_ceil(k as u64);
    let even = if raw.is_multiple_of(2) { raw } else { raw + 1 };
    usize::try_from(even).map_err(|_| CodecError::InvalidShardSize(format!("shard size {even} exceeds usize")))
}

#[derive(Clone)]
pub struct RsCodec {
    semaphore: Arc<Semaphore>,
}

impl RsCodec {
    pub fn new(max_concurrent_rs_ops: usize) -> Self {
        Self { semaphore: Arc::new(Semaphore::new(max_concurrent_rs_ops.max(1))) }
    }

    pub fn semaphore(&self) -> Arc<Semaphore> {
        Arc::clone(&self.semaphore)
    }

    pub async fn encode_file_to_shards(
        &self,
        raw_path: &Path,
        object_size: u64,
        k: usize,
        m: usize,
        out_dir: &Path,
    ) -> Result<(usize, Vec<EncodedShard>), CodecError> {
        if k == 0 {
            return Err(CodecError::InvalidParams("k must be >= 1".to_owned()));
        }
        let permit = self.semaphore.clone().acquire_owned().await.map_err(|_| CodecError::SemaphoreClosed)?;
        let raw_path = raw_path.to_path_buf();
        let out_dir = out_dir.to_path_buf();

        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let shard_size = compute_shard_size(object_size, k)?;
            std::fs::create_dir_all(&out_dir)?;

            let mut f = File::open(&raw_path)?;
            let mut data_shards = Vec::with_capacity(k);
            let mut total_read = 0u64;
            for _ in 0..k {
                let mut buf = vec![0u8; shard_size];
                let mut filled = 0usize;
                while filled < shard_size {
                    let n = f.read(&mut buf[filled..])?;
                    if n == 0 {
                        break;
                    }
                    filled += n;
                }
                total_read = total_read.saturating_add(filled as u64);
                data_shards.push(buf);
            }
            if total_read != object_size {
                return Err(CodecError::InvalidShardSize(format!(
                    "read {total_read} bytes from raw file, expected {object_size}"
                )));
            }

            let parity_shards: Vec<Vec<u8>> = if m > 0 {
                let mut encoder = ReedSolomonEncoder::new(k, m, shard_size)
                    .map_err(|e| CodecError::ReedSolomon(e.to_string()))?;
                for shard in &data_shards {
                    encoder.add_original_shard(shard).map_err(|e| CodecError::ReedSolomon(e.to_string()))?;
                }
                let result = encoder.encode().map_err(|e| CodecError::ReedSolomon(e.to_string()))?;
                result.recovery_iter().map(|s| s.to_vec()).collect()
            } else {
                Vec::new()
            };

            let mut out = Vec::with_capacity(k + m);
            for (i, bytes) in data_shards.into_iter().enumerate() {
                out.push(write_encoded_shard(&out_dir, i, ShardRole::Data, &bytes)?);
            }
            for (j, bytes) in parity_shards.into_iter().enumerate() {
                out.push(write_encoded_shard(&out_dir, k + j, ShardRole::Parity, &bytes)?);
            }
            Ok((shard_size, out))
        })
        .await
        .map_err(|e| CodecError::Join(e.to_string()))?
    }

    /// Pass 1: reconstructs all `k` data shards (`0..k`) from surviving data and parity shards.
    /// Parity indices are recovery indices in `0..m` (i.e. `global_shard_index - k`).
    pub async fn reconstruct_data_shards(
        &self,
        k: usize,
        m: usize,
        shard_size: usize,
        surviving_data: Vec<(usize, Vec<u8>)>,
        surviving_parity: Vec<(usize, Vec<u8>)>,
    ) -> Result<Vec<Vec<u8>>, CodecError> {
        let (data_map, parity_map) = validate_and_dedup(k, m, shard_size, surviving_data, surviving_parity)?;
        if data_map.len() == k {
            return Ok((0..k).map(|i| data_map[&i].clone()).collect());
        }
        let permit = self.semaphore.clone().acquire_owned().await.map_err(|_| CodecError::SemaphoreClosed)?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            decode_pass1(k, m, shard_size, &data_map, &parity_map)
        })
        .await
        .map_err(|e| CodecError::Join(e.to_string()))?
    }

    /// Pass 1 + Pass 2: reconstructs missing data shards `0..k`, then re-encodes all parity shards `k..k+m` if any are missing.
    pub async fn reconstruct_all_shards(
        &self,
        k: usize,
        m: usize,
        shard_size: usize,
        surviving_data: Vec<(usize, Vec<u8>)>,
        surviving_parity: Vec<(usize, Vec<u8>)>,
    ) -> Result<Vec<Vec<u8>>, CodecError> {
        let (data_map, parity_map) = validate_and_dedup(k, m, shard_size, surviving_data, surviving_parity)?;
        let permit = self.semaphore.clone().acquire_owned().await.map_err(|_| CodecError::SemaphoreClosed)?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let data = if data_map.len() == k {
                (0..k).map(|i| data_map[&i].clone()).collect()
            } else {
                decode_pass1(k, m, shard_size, &data_map, &parity_map)?
            };

            let mut all = Vec::with_capacity(k + m);
            let need_parity_regen = m > 0 && parity_map.len() < m;
            let regenerated_parity: Vec<Vec<u8>> = if need_parity_regen {
                let mut encoder = ReedSolomonEncoder::new(k, m, shard_size)
                    .map_err(|e| CodecError::ReedSolomon(e.to_string()))?;
                for shard in &data {
                    encoder.add_original_shard(shard).map_err(|e| CodecError::ReedSolomon(e.to_string()))?;
                }
                let result = encoder.encode().map_err(|e| CodecError::ReedSolomon(e.to_string()))?;
                result.recovery_iter().map(|s| s.to_vec()).collect()
            } else {
                Vec::new()
            };

            all.extend(data);
            for (j, regen) in (0..m).map(|j| (j, regenerated_parity.get(j))) {
                if let Some(existing) = parity_map.get(&j) {
                    all.push(existing.clone());
                } else if let Some(r) = regen {
                    all.push(r.clone());
                }
            }
            Ok(all)
        })
        .await
        .map_err(|e| CodecError::Join(e.to_string()))?
    }
}

type ShardMap = BTreeMap<usize, Vec<u8>>;

fn validate_and_dedup(
    k: usize,
    m: usize,
    shard_size: usize,
    surviving_data: Vec<(usize, Vec<u8>)>,
    surviving_parity: Vec<(usize, Vec<u8>)>,
) -> Result<(ShardMap, ShardMap), CodecError> {
    if k == 0 {
        return Err(CodecError::InvalidParams("k must be >= 1".to_owned()));
    }
    if shard_size == 0 || !shard_size.is_multiple_of(2) {
        return Err(CodecError::InvalidShardSize(format!("shard_size must be positive and even, got {shard_size}")));
    }
    let mut data_map = BTreeMap::new();
    let mut seen_data = BTreeSet::new();
    for (idx, bytes) in surviving_data {
        if idx >= k {
            return Err(CodecError::InvalidParams(format!("data shard index {idx} >= k ({k})")));
        }
        if bytes.len() != shard_size {
            return Err(CodecError::InvalidShardSize(format!("data shard {idx} len {} != {shard_size}", bytes.len())));
        }
        if seen_data.insert(idx) {
            data_map.insert(idx, bytes);
        }
    }
    let mut parity_map = BTreeMap::new();
    let mut seen_parity = BTreeSet::new();
    for (idx, bytes) in surviving_parity {
        if idx >= m {
            return Err(CodecError::InvalidParams(format!("parity shard index {idx} >= m ({m})")));
        }
        if bytes.len() != shard_size {
            return Err(CodecError::InvalidShardSize(format!("parity shard {idx} len {} != {shard_size}", bytes.len())));
        }
        if seen_parity.insert(idx) {
            parity_map.insert(idx, bytes);
        }
    }
    let available = data_map.len() + parity_map.len();
    if available < k {
        return Err(CodecError::InsufficientShards { needed: k, available });
    }
    Ok((data_map, parity_map))
}

fn decode_pass1(
    k: usize,
    m: usize,
    shard_size: usize,
    data_map: &BTreeMap<usize, Vec<u8>>,
    parity_map: &BTreeMap<usize, Vec<u8>>,
) -> Result<Vec<Vec<u8>>, CodecError> {
    let mut decoder = ReedSolomonDecoder::new(k, m, shard_size)
        .map_err(|e| CodecError::ReedSolomon(e.to_string()))?;
    for (&idx, bytes) in data_map {
        decoder.add_original_shard(idx, bytes).map_err(|e| CodecError::ReedSolomon(e.to_string()))?;
    }
    let needed_parity = k.saturating_sub(data_map.len());
    for (&idx, bytes) in parity_map.iter().take(needed_parity) {
        decoder.add_recovery_shard(idx, bytes).map_err(|e| CodecError::ReedSolomon(e.to_string()))?;
    }
    let result = decoder.decode().map_err(|e| CodecError::ReedSolomon(e.to_string()))?;
    let mut restored = BTreeMap::new();
    for (idx, bytes) in result.restored_original_iter() {
        restored.insert(idx, bytes.to_vec());
    }
    let mut out = Vec::with_capacity(k);
    for i in 0..k {
        if let Some(b) = data_map.get(&i) {
            out.push(b.clone());
        } else if let Some(b) = restored.remove(&i) {
            out.push(b);
        } else {
            return Err(CodecError::ReedSolomon(format!("missing restored data shard {i}")));
        }
    }
    Ok(out)
}

fn write_encoded_shard(out_dir: &Path, index: usize, role: ShardRole, bytes: &[u8]) -> Result<EncodedShard, CodecError> {
    let path = out_dir.join(format!("shard_{index}.shard"));
    let mut f = File::create(&path)?;
    f.write_all(bytes)?;
    f.flush()?;
    let sha256 = hex::encode(Sha256::digest(bytes));
    Ok(EncodedShard { index, role, local_path: path, sha256, size_bytes: bytes.len() as u64 })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn write_raw(dir: &TempDir, name: &str, data: &[u8]) -> PathBuf {
        let p = dir.path().join(name);
        std::fs::write(&p, data).unwrap();
        p
    }

    #[test]
    fn computes_even_shard_sizes_including_zero_length() {
        assert_eq!(compute_shard_size(0, 4).unwrap(), 2);
        assert_eq!(compute_shard_size(1, 4).unwrap(), 2);
        assert_eq!(compute_shard_size(2001, 4).unwrap(), 502);
        assert_eq!(compute_shard_size(8, 4).unwrap(), 2);
        assert_eq!(compute_shard_size(9, 4).unwrap(), 4);
        assert!(compute_shard_size(100, 0).is_err());
    }

    #[tokio::test]
    async fn encodes_with_m_zero_and_empty_object() {
        let tmp = TempDir::new().unwrap();
        let codec = RsCodec::new(2);

        let raw_empty = write_raw(&tmp, "empty.bin", &[]);
        let (sz, shards) = codec.encode_file_to_shards(&raw_empty, 0, 1, 0, &tmp.path().join("e1")).await.unwrap();
        assert_eq!(sz, 2);
        assert_eq!(shards.len(), 1);
        assert_eq!(shards[0].role, ShardRole::Data);
        assert_eq!(std::fs::read(&shards[0].local_path).unwrap(), vec![0, 0]);

        let payload = b"hello-rs-no-parity".to_vec();
        let raw_m0 = write_raw(&tmp, "m0.bin", &payload);
        let (sz, shards) = codec.encode_file_to_shards(&raw_m0, payload.len() as u64, 3, 0, &tmp.path().join("e2")).await.unwrap();
        assert_eq!(sz % 2, 0);
        assert_eq!(shards.len(), 3);
        let mut joined = Vec::new();
        for s in &shards {
            joined.extend_from_slice(&std::fs::read(&s.local_path).unwrap());
        }
        assert_eq!(&joined[..payload.len()], &payload[..]);
    }

    #[tokio::test]
    async fn pass1_and_pass2_reconstruct_all_missing_shards_byte_for_byte() {
        let tmp = TempDir::new().unwrap();
        let codec = RsCodec::new(2);
        let payload: Vec<u8> = (0..2001u32).map(|i| ((i * 73 + 19) % 256) as u8).collect();
        let raw = write_raw(&tmp, "raw.bin", &payload);

        let (k, m) = (4usize, 2usize);
        let (shard_size, shards) = codec.encode_file_to_shards(&raw, payload.len() as u64, k, m, &tmp.path().join("enc")).await.unwrap();
        assert_eq!(shard_size, 502);
        assert_eq!(shards.len(), k + m);
        let orig: Vec<Vec<u8>> = shards.iter().map(|s| std::fs::read(&s.local_path).unwrap()).collect();

        // Lose 2 data shards (0 and 3)
        let data_2miss = vec![(1, orig[1].clone()), (2, orig[2].clone())];
        let parity_all = vec![(0, orig[4].clone()), (1, orig[5].clone())];
        let rec_data = codec.reconstruct_data_shards(k, m, shard_size, data_2miss, parity_all).await.unwrap();
        assert_eq!(rec_data, orig[..k].to_vec());

        // Lose 1 data (2) and 1 parity (1 -> global 5)
        let data_1miss = vec![(0, orig[0].clone()), (1, orig[1].clone()), (3, orig[3].clone())];
        let parity_1miss = vec![(0, orig[4].clone())];
        let rec_all = codec.reconstruct_all_shards(k, m, shard_size, data_1miss, parity_1miss).await.unwrap();
        assert_eq!(rec_all, orig);

        // Insufficient shards (< k)
        let err = codec.reconstruct_data_shards(k, m, shard_size, vec![(0, orig[0].clone())], vec![(0, orig[4].clone())]).await;
        assert!(matches!(err, Err(CodecError::InsufficientShards { needed: 4, available: 2 })));
    }

    #[tokio::test]
    async fn semaphore_bounds_concurrent_rs_ops() {
        let codec = RsCodec::new(2);
        let sem = codec.semaphore();
        assert_eq!(sem.available_permits(), 2);
        let p1 = sem.clone().acquire_owned().await.unwrap();
        let p2 = sem.clone().acquire_owned().await.unwrap();
        assert_eq!(sem.available_permits(), 0);
        assert!(sem.try_acquire().is_err());
        drop(p1);
        assert_eq!(sem.available_permits(), 1);
        drop(p2);
        assert_eq!(sem.available_permits(), 2);
    }
}

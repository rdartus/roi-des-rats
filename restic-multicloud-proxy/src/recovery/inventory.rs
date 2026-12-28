use std::collections::HashSet;
use std::fs::File;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, bail};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::AppConfig;
use crate::recovery::crypto::{BackupKeyRing, decrypt_bytes, decrypt_zstd_file, encrypt_bytes, encrypt_zstd_file};
use crate::recovery::{STATE_PROBE_TIMEOUT, resolve_state_provider_accounts};
use crate::storage::{AccountRef, StorageBackend, StorageError};

pub const INVENTORY_REMOTE_PATH: &str = "_system/inventory/targets.toml.enc";

struct TempFileGuard(PathBuf);
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TargetsInventory {
    #[serde(default)]
    pub targets: Vec<TargetSpec>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TargetSpec {
    pub id: String,
    pub repo: String,
    #[serde(default = "d_priority")]
    pub priority: u32,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default = "d_backup_mode")]
    pub backup_mode: String,
    pub k8s: Option<TargetK8sSpec>,
    pub standalone: Option<TargetStandaloneSpec>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TargetK8sSpec {
    pub namespace: String,
    pub pvc_name: String,
    pub storage_class: String,
    #[serde(default = "d_access_mode")]
    pub access_mode: String,
    pub size: String,
    pub workload_kind: Option<String>,
    pub workload_name: Option<String>,
    pub mount_uid: Option<u32>,
    pub mount_gid: Option<u32>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TargetStandaloneSpec {
    pub default_path: PathBuf,
}

fn d_priority() -> u32 { 10 }
fn d_backup_mode() -> String { "direct".to_owned() }
fn d_access_mode() -> String { "ReadWriteOnce".to_owned() }

impl TargetsInventory {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("read targets inventory {}", path.display()))?;
        Self::parse_str(&raw)
    }

    pub fn parse_str(raw: &str) -> anyhow::Result<Self> {
        let inv: Self = toml::from_str(raw).context("parse targets.toml")?;
        inv.validate()?;
        Ok(inv)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        let mut seen = HashSet::new();
        for t in &self.targets {
            if t.id.trim().is_empty() {
                bail!("target id must not be empty");
            }
            if !seen.insert(t.id.as_str()) {
                bail!("duplicate target id '{}'", t.id);
            }
            if t.priority < 1 {
                bail!("target '{}': priority must be >= 1", t.id);
            }
            if !matches!(t.backup_mode.as_str(), "csi-snapshot" | "pre-hook-dump" | "direct") {
                bail!("target '{}': invalid backup_mode '{}'", t.id, t.backup_mode);
            }
        }
        Ok(())
    }

    pub fn sorted_targets(&self) -> Vec<&TargetSpec> {
        let mut list: Vec<&TargetSpec> = self.targets.iter().collect();
        list.sort_by(|a, b| a.priority.cmp(&b.priority).then_with(|| a.id.cmp(&b.id)));
        list
    }
}

/// Encrypts and replicates `targets.toml` to `_system/inventory/targets.toml.enc` on all reachable `state_providers`.
pub async fn push_inventory_encrypted(
    raw_toml: &str,
    storage: Arc<dyn StorageBackend>,
    state_accounts: &[AccountRef],
    key_ring: &BackupKeyRing,
    staging_dir: &Path,
) -> anyhow::Result<Vec<String>> {
    // Validate before uploading.
    let _ = TargetsInventory::parse_str(raw_toml)?;
    if state_accounts.is_empty() {
        bail!("no Tier A state providers available for inventory push");
    }

    let encrypted = encrypt_bytes(raw_toml.as_bytes(), true, key_ring)
        .context("encrypt targets.toml")?;
    tokio::fs::create_dir_all(staging_dir).await?;
    let local_path = staging_dir.join(format!("targets-{}.toml.enc", Uuid::new_v4()));
    let _guard = TempFileGuard(local_path.clone());
    tokio::fs::write(&local_path, &encrypted).await?;

    let results = join_all(state_accounts.iter().map(|acct| {
        let st = Arc::clone(&storage);
        let a = acct.clone();
        let lp = local_path.clone();
        async move {
            let res = tokio::time::timeout(
                STATE_PROBE_TIMEOUT,
                st.put_file(&a, &lp, INVENTORY_REMOTE_PATH),
            )
            .await;
            (a.provider_id, res)
        }
    }))
    .await;

    let mut uploaded = Vec::new();
    for (pid, res) in results {
        match res {
            Ok(Ok(())) => uploaded.push(pid),
            Ok(Err(e)) => tracing::warn!(provider_id = %pid, error = %e, "inventory push failed"),
            Err(_) => tracing::warn!(provider_id = %pid, "inventory push timed out"),
        }
    }
    if uploaded.is_empty() {
        bail!("failed to upload encrypted targets.toml to any Tier A state provider");
    }
    Ok(uploaded)
}

/// Pulls and decrypts `_system/inventory/targets.toml.enc` from the first reachable Tier A provider (15 s timeout).
pub async fn pull_inventory_encrypted(
    storage: &dyn StorageBackend,
    state_accounts: &[AccountRef],
    key_ring: &BackupKeyRing,
    staging_dir: &Path,
) -> anyhow::Result<Option<String>> {
    tokio::fs::create_dir_all(staging_dir).await?;
    for acct in state_accounts {
        let tmp = staging_dir.join(format!("inv-dl-{}.enc", Uuid::new_v4()));
        let _guard = TempFileGuard(tmp.clone());
        match tokio::time::timeout(
            STATE_PROBE_TIMEOUT,
            storage.get_file(acct, INVENTORY_REMOTE_PATH, &tmp),
        )
        .await
        {
            Ok(Ok(())) => {
                let ct = tokio::fs::read(&tmp).await?;
                let plain = decrypt_bytes(&ct, key_ring)
                    .with_context(|| format!("decrypt inventory from provider {}", acct.provider_id))?;
                let text = String::from_utf8(plain).context("decrypted targets.toml is not valid UTF-8")?;
                // Validate TOML integrity.
                let _ = TargetsInventory::parse_str(&text)?;
                tracing::info!(provider_id = %acct.provider_id, "pulled encrypted targets.toml inventory");
                return Ok(Some(text));
            }
            Ok(Err(StorageError::NotFound(_))) => {
                tracing::debug!(provider_id = %acct.provider_id, "no remote inventory found on provider");
            }
            Ok(Err(e)) => {
                tracing::warn!(provider_id = %acct.provider_id, error = %e, "inventory pull failed; trying fallback Tier A");
            }
            Err(_) => {
                tracing::warn!(provider_id = %acct.provider_id, "inventory pull timed out; trying fallback Tier A");
            }
        }
    }
    Ok(None)
}

pub fn restic_cache_remote_path(repo_id: &str) -> String {
    format!("_system/restic-cache/{repo_id}.tar.zst.enc")
}

/// Archives, compresses, encrypts, and pushes the Restic client metadata cache (`index/` + trees)
/// to all reachable `state_providers`, enforcing `config.recovery.restic_cache_max_mib`.
pub async fn push_restic_client_cache(
    config: &AppConfig,
    repo_id: &str,
    cache_dir: &Path,
    storage: Arc<dyn StorageBackend>,
    key_ring: &BackupKeyRing,
    staging_dir: &Path,
) -> anyhow::Result<Vec<String>> {
    if !cache_dir.is_dir() {
        bail!("restic cache dir does not exist: {}", cache_dir.display());
    }
    let state_accounts = resolve_state_provider_accounts(config, None).await;
    if state_accounts.is_empty() {
        bail!("no Tier A state providers configured for restic cache sync");
    }

    let max_bytes = config.recovery.restic_cache_max_mib.saturating_mul(1024 * 1024);
    tokio::fs::create_dir_all(staging_dir).await?;
    let tar_path = staging_dir.join(format!("rcache-{}.tar", Uuid::new_v4()));
    let enc_path = staging_dir.join(format!("rcache-{}.tar.zst.enc", Uuid::new_v4()));
    let _g1 = TempFileGuard(tar_path.clone());
    let _g2 = TempFileGuard(enc_path.clone());

    let src_dir = cache_dir.to_path_buf();
    let tar_dst = tar_path.clone();
    let total_bytes = tokio::task::spawn_blocking(move || -> anyhow::Result<u64> {
        let f = File::create(&tar_dst)?;
        let mut builder = tar::Builder::new(f);
        builder.append_dir_all(".", &src_dir)?;
        builder.finish()?;
        Ok(std::fs::metadata(&tar_dst)?.len())
    })
    .await
    .context("join tar creation task")??;

    if max_bytes > 0 && total_bytes > max_bytes {
        bail!(
            "restic client cache archive ({total_bytes} B) exceeds recovery.restic_cache_max_mib ({max_bytes} B)"
        );
    }

    encrypt_zstd_file(&tar_path, &enc_path, key_ring).await?;
    let _ = tokio::fs::remove_file(&tar_path).await;

    let remote_path = restic_cache_remote_path(repo_id);
    let results = join_all(state_accounts.iter().map(|acct| {
        let st = Arc::clone(&storage);
        let a = acct.clone();
        let lp = enc_path.clone();
        let rp = remote_path.clone();
        async move {
            let res = tokio::time::timeout(STATE_PROBE_TIMEOUT, st.put_file(&a, &lp, &rp)).await;
            (a.provider_id, res)
        }
    }))
    .await;

    let mut uploaded = Vec::new();
    for (pid, res) in results {
        match res {
            Ok(Ok(())) => uploaded.push(pid),
            Ok(Err(e)) => tracing::warn!(provider_id = %pid, error = %e, "restic client cache push failed"),
            Err(_) => tracing::warn!(provider_id = %pid, "restic client cache push timed out"),
        }
    }
    if uploaded.is_empty() {
        bail!("failed to upload restic client cache to any Tier A state provider");
    }
    Ok(uploaded)
}

/// Pulls, decrypts, and safely extracts `_system/restic-cache/{repo_id}.tar.zst.enc` from the first
/// reachable Tier A state provider (with fallback).
pub async fn pull_restic_client_cache(
    storage: &dyn StorageBackend,
    state_accounts: &[AccountRef],
    repo_id: &str,
    dest_dir: &Path,
    key_ring: &BackupKeyRing,
    staging_dir: &Path,
) -> anyhow::Result<Option<String>> {
    let remote_path = restic_cache_remote_path(repo_id);
    tokio::fs::create_dir_all(staging_dir).await?;
    for acct in state_accounts {
        let enc_tmp = staging_dir.join(format!("rcache-dl-{}.enc", Uuid::new_v4()));
        let tar_tmp = staging_dir.join(format!("rcache-dl-{}.tar", Uuid::new_v4()));
        let _g1 = TempFileGuard(enc_tmp.clone());
        let _g2 = TempFileGuard(tar_tmp.clone());

        match tokio::time::timeout(STATE_PROBE_TIMEOUT, storage.get_file(acct, &remote_path, &enc_tmp)).await {
            Ok(Ok(())) => {
                decrypt_zstd_file(&enc_tmp, &tar_tmp, key_ring)
                    .await
                    .with_context(|| format!("decrypt restic cache from {}", acct.provider_id))?;
                let target_dir = dest_dir.to_path_buf();
                let tar_src = tar_tmp.clone();
                tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
                    std::fs::create_dir_all(&target_dir)?;
                    let mut archive = tar::Archive::new(File::open(&tar_src)?);
                    for entry in archive.entries()? {
                        let mut entry = entry?;
                        let path = entry.path()?.into_owned();
                        // Prevent zip-slip / path traversal.
                        if path.components().any(|c| matches!(c, Component::ParentDir | Component::RootDir | Component::Prefix(_))) {
                            bail!("unsafe path in restic client cache archive: {}", path.display());
                        }
                        let out = target_dir.join(&path);
                        entry.unpack(&out)?;
                    }
                    Ok(())
                })
                .await
                .context("join tar extract task")??;
                tracing::info!(provider_id = %acct.provider_id, repo_id, "pulled restic client cache");
                return Ok(Some(acct.provider_id.clone()));
            }
            Ok(Err(StorageError::NotFound(_))) => {
                tracing::debug!(provider_id = %acct.provider_id, repo_id, "no remote restic client cache");
            }
            Ok(Err(e)) => {
                tracing::warn!(provider_id = %acct.provider_id, error = %e, "restic client cache pull failed; trying fallback");
            }
            Err(_) => {
                tracing::warn!(provider_id = %acct.provider_id, "restic client cache pull timed out; trying fallback");
            }
        }
    }
    Ok(None)
}

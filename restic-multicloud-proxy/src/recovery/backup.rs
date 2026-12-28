use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, bail};
use futures_util::future::join_all;
use serde::Serialize;
use uuid::Uuid;

use crate::config::AppConfig;
use crate::db::sqlite::{Database, unix_now};
use crate::recovery::crypto::{BackupKeyRing, encrypt_zstd_file};
use crate::recovery::resolve_state_provider_accounts;
use crate::recovery::tombstones::parse_tombstone_filename_ts;
use crate::storage::{AccountRef, StorageBackend, StorageError};

pub const CATALOG_DIR: &str = "_system/catalog";

struct StagingGuard(PathBuf);
impl Drop for StagingGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct BackupDbReport {
    pub t0: i64,
    pub remote_path: String,
    pub key_id: u32,
    pub encrypted_bytes: u64,
    pub uploaded_providers: Vec<String>,
    pub failed_providers: Vec<String>,
    pub pruned_backups: u64,
    pub pruned_tombstones: u64,
    pub reason: String,
}

/// Parses `catalog_{T0}.db.zst.enc` or `{T0}.db.zst.enc`, returning `T0` (Unix seconds).
pub fn parse_catalog_snapshot_ts(filename: &str) -> Option<i64> {
    let stem = filename.strip_suffix(".db.zst.enc")?;
    let ts_str = stem.strip_prefix("catalog_").unwrap_or(stem);
    ts_str.parse::<i64>().ok()
}

pub fn catalog_remote_path(t0: i64) -> String {
    format!("{CATALOG_DIR}/catalog_{t0}.db.zst.enc")
}

/// Captures `T0` BEFORE `VACUUM INTO`, streams zstd + XChaCha20-Poly1305 encryption (`< 2 MiB` RAM),
/// immediately removes the plaintext `.db`, uploads to all reachable `recovery.state_providers` (Tier A),
/// rotates old snapshots beyond `db_backup_retention_count`, and purges tombstones strictly older than `T0`.
#[allow(clippy::too_many_arguments)]
pub async fn run_db_backup(
    db: &Database,
    storage: Arc<dyn StorageBackend>,
    config: &AppConfig,
    key_ring: &BackupKeyRing,
    staging_dir: &Path,
    state_accounts_override: Option<Vec<AccountRef>>,
    deadline: Option<Instant>,
    reason: &str,
) -> anyhow::Result<BackupDbReport> {
    let state_accounts = match state_accounts_override {
        Some(a) => a,
        None => resolve_state_provider_accounts(config, Some(db)).await,
    };
    if state_accounts.is_empty() {
        bail!("no Tier A state providers available for BACKUP_DB");
    }

    // CRITICAL (Section 8): capture T0 BEFORE VACUUM INTO so no tombstone written during backup is skipped.
    let t0 = unix_now();
    let work_dir = staging_dir.join(format!("backup-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&work_dir)
        .await
        .with_context(|| format!("create backup staging dir {}", work_dir.display()))?;
    let _guard = StagingGuard(work_dir.clone());

    let raw_db_path = work_dir.join("catalog.db");
    let enc_filename = format!("catalog_{t0}.db.zst.enc");
    let enc_path = work_dir.join(&enc_filename);
    let remote_path = catalog_remote_path(t0);

    if let Some(dl) = deadline {
        let rem = dl.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            bail!("BACKUP_DB deadline exceeded before VACUUM INTO");
        }
        tokio::time::timeout(rem, db.vacuum_into(&raw_db_path))
            .await
            .context("VACUUM INTO timed out")?
            .context("VACUUM INTO failed")?;
    } else {
        db.vacuum_into(&raw_db_path).await.context("VACUUM INTO failed")?;
    }

    let (key_id, encrypted_bytes) = encrypt_zstd_file(&raw_db_path, &enc_path, key_ring)
        .await
        .context("streaming encrypt catalog.db")?;

    // Immediately remove plaintext snapshot before starting network uploads.
    let _ = tokio::fs::remove_file(&raw_db_path).await;

    let upload_results = join_all(state_accounts.iter().map(|acct| {
        let st = Arc::clone(&storage);
        let a = acct.clone();
        let lp = enc_path.clone();
        let rp = remote_path.clone();
        async move {
            let res = if let Some(dl) = deadline {
                let rem = dl.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return (a, Err("deadline exceeded".to_owned()));
                }
                match tokio::time::timeout(rem, st.put_file(&a, &lp, &rp)).await {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(e)) => Err(e.to_string()),
                    Err(_) => Err("upload timed out".to_owned()),
                }
            } else {
                st.put_file(&a, &lp, &rp).await.map_err(|e| e.to_string())
            };
            (a, res)
        }
    }))
    .await;

    let mut succeeded_accounts: Vec<AccountRef> = Vec::new();
    let mut uploaded_providers: Vec<String> = Vec::new();
    let mut failed_providers: Vec<String> = Vec::new();

    for (acct, res) in upload_results {
        match res {
            Ok(()) => {
                uploaded_providers.push(acct.provider_id.clone());
                succeeded_accounts.push(acct);
            }
            Err(e) => {
                tracing::warn!(
                    provider_id = %acct.provider_id,
                    account_id = %acct.id,
                    error = %e,
                    "BACKUP_DB upload failed for Tier A provider"
                );
                failed_providers.push(acct.provider_id);
            }
        }
    }

    if succeeded_accounts.is_empty() {
        bail!("BACKUP_DB failed on all Tier A state providers");
    }

    let retention = config.maintenance.db_backup_retention_count.max(1);
    let repo_ids: Vec<String> = config.repositories.keys().cloned().collect();
    let mut pruned_backups = 0u64;
    let mut pruned_tombstones = 0u64;

    for acct in &succeeded_accounts {
        if deadline.is_some_and(|dl| Instant::now() >= dl) {
            break;
        }
        // Rotate old catalog snapshots beyond retention count (never delete current t0).
        match storage.list_dir(acct, CATALOG_DIR).await {
            Ok(entries) => {
                let mut snaps: Vec<(i64, String)> = entries
                    .into_iter()
                    .filter_map(|e| parse_catalog_snapshot_ts(&e.name).map(|ts| (ts, e.name)))
                    .collect();
                snaps.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
                for (ts, name) in snaps.into_iter().skip(retention) {
                    if ts == t0 {
                        continue;
                    }
                    let rp = format!("{CATALOG_DIR}/{name}");
                    if storage.delete_file(acct, &rp).await.is_ok() {
                        pruned_backups += 1;
                    }
                }
            }
            Err(StorageError::NotFound(_)) => {}
            Err(e) => {
                tracing::debug!(provider_id = %acct.provider_id, error = %e, "catalog rotation list failed");
            }
        }

        // Purge tombstones strictly older than t0 (file_ts < t0).
        for repo_id in &repo_ids {
            if deadline.is_some_and(|dl| Instant::now() >= dl) {
                break;
            }
            let tdir = format!("_system/tombstones/{repo_id}");
            match storage.list_dir(acct, &tdir).await {
                Ok(entries) => {
                    for ent in entries {
                        let Some(file_ts) = parse_tombstone_filename_ts(&ent.name) else {
                            continue;
                        };
                        if file_ts < t0 {
                            let rp = format!("{tdir}/{}", ent.name);
                            if storage.delete_file(acct, &rp).await.is_ok() {
                                pruned_tombstones += 1;
                            }
                        }
                    }
                }
                Err(StorageError::NotFound(_)) => {}
                Err(e) => {
                    tracing::debug!(provider_id = %acct.provider_id, dir = %tdir, error = %e, "tombstone purge list failed");
                }
            }
        }
    }

    tracing::info!(
        t0,
        remote_path = %remote_path,
        key_id,
        encrypted_bytes,
        uploaded = ?uploaded_providers,
        pruned_backups,
        pruned_tombstones,
        reason,
        "BACKUP_DB completed"
    );

    Ok(BackupDbReport {
        t0,
        remote_path,
        key_id,
        encrypted_bytes,
        uploaded_providers,
        failed_providers,
        pruned_backups,
        pruned_tombstones,
        reason: reason.to_owned(),
    })
}

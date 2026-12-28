use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, bail};
use futures_util::future::join_all;
use serde::Serialize;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::config::AppConfig;
use crate::db::reconcile::reconcile_config;
use crate::db::sqlite::{Database, unix_now};
use crate::engine::codec::compute_shard_size;
use crate::maintenance::recompute_object_state_in_tx;
use crate::recovery::backup::{CATALOG_DIR, parse_catalog_snapshot_ts};
use crate::recovery::crypto::{BackupKeyRing, decrypt_zstd_file};
use crate::recovery::inventory::{pull_inventory_encrypted, pull_restic_client_cache};
use crate::recovery::tombstones::collect_tombstones_since;
use crate::recovery::{STATE_PROBE_TIMEOUT, resolve_all_config_accounts, resolve_state_provider_accounts};
use crate::storage::{AccountRef, StorageBackend, StorageError};

struct StagingGuard(PathBuf);
impl Drop for StagingGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedShardName {
    pub object_name: String,
    pub k: usize,
    pub m: usize,
    pub shard_index: usize,
    pub object_size: u64,
    pub shard_sha256: String,
}

fn is_hex64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Parses `{object_name}.k{k}_m{m}_s{i}_sz{S}.{shard_sha256}`.
pub fn parse_shard_filename(name: &str) -> Option<ParsedShardName> {
    let (object_name, rest) = name.split_once('.')?;
    if !is_hex64(object_name) {
        return None;
    }
    let (meta, shard_sha256) = rest.rsplit_once('.')?;
    if !is_hex64(shard_sha256) {
        return None;
    }
    let mut parts = meta.split('_');
    let k: usize = parts.next()?.strip_prefix('k')?.parse().ok()?;
    let m: usize = parts.next()?.strip_prefix('m')?.parse().ok()?;
    let shard_index: usize = parts.next()?.strip_prefix('s')?.parse().ok()?;
    let object_size: u64 = parts.next()?.strip_prefix("sz")?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    if k < 1 || shard_index >= k.checked_add(m)? {
        return None;
    }
    Some(ParsedShardName {
        object_name: object_name.to_owned(),
        k,
        m,
        shard_index,
        object_size,
        shard_sha256: shard_sha256.to_owned(),
    })
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct DrReport {
    pub scenario: String,
    pub catalog_t0: Option<i64>,
    pub catalog_source_provider: Option<String>,
    pub ignored_providers: Vec<String>,
    pub tombstones_applied: u64,
    pub locks_purged: u64,
    pub meta_objects_reconciled: u64,
    pub data_objects_reconciled: u64,
    pub present_shards: u64,
    pub orphaned_shards: u64,
    pub inventory_pulled: bool,
    pub restic_caches_pulled: Vec<String>,
    pub scrub_gc_dry_run_forced: bool,
}

#[derive(Debug, Clone)]
struct DiscoveredShard {
    parsed: ParsedShardName,
    account: AccountRef,
    remote_path: String,
    size_bytes: u64,
    mod_time: i64,
}

#[derive(Debug, Clone)]
struct DiscoveredMeta {
    account: AccountRef,
    remote_path: String,
    size_bytes: u64,
    mod_time: i64,
}

/// Checks (best-effort, 15 s timeout per provider) whether at least one `_system/catalog/*.db.zst.enc`
/// exists on any configured Tier A state provider.
pub async fn has_remote_catalog_snapshot(
    storage: Arc<dyn StorageBackend>,
    state_accounts: &[AccountRef],
) -> bool {
    let futs = state_accounts.iter().map(|acct| {
        let st = Arc::clone(&storage);
        let a = acct.clone();
        async move {
            match tokio::time::timeout(STATE_PROBE_TIMEOUT, st.list_dir(&a, CATALOG_DIR)).await {
                Ok(Ok(entries)) => entries.iter().any(|e| parse_catalog_snapshot_ts(&e.name).is_some()),
                _ => false,
            }
        }
    });
    join_all(futs).await.into_iter().any(|b| b)
}

fn remove_db_files(db_path: &Path) {
    let _ = std::fs::remove_file(db_path);
    let mut wal = db_path.as_os_str().to_os_string();
    wal.push("-wal");
    let _ = std::fs::remove_file(wal);
    let mut shm = db_path.as_os_str().to_os_string();
    shm.push("-shm");
    let _ = std::fs::remove_file(shm);
}

async fn pull_latest_catalog(
    storage: Arc<dyn StorageBackend>,
    state_accounts: &[AccountRef],
    key_ring: &BackupKeyRing,
    staging_dir: &Path,
    db_path: &Path,
) -> anyhow::Result<(i64, String, Vec<String>)> {
    if state_accounts.is_empty() {
        bail!("no Tier A state providers configured for catalog recovery");
    }

    let probe_futs = state_accounts.iter().map(|acct| {
        let st = Arc::clone(&storage);
        let a = acct.clone();
        async move {
            match tokio::time::timeout(STATE_PROBE_TIMEOUT, st.list_dir(&a, CATALOG_DIR)).await {
                Ok(Ok(entries)) => {
                    let snaps: Vec<(i64, String)> = entries
                        .into_iter()
                        .filter_map(|e| parse_catalog_snapshot_ts(&e.name).map(|ts| (ts, e.name)))
                        .collect();
                    (a, Ok(snaps))
                }
                Ok(Err(e)) => (a, Err(e.to_string())),
                Err(_) => (a, Err("timed out after 15s".to_owned())),
            }
        }
    });

    let results = join_all(probe_futs).await;
    let mut ignored_providers = Vec::new();
    let mut candidates: Vec<(i64, AccountRef, String)> = Vec::new();

    for (acct, res) in results {
        match res {
            Ok(snaps) if !snaps.is_empty() => {
                for (ts, fname) in snaps {
                    candidates.push((ts, acct.clone(), fname));
                }
            }
            Ok(_) => {
                tracing::warn!(provider_id = %acct.provider_id, "no catalog snapshots found on state provider");
                ignored_providers.push(acct.provider_id);
            }
            Err(e) => {
                tracing::warn!(provider_id = %acct.provider_id, error = %e, "ignoring unreachable Tier A state provider during DR");
                ignored_providers.push(acct.provider_id);
            }
        }
    }

    if candidates.is_empty() {
        bail!("no catalog snapshots found on any reachable Tier A state provider");
    }

    // Highest T0 first; try fallback providers if download or decryption fails.
    candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.provider_id.cmp(&b.1.provider_id)));

    let work_dir = staging_dir.join(format!("dr-catalog-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&work_dir).await?;
    let _guard = StagingGuard(work_dir.clone());

    let mut last_err = None;
    for (t0, acct, fname) in candidates {
        let rpath = format!("{CATALOG_DIR}/{fname}");
        let enc_tmp = work_dir.join(format!("{fname}.part"));
        let db_tmp = work_dir.join(format!("restored_{t0}.db"));
        let _ = tokio::fs::remove_file(&enc_tmp).await;
        let _ = tokio::fs::remove_file(&db_tmp).await;

        match tokio::time::timeout(STATE_PROBE_TIMEOUT, storage.get_file(&acct, &rpath, &enc_tmp)).await {
            Ok(Ok(())) => match decrypt_zstd_file(&enc_tmp, &db_tmp, key_ring).await {
                Ok(key_id) => {
                    if let Some(parent) = db_path.parent()
                        && !parent.as_os_str().is_empty()
                    {
                        tokio::fs::create_dir_all(parent).await?;
                    }
                    remove_db_files(db_path);
                    // Copy instead of rename in case staging_dir and db_path are on different filesystems.
                    tokio::fs::copy(&db_tmp, db_path)
                        .await
                        .with_context(|| format!("install restored catalog to {}", db_path.display()))?;
                    tracing::info!(
                        t0,
                        key_id,
                        provider_id = %acct.provider_id,
                        remote_path = %rpath,
                        ignored = ?ignored_providers,
                        "restored catalog.db snapshot from Tier A"
                    );
                    return Ok((t0, acct.provider_id, ignored_providers));
                }
                Err(e) => {
                    tracing::warn!(provider_id = %acct.provider_id, remote_path = %rpath, error = %e, "decrypt catalog snapshot failed; trying next candidate");
                    last_err = Some(e);
                }
            },
            Ok(Err(e)) => {
                tracing::warn!(provider_id = %acct.provider_id, remote_path = %rpath, error = %e, "download catalog snapshot failed; trying next candidate");
                last_err = Some(e.into());
            }
            Err(_) => {
                tracing::warn!(provider_id = %acct.provider_id, remote_path = %rpath, "download catalog snapshot timed out; trying next candidate");
                last_err = Some(anyhow::anyhow!("download timed out"));
            }
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("failed to restore any catalog snapshot")))
}

async fn scan_all_meta(
    storage: Arc<dyn StorageBackend>,
    accounts: &[(String, AccountRef)],
    repo_ids: &[String],
) -> BTreeMap<(String, String, String), Vec<DiscoveredMeta>> {
    let mut found: BTreeMap<(String, String, String), Vec<DiscoveredMeta>> = BTreeMap::new();
    let tier_a: Vec<&AccountRef> = accounts.iter().filter(|(t, _)| t == "A").map(|(_, a)| a).collect();
    let scan_accounts: Vec<&AccountRef> = if tier_a.is_empty() {
        accounts.iter().map(|(_, a)| a).collect()
    } else {
        tier_a
    };

    for repo_id in repo_ids {
        for ft in ["config", "keys", "snapshots", "index"] {
            let dir = format!("{repo_id}/meta/{ft}");
            let futs = scan_accounts.iter().map(|acct| {
                let st = Arc::clone(&storage);
                let a = (*acct).clone();
                let dir = dir.clone();
                async move {
                    match tokio::time::timeout(STATE_PROBE_TIMEOUT, st.list_dir(&a, &dir)).await {
                        Ok(Ok(entries)) => (a, entries),
                        Ok(Err(StorageError::NotFound(_))) => (a, Vec::new()),
                        Ok(Err(e)) => {
                            tracing::debug!(provider_id = %a.provider_id, dir = %dir, error = %e, "DR meta scan skipped");
                            (a, Vec::new())
                        }
                        Err(_) => {
                            tracing::debug!(provider_id = %a.provider_id, dir = %dir, "DR meta scan timed out");
                            (a, Vec::new())
                        }
                    }
                }
            });
            for (acct, entries) in join_all(futs).await {
                for ent in entries {
                    let obj_name = ent.name.clone();
                    if ft != "config" && !is_hex64(&obj_name) {
                        continue;
                    }
                    let key = (repo_id.clone(), ft.to_owned(), obj_name);
                    found.entry(key).or_default().push(DiscoveredMeta {
                        account: acct.clone(),
                        remote_path: format!("{dir}/{}", ent.name),
                        size_bytes: ent.size,
                        mod_time: ent.mod_time.unwrap_or(0),
                    });
                }
            }
        }
    }
    found
}

async fn scan_all_shards(
    storage: Arc<dyn StorageBackend>,
    accounts: &[(String, AccountRef)],
    repo_ids: &[String],
) -> BTreeMap<(String, String), Vec<DiscoveredShard>> {
    let mut found: BTreeMap<(String, String), Vec<DiscoveredShard>> = BTreeMap::new();
    for repo_id in repo_ids {
        let futs = accounts.iter().map(|(_, acct)| {
            let st = Arc::clone(&storage);
            let a = acct.clone();
            let repo_id = repo_id.clone();
            async move {
                let mut local: Vec<DiscoveredShard> = Vec::new();
                for b in 0u8..=255u8 {
                    let dir = format!("{repo_id}/shards/{b:02x}");
                    let entries = match tokio::time::timeout(STATE_PROBE_TIMEOUT, st.list_dir(&a, &dir)).await {
                        Ok(Ok(e)) => e,
                        Ok(Err(StorageError::NotFound(_))) => continue,
                        Ok(Err(e)) => {
                            tracing::debug!(provider_id = %a.provider_id, dir = %dir, error = %e, "DR shard scan stopped on account");
                            break;
                        }
                        Err(_) => {
                            tracing::debug!(provider_id = %a.provider_id, dir = %dir, "DR shard scan timed out on account");
                            break;
                        }
                    };
                    for ent in entries {
                        let Some(parsed) = parse_shard_filename(&ent.name) else {
                            continue;
                        };
                        local.push(DiscoveredShard {
                            parsed,
                            account: a.clone(),
                            remote_path: format!("{dir}/{}", ent.name),
                            size_bytes: ent.size,
                            mod_time: ent.mod_time.unwrap_or(0),
                        });
                    }
                }
                (repo_id, local)
            }
        });

        for (rid, list) in join_all(futs).await {
            for s in list {
                found.entry((rid.clone(), s.parsed.object_name.clone())).or_default().push(s);
            }
        }
    }
    found
}

async fn insert_reconciled_meta(
    db: &Database,
    storage: &dyn StorageBackend,
    staging_dir: &Path,
    meta_map: BTreeMap<(String, String, String), Vec<DiscoveredMeta>>,
    tombstones: &HashSet<(String, String, String)>,
    report: &mut DrReport,
) -> anyhow::Result<()> {
    let now = unix_now();
    tokio::fs::create_dir_all(staging_dir).await?;

    for ((repo_id, ft, obj_name), mut replicas) in meta_map {
        if tombstones.contains(&(repo_id.clone(), ft.clone(), obj_name.clone())) {
            continue;
        }
        let exists: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM objects WHERE repo_id = ? AND file_type = ? AND object_name = ?",
        )
        .bind(&repo_id)
        .bind(&ft)
        .bind(&obj_name)
        .fetch_optional(db.read_pool())
        .await?;
        if exists.is_some() {
            continue;
        }

        // Newest mod_time first; tie-break deterministically.
        replicas.sort_by(|a, b| {
            b.mod_time
                .cmp(&a.mod_time)
                .then_with(|| a.account.provider_id.cmp(&b.account.provider_id))
                .then_with(|| a.account.id.cmp(&b.account.id))
                .then_with(|| a.remote_path.cmp(&b.remote_path))
        });

        // For meta/config (~155 B), download once to compute true SHA-256 (0 bytes data egress).
        let (obj_sha256, obj_size) = if ft == "config" {
            let mut computed = None;
            let work_dir = staging_dir.join(format!("dr-cfg-{}", Uuid::new_v4()));
            tokio::fs::create_dir_all(&work_dir).await?;
            let _guard = StagingGuard(work_dir.clone());
            for r in &replicas {
                let tmp = work_dir.join("config");
                if let Ok(Ok(())) = tokio::time::timeout(
                    STATE_PROBE_TIMEOUT,
                    storage.get_file(&r.account, &r.remote_path, &tmp),
                )
                .await
                    && let Ok(bytes) = tokio::fs::read(&tmp).await
                {
                    computed = Some((hex::encode(Sha256::digest(&bytes)), bytes.len() as u64));
                    break;
                }
            }
            let Some(c) = computed else {
                tracing::warn!(repo_id, "could not download meta/config during DR rebuild; skipping");
                continue;
            };
            c
        } else {
            (obj_name.clone(), replicas[0].size_bytes)
        };

        let mut tx = db.begin_write().await?;
        let obj_id = sqlx::query(
            "INSERT INTO objects (repo_id, file_type, object_name, sha256, size_bytes, storage_mode, \
             used_fallback_rs, rs_k, rs_m, shard_size_bytes, state, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, 'MIRROR', 0, 1, 0, ?, 'COMMITTED', ?, ?)",
        )
        .bind(&repo_id)
        .bind(&ft)
        .bind(&obj_name)
        .bind(&obj_sha256)
        .bind(obj_size as i64)
        .bind(obj_size as i64)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?
        .last_insert_rowid();

        let mut seen_providers = HashSet::new();
        let mut seen_accounts = HashSet::new();
        let mut replica_idx = 0i64;
        for r in replicas {
            let is_active = seen_providers.insert(r.account.provider_id.clone())
                && seen_accounts.insert(r.account.id.clone());
            let state = if is_active { "PRESENT" } else { "ORPHANED" };
            let idx = if is_active {
                let i = replica_idx;
                replica_idx += 1;
                i
            } else {
                0
            };
            sqlx::query(
                "INSERT INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, \
                 remote_path, sha256, size_bytes, state, last_verified_at) \
                 VALUES (?, ?, 'REPLICA', ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(obj_id)
            .bind(idx)
            .bind(&r.account.provider_id)
            .bind(&r.account.id)
            .bind(&r.remote_path)
            .bind(&obj_sha256)
            .bind(r.size_bytes as i64)
            .bind(state)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            if is_active {
                report.present_shards += 1;
            } else {
                report.orphaned_shards += 1;
            }
        }
        let _ = recompute_object_state_in_tx(&mut tx, obj_id, now, true).await?;
        tx.commit().await?;
        report.meta_objects_reconciled += 1;
    }

    Ok(())
}

/// Groups discovered shards by `(k, m)`, elects the most recent geometry with `>= k` distinct shards
/// (fallback: most recent overall), deduplicates each `s{i}` by most recent `mod_time` while respecting
/// all partial UNIQUE indexes, and inserts surplus shards as `ORPHANED`.
async fn insert_reconciled_shards(
    db: &Database,
    config: &AppConfig,
    shard_map: BTreeMap<(String, String), Vec<DiscoveredShard>>,
    tombstones: &HashSet<(String, String, String)>,
    report: &mut DrReport,
) -> anyhow::Result<()> {
    let now = unix_now();

    for ((repo_id, obj_name), shards) in shard_map {
        if tombstones.contains(&(repo_id.clone(), "data".to_owned(), obj_name.clone())) {
            continue;
        }
        if shards.is_empty() {
            continue;
        }

        // Group by geometry (k, m).
        let mut by_geom: BTreeMap<(usize, usize), Vec<DiscoveredShard>> = BTreeMap::new();
        for s in shards {
            by_geom.entry((s.parsed.k, s.parsed.m)).or_default().push(s);
        }

        // Elect winning geometry: newest max_mod_time among geometries with >= k distinct shard indices,
        // fallback to newest max_mod_time overall.
        let mut geom_stats: Vec<((usize, usize), bool, i64, usize)> = by_geom
            .iter()
            .map(|(&(k, m), list)| {
                let distinct: HashSet<usize> = list.iter().map(|s| s.parsed.shard_index).collect();
                let max_mt = list.iter().map(|s| s.mod_time).max().unwrap_or(0);
                ((k, m), distinct.len() >= k, max_mt, distinct.len())
            })
            .collect();
        geom_stats.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then_with(|| b.2.cmp(&a.2))
                .then_with(|| b.3.cmp(&a.3))
                .then_with(|| a.0.cmp(&b.0))
        });
        let win_geom = geom_stats[0].0;
        let (win_k, win_m) = win_geom;

        // Check if object already exists in restored catalog.db (Scenario A/B).
        let existing_obj: Option<(i64, String)> = sqlx::query_as(
            "SELECT id, state FROM objects WHERE repo_id = ? AND file_type = 'data' AND object_name = ?",
        )
        .bind(&repo_id)
        .bind(&obj_name)
        .fetch_optional(db.read_pool())
        .await?;

        if let Some((obj_id, _state)) = existing_obj {
            // Reconcile only missing shard entries or mark surplus discovered shards ORPHANED.
            let existing_rows: Vec<(String, String, i64, String)> = sqlx::query_as(
                "SELECT provider_id, remote_path, shard_index, state FROM object_shards WHERE object_id = ?",
            )
            .bind(obj_id)
            .fetch_all(db.read_pool())
            .await?;
            let mut active_providers: HashSet<String> = existing_rows
                .iter()
                .filter(|r| matches!(r.3.as_str(), "PENDING" | "PRESENT"))
                .map(|r| r.0.clone())
                .collect();
            let mut active_indices: HashSet<usize> = existing_rows
                .iter()
                .filter(|r| matches!(r.3.as_str(), "PENDING" | "PRESENT"))
                .map(|r| r.2 as usize)
                .collect();
            let existing_paths: HashSet<(String, String)> = existing_rows
                .iter()
                .map(|r| (r.0.clone(), r.1.clone()))
                .collect();

            let mut all_discovered: Vec<DiscoveredShard> = by_geom.into_values().flatten().collect();
            all_discovered.sort_by(|a, b| {
                b.mod_time
                    .cmp(&a.mod_time)
                    .then_with(|| a.account.provider_id.cmp(&b.account.provider_id))
                    .then_with(|| a.remote_path.cmp(&b.remote_path))
            });

            let mut touched = false;
            let mut tx = db.begin_write().await?;
            for s in all_discovered {
                if existing_paths.contains(&(s.account.provider_id.clone(), s.remote_path.clone())) {
                    continue;
                }
                let role = if s.parsed.k == 1 && s.parsed.m == 0 {
                    "REPLICA"
                } else if s.parsed.shard_index < s.parsed.k {
                    "DATA"
                } else {
                    "PARITY"
                };
                let can_activate = (s.parsed.k, s.parsed.m) == win_geom
                    && !active_providers.contains(&s.account.provider_id)
                    && (role == "REPLICA" || !active_indices.contains(&s.parsed.shard_index));
                let state = if can_activate {
                    active_providers.insert(s.account.provider_id.clone());
                    active_indices.insert(s.parsed.shard_index);
                    report.present_shards += 1;
                    "PRESENT"
                } else {
                    report.orphaned_shards += 1;
                    "ORPHANED"
                };
                sqlx::query(
                    "INSERT INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, \
                     remote_path, sha256, size_bytes, state, last_verified_at) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(obj_id)
                .bind(s.parsed.shard_index as i64)
                .bind(role)
                .bind(&s.account.provider_id)
                .bind(&s.account.id)
                .bind(&s.remote_path)
                .bind(&s.parsed.shard_sha256)
                .bind(s.size_bytes as i64)
                .bind(state)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                touched = true;
            }
            if touched {
                let _ = recompute_object_state_in_tx(&mut tx, obj_id, now, true).await?;
                report.data_objects_reconciled += 1;
            }
            tx.commit().await?;
            continue;
        }

        // New object (absent from DB or full Scenario C rebuild).
        let storage_mode = if win_k == 1 && win_m == 0 { "MIRROR" } else { "RS" };
        let sample = &by_geom[&win_geom][0];
        let obj_size = sample.parsed.object_size;
        let shard_size = if storage_mode == "RS" {
            compute_shard_size(obj_size, win_k).unwrap_or(sample.size_bytes as usize) as u64
        } else {
            obj_size
        };
        let used_fallback = config
            .repositories
            .get(&repo_id)
            .and_then(|r| r.fallback_rs.as_ref())
            .is_some_and(|fb| {
                config
                    .repositories
                    .get(&repo_id)
                    .is_some_and(|r| r.primary_rs.k != win_k as i64 || r.primary_rs.m != win_m as i64)
                    && fb.k == win_k as i64
                    && fb.m == win_m as i64
            });

        let mut tx = db.begin_write().await?;
        let obj_id = sqlx::query(
            "INSERT INTO objects (repo_id, file_type, object_name, sha256, size_bytes, storage_mode, \
             used_fallback_rs, rs_k, rs_m, shard_size_bytes, state, created_at, updated_at) \
             VALUES (?, 'data', ?, ?, ?, ?, ?, ?, ?, ?, 'COMMITTED', ?, ?)",
        )
        .bind(&repo_id)
        .bind(&obj_name)
        .bind(&obj_name)
        .bind(obj_size as i64)
        .bind(storage_mode)
        .bind(i64::from(used_fallback))
        .bind(win_k as i64)
        .bind(win_m as i64)
        .bind(shard_size as i64)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?
        .last_insert_rowid();

        let mut winners: Vec<DiscoveredShard> = by_geom.remove(&win_geom).unwrap_or_default();
        winners.sort_by(|a, b| {
            b.mod_time
                .cmp(&a.mod_time)
                .then_with(|| a.account.provider_id.cmp(&b.account.provider_id))
                .then_with(|| a.account.id.cmp(&b.account.id))
                .then_with(|| a.remote_path.cmp(&b.remote_path))
        });

        let mut active_providers = HashSet::new();
        let mut active_indices = HashSet::new();
        let mut active_replica_accounts = HashSet::new();

        for s in winners {
            let role = if storage_mode == "MIRROR" {
                "REPLICA"
            } else if s.parsed.shard_index < win_k {
                "DATA"
            } else {
                "PARITY"
            };
            let ok_provider = !active_providers.contains(&s.account.provider_id);
            let ok_idx = if role == "REPLICA" {
                !active_replica_accounts.contains(&s.account.id)
            } else {
                !active_indices.contains(&s.parsed.shard_index)
            };
            let state = if ok_provider && ok_idx {
                active_providers.insert(s.account.provider_id.clone());
                if role == "REPLICA" {
                    active_replica_accounts.insert(s.account.id.clone());
                } else {
                    active_indices.insert(s.parsed.shard_index);
                }
                report.present_shards += 1;
                "PRESENT"
            } else {
                report.orphaned_shards += 1;
                "ORPHANED"
            };
            sqlx::query(
                "INSERT INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, \
                 remote_path, sha256, size_bytes, state, last_verified_at) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(obj_id)
            .bind(s.parsed.shard_index as i64)
            .bind(role)
            .bind(&s.account.provider_id)
            .bind(&s.account.id)
            .bind(&s.remote_path)
            .bind(&s.parsed.shard_sha256)
            .bind(s.size_bytes as i64)
            .bind(state)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }

        // All shards belonging to losing geometries are marked ORPHANED.
        for (_geom, losers) in by_geom {
            for s in losers {
                let role = if s.parsed.k == 1 && s.parsed.m == 0 {
                    "REPLICA"
                } else if s.parsed.shard_index < s.parsed.k {
                    "DATA"
                } else {
                    "PARITY"
                };
                sqlx::query(
                    "INSERT INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, \
                     remote_path, sha256, size_bytes, state, last_verified_at) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ORPHANED', ?)",
                )
                .bind(obj_id)
                .bind(s.parsed.shard_index as i64)
                .bind(role)
                .bind(&s.account.provider_id)
                .bind(&s.account.id)
                .bind(&s.remote_path)
                .bind(&s.parsed.shard_sha256)
                .bind(s.size_bytes as i64)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                report.orphaned_shards += 1;
            }
        }

        let _ = recompute_object_state_in_tx(&mut tx, obj_id, now, true).await?;
        tx.commit().await?;
        report.data_objects_reconciled += 1;
    }

    Ok(())
}

async fn recompute_managed_used_bytes(db: &Database) -> anyhow::Result<()> {
    let mut tx = db.begin_write().await?;
    sqlx::query(
        "UPDATE accounts SET managed_used_bytes = COALESCE(\
            (SELECT SUM(s.size_bytes) FROM object_shards s WHERE s.account_id = accounts.id AND s.state IN ('PRESENT', 'MIGRATING')),\
            0\
         )",
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn apply_tombstones(
    db: &Database,
    tombstones: &HashSet<(String, String, String)>,
) -> anyhow::Result<u64> {
    if tombstones.is_empty() {
        return Ok(0);
    }
    let mut deleted = 0u64;
    let mut tx = db.begin_write().await?;
    for (repo, ft, name) in tombstones {
        let res = sqlx::query(
            "DELETE FROM objects WHERE repo_id = ? AND file_type = ? AND object_name = ?",
        )
        .bind(repo)
        .bind(ft)
        .bind(name)
        .execute(&mut *tx)
        .await?;
        deleted += res.rows_affected();
    }
    tx.commit().await?;
    Ok(deleted)
}

async fn reconcile_after_catalog_restore(
    db: &Database,
    storage: Arc<dyn StorageBackend>,
    config: &AppConfig,
    staging_dir: &Path,
    state_accounts: &[AccountRef],
    t0: i64,
    report: &mut DrReport,
) -> anyhow::Result<()> {
    reconcile_config(db, config).await?;

    // Always purge restic_locks after restoring catalog.db (prevents phantom locks).
    let mut tx = db.begin_write().await?;
    report.locks_purged = sqlx::query("DELETE FROM restic_locks")
        .execute(&mut *tx)
        .await?
        .rows_affected();
    tx.commit().await?;

    let repo_ids: Vec<String> = config.repositories.keys().cloned().collect();
    let tombstones = collect_tombstones_since(
        Arc::clone(&storage),
        state_accounts,
        &repo_ids,
        staging_dir,
        t0,
    )
    .await;
    report.tombstones_applied = apply_tombstones(db, &tombstones).await?;

    let all_accounts = resolve_all_config_accounts(config);
    let meta_map = scan_all_meta(Arc::clone(&storage), &all_accounts, &repo_ids).await;
    insert_reconciled_meta(db, storage.as_ref(), staging_dir, meta_map, &tombstones, report).await?;

    let shard_map = scan_all_shards(Arc::clone(&storage), &all_accounts, &repo_ids).await;
    insert_reconciled_shards(db, config, shard_map, &tombstones, report).await?;

    recompute_managed_used_bytes(db).await?;
    report.scrub_gc_dry_run_forced = true;
    Ok(())
}

/// Scenario A: automatic Cold-Start recovery after losing the SQLite PVC.
pub async fn recover_scenario_a(
    db_path: &Path,
    storage: Arc<dyn StorageBackend>,
    config: &AppConfig,
    key_ring: &BackupKeyRing,
    staging_dir: &Path,
) -> anyhow::Result<(Database, DrReport)> {
    let state_accounts = resolve_state_provider_accounts(config, None).await;
    let (t0, source_provider, ignored_providers) =
        pull_latest_catalog(Arc::clone(&storage), &state_accounts, key_ring, staging_dir, db_path).await?;

    let db = Database::open(db_path).await?;
    let mut report = DrReport {
        scenario: "A".to_owned(),
        catalog_t0: Some(t0),
        catalog_source_provider: Some(source_provider),
        ignored_providers,
        ..Default::default()
    };
    reconcile_after_catalog_restore(&db, storage, config, staging_dir, &state_accounts, t0, &mut report).await?;
    Ok((db, report))
}

/// Scenario B: standalone recovery after total Kubernetes/Vault loss.
/// Queries all reachable Tier A `state_providers` in parallel (15 s timeout, best-effort),
/// pulls latest `catalog.db`, applies union of tombstones, pulls `_system/inventory/targets.toml.enc`,
/// and optionally pulls `_system/restic-cache/{repo}.tar.zst.enc`.
#[allow(clippy::too_many_arguments)]
pub async fn recover_scenario_b(
    db_path: &Path,
    storage: Arc<dyn StorageBackend>,
    config: &AppConfig,
    key_ring: &BackupKeyRing,
    staging_dir: &Path,
    inventory_output: Option<&Path>,
    restic_cache_dir: Option<&Path>,
) -> anyhow::Result<(Database, DrReport)> {
    let state_accounts = resolve_state_provider_accounts(config, None).await;
    let (t0, source_provider, ignored_providers) =
        pull_latest_catalog(Arc::clone(&storage), &state_accounts, key_ring, staging_dir, db_path).await?;

    let db = Database::open(db_path).await?;
    let mut report = DrReport {
        scenario: "B".to_owned(),
        catalog_t0: Some(t0),
        catalog_source_provider: Some(source_provider),
        ignored_providers,
        ..Default::default()
    };
    reconcile_after_catalog_restore(
        &db,
        Arc::clone(&storage),
        config,
        staging_dir,
        &state_accounts,
        t0,
        &mut report,
    )
    .await?;

    if let Some(inv_text) = pull_inventory_encrypted(storage.as_ref(), &state_accounts, key_ring, staging_dir).await? {
        report.inventory_pulled = true;
        if let Some(out_path) = inventory_output {
            if let Some(parent) = out_path.parent()
                && !parent.as_os_str().is_empty()
            {
                tokio::fs::create_dir_all(parent).await?;
            }
            tokio::fs::write(out_path, inv_text.as_bytes())
                .await
                .with_context(|| format!("write recovered inventory to {}", out_path.display()))?;
            tracing::info!(path = %out_path.display(), "wrote recovered targets.toml inventory");
        }
    }

    if config.recovery.sync_restic_client_cache
        && let Some(cache_root) = restic_cache_dir
    {
        for repo_id in config.repositories.keys() {
            let repo_cache = cache_root.join(repo_id);
            if let Ok(Some(_provider)) = pull_restic_client_cache(
                storage.as_ref(),
                &state_accounts,
                repo_id,
                &repo_cache,
                key_ring,
                staging_dir,
            )
            .await
            {
                report.restic_caches_pulled.push(repo_id.clone());
            }
        }
    }

    Ok((db, report))
}

/// Scenario C: full catalog rebuild from remote remotes with ZERO data egress
/// (only downloads ~155 B `meta/config`). Deduplicates shards by `(object_name, k, m)` and `ModTime`.
pub async fn rebuild_catalog_scenario_c(
    db_path: &Path,
    storage: Arc<dyn StorageBackend>,
    config: &AppConfig,
    staging_dir: &Path,
) -> anyhow::Result<(Database, DrReport)> {
    if let Some(parent) = db_path.parent()
        && !parent.as_os_str().is_empty()
    {
        tokio::fs::create_dir_all(parent).await?;
    }
    remove_db_files(db_path);
    let db = Database::open(db_path).await?;
    reconcile_config(&db, config).await?;

    let mut report = DrReport {
        scenario: "C".to_owned(),
        scrub_gc_dry_run_forced: true,
        ..Default::default()
    };

    let all_accounts = resolve_all_config_accounts(config);
    let repo_ids: Vec<String> = config.repositories.keys().cloned().collect();
    let empty_tombstones = HashSet::new();

    let meta_map = scan_all_meta(Arc::clone(&storage), &all_accounts, &repo_ids).await;
    insert_reconciled_meta(&db, storage.as_ref(), staging_dir, meta_map, &empty_tombstones, &mut report).await?;

    let shard_map = scan_all_shards(Arc::clone(&storage), &all_accounts, &repo_ids).await;
    insert_reconciled_shards(&db, config, shard_map, &empty_tombstones, &mut report).await?;

    recompute_managed_used_bytes(&db).await?;
    tracing::info!(
        meta_objects = report.meta_objects_reconciled,
        data_objects = report.data_objects_reconciled,
        present_shards = report.present_shards,
        orphaned_shards = report.orphaned_shards,
        "Scenario C catalog rebuild complete (GC forced to dry-run)"
    );
    Ok((db, report))
}

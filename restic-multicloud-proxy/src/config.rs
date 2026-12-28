use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use anyhow::{Context, bail};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct AppConfig {
    pub server: ServerConfig,
    #[serde(default)]
    pub vault: Option<VaultConfig>,
    pub cache: CacheConfig,
    #[serde(default)]
    pub quotas: QuotasConfig,
    #[serde(default)]
    pub maintenance: MaintenanceConfig,
    #[serde(default)]
    pub recovery: RecoveryConfig,
    #[serde(default)]
    pub repositories: BTreeMap<String, RepositoryConfig>,
    #[serde(default)]
    pub providers: Vec<ProviderConfig>,
    #[serde(default)]
    pub accounts: Vec<AccountConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct VaultConfig {
    pub addr: String,
    #[serde(default = "d_vault_auth_mount")] pub auth_mount: String,
    #[serde(default = "d_vault_auth_role")] pub auth_role: String,
    #[serde(default = "d_vault_kv_mount")] pub kv_mount: String,
    #[serde(default = "d_vault_rclone_prefix")] pub rclone_secret_prefix: String,
    #[serde(default = "d_vault_internal_path")] pub internal_secret_path: String,
    #[serde(default = "d_vault_debounce_ms")] pub token_sync_debounce_ms: u64,
    #[serde(default = "d_vault_poll_secs")] pub token_sync_poll_secs: u64,
    #[serde(default = "d_vault_sa_token_path")] pub sa_token_path: PathBuf,
    pub ca_cert_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MaintenanceConfig {
    #[serde(default = "d_scrub_interval_hours")] pub scrub_interval_hours: u64,
    #[serde(default = "d_deep_scrub_budget_gib")] pub deep_scrub_monthly_budget_gib: f64,
    #[serde(default = "d_keepalive_interval_days")] pub keepalive_interval_days: u64,
    #[serde(default = "d_db_backup_interval_hours")] pub db_backup_interval_hours: u64,
    #[serde(default = "d_db_backup_retention_count")] pub db_backup_retention_count: usize,
    #[serde(default = "d_heal_max_parallel_jobs")] pub heal_max_parallel_jobs: usize,
    #[serde(default = "d_scheduler_poll_ms")] pub scheduler_poll_interval_ms: u64,
    #[serde(default = "d_drain_jitter_min")] pub drain_intra_provider_jitter_min_secs: u64,
    #[serde(default = "d_drain_jitter_max")] pub drain_intra_provider_jitter_max_secs: u64,
    #[serde(default = "d_suspend_threshold")] pub suspend_error_threshold: i64,
    #[serde(default)] pub scrub_gc_dry_run: bool,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            scrub_interval_hours: d_scrub_interval_hours(),
            deep_scrub_monthly_budget_gib: d_deep_scrub_budget_gib(),
            keepalive_interval_days: d_keepalive_interval_days(),
            db_backup_interval_hours: d_db_backup_interval_hours(),
            db_backup_retention_count: d_db_backup_retention_count(),
            heal_max_parallel_jobs: d_heal_max_parallel_jobs(),
            scheduler_poll_interval_ms: d_scheduler_poll_ms(),
            drain_intra_provider_jitter_min_secs: d_drain_jitter_min(),
            drain_intra_provider_jitter_max_secs: d_drain_jitter_max(),
            suspend_error_threshold: d_suspend_threshold(),
            scrub_gc_dry_run: false,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct RecoveryConfig {
    #[serde(default)] pub state_providers: Vec<String>,
    #[serde(default)] pub sync_restic_client_cache: bool,
    #[serde(default = "d_restic_cache_max_mib")] pub restic_cache_max_mib: u64,
    #[serde(default = "d_max_parallel_restores")] pub max_parallel_restores: usize,
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        Self {
            state_providers: Vec::new(),
            sync_restic_client_cache: false,
            restic_cache_max_mib: d_restic_cache_max_mib(),
            max_parallel_restores: d_max_parallel_restores(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct QuotasConfig {
    #[serde(default = "d_soft_limit")] pub soft_limit_ratio: f64,
    #[serde(default = "d_hard_limit")] pub hard_limit_ratio: f64,
    #[serde(default = "d_bg_cap")] pub background_job_budget_cap: f64,
    #[serde(default = "d_heal_p2_cap")] pub heal_p2_budget_cap: f64,
}

impl Default for QuotasConfig {
    fn default() -> Self {
        Self {
            soft_limit_ratio: d_soft_limit(),
            hard_limit_ratio: d_hard_limit(),
            background_job_budget_cap: d_bg_cap(),
            heal_p2_budget_cap: d_heal_p2_cap(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    pub bind_addr: String,
    pub metrics_addr: String,
    #[serde(default = "d_admin")] pub admin_addr: String,
    pub tls_cert_path: Option<PathBuf>,
    pub tls_key_path: Option<PathBuf>,
    #[serde(default = "d_upload")] pub max_upload_size_mib: u64,
    #[serde(default = "d_rs_ops")] pub max_concurrent_rs_ops: usize,
    #[serde(default = "d_range_kib")] pub range_direct_threshold_kib: u64,
    #[serde(default = "d_timeout")] pub rclone_op_timeout_secs: u64,
    #[serde(default)] pub emergency_restore_mode: bool,
}

impl ServerConfig {
    pub fn max_upload_bytes(&self) -> u64 { self.max_upload_size_mib.saturating_mul(1024 * 1024) }
}

#[derive(Debug, Clone, Deserialize)]
pub struct CacheConfig {
    pub lru_dir: PathBuf,
    #[serde(default = "d_lru")] pub lru_max_size_gib: f64,
    pub staging_dir: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RepositoryConfig {
    pub policy_mode: String,
    #[serde(default)] pub append_only: bool,
    pub primary_rs: RsConfig,
    pub fallback_rs: Option<RsConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RsConfig {
    pub k: i64,
    pub m: i64,
    #[serde(default)] pub min_tier_a_shards: i64,
    #[serde(default = "d_true")] pub prefer_parity_on_tier_a: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ProviderConfig {
    pub id: String,
    pub tier: String,
    #[serde(default = "d_conc")] pub max_concurrency: i64,
    #[serde(default = "d_rps")] pub rate_limit_rps: f64,
    #[serde(default = "d_reserve")] pub tier_a_meta_reserve: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AccountConfig {
    pub id: String,
    pub provider_id: String,
    pub rclone_remote: String,
    #[serde(default)] pub rclone_base_path: String,
    pub quota_total_bytes: i64,
    pub max_file_size_bytes: Option<i64>,
    pub monthly_egress_bytes: Option<i64>,
    pub monthly_ingress_bytes: Option<i64>,
    pub rolling_24h_egress_bytes: Option<i64>,
    pub monthly_class_a_ops: Option<i64>,
    pub monthly_class_b_ops: Option<i64>,
    #[serde(default = "d_reset")] pub quota_reset_day: i64,
}

#[derive(Debug, Default, Deserialize)]
struct ProvidersFragment {
    #[serde(default)] providers: Vec<ProviderConfig>,
    #[serde(default)] accounts: Vec<AccountConfig>,
}

impl AppConfig {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        let mut cfg: Self = toml::from_str(&raw).with_context(|| format!("parse {}", path.display()))?;
        if let Some(parent) = path.parent() {
            let dir = parent.join("providers.d");
            if dir.is_dir() {
                let mut entries: Vec<PathBuf> = std::fs::read_dir(&dir)?
                    .filter_map(|e| e.ok().map(|x| x.path()))
                    .filter(|p| p.extension().is_some_and(|e| e == "toml"))
                    .collect();
                entries.sort();
                for f in entries {
                    let s = std::fs::read_to_string(&f).with_context(|| format!("read {}", f.display()))?;
                    let frag: ProvidersFragment = toml::from_str(&s).with_context(|| format!("parse {}", f.display()))?;
                    cfg.providers.extend(frag.providers);
                    cfg.accounts.extend(frag.accounts);
                }
            }
        }
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if self.server.tls_cert_path.is_some() != self.server.tls_key_path.is_some() {
            bail!("server.tls_cert_path and server.tls_key_path must both be set or both be omitted");
        }
        if let Some(ref v) = self.vault {
            if v.addr.trim().is_empty() {
                bail!("invalid vault.addr: must be non-empty");
            }
            if v.kv_mount.trim().is_empty() {
                bail!("invalid vault.kv_mount: must be non-empty");
            }
            if v.token_sync_poll_secs < 1 {
                bail!("invalid vault.token_sync_poll_secs: require >= 1");
            }
        }
        if !(self.quotas.soft_limit_ratio > 0.0
            && self.quotas.soft_limit_ratio <= self.quotas.hard_limit_ratio
            && self.quotas.hard_limit_ratio <= 1.0)
        {
            bail!("invalid quotas soft/hard limit ratios: require 0 < soft_limit_ratio <= hard_limit_ratio <= 1.0");
        }
        if !(self.quotas.background_job_budget_cap > 0.0 && self.quotas.background_job_budget_cap <= 1.0) {
            bail!("invalid quotas.background_job_budget_cap: require 0 < cap <= 1.0");
        }
        if !(self.quotas.heal_p2_budget_cap > 0.0 && self.quotas.heal_p2_budget_cap <= 1.0) {
            bail!("invalid quotas.heal_p2_budget_cap: require 0 < cap <= 1.0");
        }
        if self.maintenance.heal_max_parallel_jobs < 1 {
            bail!("invalid maintenance.heal_max_parallel_jobs: require >= 1");
        }
        if self.maintenance.deep_scrub_monthly_budget_gib < 0.0 {
            bail!("invalid maintenance.deep_scrub_monthly_budget_gib: require >= 0.0");
        }
        if self.maintenance.drain_intra_provider_jitter_min_secs > self.maintenance.drain_intra_provider_jitter_max_secs {
            bail!("invalid maintenance drain jitter bounds: min must be <= max");
        }
        if self.maintenance.suspend_error_threshold < 1 {
            bail!("invalid maintenance.suspend_error_threshold: require >= 1");
        }
        if self.repositories.is_empty() { bail!("at least one repository is required"); }
        for (id, r) in &self.repositories {
            if !matches!(r.policy_mode.as_str(), "TIER_A_MIRROR" | "HYBRID_RS" | "TIER_B_RS") {
                bail!("repo '{id}': invalid policy_mode '{}'", r.policy_mode);
            }
            if r.primary_rs.k < 1 || r.primary_rs.m < 0 { bail!("repo '{id}': invalid primary_rs"); }
        }
        let mut pids = HashSet::new();
        let mut provider_tiers = BTreeMap::new();
        for p in &self.providers {
            if !matches!(p.tier.as_str(), "A" | "B") { bail!("provider '{}': invalid tier", p.id); }
            if !pids.insert(p.id.as_str()) { bail!("duplicate provider '{}'", p.id); }
            provider_tiers.insert(p.id.as_str(), p.tier.as_str());
        }
        if self.recovery.max_parallel_restores < 1 {
            bail!("invalid recovery.max_parallel_restores: require >= 1");
        }
        for sp in &self.recovery.state_providers {
            match provider_tiers.get(sp.as_str()) {
                Some(&"A") => {}
                Some(&tier) => bail!("recovery.state_providers '{sp}' must be Tier A (found tier '{tier}')"),
                None => bail!("recovery.state_providers references unknown provider '{sp}'"),
            }
        }
        let (mut aids, mut remotes) = (HashSet::new(), HashSet::new());
        for a in &self.accounts {
            if !pids.contains(a.provider_id.as_str()) { bail!("account '{}' unknown provider '{}'", a.id, a.provider_id); }
            if !(1..=28).contains(&a.quota_reset_day) { bail!("account '{}' quota_reset_day out of 1..=28", a.id); }
            if !aids.insert(a.id.as_str()) { bail!("duplicate account '{}'", a.id); }
            if !remotes.insert(a.rclone_remote.as_str()) { bail!("duplicate remote '{}'", a.rclone_remote); }
        }
        Ok(())
    }
    pub fn effective_state_providers(&self) -> Vec<String> {
        if !self.recovery.state_providers.is_empty() {
            return self.recovery.state_providers.clone();
        }
        self.providers
            .iter()
            .filter(|p| p.tier == "A")
            .map(|p| p.id.clone())
            .collect()
    }
}

fn d_admin() -> String { "127.0.0.1:9091".to_owned() }
fn d_upload() -> u64 { 160 }
fn d_rs_ops() -> usize { 2 }
fn d_range_kib() -> u64 { 1024 }
fn d_timeout() -> u64 { 300 }
fn d_lru() -> f64 { 3.0 }
fn d_true() -> bool { true }
fn d_conc() -> i64 { 2 }
fn d_rps() -> f64 { 5.0 }
fn d_reserve() -> f64 { 0.15 }
fn d_reset() -> i64 { 1 }
fn d_soft_limit() -> f64 { 0.85 }
fn d_hard_limit() -> f64 { 0.95 }
fn d_bg_cap() -> f64 { 0.80 }
fn d_heal_p2_cap() -> f64 { 0.85 }
fn d_scrub_interval_hours() -> u64 { 24 }
fn d_deep_scrub_budget_gib() -> f64 { 20.0 }
fn d_keepalive_interval_days() -> u64 { 20 }
fn d_db_backup_interval_hours() -> u64 { 6 }
fn d_db_backup_retention_count() -> usize { 4 }
fn d_heal_max_parallel_jobs() -> usize { 2 }
fn d_scheduler_poll_ms() -> u64 { 1000 }
fn d_drain_jitter_min() -> u64 { 30 }
fn d_drain_jitter_max() -> u64 { 120 }
fn d_suspend_threshold() -> i64 { 5 }
fn d_restic_cache_max_mib() -> u64 { 512 }
fn d_max_parallel_restores() -> usize { 1 }
fn d_vault_auth_mount() -> String { "kubernetes".to_owned() }
fn d_vault_auth_role() -> String { "backup-proxy".to_owned() }
fn d_vault_kv_mount() -> String { "secret".to_owned() }
fn d_vault_rclone_prefix() -> String { "backup-proxy/rclone".to_owned() }
fn d_vault_internal_path() -> String { "backup-proxy/internal".to_owned() }
fn d_vault_debounce_ms() -> u64 { 500 }
fn d_vault_poll_secs() -> u64 { 30 }
fn d_vault_sa_token_path() -> PathBuf { PathBuf::from("/var/run/secrets/kubernetes.io/serviceaccount/token") }

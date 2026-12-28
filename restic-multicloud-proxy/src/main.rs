use std::io::Read;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use clap::{Args, Parser, Subcommand};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use restic_proxy::api::admin::{AdminState, build_admin_router};
use restic_proxy::api::auth::{AuthState, hash_password};
use restic_proxy::api::handlers::AppState;
use restic_proxy::api::router::{build_metrics_router, build_restic_router};
use restic_proxy::api::tls::{HotReloadCertResolver, build_tls_acceptor, ensure_crypto_provider, serve_https};
use restic_proxy::config::AppConfig;
use restic_proxy::db::reconcile::reconcile_config;
use restic_proxy::db::recovery::recover_dirty_state;
use restic_proxy::db::sqlite::Database;
use restic_proxy::engine::quotas::sync_accounts_about;
use restic_proxy::maintenance::scheduler::JobScheduler;
use restic_proxy::maintenance::vault::{VaultClient, VaultTokenSyncer, reconcile_remotes_with_vault};
use restic_proxy::maintenance::{MaintenanceContext, MaintenanceMetrics};
use restic_proxy::recovery::backup::run_db_backup;
use restic_proxy::recovery::crypto::BackupKeyRing;
use restic_proxy::recovery::dr::{
    has_remote_catalog_snapshot, rebuild_catalog_scenario_c, recover_scenario_a, recover_scenario_b,
};
use restic_proxy::recovery::inventory::{
    TargetsInventory, pull_restic_client_cache, push_restic_client_cache,
};
use restic_proxy::recovery::resolve_state_provider_accounts;
use restic_proxy::recovery::restore::{
    K8sRestoreOptions, RestoreMode, StandaloneRestoreOptions, StorageClassResolver,
    generate_k8s_restore_manifests, parse_kv_pairs, run_standalone_restore,
};
use restic_proxy::recovery::tombstones::{TombstoneManager, flush_pending_tombstone_jobs};
use restic_proxy::storage::limiter::LimitedStorageBackend;
use restic_proxy::storage::local_fs::LocalFsBackend;
use restic_proxy::storage::rclone::{RcloneClient, RcloneConfig};
use restic_proxy::storage::{RemoteConfigManager, StorageBackend};

#[derive(Debug, Parser)]
#[command(name = "restic-proxy", version, about = "Multi-cloud Restic REST v2 proxy (v6)")]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[arg(long, env = "PROXY_CONFIG_PATH", default_value = "./dev/config.toml")]
    config: PathBuf,
    #[arg(long, env = "DB_PATH", default_value = "./dev/data/catalog.db")]
    db_path: PathBuf,
    #[arg(long, env = "LOCAL_FS_ROOT", default_value = "./dev/mock-clouds")]
    mock_root: PathBuf,
    #[arg(long, env = "RCLONE_RC_URL")]
    rclone_rc_url: Option<String>,
    #[arg(long, env = "RCLONE_RC_USER")]
    rclone_rc_user: Option<String>,
    #[arg(long, env = "RCLONE_RC_PASS")]
    rclone_rc_pass: Option<String>,
    #[arg(long, env = "RCLONE_CONF_PATH")]
    rclone_conf_path: Option<PathBuf>,
    #[arg(long, env = "RESTIC_HTPASSWD")]
    htpasswd: Option<String>,
    #[arg(long, env = "RESTIC_HTPASSWD_FILE")]
    htpasswd_file: Option<PathBuf>,
    #[arg(long, env = "ADMIN_TOKEN")]
    admin_token: Option<String>,
    #[arg(long, env = "DB_BACKUP_KEYS")]
    db_backup_keys: Option<String>,
    #[arg(long)]
    standalone_recovery: bool,
    #[arg(long)]
    emergency_restore: bool,
    #[arg(long)]
    rebuild_catalog_from_remotes: bool,
    #[arg(long)]
    inventory_output: Option<PathBuf>,
    #[arg(long)]
    restic_cache_dir: Option<PathBuf>,
    #[arg(long, env = "VAULT_TOKEN")]
    vault_token: Option<String>,
    #[arg(long)]
    no_vault: bool,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Generate an Argon2id PHC hash suitable for RESTIC_HTPASSWD.
    HashPassword {
        /// Password to hash (reads from stdin if omitted).
        password: Option<String>,
    },
    /// Call the local protected Admin API (127.0.0.1:9091).
    Admin(AdminCliArgs),
    /// Generate priority-ordered Kubernetes PVC and Restore Job manifests from targets.toml.
    RestoreK8s(RestoreK8sArgs),
    /// Orchestrate standalone disk restores from targets.toml against a running proxy.
    RestoreStandalone(RestoreStandaloneArgs),
    /// Push or pull the optional Restic client metadata cache to/from Tier A state providers.
    SyncResticCache(SyncResticCacheArgs),
}

#[derive(Debug, Args)]
struct AdminCliArgs {
    #[arg(long, env = "ADMIN_URL", default_value = "http://127.0.0.1:9091")]
    admin_url: String,
    #[arg(long, env = "ADMIN_TOKEN")]
    admin_token: Option<String>,
    #[command(subcommand)]
    action: AdminAction,
}

#[derive(Debug, Subcommand)]
enum AdminAction {
    /// Show proxy status, account/object counts, backup state, and background job queues.
    Status,
    /// Reload config.toml / providers.d / htpasswd, purge Argon2 cache, and hot-add new accounts.
    Reload {
        #[arg(long)]
        force_vault: bool,
    },
    /// Gracefully drain an account to another provider or intra-provider sub-account.
    Drain { account_id: String },
    /// Permanently mark an account (or provider with --provider) DEAD and schedule healing.
    MarkDead {
        id: String,
        #[arg(long)]
        provider: bool,
    },
    /// Disable scrub GC dry-run mode so orphan deletions execute.
    ScrubGcEnable,
    /// Trigger an immediate Light Scrub across all 256 hex prefixes.
    ScrubLight,
    /// Trigger an immediate Deep Scrub (optionally overriding monthly byte budget).
    ScrubDeep {
        #[arg(long)]
        budget_bytes: Option<u64>,
    },
    /// Trigger keep-alive touches on active accounts.
    Keepalive {
        #[arg(long)]
        force: bool,
    },
    /// Trigger an immediate streaming encrypted BACKUP_DB to Tier A state providers.
    BackupDb,
    /// Validate, encrypt, and replicate targets.toml to _system/inventory/targets.toml.enc.
    PushInventory { targets_path: PathBuf },
}

#[derive(Debug, Args)]
struct RestoreK8sArgs {
    #[arg(long)]
    targets: PathBuf,
    #[arg(long)]
    target: Option<String>,
    #[arg(long, default_value = "dr")]
    mode: String,
    #[arg(long)]
    timestamp: Option<String>,
    #[arg(long)]
    override_storage_class: Option<String>,
    #[arg(long = "storage-class-map")]
    storage_class_map: Vec<String>,
    #[arg(long, default_value = "http://backup-proxy.backups.svc:8080")]
    restic_repo_base: String,
    #[arg(long, default_value = "restic/restic:0.19.1")]
    restic_image: String,
    #[arg(long, default_value = "restic-restore-env")]
    restic_secret_name: String,
    #[arg(long)]
    output: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct RestoreStandaloneArgs {
    #[arg(long)]
    targets: PathBuf,
    #[arg(long, env = "PROXY_CONFIG_PATH")]
    config: Option<PathBuf>,
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    repo_base_url: String,
    #[arg(long = "path-map")]
    path_map: Vec<String>,
    #[arg(long)]
    target: Option<String>,
    #[arg(long)]
    max_parallel: Option<usize>,
    #[arg(long, default_value = "restic")]
    restic_bin: String,
    #[arg(long)]
    restic_cache_dir: Option<PathBuf>,
    #[arg(long)]
    dry_run: bool,
}

#[derive(Debug, Args)]
struct SyncResticCacheArgs {
    #[arg(long, env = "PROXY_CONFIG_PATH", default_value = "./dev/config.toml")]
    config: PathBuf,
    #[arg(long)]
    repo: String,
    #[arg(long)]
    cache_dir: PathBuf,
    #[arg(long)]
    direction: String,
    #[arg(long, env = "DB_BACKUP_KEYS")]
    db_backup_keys: String,
    #[arg(long, env = "RCLONE_RC_URL")]
    rclone_rc_url: Option<String>,
    #[arg(long, env = "RCLONE_RC_USER")]
    rclone_rc_user: Option<String>,
    #[arg(long, env = "RCLONE_RC_PASS")]
    rclone_rc_pass: Option<String>,
    #[arg(long, env = "LOCAL_FS_ROOT", default_value = "./dev/mock-clouds")]
    local_fs_root: PathBuf,
}

async fn run_admin_cli(args: AdminCliArgs) -> anyhow::Result<()> {
    let base = args.admin_url.trim_end_matches('/');
    let mut raw_body: Option<String> = None;
    let (method, path) = match args.action {
        AdminAction::Status => (reqwest::Method::GET, "/admin/status".to_owned()),
        AdminAction::Reload { force_vault } => {
            let p = if force_vault { "/admin/reload?force_vault=true" } else { "/admin/reload" };
            (reqwest::Method::POST, p.to_owned())
        }
        AdminAction::Drain { account_id } => (reqwest::Method::POST, format!("/admin/accounts/{account_id}/drain")),
        AdminAction::MarkDead { id, provider } => {
            if provider {
                (reqwest::Method::POST, format!("/admin/providers/{id}/mark-dead"))
            } else {
                (reqwest::Method::POST, format!("/admin/accounts/{id}/mark-dead"))
            }
        }
        AdminAction::ScrubGcEnable => (reqwest::Method::POST, "/admin/scrub-gc-enable".to_owned()),
        AdminAction::ScrubLight => (reqwest::Method::POST, "/admin/scrub/light".to_owned()),
        AdminAction::ScrubDeep { budget_bytes } => match budget_bytes {
            Some(b) => (reqwest::Method::POST, format!("/admin/scrub/deep?budget_bytes={b}")),
            None => (reqwest::Method::POST, "/admin/scrub/deep".to_owned()),
        },
        AdminAction::Keepalive { force } => {
            let p = if force { "/admin/keepalive?force=true" } else { "/admin/keepalive" };
            (reqwest::Method::POST, p.to_owned())
        }
        AdminAction::BackupDb => (reqwest::Method::POST, "/admin/backup-db".to_owned()),
        AdminAction::PushInventory { targets_path } => {
            let content = std::fs::read_to_string(&targets_path)
                .with_context(|| format!("read targets file {}", targets_path.display()))?;
            raw_body = Some(content);
            (reqwest::Method::POST, "/admin/inventory/push".to_owned())
        }
    };

    let url = format!("{base}{path}");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(300))
        .build()
        .context("build admin HTTP client")?;
    let mut req = client.request(method, &url);
    if let Some(tok) = args.admin_token.as_deref().filter(|s| !s.is_empty()) {
        req = req.bearer_auth(tok);
    }
    if let Some(body) = raw_body {
        req = req.body(body);
    }

    let resp = req.send().await.with_context(|| format!("request failed: {url}"))?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if status.is_success() {
        println!("{body}");
        Ok(())
    } else {
        eprintln!("HTTP {}: {}", status.as_u16(), body);
        std::process::exit(1);
    }
}

fn run_restore_k8s_cli(args: RestoreK8sArgs) -> anyhow::Result<()> {
    let inv = TargetsInventory::load(&args.targets)?;
    let mode = match args.mode.as_str() {
        "dr" => RestoreMode::Dr,
        "swap" => {
            let ts = args
                .timestamp
                .unwrap_or_else(|| restic_proxy::db::sqlite::unix_now().to_string());
            RestoreMode::Swap { timestamp: ts }
        }
        other => bail!("invalid --mode '{other}' (expected 'dr' or 'swap')"),
    };
    let sc_map = parse_kv_pairs(&args.storage_class_map)?;
    let opts = K8sRestoreOptions {
        mode,
        sc_resolver: StorageClassResolver {
            override_all: args.override_storage_class,
            map: sc_map,
        },
        restic_repo_base: args.restic_repo_base,
        restic_image: args.restic_image,
        target_filter: args.target,
        restic_secret_name: args.restic_secret_name,
    };
    let yaml = generate_k8s_restore_manifests(&inv, &opts)?;
    if let Some(out_path) = args.output {
        if let Some(parent) = out_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&out_path, yaml.as_bytes())?;
    } else {
        print!("{yaml}");
    }
    Ok(())
}

async fn run_restore_standalone_cli(args: RestoreStandaloneArgs) -> anyhow::Result<()> {
    let inv = TargetsInventory::load(&args.targets)?;
    let default_parallel = if let Some(cfg_path) = args.config.as_ref() {
        AppConfig::load(cfg_path)?.recovery.max_parallel_restores
    } else {
        1
    };
    let max_parallel = args.max_parallel.unwrap_or(default_parallel).max(1);
    let raw_map = parse_kv_pairs(&args.path_map)?;
    let path_map = raw_map.into_iter().map(|(k, v)| (k, PathBuf::from(v))).collect();
    let opts = StandaloneRestoreOptions {
        repo_base_url: args.repo_base_url,
        path_map,
        target_filter: args.target,
        max_parallel_restores: max_parallel,
        restic_bin: args.restic_bin,
        restic_cache_dir: args.restic_cache_dir,
        dry_run: args.dry_run,
    };
    let results = run_standalone_restore(&inv, &opts).await?;
    println!("{}", serde_json::to_string_pretty(&results)?);
    if results.iter().any(|r| r.status == "failed") {
        std::process::exit(1);
    }
    Ok(())
}

async fn run_sync_restic_cache_cli(args: SyncResticCacheArgs) -> anyhow::Result<()> {
    let cfg = AppConfig::load(&args.config)?;
    let key_ring = BackupKeyRing::parse(&args.db_backup_keys)?;
    let (storage, _, _) = init_inner_storage(
        args.rclone_rc_url.as_deref(),
        args.rclone_rc_user.clone(),
        args.rclone_rc_pass.clone(),
        &args.local_fs_root,
        Duration::from_secs(cfg.server.rclone_op_timeout_secs),
    )
    .await?;

    match args.direction.as_str() {
        "push" => {
            let uploaded = push_restic_client_cache(
                &cfg,
                &args.repo,
                &args.cache_dir,
                storage,
                &key_ring,
                &cfg.cache.staging_dir,
            )
            .await?;
            println!("{}", serde_json::json!({ "direction": "push", "uploaded_providers": uploaded }));
        }
        "pull" => {
            let state_accounts = resolve_state_provider_accounts(&cfg, None).await;
            let pulled = pull_restic_client_cache(
                storage.as_ref(),
                &state_accounts,
                &args.repo,
                &args.cache_dir,
                &key_ring,
                &cfg.cache.staging_dir,
            )
            .await?;
            println!("{}", serde_json::json!({ "direction": "pull", "source_provider": pulled }));
        }
        other => bail!("invalid --direction '{other}' (expected 'push' or 'pull')"),
    }
    Ok(())
}

type StorageInit = (
    Arc<dyn StorageBackend>,
    Option<Arc<dyn RemoteConfigManager>>,
    Option<Arc<RcloneClient>>,
);

async fn init_inner_storage(
    rc_url: Option<&str>,
    rc_user: Option<String>,
    rc_pass: Option<String>,
    mock_root: &std::path::Path,
    op_timeout: Duration,
) -> anyhow::Result<StorageInit> {
    if let Some(rc_url) = rc_url.filter(|s| !s.trim().is_empty()) {
        let rc_cfg = RcloneConfig::new(rc_url, rc_user, rc_pass, op_timeout);
        let client = Arc::new(RcloneClient::new(rc_cfg).context("init rclone client")?);
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match client.health_check().await {
                Ok(()) => break,
                Err(e) if Instant::now() < deadline => {
                    tracing::info!(error = %e, "waiting for rclone-rcd readiness...");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => return Err(anyhow::anyhow!("rclone-rcd not ready after 30s: {e}")),
            }
        }
        tracing::info!(rc_url = %rc_url, "using rclone-rcd storage backend");
        let rc_mgr: Arc<dyn RemoteConfigManager> = client.clone();
        Ok((client.clone(), Some(rc_mgr), Some(client)))
    } else {
        let local = Arc::new(LocalFsBackend::new(mock_root));
        local.health_check().await.context("local storage health check failed")?;
        tracing::info!(mock_root = %mock_root.display(), "using LocalFsBackend");
        Ok((local, None, None))
    }
}

fn load_auth_state(cli: &Cli) -> anyhow::Result<AuthState> {
    if let Some(ref content) = cli.htpasswd && !content.trim().is_empty() {
        return AuthState::from_htpasswd(content).context("parse RESTIC_HTPASSWD");
    }
    if let Some(ref path) = cli.htpasswd_file {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("read RESTIC_HTPASSWD_FILE {}", path.display()))?;
        if !content.trim().is_empty() {
            return AuthState::from_htpasswd(&content).context("parse RESTIC_HTPASSWD_FILE");
        }
    }
    Ok(AuthState::disabled())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Some(Command::HashPassword { password }) => {
            let pw = match password {
                Some(p) => p,
                None => {
                    let mut buf = String::new();
                    std::io::stdin().read_to_string(&mut buf).context("read password from stdin")?;
                    buf.trim_end_matches(['\r', '\n']).to_owned()
                }
            };
            println!("{}", hash_password(&pw)?);
            return Ok(());
        }
        Some(Command::Admin(args)) => return run_admin_cli(args).await,
        Some(Command::RestoreK8s(args)) => return run_restore_k8s_cli(args),
        Some(Command::RestoreStandalone(args)) => return run_restore_standalone_cli(args).await,
        Some(Command::SyncResticCache(args)) => return run_sync_restic_cache_cli(args).await,
        None => {}
    }

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    ensure_crypto_provider();

    let mut cfg_val = AppConfig::load(&cli.config)?;
    if cli.emergency_restore {
        cfg_val.server.emergency_restore_mode = true;
        tracing::warn!("emergency_restore_mode ENABLED via CLI flag");
    }
    let config = Arc::new(cfg_val);
    std::fs::create_dir_all(&config.cache.staging_dir)?;
    std::fs::create_dir_all(&config.cache.lru_dir)?;

    let db_dirty = Arc::new(AtomicBool::new(false));
    let maint_metrics = Arc::new(MaintenanceMetrics::with_dirty(
        config.maintenance.scrub_gc_dry_run,
        Arc::clone(&db_dirty),
    ));

    let mut key_ring: Option<Arc<BackupKeyRing>> = match cli.db_backup_keys.as_deref().filter(|s| !s.trim().is_empty()) {
        Some(spec) => Some(Arc::new(BackupKeyRing::parse(spec).context("parse DB_BACKUP_KEYS")?)),
        None => None,
    };
    let mut auth_state = load_auth_state(&cli)?;

    let vault_client: Option<Arc<VaultClient>> = if !cli.no_vault && let Some(ref vcfg) = config.vault {
        let vc = Arc::new(VaultClient::new(
            vcfg.clone(),
            cli.vault_token.clone(),
            Arc::clone(&maint_metrics),
        )?);
        vc.authenticate().await.context("initial Vault authentication failed")?;
        let internal = vc.read_internal_secrets().await.context("read internal secrets from Vault")?;
        if let Some(ref ht) = internal.restic_htpasswd {
            auth_state = AuthState::from_htpasswd(ht).context("parse Vault RESTIC_HTPASSWD")?;
            tracing::info!("loaded RESTIC_HTPASSWD from Vault");
        }
        if let Some(ref keys_spec) = internal.db_backup_keys {
            key_ring = Some(Arc::new(BackupKeyRing::parse(keys_spec).context("parse Vault DB_BACKUP_KEYS")?));
            tracing::info!("loaded DB_BACKUP_KEYS from Vault");
        }
        Some(vc)
    } else {
        None
    };

    let auth = Arc::new(auth_state);
    tracing::info!(
        auth_enabled = auth.is_enabled(),
        db_backup_keys_loaded = key_ring.is_some(),
        vault_enabled = vault_client.is_some(),
        tls_enabled = config.server.tls_cert_path.is_some(),
        "configuration loaded"
    );

    // Initialize storage backend BEFORE DB migrations/DR so Tier A is reachable immediately.
    let (inner_storage, remote_config, rclone_client) = init_inner_storage(
        cli.rclone_rc_url.as_deref(),
        cli.rclone_rc_user.clone(),
        cli.rclone_rc_pass.clone(),
        &cli.mock_root,
        Duration::from_secs(config.server.rclone_op_timeout_secs),
    )
    .await?;

    if let Some(ref vc) = vault_client
        && let Some(ref rc) = remote_config
    {
        let vr = reconcile_remotes_with_vault(
            vc,
            rc.as_ref(),
            &config.accounts,
            cli.rclone_conf_path.as_deref(),
            false,
        )
        .await
        .context("initial Vault remote reconciliation failed")?;
        tracing::info!(
            created = vr.created.len(),
            updated = vr.updated_from_vault.len(),
            pushed = vr.pushed_to_vault.len(),
            skipped = vr.skipped_missing_in_vault.len(),
            failed = vr.failed.len(),
            "initial Vault remote reconciliation completed"
        );
        if !vr.failed.is_empty() {
            maint_metrics.inc_vault_sync_errors();
        }
    }

    let vault_syncer: Option<Arc<VaultTokenSyncer>> = if let Some(ref vc) = vault_client
        && let Some(ref conf_path) = cli.rclone_conf_path
    {
        Some(Arc::new(VaultTokenSyncer::new(
            Arc::clone(vc),
            conf_path.clone(),
            config.accounts.iter().map(|a| a.rclone_remote.clone()),
        )))
    } else {
        None
    };

    let mut post_dr_dry_run = false;
    let db = if cli.rebuild_catalog_from_remotes {
        tracing::warn!("starting Scenario C: --rebuild-catalog-from-remotes");
        let (db, rep) = rebuild_catalog_scenario_c(
            &cli.db_path,
            Arc::clone(&inner_storage),
            &config,
            &config.cache.staging_dir,
        )
        .await?;
        tracing::info!(?rep, "Scenario C rebuild completed");
        post_dr_dry_run = true;
        db
    } else if cli.standalone_recovery {
        let kr = key_ring
            .as_ref()
            .context("--standalone-recovery requires DB_BACKUP_KEYS")?;
        tracing::warn!("starting Scenario B: --standalone-recovery");
        let (db, rep) = recover_scenario_b(
            &cli.db_path,
            Arc::clone(&inner_storage),
            &config,
            kr,
            &config.cache.staging_dir,
            cli.inventory_output.as_deref(),
            cli.restic_cache_dir.as_deref(),
        )
        .await?;
        tracing::info!(?rep, "Scenario B recovery completed");
        post_dr_dry_run = true;
        db
    } else if !cli.db_path.exists() {
        let state_accounts = resolve_state_provider_accounts(&config, None).await;
        if let Some(ref kr) = key_ring
            && !state_accounts.is_empty()
            && has_remote_catalog_snapshot(Arc::clone(&inner_storage), &state_accounts).await
        {
            tracing::warn!("catalog.db missing but remote snapshot found; starting Scenario A recovery");
            let (db, rep) = recover_scenario_a(
                &cli.db_path,
                Arc::clone(&inner_storage),
                &config,
                kr,
                &config.cache.staging_dir,
            )
            .await?;
            tracing::info!(?rep, "Scenario A recovery completed");
            post_dr_dry_run = true;
            db
        } else {
            let db = Database::open(&cli.db_path).await?;
            reconcile_config(&db, &config).await?;
            db
        }
    } else {
        let db = Database::open_without_migrations(&cli.db_path).await?;
        if db.has_pending_migrations().await? {
            if let Some(ref kr) = key_ring {
                tracing::info!("pending SQLite migrations detected; triggering pre-migration BACKUP_DB");
                let rep = run_db_backup(
                    &db,
                    Arc::clone(&inner_storage),
                    &config,
                    kr,
                    &config.cache.staging_dir,
                    Some(resolve_state_provider_accounts(&config, None).await),
                    Some(Instant::now() + Duration::from_secs(60)),
                    "pre-migration",
                )
                .await
                .context("pre-migration BACKUP_DB failed")?;
                tracing::info!(t0 = rep.t0, "pre-migration BACKUP_DB completed");
            } else {
                tracing::warn!("pending SQLite migrations detected, but DB_BACKUP_KEYS is unset; skipping pre-migration backup");
            }
            db.run_migrations().await?;
        }
        reconcile_config(&db, &config).await?;
        db
    };

    let limited = Arc::new(
        LimitedStorageBackend::new(
            inner_storage,
            &config.providers,
            Some(db.clone()),
            Duration::from_secs(60),
        )
        .with_suspend_threshold(config.maintenance.suspend_error_threshold)
        .with_metrics(Arc::clone(&maint_metrics)),
    );
    let limiter = limited.limiter();
    let storage: Arc<dyn StorageBackend> = limited;

    let shared_config = Arc::new(RwLock::new((*config).clone()));
    let tombstones = Arc::new(TombstoneManager::new(
        db.clone(),
        Arc::clone(&storage),
        Arc::clone(&shared_config),
        config.cache.staging_dir.clone(),
    ));

    let ready = Arc::new(AtomicBool::new(false));
    let state = AppState::with_all(
        db.clone(),
        Arc::clone(&storage),
        Arc::clone(&config),
        Arc::clone(&ready),
        Arc::clone(&auth),
        Arc::clone(&db_dirty),
        Some(Arc::clone(&tombstones)),
        Arc::clone(&maint_metrics),
    )?;

    let report = recover_dirty_state(&db, &config.cache.staging_dir, &state.cache).await?;
    tracing::info!(
        orphaned_shards = report.orphaned_shards,
        enqueued_delete_jobs = report.enqueued_delete_jobs,
        cleaned_uploading_objects = report.cleaned_uploading_objects,
        restored_migrating_shards = report.restored_migrating_shards,
        released_expired_jobs = report.released_expired_jobs,
        purged_staging_entries = report.purged_staging_entries,
        reindexed_lru_files = report.reindexed_lru_files,
        reindexed_lru_bytes = report.reindexed_lru_bytes,
        "recover_dirty_state completed"
    );

    let synced_about = sync_accounts_about(&db, storage.as_ref()).await;
    tracing::info!(synced_about, "initial operations/about sync completed");

    let initial_gc_dry_run = config.maintenance.scrub_gc_dry_run || post_dr_dry_run;
    maint_metrics.scrub_gc_dry_run.store(initial_gc_dry_run, Ordering::Release);
    let shared_key_ring = Arc::new(RwLock::new(key_ring.clone()));
    let maint_ctx = MaintenanceContext {
        db: db.clone(),
        storage: Arc::clone(&storage),
        codec: state.codec.clone(),
        cache: Arc::clone(&state.cache),
        reader: Arc::clone(&state.reader),
        config: Arc::clone(&shared_config),
        auth: Arc::clone(&auth),
        limiter: Some(limiter),
        remote_config: remote_config.clone(),
        config_path: Some(cli.config.clone()),
        htpasswd_file: cli.htpasswd_file.clone(),
        rclone_conf_path: cli.rclone_conf_path.clone(),
        key_ring: shared_key_ring,
        tombstones: Some(tombstones),
        vault: vault_client.clone(),
        vault_syncer: vault_syncer.clone(),
        metrics: Arc::clone(&maint_metrics),
    };

    let admin_state = AdminState::new(maint_ctx.clone(), cli.admin_token.clone(), Arc::clone(&ready));

    let (tx, _) = tokio::sync::broadcast::channel::<()>(1);
    let (rx1, mut rx2, mut rx3, rx_sched) = (tx.subscribe(), tx.subscribe(), tx.subscribe(), tx.subscribe());

    let tls_setup = match (&config.server.tls_cert_path, &config.server.tls_key_path) {
        (Some(cert), Some(key)) => {
            let resolver = HotReloadCertResolver::new(cert.clone(), key.clone())
                .context("load initial TLS certificate")?;
            let watcher_handle = resolver
                .spawn_watcher(tx.subscribe())
                .context("spawn TLS hot-reload watcher")?;
            let acceptor = build_tls_acceptor(Arc::clone(&resolver))?;
            Some((acceptor, watcher_handle))
        }
        _ => None,
    };

    let vault_renew_handle = vault_client
        .as_ref()
        .map(|vc| vc.spawn_token_renewer(tx.subscribe()));
    let vault_watch_handle = if let Some(ref syncer) = vault_syncer {
        Some(syncer.spawn_watcher(tx.subscribe()).context("spawn Vault OAuth2 token watcher")?)
    } else {
        None
    };

    // Lightweight watchdog detecting rclone-rcd crashes/restarts (core/pid) and re-injecting remotes from Vault.
    let watchdog_handle = rclone_client.map(|rc| {
        if vault_client.is_some() {
            maint_metrics.vault_watchdog_active.store(true, Ordering::Release);
        }
        let mut rx_wd = tx.subscribe();
        let metrics_wd = Arc::clone(&maint_metrics);
        let vault_wd = vault_client.clone();
        let cfg_wd = Arc::clone(&shared_config);
        let conf_path_wd = cli.rclone_conf_path.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(2));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await;
            let mut was_down = false;
            let mut last_epoch = rc.pid_epoch();
            loop {
                tokio::select! {
                    _ = rx_wd.recv() => break,
                    _ = interval.tick() => {
                        match rc.check_pid().await {
                            Ok((_pid, changed)) => {
                                let cur_epoch = rc.pid_epoch();
                                let epoch_changed = cur_epoch != last_epoch;
                                last_epoch = cur_epoch;
                                let pending = metrics_wd.sidecar_resync_pending.load(Ordering::Acquire);
                                if changed || epoch_changed || was_down || pending {
                                    tracing::warn!(changed, epoch_changed, was_down, pending, "rclone-rcd recovered or restarted; resyncing remotes");
                                    if let Some(ref vc) = vault_wd {
                                        metrics_wd.sidecar_resync_pending.store(true, Ordering::Release);
                                        let accounts = cfg_wd.read().unwrap_or_else(|e| e.into_inner()).accounts.clone();
                                        match reconcile_remotes_with_vault(vc, rc.as_ref(), &accounts, conf_path_wd.as_deref(), false).await {
                                            Ok(vr) => {
                                                tracing::info!(created = vr.created.len(), updated = vr.updated_from_vault.len(), pushed = vr.pushed_to_vault.len(), "sidecar recovery Vault reconcile complete");
                                                was_down = false;
                                                metrics_wd.sidecar_resync_pending.store(false, Ordering::Release);
                                                metrics_wd.set_sidecar_unavailable(false);
                                            }
                                            Err(e) => {
                                                tracing::error!(error = %e, "sidecar recovery Vault reconcile failed");
                                                metrics_wd.inc_vault_sync_errors();
                                                was_down = true;
                                                metrics_wd.set_sidecar_unavailable(true);
                                            }
                                        }
                                    } else {
                                        was_down = false;
                                        metrics_wd.sidecar_resync_pending.store(false, Ordering::Release);
                                        metrics_wd.set_sidecar_unavailable(false);
                                    }
                                } else {
                                    metrics_wd.set_sidecar_unavailable(false);
                                }
                            }
                            Err(_) => {
                                was_down = true;
                                if vault_wd.is_some() {
                                    metrics_wd.sidecar_resync_pending.store(true, Ordering::Release);
                                }
                                metrics_wd.set_sidecar_unavailable(true);
                            }
                        }
                    }
                }
            }
        })
    });

    ready.store(true, Ordering::Release);

    let restic_l = TcpListener::bind(&config.server.bind_addr).await?;
    let metrics_l = TcpListener::bind(&config.server.metrics_addr).await?;
    let admin_l = TcpListener::bind(&config.server.admin_addr).await?;
    let tls_active = tls_setup.is_some();
    tracing::info!(
        restic = %config.server.bind_addr,
        metrics = %config.server.metrics_addr,
        admin = %config.server.admin_addr,
        tls = tls_active,
        vault = vault_client.is_some(),
        scrub_gc_dry_run = initial_gc_dry_run,
        no_vault = cli.no_vault,
        "restic-proxy v6 started"
    );

    let scheduler_handle = tokio::spawn(JobScheduler::new(maint_ctx.clone()).run(rx_sched));

    let restic_state = state.clone();
    let (acceptor_opt, tls_watcher_handle) = match tls_setup {
        Some((a, wh)) => (Some(a), Some(wh)),
        None => (None, None),
    };
    let mut h1: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
        if let Some(acceptor) = acceptor_opt {
            serve_https(restic_l, build_restic_router(restic_state), acceptor, rx1).await
        } else {
            let mut rx_http = rx1;
            axum::serve(restic_l, build_restic_router(restic_state))
                .with_graceful_shutdown(async move { let _ = rx_http.recv().await; })
                .await
                .map_err(anyhow::Error::from)
        }
    });
    let mut h2 = tokio::spawn(async move {
        axum::serve(metrics_l, build_metrics_router(state))
            .with_graceful_shutdown(async move { let _ = rx2.recv().await; })
            .await
    });
    let mut h3 = tokio::spawn(async move {
        axum::serve(admin_l, build_admin_router(admin_state))
            .with_graceful_shutdown(async move { let _ = rx3.recv().await; })
            .await
    });

    // Wait indefinitely for SIGINT/SIGTERM or an unexpected server exit.
    let (mut h1_done, mut h2_done, mut h3_done) = (false, false, false);
    tokio::select! {
        () = wait_signal() => {
            tracing::info!("shutdown signal received; starting graceful drain");
        }
        r = &mut h1 => {
            h1_done = true;
            if let Ok(Err(e)) = r { tracing::error!(error = %e, "restic server exited unexpectedly"); }
        }
        r = &mut h2 => {
            h2_done = true;
            if let Ok(Err(e)) = r { tracing::error!(error = %e, "metrics server exited unexpectedly"); }
        }
        r = &mut h3 => {
            h3_done = true;
            if let Ok(Err(e)) = r { tracing::error!(error = %e, "admin server exited unexpectedly"); }
        }
    }

    ready.store(false, Ordering::Release);
    let _ = tx.send(());

    // Wait up to 45 s AFTER SIGTERM for in-flight HTTP transfers and background workers.
    match tokio::time::timeout(Duration::from_secs(45), async {
        if !h1_done && let Ok(Err(e)) = h1.await {
            tracing::warn!(error = %e, "restic server error during shutdown");
        }
        if !h2_done && let Ok(Err(e)) = h2.await {
            tracing::warn!(error = %e, "metrics server error during shutdown");
        }
        if !h3_done && let Ok(Err(e)) = h3.await {
            tracing::warn!(error = %e, "admin server error during shutdown");
        }
        let _ = scheduler_handle.await;
        if let Some(wh) = tls_watcher_handle { let _ = wh.await; }
        if let Some(vh) = vault_renew_handle { let _ = vh.await; }
        if let Some(vw) = vault_watch_handle { let _ = vw.await; }
        if let Some(wd) = watchdog_handle { let _ = wd.await; }
    })
    .await
    {
        Ok(()) => {}
        Err(_) => tracing::warn!("timed out after 45s waiting for in-flight transfers during SIGTERM"),
    }

    // Flush OAuth2 tokens to Vault synchronously (10 s budget).
    if let Some(ref syncer) = vault_syncer {
        match tokio::time::timeout(Duration::from_secs(10), syncer.sync_changed_tokens_once()).await {
            Ok(Ok(n)) if n > 0 => tracing::info!(synced = n, "flushed OAuth2 tokens to Vault during shutdown"),
            Ok(Ok(_)) => {}
            Ok(Err(e)) => tracing::warn!(error = %e, "OAuth2 token flush during shutdown failed"),
            Err(_) => tracing::warn!("OAuth2 token flush during shutdown timed out after 10s"),
        }
    }

    // Flush pending tombstones (10 s budget).
    let flushed = flush_pending_tombstone_jobs(&db, storage.as_ref(), &config.cache.staging_dir, Duration::from_secs(10)).await;
    if flushed > 0 {
        tracing::info!(flushed, "flushed pending tombstone jobs during shutdown");
    }

    // Final BACKUP_DB if dirty, strictly bounded to 60 s.
    if db_dirty.load(Ordering::Acquire) {
        if let Some(kr) = maint_ctx.current_key_ring() {
            tracing::info!("db_dirty=true at shutdown; running BACKUP_DB with 60s budget");
            let cfg_now = maint_ctx.current_config();
            match run_db_backup(
                &db,
                Arc::clone(&storage),
                &cfg_now,
                &kr,
                &cfg_now.cache.staging_dir,
                None,
                Some(Instant::now() + Duration::from_secs(60)),
                "sigterm",
            )
            .await
            {
                Ok(rep) => {
                    maint_metrics.record_db_backup_success(rep.t0);
                    tracing::info!(t0 = rep.t0, uploaded = ?rep.uploaded_providers, "shutdown BACKUP_DB succeeded");
                }
                Err(e) => {
                    tracing::warn!(error = %e, "shutdown BACKUP_DB failed or timed out");
                }
            }
        } else {
            tracing::debug!("db_dirty=true at shutdown, but DB_BACKUP_KEYS is unset; skipping BACKUP_DB");
        }
    }

    db.wal_checkpoint_truncate().await?;
    tracing::info!("restic-proxy v6 stopped cleanly");
    Ok(())
}

async fn wait_signal() {
    let ctrl_c = async { let _ = tokio::signal::ctrl_c().await; };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) { s.recv().await; }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { () = ctrl_c => {}, () = term => {} }
}

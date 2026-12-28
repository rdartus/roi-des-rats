use std::io::Read;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use anyhow::Context;
use clap::{Args, Parser, Subcommand};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use restic_proxy::api::admin::{AdminState, build_admin_router};
use restic_proxy::api::auth::{AuthState, hash_password};
use restic_proxy::api::handlers::AppState;
use restic_proxy::api::router::{build_metrics_router, build_restic_router};
use restic_proxy::config::AppConfig;
use restic_proxy::db::reconcile::reconcile_config;
use restic_proxy::db::recovery::recover_dirty_state;
use restic_proxy::db::sqlite::Database;
use restic_proxy::engine::quotas::sync_accounts_about;
use restic_proxy::maintenance::scheduler::JobScheduler;
use restic_proxy::maintenance::{MaintenanceContext, MaintenanceMetrics};
use restic_proxy::storage::limiter::LimitedStorageBackend;
use restic_proxy::storage::local_fs::LocalFsBackend;
use restic_proxy::storage::rclone::{RcloneClient, RcloneConfig};
use restic_proxy::storage::{RemoteConfigManager, StorageBackend};

#[derive(Debug, Parser)]
#[command(name = "restic-proxy", version, about = "Multi-cloud Restic REST v2 proxy (v4)")]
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
    #[arg(long, default_value_t = true)]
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
    /// Show proxy status, account/object counts, and background job queues.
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
}

async fn run_admin_cli(args: AdminCliArgs) -> anyhow::Result<()> {
    let base = args.admin_url.trim_end_matches('/');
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
        Some(Command::Admin(args)) => {
            return run_admin_cli(args).await;
        }
        None => {}
    }

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let config = Arc::new(AppConfig::load(&cli.config)?);
    std::fs::create_dir_all(&config.cache.staging_dir)?;
    std::fs::create_dir_all(&config.cache.lru_dir)?;

    let auth = Arc::new(load_auth_state(&cli)?);
    tracing::info!(auth_enabled = auth.is_enabled(), "auth configuration loaded");

    let db = Database::open(&cli.db_path).await?;
    reconcile_config(&db, &config).await?;

    let (inner_storage, remote_config): (Arc<dyn StorageBackend>, Option<Arc<dyn RemoteConfigManager>>) =
        if let Some(rc_url) = cli.rclone_rc_url.as_deref().filter(|s| !s.trim().is_empty()) {
            let rc_cfg = RcloneConfig::new(
                rc_url,
                cli.rclone_rc_user.clone(),
                cli.rclone_rc_pass.clone(),
                Duration::from_secs(config.server.rclone_op_timeout_secs),
            );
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
            tracing::info!(rc_url = %rc_url, conf_path = ?cli.rclone_conf_path, "using rclone-rcd storage backend");
            let rc_mgr: Arc<dyn RemoteConfigManager> = client.clone();
            (client, Some(rc_mgr))
        } else {
            let local = Arc::new(LocalFsBackend::new(&cli.mock_root));
            local.health_check().await.context("local storage health check failed")?;
            tracing::info!(mock_root = %cli.mock_root.display(), "using LocalFsBackend");
            (local, None)
        };

    let limited = Arc::new(
        LimitedStorageBackend::new(
            inner_storage,
            &config.providers,
            Some(db.clone()),
            Duration::from_secs(60),
        )
        .with_suspend_threshold(config.maintenance.suspend_error_threshold),
    );
    let limiter = limited.limiter();
    let storage: Arc<dyn StorageBackend> = limited;

    let ready = Arc::new(AtomicBool::new(false));
    let state = AppState::with_auth(
        db.clone(),
        Arc::clone(&storage),
        Arc::clone(&config),
        Arc::clone(&ready),
        Arc::clone(&auth),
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

    let maint_metrics = Arc::new(MaintenanceMetrics::new(config.maintenance.scrub_gc_dry_run));
    let maint_ctx = MaintenanceContext {
        db: db.clone(),
        storage: Arc::clone(&storage),
        codec: state.codec.clone(),
        cache: Arc::clone(&state.cache),
        reader: Arc::clone(&state.reader),
        config: Arc::new(RwLock::new((*config).clone())),
        auth: Arc::clone(&auth),
        limiter: Some(limiter),
        remote_config,
        config_path: Some(cli.config.clone()),
        htpasswd_file: cli.htpasswd_file.clone(),
        rclone_conf_path: cli.rclone_conf_path.clone(),
        metrics: maint_metrics,
    };

    let admin_state = AdminState::new(maint_ctx.clone(), cli.admin_token.clone(), Arc::clone(&ready));
    ready.store(true, Ordering::Release);

    let restic_l = TcpListener::bind(&config.server.bind_addr).await?;
    let metrics_l = TcpListener::bind(&config.server.metrics_addr).await?;
    let admin_l = TcpListener::bind(&config.server.admin_addr).await?;
    tracing::info!(
        restic = %config.server.bind_addr,
        metrics = %config.server.metrics_addr,
        admin = %config.server.admin_addr,
        no_vault = cli.no_vault,
        "restic-proxy v4 started"
    );

    let (tx, _) = tokio::sync::broadcast::channel::<()>(1);
    let (mut rx1, mut rx2, mut rx3, rx_sched) = (tx.subscribe(), tx.subscribe(), tx.subscribe(), tx.subscribe());

    let scheduler_handle = tokio::spawn(JobScheduler::new(maint_ctx).run(rx_sched));

    let s1 = axum::serve(restic_l, build_restic_router(state.clone())).with_graceful_shutdown(async move { let _ = rx1.recv().await; });
    let s2 = axum::serve(metrics_l, build_metrics_router(state)).with_graceful_shutdown(async move { let _ = rx2.recv().await; });
    let s3 = axum::serve(admin_l, build_admin_router(admin_state)).with_graceful_shutdown(async move { let _ = rx3.recv().await; });

    let (sig_ready, sig_tx) = (Arc::clone(&ready), tx.clone());
    tokio::spawn(async move {
        wait_signal().await;
        sig_ready.store(false, Ordering::Release);
        let _ = sig_tx.send(());
    });

    let (r1, r2, r3) = tokio::join!(s1, s2, s3);
    r1?;
    r2?;
    r3?;
    let _ = scheduler_handle.await;
    db.wal_checkpoint_truncate().await?;
    tracing::info!("restic-proxy v4 stopped cleanly");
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

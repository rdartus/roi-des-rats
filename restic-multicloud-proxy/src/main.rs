use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context;
use clap::Parser;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use restic_proxy::api::handlers::AppState;
use restic_proxy::api::router::{build_metrics_router, build_restic_router};
use restic_proxy::config::AppConfig;
use restic_proxy::db::reconcile::reconcile_config;
use restic_proxy::db::sqlite::Database;
use restic_proxy::storage::StorageBackend;
use restic_proxy::storage::limiter::LimitedStorageBackend;
use restic_proxy::storage::local_fs::LocalFsBackend;
use restic_proxy::storage::rclone::{RcloneClient, RcloneConfig};

#[derive(Debug, Parser)]
#[command(name = "restic-proxy", version, about = "Multi-cloud Restic REST v2 proxy (v2)")]
struct Cli {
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
    #[arg(long, default_value_t = true)]
    no_vault: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let cli = Cli::parse();
    let config = Arc::new(AppConfig::load(&cli.config)?);
    std::fs::create_dir_all(&config.cache.staging_dir)?;
    std::fs::create_dir_all(&config.cache.lru_dir)?;

    let db = Database::open(&cli.db_path).await?;
    reconcile_config(&db, &config).await?;

    let inner_storage: Arc<dyn StorageBackend> = if let Some(rc_url) = cli.rclone_rc_url.as_deref().filter(|s| !s.trim().is_empty()) {
        let rc_cfg = RcloneConfig::new(
            rc_url,
            cli.rclone_rc_user.clone(),
            cli.rclone_rc_pass.clone(),
            Duration::from_secs(config.server.rclone_op_timeout_secs),
        );
        let client = RcloneClient::new(rc_cfg).context("init rclone client")?;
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
        Arc::new(client)
    } else {
        let local = Arc::new(LocalFsBackend::new(&cli.mock_root));
        local.health_check().await.context("local storage health check failed")?;
        tracing::info!(mock_root = %cli.mock_root.display(), "using LocalFsBackend");
        local
    };

    let storage: Arc<dyn StorageBackend> = Arc::new(LimitedStorageBackend::new(
        inner_storage,
        &config.providers,
        Some(db.clone()),
        Duration::from_secs(60),
    ));

    let ready = Arc::new(AtomicBool::new(true));
    let state = AppState::new(db.clone(), storage, Arc::clone(&config), Arc::clone(&ready))?;

    let restic_l = TcpListener::bind(&config.server.bind_addr).await?;
    let metrics_l = TcpListener::bind(&config.server.metrics_addr).await?;
    tracing::info!(restic = %config.server.bind_addr, metrics = %config.server.metrics_addr, no_vault = cli.no_vault, "restic-proxy v2 started");

    let (tx, _) = tokio::sync::broadcast::channel::<()>(1);
    let (mut rx1, mut rx2) = (tx.subscribe(), tx.subscribe());
    let s1 = axum::serve(restic_l, build_restic_router(state.clone())).with_graceful_shutdown(async move { let _ = rx1.recv().await; });
    let s2 = axum::serve(metrics_l, build_metrics_router(state)).with_graceful_shutdown(async move { let _ = rx2.recv().await; });

    let (sig_ready, sig_tx) = (Arc::clone(&ready), tx.clone());
    tokio::spawn(async move {
        wait_signal().await;
        sig_ready.store(false, Ordering::Release);
        let _ = sig_tx.send(());
    });

    let (r1, r2) = tokio::join!(s1, s2);
    r1?;
    r2?;
    db.wal_checkpoint_truncate().await?;
    tracing::info!("restic-proxy v2 stopped cleanly");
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

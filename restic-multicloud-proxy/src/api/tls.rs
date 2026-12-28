use std::collections::HashSet;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Once, RwLock};
use std::time::Duration;

use anyhow::{Context, bail};
use axum::Router;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoConnBuilder;
use hyper_util::server::graceful::GracefulShutdown;
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};
use rustls::ServerConfig;
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;

const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const WATCH_DEBOUNCE: Duration = Duration::from_millis(200);
const WATCH_RETRY_DELAY: Duration = Duration::from_millis(300);
const WATCH_FALLBACK_POLL: Duration = Duration::from_secs(30);

static CRYPTO_INIT: Once = Once::new();

/// Installs the `ring` rustls CryptoProvider once per process.
#[allow(deprecated)]
pub fn ensure_crypto_provider() {
    CRYPTO_INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Loads a PEM certificate chain and private key into a `rustls::sign::CertifiedKey`.
pub fn load_certified_key(cert_path: &Path, key_path: &Path) -> anyhow::Result<(Arc<CertifiedKey>, Vec<u8>)> {
    ensure_crypto_provider();
    let cert_bytes = std::fs::read(cert_path)
        .with_context(|| format!("read TLS cert {}", cert_path.display()))?;
    let key_bytes = std::fs::read(key_path)
        .with_context(|| format!("read TLS key {}", key_path.display()))?;

    let certs: Vec<_> = rustls_pemfile::certs(&mut BufReader::new(cert_bytes.as_slice()))
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parse PEM certificates from {}", cert_path.display()))?;
    if certs.is_empty() {
        bail!("no PEM certificates found in {}", cert_path.display());
    }

    let key = rustls_pemfile::private_key(&mut BufReader::new(key_bytes.as_slice()))
        .with_context(|| format!("parse PEM private key from {}", key_path.display()))?
        .with_context(|| format!("no private key found in {}", key_path.display()))?;

    let signing_key = rustls::crypto::ring::sign::any_supported_type(&key)
        .map_err(|e| anyhow::anyhow!("unsupported TLS private key in {}: {e}", key_path.display()))?;

    let ck = Arc::new(CertifiedKey::new(certs, signing_key));
    Ok((ck, cert_bytes))
}

#[derive(Debug)]
pub struct HotReloadCertResolver {
    cert_path: PathBuf,
    key_path: PathBuf,
    current: RwLock<Arc<CertifiedKey>>,
    last_cert_bytes: RwLock<Vec<u8>>,
    reload_count: AtomicU64,
}

impl HotReloadCertResolver {
    pub fn new(cert_path: PathBuf, key_path: PathBuf) -> anyhow::Result<Arc<Self>> {
        let (ck, cert_bytes) = load_certified_key(&cert_path, &key_path)?;
        Ok(Arc::new(Self {
            cert_path,
            key_path,
            current: RwLock::new(ck),
            last_cert_bytes: RwLock::new(cert_bytes),
            reload_count: AtomicU64::new(0),
        }))
    }

    /// Reloads certificate and key from disk. Preserves the previous `CertifiedKey` on any error.
    /// Returns `Ok(true)` if the certificate bytes changed and the active key was swapped.
    pub fn reload(&self) -> anyhow::Result<bool> {
        let (ck, cert_bytes) = load_certified_key(&self.cert_path, &self.key_path)?;
        {
            let prev = self.last_cert_bytes.read().unwrap_or_else(|e| e.into_inner());
            if *prev == cert_bytes {
                return Ok(false);
            }
        }
        {
            let mut cur = self.current.write().unwrap_or_else(|e| e.into_inner());
            *cur = ck;
        }
        {
            let mut prev = self.last_cert_bytes.write().unwrap_or_else(|e| e.into_inner());
            *prev = cert_bytes;
        }
        let count = self.reload_count.fetch_add(1, Ordering::AcqRel) + 1;
        tracing::info!(
            cert = %self.cert_path.display(),
            reload_count = count,
            "TLS certificate reloaded dynamically"
        );
        Ok(true)
    }

    pub fn reload_count(&self) -> u64 {
        self.reload_count.load(Ordering::Acquire)
    }

    /// Spawns a background `notify` watcher on the parent directories of `cert_path` and `key_path`
    /// (so atomic `mv` and Kubernetes Secret `..data` symlink swaps are detected reliably).
    pub fn spawn_watcher(
        self: &Arc<Self>,
        mut shutdown_rx: broadcast::Receiver<()>,
    ) -> anyhow::Result<JoinHandle<()>> {
        let (tx, mut rx) = mpsc::channel::<()>(16);
        let mut watcher: RecommendedWatcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
            if let Ok(event) = res {
                let relevant = !matches!(event.kind, notify::EventKind::Access(_));
                if relevant {
                    let _ = tx.try_send(());
                }
            }
        })
        .context("create TLS notify watcher")?;

        let mut watched_dirs = HashSet::new();
        for p in [&self.cert_path, &self.key_path] {
            let dir = p
                .parent()
                .filter(|d| !d.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            if watched_dirs.insert(dir.to_path_buf()) {
                watcher
                    .watch(dir, RecursiveMode::NonRecursive)
                    .with_context(|| format!("watch TLS directory {}", dir.display()))?;
            }
        }

        let resolver = Arc::clone(self);
        let handle = tokio::spawn(async move {
            let _watcher = watcher; // Keep watcher alive for the task lifetime.
            let mut poll = tokio::time::interval(WATCH_FALLBACK_POLL);
            poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            poll.tick().await; // Skip immediate first tick.

            loop {
                tokio::select! {
                    _ = shutdown_rx.recv() => {
                        tracing::debug!("TLS cert watcher stopping");
                        break;
                    }
                    Some(()) = rx.recv() => {
                        // Debounce rapid bursts (e.g. cert then key written sequentially).
                        tokio::time::sleep(WATCH_DEBOUNCE).await;
                        while rx.try_recv().is_ok() {}
                        if let Err(e) = resolver.reload() {
                            tracing::warn!(error = %e, "TLS reload failed after fs event; retrying once");
                            tokio::time::sleep(WATCH_RETRY_DELAY).await;
                            if let Err(e2) = resolver.reload() {
                                tracing::warn!(error = %e2, "TLS reload retry failed; keeping previous certificate");
                            }
                        }
                    }
                    _ = poll.tick() => {
                        if let Err(e) = resolver.reload() {
                            tracing::debug!(error = %e, "TLS fallback poll reload failed; keeping previous certificate");
                        }
                    }
                }
            }
        });

        Ok(handle)
    }
}

impl ResolvesServerCert for HotReloadCertResolver {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let guard = self.current.read().unwrap_or_else(|e| e.into_inner());
        Some(Arc::clone(&guard))
    }
}

/// Builds a `tokio_rustls::TlsAcceptor` backed by `HotReloadCertResolver` with ALPN `h2` and `http/1.1`.
#[allow(deprecated)]
pub fn build_tls_acceptor(resolver: Arc<HotReloadCertResolver>) -> anyhow::Result<TlsAcceptor> {
    ensure_crypto_provider();
    let mut tls_cfg = ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| anyhow::anyhow!("configure TLS protocol versions: {e}"))?
    .with_no_client_auth()
    .with_cert_resolver(resolver);
    tls_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(tls_cfg)))
}

/// Serves an Axum `Router` over HTTPS (HTTP/1.1 & HTTP/2) with graceful connection draining.
pub async fn serve_https(
    listener: TcpListener,
    router: Router,
    acceptor: TlsAcceptor,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> anyhow::Result<()> {
    let graceful = GracefulShutdown::new();

    loop {
        let (tcp, peer_addr) = tokio::select! {
            _ = shutdown_rx.recv() => {
                tracing::debug!("HTTPS server received shutdown signal; draining active connections");
                break;
            }
            res = listener.accept() => {
                match res {
                    Ok(pair) => pair,
                    Err(e) => {
                        tracing::warn!(error = %e, "HTTPS accept error");
                        continue;
                    }
                }
            }
        };

        let acceptor = acceptor.clone();
        let router = router.clone();
        let watcher = graceful.watcher();

        tokio::spawn(async move {
            let tls_stream = match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    tracing::debug!(peer = %peer_addr, error = %e, "TLS handshake failed");
                    return;
                }
                Err(_) => {
                    tracing::debug!(peer = %peer_addr, "TLS handshake timed out");
                    return;
                }
            };

            let io = TokioIo::new(tls_stream);
            let service = service_fn(move |req: hyper::Request<Incoming>| {
                let r = router.clone();
                let req = req.map(axum::body::Body::new);
                async move { r.oneshot(req).await }
            });

            let builder = AutoConnBuilder::new(TokioExecutor::new());
            let conn = builder.serve_connection(io, service);
            if let Err(e) = watcher.watch(conn).await {
                tracing::debug!(peer = %peer_addr, error = %e, "HTTPS connection error");
            }
        });
    }

    graceful.shutdown().await;
    Ok(())
}

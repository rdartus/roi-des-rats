use std::num::NonZeroU32;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use dashmap::DashMap;
use futures_util::Stream;
use governor::clock::DefaultClock;
use governor::state::{InMemoryState, NotKeyed};
use governor::{Quota, RateLimiter};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::ProviderConfig;
use crate::db::sqlite::{Database, unix_now};
use crate::maintenance::MaintenanceMetrics;

use super::{AccountRef, BoxedByteStream, ByteRange, RangeData, RemoteEntry, RemoteQuota, StorageBackend, StorageError};

type DirectLimiter = RateLimiter<NotKeyed, InMemoryState, DefaultClock>;

struct ProviderGate {
    semaphore: Arc<Semaphore>,
    rate_limiter: Arc<DirectLimiter>,
}

pub struct StorageLimiter {
    gates: DashMap<String, ProviderGate>,
    cooldowns: DashMap<String, Instant>,
    cooldown_duration: Duration,
}

impl StorageLimiter {
    pub fn new(providers: &[ProviderConfig], cooldown_duration: Duration) -> Self {
        let limiter = Self {
            gates: DashMap::with_capacity(providers.len()),
            cooldowns: DashMap::new(),
            cooldown_duration,
        };
        limiter.sync_providers(providers);
        limiter
    }

    /// Adds or updates concurrency semaphores and rate limiters for `providers`
    /// without dropping existing active gates.
    pub fn sync_providers(&self, providers: &[ProviderConfig]) {
        for p in providers {
            let conc = usize::try_from(p.max_concurrency.max(1)).unwrap_or(1);
            let rps = p.rate_limit_rps.max(0.01);
            let period = Duration::from_secs_f64(1.0 / rps);
            let burst_val = rps.ceil().clamp(1.0, 1000.0) as u32;
            let burst = NonZeroU32::new(burst_val).unwrap_or(NonZeroU32::MIN);
            let quota = Quota::with_period(period)
                .unwrap_or_else(|| Quota::per_second(NonZeroU32::MIN))
                .allow_burst(burst);
            self.gates.insert(
                p.id.clone(),
                ProviderGate {
                    semaphore: Arc::new(Semaphore::new(conc)),
                    rate_limiter: Arc::new(RateLimiter::direct(quota)),
                },
            );
        }
    }

    pub fn check_cooldown(&self, account_id: &str) -> Result<(), StorageError> {
        let now = Instant::now();
        if let Some(entry) = self.cooldowns.get(account_id) {
            if now < *entry {
                return Err(StorageError::RateLimited(format!("account '{account_id}' in cooldown")));
            }
            drop(entry);
            self.cooldowns.remove_if(account_id, |_, until| now >= *until);
        }
        Ok(())
    }

    pub fn mark_cooldown(&self, account_id: &str) {
        self.cooldowns.insert(account_id.to_owned(), Instant::now() + self.cooldown_duration);
    }

    pub fn clear_cooldown(&self, account_id: &str) -> bool {
        self.cooldowns.remove(account_id).is_some()
    }

    pub async fn acquire(&self, provider_id: &str) -> Result<Option<OwnedSemaphorePermit>, StorageError> {
        let Some(gate) = self.gates.get(provider_id).map(|g| (Arc::clone(&g.semaphore), Arc::clone(&g.rate_limiter))) else {
            return Ok(None);
        };
        let permit = gate
            .0
            .acquire_owned()
            .await
            .map_err(|_| StorageError::SidecarUnavailable("provider semaphore closed".to_owned()))?;
        gate.1.until_ready().await;
        Ok(Some(permit))
    }
}

struct PermitStream {
    inner: BoxedByteStream,
    _permit: Option<OwnedSemaphorePermit>,
}

impl Stream for PermitStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

pub struct LimitedStorageBackend {
    inner: Arc<dyn StorageBackend>,
    limiter: Arc<StorageLimiter>,
    db: Option<Database>,
    suspend_error_threshold: AtomicI64,
    metrics: Option<Arc<MaintenanceMetrics>>,
}

impl LimitedStorageBackend {
    pub fn new(
        inner: Arc<dyn StorageBackend>,
        providers: &[ProviderConfig],
        db: Option<Database>,
        cooldown_duration: Duration,
    ) -> Self {
        Self {
            inner,
            limiter: Arc::new(StorageLimiter::new(providers, cooldown_duration)),
            db,
            suspend_error_threshold: AtomicI64::new(5),
            metrics: None,
        }
    }

    pub fn with_metrics(mut self, metrics: Arc<MaintenanceMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn with_suspend_threshold(self, threshold: i64) -> Self {
        self.suspend_error_threshold.store(threshold.max(1), Ordering::Release);
        self
    }

    pub fn set_suspend_threshold(&self, threshold: i64) {
        self.suspend_error_threshold.store(threshold.max(1), Ordering::Release);
    }

    pub fn limiter(&self) -> Arc<StorageLimiter> {
        Arc::clone(&self.limiter)
    }

    async fn record_outcome<T>(&self, account: &AccountRef, result: Result<T, StorageError>) -> Result<T, StorageError> {
        match result {
            Ok(v) => {
                if let Some(ref m) = self.metrics {
                    m.set_sidecar_unavailable(false);
                }
                let cleared = self.limiter.clear_cooldown(&account.id);
                if cleared && let Some(db) = &self.db
                    && let Ok(mut tx) = db.begin_write().await
                {
                    let _ = sqlx::query(
                        "UPDATE accounts SET consecutive_errors = 0, status = CASE WHEN status = 'COOLDOWN' THEN 'ACTIVE' ELSE status END, \
                         cooldown_until = CASE WHEN status = 'COOLDOWN' THEN NULL ELSE cooldown_until END WHERE id = ?",
                    )
                    .bind(&account.id)
                    .execute(&mut *tx)
                    .await;
                    let _ = tx.commit().await;
                }
                Ok(v)
            }
            Err(StorageError::SidecarUnavailable(m)) => {
                // Never increment consecutive_errors or trigger COOLDOWN on sidecar failure.
                if let Some(ref metrics) = self.metrics {
                    metrics.set_sidecar_unavailable(true);
                }
                Err(StorageError::SidecarUnavailable(m))
            }
            Err(StorageError::RateLimited(m)) => {
                self.limiter.mark_cooldown(&account.id);
                if let Some(db) = &self.db {
                    let until = unix_now() + self.limiter.cooldown_duration.as_secs() as i64;
                    if let Ok(mut tx) = db.begin_write().await {
                        let _ = sqlx::query(
                            "UPDATE accounts SET status = 'COOLDOWN', cooldown_until = ? \
                             WHERE id = ? AND status = 'ACTIVE'",
                        )
                        .bind(until)
                        .bind(&account.id)
                        .execute(&mut *tx)
                        .await;
                        let _ = tx.commit().await;
                    }
                }
                Err(StorageError::RateLimited(m))
            }
            Err(StorageError::AuthFailed(m)) => {
                let threshold = self.suspend_error_threshold.load(Ordering::Acquire);
                let new_errs = self.increment_consecutive_errors(&account.id).await;
                if new_errs >= threshold && let Some(db) = &self.db {
                    let _ = crate::maintenance::mark_account_suspended(db, &account.id, &m).await;
                }
                Err(StorageError::AuthFailed(m))
            }
            Err(StorageError::Backend(m)) => {
                self.increment_consecutive_errors(&account.id).await;
                Err(StorageError::Backend(m))
            }
            Err(other) => Err(other),
        }
    }

    async fn increment_consecutive_errors(&self, account_id: &str) -> i64 {
        if let Some(db) = &self.db
            && let Ok(mut tx) = db.begin_write().await
        {
            let _ = sqlx::query("UPDATE accounts SET consecutive_errors = consecutive_errors + 1 WHERE id = ?")
                .bind(account_id)
                .execute(&mut *tx)
                .await;
            let count: i64 = sqlx::query_scalar("SELECT consecutive_errors FROM accounts WHERE id = ?")
                .bind(account_id)
                .fetch_optional(&mut *tx)
                .await
                .ok()
                .flatten()
                .unwrap_or(0);
            let _ = tx.commit().await;
            return count;
        }
        0
    }
}

#[async_trait]
impl StorageBackend for LimitedStorageBackend {
    async fn put_file(&self, account: &AccountRef, local_path: &Path, remote_path: &str) -> Result<(), StorageError> {
        self.limiter.check_cooldown(&account.id)?;
        let _permit = self.limiter.acquire(&account.provider_id).await?;
        let res = self.inner.put_file(account, local_path, remote_path).await;
        self.record_outcome(account, res).await
    }

    async fn get_file(&self, account: &AccountRef, remote_path: &str, dest_path: &Path) -> Result<(), StorageError> {
        self.limiter.check_cooldown(&account.id)?;
        let _permit = self.limiter.acquire(&account.provider_id).await?;
        let res = self.inner.get_file(account, remote_path, dest_path).await;
        self.record_outcome(account, res).await
    }

    async fn open_stream(&self, account: &AccountRef, remote_path: &str, range: Option<ByteRange>) -> Result<BoxedByteStream, StorageError> {
        self.limiter.check_cooldown(&account.id)?;
        let permit = self.limiter.acquire(&account.provider_id).await?;
        let res = self.inner.open_stream(account, remote_path, range).await;
        let inner = self.record_outcome(account, res).await?;
        Ok(Box::pin(PermitStream { inner, _permit: permit }))
    }

    async fn get_range(&self, account: &AccountRef, remote_path: &str, range: ByteRange) -> Result<RangeData, StorageError> {
        self.limiter.check_cooldown(&account.id)?;
        let _permit = self.limiter.acquire(&account.provider_id).await?;
        let res = self.inner.get_range(account, remote_path, range).await;
        self.record_outcome(account, res).await
    }

    async fn delete_file(&self, account: &AccountRef, remote_path: &str) -> Result<(), StorageError> {
        self.limiter.check_cooldown(&account.id)?;
        let _permit = self.limiter.acquire(&account.provider_id).await?;
        let res = self.inner.delete_file(account, remote_path).await;
        self.record_outcome(account, res).await
    }

    async fn list_dir(&self, account: &AccountRef, remote_dir: &str) -> Result<Vec<RemoteEntry>, StorageError> {
        self.limiter.check_cooldown(&account.id)?;
        let _permit = self.limiter.acquire(&account.provider_id).await?;
        let res = self.inner.list_dir(account, remote_dir).await;
        self.record_outcome(account, res).await
    }

    async fn mkdir(&self, account: &AccountRef, remote_dir: &str) -> Result<(), StorageError> {
        self.limiter.check_cooldown(&account.id)?;
        let _permit = self.limiter.acquire(&account.provider_id).await?;
        let res = self.inner.mkdir(account, remote_dir).await;
        self.record_outcome(account, res).await
    }

    async fn about(&self, account: &AccountRef) -> Result<Option<RemoteQuota>, StorageError> {
        self.limiter.check_cooldown(&account.id)?;
        let _permit = self.limiter.acquire(&account.provider_id).await?;
        let res = self.inner.about(account).await;
        self.record_outcome(account, res).await
    }

    async fn health_check(&self) -> Result<(), StorageError> {
        self.inner.health_check().await
    }
}

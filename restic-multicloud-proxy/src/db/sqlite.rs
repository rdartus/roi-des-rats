use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use anyhow::Context;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Sqlite, SqlitePool, Transaction};
use crate::engine::quotas::{monthly_window_key, rolling_24h_cutoff_key};
use crate::storage::AccountRef;

#[derive(Debug, Clone)]
pub struct Database {
    read_pool: SqlitePool,
    write_pool: SqlitePool,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct RepoRow {
    pub id: String,
    pub policy_mode: String,
    pub append_only: i64,
    pub primary_rs_k: i64,
    pub primary_rs_m: i64,
    pub primary_min_tier_a: i64,
    pub prefer_parity_on_tier_a: i64,
    pub fallback_rs_k: Option<i64>,
    pub fallback_rs_m: Option<i64>,
    pub fallback_min_tier_a: i64,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct CandidateAccountRow {
    pub id: String,
    pub provider_id: String,
    pub tier: String,
    pub rclone_remote: String,
    pub rclone_base_path: String,
    pub quota_total_bytes: i64,
    pub managed_used_bytes: i64,
    pub remote_free_bytes: Option<i64>,
    pub quota_reserved_bytes: i64,
    pub max_file_size_bytes: Option<i64>,
    pub tier_a_meta_reserve: f64,
    pub monthly_egress_bytes: Option<i64>,
    pub monthly_ingress_bytes: Option<i64>,
    pub rolling_24h_egress_bytes: Option<i64>,
    pub monthly_class_a_ops: Option<i64>,
    pub monthly_class_b_ops: Option<i64>,
    pub quota_reset_day: i64,
    pub consecutive_errors: i64,
    #[sqlx(default)]
    pub monthly_bytes_uploaded: i64,
    #[sqlx(default)]
    pub monthly_bytes_downloaded: i64,
    #[sqlx(default)]
    pub monthly_ops_class_a: i64,
    #[sqlx(default)]
    pub monthly_ops_class_b: i64,
    #[sqlx(default)]
    pub rolling_24h_bytes_downloaded: i64,
}

impl From<&CandidateAccountRow> for AccountRef {
    fn from(v: &CandidateAccountRow) -> Self {
        Self {
            id: v.id.clone(),
            provider_id: v.provider_id.clone(),
            rclone_remote: v.rclone_remote.clone(),
            rclone_base_path: v.rclone_base_path.clone(),
        }
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ObjectRow {
    pub id: i64,
    pub sha256: String,
    pub size_bytes: i64,
    pub storage_mode: String,
    pub used_fallback_rs: i64,
    pub rs_k: i64,
    pub rs_m: i64,
    pub shard_size_bytes: i64,
    pub state: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ShardWithAccountRow {
    pub shard_id: i64,
    pub shard_index: i64,
    pub shard_role: String,
    pub remote_path: String,
    pub sha256: String,
    pub size_bytes: i64,
    pub state: String,
    pub account_id: String,
    pub provider_id: String,
    pub rclone_remote: String,
    pub rclone_base_path: String,
    pub quota_reset_day: i64,
}

impl ShardWithAccountRow {
    pub fn account_ref(&self) -> AccountRef {
        AccountRef {
            id: self.account_id.clone(),
            provider_id: self.provider_id.clone(),
            rclone_remote: self.rclone_remote.clone(),
            rclone_base_path: self.rclone_base_path.clone(),
        }
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct AccountRow {
    pub id: String,
    pub provider_id: String,
    pub tier: String,
    pub rclone_remote: String,
    pub rclone_base_path: String,
    pub status: String,
    pub quota_total_bytes: i64,
    pub managed_used_bytes: i64,
    pub remote_free_bytes: Option<i64>,
    pub quota_reserved_bytes: i64,
    pub quota_reset_day: i64,
    pub consecutive_errors: i64,
    pub last_keepalive_at: Option<i64>,
}

impl From<&AccountRow> for AccountRef {
    fn from(v: &AccountRow) -> Self {
        Self {
            id: v.id.clone(),
            provider_id: v.provider_id.clone(),
            rclone_remote: v.rclone_remote.clone(),
            rclone_base_path: v.rclone_base_path.clone(),
        }
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ListEntryRow {
    pub name: String,
    pub size: i64,
}

impl Database {
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
        let db = Self::open_without_migrations(path).await?;
        db.run_migrations().await?;
        Ok(db)
    }

    pub async fn open_without_migrations(path: &Path) -> anyhow::Result<Self> {
        if let Some(p) = path.parent() && !p.as_os_str().is_empty() {
            std::fs::create_dir_all(p).with_context(|| format!("create {}", p.display()))?;
        }
        let write_opts = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let write_pool = SqlitePoolOptions::new().max_connections(1).connect_with(write_opts).await?;

        let read_opts = SqliteConnectOptions::new()
            .filename(path)
            .read_only(true)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let read_pool = SqlitePoolOptions::new().max_connections(8).connect_with(read_opts).await?;
        Ok(Self { read_pool, write_pool })
    }

    pub async fn has_pending_migrations(&self) -> anyhow::Result<bool> {
        let migrator = sqlx::migrate!("./migrations");
        let has_table: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = '_sqlx_migrations'",
        )
        .fetch_one(&self.write_pool)
        .await
        .context("check _sqlx_migrations table")?;
        if has_table == 0 {
            return Ok(migrator.iter().next().is_some());
        }
        let applied: Vec<i64> = sqlx::query_scalar(
            "SELECT version FROM _sqlx_migrations WHERE success = 1",
        )
        .fetch_all(&self.write_pool)
        .await
        .context("read applied migrations")?;
        let applied_set: std::collections::HashSet<i64> = applied.into_iter().collect();
        Ok(migrator.iter().any(|m| !applied_set.contains(&m.version)))
    }

    pub async fn run_migrations(&self) -> anyhow::Result<()> {
        sqlx::migrate!("./migrations")
            .run(&self.write_pool)
            .await
            .context("apply SQLite migrations")?;
        Ok(())
    }

    pub async fn vacuum_into(&self, dest_path: &Path) -> Result<(), sqlx::Error> {
        sqlx::query("VACUUM INTO ?")
            .bind(dest_path.to_string_lossy().as_ref())
            .execute(&self.write_pool)
            .await?;
        Ok(())
    }

    pub fn read_pool(&self) -> &SqlitePool { &self.read_pool }
    pub fn write_pool(&self) -> &SqlitePool { &self.write_pool }

    pub async fn begin_write(&self) -> Result<Transaction<'_, Sqlite>, sqlx::Error> {
        self.write_pool.begin_with("BEGIN IMMEDIATE").await
    }

    pub async fn health_check(&self) -> Result<(), sqlx::Error> {
        let _: i64 = sqlx::query_scalar("SELECT 1").fetch_one(&self.read_pool).await?;
        Ok(())
    }

    pub async fn wal_checkpoint_truncate(&self) -> Result<(), sqlx::Error> {
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)").execute(&self.write_pool).await?;
        Ok(())
    }

    pub async fn get_repository(&self, repo_id: &str) -> Result<Option<RepoRow>, sqlx::Error> {
        sqlx::query_as::<_, RepoRow>(
            "SELECT id, policy_mode, append_only, primary_rs_k, primary_rs_m, primary_min_tier_a, \
             prefer_parity_on_tier_a, fallback_rs_k, fallback_rs_m, fallback_min_tier_a \
             FROM repositories WHERE id = ?"
        ).bind(repo_id).fetch_optional(&self.read_pool).await
    }

    pub async fn list_active_candidates(&self) -> Result<Vec<CandidateAccountRow>, sqlx::Error> {
        let now = unix_now();
        let mut rows = sqlx::query_as::<_, CandidateAccountRow>(
            "SELECT a.id, a.provider_id, p.tier, a.rclone_remote, a.rclone_base_path, \
             a.quota_total_bytes, a.managed_used_bytes, a.remote_free_bytes, a.quota_reserved_bytes, \
             a.max_file_size_bytes, p.tier_a_meta_reserve, \
             a.monthly_egress_bytes, a.monthly_ingress_bytes, a.rolling_24h_egress_bytes, \
             a.monthly_class_a_ops, a.monthly_class_b_ops, a.quota_reset_day, a.consecutive_errors \
             FROM accounts a JOIN providers p ON p.id = a.provider_id \
             WHERE (a.status = 'ACTIVE' OR (a.status = 'COOLDOWN' AND a.cooldown_until IS NOT NULL AND a.cooldown_until <= ?)) \
             AND p.status = 'ACTIVE'",
        )
        .bind(now)
        .fetch_all(&self.read_pool)
        .await?;

        self.populate_usage_windows(&mut rows, now).await?;
        Ok(rows)
    }

    pub async fn list_accounts_usage_map(&self, account_ids: &[String]) -> Result<HashMap<String, CandidateAccountRow>, sqlx::Error> {
        if account_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let now = unix_now();
        let mut rows = sqlx::query_as::<_, CandidateAccountRow>(
            "SELECT a.id, a.provider_id, p.tier, a.rclone_remote, a.rclone_base_path, \
             a.quota_total_bytes, a.managed_used_bytes, a.remote_free_bytes, a.quota_reserved_bytes, \
             a.max_file_size_bytes, p.tier_a_meta_reserve, \
             a.monthly_egress_bytes, a.monthly_ingress_bytes, a.rolling_24h_egress_bytes, \
             a.monthly_class_a_ops, a.monthly_class_b_ops, a.quota_reset_day, a.consecutive_errors \
             FROM accounts a JOIN providers p ON p.id = a.provider_id",
        )
        .fetch_all(&self.read_pool)
        .await?;
        rows.retain(|r| account_ids.iter().any(|id| id == &r.id));
        self.populate_usage_windows(&mut rows, now).await?;
        Ok(rows.into_iter().map(|r| (r.id.clone(), r)).collect())
    }

    async fn populate_usage_windows(&self, rows: &mut [CandidateAccountRow], now: i64) -> Result<(), sqlx::Error> {
        if rows.is_empty() {
            return Ok(());
        }
        let monthly_rows: Vec<(String, String, i64, i64, i64, i64)> = sqlx::query_as(
            "SELECT account_id, window_key, bytes_uploaded, bytes_downloaded, ops_class_a, ops_class_b \
             FROM account_usage_windows WHERE window_type = 'MONTHLY'",
        )
        .fetch_all(&self.read_pool)
        .await?;
        let mut monthly_map: HashMap<(String, String), (i64, i64, i64, i64)> = HashMap::with_capacity(monthly_rows.len());
        for (aid, wkey, up, down, oa, ob) in monthly_rows {
            monthly_map.insert((aid, wkey), (up, down, oa, ob));
        }

        let cutoff_24h = rolling_24h_cutoff_key(now);
        let rolling_rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT account_id, COALESCE(SUM(bytes_downloaded), 0) \
             FROM account_usage_windows WHERE window_type = 'HOURLY' AND window_key >= ? \
             GROUP BY account_id",
        )
        .bind(&cutoff_24h)
        .fetch_all(&self.read_pool)
        .await?;
        let rolling_map: HashMap<String, i64> = rolling_rows.into_iter().collect();

        for row in rows.iter_mut() {
            let mkey = monthly_window_key(now, row.quota_reset_day);
            if let Some(&(up, down, oa, ob)) = monthly_map.get(&(row.id.clone(), mkey)) {
                row.monthly_bytes_uploaded = up;
                row.monthly_bytes_downloaded = down;
                row.monthly_ops_class_a = oa;
                row.monthly_ops_class_b = ob;
            }
            if let Some(&r24) = rolling_map.get(&row.id) {
                row.rolling_24h_bytes_downloaded = r24;
            }
        }
        Ok(())
    }

    pub async fn get_readable_object(&self, repo_id: &str, file_type: &str, object_name: &str) -> Result<Option<ObjectRow>, sqlx::Error> {
        sqlx::query_as::<_, ObjectRow>(
            "SELECT id, sha256, size_bytes, storage_mode, used_fallback_rs, rs_k, rs_m, shard_size_bytes, state \
             FROM objects WHERE repo_id = ? AND file_type = ? AND object_name = ? AND state IN ('COMMITTED', 'DEGRADED')"
        ).bind(repo_id).bind(file_type).bind(object_name).fetch_optional(&self.read_pool).await
    }

    pub async fn list_present_shards(&self, object_id: i64) -> Result<Vec<ShardWithAccountRow>, sqlx::Error> {
        sqlx::query_as::<_, ShardWithAccountRow>(
            "SELECT s.id AS shard_id, s.shard_index, s.shard_role, s.remote_path, s.sha256, s.size_bytes, s.state, \
             a.id AS account_id, a.provider_id, a.rclone_remote, a.rclone_base_path, a.quota_reset_day \
             FROM object_shards s JOIN accounts a ON a.id = s.account_id \
             WHERE s.object_id = ? AND s.state IN ('PRESENT', 'MIGRATING') \
             AND a.status NOT IN ('SUSPENDED', 'DEAD') \
             ORDER BY s.shard_index ASC"
        ).bind(object_id).fetch_all(&self.read_pool).await
    }

    pub async fn list_all_accounts(&self) -> Result<Vec<AccountRow>, sqlx::Error> {
        sqlx::query_as::<_, AccountRow>(
            "SELECT a.id, a.provider_id, p.tier, a.rclone_remote, a.rclone_base_path, a.status, \
             a.quota_total_bytes, a.managed_used_bytes, a.remote_free_bytes, a.quota_reserved_bytes, \
             a.quota_reset_day, a.consecutive_errors, a.last_keepalive_at \
             FROM accounts a JOIN providers p ON p.id = a.provider_id \
             ORDER BY a.provider_id ASC, a.id ASC",
        )
        .fetch_all(&self.read_pool)
        .await
    }

    pub async fn get_account(&self, account_id: &str) -> Result<Option<AccountRow>, sqlx::Error> {
        sqlx::query_as::<_, AccountRow>(
            "SELECT a.id, a.provider_id, p.tier, a.rclone_remote, a.rclone_base_path, a.status, \
             a.quota_total_bytes, a.managed_used_bytes, a.remote_free_bytes, a.quota_reserved_bytes, \
             a.quota_reset_day, a.consecutive_errors, a.last_keepalive_at \
             FROM accounts a JOIN providers p ON p.id = a.provider_id \
             WHERE a.id = ?",
        )
        .bind(account_id)
        .fetch_optional(&self.read_pool)
        .await
    }

    pub async fn list_object_shards_all_states(&self, object_id: i64) -> Result<Vec<ShardWithAccountRow>, sqlx::Error> {
        sqlx::query_as::<_, ShardWithAccountRow>(
            "SELECT s.id AS shard_id, s.shard_index, s.shard_role, s.remote_path, s.sha256, s.size_bytes, s.state, \
             a.id AS account_id, a.provider_id, a.rclone_remote, a.rclone_base_path, a.quota_reset_day \
             FROM object_shards s JOIN accounts a ON a.id = s.account_id \
             WHERE s.object_id = ? ORDER BY s.shard_index ASC, s.id ASC",
        )
        .bind(object_id)
        .fetch_all(&self.read_pool)
        .await
    }
}

pub fn unix_now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}

use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use anyhow::Context;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Sqlite, SqlitePool, Transaction};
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
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct AccountRow {
    pub id: String,
    pub provider_id: String,
    pub rclone_remote: String,
    pub rclone_base_path: String,
    pub quota_total_bytes: i64,
    pub managed_used_bytes: i64,
    pub quota_reserved_bytes: i64,
}

impl From<AccountRow> for AccountRef {
    fn from(v: AccountRow) -> Self {
        Self { id: v.id, provider_id: v.provider_id, rclone_remote: v.rclone_remote, rclone_base_path: v.rclone_base_path }
    }
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ObjectRow {
    pub id: i64,
    pub sha256: String,
    pub size_bytes: i64,
    pub state: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ShardWithAccountRow {
    pub shard_id: i64,
    pub remote_path: String,
    pub size_bytes: i64,
    pub account_id: String,
    pub provider_id: String,
    pub rclone_remote: String,
    pub rclone_base_path: String,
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
pub struct ListEntryRow {
    pub name: String,
    pub size: i64,
}

impl Database {
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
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
        sqlx::migrate!("./migrations").run(&write_pool).await.context("apply SQLite migrations")?;

        let read_opts = SqliteConnectOptions::new()
            .filename(path)
            .read_only(true)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let read_pool = SqlitePoolOptions::new().max_connections(8).connect_with(read_opts).await?;
        Ok(Self { read_pool, write_pool })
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
            "SELECT id, policy_mode, append_only, primary_rs_k, primary_rs_m FROM repositories WHERE id = ?"
        ).bind(repo_id).fetch_optional(&self.read_pool).await
    }

    pub async fn pick_active_account(&self, prefer_tier_a: bool) -> Result<Option<AccountRow>, sqlx::Error> {
        let sql: &'static str = if prefer_tier_a {
            "SELECT a.id, a.provider_id, a.rclone_remote, a.rclone_base_path, a.quota_total_bytes, a.managed_used_bytes, a.quota_reserved_bytes \
             FROM accounts a JOIN providers p ON p.id = a.provider_id \
             WHERE a.status = 'ACTIVE' AND p.status = 'ACTIVE' \
             ORDER BY CASE WHEN p.tier = 'A' THEN 0 ELSE 1 END, (a.quota_total_bytes - a.managed_used_bytes - a.quota_reserved_bytes) DESC LIMIT 1"
        } else {
            "SELECT a.id, a.provider_id, a.rclone_remote, a.rclone_base_path, a.quota_total_bytes, a.managed_used_bytes, a.quota_reserved_bytes \
             FROM accounts a JOIN providers p ON p.id = a.provider_id \
             WHERE a.status = 'ACTIVE' AND p.status = 'ACTIVE' \
             ORDER BY (a.quota_total_bytes - a.managed_used_bytes - a.quota_reserved_bytes) DESC LIMIT 1"
        };
        sqlx::query_as::<_, AccountRow>(sql).fetch_optional(&self.read_pool).await
    }

    pub async fn get_readable_object(&self, repo_id: &str, file_type: &str, object_name: &str) -> Result<Option<ObjectRow>, sqlx::Error> {
        sqlx::query_as::<_, ObjectRow>(
            "SELECT id, sha256, size_bytes, state FROM objects WHERE repo_id = ? AND file_type = ? AND object_name = ? AND state IN ('COMMITTED', 'DEGRADED')"
        ).bind(repo_id).bind(file_type).bind(object_name).fetch_optional(&self.read_pool).await
    }

    pub async fn get_present_shard(&self, object_id: i64) -> Result<Option<ShardWithAccountRow>, sqlx::Error> {
        sqlx::query_as::<_, ShardWithAccountRow>(
            "SELECT s.id AS shard_id, s.remote_path, s.size_bytes, a.id AS account_id, a.provider_id, a.rclone_remote, a.rclone_base_path \
             FROM object_shards s JOIN accounts a ON a.id = s.account_id \
             WHERE s.object_id = ? AND s.state = 'PRESENT' ORDER BY s.shard_index ASC LIMIT 1"
        ).bind(object_id).fetch_optional(&self.read_pool).await
    }
}

pub fn unix_now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}

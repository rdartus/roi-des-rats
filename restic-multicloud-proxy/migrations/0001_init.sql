CREATE TABLE repositories (
    id TEXT PRIMARY KEY,
    policy_mode TEXT NOT NULL CHECK (policy_mode IN ('TIER_A_MIRROR', 'HYBRID_RS', 'TIER_B_RS')),
    append_only INTEGER NOT NULL DEFAULT 0,
    primary_rs_k INTEGER NOT NULL,
    primary_rs_m INTEGER NOT NULL,
    primary_min_tier_a INTEGER NOT NULL DEFAULT 0,
    prefer_parity_on_tier_a INTEGER NOT NULL DEFAULT 1,
    fallback_rs_k INTEGER,
    fallback_rs_m INTEGER,
    fallback_min_tier_a INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
);

CREATE TABLE restic_locks (
    repo_id TEXT NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
    lock_name TEXT NOT NULL,
    body BLOB NOT NULL,
    size_bytes INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (repo_id, lock_name)
);

CREATE TABLE providers (
    id TEXT PRIMARY KEY,
    tier TEXT NOT NULL CHECK (tier IN ('A', 'B')),
    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'DRAINING', 'SUSPENDED', 'DEAD')),
    max_concurrency INTEGER NOT NULL DEFAULT 2,
    rate_limit_rps REAL NOT NULL DEFAULT 5.0,
    tier_a_meta_reserve REAL NOT NULL DEFAULT 0.15,
    updated_at INTEGER NOT NULL
);

CREATE TABLE accounts (
    id TEXT PRIMARY KEY,
    provider_id TEXT NOT NULL REFERENCES providers(id),
    rclone_remote TEXT NOT NULL UNIQUE,
    rclone_base_path TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'DRAINING', 'COOLDOWN', 'SUSPENDED', 'DEAD', 'RETIRED')),
    quota_total_bytes INTEGER NOT NULL,
    managed_used_bytes INTEGER NOT NULL DEFAULT 0,
    remote_free_bytes INTEGER,
    quota_reserved_bytes INTEGER NOT NULL DEFAULT 0,
    max_file_size_bytes INTEGER,
    monthly_egress_bytes INTEGER,
    monthly_ingress_bytes INTEGER,
    rolling_24h_egress_bytes INTEGER,
    monthly_class_a_ops INTEGER,
    monthly_class_b_ops INTEGER,
    quota_reset_day INTEGER NOT NULL DEFAULT 1 CHECK (quota_reset_day BETWEEN 1 AND 28),
    consecutive_errors INTEGER NOT NULL DEFAULT 0,
    cooldown_until INTEGER,
    last_keepalive_at INTEGER,
    last_about_sync_at INTEGER
);
CREATE INDEX idx_accounts_provider_status ON accounts(provider_id, status);

CREATE TABLE account_usage_windows (
    account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    window_type TEXT NOT NULL CHECK (window_type IN ('MONTHLY', 'DAILY', 'HOURLY')),
    window_key TEXT NOT NULL,
    bytes_uploaded INTEGER NOT NULL DEFAULT 0,
    bytes_downloaded INTEGER NOT NULL DEFAULT 0,
    ops_class_a INTEGER NOT NULL DEFAULT 0,
    ops_class_b INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (account_id, window_type, window_key)
);

CREATE TABLE objects (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_id TEXT NOT NULL REFERENCES repositories(id),
    file_type TEXT NOT NULL CHECK (file_type IN ('config', 'keys', 'snapshots', 'index', 'data')),
    object_name TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    storage_mode TEXT NOT NULL CHECK (storage_mode IN ('MIRROR', 'RS')),
    used_fallback_rs INTEGER NOT NULL DEFAULT 0,
    rs_k INTEGER NOT NULL DEFAULT 1,
    rs_m INTEGER NOT NULL DEFAULT 0,
    shard_size_bytes INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('UPLOADING', 'COMMITTED', 'DEGRADED', 'UNRECOVERABLE', 'DELETING')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE(repo_id, file_type, object_name)
);
CREATE INDEX idx_objects_state ON objects(state);
CREATE INDEX idx_objects_repo_type ON objects(repo_id, file_type);

CREATE TABLE object_shards (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    object_id INTEGER NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    shard_index INTEGER NOT NULL,
    shard_role TEXT NOT NULL CHECK (shard_role IN ('DATA', 'PARITY', 'REPLICA')),
    provider_id TEXT NOT NULL REFERENCES providers(id),
    account_id TEXT NOT NULL REFERENCES accounts(id),
    remote_path TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('PENDING', 'PRESENT', 'MIGRATING', 'MISSING', 'CORRUPT', 'ORPHANED')),
    last_verified_at INTEGER,
    last_hash_verified_at INTEGER
);
CREATE UNIQUE INDEX idx_shards_unique_active_provider ON object_shards(object_id, provider_id) WHERE state IN ('PENDING', 'PRESENT');
CREATE UNIQUE INDEX idx_shards_unique_active_rs_index ON object_shards(object_id, shard_index) WHERE shard_role IN ('DATA', 'PARITY') AND state IN ('PENDING', 'PRESENT');
CREATE UNIQUE INDEX idx_shards_unique_active_replica ON object_shards(object_id, account_id) WHERE shard_role = 'REPLICA' AND state IN ('PENDING', 'PRESENT');
CREATE INDEX idx_shards_account_state ON object_shards(account_id, state);
CREATE INDEX idx_shards_object_state ON object_shards(object_id, state);

CREATE TABLE background_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dedup_key TEXT NOT NULL,
    job_type TEXT NOT NULL CHECK (job_type IN ('HEAL_OBJECT', 'DELETE_REMOTE_SHARD', 'DRAIN_ACCOUNT', 'SYNC_TIER_A_MIRROR', 'BACKUP_DB', 'FLUSH_TOMBSTONES', 'REBALANCE')),
    target_id TEXT NOT NULL,
    payload TEXT,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'RUNNING', 'WAITING_CAPACITY', 'FAILED')),
    priority INTEGER NOT NULL DEFAULT 10,
    attempts INTEGER NOT NULL DEFAULT 0,
    run_after INTEGER NOT NULL,
    locked_until INTEGER,
    last_error TEXT,
    created_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX idx_jobs_dedup_active ON background_jobs(dedup_key) WHERE status IN ('PENDING', 'RUNNING', 'WAITING_CAPACITY');
CREATE INDEX idx_jobs_schedule ON background_jobs(status, run_after, priority);

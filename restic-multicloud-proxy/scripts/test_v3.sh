#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

command -v docker >/dev/null 2>&1 || { echo "ERROR: docker CLI required" >&2; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "ERROR: python3 required for SQLite verification" >&2; exit 1; }

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | awk '{print $1}'; else shasum -a 256 "$1" | awk '{print $1}'; fi
}

run_restic() {
  if command -v restic >/dev/null 2>&1; then
    restic "$@"
  else
    docker run --rm --network host \
      -u "$(id -u):$(id -g)" \
      -e HOME=/tmp \
      -e XDG_CACHE_HOME=/tmp/restic-cache \
      -e RESTIC_REPOSITORY="$RESTIC_REPOSITORY" \
      -e RESTIC_PASSWORD="$RESTIC_PASSWORD" \
      -v "$TMP_DIR:$TMP_DIR" \
      -w "$(pwd)" \
      restic/restic:0.19.1 "$@"
  fi
}

IMAGE_NAME="${RESTIC_PROXY_IMAGE:-restic-proxy:v3-test}"
if ! docker image inspect "$IMAGE_NAME" >/dev/null 2>&1; then
  echo "==> [v3] building $IMAGE_NAME"
  docker build --target runtime -t "$IMAGE_NAME" "$ROOT_DIR"
fi

PROJECT="restic-v3-$$"
TMP_DIR="$(mktemp -d)"
chmod 0777 "$TMP_DIR"
CURL_PID=""

cleanup() {
  local rc=$?
  [[ -n "$CURL_PID" ]] && kill -KILL "$CURL_PID" 2>/dev/null || true
  if [[ $rc -ne 0 ]]; then
    echo "==> [v3] compose logs (exit code $rc):" >&2
    docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" logs >&2 || true
  fi
  docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" down -v --remove-orphans >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR" 2>/dev/null || true
}
trap cleanup EXIT

mkdir -p "$TMP_DIR/rclone" "$TMP_DIR/mock-clouds" "$TMP_DIR/db" "$TMP_DIR/lru" "$TMP_DIR/staging" "$TMP_DIR/src" "$TMP_DIR/restore"
chmod -R 0777 "$TMP_DIR/mock-clouds" "$TMP_DIR/db" "$TMP_DIR/lru" "$TMP_DIR/staging" "$TMP_DIR/rclone" "$TMP_DIR/restore"

cat >"$TMP_DIR/rclone/rclone.conf" <<'EOF'
[mock_a1]
type = alias
remote = /mock-clouds/mock_a1
[mock_a2]
type = alias
remote = /mock-clouds/mock_a2
[mock_b1]
type = alias
remote = /mock-clouds/mock_b1
[mock_b2]
type = alias
remote = /mock-clouds/mock_b2
[mock_b3]
type = alias
remote = /mock-clouds/mock_b3
[mock_b4]
type = alias
remote = /mock-clouds/mock_b4
[mock_b5]
type = alias
remote = /mock-clouds/mock_b5
[mock_b6]
type = alias
remote = /mock-clouds/mock_b6
[mock_b7]
type = alias
remote = /mock-clouds/mock_b7
EOF

# Small Tier A quota (512 KiB, 20% meta reserve => ~409 KiB data) forces critical data to fallback_rs (3+3 Tier B)
# while keeping metadata mirrored on Tier A.
cat >"$TMP_DIR/config.toml" <<'EOF'
[server]
bind_addr = "0.0.0.0:8080"
metrics_addr = "0.0.0.0:9090"
admin_addr = "127.0.0.1:9091"
max_upload_size_mib = 160
max_concurrent_rs_ops = 2
range_direct_threshold_kib = 1024
rclone_op_timeout_secs = 300
emergency_restore_mode = false

[cache]
lru_dir = "/var/cache/proxy/lru"
lru_max_size_gib = 1.0
staging_dir = "/var/cache/proxy/staging"

[quotas]
soft_limit_ratio = 0.85
hard_limit_ratio = 0.95
background_job_budget_cap = 0.80
heal_p2_budget_cap = 0.85

[repositories.critical]
policy_mode = "HYBRID_RS"
append_only = true
primary_rs = { k = 4, m = 2, min_tier_a_shards = 2, prefer_parity_on_tier_a = true }
fallback_rs = { k = 3, m = 3, min_tier_a_shards = 0 }

[repositories.bulk]
policy_mode = "TIER_B_RS"
append_only = false
primary_rs = { k = 4, m = 3, min_tier_a_shards = 0 }

[[providers]]
id = "mock-tier-a-1"
tier = "A"
max_concurrency = 4
rate_limit_rps = 50.0
tier_a_meta_reserve = 0.20
[[providers]]
id = "mock-tier-a-2"
tier = "A"
max_concurrency = 4
rate_limit_rps = 50.0
tier_a_meta_reserve = 0.20
[[providers]]
id = "mock-tier-b-1"
tier = "B"
max_concurrency = 4
rate_limit_rps = 50.0
[[providers]]
id = "mock-tier-b-2"
tier = "B"
max_concurrency = 4
rate_limit_rps = 50.0
[[providers]]
id = "mock-tier-b-3"
tier = "B"
max_concurrency = 4
rate_limit_rps = 50.0
[[providers]]
id = "mock-tier-b-4"
tier = "B"
max_concurrency = 4
rate_limit_rps = 50.0
[[providers]]
id = "mock-tier-b-5"
tier = "B"
max_concurrency = 4
rate_limit_rps = 50.0
[[providers]]
id = "mock-tier-b-6"
tier = "B"
max_concurrency = 4
rate_limit_rps = 50.0
[[providers]]
id = "mock-tier-b-7"
tier = "B"
max_concurrency = 4
rate_limit_rps = 50.0

[[accounts]]
id = "mock-tier-a-1-acct"
provider_id = "mock-tier-a-1"
rclone_remote = "mock_a1"
rclone_base_path = "restic-proxy"
quota_total_bytes = 524288
quota_reset_day = 1
[[accounts]]
id = "mock-tier-a-2-acct"
provider_id = "mock-tier-a-2"
rclone_remote = "mock_a2"
rclone_base_path = "restic-proxy"
quota_total_bytes = 524288
quota_reset_day = 1
[[accounts]]
id = "mock-tier-b-1-acct"
provider_id = "mock-tier-b-1"
rclone_remote = "mock_b1"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
[[accounts]]
id = "mock-tier-b-2-acct"
provider_id = "mock-tier-b-2"
rclone_remote = "mock_b2"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
[[accounts]]
id = "mock-tier-b-3-acct"
provider_id = "mock-tier-b-3"
rclone_remote = "mock_b3"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
[[accounts]]
id = "mock-tier-b-4-acct"
provider_id = "mock-tier-b-4"
rclone_remote = "mock_b4"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
[[accounts]]
id = "mock-tier-b-5-acct"
provider_id = "mock-tier-b-5"
rclone_remote = "mock_b5"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
[[accounts]]
id = "mock-tier-b-6-acct"
provider_id = "mock-tier-b-6"
rclone_remote = "mock_b6"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
[[accounts]]
id = "mock-tier-b-7-acct"
provider_id = "mock-tier-b-7"
rclone_remote = "mock_b7"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
EOF

echo "==> [v3] 1/5 generating Argon2id hashes via distroless binary"
BACKUP_PASS="v3-backup-secret"
ADMIN_PASS="v3-admin-secret"
BACKUP_HASH="$(docker run --rm "$IMAGE_NAME" hash-password "$BACKUP_PASS")"
ADMIN_HASH="$(docker run --rm "$IMAGE_NAME" hash-password "$ADMIN_PASS")"

cat >"$TMP_DIR/htpasswd" <<EOF
critical:backup:backup:${BACKUP_HASH}
critical:admin:admin:${ADMIN_HASH}
bulk:backup:backup:${BACKUP_HASH}
bulk:admin:admin:${ADMIN_HASH}
EOF

API_PORT=38080
METRICS_PORT=39090

cat >"$TMP_DIR/docker-compose.yml" <<EOF
services:
  rclone-rcd:
    image: rclone/rclone:1.76.1
    user: "$(id -u):$(id -g)"
    environment:
      HOME: /tmp
      XDG_CONFIG_HOME: /tmp/rclone-config
      XDG_CACHE_HOME: /tmp/rclone-cache
    command:
      - rcd
      - --rc-addr=:5572
      - --rc-serve
      - --rc-user=dev
      - --rc-pass=devpass
      - --config=/run/rclone/rclone.conf
      - --cache-dir=/tmp/rclone-cache
      - --retries=1
      - --low-level-retries=3
      - --rc-job-expire-duration=10m
      - --buffer-size=8M
      - --transfers=8
    volumes:
      - $TMP_DIR/rclone:/run/rclone:rw
      - $TMP_DIR/mock-clouds:/mock-clouds:rw
      - $TMP_DIR/staging:/var/cache/proxy/staging:ro

  restic-proxy:
    image: $IMAGE_NAME
    user: "$(id -u):$(id -g)"
    command: ["--no-vault"]
    depends_on:
      - rclone-rcd
    ports:
      - "127.0.0.1:${API_PORT}:8080"
      - "127.0.0.1:${METRICS_PORT}:9090"
    environment:
      RUST_LOG: info
      PROXY_CONFIG_PATH: /etc/proxy/config/config.toml
      RCLONE_RC_URL: http://rclone-rcd:5572
      RCLONE_RC_USER: dev
      RCLONE_RC_PASS: devpass
      RCLONE_CONF_PATH: /run/rclone/rclone.conf
      DB_PATH: /var/lib/proxy/db/catalog.db
      RESTIC_HTPASSWD_FILE: /etc/proxy/auth/htpasswd
    volumes:
      - $TMP_DIR/config.toml:/etc/proxy/config/config.toml:ro
      - $TMP_DIR/htpasswd:/etc/proxy/auth/htpasswd:ro
      - $TMP_DIR/rclone:/run/rclone:rw
      - $TMP_DIR/db:/var/lib/proxy/db:rw
      - $TMP_DIR/lru:/var/cache/proxy/lru:rw
      - $TMP_DIR/staging:/var/cache/proxy/staging:rw
EOF

echo "==> [v3] 2/5 starting docker-compose stack ($IMAGE_NAME + rclone/rclone:1.76.1)"
docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" up -d
for _ in $(seq 1 60); do
  curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null

echo "==> [v3] 3/5 testing Argon2 Basic Auth RBAC + Tier A saturation -> fallback_rs"
UNAUTH_CODE="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:${API_PORT}/bulk/data/")"
[[ "$UNAUTH_CODE" == "401" ]] || { echo "ERROR: expected 401 unauthenticated, got $UNAUTH_CODE" >&2; exit 1; }

dd if=/dev/urandom of="$TMP_DIR/src/random_4m.bin" bs=1M count=4 status=none
echo "hello restic-proxy v3" >"$TMP_DIR/src/hello.txt"
export RESTIC_PASSWORD="v3-restic-password"

# Admin initializes repos
export RESTIC_REPOSITORY="rest:http://admin:${ADMIN_PASS}@127.0.0.1:${API_PORT}/critical/"
run_restic init
export RESTIC_REPOSITORY="rest:http://admin:${ADMIN_PASS}@127.0.0.1:${API_PORT}/bulk/"
run_restic init

# Backup role runs restic backup (exercises POST/DELETE locks/ returning 200)
export RESTIC_REPOSITORY="rest:http://backup:${BACKUP_PASS}@127.0.0.1:${API_PORT}/critical/"
(cd "$TMP_DIR/src" && run_restic backup .)

export RESTIC_REPOSITORY="rest:http://backup:${BACKUP_PASS}@127.0.0.1:${API_PORT}/bulk/"
(cd "$TMP_DIR/src" && run_restic backup .)
echo "snapshot 2" >>"$TMP_DIR/src/hello.txt"
(cd "$TMP_DIR/src" && run_restic backup .)

# Verify fallback_rs activated on critical due to saturated Tier A data budget
FALLBACK_INFO="$(python3 -c "
import sqlite3
c = sqlite3.connect('$TMP_DIR/db/catalog.db')
rows = c.execute(\"SELECT used_fallback_rs, rs_k, rs_m FROM objects WHERE repo_id='critical' AND file_type='data'\").fetchall()
fb = [r for r in rows if r == (1, 3, 3)]
print(f'{len(rows)}:{len(fb)}')
")"
echo "    critical data objects (total:fallback_3x3) = $FALLBACK_INFO"
python3 -c "
tot, fb = map(int, '$FALLBACK_INFO'.split(':'))
assert tot > 0 and fb > 0, f'expected fallback_rs objects on critical, got {tot}:{fb}'
"

# Verify account_usage_windows populated for MONTHLY, DAILY, HOURLY
python3 -c "
import sqlite3
c = sqlite3.connect('$TMP_DIR/db/catalog.db')
for wt in ('MONTHLY', 'DAILY', 'HOURLY'):
    up, oa = c.execute('SELECT COALESCE(SUM(bytes_uploaded),0), COALESCE(SUM(ops_class_a),0) FROM account_usage_windows WHERE window_type=?', (wt,)).fetchone()
    assert up > 0 and oa > 0, f'missing usage for {wt}: up={up} oa={oa}'
print('    account_usage_windows OK')
"

# Verify backup role gets 403 on DELETE data/ and 200 on POST/DELETE locks/
BULK_DATA_NAME="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute(\"SELECT object_name FROM objects WHERE repo_id='bulk' AND file_type='data' LIMIT 1\").fetchone()[0])")"
DEL_CODE="$(curl -s -o /dev/null -w '%{http_code}' -u "backup:${BACKUP_PASS}" -X DELETE "http://127.0.0.1:${API_PORT}/bulk/data/${BULK_DATA_NAME}")"
[[ "$DEL_CODE" == "403" ]] || { echo "ERROR: expected 403 for backup DELETE data/, got $DEL_CODE" >&2; exit 1; }

LOCK_FILE="$TMP_DIR/src/test-lock.json"
echo '{"time":"2026-12-27T00:00:00Z"}' >"$LOCK_FILE"
LOCK_HASH="$(sha256_file "$LOCK_FILE")"
LOCK_POST="$(curl -s -o /dev/null -w '%{http_code}' -u "backup:${BACKUP_PASS}" -X POST --data-binary "@$LOCK_FILE" "http://127.0.0.1:${API_PORT}/bulk/locks/${LOCK_HASH}")"
LOCK_DEL="$(curl -s -o /dev/null -w '%{http_code}' -u "backup:${BACKUP_PASS}" -X DELETE "http://127.0.0.1:${API_PORT}/bulk/locks/${LOCK_HASH}")"
[[ "$LOCK_POST" == "200" && "$LOCK_DEL" == "200" ]] || { echo "ERROR: expected 200/200 for backup locks/ POST/DELETE, got $LOCK_POST/$LOCK_DEL" >&2; exit 1; }

# Admin succeeds forget --prune and check --read-data (populates LRU too)
export RESTIC_REPOSITORY="rest:http://admin:${ADMIN_PASS}@127.0.0.1:${API_PORT}/bulk/"
run_restic forget --keep-last 1 --prune
run_restic check --read-data

export RESTIC_REPOSITORY="rest:http://admin:${ADMIN_PASS}@127.0.0.1:${API_PORT}/critical/"
run_restic check --read-data

echo "==> [v3] 4/5 Chaos: SIGKILL mid-upload -> recover_dirty_state() cleans DB, staging, and reindexes LRU"
touch "$TMP_DIR/lru/.tmp.stale-from-crash"
chmod 0666 "$TMP_DIR/lru/.tmp.stale-from-crash"

BIG_FILE="$TMP_DIR/src/kill9_upload.bin"
dd if=/dev/urandom of="$BIG_FILE" bs=1M count=25 status=none
BIG_SHA="$(sha256_file "$BIG_FILE")"
curl -s -u "backup:${BACKUP_PASS}" --limit-rate 512k -X POST --data-binary "@$BIG_FILE" "http://127.0.0.1:${API_PORT}/critical/data/${BIG_SHA}" >/dev/null 2>&1 &
CURL_PID=$!
sleep 2
docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" kill -s SIGKILL restic-proxy
wait "$CURL_PID" 2>/dev/null || true
CURL_PID=""

STAGING_BEFORE="$(find "$TMP_DIR/staging" -mindepth 1 | wc -l | tr -d '[:space:]')"
echo "    staging entries right after SIGKILL = $STAGING_BEFORE"
[[ "$STAGING_BEFORE" -ge 1 ]] || { echo "ERROR: expected non-empty staging dir after SIGKILL" >&2; exit 1; }

# Also inject deterministic mid-Phase-1 dirty SQLite state while stopped.
python3 -c "
import sqlite3, time
now = int(time.time())
c = sqlite3.connect('$TMP_DIR/db/catalog.db')
cur = c.execute(\"INSERT INTO objects (repo_id, file_type, object_name, sha256, size_bytes, storage_mode, rs_k, rs_m, shard_size_bytes, state, created_at, updated_at) VALUES ('critical', 'data', ?, ?, 2048, 'RS', 4, 2, 512, 'UPLOADING', ?, ?)\", ('a'*64, 'a'*64, now, now))
oid = cur.lastrowid
c.execute(\"INSERT INTO object_shards (object_id, shard_index, shard_role, provider_id, account_id, remote_path, sha256, size_bytes, state) VALUES (?, 0, 'DATA', 'mock-tier-b-1', 'mock-tier-b-1-acct', 'critical/shards/aa/orphan_v3', ?, 512, 'PENDING')\", (oid, 'b'*64))
c.execute(\"UPDATE accounts SET quota_reserved_bytes = 65536 WHERE id = 'mock-tier-b-1-acct'\")
c.execute(\"UPDATE object_shards SET state = 'MIGRATING' WHERE id = (SELECT id FROM object_shards WHERE state = 'PRESENT' LIMIT 1)\")
c.commit()
"

docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" start restic-proxy
for _ in $(seq 1 60); do
  curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null

python3 -c "
import sqlite3, json
c = sqlite3.connect('$TMP_DIR/db/catalog.db')
reserved = c.execute('SELECT COALESCE(SUM(quota_reserved_bytes), 0) FROM accounts').fetchone()[0]
uploading = c.execute(\"SELECT COUNT(*) FROM objects WHERE state = 'UPLOADING'\").fetchone()[0]
pend_mig = c.execute(\"SELECT COUNT(*) FROM object_shards WHERE state IN ('PENDING', 'MIGRATING')\").fetchone()[0]
payloads = c.execute(\"SELECT payload FROM background_jobs WHERE job_type = 'DELETE_REMOTE_SHARD' AND status = 'PENDING'\").fetchall()
assert reserved == 0, f'expected quota_reserved_bytes == 0, got {reserved}'
assert uploading == 0, f'expected 0 UPLOADING objects, got {uploading}'
assert pend_mig == 0, f'expected 0 PENDING/MIGRATING shards, got {pend_mig}'
assert len(payloads) >= 1, 'expected DELETE_REMOTE_SHARD job enqueued'
p = json.loads(payloads[0][0])
assert 'remote_path' in p and 'rclone_remote' in p, f'invalid payload: {p}'
print('    SQLite recovery invariants OK')
"

STAGING_AFTER="$(find "$TMP_DIR/staging" -mindepth 1 | wc -l | tr -d '[:space:]')"
[[ "$STAGING_AFTER" == "0" ]] || { echo "ERROR: expected empty staging after restart, got $STAGING_AFTER" >&2; exit 1; }
[[ ! -e "$TMP_DIR/lru/.tmp.stale-from-crash" ]] || { echo "ERROR: stale .tmp file not cleaned from LRU" >&2; exit 1; }

LOGS="$(docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" logs --no-color restic-proxy | sed -E $'s/\x1b\\[[0-9;]*m//g')"
echo "$LOGS" | grep -q "recover_dirty_state completed" || { echo "ERROR: missing recover_dirty_state log" >&2; exit 1; }
echo "$LOGS" | grep -E "reindexed_lru_files=[1-9]" >/dev/null || { echo "ERROR: expected reindexed_lru_files > 0 in logs" >&2; echo "$LOGS" >&2; exit 1; }

echo "==> [v3] 5/5 verify full restore and integrity after crash recovery"
export RESTIC_REPOSITORY="rest:http://admin:${ADMIN_PASS}@127.0.0.1:${API_PORT}/critical/"
run_restic check --read-data
run_restic restore latest --target "$TMP_DIR/restore"
[[ "$(sha256_file "$TMP_DIR/src/random_4m.bin")" == "$(sha256_file "$TMP_DIR/restore/random_4m.bin")" ]] || { echo "SHA-256 mismatch after recovery" >&2; exit 1; }

echo "==> [v3] TEST GATE PASSED!"

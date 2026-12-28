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

admin_cli() {
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" exec -T restic-proxy \
    /usr/local/bin/restic-proxy admin --admin-url http://127.0.0.1:9091 "$@"
}

wait_ready() {
  for _ in $(seq 1 60); do
    curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null 2>&1 && return 0
    sleep 0.5
  done
  echo "ERROR: restic-proxy did not become ready on :${METRICS_PORT}/readyz" >&2
  return 1
}

IMAGE_NAME="${RESTIC_PROXY_IMAGE:-restic-proxy:v5-test}"
if ! docker image inspect "$IMAGE_NAME" >/dev/null 2>&1; then
  echo "==> [v5] building $IMAGE_NAME"
  docker build --target runtime -t "$IMAGE_NAME" "$ROOT_DIR"
fi

PROJECT="restic-v5-$$"
TMP_DIR="$(mktemp -d)"
chmod 0777 "$TMP_DIR"
COMPOSE_FILE="$TMP_DIR/docker-compose.yml"
RESTIC_BIN_TMP="$TMP_DIR/restic-bin"

cleanup() {
  local rc=$?
  if [[ $rc -ne 0 ]]; then
    echo "==> [v5] compose logs (exit code $rc):" >&2
    docker compose -p "$PROJECT" -f "$COMPOSE_FILE" logs >&2 || true
  fi
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" down -v --remove-orphans >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR" 2>/dev/null || true
}
trap cleanup EXIT

mkdir -p "$TMP_DIR/rclone" "$TMP_DIR/mock-clouds" "$TMP_DIR/db" "$TMP_DIR/lru" "$TMP_DIR/staging" \
  "$TMP_DIR/src1" "$TMP_DIR/src2" "$TMP_DIR/restore-a" "$TMP_DIR/restore-b" "$TMP_DIR/restore-c" \
  "$TMP_DIR/config" "$TMP_DIR/recovery" "$RESTIC_BIN_TMP"
chmod -R 0777 "$TMP_DIR"

# Extract static restic binary for Gate 2 standalone restore inside distroless image.
CID="$(docker create restic/restic:0.19.1)"
docker cp "$CID:/usr/bin/restic" "$RESTIC_BIN_TMP/restic"
docker rm "$CID" >/dev/null
chmod 0755 "$RESTIC_BIN_TMP/restic"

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
EOF

cat >"$TMP_DIR/config/config.toml" <<'EOF'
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

[maintenance]
scrub_interval_hours = 24
deep_scrub_monthly_budget_gib = 20.0
keepalive_interval_days = 20
db_backup_interval_hours = 6
db_backup_retention_count = 4
heal_max_parallel_jobs = 2
scheduler_poll_interval_ms = 250
scrub_gc_dry_run = false

[recovery]
state_providers = ["mock-tier-a-1", "mock-tier-a-2"]
sync_restic_client_cache = false
restic_cache_max_mib = 512
max_parallel_restores = 1

[repositories.critical]
policy_mode = "HYBRID_RS"
append_only = false
primary_rs = { k = 4, m = 2, min_tier_a_shards = 2, prefer_parity_on_tier_a = true }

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

[[accounts]]
id = "mock-tier-a-1-acct"
provider_id = "mock-tier-a-1"
rclone_remote = "mock_a1"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
[[accounts]]
id = "mock-tier-a-2-acct"
provider_id = "mock-tier-a-2"
rclone_remote = "mock_a2"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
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
EOF

cat >"$TMP_DIR/config/targets.toml" <<EOF
[[targets]]
id = "app-data"
repo = "critical"
priority = 1
tags = ["target:app-data"]
backup_mode = "direct"

[targets.k8s]
namespace = "apps"
pvc_name = "app-data"
storage_class = "longhorn"
access_mode = "ReadWriteOnce"
size = "20Gi"
workload_kind = "Deployment"
workload_name = "app"
mount_uid = 1000
mount_gid = 1000

[targets.standalone]
default_path = "$TMP_DIR/restore-b"
EOF

API_PORT=58080
METRICS_PORT=59090
ADMIN_TOKEN="v5-super-admin-token"
DB_BACKUP_KEYS="1:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

write_compose() {
  local extra_args="$1"
  cat >"$COMPOSE_FILE" <<EOF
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
    command: ["--no-vault"${extra_args}]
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
      ADMIN_TOKEN: ${ADMIN_TOKEN}
      DB_BACKUP_KEYS: "${DB_BACKUP_KEYS}"
      RCLONE_CONF_PATH: /run/rclone/rclone.conf
      DB_PATH: /var/lib/proxy/db/catalog.db
    volumes:
      - $TMP_DIR/config:/etc/proxy/config:ro
      - $TMP_DIR/rclone:/run/rclone:rw
      - $TMP_DIR/db:/var/lib/proxy/db:rw
      - $TMP_DIR/lru:/var/cache/proxy/lru:rw
      - $TMP_DIR/staging:/var/cache/proxy/staging:rw
      - $TMP_DIR/recovery:/var/lib/proxy/recovery:rw
EOF
}

write_compose ""
echo "==> [v5] Gate 1/5: Scenario A (backup #1 -> BACKUP_DB -> backup #2 + prune #1 -> kill -9 + delete DB)"
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d
wait_ready

export RESTIC_PASSWORD="v5-restic-password"
export RESTIC_REPOSITORY="rest:http://127.0.0.1:${API_PORT}/critical/"
dd if=/dev/urandom of="$TMP_DIR/src1/snap1.bin" bs=1M count=2 status=none
dd if=/dev/urandom of="$TMP_DIR/src2/snap2.bin" bs=1M count=2 status=none

run_restic init
(cd "$TMP_DIR/src1" && run_restic backup --tag target:app-data .)
SNAP1_ID="$(run_restic snapshots --json | python3 -c 'import sys,json; print(json.load(sys.stdin)[0]["id"])')"

admin_cli backup-db | python3 -c 'import sys,json; d=json.load(sys.stdin); assert len(d["uploaded_providers"]) == 2, d'
admin_cli push-inventory /etc/proxy/config/targets.toml | python3 -c 'import sys,json; d=json.load(sys.stdin); assert len(d["uploaded_providers"]) == 2, d'

# Sleep 1s so backup #2 & tombstone timestamps are strictly >= T0
sleep 1
(cd "$TMP_DIR/src2" && run_restic backup --tag target:app-data .)
SNAP2_ID="$(run_restic snapshots --json | python3 -c 'import sys,json; s=json.load(sys.stdin); print([x["id"] for x in s if x["id"] != "'"$SNAP1_ID"'"][0])')"
run_restic forget "$SNAP1_ID" --prune

# Wait briefly for async DELETE_REMOTE_SHARD jobs to finish.
for _ in $(seq 1 40); do
  GC="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute(\"SELECT COUNT(*) FROM background_jobs WHERE job_type='DELETE_REMOTE_SHARD'\").fetchone()[0])")"
  [[ "$GC" == "0" ]] && break
  sleep 0.25
done

# Inject a phantom lock into restic_locks before crashing.
python3 -c "
import sqlite3, hashlib, time
c = sqlite3.connect('$TMP_DIR/db/catalog.db')
body = b'{\"phantom\":true}'
name = hashlib.sha256(body).hexdigest()
c.execute('INSERT INTO restic_locks (repo_id, lock_name, body, size_bytes, created_at) VALUES (?, ?, ?, ?, ?)', ('critical', name, body, len(body), int(time.time())))
c.commit()
"

# SIGKILL + delete catalog.db*
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" kill -s SIGKILL restic-proxy
rm -f "$TMP_DIR/db/catalog.db" "$TMP_DIR/db/catalog.db-wal" "$TMP_DIR/db/catalog.db-shm"

# Restart -> automatic Scenario A recovery!
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d restic-proxy
wait_ready

# Verify restic_locks cleared, scrub_gc_dry_run == true, #1 NOT resurrected, #2 100% intact.
LOCKS="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute('SELECT COUNT(*) FROM restic_locks').fetchone()[0])")"
[[ "$LOCKS" == "0" ]] || { echo "ERROR: expected 0 restic_locks after Scenario A, got $LOCKS" >&2; exit 1; }
admin_cli status | python3 -c 'import sys,json; d=json.load(sys.stdin); assert d["scrub_gc_dry_run"] is True, d'
admin_cli scrub-gc-enable | python3 -c 'import sys,json; d=json.load(sys.stdin); assert d["scrub_gc_dry_run"] is False, d'

SNAP_IDS="$(run_restic snapshots --json | python3 -c 'import sys,json; print(" ".join(x["id"] for x in json.load(sys.stdin)))')"
[[ "$SNAP_IDS" == *"$SNAP2_ID"* ]] || { echo "ERROR: snap2 missing after Scenario A: $SNAP_IDS" >&2; exit 1; }
[[ "$SNAP_IDS" != *"$SNAP1_ID"* ]] || { echo "ERROR: deleted snap1 resurrected after Scenario A: $SNAP_IDS" >&2; exit 1; }
run_restic check --read-data
run_restic restore latest --target "$TMP_DIR/restore-a"
[[ "$(sha256_file "$TMP_DIR/src2/snap2.bin")" == "$(sha256_file "$TMP_DIR/restore-a/snap2.bin")" ]] || { echo "ERROR: Scenario A SHA-256 mismatch" >&2; exit 1; }
echo "    Gate 1 (Scenario A) OK"

echo "==> [v5] Gate 2/5: Graceful SIGTERM dirty BACKUP_DB"
BEFORE_CNT="$(find "$TMP_DIR/mock-clouds/mock_a2/restic-proxy/_system/catalog" -name '*.db.zst.enc' 2>/dev/null | wc -l | tr -d ' ')"
echo "dirty-backup-trigger" >"$TMP_DIR/src2/trigger.txt"
sleep 1
(cd "$TMP_DIR/src2" && run_restic backup --tag target:app-data .)
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" stop -t 60 restic-proxy
AFTER_CNT="$(find "$TMP_DIR/mock-clouds/mock_a2/restic-proxy/_system/catalog" -name '*.db.zst.enc' 2>/dev/null | wc -l | tr -d ' ')"
[[ "$AFTER_CNT" -gt "$BEFORE_CNT" ]] || { echo "ERROR: expected new catalog snapshot on SIGTERM (before=$BEFORE_CNT after=$AFTER_CNT)" >&2; exit 1; }
echo "    Gate 2 (SIGTERM dirty BACKUP_DB: $BEFORE_CNT -> $AFTER_CNT) OK"

echo "==> [v5] Gate 3/5: Scenario B (1 Tier A KO -> --standalone-recovery --emergency-restore + real restore-standalone)"
rm -f "$TMP_DIR/db/catalog.db" "$TMP_DIR/db/catalog.db-wal" "$TMP_DIR/db/catalog.db-shm"
# Remove Tier A #1 completely from disk and rclone.conf!
rm -rf "$TMP_DIR/mock-clouds/mock_a1"
python3 -c "
p = '$TMP_DIR/rclone/rclone.conf'
lines = open(p).read().splitlines()
out, skip = [], False
for l in lines:
    if l.strip() == '[mock_a1]': skip = True; continue
    if l.strip().startswith('[') and l.strip().endswith(']'): skip = False
    if not skip: out.append(l)
open(p, 'w').write('\n'.join(out) + '\n')
"
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" restart rclone-rcd
sleep 1

write_compose ', "--standalone-recovery", "--emergency-restore", "--inventory-output=/var/lib/proxy/recovery/targets.recovered.toml"'
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d restic-proxy
wait_ready

[[ -f "$TMP_DIR/recovery/targets.recovered.toml" ]] || { echo "ERROR: missing recovered targets.toml" >&2; exit 1; }
grep -q 'id = "app-data"' "$TMP_DIR/recovery/targets.recovered.toml"

# Run real standalone restore via distroless image with static restic bind-mounted.
if ! RESTORE_OUT="$(docker run --rm --network host \
  -u "$(id -u):$(id -g)" \
  -e HOME=/tmp \
  -e XDG_CACHE_HOME=/tmp/restic-cache \
  -e RESTIC_PASSWORD="$RESTIC_PASSWORD" \
  -v "$RESTIC_BIN_TMP/restic:/usr/local/bin/restic:ro" \
  -v "$TMP_DIR/recovery:/recovery:ro" \
  -v "$TMP_DIR/restore-b:$TMP_DIR/restore-b:rw" \
  "$IMAGE_NAME" restore-standalone \
    --targets /recovery/targets.recovered.toml \
    --repo-base-url "http://127.0.0.1:${API_PORT}" \
    --path-map "app-data=$TMP_DIR/restore-b" \
    --max-parallel 1 \
    --restic-bin /usr/local/bin/restic 2>&1)"; then
  echo "ERROR: restore-standalone failed:" >&2
  echo "$RESTORE_OUT" >&2
  exit 1
fi
echo "$RESTORE_OUT" | python3 -c 'import sys,json; r=json.load(sys.stdin); assert r and all(x["status"]=="ok" for x in r), r'

[[ "$(sha256_file "$TMP_DIR/src2/snap2.bin")" == "$(sha256_file "$TMP_DIR/restore-b/snap2.bin")" ]] || { echo "ERROR: Scenario B SHA-256 mismatch" >&2; exit 1; }
echo "    Gate 3 (Scenario B + restore-standalone) OK"

echo "==> [v5] Gate 4/5: Scenario C (wipe DB + _system/catalog + duplicate shard -> --rebuild-catalog-from-remotes)"
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" stop restic-proxy
rm -f "$TMP_DIR/db/catalog.db" "$TMP_DIR/db/catalog.db-wal" "$TMP_DIR/db/catalog.db-shm"
rm -rf "$TMP_DIR/mock-clouds/mock_a1/restic-proxy/_system/catalog" "$TMP_DIR/mock-clouds/mock_a2/restic-proxy/_system/catalog"

# Plant a duplicate s0 shard on mock_b2 (if s0 is already on mock_b2, pick mock_b3/mock_b4).
DUP_SRC="$(find "$TMP_DIR/mock-clouds" -name '*_s0_*' -type f | head -n 1)"
[[ -n "$DUP_SRC" ]] || { echo "ERROR: could not find an s0 shard to duplicate" >&2; exit 1; }
DUP_REL="${DUP_SRC#*restic-proxy/}"
DUP_DST="$TMP_DIR/mock-clouds/mock_b2/restic-proxy/${DUP_REL}"
if [[ "$DUP_SRC" == "$DUP_DST" ]]; then
  DUP_DST="$TMP_DIR/mock-clouds/mock_b3/restic-proxy/${DUP_REL}"
fi
mkdir -p "$(dirname "$DUP_DST")"
cp "$DUP_SRC" "$DUP_DST"
touch -d "2020-01-01T00:00:00Z" "$DUP_DST"

write_compose ', "--rebuild-catalog-from-remotes"'
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d restic-proxy
wait_ready

ORPHANS="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute(\"SELECT COUNT(*) FROM object_shards WHERE state='ORPHANED'\").fetchone()[0])")"
[[ "$ORPHANS" -ge 1 ]] || { echo "ERROR: expected >= 1 ORPHANED duplicate shard after Scenario C, got $ORPHANS" >&2; exit 1; }
run_restic check --read-data
run_restic restore latest --target "$TMP_DIR/restore-c"
[[ "$(sha256_file "$TMP_DIR/src2/snap2.bin")" == "$(sha256_file "$TMP_DIR/restore-c/snap2.bin")" ]] || { echo "ERROR: Scenario C SHA-256 mismatch" >&2; exit 1; }
echo "    Gate 4 (Scenario C, orphans=$ORPHANS) OK"

echo "==> [v5] Gate 5/5: K8s manifest generation (--override-storage-class & --storage-class-map)"
YAML_OV="$(docker run --rm -v "$TMP_DIR/config:/cfg:ro" "$IMAGE_NAME" \
  restore-k8s --targets /cfg/targets.toml --override-storage-class ceph-rbd)"
echo "$YAML_OV" | grep -q "storageClassName: ceph-rbd"
echo "$YAML_OV" | grep -q "CHOWN"
echo "$YAML_OV" | grep -q "FOWNER"
echo "$YAML_OV" | grep -q "DAC_OVERRIDE"
! echo "$YAML_OV" | grep -q "fsGroup"

YAML_MAP="$(docker run --rm -v "$TMP_DIR/config:/cfg:ro" "$IMAGE_NAME" \
  restore-k8s --targets /cfg/targets.toml --storage-class-map longhorn=zfs-nvme --mode swap --timestamp 20261228)"
echo "$YAML_MAP" | grep -q "storageClassName: zfs-nvme"
echo "$YAML_MAP" | grep -q "name: app-data-restored-20261228"
echo "    Gate 5 (K8s manifest & StorageClass substitution) OK"

echo "==> [v5] TEST GATE PASSED!"

#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

command -v docker >/dev/null 2>&1 || { echo "ERROR: docker CLI required" >&2; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "ERROR: python3 required for SQLite verification" >&2; exit 1; }

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | awk '{print $1}'; else shasum -a 256 "$1" | awk '{print $1}'; fi
}

flip_first_byte() {
  local f="$1"
  local orig_dec new_dec
  orig_dec="$(od -An -t u1 -N 1 -j 0 "$f" | tr -d '[:space:]')"
  new_dec="$(( orig_dec ^ 255 ))"
  printf "\\$(printf '%03o' "$new_dec")" | dd of="$f" bs=1 count=1 conv=notrunc status=none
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
  docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" exec -T restic-proxy \
    /usr/local/bin/restic-proxy admin --admin-url http://127.0.0.1:9091 "$@"
}

IMAGE_NAME="${RESTIC_PROXY_IMAGE:-restic-proxy:v4-test}"
if ! docker image inspect "$IMAGE_NAME" >/dev/null 2>&1; then
  echo "==> [v4] building $IMAGE_NAME"
  docker build --target runtime -t "$IMAGE_NAME" "$ROOT_DIR"
fi

PROJECT="restic-v4-$$"
TMP_DIR="$(mktemp -d)"
chmod 0777 "$TMP_DIR"

cleanup() {
  local rc=$?
  if [[ $rc -ne 0 ]]; then
    echo "==> [v4] compose logs (exit code $rc):" >&2
    docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" logs >&2 || true
  fi
  docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" down -v --remove-orphans >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR" 2>/dev/null || true
}
trap cleanup EXIT

mkdir -p "$TMP_DIR/rclone" "$TMP_DIR/mock-clouds" "$TMP_DIR/db" "$TMP_DIR/lru" "$TMP_DIR/staging" \
  "$TMP_DIR/src" "$TMP_DIR/restore" "$TMP_DIR/config/providers.d"
chmod -R 0777 "$TMP_DIR/mock-clouds" "$TMP_DIR/db" "$TMP_DIR/lru" "$TMP_DIR/staging" \
  "$TMP_DIR/rclone" "$TMP_DIR/restore" "$TMP_DIR/config"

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
[mock_b1_2]
type = alias
remote = /mock-clouds/mock_b1_2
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
heal_max_parallel_jobs = 2
scheduler_poll_interval_ms = 250
drain_intra_provider_jitter_min_secs = 0
drain_intra_provider_jitter_max_secs = 0
suspend_error_threshold = 3
scrub_gc_dry_run = false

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
id = "mock-tier-b-1-acct2"
provider_id = "mock-tier-b-1"
rclone_remote = "mock_b1_2"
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

API_PORT=48080
METRICS_PORT=49090
ADMIN_TOKEN="v4-super-admin-token"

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
      ADMIN_TOKEN: ${ADMIN_TOKEN}
      RCLONE_CONF_PATH: /run/rclone/rclone.conf
      DB_PATH: /var/lib/proxy/db/catalog.db
    volumes:
      - $TMP_DIR/config:/etc/proxy/config:ro
      - $TMP_DIR/rclone:/run/rclone:rw
      - $TMP_DIR/db:/var/lib/proxy/db:rw
      - $TMP_DIR/lru:/var/cache/proxy/lru:rw
      - $TMP_DIR/staging:/var/cache/proxy/staging:rw
EOF

echo "==> [v4] 1/6 starting docker-compose stack ($IMAGE_NAME + rclone/rclone:1.76.1)"
docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" up -d
for _ in $(seq 1 60); do
  curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null

echo "==> [v4] 2/6 verifying embedded CLI Admin Bearer auth (401 without/wrong token, 200 with valid)"
if OUT="$(admin_cli --admin-token "" status 2>&1)"; then
  echo "ERROR: expected 401 with empty ADMIN_TOKEN, got success: $OUT" >&2; exit 1
else
  echo "$OUT" | grep -q "HTTP 401" || { echo "ERROR: expected HTTP 401 for empty token, got: $OUT" >&2; exit 1; }
fi
if OUT="$(admin_cli --admin-token "wrong-token" status 2>&1)"; then
  echo "ERROR: expected 401 with wrong ADMIN_TOKEN, got success: $OUT" >&2; exit 1
else
  echo "$OUT" | grep -q "HTTP 401" || { echo "ERROR: expected HTTP 401 for wrong token, got: $OUT" >&2; exit 1; }
fi
STATUS_OK="$(admin_cli status)"
echo "$STATUS_OK" | python3 -c 'import sys,json; d=json.load(sys.stdin); assert d["ready"] is True'

echo "==> [v4] 3/6 restic init + backup on critical (4+2)"
dd if=/dev/urandom of="$TMP_DIR/src/random_4m.bin" bs=1M count=4 status=none
echo "hello restic-proxy v4" >"$TMP_DIR/src/hello.txt"
export RESTIC_PASSWORD="v4-restic-password"
export RESTIC_REPOSITORY="rest:http://127.0.0.1:${API_PORT}/critical/"
run_restic init
(cd "$TMP_DIR/src" && run_restic backup .)

echo "==> [v4] 4/6 intra-provider drain (mock-tier-b-1-acct -> mock-tier-b-1-acct2, 0 RS decode, remote deleted post-GC)"
admin_cli drain mock-tier-b-1-acct >/dev/null
for _ in $(seq 1 60); do
  ST="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute(\"SELECT status FROM accounts WHERE id='mock-tier-b-1-acct'\").fetchone()[0])")"
  GC="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute(\"SELECT COUNT(*) FROM background_jobs WHERE job_type='DELETE_REMOTE_SHARD'\").fetchone()[0])")"
  [[ "$ST" == "RETIRED" && "$GC" == "0" ]] && break
  sleep 0.5
done
python3 -c "
import sqlite3
c = sqlite3.connect('$TMP_DIR/db/catalog.db')
st = c.execute(\"SELECT status FROM accounts WHERE id='mock-tier-b-1-acct'\").fetchone()[0]
b1_rem = c.execute(\"SELECT COUNT(*) FROM object_shards WHERE account_id='mock-tier-b-1-acct' AND state='PRESENT'\").fetchone()[0]
b1_2 = c.execute(\"SELECT COUNT(*) FROM object_shards WHERE account_id='mock-tier-b-1-acct2' AND state='PRESENT'\").fetchone()[0]
assert st == 'RETIRED', f'expected RETIRED, got {st}'
assert b1_rem == 0, f'expected 0 shards left on b1, got {b1_rem}'
assert b1_2 > 0, f'expected migrated shards on b1_2, got {b1_2}'
print(f'    intra-provider drain OK (migrated {b1_2} shards)')
"
admin_cli status | python3 -c 'import sys,json; d=json.load(sys.stdin); assert d["rs_decode_count"] == 0, f"expected 0 RS decodes, got {d}"'
sleep 1
DUMP_JSON="$(docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" exec -T rclone-rcd rclone rc --rc-addr=127.0.0.1:5572 --rc-user=dev --rc-pass=devpass config/dump)"
echo "$DUMP_JSON" | python3 -c 'import sys,json; d=json.load(sys.stdin); assert "mock_b1" not in d, f"expected mock_b1 deleted from rclone-rcd, got {list(d.keys())}"'
run_restic check --read-data

echo "==> [v4] 5/6 mark-dead -> WAITING_CAPACITY -> Hot-Add (providers.d + rclone.conf) -> auto-healed"
admin_cli mark-dead mock-tier-b-2-acct >/dev/null
for _ in $(seq 1 40); do
  WC="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute(\"SELECT COUNT(*) FROM background_jobs WHERE job_type='HEAL_OBJECT' AND status='WAITING_CAPACITY'\").fetchone()[0])")"
  [[ "$WC" -ge 1 ]] && break
  sleep 0.25
done
WC="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute(\"SELECT COUNT(*) FROM background_jobs WHERE job_type='HEAL_OBJECT' AND status='WAITING_CAPACITY'\").fetchone()[0])")"
[[ "$WC" -ge 1 ]] || { echo "ERROR: expected HEAL_OBJECT in WAITING_CAPACITY" >&2; exit 1; }
echo "    WAITING_CAPACITY jobs = $WC"

cat >>"$TMP_DIR/rclone/rclone.conf" <<'EOF'
[mock_b5]
type = alias
remote = /mock-clouds/mock_b5
EOF
cat >"$TMP_DIR/config/providers.d/hotadd.toml" <<'EOF'
[[providers]]
id = "mock-tier-b-5"
tier = "B"
max_concurrency = 4
rate_limit_rps = 50.0
[[accounts]]
id = "mock-tier-b-5-acct"
provider_id = "mock-tier-b-5"
rclone_remote = "mock_b5"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
EOF

RELOAD_OUT="$(admin_cli reload)"
echo "$RELOAD_OUT" | python3 -c 'import sys,json; d=json.load(sys.stdin); assert "mock-tier-b-5-acct" in d["activated_accounts"], d; assert d["woken_jobs"] >= 1, d'

for _ in $(seq 1 80); do
  DEG="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute(\"SELECT COUNT(*) FROM objects WHERE state IN ('DEGRADED', 'UNRECOVERABLE')\").fetchone()[0])")"
  [[ "$DEG" == "0" ]] && break
  sleep 0.5
done
DEG="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute(\"SELECT COUNT(*) FROM objects WHERE state IN ('DEGRADED', 'UNRECOVERABLE')\").fetchone()[0])")"
[[ "$DEG" == "0" ]] || { echo "ERROR: expected 0 degraded objects after Hot-Add heal, got $DEG" >&2; exit 1; }
echo "    Hot-Add healing OK (all objects COMMITTED)"
run_restic check --read-data

echo "==> [v4] 6/6 Deep Scrub bitrot detection & repair + Keep-Alive"
CORRUPT_INFO="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); r=c.execute(\"SELECT remote_path, sha256 FROM object_shards WHERE account_id='mock-tier-b-3-acct' AND state='PRESENT' LIMIT 1\").fetchone(); print(f'{r[0]}|{r[1]}')")"
CORRUPT_REL="${CORRUPT_INFO%%|*}"
EXPECTED_SHA="${CORRUPT_INFO##*|}"
CORRUPT_FILE="$TMP_DIR/mock-clouds/mock_b3/restic-proxy/${CORRUPT_REL}"
[[ -f "$CORRUPT_FILE" ]] || { echo "ERROR: expected shard file $CORRUPT_FILE" >&2; exit 1; }
flip_first_byte "$CORRUPT_FILE"

SCRUB_OUT="$(admin_cli scrub-deep)"
echo "$SCRUB_OUT" | python3 -c 'import sys,json; d=json.load(sys.stdin); assert d["corrupt_shards"] >= 1, f"expected corrupt_shards >= 1, got {d}"'
echo "    Deep Scrub detected bitrot: $SCRUB_OUT"

for _ in $(seq 1 80); do
  DEG="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute(\"SELECT COUNT(*) FROM objects WHERE state IN ('DEGRADED', 'UNRECOVERABLE')\").fetchone()[0])")"
  GC="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute(\"SELECT COUNT(*) FROM background_jobs WHERE job_type IN ('HEAL_OBJECT', 'DELETE_REMOTE_SHARD')\").fetchone()[0])")"
  [[ "$DEG" == "0" && "$GC" == "0" ]] && break
  sleep 0.5
done
[[ "$DEG" == "0" && "$GC" == "0" ]] || { echo "ERROR: expected all objects COMMITTED and 0 pending jobs after bitrot heal (DEG=$DEG GC=$GC)" >&2; exit 1; }
if [[ -e "$CORRUPT_FILE" ]]; then
  ACTUAL_SHA="$(sha256_file "$CORRUPT_FILE")"
  [[ "$ACTUAL_SHA" == "$EXPECTED_SHA" ]] || { echo "ERROR: bitrot file still corrupt ($ACTUAL_SHA != $EXPECTED_SHA)" >&2; exit 1; }
  echo "    bitrot shard repaired cleanly in-place (SHA-256 verified)"
else
  echo "    corrupt shard relocated and garbage-collected"
fi

run_restic check --read-data
run_restic restore latest --target "$TMP_DIR/restore"
[[ "$(sha256_file "$TMP_DIR/src/random_4m.bin")" == "$(sha256_file "$TMP_DIR/restore/random_4m.bin")" ]] || { echo "SHA-256 mismatch after bitrot heal" >&2; exit 1; }

admin_cli keepalive --force >/dev/null
python3 -c "
import sqlite3
c = sqlite3.connect('$TMP_DIR/db/catalog.db')
nulls = c.execute(\"SELECT COUNT(*) FROM accounts WHERE status='ACTIVE' AND last_keepalive_at IS NULL\").fetchone()[0]
assert nulls == 0, f'expected all ACTIVE accounts to have last_keepalive_at, got {nulls} NULL'
print('    Keep-Alive OK')
"

echo "==> [v4] TEST GATE PASSED!"

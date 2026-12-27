#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT_DIR/target}"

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

if [[ "${SKIP_CARGO_CHECKS:-0}" != "1" ]]; then
  echo "==> [v1] 1/5 cargo clippy"
  cargo clippy --all-targets --locked -- -D warnings
  echo "==> [v1] 2/5 cargo test"
  cargo test --locked
fi

command -v restic >/dev/null 2>&1 || { echo "ERROR: restic CLI required" >&2; exit 1; }
echo "==> [v1] 3/5 cargo build --bin restic-proxy"
cargo build --locked --bin restic-proxy

TMP_DIR="$(mktemp -d)"; TMP_DIR="${TMP_DIR%/}"; PROXY_PID=""
cleanup() {
  local rc=$?
  if [[ $rc -ne 0 && -f "$TMP_DIR/proxy.log" ]]; then
    echo "==> [v1] proxy.log (exit code $rc):" >&2
    cat "$TMP_DIR/proxy.log" >&2 || true
  fi
  [[ -n "$PROXY_PID" ]] && kill -TERM "$PROXY_PID" 2>/dev/null && wait "$PROXY_PID" 2>/dev/null || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

write_config() {
  local mock_root="$1"
  cat >"$TMP_DIR/config.toml" <<EOF
[server]
bind_addr = "127.0.0.1:18080"
metrics_addr = "127.0.0.1:19090"
admin_addr = "127.0.0.1:19091"
max_upload_size_mib = 160
max_concurrent_rs_ops = 2

[cache]
lru_dir = "$TMP_DIR/cache/lru"
lru_max_size_gib = 1.0
staging_dir = "$TMP_DIR/cache/staging"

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
tier_a_meta_reserve = 0.20
[[providers]]
id = "mock-tier-a-2"
tier = "A"
tier_a_meta_reserve = 0.20
[[providers]]
id = "mock-tier-b-1"
tier = "B"
[[providers]]
id = "mock-tier-b-2"
tier = "B"
[[providers]]
id = "mock-tier-b-3"
tier = "B"
[[providers]]
id = "mock-tier-b-4"
tier = "B"
[[providers]]
id = "mock-tier-b-5"
tier = "B"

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
[[accounts]]
id = "mock-tier-b-5-acct"
provider_id = "mock-tier-b-5"
rclone_remote = "mock_b5"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
EOF
  mkdir -p "$mock_root"
}

start_proxy() {
  local db_path="$1"
  local mock_root="$2"
  "$TARGET_DIR/debug/restic-proxy" --config "$TMP_DIR/config.toml" --db-path "$db_path" --mock-root "$mock_root" --no-vault >>"$TMP_DIR/proxy.log" 2>&1 &
  PROXY_PID=$!
  for _ in $(seq 1 50); do curl -fsS http://127.0.0.1:19090/readyz >/dev/null 2>&1 && break; sleep 0.2; done
  curl -fsS http://127.0.0.1:19090/readyz >/dev/null
}

stop_proxy() {
  if [[ -n "$PROXY_PID" ]]; then
    kill -TERM "$PROXY_PID"
    wait "$PROXY_PID"
    PROXY_PID=""
  fi
}

mkdir -p "$TMP_DIR/src"
dd if=/dev/urandom of="$TMP_DIR/src/random_20m.bin" bs=1M count=20 status=none
echo "hello restic-proxy v1" >"$TMP_DIR/src/hello.txt"
export RESTIC_PASSWORD="v1-test-password"

echo "==> [v1] 4/5 Phase A: HYBRID_RS (critical, 4+2) + chaos (delete 1 Tier A + 1 Tier B)"
MOCK_A="$TMP_DIR/mock-phase-a"
DB_A="$TMP_DIR/catalog-a.db"
write_config "$MOCK_A"
start_proxy "$DB_A" "$MOCK_A"

export RESTIC_REPOSITORY="rest:http://127.0.0.1:18080/critical/"
restic init
(cd "$TMP_DIR/src" && restic backup .)

# Verify self-describing shard naming on Tier B
find "$MOCK_A/mock_b1/restic-proxy/critical/shards" -type f -name '*.k4_m2_s*_sz*.*' | grep -q . || {
  echo "ERROR: expected self-describing k4_m2 shard naming on mock_b1" >&2; exit 1;
}

stop_proxy
rm -rf "$TMP_DIR/cache/lru"
rm -rf "$MOCK_A/mock_a1" "$MOCK_A/mock_b1"
start_proxy "$DB_A" "$MOCK_A"

mkdir -p "$TMP_DIR/restore-a"
restic restore latest --target "$TMP_DIR/restore-a"
[[ "$(sha256_file "$TMP_DIR/src/random_20m.bin")" == "$(sha256_file "$TMP_DIR/restore-a/random_20m.bin")" ]] || { echo "SHA-256 mismatch Phase A (random_20m.bin)" >&2; exit 1; }
[[ "$(sha256_file "$TMP_DIR/src/hello.txt")" == "$(sha256_file "$TMP_DIR/restore-a/hello.txt")" ]] || { echo "SHA-256 mismatch Phase A (hello.txt)" >&2; exit 1; }
restic check --read-data
stop_proxy

echo "==> [v1] 5/5 Phase B: TIER_B_RS (bulk, 4+3) + chaos (delete 1 Tier A + 1 Tier B + bitrot 1 byte) + forget --prune"
MOCK_B="$TMP_DIR/mock-phase-b"
DB_B="$TMP_DIR/catalog-b.db"
rm -rf "$TMP_DIR/cache/lru"
write_config "$MOCK_B"
start_proxy "$DB_B" "$MOCK_B"

export RESTIC_REPOSITORY="rest:http://127.0.0.1:18080/bulk/"
restic init
(cd "$TMP_DIR/src" && restic backup .)
echo "snapshot 2" >>"$TMP_DIR/src/hello.txt"
(cd "$TMP_DIR/src" && restic backup .)

stop_proxy
rm -rf "$TMP_DIR/cache/lru"
rm -rf "$MOCK_B/mock_a1" "$MOCK_B/mock_b1"
CORRUPT_SHARD="$(find "$MOCK_B/mock_b2/restic-proxy/bulk/shards" -type f | head -n 1)"
[[ -n "$CORRUPT_SHARD" ]] || { echo "ERROR: no shard found to corrupt on mock_b2" >&2; exit 1; }
flip_first_byte "$CORRUPT_SHARD"
start_proxy "$DB_B" "$MOCK_B"

mkdir -p "$TMP_DIR/restore-b"
restic restore latest --target "$TMP_DIR/restore-b"
[[ "$(sha256_file "$TMP_DIR/src/random_20m.bin")" == "$(sha256_file "$TMP_DIR/restore-b/random_20m.bin")" ]] || { echo "SHA-256 mismatch Phase B (random_20m.bin)" >&2; exit 1; }
[[ "$(sha256_file "$TMP_DIR/src/hello.txt")" == "$(sha256_file "$TMP_DIR/restore-b/hello.txt")" ]] || { echo "SHA-256 mismatch Phase B (hello.txt)" >&2; exit 1; }
restic check --read-data
restic forget --keep-last 1 --prune
restic check --read-data
stop_proxy

echo "==> [v1] TEST GATE PASSED!"

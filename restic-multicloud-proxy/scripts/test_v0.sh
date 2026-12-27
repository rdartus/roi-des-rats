#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT_DIR/target}"

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | awk '{print $1}'; else shasum -a 256 "$1" | awk '{print $1}'; fi
}

if [[ "${SKIP_CARGO_CHECKS:-0}" != "1" ]]; then
  echo "==> [v0] 1/5 cargo clippy"
  cargo clippy --all-targets --locked -- -D warnings
  echo "==> [v0] 2/5 cargo test"
  cargo test --locked
fi

command -v restic >/dev/null 2>&1 || { echo "ERROR: restic CLI required (install restic or run ./scripts/test_v0_docker.sh)" >&2; exit 1; }
echo "==> [v0] 3/5 cargo build --bin restic-proxy"
cargo build --locked --bin restic-proxy

TMP_DIR="$(mktemp -d)"; TMP_DIR="${TMP_DIR%/}"; PROXY_PID=""
cleanup() {
  local rc=$?
  if [[ $rc -ne 0 && -f "$TMP_DIR/proxy.log" ]]; then
    echo "==> [v0] proxy.log (exit code $rc):" >&2
    cat "$TMP_DIR/proxy.log" >&2 || true
  fi
  [[ -n "$PROXY_PID" ]] && kill -TERM "$PROXY_PID" 2>/dev/null && wait "$PROXY_PID" 2>/dev/null || true
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

start_proxy() {
  "$TARGET_DIR/debug/restic-proxy" --config "$TMP_DIR/config.toml" --db-path "$TMP_DIR/catalog.db" --mock-root "$TMP_DIR/mock-clouds" --no-vault >>"$TMP_DIR/proxy.log" 2>&1 &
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

cat >"$TMP_DIR/config.toml" <<EOF
[server]
bind_addr = "127.0.0.1:18080"
metrics_addr = "127.0.0.1:19090"
admin_addr = "127.0.0.1:19091"
max_upload_size_mib = 160
[cache]
lru_dir = "$TMP_DIR/cache/lru"
lru_max_size_gib = 1.0
staging_dir = "$TMP_DIR/cache/staging"
[repositories.bulk]
policy_mode = "TIER_A_MIRROR"
append_only = false
primary_rs = { k = 1, m = 0, min_tier_a_shards = 1 }
[[providers]]
id = "mock-tier-a"
tier = "A"
[[accounts]]
id = "mock-tier-a-1"
provider_id = "mock-tier-a"
rclone_remote = "mock_a1"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
EOF

echo "==> [v0] 4/5 démarrage restic-proxy"
start_proxy

echo "==> [v0] 5/5 E2E restic (init -> backup 50 Mo -> restart -> restore + sha256 -> check --read-data -> forget --prune)"
export RESTIC_REPOSITORY="rest:http://127.0.0.1:18080/bulk/"
export RESTIC_PASSWORD="v0-test-password"
mkdir -p "$TMP_DIR/src" "$TMP_DIR/restore"
dd if=/dev/urandom of="$TMP_DIR/src/random_50m.bin" bs=1M count=50 status=none
echo "hello restic-proxy v0" >"$TMP_DIR/src/hello.txt"

restic init
(cd "$TMP_DIR/src" && restic backup .)

echo "==> [v0] redémarrage restic-proxy (persistance S1)"
stop_proxy
start_proxy

restic restore latest --target "$TMP_DIR/restore"
[[ "$(sha256_file "$TMP_DIR/src/random_50m.bin")" == "$(sha256_file "$TMP_DIR/restore/random_50m.bin")" ]] || { echo "SHA-256 mismatch (random_50m.bin)" >&2; exit 1; }
[[ "$(sha256_file "$TMP_DIR/src/hello.txt")" == "$(sha256_file "$TMP_DIR/restore/hello.txt")" ]] || { echo "SHA-256 mismatch (hello.txt)" >&2; exit 1; }
restic check --read-data
echo "snapshot 2" >>"$TMP_DIR/src/hello.txt"
(cd "$TMP_DIR/src" && restic backup .)
restic forget --keep-last 1 --prune
restic check --read-data

stop_proxy
echo "==> [v0] TEST GATE PASSED!"

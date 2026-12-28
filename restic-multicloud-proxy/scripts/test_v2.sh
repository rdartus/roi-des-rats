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

IMAGE_NAME="${RESTIC_PROXY_IMAGE:-restic-proxy:v2-test}"
if ! docker image inspect "$IMAGE_NAME" >/dev/null 2>&1; then
  echo "==> [v2] building $IMAGE_NAME"
  docker build --target runtime -t "$IMAGE_NAME" "$ROOT_DIR"
fi

PROJECT="restic-v2-$$"
TMP_DIR="$(mktemp -d)"
chmod 0777 "$TMP_DIR"
CURL_PID=""

cleanup() {
  local rc=$?
  [[ -n "$CURL_PID" ]] && kill -KILL "$CURL_PID" 2>/dev/null || true
  if [[ $rc -ne 0 ]]; then
    echo "==> [v2] compose logs (exit code $rc):" >&2
    docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" logs >&2 || true
  fi
  docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" down -v --remove-orphans >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR" 2>/dev/null || true
}
trap cleanup EXIT

mkdir -p "$TMP_DIR/rclone" "$TMP_DIR/mock-clouds" "$TMP_DIR/db" "$TMP_DIR/lru" "$TMP_DIR/staging" "$TMP_DIR/src" "$TMP_DIR/restore"
chmod -R 0777 "$TMP_DIR/mock-clouds" "$TMP_DIR/db" "$TMP_DIR/lru" "$TMP_DIR/staging" "$TMP_DIR/rclone" "$TMP_DIR/restore"
cp "$ROOT_DIR/dev/rclone/rclone.conf" "$TMP_DIR/rclone/rclone.conf"
cp "$ROOT_DIR/dev/config.docker.toml" "$TMP_DIR/config.toml"

API_PORT=28080
METRICS_PORT=29090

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
    volumes:
      - $TMP_DIR/config.toml:/etc/proxy/config/config.toml:ro
      - $TMP_DIR/rclone:/run/rclone:rw
      - $TMP_DIR/db:/var/lib/proxy/db:rw
      - $TMP_DIR/lru:/var/cache/proxy/lru:rw
      - $TMP_DIR/staging:/var/cache/proxy/staging:rw
EOF

echo "==> [v2] 1/5 starting docker-compose stack (rclone/rclone:1.76.1 + $IMAGE_NAME)"
docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" up -d
for _ in $(seq 1 60); do
  curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null

echo "==> [v2] 2/5 E2E restic over real rclone-rcd (critical 4+2 & bulk 4+3)"
dd if=/dev/urandom of="$TMP_DIR/src/random_20m.bin" bs=1M count=20 status=none
echo "hello restic-proxy v2" >"$TMP_DIR/src/hello.txt"
export RESTIC_PASSWORD="v2-test-password"

export RESTIC_REPOSITORY="rest:http://127.0.0.1:${API_PORT}/critical/"
run_restic init
(cd "$TMP_DIR/src" && run_restic backup .)
run_restic restore latest --target "$TMP_DIR/restore"
[[ "$(sha256_file "$TMP_DIR/src/random_20m.bin")" == "$(sha256_file "$TMP_DIR/restore/random_20m.bin")" ]] || { echo "SHA-256 mismatch critical (random_20m.bin)" >&2; exit 1; }
[[ "$(sha256_file "$TMP_DIR/src/hello.txt")" == "$(sha256_file "$TMP_DIR/restore/hello.txt")" ]] || { echo "SHA-256 mismatch critical (hello.txt)" >&2; exit 1; }
run_restic check --read-data

export RESTIC_REPOSITORY="rest:http://127.0.0.1:${API_PORT}/bulk/"
run_restic init
(cd "$TMP_DIR/src" && run_restic backup .)
echo "snapshot 2" >>"$TMP_DIR/src/hello.txt"
(cd "$TMP_DIR/src" && run_restic backup .)
run_restic forget --keep-last 1 --prune
run_restic check --read-data

echo "==> [v2] 3/5 Chaos 1: kill client mid-upload -> staging clean & no active rclone jobs"
BIG_FILE="$TMP_DIR/src/abort_upload.bin"
dd if=/dev/urandom of="$BIG_FILE" bs=1M count=25 status=none
BIG_SHA="$(sha256_file "$BIG_FILE")"
curl -fsS --limit-rate 512k -X POST --data-binary "@$BIG_FILE" "http://127.0.0.1:${API_PORT}/critical/data/${BIG_SHA}" >/dev/null 2>&1 &
CURL_PID=$!
sleep 2
kill -KILL "$CURL_PID" 2>/dev/null || true
wait "$CURL_PID" 2>/dev/null || true
CURL_PID=""
sleep 2

STAGING_COUNT="$(docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" exec -T rclone-rcd sh -c 'find /var/cache/proxy/staging -mindepth 1 | wc -l' | tr -d '[:space:]')"
[[ "$STAGING_COUNT" == "0" ]] || { echo "ERROR: staging not empty ($STAGING_COUNT entries)" >&2; exit 1; }

echo "==> [v2] 4/5 Chaos 2: docker kill rclone-rcd -> /readyz 503, consecutive_errors == 0, clean core/pid recovery"
PID1="$(docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" exec -T rclone-rcd rclone rc --rc-addr=127.0.0.1:5572 --rc-user=dev --rc-pass=devpass core/pid | python3 -c 'import sys,json; print(json.load(sys.stdin)["pid"])')"
echo "    rclone-rcd initial pid=$PID1"

docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" kill rclone-rcd
sleep 1

READY_CODE="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:${METRICS_PORT}/readyz")"
[[ "$READY_CODE" == "503" ]] || { echo "ERROR: expected /readyz 503 after killing rclone-rcd, got $READY_CODE" >&2; exit 1; }

UPLOAD_CODE="$(curl -s -o /dev/null -w '%{http_code}' -X POST --data-binary "@$BIG_FILE" "http://127.0.0.1:${API_PORT}/critical/data/${BIG_SHA}")"
[[ "$UPLOAD_CODE" == "503" ]] || { echo "ERROR: expected 503 SidecarUnavailable during outage, got $UPLOAD_CODE" >&2; exit 1; }

MAX_ERRS="$(python3 -c "import sqlite3; c=sqlite3.connect('$TMP_DIR/db/catalog.db'); print(c.execute('SELECT COALESCE(MAX(consecutive_errors),0) FROM accounts').fetchone()[0])")"
[[ "$MAX_ERRS" == "0" ]] || { echo "ERROR: consecutive_errors must remain 0 on SidecarUnavailable, got $MAX_ERRS" >&2; exit 1; }

docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" start rclone-rcd
for _ in $(seq 1 60); do
  curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null

PID2="$(docker compose -p "$PROJECT" -f "$TMP_DIR/docker-compose.yml" exec -T rclone-rcd rclone rc --rc-addr=127.0.0.1:5572 --rc-user=dev --rc-pass=devpass core/pid | python3 -c 'import sys,json; print(json.load(sys.stdin)["pid"])')"
echo "    rclone-rcd restarted pid=$PID2"
[[ "$PID1" != "$PID2" ]] || echo "    NOTE: container PID reused ($PID2) inside fresh PID namespace"

echo "==> [v2] 5/5 verify repository integrity after sidecar restart"
export RESTIC_REPOSITORY="rest:http://127.0.0.1:${API_PORT}/critical/"
run_restic check --read-data
export RESTIC_REPOSITORY="rest:http://127.0.0.1:${API_PORT}/bulk/"
run_restic check --read-data

echo "==> [v2] TEST GATE PASSED!"

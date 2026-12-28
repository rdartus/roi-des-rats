#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

command -v docker >/dev/null 2>&1 || { echo "ERROR: docker CLI required" >&2; exit 1; }
command -v openssl >/dev/null 2>&1 || { echo "ERROR: openssl required" >&2; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "ERROR: python3 required" >&2; exit 1; }

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | awk '{print $1}'; else shasum -a 256 "$1" | awk '{print $1}'; fi
}

run_restic() {
  if command -v restic >/dev/null 2>&1; then
    restic --cacert "$TMP_DIR/tls/ca.crt" "$@"
  else
    docker run --rm --network host \
      -u "$(id -u):$(id -g)" \
      -e HOME=/tmp \
      -e XDG_CACHE_HOME=/tmp/restic-cache \
      -e RESTIC_REPOSITORY="$RESTIC_REPOSITORY" \
      -e RESTIC_PASSWORD="$RESTIC_PASSWORD" \
      -v "$TMP_DIR:$TMP_DIR" \
      -w "$(pwd)" \
      restic/restic:0.19.1 --cacert "$TMP_DIR/tls/ca.crt" "$@"
  fi
}

admin_cli() {
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" exec -T restic-proxy \
    /usr/local/bin/restic-proxy admin --admin-url http://127.0.0.1:9091 "$@"
}

vault_cli() {
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" exec -T \
    -e VAULT_ADDR=http://127.0.0.1:8200 \
    -e VAULT_TOKEN=root \
    vault vault "$@"
}

rclone_dump() {
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" exec -T rclone-rcd \
    rclone rc --url http://127.0.0.1:5572 --rc-user dev --rc-pass devpass config/dump
}

wait_ready() {
  for _ in $(seq 1 80); do
    curl -fsS "http://127.0.0.1:${METRICS_PORT}/readyz" >/dev/null 2>&1 && return 0
    sleep 0.5
  done
  echo "ERROR: restic-proxy did not become ready on :${METRICS_PORT}/readyz" >&2
  return 1
}

wait_vault() {
  for _ in $(seq 1 60); do
    vault_cli status >/dev/null 2>&1 && return 0
    sleep 0.5
  done
  echo "ERROR: vault dev did not become ready" >&2
  return 1
}

served_cert_subject() {
  openssl s_client -connect "127.0.0.1:${API_PORT}" -servername localhost -CAfile "$TMP_DIR/tls/ca.crt" </dev/null 2>/dev/null \
    | openssl x509 -noout -subject 2>/dev/null || true
}

gen_leaf_cert() {
  local cn="$1"
  local out_dir="$2"
  local ext_file="$out_dir/ext.cnf"
  cat >"$ext_file" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1
EOF
  openssl genrsa -out "$out_dir/tls.key" 2048 >/dev/null 2>&1
  openssl req -new -key "$out_dir/tls.key" -subj "/CN=${cn}" -out "$out_dir/tls.csr" >/dev/null 2>&1
  openssl x509 -req -in "$out_dir/tls.csr" -CA "$TMP_DIR/tls/ca.crt" -CAkey "$TMP_DIR/tls/ca.key" \
    -CAcreateserial -out "$out_dir/tls.crt" -days 7 -extfile "$ext_file" >/dev/null 2>&1
  chmod 0644 "$out_dir/tls.crt" "$out_dir/tls.key"
}

IMAGE_NAME="${RESTIC_PROXY_IMAGE:-restic-proxy:v6-test}"
if ! docker image inspect "$IMAGE_NAME" >/dev/null 2>&1; then
  echo "==> [v6] building $IMAGE_NAME"
  docker build --target runtime -t "$IMAGE_NAME" "$ROOT_DIR"
fi

PROJECT="restic-v6-$$"
TMP_DIR="$(mktemp -d)"
chmod 0777 "$TMP_DIR"
COMPOSE_FILE="$TMP_DIR/docker-compose.yml"

cleanup() {
  local rc=$?
  if [[ $rc -ne 0 ]]; then
    echo "==> [v6] compose logs (exit code $rc):" >&2
    docker compose -p "$PROJECT" -f "$COMPOSE_FILE" logs >&2 || true
  fi
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" down -v --remove-orphans >/dev/null 2>&1 || true
  rm -rf "$TMP_DIR" 2>/dev/null || true
}
trap cleanup EXIT

mkdir -p "$TMP_DIR/rclone" "$TMP_DIR/mock-clouds" "$TMP_DIR/db" "$TMP_DIR/lru" "$TMP_DIR/staging" \
  "$TMP_DIR/config" "$TMP_DIR/tls" "$TMP_DIR/tls-v1" "$TMP_DIR/tls-v2" "$TMP_DIR/src" "$TMP_DIR/restore"
chmod -R 0777 "$TMP_DIR"

# Generate test CA + Cert #1 + Cert #2
openssl genrsa -out "$TMP_DIR/tls/ca.key" 2048 >/dev/null 2>&1
openssl req -x509 -new -nodes -key "$TMP_DIR/tls/ca.key" -subj "/CN=proxy-test-ca" -days 7 \
  -out "$TMP_DIR/tls/ca.crt" >/dev/null 2>&1
gen_leaf_cert "proxy-cert-v1" "$TMP_DIR/tls-v1"
gen_leaf_cert "proxy-cert-v2" "$TMP_DIR/tls-v2"
cp "$TMP_DIR/tls-v1/tls.crt" "$TMP_DIR/tls/tls.crt"
cp "$TMP_DIR/tls-v1/tls.key" "$TMP_DIR/tls/tls.key"
chmod 0644 "$TMP_DIR/tls/ca.crt" "$TMP_DIR/tls/tls.crt" "$TMP_DIR/tls/tls.key"

# Empty rclone.conf: all remotes must be injected from Vault at startup!
: >"$TMP_DIR/rclone/rclone.conf"
chmod 0666 "$TMP_DIR/rclone/rclone.conf"

API_PORT=58443
METRICS_PORT=59490
ADMIN_TOKEN="v6-super-admin-token"
AUTH_PASS="v6-restic-auth-pass"
DB_BACKUP_KEYS="1:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
HTPASSWD_HASH="$(docker run --rm "$IMAGE_NAME" hash-password "$AUTH_PASS")"
RESTIC_HTPASSWD="critical:admin:admin:${HTPASSWD_HASH}"

cat >"$TMP_DIR/config/config.toml" <<'EOF'
[server]
bind_addr = "0.0.0.0:8080"
metrics_addr = "0.0.0.0:9090"
admin_addr = "127.0.0.1:9091"
tls_cert_path = "/etc/proxy/tls/tls.crt"
tls_key_path = "/etc/proxy/tls/tls.key"
max_upload_size_mib = 160
max_concurrent_rs_ops = 2
range_direct_threshold_kib = 1024
rclone_op_timeout_secs = 300
emergency_restore_mode = false

[vault]
addr = "http://vault:8200"
auth_mount = "kubernetes"
auth_role = "backup-proxy"
kv_mount = "secret"
rclone_secret_prefix = "backup-proxy/rclone"
internal_secret_path = "backup-proxy/internal"
token_sync_debounce_ms = 150
token_sync_poll_secs = 5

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

cat >"$COMPOSE_FILE" <<EOF
services:
  vault:
    image: hashicorp/vault:1.18
    cap_add:
      - IPC_LOCK
    environment:
      VAULT_DEV_ROOT_TOKEN_ID: root
      VAULT_DEV_LISTEN_ADDRESS: 0.0.0.0:8200
    volumes:
      - $ROOT_DIR/deploy/vault/backup-proxy-policy.hcl:/vault/policy/backup-proxy-policy.hcl:ro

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
    depends_on:
      - vault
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
      VAULT_TOKEN: \${VAULT_SCOPED_TOKEN}
      RCLONE_CONF_PATH: /run/rclone/rclone.conf
      DB_PATH: /var/lib/proxy/db/catalog.db
    volumes:
      - $TMP_DIR/config:/etc/proxy/config:ro
      - $TMP_DIR/tls:/etc/proxy/tls:ro
      - $TMP_DIR/rclone:/run/rclone:rw
      - $TMP_DIR/db:/var/lib/proxy/db:rw
      - $TMP_DIR/lru:/var/cache/proxy/lru:rw
      - $TMP_DIR/staging:/var/cache/proxy/staging:rw
EOF

echo "==> [v6] Gate 1/4: Vault dev real + HCL policy + OAuth2 CAS conflict + --force-vault"
VAULT_SCOPED_TOKEN=placeholder docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d vault rclone-rcd
wait_vault

vault_cli policy write backup-proxy /vault/policy/backup-proxy-policy.hcl >/dev/null
VAULT_SCOPED_TOKEN="$(vault_cli token create -policy=backup-proxy -ttl=1h -field=token)"
export VAULT_SCOPED_TOKEN

vault_cli kv put secret/backup-proxy/internal \
  DB_BACKUP_KEYS="$DB_BACKUP_KEYS" \
  RESTIC_HTPASSWD="$RESTIC_HTPASSWD" >/dev/null

TOK_V1='{"access_token":"tok-v1","expiry":"2027-01-01T00:00:00Z"}'
TOK_V2='{"access_token":"tok-v2","expiry":"2027-06-01T00:00:00Z"}'
TOK_FORCE='{"access_token":"tok-force","expiry":"2028-01-01T00:00:00Z"}'

for r in mock_a1 mock_a2 mock_b2 mock_b3 mock_b4; do
  vault_cli kv put "secret/backup-proxy/rclone/${r}" type=alias "remote=/mock-clouds/${r}" >/dev/null
done
vault_cli kv put secret/backup-proxy/rclone/mock_b1 type=alias remote=/mock-clouds/mock_b1 token="$TOK_V1" >/dev/null

docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d restic-proxy
wait_ready

# Verify all 6 remotes were injected from Vault into rclone-rcd!
rclone_dump | TOK_V1="$TOK_V1" python3 -c '
import os, sys, json
d = json.load(sys.stdin)
for r in ["mock_a1", "mock_a2", "mock_b1", "mock_b2", "mock_b3", "mock_b4"]:
    assert r in d, f"missing remote {r} in config/dump: {d}"
assert d["mock_b1"]["token"] == os.environ["TOK_V1"], d["mock_b1"]
'

# Verify HTTPS + Vault-loaded Basic Auth rejects unauthenticated access (401).
UNAUTH_CODE="$(curl -s -o /dev/null -w '%{http_code}' --cacert "$TMP_DIR/tls/ca.crt" "https://127.0.0.1:${API_PORT}/critical/config")"
[[ "$UNAUTH_CODE" == "401" ]] || { echo "ERROR: expected 401 without Basic Auth, got $UNAUTH_CODE" >&2; exit 1; }

export RESTIC_PASSWORD="v6-restic-password"
export RESTIC_REPOSITORY="rest:https://admin:${AUTH_PASS}@127.0.0.1:${API_PORT}/critical/"
echo "hello v6" >"$TMP_DIR/src/hello.txt"
run_restic init
(cd "$TMP_DIR/src" && run_restic backup hello.txt)

# Trigger a real CAS conflict in Vault: bump mock_b1 v1 -> v2 out-of-band with custom_meta=preserved.
vault_cli kv patch secret/backup-proxy/rclone/mock_b1 custom_meta=preserved >/dev/null

# Atomically update mock_b1 token in rclone.conf (read-only watched by restic-proxy).
CONF_FILE="$TMP_DIR/rclone/rclone.conf" TOK_V2="$TOK_V2" python3 -c '
import os
p = os.environ["CONF_FILE"]
tok = os.environ["TOK_V2"]
lines = open(p).read().splitlines()
out = []
in_b1 = False
wrote_tok = False
for line in lines:
    st = line.strip()
    if st.startswith("[") and st.endswith("]"):
        if in_b1 and not wrote_tok:
            out.append(f"token = {tok}")
            wrote_tok = True
        in_b1 = (st == "[mock_b1]")
        out.append(line)
        continue
    if in_b1 and st.startswith("token"):
        out.append(f"token = {tok}")
        wrote_tok = True
        continue
    out.append(line)
if in_b1 and not wrote_tok:
    out.append(f"token = {tok}")
tmp = p + ".tmp"
with open(tmp, "w") as f:
    f.write("\n".join(out) + "\n")
os.chmod(tmp, 0o666)
os.replace(tmp, p)
'

SYNCED_CAS=0
for _ in $(seq 1 40); do
  if vault_cli kv get -format=json secret/backup-proxy/rclone/mock_b1 | TOK_V2="$TOK_V2" python3 -c '
import os, sys, json
d = json.load(sys.stdin)["data"]
ver = d["metadata"]["version"]
data = d["data"]
assert ver >= 3 and data.get("token") == os.environ["TOK_V2"] and data.get("custom_meta") == "preserved", (ver, data)
' 2>/dev/null; then
    SYNCED_CAS=1
    break
  fi
  sleep 0.25
done
[[ "$SYNCED_CAS" == "1" ]] || {
  echo "ERROR: Vault did not receive CAS-merged token v3 for mock_b1" >&2
  vault_cli kv get -format=json secret/backup-proxy/rclone/mock_b1 >&2 || true
  exit 1
}

# Verify admin reload --force-vault overwrites rclone-rcd from Vault.
vault_cli kv patch secret/backup-proxy/rclone/mock_b1 token="$TOK_FORCE" >/dev/null
admin_cli reload --force-vault >/dev/null
rclone_dump | TOK_FORCE="$TOK_FORCE" python3 -c '
import os, sys, json
d = json.load(sys.stdin)
assert d["mock_b1"]["token"] == os.environ["TOK_FORCE"], d["mock_b1"]
'
echo "    Gate 1 (Vault dev + HCL + CAS conflict + --force-vault) OK"

echo "==> [v6] Gate 2/4: Live TLS hot-reload during restic backup"
SUBJ1="$(served_cert_subject)"
[[ "$SUBJ1" == *"CN = proxy-cert-v1"* || "$SUBJ1" == *"CN=proxy-cert-v1"* ]] || {
  echo "ERROR: expected initial cert proxy-cert-v1, got '$SUBJ1'" >&2
  exit 1
}

dd if=/dev/urandom of="$TMP_DIR/src/big.bin" bs=1M count=16 status=none
(cd "$TMP_DIR/src" && run_restic backup big.bin) &
BACKUP_PID=$!

# Swap cert atomically mid-backup!
sleep 0.3
cp "$TMP_DIR/tls-v2/tls.key" "$TMP_DIR/tls/tls.key.new"
cp "$TMP_DIR/tls-v2/tls.crt" "$TMP_DIR/tls/tls.crt.new"
chmod 0644 "$TMP_DIR/tls/tls.key.new" "$TMP_DIR/tls/tls.crt.new"
mv "$TMP_DIR/tls/tls.key.new" "$TMP_DIR/tls/tls.key"
mv "$TMP_DIR/tls/tls.crt.new" "$TMP_DIR/tls/tls.crt"

wait "$BACKUP_PID"

ROTATED=0
for _ in $(seq 1 40); do
  SUBJ2="$(served_cert_subject)"
  if [[ "$SUBJ2" == *"CN = proxy-cert-v2"* || "$SUBJ2" == *"CN=proxy-cert-v2"* ]]; then
    ROTATED=1
    break
  fi
  sleep 0.25
done
[[ "$ROTATED" == "1" ]] || { echo "ERROR: TLS cert did not rotate to proxy-cert-v2 (got '$SUBJ2')" >&2; exit 1; }

run_restic check --read-data
run_restic restore latest --target "$TMP_DIR/restore"
[[ "$(sha256_file "$TMP_DIR/src/big.bin")" == "$(sha256_file "$TMP_DIR/restore/big.bin")" ]] || {
  echo "ERROR: SHA-256 mismatch after TLS hot-reload" >&2
  exit 1
}
echo "    Gate 2 (TLS hot-reload mid-backup) OK"

echo "==> [v6] Gate 3/4: Prometheus /metrics + PrometheusRule check + sidecar crash/recovery"
admin_cli backup-db | python3 -c 'import sys,json; d=json.load(sys.stdin); assert len(d["uploaded_providers"]) == 2, d'

METRICS_BODY="$(curl -fsS "http://127.0.0.1:${METRICS_PORT}/metrics")"
printf '%s' "$METRICS_BODY" | python3 -c '
import re, sys
body = sys.stdin.read()
required = [
    "backup_proxy_objects_total",
    "backup_proxy_fallback_rs_objects_total",
    "backup_proxy_jobs_total",
    "backup_proxy_heal_throttled_by_quota",
    "backup_proxy_accounts_total",
    "backup_proxy_db_backup_last_success_timestamp_seconds",
    "backup_proxy_vault_sync_errors_total",
    "backup_proxy_scrub_gc_dry_run",
    "backup_proxy_sidecar_unavailable",
    "backup_proxy_account_quota_ratio",
]
for m in required:
    assert re.search(rf"^# TYPE {re.escape(m)} (gauge|counter)$", body, re.M), f"missing TYPE for {m}"
# Check every metric referenced in deploy/k8s/prometheus-rule.yaml is exported!
rule_text = open("deploy/k8s/prometheus-rule.yaml").read()
for m in set(re.findall(r"backup_proxy_[a-z0-9_]+", rule_text)):
    assert f"# TYPE {m} " in body, f"PrometheusRule references unexported metric {m}"
assert "backup_proxy_sidecar_unavailable 0" in body, "expected sidecar_unavailable 0"
'

# Crash rclone-rcd -> /readyz 503 and backup_proxy_sidecar_unavailable 1
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" kill rclone-rcd
SIDE_DOWN=0
for _ in $(seq 1 30); do
  CODE="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:${METRICS_PORT}/readyz")"
  M="$(curl -fsS "http://127.0.0.1:${METRICS_PORT}/metrics")"
  if [[ "$CODE" == "503" && "$M" == *"backup_proxy_sidecar_unavailable 1"* ]]; then
    SIDE_DOWN=1
    break
  fi
  sleep 0.5
done
[[ "$SIDE_DOWN" == "1" ]] || { echo "ERROR: expected /readyz 503 and sidecar_unavailable 1 when rclone-rcd killed" >&2; exit 1; }

# Simulate tmpfs wiped on restart -> proxy watchdog must re-inject all remotes from Vault automatically!
: >"$TMP_DIR/rclone/rclone.conf"
chmod 0666 "$TMP_DIR/rclone/rclone.conf"
docker compose -p "$PROJECT" -f "$COMPOSE_FILE" up -d rclone-rcd
wait_ready

METRICS_AFTER="$(curl -fsS "http://127.0.0.1:${METRICS_PORT}/metrics")"
[[ "$METRICS_AFTER" == *"backup_proxy_sidecar_unavailable 0"* ]] || {
  echo "ERROR: expected sidecar_unavailable 0 after rclone-rcd recovery" >&2
  exit 1
}
rclone_dump | python3 -c '
import sys, json
d = json.load(sys.stdin)
for r in ["mock_a1", "mock_a2", "mock_b1", "mock_b2", "mock_b3", "mock_b4"]:
    assert r in d, f"missing re-injected remote {r}: {d}"
'
run_restic snapshots >/dev/null
echo "    Gate 3 (Prometheus /metrics + sidecar recovery) OK"

echo "==> [v6] Gate 4/4: Distroless admin CLI + deploy/ manifest invariants"
admin_cli status | python3 -c '
import sys, json
d = json.load(sys.stdin)
assert d["ready"] is True, d
assert d["sidecar_unavailable"] is False, d
assert "vault_sync_errors_total" in d, d
assert d["db_backup_last_success_ts"] > 0, d
'

python3 -c '
vals = open("deploy/helm/values.yaml").read()
assert "strategy: Recreate" in vals
assert "rclone/rclone" in vals and "1.76.1" in vals
assert "readOnly: true" in vals
assert "backup-proxy-admin" in vals
assert "serviceMonitor:" in vals

dep = open("deploy/k8s/deployment.yaml").read()
assert "type: Recreate" in dep
assert "terminationGracePeriodSeconds: 180" in dep
assert "runAsNonRoot: true" in dep
assert "readOnlyRootFilesystem: true" in dep
# Ensure backup-proxy-admin appears only once (app container, never rclone-rcd).
assert dep.count("backup-proxy-admin") == 1, dep.count("backup-proxy-admin")

rule = open("deploy/k8s/prometheus-rule.yaml").read()
for alert in [
    "BackupProxyUnrecoverableObjects",
    "BackupProxyAccountSuspended",
    "BackupProxyDegradedObjects",
    "BackupProxyHealThrottledByQuota",
    "BackupProxyFallbackRsActive",
    "BackupProxyJobsWaitingCapacity",
    "BackupProxyCatalogBackupStale",
    "BackupProxyVaultSyncErrors",
    "BackupProxyScrubGcDryRunActive",
]:
    assert alert in rule, f"missing alert {alert}"

np = open("deploy/k8s/network-policy.yaml").read()
assert "kind: NetworkPolicy" in np and "port: 8200" in np and "port: 8080" in np and "port: 9090" in np

hcl = open("deploy/vault/backup-proxy-policy.hcl").read()
assert "secret/data/backup-proxy/rclone/*" in hcl
assert "patch" in hcl
assert "secret/data/backup-proxy/internal" in hcl
'
echo "    Gate 4 (Distroless admin CLI + deploy/ manifests) OK"

echo "==> [v6] TEST GATE PASSED!"

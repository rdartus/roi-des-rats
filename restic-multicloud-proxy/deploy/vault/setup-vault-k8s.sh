#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
POLICY_FILE="${SCRIPT_DIR}/backup-proxy-policy.hcl"
NAMESPACE="${BACKUP_PROXY_NAMESPACE:-backups}"
SERVICE_ACCOUNT="${BACKUP_PROXY_SA:-backup-proxy}"
ROLE_NAME="${BACKUP_PROXY_VAULT_ROLE:-backup-proxy}"
AUTH_MOUNT="${BACKUP_PROXY_VAULT_AUTH_MOUNT:-kubernetes}"
TTL="${BACKUP_PROXY_VAULT_TTL:-1h}"

vault policy write backup-proxy "$POLICY_FILE"
vault write "auth/${AUTH_MOUNT}/role/${ROLE_NAME}" \
  bound_service_account_names="$SERVICE_ACCOUNT" \
  bound_service_account_namespaces="$NAMESPACE" \
  policies=backup-proxy \
  ttl="$TTL"

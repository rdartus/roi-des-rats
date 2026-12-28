path "secret/metadata/backup-proxy/rclone/*" {
  capabilities = ["list", "read"]
}
path "secret/data/backup-proxy/rclone/*" {
  capabilities = ["read", "update", "patch"]
}
path "secret/data/backup-proxy/internal" {
  capabilities = ["read"]
}

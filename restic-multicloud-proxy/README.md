# `restic-proxy` (`restic-multicloud-proxy`)

Crate Rust (édition **2024**, `rust-version = "1.94"`) implémentant le proxy de sauvegarde distribuée multi-cloud du projet **roi-des-rats**.

## Documentation complète

- [README principal du dépôt](../README.md)
- [Configuration, `targets.toml` & référence CLI](../docs/configuration.md)
- [Déploiement Kubernetes, Helm, HashiCorp Vault & TLS](../docs/deployment.md)
- [Exploitation, Observabilité & Runbooks](../docs/operations.md)
- [Reprise post-désastre (DR) & Restauration](../docs/disaster-recovery.md)
- [Développement, Architecture du code, Tests & CI/CD](../docs/development.md)
- [Architecture et Plan de Backup Distribué Multi-Cloud](../Architecture%20et%20Plan%20de%20Backup%20Distribué%20Multi-Cloud.md)

## Commandes utiles

```bash
# Vérifications locales
cargo clippy --all-targets -- -D warnings
cargo test

# Démarrage rapide en local (LocalFsBackend)
ADMIN_TOKEN="dev-admin-token" cargo run --bin restic-proxy -- \
  --config ./dev/config.toml \
  --db-path ./dev/data/catalog.db \
  --mock-root ./dev/mock-clouds \
  --no-vault

# Stack Docker Compose avec rclone-rcd
docker compose up --build -d

# Builds Docker (tester & runtime distroless)
docker build --target tester  -t restic-proxy:tester .
docker build --target runtime -t restic-proxy:ci .

# Test Gate v0 en conteneur Docker
./scripts/test_v0_docker.sh
```

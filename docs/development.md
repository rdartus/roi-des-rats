# Développement, Architecture du code, Tests & CI/CD

Ce guide présente l'organisation interne de `restic-multicloud-proxy`, les prérequis, la suite de tests (`cargo test`, Docker, E2E `v0` → `v6`) et le pipeline CI/CD.

---

## 1. Cartographie du code source

Crate Rust édition **2024** (`rust-version = "1.94"`), située dans [restic-multicloud-proxy/](../restic-multicloud-proxy/).

| Chemin | Responsabilité |
| :--- | :--- |
| `src/main.rs` | Point d'entrée CLI (`clap`), bootstrap Vault/TLS/DR, watchdog `core/pid`, lancement des 3 serveurs HTTP et arrêt gracieux `SIGTERM`. |
| `src/config.rs` | Parsing et validation de `config.toml` et des fragments `providers.d/*.toml`. |
| `src/error.rs` | Types d'erreurs HTTP/applicatifs (`ProxyError`). |
| `src/api/router.rs` | Routage Axum 0.8 (routes normalisées avec/sans trailing slash, `DefaultBodyLimit`) pour Restic et métriques/santé. |
| `src/api/handlers.rs` | Endpoints Restic REST v2 (`config`, `keys`, `snapshots`, `index`, `data`, `locks` locaux en SQLite), streaming JSON, `/healthz`, `/readyz`. |
| `src/api/range.rs` | Parsing/validation RFC 9110 de l'en-tête `Range` (incluant suffixes `-N` et réponses `416`). |
| `src/api/auth.rs` | Basic Auth Argon2id (`backup` / `admin`), cache `moka` (TTL 5 min) indexé par `BLAKE3`. |
| `src/api/admin.rs` | API locale `127.0.0.1:9091/admin/*` protégée par Bearer `ADMIN_TOKEN` (*fail-closed*). |
| `src/api/metrics.rs` | Rendu OpenMetrics/Prometheus des 10 métriques sur `:9090/metrics`. |
| `src/api/tls.rs` | Terminaison HTTPS `rustls` / `tokio-rustls` / `hyper` / `hyper-util` (provider `ring`, ALPN `h2` & `http/1.1`) et `HotReloadCertResolver` (`ResolvesServerCert` + watcher `notify`). |
| `src/db/sqlite.rs` | Double pool SQLx WAL (`read_pool` max 8 lecture seule, `write_pool` max 1 avec `BEGIN IMMEDIATE`), migrations, `vacuum_into`, `wal_checkpoint_truncate`. |
| `src/db/reconcile.rs` | Synchronisation déclarative `config.toml` → tables `repositories`, `providers`, `accounts`. |
| `src/db/recovery.rs` | `recover_dirty_state()` : nettoyage `PENDING`/`UPLOADING`/`MIGRATING`, recalcul `quota_reserved_bytes`, purge `staging/`, réindexation `lru/`. |
| `src/engine/codec.rs` | Encodage/décodage Reed-Solomon systématique (`reed-solomon-simd`, padding pair, `Semaphore` partagé). |
| `src/engine/placement.rs` | Placement par Failure Domain (Tier B Data / Tier A Parity, `fallback_rs`, `tier_a_meta_reserve`, nommage `{h0h1}/...`). |
| `src/engine/quotas.rs` | Fenêtres `MONTHLY`/`DAILY`/`HOURLY`, scoring multi-critères, synchronisation `operations/about`. |
| `src/engine/cache.rs` | `DiskLruCache` atomique sur disque. |
| `src/engine/writer.rs` | Upload streaming vers staging + `SHA-256`, transaction en 2 temps, verrou `POST` concurrent, idempotence (hors `UNRECOVERABLE`), failover d'upload. |
| `src/engine/reader.rs` | Singleflight (`tokio::spawn` + `broadcast` + `scopeguard`), `Range` hybride (LRU / direct `< 1 MiB` / Fetch-Whole-Shard) + escalade bitrot 60 s, reconstruction RS. |
| `src/storage/mod.rs` | Trait figé `StorageBackend`, `RemoteConfigManager`, types `AccountRef`, `ByteRange`, `StorageError`. |
| `src/storage/local_fs.rs` | `LocalFsBackend` (tests rapides et exécution locale sans `rclone`). |
| `src/storage/rclone.rs` | `RcloneClient` (`_async: true`, `job/status`, `job/stop`, suivi `core/pid`, `SidecarUnavailable`, `config/create`/`update` avec `opt: { obscure: true, nonInteractive: true }`, `config/delete`). |
| `src/storage/limiter.rs` | `LimitedStorageBackend` (`Semaphore` concurrence, rate-limiter `governor`, circuit-breaker `COOLDOWN`, seuil `SUSPENDED`). |
| `src/maintenance/mod.rs` | `MaintenanceContext`, `MaintenanceMetrics`, `reload_config_and_hot_add`, `mark_account_dead`, `mark_provider_dead`, `start_account_drain`. |
| `src/maintenance/scheduler.rs` | `JobScheduler` (`dedup_key`, `payload` JSON, `WAITING_CAPACITY`, planification scrub/backup/keepalive/about). |
| `src/maintenance/healer.rs` | `HEAL_OBJECT` (P0 vs P2 plafonné à 85 %, préférence Tier A, anti-race `DELETING`) et `SYNC_TIER_A_MIRROR`. |
| `src/maintenance/drainer.rs` | `DRAIN_ACCOUNT` (inter-provider prioritaire, sinon intra-provider `MIGRATING` avec jitter 30–120 s, `config/delete` post-GC). |
| `src/maintenance/scrubber.rs` | Light Scrub (256 préfixes `{00..ff}`, garde-fou dossier inexistant, `SUSPENDED`) et Deep Scrub budgété. |
| `src/maintenance/keepalive.rs` | Touches périodiques sur les comptes actifs. |
| `src/maintenance/vault.rs` | Auth Kubernetes Vault, renouvellement 70 % TTL, ré-auth `403`, réconciliation `expiry` (`--force-vault`), watcher `notify` + `PATCH` CAS read-merge-retry. |
| `src/recovery/crypto.rs` | `BackupKeyRing`, format `RMPX` v1 (`zstd` + `XChaCha20-Poly1305 STREAM` 64 KiB). |
| `src/recovery/backup.rs` | `BACKUP_DB` (`T0` avant `VACUUM INTO`, rotation `db_backup_retention_count`, purge des tombstones `< T0`). |
| `src/recovery/tombstones.rs` | Journalisation synchrone `_system/tombstones/` et flush au `SIGTERM`. |
| `src/recovery/dr.rs` | Implémentations des Scénarios A, B et C. |
| `src/recovery/inventory.rs` | Parsing/validation `targets.toml`, chiffrement/réplication `targets.toml.enc` et sync `restic-cache`. |
| `src/recovery/restore.rs` | Génération YAML `restore-k8s` (`dr` / `swap`, migration `StorageClass`) et exécution `restore-standalone`. |
| `migrations/0001_init.sql` | Schéma SQLite complet (`repositories`, `restic_locks`, `providers`, `accounts`, `account_usage_windows`, `objects`, `object_shards`, `background_jobs`). |

---

## 2. Prérequis

| Outil | Version minimale | Usage |
| :--- | :--- | :--- |
| **Rust** (`rustup`, `cargo`, `clippy`) | `1.94` (édition 2024) | Compilation, lint et `cargo test` |
| **Compilateur C** (`cc` / `gcc`) | Système | `zstd-sys`, `libsqlite3-sys`, `ring` |
| **Docker & Docker Compose** | Compose v2 | Builds `tester`/`runtime`, `rclone-rcd` et Test Gates `v2`–`v6` |
| **Python 3** (stdlib `sqlite3`) | `3.x` | Assertions SQLite dans les scripts `test_v*.sh` |
| **`curl` & `openssl`** | Système | Sondes `/readyz` et génération de certificats de test (`test_v6.sh`) |
| **`restic`** | `>= 0.19.1` *(optionnel)* | Exécution native ; sinon les scripts utilisent `restic/restic:0.19.1` en Docker |

---

## 3. Suite de tests

### Lint et tests d'intégration / chaos (`LocalFsBackend`)

```bash
cd restic-multicloud-proxy
cargo clippy --all-targets -- -D warnings
cargo test
```

Fichiers dans `tests/` :
- [sqlite_concurrency.rs](../restic-multicloud-proxy/tests/sqlite_concurrency.rs) : concurrence WAL (20 opérations simultanées sans `SQLITE_BUSY`), routage REST v2, locks locaux, `Range` `416`, `append_only`.
- [v1_engine_chaos.rs](../restic-multicloud-proxy/tests/v1_engine_chaos.rs) : encodage RS, padding pair, perte 1 Tier A + 1 Tier B, corruption bitrot, annulation client Singleflight.
- [v2_rclone_and_hybrid_range.rs](../restic-multicloud-proxy/tests/v2_rclone_and_hybrid_range.rs) : RPC async `rclone-rcd` mocké, `job/stop`, `SidecarUnavailable` / `core/pid`, limiteur `429`, `Range` hybride (`200 OK`, escalade 60 s).
- [v3_quotas_auth_recovery.rs](../restic-multicloud-proxy/tests/v3_quotas_auth_recovery.rs) : fenêtres de quotas, `fallback_rs`, failover d'upload, Argon2id (`backup`/`admin`), `recover_dirty_state()`.
- [v4_maintenance_admin.rs](../restic-multicloud-proxy/tests/v4_maintenance_admin.rs) : `Healer`, `Drainer`, `Scrubber`, `KeepAlive`, `Hot-Add`, API `/admin/*` Bearer.
- [v5_dr_and_restore.rs](../restic-multicloud-proxy/tests/v5_dr_and_restore.rs) : `BACKUP_DB`, tombstones, Scénarios A/B/C, `targets.toml`, `restore-k8s` (`--override-storage-class`), `restore-standalone`.
- [v6_vault_tls_metrics.rs](../restic-multicloud-proxy/tests/v6_vault_tls_metrics.rs) : Vault mocké (Kubernetes Auth, renew 70 %, ré-auth `403`, CAS retry), TLS hot-reload, exposition `/metrics`.

### Builds Docker

Le [Dockerfile](../restic-multicloud-proxy/Dockerfile) définit deux cibles finales :
- `tester` : toolchain Rust `1.94`, `clippy`, `curl` et binaire statique `restic 0.19.1`.
- `runtime` : `gcr.io/distroless/cc-debian12:nonroot` (zéro shell, zéro toolchain, utilisateur `1000:1000`), construit via `cargo-chef` avec `--locked`.

```bash
cd restic-multicloud-proxy
docker build --target tester  -t restic-proxy:tester .
docker build --target runtime -t restic-proxy:ci .
docker run --rm restic-proxy:ci --version
```

### Test Gates E2E (`v0` → `v6`)

- Wrapper Docker rapide pour `v0` (et toute commande dans `tester`) :
  ```bash
  cd restic-multicloud-proxy
  ./scripts/test_v0_docker.sh
  # ou :
  ./scripts/test_v0_docker.sh ./scripts/test_v1.sh
  ```
- Gates complets `v2` → `v6` avec vrais `rclone/rclone:1.76.1`, `restic/restic:0.19.1` et `hashicorp/vault:1.18` :
  ```bash
  cd restic-multicloud-proxy
  RESTIC_PROXY_IMAGE=restic-proxy:ci ./scripts/test_v2.sh
  RESTIC_PROXY_IMAGE=restic-proxy:ci ./scripts/test_v3.sh
  RESTIC_PROXY_IMAGE=restic-proxy:ci ./scripts/test_v4.sh
  RESTIC_PROXY_IMAGE=restic-proxy:ci ./scripts/test_v5.sh
  RESTIC_PROXY_IMAGE=restic-proxy:ci ./scripts/test_v6.sh
  ```

> **Environnement Coder / DinD** : si `/tmp` n'est pas partagé avec le daemon Docker, préfixez les commandes `test_v2.sh`..`test_v6.sh` avec `TMPDIR="${HOME}/.cache/tmp-e2e"` (après `mkdir -p "${HOME}/.cache/tmp-e2e"`).

---

## 4. Pipeline CI/CD & Maintenance

- **GitHub Actions** ([.github/workflows/ci.yml](../.github/workflows/ci.yml)) : déclenché sur `push` (`main` et tags `v*`), `pull_request` et `workflow_dispatch`.
  1. Job **`test-v1`** : construit `--target tester` (cache Buildx `type=gha`), met en cache le registre Cargo et `target/`, puis exécute `./scripts/test_v0.sh && SKIP_CARGO_CHECKS=1 ./scripts/test_v1.sh`.
  2. Job **`docker-runtime`** (dépend de `test-v1`) : construit l'image `distroless` (`restic-proxy:ci`), exécute un smoke-test `--version`, puis lance séquentiellement `test_v2.sh`, `test_v3.sh`, `test_v4.sh`, `test_v5.sh` et `test_v6.sh`.
  3. Job **`publish`** (dépend de `docker-runtime`, sur `push` vers `main` / tags `v*` ou `workflow_dispatch`) : publie l'image `runtime` sur `ghcr.io/rdartus/roi-des-rats` avec les tags SemVer lus depuis `restic-multicloud-proxy/Cargo.toml` (`latest`, `<major>` si `>= 1`, `<major>.<minor>`, `<major>.<minor>.<patch>`).
- **Renovate** ([renovate.json](../renovate.json)) : maintient les managers `github-actions` (groupé) et `cargo` (groupement des mises à jour `minor`/`patch` + maintenance `Cargo.lock`).

---

## 5. Ressources annexes à la racine

- [github-social-preview.jpg](../github-social-preview.jpg) : bannière de prévisualisation du dépôt.
- [roidesrats.jpg](../roidesrats.jpg) : illustration source du projet.
- [roi_des_rats_svg.py](../roi_des_rats_svg.py) : script Python de vectorisation SVG 3 couleurs à partir de l'illustration.

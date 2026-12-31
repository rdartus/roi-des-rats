# roi-des-rats — `restic-multicloud-proxy`

![roi-des-rats social preview](./github-social-preview.jpg)

Proxy de sauvegarde distribuée en **Rust** couplant **Restic** (déduplication, chiffrement, snapshots) et **`rclone rcd`** (couche de transport multi-fournisseurs), avec codage d'effacement **Reed-Solomon** systématique, gestion de quotas par *Failure Domain*, workers de maintenance autonomes, intégration **HashiCorp Vault**, **TLS hot-reload** et reprise complète post-désastre (**DR**).

## Documentation détaillée

| Guide | Contenu |
| :--- | :--- |
| **[Configuration & CLI](./docs/configuration.md)** | `config.toml`, `providers.d/*.toml`, `targets.toml`, formats `RESTIC_HTPASSWD` / `DB_BACKUP_KEYS` et référence complète des flags et sous-commandes CLI |
| **[Déploiement Kubernetes & Vault](./docs/deployment.md)** | Helm (`bjw-s/app-template`), manifestes K8s autonomes, Secrets, HashiCorp Vault (KV v2 + CAS), TLS `rustls` à chaud, `NetworkPolicy` et vérifications post-déploiement |
| **[Exploitation, Observabilité & Runbooks](./docs/operations.md)** | API/CLI `admin`, procédures Day-2 (*Hot-Add*, *Drain*, `SUSPENDED`/`mark-dead`, rotations), arrêt gracieux `SIGTERM`, 10 métriques Prometheus et runbooks des 9 alertes |
| **[Reprise post-désastre (DR) & Restauration](./docs/disaster-recovery.md)** | Kit de Survie, arborescence distante, Scénarios A/B/C, `restore-k8s` (migration `StorageClass`, mode `swap`), `restore-standalone`, `restic mount` et Game Days |
| **[Développement, Tests & CI/CD](./docs/development.md)** | Cartographie du code Rust, prérequis, tests `cargo`/Docker, Test Gates `v0`→`v6`, pipeline GitHub Actions, Renovate et ressources annexes |
| **[Architecture & Spécifications (source canonique)](./Architecture%20et%20Plan%20de%20Backup%20Distribué%20Multi-Cloud.md)** | Document de conception détaillé et choix d'architecture |

---

## Vue d'ensemble & ports

| Composant / Port | Rôle |
| :--- | :--- |
| **`restic-proxy`** (`:8080`) | API HTTP(S) Restic REST v2 (streaming JSON, HTTP `Range` hybride, verrous `locks/` locaux en SQLite, Basic Auth Argon2id optionnelle, TLS `rustls` hot-reload) |
| **Métriques & Santé** (`:9090`) | `/healthz` (liveness), `/readyz` (readiness : DB + stockage / `rclone-rcd`), `/metrics` (Prometheus) |
| **API d'administration** (`127.0.0.1:9091`) | Routes `/admin/*` strictement locales, protégées par `Authorization: Bearer <ADMIN_TOKEN>` (*fail-closed* `401` si absent) |
| **`rclone-rcd`** (`127.0.0.1:5572`) | Sidecar de transport multi-cloud (`rclone/rclone:1.76.1`, `--rc-serve`) |
| **SQLite WAL** (`catalog.db`) | Catalogue d'objets/shards, quotas glissants (`MONTHLY`/`DAILY`/`HOURLY`), file `background_jobs`, `restic_locks` |

### État d'avancement

| Version | Contenu | Statut |
| :--- | :--- | :--- |
| **v0** | Socle Rust, SQLite WAL (2 pools) & API Restic REST v2 (`LocalFsBackend`) | Fait |
| **v1** | Reed-Solomon (`reed-solomon-simd`), Failure Domains Tier A/B, LRU & Singleflight | Fait |
| **v2** | Client `rclone rcd` async (`_async`/`job/stop`/`core/pid`), `Range` hybride & Compose | Fait |
| **v3** | Quotas (`MONTHLY`/`DAILY`/`HOURLY`), failover d'upload, Auth Argon2 & `recover_dirty_state()` | Fait |
| **v4** | Workers (`Healer`, `Drainer`, `Scrubber`, `GC`, `Keep-Alive`), API & CLI `admin` | Fait |
| **v5** | `BACKUP_DB` streaming (`zstd` + `XChaCha20-Poly1305`), tombstones, DR (A, B, C) & restore PVCs/disques | Fait |
| **v6** | Vault OAuth2 CAS, TLS `rustls` hot-reload, métriques Prometheus/`PrometheusRule` & déploiement K8s | Fait |

---

## Structure du dépôt

```text
roi-des-rats/
├── README.md                                  # Ce guide d'entrée
├── Architecture et Plan de Backup Distribué Multi-Cloud.md
├── docs/                                      # Documentation complète (config, deploy, ops, DR, dev)
├── .github/workflows/ci.yml                   # Pipeline CI/CD (tester + distroless + E2E v0–v6)
├── renovate.json                              # Maintenance GitHub Actions & Cargo
├── github-social-preview.jpg / roidesrats.jpg / roi_des_rats_svg.py
└── restic-multicloud-proxy/
    ├── README.md                              # Fiche rapide de la crate Rust
    ├── Cargo.toml / Cargo.lock / Dockerfile   # Crate Rust 2024 (1.94+) & build multi-stage distroless
    ├── docker-compose.yml                     # Stack locale nominale (rclone-rcd + restic-proxy)
    ├── docker-compose.recovery.yml            # Stack locale de secours (Scénario B)
    ├── migrations/0001_init.sql               # Schéma SQLite WAL complet
    ├── dev/                                   # config.toml, config.docker.toml, targets.toml, rclone/
    ├── deploy/                                # Helm (bjw-s/app-template), K8s, PrometheusRule, NetworkPolicy, Vault
    ├── scripts/                               # test_v0.sh..test_v6.sh & test_v0_docker.sh
    ├── src/                                   # api, db, engine, maintenance, recovery, storage
    └── tests/                                 # 7 suites de tests d'intégration et chaos
```

---

## Démarrage rapide

### Prérequis

Rust `1.94+` (édition 2024, `clippy`), compilateur C (`cc`), Docker & Docker Compose v2, Python 3 (`sqlite3`), `curl`, `openssl`, et optionnellement `restic >= 0.19.1` (sinon les scripts utilisent `restic/restic:0.19.1` en Docker).

> **Note environnement Coder / Docker-in-Docker (DinD)**
> Si `/tmp` n'est pas partagé entre votre conteneur de dev et le daemon Docker, les bind-mounts créés par `mktemp -d` dans `/tmp` apparaîtront vides côté Docker (`Is a directory`). Exportez `TMPDIR` sous `${HOME}` avant de lancer les scripts E2E Docker Compose :
> ```bash
> mkdir -p "${HOME}/.cache/tmp-e2e"
> export TMPDIR="${HOME}/.cache/tmp-e2e"
> ```

### Option A — Exécution locale rapide (`LocalFsBackend`, sans `rclone`)

```bash
cd restic-multicloud-proxy

export DB_BACKUP_KEYS="1:$(openssl rand -hex 32)"
export ADMIN_TOKEN="dev-admin-token"

cargo run --bin restic-proxy -- \
  --config ./dev/config.toml \
  --db-path ./dev/data/catalog.db \
  --mock-root ./dev/mock-clouds \
  --no-vault
```

Le serveur écoute sur `http://127.0.0.1:8080` (API Restic), `http://127.0.0.1:9090` (`/healthz`, `/readyz`, `/metrics`) et `http://127.0.0.1:9091` (`/admin/*`).

### Option B — Stack Docker Compose avec vrai `rclone/rclone:1.76.1`

```bash
cd restic-multicloud-proxy
mkdir -p dev/mock-clouds
docker compose up --build -d
curl -fsS http://127.0.0.1:9090/readyz
```

Par défaut, [docker-compose.yml](./restic-multicloud-proxy/docker-compose.yml) utilise `ADMIN_TOKEN=dev-admin-token` et une clé `DB_BACKUP_KEYS` de développement (à remplacer hors tests locaux).

### Utiliser le proxy avec `restic`

```bash
export RESTIC_REPOSITORY="rest:http://127.0.0.1:8080/critical/"
export RESTIC_PASSWORD="mon-mot-de-passe-restic"

restic init
restic backup --pack-size 64 --tag target:app-data /chemin/vers/donnees
restic snapshots
restic check
restic restore latest --target /tmp/restore --verify
```

> Sur le dépôt `bulk` (`append_only = false`), la purge fonctionne directement (`restic -r rest:http://127.0.0.1:8080/bulk/ forget --keep-last 7 --prune`).
> Sur `critical` (`append_only = true`), seul un identifiant doté du rôle `admin` peut exécuter `DELETE`.
> Pour activer l'authentification Basic Auth (Argon2id), générez les hashes avec `restic-proxy hash-password` — voir [docs/configuration.md](./docs/configuration.md#4-formats-des-secrets).

---

## Vault, TLS, Observabilité & Administration (résumé)

- **HashiCorp Vault** : secrets attendus dans `secret/data/backup-proxy/internal` (`RESTIC_HTPASSWD`, `DB_BACKUP_KEYS`) et `secret/data/backup-proxy/rclone/{remote_name}` (`type` et paramètres **natifs** rclone ; les mots de passe doivent être stockés **en clair** dans leur clé native, par ex. `pass`, et sont obscurcis automatiquement par `config/create` via `opt: { obscure: true, nonInteractive: true }`). Authentification Kubernetes ServiceAccount (renouvellement à 70 % du TTL, ré-auth sur `403`) et write-back OAuth2 via `PATCH` + `CAS`. Détails : [docs/deployment.md](./docs/deployment.md#3-intégration-hashicorp-vault).
- **TLS à chaud** : lorsque `server.tls_cert_path` et `server.tls_key_path` sont définis, `:8080` sert HTTPS (`rustls`, provider `ring`, HTTP/1.1 & HTTP/2) avec rechargement automatique via `notify` + `ResolvesServerCert` (compatible `mv` atomique et swaps `..data` de Secrets Kubernetes).
- **Administration (`127.0.0.1:9091`)** : CLI embarquée compatible `distroless` (`restic-proxy admin <status|reload|drain|mark-dead|scrub-light|scrub-deep|scrub-gc-enable|keepalive|backup-db|push-inventory>`), protégée par `Authorization: Bearer <ADMIN_TOKEN>`. Détails, métriques et runbooks : [docs/operations.md](./docs/operations.md).
- **Arrêt gracieux (`SIGTERM`)** : `/readyz` → `503` → drain HTTP & scheduler (**45 s**) → flush synchrone des tokens OAuth2 vers Vault (**10 s**) → flush des tombstones en attente (**10 s**) → `BACKUP_DB` streaming si `db_dirty` (**60 s**) → `PRAGMA wal_checkpoint(TRUNCATE)`.
- **Reprise post-désastre (DR)** : Scénarios A (perte PVC SQLite), B (`docker-compose.recovery.yml`), C (`--rebuild-catalog-from-remotes`), `restore-k8s` (`--override-storage-class`, `--storage-class-map`, mode `swap`), `restore-standalone` et `sync-restic-cache`. Détails : [docs/disaster-recovery.md](./docs/disaster-recovery.md).

---

## Tests & Validation

```bash
# Lint, tests unitaires et chaos (LocalFsBackend)
cd restic-multicloud-proxy
cargo clippy --all-targets -- -D warnings
cargo test

# Builds Docker
docker build --target tester  -t restic-proxy:tester .
docker build --target runtime -t restic-proxy:ci .
docker run --rm restic-proxy:ci --version

# Gates E2E v0 & v1 (dans le conteneur tester avec restic 0.19.1)
docker run --rm --network host -u "$(id -u):$(id -g)" \
  -e HOME=/tmp -e CARGO_HOME=/cargo -e CARGO_TARGET_DIR=/target \
  -v "$(pwd):/app:ro" \
  -v "${HOME}/.cargo:/cargo:ro" \
  -v "${HOME}/.cache/restic-target:/target" \
  restic-proxy:tester sh -c 'SKIP_CARGO_CHECKS=1 ./scripts/test_v0.sh && SKIP_CARGO_CHECKS=1 ./scripts/test_v1.sh'

# Gates Docker Compose v2 à v6 (rclone/rclone:1.76.1, restic/restic:0.19.1, hashicorp/vault:1.18)
mkdir -p "${HOME}/.cache/tmp-e2e"
for v in 2 3 4 5 6; do
  TMPDIR="${HOME}/.cache/tmp-e2e" RESTIC_PROXY_IMAGE=restic-proxy:ci "./scripts/test_v${v}.sh"
done
rm -rf "${HOME}/.cache/tmp-e2e"
```

Pour plus de détails sur chaque suite de tests et le pipeline CI/CD, voir [docs/development.md](./docs/development.md).

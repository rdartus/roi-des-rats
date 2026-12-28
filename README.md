# roi-des-rats — `restic-multicloud-proxy`

Proxy de sauvegarde distribuée en **Rust** couplant **Restic** (déduplication, chiffrement, snapshots) et **`rclone rcd`** (couche de transport multi-fournisseurs), avec codage d'effacement **Reed-Solomon** systématique, gestion de quotas par *Failure Domain*, workers de maintenance autonomes et reprise complète post-désastre (DR).

Pour la conception détaillée et les choix d'architecture, voir [Architecture et Plan de Backup Distribué Multi-Cloud.md](./Architecture%20et%20Plan%20de%20Backup%20Distribué%20Multi-Cloud.md).

## Vue d'ensemble & ports

| Composant / Port | Rôle |
| :--- | :--- |
| **`restic-proxy`** (`:8080`) | API HTTP Restic REST v2 (streaming JSON, HTTP `Range` hybride, verrous `locks/` locaux en SQLite, Basic Auth Argon2id optionnelle) |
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

## 1. Environnement de développement

### Prérequis

| Outil | Version minimale | Usage |
| :--- | :--- | :--- |
| **Rust** (`rustup` + `cargo` + `clippy`) | `1.94` (édition 2024) | Compilation, lint et tests (`cargo test`) |
| **Compilateur C** (`cc` / `gcc`) | Système | Dépendances natives (`zstd-sys`, `libsqlite3-sys`, `ring`) |
| **Docker & Docker Compose** | Compose v2 | Build `distroless`, sidecar `rclone/rclone:1.76.1` et gates E2E |
| **Python 3** (module stdlib `sqlite3`) | `3.x` | Vérifications SQLite dans les scripts `test_v*.sh` |
| **`curl`** | Système | Sondes `/readyz` dans les scripts de test |
| **`restic`** | `>= 0.19.1` *(optionnel)* | Tests CLI locaux ; sinon les scripts utilisent `restic/restic:0.19.1` en Docker |
| **`openssl`** | Système | Génération de certificats TLS de test dans `scripts/test_v6.sh` |

> **Note environnement Coder / Docker-in-Docker (DinD)**
> Si `/tmp` n'est pas partagé entre votre conteneur de dev et le daemon Docker (seul `/home/coder` est monté des deux côtés), les bind-mounts créés par `mktemp -d` dans `/tmp` apparaîtront comme des répertoires vides côté Docker (`Is a directory`).
> Exportez `TMPDIR` sous `/home/coder` avant de lancer les scripts E2E Docker Compose :
> ```bash
> mkdir -p /home/coder/.cache/tmp-e2e
> export TMPDIR=/home/coder/.cache/tmp-e2e
> ```
> Supprimez `/home/coder/.cache/tmp-e2e` une fois vos tests terminés si vous souhaitez libérer l'espace disque.

### Structure de l'environnement de dev (`restic-multicloud-proxy/dev/`)

```text
restic-multicloud-proxy/
├── dev/
│   ├── config.toml            # Configuration locale (LocalFsBackend, bind 127.0.0.1, ./dev/cache/*)
│   ├── config.docker.toml     # Configuration Docker Compose (bind 0.0.0.0, [recovery], /var/cache/proxy/*)
│   ├── rclone/rclone.conf     # Remotes mock (mock_a1, mock_a2, mock_b1..mock_b5) de type alias
│   └── targets.toml           # Inventaire déclaratif d'exemple des cibles PVCs K8s / disques standalone
├── docker-compose.yml         # Stack locale nominal (rclone-rcd + restic-proxy)
├── docker-compose.recovery.yml# Stack locale de secours (Scénario B : --standalone-recovery --emergency-restore)
├── migrations/0001_init.sql   # Schéma SQLite complet
├── deploy/                    # Manifestes Helm (bjw-s/app-template), K8s, PrometheusRule, NetworkPolicy, Vault HCL
├── scripts/test_v0.sh..v6.sh  # Test Gates automatisés par version
├── src/                       # Code source (api, db, engine, maintenance, recovery, storage)
└── tests/                     # Tests d'intégration et chaos sur LocalFsBackend
```

Le proxy supporte aussi un dossier modulaire `providers.d/*.toml` placé à côté de `config.toml` pour ajouter des providers/comptes à chaud (`admin reload`).

---

## 2. Lancer le programme

### Option A — Exécution locale rapide (`LocalFsBackend`, sans `rclone`)

```bash
cd restic-multicloud-proxy

# Générer une clé 256 bits pour DB_BACKUP_KEYS (recommandé pour activer BACKUP_DB et les tombstones)
export DB_BACKUP_KEYS="1:$(openssl rand -hex 32)"
export ADMIN_TOKEN="dev-admin-token"

cargo run --bin restic-proxy -- \
  --config ./dev/config.toml \
  --db-path ./dev/data/catalog.db \
  --mock-root ./dev/mock-clouds \
  --no-vault
```

Le serveur écoute sur :
- API Restic : `http://127.0.0.1:8080`
- Santé : `http://127.0.0.1:9090/healthz` et `/readyz`
- Admin : `http://127.0.0.1:9091`

### Option B — Stack Docker Compose avec vrai `rclone/rclone:1.76.1`

```bash
cd restic-multicloud-proxy
mkdir -p dev/mock-clouds
docker compose up --build -d

# Vérifier que le proxy est prêt
curl -fsS http://127.0.0.1:9090/readyz
```

Par défaut, [docker-compose.yml](./restic-multicloud-proxy/docker-compose.yml) démarre avec `ADMIN_TOKEN=dev-admin-token` et une clé `DB_BACKUP_KEYS` de développement (à remplacer en dehors des tests locaux).

### Utiliser le proxy avec `restic`

```bash
export RESTIC_REPOSITORY="rest:http://127.0.0.1:8080/critical/"
export RESTIC_PASSWORD="mon-mot-de-passe-restic"

restic init
restic backup --pack-size 64 --tag target:app-data /chemin/vers/donnees
restic snapshots
restic check --read-data
restic restore latest --target /tmp/restore --verify
```

> Sur le dépôt `bulk` (`append_only = false`), la purge fonctionne directement :
> `restic -r rest:http://127.0.0.1:8080/bulk/ forget --keep-last 7 --prune`
> Sur `critical` (`append_only = true`), seul un identifiant avec le rôle `admin` peut supprimer des objets (`DELETE`).

### Activer l'authentification Basic Auth (Argon2id)

Générez des hashes Argon2id via la sous-commande embarquée :

```bash
# Hash interactif ou en argument
cargo run --bin restic-proxy -- hash-password "secret-backup"
cargo run --bin restic-proxy -- hash-password "secret-admin"
```

Formats acceptés dans `RESTIC_HTPASSWD` ou `RESTIC_HTPASSWD_FILE` (une entrée par ligne, `#` pour commenter) :
- `repo:username:role:$argon2...` (`repo` peut valoir `*` pour tous les dépôts)
- `repo:role:$argon2...` (`username` = `role`)
- `role:$argon2...` (`repo` = `*`, `username` = `role`)

Rôles disponibles :
- **`backup`** : lecture/écriture/locks normaux, **bloqué (`403`)** sur `DELETE` de `data/`, `snapshots/`, `index/`, `keys/` et `config`.
- **`admin`** : tous les droits, y compris `forget --prune` et le contournement de `append_only`.

Passez ensuite `http://<user>:<pass>@127.0.0.1:8080/critical/` dans `RESTIC_REPOSITORY`.

### Flags CLI & variables d'environnement principaux

| Flag CLI | Variable d'environnement | Défaut | Description |
| :--- | :--- | :--- | :--- |
| `--config` | `PROXY_CONFIG_PATH` | `./dev/config.toml` | Fichier de configuration principal (`providers.d/` auto-chargé) |
| `--db-path` | `DB_PATH` | `./dev/data/catalog.db` | Chemin de la base SQLite WAL |
| `--mock-root` | `LOCAL_FS_ROOT` | `./dev/mock-clouds` | Racine utilisée par `LocalFsBackend` (si `RCLONE_RC_URL` vide) |
| `--rclone-rc-url` | `RCLONE_RC_URL` | — | URL de `rclone-rcd` (ex. `http://rclone-rcd:5572`) |
| `--rclone-rc-user` / `--rclone-rc-pass` | `RCLONE_RC_USER` / `RCLONE_RC_PASS` | — | Identifiants HTTP Basic de `rclone-rcd` |
| `--rclone-conf-path` | `RCLONE_CONF_PATH` | — | Chemin vers `rclone.conf` (pour `Hot-Add` via `config/create`) |
| `--htpasswd` / `--htpasswd-file` | `RESTIC_HTPASSWD` / `RESTIC_HTPASSWD_FILE` | — | Identifiants Restic Basic Auth (Argon2id) |
| `--admin-token` | `ADMIN_TOKEN` | — | Token Bearer requis pour `/admin/*` (*fail-closed* si absent) |
| `--db-backup-keys` | `DB_BACKUP_KEYS` | — | Clés `<key_id>:<64-hex>[,<key_id2>:<64-hex>...]` (`XChaCha20-Poly1305`) |
| `--standalone-recovery` | — | `false` | Force le Scénario B (DR hors cluster) |
| `--emergency-restore` | — | `false` | Ignore les plafonds d'egress hard lors des lectures |
| `--rebuild-catalog-from-remotes` | — | `false` | Force le Scénario C (reconstruction complète depuis les remotes) |
| `--inventory-output` | — | — | Chemin où écrire `targets.toml` déchiffré en Scénario B |
| `--restic-cache-dir` | — | — | Répertoire de restauration du cache client Restic en Scénario B |
| `--vault-token` | `VAULT_TOKEN` | — | Token Vault explicite (sinon authentification Kubernetes ServiceAccount JWT) |
| `--no-vault` | — | `false` | Désactive l'intégration HashiCorp Vault même si `[vault]` est défini dans `config.toml` |

---

## 3. Vault, TLS à chaud, Observabilité & Déploiement Kubernetes

### HashiCorp Vault (KV v2 par remote & Write-Back CAS)

Ajoutez la section `[vault]` dans `config.toml` (authentification Kubernetes ServiceAccount par défaut, renouvellement proactif à **70 % du TTL** et ré-auth automatique sur `403`) :

- Secrets attendus :
  - `secret/data/backup-proxy/internal` : `RESTIC_HTPASSWD` et `DB_BACKUP_KEYS`.
  - `secret/data/backup-proxy/rclone/{remote_name}` : `type` et paramètres rclone (convention `plaintext_password`, injectés via `config/create` avec `opt: { obscure: true, nonInteractive: true }`).
- Au démarrage et sur `admin reload`, si un token OAuth2 local possède un `expiry` strictement plus récent que Vault, le proxy pousse local → Vault via `PATCH` (`application/merge-patch+json`) + `CAS` (*read-merge-retry*) sans écraser le token frais (sauf `--force-vault`).
- Un watcher `notify` surveille le répertoire de `rclone.conf` (lecture seule, debounce 500 ms, poll 30 s, flush synchrone au `SIGTERM`).

### TLS `rustls` avec rechargement à chaud

Lorsque `server.tls_cert_path` et `server.tls_key_path` sont définis, `:8080` sert HTTPS (HTTP/1.1 & HTTP/2, provider `ring`). Un watcher `notify` surveille les répertoires parents (compatible `mv` atomique et swaps `..data` de Secrets Kubernetes) et recharge la clé via `ResolvesServerCert` en conservant l'ancien certificat en cas d'écriture partielle ou corrompue.

### Métriques Prometheus (`:9090/metrics`)

Expose les 10 métriques au format OpenMetrics/Prometheus : `backup_proxy_objects_total{repo,state}`, `backup_proxy_fallback_rs_objects_total{repo}`, `backup_proxy_jobs_total{job_type,status}`, `backup_proxy_heal_throttled_by_quota`, `backup_proxy_accounts_total{status}`, `backup_proxy_db_backup_last_success_timestamp_seconds`, `backup_proxy_vault_sync_errors_total`, `backup_proxy_scrub_gc_dry_run`, `backup_proxy_sidecar_unavailable`, `backup_proxy_account_quota_ratio{account,window}`.

### Artefacts de déploiement (`restic-multicloud-proxy/deploy/`)

- `deploy/helm/values.yaml` — chart `bjw-s/app-template` (`Deployment` `Recreate`, sidecar natif `rclone-rcd` `1.76.1`, `ServiceMonitor`).
- `deploy/k8s/deployment.yaml` — manifeste Kubernetes autonome (`ServiceAccount`, `PVC`, `Deployment`, `Service`).
- `deploy/k8s/prometheus-rule.yaml` — règles d'alerting `PrometheusRule` (9 alertes).
- `deploy/k8s/network-policy.yaml` — `NetworkPolicy` (ingress `:8080`/`:9090`, egress DNS/Vault/internet hors RFC1918).
- `deploy/vault/backup-proxy-policy.hcl` & `deploy/vault/setup-vault-k8s.sh` — politique Vault HCL et configuration Kubernetes Auth.

---

## 4. Administrer le proxy

L'API d'administration écoute exclusivement sur `127.0.0.1:9091` et exige `Authorization: Bearer <ADMIN_TOKEN>`. Le binaire embarque la sous-commande `admin` (compatible `distroless`, lit automatiquement `ADMIN_TOKEN` et `ADMIN_URL=http://127.0.0.1:9091`).

### Comment appeler la CLI d'administration

```bash
# En local
export ADMIN_TOKEN="dev-admin-token"
restic-proxy admin status

# Via Docker Compose
docker compose exec -T restic-proxy /usr/local/bin/restic-proxy admin status

# Dans Kubernetes (image distroless)
kubectl exec deploy/backup-proxy -c app -- /usr/local/bin/restic-proxy admin status
```

### Référence des commandes `admin` et endpoints HTTP

| Commande CLI (`restic-proxy admin ...`) | Endpoint HTTP (`127.0.0.1:9091`) | Effet |
| :--- | :--- | :--- |
| `status` | `GET /admin/status` | État `ready`, `scrub_gc_dry_run`, `db_dirty`, `db_backup_last_success_ts`, `rs_decode_count`, compteurs comptes/objets/jobs |
| `reload [--force-vault]` | `POST /admin/reload[?force_vault=true]` | Recharge `config.toml`, `providers.d/*.toml` et `RESTIC_HTPASSWD_FILE`, purge le cache Argon2, effectue les *Hot-Add* (test bloquant + pré-création 256 dossiers sur Drive), réveille les jobs `WAITING_CAPACITY` et planifie `SYNC_TIER_A_MIRROR` |
| `drain <account_id>` | `POST /admin/accounts/{id}/drain` | Passe le compte en `DRAINING` et migre ses shards (concurrence 1, inter-provider privilégié, sinon intra-provider avec jitter), puis `RETIRED` et `config/delete` post-GC |
| `mark-dead <id> [--provider]` | `POST /admin/accounts/{id}/mark-dead`<br>`POST /admin/providers/{id}/mark-dead` | Passe en `DEAD` et ses shards en `MISSING` (transaction `BEGIN IMMEDIATE`), reclasse les objets (`UNRECOVERABLE` / `DEGRADED` P0 ou P2) et planifie `HEAL_OBJECT` |
| `scrub-light` | `POST /admin/scrub/light` | Scanne les 256 préfixes `{00..ff}` + `meta/` (garde-fou dossier absent, passe en `SUSPENDED` et non `DEAD`) |
| `scrub-deep [--budget-bytes <n>]` | `POST /admin/scrub/deep[?budget_bytes=n]` | Vérifie les `SHA-256` distants (contourne le LRU, respecte le budget mensuel), détecte le bitrot et déclenche réparation + GC |
| `scrub-gc-enable` | `POST /admin/scrub-gc-enable` | Désactive le mode `scrub_gc_dry_run` (forcé à `true` après un Cold-Start DR) pour autoriser la suppression des orphelins |
| `keepalive [--force]` | `POST /admin/keepalive[?force=true]` | Touche les comptes actifs pour éviter la purge pour inactivité |
| `backup-db` | `POST /admin/backup-db` | Déclenche un `BACKUP_DB` streaming chiffré immédiat vers les `recovery.state_providers` (Tier A) |
| `push-inventory <targets_path>` | `POST /admin/inventory/push` | Valide, chiffre et réplique `targets.toml` dans `_system/inventory/targets.toml.enc` (accepte aussi un corps TOML brut ou JSON `{"targets_path":"..."}`) |

---

## 5. Reprise post-désastre (DR), Restauration & Arrêt gracieux

### Arrêt gracieux (`SIGTERM`)

Lors d'un arrêt propre (`docker compose stop`, `SIGTERM` Kubernetes) :
1. `/readyz` passe à `503`.
2. Drain des transferts HTTP et du scheduler (budget **45 s**).
3. Flush des éventuels jobs `FLUSH_TOMBSTONES` en attente (budget **10 s**).
4. Si `db_dirty == true` et `DB_BACKUP_KEYS` est défini : `BACKUP_DB` streaming chiffré (budget strict **60 s**, succès dès `>= 1` Tier A servi).
5. `PRAGMA wal_checkpoint(TRUNCATE)`.

Au démarrage sur une base existante, si des migrations `sqlx` sont pendantes et `DB_BACKUP_KEYS` est présent, un `BACKUP_DB` pré-migration est déclenché automatiquement.

### Scénarios DR (A, B, C)

- **Scénario A (perte du PVC SQLite, automatique)** : si `catalog.db` est absent, `DB_BACKUP_KEYS` est défini et qu'un snapshot `_system/catalog/catalog_{T0}.db.zst.enc` existe sur un Tier A, le proxy restaure le `T0` le plus récent, vide `restic_locks`, applique l'union des tombstones `>= T0`, réconcilie `meta/` et les 256 dossiers `shards/{00..ff}` (0 egress de données) et force `scrub_gc_dry_run = true`. Vérifiez ensuite `admin status`, puis lancez `admin scrub-gc-enable`.
- **Scénario B (perte totale du cluster / Vault)** : utilisez [docker-compose.recovery.yml](./restic-multicloud-proxy/docker-compose.recovery.yml) avec vos `config.toml`, `rclone.conf` et `DB_BACKUP_KEYS` :
  ```bash
  DB_BACKUP_KEYS="1:..." docker compose -f docker-compose.recovery.yml up -d
  ```
  Le proxy interroge les `state_providers` en parallèle (timeout 15 s *best-effort*), restaure `catalog.db`, déchiffre `targets.toml` vers `--inventory-output` et tire optionnellement le cache client Restic.
- **Scénario C (perte DB + tous les snapshots `_system/catalog/`)** : démarrez avec `--rebuild-catalog-from-remotes` (télécharge uniquement `meta/config` ~155 B, élit la géométrie `(k, m)` la plus récente ayant `>= k` shards distincts, déduplique par `ModTime` et marque les surplus `ORPHANED`).

### Orchestration de restauration & cache client Restic

```bash
# Générer les manifestes K8s (PVC + Job éphémère avec CHOWN/FOWNER/DAC_OVERRIDE, sans fsGroup)
restic-proxy restore-k8s \
  --targets ./dev/targets.toml \
  --override-storage-class ceph-rbd \
  --mode swap --timestamp 20261228 \
  --output /tmp/restore.yaml

# Alternative par table de mapping de StorageClass
restic-proxy restore-k8s \
  --targets ./dev/targets.toml \
  --storage-class-map longhorn=zfs-nvme

# Restauration standalone vers des disques (ordonnée par priority, bornée par --max-parallel)
RESTIC_PASSWORD="..." restic-proxy restore-standalone \
  --targets ./dev/targets.toml \
  --repo-base-url http://127.0.0.1:8080 \
  --path-map app-data=/mnt/restore/app-data \
  --max-parallel 1

# Pousser / tirer le cache métadonnées client Restic (optionnel)
restic-proxy sync-restic-cache \
  --config ./dev/config.docker.toml \
  --repo critical \
  --cache-dir ~/.cache/restic \
  --direction push
```

---

## 6. Tests & Validation

### Lint, tests unitaires et chaos (`LocalFsBackend`)

```bash
cd restic-multicloud-proxy
cargo clippy --all-targets -- -D warnings
cargo test
```

### Build des images Docker

```bash
cd restic-multicloud-proxy
docker build --target tester  -t restic-proxy:tester .
docker build --target runtime -t restic-proxy:ci .
docker run --rm restic-proxy:ci --version
```

### Test Gates E2E (`v0` → `v6`)

```bash
# Gates v0 et v1 (dans le conteneur tester avec vrai restic 0.19.1)
cd restic-multicloud-proxy
docker run --rm --network host -u "$(id -u):$(id -g)" \
  -e HOME=/tmp -e CARGO_HOME=/cargo -e CARGO_TARGET_DIR=/target \
  -v "$(pwd):/app:ro" \
  -v "${HOME}/.cargo:/cargo:ro" \
  -v /home/coder/.cache/restic-target:/target \
  restic-proxy:tester sh -c 'SKIP_CARGO_CHECKS=1 ./scripts/test_v0.sh && SKIP_CARGO_CHECKS=1 ./scripts/test_v1.sh'

# Gates Docker Compose v2 à v6 (avec vrais rclone/rclone:1.76.1, restic/restic:0.19.1 et hashicorp/vault:1.18)
# Exporter TMPDIR sous /home/coder dans un workspace Coder DinD :
mkdir -p /home/coder/.cache/tmp-e2e
TMPDIR=/home/coder/.cache/tmp-e2e RESTIC_PROXY_IMAGE=restic-proxy:ci ./scripts/test_v2.sh
TMPDIR=/home/coder/.cache/tmp-e2e RESTIC_PROXY_IMAGE=restic-proxy:ci ./scripts/test_v3.sh
TMPDIR=/home/coder/.cache/tmp-e2e RESTIC_PROXY_IMAGE=restic-proxy:ci ./scripts/test_v4.sh
TMPDIR=/home/coder/.cache/tmp-e2e RESTIC_PROXY_IMAGE=restic-proxy:ci ./scripts/test_v5.sh
TMPDIR=/home/coder/.cache/tmp-e2e RESTIC_PROXY_IMAGE=restic-proxy:ci ./scripts/test_v6.sh
rm -rf /home/coder/.cache/tmp-e2e
```

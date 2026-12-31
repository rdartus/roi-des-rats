# Configuration, inventaire `targets.toml` et référence CLI

Ce guide documente l'ensemble des paramètres de `config.toml` (et `providers.d/*.toml`), le format de l'inventaire déclaratif `targets.toml`, les formats des secrets (`RESTIC_HTPASSWD`, `DB_BACKUP_KEYS`), ainsi que toutes les options et sous-commandes de la CLI `restic-proxy`.

Sources de référence dans le code :
- [config.rs](../restic-multicloud-proxy/src/config.rs)
- [main.rs](../restic-multicloud-proxy/src/main.rs)
- [inventory.rs](../restic-multicloud-proxy/src/recovery/inventory.rs)
- [auth.rs](../restic-multicloud-proxy/src/api/auth.rs)
- [crypto.rs](../restic-multicloud-proxy/src/recovery/crypto.rs)

---

## 1. Chargement de `config.toml` et `providers.d/*.toml`

`restic-proxy` charge le fichier désigné par `--config` (ou `PROXY_CONFIG_PATH`, défaut `./dev/config.toml`).

Si un répertoire `providers.d/` existe dans le même dossier que `config.toml`, tous les fichiers `*.toml` qu'il contient sont lus **par ordre alphabétique**. Leurs sections `[[providers]]` et `[[accounts]]` sont ajoutées à celles du fichier principal avant validation :

```toml
# providers.d/20-backblaze.toml
[[providers]]
id = "b2"
tier = "A"
max_concurrency = 4
rate_limit_rps = 20.0
tier_a_meta_reserve = 0.20

[[accounts]]
id = "b2-main"
provider_id = "b2"
rclone_remote = "b2_main"
rclone_base_path = "restic-proxy"
quota_total_bytes = 10737418240
quota_reset_day = 1
```

Ce mécanisme permet d'ajouter un nouveau provider ou compte à chaud sans réécrire le fichier principal, puis d'appliquer la modification via `restic-proxy admin reload`.

---

## 2. Sections de `config.toml`

### `[server]` *(requis)*

| Clé | Type | Défaut | Validation / Notes |
| :--- | :--- | :--- | :--- |
| `bind_addr` | `string` | *(requis)* | Adresse d'écoute de l'API Restic REST v2 (ex. `"0.0.0.0:8080"`). |
| `metrics_addr` | `string` | *(requis)* | Adresse d'écoute de `/healthz`, `/readyz` et `/metrics` (ex. `"0.0.0.0:9090"`). |
| `admin_addr` | `string` | `"127.0.0.1:9091"` | Adresse de l'API `/admin/*`. Doit rester liée à loopback. |
| `tls_cert_path` | `string?` | `None` | Chemin vers `tls.crt`. Doit être défini **avec** `tls_key_path` (ou les deux omis). |
| `tls_key_path` | `string?` | `None` | Chemin vers `tls.key`. Rechargé à chaud via `notify` + `ResolvesServerCert`. |
| `max_upload_size_mib` | `u64` | `160` | Limite de corps HTTP (`DefaultBodyLimit`). Recommander `--pack-size <= 64` côté Restic. |
| `max_concurrent_rs_ops` | `usize` | `2` | `Semaphore` unique partagé entre `writer`, `reader` (décodage RS) et `healer`. |
| `range_direct_threshold_kib` | `u64` | `1024` | Seuil (en KiB) sous lequel un `Range` hors LRU tente une lecture directe via `rclone --rc-serve`. |
| `rclone_op_timeout_secs` | `u64` | `300` | Timeout par opération `rclone-rcd` (déclenche `job/stop` en cas de dépassement). |
| `emergency_restore_mode` | `bool` | `false` | Ignore les plafonds d'egress hard lors des lectures (activable aussi via `--emergency-restore`). |

### `[vault]` *(optionnel)*

Ignoré si `--no-vault` est passé au démarrage.

| Clé | Type | Défaut | Validation / Notes |
| :--- | :--- | :--- | :--- |
| `addr` | `string` | *(requis)* | Non vide (ex. `"https://vault.internal:8200"`). |
| `auth_mount` | `string` | `"kubernetes"` | Point de montage de la méthode d'auth Kubernetes dans Vault. |
| `auth_role` | `string` | `"backup-proxy"` | Rôle Vault associé au `ServiceAccount`. |
| `kv_mount` | `string` | `"secret"` | Non vide. Point de montage KV v2. |
| `rclone_secret_prefix` | `string` | `"backup-proxy/rclone"` | Préfixe des secrets par remote (`<kv_mount>/data/<prefix>/<remote_name>`). |
| `internal_secret_path` | `string` | `"backup-proxy/internal"` | Secret contenant `RESTIC_HTPASSWD` et `DB_BACKUP_KEYS`. |
| `token_sync_debounce_ms` | `u64` | `500` | Délai de regroupement (`debounce`) du watcher `notify` sur `rclone.conf`. |
| `token_sync_poll_secs` | `u64` | `30` | Doit être `>= 1`. Intervalle de polling de secours pour la synchro OAuth2. |
| `sa_token_path` | `path` | `"/var/run/secrets/kubernetes.io/serviceaccount/token"` | Fichier JWT du `ServiceAccount` Kubernetes. |
| `ca_cert_path` | `path?` | `None` | Certificat CA PEM optionnel pour valider TLS vers Vault. |

### `[cache]` *(requis)*

| Clé | Type | Défaut | Notes |
| :--- | :--- | :--- | :--- |
| `lru_dir` | `path` | *(requis)* | Répertoire du cache LRU sur disque (séparé de `staging_dir`). |
| `lru_max_size_gib` | `f64` | `3.0` | Taille maximale du cache LRU en GiB. |
| `staging_dir` | `path` | *(requis)* | Répertoire temporaire d'upload, de `VACUUM INTO` et d'archives DR. |

### `[quotas]` *(optionnel)*

| Clé | Type | Défaut | Validation / Notes |
| :--- | :--- | :--- | :--- |
| `soft_limit_ratio` | `f64` | `0.85` | Doit vérifier `0 < soft_limit_ratio <= hard_limit_ratio <= 1.0`. Dépriorise le compte. |
| `hard_limit_ratio` | `f64` | `0.95` | Exclut le compte jusqu'au renouvellement (sauf `emergency_restore_mode`). |
| `background_job_budget_cap` | `f64` | `0.80` | Doit vérifier `0 < cap <= 1.0`. Plafond pour les tâches de fond. |
| `heal_p2_budget_cap` | `f64` | `0.85` | Doit vérifier `0 < cap <= 1.0`. Plafond pour `HEAL_OBJECT` Priorité 2 (réserve `85% -> 95%` aux backups et P0). |

### `[maintenance]` *(optionnel)*

| Clé | Type | Défaut | Validation / Notes |
| :--- | :--- | :--- | :--- |
| `scrub_interval_hours` | `u64` | `24` | Périodicité du Light Scrub planifié. |
| `deep_scrub_monthly_budget_gib` | `f64` | `20.0` | Doit être `>= 0.0`. Budget mensuel de lecture du Deep Scrub. |
| `keepalive_interval_days` | `u64` | `20` | Délai minimal entre deux touches keep-alive par compte. |
| `db_backup_interval_hours` | `u64` | `6` | Périodicité de `BACKUP_DB` si `db_dirty` ou jamais sauvegardé. |
| `db_backup_retention_count` | `usize` | `4` | Nombre de snapshots `catalog_{T0}.db.zst.enc` conservés par Tier A. |
| `heal_max_parallel_jobs` | `usize` | `2` | Doit être `>= 1`. Parallélisme max des jobs `HEAL_OBJECT`. |
| `scheduler_poll_interval_ms` | `u64` | `1000` | Cadence de scrutation de la file `background_jobs`. |
| `drain_intra_provider_jitter_min_secs` | `u64` | `30` | Doit être `<= drain_intra_provider_jitter_max_secs`. |
| `drain_intra_provider_jitter_max_secs` | `u64` | `120` | Borne haute du jitter séquentiel en drain intra-provider. |
| `suspend_error_threshold` | `i64` | `5` | Doit être `>= 1`. Nombre d'erreurs fatales consécutives avant passage `SUSPENDED`. |
| `scrub_gc_dry_run` | `bool` | `false` | Active le mode dry-run de suppression des orphelins (forcé à `true` après DR). |

### `[recovery]` *(optionnel)*

| Clé | Type | Défaut | Validation / Notes |
| :--- | :--- | :--- | :--- |
| `state_providers` | `string[]` | `[]` | IDs ordonnés de providers **Tier A** hébergeant `catalog.db`, tombstones, inventaire et cache client optionnel. Si vide, `effective_state_providers()` retombe sur tous les providers Tier A déclarés. |
| `sync_restic_client_cache` | `bool` | `false` | Indique si le cache métadonnées client Restic est destiné à être archivé sur Tier A. |
| `restic_cache_max_mib` | `u64` | `512` | Plafond de taille de l'archive tar avant compression/chiffrement. |
| `max_parallel_restores` | `usize` | `1` | Doit être `>= 1`. Parallélisme par défaut de `restore-standalone`. |

### `[repositories.<id>]` *(au moins un requis)*

| Clé | Type | Défaut | Validation / Notes |
| :--- | :--- | :--- | :--- |
| `policy_mode` | `string` | *(requis)* | `TIER_A_MIRROR`, `HYBRID_RS` ou `TIER_B_RS`. |
| `append_only` | `bool` | `false` | Bloque `DELETE` pour le rôle `backup` (seul `admin` peut supprimer). |
| `primary_rs` | `table` | *(requis)* | `{ k, m, min_tier_a_shards, prefer_parity_on_tier_a }` avec `k >= 1`, `m >= 0`, `prefer_parity_on_tier_a = true` par défaut. |
| `fallback_rs` | `table?` | `None` | Géométrie de repli (ex. 100 % Tier B) lorsque la capacité Tier A est insuffisante. |

### `[[providers]]`

| Clé | Type | Défaut | Validation / Notes |
| :--- | :--- | :--- | :--- |
| `id` | `string` | *(requis)* | Identifiant unique du Failure Domain (Virtual Provider). |
| `tier` | `string` | *(requis)* | `"A"` (ancre stable) ou `"B"` (pool élastique). |
| `max_concurrency` | `i64` | `2` | Limite du `Semaphore` par provider. |
| `rate_limit_rps` | `f64` | `5.0` | Limite du rate limiter `governor` (requêtes/s). |
| `tier_a_meta_reserve` | `f64` | `0.15` | Fraction du quota Tier A réservée à `meta/` et `_system/`. |

### `[[accounts]]`

| Clé | Type | Défaut | Validation / Notes |
| :--- | :--- | :--- | :--- |
| `id` | `string` | *(requis)* | Identifiant unique du compte physique. |
| `provider_id` | `string` | *(requis)* | Doit référencer un `[[providers]].id` existant. |
| `rclone_remote` | `string` | *(requis)* | Nom unique du remote dans `rclone.conf` / Vault. |
| `rclone_base_path` | `string` | `""` | Préfixe de dossier distant (ex. `"restic-proxy"`). |
| `quota_total_bytes` | `i64` | *(requis)* | Quota total alloué au proxy en octets. |
| `max_file_size_bytes` | `i64?` | `None` | Taille maximale d'un shard accepté par le compte. |
| `monthly_egress_bytes` | `i64?` | `None` | Budget mensuel de téléchargement (`MONTHLY`). |
| `monthly_ingress_bytes` | `i64?` | `None` | Budget mensuel d'upload (`MONTHLY`). |
| `rolling_24h_egress_bytes` | `i64?` | `None` | Budget glissant 24 h (`HOURLY`), utile pour MEGA. |
| `monthly_class_a_ops` | `i64?` | `None` | Budget mensuel d'opérations de classe A (écritures/listes). |
| `monthly_class_b_ops` | `i64?` | `None` | Budget mensuel d'opérations de classe B (lectures). |
| `quota_reset_day` | `i64` | `1` | Jour de remise à zéro mensuel, borné dans `1..=28`. |

Exemples prêts à l'emploi : [dev/config.toml](../restic-multicloud-proxy/dev/config.toml) et [dev/config.docker.toml](../restic-multicloud-proxy/dev/config.docker.toml).

---

## 3. Inventaire déclaratif `targets.toml`

Validé par `TargetsInventory::validate()` avant tout push (`admin push-inventory`) ou restauration (`restore-k8s`, `restore-standalone`). Exemple : [dev/targets.toml](../restic-multicloud-proxy/dev/targets.toml).

```toml
[[targets]]
id = "nextcloud-data"             # Identifiant unique non vide
repo = "critical"                 # Dépôt Restic associé
priority = 1                      # >= 1 (défaut : 10), ordre de restauration (1 = prioritaire)
tags = ["target:nextcloud-data", "env:k8s"]
backup_mode = "csi-snapshot"      # "direct" (défaut) | "csi-snapshot" | "pre-hook-dump"

[targets.k8s]
namespace = "cloud"
pvc_name = "nextcloud-data"
storage_class = "longhorn"
access_mode = "ReadWriteOnce"     # défaut : "ReadWriteOnce"
size = "200Gi"
workload_kind = "Deployment"      # optionnel
workload_name = "nextcloud"       # optionnel
mount_uid = 33                    # optionnel (ajoute chown -R si défini)
mount_gid = 33                    # optionnel

[targets.standalone]
default_path = "/mnt/restore/nextcloud-data"
```

---

## 4. Formats des secrets

### `RESTIC_HTPASSWD` / `RESTIC_HTPASSWD_FILE`

Une entrée par ligne ; les lignes vides et celles commençant par `#` sont ignorées. Chaque hash doit être au format PHC Argon2id (`$argon2...`) généré par `restic-proxy hash-password`.

Formats acceptés (évalués dans cet ordre) :
- `repo:username:role:$argon2...` (`repo` peut valoir `*` pour tous les dépôts)
- `repo:role:$argon2...` (`username` prend la valeur de `role`)
- `role:$argon2...` (`repo = "*"`, `username = role`)

Rôles reconnus :
- **`backup`** : accès lecture/écriture/locks normal ; `DELETE` interdit (`403`) sur `data/`, `snapshots/`, `index/`, `keys/` et `config`.
- **`admin`** : tous les droits, y compris `forget --prune` et le contournement de `append_only`.

### `DB_BACKUP_KEYS`

Format : `<key_id>:<64-hex>[,<key_id2>:<64-hex>...]`
- `key_id` est un entier `u32` unique.
- Chaque clé fait exactement **32 octets** (64 caractères hexadécimaux).
- Le chiffrement utilise toujours la clé de **`key_id` le plus élevé** ; les anciennes clés restent disponibles pour déchiffrer les snapshots antérieurs (rotation sans coupure).
- En-tête binaire `RMPX` v1 (`29` octets) : magic `RMPX` (4 o) + version `1` (1 o) + flags (`0x01` si `zstd`) (1 o) + `key_id` big-endian (4 o) + nonce XChaCha20-Poly1305 STREAM (19 o).

---

## 5. Référence CLI complète (`restic-proxy`)

### Options globales (lancement du serveur)

| Flag | Variable d'env. | Défaut | Description |
| :--- | :--- | :--- | :--- |
| `--config` | `PROXY_CONFIG_PATH` | `./dev/config.toml` | Fichier de configuration principal (`providers.d/` auto-chargé). |
| `--db-path` | `DB_PATH` | `./dev/data/catalog.db` | Chemin de la base SQLite WAL. |
| `--mock-root` | `LOCAL_FS_ROOT` | `./dev/mock-clouds` | Racine du `LocalFsBackend` (utilisé si `RCLONE_RC_URL` est absent/vide). |
| `--rclone-rc-url` | `RCLONE_RC_URL` | — | URL HTTP de `rclone-rcd` (ex. `http://127.0.0.1:5572`). |
| `--rclone-rc-user` | `RCLONE_RC_USER` | — | Utilisateur Basic Auth de `rclone-rcd`. |
| `--rclone-rc-pass` | `RCLONE_RC_PASS` | — | Mot de passe Basic Auth de `rclone-rcd`. |
| `--rclone-conf-path` | `RCLONE_CONF_PATH` | — | Chemin vers `rclone.conf` (watcher OAuth2 vers Vault). |
| `--htpasswd` | `RESTIC_HTPASSWD` | — | Contenu inline des entrées Argon2id. |
| `--htpasswd-file` | `RESTIC_HTPASSWD_FILE` | — | Fichier contenant les entrées Argon2id (rechargé sur `admin reload`). |
| `--admin-token` | `ADMIN_TOKEN` | — | Token Bearer requis sur `admin_addr` (*fail-closed* `401` si absent). |
| `--db-backup-keys` | `DB_BACKUP_KEYS` | — | Anneau de clés de chiffrement `catalog.db`, inventaire et cache client. |
| `--standalone-recovery` | — | `false` | Force le Scénario B (DR hors cluster). |
| `--emergency-restore` | — | `false` | Force `emergency_restore_mode = true` (ignore les plafonds hard en lecture). |
| `--rebuild-catalog-from-remotes` | — | `false` | Force le Scénario C (reconstruction intégrale depuis les remotes). |
| `--inventory-output` | — | — | Chemin où écrire `targets.toml` déchiffré en Scénario B. |
| `--restic-cache-dir` | — | — | Répertoire où extraire le cache client Restic en Scénario B. |
| `--vault-token` | `VAULT_TOKEN` | — | Token Vault explicite (sinon authentification Kubernetes ServiceAccount JWT). |
| `--no-vault` | — | `false` | Désactive Vault même si `[vault]` est présent dans `config.toml`. |

### Sous-commandes

#### `hash-password [password]`
Génère un hash Argon2id PHC prêt pour `RESTIC_HTPASSWD`. Si l'argument est omis, le mot de passe est lu sur `stdin`.

#### `admin [--admin-url <url>] [--admin-token <token>] <action>`
Appelle l'API locale d'administration (`ADMIN_URL` défaut `http://127.0.0.1:9091`, lit `ADMIN_TOKEN`).

Actions :
- `status`
- `reload [--force-vault]`
- `drain <account_id>`
- `mark-dead <id> [--provider]`
- `scrub-gc-enable`
- `scrub-light`
- `scrub-deep [--budget-bytes <n>]`
- `keepalive [--force]`
- `backup-db`
- `push-inventory <targets_path>`

#### `restore-k8s`
Génère des manifestes YAML Kubernetes (`PersistentVolumeClaim` + `Job` éphémère) triés par priorité.

| Flag | Défaut | Description |
| :--- | :--- | :--- |
| `--targets <path>` | *(requis)* | Fichier `targets.toml`. |
| `--target <id>` | — | Limite la génération à une seule cible. |
| `--mode <dr\|swap>` | `dr` | `dr` conserve `pvc_name` ; `swap` crée `<pvc_name>-restored-<timestamp>`. |
| `--timestamp <ts>` | Unix now | Suffixe utilisé en mode `swap`. |
| `--override-storage-class <sc>` | — | Remplace la `StorageClass` de toutes les cibles. |
| `--storage-class-map <old=new>` | — | Répétable. Table de substitution par `StorageClass`. |
| `--restic-repo-base <url>` | `http://backup-proxy.backups.svc:8080` | Base URL HTTP(S) du proxy vue par les Pods de restore. |
| `--restic-image <img:tag>` | `restic/restic:0.19.1` | Image utilisée dans les Jobs de restauration. |
| `--restic-secret-name <name>` | `restic-restore-env` | Secret `envFrom` fournissant `RESTIC_PASSWORD` (et credentials HTTP si auth active). |
| `--output <path>` | `stdout` | Fichier de sortie YAML. |

#### `restore-standalone`
Orchestre la restauration vers des disques locaux ou montés (hors Kubernetes).

| Flag | Défaut | Description |
| :--- | :--- | :--- |
| `--targets <path>` | *(requis)* | Fichier `targets.toml`. |
| `--config <path>` | `PROXY_CONFIG_PATH` | Permet de lire `recovery.max_parallel_restores` par défaut. |
| `--repo-base-url <url>` | `http://127.0.0.1:8080` | URL du proxy (nominal ou pile de recovery). |
| `--path-map <id=path>` | — | Répétable. Surcharge `targets.standalone.default_path` pour une cible. |
| `--target <id>` | — | Restaure uniquement cette cible. |
| `--max-parallel <n>` | `1` (ou config) | Nombre maximal de `restic restore` simultanés. |
| `--restic-bin <bin>` | `restic` | Binaire `restic` invoqué. |
| `--restic-cache-dir <dir>` | — | Passe `--cache-dir <dir>` à `restic`. |
| `--dry-run` | `false` | Affiche le plan JSON sans créer de dossiers ni exécuter `restic`. |

#### `sync-restic-cache`
Archive/pousse ou tire/extrait le cache métadonnées client Restic (`_system/restic-cache/<repo>.tar.zst.enc`).

| Flag | Défaut | Description |
| :--- | :--- | :--- |
| `--config <path>` | `PROXY_CONFIG_PATH` (`./dev/config.toml`) | Configuration pour résoudre les `state_providers`. |
| `--repo <id>` | *(requis)* | Identifiant du dépôt Restic. |
| `--cache-dir <dir>` | *(requis)* | Dossier de cache client Restic local. |
| `--direction <push\|pull>` | *(requis)* | Sens de synchronisation. |
| `--db-backup-keys <spec>` | `DB_BACKUP_KEYS` | Clés de chiffrement / déchiffrement. |
| `--rclone-rc-url` / `--rclone-rc-user` / `--rclone-rc-pass` | variables `RCLONE_RC_*` | Connexion au sidecar `rclone-rcd` (sinon `LocalFsBackend`). |
| `--local-fs-root <dir>` | `LOCAL_FS_ROOT` (`./dev/mock-clouds`) | Racine locale si `RCLONE_RC_URL` est absent. |

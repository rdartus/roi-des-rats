# Architecture & Spécifications : Backup Distribué Multi-Cloud

Ce document formalise l'architecture et les spécifications techniques d'une application de sauvegarde distribuée en **Rust**, couplant **Restic** (déduplication, chiffrement, snapshots) et **`rclone rcd`** (couche de transport multi-fournisseurs), conçue pour être déployée sous forme d'image **Docker** dans **Kubernetes** avec tolérance aux pannes par codage d'effacement (*Erasure Coding*), gestion dynamique du parc de fournisseurs et reprise complète post-désastre.

## 1. Synthèse des fournisseurs et modèle de risque

L'objectif est d'agréger un grand nombre de fournisseurs compatibles `rclone`, répartis en deux classes :

1. **Tier A (Ancres stables) :** 1 compte légitime et vérifié (email + mobile et/ou CB) par fournisseur — ex. Google Drive, OneDrive, Cloudflare R2, Backblaze B2, Storj, Hetzner Storage Box, pCloud principal.
2. **Tier B (Pools élastiques) :** plusieurs comptes « email-only » (sans mobile obligatoire) regroupés par hébergeur — ex. pools MEGA, Koofr, Box, Filen, Dropbox, Nextcloud communautaires.

### Principes de résilience face au multi-comptes

* **Failure Domain strict :** plusieurs comptes chez un même fournisseur ne sont **jamais** considérés comme indépendants (risque de bannissement corrélé par IP/empreinte). Ils forment un unique *Virtual Provider* (Domaine de Défaillance).
* **Goulot d'étranglement IP :** les limites de bande passante par IP (ex. MEGA en fenêtre glissante 6 h / 24 h) sont gérées par une concurrence bornée par *Virtual Provider* et des fenêtres d'usage glissantes (`HOURLY`). `rclone` ne supportant pas de proxy par remote dans `rclone.conf` (`HTTP_PROXY`/`HTTPS_PROXY` étant globaux au processus), le modèle nominal assume une IP NAT partagée avec concurrence stricte ; une isolation d'IP par compte Tier B nécessiterait des sidecars `rclone-rcd` distincts adossés à leurs propres tunnels VPN/proxy.
* **Purge pour inactivité :** une tâche *keep-alive* échelonnée maintient une activité légère sur les comptes gratuits.
* **Protection contre l'effet « RAID 0 » :** les métadonnées Restic (`config`, `keys/`, `snapshots/`, `index/`) sont répliquées en miroir intégral sur le Tier A, et les packs `data/` sont protégés par Reed-Solomon systématique.
* **Dimensionnement Tier A :** avec `tier_a_meta_reserve = 0.20` (incluant `meta/` et `_system/catalog/` avec `db_backup_retention_count = 4`), un compte Cloudflare R2 gratuit de `9.5 GiB` offre `7.6 GiB` de parité, soit environ **`~30 GiB`** de données utiles en $(k=4, m=2)$ avant bascule automatique sur `fallback_rs` (100 % Tier B).

## 2. Architecture globale et topologie Kubernetes

### 2.1 Pourquoi un `Deployment` (`Recreate`) plutôt qu'un `StatefulSet`

Avec `replicas: 1` et un volume `ReadWriteOnce` (RWO) pour SQLite :

* Un `Deployment` en `RollingUpdate` provoque un blocage *Multi-Attach* (le nouveau Pod tente de monter le PVC avant l'arrêt de l'ancien).
* Un `StatefulSet` à 1 réplica gère correctement le RWO mais rend les upgrades et rollbacks plus rigides.
* **Choix retenu : `Deployment` avec `replicas: 1` et `strategy.type: Recreate`.** Kubernetes termine proprement le Pod existant (`SIGTERM` → flush OAuth2 Vault + flush tombstones + `BACKUP_DB` si dirty avec budget strict 60 s + `PRAGMA wal_checkpoint(TRUNCATE)` via `terminationGracePeriodSeconds: 180`) avant de créer le nouveau Pod.
* **Sécurisation des rollbacks SQLite :** avant d'appliquer toute migration `sqlx::migrate!` pendante au démarrage, `restic-proxy` déclenche un `BACKUP_DB` pré-migration afin de pouvoir revenir en arrière proprement si un rollback d'image est nécessaire.

### 2.2 Composition du Pod (Sidecar natif Kubernetes, zéro `initContainer` bootstrap)

```text
+-----------------------------------------------------------------------------+
| Pod Kubernetes (Deployment, replicas: 1, strategy: Recreate)                |
|                                                                             |
| +-----------------------------------+ +-----------------------------------+ |
| | restic-proxy (Container Rust)     | | rclone-rcd (Sidecar natif)        | |
| | - API Axum TLS hot-reload (:8080) | | - rclone/rclone >= 1.76.1         | |
| | - Metrics & Health (:9090)        |-->| - 127.0.0.1:5572 (--rc-serve)   | |
| | - Admin API Bearer (127.0.0.1:9091)| | - --retries=1 --low-level-retries=3| |
| | - CLI admin embarqué (distroless) | | - --rc-job-expire-duration=10m    | |
| | - Reed-Solomon + Routeur + LRU    | | - --buffer-size=8M --transfers=8  | |
| | - SQLite WAL (2 pools) + Vault    | +-----------------+-----------------+ |
| +-----------------+-----------------+                   |                   |
|                   |                                     |                   |
| [PVC RWO: /var/lib/proxy/db]         [emptyDir Memory: /run/rclone (conf)]  |
| [ConfigMap: /etc/proxy/config]       [emptyDir Disk: /var/cache/proxy/lru]  |
| [Secret TLS: /etc/proxy/tls]         [emptyDir Disk: /var/cache/proxy/      |
| [Secret Admin: ADMIN_TOKEN (app)]     staging (RW app, RO rclone-rcd)]      |
| [emptyDir tmp-app & tmp-rclone isolés]                                      |
+-----------------------------------------------------------------------------+
                    |                                     |
                    v                                     v
           [ HashiCorp Vault ]                  [ Clouds Tier A & B ]
       (KV v2 par remote + CAS,                (API / S3 / WebDAV / SFTP)
        renouvellement TTL auto)
```

### 2.3 Intégration Vault (Injection `config/create`, Renouvellement TTL & Write-Back CAS)

**Vault (KV v2)** sert de source de vérité unique pour tous les identifiants cloud (découpés en **1 secret par remote** `secret/data/backup-proxy/rclone/{remote_name}`), les clés de chiffrement BDD (`DB_BACKUP_KEYS` avec identifiant `key_id` pour supporter la rotation) et les hashes Basic Auth Restic (`RESTIC_HTPASSWD`) :

1. **Authentification K8s & Renouvellement automatique :** le Pod s'authentifie auprès de Vault via son `ServiceAccount` (Vault Kubernetes Auth, `ttl=1h`). Une tâche de fond dans `restic-proxy` renouvelle proactivement le token à **70 % du TTL** (`POST /v1/auth/token/renew-self`) et se ré-authentifie automatiquement via le `ServiceAccount` en cas d'expiration ou de réponse `403`.
2. **Démarrage sûr (zéro écrasement de token OAuth2 frais & zéro double-obscurcissement) :**
   * `rclone-rcd` démarre sur `/run/rclone/rclone.conf` (volume `emptyDir` `tmpfs`). Au démarrage (avant `/readyz` = `200`), `restic-proxy` attend `rclone-rcd` (`core/pid`) puis interroge d'abord `config/dump`.
   * Pour un remote déjà présent dans `rclone.conf` (ex. redémarrage de `app` seul après OOM), `restic-proxy` compare le champ `expiry` du JSON `token` local avec celui de Vault : il ne pousse `rclone` → Vault (CAS read-merge-retry) que si le token local est **strictement plus récent** (préservant ainsi toute réparation manuelle dans Vault). Un flag `/admin/reload?force_vault=true` permet de forcer l'écrasement depuis Vault.
   * L'injection vers `rclone-rcd` utilise exclusivement le contrat JSON `{ name, type, parameters, opt: { obscure: true, nonInteractive: true } }` sur `config/create` / `config/update`. Les mots de passe stockés dans Vault doivent respecter la convention en clair (`plaintext_password`), validée par un test de connexion bloquant avant activation.
3. **Zéro écrasement & Synchronisation retour (Write-Back CAS avec read-merge-retry) :**
   * `restic-proxy` **n'écrit jamais** directement dans `/run/rclone/rclone.conf`.
   * Une tâche surveille le **répertoire** `/run/rclone/` via `inotify` (debounce **500 ms**, fallback poll 30 s + **flush synchrone au `SIGTERM`**) : dès qu'un bloc `token` change, Rust pousse la nouvelle valeur vers `secret/data/backup-proxy/rclone/{remote_name}` via **`PATCH` + `CAS`**. En cas de conflit CAS (`400`), une boucle **read-merge-retry** relit la dernière version KV, fusionne uniquement le champ `token` et retente le CAS.
4. **Durcissement sécurité :** `rclone >= 1.76.1` obligatoire, `runAsNonRoot: true`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `HOME=/tmp` + `XDG_*=/tmp/...` sur `rclone-rcd`, deux `emptyDir` `/tmp` **séparés** (`tmp-app` et `tmp-rclone`), et montage **lecture seule (`RO`)** de `/var/cache/proxy/staging` sur `rclone-rcd` (aucun accès au cache LRU).

## 3. Stratégie de placement des données

### 3.1 Placement Données vs Parité (Reed-Solomon systématique)

En Reed-Solomon systématique $(k, m)$, les $k$ premiers shards contiennent les octets bruts du pack et les $m$ derniers la parité. Une requête HTTP `Range` de Restic ne lit que le ou les shards de données concernés, sans télécharger la parité.

* **En cas d'excédent de Tier B par rapport au Tier A :** placer les **Données sur Tier B** et la **Parité sur Tier A**. Chaque Tier A ne consomme que $1/k$ du volume utile tout en garantissant la survie des données si plusieurs pools Tier B disparaissent.
* **Sanctuarisation des métadonnées Restic :** `config`, `keys/`, `snapshots/`, `index/`, les tombstones `_system/tombstones/` et les backups chiffrés de `catalog.db` sont **répliqués en miroir intégral ($N\times$) sur tous les Tier A** (réserve dédiée de 10–20 % sur chaque Tier A).
* **Locks Restic locaux :** les fichiers `locks/` sont stockés **exclusivement en SQLite** (`restic_locks`), avec **0 appel cloud**, supprimant toute latence et tout risque de locks fantômes lors d'un Cold-Start.
* **Géométrie $(k, m)$ dynamique :**
  * *Nominal :* ex. $(k = 4\text{ Tier B}, m = 2\text{ Tier A})$.
  * *Fallback (si quota data Tier A saturé) :* bascule automatique en 100 % Tier B à parité renforcée, ex. $(k = 3, m = 3)$ ou $(k = 4, m = 3)$ sur 6 à 7 providers Tier B distincts, avec **métrique & alerte Prometheus dédiée** (`BackupProxyFallbackRsActive`).
* **Classes de données :** plusieurs endpoints Restic exposés (`/critical/`, `/bulk/`) avec des politiques dédiées.

### 3.2 Gestion des quotas et Rate Limits (mensuels & glissants)

1. **Temps réel (en mémoire, par provider) :**
   * `Semaphore` de concurrence max (`max_concurrency`) + rate limiter `governor` (`rate_limit_rps`).
   * Circuit-breaker sur erreurs HTTP `429` / `509` → mise en `COOLDOWN` temporaire du compte.
   * **Isolation des erreurs sidecar & suivi `core/pid` :** toute erreur de connexion loopback vers `127.0.0.1:5572` (`ConnectionRefused`, `BrokenPipe`, timeout local) ou changement de `core/pid` de `rclone-rcd` est classée `SidecarUnavailable` : elle **n'incrémente jamais** `consecutive_errors` des comptes cloud, invalide immédiatement tous les `jobid` asynchrones en vol, met en pause les workers et bascule `/readyz` à `503` jusqu'à ré-injection des remotes et retour du sidecar.
   * `rclone-rcd` est lancé avec `--retries=1 --low-level-retries=3` : zéro retry haut niveau caché, tout en tolérant une perte de paquet TCP ou un refresh OAuth2 `401` sur un chunk sans ré-uploader un shard entier de 40 MiB.
2. **Espace libre effectif (comptes dédiés & partagés) :**
   * SQLite dissocie `managed_used_bytes` (somme des shards gérés par le proxy) et `remote_free_bytes` (issu de `operations/about`, `NULL` sur S3/R2/B2/Storj).
   * $\text{free\_bytes}(a) = \min(\text{quota\_total} - \text{managed\_used} - \text{quota\_reserved},\; \text{remote\_free\_bytes})$ (si non `NULL`). Un compte Drive/OneDrive partagé avec des fichiers personnels ne passe donc jamais en espace négatif.
3. **Budgets mensuels, journaliers et glissants 24 h (persistés en SQLite, par compte) :**
   * Fenêtres `MONTHLY` alignée sur `quota_reset_day` (`'YYYY-MM-DD'`), `DAILY` (`'YYYY-MM-DD'`) et `HOURLY` (`'YYYY-MM-DDTHH'`) pour les limites glissantes 24 h (ex. MEGA).
   * **Seuil Soft (85 %) :** compte dépriorisé ; tâches de fond et `HEAL_OBJECT` Priorité 2 reportés (réserve la bande `85 % → 95 %` aux backups Restic et `HEAL_OBJECT` Priorité 0).
   * **Seuil Hard (95–98 %) :** compte exclu jusqu'au renouvellement de la fenêtre, **sauf en mode `emergency_restore`**.
4. **Suppression définitive (zéro corbeille) :** `--drive-use-trash=false`, `hard_delete = true` sur MEGA, purge directe OneDrive/pCloud afin que `operations/deletefile` libère immédiatement le quota cloud.

### 3.3 Passage à l'échelle (nombreux providers)

* **Scoring multi-critères du routeur :** espace libre (%), marge restante sur les quotas (mensuels & glissants 24 h) et santé récente.
* **Arborescence plate à 1 niveau (`{repo_id}/shards/{h0h1}/`) :** 256 dossiers fixes par dépôt. Même avec 250 000 packs (~4 To), chaque dossier ne contient que ~1 000 fichiers et un Light Scrub complet ne coûte que **256 appels `operations/list`** par compte.
* **Configuration modulaire :** support d'un dossier `providers.d/*.toml` en plus du `config.toml` principal.

## 4. Gestion dynamique des providers et comptes à la volée (Post-Backup)

Le proxy supporte **l'ajout, le drain et l'éviction d'urgence à chaud** sans interrompre les sauvegardes Restic :

* **Réconciliation déclarative :** mise à jour de Vault + `ConfigMap`, puis appel de `admin reload` (recharge aussi `RESTIC_HTPASSWD`, `DB_BACKUP_KEYS` et **purge le cache Argon2 `moka`** ; option `--force-vault` pour forcer l'écrasement d'un token OAuth2 local).
* **API d'administration locale protégée (`127.0.0.1:9091/admin/...`) :** liée à loopback **et** protégée par `Authorization: Bearer <ADMIN_TOKEN>` (Secret monté uniquement dans le conteneur `app`, jamais dans `rclone-rcd`). Pilotable via `kubectl port-forward` ou via la **sous-commande CLI embarquée** (compatible `distroless`, lit automatiquement `ADMIN_TOKEN`) : `kubectl exec deploy/backup-proxy -c app -- /usr/local/bin/restic-proxy admin <reload|drain|mark-dead|scrub-gc-enable|status>`.

### 4.1 Ajout d'un provider ou d'un compte à la volée (`Hot-Add`)

1. Ajout du secret dans **Vault** (`secret/data/backup-proxy/rclone/{remote_name}`) et déclaration dans `config.toml` (ou `providers.d/`), puis `admin reload`.
2. `restic-proxy` injecte le remote dans `rclone-rcd` via `config/create` (`opt: { obscure: true, nonInteractive: true }`).
3. Un test de connectivité bloquant valide le compte ; sur Google Drive, le proxy pré-crée séquentiellement les 256 dossiers `{h0h1}` pour éviter les dossiers homonymes dupliqués en concurrence. Le compte passe en `ACTIVE` en SQLite.
4. **Effets automatiques :** réveil immédiat des jobs `HEAL_OBJECT` en `WAITING_CAPACITY` → `PENDING` ; si Tier A, déclenchement de `SYNC_TIER_A_MIRROR`.

### 4.2 Retrait planifié d'un compte ou provider sain (`Graceful Drain`)

1. Déclenchement via `POST /admin/accounts/{id}/drain` (ou `restic-proxy admin drain <id>`).
2. Le compte passe en **`DRAINING`** (exclu des nouvelles écritures, reste lisible).
3. `DRAIN_ACCOUNT` privilégie un **autre provider** libre hors `used_providers` ; à défaut, il migre vers un autre sous-compte du même provider (via l'état `MIGRATING`) en mode **séquentiel (concurrence 1) avec jitter de 30–120 s** entre lecture et écriture pour éviter toute corrélation IP.
4. À `0` shard `PRESENT` restant, le compte passe en **`RETIRED`**. Le remote n'est supprimé de `rclone-rcd` (`config/delete`) qu'une fois les derniers jobs `DELETE_REMOTE_SHARD` (`ORPHANED`) purgés (ou après annulation explicite si le compte est fermé immédiatement).

### 4.3 Suspension & Éviction d'urgence d'un compte ou provider KO (`Suspend` / `Mark Dead`)

1. **Détection automatique non destructive (`SUSPENDED`) :** après $N$ erreurs fatales `401`/`403` ou échec de *scrubbing* (hors `SidecarUnavailable`), le Scrubber ne passe **jamais** un compte directement en `DEAD` (évite tout faux positif en cascade). Il bascule le compte en **`SUSPENDED`** (exclu des écritures/lectures, alerte Prometheus critique immédiate) et autorise le healing préventif uniquement pour les objets tombés à redondance critique (`present_shards == rs_k`).
2. **Éviction définitive (`Mark Dead`) :** déclenchée manuellement via `POST /admin/accounts/{id}/mark-dead` ou `POST /admin/providers/{id}/mark-dead`. En une transaction SQLite (`BEGIN IMMEDIATE`), le compte/provider passe en **`DEAD`**, ses shards passent en `MISSING`, et chaque objet impacté passe en `UNRECOVERABLE` (`present_shards < rs_k`), `DEGRADED` Priorité 0 (`present_shards == rs_k`), ou `DEGRADED` Priorité 2 (`present_shards > rs_k`).
3. **Auto-guérison (*Healing*) :** si un shard perdu était sur Tier A, le Healer privilégie un **autre Tier A disponible** pour préserver `min_tier_a_shards` avant de se rabattre sur Tier B. Si aucun provider libre n'existe hors `used_providers`, le job passe en **`WAITING_CAPACITY`** (alerte Prometheus, zéro boucle de retry).

## 5. Modèle de données (Schéma SQLite & Concurrence WAL)

SQLite est accédé via **deux pools SQLx distincts** pour éliminer définitivement les erreurs `SQLITE_BUSY` sur upgrade de verrou en mode WAL :

* **`read_pool` (`max_connections = 8`, `read_only = true`) :** `GET`, `HEAD`, `LIST` (curseur streamé), lectures du routeur.
* **`write_pool` (`max_connections = 1`) :** toutes les transactions d'écriture utilisent explicitement **`BEGIN IMMEDIATE`** (jamais `BEGIN DEFERRED`).
* **PRAGMAs :** `journal_mode = WAL`, `foreign_keys = ON`, `synchronous = NORMAL`, `busy_timeout = 5000`.
* **Routine `recover_dirty_state()` au démarrage (avant `/readyz` = `200`) :**
  * Passe les shards `PENDING` orphelins en `ORPHANED` + `DELETE_REMOTE_SHARD` (payload JSON), nettoie les objets `UPLOADING` avortés, restaure les shards `MIGRATING` interrompus, libère les `background_jobs` expirés (`locked_until < now`), et recalcule exactement `accounts.quota_reserved_bytes`.
  * **Purge `/var/cache/proxy/staging/*`** et **réindexe les fichiers déjà présents dans `/var/cache/proxy/lru/`** (évite toute dérive du compteur mémoire LRU après un redémarrage du conteneur `app` sur le même `emptyDir`).

```sql
-- 1. Dépôts Restic virtuels (source de vérité unique alignée sur config.toml)
CREATE TABLE repositories (
    id TEXT PRIMARY KEY,
    policy_mode TEXT NOT NULL CHECK (policy_mode IN ('TIER_A_MIRROR', 'HYBRID_RS', 'TIER_B_RS')),
    append_only INTEGER NOT NULL DEFAULT 0,
    primary_rs_k INTEGER NOT NULL,
    primary_rs_m INTEGER NOT NULL,
    primary_min_tier_a INTEGER NOT NULL DEFAULT 0,
    prefer_parity_on_tier_a INTEGER NOT NULL DEFAULT 1,
    fallback_rs_k INTEGER,
    fallback_rs_m INTEGER,
    fallback_min_tier_a INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
);

-- 2. Locks Restic : stockés localement en SQLite (purgés automatiquement au Cold-Start)
CREATE TABLE restic_locks (
    repo_id TEXT NOT NULL REFERENCES repositories(id) ON DELETE CASCADE,
    lock_name TEXT NOT NULL, -- SHA-256 64 hex vérifié à l'écriture
    body BLOB NOT NULL,
    size_bytes INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (repo_id, lock_name)
);

-- 3. Failure Domains logiques
CREATE TABLE providers (
    id TEXT PRIMARY KEY,
    tier TEXT NOT NULL CHECK (tier IN ('A', 'B')),
    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'DRAINING', 'SUSPENDED', 'DEAD')),
    max_concurrency INTEGER NOT NULL DEFAULT 2,
    rate_limit_rps REAL NOT NULL DEFAULT 5.0,
    tier_a_meta_reserve REAL NOT NULL DEFAULT 0.15,
    updated_at INTEGER NOT NULL
);

-- 4. Comptes physiques (statut SUSPENDED ajouté, dissociation managed_used_bytes / remote_free_bytes)
CREATE TABLE accounts (
    id TEXT PRIMARY KEY,
    provider_id TEXT NOT NULL REFERENCES providers(id),
    rclone_remote TEXT NOT NULL UNIQUE,
    rclone_base_path TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'DRAINING', 'COOLDOWN', 'SUSPENDED', 'DEAD', 'RETIRED')),
    quota_total_bytes INTEGER NOT NULL,
    managed_used_bytes INTEGER NOT NULL DEFAULT 0,
    remote_free_bytes INTEGER, -- issu de operations/about (NULL sur S3/R2/B2/Storj)
    quota_reserved_bytes INTEGER NOT NULL DEFAULT 0,
    max_file_size_bytes INTEGER,
    monthly_egress_bytes INTEGER,
    monthly_ingress_bytes INTEGER,
    rolling_24h_egress_bytes INTEGER,
    monthly_class_a_ops INTEGER,
    monthly_class_b_ops INTEGER,
    quota_reset_day INTEGER NOT NULL DEFAULT 1 CHECK (quota_reset_day BETWEEN 1 AND 28),
    consecutive_errors INTEGER NOT NULL DEFAULT 0,
    cooldown_until INTEGER,
    last_keepalive_at INTEGER,
    last_about_sync_at INTEGER
);
CREATE INDEX idx_accounts_provider_status ON accounts(provider_id, status);

-- 5. Compteurs d'usage par fenêtre (MONTHLY, DAILY, HOURLY 'YYYY-MM-DDTHH')
CREATE TABLE account_usage_windows (
    account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    window_type TEXT NOT NULL CHECK (window_type IN ('MONTHLY', 'DAILY', 'HOURLY')),
    window_key TEXT NOT NULL,
    bytes_uploaded INTEGER NOT NULL DEFAULT 0,
    bytes_downloaded INTEGER NOT NULL DEFAULT 0,
    ops_class_a INTEGER NOT NULL DEFAULT 0,
    ops_class_b INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (account_id, window_type, window_key)
);

-- 6. Objets exposés à Restic (purgés de DELETING uniquement après exécution des DELETE_REMOTE_SHARD)
CREATE TABLE objects (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    repo_id TEXT NOT NULL REFERENCES repositories(id),
    file_type TEXT NOT NULL CHECK (file_type IN ('config', 'keys', 'snapshots', 'index', 'data')),
    object_name TEXT NOT NULL,
    sha256 TEXT NOT NULL, -- == object_name sauf pour file_type = 'config'
    size_bytes INTEGER NOT NULL,
    storage_mode TEXT NOT NULL CHECK (storage_mode IN ('MIRROR', 'RS')),
    used_fallback_rs INTEGER NOT NULL DEFAULT 0, -- 1 si placé via fallback_rs (alerte Prometheus)
    rs_k INTEGER NOT NULL DEFAULT 1,
    rs_m INTEGER NOT NULL DEFAULT 0,
    shard_size_bytes INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN (
        'UPLOADING', 'COMMITTED', 'DEGRADED', 'UNRECOVERABLE', 'DELETING'
    )),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE(repo_id, file_type, object_name)
);
CREATE INDEX idx_objects_state ON objects(state);
CREATE INDEX idx_objects_repo_type ON objects(repo_id, file_type);

-- 7. Emplacement physique de chaque shard / réplica
CREATE TABLE object_shards (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    object_id INTEGER NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
    shard_index INTEGER NOT NULL,
    shard_role TEXT NOT NULL CHECK (shard_role IN ('DATA', 'PARITY', 'REPLICA')),
    provider_id TEXT NOT NULL REFERENCES providers(id),
    account_id TEXT NOT NULL REFERENCES accounts(id),
    remote_path TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN (
        'PENDING', 'PRESENT', 'MIGRATING', 'MISSING', 'CORRUPT', 'ORPHANED'
    )),
    last_verified_at INTEGER,
    last_hash_verified_at INTEGER
);
CREATE UNIQUE INDEX idx_shards_unique_active_provider
    ON object_shards(object_id, provider_id)
    WHERE state IN ('PENDING', 'PRESENT');
CREATE UNIQUE INDEX idx_shards_unique_active_rs_index
    ON object_shards(object_id, shard_index)
    WHERE shard_role IN ('DATA', 'PARITY') AND state IN ('PENDING', 'PRESENT');
CREATE UNIQUE INDEX idx_shards_unique_active_replica
    ON object_shards(object_id, account_id)
    WHERE shard_role = 'REPLICA' AND state IN ('PENDING', 'PRESENT');

CREATE INDEX idx_shards_account_state ON object_shards(account_id, state);
CREATE INDEX idx_shards_object_state ON object_shards(object_id, state);

-- 8. File de tâches résilientes dédupliquée (avec payload JSON autosuffisant pour GC)
CREATE TABLE background_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dedup_key TEXT NOT NULL,
    job_type TEXT NOT NULL CHECK (job_type IN (
        'HEAL_OBJECT', 'DELETE_REMOTE_SHARD', 'DRAIN_ACCOUNT',
        'SYNC_TIER_A_MIRROR', 'BACKUP_DB', 'FLUSH_TOMBSTONES', 'REBALANCE'
    )),
    target_id TEXT NOT NULL,
    payload TEXT,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN (
        'PENDING', 'RUNNING', 'WAITING_CAPACITY', 'FAILED'
    )),
    priority INTEGER NOT NULL DEFAULT 10,
    attempts INTEGER NOT NULL DEFAULT 0,
    run_after INTEGER NOT NULL,
    locked_until INTEGER,
    last_error TEXT,
    created_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX idx_jobs_dedup_active
    ON background_jobs(dedup_key)
    WHERE status IN ('PENDING', 'RUNNING', 'WAITING_CAPACITY');
CREATE INDEX idx_jobs_schedule ON background_jobs(status, run_after, priority);
```

## 6. Configuration déclarative (`config.toml`)

> **Dimensionnement RAM, Disque & Packs Restic :**
> * **Packs Restic :** recommander `--pack-size <= 64` côté client ; `max_upload_size_mib = 160` absorbe le dépassement naturel de Restic (+8 MiB sur `--pack-size 128`).
> * **RAM RS globale bornée :** `writer`, `reader` (chemin dégradé) et `healer` partagent **le même `Semaphore(max_concurrent_rs_ops = 2)`**, bornant le pic RS global à $\approx 640\text{ MiB}$ (limite Pod `app` : `2Gi`, `rclone-rcd` : `1.5Gi` avec `--buffer-size=8M --transfers=8`).
> * **Disque séparé :** cache LRU (`4Gi`) et staging (`7Gi`, incluant `VACUUM INTO`) utilisent deux volumes `emptyDir` distincts ; `rclone-rcd` n'a qu'un accès **lecture seule** sur le staging.

```toml
[server]
bind_addr = "0.0.0.0:8080"
metrics_addr = "0.0.0.0:9090" # /metrics, /healthz, /readyz uniquement
admin_addr = "127.0.0.1:9091" # /admin/* strictement local + Bearer ADMIN_TOKEN
tls_cert_path = "/etc/proxy/tls/tls.crt" # rechargé à chaud (watcher notify + ResolvesServerCert)
tls_key_path = "/etc/proxy/tls/tls.key"
max_upload_size_mib = 160
max_concurrent_rs_ops = 2 # Semaphore unique partagé entre writer, reader (RS) et healer
range_direct_threshold_kib = 1024
rclone_op_timeout_secs = 300
emergency_restore_mode = false

[vault]
addr = "https://vault.internal:8200"
auth_mount = "kubernetes"
auth_role = "backup-proxy"
kv_mount = "secret"
rclone_secret_prefix = "backup-proxy/rclone"
internal_secret_path = "backup-proxy/internal" # DB_BACKUP_KEYS (avec key_id), RESTIC_HTPASSWD
token_sync_debounce_ms = 500
token_sync_poll_secs = 30

[recovery]
# Liste ordonnée de providers Tier A hébergeant catalog.db, tombstones, inventaire targets.toml
# Écriture répliquée sur tous ; pull prioritaire sur le premier avec fallback automatique.
state_providers = ["r2", "b2"]
# Optionnel : synchroniser le cache métadonnées client Restic (index/arbres uniquement, jamais le LRU proxy)
sync_restic_client_cache = true
restic_cache_max_mib = 512
# Nombre maximal de restaurations PVCs / disques exécutées simultanément
max_parallel_restores = 1

[cache]
lru_dir = "/var/cache/proxy/lru"
lru_max_size_gib = 3.0
staging_dir = "/var/cache/proxy/staging"

[quotas]
soft_limit_ratio = 0.85
hard_limit_ratio = 0.95
background_job_budget_cap = 0.80
heal_p2_budget_cap = 0.85 # réserve 85% -> 95% aux backups Restic et HEAL_OBJECT Priorité 0

[maintenance]
scrub_interval_hours = 24
deep_scrub_monthly_budget_gib = 20.0
keepalive_interval_days = 20
db_backup_interval_hours = 6
db_backup_retention_count = 4
heal_max_parallel_jobs = 2

[repositories.critical]
policy_mode = "HYBRID_RS"
append_only = true
primary_rs = { k = 4, m = 2, min_tier_a_shards = 2, prefer_parity_on_tier_a = true }
fallback_rs = { k = 3, m = 3, min_tier_a_shards = 0 }

[repositories.bulk]
policy_mode = "TIER_B_RS"
append_only = false
primary_rs = { k = 4, m = 3, min_tier_a_shards = 0 }
```

## 7. Spécifications de l'API Restic REST v2 & Moteur Reed-Solomon (Étape 1)

### 7.1 Contrat HTTP Restic REST v2 (Axum)

* **Authentification & Rôles (`backup` vs `admin`) :** HTTP Basic Auth par `{repo}` (hashes Argon2 chargés depuis Vault, mis en cache via `moka` TTL 5 min indexé par `BLAKE3(ephemeral_boot_key || repo || auth_header)`, purgé sur `/admin/reload`).
* **Transport TLS avec rechargement à chaud :** le port `:8080` termine TLS nativement via `rustls` ; un watcher `notify` sur `/etc/proxy/tls/` recharge automatiquement `tls.crt` / `tls.key` via `rustls::server::ResolvesServerCert` lors des renouvellements `cert-manager` (zéro panne à J+90).
* **Streaming JSON sur `GET /{repo}/{type}/` :** les listings (notamment `data/` pouvant contenir 300 000 packs) sont **streamés** depuis un curseur `sqlx` (`Body::from_stream`) pour éviter tout pic RAM.
* **Normalisation des routes Axum 0.8 :** chaque route de collection est enregistrée avec et sans trailing slash.
* **Contrat `locks/` (`restic_locks`) :** `POST /{repo}/locks/{name}` vérifie `SHA-256 == {name}` ; `GET /{repo}/locks/` répond en JSON v1/v2 ; `DELETE /{repo}/locks/{name}` n'écrit jamais de tombstone.

### 7.2 Pipeline d'écriture (`POST`) & Encodage `reed-solomon-simd`

1. **Verrou d'écriture par clé (`DashMap`) :** tout `POST` concurrent sur un objet déjà en cours d'upload renvoie `503 Service Unavailable` (`Retry-After: 5`).
2. **Idempotence sûre :** `200 OK` immédiat uniquement si l'objet est `COMMITTED` ou `DEGRADED` et que `SHA-256 == objects.sha256`. S'il est `UNRECOVERABLE`, le `POST` ré-uploade et restaure l'objet en `COMMITTED`.
3. **Streaming vers staging & padding pair :** écriture dans `/var/cache/proxy/staging/{uuid}/raw` + `sha2::Sha256`. Taille de shard paire :

$$
L_{\text{brut}} = \left\lceil \frac{S}{k} \right\rceil, \qquad L = \begin{cases} L_{\text{brut}} & \text{si } L_{\text{brut}} \text{ est pair} \\ L_{\text{brut}} + 1 & \text{si } L_{\text{brut}} \text{ est impair} \end{cases}
$$

4. **Uploads asynchrones contrôlés (`_async: true`) :** chaque upload shard appelle `POST /operations/copyfile` avec `_async: true`, poll `job/status` (expiration sidecar portée à `10m` via `--rc-job-expire-duration=10m`, invalidation immédiate si `core/pid` change), et appelle **`POST /job/stop`** sur timeout ou annulation client.
5. **Transaction en 2 temps (`BEGIN IMMEDIATE`) :** `UPLOADING` + réservation `quota_reserved_bytes` → uploads parallèles → commit `COMMITTED` + mise à jour `managed_used_bytes` & `account_usage_windows` → suppression staging.

### 7.3 Lecture (`GET`), Mapping HTTP `Range` hybride (avec escalade bitrot) & Singleflight sûr

Pour une requête `Range: bytes=start-end` validée selon RFC 9110 (hors bornes → `416`) sur un objet `RS` de taille de shard $L$ :

$$
i_{\text{first}} = \left\lfloor \frac{\text{start}}{L} \right\rfloor, \qquad i_{\text{last}} = \left\lfloor \frac{\text{end}}{L} \right\rfloor
$$

$$
\text{local\_start}_i = \begin{cases} \text{start} \bmod L & \text{si } i = i_{\text{first}} \\ 0 & \text{sinon} \end{cases}, \qquad \text{local\_end}_i = \begin{cases} \text{end} \bmod L & \text{si } i = i_{\text{last}} \\ L - 1 & \text{sinon} \end{cases}
$$

* **Stratégie `Range` hybride + escalade sur retry :**
  * **En cache LRU :** lecture locale directe `read_slice(sha256, local_start, local_end)` en `< 1 ms`.
  * **Hors LRU et tranche $< 1\text{ MiB}$ :** requête HTTP `Range` directe vers `rclone --rc-serve`. Le proxy vérifie que la longueur reçue égale exactement `local_end - local_start + 1` (accepte `*` comme taille totale dans `Content-Range`, et si un backend atypique répond `200 OK` avec le shard entier, streame directement vers le cache LRU). Un cache `moka` (TTL 60 s) mémorise les `(object_id, start, end)` servis en direct : **si le même `Range` est redemandé sous 60 s** (rejet Poly1305 par Restic / bitrot), le proxy **escalade automatiquement** vers le téléchargement complet du shard + vérif. `SHA-256` + reconstruction RS transparente.
  * **Hors LRU et tranche $\ge 1\text{ MiB}$ (ou `GET` complet) :** **Fetch-Whole-Shard-to-LRU** avec vérification `SHA-256` complète.
* **Singleflight sans fuite mémoire (`tokio::spawn` + `broadcast` + `scopeguard`) :** chaque téléchargement partagé s'exécute dans une tâche détachée et retire systématiquement sa clé du `DashMap` via `scopeguard`.

## 8. Routeur de Placement & Workers de Maintenance (Étape 2)

* **Routeur (`engine/placement.rs`) :** évalue $\text{free\_bytes}(a) = \min(\text{quota\_total} - \text{managed\_used} - \text{quota\_reserved},\; \text{remote\_free\_bytes})$, protège `tier_a_meta_reserve`, vérifie `MONTHLY` + glissant 24 h (`HOURLY`), sélectionne au plus 1 compte par `provider_id`. En cas de bascule sur `fallback_rs`, marque `objects.used_fallback_rs = 1` (alerte Prometheus).
* **File `background_jobs` & Tombstones synchrones :** flush synchrone vers `_system/tombstones/` sur Tier A avant `200 OK` sur tout `DELETE` de `index/` ou `snapshots/`. Chaque `DELETE_REMOTE_SHARD` embarque un `payload` JSON autosuffisant ; la ligne `objects` en `DELETING` n'est purgée qu'une fois tous ses jobs de suppression exécutés.
* **Light Scrub paginé sur 256 dossiers `{00..ff}` + Garde-fous :**
  * Une erreur « directory not found » sur `{h0h1}` n'est traitée comme dossier vide que si SQLite attend **0 shard** dans ce préfixe ; s'il en attend $> 0$, le Scrubber vérifie d'abord la racine `{base_path}` et traite l'échec comme erreur réseau / `SUSPENDED` (jamais comme suppression massive).
  * **Deep Scrub budgété :** côté client, utiliser `restic check` sans `--read-data` pour ne pas doubler l'egress.
* **Healer & Drainer :**
  * Protection anti-race `DELETE` vs `HEAL`/`DRAIN` (revérification de `objects.state` dans le `BEGIN IMMEDIATE` final, sinon rollback + `DELETE_REMOTE_SHARD`).
  * Le Healer privilégie un **autre Tier A** pour reconstruire un shard Tier A perdu.
  * `HEAL_OBJECT` Priorité 2 est plafonné à `heal_p2_budget_cap = 0.85` : un report pour quota **n'incrémente jamais `attempts`**, expose `backup_proxy_heal_throttled_by_quota`, et est levé immédiatement si l'objet passe en Priorité 0.
  * Le Drainer intra-provider (`MIGRATING`) applique un jitter séquentiel de **30–120 s**.
* **Backup BDD streaming (`BACKUP_DB`) :** capture l'horodatage $T_0$ **avant `VACUUM INTO`** (nomme le fichier `catalog_{T0}.db.zst.enc` afin qu'aucun tombstone écrit pendant le backup ne soit sauté au Cold-Start) → `VACUUM INTO` dans `/var/cache/proxy/staging/` → `zstd::stream` + **XChaCha20-Poly1305 STREAM** par chunks de `64 KiB` (`RAM < 2 MiB`, header incluant `key_id` `4 B`) → suppression immédiate du `.db` → upload sur tous les `recovery.state_providers` (Tier A) + rotation (`db_backup_retention_count = 4`) + purge des tombstones antérieurs à $T_0$.
* **Arrêt gracieux (`SIGTERM`, `terminationGracePeriodSeconds: 180`) :** arrêt nouveaux jobs → attente transferts (45 s) → flush OAuth2 Vault & tombstones → `BACKUP_DB` uniquement si dirty avec **budget temps strict de 60 s** (succès dès $\ge 1$ Tier A servi) → `PRAGMA wal_checkpoint(TRUNCATE)`.

## 9. Intégration `rclone rcd` & Plan de Reprise Post-Désastre (Disaster Recovery)

### 9.1 Convention de nommage auto-descriptive & État DR sur Tier A

```text
{base_path}/{repo_id}/meta/{file_type}/{object_name}                             # Miroir intégral Tier A
{base_path}/{repo_id}/shards/{h0h1}/{object_name}.k{k}_m{m}_s{i}_sz{S}.{sha256} # 1 niveau (256 dossiers), auto-descriptif
{base_path}/_system/catalog/{T0_timestamp}.db.zst.enc                            # Snapshots SQLite streaming (T0 pris avant VACUUM)
{base_path}/_system/tombstones/{repo_id}/{timestamp}_{uuid}.log                  # Journal des DELETE Restic (Tier A)
{base_path}/_system/inventory/targets.toml.enc                                   # Manifeste chiffré des disques / PVCs à restaurer
{base_path}/_system/restic-cache/{repo_id}.tar.zst.enc                           # Optionnel : cache métadonnées client Restic
```

**Politique stricte de stockage sur `recovery.state_providers` (Tier A) :**
* **Répliqué et tiré (pull) depuis les Tier A paramétrés :** `catalog.db.zst.enc`, `_system/tombstones/`, et `_system/inventory/targets.toml.enc`. En option (`sync_restic_client_cache = true`), le cache métadonnées du **client Restic** (`index/` et arbres locaux, borné par `restic_cache_max_mib`) peut y être archivé pour accélérer le démarrage d'un restore.
* **Jamais stocké sur Tier A :** le cache LRU du proxy (`/var/cache/proxy/lru`) et le `rclone-cache` (copies locales éphémères de shards déjà présents sur les clouds).

### 9.2 Les 3 éléments vitaux à conserver hors-cluster (Kit de Survie)

1. **Le mot de passe du dépôt Restic** (`RESTIC_PASSWORD`).
2. **Les clés de chiffrement du catalogue SQLite & inventaire** (`DB_BACKUP_KEYS` avec leur `key_id`).
3. **Un export chiffré de vos identifiants `rclone.conf` + `config.toml`** (ou accès à votre sauvegarde Vault).

### 9.3 Procédures de recréation du Proxy & Catalogue (Scénarios A, B, C)

* **Scénario A (Perte du PVC SQLite) :** `/readyz` reste à `503` jusqu'à la fin complète : téléchargement + déchiffrement streaming du snapshot `catalog_{T0}.db.zst.enc` au $T_0$ le plus élevé parmi tous les `state_providers` (Tier A) → **`DELETE FROM restic_locks;`** → réconciliation `meta/` sur Tier A → application de l'**union** des `_system/tombstones/` postérieurs à $T_0$ → scan des 256 dossiers `shards/{00..ff}` (réinsertion directe avec `shard_sha256` sans egress de données) → GC d'orphelins en `dry-run` jusqu'à `restic-proxy admin scrub-gc-enable` → `/readyz` = `200`.
* **Scénario B (Perte totale du cluster K8s / Vault) :** `restic-proxy --standalone-recovery --emergency-restore` en Docker sur un poste de secours avec `rclone.conf` + `config.toml` + `DB_BACKUP_KEYS`. Interroge en parallèle tous les `state_providers` Tier A accessibles (**timeout court 15 s**, *best-effort* avec log clair des Tier A ignorés), choisit le $T_0$ le plus récent, applique l'union des tombstones postérieurs à $T_0$, tire `_system/inventory/targets.toml.enc` et exécute `DELETE FROM restic_locks;`.
* **Scénario C (Perte du PVC + tous les snapshots `catalog.db`) :** `restic-proxy --rebuild-catalog-from-remotes` scanne `meta/` (télécharge uniquement `meta/config` ~155 B pour remplir `objects.sha256`) et les 256 dossiers `shards/{00..ff}`. Les shards découverts sont regroupés par `(object_name, k, m)` : la géométrie la plus récente ayant $\ge k$ shards distincts est élue, chaque `s{i}` est dédupliqué par `ModTime` le plus récent, et les surplus sont marqués `ORPHANED` (zéro violation `UNIQUE`, **0 octet d'egress de données**).

### 9.4 Inventaire déclaratif des cibles (`targets.toml`)

Pour pouvoir recréer et peupler automatiquement les PVCs Kubernetes ou des disques hors-K8s, chaque job de sauvegarde associe des tags normalisés (`target:<id>`) à une déclaration dans `targets.toml` (versionnée en GitOps **et** répliquée chiffrée dans `_system/inventory/targets.toml.enc`) :

```toml
[[targets]]
id = "nextcloud-data"
repo = "critical"
priority = 1 # Ordre de restauration en DR total (1 = prioritaire)
tags = ["target:nextcloud-data", "env:k8s"]
backup_mode = "csi-snapshot" # 'csi-snapshot' | 'pre-hook-dump' | 'direct'

[targets.k8s]
namespace = "cloud"
pvc_name = "nextcloud-data"
storage_class = "longhorn"
access_mode = "ReadWriteOnce"
size = "200Gi"
workload_kind = "Deployment"
workload_name = "nextcloud"
mount_uid = 33
mount_gid = 33

[targets.standalone]
default_path = "/mnt/restore/nextcloud-data"
```

* **Cohérence à chaud :** `csi-snapshot` (VolumeSnapshot temporaire pour bases/apps actives), `pre-hook-dump` (dump logique type `pg_dump` / `sqlite3 .backup` avant backup) ou `direct` (fichiers statiques).

### 9.5 Orchestration de restauration vers PVCs Kubernetes & Migration de `StorageClass`

Les restaurations sont **ordonnées par `priority`** et **plafonnées par `recovery.max_parallel_restores`** (défaut `1`, recommandé `1..2`) afin de ne pas saturer le `Semaphore` Reed-Solomon, la RAM du proxy ni les rate-limits IP des pools Tier B.

1. **Mode DR complet (cluster neuf, PVCs inexistants) :**
   * Une fois `restic-proxy` en `Ready`, un orchestrateur / `Job` Kubernetes lit `targets.toml` (local ou tiré depuis `_system/inventory/`).
   * Pour chaque cible (en respectant `max_parallel_restores`), il :
     1. Crée le `PersistentVolumeClaim` manquant dans `namespace` avec `access_mode`, `size` et **`storage_class`**.
     2. **Migration de `StorageClass` :** si l'option `--override-storage-class <nouvelle_classe>` (ou une table de mapping `--storage-class-map old=new`) est fournie, la nouvelle `StorageClass` est substituée automatiquement lors de la création du PVC (utile lors d'un changement d'infra, ex. `local-path` → `longhorn` ou `ceph-rbd`).
     3. Lance un Pod de restauration éphémère (`runAsUser: 0`, sans `fsGroup`, `capabilities: ["CHOWN", "FOWNER", "DAC_OVERRIDE"]` uniquement pour préserver les UID/GID POSIX d'origine) montant le PVC sur `/restore`.
     4. Tire optionnellement le cache métadonnées client Restic depuis le premier `state_providers` Tier A disponible.
     5. Exécute `restic restore latest --tag target:<id> --target /restore --verify` puis réapplique si nécessaire `mount_uid:mount_gid`.
   * Une fois le Job `Complete`, les workloads applicatifs correspondants sont passés à `replicas: 1+`.
2. **Mode Rollback sur cluster vivant :**
   * **Swap sûr (recommandé) :** créer un nouveau PVC `<pvc>-restored-<ts>` (avec éventuel `--override-storage-class`), y exécuter la restauration complète, valider, puis basculer la référence PVC du workload.
   * **In-place (si espace limité) :** scaler le workload à `0`, attendre la libération du verrou `ReadWriteOnce`, vider `/restore` (hors `lost+found`), restaurer avec `--verify`, puis re-scaler le workload.

### 9.6 Restauration hors Kubernetes (Bare-Metal, VM, Disques externes)

1. Démarrer la pile de secours locale (`docker-compose.recovery.yml`) : `restic-proxy --standalone-recovery --emergency-restore` + sidecar `rclone-rcd` avec `config.toml`, `rclone.conf`, `DB_BACKUP_KEYS` et `RESTIC_PASSWORD`.
2. Le proxy tire automatiquement `catalog.db`, les tombstones, `_system/inventory/targets.toml.enc` (et optionnellement le cache client Restic) depuis `recovery.state_providers` (premier Tier A joignable, avec fallback).
3. Deux modes d'extraction vers les disques :
   * **Restauration en masse pilotée :** lit l'inventaire et restaure séquentiellement (ou jusqu'à `max_parallel_restores`) chaque cible vers son point de montage mappé (`targets.standalone.default_path` ou mapping explicite `target_id -> /mnt/nvmeX/...`).
   * **Extraction chirurgicale (`restic mount`) :** monte les snapshots en FUSE lecture seule pour récupérer uniquement quelques fichiers critiques sans consommer des centaines de Go d'egress sur Tier B.
   * **Portabilité POSIX :** sous Linux (`ext4`/`xfs`/`zfs`), lancer `restic restore` en `root` pour préserver intégralement UID/GID/permissions en vue d'une réinjection ultérieure dans Kubernetes ; sur Windows/macOS (`NTFS`/`exFAT`), restaurer dans une image `ext4` ou via `restic dump` en `.tar`.

## 10. Déploiement Kubernetes (`bjw-s` `app-template` / `common`)

```yaml
# values.yaml pour bjw-s/app-template (release name recommandée : backup-proxy)
defaultPodOptions:
  automountServiceAccountToken: true
  terminationGracePeriodSeconds: 180
  securityContext:
    runAsNonRoot: true
    runAsUser: 1000
    runAsGroup: 1000
    fsGroup: 1000
    fsGroupChangePolicy: OnRootMismatch

serviceAccount:
  backup-proxy: {}

controllers:
  backup-proxy:
    type: deployment
    replicas: 1
    strategy: Recreate
    serviceAccount:
      identifier: backup-proxy

    initContainers:
      rclone-rcd:
        restartPolicy: Always
        image:
          repository: rclone/rclone
          tag: "1.76.1"
        env:
          HOME: /tmp
          XDG_CONFIG_HOME: /tmp/rclone-config
          XDG_CACHE_HOME: /tmp/rclone-cache
        args:
          - rcd
          - --rc-addr=127.0.0.1:5572
          - --rc-serve
          - --config=/run/rclone/rclone.conf
          - --cache-dir=/tmp/rclone-cache
          - --retries=1
          - --low-level-retries=3
          - --rc-job-expire-duration=10m
          - --buffer-size=8M
          - --transfers=8
          - --drive-use-trash=false
        envFrom:
          - secretRef: { name: backup-proxy-internal }
        probes:
          startup:
            enabled: true
            custom: true
            spec: { tcpSocket: { port: 5572 }, failureThreshold: 30, periodSeconds: 2 }
          readiness:
            enabled: true
            custom: true
            spec: { tcpSocket: { port: 5572 }, periodSeconds: 10 }
        securityContext:
          allowPrivilegeEscalation: false
          readOnlyRootFilesystem: true
          capabilities: { drop: ["ALL"] }
        resources:
          requests: { cpu: 100m, memory: 128Mi }
          limits: { memory: 1536Mi }

    containers:
      app:
        image:
          repository: ghcr.io/mon-org/restic-multicloud-proxy
          tag: "0.1.0"
        env:
          RUST_LOG: info
          PROXY_CONFIG_PATH: /etc/proxy/config/config.toml
          RCLONE_RC_URL: http://127.0.0.1:5572
          RCLONE_CONF_PATH: /run/rclone/rclone.conf
          DB_PATH: /var/lib/proxy/db/catalog.db
        envFrom:
          - secretRef: { name: backup-proxy-internal }
          - secretRef: { name: backup-proxy-admin } # contient ADMIN_TOKEN (jamais monté dans rclone-rcd)
        probes:
          liveness:
            enabled: true
            custom: true
            spec: { httpGet: { path: /healthz, port: 9090 }, initialDelaySeconds: 10, periodSeconds: 15 }
          readiness:
            enabled: true
            custom: true
            spec: { httpGet: { path: /readyz, port: 9090 }, initialDelaySeconds: 5, periodSeconds: 10 }
        securityContext:
          allowPrivilegeEscalation: false
          readOnlyRootFilesystem: true
          capabilities: { drop: ["ALL"] }
        resources:
          requests: { cpu: 200m, memory: 256Mi }
          limits: { memory: 2Gi }

service:
  app:
    controller: backup-proxy
    ports:
      restic: { port: 8080 }
      metrics: { port: 9090 }

serviceMonitor:
  app:
    enabled: true
    serviceName: '{{ include "bjw-s.common.lib.chart.names.fullname" $ }}'
    endpoints:
      - port: metrics
        scheme: http
        path: /metrics
        interval: 30s

persistence:
  db:
    type: persistentVolumeClaim
    accessMode: ReadWriteOnce
    size: 5Gi
    advancedMounts:
      backup-proxy:
        app: [{ path: /var/lib/proxy/db }]
  config:
    type: configMap
    identifier: config
    advancedMounts:
      backup-proxy:
        app: [{ path: /etc/proxy/config, readOnly: true }]
  tls:
    type: secret
    name: backup-proxy-tls
    advancedMounts:
      backup-proxy:
        app: [{ path: /etc/proxy/tls, readOnly: true }]
  rclone-conf:
    type: emptyDir
    medium: Memory
    sizeLimit: 16Mi
    advancedMounts:
      backup-proxy:
        app: [{ path: /run/rclone }]
        rclone-rcd: [{ path: /run/rclone }]
  lru-cache:
    type: emptyDir
    sizeLimit: 4Gi
    advancedMounts:
      backup-proxy:
        app: [{ path: /var/cache/proxy/lru }]
  staging:
    type: emptyDir
    sizeLimit: 7Gi
    advancedMounts:
      backup-proxy:
        app: [{ path: /var/cache/proxy/staging }]
        rclone-rcd: [{ path: /var/cache/proxy/staging, readOnly: true }]
  tmp-app:
    type: emptyDir
    sizeLimit: 256Mi
    advancedMounts:
      backup-proxy:
        app: [{ path: /tmp }]
  tmp-rclone:
    type: emptyDir
    sizeLimit: 256Mi
    advancedMounts:
      backup-proxy:
        rclone-rcd: [{ path: /tmp }]
```

## 11. Observabilité, Métriques Prometheus & Alerting

Le endpoint `:9090/metrics` expose : `backup_proxy_objects_total{repo, state}`, `backup_proxy_fallback_rs_objects_total{repo}`, `backup_proxy_jobs_total{job_type, status}`, `backup_proxy_heal_throttled_by_quota`, `backup_proxy_accounts_total{status}`, `backup_proxy_db_backup_last_success_timestamp_seconds`, `backup_proxy_vault_sync_errors_total`, `backup_proxy_scrub_gc_dry_run`, `backup_proxy_sidecar_unavailable`, `backup_proxy_account_quota_ratio{account, window}`.

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: backup-proxy-alerts
  namespace: backups
spec:
  groups:
    - name: backup-proxy.critical
      rules:
        - alert: BackupProxyUnrecoverableObjects
          expr: sum(backup_proxy_objects_total{state="UNRECOVERABLE"}) > 0
          for: 1m
          labels: { severity: critical }
          annotations:
            summary: "Objets Restic irrécupérables détectés (> m shards perdus)."
        - alert: BackupProxyAccountSuspended
          expr: sum(backup_proxy_accounts_total{status="SUSPENDED"}) > 0
          for: 5m
          labels: { severity: critical }
          annotations:
            summary: "Un ou plusieurs comptes cloud sont SUSPENDED : vérifier puis mark-dead ou réparer."
        - alert: BackupProxyDegradedObjects
          expr: sum(backup_proxy_objects_total{state="DEGRADED"}) > 0
          for: 30m
          labels: { severity: warning }
          annotations:
            summary: "Objets RS dégradés en attente de reconstruction."
        - alert: BackupProxyHealThrottledByQuota
          expr: backup_proxy_heal_throttled_by_quota > 0
          for: 6h
          labels: { severity: warning }
          annotations:
            summary: "Healing Priorité 2 bridé par le plafond quota 85%."
        - alert: BackupProxyFallbackRsActive
          expr: increase(backup_proxy_fallback_rs_objects_total{repo="critical"}[1h]) > 0
          labels: { severity: warning }
          annotations:
            summary: "Le dépôt critical bascule sur fallback_rs (100% Tier B) : quota Tier A saturé."
        - alert: BackupProxyJobsWaitingCapacity
          expr: sum(backup_proxy_jobs_total{status="WAITING_CAPACITY"}) > 0
          for: 15m
          labels: { severity: warning }
          annotations:
            summary: "Healing bloqué : ajouter un nouveau provider pour restaurer la redondance."
        - alert: BackupProxyCatalogBackupStale
          expr: time() - backup_proxy_db_backup_last_success_timestamp_seconds > 43200
          for: 5m
          labels: { severity: critical }
          annotations:
            summary: "Aucun backup réussi de catalog.db depuis plus de 12 heures."
        - alert: BackupProxyVaultSyncErrors
          expr: increase(backup_proxy_vault_sync_errors_total[15m]) > 0
          labels: { severity: critical }
          annotations:
            summary: "Échec de synchronisation OAuth2 ou d'auth vers HashiCorp Vault."
        - alert: BackupProxyScrubGcDryRunActive
          expr: backup_proxy_scrub_gc_dry_run == 1
          for: 24h
          labels: { severity: warning }
          annotations:
            summary: "GC d'orphelins toujours en dry-run post-Cold-Start (vérifier puis réactiver)."
```

## 12. Socle & Moteur d'Implémentation Rust

### 12.1 Stack technique & dépendances retenues (`Cargo.toml`)

Le projet cible **Rust 2024 (`rust-version = "1.94"`)** (requis par `sqlx 0.9.1`) avec un profil release optimisé (`lto = "thin"`, `codegen-units = 1`, `strip = true`) :

| Domaine | Crates principales | Notes de sécurité & d'architecture |
| :--- | :--- | :--- |
| **HTTP & TLS** | `tokio 1.44`, `axum 0.8.9`, `axum-server` (`tls-rustls`), `tower-http 0.6` | Routes normalisées, TLS hot-reload `ResolvesServerCert`, streaming JSON `Body::from_stream`, `DefaultBodyLimit` 160 MiB. |
| **Client Cloud / Vault** | `reqwest 0.12` (`rustls-tls`, `stream`, `json`) | Uploads `_async: true` + `job/stop`, suivi `core/pid`, classification `SidecarUnavailable`, CAS read-merge-retry. |
| **Base de données** | `sqlx 0.9.1` (`sqlite`, `migrate`) | Double pool (`read_pool` + `write_pool` `BEGIN IMMEDIATE`), backup pré-migration. |
| **Erasure Coding & Crypto** | `reed-solomon-simd 3.1`, `sha2`, `chacha20poly1305` (`stream`), `zstd`, `argon2`, `blake3` | `Semaphore` RS unique partagé, backup BDD streaming (`key_id`, `T0`), auth Basic hashée. |
| **Concurrence & Maintenance** | `dashmap`, `moka`, `scopeguard`, `governor`, `notify 8.0`, `clap 4.5` | Singleflight sûr, cache auth + escalade `Range`, rate-limiting, `inotify` 500 ms, CLI admin Bearer. |

### 12.2 Validation locale & tests chaos

`cargo test` couvre de manière autonome (avec `LocalFsBackend` / `MockStorageBackend` en mémoire) : `api::range` (incluant `Range: bytes=-512` à cheval sur `k-2`/`k-1` paddé et `Content-Range: bytes .../*`), `engine::codec`, `engine::placement`, `engine::writer` & `reader` (verrou `POST` concurrent, idempotence vs `UNRECOVERABLE`, `config`, `restic_locks`, escalade `Range`, Singleflight avec annulation client, anti-race `DELETE`/`HEAL`, `recover_dirty_state` + réindexation LRU, déduplication Scénario C), suivi d'une campagne de **tests chaos locaux** sur `docker-compose.yml` (`SIGKILL`, corruption de shards, perte de 2 providers, Cold-Start).

## 13. Packaging Docker, Test Local & Durcissement Sécurité

### 13.1 `Dockerfile` multi-stage (`rust:1.94-bookworm` + `distroless`)

```dockerfile
# syntax=docker/dockerfile:1.7

FROM rust:1.94-bookworm AS chef
RUN cargo install cargo-chef --locked
WORKDIR /app

FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY migrations ./migrations
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --recipe-path recipe.json
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY migrations ./migrations
RUN cargo build --release --bin restic-proxy

FROM gcr.io/distroless/cc-debian12:nonroot AS runtime
WORKDIR /app
COPY --from=builder /app/target/release/restic-proxy /usr/local/bin/restic-proxy
USER 1000:1000
EXPOSE 8080 9090
ENTRYPOINT ["/usr/local/bin/restic-proxy"]
```

### 13.2 Environnement de test local (`docker-compose.yml`)

```yaml
services:
  rclone-rcd:
    image: rclone/rclone:1.76.1
    environment:
      HOME: /tmp
      XDG_CONFIG_HOME: /tmp/rclone-config
      XDG_CACHE_HOME: /tmp/rclone-cache
    command:
      - rcd
      - --rc-addr=127.0.0.1:5572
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
    ports:
      - "8080:8080"
      - "9090:9090"
    volumes:
      - ./dev/rclone:/run/rclone:rw
      - ./dev/mock-clouds:/mock-clouds:rw
      - proxy-staging:/var/cache/proxy/staging:ro

  restic-proxy:
    build: .
    command: ["--no-vault"]
    network_mode: "service:rclone-rcd"
    depends_on:
      - rclone-rcd
    environment:
      RUST_LOG: debug
      PROXY_CONFIG_PATH: /etc/proxy/config/config.toml
      RCLONE_RC_URL: http://127.0.0.1:5572
      RCLONE_RC_USER: dev
      RCLONE_RC_PASS: devpass
      ADMIN_TOKEN: dev-admin-token
      RCLONE_CONF_PATH: /run/rclone/rclone.conf
      DB_PATH: /var/lib/proxy/db/catalog.db
      DB_BACKUP_KEYS: "1:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    volumes:
      - ./dev/config.toml:/etc/proxy/config/config.toml:ro
      - ./dev/rclone:/run/rclone:rw
      - proxy-db:/var/lib/proxy/db:rw
      - proxy-lru:/var/cache/proxy/lru:rw
      - proxy-staging:/var/cache/proxy/staging:rw

volumes:
  proxy-db:
  proxy-lru:
  proxy-staging:
```

### 13.3 Politique HashiCorp Vault (HCL & Kubernetes Auth)

```hcl
path "secret/metadata/backup-proxy/rclone/*" {
  capabilities = ["list", "read"]
}
path "secret/data/backup-proxy/rclone/*" {
  capabilities = ["read", "update", "patch"]
}
path "secret/data/backup-proxy/internal" {
  capabilities = ["read"]
}
```

```bash
vault policy write backup-proxy backup-proxy-policy.hcl
vault write auth/kubernetes/role/backup-proxy \
  bound_service_account_names=backup-proxy \
  bound_service_account_namespaces=backups \
  policies=backup-proxy \
  ttl=1h
```

### 13.4 `NetworkPolicy` Kubernetes

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: backup-proxy-netpol
  namespace: backups
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/instance: backup-proxy
  policyTypes: [Ingress, Egress]
  ingress:
    - from: [{ namespaceSelector: { matchLabels: { backup-client: "allowed" } } }]
      ports: [{ protocol: TCP, port: 8080 }]
    - from: [{ namespaceSelector: { matchLabels: { kubernetes.io/metadata.name: monitoring } } }]
      ports: [{ protocol: TCP, port: 9090 }]
  egress:
    - to: [{ namespaceSelector: { matchLabels: { kubernetes.io/metadata.name: kube-system } } }]
      ports: [{ protocol: UDP, port: 53 }, { protocol: TCP, port: 53 }]
    - to: [{ namespaceSelector: { matchLabels: { kubernetes.io/metadata.name: vault } } }]
      ports: [{ protocol: TCP, port: 8200 }]
    - to:
        - ipBlock:
            cidr: 0.0.0.0/0
            except: [10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16]
      ports:
        - { protocol: TCP, port: 443 }
        - { protocol: TCP, port: 22 }
        - { protocol: TCP, port: 23 }
        - { protocol: TCP, port: 7777 }
```

## 14. Plan d'implémentation incrémental (`v0` → `v6`)

L'implémentation est découpée en **7 versions verticales** : chaque version produit un binaire exécutable validé par un **Test Gate** automatisé contre le vrai binaire `restic` avant de passer à la couche suivante.

### Vue d'ensemble de la progression

| Version | Objectif principal | Dépendances externes | Test Gate clé |
| :--- | :--- | :--- | :--- |
| **v0** | Socle Rust, SQLite WAL & API Restic REST v2 (stockage mock 1:1) | `restic` CLI | `restic init / backup / restore / check / prune` sur `LocalFsBackend` |
| **v1** | Reed-Solomon, Placement Failure Domain, LRU & Singleflight | `restic` CLI | Perte de 2 dossiers + corruption bitrot → `restic restore` 100 % OK |
| **v2** | Client `rclone rcd` async, Range hybride, Rate-Limiter & Compose | `rclone/rclone:1.76.1`, Docker | Backups via vrai `rclone` + `docker kill rclone-rcd` sans faux `DEAD` |
| **v3** | Quotas (`MONTHLY`/`HOURLY`), Failover, Auth Argon2 & Crash Recovery | `rclone`, `restic` | Saturation Tier A → `fallback_rs` ; `SIGKILL` en upload sans fuite quota |
| **v4** | Workers (`Healer`, `Drainer`, `Scrubber`, `GC`, `Keep-Alive`) & CLI Admin | `rclone`, `restic` | `mark-dead` auto-guéri, `drain` intra-provider, bitrot détecté/réparé |
| **v5** | `BACKUP_DB` streaming, Tombstones, DR (A, B, C) & Restore Disques/PVCs | `rclone`, `restic` | Destruction BDD + `prune` (A), perte totale (C), restore PVCs + `StorageClass` |
| **v6** | Vault OAuth2 CAS, TLS hot-reload, Prometheus & Packaging K8s | Vault dev, `kind`/`k3s` | Rotation token OAuth2 + reload TLS à chaud + alertes Prometheus |

### Détail par version

* **v0 — Socle compilable, SQLite WAL & Protocole Restic REST v2 :**
  * *Périmètre :* `Cargo.toml` (`Rust 1.94+`), `migrations/0001_init.sql` (schéma complet), `db/sqlite.rs` (`read_pool` + `write_pool` `BEGIN IMMEDIATE`), `config.rs`, `db/reconcile.rs`, trait `StorageBackend` + `LocalFsBackend` (1 compte `MIRROR`), `api/router.rs`, `api/handlers.rs`, `api/range.rs` (routes normalisées, négociation v1/v2, streaming JSON `Body::from_stream`, exception `config`, `restic_locks`, `/healthz`, `/readyz`).
  * *Hors périmètre :* Reed-Solomon, `rclone`, Auth Basic, quotas, Vault, workers.
  * *Test Gate v0 :* tests unitaires `api::range` ; 20 écritures/lectures SQLite concurrentes sans `SQLITE_BUSY` ; script E2E `restic` (`init` → `backup` 50 Mo → `restore` + `sha256sum` → `check --read-data` → `forget --prune`).
* **v1 — Moteur Reed-Solomon, Placement Failure Domain, LRU & Singleflight :**
  * *Périmètre :* `engine/codec.rs` (`reed-solomon-simd`, padding pair, `Semaphore` partagé, reconstruction 2 passes), `engine/placement.rs` (Failure Domain strict, Tier B Data / Tier A Parity, `fallback_rs`, nommage `{h0h1}/...{shard_sha256}`), `engine/cache.rs` (`DiskLruCache` atomique), `engine/writer.rs` (staging + `SHA-256`, 2 temps, verrou anti-collision `POST`, idempotence excluant `UNRECOVERABLE`), `engine/reader.rs` (Singleflight `tokio::spawn` + `broadcast` + `scopeguard`, chemin dégradé RS).
  * *Hors périmètre :* `rclone`, quotas, workers asynchrones, Auth/Vault.
  * *Test Gate v1 :* tests unitaires `codec` + `range` (`bytes=-512` sur `k-2`/`k-1` paddé) ; E2E `restic` sur 2 Tier A + 5 Tier B mock ; chaos v1 (suppression 1 Tier A + 1 Tier B + corruption 1 octet + annulation client Singleflight → `restic restore` et `check --read-data` 100 % OK).
* **v2 — Transport `rclone rcd`, Lecture `Range` hybride & Topologie Docker :**
  * *Périmètre :* `storage/rclone.rs` (`_async: true`, `job/status`, `job/stop`, suivi `core/pid`, `SidecarUnavailable`, `config/create`/`update` avec `opt: { obscure: true, nonInteractive: true }`, `config/delete`), `storage/limiter.rs` (`Semaphore`, `governor`, `COOLDOWN`), lecture `Range` hybride (`< 1 MiB` direct tolérant `200 OK` / `*` + escalade bitrot 60 s), `docker-compose.yml`.
  * *Test Gate v2 :* E2E `restic` via `docker-compose` (`rclone/rclone:1.76.1`) ; kill client en upload → `job/stop` + `/staging/` propre ; `docker kill rclone-rcd` → `/readyz` `503`, `consecutive_errors == 0`, reprise propre sur changement `core/pid`.
* **v3 — Quotas, Scoring, Failover d'upload, Auth & Crash Recovery :**
  * *Périmètre :* `account_usage_windows` (`MONTHLY`/`DAILY`/`HOURLY`), dissociation `managed_used_bytes`/`remote_free_bytes`, `tier_a_meta_reserve`, scoring multi-critères, `pick_failover_account`, `api/auth.rs` (Basic Auth `backup`/`admin`, Argon2 + cache `moka`/`BLAKE3`), `recover_dirty_state()` (nettoyage `PENDING`/`UPLOADING`/`MIGRATING`, recalcul `quota_reserved_bytes`, purge `/staging/*`, réindexation `/lru/`).
  * *Test Gate v3 :* saturation parité Tier A → bascule `fallback_rs` ; `backup` reçoit `403` sur `DELETE data/` et `200` sur `locks/`, `admin` réussit `forget --prune` ; `kill -9` en plein upload → `quota_reserved_bytes == 0`, `/staging/` vide et LRU réindexé.
* **v4 — Workers de Maintenance & API/CLI d'Administration :**
  * *Périmètre :* `maintenance/scheduler.rs` (`dedup_key`, `payload` JSON, `WAITING_CAPACITY`), `healer.rs` (P0 vs P2 plafonné à 85 % sans incrémenter `attempts`, préférence Tier A, anti-race `DELETING`), `drainer.rs` (`MIGRATING`, jitter intra-provider, `config/delete` post-GC), `scrubber.rs` (256 dossiers `{00..ff}`, garde-fou dossier inexistant, `SUSPENDED`, Deep Scrub), `keepalive.rs`, `api/admin.rs` (`Bearer <ADMIN_TOKEN>`) + CLI `restic-proxy admin <cmd>`.
  * *Test Gate v4 :* `admin mark-dead` → auto-guérison complète + `WAITING_CAPACITY` réveillé par `Hot-Add` ; `admin drain` intra-provider → 0 décodage RS + `RETIRED` ; bitrot détecté/réparé par Deep Scrub ; `401` sans `ADMIN_TOKEN`.
* **v5 — `BACKUP_DB` Streaming, Tombstones, DR (A, B, C) & Restore Disques/PVCs :**
  * *Périmètre :* section `[recovery]` (`state_providers`, cache client Restic optionnel, `max_parallel_restores`), `BACKUP_DB` (`T0` avant `VACUUM INTO`, `zstd` + `XChaCha20-Poly1305 STREAM` 64 KiB + `key_id`, backup pré-migration), `_system/tombstones/` synchrones, `_system/inventory/targets.toml.enc`, arrêt gracieux `SIGTERM` (budget 60 s `BACKUP_DB` + `wal_checkpoint`), Scénarios A, B (`--standalone-recovery --emergency-restore`) et C (`--rebuild-catalog-from-remotes`), orchestration restore PVCs K8s (incluant `--override-storage-class` / `--storage-class-map`) et restauration disques hors-K8s.
  * *Test Gate v5 :* chaos Scénario A (`backup #1` → `BACKUP_DB` → `backup #2` + `prune #1` → `kill -9` + suppression BDD → `#2` intact, `#1` non ressuscité, `restic_locks` vide, GC `dry-run`) ; chaos Scénario B (1 Tier A KO → `restore latest` 100 % OK vers disque mappé avec `max_parallel_restores = 1`) ; chaos Scénario C (perte BDD + `_system/catalog/` + shard dupliqué → `check --read-data` + `restore` 100 % OK) ; validation de la substitution `--override-storage-class` dans le manifeste PVC généré.
* **v6 — Vault OAuth2, TLS à chaud, Observabilité & Déploiement Kubernetes :**
  * *Périmètre :* `maintenance/vault.rs` (auth K8s, renouvellement 70 % TTL, 1 secret/remote, comparaison `expiry` au démarrage + `--force-vault`, `inotify` 500 ms + CAS read-merge-retry), TLS `rustls` hot-reload (`ResolvesServerCert`), métriques Prometheus + `PrometheusRule`, `Dockerfile`, `values.yaml`, Vault HCL et `NetworkPolicy`.
  * *Test Gate v6 :* rotation OAuth2 + conflit CAS contre Vault `dev` ; rotation `tls.crt`/`tls.key` à chaud pendant un backup ; déploiement `kind`/`k3s` (`Pod Ready`, CLI `admin` sous `distroless`, `/metrics` scrapé).

### Règles de pilotage pour l'implémentation par couches

1. **Un prompt = une seule version (ou sous-module)** : fournir uniquement le schéma SQL, les traits existants et le périmètre de la version cible.
2. **Non-régression stricte** : chaque version `vN` valide `cargo clippy --all-targets -- -D warnings`, `cargo test`, et l'ensemble des scripts `scripts/test_v0.sh` … `scripts/test_vN.sh`.
3. **Gel du trait `StorageBackend` dès la `v0`** : le passage de `LocalFsBackend` (`v0`–`v1`) à `RcloneClient` (`v2`) ne doit modifier aucune ligne dans `writer.rs`, `reader.rs`, `healer.rs` ou `drainer.rs`.
4. **Conservation de `LocalFsBackend` dans les tests** : les tests unitaires et chaos métier restent exécutés en quelques secondes sur `LocalFsBackend`, tandis que `docker-compose` / `rclone` valident la couche transport et DR.
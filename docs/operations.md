# Exploitation, Administration, Observabilité & Runbooks

Ce guide couvre les opérations quotidiennes (Day-2), l'API/CLI d'administration, la séquence d'arrêt gracieux, les 10 métriques Prometheus et les runbooks des 9 alertes de [prometheus-rule.yaml](../restic-multicloud-proxy/deploy/k8s/prometheus-rule.yaml).

Sources de référence dans le code :
- [admin.rs](../restic-multicloud-proxy/src/api/admin.rs)
- [metrics.rs](../restic-multicloud-proxy/src/api/metrics.rs)
- [main.rs](../restic-multicloud-proxy/src/main.rs)
- [scheduler.rs](../restic-multicloud-proxy/src/maintenance/scheduler.rs)
- [scrubber.rs](../restic-multicloud-proxy/src/maintenance/scrubber.rs)

---

## 1. API d'administration et CLI embarquée

L'API d'administration écoute exclusivement sur `server.admin_addr` (défaut **`127.0.0.1:9091`**) et exige l'en-tête `Authorization: Bearer <ADMIN_TOKEN>`. Le contrôle est *fail-closed* : si `ADMIN_TOKEN` n'est pas configuré ou invalide, toutes les requêtes reçoivent `401 Unauthorized` (comparaison en temps constant).

La sous-commande `admin` embarquée fonctionne dans l'image `distroless` (lit automatiquement `ADMIN_TOKEN` et `ADMIN_URL=http://127.0.0.1:9091`) :

```bash
# Local
export ADMIN_TOKEN="dev-admin-token"
restic-proxy admin status

# Docker Compose
docker compose exec -T restic-proxy /usr/local/bin/restic-proxy admin status

# Kubernetes
kubectl -n backups exec deploy/backup-proxy -c app -- /usr/local/bin/restic-proxy admin status
```

### Référence des commandes et endpoints

| Commande CLI (`restic-proxy admin ...`) | Endpoint HTTP | Effet |
| :--- | :--- | :--- |
| `status` | `GET /admin/status` | Retourne JSON : `ready`, `scrub_gc_dry_run`, `heal_throttled_by_quota`, `rs_decode_count`, `db_dirty`, `db_backup_last_success_ts`, `vault_sync_errors_total`, `sidecar_unavailable`, `accounts_by_status`, `objects_by_state`, `jobs_by_type_status`. |
| `reload [--force-vault]` | `POST /admin/reload[?force_vault=true]` | Recharge `config.toml`, `providers.d/*.toml`, `RESTIC_HTPASSWD_FILE` et secrets Vault (`RESTIC_HTPASSWD`, `DB_BACKUP_KEYS`), purge le cache Argon2 `moka`, réconcilie les remotes Vault, exécute les *Hot-Add*, réveille les jobs `WAITING_CAPACITY` et planifie `SYNC_TIER_A_MIRROR`. |
| `drain <account_id>` | `POST /admin/accounts/{id}/drain` | Passe le compte en `DRAINING` et planifie `DRAIN_ACCOUNT`. |
| `mark-dead <id>` | `POST /admin/accounts/{id}/mark-dead` | Passe un compte en `DEAD` et ses shards en `MISSING` (transaction `BEGIN IMMEDIATE`), reclasse les objets impactés et planifie `HEAL_OBJECT`. |
| `mark-dead <id> --provider` | `POST /admin/providers/{id}/mark-dead` | Même opération pour l'ensemble des comptes d'un Failure Domain. |
| `scrub-light` | `POST /admin/scrub/light` | Scanne les 256 préfixes `{00..ff}` et `meta/` (détection de manquants et d'orphelins, passage `SUSPENDED` en cas d'erreurs répétées). |
| `scrub-deep [--budget-bytes <n>]` | `POST /admin/scrub/deep[?budget_bytes=n]` | Vérifie les empreintes `SHA-256` distantes en contournant le LRU, borné par le budget mensuel (`deep_scrub_monthly_budget_gib` ou `budget_bytes`). |
| `scrub-gc-enable` | `POST /admin/scrub-gc-enable` | Passe `scrub_gc_dry_run` à `false` pour autoriser l'exécution des suppressions d'orphelins après un Cold-Start DR. |
| `keepalive [--force]` | `POST /admin/keepalive[?force=true]` | Touche les comptes actifs pour éviter la purge pour inactivité. |
| `backup-db` | `POST /admin/backup-db` | Déclenche un `BACKUP_DB` streaming chiffré immédiat vers les `recovery.state_providers` (Tier A). |
| `push-inventory <targets_path>` | `POST /admin/inventory/push` | Valide, chiffre et réplique `targets.toml` dans `_system/inventory/targets.toml.enc`. L'API HTTP accepte du TOML brut ou un JSON `{"targets_path": "..."}`. |

Codes retour HTTP courants : `200 OK`, `400 Bad Request` (`DB_BACKUP_KEYS` manquant sur `backup-db` / `inventory/push`, ou `targets_path` illisible), `401 Unauthorized`, `404 Not Found` (compte/provider inconnu), `409 Conflict`, `500 Internal Server Error`.

---

## 2. Procédures d'exploitation courantes (Day-2)

### Ajouter un provider ou compte à chaud (`Hot-Add`)

1. Créer le secret KV v2 dans Vault : `secret/data/backup-proxy/rclone/<remote_name>` (mots de passe en clair dans les clés natives rclone).
2. Ajouter les blocs `[[providers]]` / `[[accounts]]` dans `config.toml` ou dans un nouveau fragment `providers.d/*.toml`.
3. Exécuter `restic-proxy admin reload`.
   - Le proxy injecte le remote via `config/create`, effectue un test de connectivité bloquant et, sur Google Drive, pré-crée séquentiellement les 256 dossiers `{00..ff}`.
   - Les jobs `HEAL_OBJECT` en `WAITING_CAPACITY` repassent en `PENDING` ; si le compte est Tier A, `SYNC_TIER_A_MIRROR` est planifié.

### Retirer proprement un compte sain (`Graceful Drain`)

```bash
restic-proxy admin drain <account_id>
```

- Le compte passe en `DRAINING` (exclu des écritures, reste lisible).
- `DRAIN_ACCOUNT` migre les shards en privilégiant un autre provider hors `used_providers` ; à défaut, il migre vers un sous-compte du même provider (état `MIGRATING`) en séquentiel (concurrence 1) avec un jitter aléatoire entre `drain_intra_provider_jitter_min_secs` (`30 s`) et `drain_intra_provider_jitter_max_secs` (`120 s`).
- À `0` shard `PRESENT`, le compte passe en `RETIRED`. Le remote n'est supprimé de `rclone-rcd` (`config/delete`) qu'une fois les derniers jobs `DELETE_REMOTE_SHARD` terminés.

### Compte `SUSPENDED` vs `mark-dead`

Le Scrubber et le limiteur d'erreurs ne passent **jamais** un compte directement en `DEAD` afin d'éviter un faux positif destructif. Après `suspend_error_threshold` (défaut `5`) erreurs fatales consécutives (hors `SidecarUnavailable`), le compte passe en **`SUSPENDED`**.

- Si la panne est réversible (quota dépassé, mot de passe expiré, token OAuth2 révoqué) : corriger le secret dans Vault puis lancer `restic-proxy admin reload --force-vault`.
- Si le compte/provider est définitivement perdu : lancer `restic-proxy admin mark-dead <id>` (ou `--provider`). L'éviction reclasse les objets impactés (`UNRECOVERABLE` si `< rs_k`, `DEGRADED` P0 si `== rs_k`, `DEGRADED` P2 si `> rs_k`) et planifie leur auto-guérison.

### Scrubbing et vérification d'intégrité

- Utilisez `restic check` **sans** `--read-data` côté client pour éviter de doubler la consommation d'egress (le Deep Scrub côté proxy couvre déjà la vérification des shards).
- Après une reprise post-désastre (Scénarios A, B ou C), `scrub_gc_dry_run` est forcé à `true`. Inspectez `restic-proxy admin status` et `admin scrub-light` avant de réactiver la purge d'orphelins avec `restic-proxy admin scrub-gc-enable`.

### Rotations de secrets sans coupure

| Secret | Procédure |
| :--- | :--- |
| **`DB_BACKUP_KEYS`** | Ajouter une nouvelle clé avec un `key_id` supérieur (`1:<old>,2:<new>`) dans Vault / l'environnement → `admin reload` → `admin backup-db` (signe avec `key_id=2`) → vérifier que les `db_backup_retention_count` snapshots restants utilisent la clé `2` avant de retirer la clé `1`. |
| **`RESTIC_HTPASSWD`** | Mettre à jour Vault ou `RESTIC_HTPASSWD_FILE` → `admin reload` (purge immédiatement le cache Argon2 `moka`). |
| **Certificats TLS** | Remplacer `tls.crt` / `tls.key` (ou laisser `cert-manager` renouveler le Secret). Le watcher `notify` recharge à chaud et conserve l'ancien certificat en cas d'erreur de lecture. |
| **Token OAuth2 (réparation manuelle)** | Mettre à jour le champ `token` dans Vault → `admin reload --force-vault` pour outrepasser la règle locale > Vault. |

---

## 3. Séquence d'arrêt gracieux (`SIGTERM`)

Conforme à [main.rs](../restic-multicloud-proxy/src/main.rs) :

1. `/readyz` passe immédiatement à `503`.
2. Signal d'arrêt envoyé aux serveurs HTTP (`:8080`, `:9090`, `127.0.0.1:9091`), au scheduler, aux watchers (TLS, Vault OAuth2, renouvellement TTL) et au watchdog `core/pid`, avec un budget global de **45 s** pour drainer les transferts en vol.
3. Si Vault est actif : flush synchrone des tokens OAuth2 modifiés dans `rclone.conf` (budget **10 s**).
4. Flush des éventuels jobs `FLUSH_TOMBSTONES` en attente (budget **10 s**).
5. Si `db_dirty == true` et `DB_BACKUP_KEYS` est défini : `BACKUP_DB` streaming chiffré (budget strict **60 s**).
6. `PRAGMA wal_checkpoint(TRUNCATE)` puis fermeture propre.

---

## 4. Métriques Prometheus (`:9090/metrics`)

Les 10 métriques exposées par [metrics.rs](../restic-multicloud-proxy/src/api/metrics.rs) :

| Métrique | Type | Labels | Description |
| :--- | :--- | :--- | :--- |
| `backup_proxy_objects_total` | `gauge` | `repo`, `state` | Nombre d'objets Restic par dépôt et état (`UPLOADING`, `COMMITTED`, `DEGRADED`, `UNRECOVERABLE`, `DELETING`). |
| `backup_proxy_fallback_rs_objects_total` | `counter` | `repo` | Objets placés via `fallback_rs` (100 % Tier B). |
| `backup_proxy_jobs_total` | `gauge` | `job_type`, `status` | Nombre de jobs en file `background_jobs` par type et statut (`PENDING`, `RUNNING`, `WAITING_CAPACITY`, `FAILED`). |
| `backup_proxy_heal_throttled_by_quota` | `gauge` | — | Nombre de jobs `HEAL_OBJECT` Priorité 2 reportés par le plafond quota (`heal_p2_budget_cap`). |
| `backup_proxy_accounts_total` | `gauge` | `status` | Nombre de comptes physiques par statut (`ACTIVE`, `DRAINING`, `COOLDOWN`, `SUSPENDED`, `DEAD`, `RETIRED`). |
| `backup_proxy_db_backup_last_success_timestamp_seconds` | `gauge` | — | Timestamp Unix (`T0`) du dernier `BACKUP_DB` réussi. |
| `backup_proxy_vault_sync_errors_total` | `counter` | — | Erreurs cumulées d'authentification ou de synchronisation CAS vers Vault. |
| `backup_proxy_scrub_gc_dry_run` | `gauge` | — | `1` si le GC d'orphelins est en dry-run, `0` sinon. |
| `backup_proxy_sidecar_unavailable` | `gauge` | — | `1` si `rclone-rcd` est injoignable ou en cours de resynchronisation, `0` sinon. |
| `backup_proxy_account_quota_ratio` | `gauge` | `account`, `window` | Ratio de consommation par compte actif et fenêtre (`storage`, `monthly`, et `rolling_24h` si `rolling_24h_egress_bytes` est défini). |

---

## 5. Runbook des alertes Prometheus

Toutes les alertes sont définies dans [deploy/k8s/prometheus-rule.yaml](../restic-multicloud-proxy/deploy/k8s/prometheus-rule.yaml).

### `BackupProxyUnrecoverableObjects` (`critical`, `for: 1m`)
- **Expression** : `sum(backup_proxy_objects_total{state="UNRECOVERABLE"}) > 0`
- **Cause** : un ou plusieurs objets ont perdu strictement plus de `m` shards (perte corrélée ou corruption multiple).
- **Diagnostic** : `restic-proxy admin status`, vérifier `accounts_by_status` et les logs du proxy.
- **Action** :
  1. Si des comptes sont simplement `SUSPENDED` (panne temporaire), restaurer leur accès puis lancer `admin reload --force-vault` et `admin scrub-light`.
  2. Si les shards sont définitivement perdus, relancer un `restic backup` depuis les sources : l'idempotence d'upload remplace automatiquement un objet `UNRECOVERABLE` pour le ramener en `COMMITTED`.

### `BackupProxyAccountSuspended` (`critical`, `for: 5m`)
- **Expression** : `sum(backup_proxy_accounts_total{status="SUSPENDED"}) > 0`
- **Cause** : erreurs fatales consécutives (`401`/`403`, dossier racine introuvable, corruption) atteignant `suspend_error_threshold`.
- **Action** : inspecter les logs `rclone-rcd` et `app`. Réparer les credentials dans Vault (`admin reload --force-vault`), ou si le compte est définitivement mort, exécuter `admin mark-dead <account_id>` pour déclencher l'auto-guérison.

### `BackupProxyDegradedObjects` (`warning`, `for: 30m`)
- **Expression** : `sum(backup_proxy_objects_total{state="DEGRADED"}) > 0`
- **Cause** : objets ayant perdu `1..m` shards dont la reconstruction n'a pas encore abouti.
- **Action** : vérifier `backup_proxy_jobs_total{job_type="HEAL_OBJECT"}`, `backup_proxy_heal_throttled_by_quota` et `backup_proxy_sidecar_unavailable`. Attendre la fin du healing ou ajouter de la capacité (`Hot-Add`).

### `BackupProxyHealThrottledByQuota` (`warning`, `for: 6h`)
- **Expression** : `backup_proxy_heal_throttled_by_quota > 0`
- **Cause** : des réparations Priorité 2 sont différées car les comptes disponibles dépassent `heal_p2_budget_cap` (`85%`). Les objets à redondance critique (`P0`) et les backups Restic ne sont pas bloqués.
- **Action** : vérifier `backup_proxy_account_quota_ratio`. Attendre le renouvellement mensuel/24 h ou ajouter un compte/provider si la tension persiste.

### `BackupProxyFallbackRsActive` (`warning`)
- **Expression** : `increase(backup_proxy_fallback_rs_objects_total{repo="critical"}[1h]) > 0`
- **Cause** : capacité Tier A insuffisante (en tenant compte de `tier_a_meta_reserve`) ; le dépôt `critical` écrit en mode `fallback_rs` (100 % Tier B).
- **Action** : vérifier l'espace libre des comptes Tier A. Ajouter un nouveau compte/provider Tier A ou libérer de l'espace.

### `BackupProxyJobsWaitingCapacity` (`warning`, `for: 15m`)
- **Expression** : `sum(backup_proxy_jobs_total{status="WAITING_CAPACITY"}) > 0`
- **Cause** : aucun compte sain disponible hors des `used_providers` pour héberger un shard de remplacement.
- **Action** : ajouter un nouveau provider distinct via `Hot-Add` (Vault + `config.toml`/`providers.d/` + `admin reload`). Les jobs seront automatiquement réveillés.

### `BackupProxyCatalogBackupStale` (`critical`, `for: 5m`)
- **Expression** : `time() - backup_proxy_db_backup_last_success_timestamp_seconds > 43200`
- **Cause** : aucun `BACKUP_DB` réussi depuis plus de 12 h (`DB_BACKUP_KEYS` absent, tous les `state_providers` Tier A injoignables ou quota saturé).
- **Action** : vérifier `admin status` (`db_backup_last_success_ts`), lancer `restic-proxy admin backup-db` et consulter l'erreur retournée.

### `BackupProxyVaultSyncErrors` (`critical`)
- **Expression** : `increase(backup_proxy_vault_sync_errors_total[15m]) > 0`
- **Cause** : échec d'authentification Kubernetes Auth, de renouvellement de token, de lecture KV ou conflit/refus CAS (`403`, `400`, réseau).
- **Action** : vérifier la joignabilité de Vault (et `NetworkPolicy` port `8200`), la validité du rôle/politique (`backup-proxy-policy.hcl`), puis tester `admin reload`.

### `BackupProxyScrubGcDryRunActive` (`warning`, `for: 24h`)
- **Expression** : `backup_proxy_scrub_gc_dry_run == 1`
- **Cause** : mode dry-run actif par configuration (`maintenance.scrub_gc_dry_run = true`) ou automatiquement forcé suite à un Cold-Start DR.
- **Action** : vérifier la cohérence du catalogue (`admin status`, `admin scrub-light`, éventuel `restic check`), puis exécuter `restic-proxy admin scrub-gc-enable` pour réactiver le nettoyage des orphelins.

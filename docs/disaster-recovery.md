# Reprise post-désastre (DR) et Restauration

Ce guide détaille le Kit de Survie, la disposition des fichiers sur les remotes, les trois scénarios de récupération du catalogue (`A`, `B`, `C`), et les procédures de restauration vers Kubernetes ou sur disques standalone.

Sources de référence dans le code :
- [backup.rs](../restic-multicloud-proxy/src/recovery/backup.rs)
- [dr.rs](../restic-multicloud-proxy/src/recovery/dr.rs)
- [tombstones.rs](../restic-multicloud-proxy/src/recovery/tombstones.rs)
- [inventory.rs](../restic-multicloud-proxy/src/recovery/inventory.rs)
- [restore.rs](../restic-multicloud-proxy/src/recovery/restore.rs)

---

## 1. Kit de Survie hors-cluster

Conservez ces **3 éléments** en dehors du cluster Kubernetes et de Vault (ex. gestionnaire de mots de passe / coffre chiffré hors ligne) :

1. **`RESTIC_PASSWORD`** : mot de passe de chaque dépôt Restic.
2. **`DB_BACKUP_KEYS`** : anneau de clés `<key_id>:<64-hex>[,...]` chiffrant `catalog.db`, `targets.toml.enc` et le cache client optionnel.
3. **`rclone.conf` + `config.toml`** (export chiffré ou sauvegarde Vault) : identifiants d'accès aux clouds Tier A & Tier B.

---

## 2. Arborescence auto-descriptive sur les remotes

```text
{base_path}/{repo_id}/meta/{file_type}/{object_name}                             # Miroir intégral Tier A
{base_path}/{repo_id}/shards/{h0h1}/{object_name}.k{k}_m{m}_s{i}_sz{S}.{sha256} # 1 niveau (256 dossiers)
{base_path}/_system/catalog/catalog_{T0}.db.zst.enc                              # Snapshots SQLite (T0 avant VACUUM INTO)
{base_path}/_system/tombstones/{repo_id}/{timestamp}_{uuid}.log                  # Journal des DELETE Restic (Tier A)
{base_path}/_system/inventory/targets.toml.enc                                   # Inventaire chiffré des cibles
{base_path}/_system/restic-cache/{repo_id}.tar.zst.enc                           # Cache métadonnées client Restic (optionnel)
```

> Les caches éphémères du proxy (`/var/cache/proxy/lru` et cache `rclone`) ne sont **jamais** répliqués sur Tier A.
> Pour la réplication de l'inventaire depuis un proxy sain : `restic-proxy admin push-inventory ./dev/targets.toml`.

---

## 3. Scénarios de récupération du catalogue (`A`, `B`, `C`)

### Scénario A — Perte du PVC SQLite (automatique)

Déclenché automatiquement au démarrage lorsque `DB_PATH` n'existe pas, que `DB_BACKUP_KEYS` est défini et qu'au moins un snapshot `_system/catalog/catalog_{T0}.db.zst.enc` est trouvé sur un `state_providers` Tier A :

1. Télécharge et déchiffre en streaming le snapshot au `T0` le plus élevé.
2. Vide `restic_locks` (`DELETE FROM restic_locks;`).
3. Réconcilie `meta/` sur Tier A et applique l'**union** des tombstones `_system/tombstones/` de timestamp `>= T0` (garantit qu'un objet supprimé après `T0` n'est jamais ressuscité).
4. Scanne les 256 dossiers `shards/{00..ff}` (0 octet d'egress de données).
5. Force `scrub_gc_dry_run = true`.

Vérification post-démarrage :

```bash
restic-proxy admin status
restic-proxy admin scrub-light
# Une fois le catalogue vérifié :
restic-proxy admin scrub-gc-enable
```

### Scénario B — Perte totale du cluster Kubernetes / Vault

Utilisez la pile de secours locale [docker-compose.recovery.yml](../restic-multicloud-proxy/docker-compose.recovery.yml) avec vos `config.toml`, `rclone.conf` et `DB_BACKUP_KEYS` :

```bash
cd restic-multicloud-proxy
# Placer config.toml dans ./dev/config.docker.toml et rclone.conf dans ./dev/rclone/rclone.conf
export DB_BACKUP_KEYS="1:<64-hex>"
docker compose -f docker-compose.recovery.yml up --build -d
curl -fsS http://127.0.0.1:9090/readyz
```

Flags activés par [docker-compose.recovery.yml](../restic-multicloud-proxy/docker-compose.recovery.yml) :
- `--no-vault`
- `--standalone-recovery` (sonde les `state_providers` Tier A en parallèle avec timeout court **15 s** *best-effort*)
- `--emergency-restore` (ignore les plafonds d'egress hard en lecture)
- `--inventory-output=/var/lib/proxy/recovery/targets.toml` (déchiffre `targets.toml.enc`)
- `--restic-cache-dir=/var/lib/proxy/recovery/restic-cache` (tire optionnellement le cache client Restic)

### Scénario C — Perte du PVC + de tous les snapshots `_system/catalog/`

Démarrez `restic-proxy` avec `--rebuild-catalog-from-remotes` (en ajoutant `--no-vault` si nécessaire) :

```bash
restic-proxy \
  --config ./config.toml \
  --db-path ./data/catalog.db \
  --rclone-rc-url http://127.0.0.1:5572 \
  --rebuild-catalog-from-remotes \
  --emergency-restore
```

Comportement :
- Scanne `meta/` (télécharge uniquement `meta/config`, ~155 octets, pour renseigner `objects.sha256`).
- Scanne les 256 dossiers `shards/{00..ff}` (**0 octet d'egress de données**).
- Regroupe les shards par `(object_name, k, m)`, élit la géométrie la plus récente ayant `>= k` shards distincts, déduplique chaque index `s{i}` par `ModTime` le plus récent, et marque les surplus `ORPHANED`.
- Force `scrub_gc_dry_run = true`.

---

## 4. Restauration vers PVCs Kubernetes (`restore-k8s`)

La commande génère des manifestes YAML ordonnés par `(priority ASC, id ASC)`.

### Mode DR complet (nouveau cluster, PVCs absents)

```bash
restic-proxy restore-k8s \
  --targets ./targets.toml \
  --mode dr \
  --restic-repo-base http://backup-proxy.backups.svc:8080 \
  --restic-secret-name restic-restore-env \
  --output /tmp/restore-dr.yaml

kubectl apply -f /tmp/restore-dr.yaml
```

### Migration de `StorageClass` et mode `swap` (rollback sûr sur cluster vivant)

```bash
# Remplacer toutes les StorageClass :
restic-proxy restore-k8s \
  --targets ./targets.toml \
  --mode swap \
  --timestamp 20261230 \
  --override-storage-class ceph-rbd \
  --output /tmp/restore-swap.yaml

# Ou mapper sélectivement :
restic-proxy restore-k8s \
  --targets ./targets.toml \
  --mode swap \
  --timestamp 20261230 \
  --storage-class-map longhorn=zfs-nvme \
  --output /tmp/restore-map.yaml
```

Caractéristiques des `Job` générés par [restore.rs](../restic-multicloud-proxy/src/recovery/restore.rs) :
- Exécutent `restic restore latest --tag target:<id> --target /restore --verify` (suivi de `chown -R <mount_uid>:<mount_gid> /restore` si renseigné).
- `runAsUser: 0`, **sans `fsGroup`**, `allowPrivilegeEscalation: false`.
- `capabilities`: `drop: ["ALL"]`, `add: ["CHOWN", "FOWNER", "DAC_OVERRIDE"]` afin de préserver fidèlement les UID/GID POSIX d'origine.

Une fois les Jobs `Complete`, vérifiez les données (en mode `swap`, basculez la référence PVC du workload vers `<pvc>-restored-<timestamp>`), puis passez les workloads à `replicas: 1+`.

---

## 5. Restauration hors Kubernetes (`restore-standalone` & `restic mount`)

### Restauration en masse pilotée

```bash
export RESTIC_PASSWORD="mon-mot-de-passe-restic"

# Simulation (dry-run)
restic-proxy restore-standalone \
  --targets ./dev/recovery/targets.toml \
  --repo-base-url http://127.0.0.1:8080 \
  --dry-run

# Exécution ordonnée par priorité, bornée par --max-parallel
restic-proxy restore-standalone \
  --targets ./dev/recovery/targets.toml \
  --repo-base-url http://127.0.0.1:8080 \
  --path-map app-data=/mnt/restore/app-data \
  --path-map nextcloud-data=/mnt/restore/nextcloud-data \
  --max-parallel 1
```

Sous Linux (`ext4`/`xfs`/`zfs`), exécutez la restauration en `root` pour préserver intégralement les permissions/UID/GID en vue d'une réinjection dans Kubernetes.

### Extraction chirurgicale (FUSE)

Pour récupérer quelques fichiers sans consommer l'egress complet d'un snapshot :

```bash
restic -r rest:http://127.0.0.1:8080/critical/ mount /mnt/restic-browse
```

---

## 6. Cache métadonnées client Restic (optionnel)

```bash
# Pousser le cache client local vers les state_providers Tier A
DB_BACKUP_KEYS="1:<64-hex>" restic-proxy sync-restic-cache \
  --config ./dev/config.docker.toml \
  --repo critical \
  --cache-dir ~/.cache/restic \
  --direction push

# Tirer le cache depuis le premier Tier A joignable
DB_BACKUP_KEYS="1:<64-hex>" restic-proxy sync-restic-cache \
  --config ./dev/config.docker.toml \
  --repo critical \
  --cache-dir /tmp/restic-cache \
  --direction pull
```

L'archive tar est bornée par `recovery.restic_cache_max_mib` (défaut `512` MiB), compressée en `zstd` et chiffrée via `XChaCha20-Poly1305 STREAM`. L'extraction protège contre le path traversal (`..`, chemins absolus).

---

## 7. Tests DR périodiques (Game Days)

Pour valider la chaîne de reprise sans impacter la production :
1. Vérifier que le Kit de Survie hors-cluster permet bien de déchiffrer le dernier snapshot `_system/catalog/` et `targets.toml.enc`.
2. Lancer `docker compose -f docker-compose.recovery.yml up -d` dans un environnement isolé et vérifier `/readyz`.
3. Restaurer une cible prioritaire avec `restore-standalone --target <id> --path-map <id>=/tmp/test-restore` et contrôler le résultat.
4. Tester la génération `restore-k8s --mode swap --override-storage-class <classe>` et valider le YAML.
5. Vérifier que `restic-proxy admin scrub-gc-enable` n'est **pas** oublié après un vrai Scénario A/B/C en production.

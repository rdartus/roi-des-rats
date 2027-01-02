# Déploiement Kubernetes, Helm, HashiCorp Vault & TLS

Ce guide décrit le déploiement de production de `restic-multicloud-proxy` sur Kubernetes à l'aide des manifestes fournis dans [restic-multicloud-proxy/deploy/](../restic-multicloud-proxy/deploy/).

Pour la justification architecturale de chaque choix, voir [Architecture et Plan de Backup Distribué Multi-Cloud.md](../Architecture%20et%20Plan%20de%20Backup%20Distribué%20Multi-Cloud.md).

---

## 1. Topologie du Pod et sécurité

Le déploiement repose sur un `Deployment` à **`replicas: 1`** et **`strategy: Recreate`** (évite les blocages *Multi-Attach* sur le PVC `ReadWriteOnce` de SQLite) avec `terminationGracePeriodSeconds: 180` pour laisser le temps à l'arrêt gracieux (`SIGTERM` : drain 45 s + flush OAuth2 10 s + flush tombstones 10 s + `BACKUP_DB` 60 s + `wal_checkpoint`).

| Conteneur | Image | Rôle & ports | Montage clé |
| :--- | :--- | :--- | :--- |
| **`rclone-rcd`** (`initContainer`, `restartPolicy: Always`) | `rclone/rclone:1.76.1` | Sidecar natif de transport (`127.0.0.1:5572`, `--rc-serve`, `--bind=0.0.0.0`, `--retries=1`, `--low-level-retries=3`, `--rc-job-expire-duration=10m`, `--drive-use-trash=false`, `--mega-hard-delete`, `--jottacloud-hard-delete`) | `/run/rclone` (RW), `/var/cache/proxy/staging` (**RO**), `/tmp` (`tmp-rclone` isolé) |
| **`app`** (`restic-proxy`) | `ghcr.io/mon-org/restic-multicloud-proxy:0.1.1` (distroless) | API Restic (`:8080`), métriques/santé (`:9090`), admin local (`127.0.0.1:9091`) | `/var/lib/proxy/db` (PVC RWO 5Gi), `/etc/proxy/config` (RO), `/etc/proxy/tls` (RO), `/run/rclone` (RW), `/var/cache/proxy/lru` (4Gi), `/var/cache/proxy/staging` (RW, 7Gi), `/tmp` (`tmp-app` isolé) |

Points de durcissement appliqués dans les deux manifestes :
- `runAsNonRoot: true`, `runAsUser: 1000`, `runAsGroup: 1000`, `fsGroup: 1000`, `fsGroupChangePolicy: OnRootMismatch`.
- `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`.
- `ADMIN_TOKEN` (Secret `backup-proxy-admin`) est monté **uniquement** dans `app`, jamais dans `rclone-rcd`.
- Les volumes `tmp-app` et `tmp-rclone` sont strictement séparés.
- Le sidecar `rclone-rcd` n'a aucun accès au cache LRU (`/var/cache/proxy/lru`) et voit le staging en lecture seule (`RO`).

---

## 2. Préparation des Secrets Kubernetes et du `ConfigMap`

Dans le namespace cible (ex. `backups`) :

```bash
kubectl create namespace backups

# 1. Identifiants partagés entre app et rclone-rcd
kubectl -n backups create secret generic backup-proxy-internal \
  --from-literal=RCLONE_RC_USER="rc-admin" \
  --from-literal=RCLONE_RC_PASS="$(openssl rand -base64 24)"

# 2. Token Bearer de l'API d'administration (monté UNIQUEMENT dans app)
kubectl -n backups create secret generic backup-proxy-admin \
  --from-literal=ADMIN_TOKEN="$(openssl rand -hex 32)"

# 3. ConfigMap contenant config.toml (et éventuellement des fichiers providers.d)
kubectl -n backups create configmap backup-proxy-config \
  --from-file=config.toml=/chemin/vers/config.toml
```

> **TLS (`backup-proxy-tls`)** : créez un `Secret` TLS (`tls.crt` / `tls.key`) géré par `cert-manager` ou manuellement (`kubectl -n backups create secret tls backup-proxy-tls --cert=... --key=...`). Le proxy utilise `rustls` (provider `ring`, ALPN `h2` et `http/1.1`) et surveille les répertoires parents via `notify` : il détecte les `mv` atomiques et les swaps de symlink `..data` de Kubernetes pour recharger les certificats à chaud sans redémarrage.

---

## 3. Intégration HashiCorp Vault

### 3.1 Politique HCL et rôle Kubernetes Auth

La politique [deploy/vault/backup-proxy-policy.hcl](../restic-multicloud-proxy/deploy/vault/backup-proxy-policy.hcl) accorde :
- `list`, `read` sur `secret/metadata/backup-proxy/rclone/*`
- `read`, `update`, `patch` sur `secret/data/backup-proxy/rclone/*`
- `read` sur `secret/data/backup-proxy/internal`

Le script [deploy/vault/setup-vault-k8s.sh](../restic-multicloud-proxy/deploy/vault/setup-vault-k8s.sh) crée la politique et le rôle Kubernetes Auth (variables surchageables : `BACKUP_PROXY_NAMESPACE`, `BACKUP_PROXY_SA`, `BACKUP_PROXY_VAULT_ROLE`, `BACKUP_PROXY_VAULT_AUTH_MOUNT`, `BACKUP_PROXY_VAULT_TTL`) :

```bash
export BACKUP_PROXY_NAMESPACE=backups
export BACKUP_PROXY_SA=backup-proxy
export BACKUP_PROXY_VAULT_ROLE=backup-proxy
export BACKUP_PROXY_VAULT_AUTH_MOUNT=kubernetes
export BACKUP_PROXY_VAULT_TTL=1h

./restic-multicloud-proxy/deploy/vault/setup-vault-k8s.sh
```

### 3.2 Structure des secrets KV v2

1. **Secrets internes (`secret/backup-proxy/internal`)** :

```bash
vault kv put secret/backup-proxy/internal \
  RESTIC_HTPASSWD="$(cat htpasswd.txt)" \
  DB_BACKUP_KEYS="1:$(openssl rand -hex 32)"
```

2. **Un secret par remote rclone (`secret/backup-proxy/rclone/<remote_name>`)** :

Le secret doit contenir `type` ainsi que les paramètres **natifs rclone**.

> **Convention mots de passe en clair (zéro double-obscurcissement)**
> Stockez les mots de passe dans la clé native rclone correspondante (par ex. `pass` pour WebDAV/SFTP) **en clair**, et **non** pré-obscurcis par `rclone obscure`. Le proxy injecte les remotes via `config/create` / `config/update` avec `opt: { obscure: true, nonInteractive: true }`, ce qui laisse `rclone-rcd` obscurcir la valeur exactement une fois.

Exemples :

```bash
# Cloudflare R2 (S3)
vault kv put secret/backup-proxy/rclone/r2_main \
  type="s3" \
  provider="Cloudflare" \
  access_key_id="..." \
  secret_access_key="..." \
  endpoint="https://<account_id>.r2.cloudflarestorage.com"

# Remote OAuth2 (Google Drive / OneDrive / Dropbox)
vault kv put secret/backup-proxy/rclone/gdrive_main \
  type="drive" \
  client_id="..." \
  client_secret="..." \
  token='{"access_token":"...","refresh_token":"...","expiry":"2026-12-31T23:59:59Z"}'
```

### 3.3 Cycle de vie du token Vault et synchronisation OAuth2 CAS

- **Authentification** : JWT du `ServiceAccount` (`vault.sa_token_path`), renouvellement proactif à **70 % du TTL** et ré-authentification automatique sur `403`.
- **Démarrage et `admin reload`** : pour un remote déjà présent dans `rclone.conf`, `restic-proxy` compare le champ `expiry` du JSON `token` local avec celui de Vault :
  - Si le token local est **strictement plus récent**, il le pousse vers Vault au lieu de l'écraser.
  - Utilisez `restic-proxy admin reload --force-vault` pour forcer le retour à la valeur stockée dans Vault (ex. après réparation manuelle).
- **Write-Back CAS en continu** : le watcher `notify` surveille le répertoire de `rclone.conf` (lecture seule, debounce `token_sync_debounce_ms` = `500 ms`, polling de secours `token_sync_poll_secs` = `30 s`, flush synchrone de 10 s au `SIGTERM`). Les mises à jour utilisent **`PATCH` (`application/merge-patch+json`) + `CAS`** avec boucle *read-merge-retry* (jusqu'à `6` tentatives).

---

## 4. Déploiement

### Option A — Helm (`bjw-s/app-template`)

Utilisez [deploy/helm/values.yaml](../restic-multicloud-proxy/deploy/helm/values.yaml) (adaptez `image.repository` / `image.tag` et le `configMap` nommé `config`) :

```bash
helm upgrade --install backup-proxy bjw-s/app-template \
  --namespace backups \
  -f restic-multicloud-proxy/deploy/helm/values.yaml
```

Ce fichier active également le `ServiceMonitor` sur le port `metrics` (`:9090/metrics`, intervalle `30s`).

### Option B — Manifestes Kubernetes autonomes

Le fichier [deploy/k8s/deployment.yaml](../restic-multicloud-proxy/deploy/k8s/deployment.yaml) crée `ServiceAccount`, `PersistentVolumeClaim` (`5Gi`), `Deployment` et `Service` :

```bash
kubectl apply -f restic-multicloud-proxy/deploy/k8s/deployment.yaml
```

---

## 5. `NetworkPolicy` et `PrometheusRule`

```bash
kubectl apply -f restic-multicloud-proxy/deploy/k8s/network-policy.yaml
kubectl apply -f restic-multicloud-proxy/deploy/k8s/prometheus-rule.yaml
```

Règles de [network-policy.yaml](../restic-multicloud-proxy/deploy/k8s/network-policy.yaml) :
- **Ingress `:8080`** : namespaces portant le label `backup-client: "allowed"`.
- **Ingress `:9090`** : namespace `monitoring` (`kubernetes.io/metadata.name: monitoring`).
- **Egress** :
  - DNS UDP/TCP `:53` vers `kube-system`.
  - Vault TCP `:8200` vers le namespace `vault`.
  - Internet (`0.0.0.0/0` hors RFC1918 `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`) sur les ports TCP `443`, `22`, `23` et `7777`.

N'oubliez pas de labelliser vos namespaces clients :

```bash
kubectl label namespace apps backup-client=allowed
```

Les 9 alertes de [prometheus-rule.yaml](../restic-multicloud-proxy/deploy/k8s/prometheus-rule.yaml) sont détaillées dans [operations.md](./operations.md#5-runbook-des-alertes-prometheus).

---

## 6. Vérifications post-déploiement

```bash
# 1. Pod prêt (2/2 conteneurs Ready : rclone-rcd + app)
kubectl -n backups rollout status deploy/backup-proxy
kubectl -n backups get pods -l app.kubernetes.io/instance=backup-proxy

# 2. Statut interne via la CLI embarquée (compatible distroless)
kubectl -n backups exec deploy/backup-proxy -c app -- /usr/local/bin/restic-proxy admin status

# 3. Vérifier les sondes et métriques via port-forward
kubectl -n backups port-forward svc/backup-proxy 9090:9090 &
curl -fsS http://127.0.0.1:9090/healthz
curl -fsS http://127.0.0.1:9090/readyz
curl -fsS http://127.0.0.1:9090/metrics | grep '^backup_proxy_'
```

Si `/readyz` retourne `200`, `sidecar_unavailable` est à `false` et vos comptes sont `ACTIVE` dans `admin status`, vous pouvez initialiser vos dépôts (`restic init`) et pousser votre inventaire (`restic-proxy admin push-inventory /chemin/vers/targets.toml`).

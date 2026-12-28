use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, bail};
use futures_util::future::join_all;
use serde::Serialize;
use tokio::process::Command;
use tokio::sync::Semaphore;

use crate::recovery::inventory::{TargetSpec, TargetsInventory};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreMode {
    Dr,
    Swap { timestamp: String },
}

#[derive(Debug, Clone, Default)]
pub struct StorageClassResolver {
    pub override_all: Option<String>,
    pub map: BTreeMap<String, String>,
}

impl StorageClassResolver {
    pub fn resolve(&self, original: &str) -> String {
        if let Some(ref ov) = self.override_all
            && !ov.trim().is_empty()
        {
            return ov.clone();
        }
        if let Some(mapped) = self.map.get(original) {
            return mapped.clone();
        }
        original.to_owned()
    }
}

pub fn parse_kv_pairs(specs: &[String]) -> anyhow::Result<BTreeMap<String, String>> {
    let mut map = BTreeMap::new();
    for s in specs {
        let (k, v) = s
            .split_once('=')
            .with_context(|| format!("expected KEY=VALUE mapping, got '{s}'"))?;
        let k = k.trim();
        let v = v.trim();
        if k.is_empty() || v.is_empty() {
            bail!("invalid empty key or value in mapping '{s}'");
        }
        map.insert(k.to_owned(), v.to_owned());
    }
    Ok(map)
}

#[derive(Debug, Clone)]
pub struct K8sRestoreOptions {
    pub mode: RestoreMode,
    pub sc_resolver: StorageClassResolver,
    pub restic_repo_base: String,
    pub restic_image: String,
    pub target_filter: Option<String>,
    pub restic_secret_name: String,
}

fn pvc_name_for_mode(base: &str, mode: &RestoreMode) -> String {
    match mode {
        RestoreMode::Dr => base.to_owned(),
        RestoreMode::Swap { timestamp } => format!("{base}-restored-{timestamp}"),
    }
}

/// Generates priority-ordered Kubernetes `PersistentVolumeClaim` and ephemeral restore `Job` manifests.
/// Restore Jobs run with `runAsUser: 0`, NO `fsGroup`, and only `CHOWN`/`FOWNER`/`DAC_OVERRIDE` capabilities
/// to preserve original POSIX UID/GID ownership.
pub fn generate_k8s_restore_manifests(
    inventory: &TargetsInventory,
    opts: &K8sRestoreOptions,
) -> anyhow::Result<String> {
    let base_url = opts.restic_repo_base.trim_end_matches('/');
    let mut docs: Vec<String> = Vec::new();

    for target in inventory.sorted_targets() {
        if let Some(ref f) = opts.target_filter
            && target.id != *f
        {
            continue;
        }
        let Some(ref k8s) = target.k8s else {
            continue;
        };

        let pvc_name = pvc_name_for_mode(&k8s.pvc_name, &opts.mode);
        let storage_class = opts.sc_resolver.resolve(&k8s.storage_class);
        let job_name = format!("restore-{}", target.id);
        let repo_url = format!("rest:{base_url}/{}/", target.repo);

        let chown_cmd = match (k8s.mount_uid, k8s.mount_gid) {
            (Some(uid), Some(gid)) => format!(" && chown -R {uid}:{gid} /restore"),
            (Some(uid), None) => format!(" && chown -R {uid} /restore"),
            _ => String::new(),
        };

        let pvc_yaml = format!(
            "apiVersion: v1\n\
kind: PersistentVolumeClaim\n\
metadata:\n\
  name: {pvc_name}\n\
  namespace: {ns}\n\
  labels:\n\
    app.kubernetes.io/part-of: restic-multicloud-proxy\n\
    backup-proxy/target: {tid}\n\
    backup-proxy/priority: \"{prio}\"\n\
spec:\n\
  accessModes:\n\
    - {access_mode}\n\
  storageClassName: {storage_class}\n\
  resources:\n\
    requests:\n\
      storage: {size}\n",
            ns = k8s.namespace,
            tid = target.id,
            prio = target.priority,
            access_mode = k8s.access_mode,
            size = k8s.size,
        );

        let job_yaml = format!(
            "apiVersion: batch/v1\n\
kind: Job\n\
metadata:\n\
  name: {job_name}\n\
  namespace: {ns}\n\
  labels:\n\
    app.kubernetes.io/part-of: restic-multicloud-proxy\n\
    backup-proxy/target: {tid}\n\
    backup-proxy/priority: \"{prio}\"\n\
spec:\n\
  backoffLimit: 2\n\
  template:\n\
    metadata:\n\
      labels:\n\
        backup-proxy/target: {tid}\n\
    spec:\n\
      restartPolicy: OnFailure\n\
      containers:\n\
        - name: restic-restore\n\
          image: {image}\n\
          command: [\"sh\", \"-c\", \"restic restore latest --tag target:{tid} --target /restore --verify{chown_cmd}\"]\n\
          env:\n\
            - name: RESTIC_REPOSITORY\n\
              value: \"{repo_url}\"\n\
          envFrom:\n\
            - secretRef:\n\
                name: {secret_name}\n\
          securityContext:\n\
            runAsUser: 0\n\
            allowPrivilegeEscalation: false\n\
            capabilities:\n\
              drop:\n\
                - ALL\n\
              add:\n\
                - CHOWN\n\
                - FOWNER\n\
                - DAC_OVERRIDE\n\
          volumeMounts:\n\
            - name: restore-volume\n\
              mountPath: /restore\n\
      volumes:\n\
        - name: restore-volume\n\
          persistentVolumeClaim:\n\
            claimName: {pvc_name}\n",
            ns = k8s.namespace,
            tid = target.id,
            prio = target.priority,
            image = opts.restic_image,
            secret_name = opts.restic_secret_name,
        );

        docs.push(pvc_yaml);
        docs.push(job_yaml);
    }

    Ok(docs.join("---\n"))
}

#[derive(Debug, Clone)]
pub struct StandaloneRestoreOptions {
    pub repo_base_url: String,
    pub path_map: BTreeMap<String, PathBuf>,
    pub target_filter: Option<String>,
    pub max_parallel_restores: usize,
    pub restic_bin: String,
    pub restic_cache_dir: Option<PathBuf>,
    pub dry_run: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct TargetRestoreResult {
    pub target_id: String,
    pub priority: u32,
    pub repo: String,
    pub dest_path: String,
    pub status: String,
    pub error: Option<String>,
}

fn resolve_dest_path(target: &TargetSpec, path_map: &BTreeMap<String, PathBuf>) -> Option<PathBuf> {
    if let Some(p) = path_map.get(&target.id) {
        return Some(p.clone());
    }
    target.standalone.as_ref().map(|s| s.default_path.clone())
}

/// Executes standalone disk restores ordered by `(priority ASC, id ASC)` and strictly bounded
/// by `Semaphore(opts.max_parallel_restores.max(1))`.
pub async fn run_standalone_restore(
    inventory: &TargetsInventory,
    opts: &StandaloneRestoreOptions,
) -> anyhow::Result<Vec<TargetRestoreResult>> {
    let base_url = opts.repo_base_url.trim_end_matches('/');
    let sem = Arc::new(Semaphore::new(opts.max_parallel_restores.max(1)));
    let mut jobs: Vec<(TargetSpec, PathBuf)> = Vec::new();

    for t in inventory.sorted_targets() {
        if let Some(ref f) = opts.target_filter
            && t.id != *f
        {
            continue;
        }
        let dest = resolve_dest_path(t, &opts.path_map)
            .with_context(|| format!("no destination path configured for target '{}'", t.id))?;
        jobs.push((t.clone(), dest));
    }

    let futs = jobs.into_iter().map(|(target, dest)| {
        let sem = Arc::clone(&sem);
        let base_url = base_url.to_owned();
        let restic_bin = opts.restic_bin.clone();
        let cache_dir = opts.restic_cache_dir.clone();
        let dry_run = opts.dry_run;
        async move {
            let Ok(_permit) = sem.acquire_owned().await else {
                return TargetRestoreResult {
                    target_id: target.id,
                    priority: target.priority,
                    repo: target.repo,
                    dest_path: dest.display().to_string(),
                    status: "failed".to_owned(),
                    error: Some("semaphore closed".to_owned()),
                };
            };

            if dry_run {
                return TargetRestoreResult {
                    target_id: target.id,
                    priority: target.priority,
                    repo: target.repo,
                    dest_path: dest.display().to_string(),
                    status: "dry_run".to_owned(),
                    error: None,
                };
            }

            if let Err(e) = tokio::fs::create_dir_all(&dest).await {
                return TargetRestoreResult {
                    target_id: target.id,
                    priority: target.priority,
                    repo: target.repo,
                    dest_path: dest.display().to_string(),
                    status: "failed".to_owned(),
                    error: Some(format!("create dest dir: {e}")),
                };
            }

            let repo_url = format!("rest:{base_url}/{}/", target.repo);
            let mut cmd = Command::new(&restic_bin);
            cmd.arg("-r")
                .arg(&repo_url)
                .arg("restore")
                .arg("latest")
                .arg("--tag")
                .arg(format!("target:{}", target.id))
                .arg("--target")
                .arg(&dest)
                .arg("--verify");
            if let Some(ref cdir) = cache_dir {
                cmd.arg("--cache-dir").arg(cdir);
            }

            match cmd.output().await {
                Ok(out) if out.status.success() => TargetRestoreResult {
                    target_id: target.id,
                    priority: target.priority,
                    repo: target.repo,
                    dest_path: dest.display().to_string(),
                    status: "ok".to_owned(),
                    error: None,
                },
                Ok(out) => {
                    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
                    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
                    let msg = if stderr.is_empty() { stdout } else { stderr };
                    TargetRestoreResult {
                        target_id: target.id,
                        priority: target.priority,
                        repo: target.repo,
                        dest_path: dest.display().to_string(),
                        status: "failed".to_owned(),
                        error: Some(format!("restic exited with {}: {msg}", out.status)),
                    }
                }
                Err(e) => TargetRestoreResult {
                    target_id: target.id,
                    priority: target.priority,
                    repo: target.repo,
                    dest_path: dest.display().to_string(),
                    status: "failed".to_owned(),
                    error: Some(format!("spawn {restic_bin}: {e}")),
                },
            }
        }
    });

    Ok(join_all(futs).await)
}

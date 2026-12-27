use std::cmp::Reverse;
use std::collections::{BTreeMap, HashSet};

use thiserror::Error;

use crate::db::sqlite::{CandidateAccountRow, RepoRow};
use crate::engine::codec::{ShardRole, compute_shard_size};

#[derive(Debug, Error)]
pub enum PlacementError {
    #[error("insufficient capacity: {0}")]
    InsufficientCapacity(String),
    #[error("invalid policy: {0}")]
    InvalidPolicy(String),
}

#[derive(Debug, Clone)]
pub struct ShardPlacement {
    pub shard_index: usize,
    pub role: ShardRole,
    pub account: CandidateAccountRow,
}

#[derive(Debug, Clone)]
pub struct PlacementPlan {
    pub storage_mode: &'static str,
    pub used_fallback_rs: bool,
    pub rs_k: usize,
    pub rs_m: usize,
    pub shard_size: u64,
    pub targets: Vec<ShardPlacement>,
}

pub fn metadata_remote_path(repo_id: &str, file_type: &str, object_name: &str) -> String {
    format!("{repo_id}/meta/{file_type}/{object_name}")
}

pub fn shard_remote_path(
    repo_id: &str,
    object_name: &str,
    k: usize,
    m: usize,
    shard_index: usize,
    object_size: u64,
    shard_sha256: &str,
) -> String {
    let prefix = if object_name.len() >= 2 { &object_name[..2] } else { object_name };
    format!("{repo_id}/shards/{prefix}/{object_name}.k{k}_m{m}_s{shard_index}_sz{object_size}.{shard_sha256}")
}

pub fn effective_free_bytes(candidate: &CandidateAccountRow, is_metadata: bool) -> i64 {
    let reserve = if !is_metadata && candidate.tier == "A" {
        let ratio = candidate.tier_a_meta_reserve.clamp(0.0, 1.0);
        ((candidate.quota_total_bytes.max(0) as f64) * ratio).ceil() as i64
    } else {
        0
    };
    let local_free = candidate
        .quota_total_bytes
        .saturating_sub(candidate.managed_used_bytes)
        .saturating_sub(candidate.quota_reserved_bytes)
        .saturating_sub(reserve)
        .max(0);
    if let Some(rf) = candidate.remote_free_bytes {
        local_free.min(rf.saturating_sub(reserve).max(0))
    } else {
        local_free
    }
}

fn free_ratio(c: &CandidateAccountRow, free: i64) -> f64 {
    if c.quota_total_bytes <= 0 {
        0.0
    } else {
        (free as f64) / (c.quota_total_bytes as f64)
    }
}

/// Selects at most one eligible account per `provider_id` (strict Failure Domain),
/// sorted by descending `(free_ratio, effective_free_bytes)` with deterministic `provider_id` tie-breaker.
fn select_provider_reps(
    candidates: &[CandidateAccountRow],
    required_bytes: i64,
    is_metadata: bool,
) -> Vec<(CandidateAccountRow, i64)> {
    let mut best_by_provider: BTreeMap<&str, (CandidateAccountRow, i64)> = BTreeMap::new();
    for c in candidates {
        let free = effective_free_bytes(c, is_metadata);
        if free < required_bytes {
            continue;
        }
        if let Some(max_sz) = c.max_file_size_bytes && required_bytes > max_sz {
            continue;
        }
        let ratio = free_ratio(c, free);
        let replace = match best_by_provider.get(c.provider_id.as_str()) {
            None => true,
            Some((cur, cur_free)) => {
                let cur_ratio = free_ratio(cur, *cur_free);
                (ratio, free, Reverse(c.id.as_str()))
                    .partial_cmp(&(cur_ratio, *cur_free, Reverse(cur.id.as_str())))
                    .is_some_and(|o| o.is_gt())
            }
        };
        if replace {
            best_by_provider.insert(c.provider_id.as_str(), (c.clone(), free));
        }
    }
    let mut reps: Vec<(CandidateAccountRow, i64)> = best_by_provider.into_values().collect();
    reps.sort_by(|(a, af), (b, bf)| {
        let ar = free_ratio(a, *af);
        let br = free_ratio(b, *bf);
        br.total_cmp(&ar)
            .then_with(|| bf.cmp(af))
            .then_with(|| a.provider_id.cmp(&b.provider_id))
    });
    reps
}

pub fn plan_metadata_placement(
    object_size: u64,
    candidates: &[CandidateAccountRow],
) -> Result<PlacementPlan, PlacementError> {
    let req = i64::try_from(object_size).map_err(|_| PlacementError::InvalidPolicy("object size overflow".to_owned()))?;
    let reps = select_provider_reps(candidates, req, true);
    let has_any_tier_a = candidates.iter().any(|c| c.tier == "A");

    let selected: Vec<CandidateAccountRow> = if has_any_tier_a {
        reps.into_iter().filter(|(c, _)| c.tier == "A").map(|(c, _)| c).collect()
    } else {
        reps.into_iter().filter(|(c, _)| c.tier == "B").take(2).map(|(c, _)| c).collect()
    };

    if selected.is_empty() {
        return Err(PlacementError::InsufficientCapacity(
            "no eligible provider for metadata mirror".to_owned(),
        ));
    }

    let targets = selected
        .into_iter()
        .enumerate()
        .map(|(i, account)| ShardPlacement { shard_index: i, role: ShardRole::Replica, account })
        .collect();

    Ok(PlacementPlan {
        storage_mode: "MIRROR",
        used_fallback_rs: false,
        rs_k: 1,
        rs_m: 0,
        shard_size: object_size,
        targets,
    })
}

pub fn plan_data_placement(
    repo: &RepoRow,
    object_size: u64,
    candidates: &[CandidateAccountRow],
) -> Result<PlacementPlan, PlacementError> {
    match repo.policy_mode.as_str() {
        "TIER_A_MIRROR" => {
            let req = i64::try_from(object_size)
                .map_err(|_| PlacementError::InvalidPolicy("object size overflow".to_owned()))?;
            let reps = select_provider_reps(candidates, req, false);
            let tier_a: Vec<CandidateAccountRow> = reps.into_iter().filter(|(c, _)| c.tier == "A").map(|(c, _)| c).collect();
            if tier_a.is_empty() {
                return Err(PlacementError::InsufficientCapacity(format!(
                    "repo '{}': no eligible Tier A provider for TIER_A_MIRROR",
                    repo.id
                )));
            }
            let targets = tier_a
                .into_iter()
                .enumerate()
                .map(|(i, account)| ShardPlacement { shard_index: i, role: ShardRole::Replica, account })
                .collect();
            Ok(PlacementPlan {
                storage_mode: "MIRROR",
                used_fallback_rs: false,
                rs_k: 1,
                rs_m: 0,
                shard_size: object_size,
                targets,
            })
        }
        "HYBRID_RS" | "TIER_B_RS" => {
            let k = usize::try_from(repo.primary_rs_k)
                .map_err(|_| PlacementError::InvalidPolicy("invalid primary_rs_k".to_owned()))?;
            let m = usize::try_from(repo.primary_rs_m)
                .map_err(|_| PlacementError::InvalidPolicy("invalid primary_rs_m".to_owned()))?;
            let min_a = usize::try_from(repo.primary_min_tier_a.max(0))
                .map_err(|_| PlacementError::InvalidPolicy("invalid primary_min_tier_a".to_owned()))?;
            let prefer_parity_a = repo.prefer_parity_on_tier_a != 0;

            match try_rs_placement(&repo.policy_mode, object_size, candidates, k, m, min_a, prefer_parity_a, false) {
                Ok(plan) => Ok(plan),
                Err(primary_err) => {
                    if let (Some(fk), Some(fm)) = (repo.fallback_rs_k, repo.fallback_rs_m) {
                        let fk = usize::try_from(fk)
                            .map_err(|_| PlacementError::InvalidPolicy("invalid fallback_rs_k".to_owned()))?;
                        let fm = usize::try_from(fm)
                            .map_err(|_| PlacementError::InvalidPolicy("invalid fallback_rs_m".to_owned()))?;
                        let fmin_a = usize::try_from(repo.fallback_min_tier_a.max(0))
                            .map_err(|_| PlacementError::InvalidPolicy("invalid fallback_min_tier_a".to_owned()))?;
                        try_rs_placement(&repo.policy_mode, object_size, candidates, fk, fm, fmin_a, false, true)
                    } else {
                        Err(primary_err)
                    }
                }
            }
        }
        other => Err(PlacementError::InvalidPolicy(format!("unknown policy_mode '{other}'"))),
    }
}

#[allow(clippy::too_many_arguments)]
fn try_rs_placement(
    policy_mode: &str,
    object_size: u64,
    candidates: &[CandidateAccountRow],
    k: usize,
    m: usize,
    min_tier_a: usize,
    prefer_parity_on_tier_a: bool,
    used_fallback_rs: bool,
) -> Result<PlacementPlan, PlacementError> {
    let shard_size = compute_shard_size(object_size, k)
        .map_err(|e| PlacementError::InvalidPolicy(e.to_string()))?;
    let shard_size_u64 = shard_size as u64;
    let shard_size_i64 = i64::try_from(shard_size)
        .map_err(|_| PlacementError::InvalidPolicy("shard size overflow".to_owned()))?;

    let reps = select_provider_reps(candidates, shard_size_i64, false);
    let mut tier_a: Vec<CandidateAccountRow> = Vec::new();
    let mut tier_b: Vec<CandidateAccountRow> = Vec::new();
    for (c, _) in reps {
        if c.tier == "A" {
            tier_a.push(c);
        } else {
            tier_b.push(c);
        }
    }

    let total_needed = k + m;
    if tier_a.len() + tier_b.len() < total_needed {
        return Err(PlacementError::InsufficientCapacity(format!(
            "need {total_needed} distinct providers, found {} (A={}, B={})",
            tier_a.len() + tier_b.len(),
            tier_a.len(),
            tier_b.len()
        )));
    }
    if tier_a.len() < min_tier_a {
        return Err(PlacementError::InsufficientCapacity(format!(
            "need >= {min_tier_a} Tier A providers, found {}",
            tier_a.len()
        )));
    }

    let mut data_slots: Vec<Option<CandidateAccountRow>> = vec![None; k];
    let mut parity_slots: Vec<Option<CandidateAccountRow>> = vec![None; m];
    let mut a_iter = tier_a.into_iter();
    let mut b_iter = tier_b.into_iter();

    let tier_b_first = (policy_mode == "TIER_B_RS" && min_tier_a == 0)
        || (!prefer_parity_on_tier_a && min_tier_a == 0);

    if tier_b_first {
        for slot in &mut data_slots {
            *slot = b_iter.next().or_else(|| a_iter.next());
        }
        for slot in &mut parity_slots {
            *slot = b_iter.next().or_else(|| a_iter.next());
        }
    } else if prefer_parity_on_tier_a {
        let mut parity_from_a = 0usize;
        for slot in &mut parity_slots {
            if let Some(a) = a_iter.next() {
                *slot = Some(a);
                parity_from_a += 1;
            }
        }
        let mut extra_a = min_tier_a.saturating_sub(parity_from_a);
        for slot in &mut data_slots {
            if extra_a > 0 && let Some(a) = a_iter.next() {
                *slot = Some(a);
                extra_a -= 1;
            }
        }
        for slot in &mut data_slots {
            if slot.is_none() {
                *slot = b_iter.next().or_else(|| a_iter.next());
            }
        }
        for slot in &mut parity_slots {
            if slot.is_none() {
                *slot = b_iter.next().or_else(|| a_iter.next());
            }
        }
    } else {
        let mut remaining_a = min_tier_a;
        for slot in &mut data_slots {
            if remaining_a > 0 && let Some(a) = a_iter.next() {
                *slot = Some(a);
                remaining_a -= 1;
            }
        }
        for slot in &mut parity_slots {
            if remaining_a > 0 && let Some(a) = a_iter.next() {
                *slot = Some(a);
                remaining_a -= 1;
            }
        }
        for slot in &mut data_slots {
            if slot.is_none() {
                *slot = b_iter.next().or_else(|| a_iter.next());
            }
        }
        for slot in &mut parity_slots {
            if slot.is_none() {
                *slot = b_iter.next().or_else(|| a_iter.next());
            }
        }
    }

    let mut targets = Vec::with_capacity(total_needed);
    let mut seen_providers = HashSet::with_capacity(total_needed);
    let mut tier_a_count = 0usize;

    for (i, slot) in data_slots.into_iter().enumerate() {
        let account = slot.ok_or_else(|| PlacementError::InsufficientCapacity("failed to assign data shard".to_owned()))?;
        if !seen_providers.insert(account.provider_id.clone()) {
            return Err(PlacementError::InvalidPolicy("duplicate provider assigned".to_owned()));
        }
        if account.tier == "A" { tier_a_count += 1; }
        targets.push(ShardPlacement { shard_index: i, role: ShardRole::Data, account });
    }
    for (j, slot) in parity_slots.into_iter().enumerate() {
        let account = slot.ok_or_else(|| PlacementError::InsufficientCapacity("failed to assign parity shard".to_owned()))?;
        if !seen_providers.insert(account.provider_id.clone()) {
            return Err(PlacementError::InvalidPolicy("duplicate provider assigned".to_owned()));
        }
        if account.tier == "A" { tier_a_count += 1; }
        targets.push(ShardPlacement { shard_index: k + j, role: ShardRole::Parity, account });
    }

    if tier_a_count < min_tier_a {
        return Err(PlacementError::InsufficientCapacity(format!(
            "assigned only {tier_a_count} Tier A providers, need {min_tier_a}"
        )));
    }

    Ok(PlacementPlan {
        storage_mode: "RS",
        used_fallback_rs,
        rs_k: k,
        rs_m: m,
        shard_size: shard_size_u64,
        targets,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn acct(id: &str, provider: &str, tier: &str, total: i64, used: i64, reserve: f64) -> CandidateAccountRow {
        CandidateAccountRow {
            id: id.to_owned(),
            provider_id: provider.to_owned(),
            tier: tier.to_owned(),
            rclone_remote: id.to_owned(),
            rclone_base_path: "proxy".to_owned(),
            quota_total_bytes: total,
            managed_used_bytes: used,
            remote_free_bytes: None,
            quota_reserved_bytes: 0,
            max_file_size_bytes: None,
            tier_a_meta_reserve: reserve,
        }
    }

    fn hybrid_repo() -> RepoRow {
        RepoRow {
            id: "critical".to_owned(),
            policy_mode: "HYBRID_RS".to_owned(),
            append_only: 1,
            primary_rs_k: 4,
            primary_rs_m: 2,
            primary_min_tier_a: 2,
            prefer_parity_on_tier_a: 1,
            fallback_rs_k: Some(3),
            fallback_rs_m: Some(3),
            fallback_min_tier_a: 0,
        }
    }

    #[test]
    fn enforces_strict_failure_domain_across_subaccounts() {
        let candidates = vec![
            acct("a1", "pa1", "A", 10_000, 0, 0.2),
            acct("a2", "pa2", "A", 10_000, 0, 0.2),
            acct("b1-1", "pb1", "B", 10_000, 0, 0.0),
            acct("b1-2", "pb1", "B", 20_000, 0, 0.0),
            acct("b2", "pb2", "B", 10_000, 0, 0.0),
            acct("b3", "pb3", "B", 10_000, 0, 0.0),
        ];
        // Only 5 distinct providers (pa1, pa2, pb1, pb2, pb3), even though 6 accounts exist!
        let repo = RepoRow { fallback_rs_k: None, fallback_rs_m: None, ..hybrid_repo() };
        assert!(plan_data_placement(&repo, 1000, &candidates).is_err());

        let mut with_pb4 = candidates;
        with_pb4.push(acct("b4", "pb4", "B", 10_000, 0, 0.0));
        let plan = plan_data_placement(&repo, 1000, &with_pb4).unwrap();
        assert_eq!(plan.targets.len(), 6);
        let unique: HashSet<_> = plan.targets.iter().map(|t| t.account.provider_id.as_str()).collect();
        assert_eq!(unique.len(), 6);
        // Parity on Tier A, Data on Tier B
        for t in &plan.targets {
            match t.role {
                ShardRole::Data => assert_eq!(t.account.tier, "B"),
                ShardRole::Parity => assert_eq!(t.account.tier, "A"),
                ShardRole::Replica => panic!("unexpected replica"),
            }
        }
        // Best pb1 subaccount (b1-2 with more free space) chosen
        assert!(plan.targets.iter().any(|t| t.account.id == "b1-2"));
    }

    #[test]
    fn protects_tier_a_meta_reserve_and_activates_fallback_rs() {
        let mut candidates = vec![
            acct("a1", "pa1", "A", 1000, 810, 0.20), // data free = 1000 - 810 - 200 = 0, meta free = 190
            acct("a2", "pa2", "A", 1000, 810, 0.20),
        ];
        for i in 1..=6 {
            candidates.push(acct(&format!("b{i}"), &format!("pb{i}"), "B", 10_000, 0, 0.0));
        }
        // Metadata still fits inside Tier A reserve
        let meta = plan_metadata_placement(150, &candidates).unwrap();
        assert_eq!(meta.storage_mode, "MIRROR");
        assert_eq!(meta.targets.len(), 2);

        // Data cannot use Tier A parity reserve -> falls back to 3+3 Tier B RS
        let data = plan_data_placement(&hybrid_repo(), 1000, &candidates).unwrap();
        assert_eq!(data.storage_mode, "RS");
        assert!(data.used_fallback_rs);
        assert_eq!((data.rs_k, data.rs_m), (3, 3));
        assert!(data.targets.iter().all(|t| t.account.tier == "B"));
    }

    #[test]
    fn supports_tier_b_rs_and_tier_a_mirror_and_naming() {
        let candidates = vec![
            acct("a1", "pa1", "A", 10_000, 0, 0.15),
            acct("a2", "pa2", "A", 10_000, 0, 0.15),
            acct("b1", "pb1", "B", 10_000, 0, 0.0),
            acct("b2", "pb2", "B", 10_000, 0, 0.0),
            acct("b3", "pb3", "B", 10_000, 0, 0.0),
            acct("b4", "pb4", "B", 10_000, 0, 0.0),
            acct("b5", "pb5", "B", 10_000, 0, 0.0),
        ];
        let bulk = RepoRow {
            id: "bulk".to_owned(),
            policy_mode: "TIER_B_RS".to_owned(),
            append_only: 0,
            primary_rs_k: 4,
            primary_rs_m: 3,
            primary_min_tier_a: 0,
            prefer_parity_on_tier_a: 0,
            fallback_rs_k: None,
            fallback_rs_m: None,
            fallback_min_tier_a: 0,
        };
        let plan = plan_data_placement(&bulk, 1000, &candidates).unwrap();
        assert!(!plan.used_fallback_rs);
        assert_eq!(plan.targets.len(), 7);
        assert_eq!(plan.targets.iter().take(4).filter(|t| t.account.tier == "B").count(), 4);

        let mirror_repo = RepoRow {
            policy_mode: "TIER_A_MIRROR".to_owned(),
            primary_rs_k: 1,
            primary_rs_m: 0,
            primary_min_tier_a: 1,
            ..bulk
        };
        let mplan = plan_data_placement(&mirror_repo, 1000, &candidates).unwrap();
        assert_eq!(mplan.storage_mode, "MIRROR");
        assert_eq!(mplan.targets.len(), 2);
        assert!(mplan.targets.iter().all(|t| t.role == ShardRole::Replica && t.account.tier == "A"));

        assert_eq!(
            metadata_remote_path("critical", "snapshots", "abc123"),
            "critical/meta/snapshots/abc123"
        );
        assert_eq!(
            shard_remote_path("critical", "deadbeef01", 4, 2, 5, 2001, "cafebabe"),
            "critical/shards/de/deadbeef01.k4_m2_s5_sz2001.cafebabe"
        );
    }
}

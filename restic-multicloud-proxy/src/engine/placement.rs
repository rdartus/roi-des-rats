use std::cmp::Reverse;
use std::collections::{BTreeMap, HashSet};

use thiserror::Error;

use crate::db::sqlite::{CandidateAccountRow, RepoRow};
use crate::engine::codec::{ShardRole, compute_shard_size};
use crate::engine::quotas::{QuotaPolicy, is_write_hard_blocked, max_quota_ratio};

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
        local_free.min(
            rf.saturating_sub(candidate.quota_reserved_bytes)
                .saturating_sub(reserve)
                .max(0),
        )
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

pub fn score_account(c: &CandidateAccountRow, free: i64, required_bytes: i64) -> f64 {
    let space_score = free_ratio(c, free).clamp(0.0, 1.0);
    let quota_margin_score = (1.0 - max_quota_ratio(c, required_bytes, 0)).clamp(0.0, 1.0);
    let health_score = 1.0 / (1.0 + c.consecutive_errors.max(0) as f64);
    0.50 * space_score + 0.30 * quota_margin_score + 0.20 * health_score
}

/// Selects at most one eligible account per `provider_id` (strict Failure Domain),
/// excluding hard-quota-blocked accounts, deprioritizing accounts at/above `soft_limit_ratio`,
/// and sorting by descending `(score, effective_free_bytes)` with deterministic tie-breakers.
fn select_provider_reps(
    candidates: &[CandidateAccountRow],
    required_bytes: i64,
    is_metadata: bool,
    policy: &QuotaPolicy,
) -> Vec<(CandidateAccountRow, i64, bool, f64)> {
    let mut best_by_provider: BTreeMap<&str, (CandidateAccountRow, i64, bool, f64)> = BTreeMap::new();
    for c in candidates {
        let free = effective_free_bytes(c, is_metadata);
        if free < required_bytes {
            continue;
        }
        if let Some(max_sz) = c.max_file_size_bytes && required_bytes > max_sz {
            continue;
        }
        if is_write_hard_blocked(c, required_bytes, policy) {
            continue;
        }
        let above_soft = max_quota_ratio(c, required_bytes, 0) >= policy.soft_limit_ratio;
        let score = score_account(c, free, required_bytes);
        let replace = match best_by_provider.get(c.provider_id.as_str()) {
            None => true,
            Some((cur, cur_free, cur_soft, cur_score)) => {
                (!above_soft, score, free, Reverse(c.id.as_str()))
                    .partial_cmp(&(!*cur_soft, *cur_score, *cur_free, Reverse(cur.id.as_str())))
                    .is_some_and(|o| o.is_gt())
            }
        };
        if replace {
            best_by_provider.insert(c.provider_id.as_str(), (c.clone(), free, above_soft, score));
        }
    }
    let mut reps: Vec<(CandidateAccountRow, i64, bool, f64)> = best_by_provider.into_values().collect();
    reps.sort_by(|(a, af, a_soft, a_score), (b, bf, b_soft, b_score)| {
        a_soft
            .cmp(b_soft)
            .then_with(|| b_score.total_cmp(a_score))
            .then_with(|| bf.cmp(af))
            .then_with(|| a.provider_id.cmp(&b.provider_id))
            .then_with(|| a.id.cmp(&b.id))
    });
    reps
}

/// Picks the best replacement account on upload failure or healing, strictly respecting Failure Domains
/// (`blocked_provider_ids`), quota soft/hard thresholds, and optional tier preference/requirement.
#[allow(clippy::too_many_arguments)]
pub fn pick_failover_account(
    candidates: &[CandidateAccountRow],
    blocked_provider_ids: &HashSet<String>,
    excluded_account_ids: &HashSet<String>,
    required_bytes: i64,
    prefer_tier: Option<&str>,
    require_tier: Option<&str>,
    is_metadata: bool,
    policy: &QuotaPolicy,
) -> Option<CandidateAccountRow> {
    let filtered: Vec<CandidateAccountRow> = candidates
        .iter()
        .filter(|c| !blocked_provider_ids.contains(&c.provider_id))
        .filter(|c| !excluded_account_ids.contains(&c.id))
        .filter(|c| require_tier.is_none_or(|t| c.tier == t))
        .cloned()
        .collect();
    let reps = select_provider_reps(&filtered, required_bytes, is_metadata, policy);
    if let Some(pref) = prefer_tier
        && let Some((acct, _, _, _)) = reps.iter().find(|(c, _, _, _)| c.tier == pref)
    {
        return Some(acct.clone());
    }
    reps.into_iter().next().map(|(c, _, _, _)| c)
}

pub fn plan_metadata_placement(
    object_size: u64,
    candidates: &[CandidateAccountRow],
    policy: &QuotaPolicy,
) -> Result<PlacementPlan, PlacementError> {
    let req = i64::try_from(object_size).map_err(|_| PlacementError::InvalidPolicy("object size overflow".to_owned()))?;
    let reps = select_provider_reps(candidates, req, true, policy);
    let has_any_tier_a = candidates.iter().any(|c| c.tier == "A");

    let selected: Vec<CandidateAccountRow> = if has_any_tier_a {
        reps.into_iter().filter(|(c, _, _, _)| c.tier == "A").map(|(c, _, _, _)| c).collect()
    } else {
        reps.into_iter().filter(|(c, _, _, _)| c.tier == "B").take(2).map(|(c, _, _, _)| c).collect()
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
    policy: &QuotaPolicy,
) -> Result<PlacementPlan, PlacementError> {
    match repo.policy_mode.as_str() {
        "TIER_A_MIRROR" => {
            let req = i64::try_from(object_size)
                .map_err(|_| PlacementError::InvalidPolicy("object size overflow".to_owned()))?;
            let reps = select_provider_reps(candidates, req, false, policy);
            let tier_a: Vec<CandidateAccountRow> = reps.into_iter().filter(|(c, _, _, _)| c.tier == "A").map(|(c, _, _, _)| c).collect();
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

            match try_rs_placement(&repo.policy_mode, object_size, candidates, k, m, min_a, prefer_parity_a, false, policy) {
                Ok(plan) => Ok(plan),
                Err(primary_err) => {
                    if let (Some(fk), Some(fm)) = (repo.fallback_rs_k, repo.fallback_rs_m) {
                        let fk = usize::try_from(fk)
                            .map_err(|_| PlacementError::InvalidPolicy("invalid fallback_rs_k".to_owned()))?;
                        let fm = usize::try_from(fm)
                            .map_err(|_| PlacementError::InvalidPolicy("invalid fallback_rs_m".to_owned()))?;
                        let fmin_a = usize::try_from(repo.fallback_min_tier_a.max(0))
                            .map_err(|_| PlacementError::InvalidPolicy("invalid fallback_min_tier_a".to_owned()))?;
                        try_rs_placement(&repo.policy_mode, object_size, candidates, fk, fm, fmin_a, false, true, policy)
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
    policy: &QuotaPolicy,
) -> Result<PlacementPlan, PlacementError> {
    let shard_size = compute_shard_size(object_size, k)
        .map_err(|e| PlacementError::InvalidPolicy(e.to_string()))?;
    let shard_size_u64 = shard_size as u64;
    let shard_size_i64 = i64::try_from(shard_size)
        .map_err(|_| PlacementError::InvalidPolicy("shard size overflow".to_owned()))?;

    let reps = select_provider_reps(candidates, shard_size_i64, false, policy);
    let mut tier_a: Vec<CandidateAccountRow> = Vec::new();
    let mut tier_b: Vec<CandidateAccountRow> = Vec::new();
    for (c, _, _, _) in reps {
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

    let tier_b_first = (!prefer_parity_on_tier_a || policy_mode == "TIER_B_RS") && min_tier_a == 0;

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
            monthly_egress_bytes: None,
            monthly_ingress_bytes: None,
            rolling_24h_egress_bytes: None,
            monthly_class_a_ops: None,
            monthly_class_b_ops: None,
            quota_reset_day: 1,
            consecutive_errors: 0,
            monthly_bytes_uploaded: 0,
            monthly_bytes_downloaded: 0,
            monthly_ops_class_a: 0,
            monthly_ops_class_b: 0,
            rolling_24h_bytes_downloaded: 0,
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
        let policy = QuotaPolicy::default();
        // Only 5 distinct providers (pa1, pa2, pb1, pb2, pb3), even though 6 accounts exist!
        let repo = RepoRow { fallback_rs_k: None, fallback_rs_m: None, ..hybrid_repo() };
        assert!(plan_data_placement(&repo, 1000, &candidates, &policy).is_err());

        let mut with_pb4 = candidates;
        with_pb4.push(acct("b4", "pb4", "B", 10_000, 0, 0.0));
        let plan = plan_data_placement(&repo, 1000, &with_pb4, &policy).unwrap();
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
        let policy = QuotaPolicy::default();
        // Metadata still fits inside Tier A reserve
        let meta = plan_metadata_placement(150, &candidates, &policy).unwrap();
        assert_eq!(meta.storage_mode, "MIRROR");
        assert_eq!(meta.targets.len(), 2);

        // Data cannot use Tier A parity reserve -> falls back to 3+3 Tier B RS
        let data = plan_data_placement(&hybrid_repo(), 1000, &candidates, &policy).unwrap();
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
        let policy = QuotaPolicy::default();
        let plan = plan_data_placement(&bulk, 1000, &candidates, &policy).unwrap();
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
        let mplan = plan_data_placement(&mirror_repo, 1000, &candidates, &policy).unwrap();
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
        assert!(!shard_remote_path("critical", "deadbeef01", 4, 2, 5, 2001, "cafebabe").to_ascii_lowercase().ends_with(".bin"));
        assert!(!metadata_remote_path("critical", "snapshots", "abc123").to_ascii_lowercase().ends_with(".bin"));
    }

    #[test]
    fn remote_free_bytes_soft_hard_quotas_scoring_and_failover() {
        let policy = QuotaPolicy::default();

        // Shared account with 500B remote_free_bytes and 200B reserved and 100B reserve => 200B free (never negative)
        let mut shared = acct("a1", "pa1", "A", 1_000, 0, 0.10);
        shared.remote_free_bytes = Some(500);
        shared.quota_reserved_bytes = 200;
        assert_eq!(effective_free_bytes(&shared, false), 200);
        shared.remote_free_bytes = Some(100);
        assert_eq!(effective_free_bytes(&shared, false), 0);

        // Multi-criteria scoring: soft-limited account deprioritized below healthy account with less free space
        let mut soft = acct("b_soft", "pb_soft", "B", 10_000, 1_000, 0.0);
        soft.monthly_ingress_bytes = Some(1_000);
        soft.monthly_bytes_uploaded = 860; // 86% >= soft 85%
        let mut hard = acct("b_hard", "pb_hard", "B", 10_000, 0, 0.0);
        hard.monthly_ingress_bytes = Some(1_000);
        hard.monthly_bytes_uploaded = 960; // 96% >= hard 95%
        let mut healthy = acct("b_ok", "pb_ok", "B", 10_000, 4_000, 0.0);
        healthy.monthly_ingress_bytes = Some(1_000);
        healthy.monthly_bytes_uploaded = 100;
        let mut flaky = acct("b_flaky", "pb_flaky", "B", 10_000, 4_000, 0.0);
        flaky.monthly_ingress_bytes = Some(1_000);
        flaky.monthly_bytes_uploaded = 100;
        flaky.consecutive_errors = 5;

        let all = vec![soft, hard, healthy.clone(), flaky];
        let reps = select_provider_reps(&all, 10, false, &policy);
        assert_eq!(reps.len(), 3, "hard-limited account must be excluded");
        assert_eq!(reps[0].0.id, "b_ok");
        assert_eq!(reps[1].0.id, "b_flaky");
        assert_eq!(reps[2].0.id, "b_soft");

        // Failover enforces strict Failure Domain and tier preference/requirement
        let a2 = acct("a2", "pa2", "A", 10_000, 0, 0.0);
        let pool = vec![
            acct("a1", "pa1", "A", 10_000, 0, 0.0),
            a2.clone(),
            acct("b1-alt", "pb1", "B", 10_000, 0, 0.0),
            acct("b2", "pb2", "B", 10_000, 0, 0.0),
        ];
        let blocked = HashSet::from(["pa1".to_owned(), "pb1".to_owned()]);
        let excluded = HashSet::new();
        let picked_pref_a = pick_failover_account(&pool, &blocked, &excluded, 100, Some("A"), None, false, &policy).unwrap();
        assert_eq!(picked_pref_a.id, "a2");

        let picked_b = pick_failover_account(&pool, &blocked, &HashSet::from(["a2".to_owned()]), 100, Some("B"), None, false, &policy).unwrap();
        assert_eq!(picked_b.id, "b2");

        let none_req_a = pick_failover_account(&pool, &HashSet::from(["pa1".to_owned(), "pa2".to_owned()]), &excluded, 100, Some("A"), Some("A"), false, &policy);
        assert!(none_req_a.is_none());
    }
}

use anyhow::Context;
use crate::config::AppConfig;
use crate::db::sqlite::{Database, unix_now};

pub async fn reconcile_config(db: &Database, config: &AppConfig) -> anyhow::Result<()> {
    let now = unix_now();
    let mut tx = db.begin_write().await.context("begin reconcile tx")?;

    for (repo_id, r) in &config.repositories {
        sqlx::query(
            "INSERT INTO repositories (id, policy_mode, append_only, primary_rs_k, primary_rs_m, primary_min_tier_a, prefer_parity_on_tier_a, fallback_rs_k, fallback_rs_m, fallback_min_tier_a, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT(id) DO UPDATE SET policy_mode=excluded.policy_mode, append_only=excluded.append_only, primary_rs_k=excluded.primary_rs_k, primary_rs_m=excluded.primary_rs_m, primary_min_tier_a=excluded.primary_min_tier_a, prefer_parity_on_tier_a=excluded.prefer_parity_on_tier_a, fallback_rs_k=excluded.fallback_rs_k, fallback_rs_m=excluded.fallback_rs_m, fallback_min_tier_a=excluded.fallback_min_tier_a"
        )
        .bind(repo_id).bind(&r.policy_mode).bind(i64::from(r.append_only))
        .bind(r.primary_rs.k).bind(r.primary_rs.m).bind(r.primary_rs.min_tier_a_shards).bind(i64::from(r.primary_rs.prefer_parity_on_tier_a))
        .bind(r.fallback_rs.as_ref().map(|f| f.k)).bind(r.fallback_rs.as_ref().map(|f| f.m)).bind(r.fallback_rs.as_ref().map_or(0, |f| f.min_tier_a_shards))
        .bind(now)
        .execute(&mut *tx).await?;
    }

    for p in &config.providers {
        sqlx::query(
            "INSERT INTO providers (id, tier, status, max_concurrency, rate_limit_rps, tier_a_meta_reserve, updated_at) \
             VALUES (?, ?, 'ACTIVE', ?, ?, ?, ?) \
             ON CONFLICT(id) DO UPDATE SET tier=excluded.tier, max_concurrency=excluded.max_concurrency, rate_limit_rps=excluded.rate_limit_rps, tier_a_meta_reserve=excluded.tier_a_meta_reserve, updated_at=excluded.updated_at"
        )
        .bind(&p.id).bind(&p.tier).bind(p.max_concurrency).bind(p.rate_limit_rps).bind(p.tier_a_meta_reserve).bind(now)
        .execute(&mut *tx).await?;
    }

    for a in &config.accounts {
        sqlx::query(
            "INSERT INTO accounts (id, provider_id, rclone_remote, rclone_base_path, status, quota_total_bytes, max_file_size_bytes, monthly_egress_bytes, monthly_ingress_bytes, rolling_24h_egress_bytes, monthly_class_a_ops, monthly_class_b_ops, quota_reset_day) \
             VALUES (?, ?, ?, ?, 'ACTIVE', ?, ?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT(id) DO UPDATE SET provider_id=excluded.provider_id, rclone_remote=excluded.rclone_remote, rclone_base_path=excluded.rclone_base_path, quota_total_bytes=excluded.quota_total_bytes, max_file_size_bytes=excluded.max_file_size_bytes, monthly_egress_bytes=excluded.monthly_egress_bytes, monthly_ingress_bytes=excluded.monthly_ingress_bytes, rolling_24h_egress_bytes=excluded.rolling_24h_egress_bytes, monthly_class_a_ops=excluded.monthly_class_a_ops, monthly_class_b_ops=excluded.monthly_class_b_ops, quota_reset_day=excluded.quota_reset_day"
        )
        .bind(&a.id).bind(&a.provider_id).bind(&a.rclone_remote).bind(&a.rclone_base_path)
        .bind(a.quota_total_bytes).bind(a.max_file_size_bytes)
        .bind(a.monthly_egress_bytes).bind(a.monthly_ingress_bytes).bind(a.rolling_24h_egress_bytes)
        .bind(a.monthly_class_a_ops).bind(a.monthly_class_b_ops).bind(a.quota_reset_day)
        .execute(&mut *tx).await?;
    }

    tx.commit().await.context("commit reconcile tx")?;
    Ok(())
}

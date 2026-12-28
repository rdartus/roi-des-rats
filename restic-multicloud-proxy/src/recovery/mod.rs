pub mod backup;
pub mod crypto;
pub mod dr;
pub mod inventory;
pub mod restore;
pub mod tombstones;

use std::collections::HashSet;
use std::time::Duration;

use crate::config::AppConfig;
use crate::db::sqlite::Database;
use crate::storage::AccountRef;

pub const STATE_PROBE_TIMEOUT: Duration = Duration::from_secs(15);

/// Resolves one account per configured `recovery.state_providers` (in exact priority order).
/// When `db` is `Some`, prefers `ACTIVE`/`COOLDOWN` accounts from SQLite.
/// When `db` is `None` (Cold-Start before the catalog exists), falls back to `config.accounts`.
pub async fn resolve_state_provider_accounts(
    config: &AppConfig,
    db: Option<&Database>,
) -> Vec<AccountRef> {
    let provider_order = config.effective_state_providers();
    if provider_order.is_empty() {
        return Vec::new();
    }

    let mut out = Vec::with_capacity(provider_order.len());
    let mut seen_providers = HashSet::new();

    if let Some(db) = db
        && let Ok(rows) = db.list_all_accounts().await
    {
        for pid in &provider_order {
            if !seen_providers.insert(pid.clone()) {
                continue;
            }
            if let Some(acct) = rows
                .iter()
                .find(|a| a.provider_id == *pid && matches!(a.status.as_str(), "ACTIVE" | "COOLDOWN"))
            {
                out.push(acct.into());
            }
        }
        return out;
    }

    for pid in &provider_order {
        if !seen_providers.insert(pid.clone()) {
            continue;
        }
        if let Some(acct) = config.accounts.iter().find(|a| a.provider_id == *pid) {
            out.push(AccountRef {
                id: acct.id.clone(),
                provider_id: acct.provider_id.clone(),
                rclone_remote: acct.rclone_remote.clone(),
                rclone_base_path: acct.rclone_base_path.clone(),
            });
        }
    }
    out
}

/// Returns `(tier, AccountRef)` for every account declared in `config.toml` (used in DR scans).
pub fn resolve_all_config_accounts(config: &AppConfig) -> Vec<(String, AccountRef)> {
    config
        .accounts
        .iter()
        .map(|a| {
            let tier = config
                .providers
                .iter()
                .find(|p| p.id == a.provider_id)
                .map(|p| p.tier.clone())
                .unwrap_or_else(|| "B".to_owned());
            (
                tier,
                AccountRef {
                    id: a.id.clone(),
                    provider_id: a.provider_id.clone(),
                    rclone_remote: a.rclone_remote.clone(),
                    rclone_base_path: a.rclone_base_path.clone(),
                },
            )
        })
        .collect()
}

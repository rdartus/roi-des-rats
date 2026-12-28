use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::extract::{Path, Query, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::maintenance::keepalive::run_keepalive;
use crate::maintenance::scrubber::{run_deep_scrub, run_light_scrub};
use crate::maintenance::{
    MaintenanceContext, MaintenanceError, mark_account_dead, mark_provider_dead,
    reload_config_and_hot_add, start_account_drain,
};
use crate::recovery::backup::run_db_backup;
use crate::recovery::inventory::push_inventory_encrypted;
use crate::recovery::resolve_state_provider_accounts;

#[derive(Clone)]
pub struct AdminState {
    pub ctx: MaintenanceContext,
    pub admin_token: Option<String>,
    pub ready: Arc<AtomicBool>,
}

impl AdminState {
    pub fn new(ctx: MaintenanceContext, admin_token: Option<String>, ready: Arc<AtomicBool>) -> Self {
        let normalized = admin_token.filter(|t| !t.trim().is_empty());
        Self { ctx, admin_token: normalized, ready }
    }
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

async fn bearer_auth_middleware(
    State(st): State<AdminState>,
    req: Request,
    next: Next,
) -> Response {
    // Fail-closed: if ADMIN_TOKEN is missing or empty, reject every request with 401.
    let Some(expected) = st.admin_token.as_deref() else {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "ADMIN_TOKEN not configured" }))).into_response();
    };
    let Some(hdr) = req.headers().get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) else {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "missing Authorization Bearer token" }))).into_response();
    };
    let Some(provided) = hdr.strip_prefix("Bearer ") else {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "expected Bearer token" }))).into_response();
    };
    if !ct_eq(provided.as_bytes(), expected.as_bytes()) {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "invalid ADMIN_TOKEN" }))).into_response();
    }
    next.run(req).await
}

pub fn build_admin_router(state: AdminState) -> Router {
    Router::new()
        .route("/admin/status", get(admin_status))
        .route("/admin/reload", post(admin_reload))
        .route("/admin/accounts/{id}/drain", post(admin_drain_account))
        .route("/admin/accounts/{id}/mark-dead", post(admin_mark_account_dead))
        .route("/admin/providers/{id}/mark-dead", post(admin_mark_provider_dead))
        .route("/admin/scrub-gc-enable", post(admin_scrub_gc_enable))
        .route("/admin/scrub/light", post(admin_scrub_light))
        .route("/admin/scrub/deep", post(admin_scrub_deep))
        .route("/admin/keepalive", post(admin_keepalive))
        .route("/admin/backup-db", post(admin_backup_db))
        .route("/admin/inventory/push", post(admin_inventory_push))
        .layer(middleware::from_fn_with_state(state.clone(), bearer_auth_middleware))
        .with_state(state)
}

fn err_response(err: MaintenanceError) -> Response {
    match err {
        MaintenanceError::NotFound(m) => (StatusCode::NOT_FOUND, Json(json!({ "error": m }))).into_response(),
        MaintenanceError::Conflict(m) => (StatusCode::CONFLICT, Json(json!({ "error": m }))).into_response(),
        MaintenanceError::Db(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))).into_response(),
        MaintenanceError::Other(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))).into_response(),
    }
}

#[derive(Debug, Serialize)]
struct StatusResponse {
    ready: bool,
    scrub_gc_dry_run: bool,
    heal_throttled_by_quota: u64,
    rs_decode_count: u64,
    db_dirty: bool,
    db_backup_last_success_ts: i64,
    vault_sync_errors_total: u64,
    sidecar_unavailable: bool,
    accounts_by_status: BTreeMap<String, i64>,
    objects_by_state: BTreeMap<String, i64>,
    jobs_by_type_status: BTreeMap<String, i64>,
}

async fn admin_status(State(st): State<AdminState>) -> Response {
    let pool = st.ctx.db.read_pool();
    let acct_rows: Vec<(String, i64)> = sqlx::query_as("SELECT status, COUNT(*) FROM accounts GROUP BY status")
        .fetch_all(pool)
        .await
        .unwrap_or_default();
    let obj_rows: Vec<(String, i64)> = sqlx::query_as("SELECT state, COUNT(*) FROM objects GROUP BY state")
        .fetch_all(pool)
        .await
        .unwrap_or_default();
    let job_rows: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT job_type, status, COUNT(*) FROM background_jobs GROUP BY job_type, status",
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default();

    let resp = StatusResponse {
        ready: st.ready.load(Ordering::Acquire),
        scrub_gc_dry_run: st.ctx.metrics.scrub_gc_dry_run.load(Ordering::Acquire),
        heal_throttled_by_quota: st.ctx.metrics.heal_throttled_by_quota.load(Ordering::Acquire),
        rs_decode_count: st.ctx.metrics.rs_decode_count.load(Ordering::Acquire),
        db_dirty: st.ctx.metrics.db_dirty.load(Ordering::Acquire),
        db_backup_last_success_ts: st.ctx.metrics.db_backup_last_success_ts.load(Ordering::Acquire),
        vault_sync_errors_total: st.ctx.metrics.vault_sync_errors_total.load(Ordering::Acquire),
        sidecar_unavailable: st.ctx.metrics.sidecar_unavailable.load(Ordering::Acquire),
        accounts_by_status: acct_rows.into_iter().collect(),
        objects_by_state: obj_rows.into_iter().collect(),
        jobs_by_type_status: job_rows
            .into_iter()
            .map(|(jt, s, c)| (format!("{jt}:{s}"), c))
            .collect(),
    };
    (StatusCode::OK, Json(resp)).into_response()
}

#[derive(Debug, Deserialize)]
struct ReloadQuery {
    #[serde(default)]
    force_vault: bool,
}

async fn admin_reload(State(st): State<AdminState>, Query(q): Query<ReloadQuery>) -> Response {
    match reload_config_and_hot_add(&st.ctx, q.force_vault).await {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        Err(e) => err_response(e),
    }
}

async fn admin_drain_account(State(st): State<AdminState>, Path(id): Path<String>) -> Response {
    match start_account_drain(&st.ctx.db, &id).await {
        Ok(report) => {
            st.ctx.metrics.mark_db_dirty();
            (StatusCode::OK, Json(report)).into_response()
        }
        Err(e) => err_response(e),
    }
}

async fn admin_mark_account_dead(State(st): State<AdminState>, Path(id): Path<String>) -> Response {
    match mark_account_dead(&st.ctx.db, &id).await {
        Ok(report) => {
            st.ctx.metrics.mark_db_dirty();
            (StatusCode::OK, Json(report)).into_response()
        }
        Err(e) => err_response(e),
    }
}

async fn admin_mark_provider_dead(State(st): State<AdminState>, Path(id): Path<String>) -> Response {
    match mark_provider_dead(&st.ctx.db, &id).await {
        Ok(report) => {
            st.ctx.metrics.mark_db_dirty();
            (StatusCode::OK, Json(report)).into_response()
        }
        Err(e) => err_response(e),
    }
}

async fn admin_scrub_gc_enable(State(st): State<AdminState>) -> Response {
    st.ctx.metrics.scrub_gc_dry_run.store(false, Ordering::Release);
    (StatusCode::OK, Json(json!({ "scrub_gc_dry_run": false }))).into_response()
}

async fn admin_scrub_light(State(st): State<AdminState>) -> Response {
    match run_light_scrub(&st.ctx).await {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        Err(e) => err_response(e),
    }
}

#[derive(Debug, Deserialize)]
struct DeepScrubQuery {
    budget_bytes: Option<u64>,
}

async fn admin_scrub_deep(State(st): State<AdminState>, Query(q): Query<DeepScrubQuery>) -> Response {
    match run_deep_scrub(&st.ctx, q.budget_bytes).await {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        Err(e) => err_response(e),
    }
}

#[derive(Debug, Deserialize)]
struct KeepAliveQuery {
    #[serde(default)]
    force: bool,
}

async fn admin_keepalive(State(st): State<AdminState>, Query(q): Query<KeepAliveQuery>) -> Response {
    match run_keepalive(&st.ctx, q.force).await {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        Err(e) => err_response(e),
    }
}

async fn admin_backup_db(State(st): State<AdminState>) -> Response {
    let Some(key_ring) = st.ctx.current_key_ring() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "DB_BACKUP_KEYS not configured" })),
        )
            .into_response();
    };
    let cfg = st.ctx.current_config();
    match run_db_backup(
        &st.ctx.db,
        Arc::clone(&st.ctx.storage),
        &cfg,
        &key_ring,
        &cfg.cache.staging_dir,
        None,
        None,
        "admin",
    )
    .await
    {
        Ok(report) => {
            st.ctx.metrics.record_db_backup_success(report.t0);
            (StatusCode::OK, Json(report)).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

async fn admin_inventory_push(State(st): State<AdminState>, body: String) -> Response {
    let Some(key_ring) = st.ctx.current_key_ring() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "DB_BACKUP_KEYS not configured" })),
        )
            .into_response();
    };
    // Accept either raw TOML or JSON `{"targets_path": "..."}`.
    let raw_toml = if let Ok(v) = serde_json::from_str::<serde_json::Value>(&body)
        && let Some(path) = v.get("targets_path").and_then(|p| p.as_str())
    {
        match std::fs::read_to_string(path) {
            Ok(s) => s,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": format!("read targets_path '{path}': {e}") })),
                )
                    .into_response();
            }
        }
    } else {
        body
    };

    let cfg = st.ctx.current_config();
    let state_accounts = resolve_state_provider_accounts(&cfg, Some(&st.ctx.db)).await;
    match push_inventory_encrypted(
        &raw_toml,
        Arc::clone(&st.ctx.storage),
        &state_accounts,
        &key_ring,
        &cfg.cache.staging_dir,
    )
    .await
    {
        Ok(uploaded_providers) => (
            StatusCode::OK,
            Json(json!({ "uploaded_providers": uploaded_providers })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )
            .into_response(),
    }
}

use axum::{Router, extract::DefaultBodyLimit, middleware, routing::{get, post}};
use tower_http::trace::TraceLayer;
use crate::api::auth::auth_middleware;
use crate::api::handlers::{self, AppState, create_repo, delete_config, delete_object, get_config, get_object, head_config, head_object, list_objects, post_config, post_object};
use crate::api::metrics::metrics_handler;

pub fn build_restic_router(state: AppState) -> Router {
    let max_body = usize::try_from(state.config.server.max_upload_bytes()).unwrap_or(usize::MAX);
    Router::new()
        .route("/{repo}", post(create_repo))
        .route("/{repo}/", post(create_repo))
        .route("/{repo}/config", get(get_config).head(head_config).post(post_config).delete(delete_config))
        .route("/{repo}/{file_type}", get(list_objects))
        .route("/{repo}/{file_type}/", get(list_objects))
        .route("/{repo}/{file_type}/{name}", get(get_object).head(head_object).post(post_object).delete(delete_object))
        .layer(middleware::from_fn_with_state(state.clone(), auth_middleware))
        .layer(DefaultBodyLimit::max(max_body))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

pub fn build_metrics_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(handlers::healthz))
        .route("/readyz", get(handlers::readyz))
        .route("/metrics", get(metrics_handler))
        .with_state(state)
}

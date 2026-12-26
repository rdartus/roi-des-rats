use axum::{http::{StatusCode, header}, response::{IntoResponse, Response}};
use thiserror::Error;
use crate::storage::StorageError;

#[derive(Debug, Error)]
pub enum ProxyError {
    #[error("resource not found")]
    NotFound,
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("payload exceeds max size ({0} bytes)")]
    PayloadTooLarge(u64),
    #[error("range not satisfiable for size {0}")]
    RangeNotSatisfiable(u64),
    #[error("service unavailable: {0}")]
    ServiceUnavailable(String),
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("storage error: {0}")]
    Storage(#[from] StorageError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("internal error: {0}")]
    Internal(String),
}

pub type ProxyResult<T> = Result<T, ProxyError>;

impl IntoResponse for ProxyError {
    fn into_response(self) -> Response {
        match self {
            Self::NotFound | Self::Storage(StorageError::NotFound(_)) => (StatusCode::NOT_FOUND, "Not Found").into_response(),
            Self::BadRequest(m) => (StatusCode::BAD_REQUEST, m).into_response(),
            Self::Forbidden(m) => (StatusCode::FORBIDDEN, m).into_response(),
            Self::Conflict(m) => (StatusCode::CONFLICT, m).into_response(),
            Self::PayloadTooLarge(n) => (StatusCode::PAYLOAD_TOO_LARGE, format!("Payload exceeds {n} bytes")).into_response(),
            Self::RangeNotSatisfiable(n) => (StatusCode::RANGE_NOT_SATISFIABLE, [(header::CONTENT_RANGE, format!("bytes */{n}"))], "Range Not Satisfiable").into_response(),
            Self::ServiceUnavailable(m) | Self::Storage(StorageError::SidecarUnavailable(m)) => (StatusCode::SERVICE_UNAVAILABLE, [(header::RETRY_AFTER, "5")], m).into_response(),
            Self::Db(e) => { tracing::error!(error = %e, "database error"); (StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error").into_response() }
            Self::Storage(e) => { tracing::error!(error = %e, "storage error"); (StatusCode::INTERNAL_SERVER_ERROR, "Storage Error").into_response() }
            Self::Io(e) => { tracing::error!(error = %e, "io error"); (StatusCode::INTERNAL_SERVER_ERROR, "I/O Error").into_response() }
            Self::Internal(m) => { tracing::error!(error = %m, "internal error"); (StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error").into_response() }
        }
    }
}

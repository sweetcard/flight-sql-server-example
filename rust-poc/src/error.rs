use thiserror::Error;
use tonic::Status;

/// Unified error type for the Flight SQL server.
///
/// Each variant maps to a specific gRPC status code via `From<FlightSqlError> for Status`.
#[derive(Debug, Error)]
pub enum FlightSqlError {
    #[error("DuckDB error: {0}")]
    DuckDb(#[from] duckdb::Error),

    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    #[error("Invalid SQL or argument: {0}")]
    InvalidArgument(String),

    #[error("Permission denied: {0}")]
    PermissionDenied(String),

    #[error("Authentication failed: {0}")]
    Auth(String),

    #[error("Transaction not found: {0}")]
    TransactionNotFound(String),

    #[error("Prepared statement not found: {0}")]
    PreparedNotFound(String),

    #[error("Invalid ticket: {0}")]
    TicketInvalid(String),

    #[error("Ticket expired")]
    TicketExpired,

    #[error("Catalog store error: {0}")]
    CatalogStore(String),

    #[error("Catalog conflict: {0}")]
    CatalogConflict(String),

    #[error("Resource exhausted: {0}")]
    ResourceExhausted(String),

    #[error("Server is shutting down")]
    ShuttingDown,

    #[error("Deadline exceeded: {0}")]
    DeadlineExceeded(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

impl From<FlightSqlError> for Status {
    fn from(err: FlightSqlError) -> Self {
        let sanitized = crate::config::sanitize_error_message(&err.to_string());
        let msg = truncate_error_message(&sanitized);
        match err {
            FlightSqlError::DuckDb(ref e) => {
                crate::engine::executor::resource_error(&e.to_string())
                    .unwrap_or_else(|| Status::internal(msg))
            }
            FlightSqlError::Arrow(_) => Status::internal(msg),
            FlightSqlError::InvalidArgument(_) => Status::invalid_argument(msg),
            FlightSqlError::PermissionDenied(_) => Status::permission_denied(msg),
            FlightSqlError::Auth(_) => Status::unauthenticated(msg),
            FlightSqlError::TransactionNotFound(_) => Status::not_found(msg),
            FlightSqlError::PreparedNotFound(_) => Status::not_found(msg),
            FlightSqlError::TicketInvalid(_) => Status::invalid_argument(msg),
            FlightSqlError::TicketExpired => Status::unauthenticated(msg),
            FlightSqlError::CatalogStore(_) => Status::unavailable(msg),
            FlightSqlError::CatalogConflict(_) => Status::aborted(msg),
            FlightSqlError::ResourceExhausted(_) => Status::resource_exhausted(msg),
            FlightSqlError::ShuttingDown => Status::unavailable(msg),
            FlightSqlError::DeadlineExceeded(_) => Status::deadline_exceeded(msg),
            FlightSqlError::Internal(_) => Status::internal(msg),
        }
    }
}

#[allow(dead_code)]
pub type Result<T> = std::result::Result<T, FlightSqlError>;

/// Truncate an error message to at most 2000 bytes, respecting UTF-8 boundaries.
pub fn truncate_error_message(msg: &str) -> String {
    const MAX_LEN: usize = 2000;
    if msg.len() <= MAX_LEN {
        return msg.to_string();
    }
    let mut end = MAX_LEN;
    while end > 0 && !msg.is_char_boundary(end) {
        end -= 1;
    }
    let mut truncated = msg[..end].to_string();
    truncated.push_str("...[truncated]");
    truncated
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_status_mappings() {
        assert_eq!(Status::from(FlightSqlError::InvalidArgument("x".into())).code(), tonic::Code::InvalidArgument);
        assert_eq!(Status::from(FlightSqlError::PermissionDenied("x".into())).code(), tonic::Code::PermissionDenied);
        assert_eq!(Status::from(FlightSqlError::Auth("x".into())).code(), tonic::Code::Unauthenticated);
        assert_eq!(Status::from(FlightSqlError::TransactionNotFound("x".into())).code(), tonic::Code::NotFound);
        assert_eq!(Status::from(FlightSqlError::CatalogConflict("x".into())).code(), tonic::Code::Aborted);
        assert_eq!(Status::from(FlightSqlError::CatalogStore("x".into())).code(), tonic::Code::Unavailable);
        assert_eq!(Status::from(FlightSqlError::ResourceExhausted("x".into())).code(), tonic::Code::ResourceExhausted);
        assert_eq!(Status::from(FlightSqlError::DeadlineExceeded("x".into())).code(), tonic::Code::DeadlineExceeded);
        assert_eq!(Status::from(FlightSqlError::ShuttingDown).code(), tonic::Code::Unavailable);
    }

    #[test]
    fn test_truncate_utf8_boundary() {
        let mut msg = "a".repeat(1998);
        msg.push('中');
        msg.push_str(&"b".repeat(100));
        let truncated = truncate_error_message(&msg);
        assert!(truncated.len() <= 2020);
        assert!(truncated.ends_with("...[truncated]"));
    }
}

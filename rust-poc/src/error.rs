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

    #[error("SQL parse error: {0}")]
    SqlParse(String),

    #[error("SQL rejected by audit policy: {0}")]
    AuditRejected(String),

    #[error("Authentication failed: {0}")]
    Auth(String),

    #[error("Transaction not found: {0}")]
    TransactionNotFound(String),

    #[error("Invalid ticket: {0}")]
    TicketInvalid(String),

    #[error("Ticket expired")]
    TicketExpired,

    #[error("Catalog conflict after {retries} retries")]
    CatalogConflict { retries: u32 },

    #[error("S3 error: {0}")]
    S3(String),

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
        let msg = truncate_error_message(&err.to_string());
        match err {
            FlightSqlError::DuckDb(_) => Status::internal(msg),
            FlightSqlError::Arrow(_) => Status::internal(msg),
            FlightSqlError::SqlParse(_) => Status::invalid_argument(msg),
            FlightSqlError::AuditRejected(_) => Status::permission_denied(msg),
            FlightSqlError::Auth(_) => Status::unauthenticated(msg),
            FlightSqlError::TransactionNotFound(_) => Status::not_found(msg),
            FlightSqlError::TicketInvalid(_) => Status::invalid_argument(msg),
            FlightSqlError::TicketExpired => Status::unauthenticated(msg),
            FlightSqlError::CatalogConflict { .. } => Status::aborted(msg),
            FlightSqlError::S3(_) => Status::unavailable(msg),
            FlightSqlError::ResourceExhausted(_) => Status::resource_exhausted(msg),
            FlightSqlError::ShuttingDown => Status::unavailable(msg),
            FlightSqlError::DeadlineExceeded(_) => Status::deadline_exceeded(msg),
            FlightSqlError::Internal(_) => Status::internal(msg),
        }
    }
}

/// Convenience type alias for Flight SQL results.
pub type Result<T> = std::result::Result<T, FlightSqlError>;

/// Truncate an error message to at most 2000 chars, respecting UTF-8 boundaries.
fn truncate_error_message(msg: &str) -> String {
    const MAX_LEN: usize = 2000;
    if msg.len() <= MAX_LEN {
        return msg.to_string();
    }
    // floor_char_boundary is nightly-only, so replicate the logic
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
    fn test_duckdb_error_maps_to_internal() {
        let err = FlightSqlError::Internal("test".into());
        let status: Status = err.into();
        assert_eq!(status.code(), tonic::Code::Internal);
    }

    #[test]
    fn test_auth_error_maps_to_unauthenticated() {
        let err = FlightSqlError::Auth("bad creds".into());
        let status: Status = err.into();
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
    }

    #[test]
    fn test_transaction_not_found_maps_to_not_found() {
        let err = FlightSqlError::TransactionNotFound("abc".into());
        let status: Status = err.into();
        assert_eq!(status.code(), tonic::Code::NotFound);
    }

    #[test]
    fn test_resource_exhausted_maps_correctly() {
        let err = FlightSqlError::ResourceExhausted("too many".into());
        let status: Status = err.into();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    }

    #[test]
    fn test_deadline_exceeded_maps_correctly() {
        let err = FlightSqlError::DeadlineExceeded("30s".into());
        let status: Status = err.into();
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    }

    #[test]
    fn test_shutting_down_maps_to_unavailable() {
        let err = FlightSqlError::ShuttingDown;
        let status: Status = err.into();
        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[test]
    fn test_catalog_conflict_maps_to_aborted() {
        let err = FlightSqlError::CatalogConflict { retries: 3 };
        let status: Status = err.into();
        assert_eq!(status.code(), tonic::Code::Aborted);
    }

    #[test]
    fn test_audit_rejected_maps_to_permission_denied() {
        let err = FlightSqlError::AuditRejected("DROP TABLE".into());
        let status: Status = err.into();
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
    }

    #[test]
    fn test_truncate_short_message() {
        let msg = "short error";
        assert_eq!(truncate_error_message(msg), "short error");
    }

    #[test]
    fn test_truncate_long_message() {
        let msg = "x".repeat(3000);
        let truncated = truncate_error_message(&msg);
        assert!(truncated.len() < 2100);
        assert!(truncated.ends_with("...[truncated]"));
    }

    #[test]
    fn test_truncate_utf8_boundary() {
        // Multi-byte char at the boundary shouldn't panic
        let mut msg = "a".repeat(1998);
        msg.push('é'); // 2-byte char
        msg.push_str(&"b".repeat(100));
        let truncated = truncate_error_message(&msg);
        assert!(truncated.len() <= 2020);
    }

    #[test]
    fn test_from_arrow_error() {
        let arrow_err = arrow::error::ArrowError::InvalidArgumentError("bad".into());
        let err: FlightSqlError = arrow_err.into();
        assert!(matches!(err, FlightSqlError::Arrow(_)));
        let status: Status = err.into();
        assert_eq!(status.code(), tonic::Code::Internal);
    }
}

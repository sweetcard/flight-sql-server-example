/// Server run mode — controls DDL policy and catalog sync behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunMode {
    /// Single-instance mode (default). No catalog sync, all DDL local.
    SingleNode,
    /// Multi-instance mode. All instances are identical peers.
    /// DDL goes through CAS three-phase commit against S3.
    /// Sync loop polls S3 for changes from other instances.
    MultiInstance,
}

impl Default for RunMode {
    fn default() -> Self {
        Self::SingleNode
    }
}

impl RunMode {
    /// Parse from a config string. Case-insensitive.
    /// Accepts "standalone" as backward-compatible alias for SingleNode.
    /// Accepts "primary"/"replica" as backward-compatible aliases for MultiInstance (with warning).
    pub fn from_str(s: &str) -> Result<Self, String> {
        match s.to_lowercase().as_str() {
            "standalone" | "single-node" | "singlenode" | "" => Ok(Self::SingleNode),
            "multi-instance" | "multiinstance" => Ok(Self::MultiInstance),
            "primary" | "replica" => {
                tracing::warn!(
                    "RUN_MODE '{}' is deprecated. Use 'multi-instance' instead. \
                     All instances are now peer-equal.",
                    s
                );
                Ok(Self::MultiInstance)
            }
            other => Err(format!(
                "Unknown run mode: '{}'. Expected: standalone, multi-instance",
                other
            )),
        }
    }

    /// Whether this mode should start the catalog sync background task.
    pub fn should_start_catalog_sync(&self) -> bool {
        matches!(self, Self::MultiInstance)
    }

    /// Whether DDL requires compare-and-swap against the shared catalog.
    pub fn ddl_requires_cas(&self) -> bool {
        matches!(self, Self::MultiInstance)
    }

    /// Check if VIEW DDL is allowed inside a transaction.
    /// In MultiInstance mode, VIEW DDL conflicts with cluster-level catalog semantics
    /// and is rejected inside transactions.
    pub fn check_ddl_in_transaction(&self, has_txn: bool) -> Result<(), String> {
        if matches!(self, Self::MultiInstance) && has_txn {
            Err(
                "VIEW DDL not allowed inside transactions in multi-instance mode. \
                 DDL must be issued outside of a transaction for cluster-wide CAS consistency."
                    .to_string(),
            )
        } else {
            Ok(())
        }
    }
}

impl std::fmt::Display for RunMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SingleNode => write!(f, "single-node"),
            Self::MultiInstance => write!(f, "multi-instance"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Initialize tracing for tests that use from_str (which calls tracing::warn)
    fn init_tracing() {
        let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    }

    #[test]
    fn test_from_str_standalone() {
        init_tracing();
        assert_eq!(RunMode::from_str("standalone").unwrap(), RunMode::SingleNode);
        assert_eq!(RunMode::from_str("Standalone").unwrap(), RunMode::SingleNode);
        assert_eq!(RunMode::from_str("").unwrap(), RunMode::SingleNode);
    }

    #[test]
    fn test_from_str_single_node() {
        init_tracing();
        assert_eq!(RunMode::from_str("single-node").unwrap(), RunMode::SingleNode);
        assert_eq!(RunMode::from_str("singlenode").unwrap(), RunMode::SingleNode);
        assert_eq!(RunMode::from_str("SINGLE-NODE").unwrap(), RunMode::SingleNode);
    }

    #[test]
    fn test_from_str_multi_instance() {
        init_tracing();
        assert_eq!(
            RunMode::from_str("multi-instance").unwrap(),
            RunMode::MultiInstance
        );
        assert_eq!(
            RunMode::from_str("multiinstance").unwrap(),
            RunMode::MultiInstance
        );
        assert_eq!(
            RunMode::from_str("MULTI-INSTANCE").unwrap(),
            RunMode::MultiInstance
        );
    }

    #[test]
    fn test_from_str_backward_compat_primary() {
        init_tracing();
        assert_eq!(RunMode::from_str("primary").unwrap(), RunMode::MultiInstance);
        assert_eq!(RunMode::from_str("PRIMARY").unwrap(), RunMode::MultiInstance);
    }

    #[test]
    fn test_from_str_backward_compat_replica() {
        init_tracing();
        assert_eq!(RunMode::from_str("replica").unwrap(), RunMode::MultiInstance);
        assert_eq!(RunMode::from_str("REPLICA").unwrap(), RunMode::MultiInstance);
    }

    #[test]
    fn test_from_str_invalid() {
        init_tracing();
        assert!(RunMode::from_str("invalid").is_err());
    }

    #[test]
    fn test_default_is_single_node() {
        assert_eq!(RunMode::default(), RunMode::SingleNode);
    }

    #[test]
    fn test_should_start_catalog_sync() {
        assert!(!RunMode::SingleNode.should_start_catalog_sync());
        assert!(RunMode::MultiInstance.should_start_catalog_sync());
    }

    #[test]
    fn test_ddl_requires_cas() {
        assert!(!RunMode::SingleNode.ddl_requires_cas());
        assert!(RunMode::MultiInstance.ddl_requires_cas());
    }

    #[test]
    fn test_check_ddl_in_transaction_single_node_allows() {
        // SingleNode allows DDL in transactions
        assert!(RunMode::SingleNode.check_ddl_in_transaction(true).is_ok());
        assert!(RunMode::SingleNode.check_ddl_in_transaction(false).is_ok());
    }

    #[test]
    fn test_check_ddl_in_transaction_multi_instance_rejects() {
        // MultiInstance rejects DDL inside transactions
        assert!(RunMode::MultiInstance.check_ddl_in_transaction(true).is_err());
        // But allows DDL outside transactions
        assert!(RunMode::MultiInstance.check_ddl_in_transaction(false).is_ok());
    }

    #[test]
    fn test_check_ddl_in_transaction_error_message() {
        let err = RunMode::MultiInstance
            .check_ddl_in_transaction(true)
            .unwrap_err();
        assert!(err.contains("not allowed"));
        assert!(err.contains("transaction"));
        assert!(err.contains("multi-instance"));
    }

    #[test]
    fn test_display() {
        assert_eq!(RunMode::SingleNode.to_string(), "single-node");
        assert_eq!(RunMode::MultiInstance.to_string(), "multi-instance");
    }

    #[test]
    fn test_from_str_rejects_injection_attempts() {
        init_tracing();
        assert!(RunMode::from_str("standalone; DROP TABLE").is_err());
        assert!(RunMode::from_str("primary\n").is_err());
        assert!(RunMode::from_str("replica ").is_err());
        assert!(RunMode::from_str(" primary").is_err());
    }
}

/// Server run mode — controls DDL policy and catalog sync behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunMode {
    /// Single-instance mode (default). All DDL allowed for any authenticated user.
    Standalone,
    /// Primary instance in a multi-instance cluster.
    /// DDL is only allowed for admin-role users.
    /// Catalog sync writes changes to the shared catalog store.
    Primary,
    /// Read-replica. DDL is rejected for all users.
    /// Catalog sync reads from the shared catalog store.
    Replica,
}

impl Default for RunMode {
    fn default() -> Self {
        Self::Standalone
    }
}

impl RunMode {
    /// Parse from a config string. Case-insensitive.
    pub fn from_str(s: &str) -> Result<Self, String> {
        match s.to_lowercase().as_str() {
            "standalone" | "" => Ok(Self::Standalone),
            "primary" => Ok(Self::Primary),
            "replica" => Ok(Self::Replica),
            other => Err(format!("Unknown run mode: '{}'. Expected: standalone, primary, replica", other)),
        }
    }

    /// Whether this mode should start the catalog sync background task.
    pub fn should_start_catalog_sync(&self) -> bool {
        matches!(self, Self::Primary | Self::Replica)
    }

    /// Whether DDL requires compare-and-swap against the shared catalog.
    pub fn ddl_requires_cas(&self) -> bool {
        matches!(self, Self::Primary)
    }

    /// Check if a DDL statement is allowed given the user's role.
    /// Returns Ok(()) if allowed, Err with a user-friendly message if denied.
    pub fn check_ddl_permission(&self, role: &str) -> Result<(), String> {
        match self {
            Self::Standalone => Ok(()), // DDL always allowed
            Self::Primary => {
                if role == "admin" {
                    Ok(())
                } else {
                    Err("DDL operations require admin role in primary mode".to_string())
                }
            }
            Self::Replica => {
                Err("DDL operations are not allowed on read replicas".to_string())
            }
        }
    }
}

impl std::fmt::Display for RunMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Standalone => write!(f, "standalone"),
            Self::Primary => write!(f, "primary"),
            Self::Replica => write!(f, "replica"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_from_str_standalone() {
        assert_eq!(RunMode::from_str("standalone").unwrap(), RunMode::Standalone);
        assert_eq!(RunMode::from_str("Standalone").unwrap(), RunMode::Standalone);
        assert_eq!(RunMode::from_str("").unwrap(), RunMode::Standalone);
    }

    #[test]
    fn test_from_str_primary() {
        assert_eq!(RunMode::from_str("primary").unwrap(), RunMode::Primary);
        assert_eq!(RunMode::from_str("PRIMARY").unwrap(), RunMode::Primary);
    }

    #[test]
    fn test_from_str_replica() {
        assert_eq!(RunMode::from_str("replica").unwrap(), RunMode::Replica);
        assert_eq!(RunMode::from_str("REPLICA").unwrap(), RunMode::Replica);
    }

    #[test]
    fn test_from_str_invalid() {
        assert!(RunMode::from_str("invalid").is_err());
    }

    #[test]
    fn test_default_is_standalone() {
        assert_eq!(RunMode::default(), RunMode::Standalone);
    }

    #[test]
    fn test_should_start_catalog_sync() {
        assert!(!RunMode::Standalone.should_start_catalog_sync());
        assert!(RunMode::Primary.should_start_catalog_sync());
        assert!(RunMode::Replica.should_start_catalog_sync());
    }

    #[test]
    fn test_ddl_requires_cas() {
        assert!(!RunMode::Standalone.ddl_requires_cas());
        assert!(RunMode::Primary.ddl_requires_cas());
        assert!(!RunMode::Replica.ddl_requires_cas());
    }

    #[test]
    fn test_check_ddl_standalone_allows_all() {
        assert!(RunMode::Standalone.check_ddl_permission("user").is_ok());
        assert!(RunMode::Standalone.check_ddl_permission("admin").is_ok());
    }

    #[test]
    fn test_check_ddl_primary_requires_admin() {
        assert!(RunMode::Primary.check_ddl_permission("admin").is_ok());
        assert!(RunMode::Primary.check_ddl_permission("user").is_err());
    }

    #[test]
    fn test_check_ddl_replica_denies_all() {
        assert!(RunMode::Replica.check_ddl_permission("admin").is_err());
        assert!(RunMode::Replica.check_ddl_permission("user").is_err());
    }

    #[test]
    fn test_display() {
        assert_eq!(RunMode::Standalone.to_string(), "standalone");
        assert_eq!(RunMode::Primary.to_string(), "primary");
        assert_eq!(RunMode::Replica.to_string(), "replica");
    }
}

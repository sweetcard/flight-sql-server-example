pub mod manager;
pub mod reconcile;
pub mod s3;
pub mod sync;

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// A catalog definition: a versioned collection of SQL view definitions.
/// Stored as JSON in S3 for multi-instance coordination.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Catalog {
    /// Monotonically increasing version number.
    pub version: u64,
    /// Map of view names to their CREATE VIEW SQL.
    pub views: BTreeMap<String, ViewDef>,
    /// Timestamp when this catalog was generated (epoch millis).
    pub generated: u64,
    /// Instance ID that generated this version.
    pub source_instance: String,
}

/// A single view definition within the catalog.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ViewDef {
    pub sql: String,
    /// Optional dependencies: other view names this view references.
    pub depends_on: Vec<String>,
}

impl Catalog {
    pub fn new(instance_id: &str) -> Self {
        Self {
            version: 0,
            views: BTreeMap::new(),
            generated: now_millis(),
            source_instance: instance_id.to_string(),
        }
    }

    /// Increment version and update metadata.
    pub fn bump_version(&mut self, instance_id: &str) {
        self.version += 1;
        self.generated = now_millis();
        self.source_instance = instance_id.to_string();
    }
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_catalog_new() {
        let cat = Catalog::new("inst-1");
        assert_eq!(cat.version, 0);
        assert!(cat.views.is_empty());
        assert_eq!(cat.source_instance, "inst-1");
    }

    #[test]
    fn test_catalog_bump_version() {
        let mut cat = Catalog::new("inst-1");
        cat.bump_version("inst-2");
        assert_eq!(cat.version, 1);
        assert_eq!(cat.source_instance, "inst-2");
    }

    #[test]
    fn test_catalog_serde_roundtrip() {
        let mut cat = Catalog::new("inst-1");
        cat.views.insert(
            "my_view".to_string(),
            ViewDef {
                sql: "CREATE VIEW my_view AS SELECT 1".to_string(),
                depends_on: vec![],
            },
        );

        let json = serde_json::to_string(&cat).unwrap();
        let deserialized: Catalog = serde_json::from_str(&json).unwrap();
        assert_eq!(cat, deserialized);
    }

    #[test]
    fn test_catalog_view_ordering() {
        let mut cat = Catalog::new("inst-1");
        cat.views.insert("z_view".to_string(), ViewDef { sql: "SELECT 1".to_string(), depends_on: vec![] });
        cat.views.insert("a_view".to_string(), ViewDef { sql: "SELECT 2".to_string(), depends_on: vec![] });

        // BTreeMap maintains sorted order
        let keys: Vec<&String> = cat.views.keys().collect();
        assert_eq!(keys, vec!["a_view", "z_view"]);
    }
}

pub mod coordinator;
pub mod memory_store;
pub mod mysql_store;
pub mod reconciler;
pub mod syncer;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use dashmap::DashMap;

use crate::error::FlightSqlError;

/// Canonical persisted metadata for a single DuckDB view in the shared CatalogStore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewRecord {
    pub view_name: String,
    pub view_sql: String,
    pub view_comment: Option<String>,
    pub column_comments: BTreeMap<String, String>,
    pub depends_on: Vec<String>,
    pub deleted: bool,
    pub revision: i64,
}

/// Pluggable shared metadata store backing stateless `:memory:` DuckDB replicas.
/// Default production implementation: `MysqlCatalogStore` (OceanBase MySQL mode / MySQL 8.0).
#[async_trait]
pub trait CatalogStore: Send + Sync {
    /// Ensure required tables / seed rows exist (idempotent).
    async fn ensure_schema(&self) -> Result<(), FlightSqlError>;

    /// Full snapshot load for cold start. Returns `(max_revision, all_non_deleted_records)`.
    async fn load_all(&self) -> Result<(i64, Vec<ViewRecord>), FlightSqlError>;

    /// Incremental delta load since `since_rev`. Returns `(max_revision, changed_records_including_tombstones)`.
    async fn load_since(&self, since_rev: i64) -> Result<(i64, Vec<ViewRecord>), FlightSqlError>;

    /// Upsert a view definition (replaces existing view_sql & resets column comments, matching DuckDB semantics).
    async fn upsert_view(
        &self,
        view_name: &str,
        view_sql: &str,
        view_comment: Option<&str>,
        depends_on: &[String],
        updated_by: &str,
    ) -> Result<i64, FlightSqlError>;

    /// Update a view's COMMENT ON VIEW metadata.
    async fn update_view_comment(
        &self,
        view_name: &str,
        comment: Option<&str>,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError>;

    /// Upsert a single column's COMMENT ON COLUMN metadata and bump the parent view's revision.
    async fn upsert_column_comment(
        &self,
        view_name: &str,
        column_name: &str,
        comment: Option<&str>,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError>;

    /// Soft-delete (tombstone) a view so peer replicas execute `DROP VIEW IF EXISTS`.
    async fn mark_deleted(
        &self,
        view_name: &str,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError>;
}

/// Runtime observability and quarantine state for catalog synchronization on this replica.
pub struct CatalogState {
    pub applied_revision: AtomicI64,
    pub initial_sync_done: AtomicBool,
    pub last_sync_epoch_secs: AtomicU64,
    pub consecutive_errors: AtomicU64,
    /// Quarantined poison-pill views (`view_name -> last_error_message`).
    pub broken_views: DashMap<String, String>,
}

impl CatalogState {
    pub fn new() -> Self {
        Self {
            applied_revision: AtomicI64::new(0),
            initial_sync_done: AtomicBool::new(false),
            last_sync_epoch_secs: AtomicU64::new(0),
            consecutive_errors: AtomicU64::new(0),
            broken_views: DashMap::new(),
        }
    }

    pub fn applied_revision(&self) -> i64 {
        self.applied_revision.load(Ordering::SeqCst)
    }

    pub fn advance_revision(&self, rev: i64) {
        self.applied_revision.fetch_max(rev, Ordering::SeqCst);
    }

    pub fn mark_sync_success(&self) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.last_sync_epoch_secs.store(now, Ordering::SeqCst);
        self.consecutive_errors.store(0, Ordering::SeqCst);
    }

    pub fn mark_sync_error(&self) -> u64 {
        self.consecutive_errors.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn sync_lag_secs(&self) -> u64 {
        let last = self.last_sync_epoch_secs.load(Ordering::SeqCst);
        if last == 0 {
            return 0;
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        now.saturating_sub(last)
    }
}

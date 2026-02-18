use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::catalog::manager::CatalogManager;
use crate::catalog::{Catalog, ViewDef};

/// Catalog sync state, shared between the sync loop and health check.
pub struct CatalogState {
    /// Whether the sync loop is actively running.
    pub running: AtomicBool,
    /// Whether the last sync was successful (heartbeat).
    pub sync_alive: AtomicBool,
    /// Whether initial sync has completed.
    pub initial_sync_done: AtomicBool,
    /// If true, health check should report not-ready.
    pub mark_not_ready: AtomicBool,
    /// Epoch millis of last successful sync.
    pub last_sync_epoch_ms: AtomicU64,
    /// Consecutive failure counter.
    consecutive_failures: std::sync::atomic::AtomicU32,
}

impl CatalogState {
    pub fn new() -> Self {
        Self {
            running: AtomicBool::new(false),
            sync_alive: AtomicBool::new(false),
            initial_sync_done: AtomicBool::new(false),
            mark_not_ready: AtomicBool::new(false),
            last_sync_epoch_ms: AtomicU64::new(0),
            consecutive_failures: std::sync::atomic::AtomicU32::new(0),
        }
    }

    pub fn record_success(&self) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        self.last_sync_epoch_ms.store(now, Ordering::SeqCst);
        self.sync_alive.store(true, Ordering::SeqCst);
        self.consecutive_failures.store(0, Ordering::SeqCst);
        self.mark_not_ready.store(false, Ordering::SeqCst);
        if !self.initial_sync_done.load(Ordering::SeqCst) {
            self.initial_sync_done.store(true, Ordering::SeqCst);
        }
    }

    pub fn record_failure(&self) {
        let count = self.consecutive_failures.fetch_add(1, Ordering::SeqCst) + 1;
        if count >= 3 {
            self.mark_not_ready.store(true, Ordering::SeqCst);
            tracing::warn!(
                "Catalog sync: {} consecutive failures, marking not-ready",
                count
            );
        }
    }

    pub fn is_ready(&self) -> bool {
        self.initial_sync_done.load(Ordering::SeqCst)
            && !self.mark_not_ready.load(Ordering::SeqCst)
    }
}

/// Run the unified catalog sync loop for multi-instance mode.
/// All instances run the same loop — poll S3 for changes and reconcile locally.
/// DDL writes go through CatalogManager::execute_ddl_cas(), not through this loop.
pub async fn catalog_sync_loop(
    manager: Arc<CatalogManager>,
    state: Arc<CatalogState>,
    poll_interval: Duration,
) {
    state.running.store(true, Ordering::SeqCst);
    tracing::info!(
        "Catalog sync started: poll_interval={:?}",
        poll_interval,
    );

    loop {
        tokio::time::sleep(poll_interval).await;

        match manager.sync_once().await {
            Ok(_changed) => state.record_success(),
            Err(e) => {
                tracing::error!("Catalog sync error: {}", e);
                state.record_failure();
            }
        }
    }
}

/// Scan DuckDB `duckdb_views()` to build a Catalog from current state.
pub fn scan_local_views(conn: &duckdb::Connection, instance_id: &str) -> Result<Catalog, String> {
    let mut stmt = conn
        .prepare("SELECT view_name, sql FROM duckdb_views() WHERE NOT internal")
        .map_err(|e| format!("Failed to prepare view query: {e}"))?;

    let views: Vec<(String, String)> = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(|e| format!("Failed to query views: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("Row error: {e}"))?;

    let mut catalog = Catalog::new(instance_id);
    for (name, sql) in views {
        catalog.views.insert(
            name,
            ViewDef {
                sql,
                depends_on: vec![],
            },
        );
    }
    Ok(catalog)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_catalog_state_new() {
        let state = CatalogState::new();
        assert!(!state.running.load(Ordering::SeqCst));
        assert!(!state.initial_sync_done.load(Ordering::SeqCst));
    }

    #[test]
    fn test_catalog_state_record_success() {
        let state = CatalogState::new();
        state.record_success();
        assert!(state.sync_alive.load(Ordering::SeqCst));
        assert!(state.initial_sync_done.load(Ordering::SeqCst));
        assert!(!state.mark_not_ready.load(Ordering::SeqCst));
    }

    #[test]
    fn test_catalog_state_consecutive_failures() {
        let state = CatalogState::new();
        state.record_success(); // mark initial sync done

        // 1-2 failures: still ready
        state.record_failure();
        state.record_failure();
        assert!(!state.mark_not_ready.load(Ordering::SeqCst));

        // 3rd failure: not ready
        state.record_failure();
        assert!(state.mark_not_ready.load(Ordering::SeqCst));
    }

    #[test]
    fn test_catalog_state_recovery() {
        let state = CatalogState::new();
        state.record_success();

        // Fail 3 times
        for _ in 0..3 {
            state.record_failure();
        }
        assert!(state.mark_not_ready.load(Ordering::SeqCst));

        // Recover
        state.record_success();
        assert!(!state.mark_not_ready.load(Ordering::SeqCst));
    }

    #[test]
    fn test_is_ready() {
        let state = CatalogState::new();
        assert!(!state.is_ready()); // not ready before initial sync

        state.record_success();
        assert!(state.is_ready());

        state.mark_not_ready.store(true, Ordering::SeqCst);
        assert!(!state.is_ready());
    }

    #[test]
    fn test_scan_local_views_empty() {
        let db = duckdb::Connection::open_in_memory().unwrap();
        let catalog = scan_local_views(&db, "test-inst").unwrap();
        assert!(catalog.views.is_empty());
        assert_eq!(catalog.source_instance, "test-inst");
    }

    #[test]
    fn test_scan_local_views_with_views() {
        let db = duckdb::Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE VIEW v1 AS SELECT 1 AS x").unwrap();
        db.execute_batch("CREATE VIEW v2 AS SELECT 2 AS y").unwrap();

        let catalog = scan_local_views(&db, "test-inst").unwrap();
        assert_eq!(catalog.views.len(), 2);
        assert!(catalog.views.contains_key("v1"));
        assert!(catalog.views.contains_key("v2"));
    }
}

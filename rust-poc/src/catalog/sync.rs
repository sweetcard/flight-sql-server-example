use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::catalog::Catalog;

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
        self.initial_sync_done.load(Ordering::SeqCst) && !self.mark_not_ready.load(Ordering::SeqCst)
    }
}

/// Configuration for the catalog sync loop.
pub struct SyncConfig {
    /// How often to poll S3 for changes.
    pub poll_interval: Duration,
    /// S3 bucket name.
    pub bucket: String,
    /// S3 object key.
    pub key: String,
    /// This instance's ID.
    pub instance_id: String,
}

/// Run the catalog sync loop.
/// This is the main background task that polls S3 for catalog changes.
pub async fn catalog_sync_loop(
    state: Arc<CatalogState>,
    config: SyncConfig,
    _reconcile_fn: impl Fn(&Catalog, &Catalog) -> Vec<String> + Send + 'static,
) {
    state.running.store(true, Ordering::SeqCst);
    tracing::info!(
        "Catalog sync started: bucket={}, key={}, poll_interval={:?}",
        config.bucket,
        config.key,
        config.poll_interval
    );

    let mut last_etag: Option<String> = None;
    let mut current_catalog: Option<Catalog> = None;

    loop {
        tokio::time::sleep(config.poll_interval).await;

        // Try to read from S3
        match try_sync(&config, &last_etag, &current_catalog).await {
            Ok(SyncResult::NoChange) => {
                state.record_success();
            }
            Ok(SyncResult::Updated {
                catalog,
                etag,
                ddl_commands,
            }) => {
                tracing::info!(
                    "Catalog updated to version {} ({} DDL commands)",
                    catalog.version,
                    ddl_commands.len()
                );
                last_etag = Some(etag);
                current_catalog = Some(catalog);
                state.record_success();
            }
            Ok(SyncResult::NotFound) => {
                // Bootstrap: create initial catalog
                tracing::info!("No catalog found in S3, bootstrapping");
                current_catalog = Some(Catalog::new(&config.instance_id));
                state.record_success();
            }
            Err(e) => {
                tracing::error!("Catalog sync error: {}", e);
                state.record_failure();
            }
        }
    }
}

enum SyncResult {
    NoChange,
    Updated {
        catalog: Catalog,
        etag: String,
        ddl_commands: Vec<String>,
    },
    NotFound,
}

async fn try_sync(
    config: &SyncConfig,
    _last_etag: &Option<String>,
    _current: &Option<Catalog>,
) -> Result<SyncResult, String> {
    // S3 client creation would happen here in production.
    // For now, this is a stub that always returns NotFound
    // (actual S3 integration requires credentials).
    let _ = config;
    Ok(SyncResult::NotFound)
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
}

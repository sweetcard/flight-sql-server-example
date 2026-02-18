use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::catalog::reconcile::reconcile_local;
use crate::catalog::s3::S3Client;
use crate::catalog::{Catalog, ViewDef};
use crate::run_mode::RunMode;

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
    /// Run mode (Primary or Replica).
    pub run_mode: RunMode,
}

/// Run the catalog sync loop.
/// Creates an S3 client from environment config, then polls for catalog changes.
///
/// - **Primary**: scans local DuckDB views, uploads catalog to S3 when changed.
/// - **Replica**: downloads catalog from S3, reconciles DDL on local DuckDB.
pub async fn catalog_sync_loop(
    state: Arc<CatalogState>,
    config: SyncConfig,
    conn: Arc<std::sync::Mutex<duckdb::Connection>>,
) {
    state.running.store(true, Ordering::SeqCst);
    tracing::info!(
        "Catalog sync started: bucket={}, key={}, poll_interval={:?}, mode={}",
        config.bucket,
        config.key,
        config.poll_interval,
        config.run_mode,
    );

    // Create S3 client from environment (reads AWS_ENDPOINT_URL, AWS_ACCESS_KEY_ID, etc.)
    let s3 = match S3Client::from_env(&config.bucket, &config.key).await {
        Ok(s3) => s3,
        Err(e) => {
            tracing::error!("Failed to create S3 client: {}", e);
            state.record_failure();
            state.running.store(false, Ordering::SeqCst);
            return;
        }
    };

    let mut last_etag: Option<String> = None;
    let mut local_catalog = Catalog::new(&config.instance_id);

    loop {
        tokio::time::sleep(config.poll_interval).await;

        let result = match config.run_mode {
            RunMode::Primary => {
                sync_primary(&s3, &conn, &config, &mut local_catalog, &mut last_etag).await
            }
            RunMode::Replica => {
                sync_replica(&s3, &conn, &config, &mut local_catalog, &mut last_etag).await
            }
            RunMode::Standalone => Ok(()), // should not happen
        };

        match result {
            Ok(()) => state.record_success(),
            Err(e) => {
                tracing::error!("Catalog sync error: {}", e);
                state.record_failure();
            }
        }
    }
}

/// Primary sync: scan local DuckDB views → compare with last known state → upload to S3 if changed.
async fn sync_primary(
    s3: &S3Client,
    conn: &Arc<std::sync::Mutex<duckdb::Connection>>,
    config: &SyncConfig,
    local_catalog: &mut Catalog,
    last_etag: &mut Option<String>,
) -> Result<(), String> {
    // Scan DuckDB for current views
    let conn_clone = conn.clone();
    let instance_id = config.instance_id.clone();
    let scanned = tokio::task::spawn_blocking(move || {
        let conn = conn_clone
            .lock()
            .map_err(|e| format!("Lock poisoned: {e}"))?;
        scan_local_views(&conn, &instance_id)
    })
    .await
    .map_err(|e| format!("spawn_blocking failed: {e}"))??;

    // Compare views — if unchanged, just do a health-check HEAD
    if scanned.views == local_catalog.views && local_catalog.version > 0 {
        let _ = s3.head_object().await; // health check, ignore errors
        return Ok(());
    }

    // Views changed (or first iteration), upload new catalog
    let mut upload = scanned;
    upload.version = local_catalog.version + 1;
    upload.bump_version(&config.instance_id);

    let json =
        serde_json::to_string_pretty(&upload).map_err(|e| format!("JSON serialize: {e}"))?;

    let new_etag = s3
        .put_object(&json, last_etag.as_deref())
        .await
        .map_err(|e| format!("{e}"))?;

    tracing::info!(
        "Primary uploaded catalog v{} ({} views)",
        upload.version,
        upload.views.len()
    );

    *local_catalog = upload;
    *last_etag = Some(new_etag);
    Ok(())
}

/// Replica sync: HEAD S3 → compare etag → GET if changed → reconcile → execute DDL.
async fn sync_replica(
    s3: &S3Client,
    conn: &Arc<std::sync::Mutex<duckdb::Connection>>,
    _config: &SyncConfig,
    local_catalog: &mut Catalog,
    last_etag: &mut Option<String>,
) -> Result<(), String> {
    // Check if catalog exists and has changed
    let head = s3.head_object().await.map_err(|e| format!("{e}"))?;

    if !head.exists {
        // No catalog in S3 yet — nothing to do
        return Ok(());
    }

    // Compare etags — skip if unchanged
    if let (Some(remote_etag), Some(local_etag)) = (&head.etag, &*last_etag) {
        if remote_etag == local_etag {
            return Ok(());
        }
    }

    // Download the catalog
    let (json, etag) = s3.get_object().await.map_err(|e| format!("{e}"))?;
    let remote_catalog: Catalog =
        serde_json::from_str(&json).map_err(|e| format!("Invalid catalog JSON: {e}"))?;

    // Compute DDL diff
    let ddl_commands = reconcile_local(local_catalog, &remote_catalog);

    if !ddl_commands.is_empty() {
        // Execute DDL on local DuckDB
        let conn_clone = conn.clone();
        let cmds = ddl_commands.clone();
        tokio::task::spawn_blocking(move || {
            let conn = conn_clone
                .lock()
                .map_err(|e| format!("Lock poisoned: {e}"))?;
            for cmd in &cmds {
                conn.execute_batch(cmd)
                    .map_err(|e| format!("DDL failed: {e}: {cmd}"))?;
            }
            Ok::<(), String>(())
        })
        .await
        .map_err(|e| format!("spawn_blocking failed: {e}"))??;

        tracing::info!(
            "Replica applied {} DDL commands (v{} → v{})",
            ddl_commands.len(),
            local_catalog.version,
            remote_catalog.version
        );
    }

    *local_catalog = remote_catalog;
    *last_etag = etag;
    Ok(())
}

/// Scan DuckDB `duckdb_views()` to build a Catalog from current state.
fn scan_local_views(conn: &duckdb::Connection, instance_id: &str) -> Result<Catalog, String> {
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

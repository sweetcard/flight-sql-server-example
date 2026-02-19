use std::sync::Arc;
use std::time::Duration;

use crate::catalog::reconcile::reconcile_local;
use crate::catalog::s3::S3Client;
use crate::catalog::sync::{scan_local_views, CatalogState};
use crate::catalog::Catalog;
use crate::error::FlightSqlError;

/// Maximum concurrent CAS DDL attempts per instance. CAS is a global
/// serialization point (only one write can succeed per S3 round-trip),
/// so allowing too many concurrent attempts just wastes retries.
/// 2 permits allow pipelining: one CAS in-flight while the next prepares.
const DDL_CONCURRENCY: usize = 2;

/// Default timeout for the entire DDL operation (semaphore wait + CAS retries).
/// Prevents clients from hanging indefinitely under high DDL contention.
const DDL_TIMEOUT: Duration = Duration::from_secs(30);

/// CatalogManager owns the shared catalog state and provides CAS DDL operations
/// for multi-instance mode. All instances are peer-equal — any instance can
/// execute DDL through the three-phase CAS protocol.
pub struct CatalogManager {
    s3: S3Client,
    /// Protects local_catalog + last_etag + sync_conn during concurrent access.
    /// Both CAS DDL and the sync loop hold this for their entire operation
    /// to prevent sync_conn modifications from interleaving.
    catalog_mutex: tokio::sync::Mutex<CatalogInner>,
    /// Dedicated DuckDB connection for catalog sync operations
    sync_conn: Arc<std::sync::Mutex<duckdb::Connection>>,
    /// Health state shared with the sync loop
    state: Arc<CatalogState>,
    /// Unique identifier for this instance
    instance_id: String,
    /// Bounds the number of concurrent CAS DDL attempts per instance.
    /// Excess requests queue behind the semaphore (with timeout) instead of
    /// flooding S3 with conflicting CAS writes.
    ddl_semaphore: tokio::sync::Semaphore,
}

struct CatalogInner {
    local_catalog: Catalog,
    last_etag: Option<String>,
}

impl CatalogManager {
    /// Create a new CatalogManager.
    pub fn new(
        s3: S3Client,
        sync_conn: Arc<std::sync::Mutex<duckdb::Connection>>,
        state: Arc<CatalogState>,
        instance_id: String,
    ) -> Self {
        let local_catalog = Catalog::new(&instance_id);
        Self {
            s3,
            catalog_mutex: tokio::sync::Mutex::new(CatalogInner {
                local_catalog,
                last_etag: None,
            }),
            sync_conn,
            state,
            instance_id,
            ddl_semaphore: tokio::sync::Semaphore::new(DDL_CONCURRENCY),
        }
    }

    /// Execute DDL via three-phase CAS commit against S3.
    ///
    /// Holds `catalog_mutex` throughout each attempt to prevent the sync loop
    /// from modifying sync_conn concurrently. Released only during backoff sleep
    /// on CAS conflict, then re-acquired for the retry.
    ///
    /// 1. **Read**: GET catalog.json + ETag from S3
    /// 2. **Modify**: Reconcile S3 catalog into sync_conn, apply DDL, scan views
    /// 3. **CAS write**: PUT with If-Match ETag
    /// 4. **Update**: Update local_catalog + last_etag
    /// 5. On 412 conflict → release lock, sleep, re-acquire, retry
    pub async fn execute_ddl_cas(&self, sql: &str, max_retries: u32) -> Result<(), FlightSqlError> {
        let mut attempt = 0u32;

        loop {
            // Hold catalog_mutex for the entire CAS cycle. This prevents
            // the sync loop from modifying sync_conn between our reconcile
            // and scan, which would cause view loss.
            let mut inner = self.catalog_mutex.lock().await;

            // Phase 1: Read current catalog from S3
            let (current_catalog, current_etag) = self.read_catalog_from_s3().await?;

            // Phase 2: Reconcile + apply DDL + scan (under catalog_mutex)
            let local_catalog = inner.local_catalog.clone();
            let new_catalog = self
                .apply_ddl_inner(sql, &current_catalog, &local_catalog)
                .await?;

            // Phase 3: CAS write to S3
            let json = serde_json::to_string_pretty(&new_catalog)
                .map_err(|e| FlightSqlError::Internal(format!("JSON serialize: {e}")))?;

            match self
                .s3
                .put_object(&json, current_etag.as_deref())
                .await
            {
                Ok(new_etag) => {
                    // Phase 4: Update local state (already holding catalog_mutex)
                    inner.local_catalog = new_catalog.clone();
                    inner.last_etag = Some(new_etag);
                    self.state.record_success();

                    tracing::info!(
                        "[CAS DDL] Applied v{} ({} views): {}",
                        new_catalog.version,
                        new_catalog.views.len(),
                        truncate_sql(sql, 80)
                    );
                    return Ok(());
                }
                Err(FlightSqlError::CatalogConflict { .. }) if attempt < max_retries => {
                    // Release lock before sleeping so the sync loop can proceed
                    drop(inner);
                    attempt += 1;
                    // Exponential backoff capped at 2s, plus random jitter to
                    // de-correlate retries across competing instances.
                    let base_ms = std::cmp::min(100 * 2u64.pow(attempt), 2000);
                    let jitter_ms = rand::random::<u64>() % (base_ms / 2 + 1);
                    let delay = std::time::Duration::from_millis(base_ms + jitter_ms);
                    tracing::warn!(
                        "[CAS DDL] Conflict (attempt {}/{}), retrying in {:?}: {}",
                        attempt,
                        max_retries,
                        delay,
                        truncate_sql(sql, 60)
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(FlightSqlError::CatalogConflict { .. }) => {
                    return Err(FlightSqlError::CatalogConflict {
                        retries: max_retries,
                    });
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Execute DDL with bounded concurrency and an overall timeout.
    ///
    /// This is the public entry point for DDL from client requests.
    /// It prevents client hangs by:
    /// 1. Limiting concurrent CAS attempts via semaphore (excess requests queue)
    /// 2. Wrapping everything in a timeout — if the deadline expires, the client
    ///    gets `DeadlineExceeded` instead of blocking forever
    ///
    /// The inner `execute_ddl_cas` does the actual CAS retry loop.
    pub async fn execute_ddl_cas_bounded(
        &self,
        sql: &str,
        max_retries: u32,
    ) -> Result<(), FlightSqlError> {
        tokio::time::timeout(DDL_TIMEOUT, async {
            // Acquire semaphore — queues behind other DDL if at capacity.
            // The timeout above covers this wait too, so it can't block forever.
            let _permit = self
                .ddl_semaphore
                .acquire()
                .await
                .map_err(|_| FlightSqlError::Internal("DDL semaphore closed".into()))?;

            self.execute_ddl_cas(sql, max_retries).await
        })
        .await
        .map_err(|_| {
            tracing::warn!(
                "[CAS DDL] Timeout after {}s (high contention): {}",
                DDL_TIMEOUT.as_secs(),
                truncate_sql(sql, 60)
            );
            FlightSqlError::DeadlineExceeded(format!(
                "DDL timed out after {}s due to high catalog contention",
                DDL_TIMEOUT.as_secs()
            ))
        })?
    }

    /// Read the current catalog from S3. Returns (Catalog, Option<ETag>).
    /// If the catalog doesn't exist yet, returns an empty catalog with no ETag.
    async fn read_catalog_from_s3(&self) -> Result<(Catalog, Option<String>), FlightSqlError> {
        let head = self.s3.head_object().await?;
        if !head.exists {
            return Ok((Catalog::new(&self.instance_id), None));
        }

        let (json, etag) = self.s3.get_object().await?;
        let catalog: Catalog = serde_json::from_str(&json)
            .map_err(|e| FlightSqlError::Internal(format!("Invalid catalog JSON: {e}")))?;
        Ok((catalog, etag))
    }

    /// Inner implementation of apply DDL. Called while catalog_mutex is held.
    /// Reconciles the S3 catalog into sync_conn, executes the new DDL, and scans.
    async fn apply_ddl_inner(
        &self,
        sql: &str,
        current_catalog: &Catalog,
        local_catalog: &Catalog,
    ) -> Result<Catalog, FlightSqlError> {
        let sql_owned = sql.to_string();
        let instance_id = self.instance_id.clone();
        let current_version = current_catalog.version;
        let remote_catalog = current_catalog.clone();
        let local_catalog = local_catalog.clone();
        let conn = self.sync_conn.clone();
        let new_views = tokio::task::spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| FlightSqlError::Internal(format!("Lock poisoned: {e}")))?;

            // Reconcile: bring sync_conn up to date with S3 catalog so that
            // views from other instances are present before we scan.
            let reconcile_cmds = reconcile_local(&local_catalog, &remote_catalog);
            for cmd in &reconcile_cmds {
                conn.execute_batch(cmd)
                    .map_err(|e| FlightSqlError::Internal(format!("Reconcile DDL failed: {e}: {cmd}")))?;
            }

            // Execute the new DDL
            conn.execute_batch(&sql_owned)
                .map_err(|e| FlightSqlError::Internal(format!("DDL failed: {e}")))?;

            // Scan the resulting views (now includes remote + new)
            scan_local_views(&conn, &instance_id)
                .map_err(|e| FlightSqlError::Internal(format!("View scan failed: {e}")))
        })
        .await
        .map_err(|e| FlightSqlError::Internal(format!("Task join error: {e}")))?
        .map(|cat| cat.views)?;

        // Build new catalog with incremented version
        let mut new_catalog = Catalog::new(&self.instance_id);
        new_catalog.views = new_views;
        new_catalog.version = current_version + 1;
        new_catalog.bump_version(&self.instance_id);

        Ok(new_catalog)
    }

    /// Called by the sync loop to check for and apply remote catalog changes.
    /// Returns true if changes were applied, false if catalog was up-to-date.
    pub async fn sync_once(&self) -> Result<bool, FlightSqlError> {
        let mut inner = self.catalog_mutex.lock().await;

        // HEAD to check if ETag has changed
        let head = self.s3.head_object().await?;

        if !head.exists {
            if !inner.local_catalog.views.is_empty() || inner.local_catalog.version > 0 {
                // Catalog was deleted from S3 — fail-closed
                return Err(FlightSqlError::Internal(
                    "Catalog object not found in S3 (possible accidental deletion)".to_string(),
                ));
            }
            // Not yet synced and no catalog exists — nothing to do
            return Ok(false);
        }

        // Compare ETags
        if let (Some(remote_etag), Some(local_etag)) = (&head.etag, &inner.last_etag) {
            if remote_etag == local_etag {
                return Ok(false); // No changes
            }
        }

        // Download and parse the remote catalog
        let (json, etag) = self.s3.get_object().await?;
        let remote_catalog: Catalog = serde_json::from_str(&json)
            .map_err(|e| FlightSqlError::Internal(format!("Invalid catalog JSON: {e}")))?;

        // Compute DDL diff
        let ddl_commands = reconcile_local(&inner.local_catalog, &remote_catalog);

        if !ddl_commands.is_empty() {
            // Execute DDL on local DuckDB
            let conn = self.sync_conn.clone();
            let cmds = ddl_commands.clone();
            tokio::task::spawn_blocking(move || {
                let conn = conn
                    .lock()
                    .map_err(|e| format!("Lock poisoned: {e}"))?;
                for cmd in &cmds {
                    conn.execute_batch(cmd)
                        .map_err(|e| format!("DDL failed: {e}: {cmd}"))?;
                }
                Ok::<(), String>(())
            })
            .await
            .map_err(|e| FlightSqlError::Internal(format!("Task join error: {e}")))?
            .map_err(|e| FlightSqlError::Internal(e))?;

            tracing::info!(
                "Sync applied {} DDL commands (v{} -> v{})",
                ddl_commands.len(),
                inner.local_catalog.version,
                remote_catalog.version
            );
        }

        inner.local_catalog = remote_catalog;
        inner.last_etag = etag;
        Ok(true)
    }

    /// Get a reference to the S3 client (for health checks).
    pub fn s3(&self) -> &S3Client {
        &self.s3
    }

    /// Get a reference to the CatalogState.
    pub fn state(&self) -> &Arc<CatalogState> {
        &self.state
    }
}

/// Truncate SQL for logging.
fn truncate_sql(sql: &str, max_len: usize) -> String {
    let trimmed = sql.trim();
    if trimmed.len() <= max_len {
        trimmed.to_string()
    } else {
        format!("{}...", &trimmed[..max_len])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_truncate_sql_short() {
        assert_eq!(truncate_sql("SELECT 1", 80), "SELECT 1");
    }

    #[test]
    fn test_truncate_sql_long() {
        let long = "A".repeat(100);
        let result = truncate_sql(&long, 50);
        assert_eq!(result.len(), 53); // 50 + "..."
        assert!(result.ends_with("..."));
    }

    #[test]
    fn test_truncate_sql_trims_whitespace() {
        assert_eq!(truncate_sql("  SELECT 1  ", 80), "SELECT 1");
    }
}

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::catalog::reconciler::reconcile_records;
use crate::catalog::{CatalogState, CatalogStore};
use crate::engine::Engine;
use crate::error::FlightSqlError;
use crate::middleware::metrics::ServerMetrics;

/// Background + on-demand SingleFlight catalog synchronizer for stateless `:memory:` replicas.
pub struct CatalogSyncer {
    store: Arc<dyn CatalogStore>,
    engine: Arc<Engine>,
    state: Arc<CatalogState>,
    metrics: ServerMetrics,
    /// SingleFlight mutex ensuring only one sync executes at a time; stores timestamp when the last sync started.
    sync_lock: Mutex<Option<Instant>>,
}

impl CatalogSyncer {
    pub fn new(
        store: Arc<dyn CatalogStore>,
        engine: Arc<Engine>,
        state: Arc<CatalogState>,
        metrics: ServerMetrics,
    ) -> Self {
        Self {
            store,
            engine,
            state,
            metrics,
            sync_lock: Mutex::new(None),
        }
    }

    /// Blocking startup full sync: ensures schema, loads all views, reconciles into `:memory:`.
    /// Must succeed before `/ready` transitions from `false` to `true`.
    pub async fn initial_sync(&self) -> Result<(), FlightSqlError> {
        let mut last_started = self.sync_lock.lock().await;
        *last_started = Some(Instant::now());
        let start = Instant::now();

        self.store.ensure_schema().await?;
        let (max_rev, records) = self.store.load_all().await?;

        let engine = self.engine.clone();
        let state = self.state.clone();
        let report = {
            let _ddl_guard = engine.ddl_mutex.lock().await;
            let engine_c = engine.clone();
            let state_c = state.clone();
            tokio::task::spawn_blocking(move || -> Result<_, String> {
                let conn = engine_c.open_dedicated_connection()?;
                Ok(reconcile_records(&conn, &records, &state_c))
            })
            .await
            .map_err(|e| FlightSqlError::Internal(format!("Initial sync join error: {e}")))?
            .map_err(FlightSqlError::Internal)?
        };

        self.state.advance_revision(max_rev);
        self.state.initial_sync_done.store(true, Ordering::SeqCst);
        self.state.mark_sync_success();

        self.metrics.catalog_version.set(max_rev);
        self.metrics.catalog_syncs_total.inc();
        self.metrics
            .catalog_broken_views_count
            .set(report.broken_views as i64);
        self.metrics.catalog_sync_lag_seconds.set(0);

        tracing::info!(
            revision = max_rev,
            applied_views = report.applied_views,
            broken_views = report.broken_views,
            elapsed_ms = start.elapsed().as_millis() as u64,
            "Initial catalog sync completed"
        );

        Ok(())
    }

    /// Incremental poll sync (protected by SingleFlight lock).
    pub async fn sync_once(&self) -> Result<usize, FlightSqlError> {
        let mut last_started = self.sync_lock.lock().await;
        *last_started = Some(Instant::now());
        self.sync_once_locked().await
    }

    async fn sync_once_locked(&self) -> Result<usize, FlightSqlError> {
        self.metrics.catalog_syncs_total.inc();

        let since_rev = self.state.applied_revision();
        let (new_rev, records) = match self.store.load_since(since_rev).await {
            Ok(v) => v,
            Err(e) => {
                let errs = self.state.mark_sync_error();
                self.metrics.catalog_sync_errors_total.inc();
                self.metrics
                    .catalog_sync_lag_seconds
                    .set(self.state.sync_lag_secs() as i64);
                tracing::warn!(
                    consecutive_errors = errs,
                    error = %e,
                    "Catalog incremental sync failed (serving from last known snapshot)"
                );
                return Err(e);
            }
        };

        let mut applied_count = 0usize;
        if !records.is_empty() {
            let engine = self.engine.clone();
            let state = self.state.clone();
            let report = {
                let _ddl_guard = engine.ddl_mutex.lock().await;
                let engine_c = engine.clone();
                let state_c = state.clone();
                tokio::task::spawn_blocking(move || -> Result<_, String> {
                    let conn = engine_c.open_dedicated_connection()?;
                    Ok(reconcile_records(&conn, &records, &state_c))
                })
                .await
                .map_err(|e| FlightSqlError::Internal(format!("Delta sync join error: {e}")))?
                .map_err(FlightSqlError::Internal)?
            };
            applied_count = report.applied_views + report.dropped_views;
            self.metrics
                .catalog_broken_views_count
                .set(report.broken_views as i64);
            tracing::info!(
                from_rev = since_rev,
                to_rev = new_rev,
                applied_views = report.applied_views,
                dropped_views = report.dropped_views,
                broken_views = report.broken_views,
                "Applied catalog incremental delta"
            );
        }

        self.state.advance_revision(new_rev);
        self.state.mark_sync_success();
        self.metrics.catalog_version.set(self.state.applied_revision());
        self.metrics.catalog_sync_lag_seconds.set(0);

        Ok(applied_count)
    }

    /// On-demand Read-Your-Writes synchronization barrier triggered on `Catalog Error: does not exist`.
    /// Uses true SingleFlight coalescing: concurrent misses arriving while a sync is in flight share
    /// that sync, whereas a miss arriving *after* a prior sync started always triggers a fresh pull
    /// (guaranteeing 0ms cross-replica RYW even under back-to-back multi-writer DDL bursts).
    pub async fn sync_now(&self) -> Result<usize, FlightSqlError> {
        let req_time = Instant::now();
        let mut last_started = self.sync_lock.lock().await;
        if let Some(prev_start) = *last_started {
            if prev_start >= req_time {
                // Another sync already started *after* this caller hit Catalog Error; coalesced!
                return Ok(0);
            }
        }
        *last_started = Some(Instant::now());
        self.sync_once_locked().await
    }

    /// Run background incremental polling loop until shutdown token is cancelled.
    pub async fn run_background_loop(
        self: Arc<Self>,
        poll_interval: Duration,
        shutdown: CancellationToken,
    ) {
        tracing::info!(
            poll_interval_ms = poll_interval.as_millis() as u64,
            "Catalog background sync loop started"
        );
        loop {
            tokio::select! {
                _ = tokio::time::sleep(poll_interval) => {},
                _ = shutdown.cancelled() => break,
            }
            let _ = self.sync_once().await;
        }
        tracing::info!("Catalog background sync loop stopped");
    }
}

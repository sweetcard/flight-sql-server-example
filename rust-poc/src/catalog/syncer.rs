use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::catalog::reconciler::{reconcile_records, snapshot_local_views};
use crate::catalog::{now_epoch_secs, CatalogState, CatalogStore};
use crate::engine::{quote_ident, Engine};
use crate::error::FlightSqlError;
use crate::middleware::metrics::ServerMetrics;

/// Interval (seconds) for automatic self-healing retry of quarantined `broken_views` (P0-04).
const QUARANTINE_RETRY_INTERVAL_SECS: u64 = 10;

struct SyncFlightState {
    last_started: Option<Instant>,
    last_error: Option<String>,
}

/// Background + on-demand SingleFlight catalog synchronizer for stateless `:memory:` replicas.
pub struct CatalogSyncer {
    store: Arc<dyn CatalogStore>,
    engine: Arc<Engine>,
    state: Arc<CatalogState>,
    metrics: ServerMetrics,
    /// SingleFlight mutex ensuring only one sync executes at a time and propagating outcome to coalesced waiters.
    sync_lock: Mutex<SyncFlightState>,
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
            sync_lock: Mutex::new(SyncFlightState {
                last_started: None,
                last_error: None,
            }),
        }
    }

    /// Blocking startup full sync: ensures schema, loads full snapshot (active + tombstones, P1-23),
    /// reconciles into `:memory:`, and only caches fingerprint after local confirmation (P0-04).
    /// Must succeed before `/ready` transitions from `false` to `true`.
    pub async fn initial_sync(&self) -> Result<(), FlightSqlError> {
        let mut flight = self.sync_lock.lock().await;
        flight.last_started = Some(Instant::now());
        let start = Instant::now();

        self.store.ensure_schema().await?;
        let delta = self.store.load_all().await?;

        let engine = self.engine.clone();
        let state = self.state.clone();
        let records = delta.records;
        let report = {
            let _ddl_guard = engine.ddl_mutex.lock().await;
            let engine_c = engine.clone();
            let state_c = state.clone();
            tokio::task::spawn_blocking(move || -> Result<_, String> {
                let conn = engine_c.open_dedicated_connection()?;

                // P1-23: Clean unmanaged local views (including any non-'main' orphan views from INIT_SQL)
                // BEFORE reconciling authoritative views so managed views are never broken by a post-drop!
                let auth_active: HashSet<&str> = records
                    .iter()
                    .filter(|r| !r.deleted)
                    .map(|r| r.view_name.as_str())
                    .collect();
                let mut pre_dropped = 0usize;
                let mut pre_failed_drops = 0usize;

                let local_views = snapshot_local_views(&conn)?;
                for local_name in local_views.keys() {
                    if !auth_active.contains(local_name.as_str()) {
                        let drop_sql = format!("DROP VIEW IF EXISTS main.{}", quote_ident(local_name));
                        match conn.execute_batch(&drop_sql) {
                            Ok(()) => pre_dropped += 1,
                            Err(e) => {
                                pre_failed_drops += 1;
                                tracing::error!(
                                    view = %local_name,
                                    error = %e,
                                    "Failed to drop unmanaged local main view during initial_sync"
                                );
                            }
                        }
                    }
                }

                // Also drop any non-'main' user views present in current database at cold start (P1-23)
                let mut non_main_views: Vec<(String, String)> = Vec::new();
                if let Ok(mut stmt) = conn.prepare(
                    "SELECT schema_name, view_name FROM duckdb_views() \
                     WHERE internal = false AND database_name = current_database() AND schema_name <> 'main'",
                ) {
                    if let Ok(rows) = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))) {
                        for row in rows.flatten() {
                            non_main_views.push(row);
                        }
                    }
                }
                for (schema_name, vname) in non_main_views {
                    let drop_sql = format!(
                        "DROP VIEW IF EXISTS {}.{}",
                        quote_ident(&schema_name),
                        quote_ident(&vname)
                    );
                    match conn.execute_batch(&drop_sql) {
                        Ok(()) => pre_dropped += 1,
                        Err(e) => {
                            pre_failed_drops += 1;
                            tracing::error!(
                                schema = %schema_name,
                                view = %vname,
                                error = %e,
                                "Failed to drop non-main orphan view during initial_sync"
                            );
                        }
                    }
                }

                let mut rep = reconcile_records(&conn, &records, &state_c);
                rep.dropped_views += pre_dropped;
                rep.failed_drops += pre_failed_drops;
                Ok(rep)
            })
            .await
            .map_err(|e| FlightSqlError::Internal(format!("Initial sync join error: {e}")))?
            .map_err(FlightSqlError::Internal)?
        };

        // P0-04: Do NOT mark initial_sync_done / ready if any authoritative drop failed!
        if report.failed_drops > 0 {
            let err_msg = format!(
                "Initial catalog sync had {} failed view drop(s); refusing readiness",
                report.failed_drops
            );
            flight.last_error = Some(err_msg.clone());
            return Err(FlightSqlError::Internal(err_msg));
        }

        self.state.set_applied_fingerprint(Some(delta.fingerprint));
        self.state.advance_revision(delta.head_rev);
        self.state.initial_sync_done.store(true, Ordering::SeqCst);
        self.state.mark_sync_success();
        flight.last_error = None;

        self.metrics.catalog_version.set(self.state.applied_revision());
        self.metrics.catalog_syncs_total.inc();
        self.metrics
            .catalog_broken_views_count
            .set(report.broken_views as i64);
        self.metrics.catalog_sync_lag_seconds.set(0);

        tracing::info!(
            revision = delta.head_rev,
            applied_views = report.applied_views,
            dropped_views = report.dropped_views,
            failed_drops = report.failed_drops,
            broken_views = report.broken_views,
            elapsed_ms = start.elapsed().as_millis() as u64,
            "Initial catalog sync completed"
        );

        Ok(())
    }

    /// Incremental poll sync (protected by SingleFlight lock).
    pub async fn sync_once(&self) -> Result<usize, FlightSqlError> {
        let mut flight = self.sync_lock.lock().await;
        flight.last_started = Some(Instant::now());
        let res = self.sync_once_locked(false).await;
        flight.last_error = res.as_ref().err().map(|e| e.to_string());
        res
    }

    /// Force-retry quarantined views (useful when dependencies recover or in tests).
    #[allow(dead_code)]
    pub async fn sync_once_retry_quarantined(&self) -> Result<usize, FlightSqlError> {
        let mut flight = self.sync_lock.lock().await;
        flight.last_started = Some(Instant::now());
        let res = self.sync_once_locked(true).await;
        flight.last_error = res.as_ref().err().map(|e| e.to_string());
        res
    }

    async fn sync_once_locked(&self, force_retry_quarantined: bool) -> Result<usize, FlightSqlError> {
        self.metrics.catalog_syncs_total.inc();

        let now = now_epoch_secs();
        let has_quarantined = !self.state.broken_views.is_empty();
        let last_q_retry = self
            .state
            .last_quarantine_retry_epoch
            .load(Ordering::Relaxed);
        let retry_quarantined = force_retry_quarantined
            || (has_quarantined
                && now.saturating_sub(last_q_retry) >= QUARANTINE_RETRY_INTERVAL_SECS);

        if retry_quarantined {
            self.state
                .last_quarantine_retry_epoch
                .store(now, Ordering::Relaxed);
        }

        // P0-03 & P0-04: Pass ONLY locally confirmed revisions to pure-read `load_delta`.
        // When retrying quarantined views, omit `quarantined_view_revs` and bypass cached fp
        // so quarantined views are re-fetched and self-heal once their dependency recovers!
        let effective_revs = self.state.snapshot_effective_revs(!retry_quarantined);
        let fp_for_poll = if retry_quarantined {
            None
        } else {
            self.state.last_applied_fingerprint()
        };

        let delta = match self
            .store
            .load_delta(&effective_revs, fp_for_poll.as_ref())
            .await
        {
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

        let since_rev = self.state.applied_revision();
        let mut applied_count = 0usize;
        let mut all_drops_ok = true;

        if !delta.records.is_empty() {
            let engine = self.engine.clone();
            let state = self.state.clone();
            let records = delta.records;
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
            all_drops_ok = report.failed_drops == 0;
            self.metrics
                .catalog_broken_views_count
                .set(report.broken_views as i64);
            tracing::info!(
                from_rev = since_rev,
                to_rev = delta.head_rev,
                applied_views = report.applied_views,
                dropped_views = report.dropped_views,
                failed_drops = report.failed_drops,
                broken_views = report.broken_views,
                "Applied catalog incremental delta"
            );
        }

        // P0-04: ONLY advance cached fingerprint & revision when local apply fully completed
        // with zero failed drops! If local open_dedicated_connection failed or task was cancelled
        // before reaching here, `last_applied_fingerprint` stays untouched so next poll retries.
        if all_drops_ok {
            self.state.set_applied_fingerprint(Some(delta.fingerprint));
            self.state.advance_revision(delta.head_rev);
            self.state.mark_sync_success();
            self.metrics
                .catalog_version
                .set(self.state.applied_revision());
            self.metrics.catalog_sync_lag_seconds.set(0);
            Ok(applied_count)
        } else {
            // P0-04: Never report Ok to caller when an authoritative DROP failed locally!
            self.state.set_applied_fingerprint(None);
            self.state.mark_sync_error();
            self.metrics.catalog_sync_errors_total.inc();
            Err(FlightSqlError::Internal(
                "Incremental catalog sync had failed local DROP VIEW operation(s)".to_string(),
            ))
        }
    }

    /// On-demand synchronization barrier triggered on `Catalog Error: does not exist`.
    /// Propagates the actual outcome of a coalesced sync to waiting callers (P1-06).
    pub async fn sync_now(&self) -> Result<usize, FlightSqlError> {
        let req_time = Instant::now();
        let mut flight = self.sync_lock.lock().await;
        if let Some(prev_start) = flight.last_started {
            if prev_start >= req_time {
                if let Some(ref err) = flight.last_error {
                    return Err(FlightSqlError::CatalogStore(format!(
                        "Coalesced catalog sync failed: {err}"
                    )));
                }
                return Ok(0);
            }
        }
        flight.last_started = Some(Instant::now());
        let res = self.sync_once_locked(false).await;
        flight.last_error = res.as_ref().err().map(|e| e.to_string());
        res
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use crate::catalog::memory_store::MemoryCatalogStore;
    use crate::catalog::ViewRecord;
    use crate::engine::EngineConfig;
    use crate::middleware::metrics::MetricsState;

    #[tokio::test]
    async fn test_p0_03_late_commit_a100_alongside_c102_never_missed() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state = Arc::new(CatalogState::new());
        let syncer = CatalogSyncer::new(store.clone(), engine.clone(), state.clone(), MetricsState::new().metrics);

        // Step 1: Replica syncs B=101
        store.insert_raw_record(ViewRecord {
            view_name: "v_b".into(),
            view_sql: "CREATE VIEW v_b AS SELECT 101 AS v".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 101,
        });
        syncer.initial_sync().await.unwrap();
        assert_eq!(state.applied_revision(), 101);

        // Step 2: Late-committing A=100 AND new C=102 become visible in the SAME poll!
        store.insert_raw_record(ViewRecord {
            view_name: "v_a".into(),
            view_sql: "CREATE VIEW v_a AS SELECT 100 AS v".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 100,
        });
        store.insert_raw_record(ViewRecord {
            view_name: "v_c".into(),
            view_sql: "CREATE VIEW v_c AS SELECT 102 AS v".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 102,
        });

        let applied = syncer.sync_once().await.unwrap();
        assert_eq!(applied, 2, "Both late-commit A=100 and C=102 must be applied");

        let conn = engine.open_dedicated_connection().unwrap();
        let va: i32 = conn.query_row("SELECT v FROM v_a", [], |r| r.get(0)).unwrap();
        let vb: i32 = conn.query_row("SELECT v FROM v_b", [], |r| r.get(0)).unwrap();
        let vc: i32 = conn.query_row("SELECT v FROM v_c", [], |r| r.get(0)).unwrap();
        assert_eq!((va, vb, vc), (100, 101, 102));
    }

    #[tokio::test]
    async fn test_p0_04_quarantined_view_self_heals_when_dependency_recovers() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state = Arc::new(CatalogState::new());
        let syncer = CatalogSyncer::new(store.clone(), engine.clone(), state.clone(), MetricsState::new().metrics);

        // Broken view referencing not-yet-created `v_dep` is quarantined at rev=1
        store.insert_raw_record(ViewRecord {
            view_name: "v_child".into(),
            view_sql: "CREATE VIEW v_child AS SELECT * FROM v_dep".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec!["v_dep".into()],
            deleted: false,
            revision: 1,
        });
        syncer.initial_sync().await.unwrap();
        assert!(state.broken_views.contains_key("v_child"));
        assert!(!state.applied_view_revs.contains_key("v_child"));

        // Later, `v_dep` is created (without touching `v_child`'s rev=1!)
        store.insert_raw_record(ViewRecord {
            view_name: "v_dep".into(),
            view_sql: "CREATE VIEW v_dep AS SELECT 777 AS x".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 2,
        });
        syncer.sync_once().await.unwrap();

        // Next quarantine retry heals `v_child` automatically with zero new DDL on `v_child`!
        let healed = syncer.sync_once_retry_quarantined().await.unwrap();
        assert_eq!(healed, 1);
        assert!(state.broken_views.is_empty());
        let conn = engine.open_dedicated_connection().unwrap();
        let x: i32 = conn.query_row("SELECT x FROM v_child", [], |r| r.get(0)).unwrap();
        assert_eq!(x, 777);
    }
}

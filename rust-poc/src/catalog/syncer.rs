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
/// Uses `Arc<Mutex<SyncFlightState>>` + detached `tokio::spawn` tasks owning `ddl_mutex` so an
/// RPC timeout or client cancel on `sync_now()` can NEVER release `ddl_mutex` while a blocking
/// `reconcile_records` replay is still running (closes R4-P0-01).
pub struct CatalogSyncer {
    store: Arc<dyn CatalogStore>,
    engine: Arc<Engine>,
    state: Arc<CatalogState>,
    metrics: ServerMetrics,
    /// SingleFlight mutex ensuring only one sync executes at a time and propagating outcome to coalesced waiters.
    sync_lock: Arc<Mutex<SyncFlightState>>,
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
            sync_lock: Arc::new(Mutex::new(SyncFlightState {
                last_started: None,
                last_error: None,
            })),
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

                // Also drop any non-'main' user views present in current database at cold start (P1-23).
                // Propagate query errors strictly (never swallow via `if let Ok` / `.flatten()`).
                let mut non_main_views: Vec<(String, String)> = Vec::new();
                {
                    let mut stmt = conn
                        .prepare(
                            "SELECT schema_name, view_name FROM duckdb_views() \
                             WHERE internal = false AND database_name = current_database() AND schema_name <> 'main'",
                        )
                        .map_err(|e| format!("Prepare non-main cold-start check failed: {e}"))?;
                    let rows = stmt
                        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                        .map_err(|e| format!("Query non-main cold-start check failed: {e}"))?;
                    for row in rows {
                        non_main_views
                            .push(row.map_err(|e| format!("Read non-main cold-start row failed: {e}"))?);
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

    /// Incremental poll sync (protected by detached SingleFlight + owned `ddl_mutex`, closes R4-P0-01).
    pub async fn sync_once(&self) -> Result<usize, FlightSqlError> {
        self.spawn_detached_sync(false, None).await
    }

    /// Force-retry quarantined views (useful when dependencies recover or in tests).
    #[allow(dead_code)]
    pub async fn sync_once_retry_quarantined(&self) -> Result<usize, FlightSqlError> {
        self.spawn_detached_sync(true, None).await
    }

    /// On-demand synchronization barrier triggered on `Catalog Error: does not exist`.
    /// Runs inside a detached task owning BOTH `sync_lock` and `ddl_mutex` so an RPC deadline
    /// timeout or client disconnect NEVER releases `ddl_mutex` while a blocking `reconcile_records`
    /// replay is still in flight (closes R4-P0-01 & P1-06).
    pub async fn sync_now(&self) -> Result<usize, FlightSqlError> {
        self.spawn_detached_sync(false, Some(Instant::now())).await
    }

    async fn spawn_detached_sync(
        &self,
        force_retry_quarantined: bool,
        coalesce_req_time: Option<Instant>,
    ) -> Result<usize, FlightSqlError> {
        let store = self.store.clone();
        let engine = self.engine.clone();
        let state = self.state.clone();
        let metrics = self.metrics.clone();
        let sync_lock = self.sync_lock.clone();

        let handle = tokio::spawn(async move {
            let mut flight = sync_lock.lock_owned().await;
            if let Some(req_time) = coalesce_req_time {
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
            }
            flight.last_started = Some(Instant::now());
            let res = sync_once_detached_locked(
                store,
                engine,
                state,
                metrics,
                force_retry_quarantined,
            )
            .await;
            flight.last_error = res.as_ref().err().map(|e| e.to_string());
            res
        });

        handle
            .await
            .map_err(|e| FlightSqlError::Internal(format!("Catalog sync task panicked: {e}")))?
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

/// Detached incremental sync worker body holding BOTH `sync_lock` (from caller) and
/// `engine.ddl_mutex` (owned across `reconcile_records` + state publication) so RPC timeout
/// can NEVER release `ddl_mutex` while a blocking replay is still running (closes R4-P0-01).
async fn sync_once_detached_locked(
    store: Arc<dyn CatalogStore>,
    engine: Arc<Engine>,
    state: Arc<CatalogState>,
    metrics: ServerMetrics,
    force_retry_quarantined: bool,
) -> Result<usize, FlightSqlError> {
    metrics.catalog_syncs_total.inc();

    let now = now_epoch_secs();
    let has_quarantined = !state.broken_views.is_empty();
    let last_q_retry = state.last_quarantine_retry_epoch.load(Ordering::Relaxed);
    let retry_quarantined = force_retry_quarantined
        || (has_quarantined
            && now.saturating_sub(last_q_retry) >= QUARANTINE_RETRY_INTERVAL_SECS);

    if retry_quarantined {
        state.last_quarantine_retry_epoch.store(now, Ordering::Relaxed);
    }

    let effective_revs = state.snapshot_effective_revs(!retry_quarantined);
    let fp_for_poll = if retry_quarantined {
        None
    } else {
        state.last_applied_fingerprint()
    };

    let delta = match store.load_delta(&effective_revs, fp_for_poll.as_ref()).await {
        Ok(v) => v,
        Err(e) => {
            let errs = state.mark_sync_error();
            metrics.catalog_sync_errors_total.inc();
            metrics
                .catalog_sync_lag_seconds
                .set(state.sync_lag_secs() as i64);
            tracing::warn!(
                consecutive_errors = errs,
                error = %e,
                "Catalog incremental sync failed (serving from last known snapshot)"
            );
            return Err(e);
        }
    };

    let since_rev = state.applied_revision();
    let mut applied_count = 0usize;

    if !delta.records.is_empty() {
        let _ddl_guard = engine.ddl_mutex.clone().lock_owned().await;
        let engine_c = engine.clone();
        let state_c = state.clone();
        let records = delta.records;
        let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
            let conn = engine_c.open_dedicated_connection()?;
            Ok(reconcile_records(&conn, &records, &state_c))
        })
        .await
        .map_err(|e| FlightSqlError::Internal(format!("Delta sync join error: {e}")))?
        .map_err(FlightSqlError::Internal)?;

        applied_count = report.applied_views + report.dropped_views;
        let all_drops_ok = report.failed_drops == 0;
        metrics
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

        if all_drops_ok {
            state.set_applied_fingerprint(Some(delta.fingerprint));
            state.advance_revision(delta.head_rev);
            state.mark_sync_success();
            metrics.catalog_version.set(state.applied_revision());
            metrics.catalog_sync_lag_seconds.set(0);
            return Ok(applied_count);
        } else {
            state.set_applied_fingerprint(None);
            state.mark_sync_error();
            metrics.catalog_sync_errors_total.inc();
            return Err(FlightSqlError::Internal(
                "Incremental catalog sync had failed local DROP VIEW operation(s)".to_string(),
            ));
        }
    }

    state.set_applied_fingerprint(Some(delta.fingerprint));
    state.advance_revision(delta.head_rev);
    state.mark_sync_success();
    metrics.catalog_version.set(state.applied_revision());
    metrics.catalog_sync_lag_seconds.set(0);
    Ok(applied_count)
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

    #[tokio::test]
    async fn test_r4_p0_01_sync_timeout_keeps_locks_and_prevents_old_replay_overwriting_r2() {
        use std::collections::HashMap;
        use async_trait::async_trait;
        use tokio::sync::Notify;
        use crate::catalog::{AppliedMutationResult, CatalogDelta, CatalogFingerprint, CatalogMutation};

        struct PausingStore {
            inner: MemoryCatalogStore,
            entered_delta: Arc<Notify>,
            release_delta: Arc<Notify>,
        }

        #[async_trait]
        impl CatalogStore for PausingStore {
            async fn ensure_schema(&self) -> Result<(), FlightSqlError> {
                self.inner.ensure_schema().await
            }
            async fn load_all(&self) -> Result<CatalogDelta, FlightSqlError> {
                self.inner.load_all().await
            }
            async fn load_delta(
                &self,
                applied_revs: &HashMap<String, i64>,
                last_applied_fp: Option<&CatalogFingerprint>,
            ) -> Result<CatalogDelta, FlightSqlError> {
                let delta = self.inner.load_delta(applied_revs, last_applied_fp).await?;
                self.entered_delta.notify_one();
                self.release_delta.notified().await;
                Ok(delta)
            }
            async fn apply_mutations(
                &self,
                mutations: &[CatalogMutation],
                updated_by: &str,
            ) -> Result<Vec<AppliedMutationResult>, FlightSqlError> {
                self.inner.apply_mutations(mutations, updated_by).await
            }
        }

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let store = Arc::new(PausingStore {
            inner: MemoryCatalogStore::new(),
            entered_delta: entered.clone(),
            release_delta: release.clone(),
        });
        store.inner.insert_raw_record(ViewRecord {
            view_name: "v_sync_race".into(),
            view_sql: "CREATE VIEW v_sync_race AS SELECT 1 AS ver".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 1,
        });

        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state = Arc::new(CatalogState::new());
        let syncer = CatalogSyncer::new(store.clone(), engine.clone(), state.clone(), MetricsState::new().metrics);

        // Start sync_now (pulling R1) and time out the RPC waiter while detached sync is paused
        let ent1 = entered.clone();
        let ent1_fut = ent1.notified();
        let timed_out = tokio::time::timeout(Duration::from_millis(60), syncer.sync_now()).await;
        assert!(timed_out.is_err(), "sync_now RPC wait should time out while store is paused");
        ent1_fut.await;

        // Detached sync MUST still hold sync_lock so a subsequent sync does not race it
        assert!(syncer.sync_lock.try_lock().is_err(), "R4-P0-01: sync_lock released early on timeout!");

        // Meanwhile R2 is committed in the store; release R1 sync, then run R2 sync
        release.notify_waiters();
        // Wait for detached R1 sync to finish cleanly
        let _g = syncer.sync_lock.lock().await;
        drop(_g);

        store.inner.insert_raw_record(ViewRecord {
            view_name: "v_sync_race".into(),
            view_sql: "CREATE VIEW v_sync_race AS SELECT 2 AS ver".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 2,
        });
        let rel2 = release.clone();
        let ent2 = entered.clone();
        tokio::spawn(async move {
            ent2.notified().await;
            rel2.notify_one();
        });
        syncer.sync_once().await.unwrap();

        let conn = engine.open_dedicated_connection().unwrap();
        let ver: i32 = conn
            .query_row("SELECT ver FROM v_sync_race", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ver, 2, "Local DuckDB must hold R2 (ver=2) without R1 overwrite!");
    }
}

use std::collections::HashMap;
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
    pub(crate) state: Arc<CatalogState>,
    metrics: ServerMetrics,
    /// Optional list of critical view names that MUST be present and non-broken before `/ready=true` (FA-P1-08).
    critical_views: Vec<String>,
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
            critical_views: Vec::new(),
            sync_lock: Arc::new(Mutex::new(SyncFlightState {
                last_started: None,
                last_error: None,
            })),
        }
    }

    pub fn with_critical_views(mut self, critical_views: Vec<String>) -> Self {
        self.critical_views = critical_views;
        self
    }

    /// Blocking startup full sync: ensures schema, loads full snapshot (active + tombstones, P1-23),
    /// reconciles into `:memory:`, and only caches fingerprint after local confirmation (P0-04).
    /// Must succeed before `/ready` transitions from `false` to `true`.
    pub async fn initial_sync(&self) -> Result<(), FlightSqlError> {
        let mut flight = self.sync_lock.lock().await;
        flight.last_started = Some(Instant::now());
        let start = Instant::now();
        self.state.initial_sync_done.store(false, Ordering::SeqCst);
        *self
            .state
            .catalog_digest
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = None;

        self.store.ensure_schema().await?;
        let delta = self.store.load_all().await?;

        let engine = self.engine.clone();
        let state = self.state.clone();
        let records = delta.records;
        let active_total = records.iter().filter(|r| !r.deleted).count();
        let critical_views = self.critical_views.clone();
        let (report, missing_critical, backfill, digest) = {
            let _ddl_guard = engine.ddl_mutex.lock().await;
            let engine_c = engine.clone();
            let state_c = state.clone();
            tokio::task::spawn_blocking(move || -> Result<_, String> {
                let conn = engine_c.open_dedicated_connection()?;

                // P1-23 / FA-P1-08 / FA-P1-10: Drop ALL pre-existing local user views in `main`
                // BEFORE reconciling authoritative views from CatalogStore. In stateless multi-instance
                // mode, CatalogStore is the single authoritative source of truth for `main` views;
                // clearing pre-existing `INIT_SQL` views first guarantees that if an authoritative
                // upstream view fails & gets quarantined, no downstream view can bind against a stale
                // pre-existing local upstream!
                let mut pre_dropped = 0usize;
                let mut pre_failed_drops = 0usize;

                let local_views = snapshot_local_views(&conn)?;
                for local_name in local_views.keys() {
                    let drop_sql = format!("DROP VIEW IF EXISTS main.{}", quote_ident(local_name));
                    match conn.execute_batch(&drop_sql) {
                        Ok(()) => pre_dropped += 1,
                        Err(e) => {
                            pre_failed_drops += 1;
                            tracing::error!(
                                view = %local_name,
                                error = %crate::config::sanitize_error_message(&e.to_string()),
                                "Failed to drop pre-existing local main view during initial_sync"
                            );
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
                                error = %crate::config::sanitize_error_message(&e.to_string()),
                                "Failed to drop non-main orphan view during initial_sync"
                            );
                        }
                    }
                }

                // A repeated cold start dropped every physical view, so no previous
                // per-object acknowledgement is still valid.
                state_c.applied_view_revs.clear();
                state_c.applied_view_meta.clear();
                state_c.managed_views.replace_local(std::iter::empty())?;
                let mut rep = reconcile_records(&conn, &records, &state_c);
                rep.dropped_views += pre_dropped;
                rep.failed_drops += pre_failed_drops;

                // FA-P1-08: Verify every configured critical view is present, non-quarantined, AND
                // actually bindable (`SELECT * FROM main."<v>" LIMIT 0` via zero-exec prepare) so
                // broken indirect dependencies are caught before `/ready` becomes true!
                let mut missing_crit = Vec::new();
                if !critical_views.is_empty() {
                    let post_local = snapshot_local_views(&conn)?;
                    let post_keys: HashMap<String, String> = post_local
                        .keys()
                        .map(|k| (crate::catalog::canonical_view_key(k), k.clone()))
                        .collect();
                    for cv in &critical_views {
                        let ckey = crate::catalog::canonical_view_key(cv);
                        if state_c.is_broken(cv) {
                            missing_crit.push(cv.clone());
                            continue;
                        }
                        let Some(actual_name) = post_keys.get(&ckey) else {
                            missing_crit.push(cv.clone());
                            continue;
                        };
                        let probe_sql = format!("SELECT * FROM main.{} LIMIT 0", quote_ident(actual_name));
                        if let Err(e) = conn.prepare(&probe_sql) {
                            tracing::error!(
                                view = %actual_name,
                                error = %crate::config::sanitize_error_message(&e.to_string()),
                                "Critical view failed post-sync bindability check; refusing readiness"
                            );
                            missing_crit.push(cv.clone());
                        }
                    }
                }
                if rep.digest_mismatch{return Err("Catalog definition digest mismatch".into());}
                let db:String=conn.query_row("SELECT current_database()",[],|r|r.get(0)).map_err(|e|e.to_string())?;
                let mut installed=HashMap::new();
                let mut stmt=conn.prepare("SELECT view_name,sql FROM duckdb_views() WHERE database_name=current_database() AND schema_name='main' AND NOT temporary AND NOT internal").map_err(|e|e.to_string())?;
                for row in stmt.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).map_err(|e|e.to_string())? {
                    let (name,sql)=row.map_err(|e|e.to_string())?;
                    installed.insert(super::canonical_view_key(&name),sql);
                }
                let mut entries=std::collections::BTreeMap::new();
                let mut backfill=Vec::new();
                for rec in records.iter().filter(|r|!r.deleted){
                    let k=super::canonical_view_key(&rec.view_name);
                    if state_c.is_broken(&k) {continue;}
                    let sql=installed.get(&k).ok_or("Missing installed definition")?;
                    let digest=super::sha256(sql);
                    if !state_c.managed_views.matches(&db,&k,sql) || rec.definition_digest.as_ref().is_some_and(|d| d!=&digest) {return Err(format!("Catalog digest mismatch for {k}"));}
                    if rec.definition_digest.is_none(){backfill.push((rec.view_name.clone(),rec.revision,digest.clone()));}
                    entries.insert(k,(rec.revision,rec.publish_gen,digest));
                }
                let hash=super::sha256(&serde_json::to_string(&entries).map_err(|e|e.to_string())?);
                Ok((rep, missing_crit,backfill,hash))
            })
            .await
            .map_err(|e| FlightSqlError::Internal(format!("Initial sync join error: {e}")))?
            .map_err(FlightSqlError::Internal)?
        };

        // P0-04 / FA-P1-08: Refuse readiness on failed drops, total active-view replay failure, or critical-view failure!
        if report.failed_drops > 0 {
            let err_msg = format!(
                "Initial catalog sync had {} failed view drop(s); refusing readiness",
                report.failed_drops
            );
            flight.last_error = Some(err_msg.clone());
            return Err(FlightSqlError::Internal(err_msg));
        }
        if active_total > 0 && report.applied_views == 0 && report.broken_views > 0 {
            let err_msg = format!(
                "Initial catalog sync failed ALL {} active view(s) ({} quarantined); refusing readiness",
                active_total, report.broken_views
            );
            flight.last_error = Some(err_msg.clone());
            return Err(FlightSqlError::Internal(err_msg));
        }
        if !missing_critical.is_empty() {
            let err_msg = format!(
                "Initial catalog sync missing/quarantined critical view(s) {:?}; refusing readiness",
                missing_critical
            );
            flight.last_error = Some(err_msg.clone());
            return Err(FlightSqlError::Internal(err_msg));
        }

        self.store.backfill(backfill).await?;
        *self
            .state
            .catalog_digest
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(digest.clone());
        tracing::info!(catalog_digest=%digest,"Verified cold catalog");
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

    pub async fn sync_now_for_views(
        &self,
        required: &crate::flight::required_views::Specs,
        deadline: Instant,
    ) -> Result<(), FlightSqlError> {
        tracing::info!(required = required.len(), "sync_now_for_views");
        tokio::time::timeout_at(deadline.into(), self.spawn_detached_sync(true, None))
            .await
            .map_err(|_| {
                FlightSqlError::DeadlineExceeded("View synchronization deadline".into())
            })??;
        Ok(())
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
    let has_unresolved_drops = state.has_unresolved_drop_failures();
    let last_q_retry = state.last_quarantine_retry_epoch.load(Ordering::Relaxed);
    let retry_quarantined = force_retry_quarantined
        || has_unresolved_drops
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
                error = %crate::config::sanitize_error_message(&e.to_string()),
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

        // FA-P1-08: Readiness (`drop_failure_unhealthy`) is maintained strictly per-object inside
        // `CatalogState::unresolved_drop_failures` (updated by `reconcile_records`). An unrelated
        // successful delta NEVER clears an unresolved drop failure on another view!
        if all_drops_ok && !state.has_unresolved_drop_failures() {
            let cur_rev = state.applied_revision();
            if delta.head_rev >= cur_rev {
                state.set_applied_fingerprint(Some(delta.fingerprint));
            } else {
                // An overlapping local DDL committed a newer revision while this delta was in-flight;
                // do not cache the stale fingerprint so the next poll reconciles cleanly.
                state.set_applied_fingerprint(None);
            }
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
                "Incremental catalog sync has unresolved local DROP VIEW failure(s)".to_string(),
            ));
        }
    }

    if state.has_unresolved_drop_failures() {
        state.set_applied_fingerprint(None);
        return Err(FlightSqlError::Internal(
            "Catalog sync still has unresolved local DROP VIEW failure(s)".to_string(),
        ));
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
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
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
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "v_a".into(),
            view_sql: "CREATE VIEW v_a AS SELECT 100 AS v".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 100,
        });
        store.insert_raw_record(ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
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

        // Broken view referencing not-yet-created `v_dep` is quarantined at rev=1;
        // because 100% of active views failed, initial_sync refuses readiness (FA-P1-08) while quarantining `v_child`.
        store.insert_raw_record(ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "v_child".into(),
            view_sql: "CREATE VIEW v_child AS SELECT * FROM v_dep".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec!["v_dep".into()],
            deleted: false,
            revision: 1,
        });
        assert!(
            syncer.initial_sync().await.is_err(),
            "FA-P1-08: initial_sync must refuse readiness when all active views fail"
        );
        assert!(state.broken_views.contains_key("v_child"));
        assert!(!state.applied_view_revs.contains_key("v_child"));

        // Later, `v_dep` is created (without touching `v_child`'s rev=1!)
        store.insert_raw_record(ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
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
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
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
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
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

    #[tokio::test]
    async fn test_fa_p1_08_quarantined_view_drops_stale_d1_atomic_comments_and_critical_views() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state = Arc::new(CatalogState::new());

        // Pre-populate stale local D1 (simulating INIT_SQL or previous definition)
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE VIEW v_stale AS SELECT 1 AS old_val;")
                .unwrap();
        }

        // Authoritative store has healthy `v_ok`, broken D2 for `v_stale`, and a view whose column comment fails
        store.insert_raw_record(ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "v_ok".into(),
            view_sql: "CREATE VIEW v_ok AS SELECT 10 AS a".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 1,
        });
        store.insert_raw_record(ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "v_stale".into(),
            view_sql: "CREATE VIEW v_stale AS SELECT x FROM missing_upstream_tbl".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec!["missing_upstream_tbl".into()],
            deleted: false,
            revision: 2,
        });
        let mut bad_col_comments = BTreeMap::new();
        bad_col_comments.insert("nonexistent_col".to_string(), "should_rollback".to_string());
        store.insert_raw_record(ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "v_half_comment".into(),
            view_sql: "CREATE VIEW v_half_comment AS SELECT 7 AS a".into(),
            view_comment: Some("v_comment".into()),
            column_comments: bad_col_comments,
            depends_on: vec![],
            deleted: false,
            revision: 3,
        });

        // 1. With `v_stale` configured as a critical view, initial_sync MUST refuse readiness!
        let strict_syncer = CatalogSyncer::new(
            store.clone(),
            engine.clone(),
            state.clone(),
            MetricsState::new().metrics,
        )
        .with_critical_views(vec!["v_stale".into()]);
        assert!(
            strict_syncer.initial_sync().await.is_err(),
            "FA-P1-08 VIOLATED: initial_sync passed despite quarantined critical view!"
        );

        // 2. Stale local D1 for `v_stale` MUST have been DROPPED (never served!) AND `v_half_comment`
        //    MUST have rolled back atomically so no half-updated view exists locally!
        {
            let conn = engine.open_dedicated_connection().unwrap();
            assert!(
                conn.query_row("SELECT * FROM v_stale", [], |r| r.get::<_, i32>(0))
                    .is_err(),
                "FA-P1-08 VIOLATED: stale local D1 remained queryable after D2 quarantine!"
            );
            assert!(
                conn.query_row("SELECT * FROM v_half_comment", [], |r| r.get::<_, i32>(0))
                    .is_err(),
                "FA-P1-08 VIOLATED: view whose column comment failed was left behind half-updated!"
            );
            let ok_v: i32 = conn
                .query_row("SELECT a FROM v_ok", [], |r| r.get(0))
                .unwrap();
            assert_eq!(ok_v, 10);
        }

        // 3. Restore upstream dependency for `v_stale` -> critical view recovers & initial_sync succeeds!
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch(
                "CREATE TABLE missing_upstream_tbl (x INT); INSERT INTO missing_upstream_tbl VALUES (99);",
            )
            .unwrap();
        }
        strict_syncer.initial_sync().await.unwrap();
        let conn = engine.open_dedicated_connection().unwrap();
        let recovered: i32 = conn
            .query_row("SELECT x FROM v_stale", [], |r| r.get(0))
            .unwrap();
        assert_eq!(recovered, 99);
    }

    #[tokio::test]
    async fn test_r3_fa_p1_08_stale_delta_after_quarantine_cold_start_bind_and_drop_unhealthy() {
        use crate::middleware::health::HealthState;

        // 1. Stale delta `r2` arriving AFTER `r3` quarantine MUST NOT resurrect `r2` or clear `r3` quarantine!
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let health = HealthState::new();
        health.set_ready(true);
        assert!(health.is_ready());

        let state = Arc::new(
            CatalogState::new().with_drop_failure_flag(health.catalog_unhealthy.clone()),
        );
        state.mark_quarantined("v_q", 3, "upstream broken at r3".into());
        // Attempt to confirm an older rev 2 -> quarantine at r3 MUST remain intact!
        state.confirm_applied("v_q", 2);
        assert!(state.broken_views.contains_key("v_q"));
        assert_eq!(state.quarantined_view_revs.get("v_q").map(|r| *r.value()), Some(3));

        // Reconcile older rev 2 record -> MUST be skipped cleanly without reviving local view!
        let stale_r2 = ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "v_q".into(),
            view_sql: "CREATE VIEW v_q AS SELECT 2 AS stale".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 2,
        };
        {
            let conn = engine.open_dedicated_connection().unwrap();
            let rpt = reconcile_records(&conn, &[stale_r2], &state);
            assert_eq!(rpt.applied_views, 0);
            assert!(conn.query_row("SELECT * FROM v_q", [], |r| r.get::<_, i32>(0)).is_err());
        }

        // 2. Runtime `drop_failure_unhealthy` immediately revokes `/ready` (503)!
        state.drop_failure_unhealthy.store(true, Ordering::SeqCst);
        assert!(!health.is_ready());
        state.drop_failure_unhealthy.store(false, Ordering::SeqCst);
        assert!(health.is_ready());

        // 3. Cold-start `initial_sync`: drops pre-existing local INIT_SQL view AND fails bindability
        //    check if a critical downstream view becomes unbindable!
        let store = Arc::new(MemoryCatalogStore::new());
        let engine2 = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        {
            let conn = engine2.open_dedicated_connection().unwrap();
            conn.execute_batch(
                "CREATE VIEW init_only_stale AS SELECT 1 AS x;
                 CREATE VIEW crit_downstream AS SELECT * FROM init_only_stale;",
            )
            .unwrap();
        }
        // Authoritative store does NOT have `init_only_stale`, only `crit_downstream` referencing a missing view
        // Wait: `crit_downstream` fails to create because `init_only_stale` was dropped BEFORE reconcile!
        store.insert_raw_record(ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "crit_downstream".into(),
            view_sql: "CREATE VIEW crit_downstream AS SELECT * FROM init_only_stale".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 1,
        });
        let state2 = Arc::new(CatalogState::new());
        let syncer2 = CatalogSyncer::new(
            store,
            engine2.clone(),
            state2,
            MetricsState::new().metrics,
        )
        .with_critical_views(vec!["crit_downstream".into()]);
        assert!(
            syncer2.initial_sync().await.is_err(),
            "FA-P1-08: pre-existing local view must be purged before initial_sync and missing critical view must fail readiness!"
        );
        let conn2 = engine2.open_dedicated_connection().unwrap();
        assert!(conn2.query_row("SELECT * FROM init_only_stale", [], |r| r.get::<_, i32>(0)).is_err());
    }

    #[tokio::test]
    async fn test_r4_fa_p1_08_drop_failure_persists_across_unrelated_delta_until_resolved() {
        use crate::middleware::health::HealthState;

        let store = Arc::new(MemoryCatalogStore::new());
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let health = HealthState::new();
        health.set_ready(true);
        let state = Arc::new(
            CatalogState::new().with_drop_failure_flag(health.catalog_unhealthy.clone()),
        );
        let syncer = CatalogSyncer::new(
            store.clone(),
            engine.clone(),
            state.clone(),
            MetricsState::new().metrics,
        );

        // Create a local TABLE named `v_stuck` so `DROP VIEW IF EXISTS main."v_stuck"` genuinely
        // FAILS in DuckDB (`Catalog Error: Existing object v_stuck is of type Table, not type View`)!
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE TABLE v_stuck AS SELECT 1 AS old_stale;")
                .unwrap();
        }
        // Authoritative store marks `v_stuck` as deleted at rev=2
        store.insert_raw_record(ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "v_stuck".into(),
            view_sql: "CREATE VIEW v_stuck AS SELECT 1 AS x".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: true,
            revision: 2,
        });

        // Step 1: Reconcile (same path for BOTH inline refresh & background sync) fails local DROP ->
        //         `unresolved_drop_failures` tracks `v_stuck` and `/ready` immediately flips to false!
        assert!(syncer.sync_once().await.is_err());
        assert!(!health.is_ready(), "FA-P1-08: /ready must be 503 after local DROP failure!");
        assert!(state.has_unresolved_drop_failure("v_stuck"));

        // Step 2: Unrelated healthy view `v_other` commits at rev=3 -> sync applies `v_other`
        //         AND retries `v_stuck` (which still fails!), so `/ready` MUST REMAIN 503!
        store.insert_raw_record(ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "v_other".into(),
            view_sql: "CREATE VIEW v_other AS SELECT 42 AS val".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 3,
        });
        assert!(
            syncer.sync_once().await.is_err(),
            "FA-P1-08: unrelated healthy delta MUST NOT mask unresolved drop failure!"
        );
        assert!(
            !health.is_ready(),
            "FA-P1-08 VIOLATED: unrelated delta prematurely restored /ready to 200!"
        );
        {
            let conn = engine.open_dedicated_connection().unwrap();
            let v: i32 = conn
                .query_row("SELECT val FROM v_other", [], |r| r.get(0))
                .unwrap();
            assert_eq!(v, 42);
        }

        // Step 3: Remove blocking local table -> next sync drops/confirms `v_stuck`, clears
        //         `unresolved_drop_failures`, and restores `/ready` to 200!
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("DROP TABLE v_stuck;").unwrap();
        }
        syncer.sync_once().await.unwrap();
        assert!(!state.has_unresolved_drop_failures());
        assert!(health.is_ready(), "FA-P1-08: /ready must recover to 200 once stuck drop resolves!");
    }
}

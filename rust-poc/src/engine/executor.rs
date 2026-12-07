use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow_schema::Schema;
use duckdb::{Connection, InterruptHandle};
use futures::Stream;
use tokio::sync::{mpsc, oneshot, OwnedMutexGuard, OwnedSemaphorePermit};
use tonic::Status;

use crate::catalog::coordinator::CatalogCoordinator;
use crate::catalog::syncer::CatalogSyncer;
use crate::config::redact_sql;
use crate::engine::classify::{check_policy, classify_sql, SqlClassification, StatementKind};
use crate::engine::params::arrow_params_to_duckdb_rows;
use crate::engine::pool::ExecSlot;
use crate::engine::schema::introspect_prepared_schemas;
use crate::engine::Engine;
use crate::error::FlightSqlError;
use crate::middleware::metrics::ServerMetrics;
use crate::middleware::query_gate::QueryGate;
use crate::run_mode::RunMode;

/// Per-transaction DuckDB connection paired with interrupt safety slot.
pub struct TxnConn {
    pub conn: Connection,
    pub interrupt_handle: Arc<InterruptHandle>,
    pub exec_slot: Arc<Mutex<ExecSlot>>,
}

impl TxnConn {
    pub fn new(conn: Connection) -> Self {
        let interrupt_handle = conn.interrupt_handle();
        Self {
            conn,
            interrupt_handle,
            exec_slot: Arc::new(Mutex::new(ExecSlot::default())),
        }
    }
}

/// Target connection for execution: either autocommit pool or an explicit transaction.
pub enum ConnTarget {
    Pooled,
    Txn(Arc<tokio::sync::Mutex<TxnConn>>),
}

/// Output of zero-side-effect statement preparation.
pub struct PreparedSchemaResult {
    pub dataset_schema: Arc<Schema>,
    pub parameter_schema: Arc<Schema>,
    /// Present only if an unpreparable read-only query (e.g. PIVOT) was spooled during prepare.
    pub spooled_key: Option<Vec<u8>>,
}

/// Drop guard inside `spawn_blocking` that clears `in_duckdb = false` as soon as DuckDB exits.
struct ExecActiveDrop {
    slot: Arc<Mutex<ExecSlot>>,
    epoch: u64,
}

impl Drop for ExecActiveDrop {
    fn drop(&mut self) {
        if let Ok(mut g) = self.slot.lock() {
            if g.epoch == self.epoch {
                g.in_duckdb = false;
            }
        }
    }
}

/// Stream wrapper that interrupts ONLY the matching execution epoch if the gRPC client disconnects early.
pub struct InterruptibleBatchStream {
    rx: mpsc::Receiver<Result<RecordBatch, Status>>,
    slot: Arc<Mutex<ExecSlot>>,
    interrupt_handle: Arc<InterruptHandle>,
    epoch: u64,
    finished: bool,
}

impl Stream for InterruptibleBatchStream {
    type Item = Result<RecordBatch, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(None) => {
                self.finished = true;
                Poll::Ready(None)
            }
            Poll::Ready(Some(item)) => Poll::Ready(Some(item)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for InterruptibleBatchStream {
    fn drop(&mut self) {
        if !self.finished {
            if let Ok(g) = self.slot.lock() {
                if g.epoch == self.epoch && g.in_duckdb {
                    self.interrupt_handle.interrupt();
                }
            }
        }
    }
}

/// Unified query/DML/DDL execution pipeline shared across all Flight SQL RPC endpoints.
pub struct Executor {
    pub engine: Arc<Engine>,
    pub query_gate: Arc<QueryGate>,
    pub metrics: ServerMetrics,
    pub coordinator: Option<Arc<CatalogCoordinator>>,
    pub syncer: Option<Arc<CatalogSyncer>>,
}

impl Executor {
    pub fn new(
        engine: Arc<Engine>,
        query_gate: Arc<QueryGate>,
        metrics: ServerMetrics,
        coordinator: Option<Arc<CatalogCoordinator>>,
        syncer: Option<Arc<CatalogSyncer>>,
    ) -> Self {
        Self {
            engine,
            query_gate,
            metrics,
            coordinator,
            syncer,
        }
    }

    /// Compute effective execution timeout honoring tiered server defaults and client `grpc-timeout`.
    pub fn effective_timeout(
        &self,
        cls: &SqlClassification,
        client_timeout: Option<Duration>,
    ) -> Option<Duration> {
        let server_secs = if cls.is_copy_to
            || matches!(
                cls.kind,
                StatementKind::CatalogDdl | StatementKind::PhysicalTableDdl
            ) {
            self.engine.config.copy_timeout
        } else {
            self.engine.config.query_timeout
        };
        let server_dur = if server_secs > 0 {
            Some(Duration::from_secs(server_secs))
        } else {
            None
        };
        match (server_dur, client_timeout) {
            (Some(s), Some(c)) => Some(s.min(c)),
            (Some(s), None) => Some(s),
            (None, Some(c)) => Some(c),
            (None, None) => None,
        }
    }

    /// Zero-side-effect preparation / schema introspection for both Statement and PreparedStatement flows.
    pub async fn prepare_statement(
        &self,
        sql: &str,
        target: ConnTarget,
        role: &str,
        client_timeout: Option<Duration>,
    ) -> Result<PreparedSchemaResult, Status> {
        let cls = classify_sql(sql);
        let in_txn = matches!(target, ConnTarget::Txn(_));
        check_policy(
            &cls,
            self.engine.config.readonly,
            self.engine.config.run_mode,
            role,
            self.engine.config.has_admin_password,
            in_txn,
        )
        .map_err(Status::from)?;

        if self.engine.config.print_queries {
            tracing::info!("[Prepare] {}", redact_sql(sql));
        }

        // First attempt: C API introspect (ZERO side effects)
        let mut attempt = 0u8;
        loop {
            let engine = self.engine.clone();
            let sql_owned = sql.to_string();
            let cls_clone = cls.clone();
            let introspect_res = tokio::task::spawn_blocking(move || {
                let raw = engine.open_raw_connection()?;
                introspect_prepared_schemas(&raw, &sql_owned, &cls_clone)
            })
            .await
            .map_err(|e| Status::internal(format!("Prepare task join error: {e}")))?;

            match introspect_res {
                Ok(info) => {
                    return Ok(PreparedSchemaResult {
                        dataset_schema: info.dataset_schema,
                        parameter_schema: info.parameter_schema,
                        spooled_key: None,
                    });
                }
                Err(err_msg) => {
                    // Explicit VARIANT rejection: return immediately as INVALID_ARGUMENT
                    if err_msg.contains("VARIANT column") {
                        return Err(Status::invalid_argument(err_msg));
                    }

                    // Cross-replica 0ms RYW: if view missing in MultiInstance mode, sync_now() and retry once
                    if attempt == 0
                        && is_catalog_missing_error(&err_msg)
                        && self.syncer.is_some()
                    {
                        attempt += 1;
                        if let Some(ref syncer) = self.syncer {
                            let _ = syncer.sync_now().await;
                        }
                        continue;
                    }

                    // Fallback A: Transaction referencing a session TEMP TABLE (not visible to fresh C API conn)
                    if let ConnTarget::Txn(ref txn_arc) = target {
                        if cls.kind == StatementKind::Dml && !cls.has_returning {
                            return Ok(PreparedSchemaResult {
                                dataset_schema: Arc::new(Schema::empty()),
                                parameter_schema: Arc::new(Schema::empty()),
                                spooled_key: None,
                            });
                        }
                        if cls.kind == StatementKind::Query && cls.statement_count == 1 {
                            return self
                                .fallback_introspect_on_txn(sql, txn_arc.clone(), &cls, client_timeout)
                                .await;
                        }
                    }

                    // Fallback B: Unpreparable read-only query (e.g. PIVOT/UNPIVOT/SUMMARIZE/SHOW)
                    if cls.kind == StatementKind::Query
                        && cls.is_read_only_unpreparable_candidate
                        && cls.statement_count == 1
                    {
                        return self
                            .fallback_spool_unpreparable_query(sql, target, &cls, client_timeout)
                            .await;
                    }

                    return Err(Status::internal(format!("Prepare failed: {err_msg}")));
                }
            }
        }
    }

    async fn fallback_introspect_on_txn(
        &self,
        sql: &str,
        txn_arc: Arc<tokio::sync::Mutex<TxnConn>>,
        cls: &SqlClassification,
        client_timeout: Option<Duration>,
    ) -> Result<PreparedSchemaResult, Status> {
        let trimmed = sql.trim().trim_end_matches(';');
        let probe_sql = format!("SELECT * FROM ({trimmed}) AS __probe LIMIT 0");
        let guard = txn_arc.clone().lock_owned().await;

        let probe_res = tokio::task::spawn_blocking(move || -> Result<Arc<Schema>, String> {
            let mut stmt = guard.conn.prepare(&probe_sql).map_err(|e| e.to_string())?;
            let stream = stmt.stream_arrow([]).map_err(|e| e.to_string())?;
            Ok(stream.get_schema())
        })
        .await
        .map_err(|e| Status::internal(format!("Txn probe join error: {e}")))?;

        match probe_res {
            Ok(schema) => Ok(PreparedSchemaResult {
                dataset_schema: schema,
                parameter_schema: Arc::new(Schema::empty()),
                spooled_key: None,
            }),
            Err(_) => {
                self.fallback_spool_unpreparable_query(
                    sql,
                    ConnTarget::Txn(txn_arc),
                    cls,
                    client_timeout,
                )
                .await
            }
        }
    }

    async fn fallback_spool_unpreparable_query(
        &self,
        sql: &str,
        target: ConnTarget,
        cls: &SqlClassification,
        client_timeout: Option<Duration>,
    ) -> Result<PreparedSchemaResult, Status> {
        let (schema, batches) = self.execute_collect_batches(sql, target, &[], cls, client_timeout).await?;
        let key = uuid::Uuid::new_v4().as_bytes().to_vec();
        self.engine
            .spool
            .insert(key.clone(), schema.clone(), batches)
            .map_err(Status::resource_exhausted)?;
        self.metrics
            .spool_bytes
            .set(self.engine.spool.total_bytes() as i64);

        Ok(PreparedSchemaResult {
            dataset_schema: schema,
            parameter_schema: Arc::new(Schema::empty()),
            spooled_key: Some(key),
        })
    }

    /// Execute a query and return a streaming `(Schema, InterruptibleBatchStream)` using DuckDB `stream_arrow`.
    /// Never uses `query_arrow` (prevents mid-stream panic/truncation).
    pub async fn execute_stream(
        &self,
        sql: &str,
        target: ConnTarget,
        params: &[RecordBatch],
        role: &str,
        client_timeout: Option<Duration>,
    ) -> Result<(Arc<Schema>, Pin<Box<dyn Stream<Item = Result<RecordBatch, Status>> + Send>>), Status> {
        let cls = classify_sql(sql);
        let in_txn = matches!(target, ConnTarget::Txn(_));
        check_policy(
            &cls,
            self.engine.config.readonly,
            self.engine.config.run_mode,
            role,
            self.engine.config.has_admin_password,
            in_txn,
        )
        .map_err(Status::from)?;

        // Non-query statements invoked via DoGet (e.g. ADBC `cur.execute(ddl)` + `fetch_arrow_table()`):
        // Execute ONCE via `execute_update` and return an empty stream matching GetFlightInfo's empty schema.
        let is_non_query = matches!(
            cls.kind,
            StatementKind::CatalogDdl
                | StatementKind::TempDdl
                | StatementKind::PhysicalTableDdl
                | StatementKind::CopyTo
                | StatementKind::SecretDdl
                | StatementKind::SessionSet
                | StatementKind::Transaction
        ) || (cls.kind == StatementKind::Dml && !cls.has_returning);

        if is_non_query {
            self.execute_update(sql, target, params, role, client_timeout).await?;
            let empty_schema = Arc::new(Schema::empty());
            let empty_stream = futures::stream::empty::<Result<RecordBatch, Status>>();
            return Ok((empty_schema, Box::pin(empty_stream)));
        }

        if self.engine.config.print_queries {
            tracing::info!("[Query/Stream] {}", redact_sql(sql));
        }

        let timeout = self.effective_timeout(&cls, client_timeout);
        let param_rows = arrow_params_to_duckdb_rows(params).map_err(Status::invalid_argument)?;

        // Retry once on `Catalog Error: does not exist` in MultiInstance mode (0ms cross-pod RYW)
        let mut attempt = 0u8;
        loop {
            let txn_clone = match &target {
                ConnTarget::Pooled => None,
                ConnTarget::Txn(t) => Some(t.clone()),
            };
            let res = self
                .execute_stream_once(
                    sql,
                    txn_clone,
                    param_rows.clone(),
                    cls.is_dirty_session,
                    timeout,
                )
                .await;

            match res {
                Ok(ok) => return Ok(ok),
                Err(status) => {
                    if attempt == 0
                        && is_catalog_missing_error(status.message())
                        && self.syncer.is_some()
                    {
                        attempt += 1;
                        if let Some(ref syncer) = self.syncer {
                            let _ = syncer.sync_now().await;
                        }
                        continue;
                    }
                    return Err(status);
                }
            }
        }
    }

    async fn execute_stream_once(
        &self,
        sql: &str,
        txn_arc: Option<Arc<tokio::sync::Mutex<TxnConn>>>,
        param_rows: Vec<Vec<duckdb::types::Value>>,
        mark_dirty: bool,
        timeout: Option<Duration>,
    ) -> Result<(Arc<Schema>, Pin<Box<dyn Stream<Item = Result<RecordBatch, Status>> + Send>>), Status> {
        let permit = self.query_gate.acquire_owned().await.map_err(|e| {
            self.metrics.query_gate_rejections_total.inc();
            e
        })?;

        let (schema_tx, schema_rx) = oneshot::channel::<Result<Arc<Schema>, Status>>();
        let (batch_tx, batch_rx) = mpsc::channel::<Result<RecordBatch, Status>>(8);
        let (done_tx, done_rx) = oneshot::channel::<()>();

        let deadline = timeout.map(|d| Instant::now() + d);
        let sql_owned = sql.to_string();
        let rt_handle = tokio::runtime::Handle::current();

        enum Lease {
            Pooled(deadpool::managed::Object<crate::engine::pool::DuckDbManager>),
            Txn(OwnedMutexGuard<TxnConn>),
        }

        let (lease, slot, interrupt_handle) = match txn_arc {
            Some(arc) => {
                let guard = arc.lock_owned().await;
                let slot = guard.exec_slot.clone();
                let ih = guard.interrupt_handle.clone();
                (Lease::Txn(guard), slot, ih)
            }
            None => {
                self.metrics.pool_borrows_total.inc();
                let obj = self.engine.pool.get().await.map_err(|e| {
                    self.metrics.pool_borrow_errors_total.inc();
                    Status::internal(format!("Pool acquire error: {e}"))
                })?;
                self.metrics.pool_active_connections.inc();
                let slot = obj.exec_slot();
                let ih = obj.interrupt_handle();
                (Lease::Pooled(obj), slot, ih)
            }
        };

        // Allocate unique execution epoch BEFORE spawning worker & watchdog
        let epoch = {
            let mut g = slot.lock().unwrap();
            g.epoch = g.epoch.wrapping_add(1);
            g.in_duckdb = true;
            g.epoch
        };

        // Timeout watchdog: interrupts ONLY this exact epoch if still executing inside DuckDB
        if let Some(dur) = timeout {
            let wd_slot = slot.clone();
            let wd_ih = interrupt_handle.clone();
            let wd_metrics = self.metrics.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = done_rx => {}
                    _ = tokio::time::sleep(dur) => {
                        if let Ok(g) = wd_slot.lock() {
                            if g.epoch == epoch && g.in_duckdb {
                                wd_metrics.query_timeouts_total.inc();
                                wd_ih.interrupt();
                            }
                        }
                    }
                }
            });
        }

        let metrics_drop = self.metrics.clone();
        let worker_slot = slot.clone();
        tokio::task::spawn_blocking(move || {
            let _permit: OwnedSemaphorePermit = permit;
            let _active_guard = ExecActiveDrop {
                slot: worker_slot,
                epoch,
            };
            let is_pooled = matches!(lease, Lease::Pooled(_));
            let mut lease = lease;

            let mut schema_tx = Some(schema_tx);
            let result: Result<(), Status> = (|| {
                let conn: &Connection = match &mut lease {
                    Lease::Pooled(p) => {
                        if mark_dirty {
                            p.mark_dirty();
                        }
                        p.conn()
                    }
                    Lease::Txn(t) => &t.conn,
                };

                let mut stmt = conn
                    .prepare(&sql_owned)
                    .map_err(|e| map_duckdb_err(e, deadline))?;

                let first_params = param_rows.first().map(|r| r.as_slice()).unwrap_or(&[]);
                let refs: Vec<&dyn duckdb::ToSql> =
                    first_params.iter().map(|v| v as &dyn duckdb::ToSql).collect();

                let mut stream = stmt
                    .stream_arrow(refs.as_slice())
                    .map_err(|e| map_duckdb_err(e, deadline))?;

                let schema = stream.get_schema();
                if let Some(tx) = schema_tx.take() {
                    if tx.send(Ok(schema)).is_err() {
                        return Ok(());
                    }
                }

                // Stream batches with explicit mid-stream error propagation & bounded send timeout
                for batch_res in &mut stream {
                    match batch_res {
                        Ok(batch) => {
                            let send_wait = deadline
                                .map(|dl| dl.saturating_duration_since(Instant::now()))
                                .unwrap_or(Duration::from_secs(300));
                            if send_wait.is_zero() {
                                let _ = batch_tx.try_send(Err(Status::deadline_exceeded(
                                    "Query streaming deadline exceeded",
                                )));
                                break;
                            }
                            match rt_handle.block_on(batch_tx.send_timeout(Ok(batch), send_wait)) {
                                Ok(()) => {}
                                Err(tokio::sync::mpsc::error::SendTimeoutError::Timeout(_)) => {
                                    tracing::warn!("Slow Flight consumer timed out; terminating stream");
                                    break;
                                }
                                Err(tokio::sync::mpsc::error::SendTimeoutError::Closed(_)) => {
                                    break;
                                }
                            }
                        }
                        Err(e) => {
                            let st = map_duckdb_err(e, deadline);
                            let _ = rt_handle.block_on(
                                batch_tx.send_timeout(Err(st), Duration::from_secs(5)),
                            );
                            break;
                        }
                    }
                }
                Ok(())
            })();

            if let Err(st) = result {
                if let Some(tx) = schema_tx.take() {
                    let _ = tx.send(Err(st));
                }
            }

            let _ = done_tx.send(());
            drop(lease);
            if is_pooled {
                metrics_drop.pool_active_connections.dec();
            }
        });

        let schema = schema_rx
            .await
            .map_err(|_| Status::internal("Query worker terminated before producing schema"))??;

        let stream = InterruptibleBatchStream {
            rx: batch_rx,
            slot,
            interrupt_handle,
            epoch,
            finished: false,
        };
        Ok((schema, Box::pin(stream)))
    }

    /// Execute a query and collect all batches (used for metadata queries and unpreparable PIVOT spooling).
    pub async fn execute_collect_batches(
        &self,
        sql: &str,
        target: ConnTarget,
        params: &[RecordBatch],
        cls: &SqlClassification,
        client_timeout: Option<Duration>,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>), Status> {
        use futures::StreamExt;
        let timeout = self.effective_timeout(cls, client_timeout);
        let param_rows = arrow_params_to_duckdb_rows(params).map_err(Status::invalid_argument)?;
        let txn_arc = match target {
            ConnTarget::Pooled => None,
            ConnTarget::Txn(t) => Some(t),
        };

        let (schema, mut stream) = self
            .execute_stream_once(sql, txn_arc, param_rows, cls.is_dirty_session, timeout)
            .await?;

        let mut batches = Vec::new();
        while let Some(item) = stream.next().await {
            batches.push(item?);
        }
        Ok((schema, batches))
    }

    /// Execute a parameterized metadata query directly with DuckDB `Value` parameters.
    pub async fn execute_metadata_query(
        &self,
        sql: &str,
        params: Vec<duckdb::types::Value>,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>), Status> {
        let conn = self.engine.pool.get().await.map_err(|e| {
            self.metrics.pool_borrow_errors_total.inc();
            Status::internal(format!("Pool acquire error: {e}"))
        })?;
        self.metrics.pool_borrows_total.inc();
        self.metrics.pool_active_connections.inc();

        let sql_owned = sql.to_string();
        let metrics = self.metrics.clone();
        let res = tokio::task::spawn_blocking(move || -> Result<(Arc<Schema>, Vec<RecordBatch>), String> {
            let mut stmt = conn.conn().prepare(&sql_owned).map_err(|e| e.to_string())?;
            let refs: Vec<&dyn duckdb::ToSql> =
                params.iter().map(|v| v as &dyn duckdb::ToSql).collect();
            let stream = stmt.stream_arrow(refs.as_slice()).map_err(|e| e.to_string())?;
            let schema = stream.get_schema();
            let mut batches = Vec::new();
            for item in stream {
                batches.push(item.map_err(|e| e.to_string())?);
            }
            drop(conn);
            metrics.pool_active_connections.dec();
            Ok((schema, batches))
        })
        .await
        .map_err(|e| Status::internal(format!("Metadata task join error: {e}")))?
        .map_err(Status::internal)?;

        Ok(res)
    }

    /// Execute DDL / DML / COPY TO / SECRET / SET via a single authoritative pipeline.
    /// Routes `CatalogDdl` in `MultiInstance` mode through `CatalogCoordinator` (OceanBase/MySQL).
    pub async fn execute_update(
        &self,
        sql: &str,
        target: ConnTarget,
        params: &[RecordBatch],
        role: &str,
        client_timeout: Option<Duration>,
    ) -> Result<i64, Status> {
        let cls = classify_sql(sql);
        let in_txn = matches!(target, ConnTarget::Txn(_));
        check_policy(
            &cls,
            self.engine.config.readonly,
            self.engine.config.run_mode,
            role,
            self.engine.config.has_admin_password,
            in_txn,
        )
        .map_err(Status::from)?;

        if self.engine.config.print_queries {
            tracing::info!("[Update] {}", redact_sql(sql));
        }

        // Single authoritative Catalog DDL entry point in MultiInstance mode
        if cls.kind == StatementKind::CatalogDdl
            && self.engine.config.run_mode == RunMode::MultiInstance
        {
            let coord = self.coordinator.as_ref().ok_or_else(|| {
                Status::internal("CatalogCoordinator not initialized for multi-instance mode")
            })?;
            return coord.execute_catalog_ddl(sql).await.map_err(Status::from);
        }

        let permit = self.query_gate.acquire_owned().await.map_err(|e| {
            self.metrics.query_gate_rejections_total.inc();
            e
        })?;

        let is_local_ddl = matches!(
            cls.kind,
            StatementKind::CatalogDdl | StatementKind::PhysicalTableDdl
        );
        let ddl_guard = if is_local_ddl {
            Some(self.engine.ddl_mutex.clone().lock_owned().await)
        } else {
            None
        };

        let timeout = self.effective_timeout(&cls, client_timeout);
        let deadline = timeout.map(|d| Instant::now() + d);
        let param_rows = arrow_params_to_duckdb_rows(params).map_err(Status::invalid_argument)?;
        let mark_dirty = cls.is_dirty_session;
        let sql_owned = sql.to_string();

        enum Lease {
            Pooled(deadpool::managed::Object<crate::engine::pool::DuckDbManager>),
            Txn(OwnedMutexGuard<TxnConn>),
        }

        let (lease, slot, interrupt_handle) = match target {
            ConnTarget::Txn(arc) => {
                let guard = arc.lock_owned().await;
                let slot = guard.exec_slot.clone();
                let ih = guard.interrupt_handle.clone();
                (Lease::Txn(guard), slot, ih)
            }
            ConnTarget::Pooled => {
                self.metrics.pool_borrows_total.inc();
                let obj = self.engine.pool.get().await.map_err(|e| {
                    self.metrics.pool_borrow_errors_total.inc();
                    Status::internal(format!("Pool acquire error: {e}"))
                })?;
                self.metrics.pool_active_connections.inc();
                let slot = obj.exec_slot();
                let ih = obj.interrupt_handle();
                (Lease::Pooled(obj), slot, ih)
            }
        };

        let epoch = {
            let mut g = slot.lock().unwrap();
            g.epoch = g.epoch.wrapping_add(1);
            g.in_duckdb = true;
            g.epoch
        };

        let (done_tx, done_rx) = oneshot::channel::<()>();
        if let Some(dur) = timeout {
            let wd_slot = slot.clone();
            let wd_ih = interrupt_handle.clone();
            let wd_metrics = self.metrics.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = done_rx => {}
                    _ = tokio::time::sleep(dur) => {
                        if let Ok(g) = wd_slot.lock() {
                            if g.epoch == epoch && g.in_duckdb {
                                wd_metrics.query_timeouts_total.inc();
                                wd_ih.interrupt();
                            }
                        }
                    }
                }
            });
        }

        let metrics_drop = self.metrics.clone();
        let worker_slot = slot.clone();
        let res = tokio::task::spawn_blocking(move || -> Result<i64, Status> {
            let _permit = permit;
            let _ddl_guard = ddl_guard;
            let _active_guard = ExecActiveDrop {
                slot: worker_slot,
                epoch,
            };
            let is_pooled = matches!(lease, Lease::Pooled(_));
            let mut lease = lease;

            let out = (|| -> Result<i64, Status> {
                let conn: &Connection = match &mut lease {
                    Lease::Pooled(p) => {
                        if mark_dirty {
                            p.mark_dirty();
                        }
                        p.conn()
                    }
                    Lease::Txn(t) => &t.conn,
                };

                if !param_rows.is_empty() {
                    let mut stmt = conn
                        .prepare(&sql_owned)
                        .map_err(|e| map_duckdb_err(e, deadline))?;
                    let mut total_rows: i64 = 0;
                    for row in &param_rows {
                        let refs: Vec<&dyn duckdb::ToSql> =
                            row.iter().map(|v| v as &dyn duckdb::ToSql).collect();
                        let affected = stmt
                            .execute(refs.as_slice())
                            .map_err(|e| map_duckdb_err(e, deadline))?;
                        total_rows += affected as i64;
                    }
                    Ok(total_rows)
                } else if is_local_ddl || cls.statement_count > 1 {
                    conn.execute_batch(&sql_owned)
                        .map_err(|e| map_duckdb_err(e, deadline))?;
                    Ok(0)
                } else {
                    match conn.execute(&sql_owned, []) {
                        Ok(n) => Ok(n as i64),
                        Err(e) => {
                            // Some statements (e.g. COMMENT ON, SET, COPY) may work better via execute_batch
                            let msg = e.to_string();
                            if msg.contains("No statement to execute") {
                                Ok(0)
                            } else {
                                Err(map_duckdb_err(e, deadline))
                            }
                        }
                    }
                }
            })();

            let _ = done_tx.send(());
            drop(lease);
            if is_pooled {
                metrics_drop.pool_active_connections.dec();
            }
            out
        })
        .await
        .map_err(|e| Status::internal(format!("Update task join error: {e}")))?;

        res
    }
}

/// Detect DuckDB missing view/table errors that should trigger a cross-replica RYW sync retry.
pub fn is_catalog_missing_error(msg: &str) -> bool {
    msg.contains("Catalog Error")
        && (msg.contains("does not exist") || msg.contains("not found"))
}

fn map_duckdb_err(err: duckdb::Error, deadline: Option<Instant>) -> Status {
    let msg = err.to_string();
    if msg.contains("INTERRUPT") || msg.contains("Interrupted") {
        if deadline.map(|dl| Instant::now() >= dl).unwrap_or(false) {
            return Status::from(FlightSqlError::DeadlineExceeded(
                "Query exceeded execution timeout".to_string(),
            ));
        }
        return Status::cancelled("Query interrupted");
    }
    Status::from(FlightSqlError::DuckDb(err))
}

/// Parse gRPC standard `grpc-timeout` metadata header (e.g. `600S`, `5000m`, `10M`, `1H`).
pub fn parse_grpc_timeout(metadata: &tonic::metadata::MetadataMap) -> Option<Duration> {
    let raw = metadata.get("grpc-timeout")?.to_str().ok()?.trim();
    if raw.len() < 2 {
        return None;
    }
    let (num_str, unit) = raw.split_at(raw.len() - 1);
    let val: u64 = num_str.parse().ok()?;
    match unit {
        "H" => Some(Duration::from_secs(val.saturating_mul(3600))),
        "M" => Some(Duration::from_secs(val.saturating_mul(60))),
        "S" => Some(Duration::from_secs(val)),
        "m" => Some(Duration::from_millis(val)),
        "u" => Some(Duration::from_micros(val)),
        "n" => Some(Duration::from_nanos(val)),
        _ => None,
    }
}

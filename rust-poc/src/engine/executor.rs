use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow_schema::Schema;
use duckdb::{Connection, InterruptHandle};
use futures::Stream;
use tokio::sync::{mpsc, oneshot, OwnedMutexGuard};
use tonic::Status;

use crate::catalog::coordinator::CatalogCoordinator;
use crate::catalog::syncer::CatalogSyncer;
use crate::config::redact_sql;
use crate::engine::classify::{check_policy, classify_sql, SqlClassification, StatementKind};
use crate::engine::params::arrow_params_to_duckdb_rows;
use crate::engine::pool::ExecSlot;
use crate::engine::readonly_exec::{prepare_and_verify_readonly, ReadOnlyTxnRollbackGuard};
use crate::engine::schema::introspect_prepared_schemas;
use crate::engine::{Engine, RawConn, RawInterruptHandle};
use crate::error::FlightSqlError;
use crate::flight::transaction::TxnLease;
use crate::middleware::metrics::ServerMetrics;
use crate::middleware::query_gate::{QueryGate, QueryPermit};
use crate::run_mode::RunMode;

/// Unified interrupt handle supporting both `duckdb::Connection` and `RawConn`.
#[derive(Clone)]
pub enum ExecInterruptHandle {
    DuckDb(Arc<InterruptHandle>),
    Raw(RawInterruptHandle),
}

impl ExecInterruptHandle {
    pub fn interrupt(&self) {
        match self {
            Self::DuckDb(h) => h.interrupt(),
            Self::Raw(h) => h.interrupt(),
        }
    }
}

/// Execution backend inside an explicit Flight SQL transaction.
/// Restricted (`readonly` / non-admin) transactions ALWAYS use `ReadOnly(RawConn)` launched
/// with `BEGIN TRANSACTION READ ONLY` so Prepare and DoGet verify and execute on the exact
/// same kernel-enforced read-only connection and handle (closes P0-01).
pub enum TxnBackend {
    ReadWrite(Connection),
    ReadOnly(RawConn),
}

/// Per-transaction DuckDB connection paired with interrupt safety slot.
pub struct TxnConn {
    pub backend: TxnBackend,
    pub interrupt_handle: ExecInterruptHandle,
    pub exec_slot: Arc<Mutex<ExecSlot>>,
}

impl TxnConn {
    pub fn new(conn: Connection) -> Self {
        let interrupt_handle = ExecInterruptHandle::DuckDb(conn.interrupt_handle());
        Self {
            backend: TxnBackend::ReadWrite(conn),
            interrupt_handle,
            exec_slot: Arc::new(Mutex::new(ExecSlot::default())),
        }
    }

    pub fn new_readonly(raw: RawConn) -> Self {
        let interrupt_handle = ExecInterruptHandle::Raw(raw.interrupt_handle());
        Self {
            backend: TxnBackend::ReadOnly(raw),
            interrupt_handle,
            exec_slot: Arc::new(Mutex::new(ExecSlot::default())),
        }
    }

    pub fn exec_control_sql(&self, sql: &str) -> Result<(), String> {
        match &self.backend {
            TxnBackend::ReadWrite(conn) => conn.execute_batch(sql).map_err(|e| e.to_string()),
            TxnBackend::ReadOnly(raw) => raw.exec_ignore(sql),
        }
    }

    pub fn is_readonly(&self) -> bool {
        matches!(self.backend, TxnBackend::ReadOnly(_))
    }
}

/// Zero-overhead atomic execution & binder counters across all 5 observation points
/// (native binder entry, transaction probe, unpreparable spool, query stream start, update start)
/// enabling direct proof of zero binder entry AND zero downstream execution on rejected restricted requests (P0-01).
#[derive(Debug, Default)]
pub struct ExecAuditCounters {
    pub binder_prepare_starts: AtomicU64,
    pub txn_probe_starts: AtomicU64,
    pub spool_exec_starts: AtomicU64,
    pub stream_exec_starts: AtomicU64,
    pub update_exec_starts: AtomicU64,
}

impl ExecAuditCounters {
    #[cfg(test)]
    pub fn snapshot(&self) -> (u64, u64, u64, u64, u64) {
        (
            self.binder_prepare_starts.load(Ordering::Acquire),
            self.txn_probe_starts.load(Ordering::Acquire),
            self.spool_exec_starts.load(Ordering::Acquire),
            self.stream_exec_starts.load(Ordering::Acquire),
            self.update_exec_starts.load(Ordering::Acquire),
        )
    }
}

/// Target connection for execution: either autocommit pool or an explicit transaction lease.
pub enum ConnTarget {
    Pooled,
    Txn(TxnLease),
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

/// RAII guard that decrements `pool_active_connections` even on early error or panic (P2-04).
struct PoolActiveGuard {
    metrics: ServerMetrics,
}

impl PoolActiveGuard {
    fn new(metrics: ServerMetrics) -> Self {
        metrics.pool_active_connections.inc();
        Self { metrics }
    }
}

impl Drop for PoolActiveGuard {
    fn drop(&mut self) {
        self.metrics.pool_active_connections.dec();
    }
}

/// Helper to bound async waits (gate, pool, prepare, DDL) by a single absolute deadline (P1-18).
async fn await_with_deadline<F, T>(
    deadline: Option<Instant>,
    fut: F,
    msg: &'static str,
) -> Result<T, Status>
where
    F: std::future::Future<Output = T>,
{
    match deadline {
        None => Ok(fut.await),
        Some(dl) => {
            let rem = dl.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(Status::deadline_exceeded(msg));
            }
            tokio::time::timeout(rem, fut)
                .await
                .map_err(|_| Status::deadline_exceeded(msg))
        }
    }
}

/// Stream wrapper that interrupts ONLY the matching execution epoch if the gRPC client disconnects early,
/// surfaces any producer-side terminal error, and requires explicit `completed_ok` so an abnormally
/// terminated/panicking worker NEVER appears as clean OK EOF (P0-05).
pub struct InterruptibleBatchStream {
    rx: mpsc::Receiver<Result<RecordBatch, Status>>,
    terminal_err: Arc<Mutex<Option<Status>>>,
    completed_ok: Arc<AtomicBool>,
    slot: Arc<Mutex<ExecSlot>>,
    interrupt_handle: ExecInterruptHandle,
    epoch: u64,
    finished: bool,
}

impl Stream for InterruptibleBatchStream {
    type Item = Result<RecordBatch, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(None) => {
                self.finished = true;
                if let Some(err) = self
                    .terminal_err
                    .lock()
                    .ok()
                    .and_then(|mut g| g.take())
                {
                    return Poll::Ready(Some(Err(err)));
                }
                if !self.completed_ok.load(Ordering::Acquire) {
                    return Poll::Ready(Some(Err(Status::internal(
                        "Query worker terminated abnormally before stream completion",
                    ))));
                }
                Poll::Ready(None)
            }
            Poll::Ready(Some(item)) => {
                if item.is_err() {
                    self.finished = true;
                    if let Ok(mut g) = self.terminal_err.lock() {
                        *g = None;
                    }
                }
                Poll::Ready(Some(item))
            }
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
    pub audit: Arc<ExecAuditCounters>,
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
            audit: Arc::new(ExecAuditCounters::default()),
        }
    }

    #[cfg(test)]
    pub fn exec_audit_counters(&self) -> &Arc<ExecAuditCounters> {
        &self.audit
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
        sub: &str,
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

        let enforce_readonly_native = self.engine.config.readonly
            || (self.engine.config.has_admin_password && role != "admin");
        let prepare_deadline = self
            .effective_timeout(&cls, client_timeout)
            .map(|d| Instant::now() + d);

        // P0-01: Restricted (readonly / non-admin) Prepare runs strictly through single-connection
        // zero-execution native C API verify+introspect inside a frozen `BEGIN TRANSACTION READ ONLY`
        // snapshot (or the exact transaction's `TxnBackend::ReadOnly` connection).
        // NEVER runs `probe_schema_on_txn`, Fallback A, or Fallback B (zero execution guaranteed).
        if enforce_readonly_native {
            return self
                .prepare_readonly_statement(sql, target, &cls, prepare_deadline)
                .await;
        }

        // P1-22: Inside an explicit transaction, probe the transaction connection FIRST for
        // single queries so uncommitted / shadowing TEMP tables (even when string literals
        // contain `?` or `$`) report the exact transaction schema.
        if let ConnTarget::Txn(ref txn_lease) = target {
            if cls.kind == StatementKind::Query && cls.statement_count == 1 {
                let mut txn_attempt = 0u8;
                loop {
                    match await_with_deadline(
                        prepare_deadline,
                        self.probe_schema_on_txn(sql, txn_lease.clone()),
                        "Transaction prepare timed out",
                    )
                    .await?
                    {
                        Ok(schema) => {
                            return Ok(PreparedSchemaResult {
                                dataset_schema: schema,
                                parameter_schema: Arc::new(Schema::empty()),
                                spooled_key: None,
                            });
                        }
                        Err(err_msg) => {
                            if err_msg.contains("Transaction has already ended") {
                                return Err(Status::failed_precondition(err_msg));
                            }
                            if txn_attempt == 0
                                && is_catalog_missing_error(&err_msg)
                                && self.syncer.is_some()
                            {
                                txn_attempt += 1;
                                if let Some(ref syncer) = self.syncer {
                                    let _ = await_with_deadline(
                                        prepare_deadline,
                                        syncer.sync_now(),
                                        "Catalog sync timed out during transaction prepare",
                                    )
                                    .await?;
                                }
                                continue;
                            }
                            break;
                        }
                    }
                }
            }
        }

        // Standard path: C API introspect (ZERO side effects), bounded by prepare_deadline (P1-18)
        let mut attempt = 0u8;
        loop {
            let engine = self.engine.clone();
            let sql_owned = sql.to_string();
            let cls_clone = cls.clone();
            let introspect_res = await_with_deadline(
                prepare_deadline,
                tokio::task::spawn_blocking(move || {
                    let raw = engine.open_raw_connection()?;
                    introspect_prepared_schemas(&raw, &sql_owned, &cls_clone, enforce_readonly_native)
                }),
                "SQL prepare exceeded execution timeout",
            )
            .await?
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
                    if let Some(msg) = err_msg.strip_prefix("PERMISSION_DENIED:") {
                        return Err(Status::permission_denied(msg.trim()));
                    }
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
                            let _ = await_with_deadline(
                                prepare_deadline,
                                syncer.sync_now(),
                                "Catalog sync timed out during prepare",
                            )
                            .await?;
                        }
                        continue;
                    }

                    // Fallback A: Transaction referencing a session TEMP TABLE (not visible to fresh C API conn)
                    // Restricted read-only callers cannot create TEMP tables and require native proof -> never fallback!
                    if !enforce_readonly_native {
                        if let ConnTarget::Txn(ref txn_lease) = target {
                            if cls.kind == StatementKind::Dml && !cls.has_returning {
                                return Ok(PreparedSchemaResult {
                                    dataset_schema: Arc::new(Schema::empty()),
                                    parameter_schema: Arc::new(Schema::empty()),
                                    spooled_key: None,
                                });
                            }
                            if cls.kind == StatementKind::Query && cls.statement_count == 1 {
                                return self
                                    .fallback_introspect_on_txn(
                                        sql,
                                        txn_lease.clone(),
                                        &cls,
                                        sub,
                                        role,
                                        prepare_deadline,
                                    )
                                    .await;
                            }
                        }

                        // Fallback B: Unpreparable read-only query (e.g. PIVOT/UNPIVOT/SUMMARIZE/SHOW)
                        // Strictly disabled for restricted read-only / non-admin callers (closes P0-01 zero-execution guarantee!).
                        if cls.kind == StatementKind::Query
                            && cls.is_read_only_unpreparable_candidate
                            && cls.statement_count == 1
                        {
                            return self
                                .fallback_spool_unpreparable_query(
                                    sql,
                                    target,
                                    &cls,
                                    sub,
                                    role,
                                    prepare_deadline,
                                )
                                .await;
                        }
                    }

                    return Err(Status::internal(format!("Prepare failed: {err_msg}")));
                }
            }
        }
    }

    /// Zero-execution, single-connection verified read-only preparation (closes P0-01).
    /// - For explicit transactions: operates directly on `TxnBackend::ReadOnly(raw)` in the exact
    ///   transaction MVCC snapshot (0 `LIMIT 0` probe executions).
    /// - For pooled requests: opens a `RawConn` + `BEGIN TRANSACTION READ ONLY` (RAII rollback),
    ///   verifies statement type + recursive AST/view/macro side-effect freedom, and introspects
    ///   schemas from THAT EXACT prepared handle.
    async fn prepare_readonly_statement(
        &self,
        sql: &str,
        target: ConnTarget,
        cls: &SqlClassification,
        deadline: Option<Instant>,
    ) -> Result<PreparedSchemaResult, Status> {
        for attempt in 0..2u8 {
            let res = match &target {
                ConnTarget::Txn(txn_lease) => {
                    let guard = await_with_deadline(
                        deadline,
                        txn_lease.conn().clone().lock_owned(),
                        "Read-only transaction prepare timed out",
                    )
                    .await?;
                    if txn_lease.is_closed() {
                        return Err(Status::failed_precondition(
                            "Transaction has already ended",
                        ));
                    }
                    let tl_hold = txn_lease.clone();
                    let sql_owned = sql.to_string();
                    let cls_clone = cls.clone();
                    let audit = self.audit.clone();
                    await_with_deadline(
                        deadline,
                        tokio::task::spawn_blocking(move || {
                            let _tl = tl_hold;
                            let raw = match &guard.backend {
                                TxnBackend::ReadOnly(r) => r,
                                TxnBackend::ReadWrite(_) => {
                                    return Err(
                                        "PERMISSION_DENIED: Restricted caller cannot prepare on non-readonly transaction"
                                            .to_string(),
                                    );
                                }
                            };
                            let verified = prepare_and_verify_readonly(
                                raw,
                                &sql_owned,
                                &cls_clone,
                                Some(&audit.binder_prepare_starts),
                            )?;
                            verified.introspect_schemas()
                        }),
                        "Read-only transaction prepare timed out",
                    )
                    .await?
                    .map_err(|e| Status::internal(format!("Prepare task join error: {e}")))?
                }
                ConnTarget::Pooled => {
                    let engine = self.engine.clone();
                    let sql_owned = sql.to_string();
                    let cls_clone = cls.clone();
                    let audit = self.audit.clone();
                    await_with_deadline(
                        deadline,
                        tokio::task::spawn_blocking(move || {
                            let raw = engine.open_raw_connection()?;
                            let _ro_txn = ReadOnlyTxnRollbackGuard::begin(&raw)?;
                            let verified = prepare_and_verify_readonly(
                                &raw,
                                &sql_owned,
                                &cls_clone,
                                Some(&audit.binder_prepare_starts),
                            )?;
                            verified.introspect_schemas()
                        }),
                        "Read-only SQL prepare timed out",
                    )
                    .await?
                    .map_err(|e| Status::internal(format!("Prepare task join error: {e}")))?
                }
            };

            match res {
                Ok(info) => {
                    return Ok(PreparedSchemaResult {
                        dataset_schema: info.dataset_schema,
                        parameter_schema: info.parameter_schema,
                        spooled_key: None,
                    });
                }
                Err(err_msg) => {
                    if let Some(msg) = err_msg.strip_prefix("PERMISSION_DENIED:") {
                        return Err(Status::permission_denied(msg.trim()));
                    }
                    if err_msg.contains("VARIANT column") {
                        return Err(Status::invalid_argument(err_msg));
                    }
                    if attempt == 0 && is_catalog_missing_error(&err_msg) && self.syncer.is_some() {
                        if let Some(ref syncer) = self.syncer {
                            let _ = await_with_deadline(
                                deadline,
                                syncer.sync_now(),
                                "Catalog sync timed out during read-only prepare",
                            )
                            .await?;
                        }
                        continue;
                    }
                    return Err(Status::invalid_argument(format!(
                        "Read-only SQL validation failed: {err_msg}"
                    )));
                }
            }
        }
        Err(Status::invalid_argument(
            "Read-only SQL validation failed after catalog refresh",
        ))
    }

    async fn probe_schema_on_txn(
        &self,
        sql: &str,
        txn_lease: TxnLease,
    ) -> Result<Arc<Schema>, String> {
        let trimmed = sql.trim().trim_end_matches(';');
        let probe_sql = format!("SELECT * FROM ({trimmed}) AS __probe LIMIT 0");
        let guard = txn_lease.conn().clone().lock_owned().await;
        // P1-10: Re-verify transaction has not ended before probing on the transaction connection!
        if txn_lease.is_closed() {
            return Err("Transaction has already ended".to_string());
        }
        if guard.is_readonly() {
            return Err(
                "PERMISSION_DENIED: Transaction probe is disabled for read-only transactions"
                    .to_string(),
            );
        }

        let audit = self.audit.clone();
        tokio::task::spawn_blocking(move || -> Result<Arc<Schema>, String> {
            let _txn_lease = txn_lease;
            let conn = match &guard.backend {
                TxnBackend::ReadWrite(c) => c,
                TxnBackend::ReadOnly(_) => {
                    return Err("PERMISSION_DENIED: Read-only transaction cannot be probed".into());
                }
            };
            audit.txn_probe_starts.fetch_add(1, Ordering::AcqRel);
            let mut stmt = conn.prepare(&probe_sql).map_err(|e| e.to_string())?;
            let stream = stmt.stream_arrow([]).map_err(|e| e.to_string())?;
            Ok(stream.get_schema())
        })
        .await
        .map_err(|e| format!("Txn probe join error: {e}"))?
    }

    async fn fallback_introspect_on_txn(
        &self,
        sql: &str,
        txn_lease: TxnLease,
        cls: &SqlClassification,
        sub: &str,
        role: &str,
        deadline: Option<Instant>,
    ) -> Result<PreparedSchemaResult, Status> {
        match await_with_deadline(
            deadline,
            self.probe_schema_on_txn(sql, txn_lease.clone()),
            "Transaction fallback prepare timed out",
        )
        .await?
        {
            Ok(schema) => Ok(PreparedSchemaResult {
                dataset_schema: schema,
                parameter_schema: Arc::new(Schema::empty()),
                spooled_key: None,
            }),
            Err(err_msg) if err_msg.contains("Transaction has already ended") => {
                Err(Status::failed_precondition(err_msg))
            }
            Err(_) => {
                self.fallback_spool_unpreparable_query(
                    sql,
                    ConnTarget::Txn(txn_lease),
                    cls,
                    sub,
                    role,
                    deadline,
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
        sub: &str,
        role: &str,
        deadline: Option<Instant>,
    ) -> Result<PreparedSchemaResult, Status> {
        self.audit.spool_exec_starts.fetch_add(1, Ordering::AcqRel);
        let max_bytes = self.engine.spool.max_bytes();
        let (schema, batches) = self
            .execute_collect_batches(sql, target, &[], cls, deadline, Some(max_bytes))
            .await?;
        let key = uuid::Uuid::new_v4().as_bytes().to_vec();
        self.engine
            .spool
            .insert(
                key.clone(),
                schema.clone(),
                batches,
                sub.to_string(),
                role.to_string(),
            )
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
        let deadline = timeout.map(|d| Instant::now() + d);

        // P0-01: Restricted (readonly / non-admin) execution NEVER uses a separate pre-check
        // connection or unverified re-bind on retry. Every attempt (including post-sync retry)
        // runs on ONE connection inside `BEGIN TRANSACTION READ ONLY`, verifying + executing
        // the EXACT SAME `duckdb_prepared_statement` handle!
        let enforce_readonly_native = self.engine.config.readonly
            || (self.engine.config.has_admin_password && role != "admin");

        let param_rows = arrow_params_to_duckdb_rows(params).map_err(Status::invalid_argument)?;

        // Retry once on `Catalog Error: does not exist` in MultiInstance mode (0ms cross-pod RYW)
        let mut attempt = 0u8;
        loop {
            let txn_clone = match &target {
                ConnTarget::Pooled => None,
                ConnTarget::Txn(t) => Some(t.clone()),
            };
            let rem_timeout = deadline.map(|dl| dl.saturating_duration_since(Instant::now()));
            let res = if enforce_readonly_native {
                self.execute_readonly_stream_once(
                    sql,
                    txn_clone,
                    &cls,
                    param_rows.clone(),
                    rem_timeout,
                )
                .await
            } else {
                self.execute_stream_once(
                    sql,
                    txn_clone,
                    param_rows.clone(),
                    cls.is_dirty_session,
                    rem_timeout,
                )
                .await
            };

            match res {
                Ok(ok) => return Ok(ok),
                Err(status) => {
                    if attempt == 0
                        && is_catalog_missing_error(status.message())
                        && self.syncer.is_some()
                    {
                        attempt += 1;
                        if let Some(ref syncer) = self.syncer {
                            let _ = await_with_deadline(
                                deadline,
                                syncer.sync_now(),
                                "Catalog sync timed out during query execution",
                            )
                            .await?;
                        }
                        continue;
                    }
                    return Err(status);
                }
            }
        }
    }

    /// Single-connection, same-handle, kernel-enforced `BEGIN TRANSACTION READ ONLY` streaming
    /// execution for restricted (`readonly` / non-admin) callers (closes P0-01).
    ///
    /// Guarantees:
    /// 1. Same connection & frozen MVCC `READ ONLY` transaction for verification AND execution.
    /// 2. Executes the EXACT SAME `duckdb_prepared_statement` handle that passed native prepare,
    ///    statement-type validation, and dynamic AST + view/macro side-effect inspection.
    /// 3. Increments `audit.stream_exec_starts` ONLY AFTER verification succeeds (0 on any reject).
    /// 4. Catalog-refresh retries re-enter this function from scratch (never re-binding unverified).
    async fn execute_readonly_stream_once(
        &self,
        sql: &str,
        txn_lease: Option<TxnLease>,
        cls: &SqlClassification,
        param_rows: Vec<Vec<duckdb::types::Value>>,
        timeout: Option<Duration>,
    ) -> Result<(Arc<Schema>, Pin<Box<dyn Stream<Item = Result<RecordBatch, Status>> + Send>>), Status> {
        let deadline = timeout.map(|d| Instant::now() + d);

        let permit = await_with_deadline(
            deadline,
            self.query_gate.acquire_owned(),
            "Query timed out waiting for concurrency gate",
        )
        .await?
        .map_err(|e| {
            self.metrics.query_gate_rejections_total.inc();
            e
        })?;

        let (schema_tx, schema_rx) = oneshot::channel::<Result<Arc<Schema>, Status>>();
        let (batch_tx, batch_rx) = mpsc::channel::<Result<RecordBatch, Status>>(8);
        let (done_tx, done_rx) = oneshot::channel::<()>();
        let terminal_err: Arc<Mutex<Option<Status>>> = Arc::new(Mutex::new(None));
        let completed_ok = Arc::new(AtomicBool::new(false));

        let sql_owned = sql.to_string();
        let cls_clone = cls.clone();
        let rt_handle = tokio::runtime::Handle::current();

        #[allow(dead_code)]
        enum RoLease {
            PooledRaw(RawConn),
            Txn(OwnedMutexGuard<TxnConn>, TxnLease),
        }

        let (lease, slot, interrupt_handle) = match txn_lease {
            Some(tl) => {
                let guard = await_with_deadline(
                    deadline,
                    tl.conn().clone().lock_owned(),
                    "Query timed out waiting for transaction connection",
                )
                .await?;
                if tl.is_closed() {
                    return Err(Status::failed_precondition(
                        "Transaction has already ended",
                    ));
                }
                if !guard.is_readonly() {
                    return Err(Status::permission_denied(
                        "Restricted caller cannot execute on non-readonly transaction",
                    ));
                }
                let slot = guard.exec_slot.clone();
                let ih = guard.interrupt_handle.clone();
                (RoLease::Txn(guard, tl), slot, ih)
            }
            None => {
                let engine = self.engine.clone();
                let raw = await_with_deadline(
                    deadline,
                    tokio::task::spawn_blocking(move || engine.open_raw_connection()),
                    "Query timed out opening read-only execution connection",
                )
                .await?
                .map_err(|e| Status::internal(format!("Raw connection join error: {e}")))?
                .map_err(Status::internal)?;
                let slot = Arc::new(Mutex::new(ExecSlot::default()));
                let ih = ExecInterruptHandle::Raw(raw.interrupt_handle());
                (RoLease::PooledRaw(raw), slot, ih)
            }
        };

        let epoch = {
            let mut g = slot.lock().unwrap();
            g.epoch = g.epoch.wrapping_add(1);
            g.in_duckdb = true;
            g.epoch
        };

        if let Some(dl) = deadline {
            let rem = dl.saturating_duration_since(Instant::now());
            let wd_slot = slot.clone();
            let wd_ih = interrupt_handle.clone();
            let wd_metrics = self.metrics.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = done_rx => {}
                    _ = tokio::time::sleep(rem) => {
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

        let worker_slot = slot.clone();
        let worker_terminal_err = terminal_err.clone();
        let worker_completed_ok = completed_ok.clone();
        let audit = self.audit.clone();

        tokio::task::spawn_blocking(move || {
            let _permit: QueryPermit = permit;
            let _active_guard = ExecActiveDrop {
                slot: worker_slot,
                epoch,
            };
            let lease = lease;

            let mut schema_tx = Some(schema_tx);
            let result: Result<(), Status> = (|| {
                let (raw, _ro_guard): (&RawConn, Option<ReadOnlyTxnRollbackGuard<'_>>) =
                    match &lease {
                        RoLease::PooledRaw(r) => {
                            let guard = ReadOnlyTxnRollbackGuard::begin(r)
                                .map_err(Status::internal)?;
                            (r, Some(guard))
                        }
                        RoLease::Txn(t, _) => match &t.backend {
                            TxnBackend::ReadOnly(r) => (r, None),
                            TxnBackend::ReadWrite(_) => {
                                return Err(Status::permission_denied(
                                    "Restricted caller cannot execute on non-readonly transaction",
                                ));
                            }
                        },
                    };

                // Single-connection, frozen-snapshot PRE-BIND authorization + native prepare.
                // Any pre-bind rejection returns BEFORE `binder_prepare_starts` OR `stream_exec_starts`
                // is incremented (ZERO binder entry, ZERO EvaluateScalar, ZERO execution!).
                let verified = prepare_and_verify_readonly(
                    raw,
                    &sql_owned,
                    &cls_clone,
                    Some(&audit.binder_prepare_starts),
                )
                .map_err(|err_msg| {
                        if let Some(msg) = err_msg.strip_prefix("PERMISSION_DENIED:") {
                            Status::permission_denied(msg.trim())
                        } else if err_msg.contains("VARIANT column") {
                            Status::invalid_argument(err_msg)
                        } else {
                            Status::invalid_argument(format!(
                                "Read-only SQL validation failed: {err_msg}"
                            ))
                        }
                    })?;

                let empty_row: Vec<duckdb::types::Value> = Vec::new();
                let exec_rows: Vec<&[duckdb::types::Value]> = if param_rows.is_empty() {
                    vec![empty_row.as_slice()]
                } else {
                    param_rows.iter().map(|r| r.as_slice()).collect()
                };

                // Execute THE EXACT SAME verified prepared statement handle inside the SAME
                // kernel-enforced `BEGIN TRANSACTION READ ONLY` transaction!
                audit.stream_exec_starts.fetch_add(1, Ordering::AcqRel);

                'rows: for row in exec_rows {
                    if let Some(dl) = deadline {
                        if Instant::now() >= dl {
                            return Err(Status::deadline_exceeded(
                                "Query streaming deadline exceeded",
                            ));
                        }
                    }

                    let mut stream = verified
                        .bind_and_execute_streaming(row)
                        .map_err(|e| map_raw_duckdb_err(e, deadline))?;

                    let schema = stream.schema();
                    if let Some(tx) = schema_tx.take() {
                        if tx.send(Ok(schema)).is_err() {
                            return Ok(());
                        }
                    }

                    for batch_res in &mut stream {
                        match batch_res {
                            Ok(batch) => {
                                let send_wait = deadline
                                    .map(|dl| dl.saturating_duration_since(Instant::now()))
                                    .unwrap_or(Duration::from_secs(300));
                                if send_wait.is_zero() {
                                    let st = Status::deadline_exceeded(
                                        "Query streaming deadline exceeded",
                                    );
                                    if let Ok(mut g) = worker_terminal_err.lock() {
                                        *g = Some(st.clone());
                                    }
                                    let _ = batch_tx.try_send(Err(st));
                                    break 'rows;
                                }
                                match rt_handle
                                    .block_on(batch_tx.send_timeout(Ok(batch), send_wait))
                                {
                                    Ok(()) => {}
                                    Err(tokio::sync::mpsc::error::SendTimeoutError::Timeout(_)) => {
                                        tracing::warn!(
                                            "Slow Flight consumer timed out; terminating stream with DEADLINE_EXCEEDED"
                                        );
                                        let st = Status::deadline_exceeded(
                                            "Slow Flight consumer timed out while draining query results",
                                        );
                                        if let Ok(mut g) = worker_terminal_err.lock() {
                                            *g = Some(st);
                                        }
                                        break 'rows;
                                    }
                                    Err(tokio::sync::mpsc::error::SendTimeoutError::Closed(_)) => {
                                        break 'rows;
                                    }
                                }
                            }
                            Err(e) => {
                                let st = map_raw_duckdb_err(e, deadline);
                                if let Ok(mut g) = worker_terminal_err.lock() {
                                    *g = Some(st.clone());
                                }
                                let _ = rt_handle
                                    .block_on(batch_tx.send_timeout(Err(st), Duration::from_secs(5)));
                                break 'rows;
                            }
                        }
                    }
                }
                Ok(())
            })();

            if let Err(st) = result {
                if let Some(tx) = schema_tx.take() {
                    let _ = tx.send(Err(st));
                } else {
                    if let Ok(mut g) = worker_terminal_err.lock() {
                        *g = Some(st.clone());
                    }
                    let _ = rt_handle
                        .block_on(batch_tx.send_timeout(Err(st), Duration::from_secs(5)));
                }
            }

            worker_completed_ok.store(true, Ordering::Release);
            let _ = done_tx.send(());
            drop(lease);
        });

        let schema = await_with_deadline(
            deadline,
            schema_rx,
            "Query timed out before producing result schema",
        )
        .await?
        .map_err(|_| Status::internal("Query worker terminated before producing schema"))??;

        let stream = InterruptibleBatchStream {
            rx: batch_rx,
            terminal_err,
            completed_ok,
            slot,
            interrupt_handle,
            epoch,
            finished: false,
        };
        Ok((schema, Box::pin(stream)))
    }

    async fn execute_stream_once(
        &self,
        sql: &str,
        txn_lease: Option<TxnLease>,
        param_rows: Vec<Vec<duckdb::types::Value>>,
        mark_dirty: bool,
        timeout: Option<Duration>,
    ) -> Result<(Arc<Schema>, Pin<Box<dyn Stream<Item = Result<RecordBatch, Status>> + Send>>), Status> {
        let deadline = timeout.map(|d| Instant::now() + d);

        let permit = await_with_deadline(
            deadline,
            self.query_gate.acquire_owned(),
            "Query timed out waiting for concurrency gate",
        )
        .await?
        .map_err(|e| {
            self.metrics.query_gate_rejections_total.inc();
            e
        })?;

        let (schema_tx, schema_rx) = oneshot::channel::<Result<Arc<Schema>, Status>>();
        let (batch_tx, batch_rx) = mpsc::channel::<Result<RecordBatch, Status>>(8);
        let (done_tx, done_rx) = oneshot::channel::<()>();
        let terminal_err: Arc<Mutex<Option<Status>>> = Arc::new(Mutex::new(None));
        let completed_ok = Arc::new(AtomicBool::new(false));

        let sql_owned = sql.to_string();
        let rt_handle = tokio::runtime::Handle::current();

        #[allow(dead_code)]
        enum Lease {
            Pooled(deadpool::managed::Object<crate::engine::pool::DuckDbManager>, PoolActiveGuard),
            Txn(OwnedMutexGuard<TxnConn>, TxnLease),
        }

        let (lease, slot, interrupt_handle) = match txn_lease {
            Some(tl) => {
                let guard = await_with_deadline(
                    deadline,
                    tl.conn().clone().lock_owned(),
                    "Query timed out waiting for transaction connection",
                )
                .await?;
                // P1-10: Re-verify transaction has not ended while this request was queued on QueryGate
                if tl.is_closed() {
                    return Err(Status::failed_precondition(
                        "Transaction has already ended",
                    ));
                }
                let slot = guard.exec_slot.clone();
                let ih = guard.interrupt_handle.clone();
                (Lease::Txn(guard, tl), slot, ih)
            }
            None => {
                self.metrics.pool_borrows_total.inc();
                let obj = await_with_deadline(
                    deadline,
                    self.engine.pool.get(),
                    "Query timed out waiting for connection pool",
                )
                .await?
                .map_err(|e| {
                    self.metrics.pool_borrow_errors_total.inc();
                    Status::internal(format!("Pool acquire error: {e}"))
                })?;
                let active_guard = PoolActiveGuard::new(self.metrics.clone());
                let slot = obj.exec_slot();
                let ih = ExecInterruptHandle::DuckDb(obj.interrupt_handle());
                (Lease::Pooled(obj, active_guard), slot, ih)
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
        if let Some(dl) = deadline {
            let rem = dl.saturating_duration_since(Instant::now());
            let wd_slot = slot.clone();
            let wd_ih = interrupt_handle.clone();
            let wd_metrics = self.metrics.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = done_rx => {}
                    _ = tokio::time::sleep(rem) => {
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

        let worker_slot = slot.clone();
        let worker_terminal_err = terminal_err.clone();
        let worker_completed_ok = completed_ok.clone();
        let audit = self.audit.clone();
        tokio::task::spawn_blocking(move || {
            let _permit: QueryPermit = permit;
            let _active_guard = ExecActiveDrop {
                slot: worker_slot,
                epoch,
            };
            let mut lease = lease;

            let mut schema_tx = Some(schema_tx);
            let result: Result<(), Status> = (|| {
                let conn: &Connection = match &mut lease {
                    Lease::Pooled(p, _) => {
                        if mark_dirty {
                            p.mark_dirty();
                        }
                        p.conn()
                    }
                    Lease::Txn(t, _) => match &t.backend {
                        TxnBackend::ReadWrite(c) => c,
                        TxnBackend::ReadOnly(_) => {
                            return Err(Status::permission_denied(
                                "Read-only transaction must execute via verified read-only path",
                            ));
                        }
                    },
                };

                let mut stmt = conn
                    .prepare(&sql_owned)
                    .map_err(|e| map_duckdb_err(e, deadline))?;
                audit.stream_exec_starts.fetch_add(1, Ordering::AcqRel);

                // P1-08: Execute EVERY bound parameter row (or a single empty-param execution).
                let empty_row: Vec<duckdb::types::Value> = Vec::new();
                let exec_rows: Vec<&[duckdb::types::Value]> = if param_rows.is_empty() {
                    vec![empty_row.as_slice()]
                } else {
                    param_rows.iter().map(|r| r.as_slice()).collect()
                };

                'rows: for row in exec_rows {
                    if let Some(dl) = deadline {
                        if Instant::now() >= dl {
                            return Err(Status::deadline_exceeded(
                                "Query streaming deadline exceeded",
                            ));
                        }
                    }
                    let refs: Vec<&dyn duckdb::ToSql> =
                        row.iter().map(|v| v as &dyn duckdb::ToSql).collect();

                    let mut stream = stmt
                        .stream_arrow(refs.as_slice())
                        .map_err(|e| map_duckdb_err(e, deadline))?;

                    let schema = stream.get_schema();
                    if let Some(tx) = schema_tx.take() {
                        if tx.send(Ok(schema)).is_err() {
                            return Ok(());
                        }
                    }

                    // Stream batches with explicit mid-stream error propagation & guaranteed non-OK on truncation (P0-05)
                    for batch_res in &mut stream {
                        match batch_res {
                            Ok(batch) => {
                                let send_wait = deadline
                                    .map(|dl| dl.saturating_duration_since(Instant::now()))
                                    .unwrap_or(Duration::from_secs(300));
                                if send_wait.is_zero() {
                                    let st = Status::deadline_exceeded(
                                        "Query streaming deadline exceeded",
                                    );
                                    if let Ok(mut g) = worker_terminal_err.lock() {
                                        *g = Some(st.clone());
                                    }
                                    let _ = batch_tx.try_send(Err(st));
                                    break 'rows;
                                }
                                match rt_handle.block_on(batch_tx.send_timeout(Ok(batch), send_wait)) {
                                    Ok(()) => {}
                                    Err(tokio::sync::mpsc::error::SendTimeoutError::Timeout(_)) => {
                                        tracing::warn!(
                                            "Slow Flight consumer timed out; terminating stream with DEADLINE_EXCEEDED"
                                        );
                                        let st = Status::deadline_exceeded(
                                            "Slow Flight consumer timed out while draining query results",
                                        );
                                        if let Ok(mut g) = worker_terminal_err.lock() {
                                            *g = Some(st);
                                        }
                                        break 'rows;
                                    }
                                    Err(tokio::sync::mpsc::error::SendTimeoutError::Closed(_)) => {
                                        break 'rows;
                                    }
                                }
                            }
                            Err(e) => {
                                let st = map_duckdb_err(e, deadline);
                                if let Ok(mut g) = worker_terminal_err.lock() {
                                    *g = Some(st.clone());
                                }
                                let _ = rt_handle.block_on(
                                    batch_tx.send_timeout(Err(st), Duration::from_secs(5)),
                                );
                                break 'rows;
                            }
                        }
                    }
                }
                Ok(())
            })();

            if let Err(st) = result {
                if let Some(tx) = schema_tx.take() {
                    let _ = tx.send(Err(st));
                } else {
                    // P0-05: Error occurred after schema was sent (e.g., on param row 2+)
                    if let Ok(mut g) = worker_terminal_err.lock() {
                        *g = Some(st.clone());
                    }
                    let _ = rt_handle.block_on(batch_tx.send_timeout(Err(st), Duration::from_secs(5)));
                }
            }

            // P0-06 defense-in-depth: never return a pooled connection with an open transaction
            if let Lease::Pooled(ref mut p, _) = lease {
                if p.is_dirty() && p.conn().execute_batch("ROLLBACK").is_ok() {
                    tracing::warn!("Rolled back unexpected open transaction on dirty pooled connection");
                }
            }

            // P0-05: Mark explicit clean completion ONLY when worker exits normally without panic/unwind
            worker_completed_ok.store(true, Ordering::Release);
            let _ = done_tx.send(());
            drop(lease);
        });

        let schema = await_with_deadline(
            deadline,
            schema_rx,
            "Query timed out before producing result schema",
        )
        .await?
        .map_err(|_| Status::internal("Query worker terminated before producing schema"))??;

        let stream = InterruptibleBatchStream {
            rx: batch_rx,
            terminal_err,
            completed_ok,
            slot,
            interrupt_handle,
            epoch,
            finished: false,
        };
        Ok((schema, Box::pin(stream)))
    }

    /// Execute a query and collect all batches (used for metadata queries and unpreparable PIVOT spooling).
    /// Respects the caller's single absolute `deadline` (P1-18).
    pub async fn execute_collect_batches(
        &self,
        sql: &str,
        target: ConnTarget,
        params: &[RecordBatch],
        cls: &SqlClassification,
        deadline: Option<Instant>,
        max_bytes: Option<usize>,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>), Status> {
        use futures::StreamExt;
        let timeout = deadline.map(|dl| dl.saturating_duration_since(Instant::now()));
        let param_rows = arrow_params_to_duckdb_rows(params).map_err(Status::invalid_argument)?;
        let txn_arc = match target {
            ConnTarget::Pooled => None,
            ConnTarget::Txn(t) => Some(t),
        };

        let (schema, mut stream) = self
            .execute_stream_once(sql, txn_arc, param_rows, cls.is_dirty_session, timeout)
            .await?;

        let mut batches = Vec::new();
        let mut total_bytes: usize = 0;
        while let Some(item) = stream.next().await {
            let batch = item?;
            if let Some(cap) = max_bytes {
                total_bytes = total_bytes.saturating_add(batch.get_array_memory_size().max(64));
                if total_bytes > cap {
                    return Err(Status::resource_exhausted(format!(
                        "Query result exceeded spool memory limit ({cap} bytes)"
                    )));
                }
            }
            batches.push(batch);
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
        let active_guard = PoolActiveGuard::new(self.metrics.clone());

        let sql_owned = sql.to_string();
        let res = tokio::task::spawn_blocking(move || -> Result<(Arc<Schema>, Vec<RecordBatch>), String> {
            let _active_guard = active_guard;
            let mut stmt = conn.conn().prepare(&sql_owned).map_err(|e| e.to_string())?;
            let refs: Vec<&dyn duckdb::ToSql> =
                params.iter().map(|v| v as &dyn duckdb::ToSql).collect();
            let stream = stmt.stream_arrow(refs.as_slice()).map_err(|e| e.to_string())?;
            let schema = stream.get_schema();
            let mut batches = Vec::new();
            for item in stream {
                batches.push(item.map_err(|e| e.to_string())?);
            }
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
        // P0-01 fail-closed: Update endpoints are unconditionally forbidden for read-only / non-admin callers!
        if self.engine.config.readonly
            || (self.engine.config.has_admin_password && role != "admin")
        {
            return Err(Status::permission_denied(
                "Update operations are not permitted in read-only / non-admin mode",
            ));
        }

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

        let timeout = self.effective_timeout(&cls, client_timeout);
        let deadline = timeout.map(|d| Instant::now() + d);

        // Single authoritative Catalog DDL entry point in MultiInstance mode (bounded by deadline, P1-18)
        if cls.kind == StatementKind::CatalogDdl
            && self.engine.config.run_mode == RunMode::MultiInstance
        {
            let coord = self.coordinator.as_ref().ok_or_else(|| {
                Status::internal("CatalogCoordinator not initialized for multi-instance mode")
            })?;
            self.audit.update_exec_starts.fetch_add(1, Ordering::AcqRel);
            return await_with_deadline(
                deadline,
                coord.execute_catalog_ddl(sql),
                "Catalog DDL exceeded execution timeout",
            )
            .await?
            .map_err(Status::from);
        }

        let permit = await_with_deadline(
            deadline,
            self.query_gate.acquire_owned(),
            "Update timed out waiting for concurrency gate",
        )
        .await?
        .map_err(|e| {
            self.metrics.query_gate_rejections_total.inc();
            e
        })?;

        let is_local_ddl = matches!(
            cls.kind,
            StatementKind::CatalogDdl | StatementKind::PhysicalTableDdl
        );
        let ddl_guard = if is_local_ddl {
            Some(
                await_with_deadline(
                    deadline,
                    self.engine.ddl_mutex.clone().lock_owned(),
                    "DDL timed out waiting for local DDL lock",
                )
                .await?,
            )
        } else {
            None
        };

        let param_rows = arrow_params_to_duckdb_rows(params).map_err(Status::invalid_argument)?;
        let mark_dirty = cls.is_dirty_session;
        let sql_owned = sql.to_string();

        #[allow(dead_code)]
        enum Lease {
            Pooled(deadpool::managed::Object<crate::engine::pool::DuckDbManager>, PoolActiveGuard),
            Txn(OwnedMutexGuard<TxnConn>, TxnLease),
        }

        let (lease, slot, interrupt_handle) = match target {
            ConnTarget::Txn(tl) => {
                let guard = await_with_deadline(
                    deadline,
                    tl.conn().clone().lock_owned(),
                    "Update timed out waiting for transaction connection",
                )
                .await?;
                // P1-10: Re-verify transaction has not ended while queued on QueryGate
                if tl.is_closed() {
                    return Err(Status::failed_precondition(
                        "Transaction has already ended",
                    ));
                }
                let slot = guard.exec_slot.clone();
                let ih = guard.interrupt_handle.clone();
                if guard.is_readonly() {
                    return Err(Status::permission_denied(
                        "Update operations are not permitted inside a read-only transaction",
                    ));
                }
                (Lease::Txn(guard, tl), slot, ih)
            }
            ConnTarget::Pooled => {
                self.metrics.pool_borrows_total.inc();
                let obj = await_with_deadline(
                    deadline,
                    self.engine.pool.get(),
                    "Update timed out waiting for connection pool",
                )
                .await?
                .map_err(|e| {
                    self.metrics.pool_borrow_errors_total.inc();
                    Status::internal(format!("Pool acquire error: {e}"))
                })?;
                let active_guard = PoolActiveGuard::new(self.metrics.clone());
                let slot = obj.exec_slot();
                let ih = ExecInterruptHandle::DuckDb(obj.interrupt_handle());
                (Lease::Pooled(obj, active_guard), slot, ih)
            }
        };

        let epoch = {
            let mut g = slot.lock().unwrap();
            g.epoch = g.epoch.wrapping_add(1);
            g.in_duckdb = true;
            g.epoch
        };

        let (done_tx, done_rx) = oneshot::channel::<()>();
        if let Some(dl) = deadline {
            let rem = dl.saturating_duration_since(Instant::now());
            let wd_slot = slot.clone();
            let wd_ih = interrupt_handle.clone();
            let wd_metrics = self.metrics.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = done_rx => {}
                    _ = tokio::time::sleep(rem) => {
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

        let worker_slot = slot.clone();
        let audit = self.audit.clone();
        let res = tokio::task::spawn_blocking(move || -> Result<i64, Status> {
            let _permit: QueryPermit = permit;
            let _ddl_guard = ddl_guard;
            let _active_guard = ExecActiveDrop {
                slot: worker_slot,
                epoch,
            };
            let mut lease = lease;

            let out = (|| -> Result<i64, Status> {
                let conn: &Connection = match &mut lease {
                    Lease::Pooled(p, _) => {
                        if mark_dirty {
                            p.mark_dirty();
                        }
                        p.conn()
                    }
                    Lease::Txn(t, _) => match &t.backend {
                        TxnBackend::ReadWrite(c) => c,
                        TxnBackend::ReadOnly(_) => {
                            return Err(Status::permission_denied(
                                "Update operations are not permitted inside a read-only transaction",
                            ));
                        }
                    },
                };

                audit.update_exec_starts.fetch_add(1, Ordering::AcqRel);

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

            // P0-06 defense-in-depth: never return a pooled connection with an open transaction
            if let Lease::Pooled(ref mut p, _) = lease {
                if (p.is_dirty() || out.is_err()) && p.conn().execute_batch("ROLLBACK").is_ok() {
                    tracing::warn!("Rolled back unexpected open transaction on pooled connection");
                    p.mark_dirty();
                }
            }

            let _ = done_tx.send(());
            drop(lease);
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

fn map_raw_duckdb_err(msg: String, deadline: Option<Instant>) -> Status {
    if msg.contains("INTERRUPT") || msg.contains("Interrupted") {
        if deadline.map(|dl| Instant::now() >= dl).unwrap_or(false) {
            return Status::from(FlightSqlError::DeadlineExceeded(
                "Query exceeded execution timeout".to_string(),
            ));
        }
        return Status::cancelled("Query interrupted");
    }
    if let Some(rest) = msg.strip_prefix("PERMISSION_DENIED:") {
        return Status::permission_denied(rest.trim());
    }
    if msg.contains("Cannot write to database") && msg.contains("read-only") {
        return Status::permission_denied(msg);
    }
    if msg.contains("VARIANT column") {
        return Status::invalid_argument(msg);
    }
    Status::internal(msg)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::EngineConfig;
    use futures::StreamExt;

    #[tokio::test]
    async fn test_p0_05_abnormally_terminated_worker_never_yields_ok_eof() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let conn = engine.open_dedicated_connection().unwrap();
        let ih = conn.interrupt_handle();
        let (tx, rx) = mpsc::channel::<Result<RecordBatch, Status>>(2);
        let terminal_err = Arc::new(Mutex::new(None));
        let completed_ok = Arc::new(AtomicBool::new(false));
        let slot = Arc::new(Mutex::new(ExecSlot::default()));

        // Simulate producer sending 1 batch and then panicking/exiting WITHOUT setting `completed_ok = true`
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
        tx.send(Ok(batch)).await.unwrap();
        drop(tx);

        let mut stream = InterruptibleBatchStream {
            rx,
            terminal_err,
            completed_ok,
            slot,
            interrupt_handle: ExecInterruptHandle::DuckDb(ih),
            epoch: 1,
            finished: false,
        };

        assert!(stream.next().await.unwrap().is_ok());
        let tail = stream.next().await.expect("must emit terminal error instead of OK EOF");
        assert_eq!(tail.err().unwrap().code(), tonic::Code::Internal);
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn test_p0_01_four_entries_zero_execution_and_side_effect_blocking() {
        use crate::flight::transaction::TransactionManager;
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        let mut cfg = EngineConfig::default();
        cfg.has_admin_password = true;
        let engine = Arc::new(Engine::open(cfg).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch(
                "CREATE SEQUENCE p0_seq START 1;
                 CREATE TABLE p0_tbl (x INT);
                 INSERT INTO p0_tbl VALUES (1);
                 CREATE VIEW v_safe AS SELECT 42 AS a;
                 CREATE VIEW \" v_ws_ok \" AS SELECT 7 AS y;
                 CREATE VIEW v_inner_seq AS SELECT nextval('p0_seq') AS n;
                 CREATE VIEW v_outer_seq AS SELECT n + 1 AS m FROM v_inner_seq;
                 CREATE VIEW \" v_ws_seq \" AS SELECT nextval('p0_seq') AS n;
                 ATTACH ':memory:' AS amb_cat;
                 CREATE SCHEMA memory.amb_cat;
                 CREATE VIEW amb_cat.main.v_amb AS SELECT 1 AS ok;
                 CREATE VIEW memory.amb_cat.v_amb AS SELECT nextval('p0_seq') AS bad;
                 CREATE VIEW v_hidden_query_tf AS SELECT * FROM query('SELECT nextval(''p0_seq'') AS n');
                 CREATE VIEW v_sleep_rebind AS SELECT * FROM range(CASE WHEN sleep_ms(100) IS NULL THEN 1 ELSE 1 END);
                 CREATE MACRO bad_seq_macro() AS nextval('p0_seq');
                 CREATE MACRO bad_log_macro() AS write_log('pwn');
                 CREATE MACRO bad_tbl_macro() AS TABLE SELECT * FROM query('SELECT 1 AS z');
                 CREATE MACRO safe_tbl_macro() AS TABLE SELECT 123 AS m;",
            )
            .unwrap();
        }

        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Arc::new(Executor::new(engine.clone(), gate, metrics.clone(), None, None));
        let txns = TransactionManager::new(60, metrics);

        // Pre-bind rejected SQLs: ALL MUST be blocked BEFORE DuckDB's binder (`binder_prepare_starts == 0`)
        // AND with ZERO probe/spool/stream/update starts!
        let prebind_forbidden_sqls = [
            "PIVOT (SELECT 'A' AS k, 1 AS v) ON k USING SUM(v)",
            "WITH cte AS (SELECT 1 AS x) INSERT INTO p0_tbl SELECT x FROM cte",
            "SELECT 1; CREATE VIEW smuggled_v AS SELECT 1",
            "CREATE TEMP TABLE t_nonadmin (x INT)",
            "CREATE VIEW v_nonadmin AS SELECT 1",
            "EXPLAIN ANALYZE SELECT 1",
            "EXPLAIN (FORMAT JSON, ANALYZE) SELECT 1",
            "EXPLAIN SELECT * FROM range(sleep_ms(50))",
            "EXPLAIN SELECT * FROM query('SELECT 1')",
            "EXPLAIN SELECT * FROM v_outer_seq",
            "SELECT nextval('p0_seq')",
            "SELECT * FROM v_outer_seq",
            "SELECT * FROM memory.v_outer_seq",
            "SELECT * FROM main.v_outer_seq",
            "SELECT * FROM \" v_ws_seq \"",
            "SELECT * FROM amb_cat.v_amb",
            "SELECT * FROM v_hidden_query_tf",
            "SELECT * FROM duckdb_logs",
            "SELECT * FROM system.duckdb_logs",
            "SELECT * FROM system.main.duckdb_logs",
            "SELECT assert_true(true)",
            "SELECT * FROM histogram_values('p0_tbl', 'x')",
            "PRAGMA table_info('v_outer_seq')",
            "PRAGMA table_info('memory.v_outer_seq')",
            "PRAGMA table_info(' v_ws_seq ')",
            "PRAGMA table_info('\" v_ws_seq \"')",
            "PRAGMA table_info('main. v_ws_seq ')",
            "PRAGMA table_info('amb_cat.v_amb')",
            "PRAGMA storage_info('v_outer_seq')",
            "PRAGMA table_info('v_hidden_query_tf')",
            "PRAGMA table_info('v_sleep_rebind')",
            "PRAGMA table_info('duckdb_logs')",
            "PRAGMA table_info('system.duckdb_logs')",
            "SELECT * FROM pragma_table_info('v_outer_seq')",
            "SELECT * FROM pragma_table_info('memory.v_outer_seq')",
            "SELECT * FROM pragma_table_info(' v_ws_seq ')",
            "SELECT * FROM pragma_table_info('\" v_ws_seq \"')",
            "SELECT * FROM pragma_table_info('main. v_ws_seq ')",
            "SELECT * FROM pragma_table_info('memory. v_ws_seq ')",
            "SELECT * FROM pragma_table_info('amb_cat.v_amb')",
            "SELECT * FROM pragma_storage_info('v_outer_seq')",
            "SELECT * FROM pragma_table_info('v_hidden_query_tf')",
            "SELECT * FROM pragma_table_info('v_sleep_rebind')",
            "SELECT * FROM pragma_table_info('duckdb_logs')",
            "SELECT * FROM pragma_table_info('system.duckdb_logs')",
            "SELECT * FROM duckdb_columns()",
            "SELECT * FROM duckdb_columns",
            "SELECT * FROM information_schema.columns",
            "SELECT * FROM pg_catalog.pg_attribute",
            "PRAGMA show_tables_expanded",
            "WITH c AS (SELECT * FROM v_outer_seq) SELECT * FROM c",
            "SELECT bad_seq_macro()",
            "SELECT bad_log_macro()",
            "SELECT * FROM bad_tbl_macro()",
            "SELECT * FROM range(sleep_ms(50))",
            "SELECT * FROM read_parquet(write_log('pwn'))",
            "SELECT * FROM query('SELECT 1')",
            "SELECT * FROM query_table('v_safe')",
            "SELECT * FROM read_parquet(?)",
            "SELECT * FROM range(?)",
            "PRAGMA table_info('v_safe' || '')",
            "PRAGMA table_info('v_safe', 'extra')",
            "SELECT setval('p0_seq', 99)",
            "SELECT write_log('should_never_run')",
            "SELECT sleep_ms(50)",
            "SELECT setseed(0.5)",
            "INSERT INTO p0_tbl VALUES (2)",
        ];

        // 1. Entry: Prepare (Pooled) — ALL pre-bind rejected with (0, 0, 0, 0, 0) (ZERO binder entry!)
        for sql in prebind_forbidden_sqls {
            assert!(
                executor
                    .prepare_statement(sql, ConnTarget::Pooled, "u1", "user", None)
                    .await
                    .is_err(),
                "Prepare MUST reject restricted SQL before binder: {sql}"
            );
        }
        assert_eq!(executor.exec_audit_counters().snapshot(), (0, 0, 0, 0, 0));

        // 2. Entry: DoGet (`execute_stream`, Pooled) — ALL pre-bind rejected with (0, 0, 0, 0, 0)
        for sql in prebind_forbidden_sqls {
            assert!(
                executor
                    .execute_stream(sql, ConnTarget::Pooled, &[], "user", None)
                    .await
                    .is_err(),
                "DoGet MUST reject restricted SQL before binder: {sql}"
            );
        }
        assert_eq!(executor.exec_audit_counters().snapshot(), (0, 0, 0, 0, 0));

        // 3. Entry: Txn (`BeginTransaction` launches READ ONLY `RawConn`)
        let tid = txns.begin(engine.clone(), "u1", "user").await.unwrap();
        for sql in prebind_forbidden_sqls {
            let lease_p = txns.get(&tid, "u1", "user").unwrap();
            assert!(
                executor
                    .prepare_statement(sql, ConnTarget::Txn(lease_p), "u1", "user", None)
                    .await
                    .is_err(),
                "Txn Prepare MUST reject restricted SQL before binder: {sql}"
            );
            let lease_g = txns.get(&tid, "u1", "user").unwrap();
            assert!(
                executor
                    .execute_stream(sql, ConnTarget::Txn(lease_g), &[], "user", None)
                    .await
                    .is_err(),
                "Txn DoGet MUST reject restricted SQL before binder: {sql}"
            );
        }
        // Still (0, 0, 0, 0, 0): not a single forbidden query reached DuckDB's binder OR execution!
        assert_eq!(executor.exec_audit_counters().snapshot(), (0, 0, 0, 0, 0));

        // Missing-object check: syntactically clean query reaches binder once, fails with Catalog Error, 0 stream starts
        assert!(executor
            .execute_stream("SELECT * FROM nonexistent_view_p0_01", ConnTarget::Pooled, &[], "user", None)
            .await
            .is_err());
        assert_eq!(executor.exec_audit_counters().snapshot(), (1, 0, 0, 0, 0));

        // 4. Entry: ExecuteUpdate (both Pooled and Txn) — ALL rejected with 0 binder/update starts
        for sql in [
            "INSERT INTO p0_tbl VALUES (99)",
            "CREATE VIEW v_nope AS SELECT 1",
            "CREATE TEMP TABLE t_nope (a INT)",
            "DROP VIEW v_safe",
        ] {
            assert_eq!(
                executor
                    .execute_update(sql, ConnTarget::Pooled, &[], "user", None)
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::PermissionDenied
            );
            let lease_u = txns.get(&tid, "u1", "user").unwrap();
            assert_eq!(
                executor
                    .execute_update(sql, ConnTarget::Txn(lease_u), &[], "user", None)
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::PermissionDenied
            );
        }
        assert_eq!(executor.exec_audit_counters().snapshot(), (1, 0, 0, 0, 0));

        // Entry: `CommandGetTables(include_schema=true)` via `schema::introspect_table_schema`
        // MUST reject unsafe views (including whitespace-named views) BEFORE Binder while allowing safe views!
        {
            let raw = engine.open_raw_connection().unwrap();
            assert!(
                crate::engine::schema::introspect_table_schema(&raw, None, Some("main"), "v_outer_seq").is_err(),
                "introspect_table_schema MUST reject unsafe v_outer_seq"
            );
            assert!(
                crate::engine::schema::introspect_table_schema(&raw, None, Some("main"), " v_ws_seq ").is_err(),
                "introspect_table_schema MUST reject unsafe whitespace-named view"
            );
            let ok_schema =
                crate::engine::schema::introspect_table_schema(&raw, None, Some("main"), " v_ws_ok ").unwrap();
            assert_eq!(ok_schema.fields().len(), 1);
            assert_eq!(ok_schema.field(0).name(), "y");
        }

        // Note: `tid` remained completely un-aborted because all pre-bind rejections happened BEFORE binder!
        // Valid Prepare + DoGet inside the SAME restricted READ ONLY transaction:
        let lease_ok_p = txns.get(&tid, "u1", "user").unwrap();
        let prep_ok = executor
            .prepare_statement("SELECT * FROM v_safe", ConnTarget::Txn(lease_ok_p), "u1", "user", None)
            .await
            .unwrap();
        assert_eq!(prep_ok.dataset_schema.fields().len(), 1);
        assert_eq!(executor.exec_audit_counters().snapshot(), (2, 0, 0, 0, 0));

        let lease_ok_g = txns.get(&tid, "u1", "user").unwrap();
        let (_schema, mut stream) = executor
            .execute_stream("SELECT * FROM v_safe", ConnTarget::Txn(lease_ok_g), &[], "user", None)
            .await
            .unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(stream.next().await.is_none());
        assert_eq!(executor.exec_audit_counters().snapshot(), (3, 0, 0, 1, 0));

        // Valid safe table_macro & CTE shadowing forbidden view name `v_outer_seq` both succeed!
        let lease_m = txns.get(&tid, "u1", "user").unwrap();
        let (_s, mut st_m) = executor
            .execute_stream("SELECT * FROM safe_tbl_macro()", ConnTarget::Txn(lease_m), &[], "user", None)
            .await
            .unwrap();
        assert_eq!(st_m.next().await.unwrap().unwrap().num_rows(), 1);
        assert!(st_m.next().await.is_none());

        let lease_cte = txns.get(&tid, "u1", "user").unwrap();
        let (_s, mut st_cte) = executor
            .execute_stream(
                "WITH v_outer_seq AS (SELECT 1 AS a) SELECT * FROM v_outer_seq",
                ConnTarget::Txn(lease_cte),
                &[],
                "user",
                None,
            )
            .await
            .unwrap();
        assert_eq!(st_cte.next().await.unwrap().unwrap().num_rows(), 1);
        assert!(st_cte.next().await.is_none());

        txns.end(&tid, true, "u1", "user").await.unwrap();

        // Final side-effect proof: table still has 1 row and sequence p0_seq was NEVER advanced (first nextval == 1)!
        let conn = engine.open_dedicated_connection().unwrap();
        let cnt: i64 = conn.query_row("SELECT COUNT(*) FROM p0_tbl", [], |r| r.get(0)).unwrap();
        let first_seq: i64 = conn.query_row("SELECT nextval('p0_seq')", [], |r| r.get(0)).unwrap();
        assert_eq!(cnt, 1);
        assert_eq!(first_seq, 1, "P0-01 VIOLATED: sequence advanced during rejected restricted requests!");
    }

    #[tokio::test]
    async fn test_p0_01_catalog_refresh_retry_re_verifies_before_execution() {
        use std::collections::BTreeMap;
        use crate::catalog::memory_store::MemoryCatalogStore;
        use crate::catalog::syncer::CatalogSyncer;
        use crate::catalog::{CatalogState, ViewRecord};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        let mut cfg = EngineConfig::default();
        cfg.has_admin_password = true;
        let engine = Arc::new(Engine::open(cfg).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE SEQUENCE retry_seq START 1;").unwrap();
        }

        let store = Arc::new(MemoryCatalogStore::new());
        let state = Arc::new(CatalogState::new());
        let metrics = MetricsState::new().metrics;
        let syncer = Arc::new(CatalogSyncer::new(
            store.clone(),
            engine.clone(),
            state,
            metrics.clone(),
        ));
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Arc::new(Executor::new(
            engine.clone(),
            gate,
            metrics,
            None,
            Some(syncer),
        ));

        // Stage a view containing `nextval('retry_seq')` ONLY in the authoritative store (not yet synced locally)
        store.insert_raw_record(ViewRecord {
            view_name: "v_late_side_effect".into(),
            view_sql: "CREATE VIEW v_late_side_effect AS SELECT nextval('retry_seq') AS n".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 1,
        });

        // Attempt 0 sees missing object (1 binder call -> Catalog Error) -> triggers `sync_now()` ->
        // Attempt 1 MUST reject BEFORE binder (binder_prepare_starts remains 1, stream_exec_starts == 0)!
        let err = executor
            .execute_stream(
                "SELECT * FROM v_late_side_effect",
                ConnTarget::Pooled,
                &[],
                "user",
                None,
            )
            .await
            .err()
            .expect("Post-sync side-effecting view MUST be rejected");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert_eq!(executor.exec_audit_counters().snapshot(), (1, 0, 0, 0, 0));

        // Verify sequence was NEVER advanced
        {
            let conn = engine.open_dedicated_connection().unwrap();
            let first_seq: i64 = conn
                .query_row("SELECT nextval('retry_seq')", [], |r| r.get(0))
                .unwrap();
            assert_eq!(first_seq, 1);
        }

        // Positive post-sync retry: a safe view added in the store syncs, re-verifies, and executes cleanly!
        store.insert_raw_record(ViewRecord {
            view_name: "v_late_safe".into(),
            view_sql: "CREATE VIEW v_late_safe AS SELECT 99 AS val".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 2,
        });
        let (_schema, mut stream) = executor
            .execute_stream("SELECT * FROM v_late_safe", ConnTarget::Pooled, &[], "user", None)
            .await
            .unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(stream.next().await.is_none());
        assert_eq!(executor.exec_audit_counters().snapshot(), (3, 0, 0, 1, 0));
    }

    #[tokio::test]
    async fn test_p0_01_positive_readonly_and_admin_analytical_compatibility() {
        use arrow::array::Int32Array;
        use arrow_schema::{DataType, Field, Schema};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        let mut cfg = EngineConfig::default();
        cfg.has_admin_password = true;
        let engine = Arc::new(Engine::open(cfg).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch(
                "CREATE SEQUENCE kernel_seq START 1;
                 CREATE TABLE t_pos (id INT);
                 CREATE VIEW v_k_seq AS SELECT nextval('kernel_seq') AS n;
                 CREATE VIEW v_pos AS SELECT 10 AS x;
                 CREATE VIEW \" v_ws_ok \" AS SELECT 77 AS y;",
            )
            .unwrap();
        }

        // Direct kernel-level defense-in-depth proof: BEGIN TRANSACTION READ ONLY itself blocks
        // `nextval` inside a nested view even without AST inspection!
        {
            let raw = engine.open_raw_connection().unwrap();
            let _ro = ReadOnlyTxnRollbackGuard::begin(&raw).unwrap();
            let err = raw.exec_ignore("SELECT * FROM v_k_seq").unwrap_err();
            assert!(
                err.contains("read-only"),
                "Expected DuckDB kernel READ ONLY txn error, got: {err}"
            );
        }
        {
            let conn = engine.open_dedicated_connection().unwrap();
            let first_val: i64 = conn
                .query_row("SELECT nextval('kernel_seq')", [], |r| r.get(0))
                .unwrap();
            assert_eq!(first_val, 1);
        }

        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Arc::new(Executor::new(engine.clone(), gate, metrics, None, None));

        // While unsafe user view `v_k_seq` exists, column-catalog scans MUST fail closed BEFORE Binder!
        for col_sql in [
            "SELECT * FROM duckdb_columns()",
            "SELECT * FROM duckdb_columns",
            "SELECT * FROM information_schema.columns",
            "SELECT * FROM pg_catalog.pg_attribute",
            "PRAGMA show_tables_expanded",
        ] {
            assert!(
                executor
                    .execute_stream(col_sql, ConnTarget::Pooled, &[], "user", None)
                    .await
                    .is_err(),
                "Column catalog scan MUST reject while unsafe user view v_k_seq exists: {col_sql}"
            );
        }
        assert_eq!(executor.exec_audit_counters().snapshot(), (0, 0, 0, 0, 0));

        // Drop `v_k_seq` so all user views in the catalog are authorized; column-catalog scans now succeed!
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("DROP VIEW v_k_seq;").unwrap();
        }

        // Valid restricted queries (including 2-part catalog shorthand `memory.v_pos`, boundary-whitespace
        // safe view `" v_ws_ok "`, safe volatile random()/uuid(), EXPLAIN, PRAGMA version, PRAGMA table_info,
        // pragma_table_info, ALL 5 column-catalog entries, allowlisted constant-arg range(1, 4))
        for ok_sql in [
            "SELECT 1 AS a",
            "SELECT * FROM v_pos",
            "SELECT * FROM memory.v_pos",
            "SELECT * FROM \" v_ws_ok \"",
            "EXPLAIN SELECT * FROM v_pos",
            "PRAGMA version",
            "PRAGMA table_info('v_pos')",
            "PRAGMA table_info('memory.v_pos')",
            "PRAGMA table_info(' v_ws_ok ')",
            "PRAGMA table_info('\" v_ws_ok \"')",
            "SELECT * FROM pragma_table_info('v_pos')",
            "SELECT * FROM pragma_table_info('memory.v_pos')",
            "SELECT * FROM pragma_table_info(' v_ws_ok ')",
            "SELECT * FROM pragma_table_info('\" v_ws_ok \"')",
            "SELECT * FROM information_schema.tables",
            "SELECT * FROM information_schema.columns",
            "SELECT * FROM duckdb_columns()",
            "SELECT * FROM duckdb_columns",
            "SELECT * FROM pg_catalog.pg_attribute",
            "SELECT * FROM duckdb_views",
            "PRAGMA show_tables_expanded",
            "SELECT * FROM pg_tables",
            "SELECT * FROM range(1, 4)",
            "SELECT random() AS r, uuid() AS u",
        ] {
            executor
                .prepare_statement(ok_sql, ConnTarget::Pooled, "u1", "user", None)
                .await
                .unwrap_or_else(|e| panic!("Restricted Prepare failed for '{ok_sql}': {e}"));
            let (_s, mut st) = executor
                .execute_stream(ok_sql, ConnTarget::Pooled, &[], "user", None)
                .await
                .unwrap_or_else(|e| panic!("Restricted DoGet failed for '{ok_sql}': {e}"));
            let b = st.next().await.unwrap().unwrap();
            assert!(b.num_rows() >= 1);
            while let Some(item) = st.next().await {
                item.unwrap();
            }
        }

        // Multi-type parameterized restricted query bound directly onto the verified C API handle
        let param_schema = Arc::new(Schema::new(vec![
            Field::new("0", DataType::Int32, false),
            Field::new("1", DataType::Int32, false),
            Field::new("2", DataType::Utf8, false),
        ]));
        let param_batch = RecordBatch::try_new(
            param_schema,
            vec![
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![32])),
                Arc::new(arrow::array::StringArray::from(vec!["ok"])),
            ],
        )
        .unwrap();
        let (_s, mut st) = executor
            .execute_stream(
                "SELECT CAST(? AS INTEGER) + CAST(? AS INTEGER) AS total, CAST(? AS VARCHAR) AS tag",
                ConnTarget::Pooled,
                &[param_batch],
                "user",
                None,
            )
            .await
            .unwrap();
        let b = st.next().await.unwrap().unwrap();
        let arr = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        let tag_arr = b
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(arr.value(0), 42);
        assert_eq!(tag_arr.value(0), "ok");
        assert!(st.next().await.is_none());

        // Admin analytical compatibility preserved (PIVOT, UNPIVOT, SUMMARIZE, SHOW, TEMP TABLE)
        for admin_sql in [
            "PIVOT (SELECT 'A' AS k, 1 AS v) ON k USING SUM(v)",
            "UNPIVOT (SELECT 1 AS a, 2 AS b) ON a, b",
            "SUMMARIZE SELECT 1 AS x",
            "SHOW TABLES",
        ] {
            let prep = executor
                .prepare_statement(admin_sql, ConnTarget::Pooled, "admin", "admin", None)
                .await
                .unwrap_or_else(|e| panic!("Admin Prepare failed for '{admin_sql}': {e}"));
            assert!(
                !prep.dataset_schema.fields().is_empty(),
                "Admin Prepare returned empty schema for '{admin_sql}'"
            );
        }
        executor
            .execute_update(
                "CREATE TEMP TABLE admin_tmp (x INT)",
                ConnTarget::Pooled,
                &[],
                "admin",
                None,
            )
            .await
            .unwrap();
    }
}

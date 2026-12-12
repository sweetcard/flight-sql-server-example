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
use crate::config::{redact_sql, sanitize_error_message};
use crate::engine::classify::{check_policy, classify_sql, SqlClassification, StatementKind};
use crate::engine::params::{count_param_rows, extract_param_row};
use crate::engine::pool::ExecSlot;
use crate::engine::readonly_exec::{
    execute_raw_query_streaming, prepare_and_verify_readonly, reject_native_transaction_control,
    RawPreparedStmt, ReadOnlyTxnRollbackGuard,
};
use crate::engine::schema::introspect_prepared_schemas;
use crate::engine::spool::MemoryReservation;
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

/// Per-transaction DuckDB connection paired with interrupt safety slot and initial DuckDB
/// `txid_current()` snapshot (FA-P1-01 & FA-P1-03).
/// Both read-only AND read-write transactions use `RawConn` so:
/// 1. Native C API prepare (`introspect_prepared_schemas`) runs directly on the exact transaction
///    MVCC snapshot (zero cross-snapshot fallback, zero `LIMIT 0` probe);
/// 2. `verify_txn_active()` confirms `txid_current()` has not changed before/after statements,
///    immediately invalidating the Flight transaction if the underlying transaction ever ended.
pub struct TxnConn {
    pub raw: RawConn,
    readonly: bool,
    initial_txid: String,
    pub interrupt_handle: ExecInterruptHandle,
    pub exec_slot: Arc<Mutex<ExecSlot>>,
}

impl TxnConn {
    pub fn new_readwrite(raw: RawConn, initial_txid: String) -> Self {
        let interrupt_handle = ExecInterruptHandle::Raw(raw.interrupt_handle());
        Self {
            raw,
            readonly: false,
            initial_txid,
            interrupt_handle,
            exec_slot: Arc::new(Mutex::new(ExecSlot::default())),
        }
    }

    pub fn new_readonly(raw: RawConn, initial_txid: String) -> Self {
        let interrupt_handle = ExecInterruptHandle::Raw(raw.interrupt_handle());
        Self {
            raw,
            readonly: true,
            initial_txid,
            interrupt_handle,
            exec_slot: Arc::new(Mutex::new(ExecSlot::default())),
        }
    }

    pub fn exec_control_sql(&self, sql: &str) -> Result<(), String> {
        self.raw.exec_ignore(sql)
    }

    pub fn is_readonly(&self) -> bool {
        self.readonly
    }

    /// Verify that the underlying DuckDB transaction is STILL the exact open transaction started
    /// by `BeginTransaction` (`txid_current() == initial_txid`).
    /// If DuckDB exited the transaction into autocommit mode (`cur != initial_txid`), immediately
    /// invalidates `txn_lease` so no subsequent write can ever autocommit under this transaction ID
    /// (FA-P1-01).
    pub fn verify_txn_active(&self, txn_lease: &TxnLease) -> Result<(), Status> {
        match self
            .raw
            .query_scalar_string("SELECT CAST(txid_current() AS VARCHAR)")
        {
            Ok(cur) if cur == self.initial_txid => Ok(()),
            Ok(cur) => {
                tracing::error!(
                    expected_txid = %self.initial_txid,
                    actual_txid = %cur,
                    "Underlying DuckDB transaction ended outside EndTransaction; invalidating Flight transaction"
                );
                txn_lease.invalidate();
                Err(Status::failed_precondition(
                    "Underlying DuckDB transaction is no longer active; Flight transaction has been invalidated",
                ))
            }
            Err(msg) => {
                let safe = sanitize_error_message(&msg);
                if msg.contains("aborted") {
                    // Transaction is aborted in DuckDB (will reject writes, still allows EndTransaction(Rollback))
                    Err(Status::failed_precondition(safe))
                } else {
                    txn_lease.invalidate();
                    Err(Status::failed_precondition(format!(
                        "Transaction liveness verification failed; transaction invalidated: {safe}"
                    )))
                }
            }
        }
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
/// ALWAYS declare AFTER connection/lease bindings so `in_duckdb = false` runs BEFORE returning
/// the connection to the pool or unlocking the transaction mutex (FA-P2-03).
pub(crate) struct ExecActiveDrop {
    pub(crate) slot: Arc<Mutex<ExecSlot>>,
    pub(crate) epoch: u64,
}

impl Drop for ExecActiveDrop {
    fn drop(&mut self) {
        let mut g = self.slot.lock().unwrap_or_else(|e| e.into_inner());
        if g.epoch == self.epoch {
            g.in_duckdb = false;
        }
    }
}

/// Worker-side handle paired with `CancelInterruptGuard::new_pending()` for blocking tasks that
/// open a fresh `RawConn` inside `spawn_blocking` (Prepare, `GetTables`, etc., FA-P1-07).
#[derive(Clone)]
pub(crate) struct PendingCancelContext {
    pub(crate) cancelled: Arc<AtomicBool>,
    slot: Arc<Mutex<ExecSlot>>,
    interrupt_handle: Arc<Mutex<Option<ExecInterruptHandle>>>,
}

impl PendingCancelContext {
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Register `raw`'s interrupt handle and mark `in_duckdb = true` (`epoch = 1`), returning an
    /// `ExecActiveDrop` that MUST drop before `raw`. Immediately re-checks `cancelled` to close
    /// the race between opening `raw` and caller cancellation.
    pub(crate) fn bind_raw(&self, raw: &RawConn) -> Result<ExecActiveDrop, Status> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(Status::cancelled("Request cancelled before execution"));
        }
        let ih = ExecInterruptHandle::Raw(raw.interrupt_handle());
        {
            let mut ih_g = self
                .interrupt_handle
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *ih_g = Some(ih.clone());
        }
        {
            let mut sg = self.slot.lock().unwrap_or_else(|e| e.into_inner());
            sg.epoch = 1;
            sg.in_duckdb = true;
        }
        let active = ExecActiveDrop {
            slot: self.slot.clone(),
            epoch: 1,
        };
        if self.cancelled.load(Ordering::Acquire) {
            ih.interrupt();
            return Err(Status::cancelled("Request cancelled"));
        }
        Ok(active)
    }
}

/// Async-side RAII cancellation guard that immediately sets `cancelled = true` AND calls
/// `duckdb_interrupt` on the matching execution epoch if the gRPC request drops, cancels, or
/// times out BEFORE completing (covers Prepare, `GetTables`, Update, AND pre-first-frame DoGet,
/// FA-P1-07).
pub(crate) struct CancelInterruptGuard {
    cancelled: Arc<AtomicBool>,
    slot: Arc<Mutex<ExecSlot>>,
    interrupt_handle: Arc<Mutex<Option<ExecInterruptHandle>>>,
    epoch: u64,
    disarmed: bool,
}

impl CancelInterruptGuard {
    pub(crate) fn new_pending() -> (Self, PendingCancelContext) {
        let cancelled = Arc::new(AtomicBool::new(false));
        let slot = Arc::new(Mutex::new(ExecSlot::default()));
        let interrupt_handle = Arc::new(Mutex::new(None));
        let ctx = PendingCancelContext {
            cancelled: cancelled.clone(),
            slot: slot.clone(),
            interrupt_handle: interrupt_handle.clone(),
        };
        let guard = Self {
            cancelled,
            slot,
            interrupt_handle,
            epoch: 1,
            disarmed: false,
        };
        (guard, ctx)
    }

    pub(crate) fn armed_with(
        slot: Arc<Mutex<ExecSlot>>,
        ih: ExecInterruptHandle,
        epoch: u64,
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        Self {
            cancelled,
            slot,
            interrupt_handle: Arc::new(Mutex::new(Some(ih))),
            epoch,
            disarmed: false,
        }
    }

    pub(crate) fn disarm(&mut self) {
        self.disarmed = true;
    }

    pub(crate) fn spawn_deadline_watchdog(
        &self,
        deadline: Option<Instant>,
        done_rx: oneshot::Receiver<()>,
        metrics: ServerMetrics,
    ) {
        if let Some(dl) = deadline {
            let rem = dl.saturating_duration_since(Instant::now());
            let cancelled = self.cancelled.clone();
            let slot = self.slot.clone();
            let ih_cell = self.interrupt_handle.clone();
            let epoch = self.epoch;
            tokio::spawn(async move {
                tokio::select! {
                    _ = done_rx => {}
                    _ = tokio::time::sleep(rem) => {
                        cancelled.store(true, Ordering::Release);
                        let sg = slot.lock().unwrap_or_else(|e| e.into_inner());
                        if sg.epoch == epoch && sg.in_duckdb {
                            let ih_opt = ih_cell
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .clone();
                            drop(sg);
                            if let Some(ih) = ih_opt {
                                metrics.query_timeouts_total.inc();
                                ih.interrupt();
                            }
                        }
                    }
                }
            });
        }
    }
}

impl Drop for CancelInterruptGuard {
    fn drop(&mut self) {
        if !self.disarmed {
            self.cancelled.store(true, Ordering::Release);
            let sg = self.slot.lock().unwrap_or_else(|e| e.into_inner());
            if sg.epoch == self.epoch && sg.in_duckdb {
                let ih_opt = self
                    .interrupt_handle
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                drop(sg);
                if let Some(ih) = ih_opt {
                    ih.interrupt();
                }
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

/// Helper to compute an absolute deadline safely without panicking on extreme client durations (D6).
pub(crate) fn compute_deadline(dur: Option<Duration>) -> Option<Instant> {
    dur.and_then(|d| Instant::now().checked_add(d))
}

/// Helper to bound async waits (gate, pool, prepare, DDL) by a single absolute deadline (P1-18).
pub(crate) async fn await_with_deadline<F, T>(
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
/// releases per-batch `MemoryReservation`s as batches drain or drop (FA-P1-04),
/// surfaces any producer-side terminal error, and requires explicit `completed_ok` so an abnormally
/// terminated/panicking worker NEVER appears as clean OK EOF (P0-05).
pub struct InterruptibleBatchStream {
    rx: mpsc::Receiver<Result<(RecordBatch, MemoryReservation), Status>>,
    terminal_err: Arc<Mutex<Option<Status>>>,
    completed_ok: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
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
            Poll::Ready(Some(Ok((batch, _reservation)))) => Poll::Ready(Some(Ok(batch))),
            Poll::Ready(Some(Err(err))) => {
                self.finished = true;
                if let Ok(mut g) = self.terminal_err.lock() {
                    *g = None;
                }
                Poll::Ready(Some(Err(err)))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for InterruptibleBatchStream {
    fn drop(&mut self) {
        if !self.finished {
            self.cancelled.store(true, Ordering::Release);
            let g = self.slot.lock().unwrap_or_else(|e| e.into_inner());
            if g.epoch == self.epoch && g.in_duckdb {
                drop(g);
                self.interrupt_handle.interrupt();
            }
        }
    }
}

/// Unified query/DML/DDL execution pipeline shared across all Flight SQL RPC endpoints.
pub struct Executor {
    pub engine: Arc<Engine>,
    pub query_gate: Arc<QueryGate>,
    /// Independent concurrency limiter for Prepare and Metadata (`GetTables`) calls (FA-P1-07).
    pub prepare_semaphore: Arc<tokio::sync::Semaphore>,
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
        let prep_permits = (engine.config.pool_size.saturating_mul(2)).clamp(4, 64);
        Self {
            engine,
            query_gate,
            prepare_semaphore: Arc::new(tokio::sync::Semaphore::new(prep_permits)),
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

    /// Compute effective timeout for Prepare operations (bounded even when `query_timeout == 0`, FA-P1-07).
    pub fn effective_prepare_timeout(
        &self,
        cls: &SqlClassification,
        client_timeout: Option<Duration>,
    ) -> Option<Duration> {
        let prep_default = if self.engine.config.prepare_timeout_secs > 0 {
            Some(Duration::from_secs(self.engine.config.prepare_timeout_secs))
        } else {
            None
        };
        let base = self.effective_timeout(cls, client_timeout);
        match (base, prep_default) {
            (Some(b), Some(p)) => Some(b.min(p)),
            (Some(b), None) => Some(b),
            (None, Some(p)) => Some(p),
            (None, None) => None,
        }
    }

    /// Compute effective timeout for metadata RPCs (`GetTables`, `GetCatalogs`, etc., FA-P1-07).
    pub fn effective_metadata_timeout(&self, client_timeout: Option<Duration>) -> Option<Duration> {
        let meta_default = if self.engine.config.metadata_timeout_secs > 0 {
            Some(Duration::from_secs(self.engine.config.metadata_timeout_secs))
        } else {
            None
        };
        match (meta_default, client_timeout) {
            (Some(m), Some(c)) => Some(m.min(c)),
            (Some(m), None) => Some(m),
            (None, Some(c)) => Some(c),
            (None, None) => None,
        }
    }

    /// Zero-side-effect preparation / schema introspection for both Statement and PreparedStatement flows.
    /// Bounded by `prepare_semaphore`, `prepare_timeout_secs` / `grpc-timeout`, and `CancelInterruptGuard` (FA-P1-07).
    /// Inside an explicit transaction (both RO and RW), ALWAYS prepares natively on THAT EXACT
    /// transaction's `RawConn` snapshot with ZERO cross-snapshot fallback (FA-P1-03).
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
        let prepare_deadline = compute_deadline(self.effective_prepare_timeout(&cls, client_timeout));

        // FA-P1-07: Bound concurrent Prepare operations independently from QueryGate
        let prep_permit = await_with_deadline(
            prepare_deadline,
            self.prepare_semaphore.clone().acquire_owned(),
            "SQL prepare timed out waiting for prepare concurrency budget",
        )
        .await?
        .map_err(|_| Status::unavailable("Server prepare semaphore closed"))?;

        // P0-01: Restricted (readonly / non-admin) Prepare runs strictly through single-connection
        // zero-execution native C API verify+introspect inside a frozen `BEGIN TRANSACTION READ ONLY`
        // snapshot (or the exact transaction's `RawConn` readonly connection).
        if enforce_readonly_native {
            let res = self
                .prepare_readonly_statement(sql, target, &cls, prepare_deadline)
                .await;
            drop(prep_permit);
            return res;
        }

        // FA-P1-01: Native parser defense-in-depth on a fresh RawConn (NEVER on the active txn
        // connection, so speculative multi-statement checks cannot abort an open user transaction!).
        if cls.statement_count > 1 || matches!(cls.kind, StatementKind::Transaction | StatementKind::Other) {
            let eng = self.engine.clone();
            let sql_chk = sql.to_string();
            let chk = tokio::task::spawn_blocking(move || -> Result<(), String> {
                let fresh = eng.open_raw_connection()?;
                reject_native_transaction_control(&fresh, &sql_chk)
            })
            .await
            .map_err(|e| Status::internal(format!("Native SQL check join error: {e}")))?;
            if let Err(err_msg) = chk {
                return Err(map_raw_duckdb_err(err_msg, prepare_deadline));
            }
        }

        // FA-P1-03: Inside an explicit read-write transaction, ALWAYS introspect natively on THAT
        // EXACT transaction's `RawConn` (ZERO `LIMIT 0` probe, ZERO fallback to an outside fresh
        // connection!). Sees uncommitted temp tables shadowing persistent tables AND preserves exact
        // `parameter_schema`.
        if let ConnTarget::Txn(txn_lease) = target {
            let mut attempt = 0u8;
            loop {
                let guard = await_with_deadline(
                    prepare_deadline,
                    txn_lease.conn().clone().lock_owned(),
                    "Transaction prepare timed out waiting for transaction lock",
                )
                .await?;
                if txn_lease.is_closed() {
                    return Err(Status::failed_precondition("Transaction has already ended"));
                }
                let slot = guard.exec_slot.clone();
                let ih = guard.interrupt_handle.clone();
                let epoch = {
                    let mut g = slot.lock().unwrap_or_else(|e| e.into_inner());
                    g.epoch = g.epoch.wrapping_add(1);
                    g.in_duckdb = true;
                    g.epoch
                };
                let cancelled = Arc::new(AtomicBool::new(false));
                let mut cancel_guard =
                    CancelInterruptGuard::armed_with(slot.clone(), ih, epoch, cancelled.clone());
                let (done_tx, done_rx) = oneshot::channel::<()>();
                cancel_guard.spawn_deadline_watchdog(
                    prepare_deadline,
                    done_rx,
                    self.metrics.clone(),
                );

                let tl_hold = txn_lease.clone();
                let sql_owned = sql.to_string();
                let cls_clone = cls.clone();
                let worker_slot = slot.clone();
                let worker_cancelled = cancelled.clone();
                let introspect_res = await_with_deadline(
                    prepare_deadline,
                    tokio::task::spawn_blocking(move || -> Result<crate::engine::schema::IntrospectedSchema, Result<String, Status>> {
                        let guard = guard;
                        let _active = ExecActiveDrop {
                            slot: worker_slot,
                            epoch,
                        };
                        if worker_cancelled.load(Ordering::Acquire) {
                            let _ = done_tx.send(());
                            return Err(Err(Status::cancelled("Transaction prepare cancelled")));
                        }
                        if let Err(st) = guard.verify_txn_active(&tl_hold) {
                            let _ = done_tx.send(());
                            return Err(Err(st));
                        }
                        let out = introspect_prepared_schemas(&guard.raw, &sql_owned, &cls_clone, false)
                            .map_err(Ok);
                        let _ = done_tx.send(());
                        out
                    }),
                    "Transaction prepare exceeded execution timeout",
                )
                .await;
                let introspect_res = match introspect_res {
                    Ok(join_res) => {
                        cancel_guard.disarm();
                        join_res.map_err(|e| Status::internal(format!("Prepare task join error: {e}")))?
                    }
                    Err(timeout_st) => {
                        drop(cancel_guard);
                        return Err(timeout_st);
                    }
                };

                match introspect_res {
                    Ok(info) => {
                        return Ok(PreparedSchemaResult {
                            dataset_schema: info.dataset_schema,
                            parameter_schema: info.parameter_schema,
                            spooled_key: None,
                        });
                    }
                    Err(Err(status)) => return Err(status),
                    Err(Ok(err_msg)) => {
                        if let Some(msg) = err_msg.strip_prefix("PERMISSION_DENIED:") {
                            return Err(Status::permission_denied(sanitize_error_message(msg.trim())));
                        }
                        if let Some(msg) = err_msg.strip_prefix("INVALID_ARGUMENT:") {
                            return Err(Status::invalid_argument(sanitize_error_message(msg.trim())));
                        }
                        if err_msg.contains("VARIANT column") {
                            return Err(Status::invalid_argument(sanitize_error_message(&err_msg)));
                        }
                        if attempt == 0 && is_catalog_missing_error(&err_msg) && self.syncer.is_some() {
                            attempt += 1;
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
                        // Unpreparable single read-only query (e.g. PIVOT/SHOW) inside RW transaction:
                        // execute-and-spool ON THIS EXACT TRANSACTION connection!
                        if cls.kind == StatementKind::Query
                            && cls.is_read_only_unpreparable_candidate
                            && cls.statement_count == 1
                        {
                            drop(prep_permit);
                            return self
                                .fallback_spool_unpreparable_query(
                                    sql,
                                    ConnTarget::Txn(txn_lease),
                                    &cls,
                                    sub,
                                    role,
                                    prepare_deadline,
                                )
                                .await;
                        }
                        return Err(Status::internal(format!(
                            "Prepare failed: {}",
                            sanitize_error_message(&err_msg)
                        )));
                    }
                }
            }
        }

        // Standard Pooled path: C API introspect (ZERO side effects), bounded by prepare_deadline & CancelInterruptGuard
        let mut attempt = 0u8;
        loop {
            let (mut cancel_guard, cancel_ctx) = CancelInterruptGuard::new_pending();
            let (done_tx, done_rx) = oneshot::channel::<()>();
            cancel_guard.spawn_deadline_watchdog(prepare_deadline, done_rx, self.metrics.clone());

            let engine = self.engine.clone();
            let sql_owned = sql.to_string();
            let cls_clone = cls.clone();
            let introspect_res = await_with_deadline(
                prepare_deadline,
                tokio::task::spawn_blocking(move || -> Result<crate::engine::schema::IntrospectedSchema, Result<String, Status>> {
                    if cancel_ctx.is_cancelled() {
                        let _ = done_tx.send(());
                        return Err(Err(Status::cancelled("SQL prepare cancelled")));
                    }
                    let raw = engine.open_raw_connection().map_err(Ok)?;
                    let _active = cancel_ctx.bind_raw(&raw).map_err(Err)?;
                    let out = introspect_prepared_schemas(&raw, &sql_owned, &cls_clone, false)
                        .map_err(Ok);
                    let _ = done_tx.send(());
                    out
                }),
                "SQL prepare exceeded execution timeout",
            )
            .await;
            let introspect_res = match introspect_res {
                Ok(join_res) => {
                    cancel_guard.disarm();
                    join_res.map_err(|e| Status::internal(format!("Prepare task join error: {e}")))?
                }
                Err(timeout_st) => {
                    drop(cancel_guard);
                    return Err(timeout_st);
                }
            };

            match introspect_res {
                Ok(info) => {
                    return Ok(PreparedSchemaResult {
                        dataset_schema: info.dataset_schema,
                        parameter_schema: info.parameter_schema,
                        spooled_key: None,
                    });
                }
                Err(Err(status)) => return Err(status),
                Err(Ok(err_msg)) => {
                    if let Some(msg) = err_msg.strip_prefix("PERMISSION_DENIED:") {
                        return Err(Status::permission_denied(sanitize_error_message(msg.trim())));
                    }
                    if let Some(msg) = err_msg.strip_prefix("INVALID_ARGUMENT:") {
                        return Err(Status::invalid_argument(sanitize_error_message(msg.trim())));
                    }
                    if err_msg.contains("VARIANT column") {
                        return Err(Status::invalid_argument(sanitize_error_message(&err_msg)));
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

                    // Fallback: Unpreparable read-only query (e.g. PIVOT/UNPIVOT/SUMMARIZE/SHOW)
                    // for authorized admin/RW callers only.
                    if cls.kind == StatementKind::Query
                        && cls.is_read_only_unpreparable_candidate
                        && cls.statement_count == 1
                    {
                        drop(prep_permit);
                        return self
                            .fallback_spool_unpreparable_query(
                                sql,
                                ConnTarget::Pooled,
                                &cls,
                                sub,
                                role,
                                prepare_deadline,
                            )
                            .await;
                    }

                    return Err(Status::internal(format!(
                        "Prepare failed: {}",
                        sanitize_error_message(&err_msg)
                    )));
                }
            }
        }
    }

    /// Zero-execution, single-connection verified read-only preparation (closes P0-01 & FA-P1-07).
    /// - For explicit transactions: operates directly on `TxnConn` (`readonly == true`) in the exact
    ///   transaction MVCC snapshot with `CancelInterruptGuard` and `verify_txn_active`.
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
            let res: Result<crate::engine::schema::IntrospectedSchema, Result<String, Status>> =
                match &target {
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
                        if !guard.is_readonly() {
                            return Err(Status::permission_denied(
                                "Restricted caller cannot prepare on non-readonly transaction",
                            ));
                        }
                        let slot = guard.exec_slot.clone();
                        let ih = guard.interrupt_handle.clone();
                        let epoch = {
                            let mut g = slot.lock().unwrap_or_else(|e| e.into_inner());
                            g.epoch = g.epoch.wrapping_add(1);
                            g.in_duckdb = true;
                            g.epoch
                        };
                        let cancelled = Arc::new(AtomicBool::new(false));
                        let mut cancel_guard = CancelInterruptGuard::armed_with(
                            slot.clone(),
                            ih,
                            epoch,
                            cancelled.clone(),
                        );
                        let (done_tx, done_rx) = oneshot::channel::<()>();
                        cancel_guard.spawn_deadline_watchdog(
                            deadline,
                            done_rx,
                            self.metrics.clone(),
                        );

                        let tl_hold = txn_lease.clone();
                        let sql_owned = sql.to_string();
                        let cls_clone = cls.clone();
                        let audit = self.audit.clone();
                        let worker_slot = slot.clone();
                        let worker_cancelled = cancelled.clone();
                        let join = await_with_deadline(
                            deadline,
                            tokio::task::spawn_blocking(move || {
                                let guard = guard;
                                let _active = ExecActiveDrop {
                                    slot: worker_slot,
                                    epoch,
                                };
                                if worker_cancelled.load(Ordering::Acquire) {
                                    let _ = done_tx.send(());
                                    return Err(Err(Status::cancelled(
                                        "Read-only transaction prepare cancelled",
                                    )));
                                }
                                if let Err(st) = guard.verify_txn_active(&tl_hold) {
                                    let _ = done_tx.send(());
                                    return Err(Err(st));
                                }
                                let out = (|| {
                                    let verified = prepare_and_verify_readonly(
                                        &guard.raw,
                                        &sql_owned,
                                        &cls_clone,
                                        Some(&audit.binder_prepare_starts),
                                    )?;
                                    verified.introspect_schemas()
                                })()
                                .map_err(Ok);
                                let _ = done_tx.send(());
                                out
                            }),
                            "Read-only transaction prepare timed out",
                        )
                        .await;
                        match join {
                            Ok(jr) => {
                                cancel_guard.disarm();
                                jr.map_err(|e| {
                                    Status::internal(format!("Prepare task join error: {e}"))
                                })?
                            }
                            Err(st) => {
                                drop(cancel_guard);
                                return Err(st);
                            }
                        }
                    }
                    ConnTarget::Pooled => {
                        let (mut cancel_guard, cancel_ctx) = CancelInterruptGuard::new_pending();
                        let (done_tx, done_rx) = oneshot::channel::<()>();
                        cancel_guard.spawn_deadline_watchdog(
                            deadline,
                            done_rx,
                            self.metrics.clone(),
                        );

                        let engine = self.engine.clone();
                        let sql_owned = sql.to_string();
                        let cls_clone = cls.clone();
                        let audit = self.audit.clone();
                        let join = await_with_deadline(
                            deadline,
                            tokio::task::spawn_blocking(move || {
                                if cancel_ctx.is_cancelled() {
                                    let _ = done_tx.send(());
                                    return Err(Err(Status::cancelled(
                                        "Read-only SQL prepare cancelled",
                                    )));
                                }
                                let raw = engine.open_raw_connection().map_err(Ok)?;
                                let _active = cancel_ctx.bind_raw(&raw).map_err(Err)?;
                                let out = (|| {
                                    let _ro_txn = ReadOnlyTxnRollbackGuard::begin(&raw)?;
                                    let verified = prepare_and_verify_readonly(
                                        &raw,
                                        &sql_owned,
                                        &cls_clone,
                                        Some(&audit.binder_prepare_starts),
                                    )?;
                                    verified.introspect_schemas()
                                })()
                                .map_err(Ok);
                                let _ = done_tx.send(());
                                out
                            }),
                            "Read-only SQL prepare timed out",
                        )
                        .await;
                        match join {
                            Ok(jr) => {
                                cancel_guard.disarm();
                                jr.map_err(|e| {
                                    Status::internal(format!("Prepare task join error: {e}"))
                                })?
                            }
                            Err(st) => {
                                drop(cancel_guard);
                                return Err(st);
                            }
                        }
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
                Err(Err(status)) => return Err(status),
                Err(Ok(err_msg)) => {
                    if let Some(msg) = err_msg.strip_prefix("PERMISSION_DENIED:") {
                        return Err(Status::permission_denied(sanitize_error_message(msg.trim())));
                    }
                    if err_msg.contains("VARIANT column") {
                        return Err(Status::invalid_argument(sanitize_error_message(&err_msg)));
                    }
                    if err_msg.contains("INTERRUPT") || err_msg.contains("Interrupted") {
                        return Err(map_raw_duckdb_err(err_msg, deadline));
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
                        "Read-only SQL validation failed: {}",
                        sanitize_error_message(&err_msg)
                    )));
                }
            }
        }
        Err(Status::invalid_argument(
            "Read-only SQL validation failed after catalog refresh",
        ))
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
        let (schema, batches, reservation) = self
            .execute_collect_batches(sql, target, &[], cls, deadline, Some(max_bytes))
            .await?;
        let key = uuid::Uuid::new_v4().as_bytes().to_vec();
        self.engine
            .spool
            .insert_reserved(
                key.clone(),
                schema.clone(),
                batches,
                reservation,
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
        let deadline = compute_deadline(timeout);

        // P0-01: Restricted (readonly / non-admin) execution NEVER uses a separate pre-check
        // connection or unverified re-bind on retry. Every attempt (including post-sync retry)
        // runs on ONE connection inside `BEGIN TRANSACTION READ ONLY`, verifying + executing
        // the EXACT SAME `duckdb_prepared_statement` handle!
        let enforce_readonly_native = self.engine.config.readonly
            || (self.engine.config.has_admin_password && role != "admin");

        // FA-P1-04: Share inbound Arrow batches via Arc (zero buffer copy, zero pre-expansion into
        // Vec<Vec<Value>>, zero deep clone on retry — rows are extracted one-by-one inside worker).
        let param_batches = Arc::new(params.to_vec());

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
                    param_batches.clone(),
                    rem_timeout,
                )
                .await
            } else {
                self.execute_stream_once(
                    sql,
                    txn_clone,
                    &cls,
                    param_batches.clone(),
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
    /// execution for restricted (`readonly` / non-admin) callers (closes P0-01, FA-P1-04, FA-P1-07).
    async fn execute_readonly_stream_once(
        &self,
        sql: &str,
        txn_lease: Option<TxnLease>,
        cls: &SqlClassification,
        param_batches: Arc<Vec<RecordBatch>>,
        timeout: Option<Duration>,
    ) -> Result<(Arc<Schema>, Pin<Box<dyn Stream<Item = Result<RecordBatch, Status>> + Send>>), Status> {
        let deadline = compute_deadline(timeout);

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
        let (batch_tx, batch_rx) = mpsc::channel::<Result<(RecordBatch, MemoryReservation), Status>>(8);
        let (done_tx, done_rx) = oneshot::channel::<()>();
        let terminal_err: Arc<Mutex<Option<Status>>> = Arc::new(Mutex::new(None));
        let completed_ok = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));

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
            let mut g = slot.lock().unwrap_or_else(|e| e.into_inner());
            g.epoch = g.epoch.wrapping_add(1);
            g.in_duckdb = true;
            g.epoch
        };

        // FA-P1-07: Pre-first-frame cancellation guard interrupts DuckDB IMMEDIATELY if the client
        // disconnects or times out while waiting for the first schema frame!
        let mut pre_first_frame_guard = CancelInterruptGuard::armed_with(
            slot.clone(),
            interrupt_handle.clone(),
            epoch,
            cancelled.clone(),
        );
        pre_first_frame_guard.spawn_deadline_watchdog(deadline, done_rx, self.metrics.clone());

        let worker_slot = slot.clone();
        let worker_terminal_err = terminal_err.clone();
        let worker_completed_ok = completed_ok.clone();
        let worker_cancelled = cancelled.clone();
        let memory_budget = self.engine.memory_budget.clone();
        let audit = self.audit.clone();

        tokio::task::spawn_blocking(move || {
            let _permit: QueryPermit = permit;
            let lease = lease;
            // FA-P2-03: Declared AFTER `lease` so `in_duckdb = false` ALWAYS executes BEFORE `lease` drops!
            let active_guard = ExecActiveDrop {
                slot: worker_slot,
                epoch,
            };

            let mut schema_tx = Some(schema_tx);
            let result: Result<(), Status> = (|| {
                if worker_cancelled.load(Ordering::Acquire) {
                    return Err(Status::cancelled("Query cancelled before execution"));
                }

                let (raw, _ro_guard): (&RawConn, Option<ReadOnlyTxnRollbackGuard<'_>>) =
                    match &lease {
                        RoLease::PooledRaw(r) => {
                            let guard = ReadOnlyTxnRollbackGuard::begin(r)
                                .map_err(Status::internal)?;
                            (r, Some(guard))
                        }
                        RoLease::Txn(t, tl) => {
                            if !t.is_readonly() {
                                return Err(Status::permission_denied(
                                    "Restricted caller cannot execute on non-readonly transaction",
                                ));
                            }
                            t.verify_txn_active(tl)?;
                            (&t.raw, None)
                        }
                    };

                // Single-connection, frozen-snapshot PRE-BIND authorization + native prepare.
                let verified = prepare_and_verify_readonly(
                    raw,
                    &sql_owned,
                    &cls_clone,
                    Some(&audit.binder_prepare_starts),
                )
                .map_err(|err_msg| {
                    if let Some(msg) = err_msg.strip_prefix("PERMISSION_DENIED:") {
                        Status::permission_denied(sanitize_error_message(msg.trim()))
                    } else if err_msg.contains("VARIANT column") {
                        Status::invalid_argument(sanitize_error_message(&err_msg))
                    } else if err_msg.contains("INTERRUPT") || err_msg.contains("Interrupted") {
                        map_raw_duckdb_err(err_msg, deadline)
                    } else {
                        Status::invalid_argument(format!(
                            "Read-only SQL validation failed: {}",
                            sanitize_error_message(&err_msg)
                        ))
                    }
                })?;

                // Execute THE EXACT SAME verified prepared statement handle inside the SAME
                // kernel-enforced `BEGIN TRANSACTION READ ONLY` transaction!
                audit.stream_exec_starts.fetch_add(1, Ordering::AcqRel);

                let total_param_rows = count_param_rows(&param_batches);
                let mut stream_one_row = |row_params: &[duckdb::types::Value]| -> Result<bool, Status> {
                    if worker_cancelled.load(Ordering::Acquire) {
                        return Err(Status::cancelled("Query interrupted"));
                    }
                    if let Some(dl) = deadline {
                        if Instant::now() >= dl {
                            return Err(Status::deadline_exceeded(
                                "Query streaming deadline exceeded",
                            ));
                        }
                    }

                    let mut stream = verified
                        .bind_and_execute_streaming(row_params)
                        .map_err(|e| map_raw_duckdb_err(e, deadline))?;

                    let schema = stream.schema();
                    if let Some(tx) = schema_tx.take() {
                        if tx.send(Ok(schema)).is_err() {
                            return Ok(false);
                        }
                    }

                    for batch_res in &mut stream {
                        if worker_cancelled.load(Ordering::Acquire) {
                            return Ok(false);
                        }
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
                                    return Ok(false);
                                }
                                let batch_bytes = batch.get_array_memory_size().max(64);
                                let reservation = match memory_budget.try_reserve(batch_bytes) {
                                    Ok(r) => r,
                                    Err(msg) => {
                                        let st = Status::resource_exhausted(msg);
                                        if let Ok(mut g) = worker_terminal_err.lock() {
                                            *g = Some(st.clone());
                                        }
                                        let _ = rt_handle.block_on(
                                            batch_tx.send_timeout(Err(st), Duration::from_secs(5)),
                                        );
                                        return Ok(false);
                                    }
                                };
                                match rt_handle.block_on(
                                    batch_tx.send_timeout(Ok((batch, reservation)), send_wait),
                                ) {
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
                                        return Ok(false);
                                    }
                                    Err(tokio::sync::mpsc::error::SendTimeoutError::Closed(_)) => {
                                        return Ok(false);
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
                                return Ok(false);
                            }
                        }
                    }
                    Ok(true)
                };

                if total_param_rows == 0 {
                    let _ = stream_one_row(&[])?;
                } else {
                    'param_batches: for batch in param_batches.iter() {
                        for row_idx in 0..batch.num_rows() {
                            let row = extract_param_row(batch, row_idx)
                                .map_err(Status::invalid_argument)?;
                            if !stream_one_row(&row)? {
                                break 'param_batches;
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
            // FA-P2-03: Drop active_guard BEFORE releasing connection/txn lease!
            drop(active_guard);
            drop(lease);
        });

        let schema = await_with_deadline(
            deadline,
            schema_rx,
            "Query timed out before producing result schema",
        )
        .await?
        .map_err(|_| Status::internal("Query worker terminated before producing schema"))??;

        // Hand off cancellation responsibility from pre_first_frame_guard to InterruptibleBatchStream!
        pre_first_frame_guard.disarm();

        let stream = InterruptibleBatchStream {
            rx: batch_rx,
            terminal_err,
            completed_ok,
            cancelled,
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
        cls: &SqlClassification,
        param_batches: Arc<Vec<RecordBatch>>,
        mark_dirty: bool,
        timeout: Option<Duration>,
    ) -> Result<(Arc<Schema>, Pin<Box<dyn Stream<Item = Result<RecordBatch, Status>> + Send>>), Status> {
        let deadline = compute_deadline(timeout);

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
        let (batch_tx, batch_rx) = mpsc::channel::<Result<(RecordBatch, MemoryReservation), Status>>(8);
        let (done_tx, done_rx) = oneshot::channel::<()>();
        let terminal_err: Arc<Mutex<Option<Status>>> = Arc::new(Mutex::new(None));
        let completed_ok = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));

        let sql_owned = sql.to_string();
        let is_unpreparable_candidate = cls.is_read_only_unpreparable_candidate;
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
                if guard.is_readonly() {
                    return Err(Status::permission_denied(
                        "Read-only transaction must execute via verified read-only path",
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
            let mut g = slot.lock().unwrap_or_else(|e| e.into_inner());
            g.epoch = g.epoch.wrapping_add(1);
            g.in_duckdb = true;
            g.epoch
        };

        // FA-P1-07: Pre-first-frame cancellation guard + timeout watchdog
        let mut pre_first_frame_guard = CancelInterruptGuard::armed_with(
            slot.clone(),
            interrupt_handle.clone(),
            epoch,
            cancelled.clone(),
        );
        pre_first_frame_guard.spawn_deadline_watchdog(deadline, done_rx, self.metrics.clone());

        let worker_slot = slot.clone();
        let worker_terminal_err = terminal_err.clone();
        let worker_completed_ok = completed_ok.clone();
        let worker_cancelled = cancelled.clone();
        let memory_budget = self.engine.memory_budget.clone();
        let engine_for_chk = self.engine.clone();
        let audit = self.audit.clone();

        tokio::task::spawn_blocking(move || {
            let _permit: QueryPermit = permit;
            let mut lease = lease;
            // FA-P2-03: Declared AFTER `lease` so `in_duckdb = false` runs BEFORE releasing connection!
            let active_guard = ExecActiveDrop {
                slot: worker_slot,
                epoch,
            };

            let mut schema_tx = Some(schema_tx);
            let result: Result<(), Status> = (|| {
                if worker_cancelled.load(Ordering::Acquire) {
                    return Err(Status::cancelled("Query cancelled before execution"));
                }

                let total_param_rows = count_param_rows(&param_batches);

                // Helper closure to send a batch with unified MemoryBudget reservation (FA-P1-04)
                let send_batch = |batch: RecordBatch| -> bool {
                    let send_wait = deadline
                        .map(|dl| dl.saturating_duration_since(Instant::now()))
                        .unwrap_or(Duration::from_secs(300));
                    if send_wait.is_zero() {
                        let st = Status::deadline_exceeded("Query streaming deadline exceeded");
                        if let Ok(mut g) = worker_terminal_err.lock() {
                            *g = Some(st.clone());
                        }
                        let _ = batch_tx.try_send(Err(st));
                        return false;
                    }
                    let batch_bytes = batch.get_array_memory_size().max(64);
                    let reservation = match memory_budget.try_reserve(batch_bytes) {
                        Ok(r) => r,
                        Err(msg) => {
                            let st = Status::resource_exhausted(msg);
                            if let Ok(mut g) = worker_terminal_err.lock() {
                                *g = Some(st.clone());
                            }
                            let _ = rt_handle
                                .block_on(batch_tx.send_timeout(Err(st), Duration::from_secs(5)));
                            return false;
                        }
                    };
                    match rt_handle
                        .block_on(batch_tx.send_timeout(Ok((batch, reservation)), send_wait))
                    {
                        Ok(()) => true,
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
                            false
                        }
                        Err(tokio::sync::mpsc::error::SendTimeoutError::Closed(_)) => false,
                    }
                };

                match &mut lease {
                    Lease::Txn(t, tl) => {
                        // FA-P1-01 & FA-P1-03: Verify txid_current() and execute directly on txn's RawConn!
                        t.verify_txn_active(tl)?;

                        let exec_res: Result<(), Status> = (|| {
                            if total_param_rows == 0 && is_unpreparable_candidate {
                                // FA-P1-01: Check native transaction control on a fresh RawConn BEFORE
                                // executing directly via duckdb_query so speculative prepare never aborts `t.raw`!
                                if let Ok(fresh_raw) = engine_for_chk.open_raw_connection() {
                                    reject_native_transaction_control(&fresh_raw, &sql_owned)
                                        .map_err(|e| map_raw_duckdb_err(e, deadline))?;
                                }
                                audit.stream_exec_starts.fetch_add(1, Ordering::AcqRel);
                                let mut stream = execute_raw_query_streaming(&t.raw, &sql_owned)
                                    .map_err(|e| map_raw_duckdb_err(e, deadline))?;
                                let schema = stream.schema();
                                if let Some(tx) = schema_tx.take() {
                                    if tx.send(Ok(schema)).is_err() {
                                        return Ok(());
                                    }
                                }
                                for batch_res in &mut stream {
                                    if worker_cancelled.load(Ordering::Acquire) {
                                        break;
                                    }
                                    match batch_res {
                                        Ok(b) => {
                                            if !send_batch(b) {
                                                break;
                                            }
                                        }
                                        Err(e) => {
                                            let st = map_raw_duckdb_err(e, deadline);
                                            if let Ok(mut g) = worker_terminal_err.lock() {
                                                *g = Some(st.clone());
                                            }
                                            let _ = rt_handle.block_on(batch_tx.send_timeout(
                                                Err(st),
                                                Duration::from_secs(5),
                                            ));
                                            break;
                                        }
                                    }
                                }
                                return Ok(());
                            }

                            let raw_stmt = RawPreparedStmt::prepare(&t.raw, &sql_owned)
                                .map_err(|e| map_raw_duckdb_err(e, deadline))?;
                            audit.stream_exec_starts.fetch_add(1, Ordering::AcqRel);

                            let mut run_row = |row: &[duckdb::types::Value]| -> Result<bool, Status> {
                                if worker_cancelled.load(Ordering::Acquire) {
                                    return Err(Status::cancelled("Query interrupted"));
                                }
                                if let Some(dl) = deadline {
                                    if Instant::now() >= dl {
                                        return Err(Status::deadline_exceeded(
                                            "Query streaming deadline exceeded",
                                        ));
                                    }
                                }
                                let mut stream = raw_stmt
                                    .bind_and_execute_streaming(row)
                                    .map_err(|e| map_raw_duckdb_err(e, deadline))?;
                                let schema = stream.schema();
                                if let Some(tx) = schema_tx.take() {
                                    if tx.send(Ok(schema)).is_err() {
                                        return Ok(false);
                                    }
                                }
                                for batch_res in &mut stream {
                                    if worker_cancelled.load(Ordering::Acquire) {
                                        return Ok(false);
                                    }
                                    match batch_res {
                                        Ok(b) => {
                                            if !send_batch(b) {
                                                return Ok(false);
                                            }
                                        }
                                        Err(e) => {
                                            let st = map_raw_duckdb_err(e, deadline);
                                            if let Ok(mut g) = worker_terminal_err.lock() {
                                                *g = Some(st.clone());
                                            }
                                            let _ = rt_handle.block_on(batch_tx.send_timeout(
                                                Err(st),
                                                Duration::from_secs(5),
                                            ));
                                            return Ok(false);
                                        }
                                    }
                                }
                                Ok(true)
                            };

                            if total_param_rows == 0 {
                                let _ = run_row(&[])?;
                            } else {
                                'txn_batches: for batch in param_batches.iter() {
                                    for row_idx in 0..batch.num_rows() {
                                        let row = extract_param_row(batch, row_idx)
                                            .map_err(Status::invalid_argument)?;
                                        if !run_row(&row)? {
                                            break 'txn_batches;
                                        }
                                    }
                                }
                            }
                            Ok(())
                        })();

                        // FA-P1-01: Post-statement txid_current() check catches any unexpected txn exit!
                        if let Err(liveness_st) = t.verify_txn_active(tl) {
                            if exec_res.is_ok() {
                                return Err(liveness_st);
                            }
                        }
                        exec_res
                    }
                    Lease::Pooled(p, _) => {
                        if mark_dirty {
                            p.mark_dirty();
                        }
                        let conn: &Connection = p.conn();
                        let mut stmt = conn
                            .prepare(&sql_owned)
                            .map_err(|e| map_duckdb_err(e, deadline))?;
                        audit.stream_exec_starts.fetch_add(1, Ordering::AcqRel);

                        let mut run_row = |row: &[duckdb::types::Value]| -> Result<bool, Status> {
                            if worker_cancelled.load(Ordering::Acquire) {
                                return Err(Status::cancelled("Query interrupted"));
                            }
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
                                    return Ok(false);
                                }
                            }
                            for batch_res in &mut stream {
                                if worker_cancelled.load(Ordering::Acquire) {
                                    return Ok(false);
                                }
                                match batch_res {
                                    Ok(b) => {
                                        if !send_batch(b) {
                                            return Ok(false);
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
                                        return Ok(false);
                                    }
                                }
                            }
                            Ok(true)
                        };

                        if total_param_rows == 0 {
                            let _ = run_row(&[])?;
                        } else {
                            'pool_batches: for batch in param_batches.iter() {
                                for row_idx in 0..batch.num_rows() {
                                    let row = extract_param_row(batch, row_idx)
                                        .map_err(Status::invalid_argument)?;
                                    if !run_row(&row)? {
                                        break 'pool_batches;
                                    }
                                }
                            }
                        }
                        Ok(())
                    }
                }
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

            // P0-06 defense-in-depth: never return a pooled connection with an open transaction
            if let Lease::Pooled(ref mut p, _) = lease {
                if p.is_dirty() && p.conn().execute_batch("ROLLBACK").is_ok() {
                    tracing::warn!("Rolled back unexpected open transaction on dirty pooled connection");
                }
            }

            worker_completed_ok.store(true, Ordering::Release);
            let _ = done_tx.send(());
            // FA-P2-03: Drop active_guard BEFORE releasing connection/txn lease!
            drop(active_guard);
            drop(lease);
        });

        let schema = await_with_deadline(
            deadline,
            schema_rx,
            "Query timed out before producing result schema",
        )
        .await?
        .map_err(|_| Status::internal("Query worker terminated before producing schema"))??;

        // Hand off cancellation responsibility from pre_first_frame_guard to InterruptibleBatchStream!
        pre_first_frame_guard.disarm();

        let stream = InterruptibleBatchStream {
            rx: batch_rx,
            terminal_err,
            completed_ok,
            cancelled,
            slot,
            interrupt_handle,
            epoch,
            finished: false,
        };
        Ok((schema, Box::pin(stream)))
    }

    /// Execute a query and collect all batches (used for unpreparable PIVOT spooling).
    /// Respects the caller's single absolute `deadline` (P1-18) and holds unified `MemoryReservation`
    /// across collection so batches stay budgeted into `ResultSpool` (FA-P1-04).
    pub async fn execute_collect_batches(
        &self,
        sql: &str,
        target: ConnTarget,
        params: &[RecordBatch],
        cls: &SqlClassification,
        deadline: Option<Instant>,
        max_bytes: Option<usize>,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>, MemoryReservation), Status> {
        use futures::StreamExt;
        let timeout = deadline.map(|dl| dl.saturating_duration_since(Instant::now()));
        let param_batches = Arc::new(params.to_vec());
        let txn_arc = match target {
            ConnTarget::Pooled => None,
            ConnTarget::Txn(t) => Some(t),
        };

        let (schema, mut stream) = self
            .execute_stream_once(
                sql,
                txn_arc,
                cls,
                param_batches,
                cls.is_dirty_session,
                timeout,
            )
            .await?;

        let mut batches = Vec::new();
        let mut total_bytes: usize = 0;
        let mut reservation = MemoryReservation::empty(self.engine.memory_budget.clone());
        while let Some(item) = stream.next().await {
            let batch = item?;
            let batch_bytes = batch.get_array_memory_size().max(64);
            total_bytes = total_bytes.saturating_add(batch_bytes);
            if let Some(cap) = max_bytes {
                if total_bytes > cap {
                    return Err(Status::resource_exhausted(format!(
                        "Query result exceeded spool memory limit ({cap} bytes)"
                    )));
                }
            }
            reservation
                .reserve_more(batch_bytes)
                .map_err(Status::resource_exhausted)?;
            batches.push(batch);
        }
        Ok((schema, batches, reservation))
    }

    /// Execute a parameterized metadata query directly with DuckDB `Value` parameters,
    /// bounded by `prepare_semaphore`, `metadata_timeout_secs` / `grpc-timeout`, `CancelInterruptGuard`,
    /// and global `memory_budget` (FA-P1-04 & FA-P1-07).
    pub async fn execute_metadata_query(
        &self,
        sql: &str,
        params: Vec<duckdb::types::Value>,
        client_timeout: Option<Duration>,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>, MemoryReservation), Status> {
        let deadline = compute_deadline(self.effective_metadata_timeout(client_timeout));
        let _prep_permit = await_with_deadline(
            deadline,
            self.prepare_semaphore.clone().acquire_owned(),
            "Metadata query timed out waiting for concurrency budget",
        )
        .await?
        .map_err(|_| Status::unavailable("Server prepare semaphore closed"))?;

        let conn = await_with_deadline(
            deadline,
            self.engine.pool.get(),
            "Metadata query timed out waiting for connection pool",
        )
        .await?
        .map_err(|e| {
            self.metrics.pool_borrow_errors_total.inc();
            Status::internal(format!("Pool acquire error: {e}"))
        })?;
        self.metrics.pool_borrows_total.inc();
        let pool_active = PoolActiveGuard::new(self.metrics.clone());
        let slot = conn.exec_slot();
        let ih = ExecInterruptHandle::DuckDb(conn.interrupt_handle());
        let epoch = {
            let mut g = slot.lock().unwrap_or_else(|e| e.into_inner());
            g.epoch = g.epoch.wrapping_add(1);
            g.in_duckdb = true;
            g.epoch
        };
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut cancel_guard =
            CancelInterruptGuard::armed_with(slot.clone(), ih, epoch, cancelled.clone());
        let (done_tx, done_rx) = oneshot::channel::<()>();
        cancel_guard.spawn_deadline_watchdog(deadline, done_rx, self.metrics.clone());

        let sql_owned = sql.to_string();
        let worker_slot = slot.clone();
        let worker_cancelled = cancelled.clone();
        let memory_budget = self.engine.memory_budget.clone();
        let join = await_with_deadline(
            deadline,
            tokio::task::spawn_blocking(
                move || -> Result<(Arc<Schema>, Vec<RecordBatch>, MemoryReservation), Status> {
                    let conn = conn;
                    let _pool_active = pool_active;
                    // FA-P2-03: active_guard declared AFTER `conn` so it clears `in_duckdb` BEFORE pool return
                    let active_guard = ExecActiveDrop {
                        slot: worker_slot,
                        epoch,
                    };
                    let out = (|| -> Result<(Arc<Schema>, Vec<RecordBatch>, MemoryReservation), Status> {
                        if worker_cancelled.load(Ordering::Acquire) {
                            return Err(Status::cancelled("Metadata query cancelled"));
                        }
                        let mut stmt = conn
                            .conn()
                            .prepare(&sql_owned)
                            .map_err(|e| map_duckdb_err(e, deadline))?;
                        let refs: Vec<&dyn duckdb::ToSql> =
                            params.iter().map(|v| v as &dyn duckdb::ToSql).collect();
                        let stream = stmt
                            .stream_arrow(refs.as_slice())
                            .map_err(|e| map_duckdb_err(e, deadline))?;
                        let schema = stream.get_schema();
                        let mut batches = Vec::new();
                        let mut reservation = MemoryReservation::empty(memory_budget);
                        for item in stream {
                            if worker_cancelled.load(Ordering::Acquire) {
                                return Err(Status::cancelled("Metadata query cancelled"));
                            }
                            if let Some(dl) = deadline {
                                if Instant::now() >= dl {
                                    return Err(Status::deadline_exceeded(
                                        "Metadata query exceeded timeout",
                                    ));
                                }
                            }
                            let batch = item.map_err(|e| map_duckdb_err(e, deadline))?;
                            reservation
                                .reserve_more(batch.get_array_memory_size().max(64))
                                .map_err(Status::resource_exhausted)?;
                            batches.push(batch);
                        }
                        Ok((schema, batches, reservation))
                    })();
                    let _ = done_tx.send(());
                    drop(active_guard);
                    drop(conn);
                    out
                },
            ),
            "Metadata query exceeded execution timeout",
        )
        .await;

        match join {
            Ok(jr) => {
                cancel_guard.disarm();
                jr.map_err(|e| Status::internal(format!("Metadata task join error: {e}")))?
            }
            Err(st) => {
                drop(cancel_guard);
                Err(st)
            }
        }
    }

    /// Execute DDL / DML / COPY TO / SECRET / SET via a single authoritative pipeline.
    /// Routes `CatalogDdl` in `MultiInstance` mode through `CatalogCoordinator` with deadline & queue cap (FA-P1-06).
    /// Checks `cancelled` and `deadline` before every parameter row (FA-P1-07), converts rows on-demand (FA-P1-04),
    /// and verifies `txid_current()` liveness before & after RW transaction updates (FA-P1-01).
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
        let deadline = compute_deadline(timeout);

        // Single authoritative Catalog DDL entry point in MultiInstance mode (bounded queue + deadline-aware cancel, FA-P1-06)
        if cls.kind == StatementKind::CatalogDdl
            && self.engine.config.run_mode == RunMode::MultiInstance
        {
            let coord = self.coordinator.as_ref().ok_or_else(|| {
                Status::internal("CatalogCoordinator not initialized for multi-instance mode")
            })?;
            self.audit.update_exec_starts.fetch_add(1, Ordering::AcqRel);
            return coord
                .execute_catalog_ddl_with_deadline(sql, deadline)
                .await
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

        // FA-P1-04: Share inbound Arrow batches via Arc (zero pre-expansion into Vec<Vec<Value>>)
        let param_batches = Arc::new(params.to_vec());
        let mark_dirty = cls.is_dirty_session;
        let sql_owned = sql.to_string();
        let stmt_count_est = cls.statement_count;
        let cls_kind = cls.kind;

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
            let mut g = slot.lock().unwrap_or_else(|e| e.into_inner());
            g.epoch = g.epoch.wrapping_add(1);
            g.in_duckdb = true;
            g.epoch
        };

        let cancelled = Arc::new(AtomicBool::new(false));
        let mut cancel_guard = CancelInterruptGuard::armed_with(
            slot.clone(),
            interrupt_handle.clone(),
            epoch,
            cancelled.clone(),
        );
        let (done_tx, done_rx) = oneshot::channel::<()>();
        cancel_guard.spawn_deadline_watchdog(deadline, done_rx, self.metrics.clone());

        let worker_slot = slot.clone();
        let worker_cancelled = cancelled.clone();
        let engine_for_native_check = self.engine.clone();
        let audit = self.audit.clone();
        let join = await_with_deadline(
            deadline,
            tokio::task::spawn_blocking(move || -> Result<i64, Status> {
                let _permit: QueryPermit = permit;
                let _ddl_guard = ddl_guard;
                let mut lease = lease;
                // FA-P2-03: Declared AFTER `lease` so `in_duckdb = false` runs BEFORE returning connection!
                let active_guard = ExecActiveDrop {
                    slot: worker_slot,
                    epoch,
                };

                let out = (|| -> Result<i64, Status> {
                    if worker_cancelled.load(Ordering::Acquire) {
                        return Err(Status::cancelled("Update cancelled before execution"));
                    }
                    let total_param_rows = count_param_rows(&param_batches);

                    match &mut lease {
                        Lease::Txn(t, tl) => {
                            if t.is_readonly() {
                                return Err(Status::permission_denied(
                                    "Update operations are not permitted inside a read-only transaction",
                                ));
                            }
                            // FA-P1-01: Verify underlying transaction is STILL open (`txid_current() == initial_txid`)
                            // AND natively reject any transaction-control statement on a FRESH RawConn
                            // (never probing multi-statement batches on `t.raw`, which would abort the open txn!).
                            t.verify_txn_active(tl)?;
                            if let Ok(fresh_raw) = engine_for_native_check.open_raw_connection() {
                                reject_native_transaction_control(&fresh_raw, &sql_owned)
                                    .map_err(|e| map_raw_duckdb_err(e, deadline))?;
                            }

                            audit.update_exec_starts.fetch_add(1, Ordering::AcqRel);

                            let exec_res = if total_param_rows > 0 {
                                let raw_stmt = RawPreparedStmt::prepare(&t.raw, &sql_owned)
                                    .map_err(|e| map_raw_duckdb_err(e, deadline))?;
                                let mut total_rows: i64 = 0;
                                for batch in param_batches.iter() {
                                    for row_idx in 0..batch.num_rows() {
                                        if worker_cancelled.load(Ordering::Acquire) {
                                            return Err(Status::cancelled("Update interrupted"));
                                        }
                                        if let Some(dl) = deadline {
                                            if Instant::now() >= dl {
                                                return Err(Status::deadline_exceeded(
                                                    "Update exceeded execution timeout",
                                                ));
                                            }
                                        }
                                        let row = extract_param_row(batch, row_idx)
                                            .map_err(Status::invalid_argument)?;
                                        let affected = raw_stmt
                                            .bind_and_execute_update(&row)
                                            .map_err(|e| map_raw_duckdb_err(e, deadline))?;
                                        total_rows = total_rows.saturating_add(affected);
                                    }
                                }
                                Ok(total_rows)
                            } else {
                                t.raw
                                    .exec_update_sql(&sql_owned)
                                    .map_err(|e| map_raw_duckdb_err(e, deadline))
                            };

                            // FA-P1-01: Post-statement `txid_current()` verification catches ANY
                            // unexpected exit to autocommit and invalidates `tid` immediately!
                            if let Err(liveness_st) = t.verify_txn_active(tl) {
                                if exec_res.is_ok() {
                                    return Err(liveness_st);
                                }
                            }
                            exec_res
                        }
                        Lease::Pooled(p, _) => {
                            if mark_dirty {
                                p.mark_dirty();
                            }
                            // FA-P1-01 defense-in-depth: native parser check on multi-statement or Other batches
                            if stmt_count_est > 1 || cls_kind == StatementKind::Other {
                                if let Ok(raw) = engine_for_native_check.open_raw_connection() {
                                    reject_native_transaction_control(&raw, &sql_owned)
                                        .map_err(|e| map_raw_duckdb_err(e, deadline))?;
                                }
                            }
                            let conn: &Connection = p.conn();
                            audit.update_exec_starts.fetch_add(1, Ordering::AcqRel);

                            if total_param_rows > 0 {
                                let mut stmt = conn
                                    .prepare(&sql_owned)
                                    .map_err(|e| map_duckdb_err(e, deadline))?;
                                let mut total_rows: i64 = 0;
                                for batch in param_batches.iter() {
                                    for row_idx in 0..batch.num_rows() {
                                        if worker_cancelled.load(Ordering::Acquire) {
                                            return Err(Status::cancelled("Update interrupted"));
                                        }
                                        if let Some(dl) = deadline {
                                            if Instant::now() >= dl {
                                                return Err(Status::deadline_exceeded(
                                                    "Update exceeded execution timeout",
                                                ));
                                            }
                                        }
                                        let row = extract_param_row(batch, row_idx)
                                            .map_err(Status::invalid_argument)?;
                                        let refs: Vec<&dyn duckdb::ToSql> =
                                            row.iter().map(|v| v as &dyn duckdb::ToSql).collect();
                                        let affected = stmt
                                            .execute(refs.as_slice())
                                            .map_err(|e| map_duckdb_err(e, deadline))?;
                                        total_rows = total_rows.saturating_add(affected as i64);
                                    }
                                }
                                Ok(total_rows)
                            } else if is_local_ddl || stmt_count_est > 1 {
                                conn.execute_batch(&sql_owned)
                                    .map_err(|e| map_duckdb_err(e, deadline))?;
                                Ok(0)
                            } else {
                                match conn.execute(&sql_owned, []) {
                                    Ok(n) => Ok(n as i64),
                                    Err(e) => {
                                        let msg = e.to_string();
                                        if msg.contains("No statement to execute") {
                                            Ok(0)
                                        } else {
                                            Err(map_duckdb_err(e, deadline))
                                        }
                                    }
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
                // FA-P2-03: Drop active_guard BEFORE releasing connection/txn lease!
                drop(active_guard);
                drop(lease);
                out
            }),
            "Update exceeded execution timeout",
        )
        .await;

        match join {
            Ok(jr) => {
                cancel_guard.disarm();
                jr.map_err(|e| Status::internal(format!("Update task join error: {e}")))?
            }
            Err(st) => {
                drop(cancel_guard);
                Err(st)
            }
        }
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
        return Status::permission_denied(sanitize_error_message(rest.trim()));
    }
    if let Some(rest) = msg.strip_prefix("INVALID_ARGUMENT:") {
        return Status::invalid_argument(sanitize_error_message(rest.trim()));
    }
    let safe = sanitize_error_message(&msg);
    if msg.contains("Cannot write to database") && msg.contains("read-only") {
        return Status::permission_denied(safe);
    }
    if msg.contains("VARIANT column") {
        return Status::invalid_argument(safe);
    }
    Status::internal(safe)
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
        let (tx, rx) = mpsc::channel::<Result<(RecordBatch, MemoryReservation), Status>>(2);
        let terminal_err = Arc::new(Mutex::new(None));
        let completed_ok = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));
        let slot = Arc::new(Mutex::new(ExecSlot::default()));

        // Simulate producer sending 1 batch and then panicking/exiting WITHOUT setting `completed_ok = true`
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
        tx.send(Ok((batch, MemoryReservation::empty(engine.memory_budget.clone()))))
            .await
            .unwrap();
        drop(tx);

        let mut stream = InterruptibleBatchStream {
            rx,
            terminal_err,
            completed_ok,
            cancelled,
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

    #[tokio::test]
    async fn test_fa_p1_01_txn_sql_control_blocked_and_txid_liveness_invalidates_tid() {
        use crate::flight::transaction::TransactionManager;
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE TABLE tx_guard_tbl (v INT);").unwrap();
        }
        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics.clone(), None, None);
        let txns = TransactionManager::new(60, metrics);

        // 1. SQL transaction control statements MUST be rejected inside an explicit Flight transaction
        let tid = txns.begin(engine.clone(), "admin", "admin").await.unwrap();
        for bad_sql in [
            "COMMIT",
            "ROLLBACK",
            "END",
            "END TRANSACTION",
            "ABORT",
            "BEGIN",
            "START TRANSACTION",
            "INSERT INTO tx_guard_tbl VALUES (99); COMMIT",
        ] {
            let lease = txns.get(&tid, "admin", "admin").unwrap();
            let err = executor
                .execute_update(bad_sql, ConnTarget::Txn(lease), &[], "admin", None)
                .await
                .unwrap_err();
            assert_eq!(
                err.code(),
                tonic::Code::InvalidArgument,
                "Expected InvalidArgument for '{bad_sql}', got: {err}"
            );
        }

        // 2. Normal insert inside Flight txn -> EndTransaction(Rollback) leaves 0 rows visible!
        let lease_ins = txns.get(&tid, "admin", "admin").unwrap();
        executor
            .execute_update(
                "INSERT INTO tx_guard_tbl VALUES (1)",
                ConnTarget::Txn(lease_ins),
                &[],
                "admin",
                None,
            )
            .await
            .unwrap();
        txns.end(&tid, false, "admin", "admin").await.unwrap();
        {
            let conn = engine.open_dedicated_connection().unwrap();
            let cnt: i64 = conn
                .query_row("SELECT COUNT(*) FROM tx_guard_tbl", [], |r| r.get(0))
                .unwrap();
            assert_eq!(cnt, 0, "Rolled-back transaction must leave 0 committed rows");
        }

        // 3. Simulate unexpected underlying DuckDB transaction exit -> next RPC on tid MUST detect
        //    `txid_current() != initial_txid`, refuse write, and immediately invalidate `tid`!
        let tid2 = txns.begin(engine.clone(), "admin", "admin").await.unwrap();
        {
            let lease_raw = txns.get(&tid2, "admin", "admin").unwrap();
            let guard = lease_raw.conn().lock().await;
            guard.raw.exec_ignore("COMMIT").unwrap();
        }
        let lease_after = txns.get(&tid2, "admin", "admin").unwrap();
        let err = executor
            .execute_update(
                "INSERT INTO tx_guard_tbl VALUES (42)",
                ConnTarget::Txn(lease_after),
                &[],
                "admin",
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);

        // `tid2` MUST now be invalidated/removed so no future RPC can ever autocommit on it!
        assert!(txns.get(&tid2, "admin", "admin").is_err());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            let cnt: i64 = conn
                .query_row("SELECT COUNT(*) FROM tx_guard_tbl", [], |r| r.get(0))
                .unwrap();
            assert_eq!(
                cnt, 0,
                "FA-P1-01 VIOLATED: write autocommitted after underlying txn ended!"
            );
        }
    }

    #[tokio::test]
    async fn test_fa_p1_03_rw_txn_parameterized_prepare_uses_exact_txn_snapshot() {
        use arrow::array::{Int64Array, StringArray};
        use arrow_schema::{DataType, Field};
        use crate::flight::transaction::TransactionManager;
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        {
            // Persistent table with INT column `id`
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE TABLE shadow_tbl (id INT, base_col INT);")
                .unwrap();
        }

        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics.clone(), None, None);
        let txns = TransactionManager::new(60, metrics);

        let tid = txns.begin(engine.clone(), "admin", "admin").await.unwrap();
        let lease_ddl = txns.get(&tid, "admin", "admin").unwrap();
        // Inside RW txn: shadow persistent `shadow_tbl` with VARCHAR `id` + BIGINT `extra`
        // AND create txn-private `priv_tbl`!
        executor
            .execute_update(
                "CREATE TEMP TABLE shadow_tbl (id VARCHAR, extra BIGINT); \
                 INSERT INTO shadow_tbl VALUES ('k1', 777); \
                 CREATE TEMP TABLE priv_tbl (tag VARCHAR, score DOUBLE);",
                ConnTarget::Txn(lease_ddl),
                &[],
                "admin",
                None,
            )
            .await
            .unwrap();

        // Parameterized Prepare on shadowing temp table MUST see (VARCHAR, BIGINT) + 1 param, NOT persistent INT!
        let lease_p1 = txns.get(&tid, "admin", "admin").unwrap();
        let prep1 = executor
            .prepare_statement(
                "SELECT id, extra FROM shadow_tbl WHERE id = ?",
                ConnTarget::Txn(lease_p1),
                "admin",
                "admin",
                None,
            )
            .await
            .unwrap();
        assert_eq!(prep1.dataset_schema.fields().len(), 2);
        assert_eq!(prep1.dataset_schema.field(0).name(), "id");
        assert_eq!(prep1.dataset_schema.field(0).data_type(), &DataType::Utf8);
        assert_eq!(prep1.dataset_schema.field(1).name(), "extra");
        assert_eq!(prep1.dataset_schema.field(1).data_type(), &DataType::Int64);
        assert_eq!(prep1.parameter_schema.fields().len(), 1);

        // Parameterized Prepare on txn-private table MUST ALSO succeed directly on txn snapshot!
        let lease_p2 = txns.get(&tid, "admin", "admin").unwrap();
        let prep2 = executor
            .prepare_statement(
                "SELECT tag, score FROM priv_tbl WHERE tag = ?",
                ConnTarget::Txn(lease_p2),
                "admin",
                "admin",
                None,
            )
            .await
            .unwrap();
        assert_eq!(prep2.dataset_schema.fields().len(), 2);
        assert_eq!(prep2.dataset_schema.field(0).data_type(), &DataType::Utf8);
        assert_eq!(prep2.dataset_schema.field(1).data_type(), &DataType::Float64);
        assert_eq!(prep2.parameter_schema.fields().len(), 1);

        // Execute stream with parameter 'k1' inside txn and confirm schema matches Prepare 100%!
        let param_schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Utf8, false)]));
        let param_batch = RecordBatch::try_new(
            param_schema,
            vec![Arc::new(StringArray::from(vec!["k1"]))],
        )
        .unwrap();
        let lease_exec = txns.get(&tid, "admin", "admin").unwrap();
        let (exec_schema, mut stream) = executor
            .execute_stream(
                "SELECT id, extra FROM shadow_tbl WHERE id = ?",
                ConnTarget::Txn(lease_exec),
                &[param_batch],
                "admin",
                None,
            )
            .await
            .unwrap();
        assert_eq!(exec_schema.fields(), prep1.dataset_schema.fields());
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            777
        );
        assert!(stream.next().await.is_none());

        txns.end(&tid, false, "admin", "admin").await.unwrap();
    }

    #[tokio::test]
    async fn test_fa_p1_04_and_07_memory_budget_refund_and_get_tables_deadline() {
        use arrow::array::BooleanArray;
        use arrow_schema::{DataType, Field};
        use crate::engine::params::estimate_expanded_param_bytes;
        use crate::engine::spool::MemoryBudget;
        use crate::flight::metadata::do_get_tables;
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use arrow_flight::sql::CommandGetTables;

        // 1. Dense boolean batch weighted expansion cost exceeds tiny MemoryBudget and refunds cleanly
        let bool_schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Boolean, false)]));
        let bool_batch = RecordBatch::try_new(
            bool_schema,
            vec![Arc::new(BooleanArray::from(vec![true; 1024]))],
        )
        .unwrap();
        let weighted = estimate_expanded_param_bytes(&bool_batch);
        assert!(
            weighted >= 1024 * 32,
            "Weighted expansion must reflect per-cell DuckDB Value overhead, got {weighted}"
        );
        let tiny_budget = Arc::new(MemoryBudget::new(4096));
        assert!(tiny_budget.try_reserve(weighted).is_err());
        assert_eq!(tiny_budget.used_bytes(), 0);

        // 2. Stream execution reserves & refunds global MemoryBudget cleanly (even on early drop!)
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch(
                "CREATE VIEW gt_v1 AS SELECT 1 AS a;
                 CREATE VIEW gt_v2 AS SELECT 'x' AS s;
                 CREATE VIEW gt_v3 AS SELECT 3.14 AS d;",
            )
            .unwrap();
        }
        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics, None, None);

        {
            let (_s, mut st) = executor
                .execute_stream("SELECT * FROM range(5000)", ConnTarget::Pooled, &[], "admin", None)
                .await
                .unwrap();
            let _first = st.next().await.unwrap().unwrap();
            drop(st); // Early drop MUST release all channel reservations
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(engine.memory_budget.used_bytes(), 0);

        // 3. GetTables(include_schema=true) uses shared ReadOnlySnapshotCache and respects zero deadline!
        let cmd_ok = CommandGetTables {
            include_schema: true,
            ..Default::default()
        };
        let resp = do_get_tables(&executor, cmd_ok.clone(), Some(Duration::from_secs(10)))
            .await
            .unwrap();
        let mut s = resp.into_inner();
        while let Some(item) = s.next().await {
            item.unwrap();
        }
        assert_eq!(engine.memory_budget.used_bytes(), 0);

        let err_dl = do_get_tables(&executor, cmd_ok, Some(Duration::ZERO))
            .await
            .err()
            .expect("Expired metadata deadline MUST reject GetTables");
        assert_eq!(err_dl.code(), tonic::Code::DeadlineExceeded);
    }
}

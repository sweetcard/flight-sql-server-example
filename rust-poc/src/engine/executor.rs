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
use crate::engine::params::{count_param_rows, estimate_expanded_param_bytes, extract_param_row};
use crate::engine::pool::ExecSlot;
use crate::engine::readonly_exec::{
    execute_raw_query_streaming, is_sql_proven_side_effect_free, prepare_proven,
    reject_native_transaction_control, RawPreparedStmt, ReadOnlyTxnRollbackGuard,
};
use crate::engine::schema::introspect_prepared_schemas;
use crate::engine::spool::{MemoryReservation, ReservedBatches};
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
    pending_local_ddl: Option<Arc<tokio::sync::Mutex<()>>>,
    pub interrupt_handle: ExecInterruptHandle,
    pub exec_slot: Arc<Mutex<ExecSlot>>,
}

impl TxnConn {
    pub fn new_readwrite(raw: RawConn, initial_txid: String) -> Self {
        let interrupt_handle = ExecInterruptHandle::Raw(raw.interrupt_handle());
        Self {
            exec_slot: raw.exec_slot.clone(),
            raw,
            readonly: false,
            initial_txid,
            pending_local_ddl: None,
            interrupt_handle,
        }
    }

    pub fn new_readonly(raw: RawConn, initial_txid: String) -> Self {
        let interrupt_handle = ExecInterruptHandle::Raw(raw.interrupt_handle());
        Self {
            exec_slot: raw.exec_slot.clone(),
            raw,
            readonly: true,
            initial_txid,
            pending_local_ddl: None,
            interrupt_handle,
        }
    }

    pub fn exec_control_sql(&self, sql: &str) -> Result<(), String> {
        if sql == "COMMIT" {
            if let Some(lock) = &self.pending_local_ddl {
                // EndTransaction runs on a blocking worker. Serialize publication
                // with autocommit DDL only once our edits are ready to commit.
                let _ddl_guard = lock.blocking_lock();
                self.raw.exec_ignore(sql)?;
                return self.raw.refresh_local_views();
            }
        }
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
    pub binder_prepare_starts: prometheus_client::metrics::counter::Counter,
    #[allow(dead_code)]
    pub txn_probe_starts: AtomicU64,
    pub spool_exec_starts: AtomicU64,
    pub stream_exec_starts: AtomicU64,
    pub update_exec_starts: AtomicU64,
}

impl ExecAuditCounters {
    #[cfg(test)]
    pub fn snapshot(&self) -> (u64, u64, u64, u64, u64) {
        (
            self.binder_prepare_starts.get(),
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
    /// Resident `MemoryReservation` carried forward from pre-export schema admission until the
    /// caller finishes serializing or storing the schema (FA-P1-04).
    pub _schema_reservation: MemoryReservation,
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
            g.epoch = g.epoch.checked_add(1).expect("connection epoch overflow");
        }
    }
}

/// Helper to check whether a worker was aborted by server deadline (`DEADLINE_EXCEEDED`)
/// or client disconnect (`CANCELLED`) — keeping the two terminal states strictly distinct (R2-P1-01).
#[inline]
pub(crate) fn check_worker_abort(
    cancelled: &AtomicBool,
    timed_out: &AtomicBool,
    deadline: Option<Instant>,
) -> Result<(), Status> {
    if timed_out.load(Ordering::Acquire) {
        return Err(Status::deadline_exceeded("Query execution deadline exceeded"));
    }
    if let Some(dl) = deadline {
        if Instant::now() >= dl {
            timed_out.store(true, Ordering::Release);
            return Err(Status::deadline_exceeded("Query execution deadline exceeded"));
        }
    }
    if cancelled.load(Ordering::Acquire) {
        return Err(Status::cancelled("Request cancelled by client"));
    }
    Ok(())
}

/// Worker-side handle paired with `ConnCancelGuard::new_pending()` for blocking tasks that
/// open a fresh `RawConn` inside `spawn_blocking` (Prepare, `GetTables`, native pre-check, FA-P1-07).
#[derive(Clone)]
pub(crate) struct PendingCancelContext {
    pub(crate) cancelled: Arc<AtomicBool>,
    pub(crate) timed_out: Arc<AtomicBool>,
    slot: Arc<Mutex<ExecSlot>>,
    interrupt_handle: Arc<Mutex<Option<ExecInterruptHandle>>>,
}

impl PendingCancelContext {
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire) || self.timed_out.load(Ordering::Acquire)
    }

    pub(crate) fn check_abort(&self, deadline: Option<Instant>) -> Result<(), Status> {
        check_worker_abort(&self.cancelled, &self.timed_out, deadline)
    }

    /// Declaration order matters: callers bind (raw, _active) so _active drops first.
    pub(crate) fn open_guarded(&self, engine: &Engine) -> Result<(RawConn, ExecActiveDrop), Status> {
        self.check_abort(None)?;
        let mut raw = engine.borrow_raw().map_err(Status::internal)?;
        raw.exec_slot = self.slot.clone();
        let active = self.bind_raw(&raw)?;
        engine.initialize_raw(&raw).map_err(Status::internal)?;
        self.check_abort(None)?;
        Ok((raw, active))
    }

    /// Register `raw`'s interrupt handle and mark `in_duckdb = true` (`epoch = 1`), returning an
    /// `ExecActiveDrop` that MUST drop before `raw`. Acquires `slot` -> `interrupt_handle` in a
    /// fixed lock order and immediately re-checks `cancelled`/`timed_out` (FA-P1-07).
    pub(crate) fn bind_raw(&self, raw: &RawConn) -> Result<ExecActiveDrop, Status> {
        self.check_abort(None)?;
        let ih = ExecInterruptHandle::Raw(raw.interrupt_handle());
        {
            let mut sg = self.slot.lock().unwrap_or_else(|e| e.into_inner());
            let mut ih_g = self
                .interrupt_handle
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *ih_g = Some(ih.clone());
            if sg.epoch != 0 {
                return Err(Status::internal("Pending connection already consumed"));
            }
            sg.epoch = 1;
            sg.in_duckdb = true;
        }
        let active = ExecActiveDrop {
            slot: self.slot.clone(),
            epoch: 1,
        };
        if let Err(st) = self.check_abort(None) {
            let sg = self.slot.lock().unwrap_or_else(|e| e.into_inner());
            if sg.epoch == 1 && sg.in_duckdb {
                ih.interrupt();
            }
            return Err(st);
        }
        Ok(active)
    }
}

/// Async-side RAII cancellation guard that separates client disconnect (`cancelled`) from server
/// deadline (`timed_out`, R2-P1-01) and ALWAYS invokes `ih.interrupt()` WHILE HOLDING `slot.lock()`
/// so an interrupt callback can NEVER outlive `ExecActiveDrop` and hit a subsequent borrower of
/// the same physical connection (closes FA-P1-07 & FA-P2-03).
pub(crate) struct ConnCancelGuard {
    cancelled: Arc<AtomicBool>,
    timed_out: Arc<AtomicBool>,
    slot: Arc<Mutex<ExecSlot>>,
    interrupt_handle: Arc<Mutex<Option<ExecInterruptHandle>>>,
    epoch: u64,
    disarmed: bool,
}

impl ConnCancelGuard {
    fn start_epoch(slot: &Arc<Mutex<ExecSlot>>) -> u64 {
        let mut g = slot.lock().unwrap_or_else(|e| e.into_inner());
        debug_assert!(!g.in_duckdb);
        g.epoch = g.epoch.checked_add(1).expect("connection epoch overflow");
        g.in_duckdb = true;
        g.epoch
    }

    // DuckDB resets its interrupt bit on entry to a new statement. Repeat while the
    // worker owns this exact epoch, including cancellation racing the native call.
    fn retry_interrupt(slot: Arc<Mutex<ExecSlot>>, epoch: u64, ih: ExecInterruptHandle) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    let g = slot.lock().unwrap_or_else(|e| e.into_inner());
                    if !g.in_duckdb || g.epoch != epoch { break; }
                    ih.interrupt();
                }
            });
        }
    }

    pub(crate) fn new_pending() -> (Self, PendingCancelContext) {
        let cancelled = Arc::new(AtomicBool::new(false));
        let timed_out = Arc::new(AtomicBool::new(false));
        let slot = Arc::new(Mutex::new(ExecSlot::default()));
        let interrupt_handle = Arc::new(Mutex::new(None));
        let ctx = PendingCancelContext {
            cancelled: cancelled.clone(),
            timed_out: timed_out.clone(),
            slot: slot.clone(),
            interrupt_handle: interrupt_handle.clone(),
        };
        let guard = Self {
            cancelled,
            timed_out,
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
        timed_out: Arc<AtomicBool>,
    ) -> Self {
        Self {
            cancelled,
            timed_out,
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
        self.spawn_deadline_watchdog_with_completion(deadline, done_rx, metrics, None);
    }

    /// Spawn a deadline watchdog linearized under `slot.lock()` against optional stream `completed_ok`:
    /// if the worker already completed cleanly before the watchdog locks `slot`, the watchdog exits
    /// WITHOUT setting `timed_out` (closes R3-P2-01 late-watchdog false timeout!).
    pub(crate) fn spawn_deadline_watchdog_with_completion(
        &self,
        deadline: Option<Instant>,
        done_rx: oneshot::Receiver<()>,
        metrics: ServerMetrics,
        completed_ok: Option<Arc<AtomicBool>>,
    ) {
        if let Some(dl) = deadline {
            let rem = dl.saturating_duration_since(Instant::now());
            let timed_out = self.timed_out.clone();
            let slot = self.slot.clone();
            let ih_cell = self.interrupt_handle.clone();
            let epoch = self.epoch;
            tokio::spawn(async move {
                tokio::select! {
                    biased;
                    _ = done_rx => {}
                    _ = tokio::time::sleep(rem) => {
                        // FA-P1-07 + R3-P2-01: Linearize timeout transition against worker completion
                        // AND `ExecActiveDrop` under `slot.lock()` (fixed lock order:
                        // slot -> ih_cell -> RawConn::interrupt_mu)!
                        let sg = slot.lock().unwrap_or_else(|e| e.into_inner());
                        if completed_ok
                            .as_ref()
                            .map(|c| c.load(Ordering::Acquire))
                            .unwrap_or(false)
                        {
                            return;
                        }
                        // R2-P1-01: Mark `timed_out` (NOT `cancelled`) so stream consumers ALWAYS
                        // observe DEADLINE_EXCEEDED rather than a silent truncated EOF!
                        timed_out.store(true, Ordering::Release);
                        if sg.epoch == epoch && sg.in_duckdb {
                            let ih_opt = ih_cell
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .clone();
                            if let Some(ih) = ih_opt {
                                metrics.query_timeouts_total.inc();
                                ih.interrupt();
                                Self::retry_interrupt(slot.clone(), epoch, ih);
                            }
                        }
                    }
                }
            });
        }
    }
}

impl Drop for ConnCancelGuard {
    fn drop(&mut self) {
        if !self.disarmed {
            self.cancelled.store(true, Ordering::Release);
            // FA-P1-07: Keep `sg` locked across `ih.interrupt()` to prevent cross-epoch interrupts!
            let sg = self.slot.lock().unwrap_or_else(|e| e.into_inner());
            if sg.epoch == self.epoch && sg.in_duckdb {
                let ih_opt = self
                    .interrupt_handle
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                if let Some(ih) = ih_opt {
                    ih.interrupt();
                    Self::retry_interrupt(self.slot.clone(), self.epoch, ih);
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

/// Stream wrapper that interrupts ONLY the matching execution epoch (in-lock, FA-P1-07) if the
/// gRPC client disconnects early, forwards per-batch `MemoryReservation`s so callers hold them
/// through FlightData encoding (FA-P1-04), surfaces any producer-side terminal error or server
/// deadline (`timed_out`, R2-P1-01), and requires explicit `completed_ok` so a truncated or
/// abnormally terminated worker NEVER appears as clean OK EOF (P0-05 & R2-P1-01).
pub struct InterruptibleBatchStream {
    rx: mpsc::Receiver<Result<(RecordBatch, MemoryReservation), Status>>,
    terminal_err: Arc<Mutex<Option<Status>>>,
    completed_ok: Arc<AtomicBool>,
    cancelled: Arc<AtomicBool>,
    timed_out: Arc<AtomicBool>,
    slot: Arc<Mutex<ExecSlot>>,
    interrupt_handle: ExecInterruptHandle,
    epoch: u64,
    finished: bool,
    _shared_schema_res: Option<Arc<MemoryReservation>>,
}

impl Stream for InterruptibleBatchStream {
    type Item = Result<(RecordBatch, MemoryReservation), Status>;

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
                if self.timed_out.load(Ordering::Acquire) {
                    return Poll::Ready(Some(Err(Status::deadline_exceeded(
                        "Query execution deadline exceeded",
                    ))));
                }
                if !self.completed_ok.load(Ordering::Acquire) {
                    return Poll::Ready(Some(Err(Status::internal(
                        "Query worker terminated abnormally before stream completion",
                    ))));
                }
                Poll::Ready(None)
            }
            Poll::Ready(Some(Ok((batch, reservation)))) => {
                Poll::Ready(Some(Ok((batch, reservation))))
            }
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
            // FA-P1-07: Hold `slot` across `interrupt()` so ExecActiveDrop cannot hand the
            // connection to a new borrower until the interrupt call completes!
            let g = self.slot.lock().unwrap_or_else(|e| e.into_inner());
            if g.epoch == self.epoch && g.in_duckdb {
                self.interrupt_handle.interrupt();
                ConnCancelGuard::retry_interrupt(self.slot.clone(), self.epoch, self.interrupt_handle.clone());
            }
        }
    }
}

/// Unified query/DML/DDL execution pipeline shared across all Flight SQL RPC endpoints.
pub type ViewProof = Arc<std::collections::HashMap<String, crate::catalog::AppliedViewMeta>>;
#[derive(Clone)]
pub struct Executor {
    pub proof: ViewProof,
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
            proof: Default::default(),
            prepare_semaphore: Arc::new(tokio::sync::Semaphore::new(prep_permits)),
            audit: Arc::new(ExecAuditCounters {
                binder_prepare_starts: metrics.binder_prepare_starts.clone(),
                ..Default::default()
            }),
            metrics,
            coordinator,
            syncer,
        }
    }

    #[cfg(test)]
    pub fn exec_audit_counters(&self) -> &Arc<ExecAuditCounters> {
        &self.audit
    }

    /// Acquire a bounded `raw_conn_sem` permit and open a fresh `RawConn` inside `spawn_blocking`,
    /// moving BOTH the permit and `PoolActiveGuard` INTO the blocking task so an async timeout or
    /// caller cancellation NEVER releases the concurrency slot or drops active connection tracking
    /// while `open_raw_connection()` is still running (closes R5 4.2 / R6 4.1!).
    /// Consistently increments `pool_borrow_errors_total` across ALL failure paths (semaphore wait
    /// timeout/close, open timeout, join error, and open error).
    async fn acquire_pooled_raw_connection(
        &self,
        deadline: Option<Instant>,
        wait_timeout_msg: &'static str,
        open_timeout_msg: &'static str,
    ) -> Result<(RawConn, tokio::sync::OwnedSemaphorePermit, PoolActiveGuard), Status> {
        self.metrics.pool_borrows_total.inc();
        let raw_permit = match await_with_deadline(
            deadline,
            self.engine.raw_conn_sem.clone().acquire_owned(),
            wait_timeout_msg,
        )
        .await
        {
            Ok(Ok(p)) => p,
            Ok(Err(_)) => {
                self.metrics.pool_borrow_errors_total.inc();
                return Err(Status::unavailable("Raw connection semaphore closed"));
            }
            Err(st) => {
                self.metrics.pool_borrow_errors_total.inc();
                return Err(st);
            }
        };
        let engine = self.engine.clone();
        let metrics = self.metrics.clone();
        // Cover the blocking connection opening and session initialization as well.
        let (mut opening, ctx) = ConnCancelGuard::new_pending();
        let (done, rx) = oneshot::channel();
        opening.spawn_deadline_watchdog(deadline, rx, self.metrics.clone());
        match await_with_deadline(
            deadline,
            tokio::task::spawn_blocking(
                move || -> Result<(RawConn, tokio::sync::OwnedSemaphorePermit, PoolActiveGuard), String> {
                    // Keep BOTH permit and active gauge alive for the entire blocking open call so
                    // timeout/cancel never returns the slot early while `raw_connect()` is live.
                    let permit_guard = raw_permit;
                    let active_guard = PoolActiveGuard::new(metrics);
                    let (raw, active) = ctx.open_guarded(&engine).map_err(|e| e.to_string())?;
                    #[cfg(test)]
                    if let Some(hook) = engine.raw_open_hook.lock().ok().and_then(|g| g.clone()) {
                        hook();
                    }
                    drop(active);
                    let _ = done.send(());
                    Ok((raw, permit_guard, active_guard))
                },
            ),
            open_timeout_msg,
        )
        .await
        {
            Ok(Ok(Ok(triple))) => {
                opening.disarm();
                Ok(triple)
            },
            Ok(Ok(Err(e))) => {
                self.metrics.pool_borrow_errors_total.inc();
                Err(Status::internal(e))
            }
            Ok(Err(e)) => {
                self.metrics.pool_borrow_errors_total.inc();
                Err(Status::internal(format!("Raw connection join error: {e}")))
            }
            Err(st) => {
                self.metrics.pool_borrow_errors_total.inc();
                Err(st)
            }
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

    /// Fail-closed native SQL statement boundary & transaction-control pre-check on an isolated
    /// `RawConn`, bounded by `prepare_semaphore` (moved into blocking worker), the caller's single
    /// absolute `deadline`, and `ConnCancelGuard` bound to the actual isolated connection
    /// (closes FA-P1-01, FA-P1-07, and R2-P1-02).
    pub(crate) async fn run_native_precheck_with_deadline(
        &self,
        sql: &str,
        allow_multi: bool,
        deadline: Option<Instant>,
    ) -> Result<usize, Status> {
        let prep_permit = await_with_deadline(
            deadline,
            self.prepare_semaphore.clone().acquire_owned(),
            "SQL pre-check timed out waiting for prepare concurrency budget",
        )
        .await?
        .map_err(|_| Status::unavailable("Server prepare semaphore closed"))?;

        let (mut cancel_guard, cancel_ctx) = ConnCancelGuard::new_pending();
        let (done_tx, done_rx) = oneshot::channel::<()>();
        cancel_guard.spawn_deadline_watchdog(deadline, done_rx, self.metrics.clone());

        let engine = self.engine.clone();
        let sql_owned = sql.to_string();
        let join = await_with_deadline(
            deadline,
            tokio::task::spawn_blocking(move || -> Result<usize, Status> {
                let _prep_permit = prep_permit;
                if let Err(st) = cancel_ctx.check_abort(deadline) {
                    let _ = done_tx.send(());
                    return Err(st);
                }
                let (raw, _active) = cancel_ctx.open_guarded(&engine)?;
                let out = reject_native_transaction_control(&raw, &sql_owned, allow_multi)
                    .map_err(|e| map_raw_duckdb_err(e, deadline));
                let _ = done_tx.send(());
                out
            }),
            "SQL pre-check exceeded execution timeout",
        )
        .await;

        match join {
            Ok(jr) => {
                cancel_guard.disarm();
                jr.map_err(|e| Status::internal(format!("Native SQL pre-check join error: {e}")))?
            }
            Err(st) => {
                drop(cancel_guard);
                Err(st)
            }
        }
    }

    /// Returns `true` ONLY when `sql` is mathematically proven single-statement, side-effect-free
    /// read-only via DuckDB's `BEGIN TRANSACTION READ ONLY` + recursive view/macro AST inspection
    /// (rejects `nextval`/`setval` even when hidden inside views or macros — closes FA-P1-14).
    pub async fn is_query_proven_side_effect_free(
        &self,
        sql: &str,
        client_timeout: Option<Duration>,
    ) -> bool {
        let cls = classify_sql(sql);
        if cls.kind != StatementKind::Query || cls.statement_count != 1 {
            return false;
        }
        let deadline = compute_deadline(self.effective_prepare_timeout(&cls, client_timeout));
        let Ok(Ok(prep_permit)) = await_with_deadline(
            deadline,
            self.prepare_semaphore.clone().acquire_owned(),
            "Side-effect check timed out",
        )
        .await
        else {
            return false;
        };

        let (mut cancel_guard, cancel_ctx) = ConnCancelGuard::new_pending();
        let (done_tx, done_rx) = oneshot::channel::<()>();
        cancel_guard.spawn_deadline_watchdog(deadline, done_rx, self.metrics.clone());

        let engine = self.engine.clone();
        let sql_owned = sql.to_string();
        let join = await_with_deadline(
            deadline,
            tokio::task::spawn_blocking(move || -> bool {
                let _prep_permit = prep_permit;
                if cancel_ctx.is_cancelled() {
                    let _ = done_tx.send(());
                    return false;
                }
                let Ok((raw, _active)) = cancel_ctx.open_guarded(&engine) else {
                    let _ = done_tx.send(());
                    return false;
                };
                let ok = is_sql_proven_side_effect_free(
                    &raw,
                    &sql_owned,
                    &cls,
                    &engine.memory_budget,
                );
                let _ = done_tx.send(());
                ok
            }),
            "Side-effect check timed out",
        )
        .await;

        match join {
            Ok(Ok(v)) => {
                cancel_guard.disarm();
                v
            }
            _ => {
                drop(cancel_guard);
                false
            }
        }
    }

    /// Zero-side-effect preparation / schema introspection for both Statement and PreparedStatement flows.
    /// Bounded by `prepare_semaphore` (moved into blocking worker), `prepare_timeout_secs` / `grpc-timeout`,
    /// and `ConnCancelGuard` (FA-P1-07).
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

        let enforce_readonly_native = !self.proof.is_empty()
            || self.engine.config.readonly
            || (self.engine.config.has_admin_password && role != "admin");
        let prepare_deadline = compute_deadline(self.effective_prepare_timeout(&cls, client_timeout));

        // P0-01: Restricted (readonly / non-admin) Prepare runs strictly through single-connection
        // zero-execution native C API verify+introspect inside a frozen `BEGIN TRANSACTION READ ONLY`
        // snapshot (or the exact transaction's `RawConn` readonly connection).
        if enforce_readonly_native {
            return self
                .prepare_readonly_statement(sql, target, &cls, prepare_deadline)
                .await;
        }

        // FA-P1-01 + FA-P1-07 + R2-P1-02: Fail-closed, deadline-bounded, interruptible native
        // parser pre-check on an isolated RawConn (rejects multi-statement & transaction control
        // BEFORE touching any open user transaction!).
        if cls.statement_count > 1 || matches!(cls.kind, StatementKind::Transaction | StatementKind::Other) {
            let _ = self
                .run_native_precheck_with_deadline(sql, false, prepare_deadline)
                .await?;
        }

        // FA-P1-03: Inside an explicit read-write transaction, ALWAYS introspect natively on THAT
        // EXACT transaction's `RawConn` (ZERO `LIMIT 0` probe, ZERO fallback to an outside fresh
        // connection!). Sees uncommitted temp tables shadowing persistent tables AND preserves exact
        // `parameter_schema`.
        if let ConnTarget::Txn(txn_lease) = target {
            let mut attempt = 0u8;
            loop {
                // FA-P1-07: Acquire OwnedSemaphorePermit per attempt and MOVE it into spawn_blocking
                // so the permit is NEVER released early on timeout/disconnect while DuckDB is still busy!
                let prep_permit = await_with_deadline(
                    prepare_deadline,
                    self.prepare_semaphore.clone().acquire_owned(),
                    "SQL prepare timed out waiting for prepare concurrency budget",
                )
                .await?
                .map_err(|_| Status::unavailable("Server prepare semaphore closed"))?;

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
                let epoch = ConnCancelGuard::start_epoch(&slot);
                let cancelled = Arc::new(AtomicBool::new(false));
                let timed_out = Arc::new(AtomicBool::new(false));
                let mut cancel_guard = ConnCancelGuard::armed_with(
                    slot.clone(),
                    ih,
                    epoch,
                    cancelled.clone(),
                    timed_out.clone(),
                );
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
                let worker_timed_out = timed_out.clone();
                let budget_tx = self.engine.memory_budget.clone();
                let introspect_res = await_with_deadline(
                    prepare_deadline,
                    tokio::task::spawn_blocking(move || -> Result<crate::engine::schema::IntrospectedSchema, Result<String, Status>> {
                        let _prep_permit = prep_permit;
                        let guard = guard;
                        let _active = ExecActiveDrop {
                            slot: worker_slot,
                            epoch,
                        };
                        if let Err(st) = check_worker_abort(&worker_cancelled, &worker_timed_out, prepare_deadline) {
                            let _ = done_tx.send(());
                            return Err(Err(st));
                        }
                        if let Err(st) = guard.verify_txn_active(&tl_hold) {
                            let _ = done_tx.send(());
                            return Err(Err(st));
                        }
                        let out = introspect_prepared_schemas(&guard.raw, &sql_owned, &cls_clone, false, &budget_tx)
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
                            _schema_reservation: info.schema_reservation,
                        });
                    }
                    Err(Err(status)) => return Err(status),
                    Err(Ok(err_msg)) => {
                        if let Some(msg) = err_msg.strip_prefix("PERMISSION_DENIED:") {
                            return Err(Status::permission_denied(sanitize_error_message(msg.trim())));
                        }
                        if let Some(status) = resource_error(&err_msg) {
                            return Err(status);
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

        // Standard Pooled path: C API introspect (ZERO side effects), bounded by prepare_deadline & ConnCancelGuard
        let mut attempt = 0u8;
        loop {
            // FA-P1-07: Move OwnedSemaphorePermit into spawn_blocking so permit lives as long as blocking work!
            let prep_permit = await_with_deadline(
                prepare_deadline,
                self.prepare_semaphore.clone().acquire_owned(),
                "SQL prepare timed out waiting for prepare concurrency budget",
            )
            .await?
            .map_err(|_| Status::unavailable("Server prepare semaphore closed"))?;

            let (mut cancel_guard, cancel_ctx) = ConnCancelGuard::new_pending();
            let (done_tx, done_rx) = oneshot::channel::<()>();
            cancel_guard.spawn_deadline_watchdog(prepare_deadline, done_rx, self.metrics.clone());

            let engine = self.engine.clone();
            let sql_owned = sql.to_string();
            let cls_clone = cls.clone();
            let introspect_res = await_with_deadline(
                prepare_deadline,
                tokio::task::spawn_blocking(move || -> Result<crate::engine::schema::IntrospectedSchema, Result<String, Status>> {
                    let _prep_permit = prep_permit;
                    if let Err(st) = cancel_ctx.check_abort(prepare_deadline) {
                        let _ = done_tx.send(());
                        return Err(Err(st));
                    }
                    let (raw, _active) = cancel_ctx.open_guarded(&engine).map_err(Err)?;
                    let out = introspect_prepared_schemas(&raw, &sql_owned, &cls_clone, false, &engine.memory_budget)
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
                        _schema_reservation: info.schema_reservation,
                    });
                }
                Err(Err(status)) => return Err(status),
                Err(Ok(err_msg)) => {
                    if let Some(msg) = err_msg.strip_prefix("PERMISSION_DENIED:") {
                        return Err(Status::permission_denied(sanitize_error_message(msg.trim())));
                    }
                    if let Some(status) = resource_error(&err_msg) {
                        return Err(status);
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
    ///   transaction MVCC snapshot with `ConnCancelGuard` and `verify_txn_active`.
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
            // FA-P1-07: Acquire per-attempt permit and move into spawn_blocking so permit lives
            // until blocking DuckDB work genuinely completes!
            let prep_permit = await_with_deadline(
                deadline,
                self.prepare_semaphore.clone().acquire_owned(),
                "Read-only SQL prepare timed out waiting for prepare concurrency budget",
            )
            .await?
            .map_err(|_| Status::unavailable("Server prepare semaphore closed"))?;

            let proof = self.proof.clone();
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
                        let epoch = ConnCancelGuard::start_epoch(&slot);
                        let cancelled = Arc::new(AtomicBool::new(false));
                        let timed_out = Arc::new(AtomicBool::new(false));
                        let mut cancel_guard = ConnCancelGuard::armed_with(
                            slot.clone(),
                            ih,
                            epoch,
                            cancelled.clone(),
                            timed_out.clone(),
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
                        let budget_tx = self.engine.memory_budget.clone();
                        let worker_slot = slot.clone();
                        let worker_cancelled = cancelled.clone();
                        let worker_timed_out = timed_out.clone();
                        let join = await_with_deadline(
                            deadline,
                            tokio::task::spawn_blocking(move || {
                                let _prep_permit = prep_permit;
                                let guard = guard;
                                let _active = ExecActiveDrop {
                                    slot: worker_slot,
                                    epoch,
                                };
                                if let Err(st) = check_worker_abort(
                                    &worker_cancelled,
                                    &worker_timed_out,
                                    deadline,
                                ) {
                                    let _ = done_tx.send(());
                                    return Err(Err(st));
                                }
                                if let Err(st) = guard.verify_txn_active(&tl_hold) {
                                    let _ = done_tx.send(());
                                    return Err(Err(st));
                                }
                                let out = (|| {
                                    let verified = prepare_proven(
                                        &guard.raw,
                                        &sql_owned,
                                        &cls_clone,
                                        Some(audit.binder_prepare_starts.inner()),
                                        &budget_tx,
                                        proof,
                                    )?;
                                    verified.introspect_schemas(&budget_tx)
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
                        let (mut cancel_guard, cancel_ctx) = ConnCancelGuard::new_pending();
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
                                let _prep_permit = prep_permit;
                                if let Err(st) = cancel_ctx.check_abort(deadline) {
                                    let _ = done_tx.send(());
                                    return Err(Err(st));
                                }
                                let (raw, _active) = cancel_ctx.open_guarded(&engine).map_err(Err)?;
                                let out = (|| {
                                    let _ro_txn = ReadOnlyTxnRollbackGuard::begin(&raw)?;
                                    let verified = prepare_proven(
                                        &raw,
                                        &sql_owned,
                                        &cls_clone,
                                        Some(audit.binder_prepare_starts.inner()),
                                        &engine.memory_budget,
                                        proof,
                                    )?;
                                    verified.introspect_schemas(&engine.memory_budget)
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
                        _schema_reservation: info.schema_reservation,
                    });
                }
                Err(Err(status)) => return Err(status),
                Err(Ok(err_msg)) => {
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
                    if err_msg.starts_with("CATALOG_VIEW_PROOF_MISMATCH:") {
                        return Err(Status::failed_precondition(err_msg));
                    }
                    if let Some(msg) = err_msg.strip_prefix("PERMISSION_DENIED:") {
                        return Err(Status::permission_denied(sanitize_error_message(msg.trim())));
                    }
                    if let Some(status) = resource_error(&err_msg) {
                        return Err(status);
                    }
                    if err_msg.contains("VARIANT column") {
                        return Err(Status::invalid_argument(sanitize_error_message(&err_msg)));
                    }
                    if err_msg.contains("INTERRUPT") || err_msg.contains("Interrupted") {
                        return Err(map_raw_duckdb_err(err_msg, deadline));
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
        let max_bytes = query_spool_limit(self.engine.memory_budget.max_bytes())
            .min(self.engine.spool.max_bytes());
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
            _schema_reservation: MemoryReservation::empty(self.engine.memory_budget.clone()),
        })
    }

    /// Execute a query and return a streaming `(Schema, ReservedBatchStream)` where each yielded
    /// batch carries its `MemoryReservation` until FlightData encoding finishes (FA-P1-04).
    /// Parameter bundles are passed as `Arc<ReservedBatches>` so rebinding/closing/TTL can NEVER
    /// release parameter reservations while this worker is queued or running.
    /// When `force_readonly_exec` is `true` (used for replayable read tickets, FA-P1-14), execution
    /// is unconditionally enforced inside `BEGIN TRANSACTION READ ONLY` + `prepare_and_verify_readonly`.
    pub async fn execute_stream_reserved(
        &self,
        sql: &str,
        target: ConnTarget,
        params: Arc<ReservedBatches>,
        role: &str,
        client_timeout: Option<Duration>,
        force_readonly_exec: bool,
    ) -> Result<
        (
            Arc<Schema>,
            Pin<Box<dyn Stream<Item = Result<(RecordBatch, MemoryReservation), Status>> + Send>>,
        ),
        Status,
    > {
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
        // Execute ONCE via `execute_update_reserved` and return an empty stream matching GetFlightInfo's empty schema.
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

        let timeout = self.effective_timeout(&cls, client_timeout);
        let deadline = compute_deadline(timeout);

        if is_non_query {
            if force_readonly_exec {
                return Err(Status::permission_denied(
                    "Replayable read-only ticket cannot execute non-query or write SQL",
                ));
            }
            // R2-P1-02 + FA-P1-07 + FA-P1-09: Query-stream entry (`DoGet` / `execute_stream`)
            // ALWAYS requires a SINGLE statement (never allows COMMENT batching on DoGet!) and
            // carries ONE single absolute `deadline` and prechecked count into
            // `execute_update_reserved_with_deadline`.
            let count = self
                .run_native_precheck_with_deadline(sql, false, deadline)
                .await?;
            if count == 0 {
                return Err(Status::invalid_argument("Empty SQL statement"));
            }
            self.execute_update_reserved_with_deadline(
                sql,
                target,
                params,
                role,
                deadline,
                Some(count),
                false,
            )
            .await?;
            let empty_schema = Arc::new(Schema::empty());
            let empty_stream = futures::stream::empty::<Result<(RecordBatch, MemoryReservation), Status>>();
            return Ok((empty_schema, Box::pin(empty_stream)));
        }

        if self.engine.config.print_queries {
            tracing::info!("[Query/Stream] {}", redact_sql(sql));
        }

        // P0-01 + FA-P1-14: Restricted (readonly / non-admin) OR replayable-ticket (`force_readonly_exec`)
        // execution ALWAYS runs on ONE connection inside `BEGIN TRANSACTION READ ONLY`, verifying +
        // executing the EXACT SAME `duckdb_prepared_statement` handle!
        let enforce_readonly_native = !self.proof.is_empty()
            || force_readonly_exec
            || self.engine.config.readonly
            || (self.engine.config.has_admin_password && role != "admin");

        // R2-P1-02 + FA-P1-01: For writable streaming queries, ALWAYS run fail-closed native single-statement
        // & transaction-control pre-check BEFORE borrowing pool/txn connection so pooled `conn.prepare`
        // can NEVER execute hidden intermediate statements and unpreparable queries fail closed!
        if !enforce_readonly_native {
            let count = self
                .run_native_precheck_with_deadline(sql, false, deadline)
                .await?;
            if count == 0 {
                return Err(Status::invalid_argument("Empty SQL query"));
            }
        }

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
                    Arc::clone(&params),
                    rem_timeout,
                )
                .await
            } else {
                self.execute_stream_once(
                    sql,
                    txn_clone,
                    &cls,
                    Arc::clone(&params),
                    cls.is_dirty_session,
                    rem_timeout,
                )
                .await
                .map(|(schema, _shared_schema_res, stream)| (schema, stream))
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

    /// Convenience wrapper for tests and slice callers: reserves parameter bytes against `memory_budget`
    /// and maps `(RecordBatch, MemoryReservation)` to `RecordBatch`.
    #[allow(dead_code)]
    pub async fn execute_stream(
        &self,
        sql: &str,
        target: ConnTarget,
        params: &[RecordBatch],
        role: &str,
        client_timeout: Option<Duration>,
    ) -> Result<(Arc<Schema>, Pin<Box<dyn Stream<Item = Result<RecordBatch, Status>> + Send>>), Status> {
        use futures::StreamExt;
        let reserved = self.reserve_param_slice(params)?;
        let (schema, stream) = self
            .execute_stream_reserved(sql, target, reserved, role, client_timeout, false)
            .await?;
        let mapped = stream.map(|item| item.map(|(b, _r)| b));
        Ok((schema, Box::pin(mapped)))
    }

    fn reserve_param_slice(&self, params: &[RecordBatch]) -> Result<Arc<ReservedBatches>, Status> {
        let mut reservation = MemoryReservation::empty(self.engine.memory_budget.clone());
        for b in params {
            reservation
                .reserve_more(estimate_expanded_param_bytes(b))
                .map_err(Status::resource_exhausted)?;
        }
        Ok(Arc::new(ReservedBatches::new(params.to_vec(), reservation)))
    }

    /// Single-connection, same-handle, kernel-enforced `BEGIN TRANSACTION READ ONLY` streaming
    /// execution for restricted (`readonly` / non-admin) and replayable-ticket callers (closes
    /// P0-01, FA-P1-04, FA-P1-07, FA-P1-14, and R2-P1-01).
    async fn execute_readonly_stream_once(
        &self,
        sql: &str,
        txn_lease: Option<TxnLease>,
        cls: &SqlClassification,
        param_bundle: Arc<ReservedBatches>,
        timeout: Option<Duration>,
    ) -> Result<
        (
            Arc<Schema>,
            Pin<Box<dyn Stream<Item = Result<(RecordBatch, MemoryReservation), Status>> + Send>>,
        ),
        Status,
    > {
        let proof = self.proof.clone();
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

        let (schema_tx, schema_rx) =
            oneshot::channel::<Result<(Arc<Schema>, Option<Arc<MemoryReservation>>), Status>>();
        let (batch_tx, batch_rx) = mpsc::channel::<Result<(RecordBatch, MemoryReservation), Status>>(8);
        let (done_tx, done_rx) = oneshot::channel::<()>();
        let terminal_err: Arc<Mutex<Option<Status>>> = Arc::new(Mutex::new(None));
        let completed_ok = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));
        let timed_out = Arc::new(AtomicBool::new(false));

        let sql_owned = sql.to_string();
        let cls_clone = cls.clone();
        let rt_handle = tokio::runtime::Handle::current();

        #[allow(dead_code)]
        enum RoLease {
            PooledRaw(RawConn, tokio::sync::OwnedSemaphorePermit, PoolActiveGuard),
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
                let (raw, raw_permit, active_guard) = self
                    .acquire_pooled_raw_connection(
                        deadline,
                        "Query timed out waiting for connection pool limit",
                        "Query timed out opening read-only execution connection",
                    )
                    .await?;
                let slot = raw.exec_slot.clone();
                let ih = ExecInterruptHandle::Raw(raw.interrupt_handle());
                (RoLease::PooledRaw(raw, raw_permit, active_guard), slot, ih)
            }
        };

        let epoch = ConnCancelGuard::start_epoch(&slot);

        // FA-P1-07 + R2-P1-01: Pre-first-frame cancellation guard + server deadline watchdog
        let mut pre_first_frame_guard = ConnCancelGuard::armed_with(
            slot.clone(),
            interrupt_handle.clone(),
            epoch,
            cancelled.clone(),
            timed_out.clone(),
        );
        pre_first_frame_guard.spawn_deadline_watchdog_with_completion(
            deadline,
            done_rx,
            self.metrics.clone(),
            Some(completed_ok.clone()),
        );

        let worker_slot = slot.clone();
        let worker_terminal_err = terminal_err.clone();
        let worker_completed_ok = completed_ok.clone();
        let worker_cancelled = cancelled.clone();
        let worker_timed_out = timed_out.clone();
        let memory_budget = self.engine.memory_budget.clone();
        let audit = self.audit.clone();

        tokio::task::spawn_blocking(move || {
            let _permit: QueryPermit = permit;
            let _param_bundle = param_bundle;
            let param_batches = _param_bundle.batches();
            let lease = lease;
            // FA-P2-03: Declared AFTER `lease` so `in_duckdb = false` ALWAYS executes BEFORE `lease` drops!
            let active_guard = ExecActiveDrop {
                slot: worker_slot,
                epoch,
            };

            let mut schema_tx = Some(schema_tx);
            let mut stream_exhausted_cleanly = false;
            let publish_err = |st: Status| {
                if let Ok(mut g) = worker_terminal_err.lock() {
                    if g.is_none() {
                        *g = Some(st.clone());
                    }
                }
                let _ = rt_handle.block_on(batch_tx.send_timeout(Err(st), Duration::from_secs(5)));
            };

            let result: Result<(), Status> = (|| {
                check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;

                let (raw, _ro_guard): (&RawConn, Option<ReadOnlyTxnRollbackGuard<'_>>) =
                    match &lease {
                        RoLease::PooledRaw(r, _, _) => {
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

                let verified = prepare_proven(
                    raw,
                    &sql_owned,
                    &cls_clone,
                    Some(audit.binder_prepare_starts.inner()),
                    &memory_budget,
                    proof,
                )
                .map_err(|err_msg| {
                    if err_msg.starts_with("CATALOG_VIEW_PROOF_MISMATCH:") {
                        Status::failed_precondition(err_msg)
                    } else if let Some(msg) = err_msg.strip_prefix("PERMISSION_DENIED:") {
                        Status::permission_denied(sanitize_error_message(msg.trim()))
                    } else if let Some(status) = resource_error(&err_msg) {
                        status
                    } else if err_msg.contains("VARIANT column") {
                        Status::invalid_argument(sanitize_error_message(&err_msg))
                    } else if err_msg.contains("INTERRUPT") || err_msg.contains("Interrupted") {
                        if worker_timed_out.load(Ordering::Acquire) {
                            Status::deadline_exceeded("Query execution deadline exceeded")
                        } else {
                            map_raw_duckdb_err(err_msg, deadline)
                        }
                    } else {
                        Status::invalid_argument(format!(
                            "Read-only SQL validation failed: {}",
                            sanitize_error_message(&err_msg)
                        ))
                    }
                })?;

                let total_param_rows = count_param_rows(param_batches);
                let mut stream_one_row = |row_params: &[duckdb::types::Value]| -> Result<bool, Status> {
                    check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;

                    let mut stream = verified
                        .bind_and_execute_streaming_checked(row_params, Some(&memory_budget), || {
                            check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)
                                .map_err(|st| {
                                    if st.code() == tonic::Code::DeadlineExceeded {
                                        "INTERRUPT_DEADLINE_EXCEEDED".to_string()
                                    } else {
                                        "INTERRUPT_CANCELLED".to_string()
                                    }
                                })?;
                            audit.stream_exec_starts.fetch_add(1, Ordering::AcqRel);
                            Ok(())
                        })
                        .map_err(|e| {
                            if e == "INTERRUPT_DEADLINE_EXCEEDED" {
                                Status::deadline_exceeded("Query execution deadline exceeded")
                            } else if e == "INTERRUPT_CANCELLED" {
                                Status::cancelled("Request cancelled by client")
                            } else if worker_timed_out.load(Ordering::Acquire)
                                && (e.contains("INTERRUPT") || e.contains("Interrupted"))
                            {
                                Status::deadline_exceeded("Query execution deadline exceeded")
                            } else {
                                map_raw_duckdb_err(e, deadline)
                            }
                        })?;

                    let schema = stream.schema();
                    let shared_schema_res = stream.shared_schema_reservation();
                    if let Some(tx) = schema_tx.take() {
                        if tx.send(Ok((schema, shared_schema_res.clone()))).is_err() {
                            return Ok(false);
                        }
                    }

                    // R2-P1-01: ALWAYS inspect `batch_res` first — NEVER discard a DuckDB error
                    // or exit early with `completed_ok = true` when server deadline fired!
                    for batch_res in &mut stream {
                        match batch_res {
                            Ok(batch) => {
                                if worker_timed_out.load(Ordering::Acquire) {
                                    publish_err(Status::deadline_exceeded(
                                        "Query execution deadline exceeded",
                                    ));
                                    return Ok(false);
                                }
                                if worker_cancelled.load(Ordering::Acquire) {
                                    return Ok(false);
                                }
                                let send_wait = deadline
                                    .map(|dl| dl.saturating_duration_since(Instant::now()))
                                    .unwrap_or(Duration::from_secs(300));
                                if send_wait.is_zero() {
                                    worker_timed_out.store(true, Ordering::Release);
                                    publish_err(Status::deadline_exceeded(
                                        "Query streaming deadline exceeded",
                                    ));
                                    return Ok(false);
                                }
                                let batch_bytes = batch.get_array_memory_size().max(64);
                                let mut reservation = match memory_budget.try_reserve(batch_bytes) {
                                    Ok(r) => r,
                                    Err(msg) => {
                                        publish_err(Status::resource_exhausted(msg));
                                        return Ok(false);
                                    }
                                };
                                if let Some(ref s) = shared_schema_res {
                                    reservation.attach_shared(Arc::clone(s));
                                }
                                match rt_handle.block_on(
                                    batch_tx.send_timeout(Ok((batch, reservation)), send_wait),
                                ) {
                                    Ok(()) => {}
                                    Err(tokio::sync::mpsc::error::SendTimeoutError::Timeout(_)) => {
                                        tracing::warn!(
                                            "Slow Flight consumer timed out; terminating stream with DEADLINE_EXCEEDED"
                                        );
                                        worker_timed_out.store(true, Ordering::Release);
                                        publish_err(Status::deadline_exceeded(
                                            "Slow Flight consumer timed out while draining query results",
                                        ));
                                        return Ok(false);
                                    }
                                    Err(tokio::sync::mpsc::error::SendTimeoutError::Closed(_)) => {
                                        return Ok(false);
                                    }
                                }
                            }
                            Err(e) => {
                                let st = if worker_timed_out.load(Ordering::Acquire)
                                    && (e.contains("INTERRUPT") || e.contains("Interrupted"))
                                {
                                    Status::deadline_exceeded("Query execution deadline exceeded")
                                } else {
                                    map_raw_duckdb_err(e, deadline)
                                };
                                publish_err(st);
                                return Ok(false);
                            }
                        }
                    }
                    // Final post-loop deadline check in case watchdog fired right on last chunk
                    if worker_timed_out.load(Ordering::Acquire) {
                        publish_err(Status::deadline_exceeded(
                            "Query execution deadline exceeded",
                        ));
                        return Ok(false);
                    }
                    if worker_cancelled.load(Ordering::Acquire) {
                        return Ok(false);
                    }
                    Ok(true)
                };

                let mut all_rows_finished = true;
                if total_param_rows == 0 {
                    all_rows_finished = stream_one_row(&[])?;
                } else {
                    'param_batches: for batch in param_batches.iter() {
                        for row_idx in 0..batch.num_rows() {
                            let row = extract_param_row(batch, row_idx)
                                .map_err(Status::invalid_argument)?;
                            if !stream_one_row(&row)? {
                                all_rows_finished = false;
                                break 'param_batches;
                            }
                        }
                    }
                }
                if all_rows_finished
                    && !worker_timed_out.load(Ordering::Acquire)
                    && !worker_cancelled.load(Ordering::Acquire)
                {
                    stream_exhausted_cleanly = true;
                }
                Ok(())
            })();

            if let Err(st) = result {
                stream_exhausted_cleanly = false;
                if let Some(tx) = schema_tx.take() {
                    let _ = tx.send(Err(st));
                } else {
                    publish_err(st);
                }
            } else if worker_timed_out.load(Ordering::Acquire) {
                stream_exhausted_cleanly = false;
                let st = Status::deadline_exceeded("Query execution deadline exceeded");
                if let Some(tx) = schema_tx.take() {
                    let _ = tx.send(Err(st));
                } else {
                    publish_err(st);
                }
            }

            // R3-P2-01: Linearize completion against late watchdog under `active_guard.slot`!
            // If watchdog has not timed out yet, mark `completed_ok = true` and clear `in_duckdb`
            // atomically so a simultaneously-ready watchdog sleep branch cannot override clean EOF!
            if stream_exhausted_cleanly {
                let late_timeout = {
                    let mut sg = active_guard.slot.lock().unwrap_or_else(|e| e.into_inner());
                    if worker_timed_out.load(Ordering::Acquire) {
                        true
                    } else {
                        worker_completed_ok.store(true, Ordering::Release);
                        if sg.epoch == epoch {
                            sg.in_duckdb = false;
                        }
                        false
                    }
                };
                if late_timeout {
                    let st = Status::deadline_exceeded("Query execution deadline exceeded");
                    if let Some(tx) = schema_tx.take() {
                        let _ = tx.send(Err(st));
                    } else {
                        publish_err(st);
                    }
                }
            }
            let _ = done_tx.send(());
            // FA-P2-03: Drop active_guard BEFORE releasing connection/txn lease!
            drop(active_guard);
            drop(lease);
        });

        let (schema, shared_schema_res) = await_with_deadline(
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
            timed_out,
            slot,
            interrupt_handle,
            epoch,
            finished: false,
            _shared_schema_res: shared_schema_res,
        };
        Ok((schema, Box::pin(stream)))
    }

    async fn execute_stream_once(
        &self,
        sql: &str,
        txn_lease: Option<TxnLease>,
        cls: &SqlClassification,
        param_bundle: Arc<ReservedBatches>,
        _mark_dirty: bool,
        timeout: Option<Duration>,
    ) -> Result<
        (
            Arc<Schema>,
            Option<Arc<MemoryReservation>>,
            Pin<Box<dyn Stream<Item = Result<(RecordBatch, MemoryReservation), Status>> + Send>>,
        ),
        Status,
    > {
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

        let (schema_tx, schema_rx) =
            oneshot::channel::<Result<(Arc<Schema>, Option<Arc<MemoryReservation>>), Status>>();
        let (batch_tx, batch_rx) = mpsc::channel::<Result<(RecordBatch, MemoryReservation), Status>>(8);
        let (done_tx, done_rx) = oneshot::channel::<()>();
        let terminal_err: Arc<Mutex<Option<Status>>> = Arc::new(Mutex::new(None));
        let completed_ok = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));
        let timed_out = Arc::new(AtomicBool::new(false));

        let sql_owned = sql.to_string();
        let is_unpreparable_candidate = cls.is_read_only_unpreparable_candidate;
        let rt_handle = tokio::runtime::Handle::current();

        // FA-P1-04 + FA-P1-07: ALL non-transaction user result streams (zero-param, parameterized,
        // DML `RETURNING`, and dynamic `PIVOT`/`UNPIVOT`) execute through `Lease::PooledRaw` using
        // `VerifiedArrowStream` so result schemas ALWAYS pass 5x pre-export `MemoryBudget` admission
        // BEFORE `duckdb_to_arrow_schema`, post-bind cancellation/deadline is enforced on every path,
        // and each connection is freshly opened and dropped on completion (zero dirty-session reuse!).
        #[allow(dead_code)]
        enum Lease {
            PooledRaw(RawConn, tokio::sync::OwnedSemaphorePermit, PoolActiveGuard),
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
                let (raw, raw_permit, active_guard) = self
                    .acquire_pooled_raw_connection(
                        deadline,
                        "Query timed out waiting for connection pool limit",
                        "Query timed out opening execution connection",
                    )
                    .await?;
                let slot = raw.exec_slot.clone();
                let ih = ExecInterruptHandle::Raw(raw.interrupt_handle());
                (Lease::PooledRaw(raw, raw_permit, active_guard), slot, ih)
            }
        };

        // Allocate unique execution epoch BEFORE spawning worker & watchdog
        let epoch = ConnCancelGuard::start_epoch(&slot);

        // FA-P1-07 + R2-P1-01: Pre-first-frame cancellation guard + server deadline watchdog
        let mut pre_first_frame_guard = ConnCancelGuard::armed_with(
            slot.clone(),
            interrupt_handle.clone(),
            epoch,
            cancelled.clone(),
            timed_out.clone(),
        );
        pre_first_frame_guard.spawn_deadline_watchdog_with_completion(
            deadline,
            done_rx,
            self.metrics.clone(),
            Some(completed_ok.clone()),
        );

        let worker_slot = slot.clone();
        let worker_terminal_err = terminal_err.clone();
        let worker_completed_ok = completed_ok.clone();
        let worker_cancelled = cancelled.clone();
        let worker_timed_out = timed_out.clone();
        let memory_budget = self.engine.memory_budget.clone();
        let audit = self.audit.clone();

        tokio::task::spawn_blocking(move || {
            let _permit: QueryPermit = permit;
            let _param_bundle = param_bundle;
            let param_batches = _param_bundle.batches();
            let mut lease = lease;
            // FA-P2-03: Declared AFTER `lease` so `in_duckdb = false` runs BEFORE releasing connection!
            let active_guard = ExecActiveDrop {
                slot: worker_slot,
                epoch,
            };

            let mut schema_tx = Some(schema_tx);
            let mut stream_exhausted_cleanly = false;
            let publish_err = |st: Status| {
                if let Ok(mut g) = worker_terminal_err.lock() {
                    if g.is_none() {
                        *g = Some(st.clone());
                    }
                }
                let _ = rt_handle.block_on(batch_tx.send_timeout(Err(st), Duration::from_secs(5)));
            };

            let result: Result<(), Status> = (|| {
                check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;

                let total_param_rows = count_param_rows(param_batches);

                // Helper closure to send a batch with unified MemoryBudget reservation + shared
                // stream schema guard (FA-P1-04 R11 §2: keeps shared Arc<Schema> accounted through
                // channel backpressure and spooling until the VERY LAST holder drops!).
                let send_batch =
                    |batch: RecordBatch, shared_schema_res: Option<&Arc<MemoryReservation>>| -> bool {
                        if worker_timed_out.load(Ordering::Acquire) {
                            publish_err(Status::deadline_exceeded(
                                "Query execution deadline exceeded",
                            ));
                            return false;
                        }
                        if worker_cancelled.load(Ordering::Acquire) {
                            return false;
                        }
                        let send_wait = deadline
                            .map(|dl| dl.saturating_duration_since(Instant::now()))
                            .unwrap_or(Duration::from_secs(300));
                        if send_wait.is_zero() {
                            worker_timed_out.store(true, Ordering::Release);
                            publish_err(Status::deadline_exceeded(
                                "Query streaming deadline exceeded",
                            ));
                            return false;
                        }
                        let batch_bytes = batch.get_array_memory_size().max(64);
                        let mut reservation = match memory_budget.try_reserve(batch_bytes) {
                            Ok(r) => r,
                            Err(msg) => {
                                publish_err(Status::resource_exhausted(msg));
                                return false;
                            }
                        };
                        if let Some(s) = shared_schema_res {
                            reservation.attach_shared(Arc::clone(s));
                        }
                        match rt_handle
                            .block_on(batch_tx.send_timeout(Ok((batch, reservation)), send_wait))
                        {
                        Ok(()) => true,
                        Err(tokio::sync::mpsc::error::SendTimeoutError::Timeout(_)) => {
                            tracing::warn!(
                                "Slow Flight consumer timed out; terminating stream with DEADLINE_EXCEEDED"
                            );
                            worker_timed_out.store(true, Ordering::Release);
                            publish_err(Status::deadline_exceeded(
                                "Slow Flight consumer timed out while draining query results",
                            ));
                            false
                        }
                        Err(tokio::sync::mpsc::error::SendTimeoutError::Closed(_)) => false,
                    }
                };

                match &mut lease {
                    Lease::Txn(t, tl) => {
                        // FA-P1-01 & FA-P1-03: Verify txid_current() and execute directly on txn's RawConn!
                        t.verify_txn_active(tl)?;

                        let exec_res: Result<bool, Status> = (|| {
                            if total_param_rows == 0 && is_unpreparable_candidate {
                                // Native single-statement & txn-control pre-check already ran fail-closed
                                // before acquiring this connection (FA-P1-01 / FA-P1-07).
                                audit.stream_exec_starts.fetch_add(1, Ordering::AcqRel);
                                let mut stream = execute_raw_query_streaming(&t.raw, &sql_owned, Some(&memory_budget))
                                    .map_err(|e| {
                                        if worker_timed_out.load(Ordering::Acquire)
                                            && (e.contains("INTERRUPT") || e.contains("Interrupted"))
                                        {
                                            Status::deadline_exceeded(
                                                "Query execution deadline exceeded",
                                            )
                                        } else {
                                            map_raw_duckdb_err(e, deadline)
                                        }
                                    })?;
                                let schema = stream.schema();
                                let shared_schema_res = stream.shared_schema_reservation();
                                if let Some(tx) = schema_tx.take() {
                                    if tx.send(Ok((schema, shared_schema_res.clone()))).is_err() {
                                        return Ok(false);
                                    }
                                }
                                for batch_res in &mut stream {
                                    match batch_res {
                                        Ok(b) => {
                                            if !send_batch(b, shared_schema_res.as_ref()) {
                                                return Ok(false);
                                            }
                                        }
                                        Err(e) => {
                                            let st = if worker_timed_out.load(Ordering::Acquire)
                                                && (e.contains("INTERRUPT")
                                                    || e.contains("Interrupted"))
                                            {
                                                Status::deadline_exceeded(
                                                    "Query execution deadline exceeded",
                                                )
                                            } else {
                                                map_raw_duckdb_err(e, deadline)
                                            };
                                            publish_err(st);
                                            return Ok(false);
                                        }
                                    }
                                }
                                if worker_timed_out.load(Ordering::Acquire) {
                                    publish_err(Status::deadline_exceeded(
                                        "Query execution deadline exceeded",
                                    ));
                                    return Ok(false);
                                }
                                return Ok(!worker_cancelled.load(Ordering::Acquire));
                            }

                            let raw_stmt = RawPreparedStmt::prepare(&t.raw, &sql_owned)
                                .map_err(|e| map_raw_duckdb_err(e, deadline))?;

                            let mut run_row = |row: &[duckdb::types::Value]| -> Result<bool, Status> {
                                check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;
                                let mut stream = raw_stmt
                                    .bind_and_execute_streaming_checked(row, Some(&memory_budget), || {
                                        check_worker_abort(
                                            &worker_cancelled,
                                            &worker_timed_out,
                                            deadline,
                                        )
                                        .map_err(|st| {
                                            if st.code() == tonic::Code::DeadlineExceeded {
                                                "INTERRUPT_DEADLINE_EXCEEDED".to_string()
                                            } else {
                                                "INTERRUPT_CANCELLED".to_string()
                                            }
                                        })?;
                                        audit.stream_exec_starts.fetch_add(1, Ordering::AcqRel);
                                        Ok(())
                                    })
                                    .map_err(|e| {
                                        if e == "INTERRUPT_DEADLINE_EXCEEDED" {
                                            Status::deadline_exceeded(
                                                "Query execution deadline exceeded",
                                            )
                                        } else if e == "INTERRUPT_CANCELLED" {
                                            Status::cancelled("Request cancelled by client")
                                        } else if worker_timed_out.load(Ordering::Acquire)
                                            && (e.contains("INTERRUPT") || e.contains("Interrupted"))
                                        {
                                            Status::deadline_exceeded(
                                                "Query execution deadline exceeded",
                                            )
                                        } else {
                                            map_raw_duckdb_err(e, deadline)
                                        }
                                    })?;
                                let schema = stream.schema();
                                let shared_schema_res = stream.shared_schema_reservation();
                                if let Some(tx) = schema_tx.take() {
                                    if tx.send(Ok((schema, shared_schema_res.clone()))).is_err() {
                                        return Ok(false);
                                    }
                                }
                                for batch_res in &mut stream {
                                    match batch_res {
                                        Ok(b) => {
                                            if !send_batch(b, shared_schema_res.as_ref()) {
                                                return Ok(false);
                                            }
                                        }
                                        Err(e) => {
                                            let st = if worker_timed_out.load(Ordering::Acquire)
                                                && (e.contains("INTERRUPT")
                                                    || e.contains("Interrupted"))
                                            {
                                                Status::deadline_exceeded(
                                                    "Query execution deadline exceeded",
                                                )
                                            } else {
                                                map_raw_duckdb_err(e, deadline)
                                            };
                                            publish_err(st);
                                            return Ok(false);
                                        }
                                    }
                                }
                                if worker_timed_out.load(Ordering::Acquire) {
                                    publish_err(Status::deadline_exceeded(
                                        "Query execution deadline exceeded",
                                    ));
                                    return Ok(false);
                                }
                                Ok(!worker_cancelled.load(Ordering::Acquire))
                            };

                            let mut all_ok = true;
                            if total_param_rows == 0 {
                                all_ok = run_row(&[])?;
                            } else {
                                'txn_batches: for batch in param_batches.iter() {
                                    for row_idx in 0..batch.num_rows() {
                                        let row = extract_param_row(batch, row_idx)
                                            .map_err(Status::invalid_argument)?;
                                        if !run_row(&row)? {
                                            all_ok = false;
                                            break 'txn_batches;
                                        }
                                    }
                                }
                            }
                            Ok(all_ok)
                        })();

                        // FA-P1-01: Post-statement txid_current() check catches any unexpected txn exit!
                        if let Err(liveness_st) = t.verify_txn_active(tl) {
                            if exec_res.is_ok() {
                                return Err(liveness_st);
                            }
                        }
                        if exec_res?
                            && !worker_timed_out.load(Ordering::Acquire)
                            && !worker_cancelled.load(Ordering::Acquire)
                        {
                            stream_exhausted_cleanly = true;
                        }
                        Ok(())
                    }
                    Lease::PooledRaw(raw, _, _) => {
                        let all_ok = if total_param_rows == 0 && is_unpreparable_candidate {
                            check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;
                            audit.stream_exec_starts.fetch_add(1, Ordering::AcqRel);
                            let mut stream = execute_raw_query_streaming(
                                raw,
                                &sql_owned,
                                Some(&memory_budget),
                            )
                            .map_err(|e| {
                                if worker_timed_out.load(Ordering::Acquire)
                                    && (e.contains("INTERRUPT") || e.contains("Interrupted"))
                                {
                                    Status::deadline_exceeded("Query execution deadline exceeded")
                                } else {
                                    map_raw_duckdb_err(e, deadline)
                                }
                            })?;
                            let schema = stream.schema();
                            let shared_schema_res = stream.shared_schema_reservation();
                            if let Some(tx) = schema_tx.take() {
                                if tx.send(Ok((schema, shared_schema_res.clone()))).is_err() {
                                    return Ok(());
                                }
                            }
                            let mut ok = true;
                            for batch_res in &mut stream {
                                match batch_res {
                                    Ok(b) => {
                                        if !send_batch(b, shared_schema_res.as_ref()) {
                                            ok = false;
                                            break;
                                        }
                                    }
                                    Err(e) => {
                                        let st = if worker_timed_out.load(Ordering::Acquire)
                                            && (e.contains("INTERRUPT")
                                                || e.contains("Interrupted"))
                                        {
                                            Status::deadline_exceeded(
                                                "Query execution deadline exceeded",
                                            )
                                        } else {
                                            map_raw_duckdb_err(e, deadline)
                                        };
                                        publish_err(st);
                                        ok = false;
                                        break;
                                    }
                                }
                            }
                            if ok && worker_timed_out.load(Ordering::Acquire) {
                                publish_err(Status::deadline_exceeded(
                                    "Query execution deadline exceeded",
                                ));
                                ok = false;
                            }
                            ok && !worker_cancelled.load(Ordering::Acquire)
                        } else {
                            let raw_stmt = RawPreparedStmt::prepare(raw, &sql_owned)
                                .map_err(|e| map_raw_duckdb_err(e, deadline))?;

                            let mut run_row = |row: &[duckdb::types::Value]| -> Result<bool, Status> {
                                check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;
                                let mut stream = raw_stmt
                                    .bind_and_execute_streaming_checked(
                                        row,
                                        Some(&memory_budget),
                                        || {
                                            check_worker_abort(
                                                &worker_cancelled,
                                                &worker_timed_out,
                                                deadline,
                                            )
                                            .map_err(|st| {
                                                if st.code() == tonic::Code::DeadlineExceeded {
                                                    "INTERRUPT_DEADLINE_EXCEEDED".to_string()
                                                } else {
                                                    "INTERRUPT_CANCELLED".to_string()
                                                }
                                            })?;
                                            audit
                                                .stream_exec_starts
                                                .fetch_add(1, Ordering::AcqRel);
                                            Ok(())
                                        },
                                    )
                                    .map_err(|e| {
                                        if e == "INTERRUPT_DEADLINE_EXCEEDED" {
                                            Status::deadline_exceeded(
                                                "Query execution deadline exceeded",
                                            )
                                        } else if e == "INTERRUPT_CANCELLED" {
                                            Status::cancelled("Request cancelled by client")
                                        } else if worker_timed_out.load(Ordering::Acquire)
                                            && (e.contains("INTERRUPT")
                                                || e.contains("Interrupted"))
                                        {
                                            Status::deadline_exceeded(
                                                "Query execution deadline exceeded",
                                            )
                                        } else {
                                            map_raw_duckdb_err(e, deadline)
                                        }
                                    })?;
                                let schema = stream.schema();
                                let shared_schema_res = stream.shared_schema_reservation();
                                if let Some(tx) = schema_tx.take() {
                                    if tx.send(Ok((schema, shared_schema_res.clone()))).is_err() {
                                        return Ok(false);
                                    }
                                }
                                for batch_res in &mut stream {
                                    match batch_res {
                                        Ok(b) => {
                                            if !send_batch(b, shared_schema_res.as_ref()) {
                                                return Ok(false);
                                            }
                                        }
                                        Err(e) => {
                                            let st = if worker_timed_out.load(Ordering::Acquire)
                                                && (e.contains("INTERRUPT")
                                                    || e.contains("Interrupted"))
                                            {
                                                Status::deadline_exceeded(
                                                    "Query execution deadline exceeded",
                                                )
                                            } else {
                                                map_raw_duckdb_err(e, deadline)
                                            };
                                            publish_err(st);
                                            return Ok(false);
                                        }
                                    }
                                }
                                if worker_timed_out.load(Ordering::Acquire) {
                                    publish_err(Status::deadline_exceeded(
                                        "Query execution deadline exceeded",
                                    ));
                                    return Ok(false);
                                }
                                Ok(!worker_cancelled.load(Ordering::Acquire))
                            };

                            let mut ok = true;
                            if total_param_rows == 0 {
                                ok = run_row(&[])?;
                            } else {
                                'raw_pool_batches: for batch in param_batches.iter() {
                                    for row_idx in 0..batch.num_rows() {
                                        let row = extract_param_row(batch, row_idx)
                                            .map_err(Status::invalid_argument)?;
                                        if !run_row(&row)? {
                                            ok = false;
                                            break 'raw_pool_batches;
                                        }
                                    }
                                }
                            }
                            ok
                        };
                        if all_ok
                            && !worker_timed_out.load(Ordering::Acquire)
                            && !worker_cancelled.load(Ordering::Acquire)
                        {
                            stream_exhausted_cleanly = true;
                        }
                        Ok(())
                    }
                }
            })();

            let result_failed = result.is_err();
            if let Err(st) = result {
                stream_exhausted_cleanly = false;
                if let Some(tx) = schema_tx.take() {
                    let _ = tx.send(Err(st));
                } else {
                    publish_err(st);
                }
            } else if worker_timed_out.load(Ordering::Acquire) {
                stream_exhausted_cleanly = false;
                let st = Status::deadline_exceeded("Query execution deadline exceeded");
                if let Some(tx) = schema_tx.take() {
                    let _ = tx.send(Err(st));
                } else {
                    publish_err(st);
                }
            }

            // P0-06 defense-in-depth: never drop a raw connection with an open transaction
            match lease {
                Lease::PooledRaw(ref r, _, _) => {
                    if result_failed || worker_timed_out.load(Ordering::Acquire) {
                        let _ = r.exec_ignore("ROLLBACK");
                    }
                }
                Lease::Txn(_, _) => {}
            }

            // R3-P2-01: Linearize completion against late watchdog under `active_guard.slot`!
            // If watchdog has not timed out yet, mark `completed_ok = true` and clear `in_duckdb`
            // atomically so a simultaneously-ready watchdog sleep branch cannot override clean EOF!
            if stream_exhausted_cleanly {
                let late_timeout = {
                    let mut sg = active_guard.slot.lock().unwrap_or_else(|e| e.into_inner());
                    if worker_timed_out.load(Ordering::Acquire) {
                        true
                    } else {
                        worker_completed_ok.store(true, Ordering::Release);
                        if sg.epoch == epoch {
                            sg.in_duckdb = false;
                        }
                        false
                    }
                };
                if late_timeout {
                    let st = Status::deadline_exceeded("Query execution deadline exceeded");
                    if let Some(tx) = schema_tx.take() {
                        let _ = tx.send(Err(st));
                    } else {
                        publish_err(st);
                    }
                }
            }
            let _ = done_tx.send(());
            // FA-P2-03: Drop active_guard BEFORE releasing connection/txn lease!
            drop(active_guard);
            drop(lease);
        });

        let (schema, shared_schema_res) = await_with_deadline(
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
            timed_out,
            slot,
            interrupt_handle,
            epoch,
            finished: false,
            _shared_schema_res: shared_schema_res.clone(),
        };
        Ok((schema, shared_schema_res, Box::pin(stream)))
    }

    /// Execute a query and collect all batches (used for unpreparable PIVOT spooling).
    /// Transfers per-batch `MemoryReservation`s directly via `absorb()` (zero double-charge or
    /// unbudgeted gap, FA-P1-04) and fails closed on any mid-stream deadline/error (R2-P1-01).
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
        // FA-P1-01 + R2-P1-02: Native single-statement & transaction-control pre-check fail-closed
        let count = self
            .run_native_precheck_with_deadline(sql, false, deadline)
            .await?;
        if count == 0 {
            return Err(Status::invalid_argument("Empty SQL query"));
        }
        let timeout = deadline.map(|dl| dl.saturating_duration_since(Instant::now()));
        let param_bundle = self.reserve_param_slice(params)?;
        let txn_arc = match target {
            ConnTarget::Pooled => None,
            ConnTarget::Txn(t) => Some(t),
        };

        let (schema, shared_schema_res, mut stream) = self
            .execute_stream_once(
                sql,
                txn_arc,
                cls,
                param_bundle,
                cls.is_dirty_session,
                timeout,
            )
            .await?;

        let mut batches = Vec::new();
        let mut reservation = MemoryReservation::empty(self.engine.memory_budget.clone());
        if let Some(s) = shared_schema_res {
            reservation.attach_shared(s);
        }
        let mut total_bytes: usize = reservation.total_bytes();
        if let Some(cap) = max_bytes {
            if total_bytes > cap {
                return Err(Status::resource_exhausted(format!(
                    "Query result exceeded spool memory limit ({cap} bytes)"
                )));
            }
        }
        while let Some(item) = stream.next().await {
            let (batch, batch_res) = item?;
            let batch_bytes = batch_res.bytes().max(batch.get_array_memory_size().max(64));
            total_bytes = total_bytes.saturating_add(batch_bytes);
            if let Some(cap) = max_bytes {
                if total_bytes > cap {
                    return Err(Status::resource_exhausted(format!(
                        "Query result exceeded spool memory limit ({cap} bytes)"
                    )));
                }
            }
            // Direct ownership transfer — zero gap, zero double-count, deduplicated shared schema!
            reservation.absorb(batch_res);
            batches.push(batch);
        }
        Ok((schema, batches, reservation))
    }

    /// Execute a parameterized metadata query directly with DuckDB `Value` parameters,
    /// bounded by `prepare_semaphore` (moved into blocking worker), `metadata_timeout_secs` /
    /// `grpc-timeout`, `ConnCancelGuard`, and global `memory_budget` (FA-P1-04 & FA-P1-07).
    pub async fn execute_metadata_query(
        &self,
        sql: &str,
        params: Vec<duckdb::types::Value>,
        client_timeout: Option<Duration>,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>, MemoryReservation), Status> {
        let deadline = compute_deadline(self.effective_metadata_timeout(client_timeout));
        let prep_permit = await_with_deadline(
            deadline,
            self.prepare_semaphore.clone().acquire_owned(),
            "Metadata query timed out waiting for concurrency budget",
        )
        .await?
        .map_err(|_| Status::unavailable("Server prepare semaphore closed"))?;

        let (raw, raw_permit, pool_active) = self
            .acquire_pooled_raw_connection(
                deadline,
                "Metadata query timed out waiting for connection pool limit",
                "Metadata query timed out opening execution connection",
            )
            .await?;
        let slot = raw.exec_slot.clone();
        let ih = ExecInterruptHandle::Raw(raw.interrupt_handle());
        let epoch = ConnCancelGuard::start_epoch(&slot);
        let cancelled = Arc::new(AtomicBool::new(false));
        let timed_out = Arc::new(AtomicBool::new(false));
        let mut cancel_guard = ConnCancelGuard::armed_with(
            slot.clone(),
            ih,
            epoch,
            cancelled.clone(),
            timed_out.clone(),
        );
        let (done_tx, done_rx) = oneshot::channel::<()>();
        cancel_guard.spawn_deadline_watchdog(deadline, done_rx, self.metrics.clone());

        let sql_owned = sql.to_string();
        let worker_slot = slot.clone();
        let worker_cancelled = cancelled.clone();
        let worker_timed_out = timed_out.clone();
        let memory_budget = self.engine.memory_budget.clone();
        let join = await_with_deadline(
            deadline,
            tokio::task::spawn_blocking(
                move || -> Result<(Arc<Schema>, Vec<RecordBatch>, MemoryReservation), Status> {
                    // FA-P1-07: Hold prep_permit & raw_permit until blocking worker genuinely finishes!
                    let _prep_permit = prep_permit;
                    let _raw_permit = raw_permit;
                    let raw = raw;
                    let _pool_active = pool_active;
                    let active_guard = ExecActiveDrop {
                        slot: worker_slot,
                        epoch,
                    };
                    let out = (|| -> Result<(Arc<Schema>, Vec<RecordBatch>, MemoryReservation), Status> {
                        check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;
                        let raw_stmt = RawPreparedStmt::prepare(&raw, &sql_owned)
                            .map_err(|e| map_raw_duckdb_err(e, deadline))?;
                        let stream = raw_stmt
                            .bind_and_execute_streaming_checked(
                                &params,
                                Some(&memory_budget),
                                || {
                                    check_worker_abort(
                                        &worker_cancelled,
                                        &worker_timed_out,
                                        deadline,
                                    )
                                    .map_err(|st| {
                                        if st.code() == tonic::Code::DeadlineExceeded {
                                            "INTERRUPT_DEADLINE_EXCEEDED".to_string()
                                        } else {
                                            "INTERRUPT_CANCELLED".to_string()
                                        }
                                    })
                                },
                            )
                            .map_err(|e| {
                                if e == "INTERRUPT_DEADLINE_EXCEEDED" {
                                    Status::deadline_exceeded("Metadata query exceeded execution timeout")
                                } else if e == "INTERRUPT_CANCELLED" {
                                    Status::cancelled("Request cancelled by client")
                                } else {
                                    map_raw_duckdb_err(e, deadline)
                                }
                            })?;
                        let schema = stream.schema();
                        let shared_schema_res = stream.shared_schema_reservation();
                        let _ = crate::engine::params::validate_schema_nesting_and_bytes(&schema)
                            .map_err(Status::invalid_argument)?;
                        let mut batches = Vec::new();
                        let mut reservation = MemoryReservation::empty(memory_budget.clone());
                        if let Some(s) = shared_schema_res {
                            reservation.attach_shared(s);
                        }
                        for item in stream {
                            let batch = item.map_err(|e| map_raw_duckdb_err(e, deadline))?;
                            check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;
                            reservation
                                .reserve_more(batch.get_array_memory_size().max(64))
                                .map_err(Status::resource_exhausted)?;
                            batches.push(batch);
                        }
                        check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;
                        Ok((schema, batches, reservation))
                    })();
                    let _ = done_tx.send(());
                    drop(active_guard);
                    drop(raw);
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

    /// Execute DDL / DML / COPY TO / SECRET / SET via a single authoritative pipeline, holding
    /// `Arc<ReservedBatches>` through execution (FA-P1-04).
    /// - Multi-statement homogeneous `COMMENT ON` batches are strictly disallowed here (single-statement
    ///   prepared / parameterized updates only; use `execute_statement_update_unparameterized` for
    ///   `DoPutStatementUpdate`, closes FA-P1-09 entry boundary!).
    /// - Re-checks `cancelled`/`timed_out`/`deadline` strictly AFTER final native parameter bind and
    ///   immediately BEFORE entering native DuckDB execution on ALL paths (closes FA-P1-07).
    pub async fn execute_update_reserved(
        &self,
        sql: &str,
        target: ConnTarget,
        param_bundle: Arc<ReservedBatches>,
        role: &str,
        client_timeout: Option<Duration>,
    ) -> Result<i64, Status> {
        let cls = classify_sql(sql);
        let timeout = self.effective_timeout(&cls, client_timeout);
        let deadline = compute_deadline(timeout);
        self.execute_update_reserved_with_deadline(
            sql,
            target,
            param_bundle,
            role,
            deadline,
            None,
            false,
        )
        .await
    }

    /// Dedicated entry for unparameterized `DoPutStatementUpdate` RPCs (FA-P1-09):
    /// explicitly enables homogeneous `COMMENT ON VIEW/COLUMN` catalog batches while guaranteeing
    /// zero bound parameters at the type/API boundary.
    pub async fn execute_statement_update_unparameterized(
        &self,
        sql: &str,
        target: ConnTarget,
        role: &str,
        client_timeout: Option<Duration>,
    ) -> Result<i64, Status> {
        let cls = classify_sql(sql);
        let timeout = self.effective_timeout(&cls, client_timeout);
        let deadline = compute_deadline(timeout);
        let empty_params = Arc::new(ReservedBatches::empty(self.engine.memory_budget.clone()));
        self.execute_update_reserved_with_deadline(
            sql,
            target,
            empty_params,
            role,
            deadline,
            None,
            true,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_update_reserved_with_deadline(
        &self,
        sql: &str,
        target: ConnTarget,
        param_bundle: Arc<ReservedBatches>,
        role: &str,
        deadline: Option<Instant>,
        prechecked_stmt_count: Option<usize>,
        allow_comment_batch: bool,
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

        // FA-P1-09 & R5 4.1: Enforce multi-statement entry boundary BEFORE RunMode dispatch so
        // BOTH SingleNode AND MultiInstance reject multi-statement SQL via `execute_update_reserved`
        // (only unparameterized `execute_statement_update_unparameterized` / `DoPutStatementUpdate`
        // opts into multi-statement batches!).
        let total_param_rows_pre = count_param_rows(param_bundle.batches());
        if !allow_comment_batch && cls.statement_count > 1 {
            return Err(Status::invalid_argument(
                "Multi-statement SQL updates are only allowed via unparameterized StatementUpdate",
            ));
        }

        // Single authoritative Catalog DDL entry point in MultiInstance mode (bounded queue + deadline-aware cancel, FA-P1-06)
        if cls.kind == StatementKind::CatalogDdl
            && self.engine.config.run_mode == RunMode::MultiInstance
        {
            if total_param_rows_pre > 0 {
                return Err(Status::invalid_argument(
                    "Catalog DDL does not accept bound parameters",
                ));
            }
            let coord = self.coordinator.as_ref().ok_or_else(|| {
                Status::internal("CatalogCoordinator not initialized for multi-instance mode")
            })?;
            self.audit.update_exec_starts.fetch_add(1, Ordering::AcqRel);
            return coord
                .execute_catalog_ddl_with_deadline(sql, deadline, allow_comment_batch)
                .await
                .map_err(Status::from);
        }

        // FA-P1-01 + FA-P1-07 + R2-P1-02 + R5 4.1: Reuse caller-verified statement count when
        // invoked from `execute_stream_reserved`; otherwise run fail-closed native parser pre-check
        // BEFORE acquiring QueryGate or touching any connection (`allow_multi` strictly requires
        // BOTH `allow_comment_batch` AND zero bound parameters!).
        let allow_multi = allow_comment_batch && total_param_rows_pre == 0;
        let native_stmt_count = match prechecked_stmt_count {
            Some(c) if allow_multi || c <= 1 => c,
            _ => {
                self.run_native_precheck_with_deadline(sql, allow_multi, deadline)
                    .await?
            }
        };
        if native_stmt_count == 0 {
            return Ok(0);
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
        let local_registry = (is_local_ddl && self.engine.config.run_mode == RunMode::SingleNode)
            .then(|| (self.engine.managed_views.clone(), self.engine.ddl_mutex.clone()));
        // Never wait for a transaction connection while holding the publication
        // lock. EndTransaction acquires these locks in the opposite order.
        let ddl_guard = if is_local_ddl && !in_txn {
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

        let mark_dirty = cls.is_dirty_session;
        let sql_owned = sql.to_string();

        #[allow(dead_code)]
        enum Lease {
            Pooled(deadpool::managed::Object<crate::engine::pool::DuckDbManager>, PoolActiveGuard),
            PooledRaw(RawConn, tokio::sync::OwnedSemaphorePermit, PoolActiveGuard),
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
            ConnTarget::Pooled if total_param_rows_pre > 0 => {
                // FA-P1-07 & R5 4.2 / R6 4.1: Parameterized pooled updates use bounded
                // `raw_conn_sem` + `PoolActiveGuard` moved inside `spawn_blocking` so concurrency
                // respects `pool_size` even during open timeout/cancel when QueryGate is unlimited!
                let (raw, raw_permit, active_guard) = self
                    .acquire_pooled_raw_connection(
                        deadline,
                        "Update timed out waiting for connection pool limit",
                        "Update timed out opening execution connection",
                    )
                    .await?;
                let slot = raw.exec_slot.clone();
                let ih = ExecInterruptHandle::Raw(raw.interrupt_handle());
                (Lease::PooledRaw(raw, raw_permit, active_guard), slot, ih)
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

        let epoch = ConnCancelGuard::start_epoch(&slot);

        let cancelled = Arc::new(AtomicBool::new(false));
        let timed_out = Arc::new(AtomicBool::new(false));
        let mut cancel_guard = ConnCancelGuard::armed_with(
            slot.clone(),
            interrupt_handle.clone(),
            epoch,
            cancelled.clone(),
            timed_out.clone(),
        );
        let (done_tx, done_rx) = oneshot::channel::<()>();
        cancel_guard.spawn_deadline_watchdog(deadline, done_rx, self.metrics.clone());

        let worker_slot = slot.clone();
        let worker_cancelled = cancelled.clone();
        let worker_timed_out = timed_out.clone();
        let audit = self.audit.clone();
        let join = await_with_deadline(
            deadline,
            tokio::task::spawn_blocking(move || -> Result<i64, Status> {
                let _permit: QueryPermit = permit;
                let _ddl_guard = ddl_guard;
                let _param_bundle = param_bundle;
                let param_batches = _param_bundle.batches();
                let mut lease = lease;
                // FA-P2-03: Declared AFTER `lease` so `in_duckdb = false` runs BEFORE returning connection!
                let active_guard = ExecActiveDrop {
                    slot: worker_slot,
                    epoch,
                };

                let out = (|| -> Result<i64, Status> {
                    check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;
                    let total_param_rows = count_param_rows(param_batches);

                    match &mut lease {
                        Lease::Txn(t, tl) => {
                            if t.is_readonly() {
                                return Err(Status::permission_denied(
                                    "Update operations are not permitted inside a read-only transaction",
                                ));
                            }
                            t.verify_txn_active(tl)?;
                            check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;

                            let exec_res = if total_param_rows > 0 {
                                let raw_stmt = RawPreparedStmt::prepare(&t.raw, &sql_owned)
                                    .map_err(|e| map_raw_duckdb_err(e, deadline))?;
                                let mut total_rows: i64 = 0;
                                for batch in param_batches.iter() {
                                    for row_idx in 0..batch.num_rows() {
                                        check_worker_abort(
                                            &worker_cancelled,
                                            &worker_timed_out,
                                            deadline,
                                        )?;
                                        let row = extract_param_row(batch, row_idx)
                                            .map_err(Status::invalid_argument)?;
                                        check_worker_abort(
                                            &worker_cancelled,
                                            &worker_timed_out,
                                            deadline,
                                        )?;
                                        let affected = raw_stmt
                                            .bind_and_execute_update_checked(&row, || {
                                                check_worker_abort(
                                                    &worker_cancelled,
                                                    &worker_timed_out,
                                                    deadline,
                                                )
                                                .map_err(|st| {
                                                    if st.code() == tonic::Code::DeadlineExceeded {
                                                        "INTERRUPT_DEADLINE_EXCEEDED".to_string()
                                                    } else {
                                                        "INTERRUPT_CANCELLED".to_string()
                                                    }
                                                })?;
                                                audit.update_exec_starts.fetch_add(1, Ordering::AcqRel);
                                                Ok(())
                                            })
                                            .map_err(|e| {
                                                if e == "INTERRUPT_DEADLINE_EXCEEDED" {
                                                    Status::deadline_exceeded(
                                                        "Query execution deadline exceeded",
                                                    )
                                                } else if e == "INTERRUPT_CANCELLED" {
                                                    Status::cancelled("Request cancelled by client")
                                                } else {
                                                    map_raw_duckdb_err(e, deadline)
                                                }
                                            })?;
                                        total_rows = total_rows.saturating_add(affected);
                                    }
                                }
                                Ok(total_rows)
                            } else {
                                check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;
                                audit.update_exec_starts.fetch_add(1, Ordering::AcqRel);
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
                            if exec_res.is_ok() {
                                if let Some((_, lock)) = &local_registry {
                                    t.pending_local_ddl = Some(lock.clone());
                                }
                            }
                            exec_res
                        }
                        Lease::PooledRaw(raw, _, _) => {
                            let raw_stmt = RawPreparedStmt::prepare(raw, &sql_owned)
                                .map_err(|e| map_raw_duckdb_err(e, deadline))?;
                            let mut total_rows: i64 = 0;
                            for batch in param_batches.iter() {
                                for row_idx in 0..batch.num_rows() {
                                    check_worker_abort(
                                        &worker_cancelled,
                                        &worker_timed_out,
                                        deadline,
                                    )?;
                                    let row = extract_param_row(batch, row_idx)
                                        .map_err(Status::invalid_argument)?;
                                    check_worker_abort(
                                        &worker_cancelled,
                                        &worker_timed_out,
                                        deadline,
                                    )?;
                                    let affected = raw_stmt
                                        .bind_and_execute_update_checked(&row, || {
                                            check_worker_abort(
                                                &worker_cancelled,
                                                &worker_timed_out,
                                                deadline,
                                            )
                                            .map_err(|st| {
                                                if st.code() == tonic::Code::DeadlineExceeded {
                                                    "INTERRUPT_DEADLINE_EXCEEDED".to_string()
                                                } else {
                                                    "INTERRUPT_CANCELLED".to_string()
                                                }
                                            })?;
                                            audit.update_exec_starts.fetch_add(1, Ordering::AcqRel);
                                            Ok(())
                                        })
                                        .map_err(|e| {
                                            if e == "INTERRUPT_DEADLINE_EXCEEDED" {
                                                Status::deadline_exceeded(
                                                    "Query execution deadline exceeded",
                                                )
                                            } else if e == "INTERRUPT_CANCELLED" {
                                                Status::cancelled("Request cancelled by client")
                                            } else {
                                                map_raw_duckdb_err(e, deadline)
                                            }
                                        })?;
                                    total_rows = total_rows.saturating_add(affected);
                                    if local_registry.is_some() {
                                        raw.refresh_local_views().map_err(Status::internal)?;
                                    }
                                }
                            }
                            Ok(total_rows)
                        }
                        Lease::Pooled(p, _) => {
                            if mark_dirty {
                                p.mark_dirty();
                            }
                            let conn: &Connection = p.conn();
                            // FA-P1-07: Re-check cancel/deadline IMMEDIATELY before entering DuckDB write!
                            check_worker_abort(&worker_cancelled, &worker_timed_out, deadline)?;

                            if is_local_ddl || native_stmt_count > 1 {
                                audit.update_exec_starts.fetch_add(1, Ordering::AcqRel);
                                conn.execute_batch(&sql_owned)
                                    .map_err(|e| map_duckdb_err(e, deadline))?;
                                if let Some((views, _)) = &local_registry {
                                    super::refresh_local_views(conn, views).map_err(Status::internal)?;
                                }
                                Ok(0)
                            } else {
                                audit.update_exec_starts.fetch_add(1, Ordering::AcqRel);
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
                match lease {
                    Lease::Pooled(ref mut p, _) => {
                        if (p.is_dirty() || out.is_err()) && p.conn().execute_batch("ROLLBACK").is_ok() {
                            tracing::warn!("Rolled back unexpected open transaction on pooled connection");
                            p.mark_dirty();
                        }
                    }
                    Lease::PooledRaw(ref r, _, _) => {
                        if out.is_err() {
                            let _ = r.exec_ignore("ROLLBACK");
                        }
                    }
                    Lease::Txn(_, _) => {}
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

    /// Convenience wrapper for slice callers / tests: reserves parameter bytes against `memory_budget`.
    #[allow(dead_code)]
    pub async fn execute_update(
        &self,
        sql: &str,
        target: ConnTarget,
        params: &[RecordBatch],
        role: &str,
        client_timeout: Option<Duration>,
    ) -> Result<i64, Status> {
        let reserved = self.reserve_param_slice(params)?;
        self.execute_update_reserved(sql, target, reserved, role, client_timeout)
            .await
    }
}

/// Detect DuckDB missing view/table errors that should trigger a cross-replica RYW sync retry.
pub fn is_catalog_missing_error(msg: &str) -> bool {
    msg.ends_with("Catalog view not registered") || msg.contains("Catalog Error")
        && (msg.contains("does not exist") || msg.contains("not found"))
}

fn query_spool_limit(budget: usize) -> usize {
    const MIB: usize = 1024 * 1024;
    if budget < 16 * MIB {
        budget
    } else {
        (budget / 4).clamp(4 * MIB, 64 * MIB)
    }
}

pub(crate) fn resource_error(msg: &str) -> Option<Status> {
    if msg.contains("Out of Memory Error") {
        return Some(Status::resource_exhausted("DuckDB memory limit exceeded"));
    }
    msg.strip_prefix("RESOURCE_EXHAUSTED:")
        .map(|rest| Status::resource_exhausted(sanitize_error_message(rest.trim())))
}

fn map_duckdb_err(err: duckdb::Error, deadline: Option<Instant>) -> Status {
    let msg = err.to_string();
    if let Some(status) = resource_error(&msg) {
        return status;
    }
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
    if let Some(status) = resource_error(&msg) {
        return status;
    }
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
    #[test]
    fn spool_fairness_and_native_oom_status() {
        const M: usize = 1024 * 1024;
        for (budget, expected) in [(1, 1), (16, 4), (64, 16), (256, 64), (512, 64)] {
            assert_eq!(super::query_spool_limit(budget * M), expected * M);
        }
        let engine = crate::engine::Engine::open(Default::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();
        raw.exec_ignore("SET memory_limit='1MB'").unwrap();
        let native = raw
            .exec_ignore("SELECT list(i) FROM range(1000000) t(i)")
            .unwrap_err();
        assert!(native.contains("Out of Memory Error"), "{native}");
        let err = super::map_raw_duckdb_err(native, None);
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    }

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
        let timed_out = Arc::new(AtomicBool::new(false));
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
            timed_out,
            slot,
            interrupt_handle: ExecInterruptHandle::DuckDb(ih),
            epoch: 1,
            finished: false,
            _shared_schema_res: None,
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
            for name in ["v_safe", " v_ws_ok ", "v_outer_seq", "v_inner_seq"] {
                engine.managed_views.refresh(&conn, name).unwrap();
            }
        }

        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Arc::new(Executor::new(engine.clone(), gate, metrics.clone(), None, None));
        let txns = TransactionManager::new(60, metrics);

        // Pre-bind rejected SQLs: ALL MUST be blocked BEFORE DuckDB's binder (`binder_prepare_starts == 0`)
        // AND with ZERO probe/spool/stream/update starts!
        let prebind_forbidden_sqls = [
            "WITH x AS (COPY (SELECT 1) TO 'never.parquet') SELECT 1",
            "WITH x AS MATERIALIZED (INSERT INTO p0_tbl VALUES (2)) SELECT 1",
            "WITH x AS NOT MATERIALIZED (UPDATE p0_tbl SET x=2) SELECT 1",
            "WITH x AS (DELETE FROM p0_tbl) SELECT 1",
            "SHOW ALL TABLES",
            "SHOW VARIABLES",
            "SUMMARIZE (SELECT 1)",
            "DESCRIBE 'v_safe'",
            "SELECT * FROM t: 'v_safe'",
            "SELECT * FROM main.'v_safe'",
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

        // ENG-02 rejects an unregistered name before entering the binder.
        assert!(executor
            .execute_stream("SELECT * FROM nonexistent_view_p0_01", ConnTarget::Pooled, &[], "user", None)
            .await
            .is_err());
        assert_eq!(executor.exec_audit_counters().snapshot(), (0, 0, 0, 0, 0));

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
        assert_eq!(executor.exec_audit_counters().snapshot(), (0, 0, 0, 0, 0));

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
        assert_eq!(executor.exec_audit_counters().snapshot(), (1, 0, 0, 0, 0));

        let lease_ok_g = txns.get(&tid, "u1", "user").unwrap();
        let (_schema, mut stream) = executor
            .execute_stream("SELECT * FROM v_safe", ConnTarget::Txn(lease_ok_g), &[], "user", None)
            .await
            .unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(stream.next().await.is_none());
        assert_eq!(executor.exec_audit_counters().snapshot(), (2, 0, 0, 1, 0));

        // Only the six built-ins are allowed for restricted callers, even for a pure table macro.
        let lease_m = txns.get(&tid, "u1", "user").unwrap();
        assert!(executor.execute_stream("SELECT * FROM safe_tbl_macro()", ConnTarget::Txn(lease_m), &[], "user", None)
            .await.is_err());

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
        let mut state = CatalogState::new();
        state.managed_views = engine.managed_views.clone();
        let state = Arc::new(state);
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
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "v_late_side_effect".into(),
            view_sql: "CREATE VIEW v_late_side_effect AS SELECT nextval('retry_seq') AS n".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 1,
        });

        // Attempt 0 sees missing object (pre-bind registry miss) -> triggers `sync_now()` ->
        // Attempt 1 MUST reject BEFORE binder (binder_prepare_starts remains 0, stream_exec_starts == 0)!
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
        assert_eq!(executor.exec_audit_counters().snapshot(), (0, 0, 0, 0, 0));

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
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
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
        assert_eq!(executor.exec_audit_counters().snapshot(), (1, 0, 0, 1, 0));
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
            for name in ["v_pos", " v_ws_ok ", "v_k_seq"] {
                engine.managed_views.refresh(&conn, name).unwrap();
            }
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

        for blocked in [
            "SELECT * FROM pragma_table_info('v_pos')",
            "SELECT * FROM pragma_table_info('memory.v_pos')",
            "SELECT * FROM pragma_table_info(' v_ws_ok ')",
            "SELECT * FROM pragma_table_info('\" v_ws_ok \"')",
            "SELECT * FROM duckdb_columns()",
            "SELECT * FROM duckdb_columns",
            "SELECT * FROM pg_catalog.pg_attribute",
            "SELECT * FROM duckdb_views",
            "SELECT * FROM pg_tables",
        ] {
            assert!(executor.prepare_statement(blocked, ConnTarget::Pooled, "u1", "user", None).await.is_err());
        }
        // Registered views, approved information_schema views and safe metadata PRAGMAs.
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
            "SELECT * FROM information_schema.tables",
            "SELECT * FROM information_schema.columns",
            "PRAGMA show_tables_expanded",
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
            .execute_statement_update_unparameterized(
                "CREATE TEMP TABLE shadow_tbl (id VARCHAR, extra BIGINT); \
                 INSERT INTO shadow_tbl VALUES ('k1', 777); \
                 CREATE TEMP TABLE priv_tbl (tag VARCHAR, score DOUBLE);",
                ConnTarget::Txn(lease_ddl),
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

    #[tokio::test]
    async fn test_r2_p1_01_server_deadline_mid_stream_never_emits_ok_eof() {
        use crate::flight::transaction::TransactionManager;
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        let mut cfg = EngineConfig::default();
        cfg.query_timeout = 1; // Server-side 1s deadline (client_timeout = None!)
        let engine = Arc::new(Engine::open(cfg).unwrap());
        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics.clone(), None, None);
        let txns = TransactionManager::new(60, metrics);

        // Query produces initial rows quickly, then keeps computing well past the 1s server deadline
        let slow_sql =
            "SELECT i, md5(repeat(CAST(i AS VARCHAR), 80)) AS h FROM range(2000000) t(i)";

        // 1. Pooled writable stream with server deadline (client_timeout = None):
        //    MUST deliver at least 1 non-empty batch AND terminate with DeadlineExceeded (never clean EOF)!
        let (_, mut st_pool) = executor
            .execute_stream(slow_sql, ConnTarget::Pooled, &[], "admin", None)
            .await
            .unwrap();
        let mut first_rows_pool = 0usize;
        let mut saw_err: Option<tonic::Code> = None;
        while let Some(item) = st_pool.next().await {
            match item {
                Ok(b) => first_rows_pool += b.num_rows(),
                Err(s) => {
                    saw_err = Some(s.code());
                    break;
                }
            }
        }
        assert!(first_rows_pool > 0, "R3-P2-02: pooled stream must emit >=1 row before mid-stream timeout");
        assert_eq!(
            saw_err,
            Some(tonic::Code::DeadlineExceeded),
            "R2-P1-01 VIOLATED: pooled stream emitted clean EOF instead of DeadlineExceeded on server timeout!"
        );

        // 2. Genuine restricted read-only engine (`readonly = true`, verifying binder path counter!) ->
        //    MUST deliver >=1 non-empty batch AND terminate with DeadlineExceeded (never clean EOF)!
        let mut ro_cfg = EngineConfig::default();
        ro_cfg.query_timeout = 1;
        ro_cfg.readonly = true;
        let ro_engine = Arc::new(Engine::open(ro_cfg).unwrap());
        let ro_metrics = MetricsState::new().metrics;
        let ro_gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let ro_executor = Executor::new(ro_engine, ro_gate, ro_metrics, None, None);
        let (_, mut st_ro) = ro_executor
            .execute_stream(slow_sql, ConnTarget::Pooled, &[], "user", None)
            .await
            .unwrap();
        assert!(
            ro_executor.audit.binder_prepare_starts.get() >= 1,
            "R3-P2-02: restricted readonly execution MUST enter the verified readonly binder path!"
        );
        let mut first_rows_ro = 0usize;
        let mut saw_err_ro: Option<tonic::Code> = None;
        while let Some(item) = st_ro.next().await {
            match item {
                Ok(b) => first_rows_ro += b.num_rows(),
                Err(s) => {
                    saw_err_ro = Some(s.code());
                    break;
                }
            }
        }
        assert!(first_rows_ro > 0, "R3-P2-02: readonly stream must emit >=1 row before mid-stream timeout");
        assert_eq!(
            saw_err_ro,
            Some(tonic::Code::DeadlineExceeded),
            "R2-P1-01 VIOLATED: readonly stream emitted clean EOF instead of DeadlineExceeded on server timeout!"
        );

        // 3. Explicit RW transaction stream with server deadline -> MUST emit >=1 row then DeadlineExceeded!
        let tid = txns.begin(engine.clone(), "admin", "admin").await.unwrap();
        let lease = txns.get(&tid, "admin", "admin").unwrap();
        let (_, mut st_tx) = executor
            .execute_stream(slow_sql, ConnTarget::Txn(lease), &[], "admin", None)
            .await
            .unwrap();
        let mut first_rows_tx = 0usize;
        let mut saw_err_tx: Option<tonic::Code> = None;
        while let Some(item) = st_tx.next().await {
            match item {
                Ok(b) => first_rows_tx += b.num_rows(),
                Err(s) => {
                    saw_err_tx = Some(s.code());
                    break;
                }
            }
        }
        assert!(first_rows_tx > 0, "R3-P2-02: RW txn stream must emit >=1 row before mid-stream timeout");
        assert_eq!(
            saw_err_tx,
            Some(tonic::Code::DeadlineExceeded),
            "R2-P1-01 VIOLATED: RW txn stream emitted clean EOF instead of DeadlineExceeded on server timeout!"
        );
        let _ = txns.end(&tid, false, "admin", "admin").await;
    }

    #[tokio::test]
    async fn test_r2_p1_02_multi_statement_rejected_and_cr_comment_txn_blocked() {
        use arrow::array::Int32Array;
        use arrow_schema::{DataType, Field};
        use crate::flight::transaction::TransactionManager;
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE TABLE r2p102_tbl (v INT);").unwrap();
        }
        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics.clone(), None, None);
        let txns = TransactionManager::new(60, metrics);

        // 1. Multi-statement SQL rejected identically across Prepare, Pooled stream, RW txn stream,
        //    and parameterized Update with ZERO side effects!
        let multi_query = "INSERT INTO r2p102_tbl VALUES (1); SELECT 2 AS x";
        assert_eq!(
            executor
                .prepare_statement(multi_query, ConnTarget::Pooled, "admin", "admin", None)
                .await
                .err()
                .unwrap()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            executor
                .execute_stream(multi_query, ConnTarget::Pooled, &[], "admin", None)
                .await
                .err()
                .unwrap()
                .code(),
            tonic::Code::InvalidArgument
        );

        let tid = txns.begin(engine.clone(), "admin", "admin").await.unwrap();
        let lease_p = txns.get(&tid, "admin", "admin").unwrap();
        assert_eq!(
            executor
                .prepare_statement(multi_query, ConnTarget::Txn(lease_p), "admin", "admin", None)
                .await
                .err()
                .unwrap()
                .code(),
            tonic::Code::InvalidArgument
        );
        let lease_s = txns.get(&tid, "admin", "admin").unwrap();
        assert_eq!(
            executor
                .execute_stream(multi_query, ConnTarget::Txn(lease_s), &[], "admin", None)
                .await
                .err()
                .unwrap()
                .code(),
            tonic::Code::InvalidArgument
        );

        // Parameterized multi-statement update MUST be rejected!
        let p_schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int32, false)]));
        let p_batch = RecordBatch::try_new(p_schema, vec![Arc::new(Int32Array::from(vec![7]))]).unwrap();
        let lease_u = txns.get(&tid, "admin", "admin").unwrap();
        assert_eq!(
            executor
                .execute_update(
                    "INSERT INTO r2p102_tbl VALUES (?); INSERT INTO r2p102_tbl VALUES (99)",
                    ConnTarget::Txn(lease_u),
                    &[p_batch],
                    "admin",
                    None,
                )
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );

        // 2. FA-P1-01: `COMMIT; BAD SYNTAX` and `--comment\rCOMMIT` rejected BEFORE executing anything!
        for tricky_txn in [
            "COMMIT; BAD SYNTAX HERE",
            "--comment\rCOMMIT",
            "INSERT INTO r2p102_tbl VALUES (88); --c\rCOMMIT",
        ] {
            let lease_t = txns.get(&tid, "admin", "admin").unwrap();
            assert_eq!(
                executor
                    .execute_update(tricky_txn, ConnTarget::Txn(lease_t), &[], "admin", None)
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
                "Expected InvalidArgument for '{tricky_txn}'"
            );
        }

        // 3. Unparameterized multi-statement update via `execute_statement_update_unparameterized`
        //    (real DoPutStatementUpdate entry) inside txn works cleanly:
        //    (a) rollback leaves 0 rows; (b) commit applies BOTH statements (2 rows)!
        //    Meanwhile `execute_update_reserved` rejects multi-statement SQL EVEN in SingleNode (R5 4.1)!
        let lease_reject = txns.get(&tid, "admin", "admin").unwrap();
        let err_multi_reserved = executor
            .execute_update(
                "INSERT INTO r2p102_tbl VALUES (10); INSERT INTO r2p102_tbl VALUES (20)",
                ConnTarget::Txn(lease_reject),
                &[],
                "admin",
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err_multi_reserved.code(), tonic::Code::InvalidArgument);

        let lease_ok = txns.get(&tid, "admin", "admin").unwrap();
        executor
            .execute_statement_update_unparameterized(
                "INSERT INTO r2p102_tbl VALUES (10); INSERT INTO r2p102_tbl VALUES (20)",
                ConnTarget::Txn(lease_ok),
                "admin",
                None,
            )
            .await
            .unwrap();
        txns.end(&tid, false, "admin", "admin").await.unwrap();

        let conn = engine.open_dedicated_connection().unwrap();
        let cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM r2p102_tbl", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 0, "R2-P1-02 / FA-P1-01: 0 rows must be committed after rollback!");

        let tid_commit = txns.begin(engine.clone(), "admin", "admin").await.unwrap();
        let lease_c = txns.get(&tid_commit, "admin", "admin").unwrap();
        executor
            .execute_statement_update_unparameterized(
                "INSERT INTO r2p102_tbl VALUES (10); INSERT INTO r2p102_tbl VALUES (20)",
                ConnTarget::Txn(lease_c),
                "admin",
                None,
            )
            .await
            .unwrap();
        txns.end(&tid_commit, true, "admin", "admin").await.unwrap();
        let cnt_c: i64 = conn
            .query_row("SELECT COUNT(*) FROM r2p102_tbl", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt_c, 2, "Unparameterized multi-statement update commit must apply both rows!");

        // 3b. R5 4.1: Standalone `execute_update_reserved` rejects multi-statement COMMENT batch
        //     even with empty params, while `execute_statement_update_unparameterized` allows it!
        conn.execute_batch("CREATE VIEW sn_v1 AS SELECT 1 AS a; CREATE VIEW sn_v2 AS SELECT 2 AS b;")
            .unwrap();
        let err_sn_comment = executor
            .execute_update(
                "COMMENT ON VIEW sn_v1 IS 'a'; COMMENT ON VIEW sn_v2 IS 'b';",
                ConnTarget::Pooled,
                &[],
                "admin",
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(err_sn_comment.code(), tonic::Code::InvalidArgument);
        executor
            .execute_statement_update_unparameterized(
                "COMMENT ON VIEW sn_v1 IS 'a'; COMMENT ON VIEW sn_v2 IS 'b';",
                ConnTarget::Pooled,
                "admin",
                None,
            )
            .await
            .unwrap();

        // 3c. R5 4.2: PooledRaw respects `pool_size` cap even when QueryGate is unlimited (`0`)!
        let mut cap1_cfg = EngineConfig::default();
        cap1_cfg.pool_size = 1;
        let cap1_engine = Arc::new(Engine::open(cap1_cfg).unwrap());
        {
            let c1 = cap1_engine.open_dedicated_connection().unwrap();
            c1.execute_batch("CREATE TABLE r6_cap1_tbl (v INT);").unwrap();
        }
        let cap1_metrics = MetricsState::new().metrics;
        let cap1_gate = Arc::new(QueryGate::new(0, tokio_util::sync::CancellationToken::new()));
        let cap1_exec = Arc::new(Executor::new(
            cap1_engine.clone(),
            cap1_gate,
            cap1_metrics.clone(),
            None,
            None,
        ));
        let p_schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int32, false)]));
        let p_batch = RecordBatch::try_new(p_schema, vec![Arc::new(Int32Array::from(vec![7]))]).unwrap();
        // Hold the sole `raw_conn_sem` permit -> PooledRaw parameterized update MUST time out!
        let held_raw = cap1_engine.raw_conn_sem.clone().acquire_owned().await.unwrap();
        let err_cap = cap1_exec
            .execute_update(
                "INSERT INTO r6_cap1_tbl VALUES (?)",
                ConnTarget::Pooled,
                std::slice::from_ref(&p_batch),
                "admin",
                Some(Duration::from_millis(40)),
            )
            .await
            .unwrap_err();
        assert_eq!(err_cap.code(), tonic::Code::DeadlineExceeded);
        drop(held_raw);
        // Once released, PooledRaw succeeds and updates `pool_borrows_total` cleanly!
        let borrows_before = cap1_metrics.pool_borrows_total.get();
        let affected = cap1_exec
            .execute_update(
                "INSERT INTO r6_cap1_tbl VALUES (?)",
                ConnTarget::Pooled,
                std::slice::from_ref(&p_batch),
                "admin",
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert_eq!(affected, 1);
        assert!(cap1_metrics.pool_borrows_total.get() > borrows_before);
        assert_eq!(cap1_metrics.pool_active_connections.get(), 0);

        // 3d. R6 4.1: Timeout AND caller cancellation DURING `open_raw_connection()` MUST keep
        // `raw_permit` AND `pool_active_connections` held until the blocking open finishes, so a
        // 2nd request CANNOT slip in concurrently and `pool_borrow_errors_total` increments!
        struct HookCleanup {
            engine: Arc<Engine>,
            gate: Arc<(Mutex<bool>, std::sync::Condvar)>,
        }
        impl Drop for HookCleanup {
            fn drop(&mut self) {
                if let Ok(mut h) = self.engine.raw_open_hook.lock() {
                    *h = None;
                }
                let (lock, cvar) = &*self.gate;
                if let Ok(mut released) = lock.lock() {
                    *released = true;
                    cvar.notify_all();
                }
            }
        }
        for cancel_mode in ["timeout", "drop_cancel"] {
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
            let release_gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
            let _cleanup = HookCleanup {
                engine: cap1_engine.clone(),
                gate: release_gate.clone(),
            };
            let gate_for_hook = release_gate.clone();
            let entered_tx_m = Mutex::new(Some(entered_tx));
            *cap1_engine.raw_open_hook.lock().unwrap() = Some(Arc::new(move || {
                if let Some(tx) = entered_tx_m.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let (lock, cvar) = &*gate_for_hook;
                let mut released = lock.lock().unwrap();
                while !*released {
                    released = cvar.wait(released).unwrap();
                }
            }));

            let err_before = cap1_metrics.pool_borrow_errors_total.get();
            if cancel_mode == "timeout" {
                let err_open_to = cap1_exec
                    .execute_update(
                        "INSERT INTO r6_cap1_tbl VALUES (?)",
                        ConnTarget::Pooled,
                        std::slice::from_ref(&p_batch),
                        "admin",
                        Some(Duration::from_millis(80)),
                    )
                    .await
                    .unwrap_err();
                assert_eq!(err_open_to.code(), tonic::Code::DeadlineExceeded);
                assert_eq!(
                    cap1_metrics.pool_borrow_errors_total.get(),
                    err_before + 1,
                    "timeout during open must increment pool_borrow_errors_total"
                );
                tokio::time::timeout(Duration::from_secs(2), entered_rx)
                    .await
                    .unwrap()
                    .unwrap();
            } else {
                let exec_c = cap1_exec.clone();
                let batch_c = p_batch.clone();
                let task = tokio::spawn(async move {
                    let _ = exec_c
                        .execute_update(
                            "INSERT INTO r6_cap1_tbl VALUES (?)",
                            ConnTarget::Pooled,
                            std::slice::from_ref(&batch_c),
                            "admin",
                            Some(Duration::from_secs(5)),
                        )
                        .await;
                });
                tokio::time::timeout(Duration::from_secs(2), entered_rx)
                    .await
                    .unwrap()
                    .unwrap();
                task.abort();
                let _ = task.await;
            }

            // While request 1's open task is paused, slot MUST remain occupied (available=0, active=1)!
            assert_eq!(
                cap1_engine.raw_conn_sem.available_permits(),
                0,
                "{cancel_mode}: permit must NOT be released early while open_raw_connection is still live"
            );
            assert_eq!(
                cap1_metrics.pool_active_connections.get(),
                1,
                "{cancel_mode}: active_connections must stay 1 while paused open holds connection"
            );
            let err2_before = cap1_metrics.pool_borrow_errors_total.get();
            let err_second = cap1_exec
                .execute_update(
                    "INSERT INTO r6_cap1_tbl VALUES (?)",
                    ConnTarget::Pooled,
                    std::slice::from_ref(&p_batch),
                    "admin",
                    Some(Duration::from_millis(40)),
                )
                .await
                .unwrap_err();
            assert_eq!(err_second.code(), tonic::Code::DeadlineExceeded);
            assert_eq!(cap1_metrics.pool_borrow_errors_total.get(), err2_before + 1);

            // Clear hook & unblock request 1's open task -> permit & active_connections MUST recover to 0!
            drop(_cleanup);
            for _ in 0..100 {
                if cap1_engine.raw_conn_sem.available_permits() == 1
                    && cap1_metrics.pool_active_connections.get() == 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(cap1_engine.raw_conn_sem.available_permits(), 1);
            assert_eq!(cap1_metrics.pool_active_connections.get(), 0);

            let ok3 = cap1_exec
                .execute_update(
                    "INSERT INTO r6_cap1_tbl VALUES (?)",
                    ConnTarget::Pooled,
                    std::slice::from_ref(&p_batch),
                    "admin",
                    Some(Duration::from_secs(5)),
                )
                .await
                .unwrap();
            assert_eq!(ok3, 1);
            assert_eq!(cap1_metrics.pool_active_connections.get(), 0);
        }

        // 4. R2-P2-01 + R3-P2-02: Genuine `StatementKind::Other` prepares cleanly ONCE (no double-move!)
        let other_sql = "VACUUM";
        assert_eq!(
            classify_sql(other_sql).kind,
            StatementKind::Other,
            "Test SQL must genuinely classify as StatementKind::Other"
        );
        executor
            .prepare_statement(other_sql, ConnTarget::Pooled, "admin", "admin", None)
            .await
            .unwrap();
        let bad_other = "VACUUM non_existent_table_xyz_999";
        assert_eq!(classify_sql(bad_other).kind, StatementKind::Other);
        assert!(executor
            .prepare_statement(bad_other, ConnTarget::Pooled, "admin", "admin", None)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn test_r4_fa_p1_07_post_bind_timeout_zero_rows_and_r3_p2_01_late_watchdog() {
        use arrow::array::Int32Array;
        use arrow_schema::{DataType, Field};
        use crate::engine::readonly_exec::{TEST_POST_BIND_PAUSE_MS, TEST_POST_BIND_SQL_SUBSTR};
        use crate::flight::transaction::TransactionManager;
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        struct PauseReset;
        impl Drop for PauseReset {
            fn drop(&mut self) {
                TEST_POST_BIND_PAUSE_MS.store(0, Ordering::Release);
                *TEST_POST_BIND_SQL_SUBSTR.lock().unwrap_or_else(|e| e.into_inner()) = None;
            }
        }

        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE TABLE r4_abort_tbl (v INT);").unwrap();
        }
        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics.clone(), None, None);
        let txns = TransactionManager::new(60, metrics.clone());

        let p_schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int32, false)]));
        let p_batch = RecordBatch::try_new(p_schema, vec![Arc::new(Int32Array::from(vec![999]))]).unwrap();

        // 1. FA-P1-07: Deterministic pause STRICTLY AFTER the final native `duckdb_bind_*`
        //    call exceeding deadline -> ALL 4 write paths (Pooled update, RW txn update,
        //    Pooled `INSERT ... RETURNING` stream, RW txn `INSERT ... RETURNING` stream)
        //    MUST abort with Code::DeadlineExceeded, 0 native exec starts, and 0 inserted rows,
        //    and explicit transactions MUST end cleanly!
        {
            let _reset = PauseReset;
            *TEST_POST_BIND_SQL_SUBSTR.lock().unwrap() = Some("r4_abort_tbl".to_string());
            TEST_POST_BIND_PAUSE_MS.store(120, Ordering::Release);

            let u0 = executor.exec_audit_counters().update_exec_starts.load(Ordering::Acquire);
            let s0 = executor.exec_audit_counters().stream_exec_starts.load(Ordering::Acquire);

            // (a) Pooled parameterized INSERT update
            let err_pool = executor
                .execute_update(
                    "INSERT INTO r4_abort_tbl VALUES (?)",
                    ConnTarget::Pooled,
                    std::slice::from_ref(&p_batch),
                    "admin",
                    Some(Duration::from_millis(45)),
                )
                .await
                .unwrap_err();
            assert_eq!(err_pool.code(), tonic::Code::DeadlineExceeded);

            // (b) RW Txn parameterized INSERT update
            let tid_upd = txns.begin(engine.clone(), "admin", "admin").await.unwrap();
            let lease_upd = txns.get(&tid_upd, "admin", "admin").unwrap();
            let err_tx = executor
                .execute_update(
                    "INSERT INTO r4_abort_tbl VALUES (?)",
                    ConnTarget::Txn(lease_upd),
                    std::slice::from_ref(&p_batch),
                    "admin",
                    Some(Duration::from_millis(45)),
                )
                .await
                .unwrap_err();
            assert_eq!(err_tx.code(), tonic::Code::DeadlineExceeded);
            txns.end(&tid_upd, true, "admin", "admin")
                .await
                .expect("RW txn end after timed-out update must succeed");

            // (c) Pooled parameterized INSERT ... RETURNING stream
            let err_pool_ret = executor
                .execute_stream(
                    "INSERT INTO r4_abort_tbl VALUES (?) RETURNING v",
                    ConnTarget::Pooled,
                    std::slice::from_ref(&p_batch),
                    "admin",
                    Some(Duration::from_millis(45)),
                )
                .await
                .err()
                .expect("Pooled INSERT ... RETURNING must fail with DeadlineExceeded");
            assert_eq!(err_pool_ret.code(), tonic::Code::DeadlineExceeded);

            // (d) RW Txn parameterized INSERT ... RETURNING stream
            let tid_ret = txns.begin(engine.clone(), "admin", "admin").await.unwrap();
            let lease_ret = txns.get(&tid_ret, "admin", "admin").unwrap();
            let err_tx_ret = executor
                .execute_stream(
                    "INSERT INTO r4_abort_tbl VALUES (?) RETURNING v",
                    ConnTarget::Txn(lease_ret),
                    std::slice::from_ref(&p_batch),
                    "admin",
                    Some(Duration::from_millis(45)),
                )
                .await
                .err()
                .expect("RW txn INSERT ... RETURNING must fail with DeadlineExceeded");
            assert_eq!(err_tx_ret.code(), tonic::Code::DeadlineExceeded);
            txns.end(&tid_ret, true, "admin", "admin")
                .await
                .expect("RW txn end after timed-out INSERT ... RETURNING must succeed");

            // Allow all background blocking workers to complete unwinding after pause
            tokio::time::sleep(Duration::from_millis(180)).await;

            assert_eq!(
                executor.exec_audit_counters().update_exec_starts.load(Ordering::Acquire),
                u0,
                "FA-P1-07 VIOLATED: native update_exec_starts incremented despite post-bind timeout!"
            );
            assert_eq!(
                executor.exec_audit_counters().stream_exec_starts.load(Ordering::Acquire),
                s0,
                "FA-P1-07 VIOLATED: native stream_exec_starts incremented despite post-bind timeout!"
            );
        }
        {
            let conn = engine.open_dedicated_connection().unwrap();
            let cnt: i64 = conn
                .query_row("SELECT COUNT(*) FROM r4_abort_tbl", [], |r| r.get(0))
                .unwrap();
            assert_eq!(
                cnt, 0,
                "FA-P1-07 VIOLATED: parameterized write executed AFTER deadline expired post-bind!"
            );
        }

        // 2. R3-P2-01: Watchdog waking AFTER worker marked `completed_ok = true` under `slot.lock()`
        //    MUST NOT override a cleanly completed stream with false DEADLINE_EXCEEDED!
        let conn_wd = engine.open_dedicated_connection().unwrap();
        let ih = ExecInterruptHandle::DuckDb(conn_wd.interrupt_handle());
        let slot = Arc::new(Mutex::new(ExecSlot {
            epoch: 1,
            in_duckdb: true,
        }));
        let cancelled = Arc::new(AtomicBool::new(false));
        let timed_out = Arc::new(AtomicBool::new(false));
        let completed_ok = Arc::new(AtomicBool::new(false));
        let terminal_err = Arc::new(Mutex::new(None));
        let (tx, rx) = mpsc::channel::<Result<(RecordBatch, MemoryReservation), Status>>(2);
        let (_done_tx, done_rx) = oneshot::channel::<()>();

        let mut guard = ConnCancelGuard::armed_with(
            slot.clone(),
            ih.clone(),
            1,
            cancelled.clone(),
            timed_out.clone(),
        );
        // Simulate worker finishing cleanly under `slot.lock()` BEFORE watchdog fires (and keep done_tx held
        // so the sleep branch MUST execute — worst-case simultaneous readiness race!)
        tx.send(Ok((
            RecordBatch::new_empty(Arc::new(Schema::empty())),
            MemoryReservation::empty(engine.memory_budget.clone()),
        )))
        .await
        .unwrap();
        {
            let mut sg = slot.lock().unwrap();
            completed_ok.store(true, Ordering::Release);
            sg.in_duckdb = false;
        }
        drop(tx);
        guard.spawn_deadline_watchdog_with_completion(
            Some(Instant::now() + Duration::from_millis(10)),
            done_rx,
            metrics,
            Some(completed_ok.clone()),
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
        guard.disarm();

        let mut stream = InterruptibleBatchStream {
            rx,
            terminal_err,
            completed_ok,
            cancelled,
            timed_out: timed_out.clone(),
            slot,
            interrupt_handle: ih,
            epoch: 1,
            finished: false,
            _shared_schema_res: None,
        };
        assert!(stream.next().await.unwrap().is_ok());
        assert!(
            stream.next().await.is_none(),
            "R3-P2-01 VIOLATED: late watchdog falsely turned cleanly completed stream into DEADLINE_EXCEEDED!"
        );
        assert!(!timed_out.load(Ordering::Acquire));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wave1_before_first_batch_and_reuse() {
        use crate::middleware::metrics::MetricsState;
        let engine = Arc::new(Engine::open(Default::default()).unwrap());
        for timeout in [false, true] {
            let (mut caller, ctx) = ConnCancelGuard::new_pending();
            let slot = caller.slot.clone();
            let (ready, entered) = oneshot::channel();
            let (resume, wait) = std::sync::mpsc::channel();
            let worker_engine = engine.clone();
            let worker = tokio::task::spawn_blocking(move || {
                let (raw, active) = ctx.open_guarded(&worker_engine).unwrap();
                let stmt = RawPreparedStmt::prepare(&raw, "SELECT sum(i) FROM range(100000000000) t(i)").unwrap();
                ready.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(3)).unwrap();
                // Force cancellation at the final boundary before the native call.
                let interrupted = match stmt.bind_and_execute_streaming_checked(&[], None, || Ok(())) {
                    Ok(mut rows) => rows.next().is_some_and(|r| r.is_err()),
                    Err(_) => true,
                };
                assert!(interrupted);
                drop(stmt);
                drop(active);
                raw
            });
            entered.await.unwrap();
            let (_done, rx) = oneshot::channel();
            if timeout {
                caller.spawn_deadline_watchdog(Some(Instant::now() + Duration::from_millis(15)), rx, MetricsState::new().metrics);
                resume.send(()).unwrap();
                tokio::time::timeout(Duration::from_secs(2), async {
                    while !caller.timed_out.load(Ordering::Acquire) { tokio::task::yield_now().await; }
                }).await.unwrap();
                caller.disarm();
                drop(caller);
            } else {
                drop(caller);
                resume.send(()).unwrap();
            }
            let raw = tokio::time::timeout(Duration::from_secs(3), worker).await.unwrap().unwrap();
            assert!(Arc::ptr_eq(&slot, &raw.exec_slot));
            assert_eq!(slot.lock().unwrap().epoch, 2);
            let stale = ConnCancelGuard::armed_with(slot.clone(), ExecInterruptHandle::Raw(raw.interrupt_handle()),
                1, Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
            let epoch = ConnCancelGuard::start_epoch(&slot);
            let active = ExecActiveDrop { slot: slot.clone(), epoch };
            assert_eq!(epoch, 3);
            drop(stale);
            let answer = crate::engine::readonly_exec::query_scalar_string_raw(&raw, "SELECT sum(i)::VARCHAR FROM range(10000000) t(i)").unwrap();
            assert_eq!(answer, "49999995000000");
            drop(active);
            assert_eq!(slot.lock().unwrap().epoch, 4);
        }
    }
}

#[cfg(test)]
mod wave1_standalone {
    use super::*;
    use crate::engine::EngineConfig;
    use crate::flight::transaction::TransactionManager;
    use crate::middleware::metrics::MetricsState;
    use futures::StreamExt;

    fn setup(config: EngineConfig) -> Executor {
        Executor::new(
            Arc::new(Engine::open(config).unwrap()),
            Arc::new(QueryGate::new(4, tokio_util::sync::CancellationToken::new())),
            MetricsState::new().metrics, None, None,
        )
    }

    async fn reader(executor: &Executor, name: &str, allowed: bool) {
        let sql = format!("SELECT * FROM main.{name}");
        let result = executor.execute_stream(&sql, ConnTarget::Pooled, &[], "user", None).await;
        if allowed {
            let (_, mut stream) = result.unwrap();
            assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1);
            assert!(stream.next().await.is_none());
        } else {
            assert_eq!(result.err().expect(&sql).code(), tonic::Code::PermissionDenied);
        }
    }

    #[tokio::test]
    async fn persisted_readonly() {
        let path = std::env::temp_dir().join(format!("{}.duckdb", uuid::Uuid::new_v4()));
        duckdb::Connection::open(&path).unwrap()
            .execute_batch("CREATE VIEW persisted AS SELECT 42; CREATE TABLE hidden (i INT)").unwrap();
        let executor = setup(EngineConfig {
            database_filename: path.to_string_lossy().into_owned(),
            readonly: true,
            ..Default::default()
        });
        reader(&executor, "persisted", true).await;
        reader(&executor, "hidden", false).await;
        drop(executor);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn local_ddl_and_transaction_visibility() {
        let executor = setup(EngineConfig {
            has_admin_password: true,
            init_sql: "CREATE VIEW original AS SELECT 1".into(),
            ..Default::default()
        });
        reader(&executor, "original", true).await;
        let txns = TransactionManager::new(60, executor.metrics.clone());
        for commit in [false, true] {
            let tid = txns.begin(executor.engine.clone(), "admin", "admin").await.unwrap();
            let lease = txns.get(&tid, "admin", "admin").unwrap();
            executor.execute_update("ALTER VIEW original RENAME TO renamed", ConnTarget::Txn(lease), &[], "admin", None).await.unwrap();
            reader(&executor, "original", true).await;
            reader(&executor, "renamed", false).await;
            txns.end(&tid, commit, "admin", "admin").await.unwrap();
            reader(&executor, "original", !commit).await;
            reader(&executor, "renamed", commit).await;
        }
        for sql in ["CREATE OR REPLACE VIEW ReNamed AS SELECT 2", "DROP VIEW renamed"] {
            executor.execute_update(sql, ConnTarget::Pooled, &[], "admin", None).await.unwrap();
            reader(&executor, "renamed", sql.starts_with("CREATE")).await;
        }
    }
}

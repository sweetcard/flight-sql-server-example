use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::sql::server::PeekableFlightDataStream;
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, CommandPreparedStatementQuery,
    CommandPreparedStatementUpdate, CommandStatementQuery, CommandStatementUpdate,
    DoPutPreparedStatementResult, TicketStatementQuery,
};
use arrow_flight::{
    Action, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, IpcMessage, SchemaAsIpc,
    Ticket,
};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::Schema;
use dashmap::DashMap;
use futures::{stream, StreamExt, TryStreamExt};
use prost::Message;
use tokio::sync::{watch, Semaphore};
use tonic::{Request, Response, Status};

use crate::engine::classify::{classify_sql, StatementKind};
use crate::engine::executor::{parse_grpc_timeout, ConnTarget, Executor};
use crate::engine::params::{
    estimate_expanded_param_bytes, estimate_ipc_slice_budget, next_ipc_slice_row_len,
    validate_schema_nesting_and_bytes,
};
use crate::engine::schema::hydrate_schema_for_flight;
use crate::engine::spool::{MemoryBudget, MemoryReservation, ReservedBatches};
use crate::error::FlightSqlError;
use crate::flight::metadata::DoGetStream;
use crate::flight::ticket::{HandleKind, SignedHandlePayload, TicketSigner};
use crate::flight::transaction::TransactionManager;
use crate::middleware::auth::AuthResult;
use crate::middleware::metrics::ServerMetrics;
use crate::middleware::metrics_layer::tonic_code_name;
use crate::run_mode::RunMode;

const MAX_PREPARED_STATEMENTS: usize = 10_000;
/// Maximum concurrent inbound DoPut parameter decodes (bounds pre-decode peak memory, FA-P1-04).
const MAX_CONCURRENT_PARAM_DECODES: usize = 16;
/// Maximum requests waiting for a parameter decode permit before immediate `RESOURCE_EXHAUSTED` (R3-P1-01).
const MAX_PARAM_DECODE_WAITERS: usize = 64;
/// Default absolute deadline (seconds) for an inbound DoPut parameter upload stream (R3-P1-01).
const DEFAULT_PARAM_UPLOAD_TIMEOUT_SECS: u64 = 60;
/// Maximum idle gap (seconds) between inbound FlightData frames during parameter upload (R3-P1-01).
const PARAM_UPLOAD_IDLE_TIMEOUT_SECS: u64 = 15;
/// Maximum total weighted memory for inbound bound parameter batches on a single RPC (FA-P1-04).
const MAX_PARAM_BATCH_BYTES: usize = 64 * 1024 * 1024;
/// Maximum number of parameter batches per DoPut RPC (FA-P1-04).
const MAX_PARAM_BATCHES: usize = 1_024;
/// Maximum total parameter rows per DoPut RPC (FA-P1-04).
const MAX_PARAM_ROWS: usize = 1_000_000;
/// Maximum total parameter cells (rows × cols) per DoPut RPC (FA-P1-04).
const MAX_PARAM_CELLS: usize = 10_000_000;
/// Maximum tracked one-shot write execution IDs in `WriteExecRegistry` (FA-P1-14).
const MAX_WRITE_EXEC_RECORDS: usize = 100_000;
/// TTL for `WriteExecRegistry` entries (exceeds max 3600s statement ticket TTL, FA-P1-14).
const WRITE_EXEC_TTL_SECS: u64 = 7_200;

/// RAII slot reservation guard for `PreparedStore`, acquired BEFORE async `prepare_statement`
/// on BOTH create and cross-pod rebuild paths and refunded on error/cancel (FA-P1-05).
struct PreparedSlotGuard {
    reserved: Arc<AtomicUsize>,
    armed: bool,
}

impl PreparedSlotGuard {
    fn try_acquire(reserved: Arc<AtomicUsize>, limit: usize) -> Result<Self, Status> {
        let mut cur = reserved.load(Ordering::Acquire);
        loop {
            if cur >= limit {
                return Err(Status::from(FlightSqlError::ResourceExhausted(
                    "Too many prepared statements".to_string(),
                )));
            }
            match reserved.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(Self {
                        reserved,
                        armed: true,
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PreparedSlotGuard {
    fn drop(&mut self) {
        if self.armed {
            self.reserved.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

type RebuildOutcome = Option<Result<(), String>>;

/// RAII leader guard for coalescing concurrent cross-pod rebuilds of the same prepared handle ID.
/// Uses a stateful `watch::Sender` (subscribed INSIDE the DashMap shard lock) so followers can
/// NEVER suffer a lost wakeup even if the leader completes 1ns after subscribe (closes FA-P1-05).
struct RebuildLeaderGuard {
    map: Arc<DashMap<[u8; 16], watch::Sender<RebuildOutcome>>>,
    id: [u8; 16],
    tx: watch::Sender<RebuildOutcome>,
    completed: bool,
}

impl RebuildLeaderGuard {
    fn finish(mut self, outcome: Result<(), String>) {
        self.completed = true;
        self.map.remove(&self.id);
        let _ = self.tx.send(Some(outcome));
    }
}

impl Drop for RebuildLeaderGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.map.remove(&self.id);
            let _ = self
                .tx
                .send(Some(Err("Prepared statement rebuild leader cancelled".to_string())));
        }
    }
}

/// Validate Arrow schema nesting depth and compute metadata footprint (SQL text + recursive
/// Arrow schema fields/metadata + overhead) charged to `MemoryBudget` for each cached
/// `PreparedEntry` (fail-closed, zero silent fallback — closes FA-P1-04/05).
fn estimate_prepared_meta_bytes(sql: &str, schema: &Schema) -> Result<usize, Status> {
    let schema_bytes =
        validate_schema_nesting_and_bytes(schema).map_err(Status::invalid_argument)?;
    Ok(sql.len().saturating_add(schema_bytes).saturating_add(256))
}

pub struct PreparedEntry {
    pub sql: String,
    pub dataset_schema: Arc<Schema>,
    pub has_params: bool,
    pub is_write: bool,
    /// Shared parameter batches coupled tightly to their `MemoryReservation` (FA-P1-04):
    /// rebinding, Close, or TTL eviction cannot release the budget while any worker holds an `Arc`.
    pub bound_params: Option<Arc<ReservedBatches>>,
    /// RAII memory reservation for SQL text + Arrow schema metadata against global `MemoryBudget` (FA-P1-05).
    #[allow(dead_code)]
    pub meta_reservation: MemoryReservation,
    /// Unique 128-bit binding ID set on every `DoPutPreparedStatementQuery` (closes FA-P1-02).
    pub bind_id: Option<[u8; 16]>,
    pub transaction_id: Option<Vec<u8>>,
    pub spooled_key: Option<Vec<u8>>,
    pub owner_sub: String,
    pub owner_role: String,
    pub last_used: Instant,
}

/// Manages server-local prepared statement state with:
/// - atomic slot reservation before async prepare across BOTH create & cross-pod rebuild (FA-P1-05),
/// - unified `MemoryBudget` accounting for both SQL/schema metadata AND bound parameters (FA-P1-04/05),
/// - lost-wakeup-free stateful `watch` coalescing for concurrent cross-pod rebuilds (FA-P1-05),
/// - bounded concurrent parameter decode semaphore (FA-P1-04),
/// - shard-atomic conditional TTL eviction preventing concurrent rebind eviction races (FA-P2-10).
pub struct PreparedStore {
    entries: DashMap<[u8; 16], PreparedEntry>,
    reserved_slots: Arc<AtomicUsize>,
    in_flight_rebuilds: Arc<DashMap<[u8; 16], watch::Sender<RebuildOutcome>>>,
    param_decode_sem: Arc<Semaphore>,
    param_decode_waiters: Arc<AtomicUsize>,
    memory_budget: Arc<MemoryBudget>,
    max_entries: usize,
    ttl_secs: u64,
    metrics: ServerMetrics,
}

impl PreparedStore {
    pub fn new(ttl_secs: u64, memory_budget: Arc<MemoryBudget>, metrics: ServerMetrics) -> Self {
        Self::with_max_entries(ttl_secs, MAX_PREPARED_STATEMENTS, memory_budget, metrics)
    }

    pub fn with_max_entries(
        ttl_secs: u64,
        max_entries: usize,
        memory_budget: Arc<MemoryBudget>,
        metrics: ServerMetrics,
    ) -> Self {
        Self {
            entries: DashMap::new(),
            reserved_slots: Arc::new(AtomicUsize::new(0)),
            in_flight_rebuilds: Arc::new(DashMap::new()),
            param_decode_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_PARAM_DECODES)),
            param_decode_waiters: Arc::new(AtomicUsize::new(0)),
            memory_budget,
            max_entries: max_entries.max(1),
            ttl_secs: ttl_secs.max(1),
            metrics,
        }
    }

    pub fn ttl_secs(&self) -> u64 {
        self.ttl_secs
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub fn reserved_slots(&self) -> usize {
        self.reserved_slots.load(Ordering::Acquire)
    }

    fn try_reserve_slot(&self) -> Result<PreparedSlotGuard, Status> {
        PreparedSlotGuard::try_acquire(self.reserved_slots.clone(), self.max_entries)
    }

    fn insert_reserved(&self, id: [u8; 16], entry: PreparedEntry, mut slot: PreparedSlotGuard) {
        if self.entries.insert(id, entry).is_some() {
            // Replaced an existing entry: keep `reserved_slots` equal to active entries + guards
            slot.disarm();
            self.reserved_slots.fetch_sub(1, Ordering::AcqRel);
        } else {
            slot.disarm();
            self.metrics.prepared_statements_active.inc();
        }
    }

    pub fn remove(&self, id: &[u8; 16]) -> Option<PreparedEntry> {
        let removed = self.entries.remove(id).map(|(_, v)| v);
        if removed.is_some() {
            self.reserved_slots.fetch_sub(1, Ordering::AcqRel);
            self.metrics.prepared_statements_active.dec();
        }
        removed
    }

    pub fn get_mut(
        &self,
        id: &[u8; 16],
    ) -> Option<dashmap::mapref::one::RefMut<'_, [u8; 16], PreparedEntry>> {
        let mut entry = self.entries.get_mut(id)?;
        entry.last_used = Instant::now();
        Some(entry)
    }

    /// Shard-atomic conditional TTL cleanup (FA-P2-10): re-verifies expiration under the DashMap
    /// shard write lock so a concurrently rebound/accessed entry is NEVER evicted!
    pub fn cleanup_expired(&self) -> usize {
        let now = Instant::now();
        let candidates: Vec<[u8; 16]> = self
            .entries
            .iter()
            .filter(|e| now.duration_since(e.value().last_used).as_secs() >= self.ttl_secs)
            .map(|e| *e.key())
            .collect();
        let mut removed = 0usize;
        for id in candidates {
            let check_now = Instant::now();
            if self
                .entries
                .remove_if(&id, |_, entry| {
                    check_now.duration_since(entry.last_used).as_secs() >= self.ttl_secs
                })
                .is_some()
            {
                self.reserved_slots.fetch_sub(1, Ordering::AcqRel);
                self.metrics.prepared_statements_active.dec();
                removed += 1;
            }
        }
        removed
    }

    /// Coordinate concurrent cross-pod rebuilds for the same `id` using a stateful `watch` channel
    /// subscribed INSIDE the DashMap shard lock so followers can NEVER miss a wakeup (FA-P1-05).
    fn begin_or_wait_rebuild(
        &self,
        id: [u8; 16],
    ) -> Result<RebuildLeaderGuard, watch::Receiver<RebuildOutcome>> {
        use dashmap::mapref::entry::Entry;
        match self.in_flight_rebuilds.entry(id) {
            Entry::Occupied(o) => Err(o.get().subscribe()),
            Entry::Vacant(v) => {
                let (tx, _rx) = watch::channel(None);
                v.insert(tx.clone());
                Ok(RebuildLeaderGuard {
                    map: self.in_flight_rebuilds.clone(),
                    id,
                    tx,
                    completed: false,
                })
            }
        }
    }
}

struct WriteExecRecord {
    owner_sub: String,
    owner_role: String,
    created_at: Instant,
    seq: u64,
}

/// RAII rollback guard for `WriteExecRegistry::register_pending`: automatically removes the
/// `Pending` record and refunds the atomic slot if ticket signing fails, and ONLY indexes the
/// TTL entry inside `commit()` AFTER signing succeeds (closes R2-P2-02).
struct WriteExecRegGuard<'a> {
    registry: &'a WriteExecRegistry,
    exec_id: [u8; 16],
    created_at: Instant,
    seq: u64,
    committed: bool,
}

impl<'a> WriteExecRegGuard<'a> {
    fn commit(mut self) {
        self.committed = true;
        if let Ok(mut idx) = self.registry.expiry_index.lock() {
            idx.insert((self.created_at, self.seq, self.exec_id));
        }
    }
}

impl Drop for WriteExecRegGuard<'_> {
    fn drop(&mut self) {
        if !self.committed && self.registry.records.remove(&self.exec_id).is_some() {
            self.registry.active_count.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// At-most-once execution registry for unclaimed one-shot Flight SQL query tickets (closes FA-P1-14,
/// R3-P1-02, and R2-P2-02).
/// - Tracks ONLY unclaimed pending tickets; `claim_once` atomically removes the pending record inside
///   the DashMap shard write lock, refunds `active_count`, AND immediately removes the exact
///   `(created_at, seq, exec_id)` key from the ordered `BTreeSet` expiry index in O(log N) so an
///   unconsumed head can NEVER pin subsequent claimed entries in memory!
/// - Background `cleanup_expired` evicts expired entries in bounded lock-releasing batches of 256.
pub struct WriteExecRegistry {
    records: DashMap<[u8; 16], WriteExecRecord>,
    expiry_index: Mutex<BTreeSet<(Instant, u64, [u8; 16])>>,
    seq_counter: AtomicU64,
    active_count: AtomicUsize,
    max_entries: usize,
    ttl: Duration,
}

impl WriteExecRegistry {
    pub fn new() -> Self {
        Self::with_limits(MAX_WRITE_EXEC_RECORDS, Duration::from_secs(WRITE_EXEC_TTL_SECS))
    }

    pub fn with_limits(max_entries: usize, ttl: Duration) -> Self {
        Self {
            records: DashMap::new(),
            expiry_index: Mutex::new(BTreeSet::new()),
            seq_counter: AtomicU64::new(1),
            active_count: AtomicUsize::new(0),
            max_entries: max_entries.max(1),
            ttl,
        }
    }

    #[cfg(test)]
    pub fn active_len(&self) -> usize {
        self.active_count.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn queue_len(&self) -> usize {
        self.expiry_index
            .lock()
            .map(|q| q.len())
            .unwrap_or(0)
    }

    /// Incrementally pop up to `max_scan` expired entries from the ordered `BTreeSet` expiry index,
    /// releasing `expiry_index` BEFORE touching DashMap shards (zero nested locks, O(k log N), R2-P2-02).
    fn evict_expired_incremental(&self, max_scan: usize) -> usize {
        let now = Instant::now();
        let mut popped: Vec<[u8; 16]> = Vec::new();
        {
            let mut idx = self.expiry_index.lock().unwrap_or_else(|e| e.into_inner());
            while popped.len() < max_scan {
                match idx.first() {
                    Some(&(ts, _, _)) if now.duration_since(ts) >= self.ttl => {
                        if let Some((_, _, id)) = idx.pop_first() {
                            popped.push(id);
                        }
                    }
                    _ => break,
                }
            }
        }
        let mut removed = 0usize;
        for id in popped {
            if self
                .records
                .remove_if(&id, |_, rec| now.duration_since(rec.created_at) >= self.ttl)
                .is_some()
            {
                self.active_count.fetch_sub(1, Ordering::AcqRel);
                removed += 1;
            }
        }
        removed
    }

    fn try_reserve_slot(&self) -> Result<(), Status> {
        let mut cur = self.active_count.load(Ordering::Acquire);
        loop {
            if cur >= self.max_entries {
                if self.evict_expired_incremental(64) > 0 {
                    cur = self.active_count.load(Ordering::Acquire);
                    continue;
                }
                return Err(Status::resource_exhausted(
                    "Too many pending write query tickets; retry later",
                ));
            }
            match self.active_count.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn register_pending_guard(
        &self,
        exec_id: [u8; 16],
        owner_sub: &str,
        owner_role: &str,
    ) -> Result<WriteExecRegGuard<'_>, Status> {
        let _ = self.evict_expired_incremental(4);
        self.try_reserve_slot()?;
        let now = Instant::now();
        let seq = self.seq_counter.fetch_add(1, Ordering::Relaxed);
        let replaced = self.records.insert(
            exec_id,
            WriteExecRecord {
                owner_sub: owner_sub.to_string(),
                owner_role: owner_role.to_string(),
                created_at: now,
                seq,
            },
        );
        if let Some(old_rec) = replaced {
            self.active_count.fetch_sub(1, Ordering::AcqRel);
            if let Ok(mut idx) = self.expiry_index.lock() {
                idx.remove(&(old_rec.created_at, old_rec.seq, exec_id));
            }
        }
        Ok(WriteExecRegGuard {
            registry: self,
            exec_id,
            created_at: now,
            seq,
            committed: false,
        })
    }

    /// Atomically claim and remove a pending one-shot write execution ID under the DashMap shard
    /// write lock (closes FA-P1-14, R3-P1-02, and R2-P2-02). Immediately refunds `active_count`
    /// AND deletes its exact key from `expiry_index` after releasing the shard lock!
    pub fn claim_once(
        &self,
        exec_id: &[u8; 16],
        req_sub: &str,
        req_role: &str,
    ) -> Result<(), Status> {
        use dashmap::mapref::entry::Entry;
        let removed_key = match self.records.entry(*exec_id) {
            Entry::Vacant(_) => {
                return Err(Status::failed_precondition(
                    "Write query ticket has already been executed, expired, or originated on another replica; replay rejected",
                ));
            }
            Entry::Occupied(occ) => {
                if occ.get().owner_sub != req_sub || occ.get().owner_role != req_role {
                    return Err(Status::permission_denied(
                        "Write query ticket does not belong to current authenticated caller",
                    ));
                }
                let created_at = occ.get().created_at;
                let seq = occ.get().seq;
                let expired = Instant::now().duration_since(created_at) >= self.ttl;
                occ.remove();
                self.active_count.fetch_sub(1, Ordering::AcqRel);
                (created_at, seq, expired)
            }
        };
        // Remove exact `(created_at, seq, exec_id)` AFTER releasing DashMap shard lock (zero nested locks!)
        if let Ok(mut idx) = self.expiry_index.lock() {
            idx.remove(&(removed_key.0, removed_key.1, *exec_id));
        }
        if removed_key.2 {
            return Err(Status::failed_precondition(
                "Write query ticket has expired; replay rejected",
            ));
        }
        Ok(())
    }

    /// Evict expired pending records in bounded lock-releasing batches of 256 (closes R2-P2-02).
    pub fn cleanup_expired(&self) -> usize {
        const BATCH_LIMIT: usize = 256;
        let mut total = 0usize;
        loop {
            let removed = self.evict_expired_incremental(BATCH_LIMIT);
            total = total.saturating_add(removed);
            if removed < BATCH_LIMIT {
                break;
            }
        }
        total
    }
}

pub fn extract_auth<T>(req: &Request<T>) -> (String, String) {
    match req.extensions().get::<AuthResult>() {
        Some(a) => (a.username.clone(), a.role.clone()),
        None => ("anonymous".to_string(), "user".to_string()),
    }
}

/// Centralized P0-02 authorization check for every signed handle / ticket.
/// Verifies handle kind, caller subject (`sub`), and caller `role` BEFORE any local store,
/// spool, transaction, or SQL execution access. Never elevates caller privileges from ticket payload.
fn authorize_handle(
    payload: &SignedHandlePayload,
    req_sub: &str,
    req_role: &str,
    expected_kind: HandleKind,
) -> Result<(), Status> {
    if payload.kind != expected_kind {
        return Err(Status::invalid_argument("Invalid handle kind for RPC"));
    }
    if payload.sub != req_sub || payload.role != req_role {
        return Err(Status::permission_denied(
            "Handle does not belong to current authenticated caller",
        ));
    }
    Ok(())
}

pub fn schema_to_ipc_bytes(schema: &Schema) -> Result<bytes::Bytes, Status> {
    let options = IpcWriteOptions::default();
    let IpcMessage(bytes) = SchemaAsIpc::new(schema, &options)
        .try_into()
        .map_err(|e: arrow::error::ArrowError| Status::internal(format!("Schema IPC encode: {e}")))?;
    Ok(bytes.into())
}

/// Final outer `DoGet` stream wrapper enforcing:
/// 1. Immediate release of `active_res` (`MemoryReservation`) on completion, error, or early client drop;
/// 2. Exactly-once canonical UPPER_SNAKE gRPC status recording (`OK`, `DEADLINE_EXCEEDED`,
///    `RESOURCE_EXHAUSTED`, `INTERNAL`, `CANCELLED`, etc.) across upstream engine errors, IPC
///    encoding budget rejections, AND `FlightDataEncoder`'s own internal failures (closes FA-P2-06).
struct GuardedDoGetStream<S> {
    inner: std::pin::Pin<Box<S>>,
    active_res: Arc<Mutex<Option<MemoryReservation>>>,
    extra_res: Option<Arc<Mutex<Option<MemoryReservation>>>>,
    /// Reservation for the transient FlatBufferBuilder + queued Frame 0 IPC Schema `FlightData`
    /// message (`3 * schema_bytes`); dropped as soon as Frame 0 is yielded (or on error/EOF/drop).
    schema_frame_res: Option<MemoryReservation>,
    /// Reservation for the resident converted `Schema` held inside `FlightDataEncoder::schema`
    /// (`arrow-flight/encode.rs:354`, `1 * schema_bytes`) for the ENTIRE stream lifetime until
    /// terminal EOF/error/drop (closes FA-P1-04 schema multi-copy peak & residency!).
    schema_resident_res: Option<MemoryReservation>,
    metrics: ServerMetrics,
    start: Instant,
    recorded_terminal: bool,
}

impl<S> GuardedDoGetStream<S> {
    fn new(
        inner: S,
        active_res: Arc<Mutex<Option<MemoryReservation>>>,
        extra_res: Option<Arc<Mutex<Option<MemoryReservation>>>>,
        schema_frame_res: Option<MemoryReservation>,
        schema_resident_res: Option<MemoryReservation>,
        metrics: ServerMetrics,
    ) -> Self {
        Self {
            inner: Box::pin(inner),
            active_res,
            extra_res,
            schema_frame_res,
            schema_resident_res,
            metrics,
            start: Instant::now(),
            recorded_terminal: false,
        }
    }

    fn release_all_reservations(&mut self) {
        self.schema_frame_res = None;
        self.schema_resident_res = None;
        if let Ok(mut g) = self.active_res.lock() {
            *g = None;
        }
        if let Some(ref extra) = self.extra_res {
            if let Ok(mut g) = extra.lock() {
                *g = None;
            }
        }
    }

    fn record_terminal_once(&mut self, code_name: &'static str, is_error: bool) {
        if !self.recorded_terminal {
            self.recorded_terminal = true;
            self.release_all_reservations();
            self.metrics
                .record_request("DoGet", code_name, self.start.elapsed().as_secs_f64());
            if is_error {
                self.metrics.record_error(code_name);
            }
        }
    }
}

impl<S> futures::Stream for GuardedDoGetStream<S>
where
    S: futures::Stream<Item = Result<FlightData, Status>> + Send,
{
    type Item = Result<FlightData, Status>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(fd))) => {
                // First yielded frame is the enqueued IPC Schema message; release its transient
                // FlatBuffer + frame-0 reservation immediately upon delivery while retaining
                // `schema_resident_res` for `FlightDataEncoder::schema` until stream termination!
                if self.schema_frame_res.is_some() {
                    self.schema_frame_res = None;
                }
                Poll::Ready(Some(Ok(fd)))
            }
            Poll::Ready(Some(Err(st))) => {
                let code_name = tonic_code_name(st.code());
                self.record_terminal_once(code_name, st.code() != tonic::Code::Ok);
                Poll::Ready(Some(Err(st)))
            }
            Poll::Ready(None) => {
                self.record_terminal_once("OK", false);
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S> Drop for GuardedDoGetStream<S> {
    fn drop(&mut self) {
        if !self.recorded_terminal {
            self.record_terminal_once("CANCELLED", true);
        } else {
            self.release_all_reservations();
        }
    }
}

fn single_error_doget_stream(status: Status, metrics: ServerMetrics) -> DoGetStream {
    let empty_holder = Arc::new(Mutex::new(None));
    Box::pin(GuardedDoGetStream::new(
        stream::once(async move { Err(status) }),
        empty_holder,
        None,
        None,
        None,
        metrics,
    ))
}

/// Reserve transient multi-copy Schema IPC encoding peak (`4 * schema_bytes`: hydrated `Schema`
/// clone `1S` + `FlatBufferBuilder` growth `2S` + `finished_data().to_vec()` `1S`) before running
/// `hydrate_schema_for_flight` + `SchemaAsIpc` / `FlightInfo::try_with_schema` (closes FA-P1-04).
fn reserve_schema_ipc_encode_peak(
    memory_budget: &Arc<MemoryBudget>,
    schema: &Schema,
) -> Result<MemoryReservation, Status> {
    let schema_bytes = validate_schema_nesting_and_bytes(schema)
        .map_err(Status::invalid_argument)?
        .max(64);
    let peak_bytes = schema_bytes
        .checked_mul(4)
        .ok_or_else(|| Status::resource_exhausted("Arrow schema IPC peak reservation overflow"))?;
    memory_budget
        .try_reserve(peak_bytes)
        .map_err(Status::resource_exhausted)
}

/// Reserve BOTH resident (`1S`, held until stream termination for `FlightDataEncoder::schema`)
/// AND transient (`3S`, dropped upon Frame 0 delivery for `FlatBufferBuilder` + queued Frame 0)
/// Schema reservations BEFORE `FlightDataEncoderBuilder::build(...)` (total `4S`, closes FA-P1-04).
fn reserve_stream_schema_pair(
    memory_budget: &Arc<MemoryBudget>,
    schema: &Schema,
) -> Result<(MemoryReservation, MemoryReservation), Status> {
    let schema_bytes = validate_schema_nesting_and_bytes(schema)
        .map_err(Status::invalid_argument)?
        .max(64);
    let frame_bytes = schema_bytes
        .checked_mul(3)
        .ok_or_else(|| Status::resource_exhausted("Arrow stream schema frame reservation overflow"))?;
    let resident_res = memory_budget
        .try_reserve(schema_bytes)
        .map_err(Status::resource_exhausted)?;
    let frame_res = memory_budget
        .try_reserve(frame_bytes)
        .map_err(Status::resource_exhausted)?;
    Ok((frame_res, resident_res))
}

/// Maximum target hydrated byte size per pre-sliced `FlightData` frame (512 KiB).
/// Pre-slicing BEFORE `FlightDataEncoder` (combined with `.with_max_flight_data_size(usize::MAX)`)
/// guarantees:
/// 1. Skewed batches (e.g., 128 x 64 KiB rows + 1920 x 1 B rows) are split by hydrated byte
///    footprint rather than equal row count;
/// 2. `FlightDataEncoder` emits AT MOST ONE `FlightData` frame per yielded slice with
///    `set_reserve_scratch(false)`, eliminating multi-frame scratch capacity amplification;
/// 3. Even with worst-case 2x `Vec` capacity doubling + hydrated coexistence (`~3x` slice size),
///    multi-row batches stream comfortably within `memory_budget`, while irreducible oversized
///    single rows (e.g., 1-row nullable 80k ENUM List, 110k non-zero-offset List slice, 120x4095B
///    List, or `Dictionary<UInt8, List<Int32>>` `take_list` average pre-allocation) fail closed
///    with `RESOURCE_EXHAUSTED` BEFORE hydration/IPC allocation runs (closes FA-P1-04!).
const MAX_IPC_SLICE_TARGET_BYTES: usize = 512 * 1024;

#[inline]
fn ipc_slice_target_bytes(memory_budget: &MemoryBudget) -> usize {
    (memory_budget.max_bytes() / 5).clamp(16 * 1024, MAX_IPC_SLICE_TARGET_BYTES)
}

/// Encode streaming `(RecordBatch, MemoryReservation)` pairs while keeping:
/// 1. The initial IPC `Schema` frame reserved BEFORE `FlightDataEncoderBuilder::build(...)`;
/// 2. Each batch pre-sliced by hydrated byte budget (`next_ipc_slice_row_len`) and encoded one
///    single-frame slice at a time (`with_max_flight_data_size(usize::MAX)`), reserving exact
///    hydrated + nullable `take` scratch + IPC buffer peak (`estimate_ipc_slice_budget`) BEFORE
///    hydration and releasing each slice's reservation before encoding the next (closes FA-P1-04,
///    R4-P2-01, and FA-P2-06!).
fn encode_reserved_result_stream(
    schema: Arc<Schema>,
    batch_stream: std::pin::Pin<
        Box<dyn futures::Stream<Item = Result<(RecordBatch, MemoryReservation), Status>> + Send>,
    >,
    memory_budget: Arc<MemoryBudget>,
    metrics: ServerMetrics,
) -> DoGetStream {
    let (schema_frame_res, schema_resident_res) =
        match reserve_stream_schema_pair(&memory_budget, schema.as_ref()) {
            Ok(pair) => pair,
            Err(st) => {
                drop(batch_stream);
                return single_error_doget_stream(st, metrics);
            }
        };

    let target_slice_bytes = ipc_slice_target_bytes(&memory_budget);
    let active_res: Arc<Mutex<Option<MemoryReservation>>> = Arc::new(Mutex::new(None));
    let holder_for_feed = active_res.clone();

    type StreamUnfoldState = (
        std::pin::Pin<
            Box<
                dyn futures::Stream<Item = Result<(RecordBatch, MemoryReservation), Status>> + Send,
            >,
        >,
        Option<(RecordBatch, MemoryReservation, usize)>,
    );

    let flight_stream = stream::unfold(
        (batch_stream, None) as StreamUnfoldState,
        move |(mut s, mut current)| {
            let holder = holder_for_feed.clone();
            let budget = memory_budget.clone();
            async move {
                // R4-P2-01 + FA-P1-04: FlightDataEncoder only polls the next slice AFTER draining
                // the single FlightData frame of the previous slice — release the prior slice's
                // reservation FIRST so adjacent slices never overlap in MemoryBudget!
                if let Ok(mut g) = holder.lock() {
                    *g = None;
                }
                loop {
                    if current.is_none() {
                        match s.next().await {
                            Some(Ok((batch, res))) => {
                                if batch.num_rows() == 0 {
                                    drop(res);
                                    continue;
                                }
                                current = Some((batch, res, 0));
                            }
                            Some(Err(st)) => {
                                return Some((Err(FlightError::Tonic(Box::new(st))), (s, None)));
                            }
                            None => return None,
                        }
                    }

                    let (batch, mut batch_res, row_offset) = current.take().unwrap();
                    let slice_len =
                        match next_ipc_slice_row_len(&batch, row_offset, target_slice_bytes) {
                            Ok(n) if n > 0 => n,
                            Ok(_) => {
                                drop(batch_res);
                                continue;
                            }
                            Err(msg) => {
                                drop(batch_res);
                                return Some((
                                    Err(FlightError::Tonic(Box::new(Status::resource_exhausted(
                                        msg,
                                    )))),
                                    (s, None),
                                ));
                            }
                        };
                    let slice = batch.slice(row_offset, slice_len);
                    let next_offset = row_offset + slice_len;
                    let is_last_slice = next_offset >= batch.num_rows();

                    let slice_budget = match estimate_ipc_slice_budget(&slice) {
                        Ok(b) => b,
                        Err(msg) => {
                            drop(batch_res);
                            return Some((
                                Err(FlightError::Tonic(Box::new(Status::resource_exhausted(msg)))),
                                (s, None),
                            ));
                        }
                    };
                    match budget.try_reserve(slice_budget.ipc_peak_bytes) {
                        Ok(enc_res) => {
                            let next_current = if is_last_slice {
                                batch_res.absorb(enc_res);
                                if let Ok(mut g) = holder.lock() {
                                    *g = Some(batch_res);
                                }
                                None
                            } else {
                                if let Ok(mut g) = holder.lock() {
                                    *g = Some(enc_res);
                                }
                                Some((batch, batch_res, next_offset))
                            };
                            return Some((Ok(slice), (s, next_current)));
                        }
                        Err(msg) => {
                            drop(batch_res);
                            return Some((
                                Err(FlightError::Tonic(Box::new(Status::resource_exhausted(msg)))),
                                (s, None),
                            ));
                        }
                    }
                }
            }
        },
    );

    let encoder = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .with_max_flight_data_size(usize::MAX)
        .build(flight_stream)
        .map_err(Status::from);

    Box::pin(GuardedDoGetStream::new(
        encoder,
        active_res,
        None,
        Some(schema_frame_res),
        Some(schema_resident_res),
        metrics,
    ))
}

/// Encode pre-collected spooled / metadata batches while reserving:
/// 1. The initial IPC `Schema` frame BEFORE `FlightDataEncoderBuilder::build(...)`;
/// 2. BOTH the input `MemoryReservation` AND per-slice hydrated + nullable `take` scratch + IPC
///    output reservation (`estimate_ipc_slice_budget`), pre-sliced by hydrated byte budget and
///    encoded one single-frame slice at a time (`with_max_flight_data_size(usize::MAX)`), dropping
///    each previous slice's reservation before encoding the next and recording final stream status
///    once via `GuardedDoGetStream` (closes FA-P1-04, R4-P2-01, and FA-P2-06!).
pub(crate) fn encode_vec_batches_reserved(
    schema: Arc<Schema>,
    batches: Vec<RecordBatch>,
    reservation: MemoryReservation,
    memory_budget: Arc<MemoryBudget>,
    metrics: ServerMetrics,
) -> DoGetStream {
    let (schema_frame_res, schema_resident_res) =
        match reserve_stream_schema_pair(&memory_budget, schema.as_ref()) {
            Ok(pair) => pair,
            Err(st) => {
                drop(reservation);
                return single_error_doget_stream(st, metrics);
            }
        };

    let target_slice_bytes = ipc_slice_target_bytes(&memory_budget);
    let active_enc_res: Arc<Mutex<Option<MemoryReservation>>> = Arc::new(Mutex::new(None));
    let input_res_holder: Arc<Mutex<Option<MemoryReservation>>> =
        Arc::new(Mutex::new(Some(reservation)));
    let holder_for_feed = active_enc_res.clone();
    let input_for_feed = input_res_holder.clone();

    let s = stream::unfold(
        (batches.into_iter(), None::<(RecordBatch, usize)>),
        move |(mut iter, mut current)| {
            let holder = holder_for_feed.clone();
            let input_holder = input_for_feed.clone();
            let budget = memory_budget.clone();
            async move {
                // Release prior slice's IPC output buffer reservation before encoding next slice
                if let Ok(mut g) = holder.lock() {
                    *g = None;
                }
                loop {
                    if current.is_none() {
                        match iter.next() {
                            Some(batch) => {
                                if batch.num_rows() == 0 {
                                    continue;
                                }
                                current = Some((batch, 0));
                            }
                            None => {
                                if let Ok(mut g) = input_holder.lock() {
                                    *g = None;
                                }
                                return None;
                            }
                        }
                    }

                    let (batch, row_offset) = current.take().unwrap();
                    let slice_len =
                        match next_ipc_slice_row_len(&batch, row_offset, target_slice_bytes) {
                            Ok(n) if n > 0 => n,
                            Ok(_) => continue,
                            Err(msg) => {
                                if let Ok(mut g) = input_holder.lock() {
                                    *g = None;
                                }
                                return Some((
                                    Err(FlightError::Tonic(Box::new(Status::resource_exhausted(
                                        msg,
                                    )))),
                                    (iter, None),
                                ));
                            }
                        };
                    let slice = batch.slice(row_offset, slice_len);
                    let next_offset = row_offset + slice_len;
                    let next_current = if next_offset >= batch.num_rows() {
                        None
                    } else {
                        Some((batch, next_offset))
                    };

                    let slice_budget = match estimate_ipc_slice_budget(&slice) {
                        Ok(b) => b,
                        Err(msg) => {
                            if let Ok(mut g) = input_holder.lock() {
                                *g = None;
                            }
                            return Some((
                                Err(FlightError::Tonic(Box::new(Status::resource_exhausted(msg)))),
                                (iter, None),
                            ));
                        }
                    };
                    match budget.try_reserve(slice_budget.ipc_peak_bytes) {
                        Ok(enc_res) => {
                            if let Ok(mut g) = holder.lock() {
                                *g = Some(enc_res);
                            }
                            return Some((Ok(slice), (iter, next_current)));
                        }
                        Err(msg) => {
                            if let Ok(mut g) = input_holder.lock() {
                                *g = None;
                            }
                            return Some((
                                Err(FlightError::Tonic(Box::new(Status::resource_exhausted(msg)))),
                                (iter, None),
                            ));
                        }
                    }
                }
            }
        },
    );
    let encoder = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .with_max_flight_data_size(usize::MAX)
        .build(s)
        .map_err(Status::from);
    Box::pin(GuardedDoGetStream::new(
        encoder,
        active_enc_res,
        Some(input_res_holder),
        Some(schema_frame_res),
        Some(schema_resident_res),
        metrics,
    ))
}

/// RAII guard for bounded waiters queued on `param_decode_sem` (closes R3-P1-01).
struct ParamWaiterGuard {
    waiters: Arc<AtomicUsize>,
}

impl ParamWaiterGuard {
    fn try_enter(waiters: Arc<AtomicUsize>, max_waiters: usize) -> Result<Self, Status> {
        let mut cur = waiters.load(Ordering::Acquire);
        loop {
            if cur >= max_waiters {
                return Err(Status::resource_exhausted(
                    "Too many concurrent parameter uploads queued; please retry later",
                ));
            }
            match waiters.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Ok(Self { waiters }),
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for ParamWaiterGuard {
    fn drop(&mut self) {
        self.waiters.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Decode inbound parameter batches with:
/// - bounded waiter queue (`param_decode_waiters`) + bounded concurrency semaphore (`param_decode_sem`),
/// - shared absolute deadline (`total_deadline`) across BOTH semaphore wait AND frame reads, PLUS
///   bounded per-frame idle timeout (`idle_timeout`) so paused/slow uploads can NEVER stall the pod (R3-P1-01),
/// - PRE-DECODE raw Flight IPC frame byte accounting (including `flight_descriptor`) against
///   `MemoryBudget` & `MAX_PARAM_BATCH_BYTES` BEFORE Arrow allocates decoded/dictionary buffers,
/// - POST-DECODE schema nesting validation (`<= 32`), schema metadata + weighted expansion reservation
///   coupled into an immutable `Arc<ReservedBatches>` (closes FA-P1-04).
async fn collect_flight_data_batches(
    request: Request<PeekableFlightDataStream>,
    param_decode_sem: Arc<Semaphore>,
    param_decode_waiters: Arc<AtomicUsize>,
    memory_budget: Arc<MemoryBudget>,
    total_deadline: Instant,
) -> Result<Arc<ReservedBatches>, Status> {
    collect_flight_data_batches_from_stream(
        request.into_inner(),
        param_decode_sem,
        param_decode_waiters,
        MAX_PARAM_DECODE_WAITERS,
        memory_budget,
        total_deadline,
        Duration::from_secs(PARAM_UPLOAD_IDLE_TIMEOUT_SECS),
    )
    .await
}

async fn collect_flight_data_batches_from_stream<S>(
    raw_stream: S,
    param_decode_sem: Arc<Semaphore>,
    param_decode_waiters: Arc<AtomicUsize>,
    max_waiters: usize,
    memory_budget: Arc<MemoryBudget>,
    total_deadline: Instant,
    idle_timeout: Duration,
) -> Result<Arc<ReservedBatches>, Status>
where
    S: futures::Stream<Item = Result<FlightData, Status>> + Send + Unpin + 'static,
{
    let _decode_permit = {
        let _waiter = ParamWaiterGuard::try_enter(param_decode_waiters, max_waiters)?;
        let rem = total_deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(Status::deadline_exceeded(
                "Parameter upload deadline expired while waiting for decode permit",
            ));
        }
        match tokio::time::timeout(rem, param_decode_sem.acquire_owned()).await {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) => {
                return Err(Status::unavailable(
                    "Server parameter decode semaphore closed",
                ))
            }
            Err(_) => {
                return Err(Status::deadline_exceeded(
                    "Parameter upload timed out while waiting for decode permit",
                ))
            }
        }
    };

    let wire_budget = memory_budget.clone();
    let wire_res = Arc::new(Mutex::new(MemoryReservation::empty(wire_budget)));
    let wire_total = Arc::new(AtomicUsize::new(0));
    let wire_res_stream = wire_res.clone();
    let wire_total_stream = wire_total.clone();

    let bounded_wire_stream = stream::unfold(raw_stream, move |mut s| {
        let wire_res_s = wire_res_stream.clone();
        let wire_total_s = wire_total_stream.clone();
        async move {
            let now = Instant::now();
            if now >= total_deadline {
                return Some((
                    Err(FlightError::Tonic(Box::new(Status::deadline_exceeded(
                        "Parameter upload exceeded total deadline",
                    )))),
                    s,
                ));
            }
            let step_wait = idle_timeout.min(total_deadline.saturating_duration_since(now));
            match tokio::time::timeout(step_wait, s.next()).await {
                Err(_) => Some((
                    Err(FlightError::Tonic(Box::new(Status::deadline_exceeded(
                        "Parameter upload stalled waiting for next FlightData frame",
                    )))),
                    s,
                )),
                Ok(None) => None,
                Ok(Some(Err(st))) => Some((Err(FlightError::Tonic(Box::new(st))), s)),
                Ok(Some(Ok(fd))) => {
                    let desc_bytes = fd
                        .flight_descriptor
                        .as_ref()
                        .map(|d| d.encoded_len())
                        .unwrap_or(0);
                    let frame_bytes = fd
                        .data_header
                        .len()
                        .saturating_add(fd.data_body.len())
                        .saturating_add(fd.app_metadata.len())
                        .saturating_add(desc_bytes)
                        .max(64);
                    let prev = wire_total_s.fetch_add(frame_bytes, Ordering::AcqRel);
                    if prev.saturating_add(frame_bytes) > MAX_PARAM_BATCH_BYTES {
                        return Some((
                            Err(FlightError::Tonic(Box::new(Status::resource_exhausted(
                                format!(
                                    "Inbound parameter wire payload exceeded limit ({MAX_PARAM_BATCH_BYTES} bytes)"
                                ),
                            )))),
                            s,
                        ));
                    }
                    if let Ok(mut g) = wire_res_s.lock() {
                        if let Err(msg) = g.reserve_more(frame_bytes) {
                            return Some((
                                Err(FlightError::Tonic(Box::new(Status::resource_exhausted(msg)))),
                                s,
                            ));
                        }
                    }
                    // FA-P1-04 & R5 4.3: Validate exact Flight `data_header` bytes (matching
                    // `arrow-flight/src/decode.rs` root_as_message with zero slice divergence!)
                    // BEFORE `FlightRecordBatchStream` decodes any batch, AND immediately charge
                    // the parsed `Schema` structure's bytes into `wire_res` so wide Schema frames
                    // held by the decoder remain budgeted even while the upload stalls!
                    if !fd.data_header.is_empty() {
                        match arrow_ipc::root_as_message(&fd.data_header) {
                            Ok(ipc_msg) => {
                                if ipc_msg.header_type() == arrow_ipc::MessageHeader::Schema {
                                    if let Some(fb_schema) = ipc_msg.header_as_schema() {
                                        let wire_schema =
                                            match arrow_ipc::convert::try_fb_to_schema(fb_schema) {
                                                Ok(s) => s,
                                                Err(e) => {
                                                    return Some((
                                                        Err(FlightError::Tonic(Box::new(
                                                            Status::invalid_argument(format!(
                                                                "Invalid Arrow IPC parameter schema: {e}"
                                                            )),
                                                        ))),
                                                        s,
                                                    ));
                                                }
                                            };
                                        let schema_mem_bytes =
                                            match validate_schema_nesting_and_bytes(&wire_schema) {
                                                Ok(b) => b,
                                                Err(msg) => {
                                                    return Some((
                                                        Err(FlightError::Tonic(Box::new(
                                                            Status::invalid_argument(msg),
                                                        ))),
                                                        s,
                                                    ));
                                                }
                                            };
                                        if let Ok(mut g) = wire_res_s.lock() {
                                            if let Err(msg) = g.reserve_more(schema_mem_bytes) {
                                                return Some((
                                                    Err(FlightError::Tonic(Box::new(
                                                        Status::resource_exhausted(msg),
                                                    ))),
                                                    s,
                                                ));
                                            }
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                return Some((
                                    Err(FlightError::Tonic(Box::new(Status::invalid_argument(
                                        format!(
                                            "Invalid or non-Flight Arrow IPC message header: {e}"
                                        ),
                                    )))),
                                    s,
                                ));
                            }
                        }
                    }
                    Some((Ok(fd), s))
                }
            }
        }
    });

    let mut decoder = FlightRecordBatchStream::new_from_flight_data(Box::pin(bounded_wire_stream));
    let mut batches = Vec::new();
    let mut total_bytes: usize = 0;
    let mut total_rows: usize = 0;
    let mut total_cells: usize = 0;
    let mut reservation = MemoryReservation::empty(memory_budget);

    while let Some(batch) = decoder.try_next().await.map_err(|e| match e {
        FlightError::Tonic(st) => *st,
        FlightError::DecodeError(msg) | FlightError::ProtocolError(msg) => {
            Status::invalid_argument(format!("Invalid Flight parameter stream: {msg}"))
        }
        FlightError::Arrow(
            arrow::error::ArrowError::InvalidArgumentError(msg)
            | arrow::error::ArrowError::IpcError(msg)
            | arrow::error::ArrowError::SchemaError(msg)
            | arrow::error::ArrowError::CastError(msg)
            | arrow::error::ArrowError::ParseError(msg),
        ) => Status::invalid_argument(format!("Invalid Arrow parameter batch: {msg}")),
        FlightError::Arrow(arrow::error::ArrowError::MemoryError(msg)) => {
            Status::resource_exhausted(format!("Parameter batch memory limit exceeded: {msg}"))
        }
        other => Status::internal(format!("Decode parameter batch: {other}")),
    })? {
        if batches.len() >= MAX_PARAM_BATCHES {
            return Err(Status::resource_exhausted(format!(
                "Bound parameter batch count exceeded limit ({MAX_PARAM_BATCHES})"
            )));
        }
        let rows = batch.num_rows();
        let cells = rows.saturating_mul(batch.num_columns().max(1));
        total_rows = total_rows.saturating_add(rows);
        total_cells = total_cells.saturating_add(cells);
        if total_rows > MAX_PARAM_ROWS {
            return Err(Status::resource_exhausted(format!(
                "Bound parameter row count exceeded limit ({MAX_PARAM_ROWS})"
            )));
        }
        if total_cells > MAX_PARAM_CELLS {
            return Err(Status::resource_exhausted(format!(
                "Bound parameter cell count exceeded limit ({MAX_PARAM_CELLS})"
            )));
        }
        let schema_bytes = validate_schema_nesting_and_bytes(batch.schema().as_ref())
            .map_err(Status::invalid_argument)?;
        let weighted_bytes = estimate_expanded_param_bytes(&batch).saturating_add(schema_bytes);
        total_bytes = total_bytes.saturating_add(weighted_bytes);
        if total_bytes > MAX_PARAM_BATCH_BYTES {
            return Err(Status::resource_exhausted(format!(
                "Bound parameter weighted payload exceeded limit ({MAX_PARAM_BATCH_BYTES} bytes)"
            )));
        }
        reservation
            .reserve_more(weighted_bytes)
            .map_err(Status::resource_exhausted)?;
        batches.push(batch);
    }
    drop(decoder);
    drop(wire_res);
    Ok(Arc::new(ReservedBatches::new(batches, reservation)))
}

/// Determine whether a query ticket MUST be treated as potentially side-effecting (one-shot
/// `exec_id` + `origin_pod_id` pinning) vs mathematically proven side-effect-free replayable read
/// (closes FA-P1-14, covering `nextval`/`setval` both direct AND hidden inside views/macros!).
async fn determine_query_is_write(
    executor: &Executor,
    sql: &str,
    role: &str,
    has_txn: bool,
    client_timeout: Option<Duration>,
) -> bool {
    let cls = classify_sql(sql);
    if cls.is_write || cls.kind != StatementKind::Query {
        return true;
    }
    let enforce_readonly_native = executor.engine.config.readonly
        || (executor.engine.config.has_admin_password && role != "admin");
    if enforce_readonly_native {
        // Restricted callers unconditionally execute inside `BEGIN TRANSACTION READ ONLY` + AST verification.
        return false;
    }
    if has_txn {
        // Explicit RW transaction queries stay pinned to the transaction pod and execute at-most-once.
        return true;
    }
    // Writable pooled caller: ONLY allow replayable ticket when proven strictly side-effect-free!
    !executor
        .is_query_proven_side_effect_free(sql, client_timeout)
        .await
}

fn resolve_target(
    txns: &TransactionManager,
    txn_id: Option<&[u8]>,
    req_sub: &str,
    req_role: &str,
) -> Result<ConnTarget, Status> {
    match txn_id {
        Some(tid) if !tid.is_empty() => Ok(ConnTarget::Txn(txns.get(tid, req_sub, req_role)?)),
        _ => Ok(ConnTarget::Pooled),
    }
}

/// Coalesced, lost-wakeup-free cross-pod metadata rebuild helper shared by BOTH
/// `GetFlightInfoPreparedStatement` and cross-pod parameterized `DoPutPreparedStatementQuery` (FA-P1-05).
async fn ensure_prepared_entry_coalesced(
    executor: &Executor,
    txns: &TransactionManager,
    prepared_store: &PreparedStore,
    payload: &SignedHandlePayload,
    req_sub: &str,
    req_role: &str,
    client_timeout: Option<Duration>,
) -> Result<(), Status> {
    let wait_timeout = client_timeout
        .unwrap_or_else(|| Duration::from_secs(executor.engine.config.prepare_timeout_secs.max(5)));

    loop {
        if prepared_store.get_mut(&payload.id).is_some() {
            return Ok(());
        }
        match prepared_store.begin_or_wait_rebuild(payload.id) {
            Err(mut rx) => {
                // Stateful `watch::Receiver`: impossible to lose a wakeup even if leader already completed!
                let wait_res =
                    tokio::time::timeout(wait_timeout, rx.wait_for(|v| v.is_some())).await;
                match wait_res {
                    Ok(Ok(guard)) => match guard.as_ref() {
                        Some(Ok(())) => continue,
                        Some(Err(msg)) => {
                            // If another caller already inserted the entry, loop will find it;
                            // otherwise propagate/retry once.
                            if prepared_store.get_mut(&payload.id).is_some() {
                                return Ok(());
                            }
                            return Err(Status::unavailable(format!(
                                "Prepared statement rebuild failed: {msg}"
                            )));
                        }
                        None => continue,
                    },
                    Ok(Err(_)) => continue,
                    Err(_) => {
                        return Err(Status::deadline_exceeded(
                            "Timed out waiting for coalesced prepared statement rebuild",
                        ));
                    }
                }
            }
            Ok(leader_guard) => {
                if prepared_store.get_mut(&payload.id).is_some() {
                    leader_guard.finish(Ok(()));
                    return Ok(());
                }
                let rebuild_res: Result<(), Status> = async {
                    let slot_guard = prepared_store.try_reserve_slot()?;
                    let sql = payload
                        .decode_sql()
                        .map_err(Status::from)?
                        .ok_or_else(|| {
                            Status::not_found("Prepared statement not found on this replica")
                        })?;
                    let mut meta_reservation = prepared_store
                        .memory_budget
                        .try_reserve(sql.len().saturating_add(256))
                        .map_err(Status::resource_exhausted)?;
                    let target = resolve_target(txns, None, req_sub, req_role)?;
                    let prep = executor
                        .prepare_statement(&sql, target, req_sub, req_role, client_timeout)
                        .await?;
                    let final_meta_bytes =
                        estimate_prepared_meta_bytes(&sql, &prep.dataset_schema)?;
                    if final_meta_bytes > meta_reservation.bytes() {
                        meta_reservation
                            .reserve_more(final_meta_bytes - meta_reservation.bytes())
                            .map_err(Status::resource_exhausted)?;
                    }
                    let has_params = payload.has_params || !prep.parameter_schema.fields().is_empty();
                    let is_write = payload.is_write
                        || determine_query_is_write(executor, &sql, req_role, false, client_timeout)
                            .await;
                    prepared_store.insert_reserved(
                        payload.id,
                        PreparedEntry {
                            sql,
                            dataset_schema: prep.dataset_schema,
                            has_params,
                            is_write,
                            bound_params: None,
                            meta_reservation,
                            bind_id: None,
                            transaction_id: None,
                            spooled_key: prep.spooled_key,
                            owner_sub: req_sub.to_string(),
                            owner_role: req_role.to_string(),
                            last_used: Instant::now(),
                        },
                        slot_guard,
                    );
                    Ok(())
                }
                .await;

                match rebuild_res {
                    Ok(()) => {
                        leader_guard.finish(Ok(()));
                        return Ok(());
                    }
                    Err(st) => {
                        leader_guard.finish(Err(st.message().to_string()));
                        return Err(st);
                    }
                }
            }
        }
    }
}

// ---- Statement (Ad-Hoc Query & Update) ----

pub async fn get_flight_info_statement(
    executor: &Executor,
    txns: &TransactionManager,
    write_execs: &WriteExecRegistry,
    signer: &TicketSigner,
    query: CommandStatementQuery,
    request: Request<FlightDescriptor>,
) -> Result<Response<FlightInfo>, Status> {
    let (sub, role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let txn_id = query.transaction_id.as_ref().map(|b| b.to_vec());
    let target = resolve_target(txns, txn_id.as_deref(), &sub, &role)?;

    let prep = executor
        .prepare_statement(&query.query, target, &sub, &role, client_timeout)
        .await?;

    let is_write = prep.spooled_key.is_some()
        || determine_query_is_write(executor, &query.query, &role, txn_id.is_some(), client_timeout)
            .await;
    let (exec_id, reg_guard) = if is_write {
        let eid = *uuid::Uuid::new_v4().as_bytes();
        let g = write_execs.register_pending_guard(eid, &sub, &role)?;
        (Some(eid), Some(g))
    } else {
        (None, None)
    };

    let handle_id = *uuid::Uuid::new_v4().as_bytes();
    let signed_handle = signer
        .sign_handle_full(
            handle_id,
            HandleKind::Statement,
            Some(&query.query),
            prep.spooled_key,
            txn_id,
            false,
            None,
            is_write,
            true,
            exec_id,
            &sub,
            &role,
            3600,
        )
        .map_err(Status::from)?;

    let ticket_body = TicketStatementQuery {
        statement_handle: signed_handle.into(),
    };
    let any = arrow_flight::sql::Any::pack(&ticket_body)
        .map_err(|e| Status::internal(e.to_string()))?;
    let mut buf = Vec::new();
    any.encode(&mut buf)
        .map_err(|e| Status::internal(e.to_string()))?;

    let _schema_enc_res =
        reserve_schema_ipc_encode_peak(&executor.engine.memory_budget, &prep.dataset_schema)?;
    let wire_schema = hydrate_schema_for_flight(&prep.dataset_schema);
    let flight_info = FlightInfo::new()
        .try_with_schema(&wire_schema)
        .map_err(|e| Status::internal(e.to_string()))?
        .with_descriptor(request.into_inner())
        .with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(buf)));

    if let Some(g) = reg_guard {
        g.commit();
    }

    Ok(Response::new(flight_info))
}

pub async fn do_get_statement(
    executor: &Executor,
    txns: &TransactionManager,
    write_execs: &WriteExecRegistry,
    signer: &TicketSigner,
    ticket: TicketStatementQuery,
    request: Request<Ticket>,
) -> Result<Response<DoGetStream>, Status> {
    let (req_sub, req_role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let payload = signer
        .verify_handle(&ticket.statement_handle)
        .map_err(Status::from)?;

    authorize_handle(&payload, &req_sub, &req_role, HandleKind::Statement)?;

    let sql = payload
        .decode_sql()
        .map_err(Status::from)?
        .ok_or_else(|| Status::invalid_argument("Statement ticket missing SQL payload"))?;

    // FA-P2-10: Validate transaction liveness BEFORE consuming any spooled result or executing!
    let target = resolve_target(txns, payload.txn_id.as_deref(), &req_sub, &req_role)?;

    // FA-P1-14: Enforce at-most-once execution for ALL write-capable/unproven query tickets,
    // and enforce strict `BEGIN TRANSACTION READ ONLY` (`force_readonly_exec = true`) on ALL
    // replayable (`is_write == false`) tickets!
    let is_write = payload.is_write || classify_sql(&sql).is_write;
    if is_write {
        if payload.origin_pod_id != signer.pod_id() {
            return Err(Status::failed_precondition(
                "Write query ticket originated on another replica and cannot be replayed; re-issue request",
            ));
        }
        let exec_id = payload.exec_id.ok_or_else(|| {
            Status::failed_precondition("Write query ticket missing one-shot execution ID")
        })?;
        write_execs.claim_once(&exec_id, &req_sub, &req_role)?;
    }

    // Serve from bounded spool if prepared query was unpreparable (e.g. PIVOT);
    // FA-P2-10: NEVER silently re-execute against a new snapshot if the spooled entry expired!
    if let Some(ref sp_key) = payload.spool_key {
        if let Some((schema, batches, reservation)) = executor
            .engine
            .spool
            .take_authorized(sp_key, &req_sub, &req_role)
        {
            executor
                .metrics
                .spool_bytes
                .set(executor.engine.spool.total_bytes() as i64);
            return Ok(Response::new(encode_vec_batches_reserved(
                schema,
                batches,
                reservation,
                executor.engine.memory_budget.clone(),
                executor.metrics.clone(),
            )));
        }
        return Err(Status::failed_precondition(
            "Spooled query result expired or already consumed; please re-execute GetFlightInfo",
        ));
    }

    let empty_params = Arc::new(ReservedBatches::empty(executor.engine.memory_budget.clone()));
    let force_readonly_exec = !is_write;
    let (schema, batch_stream) = executor
        .execute_stream_reserved(
            &sql,
            target,
            empty_params,
            &req_role,
            client_timeout,
            force_readonly_exec,
        )
        .await?;

    Ok(Response::new(encode_reserved_result_stream(
        schema,
        batch_stream,
        executor.engine.memory_budget.clone(),
        executor.metrics.clone(),
    )))
}

pub async fn do_put_statement_update(
    executor: &Executor,
    txns: &TransactionManager,
    ticket: CommandStatementUpdate,
    request: Request<PeekableFlightDataStream>,
) -> Result<i64, Status> {
    let (sub, role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    do_put_statement_update_inner(executor, txns, ticket, &sub, &role, client_timeout).await
}

async fn do_put_statement_update_inner(
    executor: &Executor,
    txns: &TransactionManager,
    ticket: CommandStatementUpdate,
    sub: &str,
    role: &str,
    client_timeout: Option<Duration>,
) -> Result<i64, Status> {
    let txn_id = ticket.transaction_id.as_ref().map(|b| b.to_vec());
    let target = resolve_target(txns, txn_id.as_deref(), sub, role)?;

    executor
        .execute_statement_update_unparameterized(&ticket.query, target, role, client_timeout)
        .await
}

// ---- Prepared Statements ----

pub async fn do_action_create_prepared_statement(
    executor: &Executor,
    txns: &TransactionManager,
    prepared_store: &PreparedStore,
    signer: &TicketSigner,
    query: ActionCreatePreparedStatementRequest,
    request: Request<Action>,
) -> Result<ActionCreatePreparedStatementResult, Status> {
    // FA-P1-05: Atomically reserve BOTH a prepared-statement slot AND SQL metadata bytes
    // BEFORE running async `prepare_statement`! Refunded automatically on error or cancel.
    let slot_guard = prepared_store.try_reserve_slot()?;
    let mut meta_reservation = prepared_store
        .memory_budget
        .try_reserve(query.query.len().saturating_add(256))
        .map_err(Status::resource_exhausted)?;

    let (sub, role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let txn_id = query.transaction_id.as_ref().map(|b| b.to_vec());
    let target = resolve_target(txns, txn_id.as_deref(), &sub, &role)?;

    // ZERO side effects: DDL/COMMENT/COPY/DML return empty dataset_schema and NEVER execute here!
    let prep = executor
        .prepare_statement(&query.query, target, &sub, &role, client_timeout)
        .await?;

    let final_meta_bytes = estimate_prepared_meta_bytes(&query.query, &prep.dataset_schema)?;
    if final_meta_bytes > meta_reservation.bytes() {
        meta_reservation
            .reserve_more(final_meta_bytes - meta_reservation.bytes())
            .map_err(Status::resource_exhausted)?;
    }

    let id = *uuid::Uuid::new_v4().as_bytes();
    let has_params = !prep.parameter_schema.fields().is_empty();
    let is_write = prep.spooled_key.is_some()
        || determine_query_is_write(executor, &query.query, &role, txn_id.is_some(), client_timeout)
            .await;
    let handle_max_lifetime = prepared_store.ttl_secs().max(86_400);
    let signed_handle = signer
        .sign_handle_full(
            id,
            HandleKind::Prepared,
            Some(&query.query),
            prep.spooled_key.clone(),
            txn_id.clone(),
            has_params,
            None,
            is_write,
            false,
            None,
            &sub,
            &role,
            handle_max_lifetime,
        )
        .map_err(Status::from)?;

    let _ds_enc_res =
        reserve_schema_ipc_encode_peak(&executor.engine.memory_budget, &prep.dataset_schema)?;
    let _ps_enc_res =
        reserve_schema_ipc_encode_peak(&executor.engine.memory_budget, &prep.parameter_schema)?;
    let wire_dataset_schema = hydrate_schema_for_flight(&prep.dataset_schema);
    let dataset_schema_bytes = schema_to_ipc_bytes(&wire_dataset_schema)?;
    let parameter_schema_bytes = schema_to_ipc_bytes(&prep.parameter_schema)?;
    drop(_ps_enc_res);
    drop(_ds_enc_res);

    prepared_store.insert_reserved(
        id,
        PreparedEntry {
            sql: query.query,
            dataset_schema: prep.dataset_schema,
            has_params,
            is_write,
            bound_params: None,
            meta_reservation,
            bind_id: None,
            transaction_id: txn_id,
            spooled_key: prep.spooled_key,
            owner_sub: sub,
            owner_role: role,
            last_used: Instant::now(),
        },
        slot_guard,
    );

    Ok(ActionCreatePreparedStatementResult {
        prepared_statement_handle: signed_handle.into(),
        dataset_schema: dataset_schema_bytes,
        parameter_schema: parameter_schema_bytes,
    })
}

pub async fn do_action_close_prepared_statement(
    executor: &Executor,
    prepared_store: &PreparedStore,
    signer: &TicketSigner,
    query: ActionClosePreparedStatementRequest,
    request: Request<Action>,
) -> Result<(), Status> {
    let (req_sub, req_role) = extract_auth(&request);
    let payload = match signer.verify_handle(&query.prepared_statement_handle) {
        Ok(p) => p,
        Err(_) => return Ok(()),
    };
    authorize_handle(&payload, &req_sub, &req_role, HandleKind::Prepared)?;

    if let Some(entry) = prepared_store.remove(&payload.id) {
        if let Some(sp_key) = entry.spooled_key {
            let _ = executor
                .engine
                .spool
                .remove_authorized(&sp_key, &req_sub, &req_role);
            executor
                .metrics
                .spool_bytes
                .set(executor.engine.spool.total_bytes() as i64);
        }
    }
    Ok(())
}

pub async fn do_put_prepared_statement_query(
    executor: &Executor,
    txns: &TransactionManager,
    prepared_store: &PreparedStore,
    signer: &TicketSigner,
    query: CommandPreparedStatementQuery,
    request: Request<PeekableFlightDataStream>,
) -> Result<DoPutPreparedStatementResult, Status> {
    let (req_sub, req_role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    // Arrow Flight SQL JDBC 16.0.0 (`grpc-java`) ignores `DoPutPreparedStatementResult.prepared_statement_handle`
    // AND leaks a 256-byte ArrowBuf per PreparedStatement if `app_metadata` is non-empty.
    // Omit `prepared_statement_handle` for `grpc-java` clients (0-byte PutResult, 0 leaked bytes)
    // while continuing to return the updated 128-bit `bind_id` handle for ADBC/PyArrow clients.
    // Binding generation safety for JDBC `H0` is strictly enforced via fresh DoGet-only tickets
    // minted under the entry lock in `GetFlightInfoPreparedStatement` + `origin_pod_id` pinning (FA-P1-02).
    let is_grpc_java = request
        .metadata()
        .get("user-agent")
        .and_then(|v| v.to_str().ok())
        .map(|ua| ua.contains("grpc-java"))
        .unwrap_or(false);
    let payload = signer
        .verify_handle(&query.prepared_statement_handle)
        .map_err(Status::from)?;

    authorize_handle(&payload, &req_sub, &req_role, HandleKind::Prepared)?;
    if payload.is_doget_ticket {
        return Err(Status::invalid_argument(
            "DoGet query ticket cannot be used for parameter binding",
        ));
    }

    let upload_budget = client_timeout
        .map(|t| t.min(Duration::from_secs(DEFAULT_PARAM_UPLOAD_TIMEOUT_SECS)))
        .unwrap_or_else(|| Duration::from_secs(DEFAULT_PARAM_UPLOAD_TIMEOUT_SECS));
    let upload_deadline = Instant::now() + upload_budget;
    let exec_deadline = client_timeout.map(|t| Instant::now() + t);

    let param_bundle = collect_flight_data_batches(
        request,
        prepared_store.param_decode_sem.clone(),
        prepared_store.param_decode_waiters.clone(),
        executor.engine.memory_budget.clone(),
        upload_deadline,
    )
    .await?;
    let rem_client_timeout = exec_deadline.map(|dl| dl.saturating_duration_since(Instant::now()));
    do_put_prepared_statement_query_inner(
        executor,
        txns,
        prepared_store,
        signer,
        payload,
        param_bundle,
        &req_sub,
        &req_role,
        rem_client_timeout,
        is_grpc_java,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn do_put_prepared_statement_query_inner(
    executor: &Executor,
    txns: &TransactionManager,
    prepared_store: &PreparedStore,
    signer: &TicketSigner,
    payload: SignedHandlePayload,
    param_bundle: Arc<ReservedBatches>,
    req_sub: &str,
    req_role: &str,
    client_timeout: Option<Duration>,
    is_grpc_java: bool,
) -> Result<DoPutPreparedStatementResult, Status> {
    // FA-P1-02: Globally unique 128-bit binding generation ID per DoPut!
    let new_bind_id = *uuid::Uuid::new_v4().as_bytes();

    // FA-P1-05: If missing locally in MultiInstance mode (non-JDBC, non-txn), coalesce metadata
    // rebuild across concurrent callers BEFORE serially publishing our bound parameters under lock!
    if prepared_store.get_mut(&payload.id).is_none() {
        if executor.engine.config.run_mode != RunMode::MultiInstance || payload.txn_id.is_some() {
            return Err(Status::not_found("Prepared statement not found or expired"));
        }
        if is_grpc_java {
            return Err(Status::unavailable(
                "JDBC prepared statement moved across replicas; please recreate and re-bind on current replica",
            ));
        }
        ensure_prepared_entry_coalesced(
            executor,
            txns,
            prepared_store,
            &payload,
            req_sub,
            req_role,
            client_timeout,
        )
        .await?;
    }

    let (sql_for_resign, txn_for_resign, is_write_for_resign) = {
        let mut entry = prepared_store
            .get_mut(&payload.id)
            .ok_or_else(|| Status::not_found("Prepared statement not found or expired"))?;
        if entry.owner_sub != req_sub || entry.owner_role != req_role {
            return Err(Status::permission_denied(
                "Prepared statement does not belong to current caller",
            ));
        }
        if is_grpc_java && payload.origin_pod_id != signer.pod_id() {
            return Err(Status::unavailable(
                "JDBC prepared statement moved across replicas; please recreate and re-bind on current replica",
            ));
        }
        // FA-P1-04: Bind `Arc<ReservedBatches>` atomically; any in-flight worker still holds its own
        // `Arc` clone so its `MemoryReservation` stays active until the worker finishes!
        entry.bound_params = Some(param_bundle);
        entry.has_params = true;
        entry.bind_id = Some(new_bind_id);
        let sql_copy = entry.sql.clone();
        let txn_copy = entry.transaction_id.clone();
        let is_w = entry.is_write;
        if let Some(sp_key) = entry.spooled_key.take() {
            let _ = executor
                .engine
                .spool
                .remove_authorized(&sp_key, req_sub, req_role);
            executor
                .metrics
                .spool_bytes
                .set(executor.engine.spool.total_bytes() as i64);
        }
        (sql_copy, txn_copy, is_w)
    };

    if is_grpc_java {
        return Ok(DoPutPreparedStatementResult {
            prepared_statement_handle: None,
        });
    }
    let handle_max_lifetime = prepared_store.ttl_secs().max(86_400);
    let updated_handle = signer
        .sign_handle_full(
            payload.id,
            HandleKind::Prepared,
            Some(&sql_for_resign),
            None,
            txn_for_resign,
            true,
            Some(new_bind_id),
            is_write_for_resign,
            false,
            None,
            req_sub,
            req_role,
            handle_max_lifetime,
        )
        .map_err(Status::from)?;
    Ok(DoPutPreparedStatementResult {
        prepared_statement_handle: Some(updated_handle.into()),
    })
}

pub async fn get_flight_info_prepared_statement(
    executor: &Executor,
    txns: &TransactionManager,
    prepared_store: &PreparedStore,
    write_execs: &WriteExecRegistry,
    signer: &TicketSigner,
    query: CommandPreparedStatementQuery,
    request: Request<FlightDescriptor>,
) -> Result<Response<FlightInfo>, Status> {
    let (req_sub, req_role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let payload = signer
        .verify_handle(&query.prepared_statement_handle)
        .map_err(Status::from)?;

    authorize_handle(&payload, &req_sub, &req_role, HandleKind::Prepared)?;
    if payload.is_doget_ticket {
        return Err(Status::invalid_argument(
            "DoGet query ticket cannot be passed to GetFlightInfoPreparedStatement",
        ));
    }

    // Resolve entry (with lost-wakeup-free coalesced cross-pod rebuild on miss, FA-P1-05)
    // and capture exact binding generation under the entry lock (FA-P1-02)!
    let (schema, sql_for_ticket, txn_for_ticket, spooled_for_ticket, pinned_bind_id, has_params, is_write) = loop {
        if let Some(entry) = prepared_store.get_mut(&payload.id) {
            if entry.owner_sub != req_sub || entry.owner_role != req_role {
                return Err(Status::permission_denied(
                    "Prepared statement does not belong to current caller",
                ));
            }
            if payload.bind_id.is_some() {
                if payload.origin_pod_id != signer.pod_id() || entry.bind_id != payload.bind_id {
                    return Err(Status::unavailable(
                        "Prepared statement parameters were rebound or moved across replicas; please re-bind and retry",
                    ));
                }
            } else if (entry.bind_id.is_some() || payload.has_params)
                && payload.origin_pod_id != signer.pod_id()
            {
                return Err(Status::unavailable(
                    "Parameterized prepared statement handle originated on another replica; please recreate and re-bind",
                ));
            }
            break (
                entry.dataset_schema.clone(),
                entry.sql.clone(),
                entry.transaction_id.clone(),
                entry.spooled_key.clone(),
                entry.bind_id,
                entry.has_params || entry.bind_id.is_some(),
                entry.is_write || entry.spooled_key.is_some(),
            );
        }

        if executor.engine.config.run_mode != RunMode::MultiInstance || payload.txn_id.is_some() {
            return Err(Status::not_found("Prepared statement not found or expired"));
        }
        if payload.has_params || payload.bind_id.is_some() {
            return Err(Status::unavailable(
                "Parameterized prepared statement moved across replicas; please re-bind and retry",
            ));
        }

        ensure_prepared_entry_coalesced(
            executor,
            txns,
            prepared_store,
            &payload,
            &req_sub,
            &req_role,
            client_timeout,
        )
        .await?;
    };

    // FA-P1-14: Re-verify side-effect freedom when issuing a new GetFlightInfo ticket (covers
    // views altered between CreatePreparedStatement and GetFlightInfo to call `nextval()`!).
    let is_write = is_write
        || determine_query_is_write(
            executor,
            &sql_for_ticket,
            &req_role,
            txn_for_ticket.is_some(),
            client_timeout,
        )
        .await;

    // FA-P1-14 + R2-P2-02: Atomically reserve one-shot execution ID with RAII rollback if signing fails!
    let (exec_id, reg_guard) = if is_write {
        let eid = *uuid::Uuid::new_v4().as_bytes();
        let g = write_execs.register_pending_guard(eid, &req_sub, &req_role)?;
        (Some(eid), Some(g))
    } else {
        (None, None)
    };

    // FA-P1-02: Mint a fresh DoGet-only ticket pinning `origin_pod_id = local_pod_id`,
    // the exact `bind_id` captured under lock (even when caller passed JDBC `H0`!), and `exec_id`!
    let ticket_ttl = prepared_store.ttl_secs().min(3600).max(60);
    let doget_handle = signer
        .sign_handle_full(
            payload.id,
            HandleKind::Prepared,
            Some(&sql_for_ticket),
            spooled_for_ticket,
            txn_for_ticket,
            has_params,
            pinned_bind_id,
            is_write,
            true,
            exec_id,
            &req_sub,
            &req_role,
            ticket_ttl,
        )
        .map_err(Status::from)?;

    let ticket_cmd = CommandPreparedStatementQuery {
        prepared_statement_handle: doget_handle.into(),
    };
    let any = arrow_flight::sql::Any::pack(&ticket_cmd)
        .map_err(|e| Status::internal(e.to_string()))?;
    let mut buf = Vec::new();
    any.encode(&mut buf)
        .map_err(|e| Status::internal(e.to_string()))?;

    let _schema_enc_res =
        reserve_schema_ipc_encode_peak(&executor.engine.memory_budget, &schema)?;
    let wire_schema = hydrate_schema_for_flight(&schema);
    let flight_info = FlightInfo::new()
        .try_with_schema(&wire_schema)
        .map_err(|e| Status::internal(e.to_string()))?
        .with_descriptor(request.into_inner())
        .with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(buf)));

    if let Some(g) = reg_guard {
        g.commit();
    }

    Ok(Response::new(flight_info))
}

pub async fn do_get_prepared_statement(
    executor: &Executor,
    txns: &TransactionManager,
    prepared_store: &PreparedStore,
    write_execs: &WriteExecRegistry,
    signer: &TicketSigner,
    query: CommandPreparedStatementQuery,
    request: Request<Ticket>,
) -> Result<Response<DoGetStream>, Status> {
    let (req_sub, req_role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let payload = signer
        .verify_handle(&query.prepared_statement_handle)
        .map_err(Status::from)?;

    authorize_handle(&payload, &req_sub, &req_role, HandleKind::Prepared)?;

    // FA-P1-02: Require a dedicated DoGet ticket minted by `GetFlightInfoPreparedStatement` on ALL
    // `DoGetPreparedStatement` calls (both read and write) so raw `H0` handles can never bypass
    // generation pinning!
    if !payload.is_doget_ticket {
        return Err(Status::failed_precondition(
            "DoGetPreparedStatement requires a DoGet ticket returned by GetFlightInfoPreparedStatement",
        ));
    }

    // FA-P1-02: Stateful/parameterized or write tickets MUST execute on the exact origin pod
    // that minted them (prevents cross-pod stale parameter reads even when both pods have entries)!
    if (payload.has_params || payload.bind_id.is_some() || payload.is_write)
        && payload.origin_pod_id != signer.pod_id()
    {
        return Err(Status::unavailable(
            "Stateful or write prepared query ticket routed to different replica; please re-bind/retry",
        ));
    }

    // FA-P2-10: Read metadata & validate ownership/generation FIRST without prematurely consuming
    // `entry.spooled_key` BEFORE transaction liveness & write-once checks succeed!
    // Always treat ticket's own `payload.spool_key` as authoritative so a stale ticket can NEVER
    // accidentally consume a newly rebuilt spool entry generated under the same statement ID!
    let (sql, params_bundle, txn_id, has_spooled_key, entry_is_write, from_local_entry) =
        if let Some(entry) = prepared_store.get_mut(&payload.id) {
            if entry.owner_sub != req_sub || entry.owner_role != req_role {
                return Err(Status::permission_denied(
                    "Prepared statement does not belong to current caller",
                ));
            }
            if entry.bind_id != payload.bind_id {
                return Err(Status::failed_precondition(
                    "Prepared statement parameters changed after GetFlightInfo; stale query ticket rejected",
                ));
            }
            let effective_spool = if let Some(ref tk_sp) = payload.spool_key {
                if entry.spooled_key.as_deref() != Some(tk_sp.as_slice()) {
                    return Err(Status::failed_precondition(
                        "Spooled prepared query result expired or was superseded; please re-execute GetFlightInfo",
                    ));
                }
                Some(tk_sp.clone())
            } else {
                None
            };
            (
                entry.sql.clone(),
                entry.bound_params.clone(),
                entry.transaction_id.clone(),
                effective_spool,
                entry.is_write,
                true,
            )
        } else if payload.spool_key.is_some() {
            if payload.origin_pod_id == signer.pod_id() {
                return Err(Status::failed_precondition(
                    "Spooled prepared query result expired or already consumed; please re-execute GetFlightInfo",
                ));
            }
            return Err(Status::unavailable(
                "Spooled prepared statement originated on another replica; please re-execute GetFlightInfo",
            ));
        } else if executor.engine.config.run_mode == RunMode::MultiInstance
            && payload.txn_id.is_none()
        {
            if payload.has_params || payload.bind_id.is_some() {
                return Err(Status::unavailable(
                    "Stateful prepared statement moved across replicas; please re-execute GetFlightInfo",
                ));
            }
            let sql = payload
                .decode_sql()
                .map_err(Status::from)?
                .ok_or_else(|| Status::not_found("Prepared statement not found on this replica"))?;
            let is_write = payload.is_write || classify_sql(&sql).is_write;
            (sql, None, None, None, is_write, false)
        } else {
            return Err(Status::not_found("Prepared statement not found or expired"));
        };

    // FA-P2-10: Verify transaction liveness BEFORE consuming spool or executing!
    let target = resolve_target(txns, txn_id.as_deref(), &req_sub, &req_role)?;

    // FA-P1-14: Enforce at-most-once execution for ALL write-capable/unproven prepared tickets!
    let is_write = payload.is_write || entry_is_write || classify_sql(&sql).is_write;
    if is_write {
        let exec_id = payload.exec_id.ok_or_else(|| {
            Status::failed_precondition("Write prepared query ticket missing one-shot execution ID")
        })?;
        write_execs.claim_once(&exec_id, &req_sub, &req_role)?;
    }

    // Consume `spooled_key` ONLY AFTER transaction & claim_once succeeded (FA-P2-10)!
    if let Some(ref sp_key) = has_spooled_key {
        if from_local_entry {
            if let Some(mut entry) = prepared_store.get_mut(&payload.id) {
                if entry.spooled_key.as_deref() == Some(sp_key.as_slice()) {
                    entry.spooled_key = None;
                }
            }
        }
        if let Some((schema, batches, reservation)) = executor
            .engine
            .spool
            .take_authorized(sp_key, &req_sub, &req_role)
        {
            executor
                .metrics
                .spool_bytes
                .set(executor.engine.spool.total_bytes() as i64);
            return Ok(Response::new(encode_vec_batches_reserved(
                schema,
                batches,
                reservation,
                executor.engine.memory_budget.clone(),
                executor.metrics.clone(),
            )));
        }
        return Err(Status::failed_precondition(
            "Spooled prepared query result expired or already consumed; please re-execute GetFlightInfo",
        ));
    }

    let param_bundle = params_bundle
        .unwrap_or_else(|| Arc::new(ReservedBatches::empty(executor.engine.memory_budget.clone())));
    let force_readonly_exec = !is_write;

    let (schema, batch_stream) = executor
        .execute_stream_reserved(
            &sql,
            target,
            param_bundle,
            &req_role,
            client_timeout,
            force_readonly_exec,
        )
        .await?;

    Ok(Response::new(encode_reserved_result_stream(
        schema,
        batch_stream,
        executor.engine.memory_budget.clone(),
        executor.metrics.clone(),
    )))
}

pub async fn do_put_prepared_statement_update(
    executor: &Executor,
    txns: &TransactionManager,
    prepared_store: &PreparedStore,
    signer: &TicketSigner,
    query: CommandPreparedStatementUpdate,
    request: Request<PeekableFlightDataStream>,
) -> Result<i64, Status> {
    let (req_sub, req_role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let payload = signer
        .verify_handle(&query.prepared_statement_handle)
        .map_err(Status::from)?;

    authorize_handle(&payload, &req_sub, &req_role, HandleKind::Prepared)?;
    if payload.is_doget_ticket {
        return Err(Status::invalid_argument(
            "DoGet query ticket cannot be used for DoPutPreparedStatementUpdate",
        ));
    }

    let upload_budget = client_timeout
        .map(|t| t.min(Duration::from_secs(DEFAULT_PARAM_UPLOAD_TIMEOUT_SECS)))
        .unwrap_or_else(|| Duration::from_secs(DEFAULT_PARAM_UPLOAD_TIMEOUT_SECS));
    let upload_deadline = Instant::now() + upload_budget;
    let exec_deadline = client_timeout.map(|t| Instant::now() + t);

    let inline_bundle = collect_flight_data_batches(
        request,
        prepared_store.param_decode_sem.clone(),
        prepared_store.param_decode_waiters.clone(),
        executor.engine.memory_budget.clone(),
        upload_deadline,
    )
    .await?;
    let rem_client_timeout = exec_deadline.map(|dl| dl.saturating_duration_since(Instant::now()));

    do_put_prepared_statement_update_inner(
        executor,
        txns,
        prepared_store,
        signer,
        payload,
        inline_bundle,
        &req_sub,
        &req_role,
        rem_client_timeout,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn do_put_prepared_statement_update_inner(
    executor: &Executor,
    txns: &TransactionManager,
    prepared_store: &PreparedStore,
    signer: &TicketSigner,
    payload: SignedHandlePayload,
    inline_bundle: Arc<ReservedBatches>,
    req_sub: &str,
    req_role: &str,
    client_timeout: Option<Duration>,
) -> Result<i64, Status> {
    let is_inline_empty = inline_bundle.batches().is_empty();

    let (sql, txn_id, exec_bundle) =
        if let Some(entry) = prepared_store.get_mut(&payload.id) {
            if entry.owner_sub != req_sub || entry.owner_role != req_role {
                return Err(Status::permission_denied(
                    "Prepared statement does not belong to current caller",
                ));
            }
            if is_inline_empty {
                let needs_params =
                    entry.has_params || entry.bind_id.is_some() || payload.has_params;
                if needs_params {
                    // FA-P1-02: Empty-batch parameterized update MUST carry an exact generation-pinned
                    // `bind_id` from `DoPutPreparedStatementQuery` on the same pod; raw unpinned `H0`
                    // (`payload.bind_id == None`) is strictly rejected so a concurrent rebind `A -> B`
                    // can NEVER silently execute update A with parameters B!
                    let req_bid = payload.bind_id.ok_or_else(|| {
                        Status::failed_precondition(
                            "Empty-batch parameterized prepared update requires a generation-pinned handle; send parameters inline with DoPutPreparedStatementUpdate or pass the bound handle",
                        )
                    })?;
                    if payload.origin_pod_id != signer.pod_id() || entry.bind_id != Some(req_bid) {
                        return Err(Status::failed_precondition(
                            "Prepared statement parameters were rebound or moved across replicas; please re-bind and retry",
                        ));
                    }
                    let stored = entry.bound_params.clone().ok_or_else(|| {
                        Status::failed_precondition(
                            "Prepared statement has no bound parameters; bind parameters before executing update",
                        )
                    })?;
                    (entry.sql.clone(), entry.transaction_id.clone(), stored)
                } else {
                    // Parameterless prepared update (0 `?` parameters): safe to execute with empty batch
                    (
                        entry.sql.clone(),
                        entry.transaction_id.clone(),
                        inline_bundle,
                    )
                }
            } else {
                (
                    entry.sql.clone(),
                    entry.transaction_id.clone(),
                    inline_bundle,
                )
            }
        } else if executor.engine.config.run_mode == RunMode::MultiInstance
            && payload.txn_id.is_none()
        {
            if is_inline_empty && (payload.has_params || payload.bind_id.is_some()) {
                return Err(Status::unavailable(
                    "Parameterized prepared statement moved across replicas; please re-bind and retry",
                ));
            }
            let sql = payload
                .decode_sql()
                .map_err(Status::from)?
                .ok_or_else(|| Status::not_found("Prepared statement not found on this replica"))?;
            (sql, None, inline_bundle)
        } else {
            return Err(Status::not_found("Prepared statement not found or expired"));
        };

    let target = resolve_target(txns, txn_id.as_deref(), req_sub, req_role)?;

    executor
        .execute_update_reserved(&sql, target, exec_bundle, req_role, client_timeout)
        .await
}

#[allow(dead_code)]
fn _keep(_: Option<Duration>) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_p0_02_authorize_handle_blocks_cross_user_and_role_escalation() {
        let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
        let id = *uuid::Uuid::new_v4().as_bytes();
        let admin_handle = signer
            .sign_handle(
                id,
                HandleKind::Statement,
                Some("CREATE VIEW v AS SELECT 1"),
                None,
                None,
                false,
                None,
                "admin_user",
                "admin",
                60,
            )
            .unwrap();
        let payload = signer.verify_handle(&admin_handle).unwrap();

        // Owner with matching role + kind succeeds
        assert!(authorize_handle(&payload, "admin_user", "admin", HandleKind::Statement).is_ok());

        // Normal user replaying admin handle MUST fail with PERMISSION_DENIED
        let err = authorize_handle(&payload, "normal_user", "user", HandleKind::Statement)
            .err()
            .unwrap();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        // Same subject with downgraded role MUST fail with PERMISSION_DENIED
        let err = authorize_handle(&payload, "admin_user", "user", HandleKind::Statement)
            .err()
            .unwrap();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);

        // Wrong handle kind MUST fail with INVALID_ARGUMENT
        let err = authorize_handle(&payload, "admin_user", "admin", HandleKind::Prepared)
            .err()
            .unwrap();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn test_p0_01_flight_router_four_entries_zero_execution() {
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        let mut cfg = EngineConfig::default();
        cfg.has_admin_password = true;
        let engine = Arc::new(Engine::open(cfg).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch(
                "CREATE SEQUENCE fr_seq START 1;
                 CREATE TABLE fr_tbl (id INT);
                 INSERT INTO fr_tbl VALUES (1);
                 CREATE VIEW fr_bad_v AS SELECT nextval('fr_seq') AS n;
                 CREATE VIEW fr_ok_v AS SELECT 7 AS v;",
            )
            .unwrap();
        }

        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics.clone(), None, None);
        let txns = TransactionManager::new(60, metrics.clone());
        let prepared_store = PreparedStore::new(60, engine.memory_budget.clone(), metrics);
        let write_execs = WriteExecRegistry::new();
        let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);

        let user_auth = AuthResult {
            username: "u1".to_string(),
            role: "user".to_string(),
        };

        let tid = txns.begin(engine.clone(), "u1", "user").await.unwrap();

        let blocked_sqls = [
            "PIVOT (SELECT 'A' AS k, 1 AS v) ON k USING SUM(v)",
            "SELECT * FROM fr_bad_v",
            "SELECT * FROM memory.fr_bad_v",
            "SELECT * FROM duckdb_logs",
            "SELECT * FROM system.duckdb_logs",
            "PRAGMA table_info('fr_bad_v')",
            "PRAGMA table_info('system.duckdb_logs')",
            "SELECT * FROM pragma_table_info('fr_bad_v')",
            "SELECT * FROM pragma_table_info('system.duckdb_logs')",
            "SELECT * FROM duckdb_columns()",
            "SELECT * FROM information_schema.columns",
            "SELECT * FROM range(sleep_ms(10))",
            "SELECT * FROM query('SELECT 1')",
            "SELECT * FROM query_table('fr_ok_v')",
            "SELECT * FROM read_parquet(?)",
            "EXPLAIN SELECT * FROM range(sleep_ms(10))",
            "SELECT write_log('blocked')",
            "CREATE TEMP TABLE fr_tmp (x INT)",
            "INSERT INTO fr_tbl VALUES (2)",
        ];

        for sql in blocked_sqls {
            // Entry 1a: Flight GetFlightInfoStatement (pooled & txn)
            for txn_opt in [None, Some(tid.clone())] {
                let mut req = Request::new(FlightDescriptor::default());
                req.extensions_mut().insert(user_auth.clone());
                let cmd = CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: txn_opt.clone().map(Into::into),
                };
                assert!(
                    get_flight_info_statement(&executor, &txns, &write_execs, &signer, cmd, req)
                        .await
                        .is_err(),
                    "GetFlightInfoStatement must reject '{sql}'"
                );

                // Entry 1b: Flight CreatePreparedStatement (pooled & txn)
                let mut act_req = Request::new(Action::default());
                act_req.extensions_mut().insert(user_auth.clone());
                let prep_cmd = ActionCreatePreparedStatementRequest {
                    query: sql.to_string(),
                    transaction_id: txn_opt.clone().map(Into::into),
                };
                assert!(
                    do_action_create_prepared_statement(
                        &executor,
                        &txns,
                        &prepared_store,
                        &signer,
                        prep_cmd,
                        act_req
                    )
                    .await
                    .is_err(),
                    "CreatePreparedStatement must reject '{sql}'"
                );

                // Entry 2: Flight DoGetStatement (even with a valid signed ticket!)
                let signed = signer
                    .sign_handle(
                        *uuid::Uuid::new_v4().as_bytes(),
                        HandleKind::Statement,
                        Some(sql),
                        None,
                        txn_opt.clone(),
                        false,
                        None,
                        "u1",
                        "user",
                        300,
                    )
                    .unwrap();
                let mut dg_req = Request::new(Ticket::default());
                dg_req.extensions_mut().insert(user_auth.clone());
                let dg_ticket = TicketStatementQuery {
                    statement_handle: signed.into(),
                };
                assert!(
                    do_get_statement(&executor, &txns, &write_execs, &signer, dg_ticket, dg_req)
                        .await
                        .is_err(),
                    "DoGetStatement must reject '{sql}'"
                );
            }
        }

        // Entry 4: Flight DoPutStatementUpdate (pooled & txn)
        for txn_opt in [None, Some(tid.clone())] {
            let upd_cmd = CommandStatementUpdate {
                query: "INSERT INTO fr_tbl VALUES (3)".to_string(),
                transaction_id: txn_opt.map(Into::into),
            };
            let err = do_put_statement_update_inner(&executor, &txns, upd_cmd, "u1", "user", None)
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::PermissionDenied);
        }

        // ZERO binder entry, ZERO probe, ZERO spool, ZERO stream, ZERO update starts across ALL 4 Flight entries!
        assert_eq!(executor.exec_audit_counters().snapshot(), (0, 0, 0, 0, 0));

        // Valid Txn Prepare via Flight router enters binder once (`1`) and incurs 0 txn_probe_starts!
        let mut ok_req = Request::new(FlightDescriptor::default());
        ok_req.extensions_mut().insert(user_auth.clone());
        let ok_cmd = CommandStatementQuery {
            query: "SELECT * FROM fr_ok_v".to_string(),
            transaction_id: Some(tid.clone().into()),
        };
        assert!(get_flight_info_statement(&executor, &txns, &write_execs, &signer, ok_cmd, ok_req)
            .await
            .is_ok());
        assert_eq!(executor.exec_audit_counters().snapshot(), (1, 0, 0, 0, 0));

        txns.end(&tid, true, "u1", "user").await.unwrap();

        // Sequence untouched (first nextval == 1) and table still has 1 row
        let conn = engine.open_dedicated_connection().unwrap();
        let seq_val: i64 = conn.query_row("SELECT nextval('fr_seq')", [], |r| r.get(0)).unwrap();
        let tbl_cnt: i64 = conn.query_row("SELECT COUNT(*) FROM fr_tbl", [], |r| r.get(0)).unwrap();
        assert_eq!(seq_val, 1);
        assert_eq!(tbl_cnt, 1);
    }

    async fn bind_param_batch_for_test(
        executor: &Executor,
        txns: &TransactionManager,
        prepared_store: &PreparedStore,
        signer: &TicketSigner,
        handle: &[u8],
        batch: RecordBatch,
        auth: &AuthResult,
        is_grpc_java: bool,
    ) -> Result<DoPutPreparedStatementResult, Status> {
        let payload = signer.verify_handle(handle).map_err(Status::from)?;
        authorize_handle(&payload, &auth.username, &auth.role, HandleKind::Prepared)?;
        let res = executor
            .engine
            .memory_budget
            .try_reserve(estimate_expanded_param_bytes(&batch))
            .map_err(Status::resource_exhausted)?;
        let bundle = Arc::new(ReservedBatches::new(vec![batch], res));
        do_put_prepared_statement_query_inner(
            executor,
            txns,
            prepared_store,
            signer,
            payload,
            bundle,
            &auth.username,
            &auth.role,
            None,
            is_grpc_java,
        )
        .await
    }

    #[tokio::test]
    async fn test_fa_p1_02_jdbc_h0_stale_ticket_rejected_after_rebind_and_cross_pod() {
        use arrow::array::Int32Array;
        use arrow_schema::{DataType, Field};
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::StreamExt;

        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics.clone(), None, None);
        let txns = TransactionManager::new(60, metrics.clone());
        let prepared_store = PreparedStore::new(60, engine.memory_budget.clone(), metrics.clone());
        let write_execs = WriteExecRegistry::new();
        let shared_key = b"shared-hmac-secret-key-32-bytes!".to_vec();
        let signer_pod_a = TicketSigner::new(shared_key.clone(), None);
        let signer_pod_b = TicketSigner::new(shared_key, None);
        let auth = AuthResult {
            username: "root".into(),
            role: "admin".into(),
        };

        // 1. CreatePreparedStatement on Pod A -> JDBC H0 (`bind_id == None`, `origin_pod_id == Pod A`)
        let mut create_req = Request::new(Action::default());
        create_req.extensions_mut().insert(auth.clone());
        let created = do_action_create_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &signer_pod_a,
            ActionCreatePreparedStatementRequest {
                query: "SELECT CAST(? AS INTEGER) AS v".into(),
                transaction_id: None,
            },
            create_req,
        )
        .await
        .unwrap();
        let h0 = created.prepared_statement_handle;

        let p_schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int32, false)]));
        let batch_a = RecordBatch::try_new(p_schema.clone(), vec![Arc::new(Int32Array::from(vec![100]))]).unwrap();
        let batch_b = RecordBatch::try_new(p_schema.clone(), vec![Arc::new(Int32Array::from(vec![200]))]).unwrap();

        // 2. JDBC `grpc-java` binds A=100 on Pod A -> returns `None` handle (0-leak JDBC 16 compat!)
        let put_a = bind_param_batch_for_test(
            &executor,
            &txns,
            &prepared_store,
            &signer_pod_a,
            &h0,
            batch_a.clone(),
            &auth,
            true,
        )
        .await
        .unwrap();
        assert!(put_a.prepared_statement_handle.is_none());

        // 3. GetFlightInfo(H0) captures `bind_id_A` under lock and mints fresh DoGet ticket `ticket_a`
        let mut fi_req = Request::new(FlightDescriptor::default());
        fi_req.extensions_mut().insert(auth.clone());
        let fi_a = get_flight_info_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &write_execs,
            &signer_pod_a,
            CommandPreparedStatementQuery {
                prepared_statement_handle: h0.clone(),
            },
            fi_req,
        )
        .await
        .unwrap()
        .into_inner();
        let ticket_a_bytes = fi_a.endpoint[0].ticket.as_ref().unwrap().ticket.clone();
        let any_a = arrow_flight::sql::Any::decode(ticket_a_bytes).unwrap();
        let cmd_a: CommandPreparedStatementQuery = any_a.unpack().unwrap().unwrap();

        // 4. Rebind H0 to B=200 BEFORE consuming `ticket_a`!
        bind_param_batch_for_test(
            &executor,
            &txns,
            &prepared_store,
            &signer_pod_a,
            &h0,
            batch_b,
            &auth,
            true,
        )
        .await
        .unwrap();

        // 5. Consuming stale `ticket_a` MUST fail closed with FAILED_PRECONDITION (NEVER read B=200!)
        let mut dg_stale = Request::new(Ticket::default());
        dg_stale.extensions_mut().insert(auth.clone());
        let err_stale = do_get_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &write_execs,
            &signer_pod_a,
            cmd_a.clone(),
            dg_stale,
        )
        .await
        .err()
        .expect("FA-P1-02 VIOLATED: stale JDBC H0 ticket was not rejected after rebind!");
        assert_eq!(err_stale.code(), tonic::Code::FailedPrecondition);

        // 6. Rebind back to A=100 (A->B->A2): original `ticket_a` MUST STILL be rejected!
        bind_param_batch_for_test(
            &executor,
            &txns,
            &prepared_store,
            &signer_pod_a,
            &h0,
            batch_a,
            &auth,
            true,
        )
        .await
        .unwrap();
        let mut dg_aba = Request::new(Ticket::default());
        dg_aba.extensions_mut().insert(auth.clone());
        assert_eq!(
            do_get_prepared_statement(
                &executor,
                &txns,
                &prepared_store,
                &write_execs,
                &signer_pod_a,
                cmd_a,
                dg_aba,
            )
            .await
            .err()
            .unwrap()
            .code(),
            tonic::Code::FailedPrecondition
        );

        // 7. Fresh GetFlightInfo(H0) -> ticket_a2 -> DoGet on Pod B MUST fail with UNAVAILABLE,
        //    and DoGet on Pod A MUST succeed and return 100!
        let mut fi_req2 = Request::new(FlightDescriptor::default());
        fi_req2.extensions_mut().insert(auth.clone());
        let fi_a2 = get_flight_info_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &write_execs,
            &signer_pod_a,
            CommandPreparedStatementQuery {
                prepared_statement_handle: h0,
            },
            fi_req2,
        )
        .await
        .unwrap()
        .into_inner();
        let any_a2 = arrow_flight::sql::Any::decode(
            fi_a2.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
        )
        .unwrap();
        let cmd_a2: CommandPreparedStatementQuery = any_a2.unpack().unwrap().unwrap();

        let mut dg_pod_b = Request::new(Ticket::default());
        dg_pod_b.extensions_mut().insert(auth.clone());
        assert_eq!(
            do_get_prepared_statement(
                &executor,
                &txns,
                &prepared_store,
                &write_execs,
                &signer_pod_b,
                cmd_a2.clone(),
                dg_pod_b,
            )
            .await
            .err()
            .unwrap()
            .code(),
            tonic::Code::Unavailable
        );

        let mut dg_ok = Request::new(Ticket::default());
        dg_ok.extensions_mut().insert(auth.clone());
        let mut stream = do_get_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &write_execs,
            &signer_pod_a,
            cmd_a2,
            dg_ok,
        )
        .await
        .unwrap()
        .into_inner();
        let mut frames = 0usize;
        while let Some(item) = stream.next().await {
            item.unwrap();
            frames += 1;
        }
        assert!(frames >= 2);
    }

    #[tokio::test]
    async fn test_fa_p1_05_atomic_caps_coalesced_rebuild_and_conditional_ttl() {
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        let mut cfg = EngineConfig::default();
        cfg.run_mode = RunMode::MultiInstance;
        let engine = Arc::new(Engine::open(cfg).unwrap());
        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(32, tokio_util::sync::CancellationToken::new()));
        let executor = Arc::new(Executor::new(engine.clone(), gate, metrics.clone(), None, None));
        let txns = Arc::new(TransactionManager::with_max_open(60, 3, metrics.clone()));
        let prepared_store = Arc::new(PreparedStore::with_max_entries(
            1,
            3,
            engine.memory_budget.clone(),
            metrics,
        ));
        let write_execs = Arc::new(WriteExecRegistry::new());
        let signer = Arc::new(TicketSigner::new(
            b"secret-key-32-bytes-long-xxxxxxx".to_vec(),
            None,
        ));
        let auth = AuthResult {
            username: "admin".into(),
            role: "admin".into(),
        };

        // 1. Concurrent TransactionManager::begin with cap=3 -> strictly <= 3 succeed, reserved == 3
        let mut txn_futs = Vec::new();
        for _ in 0..10 {
            let t = txns.clone();
            let e = engine.clone();
            txn_futs.push(tokio::spawn(async move { t.begin(e, "admin", "admin").await }));
        }
        let mut opened_txns = Vec::new();
        for f in txn_futs {
            if let Ok(tid) = f.await.unwrap() {
                opened_txns.push(tid);
            }
        }
        assert_eq!(opened_txns.len(), 3);
        assert_eq!(txns.reserved_count(), 3);
        for tid in opened_txns {
            txns.end(&tid, false, "admin", "admin").await.unwrap();
        }
        assert_eq!(txns.reserved_count(), 0);

        // 2. Concurrent CreatePreparedStatement with cap=3 -> strictly <= 3 succeed, reserved == 3
        let mut ps_futs = Vec::new();
        for _ in 0..10 {
            let ex = executor.clone();
            let tx = txns.clone();
            let ps = prepared_store.clone();
            let sg = signer.clone();
            let au = auth.clone();
            ps_futs.push(tokio::spawn(async move {
                let mut req = Request::new(Action::default());
                req.extensions_mut().insert(au);
                do_action_create_prepared_statement(
                    &ex,
                    &tx,
                    &ps,
                    &sg,
                    ActionCreatePreparedStatementRequest {
                        query: "SELECT 1 AS a".into(),
                        transaction_id: None,
                    },
                    req,
                )
                .await
            }));
        }
        let mut created_handles = Vec::new();
        for f in ps_futs {
            if let Ok(res) = f.await.unwrap() {
                created_handles.push(res.prepared_statement_handle);
            }
        }
        assert_eq!(created_handles.len(), 3);
        assert_eq!(prepared_store.len(), 3);
        assert_eq!(prepared_store.reserved_slots(), 3);

        // Close all 3 -> slots and memory budget return to 0!
        for h in created_handles {
            let mut req = Request::new(Action::default());
            req.extensions_mut().insert(auth.clone());
            do_action_close_prepared_statement(
                &executor,
                &prepared_store,
                &signer,
                ActionClosePreparedStatementRequest {
                    prepared_statement_handle: h,
                },
                req,
            )
            .await
            .unwrap();
        }
        assert_eq!(prepared_store.reserved_slots(), 0);
        assert_eq!(engine.memory_budget.used_bytes(), 0);

        // 3. Concurrent cross-pod GetFlightInfo miss for SAME handle ID -> coalesced into 1 entry & 1 slot!
        let cross_id = *uuid::Uuid::new_v4().as_bytes();
        let cross_handle = signer
            .sign_handle(
                cross_id,
                HandleKind::Prepared,
                Some("SELECT 42 AS answer"),
                None,
                None,
                false,
                None,
                "admin",
                "admin",
                300,
            )
            .unwrap();
        let mut rebuild_futs = Vec::new();
        for _ in 0..8 {
            let ex = executor.clone();
            let tx = txns.clone();
            let ps = prepared_store.clone();
            let we = write_execs.clone();
            let sg = signer.clone();
            let au = auth.clone();
            let ch = cross_handle.clone();
            rebuild_futs.push(tokio::spawn(async move {
                let mut req = Request::new(FlightDescriptor::default());
                req.extensions_mut().insert(au);
                get_flight_info_prepared_statement(
                    &ex,
                    &tx,
                    &ps,
                    &we,
                    &sg,
                    CommandPreparedStatementQuery {
                        prepared_statement_handle: ch.into(),
                    },
                    req,
                )
                .await
            }));
        }
        for f in rebuild_futs {
            f.await.unwrap().unwrap();
        }
        assert_eq!(prepared_store.len(), 1);
        assert_eq!(prepared_store.reserved_slots(), 1);

        // 4. Conditional TTL cleanup evicts idle entry after 1.1s and refunds reserved_slots to 0
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert_eq!(prepared_store.cleanup_expired(), 1);
        assert_eq!(prepared_store.reserved_slots(), 0);
        assert_eq!(engine.memory_budget.used_bytes(), 0);
    }

    #[tokio::test]
    async fn test_fa_p1_14_write_query_ticket_executes_at_most_once() {
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::StreamExt;

        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE TABLE w_once (v INT);").unwrap();
        }
        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics.clone(), None, None);
        let txns = TransactionManager::new(60, metrics.clone());
        let prepared_store = PreparedStore::new(60, engine.memory_budget.clone(), metrics);
        let write_execs = WriteExecRegistry::new();
        let shared_key = b"shared-hmac-secret-key-32-bytes!".to_vec();
        let signer_a = TicketSigner::new(shared_key.clone(), None);
        let signer_b = TicketSigner::new(shared_key, None);
        let auth = AuthResult {
            username: "admin".into(),
            role: "admin".into(),
        };

        // 1. StatementQuery write (`INSERT INTO w_once VALUES (1)`) -> GetFlightInfo -> DoGet once
        let mut fi_req = Request::new(FlightDescriptor::default());
        fi_req.extensions_mut().insert(auth.clone());
        let fi = get_flight_info_statement(
            &executor,
            &txns,
            &write_execs,
            &signer_a,
            CommandStatementQuery {
                query: "INSERT INTO w_once VALUES (1)".into(),
                transaction_id: None,
            },
            fi_req,
        )
        .await
        .unwrap()
        .into_inner();
        let any = arrow_flight::sql::Any::decode(
            fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
        )
        .unwrap();
        let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();

        // First DoGet succeeds
        let mut dg1 = Request::new(Ticket::default());
        dg1.extensions_mut().insert(auth.clone());
        let mut st = do_get_statement(
            &executor,
            &txns,
            &write_execs,
            &signer_a,
            stmt_ticket.clone(),
            dg1,
        )
        .await
        .unwrap()
        .into_inner();
        while let Some(item) = st.next().await {
            item.unwrap();
        }

        // Replay SAME ticket on Pod A -> MUST fail with FAILED_PRECONDITION!
        let mut dg2 = Request::new(Ticket::default());
        dg2.extensions_mut().insert(auth.clone());
        assert_eq!(
            do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer_a,
                stmt_ticket.clone(),
                dg2,
            )
            .await
            .err()
            .unwrap()
            .code(),
            tonic::Code::FailedPrecondition
        );

        // Replay SAME ticket on Pod B -> MUST fail with FAILED_PRECONDITION!
        let mut dg3 = Request::new(Ticket::default());
        dg3.extensions_mut().insert(auth.clone());
        assert_eq!(
            do_get_statement(&executor, &txns, &write_execs, &signer_b, stmt_ticket, dg3)
                .await
                .err()
                .unwrap()
                .code(),
            tonic::Code::FailedPrecondition
        );

        // 2. PreparedStatement write (`INSERT INTO w_once VALUES (2) RETURNING v`) executes at most once!
        let mut cr_req = Request::new(Action::default());
        cr_req.extensions_mut().insert(auth.clone());
        let ps_res = do_action_create_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &signer_a,
            ActionCreatePreparedStatementRequest {
                query: "INSERT INTO w_once VALUES (2) RETURNING v".into(),
                transaction_id: None,
            },
            cr_req,
        )
        .await
        .unwrap();
        let mut pfi_req = Request::new(FlightDescriptor::default());
        pfi_req.extensions_mut().insert(auth.clone());
        let pfi = get_flight_info_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &write_execs,
            &signer_a,
            CommandPreparedStatementQuery {
                prepared_statement_handle: ps_res.prepared_statement_handle,
            },
            pfi_req,
        )
        .await
        .unwrap()
        .into_inner();
        let pany = arrow_flight::sql::Any::decode(
            pfi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
        )
        .unwrap();
        let pcmd: CommandPreparedStatementQuery = pany.unpack().unwrap().unwrap();

        let mut pdg1 = Request::new(Ticket::default());
        pdg1.extensions_mut().insert(auth.clone());
        let mut pst = do_get_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &write_execs,
            &signer_a,
            pcmd.clone(),
            pdg1,
        )
        .await
        .unwrap()
        .into_inner();
        while let Some(item) = pst.next().await {
            item.unwrap();
        }

        // Replay prepared write ticket -> MUST fail with FAILED_PRECONDITION!
        let mut pdg2 = Request::new(Ticket::default());
        pdg2.extensions_mut().insert(auth);
        assert_eq!(
            do_get_prepared_statement(
                &executor,
                &txns,
                &prepared_store,
                &write_execs,
                &signer_a,
                pcmd,
                pdg2,
            )
            .await
            .err()
            .unwrap()
            .code(),
            tonic::Code::FailedPrecondition
        );

        // Final proof: strictly 2 rows inserted total (1 from StatementQuery + 1 from Prepared RETURNING)
        let conn = engine.open_dedicated_connection().unwrap();
        let cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM w_once", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 2, "FA-P1-14 VIOLATED: replayed write ticket executed more than once!");
    }

    #[tokio::test]
    async fn test_r3_h0_empty_param_update_doget_ticket_and_write_registry_cap() {
        use arrow::array::Int32Array;
        use arrow_schema::{DataType, Field};
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE TABLE r3_upd_tbl (v INT);").unwrap();
        }
        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics.clone(), None, None);
        let txns = TransactionManager::new(60, metrics.clone());
        let prepared_store = PreparedStore::new(60, engine.memory_budget.clone(), metrics);
        let write_execs = WriteExecRegistry::with_limits(2, Duration::from_secs(60));
        let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
        let auth = AuthResult {
            username: "admin".into(),
            role: "admin".into(),
        };

        // 1. FA-P1-02: Raw H0 passed directly to DoGetPreparedStatement (bypassing GetFlightInfo) rejected!
        let mut cr_q = Request::new(Action::default());
        cr_q.extensions_mut().insert(auth.clone());
        let h0_q = do_action_create_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &signer,
            ActionCreatePreparedStatementRequest {
                query: "SELECT 1 AS a".into(),
                transaction_id: None,
            },
            cr_q,
        )
        .await
        .unwrap()
        .prepared_statement_handle;

        let mut dg_raw = Request::new(Ticket::default());
        dg_raw.extensions_mut().insert(auth.clone());
        assert_eq!(
            do_get_prepared_statement(
                &executor,
                &txns,
                &prepared_store,
                &write_execs,
                &signer,
                CommandPreparedStatementQuery {
                    prepared_statement_handle: h0_q,
                },
                dg_raw,
            )
            .await
            .err()
            .unwrap()
            .code(),
            tonic::Code::FailedPrecondition
        );

        // 2. FA-P1-02: Empty-batch parameterized DoPutPreparedStatementUpdate with raw H0 rejected,
        //    whereas pinned H1 OR inline params succeed cleanly!
        let mut cr_u = Request::new(Action::default());
        cr_u.extensions_mut().insert(auth.clone());
        let h0_u = do_action_create_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &signer,
            ActionCreatePreparedStatementRequest {
                query: "INSERT INTO r3_upd_tbl VALUES (?)".into(),
                transaction_id: None,
            },
            cr_u,
        )
        .await
        .unwrap()
        .prepared_statement_handle;

        let p_schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int32, false)]));
        let batch_1 = RecordBatch::try_new(p_schema.clone(), vec![Arc::new(Int32Array::from(vec![11]))]).unwrap();
        let put_res = bind_param_batch_for_test(
            &executor,
            &txns,
            &prepared_store,
            &signer,
            &h0_u,
            batch_1.clone(),
            &auth,
            false,
        )
        .await
        .unwrap();
        let h1_pinned = put_res.prepared_statement_handle.unwrap();

        // Raw H0 with empty inline batch MUST fail with FAILED_PRECONDITION!
        let h0_payload = signer.verify_handle(&h0_u).unwrap();
        let empty_bundle = Arc::new(ReservedBatches::empty(engine.memory_budget.clone()));
        assert_eq!(
            do_put_prepared_statement_update_inner(
                &executor,
                &txns,
                &prepared_store,
                &signer,
                h0_payload,
                empty_bundle.clone(),
                "admin",
                "admin",
                None,
            )
            .await
            .unwrap_err()
            .code(),
            tonic::Code::FailedPrecondition
        );

        // Pinned H1 with empty inline batch succeeds & inserts 11!
        let h1_payload = signer.verify_handle(&h1_pinned).unwrap();
        do_put_prepared_statement_update_inner(
            &executor,
            &txns,
            &prepared_store,
            &signer,
            h1_payload,
            empty_bundle,
            "admin",
            "admin",
            None,
        )
        .await
        .unwrap();

        // Inline batch on raw H0 succeeds & inserts 22!
        let batch_2 = RecordBatch::try_new(p_schema, vec![Arc::new(Int32Array::from(vec![22]))]).unwrap();
        let r2 = engine.memory_budget.try_reserve(estimate_expanded_param_bytes(&batch_2)).unwrap();
        let inline_bundle = Arc::new(ReservedBatches::new(vec![batch_2], r2));
        let h0_payload2 = signer.verify_handle(&h0_u).unwrap();
        do_put_prepared_statement_update_inner(
            &executor,
            &txns,
            &prepared_store,
            &signer,
            h0_payload2,
            inline_bundle,
            "admin",
            "admin",
            None,
        )
        .await
        .unwrap();

        let conn = engine.open_dedicated_connection().unwrap();
        let sum: i64 = conn
            .query_row("SELECT SUM(v) FROM r3_upd_tbl", [], |r| r.get(0))
            .unwrap();
        assert_eq!(sum, 33);

        // 3. R2-P2-02: WriteExecRegistry atomic cap + RAII rollback on uncommitted guard drop!
        let id1 = [1u8; 16];
        let id2 = [2u8; 16];
        let id3 = [3u8; 16];
        {
            let g_abort = write_execs.register_pending_guard(id1, "admin", "admin").unwrap();
            assert_eq!(write_execs.active_len(), 1);
            drop(g_abort); // Simulates signing failure -> rolls back cleanly!
        }
        assert_eq!(write_execs.active_len(), 0);
        assert_eq!(write_execs.queue_len(), 0, "R2-P2-02: uncommitted guard drop must not pollute expiry_queue!");
        write_execs.register_pending_guard(id1, "admin", "admin").unwrap().commit();
        write_execs.register_pending_guard(id2, "admin", "admin").unwrap().commit();
        assert_eq!(write_execs.active_len(), 2);
        assert_eq!(
            write_execs.register_pending_guard(id3, "admin", "admin").err().unwrap().code(),
            tonic::Code::ResourceExhausted
        );
        // R3-P1-02: Claiming immediately removes pending slot & frees capacity while still rejecting replay!
        write_execs.claim_once(&id1, "admin", "admin").unwrap();
        assert_eq!(write_execs.active_len(), 1);
        assert_eq!(
            write_execs.claim_once(&id1, "admin", "admin").unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        // Now id3 fits immediately without waiting 7200s!
        write_execs.register_pending_guard(id3, "admin", "admin").unwrap().commit();
        assert_eq!(write_execs.active_len(), 2);

        // Short-TTL registry evicts expired unclaimed entries cleanly and clears queue_len to 0
        let short_reg = WriteExecRegistry::with_limits(2, Duration::from_millis(20));
        short_reg.register_pending_guard(id1, "admin", "admin").unwrap().commit();
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(short_reg.cleanup_expired(), 1);
        assert_eq!(short_reg.active_len(), 0);
        assert_eq!(short_reg.queue_len(), 0);
    }

    #[tokio::test]
    async fn test_r3_fa_p1_14_nextval_direct_view_and_prepared_at_most_once() {
        use arrow::array::Int64Array;
        use arrow_schema::{DataType, Field};
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::StreamExt;

        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch(
                "CREATE SEQUENCE s_r3 START 1;
                 CREATE VIEW v_seq_r3 AS SELECT nextval('s_r3') AS n;",
            )
            .unwrap();
        }
        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics.clone(), None, None);
        let txns = TransactionManager::new(60, metrics.clone());
        let prepared_store = PreparedStore::new(60, engine.memory_budget.clone(), metrics);
        let write_execs = WriteExecRegistry::new();
        let signer = TicketSigner::new(b"shared-hmac-secret-key-32-bytes!".to_vec(), None);
        let auth = AuthResult {
            username: "admin".into(),
            role: "admin".into(),
        };

        // 1. Direct `SELECT nextval('s_r3')` via StatementQuery -> 1st DoGet succeeds, 2nd replay fails!
        for sql in ["SELECT nextval('s_r3') AS n", "SELECT * FROM v_seq_r3"] {
            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.into(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();

            let mut dg1 = Request::new(Ticket::default());
            dg1.extensions_mut().insert(auth.clone());
            let mut st1 = do_get_statement(&executor, &txns, &write_execs, &signer, stmt_ticket.clone(), dg1)
                .await
                .unwrap()
                .into_inner();
            while let Some(item) = st1.next().await {
                item.unwrap();
            }

            let mut dg2 = Request::new(Ticket::default());
            dg2.extensions_mut().insert(auth.clone());
            assert_eq!(
                do_get_statement(&executor, &txns, &write_execs, &signer, stmt_ticket, dg2)
                    .await
                    .err()
                    .unwrap()
                    .code(),
                tonic::Code::FailedPrecondition,
                "FA-P1-14 VIOLATED: side-effecting query '{sql}' allowed DoGet replay!"
            );
        }

        // 2. Parameterized prepared `SELECT nextval('s_r3') + CAST(? AS BIGINT)` -> at-most-once!
        let mut cr_req = Request::new(Action::default());
        cr_req.extensions_mut().insert(auth.clone());
        let ps = do_action_create_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &signer,
            ActionCreatePreparedStatementRequest {
                query: "SELECT nextval('s_r3') + CAST(? AS BIGINT) AS n".into(),
                transaction_id: None,
            },
            cr_req,
        )
        .await
        .unwrap();
        let p_schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int64, false)]));
        let p_batch = RecordBatch::try_new(p_schema, vec![Arc::new(Int64Array::from(vec![100]))]).unwrap();
        let bound = bind_param_batch_for_test(
            &executor,
            &txns,
            &prepared_store,
            &signer,
            &ps.prepared_statement_handle,
            p_batch,
            &auth,
            false,
        )
        .await
        .unwrap();
        let h1 = bound.prepared_statement_handle.unwrap();

        let mut pfi_req = Request::new(FlightDescriptor::default());
        pfi_req.extensions_mut().insert(auth.clone());
        let pfi = get_flight_info_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &write_execs,
            &signer,
            CommandPreparedStatementQuery {
                prepared_statement_handle: h1,
            },
            pfi_req,
        )
        .await
        .unwrap()
        .into_inner();
        let pany = arrow_flight::sql::Any::decode(
            pfi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
        )
        .unwrap();
        let pcmd: CommandPreparedStatementQuery = pany.unpack().unwrap().unwrap();

        let mut pdg1 = Request::new(Ticket::default());
        pdg1.extensions_mut().insert(auth.clone());
        let mut pst1 = do_get_prepared_statement(
            &executor,
            &txns,
            &prepared_store,
            &write_execs,
            &signer,
            pcmd.clone(),
            pdg1,
        )
        .await
        .unwrap()
        .into_inner();
        while let Some(item) = pst1.next().await {
            item.unwrap();
        }

        let mut pdg2 = Request::new(Ticket::default());
        pdg2.extensions_mut().insert(auth.clone());
        assert_eq!(
            do_get_prepared_statement(
                &executor,
                &txns,
                &prepared_store,
                &write_execs,
                &signer,
                pcmd,
                pdg2,
            )
            .await
            .err()
            .unwrap()
            .code(),
            tonic::Code::FailedPrecondition,
            "FA-P1-14 VIOLATED: prepared nextval query allowed DoGet replay!"
        );

        // Sequence advanced strictly 3 times (1 direct + 1 view + 1 prepared), so nextval is 4!
        let conn = engine.open_dedicated_connection().unwrap();
        let cur_next: i64 = conn
            .query_row("SELECT nextval('s_r3')", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cur_next, 4, "FA-P1-14: sequence must advance strictly once per query!");

        // 3. Pure side-effect-free `SELECT 1` remains replayable!
        let mut pure_fi_req = Request::new(FlightDescriptor::default());
        pure_fi_req.extensions_mut().insert(auth.clone());
        let pure_fi = get_flight_info_statement(
            &executor,
            &txns,
            &write_execs,
            &signer,
            CommandStatementQuery {
                query: "SELECT 1 AS ok".into(),
                transaction_id: None,
            },
            pure_fi_req,
        )
        .await
        .unwrap()
        .into_inner();
        let pure_any = arrow_flight::sql::Any::decode(
            pure_fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
        )
        .unwrap();
        let pure_ticket: TicketStatementQuery = pure_any.unpack().unwrap().unwrap();
        for _ in 0..2 {
            let mut dg = Request::new(Ticket::default());
            dg.extensions_mut().insert(auth.clone());
            let mut st = do_get_statement(&executor, &txns, &write_execs, &signer, pure_ticket.clone(), dg)
                .await
                .unwrap()
                .into_inner();
            while let Some(item) = st.next().await {
                item.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn test_r4_param_upload_timeout_waiter_cap_txn_registry_and_stale_spool() {
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::StreamExt;
        use tokio_stream::wrappers::ReceiverStream;

        // 1. R3-P1-01: Paused parameter uploads MUST time out on idle/deadline, cap waiters,
        //    release permits + memory budget cleanly, and allow subsequent uploads to succeed!
        let sem = Arc::new(Semaphore::new(2));
        let waiters = Arc::new(AtomicUsize::new(0));
        let budget = Arc::new(MemoryBudget::new(16 * 1024 * 1024));

        // Spawn 2 paused uploads holding both permits (idle_timeout = 80ms)
        let (_tx1, rx1) = tokio::sync::mpsc::channel::<Result<FlightData, Status>>(1);
        let (_tx2, rx2) = tokio::sync::mpsc::channel::<Result<FlightData, Status>>(1);
        let f1 = tokio::spawn(collect_flight_data_batches_from_stream(
            ReceiverStream::new(rx1),
            sem.clone(),
            waiters.clone(),
            1, // max_waiters = 1 so 4th call immediately gets RESOURCE_EXHAUSTED!
            budget.clone(),
            Instant::now() + Duration::from_secs(2),
            Duration::from_millis(80),
        ));
        let f2 = tokio::spawn(collect_flight_data_batches_from_stream(
            ReceiverStream::new(rx2),
            sem.clone(),
            waiters.clone(),
            1,
            budget.clone(),
            Instant::now() + Duration::from_secs(2),
            Duration::from_millis(80),
        ));
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert_eq!(sem.available_permits(), 0);

        // 3rd call enters waiter queue with short deadline (30ms) -> DeadlineExceeded!
        let (_tx3, rx3) = tokio::sync::mpsc::channel::<Result<FlightData, Status>>(1);
        let f3 = tokio::spawn(collect_flight_data_batches_from_stream(
            ReceiverStream::new(rx3),
            sem.clone(),
            waiters.clone(),
            1,
            budget.clone(),
            Instant::now() + Duration::from_millis(35),
            Duration::from_millis(80),
        ));
        tokio::time::sleep(Duration::from_millis(10)).await;

        // 4th call while waiter queue (cap=1) is full -> immediate RESOURCE_EXHAUSTED!
        let (_tx4, rx4) = tokio::sync::mpsc::channel::<Result<FlightData, Status>>(1);
        let err4 = collect_flight_data_batches_from_stream(
            ReceiverStream::new(rx4),
            sem.clone(),
            waiters.clone(),
            1,
            budget.clone(),
            Instant::now() + Duration::from_secs(2),
            Duration::from_millis(80),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(err4.code(), tonic::Code::ResourceExhausted);

        assert_eq!(f3.await.unwrap().err().unwrap().code(), tonic::Code::DeadlineExceeded);
        assert_eq!(f1.await.unwrap().err().unwrap().code(), tonic::Code::DeadlineExceeded);
        assert_eq!(f2.await.unwrap().err().unwrap().code(), tonic::Code::DeadlineExceeded);
        assert_eq!(sem.available_permits(), 2);
        assert_eq!(waiters.load(Ordering::Acquire), 0);
        assert_eq!(budget.used_bytes(), 0);

        // Subsequent normal empty upload succeeds immediately!
        let (tx_ok, rx_ok) = tokio::sync::mpsc::channel::<Result<FlightData, Status>>(1);
        drop(tx_ok);
        let ok_res = collect_flight_data_batches_from_stream(
            ReceiverStream::new(rx_ok),
            sem,
            waiters,
            1,
            budget.clone(),
            Instant::now() + Duration::from_secs(2),
            Duration::from_millis(80),
        )
        .await
        .unwrap();
        assert!(ok_res.batches().is_empty());
        assert_eq!(budget.used_bytes(), 0);

        // 2. R3-P1-02: Continuous RW-txn SELECTs far exceeding WriteExecRegistry cap (2) NEVER exhaust!
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE TABLE r4_txn_tbl (v INT);").unwrap();
        }
        let metrics = MetricsState::new().metrics;
        let gate = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let executor = Executor::new(engine.clone(), gate, metrics.clone(), None, None);
        let txns = TransactionManager::new(60, metrics.clone());
        let prepared_store = PreparedStore::new(60, engine.memory_budget.clone(), metrics);
        let tiny_write_execs = WriteExecRegistry::with_limits(2, Duration::from_secs(7200));
        let signer = TicketSigner::new(b"shared-hmac-secret-key-32-bytes!".to_vec(), None);
        let auth = AuthResult {
            username: "admin".into(),
            role: "admin".into(),
        };

        let tid = txns.begin(engine.clone(), "admin", "admin").await.unwrap();
        let mut first_ticket = None;
        for i in 0..15 {
            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &tiny_write_execs,
                &signer,
                CommandStatementQuery {
                    query: format!("SELECT {i} AS n"),
                    transaction_id: Some(tid.clone().into()),
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            if first_ticket.is_none() {
                first_ticket = Some(stmt_ticket.clone());
            }
            let mut dg = Request::new(Ticket::default());
            dg.extensions_mut().insert(auth.clone());
            let mut st = do_get_statement(&executor, &txns, &tiny_write_execs, &signer, stmt_ticket, dg)
                .await
                .unwrap()
                .into_inner();
            while let Some(item) = st.next().await {
                item.unwrap();
            }
        }
        assert_eq!(tiny_write_execs.active_len(), 0);
        // Replay of 1st consumed ticket STILL fails with FAILED_PRECONDITION!
        let mut dg_rep = Request::new(Ticket::default());
        dg_rep.extensions_mut().insert(auth.clone());
        assert_eq!(
            do_get_statement(&executor, &txns, &tiny_write_execs, &signer, first_ticket.unwrap(), dg_rep)
                .await
                .err()
                .unwrap()
                .code(),
            tonic::Code::FailedPrecondition
        );
        // Real write ticket inside txn ALSO still works cleanly!
        let mut fi_w = Request::new(FlightDescriptor::default());
        fi_w.extensions_mut().insert(auth.clone());
        let fi_w_res = get_flight_info_statement(
            &executor,
            &txns,
            &tiny_write_execs,
            &signer,
            CommandStatementQuery {
                query: "INSERT INTO r4_txn_tbl VALUES (1)".into(),
                transaction_id: Some(tid.clone().into()),
            },
            fi_w,
        )
        .await
        .unwrap()
        .into_inner();
        let w_any = arrow_flight::sql::Any::decode(
            fi_w_res.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
        )
        .unwrap();
        let w_ticket: TicketStatementQuery = w_any.unpack().unwrap().unwrap();
        let mut dg_w = Request::new(Ticket::default());
        dg_w.extensions_mut().insert(auth.clone());
        let mut st_w = do_get_statement(&executor, &txns, &tiny_write_execs, &signer, w_ticket, dg_w)
            .await
            .unwrap()
            .into_inner();
        while let Some(item) = st_w.next().await {
            item.unwrap();
        }
        txns.end(&tid, false, "admin", "admin").await.unwrap();

        // 3. FA-P2-10: Stale spooled ticket carrying old `spool_key` MUST fail with FAILED_PRECONDITION
        //    when the entry was rebuilt/evicted on the same pod (never consume a newer rebuilt spool)!
        let stale_id = *uuid::Uuid::new_v4().as_bytes();
        let stale_ticket = signer
            .sign_handle_full(
                stale_id,
                HandleKind::Prepared,
                Some("PIVOT (SELECT 1 AS a) ON a USING COUNT(*)"),
                Some(b"old_spool_key".to_vec()),
                None,
                false,
                None,
                false,
                true,
                None,
                "admin",
                "admin",
                300,
            )
            .unwrap();
        let mut dg_sp = Request::new(Ticket::default());
        dg_sp.extensions_mut().insert(auth);
        assert_eq!(
            do_get_prepared_statement(
                &executor,
                &txns,
                &prepared_store,
                &tiny_write_execs,
                &signer,
                CommandPreparedStatementQuery {
                    prepared_statement_handle: stale_ticket.into(),
                },
                dg_sp,
            )
            .await
            .err()
            .unwrap()
            .code(),
            tonic::Code::FailedPrecondition
        );
    }

    #[tokio::test]
    async fn test_r5_p2_expiry_index_overlap_peak_and_stream_metrics() {
        use arrow::array::Int32Array;
        use arrow_schema::{DataType, Field};
        use crate::middleware::metrics::MetricsState;

        // 1. R2-P2-02: Capacity 2 holding unconsumed head Ticket 1 while repeatedly registering
        //    and claiming slot 2 x 50 -> `active_len == 1` AND `queue_len == 1` (ZERO backlog!).
        let reg = WriteExecRegistry::with_limits(2, Duration::from_secs(300));
        let head_id = *uuid::Uuid::new_v4().as_bytes();
        let g_head = reg.register_pending_guard(head_id, "admin", "admin").unwrap();
        g_head.commit();
        assert_eq!(reg.active_len(), 1);
        assert_eq!(reg.queue_len(), 1);

        for _ in 0..50 {
            let id = *uuid::Uuid::new_v4().as_bytes();
            let g = reg.register_pending_guard(id, "admin", "admin").unwrap();
            g.commit();
            reg.claim_once(&id, "admin", "admin").unwrap();
        }
        assert_eq!(reg.active_len(), 1);
        assert_eq!(
            reg.queue_len(),
            1,
            "R2-P2-02 VIOLATED: claimed entries accumulated behind unconsumed head!"
        );

        // 2. R4-P2-01 + FA-P2-06: Two batches of size B streamed under tight 3B budget MUST
        //    complete cleanly (previous batch's 2B reservation released BEFORE pulling & reserving
        //    next batch's output IPC buffer -> never hits 4B!), record DoGet OK once, and refund to 0!
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        let vals: Vec<i32> = (0..1024).collect();
        let b1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vals.clone()))])
            .unwrap();
        let b2 = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vals))])
            .unwrap();
        let batch_sz = b1.get_array_memory_size().max(64);
        // Tight budget = 3 * batch_sz + 1024 (strictly < 4 * batch_sz = 16384, would fail before
        // R4-P2-01 fix while accommodating `schema_resident_res` + realistic IPC header metadata!)
        let tight_budget = Arc::new(MemoryBudget::new(batch_sz * 3 + 1024));
        let r1 = tight_budget.try_reserve(batch_sz).unwrap();
        let r2 = tight_budget.try_reserve(batch_sz).unwrap();

        let ms_ok = MetricsState::new();
        let input_stream = Box::pin(stream::iter(vec![Ok((b1.clone(), r1)), Ok((b2.clone(), r2))]));
        let mut out_ok = encode_reserved_result_stream(
            schema.clone(),
            input_stream,
            tight_budget.clone(),
            ms_ok.metrics.clone(),
        );
        let mut frames = 0usize;
        while let Some(item) = out_ok.next().await {
            item.expect("R4-P2-01 VIOLATED: 2 batches overlapped at 4B under 3B budget!");
            frames += 1;
        }
        assert!(frames >= 2);
        assert_eq!(tight_budget.used_bytes(), 0);
        let rendered_ok = ms_ok.encode();
        assert!(
            rendered_ok.contains("method=\"DoGet\",status=\"OK\"} 1"),
            "FA-P2-06: expected DoGet OK=1, got:\n{rendered_ok}"
        );

        // 2b. Early drop mid-stream refunds budget to 0 and records CANCELLED once
        let r_early = tight_budget.try_reserve(batch_sz).unwrap();
        let ms_drop = MetricsState::new();
        let early_stream = Box::pin(stream::iter(vec![Ok((b1.clone(), r_early))]));
        {
            let mut out_drop = encode_reserved_result_stream(
                schema.clone(),
                early_stream,
                tight_budget.clone(),
                ms_drop.metrics.clone(),
            );
            let _first = out_drop.next().await.unwrap().unwrap();
        }
        assert_eq!(tight_budget.used_bytes(), 0);
        let rendered_drop = ms_drop.encode();
        assert!(
            rendered_drop.contains("error_type=\"CANCELLED\"} 1"),
            "FA-P2-06: expected CANCELLED=1 on early drop, got:\n{rendered_drop}"
        );

        // 3. FA-P2-06: Upstream engine DEADLINE_EXCEEDED error records canonical UPPER_SNAKE
        //    `DEADLINE_EXCEEDED` (NOT `DeadlineExceeded` Debug name!) AND never records `OK`!
        let ms_to = MetricsState::new();
        let err_stream = Box::pin(stream::iter(vec![Err(Status::deadline_exceeded("slow"))]));
        let mut out_to = encode_reserved_result_stream(
            schema.clone(),
            err_stream,
            tight_budget.clone(),
            ms_to.metrics.clone(),
        );
        let mut saw_deadline = false;
        while let Some(item) = out_to.next().await {
            if let Err(st) = item {
                assert_eq!(st.code(), tonic::Code::DeadlineExceeded);
                saw_deadline = true;
            }
        }
        assert!(saw_deadline);
        let rendered_to = ms_to.encode();
        assert!(
            rendered_to.contains("error_type=\"DEADLINE_EXCEEDED\"} 1"),
            "FA-P2-06: expected canonical DEADLINE_EXCEEDED=1, got:\n{rendered_to}"
        );
        assert!(
            !rendered_to.contains("DeadlineExceeded"),
            "FA-P2-06 VIOLATED: Debug label DeadlineExceeded leaked:\n{rendered_to}"
        );
        assert!(
            !rendered_to.contains("method=\"DoGet\",status=\"OK\""),
            "FA-P2-06 VIOLATED: timed-out DoGet falsely recorded OK:\n{rendered_to}"
        );

        // 4. FA-P2-06: FlightDataEncoder's OWN internal encoding error (mismatched batch schema)
        //    MUST also be recorded once with canonical UPPER_SNAKE code!
        let wrong_schema = Arc::new(Schema::new(vec![Field::new("other", DataType::Utf8, false)]));
        let ms_enc = MetricsState::new();
        let bad_res = tight_budget.try_reserve(batch_sz).unwrap();
        let mut out_enc = encode_vec_batches_reserved(
            wrong_schema,
            vec![b1],
            bad_res,
            tight_budget.clone(),
            ms_enc.metrics.clone(),
        );
        let mut saw_enc_err = false;
        while let Some(item) = out_enc.next().await {
            if item.is_err() {
                saw_enc_err = true;
            }
        }
        assert!(saw_enc_err, "Expected encoder error on mismatched batch schema");
        assert_eq!(tight_budget.used_bytes(), 0);
        let rendered_enc = ms_enc.encode();
        assert!(
            rendered_enc.contains("flight_sql_errors_total{"),
            "FA-P2-06 VIOLATED: encoder internal error was not recorded in flight_sql_errors_total:\n{rendered_enc}"
        );
        assert!(
            !rendered_enc.contains("method=\"DoGet\",status=\"OK\""),
            "FA-P2-06 VIOLATED: encoder error recorded OK:\n{rendered_enc}"
        );

        // 5. FA-P1-04: Deeply nested `Dictionary(Int32, List^35)` IPC Schema frame is rejected
        //    on the wire schema frame BEFORE any RecordBatch decode, refunding budget to 0!
        let mut deep_dt = DataType::Int32;
        for d in 0..35 {
            deep_dt = DataType::List(Arc::new(Field::new(format!("d{d}"), deep_dt, true)));
        }
        let deep_dict_schema = Schema::new(vec![Field::new(
            "bad_dict",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(deep_dt)),
            true,
        )]);
        let bad_schema_frame = FlightData::from(SchemaAsIpc::new(
            &deep_dict_schema,
            &IpcWriteOptions::default(),
        ));
        let sem = Arc::new(Semaphore::new(4));
        let waiters = Arc::new(AtomicUsize::new(0));
        let wire_budget = Arc::new(MemoryBudget::new(1024 * 1024));
        let err_deep = collect_flight_data_batches_from_stream(
            stream::iter(vec![Ok(bad_schema_frame)]),
            sem.clone(),
            waiters.clone(),
            4,
            wire_budget.clone(),
            Instant::now() + Duration::from_secs(5),
            Duration::from_secs(2),
        )
        .await
        .err()
        .expect("35-deep Dictionary IPC Schema frame must fail pre-decode");
        assert_eq!(err_deep.code(), tonic::Code::InvalidArgument);
        assert_eq!(wire_budget.used_bytes(), 0);

        // 5b. Non-empty FlightData frame charged against MemoryBudget followed by stream stall ->
        //     aborts with DeadlineExceeded and refunds charged wire bytes back to 0!
        let valid_schema = Schema::new(vec![Field::new("x", DataType::Int32, false)]);
        let valid_schema_frame = FlightData::from(SchemaAsIpc::new(
            &valid_schema,
            &IpcWriteOptions::default(),
        ));
        let charged_then_stalled = stream::iter(vec![Ok(valid_schema_frame)]).chain(stream::pending());
        let err_stall = collect_flight_data_batches_from_stream(
            charged_then_stalled,
            sem,
            waiters,
            4,
            wire_budget.clone(),
            Instant::now() + Duration::from_millis(80),
            Duration::from_millis(50),
        )
        .await
        .err()
        .expect("Charged-then-stalled upload must abort with DeadlineExceeded");
        assert_eq!(
            err_stall.code(),
            tonic::Code::DeadlineExceeded,
            "Unexpected error on charged-then-stalled upload: {err_stall}"
        );
        assert_eq!(
            wire_budget.used_bytes(),
            0,
            "MemoryBudget must refund charged wire bytes to 0 after stalled disconnect!"
        );

        // 5c. R5 4.3: IPC stream continuation-marker prefixed header MUST be rejected immediately
        //     with InvalidArgument (consistent with FlightRecordBatchStream decoder!), AND a wide
        //     Schema frame held during stall charges `MemoryBudget` > raw wire len while in flight!
        let mut bad_marker_hdr = vec![0xFFu8, 0xFF, 0xFF, 0xFF, 0x10, 0x00, 0x00, 0x00];
        bad_marker_hdr.extend_from_slice(&FlightData::from(SchemaAsIpc::new(
            &valid_schema,
            &IpcWriteOptions::default(),
        )).data_header);
        let err_marker = collect_flight_data_batches_from_stream(
            stream::iter(vec![Ok(FlightData {
                data_header: bad_marker_hdr.into(),
                ..Default::default()
            })]),
            Arc::new(Semaphore::new(4)),
            Arc::new(AtomicUsize::new(0)),
            4,
            wire_budget.clone(),
            Instant::now() + Duration::from_secs(5),
            Duration::from_secs(2),
        )
        .await
        .err()
        .expect("Continuation-prefixed non-Flight header must fail with InvalidArgument");
        assert_eq!(err_marker.code(), tonic::Code::InvalidArgument);
        assert_eq!(wire_budget.used_bytes(), 0);

        // Wide schema frame: observe non-zero in-flight schema+wire budget while stalled, then 0 after!
        let wide_fields: Vec<Field> = (0..64)
            .map(|i| Field::new(format!("wide_col_{i:03}"), DataType::Utf8, true))
            .collect();
        let wide_schema = Schema::new(wide_fields);
        let wide_frame = FlightData::from(SchemaAsIpc::new(
            &wide_schema,
            &IpcWriteOptions::default(),
        ));
        let raw_hdr_len = wide_frame.data_header.len();
        let wide_budget = Arc::new(MemoryBudget::new(1024 * 1024));
        let wide_budget_obs = wide_budget.clone();
        let obs_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            wide_budget_obs.used_bytes()
        });
        let err_wide_stall = collect_flight_data_batches_from_stream(
            stream::iter(vec![Ok(wide_frame)]).chain(stream::pending()),
            Arc::new(Semaphore::new(4)),
            Arc::new(AtomicUsize::new(0)),
            4,
            wide_budget.clone(),
            Instant::now() + Duration::from_millis(120),
            Duration::from_millis(80),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(err_wide_stall.code(), tonic::Code::DeadlineExceeded);
        let in_flight_used = obs_task.await.unwrap();
        assert!(
            in_flight_used > raw_hdr_len,
            "R5 4.3: in-flight wide Schema stall must charge parsed schema bytes ({in_flight_used} <= {raw_hdr_len})"
        );
        assert_eq!(wide_budget.used_bytes(), 0);

        // 5d. R6 4.2: Valid Schema followed by a structurally valid Flatbuffer RecordBatch frame
        //     missing its optional `nodes` or `buffers` vector MUST map to INVALID_ARGUMENT (Code 3)
        //     (NOT INTERNAL) and refund MemoryBudget to 0!
        let valid_rb_batch = RecordBatch::try_new(
            Arc::new(valid_schema.clone()),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let valid_frames: Vec<FlightData> = FlightDataEncoderBuilder::new()
            .with_schema(Arc::new(valid_schema.clone()))
            .build(stream::iter(vec![Ok(valid_rb_batch)]))
            .try_collect()
            .await
            .unwrap();
        assert_eq!(valid_frames.len(), 2);
        let schema_fd = valid_frames[0].clone();
        let base_rb_hdr = valid_frames[1].data_header.to_vec();

        // Helper to zero an optional Flatbuffer vtable slot on the inner RecordBatch table
        let strip_rb_vtable_slot = |raw: &[u8], slot_offset: usize| -> Vec<u8> {
            let mut buf = raw.to_vec();
            let msg_pos = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
            let msg_vtable_rel = i32::from_le_bytes(buf[msg_pos..msg_pos + 4].try_into().unwrap());
            let msg_vtable = (msg_pos as isize - msg_vtable_rel as isize) as usize;
            let hdr_field_off = u16::from_le_bytes(
                buf[msg_vtable + arrow_ipc::Message::VT_HEADER as usize
                    ..msg_vtable + arrow_ipc::Message::VT_HEADER as usize + 2]
                    .try_into()
                    .unwrap(),
            ) as usize;
            let hdr_ref_pos = msg_pos + hdr_field_off;
            let rb_pos = hdr_ref_pos
                + u32::from_le_bytes(buf[hdr_ref_pos..hdr_ref_pos + 4].try_into().unwrap()) as usize;
            let rb_vtable_rel = i32::from_le_bytes(buf[rb_pos..rb_pos + 4].try_into().unwrap());
            let rb_vtable = (rb_pos as isize - rb_vtable_rel as isize) as usize;
            buf[rb_vtable + slot_offset] = 0;
            buf[rb_vtable + slot_offset + 1] = 0;
            buf
        };

        for (label, slot_off) in [
            ("missing_nodes", arrow_ipc::RecordBatch::VT_NODES as usize),
            ("missing_buffers", arrow_ipc::RecordBatch::VT_BUFFERS as usize),
        ] {
            let mutated_hdr = strip_rb_vtable_slot(&base_rb_hdr, slot_off);
            let verified_msg = arrow_ipc::root_as_message(&mutated_hdr)
                .expect("mutated header must remain a structurally valid Flatbuffer Message");
            let verified_rb = verified_msg
                .header_as_record_batch()
                .expect("mutated header must still decode as RecordBatch");
            if label == "missing_nodes" {
                assert!(verified_rb.nodes().is_none());
            } else {
                assert!(verified_rb.buffers().is_none());
            }
            let bad_rb_fd = FlightData {
                data_header: mutated_hdr.into(),
                ..Default::default()
            };
            let err_missing = collect_flight_data_batches_from_stream(
                stream::iter(vec![Ok(schema_fd.clone()), Ok(bad_rb_fd)]),
                Arc::new(Semaphore::new(4)),
                Arc::new(AtomicUsize::new(0)),
                4,
                wire_budget.clone(),
                Instant::now() + Duration::from_secs(5),
                Duration::from_secs(2),
            )
            .await
            .err()
            .unwrap_or_else(|| panic!("{label}: expected decode error"));
            assert_eq!(
                err_missing.code(),
                tonic::Code::InvalidArgument,
                "R6 4.2 VIOLATED ({label}): expected INVALID_ARGUMENT (Code 3), got {err_missing}"
            );
            assert_eq!(
                wire_budget.used_bytes(),
                0,
                "R6 4.2 ({label}): MemoryBudget must refund to 0"
            );
        }
    }

    #[tokio::test]
    async fn test_r6_fa_p1_04_dictionary_hydration_output_budget_and_schema_frame() {
        use arrow::array::{Array, DictionaryArray, Int32Array, ListArray, StringArray, UInt8Array};
        use arrow::buffer::{NullBuffer, OffsetBuffer};
        use arrow::datatypes::UInt8Type;
        use arrow_schema::{DataType, Field};
        use crate::engine::params::{estimate_ipc_encoded_batch_bytes, estimate_ipc_slice_budget};
        use crate::middleware::metrics::MetricsState;

        // 1. Codex R6 Counterexample 1: 1-row `List<Dictionary(UInt8, Utf8)>` with 80,000 elements
        //    (1 NULL at index 0 + 79,999 `'x'`). Compact raw bytes ~90 KB, hydrated ~410 KB, BUT
        //    `arrow-select` nullable `take_bytes` allocates `source_ranges: Vec<(usize, usize)>`
        //    = 79,999 * 16 = 1,279,984 B on 64-bit, pushing true peak well past 1 MiB!
        let short_vals = Arc::new(StringArray::from(vec!["x"]));
        let mut null_keys = Vec::with_capacity(80_000);
        null_keys.push(None);
        null_keys.extend(std::iter::repeat_n(Some(0u8), 79_999));
        let keys_80k = UInt8Array::from(null_keys);
        let dict_80k = DictionaryArray::<UInt8Type>::try_new(keys_80k, short_vals).unwrap();
        let list_item_field = Arc::new(Field::new(
            "item",
            DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8)),
            true,
        ));
        let list_80k = ListArray::try_new(
            list_item_field.clone(),
            OffsetBuffer::new(vec![0i32, 80_000i32].into()),
            Arc::new(dict_80k),
            None::<NullBuffer>,
        )
        .unwrap();
        let list_80k_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::List(list_item_field.clone()),
            true,
        )]));
        let list_80k_batch =
            RecordBatch::try_new(list_80k_schema.clone(), vec![Arc::new(list_80k)]).unwrap();
        let raw_80k = list_80k_batch.get_array_memory_size();
        assert!(raw_80k < 200 * 1024, "Expected compact 80k List raw bytes, got {raw_80k}");
        let est_80k = estimate_ipc_slice_budget(&list_80k_batch).unwrap();
        assert!(
            est_80k.take_scratch_bytes >= 79_999 * 2 * std::mem::size_of::<usize>(),
            "FA-P1-04 VIOLATED: nullable take_bytes source_ranges scratch missing ({est_80k:?})"
        );
        assert!(
            est_80k.ipc_peak_bytes + raw_80k > 1024 * 1024,
            "FA-P1-04 VIOLATED: 80k nullable List peak ({est_80k:?}) must exceed 1 MiB"
        );

        // 1a. Under 1 MiB budget, BOTH stream & vec MUST reject BEFORE hydration (Code 8, 0 data frames,
        //     RESOURCE_EXHAUSTED=1, 0 OK, refund=0)!
        let tight_1m = Arc::new(MemoryBudget::new(1024 * 1024));
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_1m.try_reserve(raw_80k.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    list_80k_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((list_80k_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    list_80k_schema.clone(),
                    vec![list_80k_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) => {
                        if !fd.data_body.is_empty() {
                            data_frames += 1;
                        }
                    }
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{mode}: {st}");
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(saw_re, "{mode}: 80k nullable List must be rejected under 1 MiB budget");
            assert_eq!(data_frames, 0, "{mode}: must emit 0 hydrated data frames");
            assert_eq!(tight_1m.used_bytes(), 0, "{mode}: budget must refund to 0");
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }

        // 1b. Under generous 8 MiB budget, BOTH stream & vec MUST stream & decode exact 80,000 items!
        let ok_8m = Arc::new(MemoryBudget::new(8 * 1024 * 1024));
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = ok_8m.try_reserve(raw_80k.max(64)).unwrap();
            let out = if mode == "stream" {
                encode_reserved_result_stream(
                    list_80k_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((list_80k_batch.clone(), in_res))])),
                    ok_8m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    list_80k_schema.clone(),
                    vec![list_80k_batch.clone()],
                    in_res,
                    ok_8m.clone(),
                    ms.metrics.clone(),
                )
            };
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                out.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            assert_eq!(batches.len(), 1);
            let out_list = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            assert_eq!(out_list.len(), 1);
            let vals = out_list.value(0);
            let str_vals = vals.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(str_vals.len(), 80_000);
            assert!(str_vals.is_null(0));
            for i in 1..80_000 {
                assert_eq!(str_vals.value(i), "x");
            }
            assert_eq!(ok_8m.used_bytes(), 0, "{mode}: 80k List budget must refund to 0");
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }

        // 2. Irreducible 1-row `List<Dictionary(UInt8, Utf8)>` of 256 x 4096 B (~1 MiB hydrated ->
        //    ~2 MiB peak) MUST be rejected under 1 MiB budget on BOTH stream & vec!
        let big_str = "A".repeat(4096);
        let dict_vals_4k = Arc::new(StringArray::from(vec![big_str.as_str()]));
        let list_256_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8; 256]),
            dict_vals_4k.clone(),
        )
        .unwrap();
        let list_256 = ListArray::try_new(
            list_item_field.clone(),
            OffsetBuffer::new(vec![0i32, 256i32].into()),
            Arc::new(list_256_dict),
            None::<NullBuffer>,
        )
        .unwrap();
        let list_256_batch =
            RecordBatch::try_new(list_80k_schema.clone(), vec![Arc::new(list_256)]).unwrap();
        let raw_256 = list_256_batch.get_array_memory_size();
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_1m.try_reserve(raw_256.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    list_80k_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((list_256_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    list_80k_schema.clone(),
                    vec![list_256_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) if !fd.data_body.is_empty() => data_frames += 1,
                    Ok(_) => {}
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted);
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(saw_re && data_frames == 0);
            assert_eq!(tight_1m.used_bytes(), 0);
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }

        // 3. Codex R6 Counterexample 2 (Skewed batch: 128 x 65,536 B + 1920 x 1 B = ~8 MiB total):
        //    Byte-aware pre-slicing + single-frame encoding (`with_max_flight_data_size(usize::MAX)`)
        //    MUST stream ALL 2048 exact rows cleanly under a tight 6 MiB budget (tighter than 18 MiB!),
        //    splitting into >= 8 bounded data frames with ZERO 48 MiB scratch queue amplification!
        let huge_64k = "B".repeat(65_536);
        let skewed_vals = Arc::new(StringArray::from(vec![huge_64k.as_str(), "x"]));
        let mut skewed_keys = Vec::with_capacity(2048);
        skewed_keys.extend(std::iter::repeat_n(0u8, 128));
        skewed_keys.extend(std::iter::repeat_n(1u8, 1920));
        let skewed_dict =
            DictionaryArray::<UInt8Type>::try_new(UInt8Array::from(skewed_keys), skewed_vals)
                .unwrap();
        let dict_schema = Arc::new(Schema::new(vec![Field::new(
            "e",
            DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8)),
            false,
        )]));
        let skewed_batch =
            RecordBatch::try_new(dict_schema.clone(), vec![Arc::new(skewed_dict)]).unwrap();
        let raw_skewed = skewed_batch.get_array_memory_size();
        let tight_6m = Arc::new(MemoryBudget::new(6 * 1024 * 1024));
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_6m.try_reserve(raw_skewed.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    dict_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((skewed_batch.clone(), in_res))])),
                    tight_6m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    dict_schema.clone(),
                    vec![skewed_batch.clone()],
                    in_res,
                    tight_6m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut frames: Vec<FlightData> = Vec::new();
            let mut max_frame_body = 0usize;
            let mut max_budget_used = 0usize;
            let mut data_frame_count = 0usize;
            while let Some(item) = out.next().await {
                let fd = item.unwrap();
                max_budget_used = max_budget_used.max(tight_6m.used_bytes());
                if !fd.data_body.is_empty() {
                    data_frame_count += 1;
                    max_frame_body = max_frame_body.max(fd.data_body.len());
                }
                frames.push(fd);
            }
            drop(out);
            assert!(
                data_frame_count >= 8,
                "{mode}: skewed 8 MiB batch must pre-slice into >= 8 bounded frames, got {data_frame_count}"
            );
            assert!(
                max_frame_body <= 2 * 1024 * 1024,
                "{mode}: individual FlightData body exceeded 2 MiB ({max_frame_body})"
            );
            assert!(
                max_budget_used <= 6 * 1024 * 1024,
                "{mode}: observed peak budget exceeded 6 MiB ({max_budget_used})"
            );
            assert_eq!(tight_6m.used_bytes(), 0, "{mode}: skewed batch budget must refund to 0");
            let decoded: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream::iter(frames.into_iter().map(Ok)),
            )
            .try_collect()
            .await
            .unwrap();
            let mut all_vals: Vec<String> = Vec::with_capacity(2048);
            for b in &decoded {
                let col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                for i in 0..col.len() {
                    all_vals.push(col.value(i).to_string());
                }
            }
            assert_eq!(all_vals.len(), 2048, "{mode}: expected 2048 skewed rows");
            for (i, v) in all_vals.iter().enumerate() {
                if i < 128 {
                    assert_eq!(v.as_str(), huge_64k.as_str(), "{mode}: mismatch at row {i}");
                } else {
                    assert_eq!(v.as_str(), "x", "{mode}: mismatch at row {i}");
                }
            }
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }

        // 4. Multi-row 2048 x 4096 B flat Dictionary batch under tight 1 MiB budget: pre-slices into
        //    bounded 256 KiB slices and streams ALL 2048 exact rows cleanly within 1 MiB peak,
        //    emitting wire Schema identical to `hydrate_schema_for_flight(&dict_schema)`!
        let keys_2048 = UInt8Array::from(vec![0u8; 2048]);
        let dict_2048 = DictionaryArray::<UInt8Type>::try_new(keys_2048, dict_vals_4k).unwrap();
        let dict_batch =
            RecordBatch::try_new(dict_schema.clone(), vec![Arc::new(dict_2048)]).unwrap();
        let raw_bytes = dict_batch.get_array_memory_size();
        assert!(estimate_ipc_encoded_batch_bytes(&dict_batch).unwrap() >= 8 * 1024 * 1024);
        let advertised_wire_schema = hydrate_schema_for_flight(&dict_schema);
        assert_eq!(advertised_wire_schema.field(0).data_type(), &DataType::Utf8);
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_1m.try_reserve(raw_bytes.max(64)).unwrap();
            let out = if mode == "stream" {
                encode_reserved_result_stream(
                    dict_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((dict_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    dict_schema.clone(),
                    vec![dict_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                out.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(total_rows, 2048, "{mode}: expected 2048 hydrated rows under 1 MiB cap");
            for b in &batches {
                assert_eq!(b.schema().as_ref(), &advertised_wire_schema);
                let col = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                for row_i in 0..col.len() {
                    assert_eq!(col.value(row_i), big_str.as_str());
                }
            }
            assert_eq!(tight_1m.used_bytes(), 0, "{mode}: budget must refund to 0");
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }

        // 5. Budget with only 32 bytes remaining MUST reject initial Schema frame BEFORE
        //    FlightDataEncoder::build on BOTH stream and vec paths, AND dropping unpolled streams
        //    before first frame MUST immediately refund schema_res + input_res to 0!
        let tiny_schema_budget = Arc::new(MemoryBudget::new(1024));
        for mode in ["stream", "vec"] {
            let fill = tiny_schema_budget.try_reserve(1024 - 32).unwrap();
            let ms_sch = MetricsState::new();
            let mut out_sch = if mode == "stream" {
                encode_reserved_result_stream(
                    dict_schema.clone(),
                    Box::pin(stream::empty()),
                    tiny_schema_budget.clone(),
                    ms_sch.metrics.clone(),
                )
            } else {
                let empty_res = MemoryReservation::empty(tiny_schema_budget.clone());
                encode_vec_batches_reserved(
                    dict_schema.clone(),
                    Vec::new(),
                    empty_res,
                    tiny_schema_budget.clone(),
                    ms_sch.metrics.clone(),
                )
            };
            let first_err = out_sch.next().await.unwrap().unwrap_err();
            assert_eq!(first_err.code(), tonic::Code::ResourceExhausted, "{mode}");
            drop(out_sch);
            assert!(ms_sch.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"), "{mode}");
            assert!(!ms_sch.encode().contains("method=\"DoGet\",status=\"OK\""), "{mode}");
            drop(fill);
            assert_eq!(tiny_schema_budget.used_bytes(), 0, "{mode}");

            // Drop-before-first-frame refund check
            let in_res = tight_1m.try_reserve(raw_bytes.max(64)).unwrap();
            let ms_drop = MetricsState::new();
            let out_unpolled = if mode == "stream" {
                encode_reserved_result_stream(
                    dict_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((dict_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms_drop.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    dict_schema.clone(),
                    vec![dict_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms_drop.metrics.clone(),
                )
            };
            assert!(tight_1m.used_bytes() > 0, "{mode}: schema_res + input_res should be held before drop");
            drop(out_unpolled);
            assert_eq!(tight_1m.used_bytes(), 0, "{mode}: dropping before first frame must refund to 0");
        }

        // 6. Nested Dictionary fields (List, Struct, Map) in `hydrate_schema_for_flight` must
        //    match FlightDataEncoder's emitted IPC Schema frame identically!
        let nested_raw = Arc::new(Schema::new(vec![
            Field::new(
                "d_list",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Dictionary(Box::new(DataType::Int16), Box::new(DataType::Utf8)),
                    true,
                ))),
                true,
            ),
            Field::new(
                "d_struct",
                DataType::Struct(
                    vec![Field::new(
                        "e",
                        DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8)),
                        true,
                    )]
                    .into(),
                ),
                true,
            ),
            Field::new(
                "d_map",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Field::new("keys", DataType::Utf8, false),
                                Field::new(
                                    "values",
                                    DataType::Dictionary(
                                        Box::new(DataType::UInt8),
                                        Box::new(DataType::Utf8),
                                    ),
                                    true,
                                ),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                true,
            ),
        ]));
        let nested_hydrated = hydrate_schema_for_flight(&nested_raw);
        let mut enc_nested = FlightDataEncoderBuilder::new()
            .with_schema(nested_raw.clone())
            .build(stream::empty::<Result<RecordBatch, FlightError>>());
        let first_fd = enc_nested.next().await.unwrap().unwrap();
        let wire_nested = Schema::try_from(&first_fd).unwrap();
        assert_eq!(
            nested_hydrated, wire_nested,
            "hydrate_schema_for_flight must match FlightDataEncoder wire schema for nested Dictionaries"
        );

        // 7a. Codex R7 Section 2.1: 2-row `List<Utf8>` (`['x']` + 110,000 `""`):
        //     When pre-sliced into Row 0 then Row 1, Row 1 starts at non-zero offset `1`, forcing
        //     `arrow-ipc/writer.rs:2293-2314` (`reencode_offsets`) to allocate a fresh 440,004 B
        //     offset table simultaneously with IPC body + input (> 1 MiB)!
        //     Under 1 MiB budget: Row 0 succeeds, Row 1 MUST fail BEFORE IPC alloc with Code 8,
        //     RESOURCE_EXHAUSTED=1, 0 OK, refund=0 on BOTH stream & vec!
        //     Under 2 MiB budget (still pre-sliced since target=419KB < 440KB!): BOTH rows decode!
        let mut r7_str_vals: Vec<&str> = Vec::with_capacity(110_001);
        r7_str_vals.push("x");
        r7_str_vals.extend(std::iter::repeat_n("", 110_000));
        let r7_child_str = Arc::new(StringArray::from(r7_str_vals));
        let r7_item_field = Arc::new(Field::new("item", DataType::Utf8, true));
        let r7_list = ListArray::try_new(
            r7_item_field.clone(),
            OffsetBuffer::new(vec![0i32, 1i32, 110_001i32].into()),
            r7_child_str,
            None::<NullBuffer>,
        )
        .unwrap();
        let r7_list_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::List(r7_item_field),
            true,
        )]));
        let r7_list_batch =
            RecordBatch::try_new(r7_list_schema.clone(), vec![Arc::new(r7_list)]).unwrap();
        let raw_r7_list = r7_list_batch.get_array_memory_size();
        // Verify row 1's slice budget captures non-zero offset reencode scratch >= 440,004 B!
        let row1_est = estimate_ipc_slice_budget(&r7_list_batch.slice(1, 1)).unwrap();
        assert!(
            row1_est.ipc_encode_scratch_bytes >= 440_004,
            "FA-P1-04 VIOLATED: non-zero offset reencode scratch missing ({row1_est:?})"
        );
        assert!(
            row1_est.ipc_peak_bytes + raw_r7_list > 1024 * 1024,
            "FA-P1-04 VIOLATED: row 1 peak ({row1_est:?}) + raw ({raw_r7_list}) must exceed 1 MiB"
        );
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_1m.try_reserve(raw_r7_list.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    r7_list_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((r7_list_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    r7_list_schema.clone(),
                    vec![r7_list_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) if !fd.data_body.is_empty() => data_frames += 1,
                    Ok(_) => {}
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{mode}: {st}");
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(saw_re, "{mode}: 110k non-zero-offset List slice must fail with Code 8 under 1 MiB");
            assert_eq!(data_frames, 1, "{mode}: only small row 0 slice should succeed before row 1 rejection");
            assert_eq!(tight_1m.used_bytes(), 0, "{mode}: budget must refund to 0");
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }
        let ok_2m = Arc::new(MemoryBudget::new(2 * 1024 * 1024));
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = ok_2m.try_reserve(raw_r7_list.max(64)).unwrap();
            let out = if mode == "stream" {
                encode_reserved_result_stream(
                    r7_list_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((r7_list_batch.clone(), in_res))])),
                    ok_2m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    r7_list_schema.clone(),
                    vec![r7_list_batch.clone()],
                    in_res,
                    ok_2m.clone(),
                    ms.metrics.clone(),
                )
            };
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                out.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            assert_eq!(batches.len(), 2, "{mode}: 2 MiB budget should stream 2 pre-sliced frames");
            let l0 = batches[0].column(0).as_any().downcast_ref::<ListArray>().unwrap();
            let s0 = l0.value(0);
            let s0 = s0.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(s0.len(), 1);
            assert_eq!(s0.value(0), "x");
            let l1 = batches[1].column(0).as_any().downcast_ref::<ListArray>().unwrap();
            let s1 = l1.value(0);
            let s1 = s1.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(s1.len(), 110_000);
            for i in 0..110_000 {
                assert_eq!(s1.value(i), "");
            }
            assert_eq!(ok_2m.used_bytes(), 0, "{mode}: 2 MiB budget must refund to 0");
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }

        // 7b. Codex R7 Section 2.2 (Vec doubling on 64-byte alignment padding):
        //     1-row `List<Dictionary(UInt8, Utf8)>` with 120 x 4095 B non-null values (~492 KB
        //     hydrated, but Vec capacity doubling on padding pushes peak to ~1.47 MiB > 1 MiB)!
        let val_4095 = "C".repeat(4095);
        let dict_120 = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8; 120]),
            Arc::new(StringArray::from(vec![val_4095.as_str()])),
        )
        .unwrap();
        let list_120 = ListArray::try_new(
            list_item_field.clone(),
            OffsetBuffer::new(vec![0i32, 120i32].into()),
            Arc::new(dict_120),
            None::<NullBuffer>,
        )
        .unwrap();
        let list_120_batch =
            RecordBatch::try_new(list_80k_schema.clone(), vec![Arc::new(list_120)]).unwrap();
        let raw_120 = list_120_batch.get_array_memory_size();
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_1m.try_reserve(raw_120.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    list_80k_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((list_120_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    list_80k_schema.clone(),
                    vec![list_120_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) if !fd.data_body.is_empty() => data_frames += 1,
                    Ok(_) => {}
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{mode}: {st}");
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(saw_re && data_frames == 0, "{mode}: 120x4095B List must reject under 1 MiB");
            assert_eq!(tight_1m.used_bytes(), 0);
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }

        // 7c. Codex R7 Section 2.2 (`Dictionary<UInt8, List<Int32>>` `take_list` avg pre-allocation):
        //     2 dictionary values (`[]` and `[0..100000]`), 64 keys all pointing to `[]`.
        //     `arrow-select/take.rs:1015-1038` pre-allocates `(100_000 / 2) * 64 * 4 = 12,800,000 B`!
        let int_item_field = Arc::new(Field::new("item", DataType::Int32, false));
        let int_vals: Vec<i32> = (0..100_000).collect();
        let dict_list_vals = ListArray::try_new(
            int_item_field.clone(),
            OffsetBuffer::new(vec![0i32, 0i32, 100_000i32].into()),
            Arc::new(Int32Array::from(int_vals)),
            None::<NullBuffer>,
        )
        .unwrap();
        let dict_list_arr = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8; 64]),
            Arc::new(dict_list_vals),
        )
        .unwrap();
        let dict_list_schema = Arc::new(Schema::new(vec![Field::new(
            "dl",
            DataType::Dictionary(
                Box::new(DataType::UInt8),
                Box::new(DataType::List(int_item_field)),
            ),
            false,
        )]));
        let dict_list_batch =
            RecordBatch::try_new(dict_list_schema.clone(), vec![Arc::new(dict_list_arr)]).unwrap();
        let raw_dl = dict_list_batch.get_array_memory_size();
        let est_dl = estimate_ipc_slice_budget(&dict_list_batch).unwrap();
        assert!(
            est_dl.take_scratch_bytes >= 12_800_000,
            "FA-P1-04 VIOLATED: take_list avg prealloc missing ({est_dl:?})"
        );
        let cap_8m = Arc::new(MemoryBudget::new(8 * 1024 * 1024));
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = cap_8m.try_reserve(raw_dl.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    dict_list_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((dict_list_batch.clone(), in_res))])),
                    cap_8m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    dict_list_schema.clone(),
                    vec![dict_list_batch.clone()],
                    in_res,
                    cap_8m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) if !fd.data_body.is_empty() => data_frames += 1,
                    Ok(_) => {}
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{mode}: {st}");
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(saw_re && data_frames == 0, "{mode}: Dictionary<List<Int32>> must reject under 8 MiB");
            assert_eq!(cap_8m.used_bytes(), 0);
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }
        let ok_32m = Arc::new(MemoryBudget::new(32 * 1024 * 1024));
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = ok_32m.try_reserve(raw_dl.max(64)).unwrap();
            let out = if mode == "stream" {
                encode_reserved_result_stream(
                    dict_list_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((dict_list_batch.clone(), in_res))])),
                    ok_32m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    dict_list_schema.clone(),
                    vec![dict_list_batch.clone()],
                    in_res,
                    ok_32m.clone(),
                    ms.metrics.clone(),
                )
            };
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                out.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(total_rows, 64, "{mode}: expected 64 empty lists under 32 MiB");
            for b in &batches {
                let la = b.column(0).as_any().downcast_ref::<ListArray>().unwrap();
                for i in 0..la.len() {
                    assert_eq!(la.value(i).len(), 0);
                }
            }
            assert_eq!(ok_32m.used_bytes(), 0);
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }

        // 8a. Codex R8 Section 2.1: Narrow-key `to_indices` widening (`arrow-select/take.rs:76-89,
        //     1651-1668`) on 44,000-element nullable `List<Dictionary<UInt8, Utf8>>` (1 NULL +
        //     43,999 `'x'`): `to_indices` (176,000 B) + `offsets` (176,004 B) + `source_ranges`
        //     (703,984 B) = 1,055,988 B > 1 MiB simultaneously!
        //     MUST reject BEFORE hydration under 1 MiB on BOTH stream & vec, and decode exact
        //     44,000 elements under 8 MiB!
        let mut null_keys_44k = Vec::with_capacity(44_000);
        null_keys_44k.push(None);
        null_keys_44k.extend(std::iter::repeat_n(Some(0u8), 43_999));
        let dict_44k = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(null_keys_44k),
            Arc::new(StringArray::from(vec!["x"])),
        )
        .unwrap();
        let list_44k = ListArray::try_new(
            list_item_field.clone(),
            OffsetBuffer::new(vec![0i32, 44_000i32].into()),
            Arc::new(dict_44k),
            None::<NullBuffer>,
        )
        .unwrap();
        let list_44k_batch =
            RecordBatch::try_new(list_80k_schema.clone(), vec![Arc::new(list_44k)]).unwrap();
        let raw_44k = list_44k_batch.get_array_memory_size();
        let est_44k = estimate_ipc_slice_budget(&list_44k_batch).unwrap();
        assert!(
            est_44k.take_scratch_bytes >= 44_000 * 4 + 43_999 * 2 * std::mem::size_of::<usize>(),
            "FA-P1-04 VIOLATED: narrow-key to_indices widening missing ({est_44k:?})"
        );
        assert!(
            est_44k.ipc_peak_bytes + raw_44k > 1024 * 1024,
            "FA-P1-04 VIOLATED: 44k nullable List peak ({est_44k:?}) + raw ({raw_44k}) must exceed 1 MiB"
        );
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_1m.try_reserve(raw_44k.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    list_80k_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((list_44k_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    list_80k_schema.clone(),
                    vec![list_44k_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) if !fd.data_body.is_empty() => data_frames += 1,
                    Ok(_) => {}
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{mode}: {st}");
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(saw_re && data_frames == 0, "{mode}: 44k nullable List must reject under 1 MiB");
            assert_eq!(tight_1m.used_bytes(), 0);
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = ok_8m.try_reserve(raw_44k.max(64)).unwrap();
            let out = if mode == "stream" {
                encode_reserved_result_stream(
                    list_80k_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((list_44k_batch.clone(), in_res))])),
                    ok_8m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    list_80k_schema.clone(),
                    vec![list_44k_batch.clone()],
                    in_res,
                    ok_8m.clone(),
                    ms.metrics.clone(),
                )
            };
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                out.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            assert_eq!(batches.len(), 1);
            let out_list = batches[0].column(0).as_any().downcast_ref::<ListArray>().unwrap();
            let vals = out_list.value(0);
            let sv = vals.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(sv.len(), 44_000);
            assert!(sv.is_null(0));
            for i in 1..44_000 {
                assert_eq!(sv.value(i), "x");
            }
            assert_eq!(ok_8m.used_bytes(), 0);
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }

        // 8b. Codex R8 Section 2.2: Wide Schema (80 Int32 columns with 8,192-byte names,
        //     schema_bytes ~663 KiB, 4x multi-copy peak ~2.65 MiB):
        //     - Under 1 MiB: BOTH stream & vec reject BEFORE FlightDataEncoder::build (Code 8,
        //       0 frames, 0 OK, refund 0), AND `get_flight_info_statement` rejects the equivalent
        //       SQL with Code 8 BEFORE `try_with_schema`!
        //     - Under 4 MiB: BOTH stream & vec succeed, hold `schema_resident_res >= 663 KiB`
        //       AFTER Frame 0 until EOF/drop, then refund to 0!
        let wide_prefix = "z".repeat(8192);
        let wide_80_fields: Vec<Field> = (0..80)
            .map(|i| Field::new(format!("{wide_prefix}c{i}"), DataType::Int32, false))
            .collect();
        let wide_80_schema = Arc::new(Schema::new(wide_80_fields));
        let wide_80_bytes = validate_schema_nesting_and_bytes(&wide_80_schema).unwrap();
        assert!(wide_80_bytes >= 655_590 && wide_80_bytes < 1024 * 1024);
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    wide_80_schema.clone(),
                    Box::pin(stream::empty()),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                let empty_res = MemoryReservation::empty(tight_1m.clone());
                encode_vec_batches_reserved(
                    wide_80_schema.clone(),
                    Vec::new(),
                    empty_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let first = out.next().await.unwrap();
            assert_eq!(
                first.unwrap_err().code(),
                tonic::Code::ResourceExhausted,
                "{mode}: wide 80x8KiB Schema must reject under 1 MiB before FlightDataEncoder::build"
            );
            drop(out);
            assert_eq!(tight_1m.used_bytes(), 0);
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }
        let ok_4m = Arc::new(MemoryBudget::new(4 * 1024 * 1024));
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    wide_80_schema.clone(),
                    Box::pin(stream::empty()),
                    ok_4m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                let empty_res = MemoryReservation::empty(ok_4m.clone());
                encode_vec_batches_reserved(
                    wide_80_schema.clone(),
                    Vec::new(),
                    empty_res,
                    ok_4m.clone(),
                    ms.metrics.clone(),
                )
            };
            assert!(
                ok_4m.used_bytes() >= wide_80_bytes * 4,
                "{mode}: before Frame 0, 4x schema peak must be reserved"
            );
            let frame0 = out.next().await.unwrap().unwrap();
            let decoded_sch = Schema::try_from(&frame0).unwrap();
            assert_eq!(decoded_sch.fields().len(), 80);
            assert_eq!(decoded_sch.field(79).name(), &format!("{wide_prefix}c79"));
            assert!(
                ok_4m.used_bytes() >= wide_80_bytes && ok_4m.used_bytes() < wide_80_bytes * 2,
                "{mode}: after Frame 0, schema_resident_res (1S) must remain held until EOF (got {})",
                ok_4m.used_bytes()
            );
            assert!(out.next().await.is_none());
            drop(out);
            assert_eq!(ok_4m.used_bytes(), 0, "{mode}: wide schema must refund to 0 on EOF");
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }
        // FlightInfo pre-export admission check on real DuckDB 2.0.1 SQL with 80 x 8,192 B names:
        // 1. Under 1 MiB budget: MUST reject BEFORE calling `duckdb_to_arrow_schema`
        //    (`engine_1m.memory_budget.arrow_schema_export_calls()` stays `0 -> 0`!) and refund to 0!
        // 2. Under 4 MiB budget: MUST succeed (export count `0 -> 1`), preserve all 80 exact
        //    8,192+ B field names, and refund budget to 0!
        {
            use crate::engine::{Engine, EngineConfig};
            use crate::middleware::query_gate::QueryGate;

            let cols_sql: String = (0..80)
                .map(|i| format!("1 AS c{i}"))
                .collect::<Vec<_>>()
                .join(",");
            let wide_sql = format!(
                "SELECT COLUMNS(*) AS \"{}\\0\" FROM (SELECT {cols_sql}) t",
                wide_prefix
            );

            // 1 MiB tight budget -> rejected during column loop BEFORE duckdb_to_arrow_schema!
            let mut cfg_1m = EngineConfig::default();
            cfg_1m.max_exec_memory_bytes = 1024 * 1024;
            let engine_1m = Arc::new(Engine::open(cfg_1m).unwrap());
            let ms_1m = MetricsState::new();
            let gate_1m = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor_1m = Executor::new(engine_1m.clone(), gate_1m, ms_1m.metrics.clone(), None, None);
            let txns_1m = TransactionManager::new(60, ms_1m.metrics.clone());
            let write_execs_1m = WriteExecRegistry::new();
            let signer_1m = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let mut req_1m = Request::new(FlightDescriptor::default());
            req_1m.extensions_mut().insert(AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            });
            assert_eq!(engine_1m.memory_budget.arrow_schema_export_calls(), 0);
            let err = get_flight_info_statement(
                &executor_1m,
                &txns_1m,
                &write_execs_1m,
                &signer_1m,
                CommandStatementQuery {
                    query: wide_sql.clone(),
                    transaction_id: None,
                },
                req_1m,
            )
            .await
            .unwrap_err();
            assert_eq!(
                err.code(),
                tonic::Code::ResourceExhausted,
                "GetFlightInfoStatement must reject 80x8KiB Schema under 1 MiB budget: {err}"
            );
            assert_eq!(
                engine_1m.memory_budget.arrow_schema_export_calls(),
                0,
                "FA-P1-04 VIOLATED: duckdb_to_arrow_schema was invoked before pre-export admission rejected 80x8KiB Schema!"
            );
            assert_eq!(engine_1m.memory_budget.used_bytes(), 0);

            // 4 MiB generous budget -> succeeds, preserves all 80 names, refunds to 0!
            let mut cfg_4m = EngineConfig::default();
            cfg_4m.max_exec_memory_bytes = 4 * 1024 * 1024;
            let engine_4m = Arc::new(Engine::open(cfg_4m).unwrap());
            let ms_4m = MetricsState::new();
            let gate_4m = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor_4m = Executor::new(engine_4m.clone(), gate_4m, ms_4m.metrics.clone(), None, None);
            let txns_4m = TransactionManager::new(60, ms_4m.metrics.clone());
            let write_execs_4m = WriteExecRegistry::new();
            let signer_4m = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let mut req_4m = Request::new(FlightDescriptor::default());
            req_4m.extensions_mut().insert(AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            });
            assert_eq!(engine_4m.memory_budget.arrow_schema_export_calls(), 0);
            let fi_4m = get_flight_info_statement(
                &executor_4m,
                &txns_4m,
                &write_execs_4m,
                &signer_4m,
                CommandStatementQuery {
                    query: wide_sql,
                    transaction_id: None,
                },
                req_4m,
            )
            .await
            .unwrap()
            .into_inner();
            assert_eq!(
                engine_4m.memory_budget.arrow_schema_export_calls(),
                1,
                "Expected duckdb_to_arrow_schema to run exactly once under 4 MiB budget"
            );
            let fi_schema = fi_4m.try_decode_schema().unwrap();
            assert_eq!(fi_schema.fields().len(), 80);
            for i in 0..80 {
                assert_eq!(
                    fi_schema.field(i).name(),
                    &format!("{wide_prefix}c{i}"),
                    "Field {i} exact name mismatch"
                );
            }
            assert_eq!(engine_4m.memory_budget.used_bytes(), 0);
        }

        // 8c. Codex R8 Section 2.3a: Double-nested `Dictionary<UInt8, Dictionary<UInt8, List<Int32>>>`
        //     (64 outer keys all `0`, inner keys `[0, 1]`, inner values `[[], [0..100_000]]`):
        //     `take_list` avg pre-alloc after casting inner dict is 12,800,000 B -> MUST reject
        //     under 8 MiB BEFORE hydration on BOTH stream & vec, and decode 64 valid empty lists under 32 MiB!
        let int_item_field_2 = Arc::new(Field::new("item", DataType::Int32, false));
        let inner_list_vals = ListArray::try_new(
            int_item_field_2.clone(),
            OffsetBuffer::new(vec![0i32, 0i32, 100_000i32].into()),
            Arc::new(Int32Array::from((0..100_000i32).collect::<Vec<_>>())),
            None::<NullBuffer>,
        )
        .unwrap();
        let inner_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8, 1u8]),
            Arc::new(inner_list_vals),
        )
        .unwrap();
        let outer_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8; 64]),
            Arc::new(inner_dict),
        )
        .unwrap();
        let dd_schema = Arc::new(Schema::new(vec![Field::new(
            "ddl",
            DataType::Dictionary(
                Box::new(DataType::UInt8),
                Box::new(DataType::Dictionary(
                    Box::new(DataType::UInt8),
                    Box::new(DataType::List(int_item_field_2)),
                )),
            ),
            false,
        )]));
        let dd_batch = RecordBatch::try_new(dd_schema.clone(), vec![Arc::new(outer_dict)]).unwrap();
        let raw_dd = dd_batch.get_array_memory_size();
        let est_dd = estimate_ipc_slice_budget(&dd_batch).unwrap();
        assert!(
            est_dd.take_scratch_bytes >= 12_800_000,
            "FA-P1-04 VIOLATED: double-nested dict take_list avg prealloc missing ({est_dd:?})"
        );
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = cap_8m.try_reserve(raw_dd.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    dd_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((dd_batch.clone(), in_res))])),
                    cap_8m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    dd_schema.clone(),
                    vec![dd_batch.clone()],
                    in_res,
                    cap_8m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) if !fd.data_body.is_empty() => data_frames += 1,
                    Ok(_) => {}
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{mode}: {st}");
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(saw_re && data_frames == 0, "{mode}: double-nested dict must reject under 8 MiB");
            assert_eq!(cap_8m.used_bytes(), 0);
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = ok_32m.try_reserve(raw_dd.max(64)).unwrap();
            let out = if mode == "stream" {
                encode_reserved_result_stream(
                    dd_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((dd_batch.clone(), in_res))])),
                    ok_32m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    dd_schema.clone(),
                    vec![dd_batch.clone()],
                    in_res,
                    ok_32m.clone(),
                    ms.metrics.clone(),
                )
            };
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                out.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(total_rows, 64);
            for b in &batches {
                let la = b.column(0).as_any().downcast_ref::<ListArray>().unwrap();
                for i in 0..la.len() {
                    assert!(!la.is_null(i));
                    assert_eq!(la.value(i).len(), 0);
                }
            }
            assert_eq!(ok_32m.used_bytes(), 0);
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }

        // 8d. Codex R8 Section 2.3b: `Dictionary<UInt8, FixedSizeList<Decimal128(38,0), 1024>>`
        //     with 64 ALL-NULL keys: `take_fixed_size_list` zero-allocates 64 * 1024 * 16 = 1 MiB
        //     of child slots even when ALL keys are NULL!
        //     - 8d-i (top-level 64-row batch): `estimate_ipc_slice_budget` captures the full >=1 MiB
        //       materialization AND `next_ipc_slice_row_len` pre-slices into >= 5 bounded frames
        //       under 1 MiB, streaming all 64 NULL rows with max frame body < 512 KiB and peak <= 1 MiB!
        //     - 8d-ii (irreducible 1-row `List<Dictionary<UInt8, FixedSizeList<Decimal128, 1024>>>`
        //       of 64 ALL-NULL keys): CANNOT be pre-sliced -> MUST reject under 1 MiB BEFORE hydration
        //       (Code 8, 0 data frames, 0 OK, refund 0) on BOTH stream & vec, and decode cleanly under 8 MiB!
        use arrow::array::{Decimal128Array, FixedSizeListArray, RunArray, StringViewArray};
        use arrow::datatypes::Int32Type;
        let dec_field = Arc::new(Field::new("item", DataType::Decimal128(38, 0), false));
        let dec_vals = Decimal128Array::from(vec![0i128; 1024])
            .with_precision_and_scale(38, 0)
            .unwrap();
        let fsl_vals = FixedSizeListArray::try_new(
            dec_field.clone(),
            1024,
            Arc::new(dec_vals),
            None::<NullBuffer>,
        )
        .unwrap();
        let all_null_64 = UInt8Array::from(vec![None::<u8>; 64]);
        let dict_fsl = DictionaryArray::<UInt8Type>::try_new(all_null_64, Arc::new(fsl_vals)).unwrap();
        let dict_fsl_dt = DataType::Dictionary(
            Box::new(DataType::UInt8),
            Box::new(DataType::FixedSizeList(dec_field, 1024)),
        );
        let dict_fsl_schema = Arc::new(Schema::new(vec![Field::new(
            "dfsl",
            dict_fsl_dt.clone(),
            true,
        )]));
        let dict_fsl_batch =
            RecordBatch::try_new(dict_fsl_schema.clone(), vec![Arc::new(dict_fsl.clone())]).unwrap();
        let raw_dfsl = dict_fsl_batch.get_array_memory_size();
        let est_dfsl = estimate_ipc_slice_budget(&dict_fsl_batch).unwrap();
        assert!(
            est_dfsl.hydrated_bytes >= 64 * 1024 * 16 && est_dfsl.ipc_peak_bytes > 1024 * 1024,
            "FA-P1-04 VIOLATED: FixedSizeList NULL key materialization missing ({est_dfsl:?})"
        );
        // 8d-i: Top-level 64-row batch pre-slices safely into >= 5 bounded frames under 1 MiB!
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_1m.try_reserve(raw_dfsl.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    dict_fsl_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((dict_fsl_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    dict_fsl_schema.clone(),
                    vec![dict_fsl_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut frames = Vec::new();
            let mut data_frames = 0usize;
            let mut max_body = 0usize;
            while let Some(item) = out.next().await {
                let fd = item.unwrap();
                if !fd.data_body.is_empty() {
                    data_frames += 1;
                    max_body = max_body.max(fd.data_body.len());
                }
                frames.push(fd);
            }
            drop(out);
            assert!(
                data_frames >= 5 && max_body < 512 * 1024,
                "{mode}: expected >= 5 bounded frames (<512KiB), got {data_frames} frames max_body={max_body}"
            );
            assert_eq!(tight_1m.used_bytes(), 0);
            let decoded: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream::iter(frames.into_iter().map(Ok)),
            )
            .try_collect()
            .await
            .unwrap();
            let total_rows: usize = decoded.iter().map(|b| b.num_rows()).sum();
            assert_eq!(total_rows, 64);
            for b in &decoded {
                let fa = b.column(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
                for i in 0..fa.len() {
                    assert!(fa.is_null(i));
                }
            }
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }
        // 8d-ii: Irreducible 1-row List of 64 NULL FixedSizeList keys MUST reject under 1 MiB BEFORE hydration!
        let fsl_list_item_field = Arc::new(Field::new("item", dict_fsl_dt, true));
        let fsl_list = ListArray::try_new(
            fsl_list_item_field.clone(),
            OffsetBuffer::new(vec![0i32, 64i32].into()),
            Arc::new(dict_fsl),
            None::<NullBuffer>,
        )
        .unwrap();
        let fsl_list_schema = Arc::new(Schema::new(vec![Field::new(
            "ld_fsl",
            DataType::List(fsl_list_item_field),
            true,
        )]));
        let fsl_list_batch =
            RecordBatch::try_new(fsl_list_schema.clone(), vec![Arc::new(fsl_list)]).unwrap();
        let raw_lfsl = fsl_list_batch.get_array_memory_size();
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_1m.try_reserve(raw_lfsl.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    fsl_list_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((fsl_list_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    fsl_list_schema.clone(),
                    vec![fsl_list_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) if !fd.data_body.is_empty() => data_frames += 1,
                    Ok(_) => {}
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{mode}: {st}");
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(
                saw_re && data_frames == 0,
                "{mode}: 1-row List of 64 NULL FixedSizeList keys must reject under 1 MiB"
            );
            assert_eq!(tight_1m.used_bytes(), 0);
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = ok_8m.try_reserve(raw_lfsl.max(64)).unwrap();
            let out = if mode == "stream" {
                encode_reserved_result_stream(
                    fsl_list_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((fsl_list_batch.clone(), in_res))])),
                    ok_8m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    fsl_list_schema.clone(),
                    vec![fsl_list_batch.clone()],
                    in_res,
                    ok_8m.clone(),
                    ms.metrics.clone(),
                )
            };
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                out.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            assert_eq!(batches.len(), 1);
            let out_list = batches[0].column(0).as_any().downcast_ref::<ListArray>().unwrap();
            let inner = out_list.value(0);
            let fa = inner.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
            assert_eq!(fa.len(), 64);
            for i in 0..64 {
                assert!(fa.is_null(i));
            }
            assert_eq!(ok_8m.used_bytes(), 0);
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }

        // 8e. Codex R8 Section 2.3c: `Dictionary<UInt8, Utf8View>` with inline `"x"` and an
        //     unreferenced 700 KiB out-of-line string: `take_byte_view` clones ALL data_buffers()
        //     and IPC writes them verbatim! MUST reject under 1 MiB on BOTH stream & vec, and
        //     decode exact `"x"` under 4 MiB!
        let big_view_str = "V".repeat(700 * 1024);
        let sv_vals = StringViewArray::from(vec!["x", big_view_str.as_str()]);
        let dict_sv =
            DictionaryArray::<UInt8Type>::try_new(UInt8Array::from(vec![0u8]), Arc::new(sv_vals))
                .unwrap();
        let dict_sv_schema = Arc::new(Schema::new(vec![Field::new(
            "dsv",
            DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8View)),
            false,
        )]));
        let dict_sv_batch =
            RecordBatch::try_new(dict_sv_schema.clone(), vec![Arc::new(dict_sv)]).unwrap();
        let raw_dsv = dict_sv_batch.get_array_memory_size();
        let est_dsv = estimate_ipc_slice_budget(&dict_sv_batch).unwrap();
        assert!(
            est_dsv.hydrated_bytes >= 700 * 1024 && est_dsv.ipc_body_bytes >= 700 * 1024,
            "FA-P1-04 VIOLATED: Dictionary<Utf8View> unreferenced data_buffers missing ({est_dsv:?})"
        );
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_1m.try_reserve(raw_dsv.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    dict_sv_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((dict_sv_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    dict_sv_schema.clone(),
                    vec![dict_sv_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) if !fd.data_body.is_empty() => data_frames += 1,
                    Ok(_) => {}
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{mode}: {st}");
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(saw_re && data_frames == 0, "{mode}: Dictionary<Utf8View> must reject under 1 MiB");
            assert_eq!(tight_1m.used_bytes(), 0);
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = ok_4m.try_reserve(raw_dsv.max(64)).unwrap();
            let out = if mode == "stream" {
                encode_reserved_result_stream(
                    dict_sv_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((dict_sv_batch.clone(), in_res))])),
                    ok_4m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    dict_sv_schema.clone(),
                    vec![dict_sv_batch.clone()],
                    in_res,
                    ok_4m.clone(),
                    ms.metrics.clone(),
                )
            };
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                out.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            assert_eq!(batches.len(), 1);
            let out_sv = batches[0].column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
            assert_eq!(out_sv.len(), 1);
            assert_eq!(out_sv.value(0), "x");
            assert_eq!(ok_4m.used_bytes(), 0);
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }

        // 8f. Codex R8 Section 2.3d: `Dictionary<UInt8, RunEndEncoded<Int32, Int32>>` fails closed
        //     BEFORE cast/hydration, and standalone REE prefix slice accounts for `reencode_runs`!
        let ree_arr = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![10, 20]),
            &Int32Array::from(vec![1, 2]),
        )
        .unwrap();
        let ree_schema = Arc::new(Schema::new(vec![Field::new(
            "r",
            ree_arr.data_type().clone(),
            false,
        )]));
        let ree_prefix_batch = RecordBatch::try_new(ree_schema, vec![Arc::new(ree_arr.slice(0, 5))]).unwrap();
        let est_ree_prefix = estimate_ipc_slice_budget(&ree_prefix_batch).unwrap();
        assert!(
            est_ree_prefix.ipc_encode_scratch_bytes >= 4,
            "REE prefix slice (0..5 of [10,20]) must budget re-encoded run_ends scratch ({est_ree_prefix:?})"
        );
        let dict_ree = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8]),
            Arc::new(ree_arr),
        )
        .unwrap();
        let dict_ree_schema = Arc::new(Schema::new(vec![Field::new(
            "dr",
            dict_ree.data_type().clone(),
            false,
        )]));
        let dict_ree_batch = RecordBatch::try_new(dict_ree_schema, vec![Arc::new(dict_ree)]).unwrap();
        assert!(
            estimate_ipc_slice_budget(&dict_ree_batch).is_err(),
            "Dictionary<RunEndEncoded> must fail closed before cast"
        );

        // 8g. Codex R9 Section 2.3 Counterexample B:
        //     `Dictionary<UInt8, Dictionary<UInt8, Struct<v: List<Int32>>>>`:
        //     Physical Struct has 1,000 rows (row 0 = `[]`, row 1 = `[0..100_000)`, rows 2..1000 = `[]`),
        //     inner dict keys `[0, 1]`, outer dict keys `[0; 64]`. After casting inner dict to a 2-row
        //     Struct, outer `take_list` sees 2 rows -> preallocates `(100_000 / 2) * 64 * 4 = 12,800,000 B`!
        //     MUST reject under 8 MiB BEFORE hydration on BOTH stream & vec, and decode 64 empty lists under 32 MiB!
        use arrow::array::StructArray;
        let b_item_field = Arc::new(Field::new("item", DataType::Int32, false));
        let mut b_offsets = Vec::with_capacity(1001);
        b_offsets.push(0i32);
        b_offsets.push(0i32);
        b_offsets.extend(std::iter::repeat_n(100_000i32, 999));
        let b_list = ListArray::try_new(
            b_item_field.clone(),
            OffsetBuffer::new(b_offsets.into()),
            Arc::new(Int32Array::from((0..100_000i32).collect::<Vec<_>>())),
            None::<NullBuffer>,
        )
        .unwrap();
        let b_struct_fields = arrow_schema::Fields::from(vec![Field::new(
            "v",
            DataType::List(b_item_field.clone()),
            false,
        )]);
        let b_struct = StructArray::try_new(
            b_struct_fields.clone(),
            vec![Arc::new(b_list) as arrow::array::ArrayRef],
            None,
        )
        .unwrap();
        let b_inner_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8, 1u8]),
            Arc::new(b_struct),
        )
        .unwrap();
        let b_outer_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8; 64]),
            Arc::new(b_inner_dict),
        )
        .unwrap();
        let b_schema = Arc::new(Schema::new(vec![Field::new(
            "dds",
            DataType::Dictionary(
                Box::new(DataType::UInt8),
                Box::new(DataType::Dictionary(
                    Box::new(DataType::UInt8),
                    Box::new(DataType::Struct(b_struct_fields)),
                )),
            ),
            false,
        )]));
        let b_batch = RecordBatch::try_new(b_schema.clone(), vec![Arc::new(b_outer_dict)]).unwrap();
        let raw_b = b_batch.get_array_memory_size();
        let est_b = estimate_ipc_slice_budget(&b_batch).unwrap();
        assert!(
            est_b.take_scratch_bytes >= 12_800_000,
            "FA-P1-04 VIOLATED (R9 B): nested Dictionary<Dictionary<Struct<List>>> avg prealloc missing ({est_b:?})"
        );
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = cap_8m.try_reserve(raw_b.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    b_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((b_batch.clone(), in_res))])),
                    cap_8m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    b_schema.clone(),
                    vec![b_batch.clone()],
                    in_res,
                    cap_8m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) if !fd.data_body.is_empty() => data_frames += 1,
                    Ok(_) => {}
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{mode}: {st}");
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(
                saw_re && data_frames == 0,
                "{mode}: R9 Counterexample B must reject under 8 MiB before hydration"
            );
            assert_eq!(cap_8m.used_bytes(), 0);
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = ok_32m.try_reserve(raw_b.max(64)).unwrap();
            let out = if mode == "stream" {
                encode_reserved_result_stream(
                    b_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((b_batch.clone(), in_res))])),
                    ok_32m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    b_schema.clone(),
                    vec![b_batch.clone()],
                    in_res,
                    ok_32m.clone(),
                    ms.metrics.clone(),
                )
            };
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                out.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(total_rows, 64);
            for b in &batches {
                let sa = b.column(0).as_any().downcast_ref::<StructArray>().unwrap();
                let la = sa.column(0).as_any().downcast_ref::<ListArray>().unwrap();
                for i in 0..la.len() {
                    assert_eq!(la.value(i).len(), 0);
                }
            }
            assert_eq!(ok_32m.used_bytes(), 0);
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }

        // 8h. Codex R9 Section 2.3 Counterexample C:
        //     1-row `List<Dictionary<UInt8, Struct<v: Utf8>>>`, 256 valid keys all `0`, single
        //     Struct row is NULL while child `v` is non-null 8,192-byte string: `take_struct`
        //     copies 256 * 8,192 = 2,097,152 B into child `v` before applying Struct null bitmap!
        //     MUST reject under 1 MiB BEFORE hydration on BOTH stream & vec, and decode 1 List of
        //     256 NULL Structs under 8 MiB!
        let c_str_8k = "S".repeat(8192);
        let c_child_v = Arc::new(StringArray::from(vec![c_str_8k.as_str()]));
        let c_struct_fields = arrow_schema::Fields::from(vec![Field::new("v", DataType::Utf8, false)]);
        let c_null_struct = StructArray::try_new(
            c_struct_fields.clone(),
            vec![c_child_v],
            Some(NullBuffer::from(vec![false])),
        )
        .unwrap();
        let c_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8; 256]),
            Arc::new(c_null_struct),
        )
        .unwrap();
        let c_list_item = Arc::new(Field::new(
            "item",
            DataType::Dictionary(
                Box::new(DataType::UInt8),
                Box::new(DataType::Struct(c_struct_fields)),
            ),
            true,
        ));
        let c_list = ListArray::try_new(
            c_list_item.clone(),
            OffsetBuffer::new(vec![0i32, 256i32].into()),
            Arc::new(c_dict),
            None::<NullBuffer>,
        )
        .unwrap();
        let c_schema = Arc::new(Schema::new(vec![Field::new(
            "ld_null_struct",
            DataType::List(c_list_item),
            true,
        )]));
        let c_batch = RecordBatch::try_new(c_schema.clone(), vec![Arc::new(c_list)]).unwrap();
        let raw_c = c_batch.get_array_memory_size();
        let est_c = estimate_ipc_slice_budget(&c_batch).unwrap();
        assert!(
            est_c.hydrated_bytes >= 256 * 8192 && est_c.ipc_peak_bytes > 1024 * 1024,
            "FA-P1-04 VIOLATED (R9 C): NULL Struct non-null child materialization missing ({est_c:?})"
        );
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_1m.try_reserve(raw_c.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    c_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((c_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    c_schema.clone(),
                    vec![c_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) if !fd.data_body.is_empty() => data_frames += 1,
                    Ok(_) => {}
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{mode}: {st}");
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(
                saw_re && data_frames == 0,
                "{mode}: R9 Counterexample C must reject under 1 MiB before hydration"
            );
            assert_eq!(tight_1m.used_bytes(), 0);
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = ok_8m.try_reserve(raw_c.max(64)).unwrap();
            let out = if mode == "stream" {
                encode_reserved_result_stream(
                    c_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((c_batch.clone(), in_res))])),
                    ok_8m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    c_schema.clone(),
                    vec![c_batch.clone()],
                    in_res,
                    ok_8m.clone(),
                    ms.metrics.clone(),
                )
            };
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                out.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            assert_eq!(batches.len(), 1);
            let out_list = batches[0].column(0).as_any().downcast_ref::<ListArray>().unwrap();
            let inner = out_list.value(0);
            let sa = inner.as_any().downcast_ref::<StructArray>().unwrap();
            assert_eq!(sa.len(), 256);
            for i in 0..256 {
                assert!(sa.is_null(i));
            }
            assert_eq!(ok_8m.used_bytes(), 0);
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }

        // 8i. Codex R10 Section 2.4: `Dictionary<UInt8, Dictionary<UInt8, List<Int32>>>` with
        //     100,000 inner keys all selecting 1 empty list and 1 outer key `[0]` (~100 KiB raw):
        //     Zero-allocation lazy `RowTransform` chain avoids 1.6 MiB estimator heap spike,
        //     rejects under 1 MiB before cast on BOTH stream & vec, and decodes 1 empty list under 8 MiB!
        let empty_list_vals = ListArray::try_new(
            Arc::new(Field::new("item", DataType::Int32, false)),
            OffsetBuffer::new(vec![0i32, 0i32].into()),
            Arc::new(Int32Array::from(Vec::<i32>::new())),
            None::<NullBuffer>,
        )
        .unwrap();
        let inner_100k_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8; 100_000]),
            Arc::new(empty_list_vals),
        )
        .unwrap();
        let outer_1_dict = DictionaryArray::<UInt8Type>::try_new(
            UInt8Array::from(vec![0u8]),
            Arc::new(inner_100k_dict),
        )
        .unwrap();
        let i_schema = Arc::new(Schema::new(vec![Field::new(
            "d100k",
            outer_1_dict.data_type().clone(),
            true,
        )]));
        let i_batch = RecordBatch::try_new(
            i_schema.clone(),
            vec![Arc::new(outer_1_dict)],
        )
        .unwrap();
        let raw_i = i_batch.get_array_memory_size();
        let est_i = estimate_ipc_slice_budget(&i_batch).unwrap();
        assert!(
            est_i.ipc_peak_bytes > 1024 * 1024,
            "FA-P1-04 VIOLATED (R10 2.4): 100k inner dict hydration must exceed 1 MiB ({est_i:?})"
        );
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = tight_1m.try_reserve(raw_i.max(64)).unwrap();
            let mut out = if mode == "stream" {
                encode_reserved_result_stream(
                    i_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((i_batch.clone(), in_res))])),
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    i_schema.clone(),
                    vec![i_batch.clone()],
                    in_res,
                    tight_1m.clone(),
                    ms.metrics.clone(),
                )
            };
            let mut saw_re = false;
            let mut data_frames = 0usize;
            while let Some(item) = out.next().await {
                match item {
                    Ok(fd) if !fd.data_body.is_empty() => data_frames += 1,
                    Ok(_) => {}
                    Err(st) => {
                        assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{mode}: {st}");
                        saw_re = true;
                    }
                }
            }
            drop(out);
            assert!(
                saw_re && data_frames == 0,
                "{mode}: R10 2.4 100k inner dict must reject under 1 MiB"
            );
            assert_eq!(tight_1m.used_bytes(), 0);
            assert!(ms.encode().contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"));
            assert!(!ms.encode().contains("method=\"DoGet\",status=\"OK\""));
        }
        for mode in ["stream", "vec"] {
            let ms = MetricsState::new();
            let in_res = ok_8m.try_reserve(raw_i.max(64)).unwrap();
            let out = if mode == "stream" {
                encode_reserved_result_stream(
                    i_schema.clone(),
                    Box::pin(stream::iter(vec![Ok((i_batch.clone(), in_res))])),
                    ok_8m.clone(),
                    ms.metrics.clone(),
                )
            } else {
                encode_vec_batches_reserved(
                    i_schema.clone(),
                    vec![i_batch.clone()],
                    in_res,
                    ok_8m.clone(),
                    ms.metrics.clone(),
                )
            };
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                out.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            assert_eq!(batches.len(), 1);
            let out_list = batches[0].column(0).as_any().downcast_ref::<ListArray>().unwrap();
            assert_eq!(out_list.len(), 1);
            assert!(!out_list.is_null(0), "{mode}: single empty list must be non-NULL");
            assert_eq!(out_list.value(0).len(), 0);
            assert_eq!(ok_8m.used_bytes(), 0);
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));
        }
    }

    /// Codex R10 §2.2 & §2.3 closure verification:
    /// - §2.2: `ParamLogicalTypeGuard` guarantees exact net diff == 0 (`acquired == destroyed`)
    ///   for normal, budget-rejected (220,000-byte STRUCT param under 1 MiB), AND nesting-depth-
    ///   rejected (34-level nested LIST param) across BOTH RW (`CreatePreparedStatement`) and RO
    ///   (`VerifiedPreparedStmt::introspect_schemas`) prepare paths!
    /// - §2.3: Pooled zero-param one-shot `nextval` query where a view is widened to 80×8KiB
    ///   between `GetFlightInfo` and `DoGet` MUST reject under 1 MiB BEFORE `duckdb_to_arrow_schema`
    ///   (`arrow_schema_export_calls` stays `1 -> 1`, refund == 0), and succeed cleanly under 8 MiB
    ///   preserving all 80 exact wide column names!
    #[tokio::test]
    async fn test_r11_fa_p1_04_param_guard_and_pooled_view_widening() {
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::error::FlightError;
        use crate::engine::classify::classify_sql;
        use crate::engine::readonly_exec::prepare_and_verify_readonly;
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::TryStreamExt;
        use prost::Message as ProstMessage;

        // --- Part A: §2.2 ParamLogicalTypeGuard net-zero native handle check (RW & RO) ---
        let sql_ok = "SELECT CAST(? AS STRUCT(\"a\" INTEGER)) IS NULL AS ok";
        let big_field = "a".repeat(220_000);
        let sql_budget = format!(
            "SELECT CAST(? AS STRUCT(\"{big_field}\" INTEGER)) IS NULL AS ok"
        );
        let deep_type = format!("INTEGER{}", "[]".repeat(34));
        let sql_depth = format!("SELECT CAST(? AS {deep_type}) IS NULL AS ok");

        // A1. RW CreatePreparedStatement path (1 MiB budget for budget reject, 4 MiB for ok & depth)
        {
            let mut cfg_1m = EngineConfig::default();
            cfg_1m.max_exec_memory_bytes = 1024 * 1024;
            let engine_1m = Arc::new(Engine::open(cfg_1m).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine_1m.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let store = PreparedStore::new(300, engine_1m.memory_budget.clone(), ms.metrics.clone());
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);

            let mut req = Request::new(Action::default());
            req.extensions_mut().insert(AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            });
            let err = do_action_create_prepared_statement(
                &executor,
                &txns,
                &store,
                &signer,
                ActionCreatePreparedStatementRequest {
                    query: sql_budget.clone(),
                    transaction_id: None,
                },
                req,
            )
            .await
            .unwrap_err();
            assert_eq!(err.code(), tonic::Code::ResourceExhausted, "RW wide param must reject: {err}");
            assert!(engine_1m.memory_budget.param_lt_acquired() > 0);
            assert_eq!(
                engine_1m.memory_budget.param_lt_acquired(),
                engine_1m.memory_budget.param_lt_destroyed(),
                "RW budget-rejected param leaked native LogicalType handle!"
            );
            assert_eq!(engine_1m.memory_budget.used_bytes(), 0);
        }
        {
            let mut cfg_4m = EngineConfig::default();
            cfg_4m.max_exec_memory_bytes = 4 * 1024 * 1024;
            let engine_4m = Arc::new(Engine::open(cfg_4m).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine_4m.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let store = PreparedStore::new(300, engine_4m.memory_budget.clone(), ms.metrics.clone());
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);

            // Normal param
            let mut req_ok = Request::new(Action::default());
            req_ok.extensions_mut().insert(AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            });
            let _ = do_action_create_prepared_statement(
                &executor,
                &txns,
                &store,
                &signer,
                ActionCreatePreparedStatementRequest {
                    query: sql_ok.into(),
                    transaction_id: None,
                },
                req_ok,
            )
            .await
            .unwrap();
            let acq_after_ok = engine_4m.memory_budget.param_lt_acquired();
            assert!(acq_after_ok > 0);
            assert_eq!(acq_after_ok, engine_4m.memory_budget.param_lt_destroyed());
            assert!(engine_4m.memory_budget.used_bytes() > 0); // stored handle holds metadata
            drop(store);
            assert_eq!(engine_4m.memory_budget.used_bytes(), 0);

            // Depth-rejected param (34-level nested LIST)
            let store2 = PreparedStore::new(300, engine_4m.memory_budget.clone(), ms.metrics.clone());
            let mut req_depth = Request::new(Action::default());
            req_depth.extensions_mut().insert(AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            });
            let err_d = do_action_create_prepared_statement(
                &executor,
                &txns,
                &store2,
                &signer,
                ActionCreatePreparedStatementRequest {
                    query: sql_depth.clone(),
                    transaction_id: None,
                },
                req_depth,
            )
            .await
            .unwrap_err();
            assert_eq!(err_d.code(), tonic::Code::InvalidArgument, "RW deep param must reject: {err_d}");
            assert!(engine_4m.memory_budget.param_lt_acquired() > acq_after_ok);
            assert_eq!(
                engine_4m.memory_budget.param_lt_acquired(),
                engine_4m.memory_budget.param_lt_destroyed(),
                "RW depth-rejected param leaked native LogicalType handle!"
            );
            assert_eq!(engine_4m.memory_budget.used_bytes(), 0);
        }

        // A2. RO VerifiedPreparedStmt::introspect_schemas path (normal, budget reject, depth reject)
        {
            let mut cfg_1m = EngineConfig::default();
            cfg_1m.max_exec_memory_bytes = 1024 * 1024;
            let engine_ro = Engine::open(cfg_1m).unwrap();
            let raw = engine_ro.open_raw_connection().unwrap();

            // Normal
            let b_ok = Arc::new(MemoryBudget::new(4 * 1024 * 1024));
            let v_ok = prepare_and_verify_readonly(&raw, sql_ok, &classify_sql(sql_ok), None, &b_ok).unwrap();
            let s_ok = v_ok.introspect_schemas(&b_ok).unwrap();
            drop(s_ok);
            assert!(b_ok.param_lt_acquired() > 0);
            assert_eq!(b_ok.param_lt_acquired(), b_ok.param_lt_destroyed());
            assert_eq!(b_ok.used_bytes(), 0);

            // Budget reject (1 MiB during `VerifiedPreparedStmt::introspect_schemas` after AST verify)
            let b_1m = Arc::new(MemoryBudget::new(1024 * 1024));
            let v_b = prepare_and_verify_readonly(&raw, &sql_budget, &classify_sql(&sql_budget), None, &b_ok).unwrap();
            let err_b = v_b.introspect_schemas(&b_1m).err().unwrap();
            assert!(err_b.contains("RESOURCE_EXHAUSTED"), "RO wide param err: {err_b}");
            assert!(b_1m.param_lt_acquired() > 0);
            assert_eq!(
                b_1m.param_lt_acquired(),
                b_1m.param_lt_destroyed(),
                "RO budget-rejected param leaked native LogicalType handle!"
            );
            assert_eq!(b_1m.used_bytes(), 0);

            // Depth reject (34-level LIST)
            let b_d = Arc::new(MemoryBudget::new(4 * 1024 * 1024));
            let v_d = prepare_and_verify_readonly(&raw, &sql_depth, &classify_sql(&sql_depth), None, &b_d).unwrap();
            let err_d = v_d.introspect_schemas(&b_d).err().unwrap();
            assert!(err_d.contains("INVALID_ARGUMENT"), "RO deep param err: {err_d}");
            assert!(b_d.param_lt_acquired() > 0);
            assert_eq!(
                b_d.param_lt_acquired(),
                b_d.param_lt_destroyed(),
                "RO depth-rejected param leaked native LogicalType handle!"
            );
            assert_eq!(b_d.used_bytes(), 0);
        }

        // --- Part B: §2.3 Pooled one-shot `nextval` + view widened to 80x8KiB between GetFlightInfo & DoGet ---
        let wide_prefix = "z".repeat(8192);
        let cols_sql: String = (0..80)
            .map(|i| format!("1 AS c{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let widen_view_sql = format!(
            "CREATE OR REPLACE VIEW v_r11_widen AS SELECT COLUMNS(*) AS \"{wide_prefix}\\0\" FROM (SELECT {cols_sql}) t"
        );
        let oneshot_sql = "SELECT nextval('s_r11_widen') AS n, v_r11_widen.* FROM v_r11_widen";

        // B1. Under 1 MiB budget -> DoGet rejects BEFORE duckdb_to_arrow_schema (export count 1 -> 1)!
        {
            let mut cfg_1m = EngineConfig::default();
            cfg_1m.max_exec_memory_bytes = 1024 * 1024;
            let engine_1m = Arc::new(Engine::open(cfg_1m).unwrap());
            let setup = engine_1m.open_raw_connection().unwrap();
            setup.exec_ignore("CREATE SEQUENCE s_r11_widen START 1").unwrap();
            setup.exec_ignore("CREATE VIEW v_r11_widen AS SELECT 1 AS c0").unwrap();

            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine_1m.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: oneshot_sql.into(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            assert_eq!(engine_1m.memory_budget.arrow_schema_export_calls(), 1);
            assert_eq!(engine_1m.memory_budget.used_bytes(), 0);

            // Legally widen view to 80x8KiB between GetFlightInfo and first DoGet!
            setup.exec_ignore(&widen_view_sql).unwrap();

            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let err = match do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            {
                Ok(_) => panic!("FA-P1-04 VIOLATED (R10 2.3): widened pooled stream succeeded under 1 MiB!"),
                Err(st) => st,
            };
            assert_eq!(
                err.code(),
                tonic::Code::ResourceExhausted,
                "Expected RESOURCE_EXHAUSTED on widened pooled DoGet, got: {err}"
            );
            assert_eq!(
                engine_1m.memory_budget.arrow_schema_export_calls(),
                1,
                "FA-P1-04 VIOLATED (R10 2.3): duckdb_to_arrow_schema ran during widened pooled DoGet under 1 MiB!"
            );
            assert_eq!(engine_1m.memory_budget.used_bytes(), 0);
        }

        // B2. Under 8 MiB budget -> succeeds, preserves all 81 columns (n + 80 exact wide names), refunds to 0!
        {
            let mut cfg_8m = EngineConfig::default();
            cfg_8m.max_exec_memory_bytes = 8 * 1024 * 1024;
            let engine_8m = Arc::new(Engine::open(cfg_8m).unwrap());
            let setup = engine_8m.open_raw_connection().unwrap();
            setup.exec_ignore("CREATE SEQUENCE s_r11_widen START 1").unwrap();
            setup.exec_ignore("CREATE VIEW v_r11_widen AS SELECT 1 AS c0").unwrap();

            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine_8m.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: oneshot_sql.into(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            assert_eq!(engine_8m.memory_budget.arrow_schema_export_calls(), 1);

            setup.exec_ignore(&widen_view_sql).unwrap();

            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            assert_eq!(engine_8m.memory_budget.arrow_schema_export_calls(), 2);
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows(), 1);
            let out_schema = batches[0].schema();
            assert_eq!(out_schema.fields().len(), 81);
            assert_eq!(out_schema.field(0).name(), "n");
            let n_col = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap();
            assert_eq!(n_col.value(0), 1, "Expected nextval('s_r11_widen') == 1");
            for i in 0..80 {
                assert_eq!(
                    out_schema.field(i + 1).name(),
                    &format!("{wide_prefix}c{i}"),
                    "Widened pooled output field {i} mismatch"
                );
            }
            assert_eq!(engine_8m.memory_budget.used_bytes(), 0);
        }
    }

    /// Codex R11 §2.2 closure verification:
    /// Multi-batch backpressure (32,768 rows = 16 DuckDB chunks of 2,048 rows, single 135,000-byte
    /// column name under 1 MiB budget) across BOTH RO & RW (`PooledRaw` with `nextval`), verifying:
    /// 1. All 16 yielded `RecordBatch`es share the EXACT same `Arc<Schema>` and `field(0).name().as_ptr()`
    ///    as the stream header (`from_ffi_and_data_type`, zero per-batch String copies!).
    /// 2. The single shared `Arc<MemoryReservation>` (1x schema bytes, zero double-charge) stays alive
    ///    through full 8-batch channel backpressure AND after `InterruptibleBatchStream` drops while
    ///    batches remain alive, and refunds atomically to 0 once the final batch drops!
    /// 3. Full Flight `GetFlightInfo` + `DoGet` normal drain (all 32,768 rows + exact 135,000-byte name
    ///    + OK metric + 0 refund) AND early consumer drop (0 refund + no OK metric) on BOTH RO & RW!
    /// 4. `execute_collect_batches` + `ResultSpool::insert_reserved` preserves shared schema reservation
    ///    for both 0-row and multi-batch spools with zero double-charge and 0 refund on drop!
    #[tokio::test]
    async fn test_r12_fa_p1_04_multi_batch_shared_schema_backpressure_and_spool() {
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::error::FlightError;
        use crate::engine::classify::classify_sql;
        use crate::engine::executor::ConnTarget;
        use crate::engine::spool::{ReservedBatches, ResultSpool};
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::TryStreamExt;
        use prost::Message as ProstMessage;

        let wide_col = "z".repeat(135_000);
        let rw_sql = format!(
            "SELECT CAST(nextval('s_r12_bp') % 2 AS TINYINT) AS \"{wide_col}\" FROM range(32768)"
        );
        let ro_sql = format!(
            "SELECT CAST(i % 2 AS TINYINT) AS \"{wide_col}\" FROM range(32768) t(i)"
        );

        // 1. Direct executor stream backpressure + pointer identity + shared-reservation lifetime (RW & RO)
        for (label, sql, role, force_ro) in [
            ("RW_pooled_nextval", &rw_sql, "admin", false),
            ("RO_verified_stream", &ro_sql, "readonly", true),
        ] {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 1024 * 1024;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let setup = engine.open_raw_connection().unwrap();
            setup.exec_ignore("CREATE SEQUENCE s_r12_bp START 1").unwrap();

            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);

            let empty_params = Arc::new(ReservedBatches::empty(engine.memory_budget.clone()));
            let (header_schema, mut stream) = executor
                .execute_stream_reserved(sql, ConnTarget::Pooled, empty_params, role, None, force_ro)
                .await
                .unwrap();

            // Allow producer to fill the bounded mpsc::channel(8) under backpressure before reading!
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while engine.memory_budget.used_bytes() < 135_161 + 8 * 2048
                && tokio::time::Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let queued_used = engine.memory_budget.used_bytes();
            assert!(
                queued_used >= 135_161 + 8 * 2048 && queued_used < 1024 * 1024,
                "{label}: expected bounded backpressure usage (1x shared schema + 8 queued batches), got {queued_used}"
            );

            // Drain ALL 16 batches (32,768 rows) while keeping EVERY `(batch, res)` alive simultaneously!
            let mut held: Vec<(RecordBatch, MemoryReservation)> = Vec::new();
            let mut total_rows = 0usize;
            while let Some(item) = stream.next().await {
                let (b, r) = item.unwrap();
                total_rows += b.num_rows();
                held.push((b, r));
            }
            assert_eq!(total_rows, 32_768, "{label}: row count mismatch");
            assert!(held.len() >= 16, "{label}: expected >= 16 batches, got {}", held.len());

            // Drop `stream` (and producer's `VerifiedArrowStream`) while ALL 16 batches stay alive!
            drop(stream);
            tokio::time::sleep(Duration::from_millis(20)).await;

            // Verify EXACT Arc<Schema> & field(0).name().as_ptr() identity across header + ALL batches!
            let header_ptr = header_schema.field(0).name().as_ptr();
            for (idx, (b, _)) in held.iter().enumerate() {
                assert!(
                    Arc::ptr_eq(&b.schema(), &header_schema),
                    "{label}: batch {idx} did NOT share exact Arc<Schema> with header!"
                );
                assert_eq!(
                    b.schema().field(0).name().as_ptr(),
                    header_ptr,
                    "{label}: batch {idx} duplicated 135,000-byte column name String!"
                );
                assert_eq!(b.schema().field(0).name(), &wide_col);
            }

            // Shared 1x schema reservation MUST remain active while batches live (and NOT 16x!)
            let held_used = engine.memory_budget.used_bytes();
            assert!(
                held_used >= 135_161 + 16 * 2048 && held_used < 350_000,
                "{label}: expected 1x shared schema + 16 batch buffers alive after stream drop, got {held_used}"
            );

            // Drop all batches except the final one -> shared schema reservation STILL alive!
            let last = held.pop().unwrap();
            drop(held);
            let last_used = engine.memory_budget.used_bytes();
            assert!(
                last_used >= 135_161 && last_used < 160_000,
                "{label}: expected 1x shared schema + 1 batch alive on last holder, got {last_used}"
            );

            // Drop the final batch -> atomic refund to exact 0!
            drop(last);
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget after final batch drop");
        }

        // 2. Full Flight GetFlightInfo + DoGet (normal full drain AND early consumer drop) on 1 MiB (RW & RO)
        for (label, sql, role) in [
            ("Flight_RW_nextval", &rw_sql, "admin"),
            ("Flight_RO_verified", &ro_sql, "readonly"),
        ] {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 1024 * 1024;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let setup = engine.open_raw_connection().unwrap();
            setup.exec_ignore("CREATE SEQUENCE s_r12_bp START 1").unwrap();

            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: role.into(),
                role: role.into(),
            };

            // 2a. Normal full drain under 1 MiB (with backpressure pause before first poll!)
            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.clone(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth.clone());
            let stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();
            // Let producer fill channel(8) under backpressure before consumer begins polling!
            tokio::time::sleep(Duration::from_millis(40)).await;
            let decoded: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            let total_rows: usize = decoded.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(total_rows, 32_768, "{label}: full DoGet row count mismatch");
            assert_eq!(decoded[0].schema().field(0).name(), &wide_col);
            // Wait briefly for detached worker cleanup if any
            let cleanup_dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < cleanup_dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: full drain did not refund to 0");
            assert!(ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"));

            // 2b. Early consumer drop after reading first frame under 1 MiB -> 0 refund & no 2nd OK!
            let mut fi_req2 = Request::new(FlightDescriptor::default());
            fi_req2.extensions_mut().insert(auth.clone());
            let fi2 = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.clone(),
                    transaction_id: None,
                },
                fi_req2,
            )
            .await
            .unwrap()
            .into_inner();
            let any2 = arrow_flight::sql::Any::decode(
                fi2.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket2: TicketStatementQuery = any2.unpack().unwrap().unwrap();
            let mut dg_req2 = Request::new(Ticket::default());
            dg_req2.extensions_mut().insert(auth);
            let mut stream2 = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket2,
                dg_req2,
            )
            .await
            .unwrap()
            .into_inner();
            tokio::time::sleep(Duration::from_millis(40)).await;
            let first = stream2.next().await.unwrap().unwrap();
            assert!(!first.data_header.is_empty());
            drop(stream2);
            let drop_dl = tokio::time::Instant::now() + Duration::from_secs(3);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < drop_dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: early drop leaked budget");
            assert!(
                ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"),
                "{label}: early drop must NOT increment DoGet OK count"
            );
        }

        // 3. Spool (`execute_collect_batches` + `ResultSpool::insert_reserved`) 0-row & multi-batch schema lifetime
        {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 2 * 1024 * 1024;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let spool = ResultSpool::with_budget(8, 1024 * 1024, 60, engine.memory_budget.clone());

            // 3a. 0-row wide-schema spool still accounts 1x shared schema bytes inside ResultSpool!
            let zero_sql = format!("SELECT CAST(1 AS TINYINT) AS \"{wide_col}\" WHERE 1 = 0");
            let cls0 = classify_sql(&zero_sql);
            let (s0, b0, r0) = executor
                .execute_collect_batches(&zero_sql, ConnTarget::Pooled, &[], &cls0, None, Some(1024 * 1024))
                .await
                .unwrap();
            assert!(b0.is_empty());
            spool
                .insert_reserved(b"k0".to_vec(), s0, b0, r0, "admin".into(), "admin".into())
                .unwrap();
            assert!(
                spool.total_bytes() >= 135_161 && engine.memory_budget.used_bytes() >= 135_161,
                "0-row spooled wide schema must keep shared reservation alive in ResultSpool"
            );
            assert_eq!(
                spool.total_bytes(),
                engine.memory_budget.used_bytes(),
                "0-row spool byte accounting must match MemoryBudget exactly"
            );
            let taken0 = spool.take_authorized(b"k0", "admin", "admin").unwrap();
            assert_eq!(spool.total_bytes(), 0);
            drop(taken0);
            assert_eq!(engine.memory_budget.used_bytes(), 0);

            // 3a-neg. Sub-schema max_bytes cap rejects 0-row wide schema immediately and refunds to 0!
            let cap_err = executor
                .execute_collect_batches(&zero_sql, ConnTarget::Pooled, &[], &cls0, None, Some(100_000))
                .await
                .err()
                .expect("expected RESOURCE_EXHAUSTED for sub-schema cap");
            assert_eq!(cap_err.code(), tonic::Code::ResourceExhausted);
            let cap_dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < cap_dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(engine.memory_budget.used_bytes(), 0);

            // 3b. Multi-batch wide-schema spool deduplicates shared schema (1x, not 16x!) & refunds to 0!
            let cls1 = classify_sql(&ro_sql);
            let (s1, b1, r1) = executor
                .execute_collect_batches(&ro_sql, ConnTarget::Pooled, &[], &cls1, None, Some(1024 * 1024))
                .await
                .unwrap();
            assert!(b1.len() >= 16);
            for b in &b1 {
                assert!(Arc::ptr_eq(&b.schema(), &s1));
            }
            spool
                .insert_reserved(b"k1".to_vec(), s1, b1, r1, "admin".into(), "admin".into())
                .unwrap();
            let spooled_used = engine.memory_budget.used_bytes();
            assert_eq!(
                spool.total_bytes(),
                spooled_used,
                "Multi-batch spool byte accounting must match MemoryBudget exactly"
            );
            assert!(
                spool.total_bytes() >= 135_161 + 16 * 2048
                    && spool.total_bytes() < 350_000,
                "Multi-batch spool must charge shared schema once (spool={})",
                spool.total_bytes()
            );
            let taken1 = spool.take_authorized(b"k1", "admin", "admin").unwrap();
            assert_eq!(spool.total_bytes(), 0);
            drop(taken1);
            assert_eq!(engine.memory_budget.used_bytes(), 0);
        }
    }

    /// Codex R12 §2 closure verification:
    /// Proves exact pre-export `NextPowerOfTwo` native DuckDB `ArrowBuffer` capacity admission
    /// strictly BEFORE `duckdb_data_chunk_to_arrow` is ever called:
    /// 1. R12 §2.1: `SELECT nextval('s_r13_cap') AS n, repeat('x', 524289) AS a, repeat('y', 262145) AS b`
    ///    (logical 786,434 B -> native DuckDB `NextPowerOfTwo` 1,048,576 + 524,288 = 1,572,864 B!)
    ///    on BOTH RW (`nextval`) and RO paths:
    ///    - Under 1 MiB: rejected BEFORE `duckdb_data_chunk_to_arrow` (`arrow_chunk_export_calls == 0`),
    ///      0 data frames, exact `RESOURCE_EXHAUSTED`, 0 `DoGet OK`, budget refunded to 0!
    ///    - Under 8 MiB: `arrow_chunk_export_calls == 1`, exact values & lengths verified, 0 refund!
    /// 2. R12 §2.2: `SELECT nextval('s_r13_cap') AS n, repeat('x', 8388608) AS a` (8 MiB single string)
    ///    on BOTH RW and RO paths:
    ///    - Under 1 MiB: rejected BEFORE `duckdb_data_chunk_to_arrow` (`arrow_chunk_export_calls == 0`,
    ///      ZERO 8 MiB copy!), 0 data frames, exact `RESOURCE_EXHAUSTED`, 0 `DoGet OK`, 0 refund!
    ///    - Under 32 MiB: `arrow_chunk_export_calls == 1`, exact 8,388,608-byte value, 0 refund!
    /// 3. Direct queue reservation proof: `SELECT repeat('x', 262145) AS a` (logical 262,145 B ->
    ///    native capacity 524,288 B) keeps `batch_res.bytes() >= 524_288` while queued!
    /// 4. Nested/complex & ENUM pre-export rejections (`LIST`, `STRUCT`, `MAP`, `ARRAY`, `UNION`,
    ///    huge `ENUM`, `execute_collect_batches`) all reject with `arrow_chunk_export_calls == 0`,
    ///    and an all-types round-trip query succeeds cleanly with exact refund to 0!
    #[tokio::test]
    async fn test_r13_fa_p1_04_pre_export_chunk_capacity_admission_and_types() {
        use arrow::array::{Int64Array, StringArray};
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::error::FlightError;
        use crate::engine::classify::classify_sql;
        use crate::engine::executor::ConnTarget;
        use crate::engine::spool::ReservedBatches;
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::TryStreamExt;
        use prost::Message as ProstMessage;

        async fn run_flight_expect_pre_export_reject(
            label: &str,
            sql: &str,
            role: &str,
            setup_sql: Option<&str>,
            budget_bytes: usize,
        ) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            if let Some(s) = setup_sql {
                engine.open_raw_connection().unwrap().exec_ignore(s).unwrap();
            }
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: role.into(),
                role: role.into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let mut stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();

            let mut data_frames = 0usize;
            let mut err_status: Option<Status> = None;
            while let Some(frame) = stream.next().await {
                match frame {
                    Ok(fd) => {
                        if !fd.data_body.is_empty() {
                            data_frames += 1;
                        }
                    }
                    Err(st) => {
                        err_status = Some(st);
                        break;
                    }
                }
            }
            drop(stream);
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let st = err_status.unwrap_or_else(|| {
                panic!("{label}: expected RESOURCE_EXHAUSTED error, but stream completed OK")
            });
            assert_eq!(
                st.code(),
                tonic::Code::ResourceExhausted,
                "{label}: expected ResourceExhausted, got {st:?}"
            );
            assert!(
                st.message().contains("Global execution memory budget exceeded"),
                "{label}: unexpected message: {}",
                st.message()
            );
            assert_eq!(data_frames, 0, "{label}: must emit 0 data frames on pre-export reject");
            assert_eq!(
                engine.memory_budget.arrow_chunk_export_calls(),
                0,
                "{label}: duckdb_data_chunk_to_arrow MUST NOT be called when pre-export budget rejects!"
            );
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget");
            let m = ms.encode();
            assert!(
                m.contains("error_type=\"RESOURCE_EXHAUSTED\"} 1"),
                "{label}: expected exact 1 RESOURCE_EXHAUSTED metric, got:\n{m}"
            );
            assert!(
                !m.contains("method=\"DoGet\",status=\"OK\""),
                "{label}: must NOT increment DoGet OK on rejection, got:\n{m}"
            );
        }

        async fn run_flight_expect_ok(
            label: &str,
            sql: &str,
            role: &str,
            setup_sql: Option<&str>,
            budget_bytes: usize,
        ) -> Vec<RecordBatch> {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            if let Some(s) = setup_sql {
                engine.open_raw_connection().unwrap().exec_ignore(s).unwrap();
            }
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: role.into(),
                role: role.into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(
                engine.memory_budget.arrow_chunk_export_calls(),
                1,
                "{label}: expected exactly 1 chunk export"
            );
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget");
            assert!(
                ms.encode().contains("method=\"DoGet\",status=\"OK\"} 1"),
                "{label}: expected DoGet OK == 1"
            );
            batches
        }

        // 1. Codex R12 §2.1 (two VARCHAR columns: 524,289 + 262,145 => 1,048,576 + 524,288 = 1,572,864 B)
        let sql_21_rw = "SELECT nextval('s_r13_cap') AS n, repeat('x', 524289) AS a, repeat('y', 262145) AS b";
        let sql_21_ro = "SELECT CAST(1 AS BIGINT) AS n, repeat('x', 524289) AS a, repeat('y', 262145) AS b";
        run_flight_expect_pre_export_reject(
            "R12_2.1_RW_1MiB",
            sql_21_rw,
            "admin",
            Some("CREATE SEQUENCE s_r13_cap START 1"),
            1024 * 1024,
        )
        .await;
        run_flight_expect_pre_export_reject(
            "R12_2.1_RO_1MiB",
            sql_21_ro,
            "readonly",
            None,
            1024 * 1024,
        )
        .await;
        for (label, sql, role, setup) in [
            ("R12_2.1_RW_8MiB", sql_21_rw, "admin", Some("CREATE SEQUENCE s_r13_cap START 1")),
            ("R12_2.1_RO_8MiB", sql_21_ro, "readonly", None),
        ] {
            let batches = run_flight_expect_ok(label, sql, role, setup, 8 * 1024 * 1024).await;
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows(), 1);
            let n = batches[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
            let a = batches[0].column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0);
            let b = batches[0].column(2).as_any().downcast_ref::<StringArray>().unwrap().value(0);
            assert_eq!(n, 1, "{label}: n mismatch");
            assert_eq!(a.len(), 524_289, "{label}: a.len mismatch");
            assert!(a.bytes().all(|ch| ch == b'x'), "{label}: a content mismatch");
            assert_eq!(b.len(), 262_145, "{label}: b.len mismatch");
            assert!(b.bytes().all(|ch| ch == b'y'), "{label}: b content mismatch");
        }

        // 2. Codex R12 §2.2 (8 MiB single VARCHAR copy prevented BEFORE duckdb_data_chunk_to_arrow!)
        let sql_22_rw = "SELECT nextval('s_r13_cap') AS n, repeat('x', 8388608) AS a";
        let sql_22_ro = "SELECT CAST(1 AS BIGINT) AS n, repeat('x', 8388608) AS a";
        run_flight_expect_pre_export_reject(
            "R12_2.2_RW_1MiB",
            sql_22_rw,
            "admin",
            Some("CREATE SEQUENCE s_r13_cap START 1"),
            1024 * 1024,
        )
        .await;
        run_flight_expect_pre_export_reject(
            "R12_2.2_RO_1MiB",
            sql_22_ro,
            "readonly",
            None,
            1024 * 1024,
        )
        .await;
        for (label, sql, role, setup) in [
            ("R12_2.2_RW_32MiB", sql_22_rw, "admin", Some("CREATE SEQUENCE s_r13_cap START 1")),
            ("R12_2.2_RO_32MiB", sql_22_ro, "readonly", None),
        ] {
            let batches = run_flight_expect_ok(label, sql, role, setup, 32 * 1024 * 1024).await;
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows(), 1);
            let n = batches[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
            let a = batches[0].column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0);
            assert_eq!(n, 1, "{label}: n mismatch");
            assert_eq!(a.len(), 8_388_608, "{label}: 8MiB len mismatch");
            assert!(a.bytes().all(|ch| ch == b'x'), "{label}: 8MiB content mismatch");
        }

        // 3. Direct queue reservation proof: 262,145 B logical string reserves >= 524,288 B native NextPowerOfTwo capacity!
        {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 1024 * 1024;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let empty_params = Arc::new(ReservedBatches::empty(engine.memory_budget.clone()));
            let (_schema, mut stream) = executor
                .execute_stream_reserved(
                    "SELECT repeat('x', 262145) AS a",
                    ConnTarget::Pooled,
                    empty_params,
                    "readonly",
                    None,
                    true,
                )
                .await
                .unwrap();
            let (batch, batch_res) = stream.next().await.unwrap().unwrap();
            assert_eq!(engine.memory_budget.arrow_chunk_export_calls(), 1);
            assert!(
                batch.get_array_memory_size() < 300_000,
                "Arrow logical len should be < 300KB, got {}",
                batch.get_array_memory_size()
            );
            assert!(
                batch_res.bytes() >= 524_288 && engine.memory_budget.used_bytes() >= 524_288,
                "Queued batch reservation MUST reflect DuckDB 524,288 B NextPowerOfTwo native capacity (res={}, used={})",
                batch_res.bytes(),
                engine.memory_budget.used_bytes()
            );
            assert!(stream.next().await.is_none());
            drop(stream);
            drop(batch);
            drop(batch_res);
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(engine.memory_budget.used_bytes(), 0);
        }

        // 4. Nested/complex & ENUM pre-export rejections (ZERO duckdb_data_chunk_to_arrow calls!)
        let big_enum_setup = format!(
            "CREATE TYPE e_r13_big AS ENUM ('a', '{}', '{}')",
            "x".repeat(300_000),
            "y".repeat(300_000)
        );
        let big_enum_sql = "SELECT 'a'::e_r13_big AS e";
        for (label, sql, setup) in [
            ("R13_LIST_VARCHAR", "SELECT [repeat('x', 524289), repeat('y', 262145)] AS l", None),
            ("R13_STRUCT_VARCHAR", "SELECT {'a': repeat('x', 524289), 'b': repeat('y', 262145)} AS s", None),
            ("R13_MAP_VARCHAR", "SELECT MAP {'k': repeat('x', 1048577)} AS m", None),
            ("R13_ARRAY_VARCHAR", "SELECT [repeat('x', 524289), repeat('y', 262145)]::VARCHAR[2] AS arr", None),
            ("R13_UNION_VARCHAR", "SELECT union_value(s := repeat('x', 524289)) AS u", None),
            ("R13_ENUM_BIG_DICT", big_enum_sql, Some(big_enum_setup.as_str())),
        ] {
            run_flight_expect_pre_export_reject(label, sql, "admin", setup, 1024 * 1024).await;
        }

        // 4b. execute_collect_batches (spool path) ALSO rejects BEFORE duckdb_data_chunk_to_arrow!
        {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 1024 * 1024;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let cls = classify_sql(sql_21_ro);
            let err = executor
                .execute_collect_batches(sql_21_ro, ConnTarget::Pooled, &[], &cls, None, Some(1024 * 1024))
                .await
                .err()
                .expect("expected RESOURCE_EXHAUSTED on collect_batches");
            assert_eq!(err.code(), tonic::Code::ResourceExhausted);
            assert_eq!(engine.memory_budget.arrow_chunk_export_calls(), 0);
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(engine.memory_budget.used_bytes(), 0);
        }

        // 5. All-types round-trip completeness under ColumnExportPlan
        {
            let all_types_sql = "\
                SELECT \
                    NULL AS c_null, \
                    true AS c_bool, \
                    CAST(1 AS TINYINT) AS c_i8, \
                    CAST(2 AS SMALLINT) AS c_i16, \
                    CAST(3 AS INTEGER) AS c_i32, \
                    CAST(4 AS BIGINT) AS c_i64, \
                    CAST(5 AS HUGEINT) AS c_i128, \
                    CAST(6 AS UTINYINT) AS c_u8, \
                    CAST(7 AS USMALLINT) AS c_u16, \
                    CAST(8 AS UINTEGER) AS c_u32, \
                    CAST(9 AS UBIGINT) AS c_u64, \
                    CAST(10 AS UHUGEINT) AS c_u128, \
                    CAST(1.5 AS FLOAT) AS c_f32, \
                    CAST(2.5 AS DOUBLE) AS c_f64, \
                    CAST(123.4567 AS DECIMAL(18,4)) AS c_dec, \
                    DATE '2026-12-13' AS c_date, \
                    TIME '12:34:56' AS c_time, \
                    TIMESTAMP '2026-12-13 12:34:56' AS c_ts, \
                    TIMESTAMPTZ '2026-12-13 12:34:56+00' AS c_tstz, \
                    INTERVAL 3 DAYS AS c_iv, \
                    UUID '01234567-89ab-cdef-0123-456789abcdef' AS c_uuid, \
                    'hello' AS c_str, \
                    CAST('{\"k\":1}' AS JSON) AS c_json, \
                    '\\xDE\\xAD'::BLOB AS c_blob, \
                    '10101'::BIT AS c_bit, \
                    CAST(123456789012345678901234567890 AS BIGNUM) AS c_bignum, \
                    'alpha'::e_r13_small AS c_enum, \
                    [1, 2, NULL] AS c_list, \
                    [10, 20]::INT[2] AS c_arr, \
                    {'x': 'abc', 'y': 42} AS c_struct, \
                    MAP {'k1': 'v1', 'k2': 'v2'} AS c_map, \
                    union_value(a := 'uval') AS c_union";
            let batches = run_flight_expect_ok(
                "R13_ALL_TYPES",
                all_types_sql,
                "admin",
                Some("CREATE TYPE e_r13_small AS ENUM ('alpha', 'beta')"),
                8 * 1024 * 1024,
            )
            .await;
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows(), 1);
            assert_eq!(batches[0].num_columns(), 32);
        }
    }

    /// Codex R13 §2 + §3.1 closure verification (4 separated counterexamples + zero-copy ENUM
    /// telemetry + peak-budget invariant + raised-budget deep content & NULL checks):
    /// 1. R13 §2.1: `LIST(BIGINT[1024])`, empty `LIST`, `MAP(VARCHAR, BIGINT[1024])`, and
    ///    `LIST(STRUCT(BIGINT[1024]))` — reject BEFORE `duckdb_data_chunk_to_arrow` under 1 MiB
    ///    (preventing 16 MiB default `Vector child_copy` allocation), pass with full content check
    ///    under 32 MiB!
    /// 2. R13 §2.2: `UNION(INTEGER[65536])` — reject BEFORE `duckdb_data_chunk_to_arrow` under
    ///    1 MiB (preventing multi-MiB `vector<Value>` materialization), pass with full 65,536-elem
    ///    + NULL verification under 16 MiB!
    /// 3. R13 §2.3: Wide batch `1000 × TINYINT + repeat('x', 524288) + repeat('y', 131072)` —
    ///    reject BEFORE `duckdb_data_chunk_to_arrow` under 1 MiB via ABI-calibrated 1,280 B/node
    ///    accounting, pass with all 1,002 columns verified under 4 MiB!
    /// 4. R13 §2.4: 2 MiB `ENUM` label (`CREATE TYPE e_r14_2m AS ENUM ('a', '<2,097,152 x>')`) —
    ///    reject BEFORE `duckdb_data_chunk_to_arrow` under 1 MiB with `enum_dict_length_reads == 2`
    ///    and `enum_dict_copied_bytes == 0` (ZERO `strdup` copy!), pass under 16 MiB with value &
    ///    NULL verification and `enum_dict_copied_bytes == 0`!
    #[tokio::test]
    async fn test_r14_fa_p1_04_list_array_union_wide_node_and_zerocopy_enum() {
        use arrow::array::{
            Array, FixedSizeListArray, Int32Array, Int64Array, Int8Array, ListArray, StringArray,
            UnionArray,
        };
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::error::FlightError;
        use arrow_schema::DataType;
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::TryStreamExt;
        use prost::Message as ProstMessage;

        struct RejectTelemetry {
            peak_used: usize,
            export_calls: u64,
            enum_reads: u64,
            enum_copied: u64,
        }

        async fn run_expect_pre_export_reject(
            label: &str,
            sql: &str,
            role: &str,
            setup_sql: Option<&str>,
            budget_bytes: usize,
        ) -> RejectTelemetry {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            if let Some(s) = setup_sql {
                engine.open_raw_connection().unwrap().exec_ignore(s).unwrap();
            }
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: role.into(),
                role: role.into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let mut stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();

            let mut data_frames = 0usize;
            let mut err_status: Option<Status> = None;
            while let Some(frame) = stream.next().await {
                match frame {
                    Ok(fd) => {
                        if !fd.data_body.is_empty() {
                            data_frames += 1;
                        }
                    }
                    Err(st) => {
                        err_status = Some(st);
                        break;
                    }
                }
            }
            drop(stream);
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let st = err_status.unwrap_or_else(|| {
                panic!("{label}: expected RESOURCE_EXHAUSTED error, but stream completed OK")
            });
            assert_eq!(
                st.code(),
                tonic::Code::ResourceExhausted,
                "{label}: expected ResourceExhausted, got {st:?}"
            );
            assert!(
                st.message().contains("Global execution memory budget exceeded"),
                "{label}: unexpected message: {}",
                st.message()
            );
            assert_eq!(data_frames, 0, "{label}: must emit 0 data frames on pre-export reject");
            let export_calls = engine.memory_budget.arrow_chunk_export_calls();
            let peak_used = engine.memory_budget.peak_used_bytes();
            let enum_reads = engine.memory_budget.enum_dict_length_reads();
            let enum_copied = engine.memory_budget.enum_dict_copied_bytes();
            assert_eq!(
                export_calls, 0,
                "{label}: duckdb_data_chunk_to_arrow MUST NOT be called on pre-export rejection"
            );
            assert!(
                peak_used <= budget_bytes,
                "{label}: peak accounted memory {peak_used} exceeded budget {budget_bytes}"
            );
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget");
            let m = ms.encode();
            assert!(
                m.lines()
                    .any(|l| l.trim() == "flight_sql_errors_total{error_type=\"RESOURCE_EXHAUSTED\"} 1"),
                "{label}: expected exact 1 RESOURCE_EXHAUSTED metric line, got:\n{m}"
            );
            assert!(
                !m.contains("method=\"DoGet\",status=\"OK\""),
                "{label}: must NOT increment DoGet OK on rejection, got:\n{m}"
            );
            RejectTelemetry {
                peak_used,
                export_calls,
                enum_reads,
                enum_copied,
            }
        }

        async fn run_expect_ok(
            label: &str,
            sql: &str,
            role: &str,
            setup_sql: Option<&str>,
            budget_bytes: usize,
        ) -> (Vec<RecordBatch>, usize, u64, u64) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            if let Some(s) = setup_sql {
                engine.open_raw_connection().unwrap().exec_ignore(s).unwrap();
            }
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: role.into(),
                role: role.into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let peak_used = engine.memory_budget.peak_used_bytes();
            let enum_reads = engine.memory_budget.enum_dict_length_reads();
            let enum_copied = engine.memory_budget.enum_dict_copied_bytes();
            assert!(
                engine.memory_budget.arrow_chunk_export_calls() >= 1,
                "{label}: expected >= 1 chunk export"
            );
            assert!(
                peak_used <= budget_bytes,
                "{label}: peak accounted memory {peak_used} exceeded budget {budget_bytes}"
            );
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget");
            assert!(
                ms.encode()
                    .lines()
                    .any(|l| l.trim() == "flight_sql_requests_total{method=\"DoGet\",status=\"OK\"} 1"),
                "{label}: expected exact DoGet OK == 1"
            );
            (batches, peak_used, enum_reads, enum_copied)
        }

        // 1. Codex R13 §2.1: LIST(BIGINT[1024]), empty LIST, MAP(VARCHAR, BIGINT[1024]), LIST(STRUCT(ARRAY))
        let sql_list_arr_ro = "SELECT list_value(range(1024)::BIGINT[1024]) AS a";
        let sql_list_arr_rw =
            "SELECT nextval('s_r14_la') AS n, list_value(range(1024)::BIGINT[1024]) AS a";
        for (label, sql, role, setup) in [
            ("R14_2.1_LIST_ARR_RO_1MiB", sql_list_arr_ro, "readonly", None),
            (
                "R14_2.1_LIST_ARR_RW_1MiB",
                sql_list_arr_rw,
                "admin",
                Some("CREATE SEQUENCE s_r14_la START 1"),
            ),
            (
                "R14_2.1_EMPTY_LIST_ARR_1MiB",
                "SELECT []::BIGINT[1024][] AS a",
                "readonly",
                None,
            ),
            (
                "R14_2.1_MAP_ARR_1MiB",
                "SELECT MAP {'k': range(1024)::BIGINT[1024]} AS m",
                "readonly",
                None,
            ),
            (
                "R14_2.1_LIST_STRUCT_ARR_1MiB",
                "SELECT [{'x': range(1024)::BIGINT[1024]}] AS s",
                "readonly",
                None,
            ),
        ] {
            let t = run_expect_pre_export_reject(label, sql, role, setup, 1024 * 1024).await;
            assert_eq!(t.export_calls, 0);
            assert!(t.peak_used <= 1024 * 1024);
        }
        // Raised-budget (32 MiB) positive verification for LIST(BIGINT[1024]) including NULL row!
        let (la_batches, la_peak, _, _) = run_expect_ok(
            "R14_2.1_LIST_ARR_32MiB",
            "SELECT list_value(range(1024)::BIGINT[1024]) AS a UNION ALL SELECT CAST(NULL AS BIGINT[1024][])",
            "readonly",
            None,
            32 * 1024 * 1024,
        )
        .await;
        assert!(la_peak > 16 * 1024 * 1024 && la_peak <= 32 * 1024 * 1024);
        let la_rows: usize = la_batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(la_rows, 2);
        let la_schema = la_batches[0].schema();
        match la_schema.field(0).data_type() {
            DataType::List(f) => match f.data_type() {
                DataType::FixedSizeList(inner, 1024) => {
                    assert_eq!(inner.data_type(), &DataType::Int64);
                }
                other => panic!("Unexpected LIST child type: {other:?}"),
            },
            other => panic!("Unexpected LIST type: {other:?}"),
        }
        let mut saw_non_null_arr = false;
        let mut saw_null_arr = false;
        for b in &la_batches {
            let list_arr = b.column(0).as_any().downcast_ref::<ListArray>().unwrap();
            for row in 0..b.num_rows() {
                if list_arr.is_null(row) {
                    saw_null_arr = true;
                } else {
                    let list_val = list_arr.value(row);
                    let fsl = list_val.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
                    assert_eq!(fsl.len(), 1);
                    let elem_arr = fsl.value(0);
                    let i64s = elem_arr.as_any().downcast_ref::<Int64Array>().unwrap();
                    assert_eq!(i64s.len(), 1024);
                    assert_eq!(i64s.value(0), 0);
                    assert_eq!(i64s.value(1023), 1023);
                    for i in 0..1024 {
                        assert_eq!(i64s.value(i), i as i64);
                    }
                    saw_non_null_arr = true;
                }
            }
        }
        assert!(saw_non_null_arr && saw_null_arr);

        // 2. Codex R13 §2.2: UNION(INTEGER[65536])
        let sql_union_ro = "SELECT union_value(a := range(65536)::INTEGER[]) AS u";
        let sql_union_rw =
            "SELECT nextval('s_r14_u') AS n, union_value(a := range(65536)::INTEGER[]) AS u";
        for (label, sql, role, setup) in [
            ("R14_2.2_UNION_LIST_RO_1MiB", sql_union_ro, "readonly", None),
            (
                "R14_2.2_UNION_LIST_RW_1MiB",
                sql_union_rw,
                "admin",
                Some("CREATE SEQUENCE s_r14_u START 1"),
            ),
        ] {
            let t = run_expect_pre_export_reject(label, sql, role, setup, 1024 * 1024).await;
            assert_eq!(t.export_calls, 0);
            assert!(t.peak_used <= 1024 * 1024);
        }
        let (u_batches, u_peak, _, _) = run_expect_ok(
            "R14_2.2_UNION_LIST_16MiB",
            "SELECT union_value(a := range(65536)::INTEGER[]) AS u UNION ALL SELECT CAST(NULL AS UNION(a INTEGER[]))",
            "readonly",
            None,
            16 * 1024 * 1024,
        )
        .await;
        assert!(u_peak > 4 * 1024 * 1024 && u_peak <= 16 * 1024 * 1024);
        let u_rows: usize = u_batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(u_rows, 2);
        assert!(matches!(u_batches[0].schema().field(0).data_type(), DataType::Union(_, _)));
        let mut saw_union_data = false;
        let mut saw_union_null = false;
        for b in &u_batches {
            let uarr = b.column(0).as_any().downcast_ref::<UnionArray>().unwrap();
            let member = uarr.child(0).as_any().downcast_ref::<ListArray>().unwrap();
            for row in 0..b.num_rows() {
                assert_eq!(uarr.type_id(row), 0);
                if member.is_null(row) {
                    saw_union_null = true;
                } else {
                    let vals = member.value(row);
                    let i32s = vals.as_any().downcast_ref::<Int32Array>().unwrap();
                    assert_eq!(i32s.len(), 65_536);
                    assert_eq!(i32s.value(0), 0);
                    assert_eq!(i32s.value(65_535), 65_535);
                    for i in 0..65_536 {
                        assert_eq!(i32s.value(i), i as i32);
                    }
                    saw_union_data = true;
                }
            }
        }
        assert!(saw_union_data && saw_union_null);

        // 3. Codex R13 §2.3: Wide batch 1000 x TINYINT + repeat('x', 524288) + repeat('y', 131072)
        let mut wide_cols: Vec<String> = (0..1000)
            .map(|i| format!("1::TINYINT AS c{i:03}"))
            .collect();
        wide_cols.push("repeat('x', 524288) AS a".to_string());
        wide_cols.push("repeat('y', 131072) AS b".to_string());
        let wide_sql = format!("SELECT {}", wide_cols.join(", "));
        let t_wide =
            run_expect_pre_export_reject("R14_2.3_WIDE_1002_1MiB", &wide_sql, "readonly", None, 1024 * 1024)
                .await;
        assert_eq!(t_wide.export_calls, 0);
        assert!(t_wide.peak_used <= 1024 * 1024);
        let (w_batches, w_peak, _, _) =
            run_expect_ok("R14_2.3_WIDE_1002_4MiB", &wide_sql, "readonly", None, 4 * 1024 * 1024)
                .await;
        assert!(w_peak > 1024 * 1024 && w_peak <= 4 * 1024 * 1024);
        assert_eq!(w_batches.len(), 1);
        assert_eq!(w_batches[0].num_rows(), 1);
        assert_eq!(w_batches[0].num_columns(), 1002);
        for i in 0..1000 {
            let col = w_batches[0]
                .column(i)
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap();
            assert_eq!(col.value(0), 1);
        }
        let col_a = w_batches[0]
            .column(1000)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0);
        let col_b = w_batches[0]
            .column(1001)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0);
        assert_eq!(col_a.len(), 524_288);
        assert!(col_a.bytes().all(|c| c == b'x'));
        assert_eq!(col_b.len(), 131_072);
        assert!(col_b.bytes().all(|c| c == b'y'));

        // 4. Codex R13 §2.4: 2 MiB ENUM label inspected ZERO-COPY (0 copied bytes, 2 length reads!)
        let enum_2m_label = "x".repeat(2_097_152);
        let enum_2m_setup = format!("CREATE TYPE e_r14_2m AS ENUM ('a', '{enum_2m_label}')");
        let t_enum = run_expect_pre_export_reject(
            "R14_2.4_ENUM_2M_1MiB",
            "SELECT 'a'::e_r14_2m AS e",
            "admin",
            Some(enum_2m_setup.as_str()),
            1024 * 1024,
        )
        .await;
        assert_eq!(t_enum.export_calls, 0);
        assert_eq!(
            t_enum.enum_reads, 2,
            "expected exactly 2 zero-copy ENUM label length probes ('a' + 2MiB item)"
        );
        assert_eq!(
            t_enum.enum_copied, 0,
            "ENUM planner MUST NOT strdup/copy any label bytes!"
        );
        let (e_batches, e_peak, e_reads, e_copied) = run_expect_ok(
            "R14_2.4_ENUM_2M_16MiB",
            "SELECT 'a'::e_r14_2m AS e UNION ALL SELECT CAST(NULL AS e_r14_2m)",
            "admin",
            Some(enum_2m_setup.as_str()),
            16 * 1024 * 1024,
        )
        .await;
        assert_eq!(e_reads, 2);
        assert_eq!(e_copied, 0);
        assert!(e_peak > 4 * 1024 * 1024 && e_peak <= 16 * 1024 * 1024);
        let e_rows: usize = e_batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(e_rows, 2);
        let mut saw_a = false;
        let mut saw_null_e = false;
        for b in &e_batches {
            // `FlightDataEncoder` hydrates DuckDB ENUM `Dictionary` -> `Utf8` on the wire.
            let strs = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            for row in 0..b.num_rows() {
                if strs.is_null(row) {
                    saw_null_e = true;
                } else {
                    assert_eq!(strs.value(row), "a");
                    saw_a = true;
                }
            }
        }
        assert!(saw_a && saw_null_e);

        // 5. Codex R13 §3.1: GEOMETRY export (internal BLOB vector >= STANDARD_VECTOR_SIZE)
        let (g_batches, g_peak, _, _) = run_expect_ok(
            "R14_3.1_GEOMETRY_1MiB",
            "SELECT 'POINT(1 2)'::GEOMETRY AS g",
            "readonly",
            None,
            1024 * 1024,
        )
        .await;
        assert_eq!(g_batches.len(), 1);
        assert_eq!(g_batches[0].num_rows(), 1);
        assert!(
            g_peak >= 32 * 1024 && g_peak <= 1024 * 1024,
            "GEOMETRY export must reserve internal BLOB vector >= 32 KiB, got peak={g_peak}"
        );
    }

    /// Codex R14 §2 + R14-P2-01 closure verification:
    /// 1. R14 §2.1: `SELECT CAST(NULL AS UNION(a BOOLEAN[96][][4097])) AS u` (recursive NULL
    ///    `SetValue` placeholder doubling + second-level `VectorArrayBuffer::ReserveInternal`
    ///    rounding), plus exact `2048/2049` and `4096/4097` boundaries AND empty-list vs NULL-list
    ///    semantic distinction!
    /// 2. R14 §2.2: `LIST` of 1,024 32-member `UNION`s (and nested multi-member `UNION` with long
    ///    member names) — reject BEFORE `duckdb_data_chunk_to_arrow` under 1 MiB, verify all 1,024
    ///    tags & values under 16 MiB!
    /// 3. R14 §2.3: `UNION` containing `MAP` of 2,460 `SMALLINT -> SMALLINT` pairs — reject BEFORE
    ///    `duckdb_data_chunk_to_arrow` under 1 MiB, verify all 2,460 key-value pairs under 8 MiB!
    /// 4. R14-P2-01: ODR-clean `DEP_DUCKDB_INCLUDE` ENUM bridge regression across long label, NULL,
    ///    and multi-batch streaming!
    #[tokio::test]
    async fn test_r15_fa_p1_04_union_null_reserve_nested_union_map_and_odr_bridge() {
        use arrow::array::{
            Array, Int16Array, Int8Array, ListArray, MapArray, StringArray, UnionArray,
        };
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::error::FlightError;
        use arrow_schema::DataType;
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::TryStreamExt;
        use prost::Message as ProstMessage;

        async fn run_expect_pre_export_reject(
            label: &str,
            sql: &str,
            budget_bytes: usize,
        ) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let mut stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();

            let mut data_frames = 0usize;
            let mut err_status: Option<Status> = None;
            while let Some(frame) = stream.next().await {
                match frame {
                    Ok(fd) => {
                        if !fd.data_body.is_empty() {
                            data_frames += 1;
                        }
                    }
                    Err(st) => {
                        err_status = Some(st);
                        break;
                    }
                }
            }
            drop(stream);
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let st = err_status.unwrap_or_else(|| {
                panic!("{label}: expected RESOURCE_EXHAUSTED error, but stream completed OK")
            });
            assert_eq!(
                st.code(),
                tonic::Code::ResourceExhausted,
                "{label}: expected ResourceExhausted, got {st:?}"
            );
            assert!(
                st.message().contains("Global execution memory budget exceeded"),
                "{label}: unexpected message: {}",
                st.message()
            );
            assert_eq!(data_frames, 0, "{label}: must emit 0 data frames on pre-export reject");
            assert_eq!(
                engine.memory_budget.arrow_chunk_export_calls(),
                0,
                "{label}: duckdb_data_chunk_to_arrow MUST NOT be called on pre-export rejection"
            );
            assert!(
                engine.memory_budget.peak_used_bytes() <= budget_bytes,
                "{label}: peak {} exceeded budget {budget_bytes}",
                engine.memory_budget.peak_used_bytes()
            );
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget");
            let m = ms.encode();
            assert!(
                m.lines()
                    .any(|l| l.trim() == "flight_sql_errors_total{error_type=\"RESOURCE_EXHAUSTED\"} 1"),
                "{label}: expected exact 1 RESOURCE_EXHAUSTED metric, got:\n{m}"
            );
            assert!(
                !m.contains("method=\"DoGet\",status=\"OK\""),
                "{label}: must NOT increment DoGet OK on rejection, got:\n{m}"
            );
        }

        async fn run_expect_ok(
            label: &str,
            sql: &str,
            setup_sql: Option<&str>,
            budget_bytes: usize,
        ) -> (Vec<RecordBatch>, usize, u64, u64) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            if let Some(s) = setup_sql {
                engine.open_raw_connection().unwrap().exec_ignore(s).unwrap();
            }
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap();
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let peak_used = engine.memory_budget.peak_used_bytes();
            let enum_reads = engine.memory_budget.enum_dict_length_reads();
            let enum_copied = engine.memory_budget.enum_dict_copied_bytes();
            assert!(
                engine.memory_budget.arrow_chunk_export_calls() >= 1,
                "{label}: expected >= 1 chunk export"
            );
            assert!(
                peak_used <= budget_bytes,
                "{label}: peak {peak_used} exceeded budget {budget_bytes}"
            );
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget");
            assert!(
                ms.encode()
                    .lines()
                    .any(|l| l.trim() == "flight_sql_requests_total{method=\"DoGet\",status=\"OK\"} 1"),
                "{label}: expected exact DoGet OK == 1"
            );
            (batches, peak_used, enum_reads, enum_copied)
        }

        // 1. Codex R14 §2.1: NULL UNION(a BOOLEAN[96][][4097]) recursive SetValue Reserve doubling
        let sql_null_4097 = "SELECT CAST(NULL AS UNION(a BOOLEAN[96][][4097])) AS u";
        run_expect_pre_export_reject("R15_2.1_NULL_4097_1MiB", sql_null_4097, 1024 * 1024).await;
        // Boundary 2048 vs 2049 & 4096 vs 4097 under 1 MiB:
        // - 2048 NULL placeholders fit inside initial STANDARD_VECTOR_SIZE (2048) with 0 Reserve!
        let (b_2048, peak_2048, _, _) = run_expect_ok(
            "R15_2.1_BOUNDARY_2048_1MiB",
            "SELECT CAST(NULL AS UNION(a BOOLEAN[96][][2048])) AS u",
            None,
            1024 * 1024,
        )
        .await;
        assert_eq!(b_2048.len(), 1);
        assert_eq!(b_2048[0].num_rows(), 1);
        assert!(b_2048[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap().child(0).is_null(0));
        // - 2049 crosses 2048 -> Reserve(4096) -> Bool 196,608 -> 524,288 (~937 KiB, +369 KiB jump!);
        //   and with width 129 (4096 * 129 = 528,384 -> NextPowerOfTwo 1,048,576), 2048 passes on
        //   1 MiB while 2049 rejects on 1 MiB!
        let (b_129_2048, _, _, _) = run_expect_ok(
            "R15_2.1_BOUNDARY_129_2048_1MiB",
            "SELECT CAST(NULL AS UNION(a BOOLEAN[129][][2048])) AS u",
            None,
            1024 * 1024,
        )
        .await;
        assert_eq!(b_129_2048[0].num_rows(), 1);
        run_expect_pre_export_reject(
            "R15_2.1_BOUNDARY_129_2049_1MiB",
            "SELECT CAST(NULL AS UNION(a BOOLEAN[129][][2049])) AS u",
            1024 * 1024,
        )
        .await;
        let (b_2049, peak_2049, _, _) = run_expect_ok(
            "R15_2.1_BOUNDARY_2049_1MiB",
            "SELECT CAST(NULL AS UNION(a BOOLEAN[96][][2049])) AS u",
            None,
            1024 * 1024,
        )
        .await;
        assert_eq!(b_2049[0].num_rows(), 1);
        assert!(
            peak_2049 >= peak_2048 + 300_000,
            "2049 must capture first Reserve(2048->4096) jump (peak_2048={peak_2048}, peak_2049={peak_2049})"
        );
        // - 4096 stays at 4096 (~1.08 MiB -> passes at 1.5 MiB), whereas 4097 jumps 4096 -> 8192
        //   (Bool 524,288 + 1,048,576 = 1,572,864 B overlap, ~1.88 MiB total -> rejects at BOTH
        //   1 MiB and 1.5 MiB, passes at 8 MiB!)
        let (b_4096, peak_4096, _, _) = run_expect_ok(
            "R15_2.1_BOUNDARY_4096_1536KiB",
            "SELECT CAST(NULL AS UNION(a BOOLEAN[96][][4096])) AS u",
            None,
            1536 * 1024,
        )
        .await;
        assert_eq!(b_4096[0].num_rows(), 1);
        run_expect_pre_export_reject(
            "R15_2.1_BOUNDARY_4097_1536KiB",
            sql_null_4097,
            1536 * 1024,
        )
        .await;
        let (b_4097, peak_4097, _, _) = run_expect_ok(
            "R15_2.1_NULL_4097_8MiB",
            sql_null_4097,
            None,
            8 * 1024 * 1024,
        )
        .await;
        assert_eq!(b_4097.len(), 1);
        assert_eq!(b_4097[0].num_rows(), 1);
        let u4097 = b_4097[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(u4097.type_id(0), 0);
        assert!(u4097.child(0).is_null(0), "NULL UNION row must decode as NULL member");
        assert!(
            peak_2048 < peak_2049
                && peak_2049 < peak_4096
                && peak_4097 >= peak_4096 + 700_000
                && peak_4097 > 1_800_000,
            "Expected strict Reserve tier progression: peak_2048={peak_2048}, peak_2049={peak_2049}, peak_4096={peak_4096}, peak_4097={peak_4097}"
        );

        // Empty non-NULL list vs NULL list semantic distinction inside UNION:
        // Both construct a non-NULL ARRAY[4097], but 4,097 empty lists (`[]`) perform 0 PushBacks
        // (~1.90 MiB -> passes at 2 MiB!), whereas 4,097 NULL lists (`NULL`) perform 4,097
        // PushBacks triggering Reserve(4096->8192) while `val` stays alive (~2.40 MiB -> rejects
        // at 2 MiB and passes at 8 MiB with strictly higher peak!).
        let sql_empty_lists_4097 =
            "SELECT union_value(a := list_resize([[]::BOOLEAN[96][]], 4097, []::BOOLEAN[96][])::BOOLEAN[96][][4097]) AS u";
        let sql_null_lists_4097 =
            "SELECT union_value(a := list_resize([NULL::BOOLEAN[96][]], 4097, NULL::BOOLEAN[96][])::BOOLEAN[96][][4097]) AS u";
        let (b_empty_4097, peak_empty_4097, _, _) =
            run_expect_ok("R15_2.1_EMPTY_LIST_4097_2MiB", sql_empty_lists_4097, None, 2 * 1024 * 1024)
                .await;
        assert_eq!(b_empty_4097[0].num_rows(), 1);
        let u_empty = b_empty_4097[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert!(!u_empty.child(0).is_null(0), "Non-NULL array of empty lists must not be NULL");
        run_expect_pre_export_reject("R15_2.1_NULL_LIST_4097_2MiB", sql_null_lists_4097, 2 * 1024 * 1024)
            .await;
        let (b_null_lists_4097, peak_null_lists_4097, _, _) =
            run_expect_ok("R15_2.1_NULL_LIST_4097_8MiB", sql_null_lists_4097, None, 8 * 1024 * 1024)
                .await;
        assert_eq!(b_null_lists_4097[0].num_rows(), 1);
        assert!(
            peak_empty_4097 < peak_null_lists_4097,
            "Empty non-NULL lists (0 PushBacks, peak={peak_empty_4097}) must stay below NULL-list Reserve peak ({peak_null_lists_4097})"
        );

        // 2. Codex R14 §2.2: LIST of 1,024 32-member UNIONs (plus long member names!)
        let members_32 = (0..32)
            .map(|i| format!("m{i} TINYINT"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql_nested_union = format!(
            "SELECT union_value(a := list_transform(range(1024), lambda x: CAST(union_value(m0 := (x % 2)::TINYINT) AS UNION({members_32})))) AS u"
        );
        run_expect_pre_export_reject("R15_2.2_NESTED_UNION_32M_1MiB", &sql_nested_union, 1024 * 1024)
            .await;
        // Also test long member names inside nested UNION (16 members x 252-byte names x 256 items => ~1.9 MiB > 1 MiB)
        let long_members = (0..16)
            .map(|i| format!("\"{}_{}\" TINYINT", "u".repeat(250), i))
            .collect::<Vec<_>>()
            .join(", ");
        let long_m0 = format!("\"{}_0\"", "u".repeat(250));
        let sql_long_names_union = format!(
            "SELECT union_value(a := list_transform(range(256), lambda x: CAST(union_value({long_m0} := (x % 2)::TINYINT) AS UNION({long_members})))) AS u"
        );
        run_expect_pre_export_reject(
            "R15_2.2_NESTED_UNION_LONG_NAMES_1MiB",
            &sql_long_names_union,
            1024 * 1024,
        )
        .await;
        let (ln_batches, ln_peak, _, _) = run_expect_ok(
            "R15_2.2_NESTED_UNION_LONG_NAMES_8MiB",
            &sql_long_names_union,
            None,
            8 * 1024 * 1024,
        )
        .await;
        assert!(ln_peak > 1024 * 1024 && ln_peak <= 8 * 1024 * 1024);
        assert_eq!(ln_batches.len(), 1);
        let ln_outer_u = ln_batches[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(ln_outer_u.type_id(0), 0);
        let ln_outer_list = ln_outer_u.child(0).as_any().downcast_ref::<ListArray>().unwrap();
        let ln_inner_vals = ln_outer_list.value(0);
        let ln_inner_u = ln_inner_vals.as_any().downcast_ref::<UnionArray>().unwrap();
        if let DataType::Union(fields, _) = ln_inner_u.data_type() {
            assert_eq!(fields.len(), 16);
            for (i, (_, f)) in fields.iter().enumerate() {
                assert_eq!(f.name(), &format!("{}_{}", "u".repeat(250), i));
            }
        } else {
            panic!("expected inner DataType::Union");
        }
        assert_eq!(ln_inner_u.len(), 256);
        let ln_m0_arr = ln_inner_u.child(0).as_any().downcast_ref::<Int8Array>().unwrap();
        for idx in 0..256 {
            assert_eq!(ln_inner_u.type_id(idx), 0, "long-name inner union tag mismatch at {idx}");
            assert_eq!(
                ln_m0_arr.value(idx),
                (idx % 2) as i8,
                "long-name inner union m0 mismatch at {idx}"
            );
        }
        let (nu_batches, nu_peak, _, _) =
            run_expect_ok("R15_2.2_NESTED_UNION_32M_16MiB", &sql_nested_union, None, 16 * 1024 * 1024)
                .await;
        assert!(nu_peak > 4 * 1024 * 1024 && nu_peak <= 16 * 1024 * 1024);
        assert_eq!(nu_batches.len(), 1);
        assert_eq!(nu_batches[0].num_rows(), 1);
        let outer_u = nu_batches[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(outer_u.type_id(0), 0);
        let outer_list = outer_u.child(0).as_any().downcast_ref::<ListArray>().unwrap();
        let inner_vals = outer_list.value(0);
        let inner_u = inner_vals.as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(inner_u.len(), 1024);
        let m0_arr = inner_u.child(0).as_any().downcast_ref::<Int8Array>().unwrap();
        for idx in 0..1024 {
            assert_eq!(inner_u.type_id(idx), 0, "inner union tag mismatch at {idx}");
            assert_eq!(m0_arr.value(idx), (idx % 2) as i8, "inner union m0 value mismatch at {idx}");
        }

        // 3. Codex R14 §2.3: UNION(MAP(2460 SMALLINT -> SMALLINT pairs))
        let sql_union_map =
            "SELECT union_value(a := map(range(2460)::SMALLINT[], range(2460)::SMALLINT[])) AS u";
        run_expect_pre_export_reject("R15_2.3_UNION_MAP_2460_1MiB", sql_union_map, 1024 * 1024)
            .await;
        let (um_batches, um_peak, _, _) =
            run_expect_ok("R15_2.3_UNION_MAP_2460_8MiB", sql_union_map, None, 8 * 1024 * 1024)
                .await;
        assert!(um_peak > 2 * 1024 * 1024 && um_peak <= 8 * 1024 * 1024);
        assert_eq!(um_batches.len(), 1);
        assert_eq!(um_batches[0].num_rows(), 1);
        assert!(matches!(um_batches[0].schema().field(0).data_type(), DataType::Union(_, _)));
        let map_u = um_batches[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(map_u.type_id(0), 0);
        let map_arr = map_u.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let entries = map_arr.value(0);
        assert_eq!(entries.len(), 2460);
        let keys = entries.column(0).as_any().downcast_ref::<Int16Array>().unwrap();
        let vals = entries.column(1).as_any().downcast_ref::<Int16Array>().unwrap();
        for i in 0..2460 {
            assert_eq!(keys.value(i), i as i16);
            assert_eq!(vals.value(i), i as i16);
        }

        // 4. Codex R14-P2-01: ODR-clean ENUM bridge multi-batch + NULL + long label lifecycle
        let (mb_batches, _, mb_reads, mb_copied) = run_expect_ok(
            "R15_P2_01_ENUM_MULTIBATCH_4MiB",
            "SELECT CASE WHEN i % 3 = 0 THEN NULL WHEN i % 2 = 0 THEN 'a'::e_r15_mb ELSE repeat('q', 4096)::e_r15_mb END AS e FROM range(5000) t(i)",
            Some("CREATE TYPE e_r15_mb AS ENUM (SELECT x FROM (VALUES ('a'), (repeat('q', 4096))) t(x))"),
            4 * 1024 * 1024,
        )
        .await;
        assert_eq!(mb_reads, 2);
        assert_eq!(mb_copied, 0);
        assert!(mb_batches.len() >= 3, "expected >= 3 batches for 5,000 rows, got {}", mb_batches.len());
        let mut total_rows = 0usize;
        let long_q = "q".repeat(4096);
        for b in &mb_batches {
            let strs = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            for r in 0..b.num_rows() {
                if total_rows % 3 == 0 {
                    assert!(strs.is_null(r), "row {total_rows} should be NULL");
                } else if total_rows % 2 == 0 {
                    assert_eq!(strs.value(r), "a");
                } else {
                    assert_eq!(strs.value(r), long_q);
                }
                total_rows += 1;
            }
        }
        assert_eq!(total_rows, 5000);
    }

    /// Codex Full-Audit R16 regression (FA-P1-04 R15 §2.1 & §2.2 + R15-P2-01):
    /// 1. §2.1 `ArenaAllocator` 16 MiB max regular block (`ARENA_ALLOCATOR_MAX_CAPACITY = 1 << 24`):
    ///    - Exact VARCHAR counterexample `[repeat('x', 8388608), repeat('y', 13)]` rejected pre-export
    ///      at 36 MiB (`arrow_chunk_export_calls == 0`) & verified full content/order at 64 MiB;
    ///    - Matching BLOB counterexample `[encode(...), encode(...)]` rejected at 36 MiB & verified at 64 MiB;
    ///    - Exact inline `12 B` vs `13 B` boundary + second-block doubling ladder (`1/2/4/8 MiB -> 2/4/8/16 MiB`)
    ///      + clamping at `16 MiB` (`16 MiB + 13 B -> +16 MiB` and `32 MiB + 13 B -> +16 MiB`).
    /// 2. §2.2 Lockstep DFS NULL & dynamic `PushBack` expansion:
    ///    - Exact double-NULL LIST counterexample `CAST(NULL AS UNION(a INTEGER[][][16385]))`
    ///      rejected pre-export at `1,500,000 B` (`arrow_chunk_export_calls == 0`) & verified at 4 MiB;
    ///    - Multi-branch `STRUCT(x INTEGER[], y INTEGER[])[][16385]` lockstep NULL rejected pre-export
    ///      & verified at 8 MiB;
    ///    - Non-NULL dynamic `List::apply_value` (`list_transform(range(16385), i -> [i::INT])`) and
    ///      dynamic `Map::apply_value` per-element `PushBack` rejected at tight budget & verified raised!
    #[tokio::test]
    async fn test_r16_fa_p1_04_arena_16mib_double_null_list_dynamic_pushback_and_bridge_macros() {
        use arrow::array::{
            Array, BinaryArray, FixedSizeListArray, Int32Array, ListArray, MapArray, StringArray,
            UnionArray,
        };
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::error::FlightError;
        use arrow_schema::DataType;
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::TryStreamExt;
        use prost::Message as ProstMessage;

        async fn run_expect_pre_export_reject(label: &str, sql: &str, budget_bytes: usize) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let mut stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();

            let mut data_frames = 0usize;
            let mut first_err: Option<Status> = None;
            while let Some(item) = stream.next().await {
                match item {
                    Ok(fd) => {
                        if !fd.data_body.is_empty() {
                            data_frames += 1;
                        }
                    }
                    Err(st) => {
                        first_err = Some(st);
                        break;
                    }
                }
            }
            drop(stream);
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let st = first_err.unwrap_or_else(|| panic!("{label}: expected RESOURCE_EXHAUSTED"));
            assert_eq!(
                st.code(),
                tonic::Code::ResourceExhausted,
                "{label}: expected ResourceExhausted, got {st:?}"
            );
            assert!(
                st.message().contains("Global execution memory budget exceeded"),
                "{label}: unexpected message: {}",
                st.message()
            );
            assert_eq!(data_frames, 0, "{label}: must emit 0 data frames before rejection");
            assert_eq!(
                engine.memory_budget.arrow_chunk_export_calls(),
                0,
                "{label}: MUST reject BEFORE duckdb_data_chunk_to_arrow (0 native exports)"
            );
            assert!(
                engine.memory_budget.peak_used_bytes() <= budget_bytes,
                "{label}: peak_used_bytes {} exceeded limit {budget_bytes}",
                engine.memory_budget.peak_used_bytes()
            );
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: budget must drain to 0");
            let m = ms.encode();
            assert!(
                m.lines()
                    .any(|l| l.trim() == "flight_sql_errors_total{error_type=\"RESOURCE_EXHAUSTED\"} 1"),
                "{label}: expected exact 1 RESOURCE_EXHAUSTED metric, got:\n{m}"
            );
            assert!(
                !m.contains("method=\"DoGet\",status=\"OK\""),
                "{label}: must NOT record DoGet OK:\n{m}"
            );
        }

        async fn run_expect_ok(
            label: &str,
            sql: &str,
            budget_bytes: usize,
        ) -> (Vec<RecordBatch>, usize) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{label}: raised-budget stream failed: {e:?}"));
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let peak = engine.memory_budget.peak_used_bytes();
            assert!(
                engine.memory_budget.arrow_chunk_export_calls() >= 1,
                "{label}: expected at least 1 export on raised budget"
            );
            assert!(
                peak <= budget_bytes,
                "{label}: peak_used_bytes {peak} > limit {budget_bytes}"
            );
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: budget must drain to 0");
            assert!(
                ms.encode()
                    .lines()
                    .any(|l| l.trim() == "flight_sql_requests_total{method=\"DoGet\",status=\"OK\"} 1"),
                "{label}: expected DoGet OK=1"
            );
            (batches, peak)
        }

        // 1a. Codex R15 §2.1 VARCHAR exact counterexample: 36 MiB reject (0 exports) + 64 MiB full decode
        let sql_arena_varchar =
            "SELECT union_value(a := [repeat('x', 8388608), repeat('y', 13)]) AS u";
        run_expect_pre_export_reject(
            "R16_2.1_ARENA_VARCHAR_36MiB",
            sql_arena_varchar,
            36 * 1024 * 1024,
        )
        .await;
        let (v_batches, v_peak) =
            run_expect_ok("R16_2.1_ARENA_VARCHAR_64MiB", sql_arena_varchar, 64 * 1024 * 1024).await;
        assert!(v_peak > 48 * 1024 * 1024 && v_peak <= 64 * 1024 * 1024);
        assert_eq!(v_batches.len(), 1);
        assert_eq!(v_batches[0].num_rows(), 1);
        let v_u = v_batches[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(v_u.type_id(0), 0);
        let v_list = v_u.child(0).as_any().downcast_ref::<ListArray>().unwrap();
        let v_elems = v_list.value(0);
        let v_strs = v_elems.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(v_strs.len(), 2);
        assert_eq!(v_strs.value(0).len(), 8_388_608);
        assert!(v_strs.value(0).bytes().all(|b| b == b'x'));
        assert_eq!(v_strs.value(1), "yyyyyyyyyyyyy");

        // 1b. Codex R15 §2.1 BLOB shared StringHeap path: 36 MiB reject + 64 MiB full decode
        let sql_arena_blob =
            "SELECT union_value(a := [encode(repeat('x', 8388608)), encode(repeat('y', 13))]) AS u";
        run_expect_pre_export_reject(
            "R16_2.1_ARENA_BLOB_36MiB",
            sql_arena_blob,
            36 * 1024 * 1024,
        )
        .await;
        let (b_batches, b_peak) =
            run_expect_ok("R16_2.1_ARENA_BLOB_64MiB", sql_arena_blob, 64 * 1024 * 1024).await;
        assert!(b_peak > 48 * 1024 * 1024 && b_peak <= 64 * 1024 * 1024);
        assert_eq!(b_batches.len(), 1);
        let b_u = b_batches[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(b_u.type_id(0), 0);
        let b_list = b_u.child(0).as_any().downcast_ref::<ListArray>().unwrap();
        let b_elems = b_list.value(0);
        let b_bins = b_elems.as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(b_bins.len(), 2);
        assert_eq!(b_bins.value(0).len(), 8_388_608);
        assert!(b_bins.value(0).iter().all(|&b| b == b'x'));
        assert_eq!(b_bins.value(1), b"yyyyyyyyyyyyy");

        // 1c. Exact ArenaAllocator inline 12/13 B boundary & second-block doubling/clamping ladder
        //     (1 MiB -> +2 MiB, 2 MiB -> +4 MiB, 4 MiB -> +8 MiB, 8 MiB -> +16 MiB,
        //      16 MiB -> +16 MiB cap, 32 MiB -> +16 MiB clamp-back).
        for &(first_mib, expected_second_mib, test_budget_mib) in &[
            (1usize, 2usize, 16usize),
            (2, 4, 24),
            (4, 8, 40),
            (8, 16, 64),
            (16, 16, 96),
            (32, 16, 192),
        ] {
            let first_len = first_mib * 1024 * 1024;
            let sql_12 = format!(
                "SELECT union_value(a := [repeat('a', {first_len}), repeat('b', 12)]) AS u"
            );
            let sql_13 = format!(
                "SELECT union_value(a := [repeat('a', {first_len}), repeat('b', 13)]) AS u"
            );
            let (_, p12) = run_expect_ok(
                &format!("R16_ARENA_{first_mib}M_12B"),
                &sql_12,
                test_budget_mib * 1024 * 1024,
            )
            .await;
            let (_, p13) = run_expect_ok(
                &format!("R16_ARENA_{first_mib}M_13B"),
                &sql_13,
                test_budget_mib * 1024 * 1024,
            )
            .await;
            let expected_delta = expected_second_mib * 1024 * 1024 + 1;
            assert_eq!(
                p13.saturating_sub(p12),
                expected_delta,
                "ArenaAllocator second-block delta mismatch for first={first_mib}MiB: p12={p12}, p13={p13}"
            );
        }

        // 2a. Codex R15 §2.2 exact double-NULL LIST counterexample:
        //     1,500,000 B reject (0 exports) + 4 MiB full schema/NULL decode.
        let sql_double_null_list = "SELECT CAST(NULL AS UNION(a INTEGER[][][16385])) AS u";
        run_expect_pre_export_reject(
            "R16_2.2_DOUBLE_NULL_LIST_1500000",
            sql_double_null_list,
            1_500_000,
        )
        .await;
        let (dn_batches, dn_peak) =
            run_expect_ok("R16_2.2_DOUBLE_NULL_LIST_4MiB", sql_double_null_list, 4 * 1024 * 1024)
                .await;
        assert!(dn_peak > 1_500_000 && dn_peak <= 4 * 1024 * 1024);
        assert_eq!(dn_batches.len(), 1);
        assert_eq!(dn_batches[0].num_rows(), 1);
        assert!(matches!(dn_batches[0].schema().field(0).data_type(), DataType::Union(_, _)));
        let dn_u = dn_batches[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(dn_u.type_id(0), 0);
        let dn_fsl = dn_u.child(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert!(dn_fsl.is_null(0));
        assert_eq!(dn_fsl.value_length(), 16385);
        match dn_fsl.value_type() {
            DataType::List(outer_f) => match outer_f.data_type() {
                DataType::List(inner_f) => assert_eq!(inner_f.data_type(), &DataType::Int32),
                other => panic!("expected inner List(Int32), got {other:?}"),
            },
            other => panic!("expected outer List(List(Int32)), got {other:?}"),
        }

        // 2b. Multi-branch STRUCT lockstep NULL: both branches grow in lockstep during 16,385 NULLs
        //     (old non-lockstep R15 peak ≈ 2,291 KiB < 2,350,000 B < R16 lockstep peak ≈ 2,409 KiB).
        let sql_struct_lockstep_null =
            "SELECT CAST(NULL AS UNION(a STRUCT(x INTEGER[], y INTEGER[])[][16385])) AS u";
        run_expect_pre_export_reject(
            "R16_2.2_STRUCT_LOCKSTEP_NULL_2350000",
            sql_struct_lockstep_null,
            2_350_000,
        )
        .await;
        let (sl_batches, sl_peak) = run_expect_ok(
            "R16_2.2_STRUCT_LOCKSTEP_NULL_8MiB",
            sql_struct_lockstep_null,
            8 * 1024 * 1024,
        )
        .await;
        assert!(sl_peak > 2_350_000 && sl_peak <= 8 * 1024 * 1024);
        assert_eq!(sl_batches.len(), 1);
        let sl_u = sl_batches[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(sl_u.type_id(0), 0);
        assert!(sl_u.child(0).is_null(0));

        // 2c. Non-NULL dynamic `List::apply_value` & `Map::apply_value` per-element `PushBack` order
        let sql_dyn_list =
            "SELECT union_value(a := list_transform(range(16385), lambda i: [i::INTEGER])) AS u";
        run_expect_pre_export_reject("R16_2.2_DYN_LIST_1MiB", sql_dyn_list, 1024 * 1024).await;
        let (dl_batches, _) =
            run_expect_ok("R16_2.2_DYN_LIST_16MiB", sql_dyn_list, 16 * 1024 * 1024).await;
        assert_eq!(dl_batches.len(), 1);
        let dl_u = dl_batches[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(dl_u.type_id(0), 0);
        let dl_outer = dl_u.child(0).as_any().downcast_ref::<ListArray>().unwrap();
        let dl_inner_any = dl_outer.value(0);
        let dl_inner = dl_inner_any.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(dl_inner.len(), 16385);
        assert_eq!(
            dl_inner.value(0).as_any().downcast_ref::<Int32Array>().unwrap().value(0),
            0
        );
        assert_eq!(
            dl_inner.value(16384).as_any().downcast_ref::<Int32Array>().unwrap().value(0),
            16384
        );

        let sql_dyn_map = "SELECT union_value(a := map(range(4097)::INTEGER[], list_transform(range(4097), lambda i: [i::INTEGER]))) AS u";
        run_expect_pre_export_reject("R16_2.2_DYN_MAP_4MiB", sql_dyn_map, 4 * 1024 * 1024).await;
        let (dm_batches, _) =
            run_expect_ok("R16_2.2_DYN_MAP_32MiB", sql_dyn_map, 32 * 1024 * 1024).await;
        assert_eq!(dm_batches.len(), 1);
        let dm_u = dm_batches[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(dm_u.type_id(0), 0);
        let dm_map = dm_u.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let dm_entries = dm_map.value(0);
        assert_eq!(dm_entries.len(), 4097);
        let dm_keys = dm_entries.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        let dm_vals = dm_entries.column(1).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(dm_keys.value(0), 0);
        assert_eq!(dm_keys.value(4096), 4096);
        assert_eq!(
            dm_vals.value(4096).as_any().downcast_ref::<Int32Array>().unwrap().value(0),
            4096
        );
    }

    /// Codex Full-Audit R17 regression (FA-P1-04 R16 §2.1 & §2.2 + MAP dual-array slice lifetime +
    /// non-zero offset + `< 2048`-slot `FlattenSliceInternal` minimum allocation):
    /// 1. §2.1 exact counterexample: `LIST<STRUCT(x BIGINT[4], y BIGINT[4])>` (8,192 elements)
    ///    rejected pre-export at 1 MiB (`arrow_chunk_export_calls == 0`), verified all 8,192
    ///    positive/negative fixed-size arrays at 8 MiB; single-field control passes at 1 MiB!
    /// 2. §2.2 exact counterexample: `LIST<UNION(a BIGINT[8])>` (8,192 elements)
    ///    rejected pre-export at 1,300,000 B (`arrow_chunk_export_calls == 0`), verified all 8,192
    ///    UNION tags & fixed-size arrays at 8 MiB!
    /// 3. Dual-side `MAP<BIGINT[4], BIGINT[4]>` (8,192 entries) rejected pre-export at 1 MiB,
    ///    verified all 8,192 key/value arrays at 8 MiB!
    /// 4. Non-zero offset multi-row `LIST<STRUCT(x BIGINT[4], y BIGINT[4])>` rejected at 1 MiB,
    ///    verified at 8 MiB!
    /// 5. `< 2048`-slot leaf (`flat_vector.cpp:205` `max(2048, count)`): 1-element `LIST` of
    ///    64-field `STRUCT` of `BIGINT[1]` rejected pre-export at 1 MiB, verified all 64 fields at 8 MiB!
    #[tokio::test]
    async fn test_r17_fa_p1_04_sliced_struct_union_map_array_lifetime_and_small_leaf() {
        use arrow::array::{
            Array, FixedSizeListArray, Int64Array, ListArray, MapArray, StructArray, UnionArray,
        };
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::error::FlightError;
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::TryStreamExt;
        use prost::Message as ProstMessage;

        async fn run_expect_pre_export_reject(label: &str, sql: &str, budget_bytes: usize) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let mut stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();

            let mut data_frames = 0usize;
            let mut first_err: Option<Status> = None;
            while let Some(item) = stream.next().await {
                match item {
                    Ok(fd) => {
                        if !fd.data_body.is_empty() {
                            data_frames += 1;
                        }
                    }
                    Err(st) => {
                        first_err = Some(st);
                        break;
                    }
                }
            }
            drop(stream);
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let st = first_err.unwrap_or_else(|| panic!("{label}: expected RESOURCE_EXHAUSTED"));
            assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{label}: got {st:?}");
            assert!(
                st.message().contains("Global execution memory budget exceeded"),
                "{label}: unexpected message: {}",
                st.message()
            );
            assert_eq!(data_frames, 0, "{label}: must emit 0 data frames before rejection");
            assert_eq!(
                engine.memory_budget.arrow_chunk_export_calls(),
                0,
                "{label}: MUST reject BEFORE duckdb_data_chunk_to_arrow (0 native exports)"
            );
            assert!(
                engine.memory_budget.peak_used_bytes() <= budget_bytes,
                "{label}: peak {} exceeded limit {budget_bytes}",
                engine.memory_budget.peak_used_bytes()
            );
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: budget must drain to 0");
            let m = ms.encode();
            assert!(
                m.lines()
                    .any(|l| l.trim() == "flight_sql_errors_total{error_type=\"RESOURCE_EXHAUSTED\"} 1"),
                "{label}: expected exact 1 RESOURCE_EXHAUSTED metric:\n{m}"
            );
            assert!(
                !m.contains("method=\"DoGet\",status=\"OK\""),
                "{label}: must NOT record DoGet OK:\n{m}"
            );
        }

        async fn run_expect_ok(
            label: &str,
            sql: &str,
            budget_bytes: usize,
        ) -> (Vec<RecordBatch>, usize) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{label}: raised-budget stream failed: {e:?}"));
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let peak = engine.memory_budget.peak_used_bytes();
            assert!(
                engine.memory_budget.arrow_chunk_export_calls() >= 1,
                "{label}: expected >= 1 export"
            );
            assert!(peak <= budget_bytes, "{label}: peak {peak} > {budget_bytes}");
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget");
            assert!(
                ms.encode()
                    .lines()
                    .any(|l| l.trim() == "flight_sql_requests_total{method=\"DoGet\",status=\"OK\"} 1"),
                "{label}: expected DoGet OK == 1"
            );
            (batches, peak)
        }

        // 1a. Codex R16 §2.1 exact counterexample: LIST(STRUCT(x: BIGINT[4], y: BIGINT[4])) x 8192
        let sql_struct_2arr = "SELECT list_transform(range(8192), lambda i: struct_pack(x := array_value(i,i,i,i), y := array_value(-i,-i,-i,-i))) AS u";
        run_expect_pre_export_reject("R17_2.1_STRUCT_2ARR_1MiB", sql_struct_2arr, 1024 * 1024).await;
        let (s2_batches, s2_peak) =
            run_expect_ok("R17_2.1_STRUCT_2ARR_8MiB", sql_struct_2arr, 8 * 1024 * 1024).await;
        assert!(s2_peak > 1024 * 1024 && s2_peak <= 8 * 1024 * 1024);
        assert_eq!(s2_batches.len(), 1);
        let s2_list = s2_batches[0].column(0).as_any().downcast_ref::<ListArray>().unwrap();
        let s2_elem = s2_list.value(0);
        let s2_struct = s2_elem.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(s2_struct.len(), 8192);
        let s2_x = s2_struct.column(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        let s2_y = s2_struct.column(1).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert_eq!(s2_x.value_length(), 4);
        assert_eq!(s2_y.value_length(), 4);
        let s2_x_vals = s2_x.values().as_any().downcast_ref::<Int64Array>().unwrap();
        let s2_y_vals = s2_y.values().as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..8192usize {
            let iv = i as i64;
            for k in 0..4usize {
                assert_eq!(s2_x_vals.value(i * 4 + k), iv);
                assert_eq!(s2_y_vals.value(i * 4 + k), -iv);
            }
        }

        // 1b. Single-field control: LIST(STRUCT(x: BIGINT[4])) x 8192 passes cleanly under 1 MiB!
        let sql_struct_1arr =
            "SELECT list_transform(range(8192), lambda i: struct_pack(x := array_value(i,i,i,i))) AS u";
        let (s1_batches, s1_peak) =
            run_expect_ok("R17_2.1_STRUCT_1ARR_CONTROL_1MiB", sql_struct_1arr, 1024 * 1024).await;
        assert!(s1_peak <= 1024 * 1024);
        let s1_list = s1_batches[0].column(0).as_any().downcast_ref::<ListArray>().unwrap();
        let s1_elem = s1_list.value(0);
        let s1_struct = s1_elem.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(s1_struct.len(), 8192);
        let s1_x = s1_struct.column(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert_eq!(s1_x.value_length(), 4);
        let s1_x_vals = s1_x.values().as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(s1_x_vals.value(0), 0);
        assert_eq!(s1_x_vals.value(8191 * 4 + 3), 8191);

        // 2. Codex R16 §2.2 exact counterexample: LIST(UNION(a: BIGINT[8])) x 8192
        let sql_union_arr = "SELECT list_transform(range(8192), lambda i: union_value(a := array_value(i,i,i,i,i,i,i,i))) AS u";
        run_expect_pre_export_reject("R17_2.2_UNION_ARR_1300000", sql_union_arr, 1_300_000).await;
        let (ua_batches, ua_peak) =
            run_expect_ok("R17_2.2_UNION_ARR_8MiB", sql_union_arr, 8 * 1024 * 1024).await;
        assert!(ua_peak > 1_300_000 && ua_peak <= 8 * 1024 * 1024);
        assert_eq!(ua_batches.len(), 1);
        let ua_list = ua_batches[0].column(0).as_any().downcast_ref::<ListArray>().unwrap();
        let ua_elem = ua_list.value(0);
        let ua_union = ua_elem.as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(ua_union.len(), 8192);
        let ua_fsl = ua_union.child(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert_eq!(ua_fsl.value_length(), 8);
        let ua_vals = ua_fsl.values().as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..8192usize {
            assert_eq!(ua_union.type_id(i), 0);
            let iv = i as i64;
            for k in 0..8usize {
                assert_eq!(ua_vals.value(i * 8 + k), iv);
            }
        }

        // 3. Dual-side MAP(BIGINT[4], BIGINT[4]) x 8192 (both key & value slices retained simultaneously)
        let sql_map_2arr = "SELECT map(list_transform(range(8192), lambda i: array_value(i,i,i,i)), list_transform(range(8192), lambda i: array_value(-i,-i,-i,-i))) AS m";
        run_expect_pre_export_reject("R17_MAP_2ARR_1MiB", sql_map_2arr, 1024 * 1024).await;
        let (m2_batches, m2_peak) =
            run_expect_ok("R17_MAP_2ARR_8MiB", sql_map_2arr, 8 * 1024 * 1024).await;
        assert!(m2_peak > 1024 * 1024 && m2_peak <= 8 * 1024 * 1024);
        let m2_map = m2_batches[0].column(0).as_any().downcast_ref::<MapArray>().unwrap();
        let m2_entries = m2_map.value(0);
        assert_eq!(m2_entries.len(), 8192);
        let m2_k = m2_entries.column(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        let m2_v = m2_entries.column(1).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert_eq!(m2_k.value_length(), 4);
        assert_eq!(m2_v.value_length(), 4);
        let m2_k_vals = m2_k.values().as_any().downcast_ref::<Int64Array>().unwrap();
        let m2_v_vals = m2_v.values().as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..8192usize {
            let iv = i as i64;
            for k in 0..4usize {
                assert_eq!(m2_k_vals.value(i * 4 + k), iv);
                assert_eq!(m2_v_vals.value(i * 4 + k), -iv);
            }
        }

        // 4. Non-zero offset multi-row LIST<STRUCT(x BIGINT[4], y BIGINT[4])>
        let sql_nonzero_off = "SELECT CASE WHEN r = 0 THEN [struct_pack(x := array_value(7::BIGINT,7,7,7), y := array_value(-7::BIGINT,-7,-7,-7))] ELSE list_transform(range(8192), lambda i: struct_pack(x := array_value(i,i,i,i), y := array_value(-i,-i,-i,-i))) END AS u FROM range(2) t(r)";
        run_expect_pre_export_reject("R17_NONZERO_OFF_1MiB", sql_nonzero_off, 1024 * 1024).await;
        let (nz_batches, _) =
            run_expect_ok("R17_NONZERO_OFF_8MiB", sql_nonzero_off, 8 * 1024 * 1024).await;
        let mut nz_lens = Vec::new();
        let mut nz_sentinels: Vec<((i64, i64), (i64, i64))> = Vec::new();
        for b in &nz_batches {
            let l = b.column(0).as_any().downcast_ref::<ListArray>().unwrap();
            for row in 0..l.len() {
                let elem = l.value(row);
                let st = elem.as_any().downcast_ref::<StructArray>().unwrap();
                let n = st.len();
                nz_lens.push(n);
                let x_fsl = st.column(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
                let y_fsl = st.column(1).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
                assert_eq!(x_fsl.value_length(), 4);
                assert_eq!(y_fsl.value_length(), 4);
                let x_vals = x_fsl.values().as_any().downcast_ref::<Int64Array>().unwrap();
                let y_vals = y_fsl.values().as_any().downcast_ref::<Int64Array>().unwrap();
                let first = (x_vals.value(0), y_vals.value(0));
                let last_off = (n - 1) * 4;
                let last = (x_vals.value(last_off), y_vals.value(last_off));
                for k in 0..4usize {
                    assert_eq!(x_vals.value(k), first.0);
                    assert_eq!(y_vals.value(k), first.1);
                    assert_eq!(x_vals.value(last_off + k), last.0);
                    assert_eq!(y_vals.value(last_off + k), last.1);
                }
                nz_sentinels.push((first, last));
            }
        }
        assert_eq!(nz_lens, vec![1, 8192]);
        assert_eq!(
            nz_sentinels,
            vec![((7, -7), (7, -7)), ((0, 0), (8191, -8191))]
        );

        // 5. `< 2048`-slot leaf minimum allocation (`flat_vector.cpp:205` `max(2048, count)`):
        //    1-element LIST of 64-field STRUCT of BIGINT[1] allocates 64 x 2048 x 8 = 1 MiB in Slice!
        let fields_64 = (0..64)
            .map(|k| format!("f{k} := array_value({k}::BIGINT)"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql_small_leaf_64 = format!("SELECT [struct_pack({fields_64})] AS u");
        run_expect_pre_export_reject("R17_SMALL_LEAF_64F_1MiB", &sql_small_leaf_64, 1024 * 1024)
            .await;
        let (sl64_batches, sl64_peak) =
            run_expect_ok("R17_SMALL_LEAF_64F_8MiB", &sql_small_leaf_64, 8 * 1024 * 1024).await;
        assert!(sl64_peak > 1024 * 1024 && sl64_peak <= 8 * 1024 * 1024);
        let sl64_list = sl64_batches[0].column(0).as_any().downcast_ref::<ListArray>().unwrap();
        let sl64_elem = sl64_list.value(0);
        let sl64_struct = sl64_elem.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(sl64_struct.len(), 1);
        assert_eq!(sl64_struct.num_columns(), 64);
        for k in 0..64usize {
            let fsl = sl64_struct.column(k).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
            assert_eq!(fsl.value_length(), 1);
            assert_eq!(
                fsl.values().as_any().downcast_ref::<Int64Array>().unwrap().value(0),
                k as i64
            );
        }
    }

    /// Regression test for FA-P1-04 (Codex R17 §2.1):
    /// `ArrowUnionData::Append` -> `Vector::GetValue` -> `Value::MAP` -> `MapKeyCheck` ->
    /// `Value::Hash()` creates `Vector input(*this, count_t(1))` (whose nested `LIST`/`MAP`
    /// children still allocate `STANDARD_VECTOR_SIZE = 2,048` slots, `constant_vector.cpp:22`)
    /// + populates `input` via `SetValue` + runs `VectorOperations::Hash(input, result)` WHILE
    /// `UNION`'s `child_vectors` and the full `Value::MAP` entries remain live simultaneously!
    /// 1. Codex R17 §2.1 exact SQL (`union_value(a := map([CAST([] AS BIGINT[128][])], [range(16384) TINYINT]))`):
    ///    - Rejected pre-export under 4,500,000 B (`arrow_chunk_export_calls == 0`, 0 data frames,
    ///      1 `RESOURCE_EXHAUSTED`, 0 DoGet OK, budget balance 0).
    ///    - Passes under 8 MiB verifying tag 0, 1 empty-list key, and all 16,384 alternating values.
    /// 2. Narrow-key + short-value positive control passes under 4,500,000 B.
    /// 3. Reversed multi-entry ordering (huge key on entry 0, 16,384-elem value on entry 1) rejects
    ///    pre-export under 4,500,000 B and passes under 8 MiB.
    /// 4. Non-empty `VARCHAR` key triggering `ArenaAllocator` during `Value::Hash()` rejects
    ///    pre-export under 1,500,000 B and passes under 8 MiB.
    /// 5. Non-empty `LIST<BIGINT[128]>` key exercising `ListLoopHash` -> `ArrayLoopHash` passes
    ///    under 8 MiB with full element verification.
    #[tokio::test]
    async fn test_r18_fa_p1_04_union_map_key_hash_vector_admission() {
        use arrow::array::{
            Array, FixedSizeListArray, Int32Array, Int64Array, Int8Array, ListArray, MapArray,
            StringArray, UnionArray,
        };
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::error::FlightError;
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::TryStreamExt;
        use prost::Message as ProstMessage;

        async fn run_expect_pre_export_reject(label: &str, sql: &str, budget_bytes: usize) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let mut stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();

            let mut first_err = None;
            let mut data_frames = 0usize;
            while let Some(item) = stream.next().await {
                match item {
                    Ok(fd) => {
                        if !fd.data_body.is_empty() {
                            data_frames += 1;
                        }
                    }
                    Err(st) => {
                        first_err = Some(st);
                        break;
                    }
                }
            }
            drop(stream);
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let st = first_err.unwrap_or_else(|| {
                panic!("{label}: expected RESOURCE_EXHAUSTED under {budget_bytes} B!")
            });
            assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{label}: {st:?}");
            assert!(
                st.message().contains("Global execution memory budget exceeded"),
                "{label}: unexpected message: {}",
                st.message()
            );
            assert_eq!(data_frames, 0, "{label}: leaked data frames before reject");
            assert_eq!(
                engine.memory_budget.arrow_chunk_export_calls(),
                0,
                "{label}: FA-P1-04 VIOLATED: native Arrow export ran before reject!"
            );
            assert_eq!(
                engine.memory_budget.used_bytes(),
                0,
                "{label}: memory budget must refund to 0"
            );
            let m = ms.encode();
            assert!(
                m.lines().any(|l| {
                    l.trim() == "flight_sql_requests_total{method=\"DoGet\",status=\"RESOURCE_EXHAUSTED\"} 1"
                }),
                "{label}: expected DoGet RESOURCE_EXHAUSTED == 1:\n{m}"
            );
            assert!(
                !m.lines()
                    .any(|l| l.starts_with("flight_sql_requests_total{method=\"DoGet\",status=\"OK\"}")),
                "{label}: must NOT record DoGet OK:\n{m}"
            );
        }

        async fn run_expect_ok(
            label: &str,
            sql: &str,
            budget_bytes: usize,
        ) -> (Vec<RecordBatch>, usize) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{label}: raised-budget stream failed: {e:?}"));
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let peak = engine.memory_budget.peak_used_bytes();
            assert!(
                engine.memory_budget.arrow_chunk_export_calls() >= 1,
                "{label}: expected >= 1 export"
            );
            assert!(peak <= budget_bytes, "{label}: peak {peak} > {budget_bytes}");
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget");
            assert!(
                ms.encode()
                    .lines()
                    .any(|l| l.trim() == "flight_sql_requests_total{method=\"DoGet\",status=\"OK\"} 1"),
                "{label}: expected DoGet OK == 1"
            );
            (batches, peak)
        }

        // 1. Codex R17 §2.1 exact SQL: UNION(a: MAP<BIGINT[128][], TINYINT[]>)
        let sql_r17_21 = "SELECT union_value(a := map([CAST([] AS BIGINT[128][])], [list_transform(range(16384), lambda i: (i % 2)::TINYINT)])) AS u";
        run_expect_pre_export_reject("R18_2.1_UNION_MAP_KEY_HASH_4500000", sql_r17_21, 4_500_000)
            .await;
        let (b1, p1) = run_expect_ok("R18_2.1_UNION_MAP_KEY_HASH_8MiB", sql_r17_21, 8 * 1024 * 1024)
            .await;
        assert!(p1 > 4_500_000 && p1 <= 8 * 1024 * 1024, "peak={p1}");
        assert_eq!(b1.len(), 1);
        let u1 = b1[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(u1.len(), 1);
        assert_eq!(u1.type_id(0), 0);
        let m1 = u1.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let e1 = m1.value(0);
        assert_eq!(e1.len(), 1);
        let k1_list = e1.column(0).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(k1_list.value(0).len(), 0);
        let v1_list = e1.column(1).as_any().downcast_ref::<ListArray>().unwrap();
        let v1_elem = v1_list.value(0);
        let v1_i8 = v1_elem.as_any().downcast_ref::<Int8Array>().unwrap();
        assert_eq!(v1_i8.len(), 16_384);
        for i in 0..16_384usize {
            assert_eq!(v1_i8.value(i), (i % 2) as i8);
        }

        // 2. Narrow-key + short-value positive control MUST pass under 4,500,000 B!
        let sql_narrow = "SELECT union_value(a := map([CAST([] AS BIGINT[4][])], [list_transform(range(128), lambda i: (i % 2)::TINYINT)])) AS u";
        let (bn, pn) = run_expect_ok("R18_NARROW_CTRL_4500000", sql_narrow, 4_500_000).await;
        assert!(pn < 4_500_000, "narrow peak={pn}");
        let un = bn[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(un.type_id(0), 0);
        let mn = un.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let en = mn.value(0);
        assert_eq!(en.len(), 1);
        assert_eq!(en.column(0).as_any().downcast_ref::<ListArray>().unwrap().value(0).len(), 0);
        let vn_elem = en.column(1).as_any().downcast_ref::<ListArray>().unwrap().value(0);
        let vn_i8 = vn_elem.as_any().downcast_ref::<Int8Array>().unwrap();
        assert_eq!(vn_i8.len(), 128);
        for i in 0..128usize {
            assert_eq!(vn_i8.value(i), (i % 2) as i8);
        }

        // 3. Reversed multi-entry ordering: entry 0 has empty BIGINT[128][] key + tiny value,
        //    entry 1 has 1-elem key + 16,384 TINYINT value -> post-extraction hash sees BOTH entries!
        let sql_rev = "SELECT union_value(a := map([CAST([] AS BIGINT[128][]), [CAST(list_transform(range(128), lambda j: j) AS BIGINT[128])]], [[1::TINYINT], list_transform(range(16384), lambda i: (i % 2)::TINYINT)])) AS u";
        run_expect_pre_export_reject("R18_REVERSED_ORDER_4500000", sql_rev, 4_500_000).await;
        let (br, pr) = run_expect_ok("R18_REVERSED_ORDER_8MiB", sql_rev, 8 * 1024 * 1024).await;
        assert!(pr > 4_500_000 && pr <= 8 * 1024 * 1024, "rev peak={pr}");
        let ur = br[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(ur.type_id(0), 0);
        let mr = ur.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let er = mr.value(0);
        assert_eq!(er.len(), 2);
        let kr = er.column(0).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(kr.value(0).len(), 0);
        let kr1 = kr.value(1);
        let kr1_fsl = kr1.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert_eq!(kr1_fsl.len(), 1);
        assert_eq!(kr1_fsl.value_length(), 128);
        let kr1_i64 = kr1_fsl.values().as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(kr1_i64.null_count(), 0);
        for j in 0..128usize {
            assert_eq!(kr1_i64.value(j), j as i64);
        }
        let vr = er.column(1).as_any().downcast_ref::<ListArray>().unwrap();
        let vr0 = vr.value(0);
        let vr0_i8 = vr0.as_any().downcast_ref::<Int8Array>().unwrap();
        assert_eq!(vr0_i8.len(), 1);
        assert_eq!(vr0_i8.null_count(), 0);
        assert_eq!(vr0_i8.value(0), 1);
        let vr1 = vr.value(1);
        let vr1_i8 = vr1.as_any().downcast_ref::<Int8Array>().unwrap();
        assert_eq!(vr1_i8.len(), 16_384);
        assert_eq!(vr1_i8.null_count(), 0);
        for i in 0..16_384usize {
            assert_eq!(vr1_i8.value(i), (i % 2) as i8);
        }

        // 4. Non-empty VARCHAR key triggering ArenaAllocator inside Value::Hash()
        let sql_str_key = "SELECT union_value(a := map([repeat('k', 400000)], [list_transform(range(8192), lambda i: (i % 2)::TINYINT)])) AS u";
        run_expect_pre_export_reject("R18_VARCHAR_KEY_1500000", sql_str_key, 1_500_000).await;
        let (bs, ps) = run_expect_ok("R18_VARCHAR_KEY_8MiB", sql_str_key, 8 * 1024 * 1024).await;
        assert!(ps > 1_500_000 && ps <= 8 * 1024 * 1024, "str key peak={ps}");
        let us = bs[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(us.type_id(0), 0);
        let ms = us.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let es = ms.value(0);
        assert_eq!(es.len(), 1);
        let ks = es.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(ks.value(0).len(), 400_000);
        assert!(ks.value(0).bytes().all(|b| b == b'k'));

        // 5. Non-empty LIST<BIGINT[128]> key exercising ListLoopHash -> ArrayLoopHash
        let sql_nested_hash = "SELECT union_value(a := map([list_transform(range(16), lambda i: CAST(list_transform(range(128), lambda j: i * 128 + j) AS BIGINT[128]))], [42::INT])) AS u";
        let (bh, _) =
            run_expect_ok("R18_LIST_ARR_KEY_8MiB", sql_nested_hash, 8 * 1024 * 1024).await;
        let uh = bh[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(uh.type_id(0), 0);
        let mh = uh.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let eh = mh.value(0);
        assert_eq!(eh.len(), 1);
        let kh_list = eh.column(0).as_any().downcast_ref::<ListArray>().unwrap();
        let kh_elem = kh_list.value(0);
        let kh_fsl = kh_elem.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert_eq!(kh_fsl.len(), 16);
        assert_eq!(kh_fsl.value_length(), 128);
        let kh_vals = kh_fsl.values().as_any().downcast_ref::<Int64Array>().unwrap();
        for idx in 0..(16 * 128) {
            assert_eq!(kh_vals.value(idx), idx as i64);
        }
        let vh_i32 = eh.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(vh_i32.value(0), 42);
    }

    /// Regression test for FA-P1-04 (Codex R18 §2):
    /// Every non-NULL `DECIMAL` element extracted by `Vector::GetValue` (`flat_vector.cpp:397-413`
    /// -> `value.cpp:658-663` -> `types.cpp:1552`) allocates an independent `DecimalTypeInfo` on
    /// the heap (`sizeof(DecimalTypeInfo) == 64`, bounded by `DUCKDB_DECIMAL_TYPE_INFO_BYTES = 80`
    /// with compile-time `static_assert` in `build.rs`), whereas NULL `DECIMAL` elements share
    /// the source `LogicalType` without allocating.
    /// 1. Codex R18 §2.1 exact SQL (`UNION(MAP<BIGINT[128][], DECIMAL(38,0)[16384]>)`):
    ///    - Rejected pre-export under 5,800,000 B (`arrow_chunk_export_calls == 0`, 0 data frames,
    ///      1 `RESOURCE_EXHAUSTED`, 0 DoGet OK, balance 0).
    ///    - Passes under 8 MiB verifying tag 0, empty key, `Decimal128(38, 0)`, and all 16,384 values.
    /// 2. Same-budget (5,800,000 B) `TINYINT` positive control passes & verifies all 16,384 values.
    /// 3. Same-budget (5,800,000 B) all-NULL `DECIMAL(38,0)` control passes (shared `type`, no
    ///    overcharge); mixed 50% NULL / 50% non-NULL rejects at 5,800,000 B and passes at 8 MiB.
    /// 4. `ARRAY` child (`DECIMAL(38,0)[16384]` inside `UNION`): non-NULL rejects at 2,500,000 B &
    ///    verifies all 16,384 values at 8 MiB; all-NULL `DECIMAL(38,0)[16384]` passes at 2,500,000 B.
    /// 5. Narrow physical `DECIMAL(9, 2)` (`INT32` 4 B physical vs `Decimal128` 16 B Arrow) as BOTH
    ///    MAP key and MAP value inside `UNION` passes & verifies exact scaled values.
    #[tokio::test]
    async fn test_r19_fa_p1_04_decimal_typeinfo_and_null_vs_nonnull_admission() {
        use arrow::array::{
            Array, Decimal128Array, FixedSizeListArray, Int8Array, ListArray, MapArray, UnionArray,
        };
        use arrow::datatypes::DataType;
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::error::FlightError;
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::TryStreamExt;
        use prost::Message as ProstMessage;

        async fn run_expect_pre_export_reject(label: &str, sql: &str, budget_bytes: usize) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let mut stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();

            let mut first_err = None;
            let mut data_frames = 0usize;
            while let Some(item) = stream.next().await {
                match item {
                    Ok(fd) => {
                        if !fd.data_body.is_empty() {
                            data_frames += 1;
                        }
                    }
                    Err(st) => {
                        first_err = Some(st);
                        break;
                    }
                }
            }
            drop(stream);
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let st = first_err.unwrap_or_else(|| {
                panic!("{label}: expected RESOURCE_EXHAUSTED under {budget_bytes} B!")
            });
            assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{label}: {st:?}");
            assert!(
                st.message().contains("Global execution memory budget exceeded"),
                "{label}: unexpected message: {}",
                st.message()
            );
            assert_eq!(data_frames, 0, "{label}: leaked data frames before reject");
            assert_eq!(
                engine.memory_budget.arrow_chunk_export_calls(),
                0,
                "{label}: FA-P1-04 VIOLATED: native Arrow export ran before reject!"
            );
            assert_eq!(
                engine.memory_budget.used_bytes(),
                0,
                "{label}: memory budget must refund to 0"
            );
            let m = ms.encode();
            assert!(
                m.lines().any(|l| {
                    l.trim() == "flight_sql_requests_total{method=\"DoGet\",status=\"RESOURCE_EXHAUSTED\"} 1"
                }),
                "{label}: expected DoGet RESOURCE_EXHAUSTED == 1:\n{m}"
            );
            assert!(
                !m.lines()
                    .any(|l| l.starts_with("flight_sql_requests_total{method=\"DoGet\",status=\"OK\"}")),
                "{label}: must NOT record DoGet OK:\n{m}"
            );
        }

        async fn run_expect_ok(
            label: &str,
            sql: &str,
            budget_bytes: usize,
        ) -> (Vec<RecordBatch>, usize) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{label}: raised-budget stream failed: {e:?}"));
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let peak = engine.memory_budget.peak_used_bytes();
            assert!(
                engine.memory_budget.arrow_chunk_export_calls() >= 1,
                "{label}: expected >= 1 export"
            );
            assert!(peak <= budget_bytes, "{label}: peak {peak} > {budget_bytes}");
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget");
            assert!(
                ms.encode()
                    .lines()
                    .any(|l| l.trim() == "flight_sql_requests_total{method=\"DoGet\",status=\"OK\"} 1"),
                "{label}: expected DoGet OK == 1"
            );
            (batches, peak)
        }

        // 1. Codex R18 §2.1 exact SQL: UNION(MAP<BIGINT[128][], DECIMAL(38,0)[16384]>)
        let sql_r18_dec = "SELECT union_value(a := map([CAST([] AS BIGINT[128][])], [list_transform(range(16384), lambda i: (i % 2)::DECIMAL(38,0))])) AS u";
        run_expect_pre_export_reject("R19_2.1_DEC38_5800000", sql_r18_dec, 5_800_000).await;
        let (bd, pd) = run_expect_ok("R19_2.1_DEC38_8MiB", sql_r18_dec, 8 * 1024 * 1024).await;
        assert!(pd > 5_800_000 && pd <= 8 * 1024 * 1024, "dec peak={pd}");
        let ud = bd[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(ud.len(), 1);
        assert_eq!(ud.type_id(0), 0);
        let md = ud.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let ed = md.value(0);
        assert_eq!(ed.len(), 1);
        assert_eq!(ed.column(0).as_any().downcast_ref::<ListArray>().unwrap().value(0).len(), 0);
        let vd_elem = ed.column(1).as_any().downcast_ref::<ListArray>().unwrap().value(0);
        assert_eq!(vd_elem.data_type(), &DataType::Decimal128(38, 0));
        let vd_dec = vd_elem.as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(vd_dec.len(), 16_384);
        for i in 0..16_384usize {
            assert!(!vd_dec.is_null(i));
            assert_eq!(vd_dec.value(i), (i % 2) as i128);
        }

        // 2. Same-budget (5,800,000 B) TINYINT positive control MUST pass!
        let sql_tiny_ctrl = "SELECT union_value(a := map([CAST([] AS BIGINT[128][])], [list_transform(range(16384), lambda i: (i % 2)::TINYINT)])) AS u";
        let (bt, pt) = run_expect_ok("R19_TINYINT_CTRL_5800000", sql_tiny_ctrl, 5_800_000).await;
        assert!(pt <= 5_800_000, "tiny ctrl peak={pt}");
        let ut = bt[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(ut.type_id(0), 0);
        let mt = ut.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let et = mt.value(0);
        let vt_elem = et.column(1).as_any().downcast_ref::<ListArray>().unwrap().value(0);
        let vt_i8 = vt_elem.as_any().downcast_ref::<Int8Array>().unwrap();
        assert_eq!(vt_i8.len(), 16_384);
        for i in 0..16_384usize {
            assert_eq!(vt_i8.value(i), (i % 2) as i8);
        }

        // 3a. Same-budget (5,800,000 B) all-NULL DECIMAL(38,0) positive control (NULL shares type!)
        let sql_null_dec = "SELECT union_value(a := map([CAST([] AS BIGINT[128][])], [list_transform(range(16384), lambda i: CAST(NULL AS DECIMAL(38,0)))])) AS u";
        let (bn, pn) = run_expect_ok("R19_NULL_DEC38_5800000", sql_null_dec, 5_800_000).await;
        assert!(pn <= 5_800_000, "null dec peak={pn}");
        let un = bn[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(un.type_id(0), 0);
        let mn = un.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let en = mn.value(0);
        let vn_elem = en.column(1).as_any().downcast_ref::<ListArray>().unwrap().value(0);
        assert_eq!(vn_elem.data_type(), &DataType::Decimal128(38, 0));
        let vn_dec = vn_elem.as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(vn_dec.len(), 16_384);
        assert_eq!(vn_dec.null_count(), 16_384);

        // 3b. Mixed 50% NULL / 50% non-NULL DECIMAL(38,0) rejects at 5,800,000 B & passes at 8 MiB!
        let sql_mixed_dec = "SELECT union_value(a := map([CAST([] AS BIGINT[128][])], [list_transform(range(16384), lambda i: CASE WHEN i % 2 = 0 THEN CAST(NULL AS DECIMAL(38,0)) ELSE 1::DECIMAL(38,0) END)])) AS u";
        run_expect_pre_export_reject("R19_MIXED_DEC38_5800000", sql_mixed_dec, 5_800_000).await;
        let (bm, pm) = run_expect_ok("R19_MIXED_DEC38_8MiB", sql_mixed_dec, 8 * 1024 * 1024).await;
        assert!(pm > 5_800_000 && pm <= 8 * 1024 * 1024, "mixed dec peak={pm}");
        let um = bm[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        let mm = um.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let em = mm.value(0);
        let vm_elem = em.column(1).as_any().downcast_ref::<ListArray>().unwrap().value(0);
        let vm_dec = vm_elem.as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(vm_dec.len(), 16_384);
        assert_eq!(vm_dec.null_count(), 8_192);
        for i in 0..16_384usize {
            if i % 2 == 0 {
                assert!(vm_dec.is_null(i));
            } else {
                assert!(!vm_dec.is_null(i) && vm_dec.value(i) == 1);
            }
        }

        // 4. ARRAY child (`DECIMAL(38,0)[16384]` inside UNION): non-NULL rejects at 2,500,000 B,
        //    all-NULL passes at 2,500,000 B, non-NULL verifies all 16,384 values at 8 MiB!
        let sql_arr_dec = "SELECT union_value(a := CAST(list_transform(range(16384), lambda i: (i % 2)::DECIMAL(38,0)) AS DECIMAL(38,0)[16384])) AS u";
        let sql_arr_null_dec = "SELECT union_value(a := CAST(list_transform(range(16384), lambda i: CAST(NULL AS DECIMAL(38,0))) AS DECIMAL(38,0)[16384])) AS u";
        run_expect_pre_export_reject("R19_ARR_DEC38_2500000", sql_arr_dec, 2_500_000).await;
        let (ban, pan) =
            run_expect_ok("R19_ARR_NULL_DEC38_2500000", sql_arr_null_dec, 2_500_000).await;
        assert!(pan <= 2_500_000, "arr null dec peak={pan}");
        let uan = ban[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        let fan = uan.child(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert_eq!(fan.value_length(), 16_384);
        assert_eq!(fan.values().null_count(), 16_384);
        let (ba, pa) = run_expect_ok("R19_ARR_DEC38_8MiB", sql_arr_dec, 8 * 1024 * 1024).await;
        assert!(pa > 2_500_000 && pa <= 8 * 1024 * 1024, "arr dec peak={pa}");
        let ua = ba[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(ua.type_id(0), 0);
        let fa = ua.child(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
        assert_eq!(fa.value_length(), 16_384);
        let fa_dec = fa.values().as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(fa_dec.data_type(), &DataType::Decimal128(38, 0));
        assert_eq!(fa_dec.null_count(), 0);
        for i in 0..16_384usize {
            assert_eq!(fa_dec.value(i), (i % 2) as i128);
        }

        // 5. Narrow physical DECIMAL(9, 2) (INT32 4 B physical vs Decimal128 16 B Arrow) as BOTH
        //    MAP key & MAP value inside UNION (proves O(1) scalar hash key + non-NULL TypeInfo!).
        let sql_dec_map = "SELECT union_value(a := map(list_transform(range(128), lambda i: (i::DECIMAL(9,2))), list_transform(range(128), lambda i: ((i * 2)::DECIMAL(9,2))))) AS u";
        let (bkv, _) = run_expect_ok("R19_DEC9_2_MAP_4MiB", sql_dec_map, 4 * 1024 * 1024).await;
        let ukv = bkv[0].column(0).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(ukv.type_id(0), 0);
        let mkv = ukv.child(0).as_any().downcast_ref::<MapArray>().unwrap();
        let ekv = mkv.value(0);
        assert_eq!(ekv.len(), 128);
        let kd = ekv.column(0).as_any().downcast_ref::<Decimal128Array>().unwrap();
        let vd = ekv.column(1).as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(kd.data_type(), &DataType::Decimal128(9, 2));
        assert_eq!(vd.data_type(), &DataType::Decimal128(9, 2));
        assert_eq!(kd.null_count(), 0);
        assert_eq!(vd.null_count(), 0);
        for i in 0..128usize {
            assert_eq!(kd.value(i), (i as i128) * 100);
            assert_eq!(vd.value(i), (i as i128) * 200);
        }
    }

    /// Regression test for FA-P1-04 (Codex R19 §2):
    /// `ArrowGeometry::PopulateSchema` -> `WriteCRS` (`arrow_type_extension.cpp:440-518`) writes
    /// `ARROW:extension:metadata` holding full PROJJSON / WKT2 / catalog CRS definitions, with
    /// simultaneous native buffers across `CoordinateReferenceSystem::TryConvert`, `yyjson_read_opts`,
    /// `JSONWriter` (`yyjson_mut_doc`), `yyjson_mut_write_minify` (`6*str_len+16` reserve),
    /// `ArrowSchemaMetadata::SerializeMetadata()`, and Rust `Schema::try_from(&ffi_schema)`.
    /// 1. Exact Codex R19 §2.1 SQL (1 MiB PROJJSON `remarks`):
    ///    - Under 1 MiB: rejects BEFORE native `duckdb_to_arrow_schema` (`arrow_schema_export_calls`
    ///      delta == 0, balance == 0) across direct `introspect_prepared_schemas`, `GetFlightInfo`,
    ///      `CreatePreparedStatement`, AND widened pooled `DoGet` (`VerifiedArrowStream::from_result`).
    ///    - Under 16 MiB: direct introspection retains full `Field::metadata` (`>= 1 MiB`) and
    ///      refunds to 0 on drop; `GetFlightInfo` -> `DoGet` and `CreatePreparedStatement` ->
    ///      `ClosePreparedStatement` pass, verifying `"geoarrow.wkb"`, verbatim 1 MiB `remarks`,
    ///      and exact `POINT(1 2)` WKB bytes.
    /// 2. Small catalog CRS (`EPSG:4326`) & no-CRS (`'POINT(1 2)'::GEOMETRY`) pass under 1 MiB.
    /// 3. Nested `GEOMETRY(1 MiB CRS)` inside `LIST<STRUCT<geom: GEOMETRY>>` rejects pre-export at
    ///    1 MiB (`arrow_schema_export_calls == 0`) and passes end-to-end at 16 MiB.
    /// 4. WKT2 CRS with JSON-escaped characters (`\n`, `\`) rejects pre-export at 1 MiB and passes
    ///    at 16 MiB, verifying `"crs_type":"wkt2:2019"`, exact WKT2 text, and WKB `POINT(1 2)`.
    #[tokio::test]
    async fn test_r20_fa_p1_04_geometry_crs_schema_pre_export_admission() {
        use arrow::array::{Array, BinaryArray, ListArray, StructArray};
        use arrow::datatypes::DataType;
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::error::FlightError;
        use crate::engine::classify::classify_sql;
        use crate::engine::schema::introspect_prepared_schemas;
        use crate::engine::spool::MemoryBudget;
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::TryStreamExt;
        use prost::Message as ProstMessage;

        fn assert_wkb_point_1_2(wkb: &[u8], label: &str) {
            assert_eq!(wkb.len(), 21, "{label}: expected 21-byte WKB Point, got {}", wkb.len());
            let (geom_type, x, y) = match wkb[0] {
                1 => (
                    u32::from_le_bytes(wkb[1..5].try_into().unwrap()),
                    f64::from_le_bytes(wkb[5..13].try_into().unwrap()),
                    f64::from_le_bytes(wkb[13..21].try_into().unwrap()),
                ),
                0 => (
                    u32::from_be_bytes(wkb[1..5].try_into().unwrap()),
                    f64::from_be_bytes(wkb[5..13].try_into().unwrap()),
                    f64::from_be_bytes(wkb[13..21].try_into().unwrap()),
                ),
                other => panic!("{label}: invalid WKB byte order {other}"),
            };
            assert_eq!(geom_type, 1, "{label}: expected WKB Point type 1");
            assert_eq!(x, 1.0, "{label}: expected x == 1.0");
            assert_eq!(y, 2.0, "{label}: expected y == 2.0");
        }

        async fn run_expect_schema_pre_export_reject(label: &str, sql: &str, budget_bytes: usize) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let prepared_store =
                PreparedStore::new(60, engine.memory_budget.clone(), ms.metrics.clone());
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            // (a) Direct introspect_prepared_schemas
            {
                let raw = engine.open_raw_connection().unwrap();
                let cls = classify_sql(sql);
                let direct_budget = Arc::new(MemoryBudget::new(budget_bytes));
                let before = direct_budget.arrow_schema_export_calls();
                let err = introspect_prepared_schemas(&raw, sql, &cls, false, &direct_budget)
                    .err()
                    .unwrap_or_else(|| {
                        panic!("{label}/direct: expected pre-export rejection under {budget_bytes} B!")
                    });
                assert!(
                    err.contains("RESOURCE_EXHAUSTED")
                        && err.contains("Global execution memory budget exceeded"),
                    "{label}/direct: unexpected error: {err}"
                );
                assert_eq!(
                    direct_budget.arrow_schema_export_calls() - before,
                    0,
                    "{label}/direct: FA-P1-04 VIOLATED: duckdb_to_arrow_schema ran before reject!"
                );
                assert_eq!(direct_budget.arrow_chunk_export_calls(), 0, "{label}/direct: chunk export ran");
                assert_eq!(direct_budget.used_bytes(), 0, "{label}/direct: leaked budget");
            }

            // (b) GetFlightInfo (CommandStatementQuery)
            {
                let before = engine.memory_budget.arrow_schema_export_calls();
                let mut fi_req = Request::new(FlightDescriptor::default());
                fi_req.extensions_mut().insert(auth.clone());
                let st = get_flight_info_statement(
                    &executor,
                    &txns,
                    &write_execs,
                    &signer,
                    CommandStatementQuery {
                        query: sql.to_string(),
                        transaction_id: None,
                    },
                    fi_req,
                )
                .await
                .err()
                .unwrap_or_else(|| {
                    panic!("{label}/GetFlightInfo: expected RESOURCE_EXHAUSTED under {budget_bytes} B!")
                });
                assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{label}/GetFlightInfo: {st:?}");
                assert!(
                    st.message().contains("Global execution memory budget exceeded"),
                    "{label}/GetFlightInfo: unexpected message: {}",
                    st.message()
                );
                assert_eq!(
                    engine.memory_budget.arrow_schema_export_calls() - before,
                    0,
                    "{label}/GetFlightInfo: FA-P1-04 VIOLATED: duckdb_to_arrow_schema ran!"
                );
                assert_eq!(engine.memory_budget.arrow_chunk_export_calls(), 0, "{label}/GetFlightInfo: chunk export ran");
                assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}/GetFlightInfo: leaked budget");
            }

            // (c) CreatePreparedStatement
            {
                let before = engine.memory_budget.arrow_schema_export_calls();
                let mut cp_req = Request::new(Action::default());
                cp_req.extensions_mut().insert(auth);
                let st = do_action_create_prepared_statement(
                    &executor,
                    &txns,
                    &prepared_store,
                    &signer,
                    ActionCreatePreparedStatementRequest {
                        query: sql.to_string(),
                        transaction_id: None,
                    },
                    cp_req,
                )
                .await
                .err()
                .unwrap_or_else(|| {
                    panic!("{label}/CreatePrepared: expected RESOURCE_EXHAUSTED under {budget_bytes} B!")
                });
                assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{label}/CreatePrepared: {st:?}");
                assert!(
                    st.message().contains("Global execution memory budget exceeded"),
                    "{label}/CreatePrepared: unexpected message: {}",
                    st.message()
                );
                assert_eq!(
                    engine.memory_budget.arrow_schema_export_calls() - before,
                    0,
                    "{label}/CreatePrepared: FA-P1-04 VIOLATED: duckdb_to_arrow_schema ran!"
                );
                assert_eq!(engine.memory_budget.arrow_chunk_export_calls(), 0, "{label}/CreatePrepared: chunk export ran");
                assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}/CreatePrepared: leaked budget");
            }
        }

        async fn run_expect_flight_ok(
            label: &str,
            sql: &str,
            budget_bytes: usize,
        ) -> (Vec<RecordBatch>, usize) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap_or_else(|e| panic!("{label}/GetFlightInfo failed: {e:?}"))
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap_or_else(|e| panic!("{label}/DoGet failed: {e:?}"))
            .into_inner();
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{label}/stream decode failed: {e:?}"));
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let peak = engine.memory_budget.peak_used_bytes();
            assert!(
                engine.memory_budget.arrow_schema_export_calls() >= 2,
                "{label}: expected >= 2 schema exports"
            );
            assert!(
                engine.memory_budget.arrow_chunk_export_calls() >= 1,
                "{label}: expected >= 1 chunk export"
            );
            assert!(peak <= budget_bytes, "{label}: peak {peak} > {budget_bytes}");
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget");
            assert!(
                ms.encode()
                    .lines()
                    .any(|l| l.trim() == "flight_sql_requests_total{method=\"DoGet\",status=\"OK\"} 1"),
                "{label}: expected DoGet OK == 1"
            );
            (batches, peak)
        }

        // 1. Exact Codex R19 §2.1 SQL (1 MiB PROJJSON CRS remarks)
        let sql_r19_geo = "SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, '{\"type\":\"GeographicCRS\",\"name\":\"R19Local\",\"remarks\":\"' || repeat('x', 1048576) || '\"}') AS g";
        run_expect_schema_pre_export_reject("R20_GEO_1M_CRS_1MiB", sql_r19_geo, 1_048_576).await;

        // 1d. Direct introspect_prepared_schemas under 16 MiB: verifies exact post-import Field
        //     metadata retention (>= 1 MiB, NOT 162 B!) and complete refund on drop.
        {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 16 * 1024 * 1024;
            let engine = Engine::open(cfg).unwrap();
            let raw = engine.open_raw_connection().unwrap();
            let cls = classify_sql(sql_r19_geo);
            let direct_budget = Arc::new(MemoryBudget::new(16 * 1024 * 1024));
            let info = introspect_prepared_schemas(&raw, sql_r19_geo, &cls, false, &direct_budget)
                .unwrap();
            assert_eq!(direct_budget.arrow_schema_export_calls(), 1);
            let retained = info.schema_reservation.bytes();
            assert!(
                retained >= 1_048_576 && retained <= 1_100_000,
                "expected post-import Field::metadata retention ~1 MiB, got {retained}"
            );
            assert_eq!(direct_budget.used_bytes(), retained);
            let field = info.dataset_schema.field(0);
            assert_eq!(field.name(), "g");
            assert_eq!(
                field.metadata().get("ARROW:extension:name").map(String::as_str),
                Some("geoarrow.wkb")
            );
            let meta_raw = field.metadata().get("ARROW:extension:metadata").unwrap();
            let meta_json: serde_json::Value = serde_json::from_str(meta_raw).unwrap();
            assert_eq!(meta_json["crs_type"], "projjson");
            assert_eq!(meta_json["crs"]["name"], "R19Local");
            let remarks = meta_json["crs"]["remarks"].as_str().unwrap();
            assert_eq!(remarks.len(), 1_048_576);
            assert!(remarks.bytes().all(|b| b == b'x'));
            drop(info);
            assert_eq!(direct_budget.used_bytes(), 0);
        }

        // 1e. Full GetFlightInfo -> DoGet under 16 MiB
        let (b_geo, p_geo) =
            run_expect_flight_ok("R20_GEO_1M_CRS_16MiB", sql_r19_geo, 16 * 1024 * 1024).await;
        assert!(p_geo > 1_048_576 && p_geo <= 16 * 1024 * 1024, "geo peak={p_geo}");
        assert_eq!(b_geo.len(), 1);
        let schema_geo = b_geo[0].schema();
        let g_field = schema_geo.field(0);
        assert_eq!(g_field.name(), "g");
        assert_eq!(
            g_field.metadata().get("ARROW:extension:name").map(String::as_str),
            Some("geoarrow.wkb")
        );
        let g_meta: serde_json::Value =
            serde_json::from_str(g_field.metadata().get("ARROW:extension:metadata").unwrap())
                .unwrap();
        assert_eq!(g_meta["crs_type"], "projjson");
        assert_eq!(g_meta["crs"]["name"], "R19Local");
        let g_remarks = g_meta["crs"]["remarks"].as_str().unwrap();
        assert_eq!(g_remarks.len(), 1_048_576);
        assert!(g_remarks.bytes().all(|b| b == b'x'));
        let g_bin = b_geo[0].column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(g_bin.len(), 1);
        assert_eq!(g_bin.null_count(), 0);
        assert_wkb_point_1_2(g_bin.value(0), "R20_GEO_1M_CRS_16MiB");

        // 1f. CreatePreparedStatement -> ClosePreparedStatement under 16 MiB retains metadata
        //     while open and refunds cleanly to 0 on close.
        {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 16 * 1024 * 1024;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let prepared_store =
                PreparedStore::new(60, engine.memory_budget.clone(), ms.metrics.clone());
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };
            let mut cp_req = Request::new(Action::default());
            cp_req.extensions_mut().insert(auth.clone());
            let res = do_action_create_prepared_statement(
                &executor,
                &txns,
                &prepared_store,
                &signer,
                ActionCreatePreparedStatementRequest {
                    query: sql_r19_geo.to_string(),
                    transaction_id: None,
                },
                cp_req,
            )
            .await
            .unwrap();
            assert_eq!(engine.memory_budget.arrow_schema_export_calls(), 1);
            assert!(
                engine.memory_budget.used_bytes() >= 1_048_576,
                "PreparedStore must retain GEOMETRY CRS metadata reservation while open"
            );
            // R20-P2-01: Decode `res.dataset_schema` IPC response and verify full verbatim metadata!
            let prep_schema =
                Schema::try_from(IpcMessage(res.dataset_schema.clone())).unwrap();
            let prep_field = prep_schema.field(0);
            assert_eq!(prep_field.name(), "g");
            assert_eq!(
                prep_field.metadata().get("ARROW:extension:name").map(String::as_str),
                Some("geoarrow.wkb")
            );
            let prep_meta: serde_json::Value = serde_json::from_str(
                prep_field.metadata().get("ARROW:extension:metadata").unwrap(),
            )
            .unwrap();
            assert_eq!(prep_meta["crs_type"], "projjson");
            assert_eq!(prep_meta["crs"]["name"], "R19Local");
            let expected_1m_x = "x".repeat(1_048_576);
            assert_eq!(prep_meta["crs"]["remarks"].as_str(), Some(expected_1m_x.as_str()));
            let mut close_req = Request::new(Action::default());
            close_req.extensions_mut().insert(auth);
            do_action_close_prepared_statement(
                &executor,
                &prepared_store,
                &signer,
                ActionClosePreparedStatementRequest {
                    prepared_statement_handle: res.prepared_statement_handle,
                },
                close_req,
            )
            .await
            .unwrap();
            assert_eq!(engine.memory_budget.used_bytes(), 0);
        }

        // 1g. Widened pooled DoGet (`VerifiedArrowStream::from_result`): GetFlightInfo runs on a
        //     tiny view (`SELECT 1 AS g`, export_calls 0 -> 1), then the view is swapped to the
        //     1 MiB GEOMETRY CRS before DoGet -> DoGet MUST reject BEFORE `duckdb_to_arrow_schema`
        //     (export_calls stays 1 -> 1, chunk_exports == 0, balance == 0)!
        {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 1_048_576;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };
            {
                let conn = engine.open_dedicated_connection().unwrap();
                conn.execute_batch("CREATE VIEW v_r20_geo_swap AS SELECT 1 AS g").unwrap();
            }
            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: "SELECT * FROM v_r20_geo_swap".into(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            assert_eq!(engine.memory_budget.arrow_schema_export_calls(), 1);
            {
                let conn = engine.open_dedicated_connection().unwrap();
                conn.execute_batch(&format!("CREATE OR REPLACE VIEW v_r20_geo_swap AS {sql_r19_geo}"))
                    .unwrap();
            }
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let st = match do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            {
                Err(st) => st,
                Ok(resp) => {
                    let mut stream = resp.into_inner();
                    let mut first_err = None;
                    let mut data_frames = 0usize;
                    while let Some(item) = stream.next().await {
                        match item {
                            Ok(fd) => {
                                if !fd.data_body.is_empty() {
                                    data_frames += 1;
                                }
                            }
                            Err(st) => {
                                first_err = Some(st);
                                break;
                            }
                        }
                    }
                    drop(stream);
                    assert_eq!(data_frames, 0);
                    first_err.expect("widened GEOMETRY DoGet must reject under 1 MiB!")
                }
            };
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(st.code(), tonic::Code::ResourceExhausted, "{st:?}");
            assert!(st.message().contains("Global execution memory budget exceeded"));
            assert_eq!(
                engine.memory_budget.arrow_schema_export_calls(),
                1,
                "FA-P1-04 VIOLATED: DoGet called duckdb_to_arrow_schema on widened GEOMETRY CRS!"
            );
            assert_eq!(engine.memory_budget.arrow_chunk_export_calls(), 0);
            assert_eq!(engine.memory_budget.used_bytes(), 0);
        }

        // 2a. Built-in system catalog CRS (`OGC:CRS84` -> expands via system catalog to PROJJSON)
        //     AND unregistered authority code (`EPSG:4326` -> `authority_code`) under 1 MiB!
        let sql_crs84 = "SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, 'OGC:CRS84') AS g";
        let (b_crs84, p_crs84) =
            run_expect_flight_ok("R20_OGC_CRS84_1MiB", sql_crs84, 1_048_576).await;
        assert!(p_crs84 <= 1_048_576, "crs84 peak={p_crs84}");
        let crs84_schema = b_crs84[0].schema();
        let crs84_field = crs84_schema.field(0);
        assert_eq!(
            crs84_field.metadata().get("ARROW:extension:name").map(String::as_str),
            Some("geoarrow.wkb")
        );
        let crs84_meta: serde_json::Value =
            serde_json::from_str(crs84_field.metadata().get("ARROW:extension:metadata").unwrap())
                .unwrap();
        assert_eq!(crs84_meta["crs_type"], "projjson");
        assert_eq!(crs84_meta["crs"]["name"], "WGS 84 (CRS84)");
        let crs84_bin = b_crs84[0].column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(crs84_bin.len(), 1);
        assert_eq!(crs84_bin.null_count(), 0);
        assert_wkb_point_1_2(crs84_bin.value(0), "R20_OGC_CRS84_1MiB");

        let sql_epsg = "SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, 'EPSG:4326') AS g";
        let (b_epsg, p_epsg) = run_expect_flight_ok("R20_EPSG4326_1MiB", sql_epsg, 1_048_576).await;
        assert!(p_epsg <= 1_048_576, "epsg peak={p_epsg}");
        let epsg_schema = b_epsg[0].schema();
        let epsg_field = epsg_schema.field(0);
        assert_eq!(
            epsg_field.metadata().get("ARROW:extension:name").map(String::as_str),
            Some("geoarrow.wkb")
        );
        let epsg_meta: serde_json::Value =
            serde_json::from_str(epsg_field.metadata().get("ARROW:extension:metadata").unwrap())
                .unwrap();
        assert_eq!(epsg_meta["crs_type"], "authority_code");
        assert_eq!(epsg_meta["crs"], "EPSG:4326");
        let epsg_bin = b_epsg[0].column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(epsg_bin.len(), 1);
        assert_eq!(epsg_bin.null_count(), 0);
        assert_wkb_point_1_2(epsg_bin.value(0), "R20_EPSG4326_1MiB");

        // 2b. No-CRS GEOMETRY positive control under 1 MiB
        let sql_nocrs = "SELECT 'POINT(1 2)'::GEOMETRY AS g";
        let (b_no, p_no) = run_expect_flight_ok("R20_NOCRS_1MiB", sql_nocrs, 1_048_576).await;
        assert!(p_no <= 1_048_576, "nocrs peak={p_no}");
        let no_schema = b_no[0].schema();
        let no_field = no_schema.field(0);
        assert_eq!(
            no_field.metadata().get("ARROW:extension:name").map(String::as_str),
            Some("geoarrow.wkb")
        );
        assert_eq!(
            no_field.metadata().get("ARROW:extension:metadata").map(String::as_str),
            Some("{}")
        );
        let no_bin = b_no[0].column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(no_bin.len(), 1);
        assert_eq!(no_bin.null_count(), 0);
        assert_wkb_point_1_2(no_bin.value(0), "R20_NOCRS_1MiB");

        // R20-P2-01 verbatim metadata helpers + negative self-tests (same-length byte swap & tail truncation)
        fn verify_projjson_remarks_verbatim(
            meta_json: &serde_json::Value,
            expected_name: &str,
            expected_remarks: &str,
        ) -> Result<(), String> {
            if meta_json["crs_type"] != "projjson" {
                return Err(format!("expected projjson, got {}", meta_json["crs_type"]));
            }
            if meta_json["crs"]["name"] != expected_name {
                return Err(format!("expected name {expected_name}, got {}", meta_json["crs"]["name"]));
            }
            let actual = meta_json["crs"]["remarks"]
                .as_str()
                .ok_or_else(|| "missing remarks string".to_string())?;
            if actual != expected_remarks {
                return Err(format!(
                    "remarks mismatch (actual len {}, expected len {})",
                    actual.len(),
                    expected_remarks.len()
                ));
            }
            Ok(())
        }
        fn verify_wkt2_verbatim(
            meta_json: &serde_json::Value,
            expected_wkt2: &str,
        ) -> Result<(), String> {
            if meta_json["crs_type"] != "wkt2:2019" {
                return Err(format!("expected wkt2:2019, got {}", meta_json["crs_type"]));
            }
            let actual = meta_json["crs"]
                .as_str()
                .ok_or_else(|| "missing wkt2 string".to_string())?;
            if actual != expected_wkt2 {
                return Err(format!(
                    "wkt2 mismatch (actual len {}, expected len {})",
                    actual.len(),
                    expected_wkt2.len()
                ));
            }
            Ok(())
        }

        // 3. Nested GEOMETRY(1 MiB CRS) inside LIST<STRUCT<geom: GEOMETRY>>
        let sql_nested = "SELECT [struct_pack(geom := ST_SetCRS('POINT(1 2)'::GEOMETRY, '{\"type\":\"GeographicCRS\",\"name\":\"R19Local\",\"remarks\":\"' || repeat('x', 1048576) || '\"}'))] AS s";
        run_expect_schema_pre_export_reject("R20_NESTED_GEO_1MiB", sql_nested, 1_048_576).await;
        let (b_nest, p_nest) =
            run_expect_flight_ok("R20_NESTED_GEO_16MiB", sql_nested, 16 * 1024 * 1024).await;
        assert!(p_nest > 1_048_576 && p_nest <= 16 * 1024 * 1024, "nested peak={p_nest}");
        let s_schema = b_nest[0].schema();
        let DataType::List(list_item) = s_schema.field(0).data_type() else {
            panic!("expected List, got {:?}", s_schema.field(0).data_type());
        };
        let DataType::Struct(struct_fields) = list_item.data_type() else {
            panic!("expected Struct, got {:?}", list_item.data_type());
        };
        let nested_geo_field = &struct_fields[0];
        assert_eq!(nested_geo_field.name(), "geom");
        assert_eq!(
            nested_geo_field.metadata().get("ARROW:extension:name").map(String::as_str),
            Some("geoarrow.wkb")
        );
        let nested_meta: serde_json::Value = serde_json::from_str(
            nested_geo_field.metadata().get("ARROW:extension:metadata").unwrap(),
        )
        .unwrap();
        let expected_nested_remarks = "x".repeat(1_048_576);
        verify_projjson_remarks_verbatim(&nested_meta, "R19Local", &expected_nested_remarks)
            .unwrap();
        // Negative verifier self-test: same-length single-byte swap ('x' -> 'y') MUST fail!
        let mut swapped_remarks = expected_nested_remarks.clone();
        swapped_remarks.replace_range(524_288..524_289, "y");
        assert_eq!(swapped_remarks.len(), expected_nested_remarks.len());
        assert!(
            verify_projjson_remarks_verbatim(&nested_meta, "R19Local", &swapped_remarks).is_err(),
            "R20-P2-01 verifier must reject same-length byte substitution"
        );
        let list_arr = b_nest[0].column(0).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(list_arr.len(), 1);
        assert_eq!(list_arr.null_count(), 0);
        let elem = list_arr.value(0);
        let st_arr = elem.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(st_arr.len(), 1);
        assert_eq!(st_arr.null_count(), 0);
        let st_bin = st_arr.column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(st_bin.len(), 1);
        assert_eq!(st_bin.null_count(), 0);
        assert_wkb_point_1_2(st_bin.value(0), "R20_NESTED_GEO_16MiB");

        // 4. WKT2:2019 CRS with JSON-escaped characters (`\n`, `\`): rejects pre-export at 1 MiB,
        //    passes at 16 MiB verifying `"crs_type":"wkt2:2019"`, exact full WKT2 text, and WKB Point.
        let sql_wkt2 = "SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, 'GEOGCRS[\"R20Wkt\",DATUM[\"World Geodetic System 1984\",ELLIPSOID[\"WGS 84\",6378137,298.257223563]],CS[ellipsoidal,2],AXIS[\"lat\",north],AXIS[\"lon\",east],REMARK[\"' || repeat('a\\' || chr(10), 131072) || '\"]]') AS g";
        run_expect_schema_pre_export_reject("R20_WKT2_GEO_1MiB", sql_wkt2, 1_048_576).await;
        let (b_wkt, p_wkt) =
            run_expect_flight_ok("R20_WKT2_GEO_16MiB", sql_wkt2, 16 * 1024 * 1024).await;
        assert!(p_wkt > 1_048_576 && p_wkt <= 16 * 1024 * 1024, "wkt peak={p_wkt}");
        let wkt_schema = b_wkt[0].schema();
        let wkt_field = wkt_schema.field(0);
        assert_eq!(
            wkt_field.metadata().get("ARROW:extension:name").map(String::as_str),
            Some("geoarrow.wkb")
        );
        let wkt_meta: serde_json::Value =
            serde_json::from_str(wkt_field.metadata().get("ARROW:extension:metadata").unwrap())
                .unwrap();
        let expected_wkt2 = format!(
            "GEOGCRS[\"R20Wkt\",DATUM[\"World Geodetic System 1984\",ELLIPSOID[\"WGS 84\",6378137,298.257223563]],CS[ellipsoidal,2],AXIS[\"lat\",north],AXIS[\"lon\",east],REMARK[\"{}\"]]",
            "a\\\n".repeat(131_072)
        );
        verify_wkt2_verbatim(&wkt_meta, &expected_wkt2).unwrap();
        // Negative verifier self-test: trailing-byte truncation MUST fail!
        let truncated_wkt2 = &expected_wkt2[..expected_wkt2.len() - 1];
        assert!(
            verify_wkt2_verbatim(&wkt_meta, truncated_wkt2).is_err(),
            "R20-P2-01 verifier must reject trailing WKT2 truncation"
        );
        let wkt_bin = b_wkt[0].column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(wkt_bin.len(), 1);
        assert_eq!(wkt_bin.null_count(), 0);
        assert_wkb_point_1_2(wkt_bin.value(0), "R20_WKT2_GEO_16MiB");
    }

    /// Regression test for FA-P1-04 (Codex R20 §2):
    /// Exact constant-space `yyjson_str_pool` chunk simulation & 3-chunk `val_pool` upper bound
    /// in `build.rs` (`FlightYyjsonStrPoolSim`):
    /// 1. Exact Codex R20 §2.1 SQL (130 x 255 B `'a'` + trailing 110,000 B `'x'`, where trailing
    ///    outer `"crs"` key forces a fresh 131,072 B chunk for total 306,369 B `str_pool`):
    ///    - Under 1 MiB: rejected BEFORE `duckdb_to_arrow_schema` across direct introspection,
    ///      `GetFlightInfo`, `CreatePreparedStatement`, and view-swapped pooled `DoGet`
    ///      (schema export delta == 0, chunk exports == 0, balance == 0).
    ///    - Under 2 MiB: passes `GetFlightInfo -> DoGet` and `CreatePreparedStatement -> Close`,
    ///      verifying decoded IPC `dataset_schema`, all 130 `'a'*255` items, verbatim 110,000 `'x'`,
    ///      21 B WKB `POINT(1 2)`, and complete refund to 0 on close.
    /// 2. Order-sensitive control: moving the 110,000 B `'x'` string BEFORE the 130 x 255 B array
    ///    avoids the trailing 131,072 B chunk (`str_pool` 174,785 B vs 306,369 B) and passes
    ///    end-to-end at 1 MiB with full verbatim content verification!
    /// 3. Exact 1-byte chunk remainder boundary: 65,515 B trailing string leaves 4 B remaining
    ///    so `"crs"` (3 B + NUL) fits in chunk 9, whereas 65,516 B leaves 3 B and jumps by
    ///    `>= 131,072 B` to allocate chunk 10 — verified on BOTH plain ASCII and `\u0041`-escaped
    ///    strings (proving RFC 8259 decoded-length simulation)!
    #[tokio::test]
    async fn test_r21_fa_p1_04_projjson_str_pool_chunk_boundaries() {
        use arrow::array::{Array, BinaryArray};
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::error::FlightError;
        use crate::engine::classify::classify_sql;
        use crate::engine::schema::introspect_prepared_schemas;
        use crate::engine::spool::MemoryBudget;
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use futures::TryStreamExt;
        use prost::Message as ProstMessage;

        fn assert_wkb_point_1_2(wkb: &[u8], label: &str) {
            assert_eq!(wkb.len(), 21, "{label}: expected 21B WKB, got {}", wkb.len());
            let (gtype, x, y) = match wkb[0] {
                1 => (
                    u32::from_le_bytes(wkb[1..5].try_into().unwrap()),
                    f64::from_le_bytes(wkb[5..13].try_into().unwrap()),
                    f64::from_le_bytes(wkb[13..21].try_into().unwrap()),
                ),
                0 => (
                    u32::from_be_bytes(wkb[1..5].try_into().unwrap()),
                    f64::from_be_bytes(wkb[5..13].try_into().unwrap()),
                    f64::from_be_bytes(wkb[13..21].try_into().unwrap()),
                ),
                other => panic!("{label}: invalid WKB byte order {other}"),
            };
            assert_eq!((gtype, x, y), (1, 1.0, 2.0), "{label}: unexpected WKB point");
        }

        fn verify_r20_crs_metadata(
            schema: &Schema,
            expected_extra_elem: &str,
            expected_remarks_len: usize,
            label: &str,
        ) {
            let f = schema.field(0);
            assert_eq!(f.name(), "g", "{label}");
            assert_eq!(
                f.metadata().get("ARROW:extension:name").map(String::as_str),
                Some("geoarrow.wkb"),
                "{label}"
            );
            let meta: serde_json::Value =
                serde_json::from_str(f.metadata().get("ARROW:extension:metadata").unwrap())
                    .unwrap();
            assert_eq!(meta["crs_type"], "projjson", "{label}");
            assert_eq!(meta["crs"]["name"], "R19Local", "{label}");
            let extras = meta["crs"]["extras"].as_array().unwrap();
            assert_eq!(extras.len(), 130, "{label}: expected 130 extras");
            for (idx, item) in extras.iter().enumerate() {
                assert_eq!(
                    item.as_str(),
                    Some(expected_extra_elem),
                    "{label}: extras[{idx}] mismatch"
                );
            }
            let expected_remarks = "x".repeat(expected_remarks_len);
            assert_eq!(
                meta["crs"]["remarks"].as_str(),
                Some(expected_remarks.as_str()),
                "{label}: remarks mismatch"
            );
        }

        async fn run_flight_ok(label: &str, sql: &str, budget_bytes: usize) -> (Vec<RecordBatch>, usize) {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = budget_bytes;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };
            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap_or_else(|e| panic!("{label}/GetFlightInfo failed: {e:?}"))
            .into_inner();
            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap_or_else(|e| panic!("{label}/DoGet failed: {e:?}"))
            .into_inner();
            let batches: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(
                stream.map_err(|st| FlightError::Tonic(Box::new(st))),
            )
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("{label}/stream failed: {e:?}"));
            let dl = tokio::time::Instant::now() + Duration::from_secs(2);
            while engine.memory_budget.used_bytes() > 0 && tokio::time::Instant::now() < dl {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let peak = engine.memory_budget.peak_used_bytes();
            assert!(peak <= budget_bytes, "{label}: peak {peak} > {budget_bytes}");
            assert_eq!(engine.memory_budget.used_bytes(), 0, "{label}: leaked budget");
            (batches, peak)
        }

        // 1. Exact Codex R20 §2.1 SQL (130 x 255 B 'a' + trailing 110,000 B 'x')
        let sql_r20_trailing = "SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, '{\"type\":\"GeographicCRS\",\"name\":\"R19Local\",\"extras\":[' || repeat('\"' || repeat('a', 255) || '\",', 129) || '\"' || repeat('a', 255) || '\"],\"remarks\":\"' || repeat('x', 110000) || '\"}') AS g";

        // 1a..1d: ALL FOUR entry points MUST reject under 1 MiB BEFORE duckdb_to_arrow_schema!
        {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 1_048_576;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let prepared_store =
                PreparedStore::new(60, engine.memory_budget.clone(), ms.metrics.clone());
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };

            // (1a) Direct introspect_prepared_schemas
            {
                let raw = engine.open_raw_connection().unwrap();
                let cls = classify_sql(sql_r20_trailing);
                let direct_budget = Arc::new(MemoryBudget::new(1_048_576));
                let err = introspect_prepared_schemas(&raw, sql_r20_trailing, &cls, false, &direct_budget)
                    .err()
                    .expect("R20 §2.1 direct introspection must reject under 1 MiB!");
                assert!(err.contains("RESOURCE_EXHAUSTED") && err.contains("Global execution memory budget exceeded"), "{err}");
                assert_eq!(direct_budget.arrow_schema_export_calls(), 0);
                assert_eq!(direct_budget.arrow_chunk_export_calls(), 0);
                assert_eq!(direct_budget.used_bytes(), 0);
            }

            // (1b) GetFlightInfo
            {
                let mut fi_req = Request::new(FlightDescriptor::default());
                fi_req.extensions_mut().insert(auth.clone());
                let st = get_flight_info_statement(
                    &executor,
                    &txns,
                    &write_execs,
                    &signer,
                    CommandStatementQuery {
                        query: sql_r20_trailing.to_string(),
                        transaction_id: None,
                    },
                    fi_req,
                )
                .await
                .err()
                .expect("R20 §2.1 GetFlightInfo must reject under 1 MiB!");
                assert_eq!(st.code(), tonic::Code::ResourceExhausted);
                assert_eq!(engine.memory_budget.arrow_schema_export_calls(), 0);
                assert_eq!(engine.memory_budget.arrow_chunk_export_calls(), 0);
                assert_eq!(engine.memory_budget.used_bytes(), 0);
            }

            // (1c) CreatePreparedStatement
            {
                let mut cp_req = Request::new(Action::default());
                cp_req.extensions_mut().insert(auth.clone());
                let st = do_action_create_prepared_statement(
                    &executor,
                    &txns,
                    &prepared_store,
                    &signer,
                    ActionCreatePreparedStatementRequest {
                        query: sql_r20_trailing.to_string(),
                        transaction_id: None,
                    },
                    cp_req,
                )
                .await
                .err()
                .expect("R20 §2.1 CreatePreparedStatement must reject under 1 MiB!");
                assert_eq!(st.code(), tonic::Code::ResourceExhausted);
                assert_eq!(engine.memory_budget.arrow_schema_export_calls(), 0);
                assert_eq!(engine.memory_budget.arrow_chunk_export_calls(), 0);
                assert_eq!(engine.memory_budget.used_bytes(), 0);
            }

            // (1d) View-swapped pooled DoGet (`VerifiedArrowStream::from_result`)
            {
                {
                    let conn = engine.open_dedicated_connection().unwrap();
                    conn.execute_batch("CREATE VIEW v_r21_pool_swap AS SELECT 1 AS g").unwrap();
                }
                let mut fi_req = Request::new(FlightDescriptor::default());
                fi_req.extensions_mut().insert(auth.clone());
                let fi = get_flight_info_statement(
                    &executor,
                    &txns,
                    &write_execs,
                    &signer,
                    CommandStatementQuery {
                        query: "SELECT * FROM v_r21_pool_swap".into(),
                        transaction_id: None,
                    },
                    fi_req,
                )
                .await
                .unwrap()
                .into_inner();
                assert_eq!(engine.memory_budget.arrow_schema_export_calls(), 1);
                {
                    let conn = engine.open_dedicated_connection().unwrap();
                    conn.execute_batch(&format!(
                        "CREATE OR REPLACE VIEW v_r21_pool_swap AS {sql_r20_trailing}"
                    ))
                    .unwrap();
                }
                let any = arrow_flight::sql::Any::decode(
                    fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
                )
                .unwrap();
                let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
                let mut dg_req = Request::new(Ticket::default());
                dg_req.extensions_mut().insert(auth);
                let st = do_get_statement(
                    &executor,
                    &txns,
                    &write_execs,
                    &signer,
                    stmt_ticket,
                    dg_req,
                )
                .await
                .err()
                .expect("R20 §2.1 view-swapped pooled DoGet must reject before native export!");
                assert_eq!(st.code(), tonic::Code::ResourceExhausted);
                assert_eq!(engine.memory_budget.arrow_schema_export_calls(), 1);
                assert_eq!(engine.memory_budget.arrow_chunk_export_calls(), 0);
                assert_eq!(engine.memory_budget.used_bytes(), 0);
            }
        }

        // 1e. Raised budget (2 MiB): full GetFlightInfo -> DoGet + CreatePreparedStatement -> Close
        let expected_a255 = "a".repeat(255);
        let (b_2m, p_2m) =
            run_flight_ok("R21_TRAILING_2MiB", sql_r20_trailing, 2 * 1024 * 1024).await;
        assert!(p_2m > 1_048_576 && p_2m <= 2 * 1024 * 1024, "trailing peak={p_2m}");
        verify_r20_crs_metadata(b_2m[0].schema().as_ref(), &expected_a255, 110_000, "R21_TRAILING_2MiB");
        let bin_2m = b_2m[0].column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(bin_2m.len(), 1);
        assert_eq!(bin_2m.null_count(), 0);
        assert_wkb_point_1_2(bin_2m.value(0), "R21_TRAILING_2MiB");

        {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 2 * 1024 * 1024;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let prepared_store =
                PreparedStore::new(60, engine.memory_budget.clone(), ms.metrics.clone());
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };
            let mut cp_req = Request::new(Action::default());
            cp_req.extensions_mut().insert(auth.clone());
            let res = do_action_create_prepared_statement(
                &executor,
                &txns,
                &prepared_store,
                &signer,
                ActionCreatePreparedStatementRequest {
                    query: sql_r20_trailing.to_string(),
                    transaction_id: None,
                },
                cp_req,
            )
            .await
            .unwrap();
            let prep_schema = Schema::try_from(IpcMessage(res.dataset_schema.clone())).unwrap();
            verify_r20_crs_metadata(&prep_schema, &expected_a255, 110_000, "R21_TRAILING_PREPARED");
            assert!(engine.memory_budget.used_bytes() >= 143_600);
            let mut close_req = Request::new(Action::default());
            close_req.extensions_mut().insert(auth);
            do_action_close_prepared_statement(
                &executor,
                &prepared_store,
                &signer,
                ActionClosePreparedStatementRequest {
                    prepared_statement_handle: res.prepared_statement_handle,
                },
                close_req,
            )
            .await
            .unwrap();
            assert_eq!(engine.memory_budget.used_bytes(), 0);
        }

        // 2. Order-sensitive control: moving the 110,000 B 'x' string BEFORE the 130 x 255 B array
        //    avoids the trailing 131,072 B "crs" overflow chunk and passes at 1 MiB!
        let sql_r20_leading = "SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, '{\"type\":\"GeographicCRS\",\"name\":\"R19Local\",\"remarks\":\"' || repeat('x', 110000) || '\",\"extras\":[' || repeat('\"' || repeat('a', 255) || '\",', 129) || '\"' || repeat('a', 255) || '\"]}') AS g";
        let (b_lead, p_lead) = run_flight_ok("R21_LEADING_1MiB", sql_r20_leading, 1_048_576).await;
        assert!(p_lead <= 1_048_576, "leading peak={p_lead} exceeded 1 MiB");
        verify_r20_crs_metadata(b_lead[0].schema().as_ref(), &expected_a255, 110_000, "R21_LEADING_1MiB");
        let bin_lead = b_lead[0].column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(bin_lead.len(), 1);
        assert_eq!(bin_lead.null_count(), 0);
        assert_wkb_point_1_2(bin_lead.value(0), "R21_LEADING_1MiB");

        // 3. Exact 1-byte chunk remainder boundary (65,515 B leaves 4 B so "crs" fits vs 65,516 B
        //    leaves 3 B and allocates a fresh 131,072 B chunk) on BOTH plain ASCII and `\u0041`-escaped!
        {
            let engine = Engine::open(EngineConfig::default()).unwrap();
            let raw = engine.open_raw_connection().unwrap();

            for (case_lbl, elem_expr, expected_elem) in [
                ("ASCII", "repeat('a', 255)", "a".repeat(255)),
                ("ESCAPED_U0041", "repeat('\\u0041', 255)", "A".repeat(255)),
            ] {
                let sql_fit = format!(
                    "SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, '{{\"type\":\"GeographicCRS\",\"name\":\"R19Local\",\"extras\":[' || repeat('\"' || {elem_expr} || '\",', 129) || '\"' || {elem_expr} || '\"],\"remarks\":\"' || repeat('x', 65515) || '\"}}') AS g"
                );
                let sql_overflow = format!(
                    "SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, '{{\"type\":\"GeographicCRS\",\"name\":\"R19Local\",\"extras\":[' || repeat('\"' || {elem_expr} || '\",', 129) || '\"' || {elem_expr} || '\"],\"remarks\":\"' || repeat('x', 65516) || '\"}}') AS g"
                );
                let b_fit = Arc::new(MemoryBudget::new(4 * 1024 * 1024));
                let info_fit = introspect_prepared_schemas(
                    &raw,
                    &sql_fit,
                    &classify_sql(&sql_fit),
                    false,
                    &b_fit,
                )
                .unwrap();
                let peak_fit = b_fit.peak_used_bytes();
                verify_r20_crs_metadata(
                    info_fit.dataset_schema.as_ref(),
                    &expected_elem,
                    65_515,
                    &format!("R21_{case_lbl}_FIT_65515"),
                );
                drop(info_fit);
                assert_eq!(b_fit.used_bytes(), 0);

                let b_ovf = Arc::new(MemoryBudget::new(4 * 1024 * 1024));
                let info_ovf = introspect_prepared_schemas(
                    &raw,
                    &sql_overflow,
                    &classify_sql(&sql_overflow),
                    false,
                    &b_ovf,
                )
                .unwrap();
                let peak_ovf = b_ovf.peak_used_bytes();
                verify_r20_crs_metadata(
                    info_ovf.dataset_schema.as_ref(),
                    &expected_elem,
                    65_516,
                    &format!("R21_{case_lbl}_OVF_65516"),
                );
                drop(info_ovf);
                assert_eq!(b_ovf.used_bytes(), 0);

                let jump = peak_ovf.saturating_sub(peak_fit);
                assert!(
                    jump >= 131_072 && jump <= 131_100,
                    "{case_lbl}: expected exact +131,072 B chunk jump from 65,515 -> 65,516, got peak_fit={peak_fit}, peak_ovf={peak_ovf}, jump={jump}"
                );
            }
        }
    }

    /// R22 FA-P1-04 + R21-P2-01 regression:
    /// 1. Prepared & executed top-level column names are inspected ZERO-COPY via
    ///    `flight_duckdb_prepared_column_name_view` (`PreparedStatement::GetNames()`) and admitted
    ///    against `MemoryBudget` BEFORE ANY `CString`/`strdup` copy occurs:
    ///    - Exact Codex R21 §2.2 SQL (`SELECT 1 AS "<2,097,152 'z's>"`) under 1 MiB rejects BEFORE
    ///      copy across `introspect_prepared_schemas`, `VerifiedPreparedStmt::introspect_schemas`,
    ///      `GetFlightInfo` (admin Pooled & readonly viewer), and view-swapped pooled `DoGet`,
    ///      with `schema_col_name_copy_calls == 0` (or `+0`), `copied_bytes == 0`,
    ///      `arrow_schema_export_calls == 0` (or `+0`), `arrow_chunk_export_calls == 0`, and
    ///      `used_bytes == 0`.
    ///    - Exact Codex R21 §2.2 tight-headroom fixture (`135,000 B` name with `960 KiB` held in
    ///      1 MiB budget, leaving `65,536 B`) rejects `requested=675325` BEFORE copy on BOTH
    ///      `introspect_prepared_schemas` and `VerifiedPreparedStmt::introspect_schemas`, keeping
    ///      `schema_col_name_copy_calls == 0` and returning `used_bytes` to exact `983_040`.
    ///    - Raised budget (`16 MiB`) direct introspection on both paths passes with exact verbatim
    ///      2,097,152-byte field name, `schema_col_name_copy_calls == 1`,
    ///      `schema_col_name_copied_bytes == 2_097_153`, and full refund to `0`.
    ///    - Short 135,000-byte name under 1 MiB idle passes end-to-end `GetFlightInfo -> DoGet`
    ///      for both admin and readonly viewer with exact column name fidelity.
    /// 2. Direct raw-byte coverage of `flight_bound_projjson_schema_meta` via
    ///    `flight_duckdb_test_bound_projjson_raw` (un-normalized by DuckDB):
    ///    - All 8 RFC 8259 short escapes (`\" \\ \/ \b \f \n \r \t`), 1/2/3-byte BMP boundaries
    ///      (`\u007F`/`\u0080`, `\u07FF`/`\u0800`, `\uFFFF`, mixed-case hex), 4-byte surrogate
    ///      pairs (`\uD83D\uDE00`, `\uD800\uDC00`, `\uDBFF\uDFFF`) pinned to the exact 256 -> 768 B
    ///      `yyjson_str_pool` chunk boundary (`215` vs `216` decoded bytes).
    ///    - All malformed/truncated/lone-surrogate/bad-hex/bad-escape/raw-control/unclosed inputs
    ///      and null-ptr non-zero-len fail closed (`-1`).
    ///    - End-to-end live DuckDB `\u0001` PROJJSON (which DuckDB keeps escaped after
    ///      `TryIdentify` normalization) preserves verbatim `"\u{0001}".repeat(255)` across all
    ///      130 array elements and hits the exact `+131,072 B` jump between `65,515` and `65,516`!
    #[tokio::test]
    async fn test_r22_fa_p1_04_prepared_col_name_pre_admission_and_projjson_escape_decoder() {
        use std::os::raw::c_char;

        use arrow::array::{Array, Int32Array};
        use arrow_flight::utils::flight_data_to_batches;
        use futures::StreamExt;
        use prost::Message;

        use crate::engine::classify::classify_sql;
        use crate::engine::readonly_exec::prepare_and_verify_readonly;
        use crate::engine::schema::{
            flight_duckdb_test_bound_projjson_raw, introspect_prepared_schemas,
        };
        use crate::engine::spool::MemoryBudget;
        use crate::engine::{Engine, EngineConfig};
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;

        let long_col_name = "z".repeat(2_097_152);
        let sql_2m_col = format!("SELECT 1 AS \"{long_col_name}\"");
        let col_135k = "z".repeat(135_000);
        let sql_135k_col = format!("SELECT 1 AS \"{col_135k}\"");

        // --- Part 1A: Exact Codex R21 §2.2 2 MiB column name rejected BEFORE copy under 1 MiB ---
        {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 1_048_576;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let admin_auth = AuthResult {
                username: "admin".into(),
                role: "admin".into(),
            };
            let viewer_auth = AuthResult {
                username: "viewer".into(),
                role: "readonly".into(),
            };

            // (1a) Direct `introspect_prepared_schemas`
            {
                let raw = engine.open_raw_connection().unwrap();
                let cls = classify_sql(&sql_2m_col);
                let direct_budget = Arc::new(MemoryBudget::new(1_048_576));
                let err = introspect_prepared_schemas(&raw, &sql_2m_col, &cls, false, &direct_budget)
                    .err()
                    .expect("R21 §2.2 2 MiB column name must reject in introspect_prepared_schemas");
                assert!(
                    err.contains("RESOURCE_EXHAUSTED") && err.contains("requested=10486085"),
                    "unexpected direct err: {err}"
                );
                assert_eq!(direct_budget.schema_col_name_copy_calls(), 0);
                assert_eq!(direct_budget.schema_col_name_copied_bytes(), 0);
                assert_eq!(direct_budget.arrow_schema_export_calls(), 0);
                assert_eq!(direct_budget.arrow_chunk_export_calls(), 0);
                assert_eq!(direct_budget.used_bytes(), 0);
            }

            // (1b) Direct `VerifiedPreparedStmt::introspect_schemas` (readonly verified path)
            {
                let raw = engine.open_raw_connection().unwrap();
                let cls = classify_sql(&sql_2m_col);
                let prep_budget = Arc::new(MemoryBudget::new(16 * 1024 * 1024));
                let verified =
                    prepare_and_verify_readonly(&raw, &sql_2m_col, &cls, None, &prep_budget)
                        .expect("prepare_and_verify_readonly with 16 MiB AST budget");
                let introspect_budget = Arc::new(MemoryBudget::new(1_048_576));
                let err = verified
                    .introspect_schemas(&introspect_budget)
                    .err()
                    .expect("R21 §2.2 2 MiB column name must reject in VerifiedPreparedStmt::introspect_schemas");
                assert!(
                    err.contains("RESOURCE_EXHAUSTED") && err.contains("requested=10486085"),
                    "unexpected RO verified err: {err}"
                );
                assert_eq!(introspect_budget.schema_col_name_copy_calls(), 0);
                assert_eq!(introspect_budget.schema_col_name_copied_bytes(), 0);
                assert_eq!(introspect_budget.arrow_schema_export_calls(), 0);
                assert_eq!(introspect_budget.arrow_chunk_export_calls(), 0);
                assert_eq!(introspect_budget.used_bytes(), 0);
                drop(verified);
                assert_eq!(prep_budget.used_bytes(), 0);
            }

            // (1c) Full Flight `GetFlightInfo` (admin Pooled)
            {
                let mut fi_req = Request::new(FlightDescriptor::default());
                fi_req.extensions_mut().insert(admin_auth.clone());
                let st = get_flight_info_statement(
                    &executor,
                    &txns,
                    &write_execs,
                    &signer,
                    CommandStatementQuery {
                        query: sql_2m_col.clone(),
                        transaction_id: None,
                    },
                    fi_req,
                )
                .await
                .err()
                .expect("R21 §2.2 admin GetFlightInfo must reject under 1 MiB");
                assert_eq!(st.code(), tonic::Code::ResourceExhausted);
                assert!(
                    st.message().contains("requested=10486085"),
                    "unexpected admin GetFlightInfo msg: {}",
                    st.message()
                );
                assert_eq!(engine.memory_budget.schema_col_name_copy_calls(), 0);
                assert_eq!(engine.memory_budget.schema_col_name_copied_bytes(), 0);
                assert_eq!(engine.memory_budget.arrow_schema_export_calls(), 0);
                assert_eq!(engine.memory_budget.arrow_chunk_export_calls(), 0);
                assert_eq!(engine.memory_budget.used_bytes(), 0);
            }

            // (1d) Full Flight `GetFlightInfo` (readonly viewer)
            {
                let mut fi_req = Request::new(FlightDescriptor::default());
                fi_req.extensions_mut().insert(viewer_auth);
                let st = get_flight_info_statement(
                    &executor,
                    &txns,
                    &write_execs,
                    &signer,
                    CommandStatementQuery {
                        query: sql_2m_col.clone(),
                        transaction_id: None,
                    },
                    fi_req,
                )
                .await
                .err()
                .expect("R21 §2.2 readonly GetFlightInfo must reject under 1 MiB");
                assert_eq!(st.code(), tonic::Code::ResourceExhausted);
                assert_eq!(engine.memory_budget.schema_col_name_copy_calls(), 0);
                assert_eq!(engine.memory_budget.schema_col_name_copied_bytes(), 0);
                assert_eq!(engine.memory_budget.arrow_schema_export_calls(), 0);
                assert_eq!(engine.memory_budget.arrow_chunk_export_calls(), 0);
                assert_eq!(engine.memory_budget.used_bytes(), 0);
            }

            // (1e) View-swapped pooled `DoGet` (`DuckDbArrowResultStream::new`) rejects BEFORE copy
            {
                {
                    let conn = engine.open_dedicated_connection().unwrap();
                    conn.execute_batch("CREATE VIEW v_r22_col_swap AS SELECT 1 AS g")
                        .unwrap();
                }
                let mut fi_req = Request::new(FlightDescriptor::default());
                fi_req.extensions_mut().insert(admin_auth.clone());
                let fi = get_flight_info_statement(
                    &executor,
                    &txns,
                    &write_execs,
                    &signer,
                    CommandStatementQuery {
                        query: "SELECT * FROM v_r22_col_swap".into(),
                        transaction_id: None,
                    },
                    fi_req,
                )
                .await
                .unwrap()
                .into_inner();
                assert_eq!(engine.memory_budget.schema_col_name_copy_calls(), 1);
                assert_eq!(engine.memory_budget.schema_col_name_copied_bytes(), 2);
                assert_eq!(engine.memory_budget.arrow_schema_export_calls(), 1);
                {
                    let conn = engine.open_dedicated_connection().unwrap();
                    conn.execute_batch(&format!(
                        "CREATE OR REPLACE VIEW v_r22_col_swap AS {sql_2m_col}"
                    ))
                    .unwrap();
                }
                let any = arrow_flight::sql::Any::decode(
                    fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
                )
                .unwrap();
                let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
                let mut dg_req = Request::new(Ticket::default());
                dg_req.extensions_mut().insert(admin_auth);
                let st = do_get_statement(
                    &executor,
                    &txns,
                    &write_execs,
                    &signer,
                    stmt_ticket,
                    dg_req,
                )
                .await
                .err()
                .expect("R21 §2.2 view-swapped pooled DoGet must reject before column name copy");
                assert_eq!(st.code(), tonic::Code::ResourceExhausted);
                assert!(
                    st.message().contains("Global execution memory budget exceeded"),
                    "unexpected DoGet swap msg: {}",
                    st.message()
                );
                assert_eq!(engine.memory_budget.schema_col_name_copy_calls(), 1);
                assert_eq!(engine.memory_budget.schema_col_name_copied_bytes(), 2);
                assert_eq!(engine.memory_budget.arrow_schema_export_calls(), 1);
                assert_eq!(engine.memory_budget.arrow_chunk_export_calls(), 0);
                assert_eq!(engine.memory_budget.used_bytes(), 0);
            }

            // (1f) Direct `VerifiedArrowStream::from_result` (`bind_and_execute_streaming_checked`)
            //      on 2 MiB column name rejects `requested=10486085` BEFORE copying column name!
            {
                let raw = engine.open_raw_connection().unwrap();
                let cls = classify_sql(&sql_2m_col);
                let prep_budget = Arc::new(MemoryBudget::new(16 * 1024 * 1024));
                let verified =
                    prepare_and_verify_readonly(&raw, &sql_2m_col, &cls, None, &prep_budget)
                        .unwrap();
                let stream_budget = Arc::new(MemoryBudget::new(1_048_576));
                let err = verified
                    .bind_and_execute_streaming_checked(&[], Some(&stream_budget), || Ok(()))
                    .err()
                    .expect("R21 §2.2 executed stream must reject before column name copy");
                assert!(
                    err.contains("RESOURCE_EXHAUSTED") && err.contains("requested=10486085"),
                    "unexpected stream err: {err}"
                );
                assert_eq!(stream_budget.schema_col_name_copy_calls(), 0);
                assert_eq!(stream_budget.schema_col_name_copied_bytes(), 0);
                assert_eq!(stream_budget.arrow_schema_export_calls(), 0);
                assert_eq!(stream_budget.arrow_chunk_export_calls(), 0);
                assert_eq!(stream_budget.used_bytes(), 0);
                drop(verified);
                assert_eq!(prep_budget.used_bytes(), 0);
            }
        }

        // --- Part 1B: Tight-headroom 135,000 B fixture (960 KiB pre-reserved in 1 MiB budget) ---
        {
            let engine = Engine::open(EngineConfig::default()).unwrap();
            let raw = engine.open_raw_connection().unwrap();
            let cls = classify_sql(&sql_135k_col);

            // (2a) Direct `introspect_prepared_schemas`
            {
                let budget = Arc::new(MemoryBudget::new(1_048_576));
                let held = budget.try_reserve(960 * 1024).unwrap();
                assert_eq!(budget.used_bytes(), 983_040);
                let err = introspect_prepared_schemas(&raw, &sql_135k_col, &cls, false, &budget)
                    .err()
                    .expect("135k col name with 64 KiB remaining must reject");
                assert!(
                    err.contains("RESOURCE_EXHAUSTED") && err.contains("requested=675325"),
                    "unexpected 135k direct err: {err}"
                );
                assert_eq!(budget.schema_col_name_copy_calls(), 0);
                assert_eq!(budget.schema_col_name_copied_bytes(), 0);
                assert_eq!(budget.arrow_schema_export_calls(), 0);
                assert_eq!(budget.arrow_chunk_export_calls(), 0);
                assert_eq!(budget.used_bytes(), 983_040);
                drop(held);
                assert_eq!(budget.used_bytes(), 0);
            }

            // (2b) Direct `VerifiedPreparedStmt::introspect_schemas`
            {
                let prep_budget = Arc::new(MemoryBudget::new(4 * 1024 * 1024));
                let verified =
                    prepare_and_verify_readonly(&raw, &sql_135k_col, &cls, None, &prep_budget)
                        .unwrap();
                let budget = Arc::new(MemoryBudget::new(1_048_576));
                let held = budget.try_reserve(960 * 1024).unwrap();
                assert_eq!(budget.used_bytes(), 983_040);
                let err = verified
                    .introspect_schemas(&budget)
                    .err()
                    .expect("135k col name with 64 KiB remaining must reject in RO verified path");
                assert!(
                    err.contains("RESOURCE_EXHAUSTED") && err.contains("requested=675325"),
                    "unexpected 135k RO err: {err}"
                );
                assert_eq!(budget.schema_col_name_copy_calls(), 0);
                assert_eq!(budget.schema_col_name_copied_bytes(), 0);
                assert_eq!(budget.arrow_schema_export_calls(), 0);
                assert_eq!(budget.arrow_chunk_export_calls(), 0);
                assert_eq!(budget.used_bytes(), 983_040);
                drop(held);
                assert_eq!(budget.used_bytes(), 0);
                drop(verified);
                assert_eq!(prep_budget.used_bytes(), 0);
            }
        }

        // --- Part 1C: Raised budget (16 MiB) direct introspection preserves exact 2 MiB name ---
        {
            let engine = Engine::open(EngineConfig::default()).unwrap();
            let raw = engine.open_raw_connection().unwrap();
            let cls = classify_sql(&sql_2m_col);

            // (3a) Direct `introspect_prepared_schemas`
            {
                let budget = Arc::new(MemoryBudget::new(16 * 1024 * 1024));
                let info =
                    introspect_prepared_schemas(&raw, &sql_2m_col, &cls, false, &budget).unwrap();
                assert_eq!(info.dataset_schema.fields().len(), 1);
                assert_eq!(info.dataset_schema.field(0).name(), &long_col_name);
                assert_eq!(budget.schema_col_name_copy_calls(), 1);
                assert_eq!(budget.schema_col_name_copied_bytes(), 2_097_153);
                assert_eq!(budget.arrow_schema_export_calls(), 1);
                assert!(budget.used_bytes() >= 2_097_152);
                drop(info);
                assert_eq!(budget.used_bytes(), 0);
            }

            // (3b) Direct `VerifiedPreparedStmt::introspect_schemas`
            {
                let budget = Arc::new(MemoryBudget::new(16 * 1024 * 1024));
                let verified =
                    prepare_and_verify_readonly(&raw, &sql_2m_col, &cls, None, &budget).unwrap();
                let info = verified.introspect_schemas(&budget).unwrap();
                assert_eq!(info.dataset_schema.fields().len(), 1);
                assert_eq!(info.dataset_schema.field(0).name(), &long_col_name);
                assert_eq!(budget.schema_col_name_copy_calls(), 1);
                assert_eq!(budget.schema_col_name_copied_bytes(), 2_097_153);
                assert_eq!(budget.arrow_schema_export_calls(), 1);
                assert!(budget.used_bytes() >= 2_097_152);
                drop(info);
                drop(verified);
                assert_eq!(budget.used_bytes(), 0);
            }
        }

        // --- Part 1D: Idle 1 MiB short 135k column name passes full Flight flow (admin & viewer) ---
        for (role_label, role) in [("admin", "admin"), ("readonly", "readonly")] {
            let mut cfg = EngineConfig::default();
            cfg.max_exec_memory_bytes = 1_048_576;
            let engine = Arc::new(Engine::open(cfg).unwrap());
            let ms = MetricsState::new();
            let gate = Arc::new(QueryGate::new(8, tokio_util::sync::CancellationToken::new()));
            let executor = Executor::new(engine.clone(), gate, ms.metrics.clone(), None, None);
            let txns = TransactionManager::new(60, ms.metrics.clone());
            let write_execs = WriteExecRegistry::new();
            let signer = TicketSigner::new(b"secret-key-32-bytes-long-xxxxxxx".to_vec(), None);
            let auth = AuthResult {
                username: role_label.into(),
                role: role.into(),
            };

            let mut fi_req = Request::new(FlightDescriptor::default());
            fi_req.extensions_mut().insert(auth.clone());
            let fi = get_flight_info_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                CommandStatementQuery {
                    query: sql_135k_col.clone(),
                    transaction_id: None,
                },
                fi_req,
            )
            .await
            .unwrap()
            .into_inner();
            assert_eq!(engine.memory_budget.schema_col_name_copy_calls(), 1);
            assert_eq!(engine.memory_budget.schema_col_name_copied_bytes(), 135_001);

            let any = arrow_flight::sql::Any::decode(
                fi.endpoint[0].ticket.as_ref().unwrap().ticket.clone(),
            )
            .unwrap();
            let stmt_ticket: TicketStatementQuery = any.unpack().unwrap().unwrap();
            let mut dg_req = Request::new(Ticket::default());
            dg_req.extensions_mut().insert(auth);
            let mut stream = do_get_statement(
                &executor,
                &txns,
                &write_execs,
                &signer,
                stmt_ticket,
                dg_req,
            )
            .await
            .unwrap()
            .into_inner();
            let mut frames = Vec::new();
            while let Some(item) = stream.next().await {
                frames.push(item.unwrap());
            }
            drop(stream);
            let batches = flight_data_to_batches(&frames).unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].schema().field(0).name(), &col_135k);
            let col0 = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(col0.len(), 1);
            assert_eq!(col0.value(0), 1);
            assert_eq!(engine.memory_budget.schema_col_name_copy_calls(), 2);
            assert_eq!(engine.memory_budget.schema_col_name_copied_bytes(), 270_002);
            assert_eq!(engine.memory_budget.used_bytes(), 0);
        }

        // --- Part 2A (R21-P2-01): Direct raw-byte tests on `flight_bound_projjson_schema_meta` ---
        // For `{"k":"<payload>"}` inside `FlightYyjsonStrPoolSim`:
        //   "crs_type"(8)+1 + "projjson"(8)+1 + "k"(1)+1 = 20 B used out of 240 B payload in Chunk 1
        //   (256 B total, 16 B header) -> rem = 220 B before `<payload>`.
        //   decoded_len == 215 -> rem = 4 B > 3 B -> trailing "crs" fits -> str_pool == 256 B.
        //   decoded_len == 216 -> rem = 3 B <= 3 B -> trailing "crs" allocates Chunk 2 (512 B)
        //   -> str_pool == 768 B! Every single byte of decoded UTF-8 length is pinned to +-1 B.
        let scan_raw = |raw: &[u8]| -> Result<(u64, u64, u64), i32> {
            let mut str_pool = 0u64;
            let mut peak = 0u64;
            let mut res = 0u64;
            let rc = unsafe {
                flight_duckdb_test_bound_projjson_raw(
                    raw.as_ptr() as *const c_char,
                    raw.len() as u64,
                    &mut str_pool,
                    &mut peak,
                    &mut res,
                )
            };
            if rc == 0 {
                Ok((str_pool, peak, res))
            } else {
                Err(rc)
            }
        };

        let make_raw_json = |payload: &str| format!("{{\"k\":\"{payload}\"}}");

        // All 8 RFC 8259 short escapes (each 2 raw bytes -> 1 decoded byte)
        let all_short_escapes = r#"\"\\\/\b\f\n\r\t"#;
        let (sp_short_fit, _, _) =
            scan_raw(make_raw_json(&format!("{}{}", "x".repeat(207), all_short_escapes)).as_bytes())
                .expect("all 8 short escapes (215 decoded) must succeed");
        let (sp_short_ovf, _, _) =
            scan_raw(make_raw_json(&format!("{}{}", "x".repeat(208), all_short_escapes)).as_bytes())
                .expect("all 8 short escapes (216 decoded) must succeed");
        assert_eq!(sp_short_fit, 256, "8 short escapes must decode to 8 B (215 -> 256)");
        assert_eq!(sp_short_ovf, 768, "8 short escapes + 208 'x' must decode to 216 -> 768");

        // BMP 1-byte vs 2-byte boundary (U+007F -> 1 B, U+0080 -> 2 B; upper & lower hex)
        for (lbl, pad, esc, expected_pool) in [
            ("U+007F_upper_fit", 214usize, r"\u007F", 256u64),
            ("U+007f_lower_fit", 214, r"\u007f", 256),
            ("U+007F_ovf", 215, r"\u007F", 768),
            ("U+0080_2B_ovf", 214, r"\u0080", 768),
            ("U+0080_2B_fit", 213, r"\u0080", 256),
            // BMP 2-byte vs 3-byte boundary (U+07FF -> 2 B, U+0800 -> 3 B, U+FFFF -> 3 B)
            ("U+07FF_upper_fit", 213, r"\u07FF", 256),
            ("U+07ff_lower_fit", 213, r"\u07ff", 256),
            ("U+0800_3B_ovf", 213, r"\u0800", 768),
            ("U+0800_3B_fit", 212, r"\u0800", 256),
            ("U+FfFf_3B_fit", 212, r"\uFfFf", 256),
            ("U+FfFf_3B_ovf", 213, r"\uFfFf", 768),
            // Surrogate pairs (4 UTF-8 bytes!)
            ("U+1F600_4B_fit", 211, r"\uD83D\uDE00", 256),
            ("U+1F600_4B_ovf", 212, r"\uD83D\uDE00", 768),
            ("U+10000_lower_4B_fit", 211, r"\ud800\udc00", 256),
            ("U+10FFFF_max_4B_ovf", 212, r"\uDBFF\uDFFF", 768),
        ] {
            let raw = make_raw_json(&format!("{}{}", "x".repeat(pad), esc));
            let (sp, peak, res) = scan_raw(raw.as_bytes())
                .unwrap_or_else(|rc| panic!("{lbl} unexpectedly failed with rc={rc}"));
            assert_eq!(sp, expected_pool, "{lbl}: str_pool mismatch (peak={peak}, res={res})");
            assert!(peak > sp && res > 0, "{lbl}: peak={peak}, res={res}");
        }

        // Malformed / fail-closed rejection branches (every one MUST return -1)
        let bad_cases: &[(&str, &[u8])] = &[
            ("lone_high_end", br#"{"k":"\uD83D"}"#),
            ("lone_high_ascii", br#"{"k":"\uD83Da"}"#),
            ("lone_high_short_esc", br#"{"k":"\uD83D\n"}"#),
            ("high_followed_by_bmp", br#"{"k":"\uD83D\u0041"}"#),
            ("high_followed_by_high", br#"{"k":"\uD83D\uDBFF"}"#),
            ("high_followed_by_e000", br#"{"k":"\uD83D\uE000"}"#),
            ("lone_low_dc00", br#"{"k":"\uDC00"}"#),
            ("lone_low_dfff", br#"{"k":"\uDFFF"}"#),
            ("bad_hex_digit", br#"{"k":"\u00G0"}"#),
            ("truncated_u_2hex", br#"{"k":"\u12"}"#),
            ("truncated_low_surrogate", br#"{"k":"\uD83D\uDC"}"#),
            ("invalid_short_escape", br#"{"k":"\q"}"#),
            ("raw_ctrl_0x01", b"{\"k\":\"\x01\"}"),
            ("raw_ctrl_lf", b"{\"k\":\"\n\"}"),
            ("unclosed_string", br#"{"k":"abc"#),
            ("trailing_backslash", br#"{"k":"abc\"#),
        ];
        for (lbl, raw) in bad_cases {
            let res = scan_raw(raw);
            assert_eq!(
                res,
                Err(-1),
                "malformed raw PROJJSON case '{lbl}' must fail closed (-1), got {res:?}"
            );
        }
        // Null pointer with non-zero length must fail closed (-1)
        {
            let mut sp = 0u64;
            let mut pk = 0u64;
            let mut rs = 0u64;
            let rc = unsafe {
                flight_duckdb_test_bound_projjson_raw(std::ptr::null(), 4, &mut sp, &mut pk, &mut rs)
            };
            assert_eq!(rc, -1, "null data with len>0 must fail closed");
        }

        // --- Part 2B (R21-P2-01): Live DuckDB end-to-end `\u0001` (stays escaped post-TryIdentify!) ---
        {
            let engine = Engine::open(EngineConfig::default()).unwrap();
            let raw = engine.open_raw_connection().unwrap();
            let expected_ctrl = "\u{0001}".repeat(255);
            let sql_u0001_fit = "SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, '{\"type\":\"GeographicCRS\",\"name\":\"R19Local\",\"extras\":[' || repeat('\"' || repeat('\\u0001', 255) || '\",', 129) || '\"' || repeat('\\u0001', 255) || '\"],\"remarks\":\"' || repeat('x', 65515) || '\"}') AS g";
            let sql_u0001_ovf = "SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, '{\"type\":\"GeographicCRS\",\"name\":\"R19Local\",\"extras\":[' || repeat('\"' || repeat('\\u0001', 255) || '\",', 129) || '\"' || repeat('\\u0001', 255) || '\"],\"remarks\":\"' || repeat('x', 65516) || '\"}') AS g";

            let verify_u0001 = |schema: &Schema, expected_remarks_len: usize, tag: &str| {
                assert_eq!(schema.fields().len(), 1, "{tag}");
                let field = schema.field(0);
                assert_eq!(field.name(), "g", "{tag}");
                assert_eq!(
                    field.metadata().get("ARROW:extension:name").map(|s| s.as_str()),
                    Some("geoarrow.wkb"),
                    "{tag}"
                );
                let ext_meta = field
                    .metadata()
                    .get("ARROW:extension:metadata")
                    .expect("missing ARROW:extension:metadata");
                let parsed: serde_json::Value = serde_json::from_str(ext_meta).unwrap();
                assert_eq!(parsed["crs_type"].as_str(), Some("projjson"), "{tag}");
                assert_eq!(parsed["crs"]["name"].as_str(), Some("R19Local"), "{tag}");
                let extras = parsed["crs"]["extras"].as_array().unwrap();
                assert_eq!(extras.len(), 130, "{tag}");
                for (idx, item) in extras.iter().enumerate() {
                    assert_eq!(item.as_str(), Some(expected_ctrl.as_str()), "{tag} extras[{idx}]");
                }
                let remarks = parsed["crs"]["remarks"].as_str().unwrap();
                assert_eq!(remarks.len(), expected_remarks_len, "{tag}");
                assert!(remarks.bytes().all(|b| b == b'x'), "{tag}");
            };

            let b_fit = Arc::new(MemoryBudget::new(4 * 1024 * 1024));
            let info_fit = introspect_prepared_schemas(
                &raw,
                sql_u0001_fit,
                &classify_sql(sql_u0001_fit),
                false,
                &b_fit,
            )
            .unwrap();
            let peak_fit = b_fit.peak_used_bytes();
            verify_u0001(info_fit.dataset_schema.as_ref(), 65_515, "R22_U0001_FIT");
            drop(info_fit);
            assert_eq!(b_fit.used_bytes(), 0);

            let b_ovf = Arc::new(MemoryBudget::new(4 * 1024 * 1024));
            let info_ovf = introspect_prepared_schemas(
                &raw,
                sql_u0001_ovf,
                &classify_sql(sql_u0001_ovf),
                false,
                &b_ovf,
            )
            .unwrap();
            let peak_ovf = b_ovf.peak_used_bytes();
            verify_u0001(info_ovf.dataset_schema.as_ref(), 65_516, "R22_U0001_OVF");
            drop(info_ovf);
            assert_eq!(b_ovf.used_bytes(), 0);

            let jump = peak_ovf.saturating_sub(peak_fit);
            assert!(
                jump >= 131_072 && jump <= 131_100,
                "live \\u0001 must decode 6-byte \\u0001 to 1 B and hit exact +131,072 B jump from 65,515 -> 65,516, got peak_fit={peak_fit}, peak_ovf={peak_ovf}, jump={jump}"
            );
        }
    }
}

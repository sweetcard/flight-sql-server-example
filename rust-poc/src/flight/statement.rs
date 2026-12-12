use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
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
    Action, FlightDescriptor, FlightEndpoint, FlightInfo, IpcMessage, SchemaAsIpc, Ticket,
};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::Schema;
use dashmap::DashMap;
use futures::{stream, TryStreamExt};
use prost::Message;
use tokio::sync::Notify;
use tonic::{Request, Response, Status};

use crate::engine::classify::classify_sql;
use crate::engine::executor::{parse_grpc_timeout, ConnTarget, Executor};
use crate::engine::params::estimate_expanded_param_bytes;
use crate::engine::spool::{MemoryBudget, MemoryReservation};
use crate::error::FlightSqlError;
use crate::flight::metadata::DoGetStream;
use crate::flight::ticket::{HandleKind, SignedHandlePayload, TicketSigner};
use crate::flight::transaction::TransactionManager;
use crate::middleware::auth::AuthResult;
use crate::middleware::metrics::ServerMetrics;
use crate::run_mode::RunMode;

const MAX_PREPARED_STATEMENTS: usize = 10_000;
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

/// RAII guard for coalescing concurrent cross-pod rebuilds of the same prepared handle ID (FA-P1-05).
struct RebuildLeaderGuard {
    map: Arc<DashMap<[u8; 16], Arc<Notify>>>,
    id: [u8; 16],
    notify: Arc<Notify>,
}

impl Drop for RebuildLeaderGuard {
    fn drop(&mut self) {
        self.map.remove(&self.id);
        self.notify.notify_waiters();
    }
}

/// Estimate metadata footprint (SQL text + Arrow schema fields + struct overhead) charged to
/// `MemoryBudget` for each cached `PreparedEntry` (FA-P1-05).
fn estimate_prepared_meta_bytes(sql: &str, schema: &Schema) -> usize {
    let field_bytes: usize = schema
        .fields()
        .iter()
        .map(|f| f.name().len().saturating_add(64))
        .sum();
    sql.len().saturating_add(field_bytes).saturating_add(256)
}

pub struct PreparedEntry {
    pub sql: String,
    pub dataset_schema: Arc<Schema>,
    pub has_params: bool,
    pub is_write: bool,
    pub bound_params: Option<Arc<Vec<RecordBatch>>>,
    /// RAII memory reservation for bound parameter batches against global `MemoryBudget` (FA-P1-04).
    pub param_reservation: Option<MemoryReservation>,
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
/// - coalesced concurrent cross-pod rebuild per handle ID (FA-P1-05),
/// - shard-atomic conditional TTL eviction preventing concurrent rebind eviction races (FA-P2-10).
pub struct PreparedStore {
    entries: DashMap<[u8; 16], PreparedEntry>,
    reserved_slots: Arc<AtomicUsize>,
    in_flight_rebuilds: Arc<DashMap<[u8; 16], Arc<Notify>>>,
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

    /// Coordinate concurrent cross-pod rebuilds for the same `id` so only ONE caller runs
    /// `prepare_statement` + consumes a slot while followers wait for the leader (FA-P1-05).
    fn begin_or_wait_rebuild(&self, id: [u8; 16]) -> Result<RebuildLeaderGuard, Arc<Notify>> {
        use dashmap::mapref::entry::Entry;
        match self.in_flight_rebuilds.entry(id) {
            Entry::Occupied(o) => Err(o.get().clone()),
            Entry::Vacant(v) => {
                let notify = Arc::new(Notify::new());
                v.insert(notify.clone());
                Ok(RebuildLeaderGuard {
                    map: self.in_flight_rebuilds.clone(),
                    id,
                    notify,
                })
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteExecState {
    Pending,
    Claimed,
}

struct WriteExecRecord {
    state: WriteExecState,
    owner_sub: String,
    owner_role: String,
    created_at: Instant,
}

/// At-most-once execution registry for write-capable Flight SQL query tickets (closes FA-P1-14).
/// Every write `GetFlightInfo` registers a unique 128-bit `exec_id` in `Pending` state; `DoGet`
/// atomically transitions `Pending -> Claimed` BEFORE executing any side effect, rejecting all
/// replays (both on the origin pod and on any other replica via `origin_pod_id` mismatch).
pub struct WriteExecRegistry {
    records: DashMap<[u8; 16], WriteExecRecord>,
    max_entries: usize,
    ttl: Duration,
}

impl WriteExecRegistry {
    pub fn new() -> Self {
        Self {
            records: DashMap::new(),
            max_entries: MAX_WRITE_EXEC_RECORDS,
            ttl: Duration::from_secs(WRITE_EXEC_TTL_SECS),
        }
    }

    pub fn register_pending(
        &self,
        exec_id: [u8; 16],
        owner_sub: &str,
        owner_role: &str,
    ) -> Result<(), Status> {
        if self.records.len() >= self.max_entries {
            self.cleanup_expired();
            if self.records.len() >= self.max_entries {
                return Err(Status::resource_exhausted(
                    "Too many pending write query tickets; retry later",
                ));
            }
        }
        self.records.insert(
            exec_id,
            WriteExecRecord {
                state: WriteExecState::Pending,
                owner_sub: owner_sub.to_string(),
                owner_role: owner_role.to_string(),
                created_at: Instant::now(),
            },
        );
        Ok(())
    }

    /// Atomically claim a one-shot write execution ID (`Pending -> Claimed`).
    /// Rejects replays (`Claimed`), expired records, unknown IDs, or caller mismatches!
    pub fn claim_once(
        &self,
        exec_id: &[u8; 16],
        req_sub: &str,
        req_role: &str,
    ) -> Result<(), Status> {
        let mut entry = self.records.get_mut(exec_id).ok_or_else(|| {
            Status::failed_precondition(
                "Write query ticket is unknown, expired, or originated on another replica; replay rejected",
            )
        })?;
        if entry.owner_sub != req_sub || entry.owner_role != req_role {
            return Err(Status::permission_denied(
                "Write query ticket does not belong to current authenticated caller",
            ));
        }
        if Instant::now().duration_since(entry.created_at) >= self.ttl {
            return Err(Status::failed_precondition(
                "Write query ticket has expired; replay rejected",
            ));
        }
        if entry.state == WriteExecState::Claimed {
            return Err(Status::failed_precondition(
                "Write query ticket has already been executed; replay rejected",
            ));
        }
        entry.state = WriteExecState::Claimed;
        Ok(())
    }

    pub fn cleanup_expired(&self) -> usize {
        let now = Instant::now();
        let candidates: Vec<[u8; 16]> = self
            .records
            .iter()
            .filter(|e| now.duration_since(e.value().created_at) >= self.ttl)
            .map(|e| *e.key())
            .collect();
        let mut removed = 0usize;
        for id in candidates {
            let check_now = Instant::now();
            if self
                .records
                .remove_if(&id, |_, rec| check_now.duration_since(rec.created_at) >= self.ttl)
                .is_some()
            {
                removed += 1;
            }
        }
        removed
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

fn encode_result_stream(
    schema: Arc<Schema>,
    batch_stream: std::pin::Pin<
        Box<dyn futures::Stream<Item = Result<RecordBatch, Status>> + Send>,
    >,
) -> DoGetStream {
    let flight_stream = batch_stream.map_err(|st| FlightError::Tonic(Box::new(st)));
    let encoder = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(flight_stream)
        .map_err(Status::from);
    Box::pin(encoder)
}

/// Encode pre-collected spooled batches while keeping their global `MemoryReservation` alive
/// until the gRPC response stream completes or drops (FA-P1-04).
fn encode_vec_batches_reserved(
    schema: Arc<Schema>,
    batches: Vec<RecordBatch>,
    reservation: MemoryReservation,
) -> DoGetStream {
    let s = stream::unfold(
        (batches.into_iter(), Some(reservation)),
        |(mut iter, res)| async move {
            match iter.next() {
                Some(b) => Some((Ok(b), (iter, res))),
                None => {
                    drop(res);
                    None
                }
            }
        },
    );
    let encoder = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(s)
        .map_err(Status::from);
    Box::pin(encoder)
}

/// Decode inbound parameter batches while enforcing batch count, row count, cell count, per-RPC
/// weighted expansion byte cap, AND global `MemoryBudget` reservation incrementally (FA-P1-04).
async fn collect_flight_data_batches(
    request: Request<PeekableFlightDataStream>,
    memory_budget: Arc<MemoryBudget>,
) -> Result<(Vec<RecordBatch>, MemoryReservation), Status> {
    let stream = request.into_inner();
    let mut decoder = FlightRecordBatchStream::new_from_flight_data(
        stream.map_err(|e| FlightError::Tonic(Box::new(e))),
    );
    let mut batches = Vec::new();
    let mut total_bytes: usize = 0;
    let mut total_rows: usize = 0;
    let mut total_cells: usize = 0;
    let mut reservation = MemoryReservation::empty(memory_budget);

    while let Some(batch) = decoder
        .try_next()
        .await
        .map_err(|e| Status::internal(format!("Decode parameter batch: {e}")))?
    {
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
        let weighted_bytes = estimate_expanded_param_bytes(&batch);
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
    Ok((batches, reservation))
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

    let is_write = classify_sql(&query.query).is_write;
    let exec_id = if is_write {
        let eid = *uuid::Uuid::new_v4().as_bytes();
        write_execs.register_pending(eid, &sub, &role)?;
        Some(eid)
    } else {
        None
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

    let flight_info = FlightInfo::new()
        .try_with_schema(&prep.dataset_schema)
        .map_err(|e| Status::internal(e.to_string()))?
        .with_descriptor(request.into_inner())
        .with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(buf)));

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

    // FA-P1-14: Enforce at-most-once execution for ALL write-capable query tickets!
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

    // Serve from bounded spool if prepared query was unpreparable (e.g. PIVOT)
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
            )));
        }
    }

    let (schema, batch_stream) = executor
        .execute_stream(&sql, target, &[], &req_role, client_timeout)
        .await?;

    Ok(Response::new(encode_result_stream(schema, batch_stream)))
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
        .execute_update(&ticket.query, target, &[], role, client_timeout)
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

    let final_meta_bytes = estimate_prepared_meta_bytes(&query.query, &prep.dataset_schema);
    if final_meta_bytes > meta_reservation.bytes() {
        meta_reservation
            .reserve_more(final_meta_bytes - meta_reservation.bytes())
            .map_err(Status::resource_exhausted)?;
    }

    let id = *uuid::Uuid::new_v4().as_bytes();
    let has_params = !prep.parameter_schema.fields().is_empty();
    let is_write = classify_sql(&query.query).is_write;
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

    let dataset_schema_bytes = schema_to_ipc_bytes(&prep.dataset_schema)?;
    let parameter_schema_bytes = schema_to_ipc_bytes(&prep.parameter_schema)?;

    prepared_store.insert_reserved(
        id,
        PreparedEntry {
            sql: query.query,
            dataset_schema: prep.dataset_schema,
            has_params,
            is_write,
            bound_params: None,
            param_reservation: None,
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

    let (batches, param_res) =
        collect_flight_data_batches(request, executor.engine.memory_budget.clone()).await?;
    do_put_prepared_statement_query_inner(
        executor,
        txns,
        prepared_store,
        signer,
        payload,
        batches,
        param_res,
        &req_sub,
        &req_role,
        client_timeout,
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
    batches: Vec<RecordBatch>,
    param_res: MemoryReservation,
    req_sub: &str,
    req_role: &str,
    client_timeout: Option<Duration>,
    is_grpc_java: bool,
) -> Result<DoPutPreparedStatementResult, Status> {
    let batches_arc = Arc::new(batches);
    // FA-P1-02: Globally unique 128-bit binding generation ID per DoPut!
    let new_bind_id = *uuid::Uuid::new_v4().as_bytes();
    let sql_for_resign: String;
    let txn_for_resign: Option<Vec<u8>>;
    let is_write_for_resign: bool;

    if let Some(mut entry) = prepared_store.get_mut(&payload.id) {
        if entry.owner_sub != req_sub || entry.owner_role != req_role {
            return Err(Status::permission_denied(
                "Prepared statement does not belong to current caller",
            ));
        }
        // FA-P1-02: If a handle originated on another pod and is a stateless-H0 client (`grpc-java`),
        // reject splitting parameter state across replicas so H0 can NEVER silently read stale params!
        if is_grpc_java && payload.origin_pod_id != signer.pod_id() {
            return Err(Status::unavailable(
                "JDBC prepared statement moved across replicas; please recreate and re-bind on current replica",
            ));
        }
        entry.bound_params = Some(batches_arc);
        entry.param_reservation = Some(param_res);
        entry.has_params = true;
        entry.bind_id = Some(new_bind_id);
        sql_for_resign = entry.sql.clone();
        txn_for_resign = entry.transaction_id.clone();
        is_write_for_resign = entry.is_write;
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
    } else if executor.engine.config.run_mode == RunMode::MultiInstance
        && payload.txn_id.is_none()
    {
        // FA-P1-02: JDBC (`grpc-java`) ignores the returned handle from DoPut and keeps H0
        // (`origin_pod_id = Pod A`). Never allow silent cross-pod rebuild for `grpc-java` because
        // Pod A might still hold stale bindings under H0!
        if is_grpc_java {
            return Err(Status::unavailable(
                "JDBC prepared statement moved across replicas; please recreate and re-bind on current replica",
            ));
        }

        // FA-P1-05: Atomically reserve slot & metadata memory BEFORE async prepare!
        let slot_guard = prepared_store.try_reserve_slot()?;
        let sql = payload
            .decode_sql()
            .map_err(Status::from)?
            .ok_or_else(|| Status::not_found("Prepared statement not found on this replica"))?;
        let mut meta_reservation = prepared_store
            .memory_budget
            .try_reserve(sql.len().saturating_add(256))
            .map_err(Status::resource_exhausted)?;
        let target = resolve_target(txns, None, req_sub, req_role)?;
        let prep = executor
            .prepare_statement(&sql, target, req_sub, req_role, client_timeout)
            .await?;
        let final_meta_bytes = estimate_prepared_meta_bytes(&sql, &prep.dataset_schema);
        if final_meta_bytes > meta_reservation.bytes() {
            meta_reservation
                .reserve_more(final_meta_bytes - meta_reservation.bytes())
                .map_err(Status::resource_exhausted)?;
        }
        is_write_for_resign = payload.is_write || classify_sql(&sql).is_write;
        sql_for_resign = sql.clone();
        txn_for_resign = None;
        prepared_store.insert_reserved(
            payload.id,
            PreparedEntry {
                sql,
                dataset_schema: prep.dataset_schema,
                has_params: true,
                is_write: is_write_for_resign,
                bound_params: Some(batches_arc),
                param_reservation: Some(param_res),
                meta_reservation,
                bind_id: Some(new_bind_id),
                transaction_id: None,
                spooled_key: None,
                owner_sub: req_sub.to_string(),
                owner_role: req_role.to_string(),
                last_used: Instant::now(),
            },
            slot_guard,
        );
    } else {
        return Err(Status::not_found("Prepared statement not found or expired"));
    }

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

    // Resolve entry (with coalesced, slot+memory-bounded cross-pod rebuild on miss, FA-P1-05)
    // and capture exact binding generation under the entry lock (FA-P1-02)!
    let (schema, sql_for_ticket, txn_for_ticket, spooled_for_ticket, pinned_bind_id, has_params, is_write) = loop {
        if let Some(entry) = prepared_store.get_mut(&payload.id) {
            if entry.owner_sub != req_sub || entry.owner_role != req_role {
                return Err(Status::permission_denied(
                    "Prepared statement does not belong to current caller",
                ));
            }
            // FA-P1-02: Verify handle origin and binding generation before minting DoGet ticket!
            if payload.bind_id.is_some() {
                if payload.origin_pod_id != signer.pod_id() || entry.bind_id != payload.bind_id {
                    return Err(Status::unavailable(
                        "Prepared statement parameters were rebound or moved across replicas; please re-bind and retry",
                    ));
                }
            } else if (entry.bind_id.is_some() || payload.has_params)
                && payload.origin_pod_id != signer.pod_id()
            {
                // JDBC H0 (`bind_id == None`) with parameters MUST stay pinned to its origin pod!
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
                entry.is_write,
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

        // FA-P1-05: Coalesce concurrent cross-pod rebuilds for the same handle ID!
        match prepared_store.begin_or_wait_rebuild(payload.id) {
            Err(notify) => {
                notify.notified().await;
                continue;
            }
            Ok(_leader_guard) => {
                // Double-check after becoming leader
                if prepared_store.get_mut(&payload.id).is_some() {
                    continue;
                }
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
                let target = resolve_target(txns, None, &req_sub, &req_role)?;
                let prep = executor
                    .prepare_statement(&sql, target, &req_sub, &req_role, client_timeout)
                    .await?;
                let final_meta_bytes = estimate_prepared_meta_bytes(&sql, &prep.dataset_schema);
                if final_meta_bytes > meta_reservation.bytes() {
                    meta_reservation
                        .reserve_more(final_meta_bytes - meta_reservation.bytes())
                        .map_err(Status::resource_exhausted)?;
                }
                let schema = prep.dataset_schema.clone();
                let is_write = payload.is_write || classify_sql(&sql).is_write;
                let spooled_key = prep.spooled_key.clone();
                prepared_store.insert_reserved(
                    payload.id,
                    PreparedEntry {
                        sql: sql.clone(),
                        dataset_schema: prep.dataset_schema,
                        has_params: false,
                        is_write,
                        bound_params: None,
                        param_reservation: None,
                        meta_reservation,
                        bind_id: None,
                        transaction_id: None,
                        spooled_key: prep.spooled_key,
                        owner_sub: req_sub.clone(),
                        owner_role: req_role.clone(),
                        last_used: Instant::now(),
                    },
                    slot_guard,
                );
                break (schema, sql, None, spooled_key, None, false, is_write);
            }
        }
    };

    // FA-P1-14: Register one-shot execution ID for write-capable prepared queries
    let exec_id = if is_write {
        let eid = *uuid::Uuid::new_v4().as_bytes();
        write_execs.register_pending(eid, &req_sub, &req_role)?;
        Some(eid)
    } else {
        None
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

    let flight_info = FlightInfo::new()
        .try_with_schema(&schema)
        .map_err(|e| Status::internal(e.to_string()))?
        .with_descriptor(request.into_inner())
        .with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(buf)));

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

    // FA-P1-02: Stateful/parameterized or write tickets MUST execute on the exact origin pod
    // that minted them (prevents cross-pod stale parameter reads even when both pods have entries)!
    if (payload.has_params || payload.bind_id.is_some() || payload.is_write)
        && payload.origin_pod_id != signer.pod_id()
    {
        return Err(Status::unavailable(
            "Stateful or write prepared query ticket routed to different replica; please re-bind/retry",
        ));
    }

    let (sql, params_arc, txn_id, spooled_key, entry_is_write) =
        if let Some(mut entry) = prepared_store.get_mut(&payload.id) {
            if entry.owner_sub != req_sub || entry.owner_role != req_role {
                return Err(Status::permission_denied(
                    "Prepared statement does not belong to current caller",
                ));
            }
            // FA-P1-02: STRICT binding-generation equality check!
            // Because `GetFlightInfoPreparedStatement` always mints a DoGet ticket pinning `entry.bind_id`
            // (even for JDBC `H0`!), ANY subsequent `DoPut(B)` changes `entry.bind_id` to `B != A`,
            // causing stale `ticket_A` to fail closed with `FAILED_PRECONDITION` instead of reading `B`!
            if entry.bind_id != payload.bind_id {
                return Err(Status::failed_precondition(
                    "Prepared statement parameters changed after GetFlightInfo; stale query ticket rejected",
                ));
            }
            (
                entry.sql.clone(),
                entry.bound_params.clone(),
                entry.transaction_id.clone(),
                entry.spooled_key.take(),
                entry.is_write,
            )
        } else if executor.engine.config.run_mode == RunMode::MultiInstance
            && payload.txn_id.is_none()
        {
            if payload.has_params || payload.bind_id.is_some() {
                return Err(Status::unavailable(
                    "Parameterized prepared statement moved across replicas; please re-bind and retry",
                ));
            }
            let sql = payload
                .decode_sql()
                .map_err(Status::from)?
                .ok_or_else(|| Status::not_found("Prepared statement not found on this replica"))?;
            let is_write = payload.is_write || classify_sql(&sql).is_write;
            (sql, None, None, None, is_write)
        } else {
            return Err(Status::not_found("Prepared statement not found or expired"));
        };

    // FA-P2-10: Verify transaction liveness BEFORE consuming spool or executing!
    let target = resolve_target(txns, txn_id.as_deref(), &req_sub, &req_role)?;

    // FA-P1-14: Enforce at-most-once execution for ALL write-capable prepared query tickets!
    let is_write = payload.is_write || entry_is_write || classify_sql(&sql).is_write;
    if is_write {
        if !payload.is_doget_ticket {
            return Err(Status::failed_precondition(
                "Write prepared query requires a one-shot DoGet ticket from GetFlightInfo",
            ));
        }
        let exec_id = payload.exec_id.ok_or_else(|| {
            Status::failed_precondition("Write prepared query ticket missing one-shot execution ID")
        })?;
        write_execs.claim_once(&exec_id, &req_sub, &req_role)?;
    }

    if let Some(ref sp_key) = spooled_key {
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
            )));
        }
    }

    let empty_slice: &[RecordBatch] = &[];
    let params_ref: &[RecordBatch] = params_arc
        .as_deref()
        .map(|v| v.as_slice())
        .unwrap_or(empty_slice);

    let (schema, batch_stream) = executor
        .execute_stream(&sql, target, params_ref, &req_role, client_timeout)
        .await?;

    Ok(Response::new(encode_result_stream(schema, batch_stream)))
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

    let (batches, _param_res) =
        collect_flight_data_batches(request, executor.engine.memory_budget.clone()).await?;

    let (sql, txn_id, stored_params_arc, inline_batches) =
        if let Some(entry) = prepared_store.get_mut(&payload.id) {
            if entry.owner_sub != req_sub || entry.owner_role != req_role {
                return Err(Status::permission_denied(
                    "Prepared statement does not belong to current caller",
                ));
            }
            if batches.is_empty() {
                // FA-P1-02: Enforce origin pod & binding generation on empty-batch param reuse!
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
                (
                    entry.sql.clone(),
                    entry.transaction_id.clone(),
                    entry.bound_params.clone(),
                    Vec::new(),
                )
            } else {
                (entry.sql.clone(), entry.transaction_id.clone(), None, batches)
            }
        } else if executor.engine.config.run_mode == RunMode::MultiInstance
            && payload.txn_id.is_none()
        {
            if batches.is_empty() && (payload.has_params || payload.bind_id.is_some()) {
                return Err(Status::unavailable(
                    "Parameterized prepared statement moved across replicas; please re-bind and retry",
                ));
            }
            let sql = payload
                .decode_sql()
                .map_err(Status::from)?
                .ok_or_else(|| Status::not_found("Prepared statement not found on this replica"))?;
            (sql, None, None, batches)
        } else {
            return Err(Status::not_found("Prepared statement not found or expired"));
        };

    let target = resolve_target(txns, txn_id.as_deref(), &req_sub, &req_role)?;
    let params_ref: &[RecordBatch] = match stored_params_arc.as_deref() {
        Some(v) => v.as_slice(),
        None => inline_batches.as_slice(),
    };

    executor
        .execute_update(&sql, target, params_ref, &req_role, client_timeout)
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
        do_put_prepared_statement_query_inner(
            executor,
            txns,
            prepared_store,
            signer,
            payload,
            vec![batch],
            res,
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
}

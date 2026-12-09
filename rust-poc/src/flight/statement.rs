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
use tonic::{Request, Response, Status};

use crate::engine::executor::{parse_grpc_timeout, ConnTarget, Executor};
use crate::error::FlightSqlError;
use crate::flight::metadata::DoGetStream;
use crate::flight::ticket::{HandleKind, SignedHandlePayload, TicketSigner};
use crate::flight::transaction::TransactionManager;
use crate::middleware::auth::AuthResult;
use crate::middleware::metrics::ServerMetrics;
use crate::run_mode::RunMode;

const MAX_PREPARED_STATEMENTS: usize = 10_000;
/// Maximum total memory for inbound bound parameter batches on a single RPC (P1-09).
const MAX_PARAM_BATCH_BYTES: usize = 64 * 1024 * 1024;
/// Global process-wide memory cap across ALL stored prepared-statement bound parameters (P1-09).
const MAX_TOTAL_PREPARED_PARAM_BYTES: usize = 256 * 1024 * 1024;

pub struct PreparedEntry {
    pub sql: String,
    pub dataset_schema: Arc<Schema>,
    pub bound_params: Option<Vec<RecordBatch>>,
    pub bound_param_bytes: usize,
    /// Unique 128-bit binding ID set on every `DoPutPreparedStatementQuery` (closes P1-08 forked rebind).
    pub bind_id: Option<[u8; 16]>,
    pub transaction_id: Option<Vec<u8>>,
    pub spooled_key: Option<Vec<u8>>,
    pub owner_sub: String,
    pub owner_role: String,
    pub last_used: Instant,
}

/// Manages server-local prepared statement state with TTL eviction (`last_used`)
/// and a process-wide atomic memory budget for bound parameters (P1-09).
pub struct PreparedStore {
    entries: DashMap<[u8; 16], PreparedEntry>,
    total_param_bytes: AtomicUsize,
    ttl_secs: u64,
    metrics: ServerMetrics,
}

impl PreparedStore {
    pub fn new(ttl_secs: u64, metrics: ServerMetrics) -> Self {
        Self {
            entries: DashMap::new(),
            total_param_bytes: AtomicUsize::new(0),
            ttl_secs: ttl_secs.max(1),
            metrics,
        }
    }

    pub fn ttl_secs(&self) -> u64 {
        self.ttl_secs
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Atomically reserve global bound-parameter memory (returns Err if process cap exceeded, P1-09).
    pub fn reserve_param_bytes(&self, add: usize, release: usize) -> Result<(), Status> {
        let mut cur = self.total_param_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(release).saturating_add(add);
            if next > MAX_TOTAL_PREPARED_PARAM_BYTES {
                return Err(Status::resource_exhausted(format!(
                    "Global prepared parameter memory limit ({MAX_TOTAL_PREPARED_PARAM_BYTES} bytes) exceeded"
                )));
            }
            match self.total_param_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    pub fn insert(&self, id: [u8; 16], entry: PreparedEntry) {
        if let Some(prev) = self.entries.insert(id, entry) {
            if prev.bound_param_bytes > 0 {
                self.total_param_bytes
                    .fetch_sub(prev.bound_param_bytes, Ordering::AcqRel);
            }
        } else {
            self.metrics.prepared_statements_active.inc();
        }
    }

    pub fn remove(&self, id: &[u8; 16]) -> Option<PreparedEntry> {
        let removed = self.entries.remove(id).map(|(_, v)| v);
        if let Some(ref entry) = removed {
            self.metrics.prepared_statements_active.dec();
            if entry.bound_param_bytes > 0 {
                self.total_param_bytes
                    .fetch_sub(entry.bound_param_bytes, Ordering::AcqRel);
            }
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

    pub fn cleanup_expired(&self) -> usize {
        let now = Instant::now();
        let expired: Vec<[u8; 16]> = self
            .entries
            .iter()
            .filter(|e| now.duration_since(e.value().last_used).as_secs() >= self.ttl_secs)
            .map(|e| *e.key())
            .collect();
        let mut removed = 0;
        for id in expired {
            if self.remove(&id).is_some() {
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

fn encode_vec_batches(schema: Arc<Schema>, batches: Vec<RecordBatch>) -> DoGetStream {
    let s = stream::iter(batches.into_iter().map(Ok));
    let encoder = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(s)
        .map_err(Status::from);
    Box::pin(encoder)
}

async fn collect_flight_data_batches(
    request: Request<PeekableFlightDataStream>,
) -> Result<Vec<RecordBatch>, Status> {
    let stream = request.into_inner();
    let mut decoder = FlightRecordBatchStream::new_from_flight_data(
        stream.map_err(|e| FlightError::Tonic(Box::new(e))),
    );
    let mut batches = Vec::new();
    let mut total_bytes: usize = 0;
    while let Some(batch) = decoder
        .try_next()
        .await
        .map_err(|e| Status::internal(format!("Decode parameter batch: {e}")))?
    {
        total_bytes = total_bytes.saturating_add(batch.get_array_memory_size().max(64));
        if total_bytes > MAX_PARAM_BATCH_BYTES {
            return Err(Status::resource_exhausted(format!(
                "Bound parameter payload exceeded limit ({MAX_PARAM_BATCH_BYTES} bytes)"
            )));
        }
        batches.push(batch);
    }
    Ok(batches)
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

    let handle_id = *uuid::Uuid::new_v4().as_bytes();
    let signed_handle = signer
        .sign_handle(
            handle_id,
            HandleKind::Statement,
            Some(&query.query),
            prep.spooled_key,
            txn_id,
            false,
            None,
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

    // Serve from bounded spool if prepared query was unpreparable (e.g. PIVOT)
    if let Some(ref sp_key) = payload.spool_key {
        if let Some((schema, batches)) = executor
            .engine
            .spool
            .take_authorized(sp_key, &req_sub, &req_role)
        {
            executor
                .metrics
                .spool_bytes
                .set(executor.engine.spool.total_bytes() as i64);
            return Ok(Response::new(encode_vec_batches(schema, batches)));
        }
    }

    let sql = payload
        .decode_sql()
        .map_err(Status::from)?
        .ok_or_else(|| Status::invalid_argument("Statement ticket missing SQL payload"))?;

    let target = resolve_target(txns, payload.txn_id.as_deref(), &req_sub, &req_role)?;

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
    if prepared_store.len() >= MAX_PREPARED_STATEMENTS {
        return Err(Status::from(FlightSqlError::ResourceExhausted(
            "Too many prepared statements".to_string(),
        )));
    }

    let (sub, role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let txn_id = query.transaction_id.as_ref().map(|b| b.to_vec());
    let target = resolve_target(txns, txn_id.as_deref(), &sub, &role)?;

    // ZERO side effects: DDL/COMMENT/COPY/DML return empty dataset_schema and NEVER execute here!
    let prep = executor
        .prepare_statement(&query.query, target, &sub, &role, client_timeout)
        .await?;

    let id = *uuid::Uuid::new_v4().as_bytes();
    let has_params = !prep.parameter_schema.fields().is_empty();
    let handle_max_lifetime = prepared_store.ttl_secs().max(86_400);
    let signed_handle = signer
        .sign_handle(
            id,
            HandleKind::Prepared,
            Some(&query.query),
            prep.spooled_key.clone(),
            txn_id.clone(),
            has_params,
            None,
            &sub,
            &role,
            handle_max_lifetime,
        )
        .map_err(Status::from)?;

    let dataset_schema_bytes = schema_to_ipc_bytes(&prep.dataset_schema)?;
    let parameter_schema_bytes = schema_to_ipc_bytes(&prep.parameter_schema)?;

    prepared_store.insert(
        id,
        PreparedEntry {
            sql: query.query,
            dataset_schema: prep.dataset_schema,
            bound_params: None,
            bound_param_bytes: 0,
            bind_id: None,
            transaction_id: txn_id,
            spooled_key: prep.spooled_key,
            owner_sub: sub,
            owner_role: role,
            last_used: Instant::now(),
        },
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

    let batches = collect_flight_data_batches(request).await?;
    let batch_bytes: usize = batches
        .iter()
        .map(|b| b.get_array_memory_size().max(64))
        .sum();
    // P1-08: Globally unique 128-bit binding ID prevents forked cross-pod rebind collisions!
    let new_bind_id = *uuid::Uuid::new_v4().as_bytes();
    let sql_for_resign: String;
    let txn_for_resign: Option<Vec<u8>>;

    if let Some(mut entry) = prepared_store.get_mut(&payload.id) {
        if entry.owner_sub != req_sub || entry.owner_role != req_role {
            return Err(Status::permission_denied(
                "Prepared statement does not belong to current caller",
            ));
        }
        prepared_store.reserve_param_bytes(batch_bytes, entry.bound_param_bytes)?;
        entry.bound_params = Some(batches);
        entry.bound_param_bytes = batch_bytes;
        entry.bind_id = Some(new_bind_id);
        sql_for_resign = entry.sql.clone();
        txn_for_resign = entry.transaction_id.clone();
        if let Some(sp_key) = entry.spooled_key.take() {
            let _ = executor
                .engine
                .spool
                .remove_authorized(&sp_key, &req_sub, &req_role);
            executor
                .metrics
                .spool_bytes
                .set(executor.engine.spool.total_bytes() as i64);
        }
        if is_grpc_java {
            return Ok(DoPutPreparedStatementResult {
                prepared_statement_handle: None,
            });
        }
        let handle_max_lifetime = prepared_store.ttl_secs().max(86_400);
        let updated_handle = signer
            .sign_handle(
                payload.id,
                HandleKind::Prepared,
                Some(&sql_for_resign),
                None,
                txn_for_resign,
                true,
                Some(new_bind_id),
                &req_sub,
                &req_role,
                handle_max_lifetime,
            )
            .map_err(Status::from)?;
        return Ok(DoPutPreparedStatementResult {
            prepared_statement_handle: Some(updated_handle.into()),
        });
    } else if executor.engine.config.run_mode == RunMode::MultiInstance
        && payload.txn_id.is_none()
    {
        if prepared_store.len() >= MAX_PREPARED_STATEMENTS {
            return Err(Status::from(FlightSqlError::ResourceExhausted(
                "Too many prepared statements".to_string(),
            )));
        }
        let sql = payload
            .decode_sql()
            .map_err(Status::from)?
            .ok_or_else(|| Status::not_found("Prepared statement not found on this replica"))?;
        let target = resolve_target(txns, None, &req_sub, &req_role)?;
        let prep = executor
            .prepare_statement(&sql, target, &req_sub, &req_role, client_timeout)
            .await?;
        prepared_store.reserve_param_bytes(batch_bytes, 0)?;
        sql_for_resign = sql.clone();
        prepared_store.insert(
            payload.id,
            PreparedEntry {
                sql,
                dataset_schema: prep.dataset_schema,
                bound_params: Some(batches),
                bound_param_bytes: batch_bytes,
                bind_id: Some(new_bind_id),
                transaction_id: None,
                spooled_key: None,
                owner_sub: req_sub.clone(),
                owner_role: req_role.clone(),
                last_used: Instant::now(),
            },
        );
        if is_grpc_java {
            return Ok(DoPutPreparedStatementResult {
                prepared_statement_handle: None,
            });
        }
        let handle_max_lifetime = prepared_store.ttl_secs().max(86_400);
        let updated_handle = signer
            .sign_handle(
                payload.id,
                HandleKind::Prepared,
                Some(&sql_for_resign),
                None,
                None,
                true,
                Some(new_bind_id),
                &req_sub,
                &req_role,
                handle_max_lifetime,
            )
            .map_err(Status::from)?;
        return Ok(DoPutPreparedStatementResult {
            prepared_statement_handle: Some(updated_handle.into()),
        });
    } else {
        return Err(Status::not_found("Prepared statement not found or expired"));
    }
}

pub async fn get_flight_info_prepared_statement(
    executor: &Executor,
    txns: &TransactionManager,
    prepared_store: &PreparedStore,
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

    let schema = if let Some(entry) = prepared_store.get_mut(&payload.id) {
        if entry.owner_sub != req_sub || entry.owner_role != req_role {
            return Err(Status::permission_denied(
                "Prepared statement does not belong to current caller",
            ));
        }
        // P1-08: Reject cross-pod/stale bound handle collisions via 128-bit `bind_id`.
        // Note: `payload.bind_id.is_none()` MUST remain allowed on the local binding pod for
        // Arrow Flight SQL JDBC 16.0.0 compatibility (JDBC 16 ignores DoPutPreparedStatementResult's
        // updated handle and reuses the original handle on the same pinned TCP connection; any other
        // replica without this local entry rejects via `payload.has_params` -> UNAVAILABLE).
        if payload.bind_id.is_some() && entry.bind_id != payload.bind_id {
            return Err(Status::unavailable(
                "Prepared statement parameters were rebound on another replica; please re-bind and retry",
            ));
        }
        entry.dataset_schema.clone()
    } else if executor.engine.config.run_mode == RunMode::MultiInstance
        && payload.txn_id.is_none()
    {
        if payload.has_params {
            return Err(Status::unavailable(
                "Parameterized prepared statement moved across replicas; please re-bind and retry",
            ));
        }
        let sql = payload
            .decode_sql()
            .map_err(Status::from)?
            .ok_or_else(|| Status::not_found("Prepared statement not found on this replica"))?;
        let target = resolve_target(txns, None, &req_sub, &req_role)?;
        let prep = executor
            .prepare_statement(&sql, target, &req_sub, &req_role, client_timeout)
            .await?;
        let schema = prep.dataset_schema.clone();
        prepared_store.insert(
            payload.id,
            PreparedEntry {
                sql,
                dataset_schema: prep.dataset_schema,
                bound_params: None,
                bound_param_bytes: 0,
                bind_id: payload.bind_id,
                transaction_id: None,
                spooled_key: prep.spooled_key,
                owner_sub: req_sub.clone(),
                owner_role: req_role.clone(),
                last_used: Instant::now(),
            },
        );
        schema
    } else {
        return Err(Status::not_found("Prepared statement not found or expired"));
    };

    let ticket_cmd = CommandPreparedStatementQuery {
        prepared_statement_handle: query.prepared_statement_handle,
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

    let (sql, params, txn_id, spooled_key) = if let Some(mut entry) =
        prepared_store.get_mut(&payload.id)
    {
        if entry.owner_sub != req_sub || entry.owner_role != req_role {
            return Err(Status::permission_denied(
                "Prepared statement does not belong to current caller",
            ));
        }
        // P1-08: Reject cross-pod/stale bound handle collisions via 128-bit `bind_id`.
        // Note: `payload.bind_id.is_none()` MUST remain allowed on the local binding pod for
        // Arrow Flight SQL JDBC 16.0.0 compatibility (JDBC 16 ignores DoPutPreparedStatementResult's
        // updated handle and reuses the original handle on the same pinned TCP connection; any other
        // replica without this local entry rejects via `payload.has_params` -> UNAVAILABLE).
        if payload.bind_id.is_some() && entry.bind_id != payload.bind_id {
            return Err(Status::unavailable(
                "Prepared statement parameters were rebound on another replica; please re-bind and retry",
            ));
        }
        (
            entry.sql.clone(),
            entry.bound_params.clone().unwrap_or_default(),
            entry.transaction_id.clone(),
            entry.spooled_key.take(),
        )
    } else if executor.engine.config.run_mode == RunMode::MultiInstance
        && payload.txn_id.is_none()
    {
        if payload.has_params {
            return Err(Status::unavailable(
                "Parameterized prepared statement moved across replicas; please re-bind and retry",
            ));
        }
        let sql = payload
            .decode_sql()
            .map_err(Status::from)?
            .ok_or_else(|| Status::not_found("Prepared statement not found on this replica"))?;
        (sql, Vec::new(), None, None)
    } else {
        return Err(Status::not_found("Prepared statement not found or expired"));
    };

    if let Some(ref sp_key) = spooled_key {
        if let Some((schema, batches)) = executor
            .engine
            .spool
            .take_authorized(sp_key, &req_sub, &req_role)
        {
            executor
                .metrics
                .spool_bytes
                .set(executor.engine.spool.total_bytes() as i64);
            return Ok(Response::new(encode_vec_batches(schema, batches)));
        }
    }

    let target = resolve_target(txns, txn_id.as_deref(), &req_sub, &req_role)?;

    let (schema, batch_stream) = executor
        .execute_stream(&sql, target, &params, &req_role, client_timeout)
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

    let batches = collect_flight_data_batches(request).await?;

    let (sql, txn_id, params) = if let Some(entry) = prepared_store.get_mut(&payload.id) {
        if entry.owner_sub != req_sub || entry.owner_role != req_role {
            return Err(Status::permission_denied(
                "Prepared statement does not belong to current caller",
            ));
        }
        if batches.is_empty() && payload.bind_id.is_some() && entry.bind_id != payload.bind_id {
            return Err(Status::unavailable(
                "Prepared statement parameters were rebound on another replica; please re-bind and retry",
            ));
        }
        let p = if batches.is_empty() {
            entry.bound_params.clone().unwrap_or_default()
        } else {
            batches
        };
        (entry.sql.clone(), entry.transaction_id.clone(), p)
    } else if executor.engine.config.run_mode == RunMode::MultiInstance
        && payload.txn_id.is_none()
    {
        if batches.is_empty() && payload.has_params {
            return Err(Status::unavailable(
                "Parameterized prepared statement moved across replicas; please re-bind and retry",
            ));
        }
        let sql = payload
            .decode_sql()
            .map_err(Status::from)?
            .ok_or_else(|| Status::not_found("Prepared statement not found on this replica"))?;
        (sql, None, batches)
    } else {
        return Err(Status::not_found("Prepared statement not found or expired"));
    };

    let target = resolve_target(txns, txn_id.as_deref(), &req_sub, &req_role)?;

    executor
        .execute_update(&sql, target, &params, &req_role, client_timeout)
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
        let prepared_store = PreparedStore::new(60, metrics);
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
                    get_flight_info_statement(&executor, &txns, &signer, cmd, req)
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
                    do_get_statement(&executor, &txns, &signer, dg_ticket, dg_req)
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
        assert!(get_flight_info_statement(&executor, &txns, &signer, ok_cmd, ok_req)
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
}

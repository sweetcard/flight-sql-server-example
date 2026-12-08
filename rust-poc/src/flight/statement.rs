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
use crate::flight::ticket::{HandleKind, TicketSigner};
use crate::flight::transaction::TransactionManager;
use crate::middleware::auth::AuthResult;
use crate::middleware::metrics::ServerMetrics;
use crate::run_mode::RunMode;

const MAX_PREPARED_STATEMENTS: usize = 10_000;

pub struct PreparedEntry {
    pub sql: String,
    pub dataset_schema: Arc<Schema>,
    pub bound_params: Option<Vec<RecordBatch>>,
    pub transaction_id: Option<Vec<u8>>,
    pub spooled_key: Option<Vec<u8>>,
    pub last_used: Instant,
}

/// Manages server-local prepared statement state with TTL eviction (`last_used`).
pub struct PreparedStore {
    entries: DashMap<[u8; 16], PreparedEntry>,
    ttl_secs: u64,
    metrics: ServerMetrics,
}

impl PreparedStore {
    pub fn new(ttl_secs: u64, metrics: ServerMetrics) -> Self {
        Self {
            entries: DashMap::new(),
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

    pub fn insert(&self, id: [u8; 16], entry: PreparedEntry) {
        if self.entries.insert(id, entry).is_none() {
            self.metrics.prepared_statements_active.inc();
        }
    }

    pub fn remove(&self, id: &[u8; 16]) -> Option<PreparedEntry> {
        let removed = self.entries.remove(id).map(|(_, v)| v);
        if removed.is_some() {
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
    while let Some(batch) = decoder
        .try_next()
        .await
        .map_err(|e| Status::internal(format!("Decode parameter batch: {e}")))?
    {
        batches.push(batch);
    }
    Ok(batches)
}

fn resolve_target(
    txns: &TransactionManager,
    txn_id: Option<&[u8]>,
) -> Result<ConnTarget, Status> {
    match txn_id {
        Some(tid) if !tid.is_empty() => Ok(ConnTarget::Txn(txns.get(tid)?)),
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
    let target = resolve_target(txns, txn_id.as_deref())?;

    let prep = executor
        .prepare_statement(&query.query, target, &role, client_timeout)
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
    let (_, req_role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let payload = signer
        .verify_handle(&ticket.statement_handle)
        .map_err(Status::from)?;

    if payload.kind != HandleKind::Statement {
        return Err(Status::invalid_argument("Invalid statement ticket kind"));
    }

    // Serve from bounded spool if prepared query was unpreparable (e.g. PIVOT)
    if let Some(ref sp_key) = payload.spool_key {
        if let Some((schema, batches)) = executor.engine.spool.take(sp_key) {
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

    let target = resolve_target(txns, payload.txn_id.as_deref())?;
    let role = if req_role != "user" {
        req_role
    } else {
        payload.role
    };

    let (schema, batch_stream) = executor
        .execute_stream(&sql, target, &[], &role, client_timeout)
        .await?;

    Ok(Response::new(encode_result_stream(schema, batch_stream)))
}

pub async fn do_put_statement_update(
    executor: &Executor,
    txns: &TransactionManager,
    ticket: CommandStatementUpdate,
    request: Request<PeekableFlightDataStream>,
) -> Result<i64, Status> {
    let (_, role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let txn_id = ticket.transaction_id.as_ref().map(|b| b.to_vec());
    let target = resolve_target(txns, txn_id.as_deref())?;

    executor
        .execute_update(&ticket.query, target, &[], &role, client_timeout)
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
    let target = resolve_target(txns, txn_id.as_deref())?;

    // ZERO side effects: DDL/COMMENT/COPY/DML return empty dataset_schema and NEVER execute here!
    let prep = executor
        .prepare_statement(&query.query, target, &role, client_timeout)
        .await?;

    let id = *uuid::Uuid::new_v4().as_bytes();
    let has_params = !prep.parameter_schema.fields().is_empty();
    // Idle TTL is enforced by PreparedStore (`last_used` refreshed on every access);
    // HMAC handle signature carries a generous max lifetime (at least 24h) so actively-used
    // prepared statements never fail with TicketExpired while still preventing indefinite replay.
    let handle_max_lifetime = prepared_store.ttl_secs().max(86_400);
    let signed_handle = signer
        .sign_handle(
            id,
            HandleKind::Prepared,
            Some(&query.query),
            prep.spooled_key.clone(),
            txn_id.clone(),
            has_params,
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
            transaction_id: txn_id,
            spooled_key: prep.spooled_key,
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
) -> Result<(), Status> {
    if let Ok(payload) = signer.verify_handle(&query.prepared_statement_handle) {
        if let Some(entry) = prepared_store.remove(&payload.id) {
            if let Some(sp_key) = entry.spooled_key {
                let _ = executor.engine.spool.take(&sp_key);
                executor
                    .metrics
                    .spool_bytes
                    .set(executor.engine.spool.total_bytes() as i64);
            }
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
    let (_, role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let payload = signer
        .verify_handle(&query.prepared_statement_handle)
        .map_err(Status::from)?;

    let batches = collect_flight_data_batches(request).await?;

    if let Some(mut entry) = prepared_store.get_mut(&payload.id) {
        entry.bound_params = Some(batches);
        // If user re-binds parameters on a previously spooled query, discard old spool
        if let Some(sp_key) = entry.spooled_key.take() {
            let _ = executor.engine.spool.take(&sp_key);
        }
    } else if executor.engine.config.run_mode == RunMode::MultiInstance
        && payload.txn_id.is_none()
    {
        // Stateless cross-pod fallback: reconstruct entry from verified HMAC handle
        let sql = payload
            .decode_sql()
            .map_err(Status::from)?
            .ok_or_else(|| Status::not_found("Prepared statement not found on this replica"))?;
        let target = resolve_target(txns, None)?;
        let prep = executor
            .prepare_statement(&sql, target, &role, client_timeout)
            .await?;
        prepared_store.insert(
            payload.id,
            PreparedEntry {
                sql,
                dataset_schema: prep.dataset_schema,
                bound_params: Some(batches),
                transaction_id: None,
                spooled_key: None,
                last_used: Instant::now(),
            },
        );
    } else {
        return Err(Status::not_found("Prepared statement not found or expired"));
    }

    Ok(DoPutPreparedStatementResult {
        prepared_statement_handle: None,
    })
}

pub async fn get_flight_info_prepared_statement(
    executor: &Executor,
    txns: &TransactionManager,
    prepared_store: &PreparedStore,
    signer: &TicketSigner,
    query: CommandPreparedStatementQuery,
    request: Request<FlightDescriptor>,
) -> Result<Response<FlightInfo>, Status> {
    let (_, role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let payload = signer
        .verify_handle(&query.prepared_statement_handle)
        .map_err(Status::from)?;

    let schema = if let Some(entry) = prepared_store.get_mut(&payload.id) {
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
        let target = resolve_target(txns, None)?;
        let prep = executor
            .prepare_statement(&sql, target, &role, client_timeout)
            .await?;
        let schema = prep.dataset_schema.clone();
        prepared_store.insert(
            payload.id,
            PreparedEntry {
                sql,
                dataset_schema: prep.dataset_schema,
                bound_params: None,
                transaction_id: None,
                spooled_key: prep.spooled_key,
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
    let (_, req_role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let payload = signer
        .verify_handle(&query.prepared_statement_handle)
        .map_err(Status::from)?;

    let (sql, params, txn_id, spooled_key) = if let Some(mut entry) =
        prepared_store.get_mut(&payload.id)
    {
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
        if let Some((schema, batches)) = executor.engine.spool.take(sp_key) {
            executor
                .metrics
                .spool_bytes
                .set(executor.engine.spool.total_bytes() as i64);
            return Ok(Response::new(encode_vec_batches(schema, batches)));
        }
    }

    let target = resolve_target(txns, txn_id.as_deref())?;
    let role = if req_role != "user" {
        req_role
    } else {
        payload.role
    };

    let (schema, batch_stream) = executor
        .execute_stream(&sql, target, &params, &role, client_timeout)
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
    let (_, req_role) = extract_auth(&request);
    let client_timeout = parse_grpc_timeout(request.metadata());
    let payload = signer
        .verify_handle(&query.prepared_statement_handle)
        .map_err(Status::from)?;

    let batches = collect_flight_data_batches(request).await?;

    let (sql, txn_id, params) = if let Some(entry) = prepared_store.get_mut(&payload.id) {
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

    let target = resolve_target(txns, txn_id.as_deref())?;
    let role = if req_role != "user" {
        req_role
    } else {
        payload.role
    };

    executor
        .execute_update(&sql, target, &params, &role, client_timeout)
        .await
}

#[allow(dead_code)]
fn _keep(_: Option<Duration>) {}

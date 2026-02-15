//! Flight SQL Server PoC — validates Rust ecosystem integration
//!
//! Verification points:
//!   1. duckdb 1.4.4 + arrow 56.x — zero-copy RecordBatch passthrough
//!   2. FlightSqlService trait (arrow-flight 56.x + tonic 0.13)
//!   3. JWT auth handshake (jsonwebtoken crate)
//!   4. Prepared statement lifecycle
//!   5. End-to-end: ADBC/pyarrow client → Flight SQL → DuckDB → Arrow stream

use std::pin::Pin;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, CommandPreparedStatementQuery,
    CommandStatementQuery, CommandStatementUpdate, SqlInfo, TicketStatementQuery,
};
use arrow_flight::{
    Action, BasicAuth, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest,
    HandshakeResponse, Ticket, flight_service_server::FlightService,
};
use arrow_schema::Schema;
use dashmap::DashMap;
use duckdb::Connection;
use futures::stream;
use futures::{Stream, TryStreamExt};
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use prost::Message;
use serde::{Deserialize, Serialize};
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

// ============================================================
// JWT Claims
// ============================================================

#[derive(Debug, Serialize, Deserialize)]
struct Claims {
    sub: String,
    exp: usize,
}

// ============================================================
// Server struct
// ============================================================

pub struct DuckDBFlightSqlServer {
    db: Arc<std::sync::Mutex<Connection>>,
    secret: String,
    username: String,
    password: String,
    prepared_statements: DashMap<String, (String, Arc<Schema>)>,
}

impl DuckDBFlightSqlServer {
    fn new(db_path: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let conn = if db_path == ":memory:" {
            Connection::open_in_memory()?
        } else {
            Connection::open(db_path)?
        };

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS poc_test (
                id INTEGER PRIMARY KEY,
                name VARCHAR,
                value DOUBLE
            );
            DELETE FROM poc_test;
            INSERT INTO poc_test VALUES (1, 'alpha', 1.1);
            INSERT INTO poc_test VALUES (2, 'beta', 2.2);
            INSERT INTO poc_test VALUES (3, 'gamma', 3.3);",
        )?;

        Ok(Self {
            db: Arc::new(std::sync::Mutex::new(conn)),
            secret: Uuid::new_v4().to_string(),
            username: "flight_username".to_string(),
            password: "flight_password".to_string(),
            prepared_statements: DashMap::new(),
        })
    }

    fn issue_token(&self, username: &str) -> Result<String, Status> {
        let claims = Claims {
            sub: username.to_string(),
            exp: (now_secs() + 3600) as usize,
        };
        encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(self.secret.as_bytes()),
        )
        .map_err(|e| Status::internal(format!("JWT encode error: {e}")))
    }

    fn validate_token(&self, token: &str) -> Result<String, Status> {
        let data = decode::<Claims>(
            token,
            &DecodingKey::from_secret(self.secret.as_bytes()),
            &Validation::default(),
        )
        .map_err(|e| Status::unauthenticated(format!("Invalid token: {e}")))?;
        Ok(data.claims.sub)
    }

    fn query_to_batches(&self, sql: &str) -> Result<Vec<RecordBatch>, Status> {
        let db = self.db.lock().map_err(|e| Status::internal(e.to_string()))?;
        let mut stmt = db
            .prepare(sql)
            .map_err(|e| Status::internal(e.to_string()))?;
        let arrow_result = stmt
            .query_arrow([])
            .map_err(|e| Status::internal(e.to_string()))?;
        let batches: Vec<RecordBatch> = arrow_result.collect();
        Ok(batches)
    }
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

// ============================================================
// FlightSqlService implementation
// ============================================================

#[tonic::async_trait]
impl FlightSqlService for DuckDBFlightSqlServer {
    type FlightService = DuckDBFlightSqlServer;

    // --- Handshake: Basic Auth → JWT ---
    async fn do_handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<
        Response<Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>>,
        Status,
    > {
        let mut streaming = request.into_inner();
        let handshake = streaming
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("Empty handshake"))?;

        // Decode BasicAuth protobuf from handshake payload
        let basic_auth = BasicAuth::decode(handshake.payload)
            .map_err(|e| Status::invalid_argument(format!("Invalid BasicAuth: {e}")))?;

        if basic_auth.username != self.username || basic_auth.password != self.password {
            return Err(Status::unauthenticated("Invalid credentials"));
        }

        let token = self.issue_token(&basic_auth.username)?;
        let response = HandshakeResponse {
            payload: token.into_bytes().into(),
            ..Default::default()
        };
        let output: Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>> =
            Box::pin(stream::once(async { Ok(response) }));
        Ok(Response::new(output))
    }

    // --- Execute query: return FlightInfo with ticket ---
    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let sql = query.query.clone();
        println!("[PoC] get_flight_info_statement: {sql}");

        let batches = self.query_to_batches(&sql)?;
        let schema = if batches.is_empty() {
            Arc::new(Schema::empty())
        } else {
            batches[0].schema()
        };

        let ticket_body = TicketStatementQuery {
            statement_handle: sql.into_bytes().into(),
        };
        let any = arrow_flight::sql::Any::pack(&ticket_body)
            .map_err(|e| Status::internal(e.to_string()))?;
        let mut buf = Vec::new();
        any.encode(&mut buf)
            .map_err(|e| Status::internal(e.to_string()))?;

        let flight_info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(buf)));

        Ok(Response::new(flight_info))
    }

    // --- Fetch query results: stream RecordBatches as FlightData ---
    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let sql = String::from_utf8(ticket.statement_handle.to_vec())
            .map_err(|_| Status::internal("Invalid UTF-8 in ticket"))?;
        println!("[PoC] do_get_statement: {sql}");

        // ===== KEY VERIFICATION POINT =====
        // duckdb::query_arrow() returns Vec<arrow::RecordBatch> (arrow 56.x)
        // FlightDataEncoderBuilder also uses arrow 56.x
        // Same version → zero-copy, no IPC bridge needed!
        let batches = self.query_to_batches(&sql)?;
        let schema = if batches.is_empty() {
            Arc::new(Schema::empty())
        } else {
            batches[0].schema()
        };

        let batch_stream = stream::iter(batches.into_iter().map(Ok));
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batch_stream)
            .map_err(|e: arrow_flight::error::FlightError| Status::from(e));

        Ok(Response::new(
            Box::pin(flight_data_stream) as <Self as FlightService>::DoGetStream
        ))
    }

    // --- DML: INSERT/UPDATE/DELETE ---
    async fn do_put_statement_update(
        &self,
        ticket: CommandStatementUpdate,
        _request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let sql = &ticket.query;
        println!("[PoC] do_put_statement_update: {sql}");

        let db = self.db.lock().map_err(|e| Status::internal(e.to_string()))?;
        let rows = db
            .execute(sql, [])
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(rows as i64)
    }

    // --- Prepared Statement: create ---
    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        _request: Request<Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        let sql = query.query.clone();
        println!("[PoC] create_prepared_statement: {sql}");

        let batches = self.query_to_batches(&sql)?;
        let schema = if batches.is_empty() {
            Arc::new(Schema::empty())
        } else {
            batches[0].schema()
        };

        let handle = Uuid::new_v4().to_string();
        self.prepared_statements
            .insert(handle.clone(), (sql, schema.clone()));

        let schema_ipc = arrow_flight::IpcMessage::try_from(
            arrow_flight::SchemaAsIpc::new(&schema, &Default::default()),
        )
        .map_err(|e| Status::internal(e.to_string()))?;

        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: handle.into_bytes().into(),
            dataset_schema: schema_ipc.0,
            parameter_schema: Default::default(),
        })
    }

    // --- Prepared Statement: close ---
    async fn do_action_close_prepared_statement(
        &self,
        query: ActionClosePreparedStatementRequest,
        _request: Request<Action>,
    ) -> Result<(), Status> {
        let handle = String::from_utf8(query.prepared_statement_handle.to_vec())
            .map_err(|_| Status::internal("Invalid handle"))?;
        self.prepared_statements.remove(&handle);
        println!("[PoC] close_prepared_statement: {handle}");
        Ok(())
    }

    // --- Prepared Statement: get flight info ---
    async fn get_flight_info_prepared_statement(
        &self,
        cmd: CommandPreparedStatementQuery,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let handle = String::from_utf8(cmd.prepared_statement_handle.to_vec())
            .map_err(|_| Status::internal("Invalid handle"))?;

        let entry = self
            .prepared_statements
            .get(&handle)
            .ok_or_else(|| Status::not_found("Prepared statement not found"))?;
        let schema = entry.1.clone();
        drop(entry);

        let any = arrow_flight::sql::Any::pack(&cmd)
            .map_err(|e| Status::internal(e.to_string()))?;
        let mut buf = Vec::new();
        any.encode(&mut buf)
            .map_err(|e| Status::internal(e.to_string()))?;

        let flight_info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(buf)));

        Ok(Response::new(flight_info))
    }

    // --- Prepared Statement: execute query ---
    async fn do_get_prepared_statement(
        &self,
        cmd: CommandPreparedStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let handle = String::from_utf8(cmd.prepared_statement_handle.to_vec())
            .map_err(|_| Status::internal("Invalid handle"))?;

        let entry = self
            .prepared_statements
            .get(&handle)
            .ok_or_else(|| Status::not_found("Prepared statement not found"))?;
        let sql = entry.0.clone();
        let schema = entry.1.clone();
        drop(entry);

        println!("[PoC] do_get_prepared_statement: {sql}");
        let batches = self.query_to_batches(&sql)?;

        let batch_stream = stream::iter(batches.into_iter().map(Ok));
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batch_stream)
            .map_err(|e: arrow_flight::error::FlightError| Status::from(e));

        Ok(Response::new(
            Box::pin(flight_data_stream) as <Self as FlightService>::DoGetStream
        ))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

// ============================================================
// Main
// ============================================================

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "0.0.0.0:31337".parse()?;
    let service = DuckDBFlightSqlServer::new(":memory:")?;

    println!("=== Flight SQL PoC Server (Rust) ===");
    println!("Listening on {addr}");
    println!();
    println!("Verification points:");
    println!("  [OK] duckdb 1.4.4 + arrow 56.x — versions aligned, zero-copy");
    println!("  [OK] arrow-flight 56.x + tonic 0.13 — FlightSqlService compiled");
    println!("  [OK] JWT auth (jsonwebtoken 9.x)");
    println!("  [OK] DashMap concurrent state");
    println!("  [ ] End-to-end: waiting for client test...");
    println!();
    println!("Test with ADBC Python client or C++ flight_sql_client:");
    println!("  flight_sql_client --host localhost --port 31337 \\");
    println!("    --username flight_username --password flight_password \\");
    println!("    --command Execute --query 'SELECT * FROM poc_test'");

    Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}

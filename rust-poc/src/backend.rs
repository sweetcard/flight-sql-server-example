use std::pin::Pin;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    CommandStatementQuery, CommandStatementUpdate, SqlInfo, TicketStatementQuery,
};
use arrow_flight::{
    FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest,
    HandshakeResponse, Ticket,
};
use arrow_schema::Schema;
use duckdb::{AccessMode, Config as DuckConfig, Connection};
use futures::stream;
use futures::{Stream, TryStreamExt};
use prost::Message;
use tonic::{Request, Response, Status, Streaming};

pub struct DuckDBFlightSqlServer {
    db: Arc<std::sync::Mutex<Connection>>,
    print_queries: bool,
}

impl DuckDBFlightSqlServer {
    pub fn new(
        database_filename: &str,
        readonly: bool,
        init_sql: &str,
        print_queries: bool,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let conn = if database_filename.is_empty() || database_filename == ":memory:" {
            Connection::open_in_memory()?
        } else {
            let mut config = DuckConfig::default();
            if readonly {
                config = config.access_mode(AccessMode::ReadOnly)?;
            }
            Connection::open_with_flags(database_filename, config)?
        };

        // Run init SQL if provided
        if !init_sql.is_empty() {
            for cmd in init_sql.split(';') {
                let cmd = cmd.trim();
                if !cmd.is_empty() {
                    conn.execute_batch(cmd)?;
                }
            }
        }

        Ok(Self {
            db: Arc::new(std::sync::Mutex::new(conn)),
            print_queries,
        })
    }

    /// Execute a query using spawn_blocking and return schema + RecordBatches.
    /// Schema is always returned even for empty results.
    async fn execute_query(&self, sql: &str) -> Result<(Arc<Schema>, Vec<RecordBatch>), Status> {
        if self.print_queries {
            tracing::info!("[Query] {}", sql);
        }

        let db = self.db.clone();
        let sql = sql.to_string();

        tokio::task::spawn_blocking(move || -> Result<(Arc<Schema>, Vec<RecordBatch>), String> {
            let conn = db.lock().map_err(|e| e.to_string())?;
            let mut stmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
            let result = stmt.query_arrow([]).map_err(|e| e.to_string())?;
            let schema = result.get_schema();
            let batches: Vec<RecordBatch> = result.collect();
            Ok((schema, batches))
        })
        .await
        .map_err(|e| Status::internal(format!("Task join error: {e}")))?
        .map_err(|e| Status::internal(e))
    }

    /// Execute a DML statement and return affected row count
    async fn execute_update(&self, sql: &str) -> Result<i64, Status> {
        if self.print_queries {
            tracing::info!("[Update] {}", sql);
        }

        let db = self.db.clone();
        let sql = sql.to_string();

        tokio::task::spawn_blocking(move || -> Result<i64, String> {
            let conn = db.lock().map_err(|e| e.to_string())?;
            let rows = conn.execute(&sql, []).map_err(|e| e.to_string())?;
            Ok(rows as i64)
        })
        .await
        .map_err(|e| Status::internal(format!("Task join error: {e}")))?
        .map_err(|e| Status::internal(e))
    }
}

#[tonic::async_trait]
impl FlightSqlService for DuckDBFlightSqlServer {
    type FlightService = DuckDBFlightSqlServer;

    // ---- Handshake ----
    // Auth is handled by the Tower AuthLayer in the gRPC headers.
    // This handler just returns a valid response so the RPC completes.
    async fn do_handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<
        Response<Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>>,
        Status,
    > {
        let response = HandshakeResponse {
            payload: Default::default(),
            ..Default::default()
        };
        Ok(Response::new(Box::pin(stream::once(async { Ok(response) }))))
    }

    // ---- Statement execution: return FlightInfo with ticket ----
    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let sql = query.query.clone();

        // Execute query to get schema
        let (schema, _batches) = self.execute_query(&sql).await?;

        // Encode SQL as ticket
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
            .with_descriptor(request.into_inner())
            .with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(buf)));

        Ok(Response::new(flight_info))
    }

    // ---- Fetch results: stream RecordBatches as FlightData ----
    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let sql = String::from_utf8(ticket.statement_handle.to_vec())
            .map_err(|_| Status::internal("Invalid UTF-8 in ticket"))?;

        let (schema, batches) = self.execute_query(&sql).await?;

        let batch_stream = stream::iter(batches.into_iter().map(Ok));
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batch_stream)
            .map_err(|e: arrow_flight::error::FlightError| Status::from(e));

        Ok(Response::new(
            Box::pin(flight_data_stream) as <Self as FlightService>::DoGetStream
        ))
    }

    // ---- DML: INSERT/UPDATE/DELETE ----
    async fn do_put_statement_update(
        &self,
        ticket: CommandStatementUpdate,
        _request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        self.execute_update(&ticket.query).await
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

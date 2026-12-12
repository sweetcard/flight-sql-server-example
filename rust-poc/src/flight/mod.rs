pub mod metadata;
pub mod statement;
pub mod ticket;
pub mod transaction;

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::metadata::SqlInfoData;
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    ActionBeginTransactionRequest, ActionBeginTransactionResult,
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, ActionEndTransactionRequest, CommandGetCatalogs,
    CommandGetCrossReference, CommandGetDbSchemas, CommandGetExportedKeys, CommandGetImportedKeys,
    CommandGetPrimaryKeys, CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables,
    CommandPreparedStatementQuery, CommandPreparedStatementUpdate, CommandStatementQuery,
    CommandStatementUpdate, DoPutPreparedStatementResult, EndTransaction, SqlInfo,
    TicketStatementQuery,
};
use arrow_flight::{Action, FlightDescriptor, FlightInfo, HandshakeRequest, HandshakeResponse, Ticket};
use futures::{stream, Stream};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};

use crate::engine::executor::{parse_grpc_timeout, Executor};
use crate::flight::metadata::build_sql_info;
use crate::flight::statement::{PreparedStore, WriteExecRegistry};
use crate::flight::ticket::TicketSigner;
use crate::flight::transaction::TransactionManager;
use crate::middleware::metrics::ServerMetrics;

const CLEANUP_INTERVAL_SECS: u64 = 5;

pub struct DuckDBFlightSqlServer {
    executor: Arc<Executor>,
    txns: Arc<TransactionManager>,
    prepared: Arc<PreparedStore>,
    write_execs: Arc<WriteExecRegistry>,
    signer: TicketSigner,
    sql_info: SqlInfoData,
}

impl DuckDBFlightSqlServer {
    pub fn new(
        executor: Arc<Executor>,
        signer: TicketSigner,
        metrics: ServerMetrics,
        shutdown: CancellationToken,
    ) -> Self {
        let txn_ttl = std::env::var("TRANSACTION_TTL_SECONDS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(30);
        let ps_ttl = std::env::var("PREPARED_STATEMENT_TTL_SECONDS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(1800);

        let txns = Arc::new(TransactionManager::new(txn_ttl, metrics.clone()));
        let prepared = Arc::new(PreparedStore::new(
            ps_ttl,
            executor.engine.memory_budget.clone(),
            metrics.clone(),
        ));
        let write_execs = Arc::new(WriteExecRegistry::new());
        let sql_info = build_sql_info(
            executor.engine.config.readonly,
            executor.engine.config.run_mode,
        );

        // Background TTL cleanup loop for idle transactions, prepared statements, write exec registry, and result spool
        {
            let txns_c = txns.clone();
            let ps_c = prepared.clone();
            let we_c = write_execs.clone();
            let engine_c = executor.engine.clone();
            let metrics_c = metrics.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(CLEANUP_INTERVAL_SECS)) => {},
                        _ = shutdown.cancelled() => break,
                    }
                    txns_c.cleanup_expired();
                    let expired_ps = ps_c.cleanup_expired();
                    if expired_ps > 0 {
                        tracing::info!(expired_ps, "TTL cleanup removed stale prepared statements");
                    }
                    we_c.cleanup_expired();
                    engine_c.spool.evict_expired();
                    metrics_c
                        .spool_bytes
                        .set(engine_c.spool.total_bytes() as i64);
                }
                tracing::info!("TTL cleanup task stopped");
            });
        }

        Self {
            executor,
            txns,
            prepared,
            write_execs,
            signer,
            sql_info,
        }
    }
}

#[tonic::async_trait]
impl FlightSqlService for DuckDBFlightSqlServer {
    type FlightService = DuckDBFlightSqlServer;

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

    // ---- Metadata ----

    async fn get_flight_info_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        metadata::get_flight_info_sql_info(&self.sql_info, query, request)
    }

    async fn do_get_sql_info(
        &self,
        query: CommandGetSqlInfo,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        metadata::do_get_sql_info(&self.executor, &self.sql_info, query)
    }

    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        metadata::get_flight_info_catalogs(query, request)
    }

    async fn do_get_catalogs(
        &self,
        _query: CommandGetCatalogs,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let client_timeout = parse_grpc_timeout(request.metadata());
        metadata::do_get_catalogs(&self.executor, client_timeout).await
    }

    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        metadata::get_flight_info_schemas(query, request)
    }

    async fn do_get_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let client_timeout = parse_grpc_timeout(request.metadata());
        metadata::do_get_schemas(&self.executor, query, client_timeout).await
    }

    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        metadata::get_flight_info_tables(query, request)
    }

    async fn do_get_tables(
        &self,
        query: CommandGetTables,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let client_timeout = parse_grpc_timeout(request.metadata());
        metadata::do_get_tables(&self.executor, query, client_timeout).await
    }

    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        metadata::get_flight_info_table_types(query, request)
    }

    async fn do_get_table_types(
        &self,
        _query: CommandGetTableTypes,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let client_timeout = parse_grpc_timeout(request.metadata());
        metadata::do_get_table_types(&self.executor, client_timeout).await
    }

    async fn get_flight_info_primary_keys(
        &self,
        query: CommandGetPrimaryKeys,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        metadata::get_flight_info_primary_keys(query, request)
    }

    async fn do_get_primary_keys(
        &self,
        query: CommandGetPrimaryKeys,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let client_timeout = parse_grpc_timeout(request.metadata());
        metadata::do_get_primary_keys(&self.executor, query, client_timeout).await
    }

    async fn get_flight_info_imported_keys(
        &self,
        query: CommandGetImportedKeys,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        metadata::get_flight_info_imported_keys(query, request)
    }

    async fn do_get_imported_keys(
        &self,
        _query: CommandGetImportedKeys,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        metadata::do_get_imported_keys(&self.executor)
    }

    async fn get_flight_info_exported_keys(
        &self,
        query: CommandGetExportedKeys,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        metadata::get_flight_info_exported_keys(query, request)
    }

    async fn do_get_exported_keys(
        &self,
        _query: CommandGetExportedKeys,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        metadata::do_get_exported_keys(&self.executor)
    }

    async fn get_flight_info_cross_reference(
        &self,
        query: CommandGetCrossReference,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        metadata::get_flight_info_cross_reference(query, request)
    }

    async fn do_get_cross_reference(
        &self,
        _query: CommandGetCrossReference,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        metadata::do_get_cross_reference(&self.executor)
    }

    // ---- Statements ----

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        statement::get_flight_info_statement(
            &self.executor,
            &self.txns,
            &self.write_execs,
            &self.signer,
            query,
            request,
        )
        .await
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        statement::do_get_statement(
            &self.executor,
            &self.txns,
            &self.write_execs,
            &self.signer,
            ticket,
            request,
        )
        .await
    }

    async fn do_put_statement_update(
        &self,
        ticket: CommandStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        statement::do_put_statement_update(&self.executor, &self.txns, ticket, request).await
    }

    // ---- Prepared Statements ----

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        request: Request<Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        statement::do_action_create_prepared_statement(
            &self.executor,
            &self.txns,
            &self.prepared,
            &self.signer,
            query,
            request,
        )
        .await
    }

    async fn do_action_close_prepared_statement(
        &self,
        query: ActionClosePreparedStatementRequest,
        request: Request<Action>,
    ) -> Result<(), Status> {
        statement::do_action_close_prepared_statement(
            &self.executor,
            &self.prepared,
            &self.signer,
            query,
            request,
        )
        .await
    }

    async fn get_flight_info_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        statement::get_flight_info_prepared_statement(
            &self.executor,
            &self.txns,
            &self.prepared,
            &self.write_execs,
            &self.signer,
            query,
            request,
        )
        .await
    }

    async fn do_get_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        statement::do_get_prepared_statement(
            &self.executor,
            &self.txns,
            &self.prepared,
            &self.write_execs,
            &self.signer,
            query,
            request,
        )
        .await
    }

    async fn do_put_prepared_statement_query(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<DoPutPreparedStatementResult, Status> {
        statement::do_put_prepared_statement_query(
            &self.executor,
            &self.txns,
            &self.prepared,
            &self.signer,
            query,
            request,
        )
        .await
    }

    async fn do_put_prepared_statement_update(
        &self,
        query: CommandPreparedStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        statement::do_put_prepared_statement_update(
            &self.executor,
            &self.txns,
            &self.prepared,
            &self.signer,
            query,
            request,
        )
        .await
    }

    // ---- Transactions ----

    async fn do_action_begin_transaction(
        &self,
        _query: ActionBeginTransactionRequest,
        request: Request<Action>,
    ) -> Result<ActionBeginTransactionResult, Status> {
        let (sub, role) = statement::extract_auth(&request);
        let txn_id = self
            .txns
            .begin(self.executor.engine.clone(), &sub, &role)
            .await?;
        Ok(ActionBeginTransactionResult {
            transaction_id: txn_id.into(),
        })
    }

    async fn do_action_end_transaction(
        &self,
        query: ActionEndTransactionRequest,
        request: Request<Action>,
    ) -> Result<(), Status> {
        let (sub, role) = statement::extract_auth(&request);
        let action = EndTransaction::try_from(query.action).unwrap_or(EndTransaction::Unspecified);
        let commit = match action {
            EndTransaction::Commit => true,
            EndTransaction::Rollback => false,
            _ => return Err(Status::invalid_argument("Unknown transaction action")),
        };
        self.txns
            .end(&query.transaction_id, commit, &sub, &role)
            .await
    }

    async fn do_action_fallback(
        &self,
        request: Request<Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let action_type = &request.get_ref().r#type;
        if action_type == "SetSessionOptions" {
            tracing::debug!("[SetSessionOptions] Acknowledged (no-op)");
            return Ok(Response::new(Box::pin(futures::stream::empty())));
        }
        Err(Status::invalid_argument(format!(
            "Unhandled action type: {:?}",
            action_type
        )))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

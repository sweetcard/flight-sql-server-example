use crate::audit::{audit_sql, AuditPolicy};
use crate::cache::QueryCache;
use crate::catalog::manager::CatalogManager;
use crate::error::FlightSqlError;
use crate::keepalive::KeepAliveStream;
use crate::metrics::ServerMetrics;
use crate::query_gate::QueryGate;
use crate::run_mode::RunMode;

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::metadata::{SqlInfoData, SqlInfoDataBuilder};
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    ActionBeginTransactionRequest, ActionBeginTransactionResult,
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, ActionEndTransactionRequest, CommandGetCatalogs,
    CommandGetDbSchemas, CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables,
    CommandPreparedStatementQuery, CommandPreparedStatementUpdate, CommandStatementQuery,
    CommandStatementUpdate, DoPutPreparedStatementResult, EndTransaction, ProstMessageExt, SqlInfo,
    SqlSupportedTransaction, TicketStatementQuery,
};
use arrow_flight::{
    Action, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse,
    IpcMessage, SchemaAsIpc, Ticket,
};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use dashmap::DashMap;
use arrow_flight::FlightData;
use duckdb::Connection;
use futures::stream;
use futures::{Stream, StreamExt, TryStreamExt};
use tokio::sync::OwnedMutexGuard;
use once_cell::sync::Lazy;
use tokio_util::sync::CancellationToken;
use prost::Message;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

// ---- SqlInfo: advertise server capabilities ----

static SQL_KEYWORDS: &[&str] = &[
    "ABS", "ADD", "ALL", "ALLOCATE", "ALTER", "AND", "ANY", "ARE", "ARRAY", "AS", "ASC",
    "ASENSITIVE", "ASYMMETRIC", "AT", "ATOMIC", "AUTHORIZATION", "AVG", "BEGIN", "BETWEEN",
    "BIGINT", "BINARY", "BIT", "BLOB", "BOOLEAN", "BOTH", "BY", "CALL", "CALLED", "CARDINALITY",
    "CASCADE", "CASCADED", "CASE", "CAST", "CEIL", "CEILING", "CHAR", "CHARACTER",
    "CHARACTER_LENGTH", "CHECK", "CLOB", "CLOSE", "COALESCE", "COLLATE", "COLLECT", "COLUMN",
    "COMMIT", "CONCAT", "CONDITION", "CONNECT", "CONSTRAINT", "CONVERT", "COPY", "CORR",
    "CORRESPONDING", "COUNT", "COVAR_POP", "COVAR_SAMP", "CREATE", "CROSS", "CUBE", "CUME_DIST",
    "CURRENT", "CURRENT_CATALOG", "CURRENT_DATE",
    "CURRENT_PATH", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_TIME", "CURRENT_TIMESTAMP",
    "CURRENT_USER", "CURSOR", "CYCLE", "DATABASE", "DATE",
    "DAY", "DEALLOCATE", "DEC", "DECIMAL", "DECLARE", "DEFAULT", "DELETE", "DENSE_RANK", "DEREF",
    "DESC", "DESCRIBE", "DETERMINISTIC", "DISCONNECT", "DISTINCT", "DO", "DOUBLE", "DROP",
    "DYNAMIC", "EACH", "ELEMENT", "ELSE", "ELSEIF", "END", "ESCAPE", "EVERY", "EXCEPT", "EXEC",
    "EXECUTE", "EXISTS", "EXIT", "EXP", "EXPORT", "EXTERNAL", "EXTRACT", "FALSE", "FETCH",
    "FILTER", "FIRST", "FLOAT", "FLOOR", "FOR", "FOREIGN", "FREE", "FROM", "FULL", "FUNCTION",
    "FUSION", "GET", "GLOBAL", "GO", "GOTO", "GRANT", "GROUP", "GROUPING", "HAVING", "HOLD",
    "HOUR", "IDENTITY", "IF", "IMPORT", "IN", "INDEX", "INDICATOR", "INNER", "INOUT", "INPUT",
    "INSENSITIVE", "INSERT", "INT", "INTEGER", "INTERSECT", "INTERSECTION", "INTERVAL", "INTO",
    "IS", "JOIN", "KEY", "LANGUAGE", "LARGE", "LAST", "LATERAL", "LEADING", "LEFT", "LIKE",
    "LIMIT", "LN", "LOCAL", "LOCALTIME", "LOCALTIMESTAMP", "LOWER", "MAP", "MATCH", "MAX",
    "MEMBER", "MERGE", "METHOD", "MIN", "MINUTE", "MOD", "MODIFIES", "MODULE", "MONTH",
    "MULTISET", "NATIONAL", "NATURAL", "NCHAR", "NCLOB", "NEW", "NEXT", "NO", "NONE", "NORMALIZE",
    "NOT", "NULL", "NULLIF", "NULLS", "NUMERIC", "OCTET_LENGTH", "OF", "OFFSET", "OLD", "ON",
    "ONLY", "OPEN", "OR", "ORDER", "OUT", "OUTER", "OUTPUT", "OVER", "OVERLAPS", "OVERLAY",
    "PARAMETER", "PARTITION", "PERCENTILE_CONT", "PERCENTILE_DISC", "PERCENT_RANK", "PIVOT",
    "POSITION", "POWER", "PRAGMA", "PRECISION", "PREPARE", "PRIMARY", "PROCEDURE", "QUALIFY",
    "RANGE", "RANK", "READ", "READS", "REAL", "RECURSIVE", "REF", "REFERENCES", "REFERENCING",
    "REGR_AVGX", "REGR_AVGY", "REGR_COUNT", "REGR_INTERCEPT", "REGR_R2", "REGR_SLOPE",
    "REGR_SXX", "REGR_SXY", "REGR_SYY", "RELEASE", "REPLACE", "RESET", "RESTRICT", "RESULT",
    "RETURN", "RETURNS", "REVOKE", "RIGHT", "ROLLBACK", "ROLLUP", "ROW", "ROWS", "ROW_NUMBER",
    "SAVEPOINT", "SCHEMA", "SCOPE", "SCROLL", "SEARCH", "SECOND", "SELECT", "SENSITIVE",
    "SEQUENCE", "SESSION", "SESSION_USER", "SET", "SHOW", "SIMILAR", "SMALLINT", "SOME",
    "SPECIFIC", "SPECIFICTYPE", "SQL", "SQLEXCEPTION", "SQLSTATE", "SQLWARNING", "SQRT", "START",
    "STATIC", "STDDEV_POP", "STDDEV_SAMP", "STRUCT", "SUBMULTISET", "SUBSTRING", "SUM",
    "SYMMETRIC", "SYSTEM", "SYSTEM_USER", "TABLE", "TABLESAMPLE", "TEMPORARY", "THEN", "TIME",
    "TIMESTAMP", "TIMEZONE_HOUR", "TIMEZONE_MINUTE", "TINYINT", "TO", "TRAILING", "TRANSACTION",
    "TRANSLATE", "TRANSLATION", "TREAT", "TRIGGER", "TRIM", "TRUE", "TRUNCATE", "UESCAPE",
    "UNION", "UNIQUE", "UNKNOWN", "UNNEST", "UNPIVOT", "UPDATE", "UPPER", "USER", "USING", "UUID",
    "VALUE", "VALUES", "VARCHAR", "VARYING", "VAR_POP", "VAR_SAMP", "VIEW", "WHEN", "WHENEVER",
    "WHERE", "WHILE", "WIDTH_BUCKET", "WINDOW", "WITH", "WITHIN", "WITHOUT", "WORK", "WRITE",
    "YEAR", "ZONE",
];

static SQL_NUMERIC_FUNCTIONS: &[&str] = &[
    "ABS", "ACOS", "ASIN", "ATAN", "ATAN2", "CEIL", "CEILING", "COS", "COT", "DEGREES", "EXP",
    "FLOOR", "GREATEST", "LEAST", "LN", "LOG", "LOG2", "LOG10", "MOD", "PI", "POWER", "RADIANS",
    "RANDOM", "ROUND", "SIGN", "SIN", "SQRT", "TAN", "TRUNC",
];

static SQL_STRING_FUNCTIONS: &[&str] = &[
    "ASCII", "BIT_LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "CONCAT", "CONCAT_WS", "CONTAINS",
    "ENDS_WITH", "FORMAT", "INITCAP", "INSTR", "LCASE", "LEFT", "LENGTH", "LIKE", "LIKE_ESCAPE",
    "LOCATE", "LOWER", "LPAD", "LTRIM", "MD5", "OCTET_LENGTH", "OVERLAY", "POSITION", "PREFIX",
    "PRINTF", "REGEXP_MATCHES", "REGEXP_REPLACE", "REPEAT", "REPLACE", "REVERSE", "RIGHT",
    "RPAD", "RTRIM", "STARTS_WITH", "STRING_SPLIT", "STRIP_ACCENTS", "SUBSTR", "SUBSTRING",
    "SUFFIX", "TRIM", "UCASE", "UNICODE", "UPPER",
];

static SQL_INFO_DATA: Lazy<SqlInfoData> = Lazy::new(|| {
    let mut builder = SqlInfoDataBuilder::new();
    builder.append(SqlInfo::FlightSqlServerName, "DuckDB Flight SQL Server (Rust)");
    builder.append(SqlInfo::FlightSqlServerVersion, "0.1.0");
    builder.append(SqlInfo::FlightSqlServerArrowVersion, "56");
    // Advertise transaction support so ADBC driver enables BeginTransaction/EndTransaction
    builder.append(
        SqlInfo::FlightSqlServerTransaction,
        SqlSupportedTransaction::Transaction as i32,
    );
    builder.append(SqlInfo::FlightSqlServerSql, true);
    builder.append(SqlInfo::FlightSqlServerReadOnly, false);
    builder.append(SqlInfo::FlightSqlServerSubstrait, false);
    builder.append(SqlInfo::FlightSqlServerCancel, false);
    builder.append(SqlInfo::SqlDdlSchema, true);
    builder.append(SqlInfo::SqlNullOrdering, 0i32); // SQL_NULLS_SORTED_HIGH
    builder.append(SqlInfo::SqlKeywords, SQL_KEYWORDS as &[&str]);
    builder.append(SqlInfo::SqlNumericFunctions, SQL_NUMERIC_FUNCTIONS as &[&str]);
    builder.append(SqlInfo::SqlStringFunctions, SQL_STRING_FUNCTIONS as &[&str]);
    builder.build().unwrap()
});

// ---- Prepared statement store ----

struct PreparedEntry {
    sql: String,
    dataset_schema: Arc<Schema>,
    parameter_schema: Arc<Schema>,
    /// Bound parameter RecordBatches (sent via DoPut)
    bound_params: Option<Vec<RecordBatch>>,
    /// Transaction ID this prepared statement belongs to (if any)
    transaction_id: Option<Vec<u8>>,
    /// Last time this prepared statement was accessed (for TTL cleanup)
    last_used: Instant,
}

// ---- Transaction store ----
// DuckDB Connection is !Sync, so we wrap it in a tokio::sync::Mutex.
// Using tokio::Mutex + OwnedMutexGuard allows holding the lock across async stream lifetimes
// (TransactionLockedStream), which is required so that COMMIT/ROLLBACK waits for active streams.

struct TransactionEntry {
    connection: Arc<tokio::sync::Mutex<Connection>>,
    created_at: Instant,
}

// ---- TransactionLockedStream ----
// Wraps a Flight data stream and holds the per-transaction OwnedMutexGuard.
// The guard is released only when the stream is fully consumed or dropped,
// ensuring COMMIT/ROLLBACK waits for any in-flight DoGet to complete.

struct TransactionLockedStream {
    inner: Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>>,
    _guard: OwnedMutexGuard<Connection>,
}

impl Stream for TransactionLockedStream {
    type Item = Result<FlightData, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

const TRANSACTION_TTL_SECS: u64 = 30;
const PREPARED_STATEMENT_TTL_SECS: u64 = 1800; // 30 minutes
const MAX_PREPARED_STATEMENTS: usize = 10000;
const MAX_OPEN_TRANSACTIONS: usize = 10000;
const CLEANUP_INTERVAL_SECS: u64 = 5;

// ---- Shared raw database handle (Send+Sync wrapper) ----
// All connections share the same duckdb_database so they see the same catalog.

pub struct SharedDb(libduckdb_sys::duckdb_database);
unsafe impl Send for SharedDb {}
unsafe impl Sync for SharedDb {}

impl SharedDb {
    pub fn open(path: &str) -> Result<Self, String> {
        use std::ffi::CString;
        let c_path = CString::new(path).map_err(|e| e.to_string())?;
        let mut db: libduckdb_sys::duckdb_database = std::ptr::null_mut();
        let r = unsafe { libduckdb_sys::duckdb_open(c_path.as_ptr(), &mut db) };
        if r != libduckdb_sys::DuckDBSuccess {
            return Err("Failed to open DuckDB database".to_string());
        }
        Ok(Self(db))
    }

    pub fn open_in_memory() -> Result<Self, String> {
        Self::open(":memory:")
    }

    /// Create a new duckdb-rs Connection on this shared database instance.
    pub fn connect(&self) -> Result<Connection, String> {
        unsafe { Connection::open_from_raw(self.0).map_err(|e| e.to_string()) }
    }

    /// Get the raw database handle for C API calls.
    pub fn raw(&self) -> libduckdb_sys::duckdb_database {
        self.0
    }
}

impl Drop for SharedDb {
    fn drop(&mut self) {
        unsafe {
            libduckdb_sys::duckdb_close(&mut self.0);
        }
    }
}

pub struct DuckDBFlightSqlServer {
    /// Connection pool for autocommit queries (replaces single Arc<Mutex<Connection>>)
    pool: crate::pool::DuckDbPool,
    /// Shared database handle — all connections use this to share the same catalog
    shared_db: Arc<SharedDb>,
    print_queries: bool,
    /// Query timeout in seconds (0 = disabled)
    query_timeout: u64,
    /// Prepared statements keyed by handle (UUID bytes) — Arc for sharing with TTL cleanup
    prepared_statements: Arc<DashMap<Vec<u8>, PreparedEntry>>,
    /// Active transactions keyed by transaction ID (Arc for sharing with spawn_blocking)
    transactions: Arc<DashMap<Vec<u8>, TransactionEntry>>,
    /// Results cache: GetFlightInfo stores results here so DoGet doesn't re-execute.
    /// This avoids double-execution of DML and temp-table visibility issues.
    results_cache: DashMap<Vec<u8>, (Arc<Schema>, Vec<RecordBatch>)>,
    /// Concurrency gate for query execution (limits concurrent queries)
    query_gate: Arc<QueryGate>,
    /// SQL audit policy (statement/table/function blocking)
    audit_policy: AuditPolicy,
    /// Server metrics for Prometheus export
    metrics: ServerMetrics,
    /// Query result cache for non-transactional read-only queries
    query_cache: Arc<QueryCache>,
    /// Shutdown token for graceful shutdown propagation
    shutdown_token: CancellationToken,
    /// HMAC key for stateless ticket signatures
    ticket_hmac_key: Vec<u8>,
    /// Server run mode (single-node/multi-instance) — controls DDL policy
    run_mode: RunMode,
    /// DDL serialization mutex — prevents concurrent catalog modifications
    /// that can cause silent data loss in DuckDB under high concurrency (SingleNode mode)
    ddl_mutex: Arc<tokio::sync::Mutex<()>>,
    /// CatalogManager for CAS DDL in multi-instance mode (None for SingleNode)
    catalog_manager: Option<Arc<CatalogManager>>,
}

impl DuckDBFlightSqlServer {
    /// Get a reference to the shared database handle.
    /// Useful for creating additional connections (e.g., for catalog sync).
    pub fn shared_db(&self) -> &Arc<SharedDb> {
        &self.shared_db
    }

    /// Set the CatalogManager for multi-instance CAS DDL.
    /// Called after build() when the shared_db is available to create the sync connection.
    pub fn set_catalog_manager(&mut self, manager: Option<Arc<CatalogManager>>) {
        self.catalog_manager = manager;
    }
}

/// Complete configuration for building a DuckDBFlightSqlServer with all features.
pub struct ServerBuildOpts {
    pub database_filename: String,
    pub readonly: bool,
    pub init_sql: String,
    pub print_queries: bool,
    pub pool_size: usize,
    pub query_timeout: u64,
    pub autoinstall: bool,
    pub query_concurrency_limit: u32,
    pub audit_policy: AuditPolicy,
    pub metrics: ServerMetrics,
    pub query_cache_capacity: usize,
    pub query_cache_ttl_secs: u64,
    pub shutdown_token: CancellationToken,
    pub ticket_hmac_key: Vec<u8>,
    pub run_mode: RunMode,
    pub catalog_manager: Option<Arc<CatalogManager>>,
}

impl DuckDBFlightSqlServer {
    pub fn new(
        database_filename: &str,
        _readonly: bool,
        init_sql: &str,
        print_queries: bool,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::with_options(database_filename, _readonly, init_sql, print_queries, 8, 0, true)
    }

    pub fn with_pool_size(
        database_filename: &str,
        _readonly: bool,
        init_sql: &str,
        print_queries: bool,
        pool_size: usize,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::with_options(database_filename, _readonly, init_sql, print_queries, pool_size, 0, true)
    }

    pub fn with_options(
        database_filename: &str,
        _readonly: bool,
        init_sql: &str,
        print_queries: bool,
        pool_size: usize,
        query_timeout: u64,
        autoinstall: bool,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        // Backward-compat wrapper: creates defaults for new fields
        let shutdown_token = CancellationToken::new();
        let metrics = {
            let mut reg = prometheus_client::registry::Registry::default();
            ServerMetrics::new(&mut reg)
        };
        Self::build(ServerBuildOpts {
            database_filename: database_filename.to_string(),
            readonly: _readonly,
            init_sql: init_sql.to_string(),
            print_queries,
            pool_size,
            query_timeout,
            autoinstall,
            query_concurrency_limit: u32::MAX,
            audit_policy: AuditPolicy::default(),
            metrics,
            query_cache_capacity: 0,
            query_cache_ttl_secs: 0,
            shutdown_token,
            ticket_hmac_key: vec![],
            run_mode: RunMode::SingleNode,
            catalog_manager: None,
        })
    }

    /// Build a fully-configured DuckDBFlightSqlServer with all modules wired in.
    pub fn build(opts: ServerBuildOpts) -> Result<Self, Box<dyn std::error::Error>> {
        let database_filename = &opts.database_filename;
        let init_sql = &opts.init_sql;

        // Open shared database instance via C API
        let shared_db = if database_filename.is_empty() || database_filename == ":memory:" {
            SharedDb::open_in_memory()?
        } else {
            SharedDb::open(database_filename)?
        };

        // Create an init connection from the shared database for setup
        let conn = shared_db.connect()?;

        // Two-phase extension loading: temp enable autoinstall → LOAD → disable
        // This matches the C++ approach: extensions are pre-installed in Docker,
        // LOAD activates them without network access at runtime.
        conn.execute_batch("SET autoinstall_known_extensions = true")?;
        conn.execute_batch("SET autoload_known_extensions = true")?;
        // Set timezone to UTC for consistent TIMESTAMPTZ Arrow schema
        // (duckdb_type_to_arrow maps TIMESTAMP_TZ to Timestamp(us, "UTC"))
        conn.execute_batch("SET TimeZone = 'UTC'")?;

        // Load extensions matching C++ parity
        // (parquet is bundled in DuckDB, always available — no explicit LOAD needed)
        // avro must be loaded before iceberg (transitive dependency)
        for ext in &["httpfs", "aws", "avro", "iceberg", "icu", "json", "fts", "inet", "excel"] {
            if let Err(e) = conn.execute_batch(&format!("LOAD {ext}")) {
                tracing::warn!(extension = ext, error = %e, "Failed to load extension");
            }
        }

        // Disable autoinstall after loading unless explicitly opted in
        if !opts.autoinstall {
            conn.execute_batch("SET autoinstall_known_extensions = false")?;
        }

        // Run init SQL if provided
        if !init_sql.is_empty() {
            for cmd in init_sql.split(';') {
                let cmd = cmd.trim();
                if !cmd.is_empty() {
                    conn.execute_batch(cmd)?;
                }
            }
        }

        // Drop init connection — pool connections will be created on demand
        drop(conn);

        let shared_db = Arc::new(shared_db);

        // Create connection pool
        let pool = crate::pool::create_pool(shared_db.clone(), opts.pool_size)?;

        let transactions: Arc<DashMap<Vec<u8>, TransactionEntry>> = Arc::new(DashMap::new());

        // Create query gate
        let query_gate = Arc::new(QueryGate::new(
            opts.query_concurrency_limit,
            opts.shutdown_token.clone(),
        ));

        // Create query cache
        let query_cache = Arc::new(QueryCache::new(
            opts.query_cache_capacity,
            opts.query_cache_ttl_secs,
        ));

        let metrics = opts.metrics.clone();
        let shutdown_token = opts.shutdown_token.clone();

        // Shared prepared statement map (Arc for cleanup task access)
        let ps_map: Arc<DashMap<Vec<u8>, PreparedEntry>> = Arc::new(DashMap::new());

        // Spawn background TTL cleanup task for abandoned transactions and stale prepared statements
        {
            let txn_map = transactions.clone();
            let ps_cleanup = ps_map.clone();
            let cleanup_metrics = opts.metrics.clone();
            let cleanup_shutdown = opts.shutdown_token.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(CLEANUP_INTERVAL_SECS)) => {},
                        _ = cleanup_shutdown.cancelled() => break,
                    }
                    let now = Instant::now();

                    // Clean up expired transactions
                    let mut expired_txns: Vec<Vec<u8>> = Vec::new();
                    for entry in txn_map.iter() {
                        if now.duration_since(entry.value().created_at).as_secs()
                            >= TRANSACTION_TTL_SECS
                        {
                            expired_txns.push(entry.key().clone());
                        }
                    }
                    for tid in &expired_txns {
                        if let Some((_, entry)) = txn_map.remove(tid) {
                            tracing::warn!(
                                "TTL cleanup: rolling back abandoned transaction {}",
                                hex_encode(tid)
                            );
                            cleanup_metrics.transactions_expired_total.inc();
                            cleanup_metrics.transactions_active.dec();
                            // Best-effort rollback
                            if let Ok(guard) = entry.connection.try_lock_owned() {
                                let _ = guard.execute_batch("ROLLBACK");
                            }
                        }
                    }

                    // Clean up stale prepared statements
                    let mut expired_ps: Vec<Vec<u8>> = Vec::new();
                    for entry in ps_cleanup.iter() {
                        if now.duration_since(entry.value().last_used).as_secs()
                            >= PREPARED_STATEMENT_TTL_SECS
                        {
                            expired_ps.push(entry.key().clone());
                        }
                    }
                    for handle in &expired_ps {
                        if ps_cleanup.remove(handle).is_some() {
                            cleanup_metrics.prepared_statements_active.dec();
                        }
                    }
                    if !expired_ps.is_empty() {
                        tracing::info!(
                            "TTL cleanup: removed {} stale prepared statements",
                            expired_ps.len()
                        );
                    }
                }
                tracing::info!("TTL cleanup task stopped (shutdown)");
            });
        }

        Ok(Self {
            pool,
            shared_db,
            print_queries: opts.print_queries,
            query_timeout: opts.query_timeout,
            prepared_statements: ps_map,
            transactions,
            results_cache: DashMap::new(),
            query_gate,
            audit_policy: opts.audit_policy,
            metrics,
            query_cache,
            shutdown_token,
            ticket_hmac_key: opts.ticket_hmac_key,
            run_mode: opts.run_mode,
            ddl_mutex: Arc::new(tokio::sync::Mutex::new(())),
            catalog_manager: opts.catalog_manager,
        })
    }

    /// Check if the SQL statement is a DDL statement.
    fn is_ddl(sql: &str) -> bool {
        let upper = sql.trim_start().to_uppercase();
        upper.starts_with("CREATE")
            || upper.starts_with("DROP")
            || upper.starts_with("ALTER")
            || upper.starts_with("TRUNCATE")
            || upper.starts_with("ATTACH")
            || upper.starts_with("DETACH")
    }


    /// Open a new DuckDB connection on the shared database (for transactions).
    fn open_new_connection(&self) -> Result<Connection, Status> {
        let conn = self
            .shared_db
            .connect()
            .map_err(|e| Status::from(FlightSqlError::Internal(format!("Failed to open connection: {e}"))))?;
        // Apply session settings consistent with the main connection
        let _ = conn.execute_batch("SET TimeZone = 'UTC'");
        Ok(conn)
    }

    /// Wrap a future with an optional timeout. Returns DeadlineExceeded if timeout fires.
    async fn with_timeout<T>(
        &self,
        fut: impl std::future::Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        if self.query_timeout > 0 {
            match tokio::time::timeout(Duration::from_secs(self.query_timeout), fut).await {
                Ok(result) => result,
                Err(_) => {
                    self.metrics.query_timeouts_total.inc();
                    Err(Status::from(FlightSqlError::DeadlineExceeded(
                        format!("Query exceeded {}s timeout", self.query_timeout),
                    )))
                }
            }
        } else {
            fut.await
        }
    }

    /// Execute a query on the default connection.
    async fn execute_query(&self, sql: &str) -> Result<(Arc<Schema>, Vec<RecordBatch>), Status> {
        self.with_timeout(self.execute_query_on_inner(sql, None, &[])).await
    }

    /// Execute a query on a specific connection (default or transaction) with optional parameters.
    async fn execute_query_on(
        &self,
        sql: &str,
        txn_id: Option<Vec<u8>>,
        params: &[RecordBatch],
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>), Status> {
        self.with_timeout(self.execute_query_on_inner(sql, txn_id, params)).await
    }

    /// Inner implementation of execute_query_on (without timeout wrapping).
    async fn execute_query_on_inner(
        &self,
        sql: &str,
        txn_id: Option<Vec<u8>>,
        params: &[RecordBatch],
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>), Status> {
        if self.print_queries {
            tracing::info!("[Query] {}", sql);
        }

        // Acquire concurrency gate permit
        let _permit = self.query_gate.acquire().await.map_err(|e| {
            self.metrics.query_gate_rejections_total.inc();
            e
        })?;

        let is_ddl = Self::is_ddl(sql);
        let sql = sql.to_string();
        let params = params.to_vec();

        if let Some(tid) = txn_id {
            // For DDL: acquire DDL mutex and hold in spawn_blocking
            let ddl_guard = if is_ddl {
                Some(self.ddl_mutex.clone().lock_owned().await)
            } else {
                None
            };
            let entry = self
                .transactions
                .get(&tid)
                .ok_or_else(|| Status::from(FlightSqlError::TransactionNotFound(hex_encode(&tid))))?;
            let guard = entry.connection.clone().lock_owned().await;
            tokio::task::spawn_blocking(move || {
                let _ddl_guard = ddl_guard; // hold DDL mutex during execution
                let result = execute_query_impl(&*guard, &sql, &params);
                drop(guard);
                result
            })
            .await
            .map_err(|e| Status::internal(format!("Task join error: {e}")))?
            .map_err(Status::internal)
        } else {
            // Non-transactional: check query cache first
            if QueryCache::is_cacheable(&sql) && self.query_cache.is_enabled() {
                let params_hash = QueryCache::hash_params(&params);
                if let Some(cached) = self.query_cache.get(&sql, params_hash).await {
                    tracing::debug!("[Cache hit] {}", sql);
                    return Ok(cached);
                }
            }

            self.metrics.pool_borrows_total.inc();
            let conn = self.pool.get().await
                .map_err(|e| Status::internal(format!("Pool acquire error: {e}")))?;
            let sql_for_cache = sql.clone();
            let params_for_cache = params.clone();
            let result = tokio::task::spawn_blocking(move || {
                execute_query_impl(&conn, &sql, &params)
            })
            .await
            .map_err(|e| Status::internal(format!("Task join error: {e}")))?
            .map_err(Status::internal)?;

            // Store in cache if cacheable
            if QueryCache::is_cacheable(&sql_for_cache) && self.query_cache.is_enabled() {
                let params_hash = QueryCache::hash_params(&params_for_cache);
                self.query_cache
                    .put(&sql_for_cache, params_hash, result.0.clone(), result.1.clone())
                    .await;
            }

            Ok(result)
        }
    }

    /// Execute a query on the default connection with channel-based streaming.
    /// Instead of collecting all RecordBatches into memory, batches are streamed
    /// through an mpsc channel (buffer=8), reducing peak memory for large results.
    /// Only used for non-transactional queries in DoGet paths.
    async fn execute_query_streaming(
        &self,
        sql: &str,
        params: &[RecordBatch],
    ) -> Result<(Arc<Schema>, ReceiverStream<RecordBatch>), Status> {
        if self.print_queries {
            tracing::info!("[Query/Stream] {}", sql);
        }

        // Acquire owned permit — moved into spawn_blocking, released when DuckDB iteration completes
        let permit = self.query_gate.acquire_owned().await.map_err(|e| {
            self.metrics.query_gate_rejections_total.inc();
            e
        })?;

        self.metrics.pool_borrows_total.inc();
        let conn = self.pool.get().await
            .map_err(|e| Status::internal(format!("Pool acquire error: {e}")))?;
        let sql = sql.to_string();
        let params = params.to_vec();

        let (schema_tx, schema_rx) =
            tokio::sync::oneshot::channel::<Result<Arc<Schema>, String>>();
        let (batch_tx, batch_rx) = tokio::sync::mpsc::channel::<RecordBatch>(8);

        tokio::task::spawn_blocking(move || {
            // conn (deadpool Object) is moved into this closure and dropped when done,
            // returning the connection to the pool.
            // permit (OwnedSemaphorePermit) is held for the duration of DuckDB execution.
            let _permit = permit;
            let conn = &*conn;

            let mut stmt = match conn.prepare(&sql) {
                Ok(s) => s,
                Err(e) => {
                    let _ = schema_tx.send(Err(e.to_string()));
                    return;
                }
            };

            let result = if params.is_empty() {
                match stmt.query_arrow([]) {
                    Ok(r) => r,
                    Err(e) => {
                        let _ = schema_tx.send(Err(e.to_string()));
                        return;
                    }
                }
            } else {
                match arrow_params_to_duckdb_values(&params) {
                    Ok(values) => {
                        let refs: Vec<&dyn duckdb::ToSql> =
                            values.iter().map(|v| v as &dyn duckdb::ToSql).collect();
                        match stmt.query_arrow(refs.as_slice()) {
                            Ok(r) => r,
                            Err(e) => {
                                let _ = schema_tx.send(Err(e.to_string()));
                                return;
                            }
                        }
                    }
                    Err(e) => {
                        let _ = schema_tx.send(Err(e));
                        return;
                    }
                }
            };

            let schema = result.get_schema();
            if schema_tx.send(Ok(schema)).is_err() {
                return; // receiver dropped
            }

            for batch in result {
                if batch_tx.blocking_send(batch).is_err() {
                    break; // receiver dropped (client disconnected)
                }
            }
            // _permit drops here — connection + gate released
        });

        let schema = schema_rx
            .await
            .map_err(|_| Status::internal("Query streaming failed: channel closed"))?
            .map_err(Status::internal)?;

        Ok((schema, ReceiverStream::new(batch_rx)))
    }

    /// Execute a query on a transaction connection with channel-based streaming.
    /// The OwnedMutexGuard is held inside spawn_blocking during DuckDB iteration,
    /// then released when all batches are sent to the channel. Data continues
    /// flowing to the client through the channel independently.
    async fn execute_query_streaming_txn(
        &self,
        sql: &str,
        txn_id: &[u8],
        params: &[RecordBatch],
    ) -> Result<(Arc<Schema>, ReceiverStream<RecordBatch>), Status> {
        if self.print_queries {
            tracing::info!("[Query/Stream] {}", sql);
        }

        // Acquire owned permit — moved into spawn_blocking, released when DuckDB iteration completes
        let permit = self.query_gate.acquire_owned().await.map_err(|e| {
            self.metrics.query_gate_rejections_total.inc();
            e
        })?;

        // For DDL: acquire DDL mutex and hold it in spawn_blocking to serialize
        // actual DuckDB execution. ADBC sends DoGet and COMMIT concurrently, so
        // storing the guard in TransactionEntry doesn't work (COMMIT drops the entry).
        let ddl_guard = if Self::is_ddl(sql) {
            Some(self.ddl_mutex.clone().lock_owned().await)
        } else {
            None
        };

        let entry = self
            .transactions
            .get(txn_id)
            .ok_or_else(|| Status::from(FlightSqlError::TransactionNotFound(hex_encode(txn_id))))?;
        let guard = entry.connection.clone().lock_owned().await;
        let sql = sql.to_string();
        let params = params.to_vec();

        let (schema_tx, schema_rx) =
            tokio::sync::oneshot::channel::<Result<Arc<Schema>, String>>();
        let (batch_tx, batch_rx) = tokio::sync::mpsc::channel::<RecordBatch>(8);

        tokio::task::spawn_blocking(move || {
            let _permit = permit; // hold gate permit during DuckDB iteration
            let _ddl_guard = ddl_guard; // hold DDL mutex during DuckDB execution
            let mut stmt = match guard.prepare(&sql) {
                Ok(s) => s,
                Err(e) => {
                    let _ = schema_tx.send(Err(e.to_string()));
                    return;
                }
            };

            let result = if params.is_empty() {
                match stmt.query_arrow([]) {
                    Ok(r) => r,
                    Err(e) => {
                        let _ = schema_tx.send(Err(e.to_string()));
                        return;
                    }
                }
            } else {
                match arrow_params_to_duckdb_values(&params) {
                    Ok(values) => {
                        let refs: Vec<&dyn duckdb::ToSql> =
                            values.iter().map(|v| v as &dyn duckdb::ToSql).collect();
                        match stmt.query_arrow(refs.as_slice()) {
                            Ok(r) => r,
                            Err(e) => {
                                let _ = schema_tx.send(Err(e.to_string()));
                                return;
                            }
                        }
                    }
                    Err(e) => {
                        let _ = schema_tx.send(Err(e));
                        return;
                    }
                }
            };

            let schema = result.get_schema();
            if schema_tx.send(Ok(schema)).is_err() {
                return; // receiver dropped
            }

            for batch in result {
                if batch_tx.blocking_send(batch).is_err() {
                    break; // receiver dropped (client disconnected)
                }
            }
            // guard (OwnedMutexGuard) + _permit drop here — connection + gate released
        });

        let schema = schema_rx
            .await
            .map_err(|_| Status::internal("Query streaming failed: channel closed"))?
            .map_err(Status::internal)?;

        Ok((schema, ReceiverStream::new(batch_rx)))
    }

    /// Execute a metadata query with direct DuckDB Value parameters (no Arrow RecordBatch overhead).
    async fn execute_metadata_query(
        &self,
        sql: &str,
        params: Vec<duckdb::types::Value>,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>), Status> {
        let conn = self.pool.get().await
            .map_err(|e| Status::internal(format!("Pool acquire error: {e}")))?;
        let sql = sql.to_string();

        tokio::task::spawn_blocking(move || -> Result<(Arc<Schema>, Vec<RecordBatch>), String> {
            let mut stmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
            let refs: Vec<&dyn duckdb::ToSql> =
                params.iter().map(|v| v as &dyn duckdb::ToSql).collect();
            let result = stmt.query_arrow(refs.as_slice()).map_err(|e| e.to_string())?;
            let schema = result.get_schema();
            let batches: Vec<RecordBatch> = result.collect();
            Ok((schema, batches))
        })
        .await
        .map_err(|e| Status::internal(format!("Task join error: {e}")))?
        .map_err(Status::internal)
    }

    /// Execute a DML statement on a specific connection and return affected row count.
    async fn execute_update_on(
        &self,
        sql: &str,
        txn_id: Option<Vec<u8>>,
        params: &[RecordBatch],
    ) -> Result<i64, Status> {
        self.with_timeout(self.execute_update_on_inner(sql, txn_id, params)).await
    }

    /// Inner implementation of execute_update_on (without timeout wrapping).
    async fn execute_update_on_inner(
        &self,
        sql: &str,
        txn_id: Option<Vec<u8>>,
        params: &[RecordBatch],
    ) -> Result<i64, Status> {
        if self.print_queries {
            tracing::info!("[Update] {}", sql);
        }

        // Acquire concurrency gate permit
        let _permit = self.query_gate.acquire().await.map_err(|e| {
            self.metrics.query_gate_rejections_total.inc();
            e
        })?;

        let is_ddl = Self::is_ddl(sql);

        let sql = sql.to_string();
        let params = params.to_vec();

        if let Some(tid) = txn_id {
            // For DDL: acquire DDL mutex and hold it in spawn_blocking
            let ddl_guard = if is_ddl {
                Some(self.ddl_mutex.clone().lock_owned().await)
            } else {
                None
            };

            let entry = self
                .transactions
                .get(&tid)
                .ok_or_else(|| Status::from(FlightSqlError::TransactionNotFound(hex_encode(&tid))))?;
            let guard = entry.connection.clone().lock_owned().await;
            tokio::task::spawn_blocking(move || {
                let _ddl_guard = ddl_guard; // hold DDL mutex during execution
                let result = execute_update_impl(&*guard, &sql, &params);
                drop(guard);
                result
            })
            .await
            .map_err(|e| Status::internal(format!("Task join error: {e}")))?
            .map_err(Status::internal)
        } else {
            // Non-transactional DDL: hold mutex for just this execution
            let _ddl_guard = if is_ddl {
                Some(self.ddl_mutex.lock().await)
            } else {
                None
            };
            self.metrics.pool_borrows_total.inc();
            let conn = self.pool.get().await
                .map_err(|e| Status::internal(format!("Pool acquire error: {e}")))?;
            tokio::task::spawn_blocking(move || {
                execute_update_impl(&conn, &sql, &params)
            })
            .await
            .map_err(|e| Status::internal(format!("Task join error: {e}")))?
            .map_err(Status::internal)
        }
    }
}

/// Execute a query on a connection, optionally binding parameters from RecordBatches.
fn execute_query_impl(
    conn: &Connection,
    sql: &str,
    params: &[RecordBatch],
) -> Result<(Arc<Schema>, Vec<RecordBatch>), String> {
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;

    let result = if params.is_empty() {
        stmt.query_arrow([]).map_err(|e| e.to_string())?
    } else {
        let values = arrow_params_to_duckdb_values(params)?;
        let refs: Vec<&dyn duckdb::ToSql> = values.iter().map(|v| v as &dyn duckdb::ToSql).collect();
        stmt.query_arrow(refs.as_slice()).map_err(|e| e.to_string())?
    };

    let schema = result.get_schema();
    let batches: Vec<RecordBatch> = result.collect();
    Ok((schema, batches))
}

/// Execute a DML statement on a connection, optionally binding parameters.
fn execute_update_impl(conn: &Connection, sql: &str, params: &[RecordBatch]) -> Result<i64, String> {
    if !params.is_empty() {
        let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
        let values = arrow_params_to_duckdb_values(params)?;
        let refs: Vec<&dyn duckdb::ToSql> = values.iter().map(|v| v as &dyn duckdb::ToSql).collect();
        let result = stmt.query_arrow(refs.as_slice()).map_err(|e| e.to_string())?;
        let batches: Vec<RecordBatch> = result.collect();
        if let Some(batch) = batches.first() {
            if let Some(col) = batch.column_by_name("Count") {
                if let Some(arr) = col.as_any().downcast_ref::<arrow::array::Int64Array>() {
                    if !arr.is_empty() {
                        return Ok(arr.value(0));
                    }
                }
            }
            return Ok(batch.num_rows() as i64);
        }
        return Ok(0);
    }

    let rows = conn.execute(sql, []).map_err(|e| e.to_string())?;
    Ok(rows as i64)
}

/// Convert Arrow RecordBatch params to DuckDB Value types for prepared statement binding.
fn arrow_params_to_duckdb_values(
    params: &[RecordBatch],
) -> Result<Vec<duckdb::types::Value>, String> {
    use arrow::array::*;
    use duckdb::types::Value as DV;

    let batch = match params.first() {
        Some(b) if b.num_rows() > 0 => b,
        _ => return Ok(vec![]),
    };

    tracing::debug!(
        "[Params] {} columns, {} rows, schema: {:?}",
        batch.num_columns(),
        batch.num_rows(),
        batch.schema()
    );

    let mut values = Vec::with_capacity(batch.num_columns());
    for col_idx in 0..batch.num_columns() {
        let col = batch.column(col_idx);

        // NullArray (DataType::Null) means all values are null — ADBC sends None this way.
        // Also check the null bitmap for typed arrays with null values.
        if *col.data_type() == DataType::Null || col.is_null(0) {
            tracing::debug!("[Params] col {} is NULL (type={:?})", col_idx, col.data_type());
            values.push(DV::Null);
            continue;
        }

        let val = match col.data_type() {
            DataType::Boolean => {
                DV::Boolean(col.as_any().downcast_ref::<BooleanArray>().unwrap().value(0))
            }
            DataType::Int8 => {
                DV::TinyInt(col.as_any().downcast_ref::<Int8Array>().unwrap().value(0))
            }
            DataType::Int16 => {
                DV::SmallInt(col.as_any().downcast_ref::<Int16Array>().unwrap().value(0))
            }
            DataType::Int32 => {
                DV::Int(col.as_any().downcast_ref::<Int32Array>().unwrap().value(0))
            }
            DataType::Int64 => {
                DV::BigInt(col.as_any().downcast_ref::<Int64Array>().unwrap().value(0))
            }
            DataType::UInt8 => {
                DV::UTinyInt(col.as_any().downcast_ref::<UInt8Array>().unwrap().value(0))
            }
            DataType::UInt16 => {
                DV::USmallInt(col.as_any().downcast_ref::<UInt16Array>().unwrap().value(0))
            }
            DataType::UInt32 => {
                DV::UInt(col.as_any().downcast_ref::<UInt32Array>().unwrap().value(0))
            }
            DataType::UInt64 => {
                DV::UBigInt(col.as_any().downcast_ref::<UInt64Array>().unwrap().value(0))
            }
            DataType::Float32 => {
                DV::Float(col.as_any().downcast_ref::<Float32Array>().unwrap().value(0))
            }
            DataType::Float64 => {
                DV::Double(col.as_any().downcast_ref::<Float64Array>().unwrap().value(0))
            }
            DataType::Utf8 => DV::Text(
                col.as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(0)
                    .to_string(),
            ),
            DataType::LargeUtf8 => DV::Text(
                col.as_any()
                    .downcast_ref::<LargeStringArray>()
                    .unwrap()
                    .value(0)
                    .to_string(),
            ),
            other => {
                // Fallback: convert to string representation
                let s = arrow::util::display::array_value_to_string(col, 0)
                    .map_err(|e| format!("Display param: {e}"))?;
                tracing::warn!("Param bound as string fallback from type {:?}", other);
                DV::Text(s)
            }
        };
        values.push(val);
    }
    Ok(values)
}

/// Get both the dataset schema and parameter schema for a prepared statement
/// using the DuckDB C API on the shared database instance.
fn get_prepared_schemas(
    db_raw: libduckdb_sys::duckdb_database,
    sql: &str,
) -> Result<(Arc<Schema>, Arc<Schema>), String> {
    use std::ffi::CString;
    use std::ptr;

    unsafe {
        // Create a temporary connection on the shared database
        let mut conn: libduckdb_sys::duckdb_connection = ptr::null_mut();
        let r = libduckdb_sys::duckdb_connect(db_raw, &mut conn);
        if r != libduckdb_sys::DuckDBSuccess {
            return Err("Failed to connect for schema introspection".to_string());
        }

        let mut prepared: libduckdb_sys::duckdb_prepared_statement = ptr::null_mut();
        let c_sql = CString::new(sql).map_err(|e| e.to_string())?;
        let r = libduckdb_sys::duckdb_prepare(conn, c_sql.as_ptr(), &mut prepared);
        if r != libduckdb_sys::DuckDBSuccess {
            let err_msg = {
                let err_ptr = libduckdb_sys::duckdb_prepare_error(prepared);
                if err_ptr.is_null() {
                    "Unknown prepare error".to_string()
                } else {
                    std::ffi::CStr::from_ptr(err_ptr)
                        .to_string_lossy()
                        .to_string()
                }
            };
            libduckdb_sys::duckdb_destroy_prepare(&mut prepared);
            libduckdb_sys::duckdb_disconnect(&mut conn);
            return Err(format!("Prepare failed: {err_msg}"));
        }

        // --- Dataset schema ---
        let dataset_schema = {
            let col_count =
                libduckdb_sys::duckdb_prepared_statement_column_count(prepared) as usize;
            let mut fields = Vec::with_capacity(col_count);
            for i in 0..col_count {
                let name_ptr =
                    libduckdb_sys::duckdb_prepared_statement_column_name(prepared, i as u64);
                let name = if name_ptr.is_null() {
                    format!("col{}", i)
                } else {
                    let cstr = std::ffi::CStr::from_ptr(name_ptr);
                    let name = cstr.to_string_lossy().to_string();
                    libduckdb_sys::duckdb_free(name_ptr as *mut std::ffi::c_void);
                    name
                };

                let logical_type = libduckdb_sys::duckdb_prepared_statement_column_logical_type(
                    prepared, i as u64,
                );
                let arrow_type = if logical_type.is_null() {
                    DataType::Utf8
                } else {
                    let type_id = libduckdb_sys::duckdb_get_type_id(logical_type);
                    let t = duckdb_type_to_arrow(type_id, logical_type);
                    libduckdb_sys::duckdb_destroy_logical_type(
                        &mut (logical_type as libduckdb_sys::duckdb_logical_type),
                    );
                    t
                };
                fields.push(Field::new(name, arrow_type, true));
            }
            Arc::new(Schema::new(fields))
        };

        // --- Parameter schema ---
        let param_count = libduckdb_sys::duckdb_nparams(prepared) as usize;
        let parameter_schema = if param_count == 0 {
            Arc::new(Schema::empty())
        } else {
            let mut fields = Vec::with_capacity(param_count);
            for i in 0..param_count {
                let field_name = format!("{}", i);
                // DuckDB C API: param_idx is 1-based
                let logical_type =
                    libduckdb_sys::duckdb_param_logical_type(prepared, (i + 1) as u64);

                let arrow_type = if logical_type.is_null() {
                    DataType::Utf8
                } else {
                    let type_id = libduckdb_sys::duckdb_get_type_id(logical_type);
                    let t = duckdb_type_to_arrow(type_id, logical_type);
                    libduckdb_sys::duckdb_destroy_logical_type(
                        &mut (logical_type as libduckdb_sys::duckdb_logical_type),
                    );
                    t
                };

                fields.push(Field::new(field_name, arrow_type, true));
            }
            Arc::new(Schema::new(fields))
        };

        libduckdb_sys::duckdb_destroy_prepare(&mut prepared);
        libduckdb_sys::duckdb_disconnect(&mut conn);

        Ok((dataset_schema, parameter_schema))
    }
}

/// Convert a DuckDB type ID to an Arrow DataType.
unsafe fn duckdb_type_to_arrow(
    type_id: duckdb::ffi::DUCKDB_TYPE,
    logical_type: duckdb::ffi::duckdb_logical_type,
) -> DataType {
    use duckdb::ffi::*;

    match type_id {
        DUCKDB_TYPE_DUCKDB_TYPE_BOOLEAN => DataType::Boolean,
        DUCKDB_TYPE_DUCKDB_TYPE_TINYINT => DataType::Int8,
        DUCKDB_TYPE_DUCKDB_TYPE_SMALLINT => DataType::Int16,
        DUCKDB_TYPE_DUCKDB_TYPE_INTEGER => DataType::Int32,
        DUCKDB_TYPE_DUCKDB_TYPE_BIGINT => DataType::Int64,
        DUCKDB_TYPE_DUCKDB_TYPE_UTINYINT => DataType::UInt8,
        DUCKDB_TYPE_DUCKDB_TYPE_USMALLINT => DataType::UInt16,
        DUCKDB_TYPE_DUCKDB_TYPE_UINTEGER => DataType::UInt32,
        DUCKDB_TYPE_DUCKDB_TYPE_UBIGINT => DataType::UInt64,
        DUCKDB_TYPE_DUCKDB_TYPE_FLOAT => DataType::Float32,
        DUCKDB_TYPE_DUCKDB_TYPE_DOUBLE => DataType::Float64,
        DUCKDB_TYPE_DUCKDB_TYPE_VARCHAR => DataType::Utf8,
        DUCKDB_TYPE_DUCKDB_TYPE_BLOB => DataType::Binary,
        DUCKDB_TYPE_DUCKDB_TYPE_DATE => DataType::Date32,
        DUCKDB_TYPE_DUCKDB_TYPE_TIME => DataType::Time64(TimeUnit::Microsecond),
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP => DataType::Timestamp(TimeUnit::Microsecond, None),
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ => {
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        }
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_S => DataType::Timestamp(TimeUnit::Second, None),
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_MS => DataType::Timestamp(TimeUnit::Millisecond, None),
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_NS => DataType::Timestamp(TimeUnit::Nanosecond, None),
        DUCKDB_TYPE_DUCKDB_TYPE_INTERVAL => {
            DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano)
        }
        DUCKDB_TYPE_DUCKDB_TYPE_DECIMAL => {
            let width = duckdb_decimal_width(logical_type);
            let scale = duckdb_decimal_scale(logical_type);
            if width <= 38 {
                DataType::Decimal128(width, scale as i8)
            } else {
                DataType::Decimal256(width, scale as i8)
            }
        }
        DUCKDB_TYPE_DUCKDB_TYPE_UUID => DataType::Utf8,
        DUCKDB_TYPE_DUCKDB_TYPE_HUGEINT => DataType::Decimal128(38, 0),
        _ => DataType::Utf8,
    }
}

/// Encode an Arrow Schema to IPC bytes for Flight SQL protocol messages.
fn schema_to_ipc_bytes(schema: &Schema) -> Result<bytes::Bytes, Status> {
    let options = IpcWriteOptions::default();
    let IpcMessage(bytes) = SchemaAsIpc::new(schema, &options)
        .try_into()
        .map_err(|e: arrow::error::ArrowError| {
            Status::internal(format!("Schema IPC encode: {e}"))
        })?;
    Ok(bytes.into())
}

// ---- FlightSqlService implementation ----

#[tonic::async_trait]
impl FlightSqlService for DuckDBFlightSqlServer {
    type FlightService = DuckDBFlightSqlServer;

    // ---- Handshake ----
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

    // ---- SqlInfo (server capabilities) ----
    async fn get_flight_info_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let flight_descriptor = request.into_inner();
        let ticket = Ticket::new(query.as_any().encode_to_vec());
        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let flight_info = FlightInfo::new()
            .try_with_schema(query.into_builder(&SQL_INFO_DATA).schema().as_ref())
            .map_err(|e| Status::internal(format!("Unable to encode schema: {e}")))?
            .with_endpoint(endpoint)
            .with_descriptor(flight_descriptor);

        Ok(Response::new(flight_info))
    }

    async fn do_get_sql_info(
        &self,
        query: CommandGetSqlInfo,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let builder = query.into_builder(&SQL_INFO_DATA);
        let schema = builder.schema();
        let batch = builder.build();
        let encoder_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema.clone())
            .build(futures::stream::once(async { batch }))
            .map_err(Status::from);
        let ka_stream = KeepAliveStream::wrap(Box::pin(encoder_stream), schema);
        Ok(Response::new(Box::pin(ka_stream)))
    }

    // ---- Catalogs ----
    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let fd = request.into_inner();
        let ticket = Ticket::new(query.as_any().encode_to_vec());
        let endpoint = FlightEndpoint::new().with_ticket(ticket);
        let schema = Schema::new(vec![Field::new("catalog_name", DataType::Utf8, false)]);
        let flight_info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_endpoint(endpoint)
            .with_descriptor(fd);
        Ok(Response::new(flight_info))
    }

    async fn do_get_catalogs(
        &self,
        _query: CommandGetCatalogs,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let sql = "SELECT DISTINCT catalog_name FROM information_schema.schemata ORDER BY catalog_name";
        let (_schema, batches) = self.execute_query(sql).await?;
        // Flight SQL spec: catalog_name is NOT NULL
        let expected = Arc::new(Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, false),
        ]));
        let batches = rewrap_batches(&expected, batches);
        let batch_stream = stream::iter(batches.into_iter().map(Ok));
        let encoder_stream = FlightDataEncoderBuilder::new()
            .with_schema(expected.clone())
            .build(batch_stream)
            .map_err(Status::from);
        let ka_stream = KeepAliveStream::wrap(Box::pin(encoder_stream), expected);
        Ok(Response::new(Box::pin(ka_stream)))
    }

    // ---- Schemas ----
    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let fd = request.into_inner();
        let ticket = Ticket::new(query.as_any().encode_to_vec());
        let endpoint = FlightEndpoint::new().with_ticket(ticket);
        let schema = Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, true),
            Field::new("db_schema_name", DataType::Utf8, false),
        ]);
        let flight_info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_endpoint(endpoint)
            .with_descriptor(fd);
        Ok(Response::new(flight_info))
    }

    async fn do_get_schemas(
        &self,
        query: CommandGetDbSchemas,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        use duckdb::types::Value as DV;

        let mut sql = "SELECT catalog_name, schema_name AS db_schema_name FROM information_schema.schemata WHERE 1=1".to_string();
        let mut params: Vec<DV> = Vec::new();

        if let Some(catalog) = &query.catalog {
            sql.push_str(" AND catalog_name = ?");
            params.push(DV::Text(catalog.clone()));
        }
        if let Some(schema_filter) = &query.db_schema_filter_pattern {
            sql.push_str(" AND schema_name LIKE ?");
            params.push(DV::Text(schema_filter.clone()));
        }
        sql.push_str(" ORDER BY catalog_name, db_schema_name");

        let (_schema, batches) = self.execute_metadata_query(&sql, params).await?;
        // Flight SQL spec: db_schema_name is NOT NULL
        let expected = Arc::new(Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, true),
            Field::new("db_schema_name", DataType::Utf8, false),
        ]));
        let batches = rewrap_batches(&expected, batches);
        let batch_stream = stream::iter(batches.into_iter().map(Ok));
        let encoder_stream = FlightDataEncoderBuilder::new()
            .with_schema(expected.clone())
            .build(batch_stream)
            .map_err(Status::from);
        let ka_stream = KeepAliveStream::wrap(Box::pin(encoder_stream), expected);
        Ok(Response::new(Box::pin(ka_stream)))
    }

    // ---- Tables ----
    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let fd = request.into_inner();
        let ticket = Ticket::new(query.as_any().encode_to_vec());
        let endpoint = FlightEndpoint::new().with_ticket(ticket);
        let schema = Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, true),
            Field::new("db_schema_name", DataType::Utf8, true),
            Field::new("table_name", DataType::Utf8, false),
            Field::new("table_type", DataType::Utf8, false),
        ]);
        let flight_info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_endpoint(endpoint)
            .with_descriptor(fd);
        Ok(Response::new(flight_info))
    }

    async fn do_get_tables(
        &self,
        query: CommandGetTables,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        use duckdb::types::Value as DV;

        let mut sql = "SELECT table_catalog AS catalog_name, table_schema AS db_schema_name, table_name, table_type FROM information_schema.tables WHERE 1=1".to_string();
        let mut params: Vec<DV> = Vec::new();

        if let Some(catalog) = &query.catalog {
            sql.push_str(" AND table_catalog = ?");
            params.push(DV::Text(catalog.clone()));
        }
        if let Some(schema_filter) = &query.db_schema_filter_pattern {
            sql.push_str(" AND table_schema LIKE ?");
            params.push(DV::Text(schema_filter.clone()));
        }
        if let Some(table_filter) = &query.table_name_filter_pattern {
            sql.push_str(" AND table_name LIKE ?");
            params.push(DV::Text(table_filter.clone()));
        }
        if !query.table_types.is_empty() {
            let placeholders: Vec<&str> = query.table_types.iter().map(|_| "?").collect();
            sql.push_str(&format!(" AND table_type IN ({})", placeholders.join(", ")));
            for t in &query.table_types {
                params.push(DV::Text(t.clone()));
            }
        }
        sql.push_str(" ORDER BY table_name");

        let (_schema, batches) = self.execute_metadata_query(&sql, params).await?;
        // Flight SQL spec: table_name and table_type are NOT NULL
        let expected = Arc::new(Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, true),
            Field::new("db_schema_name", DataType::Utf8, true),
            Field::new("table_name", DataType::Utf8, false),
            Field::new("table_type", DataType::Utf8, false),
        ]));
        let batches = rewrap_batches(&expected, batches);
        let batch_stream = stream::iter(batches.into_iter().map(Ok));
        let encoder_stream = FlightDataEncoderBuilder::new()
            .with_schema(expected.clone())
            .build(batch_stream)
            .map_err(Status::from);
        let ka_stream = KeepAliveStream::wrap(Box::pin(encoder_stream), expected);
        Ok(Response::new(Box::pin(ka_stream)))
    }

    // ---- Table Types ----
    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let fd = request.into_inner();
        let ticket = Ticket::new(query.as_any().encode_to_vec());
        let endpoint = FlightEndpoint::new().with_ticket(ticket);
        let schema = Schema::new(vec![Field::new("table_type", DataType::Utf8, false)]);
        let flight_info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(e.to_string()))?
            .with_endpoint(endpoint)
            .with_descriptor(fd);
        Ok(Response::new(flight_info))
    }

    async fn do_get_table_types(
        &self,
        _query: CommandGetTableTypes,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let sql = "SELECT DISTINCT table_type FROM information_schema.tables ORDER BY table_type";
        let (_schema, batches) = self.execute_query(sql).await?;
        // Flight SQL spec: table_type is NOT NULL
        let expected = Arc::new(Schema::new(vec![
            Field::new("table_type", DataType::Utf8, false),
        ]));
        let batches = rewrap_batches(&expected, batches);
        let batch_stream = stream::iter(batches.into_iter().map(Ok));
        let encoder_stream = FlightDataEncoderBuilder::new()
            .with_schema(expected.clone())
            .build(batch_stream)
            .map_err(Status::from);
        let ka_stream = KeepAliveStream::wrap(Box::pin(encoder_stream), expected);
        Ok(Response::new(Box::pin(ka_stream)))
    }

    // ---- Statement execution ----
    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let sql = query.query.clone();
        let txn_id = query.transaction_id.as_ref().map(|b| b.to_vec());

        // SQL audit check
        audit_sql(&sql, &self.audit_policy).map_err(Status::from)?;

        // Generate a unique ticket handle
        let ticket_handle = uuid::Uuid::new_v4().to_string();

        let schema = if Self::is_ddl(&sql) {
            // DDL: Skip get_prepared_schemas (which executes DDL on shared_db auto-commit connection).
            // DDL is executed in do_action_create_prepared_statement with DDL mutex serialization.
            // Return empty schema — ADBC doesn't need result schema for DDL.
            Arc::new(Schema::empty())
        } else if let Some(ref tid) = txn_id {
            // Transactional: try prepare-only first (fast, no execution, no caching).
            // This allows DoGet to stream results via channel instead of serving from cache.
            // Falls back to execute+cache for temp tables not visible from C API connection.
            let shared_db = self.shared_db.clone();
            let sql_clone = sql.clone();
            let prepare_result = tokio::task::spawn_blocking(move || {
                get_prepared_schemas(shared_db.raw(), &sql_clone)
            })
            .await
            .map_err(|e| Status::internal(format!("Task join error: {e}")))?;

            match prepare_result {
                Ok((schema, _param_schema)) => schema, // No caching — DoGet will stream
                Err(_) => {
                    // Prepare failed (temp table not visible from C API connection).
                    // Fall back to executing on txn connection and caching.
                    let (schema, batches) =
                        self.execute_query_on(&sql, Some(tid.clone()), &[]).await?;
                    self.results_cache
                        .insert(ticket_handle.as_bytes().to_vec(), (schema.clone(), batches));
                    schema
                }
            }
        } else {
            // Non-transactional: use prepare-only to get schema (avoids DML side effects)
            let shared_db = self.shared_db.clone();
            let sql_clone = sql.clone();
            let (schema, _param_schema) = tokio::task::spawn_blocking(move || {
                get_prepared_schemas(shared_db.raw(), &sql_clone)
            })
            .await
            .map_err(|e| Status::internal(format!("Task join error: {e}")))?
            .map_err(Status::internal)?;
            schema
        };

        // Encode transaction_id + SQL + ticket_handle into statement_handle.
        // Format: "handle:<uuid>|txn:<txn_uuid>|<sql>" or "handle:<uuid>|<sql>"
        let handle = if let Some(tid) = &txn_id {
            let tid_str = String::from_utf8(tid.clone()).unwrap_or_default();
            format!("handle:{}|txn:{}|{}", ticket_handle, tid_str, sql)
        } else {
            format!("handle:{}|{}", ticket_handle, sql)
        };

        let ticket_body = TicketStatementQuery {
            statement_handle: handle.into_bytes().into(),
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

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let handle = String::from_utf8(ticket.statement_handle.to_vec())
            .map_err(|_| Status::internal("Invalid UTF-8 in ticket"))?;

        // Parse handle: "handle:<uuid>|txn:<txn_uuid>|<sql>" or "handle:<uuid>|<sql>" or legacy "<sql>"
        let (ticket_handle, sql, txn_id) = parse_statement_handle(&handle);

        // Check results cache first (populated by get_flight_info_statement for transactional queries)
        if let Some(ticket_key) = &ticket_handle {
            if let Some((_, (schema, batches))) =
                self.results_cache.remove(&ticket_key.as_bytes().to_vec())
            {
                if let Some(tid) = &txn_id {
                    // Hold transaction lock through stream lifetime
                    let entry = self
                        .transactions
                        .get(tid.as_slice())
                        .ok_or_else(|| Status::not_found("Transaction not found"))?;
                    let guard = entry.connection.clone().lock_owned().await;

                    let batch_stream = stream::iter(batches.into_iter().map(Ok));
                    let encoder_stream = FlightDataEncoderBuilder::new()
                        .with_schema(schema.clone())
                        .build(batch_stream)
                        .map_err(|e: arrow_flight::error::FlightError| Status::from(e));

                    let locked_stream = TransactionLockedStream {
                        inner: Box::pin(encoder_stream),
                        _guard: guard,
                    };
                    let ka_stream = KeepAliveStream::wrap(Box::pin(locked_stream), schema);
                    return Ok(Response::new(
                        Box::pin(ka_stream) as <Self as FlightService>::DoGetStream
                    ));
                } else {
                    let batch_stream = stream::iter(batches.into_iter().map(Ok));
                    let encoder_stream = FlightDataEncoderBuilder::new()
                        .with_schema(schema.clone())
                        .build(batch_stream)
                        .map_err(|e: arrow_flight::error::FlightError| Status::from(e));

                    let ka_stream = KeepAliveStream::wrap(Box::pin(encoder_stream), schema);
                    return Ok(Response::new(
                        Box::pin(ka_stream) as <Self as FlightService>::DoGetStream
                    ));
                }
            }
        }

        // No cache hit: execute the query with channel-based streaming
        if let Some(tid) = &txn_id {
            let (schema, batch_stream) =
                self.execute_query_streaming_txn(&sql, tid, &[]).await?;

            let encoder_stream = FlightDataEncoderBuilder::new()
                .with_schema(schema.clone())
                .build(batch_stream.map(Ok))
                .map_err(|e: arrow_flight::error::FlightError| Status::from(e));

            let ka_stream = KeepAliveStream::wrap(Box::pin(encoder_stream), schema);
            Ok(Response::new(
                Box::pin(ka_stream) as <Self as FlightService>::DoGetStream
            ))
        } else {
            let (schema, batch_stream) = self.execute_query_streaming(&sql, &[]).await?;

            let encoder_stream = FlightDataEncoderBuilder::new()
                .with_schema(schema.clone())
                .build(batch_stream.map(Ok))
                .map_err(|e: arrow_flight::error::FlightError| Status::from(e));

            let ka_stream = KeepAliveStream::wrap(Box::pin(encoder_stream), schema);
            Ok(Response::new(
                Box::pin(ka_stream) as <Self as FlightService>::DoGetStream
            ))
        }
    }

    // ---- DML ----
    async fn do_put_statement_update(
        &self,
        ticket: CommandStatementUpdate,
        _request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        // SQL audit check
        audit_sql(&ticket.query, &self.audit_policy).map_err(Status::from)?;

        let txn_id = ticket.transaction_id.as_ref().map(|b| b.to_vec());

        self.execute_update_on(&ticket.query, txn_id, &[]).await
    }

    // ==== Prepared Statements ====

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        _request: Request<Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        // Capacity check
        if self.prepared_statements.len() >= MAX_PREPARED_STATEMENTS {
            return Err(Status::from(FlightSqlError::ResourceExhausted(
                "Too many prepared statements".to_string(),
            )));
        }

        let sql = query.query.clone();
        let txn_id = query.transaction_id.as_ref().map(|b| b.to_vec());

        // SQL audit check
        audit_sql(&sql, &self.audit_policy).map_err(Status::from)?;

        if self.print_queries {
            tracing::info!("[Prepare] {}", sql);
        }

        // DDL: execute immediately (skip get_prepared_schemas which
        // executes DDL on the shared_db auto-commit connection without serialization).
        if Self::is_ddl(&sql) {
            tracing::info!("[DDL] {}", sql);

            if self.run_mode == RunMode::MultiInstance {
                // MultiInstance: CAS three-phase DDL via CatalogManager.
                // CAS uses its own sync connection, independent of client transaction state.
                let mgr = self.catalog_manager.as_ref()
                    .ok_or_else(|| Status::internal("CatalogManager not initialized for multi-instance mode"))?;
                mgr.execute_ddl_cas_bounded(&sql, 15).await
                    .map_err(|e| Status::from(e))?;
            } else {
                // SingleNode: existing ddl_mutex + direct execution
                let _ddl_guard = self.ddl_mutex.lock().await;

                if let Some(ref tid) = txn_id {
                    let entry = self
                        .transactions
                        .get(tid.as_slice())
                        .ok_or_else(|| Status::not_found("Transaction not found for DDL"))?;
                    let guard = entry.connection.clone().lock_owned().await;
                    drop(entry); // release DashMap ref
                    let sql_clone = sql.clone();
                    tokio::task::spawn_blocking(move || {
                        guard.execute_batch(&sql_clone)
                    })
                    .await
                    .map_err(|e| Status::internal(format!("DDL task join error: {e}")))?
                    .map_err(|e| Status::internal(format!("DDL failed: {e}")))?;
                } else {
                    let conn = self.pool.get().await
                        .map_err(|e| Status::internal(format!("Pool acquire for DDL: {e}")))?;
                    let sql_clone = sql.clone();
                    tokio::task::spawn_blocking(move || {
                        conn.execute_batch(&sql_clone)
                    })
                    .await
                    .map_err(|e| Status::internal(format!("DDL task join error: {e}")))?
                    .map_err(|e| Status::internal(format!("DDL failed: {e}")))?;
                }
            }

            // DDL executed — store as prepared statement with empty schemas
            let handle = uuid::Uuid::new_v4().as_bytes().to_vec();
            let empty_schema = Arc::new(Schema::empty());
            let dataset_schema_bytes = schema_to_ipc_bytes(&empty_schema)?;
            let parameter_schema_bytes = schema_to_ipc_bytes(&empty_schema)?;

            self.prepared_statements.insert(
                handle.clone(),
                PreparedEntry {
                    sql,
                    dataset_schema: empty_schema.clone(),
                    parameter_schema: empty_schema,
                    bound_params: None,
                    transaction_id: txn_id,
                    last_used: Instant::now(),
                },
            );
            self.metrics.prepared_statements_active.inc();

            return Ok(ActionCreatePreparedStatementResult {
                prepared_statement_handle: handle.into(),
                dataset_schema: dataset_schema_bytes,
                parameter_schema: parameter_schema_bytes,
            });
        }

        let (dataset_schema, parameter_schema) = if let Some(ref tid) = txn_id {
            // Transactional: must prepare on the transaction connection to see temp tables.
            // Use execute to get dataset schema, and try C API prepare for parameter schema.
            // Fall back to executing on txn connection for dataset schema + empty param schema.
            let sql_clone = sql.clone();
            let shared_db = self.shared_db.clone();

            // Try C API prepare first (for parameter schema) — may fail for temp tables
            let c_api_result = tokio::task::spawn_blocking(move || {
                get_prepared_schemas(shared_db.raw(), &sql_clone)
            })
            .await
            .map_err(|e| Status::internal(format!("Task join error: {e}")))?;

            match c_api_result {
                Ok(schemas) => schemas,
                Err(_) => {
                    // C API prepare failed (temp table not visible on fresh connection).
                    // Only execute SELECT-like queries on the txn connection for schema.
                    // DML must NOT be executed here (ADBC will DoPut it later).
                    let trimmed = sql.trim_start().to_uppercase();
                    let is_read_only = trimmed.starts_with("SELECT")
                        || trimmed.starts_with("WITH")
                        || trimmed.starts_with("EXPLAIN")
                        || trimmed.starts_with("DESCRIBE")
                        || trimmed.starts_with("SHOW")
                        || trimmed.starts_with("TABLE")
                        || trimmed.starts_with("FROM")
                        || trimmed.starts_with("PIVOT")
                        || trimmed.starts_with("UNPIVOT");

                    if is_read_only {
                        let (schema, _batches) =
                            self.execute_query_on(&sql, Some(tid.clone()), &[]).await?;
                        (schema, Arc::new(Schema::empty()))
                    } else {
                        // DML on temp table: return generic DML schema
                        let schema = Arc::new(Schema::new(vec![Field::new(
                            "Count",
                            DataType::Int64,
                            true,
                        )]));
                        (schema, Arc::new(Schema::empty()))
                    }
                }
            }
        } else {
            // Non-transactional: try C API prepare for parameter/dataset schema.
            // Fall back to executing the query for schema if prepare fails (e.g. PIVOT/UNPIVOT).
            let sql_clone = sql.clone();
            let shared_db = self.shared_db.clone();

            let c_api_result =
                tokio::task::spawn_blocking(move || get_prepared_schemas(shared_db.raw(), &sql_clone))
                    .await
                    .map_err(|e| Status::internal(format!("Task join error: {e}")))?;

            match c_api_result {
                Ok(schemas) => schemas,
                Err(_) => {
                    // Prepare failed (e.g. PIVOT/UNPIVOT cannot be prepared).
                    // Execute SELECT-like queries to derive the schema.
                    let trimmed = sql.trim_start().to_uppercase();
                    let is_read_only = trimmed.starts_with("SELECT")
                        || trimmed.starts_with("WITH")
                        || trimmed.starts_with("EXPLAIN")
                        || trimmed.starts_with("DESCRIBE")
                        || trimmed.starts_with("SHOW")
                        || trimmed.starts_with("TABLE")
                        || trimmed.starts_with("FROM")
                        || trimmed.starts_with("PIVOT")
                        || trimmed.starts_with("UNPIVOT");

                    if is_read_only {
                        let (schema, _batches) =
                            self.execute_query_on(&sql, None, &[]).await?;
                        (schema, Arc::new(Schema::empty()))
                    } else {
                        // Non-preparable DML: return a generic count schema.
                        let schema = Arc::new(Schema::new(vec![Field::new(
                            "Count",
                            DataType::Int64,
                            true,
                        )]));
                        (schema, Arc::new(Schema::empty()))
                    }
                }
            }
        };

        let handle = uuid::Uuid::new_v4().as_bytes().to_vec();
        let dataset_schema_bytes = schema_to_ipc_bytes(&dataset_schema)?;
        let parameter_schema_bytes = schema_to_ipc_bytes(&parameter_schema)?;

        self.prepared_statements.insert(
            handle.clone(),
            PreparedEntry {
                sql,
                dataset_schema,
                parameter_schema,
                bound_params: None,
                transaction_id: txn_id,
                last_used: Instant::now(),
            },
        );
        self.metrics.prepared_statements_active.inc();

        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: handle.into(),
            dataset_schema: dataset_schema_bytes,
            parameter_schema: parameter_schema_bytes,
        })
    }

    async fn do_action_close_prepared_statement(
        &self,
        query: ActionClosePreparedStatementRequest,
        _request: Request<Action>,
    ) -> Result<(), Status> {
        let handle = query.prepared_statement_handle.to_vec();
        if self.prepared_statements.remove(&handle).is_some() {
            self.metrics.prepared_statements_active.dec();
        }
        Ok(())
    }

    async fn get_flight_info_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let handle = query.prepared_statement_handle.to_vec();

        let entry = self
            .prepared_statements
            .get(&handle)
            .ok_or_else(|| Status::not_found("Prepared statement not found"))?;
        let schema = entry.dataset_schema.clone();

        let ticket_cmd = CommandPreparedStatementQuery {
            prepared_statement_handle: handle.into(),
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

    async fn do_get_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let handle = query.prepared_statement_handle.to_vec();

        let (sql, params, txn_id) = {
            let mut entry = self
                .prepared_statements
                .get_mut(&handle)
                .ok_or_else(|| Status::not_found("Prepared statement not found"))?;
            entry.last_used = Instant::now();
            (
                entry.sql.clone(),
                entry.bound_params.clone().unwrap_or_default(),
                entry.transaction_id.clone(),
            )
        };

        if let Some(tid) = &txn_id {
            // Transaction query: stream via channel (guard held in spawn_blocking)
            let (schema, batch_stream) =
                self.execute_query_streaming_txn(&sql, tid, &params).await?;

            let encoder_stream = FlightDataEncoderBuilder::new()
                .with_schema(schema.clone())
                .build(batch_stream.map(Ok))
                .map_err(|e: arrow_flight::error::FlightError| Status::from(e));

            let ka_stream = KeepAliveStream::wrap(Box::pin(encoder_stream), schema);
            Ok(Response::new(
                Box::pin(ka_stream) as <Self as FlightService>::DoGetStream
            ))
        } else {
            let (schema, batch_stream) = self.execute_query_streaming(&sql, &params).await?;

            let encoder_stream = FlightDataEncoderBuilder::new()
                .with_schema(schema.clone())
                .build(batch_stream.map(Ok))
                .map_err(|e: arrow_flight::error::FlightError| Status::from(e));

            let ka_stream = KeepAliveStream::wrap(Box::pin(encoder_stream), schema);
            Ok(Response::new(
                Box::pin(ka_stream) as <Self as FlightService>::DoGetStream
            ))
        }
    }

    async fn do_put_prepared_statement_query(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<DoPutPreparedStatementResult, Status> {
        let handle = query.prepared_statement_handle.to_vec();

        let batches = collect_flight_data_batches(request).await?;

        if let Some(mut entry) = self.prepared_statements.get_mut(&handle) {
            entry.bound_params = Some(batches);
            entry.last_used = Instant::now();
        } else {
            return Err(Status::not_found("Prepared statement not found"));
        }

        Ok(DoPutPreparedStatementResult {
            prepared_statement_handle: None,
        })
    }

    async fn do_put_prepared_statement_update(
        &self,
        query: CommandPreparedStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let handle = query.prepared_statement_handle.to_vec();

        let batches = collect_flight_data_batches(request).await?;

        let (sql, txn_id, params) = {
            let mut entry = self
                .prepared_statements
                .get_mut(&handle)
                .ok_or_else(|| Status::not_found("Prepared statement not found"))?;
            entry.last_used = Instant::now();
            // Use batches from the request if available, otherwise fall back to bound_params
            let params = if batches.is_empty() {
                entry.bound_params.clone().unwrap_or_default()
            } else {
                batches
            };
            (entry.sql.clone(), entry.transaction_id.clone(), params)
        };

        // SQL audit check on the cached SQL
        audit_sql(&sql, &self.audit_policy).map_err(Status::from)?;

        self.execute_update_on(&sql, txn_id, &params).await
    }

    // ==== Transactions ====

    async fn do_action_begin_transaction(
        &self,
        _query: ActionBeginTransactionRequest,
        _request: Request<Action>,
    ) -> Result<ActionBeginTransactionResult, Status> {
        // Capacity check
        if self.transactions.len() >= MAX_OPEN_TRANSACTIONS {
            return Err(Status::from(FlightSqlError::ResourceExhausted(
                "Too many open transactions".to_string(),
            )));
        }

        let txn_id = uuid::Uuid::new_v4().to_string().into_bytes();

        let conn = self.open_new_connection()?;

        conn.execute_batch("BEGIN TRANSACTION")
            .map_err(|e| Status::internal(format!("BEGIN TRANSACTION failed: {e}")))?;

        tracing::info!("Transaction started: {}", hex_encode(&txn_id));

        self.transactions.insert(
            txn_id.clone(),
            TransactionEntry {
                connection: Arc::new(tokio::sync::Mutex::new(conn)),
                created_at: Instant::now(),
            },
        );
        self.metrics.transactions_active.inc();
        self.metrics.transactions_total.inc();

        Ok(ActionBeginTransactionResult {
            transaction_id: txn_id.into(),
        })
    }

    async fn do_action_end_transaction(
        &self,
        query: ActionEndTransactionRequest,
        _request: Request<Action>,
    ) -> Result<(), Status> {
        let txn_id = query.transaction_id.to_vec();
        let action =
            EndTransaction::try_from(query.action).unwrap_or(EndTransaction::Unspecified);

        let sql = match action {
            EndTransaction::Commit => "COMMIT",
            EndTransaction::Rollback => "ROLLBACK",
            _ => return Err(Status::invalid_argument("Unknown transaction action")),
        };

        // Get the connection Arc before removing from map
        let conn_arc = {
            let entry = self
                .transactions
                .get(&txn_id)
                .ok_or_else(|| Status::not_found("Transaction not found"))?;
            entry.connection.clone()
        };

        // Acquire the lock — this waits for any active TransactionLockedStream to finish
        let guard = conn_arc.lock_owned().await;

        tracing::info!("Transaction {}: {}", sql, hex_encode(&txn_id));

        // Execute COMMIT/ROLLBACK while holding the lock
        let sql_owned = sql.to_string();
        let result = tokio::task::spawn_blocking(move || {
            guard.execute_batch(&sql_owned)
        })
        .await
        .map_err(|e| Status::internal(format!("Task join error: {e}")))?
        .map_err(|e| Status::internal(format!("{sql} failed: {e}")))?;

        // Remove from map after successful commit/rollback.
        // This also drops the DDL guard (if held), releasing the DDL mutex
        // AFTER the COMMIT has completed — ensuring full DDL→COMMIT serialization.
        self.transactions.remove(&txn_id);
        self.metrics.transactions_active.dec();

        Ok(result)
    }

    /// Handle unknown action types — log and handle SetSessionOptions for ADBC compatibility.
    async fn do_action_fallback(
        &self,
        request: Request<Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let action_type = &request.get_ref().r#type;
        tracing::warn!("[do_action_fallback] Unhandled action type: {}", action_type);

        // SetSessionOptions is not in arrow-flight v56 but ADBC sends it as DoAction
        // Return empty success so ADBC doesn't error out
        if action_type == "SetSessionOptions" {
            tracing::info!("[SetSessionOptions] Acknowledged (no-op)");
            return Ok(Response::new(Box::pin(futures::stream::empty())));
        }

        Err(Status::invalid_argument(format!(
            "do_action: The defined request is invalid: {:?}",
            action_type
        )))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

/// Collect RecordBatches from a PeekableFlightDataStream (used for parameter binding).
async fn collect_flight_data_batches(
    request: Request<PeekableFlightDataStream>,
) -> Result<Vec<RecordBatch>, Status> {
    use arrow_flight::decode::FlightRecordBatchStream;

    let stream = request.into_inner();
    let mut decoder = FlightRecordBatchStream::new_from_flight_data(
        stream.map_err(|e| arrow_flight::error::FlightError::Tonic(Box::new(e))),
    );

    let mut batches = Vec::new();
    while let Some(batch) = decoder
        .try_next()
        .await
        .map_err(|e| Status::internal(format!("Decode flight data: {e}")))?
    {
        batches.push(batch);
    }
    Ok(batches)
}

/// Re-wrap RecordBatches with the expected Flight SQL schema (fix nullability metadata).
fn rewrap_batches(schema: &Arc<Schema>, batches: Vec<RecordBatch>) -> Vec<RecordBatch> {
    batches
        .into_iter()
        .filter_map(|b| RecordBatch::try_new(schema.clone(), b.columns().to_vec()).ok())
        .collect()
}

/// Parse statement handle format: "handle:<uuid>|txn:<txn_uuid>|<sql>" or "handle:<uuid>|<sql>" or legacy "<sql>"
/// Returns (ticket_handle, sql, txn_id)
fn parse_statement_handle(handle: &str) -> (Option<String>, String, Option<Vec<u8>>) {
    if let Some(rest) = handle.strip_prefix("handle:") {
        if let Some((ticket_uuid, remainder)) = rest.split_once('|') {
            if let Some(rest2) = remainder.strip_prefix("txn:") {
                if let Some((tid_str, sql)) = rest2.split_once('|') {
                    return (
                        Some(ticket_uuid.to_string()),
                        sql.to_string(),
                        Some(tid_str.as_bytes().to_vec()),
                    );
                }
            }
            return (Some(ticket_uuid.to_string()), remainder.to_string(), None);
        }
    }
    // Legacy format: "txn:<uuid>|<sql>" or just "<sql>"
    if let Some(rest) = handle.strip_prefix("txn:") {
        if let Some((tid_str, sql)) = rest.split_once('|') {
            return (None, sql.to_string(), Some(tid_str.as_bytes().to_vec()));
        }
    }
    (None, handle.to_string(), None)
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

// ---- Unit Tests ----

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::*;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use std::sync::Arc;

    // ---- hex_encode ----

    #[test]
    fn test_hex_encode_empty() {
        assert_eq!(hex_encode(&[]), "");
    }

    #[test]
    fn test_hex_encode_bytes() {
        assert_eq!(hex_encode(&[0xde, 0xad, 0xbe, 0xef]), "deadbeef");
        assert_eq!(hex_encode(&[0x00, 0xff]), "00ff");
    }

    // ---- parse_statement_handle ----

    #[test]
    fn test_parse_handle_with_txn() {
        let handle = "handle:abc-123|txn:txn-456|SELECT 1";
        let (ticket, sql, txn_id) = parse_statement_handle(handle);
        assert_eq!(ticket.unwrap(), "abc-123");
        assert_eq!(sql, "SELECT 1");
        assert_eq!(txn_id.unwrap(), b"txn-456");
    }

    #[test]
    fn test_parse_handle_without_txn() {
        let handle = "handle:abc-123|SELECT * FROM t";
        let (ticket, sql, txn_id) = parse_statement_handle(handle);
        assert_eq!(ticket.unwrap(), "abc-123");
        assert_eq!(sql, "SELECT * FROM t");
        assert!(txn_id.is_none());
    }

    #[test]
    fn test_parse_handle_legacy_sql_only() {
        let handle = "SELECT 1";
        let (ticket, sql, txn_id) = parse_statement_handle(handle);
        assert!(ticket.is_none());
        assert_eq!(sql, "SELECT 1");
        assert!(txn_id.is_none());
    }

    #[test]
    fn test_parse_handle_legacy_txn_prefix() {
        let handle = "txn:some-id|INSERT INTO t VALUES(1)";
        let (ticket, sql, txn_id) = parse_statement_handle(handle);
        assert!(ticket.is_none());
        assert_eq!(sql, "INSERT INTO t VALUES(1)");
        assert_eq!(txn_id.unwrap(), b"some-id");
    }

    #[test]
    fn test_parse_handle_sql_with_pipes() {
        // SQL containing pipe characters: only first pipe splits txn from sql
        let handle = "handle:h1|txn:t1|SELECT a || b FROM t";
        let (ticket, sql, txn_id) = parse_statement_handle(handle);
        assert_eq!(ticket.unwrap(), "h1");
        // Only the first '|' after "txn:t1" splits — remainder is the SQL
        assert_eq!(sql, "SELECT a || b FROM t");
        assert!(txn_id.is_some());
    }

    // ---- rewrap_batches ----

    #[test]
    fn test_rewrap_batches_changes_nullability() {
        let original_schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true), // nullable
        ]));
        let arr: ArrayRef = Arc::new(StringArray::from(vec!["hello"]));
        let batch = RecordBatch::try_new(original_schema, vec![arr]).unwrap();

        let expected_schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false), // non-nullable
        ]));
        let result = rewrap_batches(&expected_schema, vec![batch]);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].schema(), expected_schema);
    }

    #[test]
    fn test_rewrap_batches_empty() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let result = rewrap_batches(&schema, vec![]);
        assert!(result.is_empty());
    }

    // ---- arrow_params_to_duckdb_values ----

    #[test]
    fn test_arrow_params_empty() {
        let result = arrow_params_to_duckdb_values(&[]).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_arrow_params_null_type() {
        use duckdb::types::Value as DV;

        let schema = Arc::new(Schema::new(vec![Field::new("p0", DataType::Null, true)]));
        let null_arr: ArrayRef = Arc::new(NullArray::new(1));
        let batch = RecordBatch::try_new(schema, vec![null_arr]).unwrap();
        let values = arrow_params_to_duckdb_values(&[batch]).unwrap();
        assert_eq!(values.len(), 1);
        assert!(matches!(values[0], DV::Null));
    }

    #[test]
    fn test_arrow_params_int_types() {
        use duckdb::types::Value as DV;

        let schema = Arc::new(Schema::new(vec![
            Field::new("p0", DataType::Int32, false),
            Field::new("p1", DataType::Int64, false),
            Field::new("p2", DataType::Float64, false),
        ]));
        let col0: ArrayRef = Arc::new(Int32Array::from(vec![42]));
        let col1: ArrayRef = Arc::new(Int64Array::from(vec![999_i64]));
        let col2: ArrayRef = Arc::new(Float64Array::from(vec![3.14]));
        let batch = RecordBatch::try_new(schema, vec![col0, col1, col2]).unwrap();
        let values = arrow_params_to_duckdb_values(&[batch]).unwrap();

        assert_eq!(values.len(), 3);
        assert!(matches!(values[0], DV::Int(42)));
        assert!(matches!(values[1], DV::BigInt(999)));
        if let DV::Double(v) = values[2] {
            assert!((v - 3.14).abs() < 1e-10);
        } else {
            panic!("Expected Double, got {:?}", values[2]);
        }
    }

    #[test]
    fn test_arrow_params_string() {
        use duckdb::types::Value as DV;

        let schema = Arc::new(Schema::new(vec![Field::new("p0", DataType::Utf8, false)]));
        let col: ArrayRef = Arc::new(StringArray::from(vec!["hello"]));
        let batch = RecordBatch::try_new(schema, vec![col]).unwrap();
        let values = arrow_params_to_duckdb_values(&[batch]).unwrap();

        assert_eq!(values.len(), 1);
        assert!(matches!(&values[0], DV::Text(s) if s == "hello"));
    }

    #[test]
    fn test_arrow_params_nullable_int_with_null() {
        use duckdb::types::Value as DV;

        let schema = Arc::new(Schema::new(vec![Field::new("p0", DataType::Int32, true)]));
        let col: ArrayRef = Arc::new(Int32Array::from(vec![None as Option<i32>]));
        let batch = RecordBatch::try_new(schema, vec![col]).unwrap();
        let values = arrow_params_to_duckdb_values(&[batch]).unwrap();

        assert_eq!(values.len(), 1);
        assert!(matches!(values[0], DV::Null));
    }

    #[test]
    fn test_arrow_params_boolean() {
        use duckdb::types::Value as DV;

        let schema = Arc::new(Schema::new(vec![Field::new("p0", DataType::Boolean, false)]));
        let col: ArrayRef = Arc::new(BooleanArray::from(vec![true]));
        let batch = RecordBatch::try_new(schema, vec![col]).unwrap();
        let values = arrow_params_to_duckdb_values(&[batch]).unwrap();

        assert_eq!(values.len(), 1);
        assert!(matches!(values[0], DV::Boolean(true)));
    }

    #[test]
    fn test_arrow_params_unsigned_types() {
        use duckdb::types::Value as DV;

        let schema = Arc::new(Schema::new(vec![
            Field::new("p0", DataType::UInt8, false),
            Field::new("p1", DataType::UInt16, false),
            Field::new("p2", DataType::UInt32, false),
            Field::new("p3", DataType::UInt64, false),
        ]));
        let col0: ArrayRef = Arc::new(UInt8Array::from(vec![10u8]));
        let col1: ArrayRef = Arc::new(UInt16Array::from(vec![200u16]));
        let col2: ArrayRef = Arc::new(UInt32Array::from(vec![3000u32]));
        let col3: ArrayRef = Arc::new(UInt64Array::from(vec![40000u64]));
        let batch = RecordBatch::try_new(schema, vec![col0, col1, col2, col3]).unwrap();
        let values = arrow_params_to_duckdb_values(&[batch]).unwrap();

        assert_eq!(values.len(), 4);
        assert!(matches!(values[0], DV::UTinyInt(10)));
        assert!(matches!(values[1], DV::USmallInt(200)));
        assert!(matches!(values[2], DV::UInt(3000)));
        assert!(matches!(values[3], DV::UBigInt(40000)));
    }

    // ---- duckdb_type_to_arrow ----

    #[test]
    fn test_duckdb_type_mapping_via_c_api() {
        // Test type mapping by actually preparing statements through the C API
        let db = SharedDb::open_in_memory().unwrap();

        let test_cases = vec![
            ("SELECT true::BOOLEAN", DataType::Boolean),
            ("SELECT 1::TINYINT", DataType::Int8),
            ("SELECT 1::SMALLINT", DataType::Int16),
            ("SELECT 1::INTEGER", DataType::Int32),
            ("SELECT 1::BIGINT", DataType::Int64),
            ("SELECT 1::UTINYINT", DataType::UInt8),
            ("SELECT 1::USMALLINT", DataType::UInt16),
            ("SELECT 1::UINTEGER", DataType::UInt32),
            ("SELECT 1::UBIGINT", DataType::UInt64),
            ("SELECT 1.0::FLOAT", DataType::Float32),
            ("SELECT 1.0::DOUBLE", DataType::Float64),
            ("SELECT 'hello'::VARCHAR", DataType::Utf8),
            ("SELECT '\\x00'::BLOB", DataType::Binary),
            ("SELECT CURRENT_DATE", DataType::Date32),
            (
                "SELECT '12:00:00'::TIME",
                DataType::Time64(TimeUnit::Microsecond),
            ),
            (
                "SELECT CURRENT_TIMESTAMP::TIMESTAMP",
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            (
                "SELECT CURRENT_TIMESTAMP::TIMESTAMPTZ",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            ),
        ];

        for (sql, expected_type) in test_cases {
            let (schema, _param_schema) = get_prepared_schemas(db.raw(), sql)
                .unwrap_or_else(|e| panic!("Failed for '{}': {}", sql, e));
            let actual_type = schema.field(0).data_type().clone();
            assert_eq!(
                actual_type, expected_type,
                "Type mismatch for '{}': got {:?}, expected {:?}",
                sql, actual_type, expected_type
            );
        }
    }

    #[test]
    fn test_duckdb_decimal_type() {
        let db = SharedDb::open_in_memory().unwrap();
        let (schema, _) = get_prepared_schemas(db.raw(), "SELECT 1.23::DECIMAL(10,2)").unwrap();
        match schema.field(0).data_type() {
            DataType::Decimal128(p, s) => {
                assert_eq!(*p, 10);
                assert_eq!(*s, 2);
            }
            other => panic!("Expected Decimal128, got {:?}", other),
        }
    }

    #[test]
    fn test_duckdb_interval_type() {
        let db = SharedDb::open_in_memory().unwrap();
        let (schema, _) = get_prepared_schemas(db.raw(), "SELECT INTERVAL '1 day'").unwrap();
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano)
        );
    }

    // ---- get_prepared_schemas ----

    #[test]
    fn test_get_prepared_schemas_simple_select() {
        let db = SharedDb::open_in_memory().unwrap();
        let conn = db.connect().unwrap();
        conn.execute_batch("CREATE TABLE test_schemas (id INTEGER, name VARCHAR, score DOUBLE)")
            .unwrap();

        let (schema, param_schema) =
            get_prepared_schemas(db.raw(), "SELECT * FROM test_schemas").unwrap();

        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(0).data_type(), &DataType::Int32);
        assert_eq!(schema.field(1).name(), "name");
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(2).name(), "score");
        assert_eq!(schema.field(2).data_type(), &DataType::Float64);
        assert_eq!(param_schema.fields().len(), 0);
    }

    #[test]
    fn test_get_prepared_schemas_with_params() {
        let db = SharedDb::open_in_memory().unwrap();
        let conn = db.connect().unwrap();
        conn.execute_batch("CREATE TABLE test_params (id INTEGER, name VARCHAR)")
            .unwrap();

        let (schema, param_schema) =
            get_prepared_schemas(db.raw(), "SELECT * FROM test_params WHERE id = ? AND name = ?")
                .unwrap();

        assert_eq!(schema.fields().len(), 2);
        assert_eq!(param_schema.fields().len(), 2);
        assert_eq!(param_schema.field(0).data_type(), &DataType::Int32);
        assert_eq!(param_schema.field(1).data_type(), &DataType::Utf8);
    }

    #[test]
    fn test_get_prepared_schemas_invalid_sql() {
        let db = SharedDb::open_in_memory().unwrap();
        let result = get_prepared_schemas(db.raw(), "SELECT * FROM nonexistent_table_xyz");
        assert!(result.is_err());
    }

    // ---- schema_to_ipc_bytes ----

    #[test]
    fn test_schema_to_ipc_roundtrip() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let bytes = schema_to_ipc_bytes(&schema).unwrap();
        assert!(!bytes.is_empty());
    }

    // ---- DuckDBFlightSqlServer integration ----

    #[tokio::test]
    async fn test_server_new_in_memory() {
        let server = DuckDBFlightSqlServer::new(":memory:", false, "", false).unwrap();
        // Verify basic query on default connection
        let (schema, batches) = server.execute_query("SELECT 42 AS answer").await.unwrap();
        assert_eq!(schema.field(0).name(), "answer");
        assert_eq!(batches.len(), 1);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(col.value(0), 42);
    }

    #[tokio::test]
    async fn test_server_init_sql() {
        let server = DuckDBFlightSqlServer::new(
            ":memory:",
            false,
            "CREATE TABLE init_test (x INT); INSERT INTO init_test VALUES (1), (2), (3)",
            false,
        )
        .unwrap();
        let (_, batches) = server.execute_query("SELECT COUNT(*) AS cnt FROM init_test").await.unwrap();
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(col.value(0), 3);
    }

    #[tokio::test]
    async fn test_server_execute_query_with_params() {
        let server = DuckDBFlightSqlServer::new(":memory:", false, "", false).unwrap();
        let _ = server
            .execute_query("CREATE TABLE param_test (id INT, name VARCHAR)")
            .await
            .unwrap();
        let _ = server
            .execute_update_on("INSERT INTO param_test VALUES (1, 'alice'), (2, 'bob')", None, &[])
            .await
            .unwrap();

        // Query with Arrow parameter binding
        let param_schema = Arc::new(Schema::new(vec![Field::new("0", DataType::Int32, false)]));
        let param_col: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let param_batch = RecordBatch::try_new(param_schema, vec![param_col]).unwrap();

        let (_, batches) = server
            .execute_query_on("SELECT * FROM param_test WHERE id = ?", None, &[param_batch])
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
    }

    #[tokio::test]
    async fn test_server_execute_update() {
        let server = DuckDBFlightSqlServer::new(":memory:", false, "", false).unwrap();
        let _ = server
            .execute_query("CREATE TABLE update_test (id INT)")
            .await
            .unwrap();
        let rows = server
            .execute_update_on("INSERT INTO update_test VALUES (1), (2)", None, &[])
            .await
            .unwrap();
        assert_eq!(rows, 2);
    }

    #[tokio::test]
    async fn test_server_open_new_connection() {
        let server = DuckDBFlightSqlServer::new(":memory:", false, "", false).unwrap();
        let _ = server
            .execute_query("CREATE TABLE conn_test (id INT)")
            .await
            .unwrap();

        // New connection should see the same catalog
        let conn = server.open_new_connection().unwrap();
        let mut stmt = conn.prepare("SELECT * FROM conn_test").unwrap();
        let result = stmt.query_arrow([]).unwrap();
        let _batches: Vec<RecordBatch> = result.collect();
    }

    // ---- SqlInfo static data ----

    #[test]
    fn test_sql_info_data_loads() {
        // Force lazy initialization and verify it doesn't panic
        let _ = &*SQL_INFO_DATA;
    }

    #[test]
    fn test_sql_keywords_no_duplicates() {
        let mut seen = std::collections::HashSet::new();
        for kw in SQL_KEYWORDS {
            assert!(seen.insert(*kw), "Duplicate keyword: {}", kw);
        }
    }

    #[test]
    fn test_sql_keywords_max_length() {
        // C++ server's test rejects keywords > 30 chars
        for kw in SQL_KEYWORDS {
            assert!(
                kw.len() <= 30,
                "Keyword '{}' is {} chars (max 30)",
                kw,
                kw.len()
            );
        }
    }

    #[test]
    fn test_sql_numeric_functions_no_empty() {
        assert!(!SQL_NUMERIC_FUNCTIONS.is_empty());
        for f in SQL_NUMERIC_FUNCTIONS {
            assert!(!f.is_empty(), "Empty numeric function name");
        }
    }

    #[test]
    fn test_sql_string_functions_no_empty() {
        assert!(!SQL_STRING_FUNCTIONS.is_empty());
        for f in SQL_STRING_FUNCTIONS {
            assert!(!f.is_empty(), "Empty string function name");
        }
    }
}

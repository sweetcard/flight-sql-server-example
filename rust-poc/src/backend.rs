use std::pin::Pin;
use std::sync::{Arc, Mutex};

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
use duckdb::Connection;
use futures::stream;
use futures::{Stream, TryStreamExt};
use once_cell::sync::Lazy;
use prost::Message;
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
    "CURRENT", "CURRENT_CATALOG", "CURRENT_DATE", "CURRENT_DEFAULT_TRANSFORM_GROUP",
    "CURRENT_PATH", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_TIME", "CURRENT_TIMESTAMP",
    "CURRENT_TRANSFORM_GROUP_FOR_TYPE", "CURRENT_USER", "CURSOR", "CYCLE", "DATABASE", "DATE",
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
    "ASCII", "BIT_LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "CONCAT", "CONTAINS", "FORMAT",
    "INITCAP", "INSTR", "LCASE", "LEFT", "LENGTH", "LIKE", "LOCATE", "LOWER", "LPAD", "LTRIM",
    "OCTET_LENGTH", "OVERLAY", "POSITION", "PREFIX", "REPEAT", "REPLACE", "REVERSE", "RIGHT",
    "RPAD", "RTRIM", "STARTS_WITH", "STRIP_ACCENTS", "SUBSTR", "SUBSTRING", "SUFFIX", "TRIM",
    "UCASE", "UNICODE", "UPPER",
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
}

// ---- Transaction store ----
// DuckDB Connection is !Sync, so we wrap it in a Mutex for DashMap.

struct TransactionEntry {
    connection: Mutex<Connection>,
}

// ---- Shared raw database handle (Send+Sync wrapper) ----
// All connections share the same duckdb_database so they see the same catalog.

struct SharedDb(libduckdb_sys::duckdb_database);
unsafe impl Send for SharedDb {}
unsafe impl Sync for SharedDb {}

impl SharedDb {
    fn open(path: &str) -> Result<Self, String> {
        use std::ffi::CString;
        let c_path = CString::new(path).map_err(|e| e.to_string())?;
        let mut db: libduckdb_sys::duckdb_database = std::ptr::null_mut();
        let r = unsafe { libduckdb_sys::duckdb_open(c_path.as_ptr(), &mut db) };
        if r != libduckdb_sys::DuckDBSuccess {
            return Err("Failed to open DuckDB database".to_string());
        }
        Ok(Self(db))
    }

    fn open_in_memory() -> Result<Self, String> {
        Self::open(":memory:")
    }

    /// Create a new duckdb-rs Connection on this shared database instance.
    fn connect(&self) -> Result<Connection, String> {
        unsafe { Connection::open_from_raw(self.0).map_err(|e| e.to_string()) }
    }

    /// Get the raw database handle for C API calls.
    fn raw(&self) -> libduckdb_sys::duckdb_database {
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
    /// Default connection for autocommit queries
    db: Arc<Mutex<Connection>>,
    /// Shared database handle — all connections use this to share the same catalog
    shared_db: Arc<SharedDb>,
    print_queries: bool,
    /// Prepared statements keyed by handle (UUID bytes)
    prepared_statements: DashMap<Vec<u8>, PreparedEntry>,
    /// Active transactions keyed by transaction ID (Arc for sharing with spawn_blocking)
    transactions: Arc<DashMap<Vec<u8>, TransactionEntry>>,
}

impl DuckDBFlightSqlServer {
    pub fn new(
        database_filename: &str,
        _readonly: bool,
        init_sql: &str,
        print_queries: bool,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        // Open shared database instance via C API
        let shared_db = if database_filename.is_empty() || database_filename == ":memory:" {
            SharedDb::open_in_memory()?
        } else {
            SharedDb::open(database_filename)?
        };

        // Create main connection from the shared database
        let conn = shared_db.connect()?;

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
            db: Arc::new(Mutex::new(conn)),
            shared_db: Arc::new(shared_db),
            print_queries,
            prepared_statements: DashMap::new(),
            transactions: Arc::new(DashMap::new()),
        })
    }

    /// Open a new DuckDB connection on the shared database (for transactions).
    fn open_new_connection(&self) -> Result<Connection, Status> {
        self.shared_db
            .connect()
            .map_err(|e| Status::internal(format!("Failed to open connection: {e}")))
    }

    /// Execute a query on the default connection.
    async fn execute_query(&self, sql: &str) -> Result<(Arc<Schema>, Vec<RecordBatch>), Status> {
        self.execute_query_on(sql, None, &[]).await
    }

    /// Execute a query on a specific connection (default or transaction) with optional parameters.
    async fn execute_query_on(
        &self,
        sql: &str,
        txn_id: Option<Vec<u8>>,
        params: &[RecordBatch],
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>), Status> {
        if self.print_queries {
            tracing::info!("[Query] {}", sql);
        }

        let db = self.db.clone();
        let sql = sql.to_string();
        let params = params.to_vec();
        let txn_map = self.transactions.clone();

        tokio::task::spawn_blocking(move || -> Result<(Arc<Schema>, Vec<RecordBatch>), String> {
            if let Some(tid) = txn_id {
                let entry = txn_map.get(&tid).ok_or("Transaction not found")?;
                let conn = entry.connection.lock().map_err(|e| e.to_string())?;
                execute_query_impl(&conn, &sql, &params)
            } else {
                let conn = db.lock().map_err(|e| e.to_string())?;
                execute_query_impl(&conn, &sql, &params)
            }
        })
        .await
        .map_err(|e| Status::internal(format!("Task join error: {e}")))?
        .map_err(Status::internal)
    }

    /// Execute a metadata query with direct DuckDB Value parameters (no Arrow RecordBatch overhead).
    async fn execute_metadata_query(
        &self,
        sql: &str,
        params: Vec<duckdb::types::Value>,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>), Status> {
        let db = self.db.clone();
        let sql = sql.to_string();

        tokio::task::spawn_blocking(move || -> Result<(Arc<Schema>, Vec<RecordBatch>), String> {
            let conn = db.lock().map_err(|e| e.to_string())?;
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
        if self.print_queries {
            tracing::info!("[Update] {}", sql);
        }

        let db = self.db.clone();
        let sql = sql.to_string();
        let params = params.to_vec();
        let txn_map = self.transactions.clone();

        tokio::task::spawn_blocking(move || -> Result<i64, String> {
            if let Some(tid) = txn_id {
                let entry = txn_map.get(&tid).ok_or("Transaction not found")?;
                let conn = entry.connection.lock().map_err(|e| e.to_string())?;
                execute_update_impl(&conn, &sql, &params)
            } else {
                let conn = db.lock().map_err(|e| e.to_string())?;
                execute_update_impl(&conn, &sql, &params)
            }
        })
        .await
        .map_err(|e| Status::internal(format!("Task join error: {e}")))?
        .map_err(Status::internal)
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
        DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP | DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ => {
            DataType::Timestamp(TimeUnit::Microsecond, None)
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
        let stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(futures::stream::once(async { batch }))
            .map_err(Status::from);
        Ok(Response::new(Box::pin(stream)))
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
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(expected)
            .build(batch_stream)
            .map_err(Status::from);
        Ok(Response::new(Box::pin(flight_data_stream)))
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
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(expected)
            .build(batch_stream)
            .map_err(Status::from);
        Ok(Response::new(Box::pin(flight_data_stream)))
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
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(expected)
            .build(batch_stream)
            .map_err(Status::from);
        Ok(Response::new(Box::pin(flight_data_stream)))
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
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(expected)
            .build(batch_stream)
            .map_err(Status::from);
        Ok(Response::new(Box::pin(flight_data_stream)))
    }

    // ---- Statement execution ----
    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let sql = query.query.clone();
        let txn_id = query.transaction_id.as_ref().map(|b| b.to_vec());

        let (schema, _batches) = self.execute_query_on(&sql, txn_id, &[]).await?;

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

    // ---- DML ----
    async fn do_put_statement_update(
        &self,
        ticket: CommandStatementUpdate,
        _request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let txn_id = ticket.transaction_id.as_ref().map(|b| b.to_vec());
        self.execute_update_on(&ticket.query, txn_id, &[]).await
    }

    // ==== Prepared Statements ====

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        _request: Request<Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        let sql = query.query.clone();
        let txn_id = query.transaction_id.as_ref().map(|b| b.to_vec());

        if self.print_queries {
            tracing::info!("[Prepare] {}", sql);
        }

        let sql_clone = sql.clone();
        let shared_db = self.shared_db.clone();

        let (dataset_schema, parameter_schema) = tokio::task::spawn_blocking(move || {
            get_prepared_schemas(shared_db.raw(), &sql_clone)
        })
        .await
        .map_err(|e| Status::internal(format!("Task join error: {e}")))?
        .map_err(Status::internal)?;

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
            },
        );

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
        self.prepared_statements.remove(&handle);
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
            let entry = self
                .prepared_statements
                .get(&handle)
                .ok_or_else(|| Status::not_found("Prepared statement not found"))?;
            (
                entry.sql.clone(),
                entry.bound_params.clone().unwrap_or_default(),
                entry.transaction_id.clone(),
            )
        };

        let (schema, batches) = self.execute_query_on(&sql, txn_id, &params).await?;

        let batch_stream = stream::iter(batches.into_iter().map(Ok));
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batch_stream)
            .map_err(|e: arrow_flight::error::FlightError| Status::from(e));

        Ok(Response::new(
            Box::pin(flight_data_stream) as <Self as FlightService>::DoGetStream
        ))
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
            let entry = self
                .prepared_statements
                .get(&handle)
                .ok_or_else(|| Status::not_found("Prepared statement not found"))?;
            // Use batches from the request if available, otherwise fall back to bound_params
            let params = if batches.is_empty() {
                entry.bound_params.clone().unwrap_or_default()
            } else {
                batches
            };
            (entry.sql.clone(), entry.transaction_id.clone(), params)
        };

        self.execute_update_on(&sql, txn_id, &params).await
    }

    // ==== Transactions ====

    async fn do_action_begin_transaction(
        &self,
        _query: ActionBeginTransactionRequest,
        _request: Request<Action>,
    ) -> Result<ActionBeginTransactionResult, Status> {
        let txn_id = uuid::Uuid::new_v4().as_bytes().to_vec();

        let conn = self.open_new_connection()?;

        conn.execute_batch("BEGIN TRANSACTION")
            .map_err(|e| Status::internal(format!("BEGIN TRANSACTION failed: {e}")))?;

        tracing::info!("Transaction started: {}", hex_encode(&txn_id));

        self.transactions.insert(
            txn_id.clone(),
            TransactionEntry {
                connection: Mutex::new(conn),
            },
        );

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
        let action = EndTransaction::try_from(query.action)
            .unwrap_or(EndTransaction::Unspecified);

        let (_, entry) = self
            .transactions
            .remove(&txn_id)
            .ok_or_else(|| Status::not_found("Transaction not found"))?;

        let sql = match action {
            EndTransaction::Commit => "COMMIT",
            EndTransaction::Rollback => "ROLLBACK",
            _ => return Err(Status::invalid_argument("Unknown transaction action")),
        };

        tracing::info!("Transaction {}: {}", sql, hex_encode(&txn_id));

        let conn = entry
            .connection
            .lock()
            .map_err(|e| Status::internal(format!("Lock error: {e}")))?;
        conn.execute_batch(sql)
            .map_err(|e| Status::internal(format!("{sql} failed: {e}")))?;

        Ok(())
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

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

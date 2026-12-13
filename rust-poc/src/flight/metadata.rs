use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Array, Int16Array, RecordBatch, StringArray};
use arrow_flight::sql::metadata::{GetTablesBuilder, SqlInfoData, SqlInfoDataBuilder};
use arrow_flight::sql::{
    CommandGetCatalogs, CommandGetCrossReference, CommandGetDbSchemas, CommandGetExportedKeys,
    CommandGetImportedKeys, CommandGetPrimaryKeys, CommandGetSqlInfo, CommandGetTableTypes,
    CommandGetTables, ProstMessageExt, SqlInfo, SqlSupportedTransaction,
};
use arrow_flight::{FlightDescriptor, FlightEndpoint, FlightInfo, Ticket};
use arrow_schema::{DataType, Field, Schema};
use duckdb::types::Value as DV;
use prost::Message;
use tokio::sync::oneshot;
use tonic::{Request, Response, Status};

use crate::config::sanitize_error_message;
use crate::engine::executor::{
    await_with_deadline, compute_deadline, ConnCancelGuard, Executor,
};
use crate::engine::params::validate_schema_nesting_and_bytes;
use crate::engine::readonly_exec::{
    RawPreparedStmt, ReadOnlySnapshotCache, ReadOnlyTxnRollbackGuard,
};
use crate::engine::schema::{hydrate_schema_for_flight, introspect_table_schema_cached};
use crate::engine::spool::MemoryReservation;
use crate::flight::statement::encode_vec_batches_reserved;
use crate::run_mode::RunMode;

static SQL_KEYWORDS: &[&str] = &[
    "ABS", "ADD", "ALL", "ALLOCATE", "ALTER", "AND", "ANY", "ARE", "ARRAY", "AS", "ASC",
    "ASENSITIVE", "ASYMMETRIC", "AT", "ATOMIC", "AUTHORIZATION", "AVG", "BEGIN", "BETWEEN",
    "BIGINT", "BINARY", "BIT", "BLOB", "BOOLEAN", "BOTH", "BY", "CALL", "CALLED", "CARDINALITY",
    "CASCADE", "CASCADED", "CASE", "CAST", "CEIL", "CEILING", "CHAR", "CHARACTER",
    "CHARACTER_LENGTH", "CHECK", "CLOB", "CLOSE", "COALESCE", "COLLATE", "COLLECT", "COLUMN",
    "COMMIT", "CONCAT", "CONDITION", "CONNECT", "CONSTRAINT", "CONVERT", "COPY", "CORR",
    "CORRESPONDING", "COUNT", "COVAR_POP", "COVAR_SAMP", "CREATE", "CROSS", "CUBE", "CUME_DIST",
    "CURRENT", "CURRENT_CATALOG", "CURRENT_DATE", "CURRENT_PATH", "CURRENT_ROLE",
    "CURRENT_SCHEMA", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER", "CURSOR", "CYCLE",
    "DATABASE", "DATE", "DAY", "DEALLOCATE", "DEC", "DECIMAL", "DECLARE", "DEFAULT", "DELETE",
    "DENSE_RANK", "DEREF", "DESC", "DESCRIBE", "DETERMINISTIC", "DISCONNECT", "DISTINCT", "DO",
    "DOUBLE", "DROP", "DYNAMIC", "EACH", "ELEMENT", "ELSE", "ELSEIF", "END", "ESCAPE", "EVERY",
    "EXCEPT", "EXEC", "EXECUTE", "EXISTS", "EXIT", "EXP", "EXPORT", "EXTERNAL", "EXTRACT",
    "FALSE", "FETCH", "FILTER", "FIRST", "FLOAT", "FLOOR", "FOR", "FOREIGN", "FREE", "FROM",
    "FULL", "FUNCTION", "FUSION", "GET", "GLOBAL", "GO", "GOTO", "GRANT", "GROUP", "GROUPING",
    "HAVING", "HOLD", "HOUR", "IDENTITY", "IF", "IMPORT", "IN", "INDEX", "INDICATOR", "INNER",
    "INOUT", "INPUT", "INSENSITIVE", "INSERT", "INT", "INTEGER", "INTERSECT", "INTERSECTION",
    "INTERVAL", "INTO", "IS", "JOIN", "KEY", "LANGUAGE", "LARGE", "LAST", "LATERAL", "LEADING",
    "LEFT", "LIKE", "LIMIT", "LN", "LOCAL", "LOCALTIME", "LOCALTIMESTAMP", "LOWER", "MAP",
    "MATCH", "MAX", "MEMBER", "MERGE", "METHOD", "MIN", "MINUTE", "MOD", "MODIFIES", "MODULE",
    "MONTH", "MULTISET", "NATIONAL", "NATURAL", "NCHAR", "NCLOB", "NEW", "NEXT", "NO", "NONE",
    "NORMALIZE", "NOT", "NULL", "NULLIF", "NULLS", "NUMERIC", "OCTET_LENGTH", "OF", "OFFSET",
    "OLD", "ON", "ONLY", "OPEN", "OR", "ORDER", "OUT", "OUTER", "OUTPUT", "OVER", "OVERLAPS",
    "OVERLAY", "PARAMETER", "PARTITION", "PERCENTILE_CONT", "PERCENTILE_DISC", "PERCENT_RANK",
    "PIVOT", "POSITION", "POWER", "PRAGMA", "PRECISION", "PREPARE", "PRIMARY", "PROCEDURE",
    "QUALIFY", "RANGE", "RANK", "READ", "READS", "REAL", "RECURSIVE", "REF", "REFERENCES",
    "REFERENCING", "REGR_AVGX", "REGR_AVGY", "REGR_COUNT", "REGR_INTERCEPT", "REGR_R2",
    "REGR_SLOPE", "REGR_SXX", "REGR_SXY", "REGR_SYY", "RELEASE", "REPLACE", "RESET", "RESTRICT",
    "RESULT", "RETURN", "RETURNS", "REVOKE", "RIGHT", "ROLLBACK", "ROLLUP", "ROW", "ROWS",
    "ROW_NUMBER", "SAVEPOINT", "SCHEMA", "SCOPE", "SCROLL", "SEARCH", "SECOND", "SELECT",
    "SENSITIVE", "SEQUENCE", "SESSION", "SESSION_USER", "SET", "SHOW", "SIMILAR", "SMALLINT",
    "SOME", "SPECIFIC", "SPECIFICTYPE", "SQL", "SQLEXCEPTION", "SQLSTATE", "SQLWARNING", "SQRT",
    "START", "STATIC", "STDDEV_POP", "STDDEV_SAMP", "STRUCT", "SUBMULTISET", "SUBSTRING", "SUM",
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

pub fn build_sql_info(readonly: bool, run_mode: RunMode) -> SqlInfoData {
    let mut builder = SqlInfoDataBuilder::new();
    builder.append(SqlInfo::FlightSqlServerName, "DuckDB Flight SQL Server (Rust v2)");
    builder.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
    builder.append(SqlInfo::FlightSqlServerArrowVersion, "60");
    builder.append(
        SqlInfo::FlightSqlServerTransaction,
        SqlSupportedTransaction::Transaction as i32,
    );
    builder.append(SqlInfo::FlightSqlServerSql, true);
    builder.append(SqlInfo::FlightSqlServerReadOnly, readonly);
    builder.append(SqlInfo::FlightSqlServerSubstrait, false);
    builder.append(SqlInfo::FlightSqlServerCancel, false);
    builder.append(SqlInfo::SqlDdlSchema, run_mode == RunMode::SingleNode && !readonly);
    builder.append(SqlInfo::SqlNullOrdering, 0i32); // SQL_NULLS_SORTED_HIGH
    builder.append(SqlInfo::SqlKeywords, SQL_KEYWORDS as &[&str]);
    builder.append(SqlInfo::SqlNumericFunctions, SQL_NUMERIC_FUNCTIONS as &[&str]);
    builder.append(SqlInfo::SqlStringFunctions, SQL_STRING_FUNCTIONS as &[&str]);
    builder.build().expect("SqlInfoData build")
}

pub type DoGetStream = std::pin::Pin<
    Box<dyn futures::Stream<Item = Result<arrow_flight::FlightData, Status>> + Send>,
>;

/// Encode pre-collected metadata batches through the unified budget-aware & metrics-guarded
/// `encode_vec_batches_reserved` pipeline (reserves IPC output buffer overhead per batch and
/// records final `DoGet` status once, closing FA-P1-04 & FA-P2-06).
fn encode_batches_stream_reserved(
    executor: &Executor,
    schema: Arc<Schema>,
    batches: Vec<RecordBatch>,
    reservation: MemoryReservation,
) -> DoGetStream {
    encode_vec_batches_reserved(
        schema,
        batches,
        reservation,
        executor.engine.memory_budget.clone(),
        executor.metrics.clone(),
    )
}

/// Rewrap DuckDB batches into the exact Flight SQL wire schema, returning an explicit error
/// instead of silently dropping batches on schema mismatch (P1-12).
fn rewrap_batches(
    schema: &Arc<Schema>,
    batches: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, Status> {
    batches
        .into_iter()
        .map(|b| {
            RecordBatch::try_new(schema.clone(), b.columns().to_vec())
                .map_err(|e| Status::internal(format!("Metadata batch schema mismatch: {e}")))
        })
        .collect()
}

fn flight_info_for_cmd<M: ProstMessageExt>(
    cmd: &M,
    schema: &Schema,
    fd: FlightDescriptor,
) -> Result<Response<FlightInfo>, Status> {
    let ticket = Ticket::new(cmd.as_any().encode_to_vec());
    let endpoint = FlightEndpoint::new().with_ticket(ticket);
    let info = FlightInfo::new()
        .try_with_schema(schema)
        .map_err(|e| Status::internal(format!("Encode metadata schema: {e}")))?
        .with_endpoint(endpoint)
        .with_descriptor(fd);
    Ok(Response::new(info))
}

// ---- SqlInfo ----

pub fn get_flight_info_sql_info(
    sql_info: &SqlInfoData,
    query: CommandGetSqlInfo,
    request: Request<FlightDescriptor>,
) -> Result<Response<FlightInfo>, Status> {
    let fd = request.into_inner();
    let ticket = Ticket::new(query.as_any().encode_to_vec());
    let schema = query.into_builder(sql_info).schema();
    let info = FlightInfo::new()
        .try_with_schema(schema.as_ref())
        .map_err(|e| Status::internal(e.to_string()))?
        .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
        .with_descriptor(fd);
    Ok(Response::new(info))
}

pub fn do_get_sql_info(
    executor: &Executor,
    sql_info: &SqlInfoData,
    query: CommandGetSqlInfo,
) -> Result<Response<DoGetStream>, Status> {
    let builder = query.into_builder(sql_info);
    let schema = builder.schema();
    let batch = builder.build().map_err(Status::from)?;
    let res = executor
        .engine
        .memory_budget
        .try_reserve(batch.get_array_memory_size().max(64))
        .map_err(Status::resource_exhausted)?;
    Ok(Response::new(encode_batches_stream_reserved(
        executor,
        schema,
        vec![batch],
        res,
    )))
}

// ---- Catalogs ----

fn catalogs_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new(
        "catalog_name",
        DataType::Utf8,
        false,
    )]))
}

pub fn get_flight_info_catalogs(
    query: CommandGetCatalogs,
    request: Request<FlightDescriptor>,
) -> Result<Response<FlightInfo>, Status> {
    flight_info_for_cmd(&query, &catalogs_schema(), request.into_inner())
}

pub async fn do_get_catalogs(
    executor: &Executor,
    client_timeout: Option<Duration>,
) -> Result<Response<DoGetStream>, Status> {
    let sql = "SELECT DISTINCT catalog_name FROM information_schema.schemata ORDER BY catalog_name";
    let (_, batches, reservation) = executor
        .execute_metadata_query(sql, vec![], client_timeout)
        .await?;
    let expected = catalogs_schema();
    let batches = rewrap_batches(&expected, batches)?;
    Ok(Response::new(encode_batches_stream_reserved(
        executor,
        expected,
        batches,
        reservation,
    )))
}

// ---- DbSchemas ----

fn db_schemas_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("catalog_name", DataType::Utf8, true),
        Field::new("db_schema_name", DataType::Utf8, false),
    ]))
}

pub fn get_flight_info_schemas(
    query: CommandGetDbSchemas,
    request: Request<FlightDescriptor>,
) -> Result<Response<FlightInfo>, Status> {
    flight_info_for_cmd(&query, &db_schemas_schema(), request.into_inner())
}

pub async fn do_get_schemas(
    executor: &Executor,
    query: CommandGetDbSchemas,
    client_timeout: Option<Duration>,
) -> Result<Response<DoGetStream>, Status> {
    let mut sql = "SELECT catalog_name, schema_name AS db_schema_name FROM information_schema.schemata WHERE 1=1".to_string();
    let mut params = Vec::new();
    if let Some(catalog) = &query.catalog {
        sql.push_str(" AND catalog_name = ?");
        params.push(DV::Text(catalog.clone()));
    }
    if let Some(schema_filter) = &query.db_schema_filter_pattern {
        sql.push_str(" AND schema_name LIKE ?");
        params.push(DV::Text(schema_filter.clone()));
    }
    sql.push_str(" ORDER BY catalog_name, db_schema_name");

    let (_, batches, reservation) = executor
        .execute_metadata_query(&sql, params, client_timeout)
        .await?;
    let expected = db_schemas_schema();
    let batches = rewrap_batches(&expected, batches)?;
    Ok(Response::new(encode_batches_stream_reserved(
        executor,
        expected,
        batches,
        reservation,
    )))
}

// ---- Tables (with full `include_schema = true` support + per-view fault isolation!) ----

pub fn get_flight_info_tables(
    query: CommandGetTables,
    request: Request<FlightDescriptor>,
    signed: Option<Vec<u8>>,
) -> Result<Response<FlightInfo>, Status> {
    let fd = request.into_inner();
    let ticket = Ticket::new(signed.unwrap_or_else(|| query.as_any().encode_to_vec()));
    let builder: GetTablesBuilder = query.into_builder();
    let schema = builder.schema();
    let info = FlightInfo::new()
        .try_with_schema(schema.as_ref())
        .map_err(|e| Status::internal(e.to_string()))?
        .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
        .with_descriptor(fd);
    Ok(Response::new(info))
}

#[cfg(test)]
pub async fn do_get_tables(
    executor: &Executor,
    query: CommandGetTables,
    timeout: Option<Duration>,
) -> Result<Response<DoGetStream>, Status> {
    do_get_tables_filtered(executor, query, timeout, false).await
}
pub async fn do_get_tables_filtered(
    executor: &Executor,
    query: CommandGetTables,
    client_timeout: Option<Duration>,
    restricted: bool,
) -> Result<Response<DoGetStream>, Status> {
    let deadline = compute_deadline(executor.effective_metadata_timeout(client_timeout));
    let include_schema = query.include_schema;
    let mut sql = "SELECT table_catalog AS catalog_name, table_schema AS db_schema_name, table_name, table_type FROM information_schema.tables WHERE 1=1".to_string();
    if restricted {
        sql.push_str(
            " AND table_catalog=current_database() AND table_schema='main' AND table_type='VIEW'",
        );
    }
    let mut params = Vec::new();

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
    sql.push_str(" ORDER BY table_catalog, table_schema, table_name");

    // FA-P1-04 + FA-P1-07: Single `OwnedSemaphorePermit` moved INTO `spawn_blocking`, ONE frozen
    // `ReadOnlyTxnRollbackGuard` snapshot for BOTH table enumeration AND `include_schema=true`
    // probing (eliminating dual-snapshot drift), incremental `MemoryBudget` reservation across
    // table list + snapshot cache + builder output, and per-row cancel/deadline checks in BOTH
    // schema and non-schema branches!
    let prep_permit = await_with_deadline(
        deadline,
        executor.prepare_semaphore.clone().acquire_owned(),
        "GetTables timed out waiting for metadata concurrency budget",
    )
    .await?
    .map_err(|_| Status::unavailable("Server prepare semaphore closed"))?;

    let (mut cancel_guard, cancel_ctx) = ConnCancelGuard::new_pending();
    let (done_tx, done_rx) = oneshot::channel::<()>();
    cancel_guard.spawn_deadline_watchdog(deadline, done_rx, executor.metrics.clone());

    let engine = executor.engine.clone();
    let memory_budget = executor.engine.memory_budget.clone();
    let join = await_with_deadline(
        deadline,
        tokio::task::spawn_blocking(
            move || -> Result<(Arc<Schema>, RecordBatch, MemoryReservation), Status> {
                let _prep_permit = prep_permit;
                if let Err(st) = cancel_ctx.check_abort(deadline) {
                    let _ = done_tx.send(());
                    return Err(st);
                }

                let mut builder = GetTablesBuilder::new(
                    Option::<String>::None,
                    Option::<String>::None,
                    Option::<String>::None,
                    Vec::<String>::new(),
                    include_schema,
                );
                let empty_schema = Schema::empty();

                let out = (|| -> Result<(Arc<Schema>, RecordBatch, MemoryReservation), Status> {
                    let (raw, _active) = cancel_ctx.open_guarded(&engine)?;
                    let _ro_txn =
                        ReadOnlyTxnRollbackGuard::begin(&raw).map_err(Status::internal)?;

                    let mut work_res = MemoryReservation::empty(memory_budget.clone());

                    // Enumerate matching tables INSIDE the exact same frozen read-only snapshot!
                    let list_stmt = RawPreparedStmt::prepare(&raw, &sql)
                        .map_err(|e| crate::engine::executor::resource_error(&e).unwrap_or_else(|| Status::internal(sanitize_error_message(&e))))?;
                    let mut list_stream = list_stmt
                        .bind_and_execute_streaming_checked(&params, Some(&memory_budget), || {
                            cancel_ctx.check_abort(deadline).map_err(|st| {
                                if st.code() == tonic::Code::DeadlineExceeded {
                                    "INTERRUPT_DEADLINE_EXCEEDED".to_string()
                                } else {
                                    "INTERRUPT_CANCELLED".to_string()
                                }
                            })
                        })
                        .map_err(|e| {
                            if e == "INTERRUPT_DEADLINE_EXCEEDED" {
                                Status::deadline_exceeded("GetTables exceeded metadata timeout")
                            } else if e == "INTERRUPT_CANCELLED" {
                                Status::cancelled("GetTables interrupted")
                            } else if let Some(status) = crate::engine::executor::resource_error(&e) {
                                status
                            } else {
                                Status::internal(sanitize_error_message(&e))
                            }
                        })?;

                    let mut table_rows: Vec<(String, String, String, String)> = Vec::new();
                    for batch_res in &mut list_stream {
                        let batch = batch_res.map_err(|e| {
                            if e.contains("INTERRUPT") || e.contains("Interrupted") {
                                if cancel_ctx.timed_out.load(std::sync::atomic::Ordering::Acquire) {
                                    Status::deadline_exceeded("GetTables exceeded metadata timeout")
                                } else {
                                    Status::cancelled("GetTables interrupted")
                                }
                            } else if let Some(status) = crate::engine::executor::resource_error(&e) {
                                status
                            } else {
                                Status::internal(sanitize_error_message(&e))
                            }
                        })?;
                        cancel_ctx.check_abort(deadline)?;
                        let c_arr = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or_else(|| Status::internal("Expected Utf8 catalog_name"))?;
                        let s_arr = batch
                            .column(1)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or_else(|| Status::internal("Expected Utf8 db_schema_name"))?;
                        let t_arr = batch
                            .column(2)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or_else(|| Status::internal("Expected Utf8 table_name"))?;
                        let tt_arr = batch
                            .column(3)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or_else(|| Status::internal("Expected Utf8 table_type"))?;
                        for row_idx in 0..batch.num_rows() {
                            cancel_ctx.check_abort(deadline)?;
                            let cat = if c_arr.is_null(row_idx) {
                                ""
                            } else {
                                c_arr.value(row_idx)
                            };
                            let sch = if s_arr.is_null(row_idx) {
                                ""
                            } else {
                                s_arr.value(row_idx)
                            };
                            let tbl = t_arr.value(row_idx);
                            let ttype = tt_arr.value(row_idx);
                            if restricted && !engine.managed_views.identity(tbl).is_some_and(|id|id.catalog==cat){continue;}
                            let row_bytes = cat
                                .len()
                                .saturating_add(sch.len())
                                .saturating_add(tbl.len())
                                .saturating_add(ttype.len())
                                .saturating_add(128);
                            work_res
                                .reserve_more(row_bytes)
                                .map_err(Status::resource_exhausted)?;
                            table_rows.push((cat.to_owned(), sch.to_owned(), tbl.to_owned(), ttype.to_owned()));
                        }
                    }
                    drop(list_stream);
                    drop(list_stmt);

                    let mut out_res = MemoryReservation::empty(memory_budget.clone());
                    if include_schema {
                        // FA-P1-04: Lazy, streaming, pre-copy-budgeted snapshot cache owning its
                        // own MemoryReservation for the full lifetime of this GetTables snapshot!
                        let snapshot_cache = ReadOnlySnapshotCache::new_lazy(memory_budget.clone());

                        if table_rows.len()>=64{
                            work_res.reserve_more(table_rows.len().saturating_mul(32)).map_err(Status::resource_exhausted)?;
                            let names:Vec<_>=table_rows.iter().filter(|(_,s,_,t)|s=="main"&&t=="VIEW").map(|(_,_,n,_)|n.as_str()).collect();
                            snapshot_cache.prefetch_main_views(&raw,&names).map_err(|e|crate::engine::executor::resource_error(&e).unwrap_or_else(||Status::internal(sanitize_error_message(&e))))?;
                        }
                        for (cat, sch, tbl, ttype) in table_rows {
                            cancel_ctx.check_abort(deadline)?;
                            let (raw_tbl_schema, _raw_schema_res) = match introspect_table_schema_cached(
                                &raw,
                                &snapshot_cache,
                                if cat.is_empty() { None } else { Some(cat.as_str()) },
                                if sch.is_empty() { None } else { Some(sch.as_str()) },
                                &tbl,
                            ) {
                                Ok((s, res)) => (s, res),
                                Err(e) => {
                                    if e.starts_with("INVALID_ARGUMENT:") {
                                        return Err(Status::invalid_argument(sanitize_error_message(&e)));
                                    }
                                    if let Some(status) = crate::engine::executor::resource_error(&e) {
                                        return Err(status);
                                    }
                                    if e.contains("INTERRUPT") || e.contains("Interrupted") {
                                        if cancel_ctx
                                            .timed_out
                                            .load(std::sync::atomic::Ordering::Acquire)
                                            || deadline
                                                .map(|dl| Instant::now() >= dl)
                                                .unwrap_or(false)
                                        {
                                            return Err(Status::deadline_exceeded(
                                                "GetTables(include_schema=true) exceeded timeout",
                                            ));
                                        }
                                        return Err(Status::cancelled("GetTables interrupted"));
                                    }
                                    tracing::warn!(
                                        catalog = %cat,
                                        schema = %sch,
                                        table = %tbl,
                                        error = %sanitize_error_message(&e),
                                        "Table schema introspection failed during GetTables(include_schema=true); returning empty schema"
                                    );
                                    (
                                        Arc::new(empty_schema.clone()),
                                        MemoryReservation::empty(memory_budget.clone()),
                                    )
                                }
                            };
                            let schema_bytes =
                                validate_schema_nesting_and_bytes(raw_tbl_schema.as_ref())
                                    .map_err(Status::invalid_argument)?;
                            // Budget hydrated schema clone before running `hydrate_schema_for_flight`
                            let _hydrated_res = memory_budget
                                .try_reserve(schema_bytes)
                                .map_err(Status::resource_exhausted)?;
                            let tbl_schema = Arc::new(hydrate_schema_for_flight(raw_tbl_schema.as_ref()));
                            drop(raw_tbl_schema);
                            drop(_raw_schema_res);

                            let append_bytes = cat
                                .len()
                                .saturating_add(sch.len())
                                .saturating_add(tbl.len())
                                .saturating_add(ttype.len())
                                .saturating_add(schema_bytes)
                                .saturating_add(64);
                            out_res
                                .reserve_more(append_bytes)
                                .map_err(Status::resource_exhausted)?;
                            // Reserve transient 3x schema FlatBufferBuilder + copy scratch around
                            // `GetTablesBuilder::append` (which runs `SchemaAsIpc`, FA-P1-04).
                            let transient_enc_bytes = schema_bytes
                                .checked_mul(3)
                                .ok_or_else(|| {
                                    Status::resource_exhausted("GetTables schema encode overflow")
                                })?;
                            let _schema_enc_res = memory_budget
                                .try_reserve(transient_enc_bytes)
                                .map_err(Status::resource_exhausted)?;
                            builder
                                .append(&cat, &sch, &tbl, &ttype, tbl_schema.as_ref())
                                .map_err(|e| {
                                    Status::internal(format!("GetTablesBuilder append: {e}"))
                                })?;
                            drop(_schema_enc_res);
                            drop(tbl_schema);
                            drop(_hydrated_res);
                        }
                    } else {
                        for (cat, sch, tbl, ttype) in table_rows {
                            cancel_ctx.check_abort(deadline)?;
                            let append_bytes = cat
                                .len()
                                .saturating_add(sch.len())
                                .saturating_add(tbl.len())
                                .saturating_add(ttype.len())
                                .saturating_add(64);
                            out_res
                                .reserve_more(append_bytes)
                                .map_err(Status::resource_exhausted)?;
                            builder
                                .append(&cat, &sch, &tbl, &ttype, &empty_schema)
                                .map_err(|e| {
                                    Status::internal(format!("GetTablesBuilder append: {e}"))
                                })?;
                        }
                    }

                    let out_schema = builder.schema();
                    // Reserve transient builder finish copy scratch around `GetTablesBuilder::build`
                    let _build_scratch = memory_budget
                        .try_reserve(out_res.bytes())
                        .map_err(Status::resource_exhausted)?;
                    let batch = builder
                        .build()
                        .map_err(|e| Status::internal(format!("GetTablesBuilder build: {e}")))?;
                    drop(_build_scratch);
                    let actual_bytes = batch.get_array_memory_size().max(64);
                    if actual_bytes > out_res.bytes() {
                        out_res
                            .reserve_more(actual_bytes - out_res.bytes())
                            .map_err(Status::resource_exhausted)?;
                    }
                    drop(work_res);
                    Ok((out_schema, batch, out_res))
                })();
                let _ = done_tx.send(());
                out
            },
        ),
        "GetTables exceeded metadata timeout",
    )
    .await;

    let (schema, batch, reservation) = match join {
        Ok(jr) => {
            cancel_guard.disarm();
            jr.map_err(|e| Status::internal(format!("GetTables join error: {e}")))??
        }
        Err(st) => {
            drop(cancel_guard);
            return Err(st);
        }
    };

    Ok(Response::new(encode_batches_stream_reserved(
        executor,
        schema,
        vec![batch],
        reservation,
    )))
}

// ---- Table Types ----

fn table_types_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new(
        "table_type",
        DataType::Utf8,
        false,
    )]))
}

pub fn get_flight_info_table_types(
    query: CommandGetTableTypes,
    request: Request<FlightDescriptor>,
) -> Result<Response<FlightInfo>, Status> {
    flight_info_for_cmd(&query, &table_types_schema(), request.into_inner())
}

pub async fn do_get_table_types(
    executor: &Executor,
    client_timeout: Option<Duration>,
) -> Result<Response<DoGetStream>, Status> {
    let sql = "SELECT DISTINCT table_type FROM information_schema.tables ORDER BY table_type";
    let (_, batches, reservation) = executor
        .execute_metadata_query(sql, vec![], client_timeout)
        .await?;
    let expected = table_types_schema();
    let batches = rewrap_batches(&expected, batches)?;
    Ok(Response::new(encode_batches_stream_reserved(
        executor,
        expected,
        batches,
        reservation,
    )))
}

// ---- Primary Keys (Apache Arrow Flight SQL CommandGetPrimaryKeys spec, P1-12) ----

fn primary_keys_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("catalog_name", DataType::Utf8, true),
        Field::new("db_schema_name", DataType::Utf8, true),
        Field::new("table_name", DataType::Utf8, false),
        Field::new("column_name", DataType::Utf8, false),
        Field::new("key_name", DataType::Utf8, true),
        Field::new("key_sequence", DataType::Int32, false),
    ]))
}

pub fn get_flight_info_primary_keys(
    query: CommandGetPrimaryKeys,
    request: Request<FlightDescriptor>,
) -> Result<Response<FlightInfo>, Status> {
    flight_info_for_cmd(&query, &primary_keys_schema(), request.into_inner())
}

pub async fn do_get_primary_keys(
    executor: &Executor,
    query: CommandGetPrimaryKeys,
    client_timeout: Option<Duration>,
) -> Result<Response<DoGetStream>, Status> {
    let mut sql = "SELECT \
            database_name AS catalog_name, \
            schema_name AS db_schema_name, \
            table_name, \
            unnest(constraint_column_names) AS column_name, \
            CAST('PRIMARY' AS VARCHAR) AS key_name, \
            CAST(generate_subscripts(constraint_column_names, 1) AS INTEGER) AS key_sequence \
        FROM duckdb_constraints() \
        WHERE constraint_type = 'PRIMARY KEY' AND table_name = ?"
        .to_string();
    let mut params = vec![DV::Text(query.table.clone())];
    if let Some(ref cat) = query.catalog {
        sql.push_str(" AND database_name = ?");
        params.push(DV::Text(cat.clone()));
    }
    if let Some(ref sch) = query.db_schema {
        sql.push_str(" AND schema_name = ?");
        params.push(DV::Text(sch.clone()));
    }
    sql.push_str(" ORDER BY catalog_name, db_schema_name, table_name, key_sequence");

    let expected = primary_keys_schema();
    // Propagate SQL errors instead of masking failures as empty results (P1-12);
    // views and tables without PK constraints legitimately return 0 rows with Ok.
    let (_, raw_batches, reservation) = executor
        .execute_metadata_query(&sql, params, client_timeout)
        .await?;
    let batches = if raw_batches.is_empty() {
        vec![RecordBatch::new_empty(expected.clone())]
    } else {
        rewrap_batches(&expected, raw_batches)?
    };
    Ok(Response::new(encode_batches_stream_reserved(
        executor,
        expected,
        batches,
        reservation,
    )))
}

// ---- Imported / Exported / CrossReference Keys (empty valid Flight SQL spec schema) ----

fn foreign_keys_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("pk_catalog_name", DataType::Utf8, true),
        Field::new("pk_db_schema_name", DataType::Utf8, true),
        Field::new("pk_table_name", DataType::Utf8, false),
        Field::new("pk_column_name", DataType::Utf8, false),
        Field::new("fk_catalog_name", DataType::Utf8, true),
        Field::new("fk_db_schema_name", DataType::Utf8, true),
        Field::new("fk_table_name", DataType::Utf8, false),
        Field::new("fk_column_name", DataType::Utf8, false),
        Field::new("key_sequence", DataType::Int32, false),
        Field::new("fk_key_name", DataType::Utf8, true),
        Field::new("pk_key_name", DataType::Utf8, true),
        Field::new("update_rule", DataType::UInt8, false),
        Field::new("delete_rule", DataType::UInt8, false),
    ]))
}

pub fn get_flight_info_imported_keys(
    query: CommandGetImportedKeys,
    request: Request<FlightDescriptor>,
) -> Result<Response<FlightInfo>, Status> {
    flight_info_for_cmd(&query, &foreign_keys_schema(), request.into_inner())
}

pub fn do_get_imported_keys(executor: &Executor) -> Result<Response<DoGetStream>, Status> {
    let schema = foreign_keys_schema();
    let empty = RecordBatch::new_empty(schema.clone());
    let res = MemoryReservation::empty(executor.engine.memory_budget.clone());
    Ok(Response::new(encode_batches_stream_reserved(
        executor,
        schema,
        vec![empty],
        res,
    )))
}

pub fn get_flight_info_exported_keys(
    query: CommandGetExportedKeys,
    request: Request<FlightDescriptor>,
) -> Result<Response<FlightInfo>, Status> {
    flight_info_for_cmd(&query, &foreign_keys_schema(), request.into_inner())
}

pub fn do_get_exported_keys(executor: &Executor) -> Result<Response<DoGetStream>, Status> {
    let schema = foreign_keys_schema();
    let empty = RecordBatch::new_empty(schema.clone());
    let res = MemoryReservation::empty(executor.engine.memory_budget.clone());
    Ok(Response::new(encode_batches_stream_reserved(
        executor,
        schema,
        vec![empty],
        res,
    )))
}

pub fn get_flight_info_cross_reference(
    query: CommandGetCrossReference,
    request: Request<FlightDescriptor>,
) -> Result<Response<FlightInfo>, Status> {
    flight_info_for_cmd(&query, &foreign_keys_schema(), request.into_inner())
}

pub fn do_get_cross_reference(executor: &Executor) -> Result<Response<DoGetStream>, Status> {
    let schema = foreign_keys_schema();
    let empty = RecordBatch::new_empty(schema.clone());
    let res = MemoryReservation::empty(executor.engine.memory_budget.clone());
    Ok(Response::new(encode_batches_stream_reserved(
        executor,
        schema,
        vec![empty],
        res,
    )))
}

// Keep unused imports clean if needed
#[allow(dead_code)]
fn _keep_types(_: Option<Int16Array>) {}

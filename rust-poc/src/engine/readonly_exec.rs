use std::collections::{HashMap, HashSet};
use std::ffi::{c_void, CStr, CString};
use std::os::raw::c_char;
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow::array::{Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray, StructArray};
use arrow::ffi::{from_ffi_and_data_type, FFI_ArrowArray, FFI_ArrowSchema};
use arrow_schema::{DataType, Field, Schema};
use duckdb::types::{TimeUnit as DuckTimeUnit, Value as DuckValue};

use crate::engine::classify::{
    c_stmt_type_is_strictly_readonly, is_explain_analyze, leading_keywords, SqlClassification,
    StatementKind,
};
use crate::engine::schema::IntrospectedSchema;
use crate::engine::spool::{MemoryBudget, MemoryReservation};
use crate::engine::RawConn;

/// Maximum recursive expansion depth when checking nested views / user macros.
const MAX_AST_EXPANSION_DEPTH: usize = 32;

/// Deterministic test hook pausing strictly AFTER the final native `duckdb_bind_*` call and
/// BEFORE `pre_exec_check()` inside `RawPreparedStmt` (verifies FA-P1-07 post-bind timeout safety).
/// Scoped via `TEST_POST_BIND_SQL_SUBSTR` so concurrent unit tests never interfere with each other.
#[cfg(test)]
pub static TEST_POST_BIND_PAUSE_MS: AtomicU64 = AtomicU64::new(0);
#[cfg(test)]
pub static TEST_POST_BIND_SQL_SUBSTR: Mutex<Option<String>> = Mutex::new(None);

#[cfg(test)]
fn maybe_test_post_bind_pause(sql: &str) {
    let pause_ms = TEST_POST_BIND_PAUSE_MS.load(Ordering::Acquire);
    if pause_ms == 0 {
        return;
    }
    let matches = TEST_POST_BIND_SQL_SUBSTR
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|needle| sql.contains(needle.as_str()))
        .unwrap_or(true);
    if matches {
        std::thread::sleep(std::time::Duration::from_millis(pause_ms));
    }
}

/// Narrow explicit allowlist of DuckDB `has_side_effects=true` scalar functions that are
/// purely volatile/introspective read-only (no state mutation, no logging, no sleep/DoS,
/// no sequence modification). EVERY other `has_side_effects=true` function reported by
/// DuckDB's `duckdb_functions()` catalog (including `nextval`, `setval`, `currval`,
/// `write_log`, `sleep_ms`, `setseed`, `error`, and any future extension side-effect
/// function) is dynamically rejected!
const SAFE_VOLATILE_READONLY_FUNCTIONS: &[&str] = &[
    "random",
    "uuid",
    "uuidv4",
    "uuidv7",
    "gen_random_uuid",
    "current_connection_id",
    "current_query",
    "current_query_id",
    "current_transaction_id",
    "stats",
    "vector_type",
];

/// Static defense-in-depth blocklist always merged into the dynamic `duckdb_functions()` set.
const ALWAYS_FORBIDDEN_FUNCTIONS: &[&str] = &[
    "nextval",
    "setval",
    "currval",
    "write_log",
    "sleep_ms",
    "setseed",
    "error",
    "copy_database",
    "export_database",
    "import_database",
    "checkpoint",
    "force_checkpoint",
];

/// Strict default-deny allowlist of read-only, non-subplan-generating table functions permitted
/// in restricted (`readonly` / non-admin) mode.
///
/// Explicitly EXCLUDES dynamic SQL/table subplan generators (`query`, `query_table`), secret
/// accessors (`duckdb_secrets`, `which_secret`), raw file/log readers (`read_text`, `read_blob`,
/// `duckdb_logs`), and any unknown/extension table functions whose `has_side_effects` is NULL.
/// User-defined `table_macro`s are separately verified by recursively inspecting their body!
const SAFE_READONLY_TABLE_FUNCTIONS: &[&str] = &[
    // External lake readers (kernel-sandboxed to `s3://` when sandbox_enabled=true)
    "read_parquet",
    "parquet_scan",
    "parquet_metadata",
    "parquet_schema",
    "parquet_file_metadata",
    "parquet_kv_metadata",
    "read_csv",
    "read_csv_auto",
    "csv_scan",
    "read_json",
    "read_json_auto",
    "read_ndjson",
    "read_ndjson_auto",
    "read_json_objects",
    "iceberg_scan",
    "iceberg_metadata",
    "iceberg_snapshots",
    "read_avro",
    "read_xlsx",
    "glob",
    // Pure in-memory generators
    "range",
    "generate_series",
    "repeat",
    "unnest",
    // Read-only system metadata catalog functions (non-secret, non-subplan)
    "duckdb_tables",
    "duckdb_views",
    "duckdb_columns",
    "duckdb_schemas",
    "duckdb_databases",
    "duckdb_types",
    "duckdb_functions",
    "duckdb_constraints",
    "duckdb_indexes",
    "duckdb_sequences",
    "duckdb_extensions",
    "duckdb_settings",
    "duckdb_memory",
    "duckdb_temporary_files",
    "duckdb_optimizers",
    "duckdb_keywords",
    "duckdb_dependencies",
    "pragma_version",
    "pragma_database_list",
    "pragma_table_info",
    "pragma_storage_info",
    "pragma_database_size",
    "pragma_show_tables",
    "pragma_show_tables_expanded",
    "pragma_collations",
    "pragma_platform",
    "pragma_user_agent",
    "pragma_metadata_info",
    "sqlite_master",
];

/// Pure container/sign constructors permitted inside `TABLE_FUNCTION` arguments so literal lists
/// (`read_parquet(['s3://a.parquet', 's3://b.parquet'])`), structs, or negative numbers work
/// while preventing DuckDB's binder (`bind_table_function.cpp` / `EvaluateScalar`) from evaluating
/// arbitrary user scalar functions, subqueries, or runtime parameters during bind.
const SAFE_TABLE_FUNC_CONST_CONSTRUCTORS: &[&str] = &[
    "list_value",
    "struct_pack",
    "row",
    "map",
    "-",
    "+",
];

struct ExtractedGuard(libduckdb_sys::duckdb_extracted_statements);
impl Drop for ExtractedGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { libduckdb_sys::duckdb_destroy_extracted(&mut self.0) };
        }
    }
}

struct PreparedGuard(libduckdb_sys::duckdb_prepared_statement);
impl Drop for PreparedGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { libduckdb_sys::duckdb_destroy_prepare(&mut self.0) };
        }
    }
}

struct ArrowOptionsGuard(libduckdb_sys::duckdb_arrow_options);
impl Drop for ArrowOptionsGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { libduckdb_sys::duckdb_destroy_arrow_options(&mut self.0) };
        }
    }
}

struct LogicalTypeGuard(libduckdb_sys::duckdb_logical_type);
impl Drop for LogicalTypeGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { libduckdb_sys::duckdb_destroy_logical_type(&mut self.0) };
        }
    }
}

struct DuckDbResultGuard(libduckdb_sys::duckdb_result);
impl Drop for DuckDbResultGuard {
    fn drop(&mut self) {
        unsafe { libduckdb_sys::duckdb_destroy_result(&mut self.0) };
    }
}

/// RAII guard for a kernel-enforced `BEGIN TRANSACTION READ ONLY` on a `RawConn`.
/// Guarantees `ROLLBACK` on normal completion, error, cancellation, or panic.
pub struct ReadOnlyTxnRollbackGuard<'a> {
    raw: &'a RawConn,
}

impl<'a> ReadOnlyTxnRollbackGuard<'a> {
    pub fn begin(raw: &'a RawConn) -> Result<Self, String> {
        raw.exec_ignore("BEGIN TRANSACTION READ ONLY")
            .map_err(|e| format!("Failed to launch READ ONLY transaction: {e}"))?;
        Ok(Self { raw })
    }
}

impl Drop for ReadOnlyTxnRollbackGuard<'_> {
    fn drop(&mut self) {
        let _ = self.raw.exec_ignore("ROLLBACK");
    }
}

/// An already-prepared, natively read-only-verified `duckdb_prepared_statement` bound to a
/// specific `RawConn` (inside a frozen `BEGIN TRANSACTION READ ONLY` MVCC snapshot).
///
/// Because both verification and execution (or schema introspection) operate on this EXACT
/// same handle on this EXACT same connection inside a frozen read-only transaction, there is
/// ZERO TOCTOU gap between verification and execution (closes P0-01).
pub struct VerifiedPreparedStmt<'a> {
    raw: &'a RawConn,
    prepared: PreparedGuard,
}

impl<'a> VerifiedPreparedStmt<'a> {

    /// Zero-execution schema introspection on this exact verified prepared statement with
    /// incremental pre-export `MemoryBudget` admission BEFORE copying names or calling
    /// `duckdb_to_arrow_schema` (closes FA-P1-04).
    pub fn introspect_schemas(
        &self,
        memory_budget: &Arc<MemoryBudget>,
    ) -> Result<IntrospectedSchema, String> {
        let mut arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options = ptr::null_mut();
        unsafe {
            libduckdb_sys::duckdb_connection_get_arrow_options(
                self.raw.as_ptr(),
                &mut arrow_opts_ptr,
            );
        }
        let _arrow_opts = ArrowOptionsGuard(arrow_opts_ptr);

        let prepared_ptr = self.prepared.0;
        let mut export_res = MemoryReservation::empty(memory_budget.clone());
        let col_count =
            unsafe { libduckdb_sys::duckdb_prepared_statement_column_count(prepared_ptr) } as usize;
        let dataset_schema = if col_count == 0 {
            Arc::new(Schema::empty())
        } else {
            export_res
                .reserve_more(64 * 5)
                .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
            let mut names: Vec<CString> = Vec::with_capacity(col_count.min(64));
            let mut logical_types: Vec<LogicalTypeGuard> = Vec::with_capacity(col_count.min(64));

            for i in 0..col_count {
                let lt = unsafe {
                    libduckdb_sys::duckdb_prepared_statement_column_logical_type(
                        prepared_ptr,
                        i as u64,
                    )
                };
                if lt.is_null() {
                    return Err(format!("Null logical type for column index {i}"));
                }
                let guard = LogicalTypeGuard(lt);
                let name_ptr = unsafe {
                    libduckdb_sys::duckdb_prepared_statement_column_name(prepared_ptr, i as u64)
                };
                let name_len = if name_ptr.is_null() {
                    16
                } else {
                    unsafe { CStr::from_ptr(name_ptr).to_bytes().len() }
                };
                if let Err(e) = crate::engine::schema::reserve_duckdb_column_pre_export(
                    &mut export_res,
                    name_len,
                    guard.0,
                    arrow_opts_ptr,
                ) {
                    if !name_ptr.is_null() {
                        unsafe { libduckdb_sys::duckdb_free(name_ptr as *mut c_void) };
                    }
                    return Err(e);
                }
                let name_str = if name_ptr.is_null() {
                    format!("col{i}")
                } else {
                    let s = unsafe { CStr::from_ptr(name_ptr).to_string_lossy().into_owned() };
                    unsafe { libduckdb_sys::duckdb_free(name_ptr as *mut c_void) };
                    s
                };
                let type_id = unsafe { libduckdb_sys::duckdb_get_type_id(guard.0) };
                if type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_VARIANT {
                    return Err(format!(
                        "VARIANT column '{name_str}' is not supported over Arrow Flight SQL; use CAST(\"{name_str}\" AS JSON) or CAST(\"{name_str}\" AS VARCHAR)"
                    ));
                }
                names.push(
                    CString::new(name_str)
                        .unwrap_or_else(|_| CString::new(format!("col{i}")).unwrap()),
                );
                logical_types.push(guard);
            }

            let raw_types: Vec<libduckdb_sys::duckdb_logical_type> =
                logical_types.iter().map(|g| g.0).collect();
            let (schema, _ffi_schema) = export_logical_types_to_arrow_schema(
                arrow_opts_ptr,
                &raw_types,
                &names,
                Some(memory_budget),
            )?;
            drop(names);
            drop(logical_types);
            schema
        };

        let ds_resident =
            crate::engine::schema::actual_arrow_schema_resident_bytes(&dataset_schema)?;
        let param_count = unsafe { libduckdb_sys::duckdb_nparams(prepared_ptr) } as usize;
        if param_count > 0 {
            crate::engine::schema::adjust_schema_reservation_after_import(
                &mut export_res,
                ds_resident,
            )?;
        }
        let parameter_schema = if param_count == 0 {
            Arc::new(Schema::empty())
        } else {
            let mut fields = Vec::with_capacity(param_count.min(64));
            for i in 0..param_count {
                let field_name = format!("{i}");
                let lt_guard = crate::engine::schema::ParamLogicalTypeGuard::new(
                    unsafe {
                        libduckdb_sys::duckdb_param_logical_type(prepared_ptr, (i + 1) as u64)
                    },
                    memory_budget,
                );
                let _ = crate::engine::schema::reserve_duckdb_column_pre_export(
                    &mut export_res,
                    field_name.len(),
                    lt_guard.ptr,
                    arrow_opts_ptr,
                )?;
                let arrow_type = if lt_guard.ptr.is_null() {
                    DataType::Utf8
                } else {
                    let type_id = unsafe { libduckdb_sys::duckdb_get_type_id(lt_guard.ptr) };
                    if type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_INVALID
                        || type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_SQLNULL
                        || type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_ANY
                    {
                        DataType::Utf8
                    } else {
                        let cname = CString::new(field_name.clone()).unwrap();
                        match export_logical_types_to_arrow_schema(
                            arrow_opts_ptr,
                            &[lt_guard.ptr],
                            &[cname],
                            Some(memory_budget),
                        ) {
                            Ok((s, _)) if !s.fields().is_empty() => s.field(0).data_type().clone(),
                            _ => DataType::Utf8,
                        }
                    }
                };
                fields.push(Field::new(field_name, arrow_type, true));
            }
            Arc::new(Schema::new(fields))
        };

        let ps_resident =
            crate::engine::schema::actual_arrow_schema_resident_bytes(&parameter_schema)?;
        let total_resident = ds_resident
            .checked_add(ps_resident)
            .ok_or_else(|| "RESOURCE_EXHAUSTED: Schema resident size overflow".to_string())?;
        crate::engine::schema::adjust_schema_reservation_after_import(
            &mut export_res,
            total_resident,
        )?;

        Ok(IntrospectedSchema {
            dataset_schema,
            parameter_schema,
            schema_reservation: export_res,
        })
    }

    /// Bind parameters onto THIS EXACT verified prepared statement handle, invoke `pre_exec_check`
    /// AFTER all native `duckdb_bind_*` calls and IMMEDIATELY BEFORE
    /// `duckdb_execute_prepared_streaming`, then execute in streaming Arrow mode (FA-P1-07).
    pub fn bind_and_execute_streaming_checked<F>(
        &self,
        params: &[DuckValue],
        memory_budget: Option<&Arc<MemoryBudget>>,
        pre_exec_check: F,
    ) -> Result<VerifiedArrowStream, String>
    where
        F: FnOnce() -> Result<(), String>,
    {
        let prepared_ptr = self.prepared.0;
        let clr_rc = unsafe { libduckdb_sys::duckdb_clear_bindings(prepared_ptr) };
        if clr_rc != libduckdb_sys::DuckDBSuccess {
            return Err("Failed to clear previous DuckDB statement bindings".to_string());
        }
        for (idx, val) in params.iter().enumerate() {
            let one_based = (idx + 1) as u64;
            bind_duckdb_value(prepared_ptr, one_based, val)?;
        }

        // FA-P1-07: Re-verify cancel/deadline AFTER final native bind, right before execution!
        pre_exec_check()?;

        let mut raw_res: libduckdb_sys::duckdb_result = unsafe { std::mem::zeroed() };
        let rc = unsafe { libduckdb_sys::duckdb_execute_prepared_streaming(prepared_ptr, &mut raw_res) };
        let mut res_guard = DuckDbResultGuard(raw_res);

        if rc != libduckdb_sys::DuckDBSuccess {
            let err_msg = result_error_string(&mut res_guard.0)
                .unwrap_or_else(|| "duckdb_execute_prepared_streaming failed".to_string());
            return Err(err_msg);
        }

        VerifiedArrowStream::from_result(self.raw, res_guard, memory_budget)
    }
}

/// Prepared statement handle for read-write `RawConn` (used by explicit read-write transactions
/// so Prepare, Stream, and Update all bind and execute directly on the exact same transaction
/// MVCC snapshot while natively rejecting SQL transaction-control statements, FA-P1-01 / FA-P1-03).
pub struct RawPreparedStmt<'a> {
    raw: &'a RawConn,
    prepared: PreparedGuard,
    #[cfg(test)]
    sql_for_test: String,
}

impl<'a> RawPreparedStmt<'a> {
    /// Prepare a single SQL statement on `raw`, rejecting native `DUCKDB_STATEMENT_TYPE_TRANSACTION` (FA-P1-01).
    pub fn prepare(raw: &'a RawConn, sql: &str) -> Result<Self, String> {
        let c_sql = CString::new(sql).map_err(|e| format!("SQL contains NUL byte: {e}"))?;
        let mut extracted_ptr: libduckdb_sys::duckdb_extracted_statements = ptr::null_mut();
        let stmt_count = unsafe {
            libduckdb_sys::duckdb_extract_statements(raw.as_ptr(), c_sql.as_ptr(), &mut extracted_ptr)
        };
        let _extracted = ExtractedGuard(extracted_ptr);

        if stmt_count == 0 {
            let err_msg = unsafe {
                let err_ptr = libduckdb_sys::duckdb_extract_statements_error(extracted_ptr);
                if err_ptr.is_null() {
                    "Failed to parse SQL statement".to_string()
                } else {
                    CStr::from_ptr(err_ptr).to_string_lossy().into_owned()
                }
            };
            return Err(err_msg);
        }

        // R2-P1-02: Never silently prepare only statement 0 and drop statements 1..stmt_count!
        if stmt_count > 1 {
            return Err(
                "INVALID_ARGUMENT: Multi-statement SQL is not supported in prepared, parameterized, or streaming execution; submit one statement at a time or use unparameterized StatementUpdate"
                    .to_string(),
            );
        }

        let mut prepared_ptr: libduckdb_sys::duckdb_prepared_statement = ptr::null_mut();
        let prep_state = unsafe {
            libduckdb_sys::duckdb_prepare_extracted_statement(
                raw.as_ptr(),
                extracted_ptr,
                0,
                &mut prepared_ptr,
            )
        };
        let prepared = PreparedGuard(prepared_ptr);
        if prep_state != libduckdb_sys::DuckDBSuccess || prepared.0.is_null() {
            let err_msg = unsafe {
                let err_ptr = libduckdb_sys::duckdb_prepare_error(prepared.0);
                if err_ptr.is_null() {
                    "Unknown DuckDB prepare error".to_string()
                } else {
                    CStr::from_ptr(err_ptr).to_string_lossy().into_owned()
                }
            };
            return Err(err_msg);
        }

        let c_type = unsafe { libduckdb_sys::duckdb_prepared_statement_type(prepared.0) };
        if c_type == libduckdb_sys::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_TRANSACTION {
            return Err(
                "INVALID_ARGUMENT: Explicit SQL transaction control is not allowed via user SQL; use Flight SQL BeginTransaction/EndTransaction API"
                    .to_string(),
            );
        }

        Ok(Self {
            raw,
            prepared,
            #[cfg(test)]
            sql_for_test: sql.to_string(),
        })
    }

    /// Bind parameters, invoke `pre_exec_check` AFTER all native `duckdb_bind_*` calls and
    /// IMMEDIATELY BEFORE `duckdb_execute_prepared_streaming` (closes FA-P1-07 post-bind timeout
    /// race on both RW transaction AND pooled `INSERT ... RETURNING` / parameterized streams!).
    pub fn bind_and_execute_streaming_checked<F>(
        &self,
        params: &[DuckValue],
        memory_budget: Option<&Arc<MemoryBudget>>,
        pre_exec_check: F,
    ) -> Result<VerifiedArrowStream, String>
    where
        F: FnOnce() -> Result<(), String>,
    {
        let prepared_ptr = self.prepared.0;
        let clr_rc = unsafe { libduckdb_sys::duckdb_clear_bindings(prepared_ptr) };
        if clr_rc != libduckdb_sys::DuckDBSuccess {
            return Err("Failed to clear previous DuckDB statement bindings".to_string());
        }
        for (idx, val) in params.iter().enumerate() {
            bind_duckdb_value(prepared_ptr, (idx + 1) as u64, val)?;
        }

        #[cfg(test)]
        maybe_test_post_bind_pause(&self.sql_for_test);

        // FA-P1-07: Re-verify cancel/deadline AFTER final native bind, right before execution!
        pre_exec_check()?;

        let mut raw_res: libduckdb_sys::duckdb_result = unsafe { std::mem::zeroed() };
        let rc = unsafe { libduckdb_sys::duckdb_execute_prepared_streaming(prepared_ptr, &mut raw_res) };
        let mut res_guard = DuckDbResultGuard(raw_res);

        if rc != libduckdb_sys::DuckDBSuccess {
            let err_msg = result_error_string(&mut res_guard.0)
                .unwrap_or_else(|| "duckdb_execute_prepared_streaming failed".to_string());
            return Err(err_msg);
        }

        VerifiedArrowStream::from_result(self.raw, res_guard, memory_budget)
    }

    /// Bind parameters, invoke `pre_exec_check` AFTER all native `duckdb_bind_*` calls and
    /// IMMEDIATELY BEFORE `duckdb_execute_prepared` (closes FA-P1-07 post-bind timeout race on
    /// both RW transaction AND pooled parameterized updates!), then execute!
    pub fn bind_and_execute_update_checked<F>(
        &self,
        params: &[DuckValue],
        pre_exec_check: F,
    ) -> Result<i64, String>
    where
        F: FnOnce() -> Result<(), String>,
    {
        let prepared_ptr = self.prepared.0;
        let clr_rc = unsafe { libduckdb_sys::duckdb_clear_bindings(prepared_ptr) };
        if clr_rc != libduckdb_sys::DuckDBSuccess {
            return Err("Failed to clear previous DuckDB statement bindings".to_string());
        }
        for (idx, val) in params.iter().enumerate() {
            bind_duckdb_value(prepared_ptr, (idx + 1) as u64, val)?;
        }

        #[cfg(test)]
        maybe_test_post_bind_pause(&self.sql_for_test);

        // FA-P1-07: Re-verify cancel/deadline AFTER final native bind, right before write!
        pre_exec_check()?;

        let mut raw_res: libduckdb_sys::duckdb_result = unsafe { std::mem::zeroed() };
        let rc = unsafe { libduckdb_sys::duckdb_execute_prepared(prepared_ptr, &mut raw_res) };
        let mut res_guard = DuckDbResultGuard(raw_res);

        if rc != libduckdb_sys::DuckDBSuccess {
            let err_msg = result_error_string(&mut res_guard.0)
                .unwrap_or_else(|| "duckdb_execute_prepared failed".to_string());
            return Err(err_msg);
        }

        let changed = unsafe { libduckdb_sys::duckdb_rows_changed(&mut res_guard.0) };
        Ok(changed as i64)
    }
}

/// Execute an unpreparable query (e.g. PIVOT/UNPIVOT/SUMMARIZE/SHOW) on a read-write `RawConn`,
/// returning a `VerifiedArrowStream`. Callers MUST run `reject_native_transaction_control` on an
/// isolated connection beforehand so speculative prepare errors never abort an open transaction.
pub fn execute_raw_query_streaming(
    raw: &RawConn,
    sql: &str,
    memory_budget: Option<&Arc<MemoryBudget>>,
) -> Result<VerifiedArrowStream, String> {
    let c_sql = CString::new(sql).map_err(|e| format!("SQL contains NUL byte: {e}"))?;
    let mut raw_res: libduckdb_sys::duckdb_result = unsafe { std::mem::zeroed() };
    let rc = unsafe { libduckdb_sys::duckdb_query(raw.as_ptr(), c_sql.as_ptr(), &mut raw_res) };
    let mut res_guard = DuckDbResultGuard(raw_res);
    if rc != libduckdb_sys::DuckDBSuccess {
        let err_msg = result_error_string(&mut res_guard.0)
            .unwrap_or_else(|| "duckdb_query failed".to_string());
        return Err(err_msg);
    }
    VerifiedArrowStream::from_result(raw, res_guard, memory_budget)
}

/// Inspect EVERY statement in `sql` via `duckdb_extract_statements` on an isolated `RawConn`
/// and fail closed on:
/// 1. Any native parse/extraction error (`stmt_count == 0` with non-empty extract error — closes
///    FA-P1-01 partial execution of `COMMIT; <syntax error>` via `duckdb_query`).
/// 2. Multi-statement batches when `allow_multi == false` (closes R2-P1-02).
/// 3. Statement boundary divergence between DuckDB's native parser and our CR/LF-aware splitter.
/// 4. Any statement whose native DuckDB statement type is `DUCKDB_STATEMENT_TYPE_TRANSACTION` or
///    whose isolated prepare was interrupted by a timeout/cancellation watchdog.
/// Returns the verified native statement count (`0` only for genuinely empty/comment-only SQL).
pub fn reject_native_transaction_control(
    raw: &RawConn,
    sql: &str,
    allow_multi: bool,
) -> Result<usize, String> {
    let c_sql = CString::new(sql).map_err(|e| format!("SQL contains NUL byte: {e}"))?;
    let mut extracted_ptr: libduckdb_sys::duckdb_extracted_statements = ptr::null_mut();
    let stmt_count = unsafe {
        libduckdb_sys::duckdb_extract_statements(raw.as_ptr(), c_sql.as_ptr(), &mut extracted_ptr)
    };
    let _extracted = ExtractedGuard(extracted_ptr);

    if stmt_count == 0 {
        let err_msg = unsafe {
            let err_ptr = libduckdb_sys::duckdb_extract_statements_error(extracted_ptr);
            if err_ptr.is_null() {
                None
            } else {
                let s = CStr::from_ptr(err_ptr).to_string_lossy().into_owned();
                if s.trim().is_empty() {
                    None
                } else {
                    Some(s)
                }
            }
        };
        if let Some(msg) = err_msg {
            return Err(format!("INVALID_ARGUMENT: SQL parse failed: {msg}"));
        }
        // Only treat as empty no-op if there are genuinely no SQL tokens (comments/whitespace only)
        if !crate::engine::classify::split_sql_statements(sql).is_empty() {
            return Err(
                "INVALID_ARGUMENT: SQL statement extraction returned zero statements for non-empty input"
                    .to_string(),
            );
        }
        return Ok(0);
    }

    if !allow_multi && stmt_count > 1 {
        return Err(
            "INVALID_ARGUMENT: Multi-statement SQL is not supported for this operation; submit one statement at a time"
                .to_string(),
        );
    }

    let split_parts = crate::engine::classify::split_sql_statements(sql);
    if stmt_count > 1 && split_parts.len() != stmt_count as usize {
        return Err(
            "INVALID_ARGUMENT: Multi-statement SQL boundary could not be verified safely; submit one statement per request"
                .to_string(),
        );
    }

    for idx in 0..stmt_count {
        if let Some(part) = split_parts.get(idx as usize) {
            if crate::engine::classify::classify_sql(part).kind == StatementKind::Transaction {
                return Err(
                    "INVALID_ARGUMENT: Explicit SQL transaction control is not allowed via user SQL; use Flight SQL BeginTransaction/EndTransaction API"
                        .to_string(),
                );
            }
        }
        let mut prepared_ptr: libduckdb_sys::duckdb_prepared_statement = ptr::null_mut();
        let prep_state = unsafe {
            libduckdb_sys::duckdb_prepare_extracted_statement(
                raw.as_ptr(),
                extracted_ptr,
                idx,
                &mut prepared_ptr,
            )
        };
        let prepared = PreparedGuard(prepared_ptr);
        if prep_state == libduckdb_sys::DuckDBSuccess && !prepared.0.is_null() {
            let c_type = unsafe { libduckdb_sys::duckdb_prepared_statement_type(prepared.0) };
            if c_type == libduckdb_sys::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_TRANSACTION {
                return Err(
                    "INVALID_ARGUMENT: Explicit SQL transaction control is not allowed via user SQL; use Flight SQL BeginTransaction/EndTransaction API"
                        .to_string(),
                );
            }
        } else {
            let err_msg = unsafe {
                let err_ptr = libduckdb_sys::duckdb_prepare_error(prepared.0);
                if err_ptr.is_null() {
                    String::new()
                } else {
                    CStr::from_ptr(err_ptr).to_string_lossy().into_owned()
                }
            };
            if err_msg.contains("INTERRUPT") || err_msg.contains("Interrupted") {
                return Err(format!("Interrupted during SQL pre-check: {err_msg}"));
            }
            if err_msg.contains("Parser Error") || err_msg.contains("Syntax Error") {
                return Err(format!("INVALID_ARGUMENT: SQL syntax error: {err_msg}"));
            }
        }
    }
    Ok(stmt_count as usize)
}

/// Returns `true` ONLY if `sql` is mathematically proven single-statement, side-effect-free
/// read-only via DuckDB's `BEGIN TRANSACTION READ ONLY` + lazy, streaming-budgeted recursive
/// view/macro AST verification (rejecting `nextval`, `setval`, DML, DDL, COPY, unpreparable
/// statements, and volatile writes even when hidden inside views or macros — closes FA-P1-14
/// & FA-P1-04).
pub fn is_sql_proven_side_effect_free(
    raw: &RawConn,
    sql: &str,
    cls: &SqlClassification,
    budget: &Arc<MemoryBudget>,
) -> bool {
    let Ok(_ro_txn) = ReadOnlyTxnRollbackGuard::begin(raw) else {
        return false;
    };
    prepare_and_verify_readonly(raw, sql, cls, None, budget).is_ok()
}

/// Execute a single-cell scalar string query on `raw` (used for `txid_current()` transaction checks).
pub fn query_scalar_string_raw(raw: &RawConn, sql: &str) -> Result<String, String> {
    let rows = query_string_rows_raw(raw, sql, &[])?;
    rows.into_iter()
        .next()
        .and_then(|mut r| r.pop())
        .flatten()
        .ok_or_else(|| "Scalar query returned no rows".to_string())
}

/// Lazy, paged, pre-export-budgeted catalog verification snapshot loaded inside a frozen
/// `BEGIN TRANSACTION READ ONLY` transaction (closes FA-P1-04 & FA-P1-07):
/// - Constant queries (`SELECT 1`) load ZERO catalog tables and reserve ZERO snapshot bytes.
/// - Every catalog listing (`forbidden_fns`, `views` metadata without `sql`, `macros` metadata
///   without `macro_definition`) is paged in tiny 64-row chunks and pre-checked via scalar
///   `SUM(octet_length(...))` against `MemoryBudget` BEFORE DuckDB exports a single Arrow string chunk.
/// - Large `view.sql`, `macro_definition`, and `json_serialize_sql` payloads are fetched ON DEMAND
///   ONLY for objects actually referenced by the query, and ONLY AFTER pre-reserving their exact
///   `octet_length` (plus Arrow/DOM expansion overhead) BEFORE DuckDB converts a single string byte!
/// - Owns its `MemoryReservation` directly for the full lifetime of the snapshot so concurrent
///   queries and `GetTables(include_schema=true)` share ONE unified global memory cap.
pub struct ReadOnlySnapshotCache {
    budget: Arc<MemoryBudget>,
    reservation: Mutex<MemoryReservation>,
    forbidden_fns: OnceLock<HashSet<String>>,
    views: OnceLock<Vec<ViewEntry>>,
    macros: OnceLock<HashMap<String, Vec<MacroEntry>>>,
    view_sql_cache: Mutex<HashMap<(String, String, String), Option<String>>>,
    macro_defs_cache: Mutex<HashMap<String, Vec<MacroDef>>>,
    #[cfg(test)]
    view_sql_exports: AtomicU64,
    #[cfg(test)]
    ast_exports: AtomicU64,
}

impl ReadOnlySnapshotCache {
    pub fn new_lazy(budget: Arc<MemoryBudget>) -> Self {
        let reservation = MemoryReservation::empty(budget.clone());
        Self {
            budget,
            reservation: Mutex::new(reservation),
            forbidden_fns: OnceLock::new(),
            views: OnceLock::new(),
            macros: OnceLock::new(),
            view_sql_cache: Mutex::new(HashMap::new()),
            macro_defs_cache: Mutex::new(HashMap::new()),
            #[cfg(test)]
            view_sql_exports: AtomicU64::new(0),
            #[cfg(test)]
            ast_exports: AtomicU64::new(0),
        }
    }

    pub fn budget(&self) -> &Arc<MemoryBudget> {
        &self.budget
    }

    pub fn reserve_bytes(&self, bytes: usize) -> Result<(), String> {
        if bytes == 0 {
            return Ok(());
        }
        let mut g = self.reservation.lock().unwrap_or_else(|e| e.into_inner());
        g.reserve_more(bytes)
            .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))
    }

    pub fn try_temp_reserve(&self, bytes: usize) -> Result<MemoryReservation, String> {
        self.budget
            .try_reserve(bytes)
            .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))
    }

    #[cfg(test)]
    pub fn reserved_bytes(&self) -> usize {
        self.reservation
            .lock()
            .map(|g| g.bytes())
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub fn view_sql_export_count(&self) -> u64 {
        self.view_sql_exports.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn ast_export_count(&self) -> u64 {
        self.ast_exports.load(Ordering::Acquire)
    }

    fn forbidden_fns(&self, raw: &RawConn) -> Result<&HashSet<String>, String> {
        if let Some(s) = self.forbidden_fns.get() {
            return Ok(s);
        }
        let loaded = load_forbidden_side_effect_functions_budgeted(raw, self)?;
        let _ = self.forbidden_fns.set(loaded);
        Ok(self.forbidden_fns.get().unwrap())
    }

    fn views(&self, raw: &RawConn) -> Result<&[ViewEntry], String> {
        if let Some(v) = self.views.get() {
            return Ok(v.as_slice());
        }
        let loaded = load_all_views_budgeted(raw, self)?;
        let _ = self.views.set(loaded);
        Ok(self.views.get().unwrap().as_slice())
    }

    fn macros(&self, raw: &RawConn) -> Result<&HashMap<String, Vec<MacroEntry>>, String> {
        if let Some(m) = self.macros.get() {
            return Ok(m);
        }
        let loaded = load_all_macros_budgeted(raw, self)?;
        let _ = self.macros.set(loaded);
        Ok(self.macros.get().unwrap())
    }

    /// Fetch a single referenced view's SQL definition ON DEMAND, strictly pre-reserving its exact
    /// `octet_length` (plus Arrow export peak overhead) BEFORE DuckDB exports or converts a single
    /// byte of the SQL string (closes FA-P1-04 first-chunk unbudgeted peak!).
    fn get_or_fetch_view_sql(
        &self,
        raw: &RawConn,
        v: &ViewEntry,
    ) -> Result<Option<String>, String> {
        if let Some(ref inline_sql) = v.sql {
            return Ok(Some(inline_sql.clone()));
        }
        let cache_key = (
            v.database_name.clone(),
            v.schema_name.clone(),
            v.view_name.clone(),
        );
        if let Some(cached) = self
            .view_sql_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&cache_key)
        {
            return Ok(cached.clone());
        }

        let params = [
            DuckValue::Text(v.database_name.clone()),
            DuckValue::Text(v.schema_name.clone()),
            DuckValue::Text(v.view_name.clone()),
        ];
        // Step 1: 8-byte scalar integer size pre-check — ZERO string bytes exported to Arrow!
        let sql_len_opt = query_optional_scalar_i64_raw(
            raw,
            "SELECT COALESCE(CAST(strlen(sql) AS BIGINT), -1) \
             FROM duckdb_views() \
             WHERE database_name = ? AND schema_name = ? AND view_name = ? \
             LIMIT 1",
            &params,
        )?;
        let Some(sql_len_i64) = sql_len_opt else {
            self.view_sql_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(cache_key, None);
            return Ok(None);
        };
        if sql_len_i64 < 0 {
            self.view_sql_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(cache_key, None);
            return Ok(None);
        }
        let sql_len = sql_len_i64 as usize;
        let persist_bytes = sql_len.saturating_add(96);
        let arrow_temp_bytes = sql_len.saturating_mul(2).max(256);

        // Step 2: Pre-export admission check BEFORE touching/exporting the `sql` VARCHAR column!
        let _arrow_temp = self.try_temp_reserve(arrow_temp_bytes)?;
        self.reserve_bytes(persist_bytes)?;

        // Step 3: Export ONLY this single view's SQL now that both peak and persistent bytes are reserved
        #[cfg(test)]
        self.view_sql_exports.fetch_add(1, Ordering::AcqRel);

        let rows = query_string_rows_raw(
            raw,
            "SELECT sql FROM duckdb_views() \
             WHERE database_name = ? AND schema_name = ? AND view_name = ? \
             LIMIT 1",
            &params,
        )?;
        let fetched = rows
            .into_iter()
            .next()
            .and_then(|mut r| r.pop())
            .flatten();

        self.view_sql_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(cache_key, fetched.clone());
        Ok(fetched)
    }

    /// Fetch referenced macro definitions ON DEMAND after pre-reserving their exact `octet_length`
    /// (plus Arrow export peak overhead) BEFORE exporting `macro_definition` strings (closes FA-P1-04).
    fn get_or_fetch_macro_defs(
        &self,
        raw: &RawConn,
        fn_name_lc: &str,
    ) -> Result<Vec<MacroDef>, String> {
        if let Some(cached) = self
            .macro_defs_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(fn_name_lc)
        {
            return Ok(cached.clone());
        }

        let params = [DuckValue::Text(fn_name_lc.to_string())];
        let (cnt, bytes_i64) = query_i64_pair_raw(
            raw,
            "SELECT CAST(COUNT(*) AS BIGINT), \
                    CAST(COALESCE(SUM(COALESCE(strlen(function_type), 0) + COALESCE(strlen(macro_definition), 0) + 112), 0) AS BIGINT) \
             FROM duckdb_functions() \
             WHERE macro_definition IS NOT NULL AND lower(function_name) = ?",
            &params,
        )?;
        if cnt <= 0 {
            self.macro_defs_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(fn_name_lc.to_string(), Vec::new());
            return Ok(Vec::new());
        }
        let persist_bytes = (bytes_i64.max(0) as usize).max(64);
        let arrow_temp_bytes = persist_bytes.saturating_mul(2).max(256);

        let _arrow_temp = self.try_temp_reserve(arrow_temp_bytes)?;
        self.reserve_bytes(persist_bytes)?;

        let rows = query_string_rows_raw(
            raw,
            "SELECT function_type, macro_definition \
             FROM duckdb_functions() \
             WHERE macro_definition IS NOT NULL AND lower(function_name) = ?",
            &params,
        )?;
        let mut defs = Vec::with_capacity(rows.len());
        for mut row in rows {
            if row.len() >= 2 {
                let def = row.pop().flatten();
                let ftype = row.pop().flatten();
                if let (Some(function_type), Some(macro_definition)) = (ftype, def) {
                    defs.push(MacroDef {
                        function_type,
                        macro_definition,
                    });
                }
            }
        }
        self.macro_defs_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(fn_name_lc.to_string(), defs.clone());
        Ok(defs)
    }
}

/// RAII guard for a `duckdb_data_chunk` returned by `duckdb_fetch_chunk` so early returns
/// (including pre-export `RESOURCE_EXHAUSTED` rejections!) never leak native DuckDB chunks.
struct DataChunkGuard(libduckdb_sys::duckdb_data_chunk);
impl Drop for DataChunkGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { libduckdb_sys::duckdb_destroy_data_chunk(&mut self.0) };
        }
    }
}

/// Exact replica of DuckDB 2.0.1 `NextPowerOfTwo(uint64_t v)` (`common/constants.cpp:32-47`),
/// used by `ArrowBuffer::reserve` / `ArrowBuffer::resize` (`arrow_buffer.hpp:47-66`).
#[inline]
pub(crate) fn next_power_of_two_duckdb(v: usize) -> Option<usize> {
    if v < 1 {
        Some(2)
    } else {
        v.checked_next_power_of_two()
    }
}

extern "C" {
    /// Zero-copy bridge compiled by `build.rs` against locked DuckDB 2.0.1 headers
    /// (`DEP_DUCKDB_INCLUDE`, closes FA-P1-04 R13 §2.4 & R14-P2-01).
    /// Returns a borrowed `const duckdb::Vector*` (`VectorType::FLAT_VECTOR` of `duckdb_string_t`)
    /// from `duckdb::EnumType::GetValuesInsertOrder` so ENUM dictionary label lengths are inspected
    /// in O(1) without calling `duckdb_enum_dictionary_value` (`strdup` copy).
    fn flight_duckdb_enum_values_vector(
        logical_type: libduckdb_sys::duckdb_logical_type,
    ) -> libduckdb_sys::duckdb_vector;

    /// Zero-copy byte length of `duckdb::UnionType::GetMemberName(lt, index)` (`u64::MAX` on error).
    fn flight_duckdb_union_member_name_len(
        logical_type: libduckdb_sys::duckdb_logical_type,
        index: u64,
    ) -> u64;

    /// Zero-copy byte length of `duckdb::StructType::GetChildName(lt, index)` (`u64::MAX` on error).
    fn flight_duckdb_struct_child_name_len(
        logical_type: libduckdb_sys::duckdb_logical_type,
        index: u64,
    ) -> u64;

    /// Zero-copy per-`Value` `GeoTypeInfo` + CRS string byte cost for `GEOMETRY` with CRS.
    /// Returns `0` on success (`*out_bytes == 0` when no CRS), `-1` on error/overflow (fail-closed).
    fn flight_duckdb_geometry_crs_bytes(
        logical_type: libduckdb_sys::duckdb_logical_type,
        out_bytes: *mut u64,
    ) -> i32;
}

/// ABI-calibrated per-node retained native C++ + Rust memory overhead on `linux/amd64`
/// (closes FA-P1-04 R13 §2.3):
/// - DuckDB C++ (`ArrowAppendData` + 3×`ArrowBuffer` + 2×`ArrowArray`, compile-time bounded by
///   `static_assert(... <= 768)` in `build.rs`, plus parent `child_pointers`/`child_data` & malloc
///   headers) ≈ 680 B.
/// - Rust `arrow-array` (`ArrayRef` 16 B + `ArcInner<ConcreteArray>` ~128 B
///   + up to 3 `Buffer`/`NullBuffer` `Arc<Bytes>` wrappers ~384 B) ≈ 520 B.
/// Total ≈ 1,200 B -> rounded up to 1,280 B (plus +128 B for `StringView`'s 4th buffer).
const ARROW_NODE_OVERHEAD_BYTES: usize = 1280;

/// Extra per-node overhead for `Utf8View`/`BinaryView` (`GetBufferSizeBuffer()` 4th `ArrowBuffer`
/// + 4th Rust `Buffer` wrapper).
const ARROW_STRING_VIEW_EXTRA_NODE_BYTES: usize = 128;

/// Simultaneous per-node transient overhead during `from_ffi_and_data_type` -> `StructArray::from`
/// (`ArrayData` shells alive across all nodes until converted into `Vec<ArrayRef>`, plus
/// `ArrowAppender::types` / `child_data` vector growth slack).
const ARROW_NODE_IMPORT_TRANSIENT_BYTES: usize = 192;

/// Per-`VectorBuffer` C++ object & allocator overhead for temporary DuckDB `Vector`s.
const DUCKDB_VECTOR_BUFFER_OVERHEAD_BYTES: usize = 128;

/// Conservative per-slot charge for `duckdb::Value` on `linux/amd64` (`sizeof(duckdb::Value)` is
/// 48 B on `linux/amd64` libstdc++, compile-time verified `<= 64` via `static_assert` in `build.rs`;
/// charging 64 B absorbs allocator & alignment slack).
const DUCKDB_VALUE_SLOT_BYTES: usize = 64;

/// Conservative overhead for `shared_ptr<StringValueInfo>` / `shared_ptr<NestedValueInfo>` control
/// block + object header.
const DUCKDB_EXTRA_VALUE_INFO_BYTES: usize = 96;

/// Compile-time verified (`build.rs`) upper bounds for per-`Value` `LogicalTypeInfo` subclasses
/// allocated by DuckDB `Vector::GetValue` (`flat_vector.cpp:397-413`, `list_vector.cpp:261-264`,
/// `array_vector.cpp:220`, `types.cpp:1552,1587,1651,1943,2068`) with 16 B allocator-header slack:
/// - `sizeof(DecimalTypeInfo) == 64` -> `80 B` (closes FA-P1-04 R18 §2!)
/// - `sizeof(ListTypeInfo)    == 64` -> `80 B`
/// - `sizeof(ArrayTypeInfo)   == 72` -> `96 B`
/// - `sizeof(StructTypeInfo)  == 80` -> `96 B`
const DUCKDB_DECIMAL_TYPE_INFO_BYTES: usize = 80;
const DUCKDB_LIST_TYPE_INFO_BYTES: usize = 80;
const DUCKDB_ARRAY_TYPE_INFO_BYTES: usize = 96;
const DUCKDB_STRUCT_TYPE_INFO_BYTES: usize = 96;
/// Outer `LogicalType::MAP(key_type, value_type)` allocates `ListTypeInfo` + `StructTypeInfo` + 2 entries.
const DUCKDB_MAP_OUTER_TYPE_INFO_BYTES: usize =
    DUCKDB_LIST_TYPE_INFO_BYTES + DUCKDB_STRUCT_TYPE_INFO_BYTES + 128;

/// Conservative per-entry cost for `duckdb::value_set_t` (`std::unordered_set<Value>` node + bucket
/// pointer + allocator header) used twice in `Value::MAP` (`value.cpp:838-888`).
const DUCKDB_VALUE_SET_ENTRY_BYTES: usize = 128;

/// Per-entry rebuilt `Value::STRUCT` cost in `Value::MAP` (`value.cpp:868-884`: `NestedValueInfo`
/// 96 B + 2-slot `new_children` 128 B + newly allocated `StructTypeInfo` ~256 B = 480 B).
const DUCKDB_MAP_REBUILT_STRUCT_BYTES: usize = 480;

/// DuckDB `ArenaAllocator` (`arena_allocator.hpp:31-32`, `arena_allocator.cpp:63-94`) initial &
/// max regular block capacities (`2048` & `16 MiB = 1 << 24`) and `string_t::INLINE_LENGTH` (`12`)
/// for `StringHeap` (`VectorStringBuffer::SetValue` -> `GetHeap().AddBlob`).
/// All three constants are compile-time verified via `static_assert` in `build.rs` against locked
/// DuckDB 2.0.1 headers (closes FA-P1-04 R15 §2.1)!
const DUCKDB_ARENA_INITIAL_CAP: usize = 2048;
const DUCKDB_ARENA_MAX_CAP: usize = 1usize << 24;
const DUCKDB_STRING_INLINE_LENGTH: usize = 12;

#[inline]
fn duckdb_validity_mask_bytes(capacity: usize) -> usize {
    capacity.div_ceil(64).saturating_mul(8)
}

#[inline]
fn duckdb_standard_vector_size() -> usize {
    let sz = unsafe { libduckdb_sys::duckdb_vector_size() } as usize;
    sz.max(2048)
}

/// Pre-verified recursive Arrow export plan built once per `VerifiedArrowStream` from matching
/// `(duckdb_logical_type, arrow_schema::DataType)` pairs (closes FA-P1-04 R12 §2!).
#[derive(Debug, Clone)]
enum ColumnExportPlan {
    Null,
    Bool {
        is_bool8: bool,
    },
    FixedWidth {
        elem_bytes: usize,
    },
    /// `DECIMAL(width, scale)`: physical vector width (`INT16`/`INT32`/`INT64`/`INT128`) can differ
    /// from Arrow width (`Decimal32`/`64`/`128`/`256`), AND every non-NULL `Value::DECIMAL`
    /// allocates an independent `DecimalTypeInfo` (`flat_vector.cpp:397-413`, `types.cpp:1552`).
    Decimal {
        phys_bytes: usize,
        arrow_bytes: usize,
    },
    /// `VARCHAR` / `BLOB` / `BIT` / `BIGNUM` / `GEOMETRY` (`PhysicalType::VARCHAR` / `duckdb_string_t`).
    VarBinary {
        offset_bytes: usize,
        is_view: bool,
        is_geometry: bool,
        geometry_crs_type_info_bytes: usize,
    },
    /// `UUID` exported as `Utf8`/`LargeUtf8` (36 bytes per non-null row via `ArrowUUIDConverter`).
    UuidString {
        offset_bytes: usize,
    },
    /// `ENUM` exported as `Dictionary<u8/u16/u32, Utf8>` (`ArrowEnumData`, dictionary copied per chunk).
    Enum {
        index_bytes: usize,
        dict_resident_bytes: usize,
        dict_realloc_extra: usize,
    },
    List {
        offset_bytes: usize,
        is_view: bool,
        child: Box<ColumnExportPlan>,
    },
    FixedSizeList {
        array_size: usize,
        child: Box<ColumnExportPlan>,
    },
    Struct {
        children: Vec<ColumnExportPlan>,
        child_types_copy_bytes: usize,
    },
    Map {
        key: Box<ColumnExportPlan>,
        value: Box<ColumnExportPlan>,
    },
    Union {
        members: Vec<ColumnExportPlan>,
        member_types_copy_bytes: usize,
    },
}

impl ColumnExportPlan {
    /// Returns `true` if `Vector::SetValue` on a non-NULL value of this type can trigger dynamic
    /// child growth (`LIST`/`MAP` `PushBack` or `VARCHAR` `StringHeap` `ArenaAllocator` blocks).
    fn has_dynamic_setvalue(&self) -> bool {
        match self {
            Self::VarBinary { .. } | Self::List { .. } | Self::Map { .. } => true,
            Self::FixedSizeList { child, .. } => child.has_dynamic_setvalue(),
            Self::Struct { children, .. } => children.iter().any(Self::has_dynamic_setvalue),
            Self::Union { members, .. } => members.iter().any(Self::has_dynamic_setvalue),
            Self::Null
            | Self::Bool { .. }
            | Self::FixedWidth { .. }
            | Self::Decimal { .. }
            | Self::UuidString { .. }
            | Self::Enum { .. } => false,
        }
    }

    fn from_duckdb_and_arrow(
        lt: libduckdb_sys::duckdb_logical_type,
        arrow_dt: &DataType,
        depth: usize,
        memory_budget: Option<&Arc<MemoryBudget>>,
    ) -> Result<Self, String> {
        let budget_limit = memory_budget.map(|b| b.max_bytes());
        if depth > crate::engine::params::MAX_SCHEMA_NESTING_DEPTH {
            return Err(format!(
                "INVALID_ARGUMENT: Arrow schema nesting depth exceeds maximum allowed limit ({})",
                crate::engine::params::MAX_SCHEMA_NESTING_DEPTH
            ));
        }
        if lt.is_null() {
            return Err("Null DuckDB logical type in Arrow export plan".to_string());
        }
        let type_id = unsafe { libduckdb_sys::duckdb_get_type_id(lt) };
        match type_id {
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_VARIANT => Err(
                "VARIANT column is not supported over Arrow Flight SQL; use CAST(... AS JSON) or CAST(... AS VARCHAR)"
                    .to_string(),
            ),
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_SQLNULL => Ok(Self::Null),
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_BOOLEAN => Ok(Self::Bool {
                is_bool8: matches!(arrow_dt, DataType::Int8 | DataType::UInt8),
            }),
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_TINYINT
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UTINYINT => Ok(Self::FixedWidth {
                elem_bytes: 1,
            }),
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_SMALLINT
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_USMALLINT => Ok(Self::FixedWidth {
                elem_bytes: 2,
            }),
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_INTEGER
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UINTEGER
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_DATE
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_FLOAT => Ok(Self::FixedWidth {
                elem_bytes: 4,
            }),
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_BIGINT
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UBIGINT
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_DOUBLE
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_TIME
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_TIME_NS
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_TIME_TZ
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_S
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_MS
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_NS
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ_NS => Ok(Self::FixedWidth {
                elem_bytes: 8,
            }),
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_HUGEINT
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UHUGEINT
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_INTERVAL => Ok(Self::FixedWidth {
                elem_bytes: 16,
            }),
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_DECIMAL => {
                let internal_ty = unsafe { libduckdb_sys::duckdb_decimal_internal_type(lt) };
                let phys_bytes = match internal_ty {
                    libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_SMALLINT => 2,
                    libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_INTEGER => 4,
                    libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_BIGINT => 8,
                    libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_HUGEINT => 16,
                    other => {
                        return Err(format!(
                            "Unsupported DuckDB DECIMAL internal type {other} for bounded Arrow export"
                        ));
                    }
                };
                let arrow_bytes = match arrow_dt {
                    DataType::Decimal32(_, _) => 4,
                    DataType::Decimal64(_, _) => 8,
                    DataType::Decimal128(_, _) => 16,
                    DataType::Decimal256(_, _) => 32,
                    _ => 16,
                };
                Ok(Self::Decimal {
                    phys_bytes,
                    arrow_bytes,
                })
            }
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UUID => match arrow_dt {
                DataType::FixedSizeBinary(16) => Ok(Self::FixedWidth { elem_bytes: 16 }),
                DataType::LargeUtf8 | DataType::LargeBinary => {
                    Ok(Self::UuidString { offset_bytes: 8 })
                }
                DataType::Utf8 | DataType::Binary => Ok(Self::UuidString { offset_bytes: 4 }),
                _ => Ok(Self::UuidString { offset_bytes: 8 }),
            },
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_VARCHAR
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_BLOB
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_BIT
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_BIGNUM
            | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_GEOMETRY => {
                let is_geometry = type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_GEOMETRY;
                let geometry_crs_type_info_bytes = if is_geometry {
                    let mut crs_bytes_u64 = 0u64;
                    let rc = unsafe { flight_duckdb_geometry_crs_bytes(lt, &mut crs_bytes_u64) };
                    if rc != 0 {
                        return Err(
                            "RESOURCE_EXHAUSTED: Failed to inspect GEOMETRY CRS metadata size"
                                .to_string(),
                        );
                    }
                    usize::try_from(crs_bytes_u64)
                        .map_err(|_| "RESOURCE_EXHAUSTED: GEOMETRY CRS size overflow".to_string())?
                } else {
                    0
                };
                match arrow_dt {
                    DataType::Utf8View | DataType::BinaryView => Ok(Self::VarBinary {
                        offset_bytes: 4,
                        is_view: true,
                        is_geometry,
                        geometry_crs_type_info_bytes,
                    }),
                    DataType::LargeUtf8 | DataType::LargeBinary => Ok(Self::VarBinary {
                        offset_bytes: 8,
                        is_view: false,
                        is_geometry,
                        geometry_crs_type_info_bytes,
                    }),
                    DataType::Utf8 | DataType::Binary => Ok(Self::VarBinary {
                        offset_bytes: 4,
                        is_view: false,
                        is_geometry,
                        geometry_crs_type_info_bytes,
                    }),
                    other => Err(format!(
                        "Unsupported Arrow target type {other:?} for variable-width DuckDB column"
                    )),
                }
            }
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_ENUM => {
                let internal_ty = unsafe { libduckdb_sys::duckdb_enum_internal_type(lt) };
                let index_bytes = match internal_ty {
                    libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UTINYINT => 1,
                    libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_USMALLINT => 2,
                    libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UINTEGER => 4,
                    other => {
                        return Err(format!(
                            "Unsupported DuckDB ENUM internal type {other} for bounded Arrow export"
                        ));
                    }
                };
                let dict_size = unsafe { libduckdb_sys::duckdb_enum_dictionary_size(lt) } as usize;
                let dict_val_cap = next_power_of_two_duckdb(dict_size.div_ceil(8))
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: ENUM dictionary validity overflow".to_string())?;
                let dict_off_raw = dict_size
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(4))
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: ENUM dictionary offsets overflow".to_string())?;
                let dict_off_cap = next_power_of_two_duckdb(dict_off_raw)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: ENUM dictionary offsets overflow".to_string())?;
                let mut sim_cap = next_power_of_two_duckdb(dict_size)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: ENUM dictionary buffer overflow".to_string())?;
                let mut dict_realloc_extra = 0usize;
                let base_fixed = dict_val_cap
                    .saturating_add(dict_off_cap)
                    .saturating_add(ARROW_NODE_OVERHEAD_BYTES);
                // Short-circuit huge dictionaries without looping over every C string; 0-row queries
                // still succeed, while any non-empty chunk immediately fails pre-export admission!
                let exceeds_limit = |aux_cap: usize| -> bool {
                    budget_limit
                        .map(|lim| base_fixed.saturating_add(aux_cap) > lim)
                        .unwrap_or(false)
                };
                if !exceeds_limit(sim_cap) && dict_size > 0 {
                    // FA-P1-04 (R13 §2.4): Inspect DuckDB's existing ENUM `FLAT_VECTOR` of
                    // `duckdb_string_t` directly via `flight_duckdb_enum_values_vector` (O(1),
                    // ZERO `strdup` copy, exact byte length even with embedded NULs!). Fail
                    // closed if either vector handle or data pointer is null.
                    let dict_vec = unsafe { flight_duckdb_enum_values_vector(lt) };
                    if dict_vec.is_null() {
                        return Err(
                            "Failed to inspect DuckDB ENUM dictionary vector in Arrow export plan"
                                .to_string(),
                        );
                    }
                    let data_ptr = unsafe { libduckdb_sys::duckdb_vector_get_data(dict_vec) }
                        as *const libduckdb_sys::duckdb_string_t;
                    if data_ptr.is_null() {
                        return Err(
                            "Null DuckDB ENUM dictionary data pointer in Arrow export plan"
                                .to_string(),
                        );
                    }
                    let mut running_off = 0usize;
                    for i in 0..dict_size {
                        let s = unsafe { *data_ptr.add(i) };
                        let slen = unsafe { libduckdb_sys::duckdb_string_t_length(s) } as usize;
                        #[cfg(test)]
                        if let Some(b) = memory_budget {
                            b.record_enum_dict_length_read(0);
                        }
                        running_off = running_off.checked_add(slen).ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: ENUM dictionary string size overflow".to_string()
                        })?;
                        if running_off > i32::MAX as usize {
                            return Err(format!(
                                "RESOURCE_EXHAUSTED: ENUM dictionary exceeded 2 GiB int32 offset limit ({running_off} bytes)"
                            ));
                        }
                        let needed = next_power_of_two_duckdb(running_off).ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: ENUM dictionary string capacity overflow".to_string()
                        })?;
                        if needed > sim_cap {
                            dict_realloc_extra = dict_realloc_extra.max(sim_cap);
                            sim_cap = needed;
                        }
                        if exceeds_limit(sim_cap) {
                            break;
                        }
                    }
                }
                let dict_resident_bytes = base_fixed.saturating_add(sim_cap);
                Ok(Self::Enum {
                    index_bytes,
                    dict_resident_bytes,
                    dict_realloc_extra,
                })
            }
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_LIST => {
                let (offset_bytes, is_view, child_dt) = match arrow_dt {
                    DataType::List(f) => (4, false, f.data_type()),
                    DataType::LargeList(f) => (8, false, f.data_type()),
                    DataType::ListView(f) => (4, true, f.data_type()),
                    DataType::LargeListView(f) => (8, true, f.data_type()),
                    other => {
                        return Err(format!(
                            "Unsupported Arrow target type {other:?} for DuckDB LIST column"
                        ));
                    }
                };
                let child_lt = LogicalTypeGuard(unsafe { libduckdb_sys::duckdb_list_type_child_type(lt) });
                let child =
                    Self::from_duckdb_and_arrow(child_lt.0, child_dt, depth + 1, memory_budget)?;
                Ok(Self::List {
                    offset_bytes,
                    is_view,
                    child: Box::new(child),
                })
            }
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_ARRAY => {
                let DataType::FixedSizeList(f, _) = arrow_dt else {
                    return Err(format!(
                        "Unsupported Arrow target type {arrow_dt:?} for DuckDB ARRAY column"
                    ));
                };
                let array_size = unsafe { libduckdb_sys::duckdb_array_type_array_size(lt) } as usize;
                let child_lt = LogicalTypeGuard(unsafe { libduckdb_sys::duckdb_array_type_child_type(lt) });
                let child = Self::from_duckdb_and_arrow(
                    child_lt.0,
                    f.data_type(),
                    depth + 1,
                    memory_budget,
                )?;
                Ok(Self::FixedSizeList {
                    array_size,
                    child: Box::new(child),
                })
            }
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_STRUCT => {
                let DataType::Struct(fields) = arrow_dt else {
                    return Err(format!(
                        "Unsupported Arrow target type {arrow_dt:?} for DuckDB STRUCT column"
                    ));
                };
                let count = unsafe { libduckdb_sys::duckdb_struct_type_child_count(lt) } as usize;
                if count != fields.len() {
                    return Err(format!(
                        "DuckDB STRUCT child count ({count}) does not match Arrow schema ({})",
                        fields.len()
                    ));
                }
                let mut children = Vec::with_capacity(count);
                let mut child_types_copy_bytes = 128usize;
                for i in 0..count {
                    let cname_len_u64 =
                        unsafe { flight_duckdb_struct_child_name_len(lt, i as u64) };
                    if cname_len_u64 == u64::MAX {
                        return Err(format!(
                            "Failed to inspect DuckDB STRUCT child name length at index {i}"
                        ));
                    }
                    let cname_len = usize::try_from(cname_len_u64).map_err(|_| {
                        "RESOURCE_EXHAUSTED: DuckDB STRUCT child name length overflow".to_string()
                    })?;
                    child_types_copy_bytes = child_types_copy_bytes
                        .checked_add(64)
                        .and_then(|v| v.checked_add(cname_len))
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: DuckDB STRUCT type copy size overflow".to_string()
                        })?;
                    let child_lt =
                        LogicalTypeGuard(unsafe { libduckdb_sys::duckdb_struct_type_child_type(lt, i as u64) });
                    children.push(Self::from_duckdb_and_arrow(
                        child_lt.0,
                        fields[i].data_type(),
                        depth + 1,
                        memory_budget,
                    )?);
                }
                Ok(Self::Struct {
                    children,
                    child_types_copy_bytes,
                })
            }
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_MAP => {
                let DataType::Map(entry_field, _) = arrow_dt else {
                    return Err(format!(
                        "Unsupported Arrow target type {arrow_dt:?} for DuckDB MAP column"
                    ));
                };
                let DataType::Struct(kv_fields) = entry_field.data_type() else {
                    return Err(format!(
                        "Unexpected Arrow MAP entry type {:?}",
                        entry_field.data_type()
                    ));
                };
                if kv_fields.len() != 2 {
                    return Err(format!(
                        "Unexpected Arrow MAP entry field count {}",
                        kv_fields.len()
                    ));
                }
                let key_lt = LogicalTypeGuard(unsafe { libduckdb_sys::duckdb_map_type_key_type(lt) });
                let val_lt = LogicalTypeGuard(unsafe { libduckdb_sys::duckdb_map_type_value_type(lt) });
                let key = Self::from_duckdb_and_arrow(
                    key_lt.0,
                    kv_fields[0].data_type(),
                    depth + 1,
                    memory_budget,
                )?;
                let value = Self::from_duckdb_and_arrow(
                    val_lt.0,
                    kv_fields[1].data_type(),
                    depth + 1,
                    memory_budget,
                )?;
                Ok(Self::Map {
                    key: Box::new(key),
                    value: Box::new(value),
                })
            }
            libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UNION => {
                let DataType::Union(u_fields, _) = arrow_dt else {
                    return Err(format!(
                        "Unsupported Arrow target type {arrow_dt:?} for DuckDB UNION column"
                    ));
                };
                let count = unsafe { libduckdb_sys::duckdb_union_type_member_count(lt) } as usize;
                if count != u_fields.len() {
                    return Err(format!(
                        "DuckDB UNION member count ({count}) does not match Arrow schema ({})",
                        u_fields.len()
                    ));
                }
                let mut members = Vec::with_capacity(count);
                // `UnionType::CopyMemberTypes` + `LogicalType::UNION` allocates `StructTypeInfo`
                // holding `(tag + count)` `pair<std::string, LogicalType>` entries (~64 B + name).
                let mut member_types_copy_bytes = 192usize;
                for (i, (_, f)) in u_fields.iter().enumerate() {
                    let mname_len_u64 =
                        unsafe { flight_duckdb_union_member_name_len(lt, i as u64) };
                    if mname_len_u64 == u64::MAX {
                        return Err(format!(
                            "Failed to inspect DuckDB UNION member name length at index {i}"
                        ));
                    }
                    let mname_len = usize::try_from(mname_len_u64).map_err(|_| {
                        "RESOURCE_EXHAUSTED: DuckDB UNION member name length overflow".to_string()
                    })?;
                    member_types_copy_bytes = member_types_copy_bytes
                        .checked_add(64)
                        .and_then(|v| v.checked_add(mname_len))
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: DuckDB UNION member types copy overflow"
                                .to_string()
                        })?;
                    let mem_lt = LogicalTypeGuard(unsafe {
                        libduckdb_sys::duckdb_union_type_member_type(lt, i as u64)
                    });
                    members.push(Self::from_duckdb_and_arrow(
                        mem_lt.0,
                        f.data_type(),
                        depth + 1,
                        memory_budget,
                    )?);
                }
                Ok(Self::Union {
                    members,
                    member_types_copy_bytes,
                })
            }
            other => Err(format!(
                "Unsupported DuckDB column type id {other} for bounded Arrow export"
            )),
        }
    }
}

#[derive(Clone, Copy)]
enum RowSelection<'a> {
    Range { start: usize, len: usize },
    Spans(&'a [(usize, usize)]),
}

impl<'a> RowSelection<'a> {
    #[inline]
    fn total_rows(&self) -> Result<usize, String> {
        match *self {
            RowSelection::Range { len, .. } => Ok(len),
            RowSelection::Spans(spans) => {
                let mut total = 0usize;
                for &(_, len) in spans {
                    total = total.checked_add(len).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Nested Arrow row count overflow".to_string()
                    })?;
                }
                Ok(total)
            }
        }
    }

    #[inline]
    fn for_each_row<F>(&self, mut f: F) -> Result<(), String>
    where
        F: FnMut(usize) -> Result<(), String>,
    {
        match *self {
            RowSelection::Range { start, len } => {
                let end = start.checked_add(len).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: Row range end overflow".to_string()
                })?;
                for idx in start..end {
                    f(idx)?;
                }
            }
            RowSelection::Spans(spans) => {
                for &(start, len) in spans {
                    let end = start.checked_add(len).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Row span end overflow".to_string()
                    })?;
                    for idx in start..end {
                        f(idx)?;
                    }
                }
            }
        }
        Ok(())
    }
}

#[inline]
fn all_valid_at(parent_validities: &[*mut u64], vec_validity: *mut u64, row_idx: usize) -> bool {
    for &pv in parent_validities {
        if !pv.is_null() && !unsafe { libduckdb_sys::duckdb_validity_row_is_valid(pv, row_idx as u64) } {
            return false;
        }
    }
    if !vec_validity.is_null()
        && !unsafe { libduckdb_sys::duckdb_validity_row_is_valid(vec_validity, row_idx as u64) }
    {
        return false;
    }
    true
}

#[derive(Clone, Copy)]
struct VectorExportEstimate {
    resident: usize,
    transient: usize,
    node_count: usize,
}

#[inline]
fn check_export_budget_ceiling(
    budget: &Arc<MemoryBudget>,
    prior_resident: usize,
    cur_resident: usize,
    cur_transient: usize,
) -> Result<(), String> {
    let limit = budget.max_bytes();
    let total = prior_resident
        .checked_add(cur_resident)
        .and_then(|v| v.checked_add(cur_transient));
    match total {
        Some(t) if t <= limit => Ok(()),
        Some(t) => Err(format!(
            "RESOURCE_EXHAUSTED: Global execution memory budget exceeded (requested={t}, limit={limit})"
        )),
        None => Err(format!(
            "RESOURCE_EXHAUSTED: Global execution memory budget overflow (limit={limit})"
        )),
    }
}

/// Exact recursive capacity model for DuckDB 2.0.1 `Vector(LogicalType, capacity)`
/// (`vector.cpp:273-297`, `array_vector.cpp:16-19`, `list_vector.cpp:11-18`,
/// `struct_vector.cpp:12-19`, `vector_buffer.cpp:22-30`).
/// Closes FA-P1-04 R13 §2.1 (`LIST`/`MAP` default-capacity `Vector` construction multiplying
/// `STANDARD_VECTOR_SIZE` by `ARRAY` size) and §3.1 (`GEOMETRY`/`BOOL8` internal vector).
fn duckdb_vector_init_bytes(
    plan: &ColumnExportPlan,
    capacity: usize,
    std_vec_size: usize,
    budget_limit: usize,
) -> Result<usize, String> {
    let check = |v: usize| -> Result<usize, String> {
        if v > budget_limit {
            Err(format!(
                "RESOURCE_EXHAUSTED: Global execution memory budget exceeded (requested={v}, limit={budget_limit})"
            ))
        } else {
            Ok(v)
        }
    };
    let val_and_hdr = duckdb_validity_mask_bytes(capacity)
        .checked_add(DUCKDB_VECTOR_BUFFER_OVERHEAD_BYTES)
        .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp vector header overflow".to_string())?;
    match plan {
        ColumnExportPlan::Null | ColumnExportPlan::Bool { .. } => {
            let total = capacity
                .checked_add(val_and_hdr)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp vector overflow".to_string())?;
            check(total)
        }
        ColumnExportPlan::FixedWidth { elem_bytes }
        | ColumnExportPlan::Decimal {
            phys_bytes: elem_bytes,
            ..
        } => {
            let total = capacity
                .checked_mul(*elem_bytes)
                .and_then(|v| v.checked_add(val_and_hdr))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp vector overflow".to_string())?;
            check(total)
        }
        ColumnExportPlan::VarBinary { .. } | ColumnExportPlan::UuidString { .. } => {
            let total = capacity
                .checked_mul(16)
                .and_then(|v| v.checked_add(val_and_hdr))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp vector overflow".to_string())?;
            check(total)
        }
        ColumnExportPlan::Enum { index_bytes, .. } => {
            let total = capacity
                .checked_mul(*index_bytes)
                .and_then(|v| v.checked_add(val_and_hdr))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp vector overflow".to_string())?;
            check(total)
        }
        ColumnExportPlan::List { child, .. } => {
            let entries = capacity
                .checked_mul(16)
                .and_then(|v| v.checked_add(val_and_hdr))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp list vector overflow".to_string())?;
            check(entries)?;
            let child_bytes =
                duckdb_vector_init_bytes(child, std_vec_size, std_vec_size, budget_limit)?;
            let total = entries
                .checked_add(child_bytes)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp list vector overflow".to_string())?;
            check(total)
        }
        ColumnExportPlan::Map { key, value } => {
            let entries = capacity
                .checked_mul(16)
                .and_then(|v| v.checked_add(val_and_hdr))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp map vector overflow".to_string())?;
            let struct_hdr = duckdb_validity_mask_bytes(std_vec_size)
                .checked_add(DUCKDB_VECTOR_BUFFER_OVERHEAD_BYTES)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp map struct overflow".to_string())?;
            let base = entries
                .checked_add(struct_hdr)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp map vector overflow".to_string())?;
            check(base)?;
            let k_bytes = duckdb_vector_init_bytes(key, std_vec_size, std_vec_size, budget_limit)?;
            let v_bytes =
                duckdb_vector_init_bytes(value, std_vec_size, std_vec_size, budget_limit)?;
            let total = base
                .checked_add(k_bytes)
                .and_then(|v| v.checked_add(v_bytes))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp map vector overflow".to_string())?;
            check(total)
        }
        ColumnExportPlan::FixedSizeList { array_size, child } => {
            let child_cap = capacity.checked_mul(*array_size).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB temp array vector capacity overflow".to_string()
            })?;
            check(val_and_hdr)?;
            let child_bytes =
                duckdb_vector_init_bytes(child, child_cap, std_vec_size, budget_limit)?;
            let total = val_and_hdr
                .checked_add(child_bytes)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp array vector overflow".to_string())?;
            check(total)
        }
        ColumnExportPlan::Struct { children, .. } => {
            let mut total = check(val_and_hdr)?;
            for child in children {
                let cb = duckdb_vector_init_bytes(child, capacity, std_vec_size, budget_limit)?;
                total = total.checked_add(cb).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB temp struct vector overflow".to_string()
                })?;
                check(total)?;
            }
            Ok(total)
        }
        ColumnExportPlan::Union { members, .. } => {
            let tag_bytes = capacity
                .checked_add(val_and_hdr)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp union tag overflow".to_string())?;
            let mut total = val_and_hdr
                .checked_add(tag_bytes)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB temp union overflow".to_string())?;
            check(total)?;
            for m in members {
                let mb = duckdb_vector_init_bytes(m, capacity, std_vec_size, budget_limit)?;
                total = total.checked_add(mb).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB temp union member overflow".to_string()
                })?;
                check(total)?;
            }
            Ok(total)
        }
    }
}

/// Retained + construction-time extra peak of `Vector::Slice(other, sel, count)` or
/// `VectorBuffer::FlattenSliceInternal(type, sel, count)` (`vector.cpp:216-234`,
/// `struct_vector.cpp:27-40,276-291`, `array_vector.cpp:105-132`, `flat_vector.cpp:202-218`,
/// `list_vector.cpp:215-224`, `string_vector.cpp:163-175`).
/// Closes FA-P1-04 R16 §2.1 (`LIST<STRUCT(..., ARRAY, ARRAY)>`), §2.2 (`LIST<UNION(ARRAY)>`),
/// and `MAP<ARRAY, ARRAY>` cross-field retained slice lifetime!
#[derive(Clone, Copy)]
struct DuckDbSliceEstimate {
    /// Bytes retained inside the sliced `child_copy` until `ArrowListData`/`ArrowMapData::Append` returns.
    retained: usize,
    /// Temporary extra bytes alive ONLY during `Slice`/`FlattenSliceInternal` construction
    /// (e.g. `SelectionVector` in `VectorArrayBuffer::FlattenSliceInternal`, freed on return).
    build_extra: usize,
}

impl DuckDbSliceEstimate {
    #[inline]
    fn total_peak(self) -> Result<usize, String> {
        self.retained.checked_add(self.build_extra).ok_or_else(|| {
            "RESOURCE_EXHAUSTED: DuckDB slice/flatten peak overflow".to_string()
        })
    }
}

/// Exact mirror of `VectorBuffer::FlattenSliceInternal(type, sel, count)` across all vector types:
/// - `StandardVectorBuffer` / `VectorStringBuffer` (`flat_vector.cpp:205-217`, `string_vector.cpp:163-175`):
///   allocates `max(STANDARD_VECTOR_SIZE, count)` slots (min 2,048!) + validity mask; strings share heap.
/// - `VectorListBuffer` (`list_vector.cpp:215-224`): flattens `max(STANDARD_VECTOR_SIZE, count)`
///   16-byte `list_entry_t` offsets (child is already flat in `DataChunk`).
/// - `VectorArrayBuffer` (`array_vector.cpp:105-132`): allocates local `SelectionVector(count * array_size)`
///   (`build_extra`, freed on return) while recursively flattening child (`retained` survives in parent!).
/// - `VectorStructBuffer` (`struct_vector.cpp:276-291`, both `STRUCT` and `UNION`): sequentially flattens
///   every child, keeping earlier children's `retained` alive during later children's `Flatten`!
fn duckdb_vector_flatten_estimate(
    plan: &ColumnExportPlan,
    count: usize,
    std_vec_size: usize,
    budget_limit: usize,
) -> Result<DuckDbSliceEstimate, String> {
    let check = |v: usize| -> Result<usize, String> {
        if v > budget_limit {
            Err(format!(
                "RESOURCE_EXHAUSTED: Global execution memory budget exceeded (requested={v}, limit={budget_limit})"
            ))
        } else {
            Ok(v)
        }
    };
    let alloc_count = count.max(std_vec_size);
    let val_and_hdr = duckdb_validity_mask_bytes(alloc_count)
        .checked_add(DUCKDB_VECTOR_BUFFER_OVERHEAD_BYTES)
        .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB vector flatten header overflow".to_string())?;
    match plan {
        ColumnExportPlan::Null | ColumnExportPlan::Bool { .. } => {
            let retained = check(alloc_count.checked_add(val_and_hdr).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB leaf flatten overflow".to_string()
            })?)?;
            Ok(DuckDbSliceEstimate {
                retained,
                build_extra: 0,
            })
        }
        ColumnExportPlan::FixedWidth { elem_bytes }
        | ColumnExportPlan::Decimal {
            phys_bytes: elem_bytes,
            ..
        } => {
            let retained = check(
                alloc_count
                    .checked_mul(*elem_bytes)
                    .and_then(|v| v.checked_add(val_and_hdr))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB fixed-width flatten overflow".to_string()
                    })?,
            )?;
            Ok(DuckDbSliceEstimate {
                retained,
                build_extra: 0,
            })
        }
        ColumnExportPlan::VarBinary { .. } | ColumnExportPlan::UuidString { .. } => {
            let retained = check(
                alloc_count
                    .checked_mul(16)
                    .and_then(|v| v.checked_add(val_and_hdr))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB string flatten overflow".to_string()
                    })?,
            )?;
            Ok(DuckDbSliceEstimate {
                retained,
                build_extra: 0,
            })
        }
        ColumnExportPlan::Enum { index_bytes, .. } => {
            let retained = check(
                alloc_count
                    .checked_mul(*index_bytes)
                    .and_then(|v| v.checked_add(val_and_hdr))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB enum flatten overflow".to_string()
                    })?,
            )?;
            Ok(DuckDbSliceEstimate {
                retained,
                build_extra: 0,
            })
        }
        ColumnExportPlan::List { .. } | ColumnExportPlan::Map { .. } => {
            let retained = check(
                alloc_count
                    .checked_mul(16)
                    .and_then(|v| v.checked_add(val_and_hdr))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB list flatten overflow".to_string()
                    })?,
            )?;
            Ok(DuckDbSliceEstimate {
                retained,
                build_extra: 0,
            })
        }
        ColumnExportPlan::FixedSizeList { array_size, child } => {
            let target_child_size = count.checked_mul(*array_size).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB array flatten child count overflow".to_string()
            })?;
            let child_sel_bytes = target_child_size.checked_mul(4).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB array flatten selection overflow".to_string()
            })?;
            check(val_and_hdr.checked_add(child_sel_bytes).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB array flatten overflow".to_string()
            })?)?;
            let child_flat = duckdb_vector_flatten_estimate(
                child,
                target_child_size,
                std_vec_size,
                budget_limit,
            )?;
            let retained = val_and_hdr.checked_add(child_flat.retained).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB array flatten retained overflow".to_string()
            })?;
            let build_extra = child_sel_bytes
                .checked_add(child_flat.build_extra)
                .ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB array flatten build overflow".to_string()
                })?;
            check(retained.checked_add(build_extra).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB array flatten peak overflow".to_string()
            })?)?;
            Ok(DuckDbSliceEstimate {
                retained,
                build_extra,
            })
        }
        ColumnExportPlan::Struct { children, .. } => {
            let mut retained = check(val_and_hdr)?;
            let mut max_peak = retained;
            for c in children {
                let cf = duckdb_vector_flatten_estimate(c, count, std_vec_size, budget_limit)?;
                let step_peak = retained
                    .checked_add(cf.total_peak()?)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB struct flatten overflow".to_string())?;
                check(step_peak)?;
                max_peak = max_peak.max(step_peak);
                retained = retained
                    .checked_add(cf.retained)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB struct flatten overflow".to_string())?;
            }
            Ok(DuckDbSliceEstimate {
                retained,
                build_extra: max_peak.saturating_sub(retained),
            })
        }
        ColumnExportPlan::Union { members, .. } => {
            let tag_bytes = alloc_count
                .checked_add(val_and_hdr)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB union tag flatten overflow".to_string())?;
            let mut retained = check(val_and_hdr.checked_add(tag_bytes).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB union flatten overflow".to_string()
            })?)?;
            let mut max_peak = retained;
            for m in members {
                let mf = duckdb_vector_flatten_estimate(m, count, std_vec_size, budget_limit)?;
                let step_peak = retained
                    .checked_add(mf.total_peak()?)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB union flatten overflow".to_string())?;
                check(step_peak)?;
                max_peak = max_peak.max(step_peak);
                retained = retained
                    .checked_add(mf.retained)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB union flatten overflow".to_string())?;
            }
            Ok(DuckDbSliceEstimate {
                retained,
                build_extra: max_peak.saturating_sub(retained),
            })
        }
    }
}

/// Exact mirror of `child_copy.Slice(child, child_sel, count)` (`vector.cpp:216-234`,
/// `vector_buffer.cpp:214-259`, `flat_vector.cpp:117-127`, `struct_vector.cpp:27-40,158-161`,
/// `array_vector.hpp:46-54` -> `array_vector.cpp:105-132`):
/// - `FixedSizeList` (`ARRAY`) does NOT override `SliceInternal(sel, count)` and IMMEDIATELY calls
///   `FlattenSliceInternal`, retaining the flattened child data inside `child_copy` until `Append` ends!
/// - `Struct` and `Union` (`VectorStructBuffer`) slice every field in order and retain ALL children's
///   sliced buffers simultaneously inside `child_copy` during subsequent fields' `Slice` AND `AppendChild`!
/// - Scalars, `List`, and `Map` inherit `StandardVectorBuffer::SliceInternal(sel, count)` (`DictionaryBuffer`,
///   zero data copy).
fn duckdb_vector_slice_estimate(
    plan: &ColumnExportPlan,
    count: usize,
    std_vec_size: usize,
    budget_limit: usize,
) -> Result<DuckDbSliceEstimate, String> {
    let check = |v: usize| -> Result<usize, String> {
        if v > budget_limit {
            Err(format!(
                "RESOURCE_EXHAUSTED: Global execution memory budget exceeded (requested={v}, limit={budget_limit})"
            ))
        } else {
            Ok(v)
        }
    };
    match plan {
        ColumnExportPlan::FixedSizeList { .. } => {
            duckdb_vector_flatten_estimate(plan, count, std_vec_size, budget_limit)
        }
        ColumnExportPlan::Struct { children, .. } => {
            let cap = count.max(std_vec_size);
            let mut retained = check(
                duckdb_validity_mask_bytes(cap)
                    .saturating_add(DUCKDB_VECTOR_BUFFER_OVERHEAD_BYTES),
            )?;
            let mut max_peak = retained;
            for c in children {
                let cs = duckdb_vector_slice_estimate(c, count, std_vec_size, budget_limit)?;
                let step_peak = retained
                    .checked_add(cs.total_peak()?)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB sliced struct overflow".to_string())?;
                check(step_peak)?;
                max_peak = max_peak.max(step_peak);
                retained = retained
                    .checked_add(cs.retained)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB sliced struct overflow".to_string())?;
            }
            Ok(DuckDbSliceEstimate {
                retained,
                build_extra: max_peak.saturating_sub(retained),
            })
        }
        ColumnExportPlan::Union { members, .. } => {
            let cap = count.max(std_vec_size);
            // `VectorStructBuffer` header/validity + `DictionaryBuffer` on `tag` (`StandardVectorBuffer`)
            let mut retained = check(
                duckdb_validity_mask_bytes(cap)
                    .saturating_add(DUCKDB_VECTOR_BUFFER_OVERHEAD_BYTES * 2),
            )?;
            let mut max_peak = retained;
            for m in members {
                let ms = duckdb_vector_slice_estimate(m, count, std_vec_size, budget_limit)?;
                let step_peak = retained
                    .checked_add(ms.total_peak()?)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB sliced union overflow".to_string())?;
                check(step_peak)?;
                max_peak = max_peak.max(step_peak);
                retained = retained
                    .checked_add(ms.retained)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB sliced union overflow".to_string())?;
            }
            Ok(DuckDbSliceEstimate {
                retained,
                build_extra: max_peak.saturating_sub(retained),
            })
        }
        _ => Ok(DuckDbSliceEstimate {
            retained: check(DUCKDB_VECTOR_BUFFER_OVERHEAD_BYTES)?,
            build_extra: 0,
        }),
    }
}

/// Returns `true` iff `Vector::GetValue` allocates neither `ExtraValueInfo` nor an independent
/// `LogicalTypeInfo` heap object per element (excludes `Decimal`, `VarBinary`, and all nested types!).
#[inline]
fn is_fixed_value_leaf(plan: &ColumnExportPlan) -> bool {
    matches!(
        plan,
        ColumnExportPlan::Null
            | ColumnExportPlan::Bool { .. }
            | ColumnExportPlan::FixedWidth { .. }
            | ColumnExportPlan::UuidString { .. }
            | ColumnExportPlan::Enum { .. }
    )
}

/// Returns `true` iff `Value::Hash()` builds a simple fixed-width capacity-1 `StandardVectorBuffer`
/// with zero dynamic growth and zero nested `VectorOperations::Hash` allocations (includes `Decimal`
/// since `Vector(*this, 1)` shares `this->type_` without allocating a new `DecimalTypeInfo`).
#[inline]
fn is_scalar_hash_key_leaf(plan: &ColumnExportPlan) -> bool {
    matches!(
        plan,
        ColumnExportPlan::Null
            | ColumnExportPlan::Bool { .. }
            | ColumnExportPlan::FixedWidth { .. }
            | ColumnExportPlan::Decimal { .. }
            | ColumnExportPlan::UuidString { .. }
            | ColumnExportPlan::Enum { .. }
    )
}

/// Counts valid (non-NULL) elements in `[off..end)` of a flat DuckDB vector via word-level popcount.
#[inline]
fn count_valid_in_range(vec: libduckdb_sys::duckdb_vector, off: usize, end: usize) -> usize {
    let len = end.saturating_sub(off);
    if len == 0 {
        return 0;
    }
    let validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(vec) };
    if validity.is_null() {
        return len;
    }
    let mut count = 0usize;
    let mut idx = off;
    while idx < end && (idx & 63) != 0 {
        let word = unsafe { *validity.add(idx >> 6) };
        if (word & (1u64 << (idx & 63))) != 0 {
            count += 1;
        }
        idx += 1;
    }
    while idx + 64 <= end {
        let word = unsafe { *validity.add(idx >> 6) };
        count += word.count_ones() as usize;
        idx += 64;
    }
    while idx < end {
        let word = unsafe { *validity.add(idx >> 6) };
        if (word & (1u64 << (idx & 63))) != 0 {
            count += 1;
        }
        idx += 1;
    }
    count
}

#[derive(Clone, Copy)]
struct ValueTreeEstimate {
    /// Bytes retained inside the returned `duckdb::Value` while held by any enclosing container.
    retained: usize,
    /// Temporary extra bytes alive only during construction (e.g. `push_back` realloc old buffer,
    /// `Value::MAP` dual layers + dual `value_set_t`, `StructType::GetChildTypes` copy).
    peak_extra: usize,
}

impl ValueTreeEstimate {
    #[inline]
    fn total_peak(self) -> Result<usize, String> {
        self.retained.checked_add(self.peak_extra).ok_or_else(|| {
            "RESOURCE_EXHAUSTED: DuckDB Value tree peak overflow".to_string()
        })
    }
}

#[inline]
fn value_vector_retained_and_realloc(len: usize) -> Result<(usize, usize), String> {
    if len == 0 {
        return Ok((0, 0));
    }
    if len == 1 {
        return Ok((DUCKDB_VALUE_SLOT_BYTES, 0));
    }
    let cap = len
        .checked_next_power_of_two()
        .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB Value vector capacity overflow".to_string())?;
    let retained = cap
        .checked_mul(DUCKDB_VALUE_SLOT_BYTES)
        .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB Value vector size overflow".to_string())?;
    let realloc = (cap / 2)
        .checked_mul(DUCKDB_VALUE_SLOT_BYTES)
        .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB Value vector realloc overflow".to_string())?;
    Ok((retained, realloc))
}

/// Exact mirror of DuckDB `ArenaAllocator::AllocateNewBlock` (`arena_allocator.cpp:63-94`) for
/// `StringHeap` (`VectorStringBuffer::SetValue` -> `GetHeap().AddBlob`).
struct DuckDbArenaState {
    head_cap: usize,
    head_pos: usize,
}

impl DuckDbArenaState {
    fn new() -> Self {
        Self {
            head_cap: 0,
            head_pos: 0,
        }
    }

    fn alloc(&mut self, len: usize) -> Result<usize, String> {
        // `string_t::INLINE_LENGTH == 12` (compile-time verified in `build.rs`)
        if len <= DUCKDB_STRING_INLINE_LENGTH {
            return Ok(0);
        }
        let fits = self.head_cap > 0
            && self
                .head_pos
                .checked_add(len)
                .map(|end| end <= self.head_cap)
                .unwrap_or(false);
        if fits {
            self.head_pos += len;
            return Ok(0);
        }
        let mut cap = if self.head_cap == 0 {
            DUCKDB_ARENA_INITIAL_CAP
        } else {
            self.head_cap
        };
        if cap > DUCKDB_ARENA_MAX_CAP {
            cap = DUCKDB_ARENA_MAX_CAP;
        }
        if cap < DUCKDB_ARENA_MAX_CAP {
            cap *= 2;
        }
        while cap < len {
            cap = cap
                .checked_mul(2)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB StringHeap arena overflow".to_string())?;
        }
        self.head_cap = cap;
        self.head_pos = len;
        Ok(cap)
    }
}

/// Exact recursive `Vector::SetValue` / `Vector::Reserve` / `ArenaAllocator` simulator for
/// `ArrowUnionData::Append`'s `child_vectors` (`union_data.cpp:26-47`, `array_vector.cpp:153-204`,
/// `list_vector.cpp:46-60,226-247`, `struct_vector.cpp:185-202,247-255`, `flat_vector.cpp:133-156`,
/// `vector_buffer.cpp:261-289`, `string_vector.cpp:93-102`).
/// Closes FA-P1-04 R14 §2.1 (recursive NULL placeholder doubling & second-level `Reserve` rounding)!
struct SetValueTracker<'a> {
    budget: &'a Arc<MemoryBudget>,
    fixed_base: usize,
    std_vec_size: usize,
    live_total: usize,
    peak_total: usize,
    active_val_retained: usize,
}

impl<'a> SetValueTracker<'a> {
    fn check_peak(&mut self, candidate: usize) -> Result<(), String> {
        if candidate > self.peak_total {
            self.peak_total = candidate;
        }
        check_export_budget_ceiling(self.budget, self.fixed_base, 0, self.peak_total)
    }

    fn add_live(&mut self, delta: usize) -> Result<(), String> {
        self.live_total = self.live_total.checked_add(delta).ok_or_else(|| {
            "RESOURCE_EXHAUSTED: DuckDB UNION child_vectors live size overflow".to_string()
        })?;
        let cur = self
            .live_total
            .checked_add(self.active_val_retained)
            .ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB UNION child_vectors peak overflow".to_string()
            })?;
        self.check_peak(cur)
    }

    fn observe_transient(&mut self, extra: usize) -> Result<(), String> {
        let cur = self
            .live_total
            .checked_add(self.active_val_retained)
            .and_then(|v| v.checked_add(extra))
            .ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB UNION child_vectors transient overflow".to_string()
            })?;
        self.check_peak(cur)
    }

    fn replace_live(&mut self, old_bytes: usize, new_bytes: usize) -> Result<(), String> {
        // `StandardVectorBuffer::ReserveInternal` allocates `new_bytes` while `old_bytes` is alive!
        self.observe_transient(new_bytes)?;
        self.live_total = self
            .live_total
            .saturating_sub(old_bytes)
            .checked_add(new_bytes)
            .ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB UNION child_vectors live update overflow".to_string()
            })?;
        let cur = self
            .live_total
            .checked_add(self.active_val_retained)
            .ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB UNION child_vectors peak overflow".to_string()
            })?;
        self.check_peak(cur)
    }
}

struct DuckDbSetValueNode {
    cur_cap: usize,
    kind: SetValueNodeKind,
}

enum SetValueNodeKind {
    Leaf {
        slot_bytes: usize,
        arena: Option<DuckDbArenaState>,
    },
    FixedSizeList {
        array_size: usize,
        child: Box<DuckDbSetValueNode>,
    },
    List {
        child_size: usize,
        child: Box<DuckDbSetValueNode>,
    },
    Map {
        child_size: usize,
        struct_cap: usize,
        key: Box<DuckDbSetValueNode>,
        value: Box<DuckDbSetValueNode>,
    },
    Struct {
        children: Vec<DuckDbSetValueNode>,
    },
    Union {
        tag: Box<DuckDbSetValueNode>,
        members: Vec<DuckDbSetValueNode>,
    },
}

impl DuckDbSetValueNode {
    fn init(
        plan: &ColumnExportPlan,
        capacity: usize,
        tracker: &mut SetValueTracker<'_>,
    ) -> Result<Self, String> {
        let val_and_hdr = duckdb_validity_mask_bytes(capacity)
            .checked_add(DUCKDB_VECTOR_BUFFER_OVERHEAD_BYTES)
            .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB child_vector header overflow".to_string())?;
        match plan {
            ColumnExportPlan::Null | ColumnExportPlan::Bool { .. } => {
                let bytes = capacity.checked_add(val_and_hdr).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB child_vector overflow".to_string()
                })?;
                tracker.add_live(bytes)?;
                Ok(Self {
                    cur_cap: capacity,
                    kind: SetValueNodeKind::Leaf {
                        slot_bytes: 1,
                        arena: None,
                    },
                })
            }
            ColumnExportPlan::FixedWidth { elem_bytes }
            | ColumnExportPlan::Decimal {
                phys_bytes: elem_bytes,
                ..
            } => {
                let bytes = capacity
                    .checked_mul(*elem_bytes)
                    .and_then(|v| v.checked_add(val_and_hdr))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB child_vector overflow".to_string()
                    })?;
                tracker.add_live(bytes)?;
                Ok(Self {
                    cur_cap: capacity,
                    kind: SetValueNodeKind::Leaf {
                        slot_bytes: *elem_bytes,
                        arena: None,
                    },
                })
            }
            ColumnExportPlan::VarBinary { .. } => {
                let bytes = capacity
                    .checked_mul(16)
                    .and_then(|v| v.checked_add(val_and_hdr))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB child_vector overflow".to_string()
                    })?;
                tracker.add_live(bytes)?;
                Ok(Self {
                    cur_cap: capacity,
                    kind: SetValueNodeKind::Leaf {
                        slot_bytes: 16,
                        arena: Some(DuckDbArenaState::new()),
                    },
                })
            }
            ColumnExportPlan::UuidString { .. } => {
                let bytes = capacity
                    .checked_mul(16)
                    .and_then(|v| v.checked_add(val_and_hdr))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB child_vector overflow".to_string()
                    })?;
                tracker.add_live(bytes)?;
                Ok(Self {
                    cur_cap: capacity,
                    kind: SetValueNodeKind::Leaf {
                        slot_bytes: 16,
                        arena: None,
                    },
                })
            }
            ColumnExportPlan::Enum { index_bytes, .. } => {
                let bytes = capacity
                    .checked_mul(*index_bytes)
                    .and_then(|v| v.checked_add(val_and_hdr))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB child_vector overflow".to_string()
                    })?;
                tracker.add_live(bytes)?;
                Ok(Self {
                    cur_cap: capacity,
                    kind: SetValueNodeKind::Leaf {
                        slot_bytes: *index_bytes,
                        arena: None,
                    },
                })
            }
            ColumnExportPlan::FixedSizeList { array_size, child } => {
                tracker.add_live(val_and_hdr)?;
                let child_cap = capacity.checked_mul(*array_size).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB child_vector array capacity overflow".to_string()
                })?;
                let child_node = Self::init(child, child_cap, tracker)?;
                Ok(Self {
                    cur_cap: capacity,
                    kind: SetValueNodeKind::FixedSizeList {
                        array_size: *array_size,
                        child: Box::new(child_node),
                    },
                })
            }
            ColumnExportPlan::List { child, .. } => {
                let entries = capacity
                    .checked_mul(16)
                    .and_then(|v| v.checked_add(val_and_hdr))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB child_vector list overflow".to_string()
                    })?;
                tracker.add_live(entries)?;
                let std_sz = tracker.std_vec_size;
                let child_node = Self::init(child, std_sz, tracker)?;
                Ok(Self {
                    cur_cap: capacity,
                    kind: SetValueNodeKind::List {
                        child_size: 0,
                        child: Box::new(child_node),
                    },
                })
            }
            ColumnExportPlan::Map { key, value } => {
                let entries = capacity
                    .checked_mul(16)
                    .and_then(|v| v.checked_add(val_and_hdr))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB child_vector map overflow".to_string()
                    })?;
                let std_sz = tracker.std_vec_size;
                let struct_hdr = duckdb_validity_mask_bytes(std_sz)
                    .checked_add(DUCKDB_VECTOR_BUFFER_OVERHEAD_BYTES)
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB child_vector map struct overflow".to_string()
                    })?;
                tracker.add_live(entries.checked_add(struct_hdr).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB child_vector map overflow".to_string()
                })?)?;
                let k_node = Self::init(key, std_sz, tracker)?;
                let v_node = Self::init(value, std_sz, tracker)?;
                Ok(Self {
                    cur_cap: capacity,
                    kind: SetValueNodeKind::Map {
                        child_size: 0,
                        struct_cap: std_sz,
                        key: Box::new(k_node),
                        value: Box::new(v_node),
                    },
                })
            }
            ColumnExportPlan::Struct { children, .. } => {
                tracker.add_live(val_and_hdr)?;
                let mut child_nodes = Vec::with_capacity(children.len());
                for c in children {
                    child_nodes.push(Self::init(c, capacity, tracker)?);
                }
                Ok(Self {
                    cur_cap: capacity,
                    kind: SetValueNodeKind::Struct {
                        children: child_nodes,
                    },
                })
            }
            ColumnExportPlan::Union { members, .. } => {
                tracker.add_live(val_and_hdr)?;
                let tag_bytes = capacity.checked_add(val_and_hdr).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB child_vector union tag overflow".to_string()
                })?;
                tracker.add_live(tag_bytes)?;
                let tag_node = Self {
                    cur_cap: capacity,
                    kind: SetValueNodeKind::Leaf {
                        slot_bytes: 1,
                        arena: None,
                    },
                };
                let mut member_nodes = Vec::with_capacity(members.len());
                for m in members {
                    member_nodes.push(Self::init(m, capacity, tracker)?);
                }
                Ok(Self {
                    cur_cap: capacity,
                    kind: SetValueNodeKind::Union {
                        tag: Box::new(tag_node),
                        members: member_nodes,
                    },
                })
            }
        }
    }

    /// Exact mirror of `VectorBuffer::Reserve` + `ReserveInternal` (`vector_buffer.cpp:261-282`,
    /// `flat_vector.cpp:133-156`, `array_vector.cpp:153-159`, `struct_vector.cpp:247-255`).
    fn reserve(
        &mut self,
        required_cap: usize,
        tracker: &mut SetValueTracker<'_>,
    ) -> Result<(), String> {
        if required_cap <= self.cur_cap {
            return Ok(());
        }
        let new_cap = next_power_of_two_duckdb(required_cap).ok_or_else(|| {
            "RESOURCE_EXHAUSTED: DuckDB child_vector Reserve capacity overflow".to_string()
        })?;
        let old_cap = self.cur_cap;
        let old_val = duckdb_validity_mask_bytes(old_cap);
        let new_val = duckdb_validity_mask_bytes(new_cap);
        match &mut self.kind {
            SetValueNodeKind::Leaf { slot_bytes, .. } => {
                let old_data = old_cap.checked_mul(*slot_bytes).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB leaf Reserve overflow".to_string()
                })?;
                let new_data = new_cap.checked_mul(*slot_bytes).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB leaf Reserve overflow".to_string()
                })?;
                tracker.replace_live(old_data, new_data)?;
                if new_val != old_val {
                    tracker.replace_live(old_val, new_val)?;
                }
            }
            SetValueNodeKind::FixedSizeList { array_size, child } => {
                if new_val != old_val {
                    tracker.replace_live(old_val, new_val)?;
                }
                let child_req = new_cap.checked_mul(*array_size).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB array Reserve child capacity overflow".to_string()
                })?;
                // `VectorArrayBuffer::ReserveInternal`: calls `child->Reserve(new_size * array_size)`
                // which triggers a SECOND `NextPowerOfTwo` rounding in `VectorBuffer::GetReserveSize`!
                child.reserve(child_req, tracker)?;
            }
            SetValueNodeKind::List { .. } | SetValueNodeKind::Map { .. } => {
                let old_entries = old_cap.checked_mul(16).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB list Reserve overflow".to_string()
                })?;
                let new_entries = new_cap.checked_mul(16).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB list Reserve overflow".to_string()
                })?;
                tracker.replace_live(old_entries, new_entries)?;
                if new_val != old_val {
                    tracker.replace_live(old_val, new_val)?;
                }
            }
            SetValueNodeKind::Struct { children } => {
                if new_val != old_val {
                    tracker.replace_live(old_val, new_val)?;
                }
                for c in children {
                    c.reserve(new_cap, tracker)?;
                }
            }
            SetValueNodeKind::Union { tag, members } => {
                if new_val != old_val {
                    tracker.replace_live(old_val, new_val)?;
                }
                tag.reserve(new_cap, tracker)?;
                for m in members {
                    m.reserve(new_cap, tracker)?;
                }
            }
        }
        self.cur_cap = new_cap;
        Ok(())
    }

    /// Returns the maximum number of consecutive homogeneous `apply_null(1)` calls that can
    /// execute on this subtree without triggering ANY `reserve` reallocation anywhere inside
    /// (`usize::MAX` iff the subtree has no `List`/`Map` nodes or `array_size == 0`).
    /// Used by `apply_null` to preserve DuckDB's EXACT per-element DFS resize order across
    /// multi-layer `LIST`/`MAP`/`ARRAY`/`STRUCT`/`UNION` trees in O(nodes * log(count))
    /// (closes FA-P1-04 R15 §2.2!).
    fn steps_until_next_resize(&self) -> usize {
        match &self.kind {
            SetValueNodeKind::Leaf { .. } => usize::MAX,
            SetValueNodeKind::FixedSizeList { array_size, child } => {
                if *array_size == 0 {
                    return usize::MAX;
                }
                let c = child.steps_until_next_resize();
                if c == usize::MAX {
                    usize::MAX
                } else {
                    c / *array_size
                }
            }
            SetValueNodeKind::List { child_size, child } => child
                .cur_cap
                .saturating_sub(*child_size)
                .min(child.steps_until_next_resize()),
            SetValueNodeKind::Map {
                child_size,
                struct_cap,
                key,
                value,
            } => struct_cap
                .saturating_sub(*child_size)
                .min(key.steps_until_next_resize())
                .min(value.steps_until_next_resize()),
            SetValueNodeKind::Struct { children } => children
                .iter()
                .map(Self::steps_until_next_resize)
                .min()
                .unwrap_or(usize::MAX),
            SetValueNodeKind::Union { members, .. } => members
                .iter()
                .map(Self::steps_until_next_resize)
                .min()
                .unwrap_or(usize::MAX),
        }
    }

    /// Advances `child_size` counters for `steps` resize-free NULL pushes (caller guarantees
    /// `steps <= self.steps_until_next_resize()`).
    fn advance_null_no_resize(&mut self, steps: usize) {
        if steps == 0 {
            return;
        }
        match &mut self.kind {
            SetValueNodeKind::Leaf { .. } => {}
            SetValueNodeKind::FixedSizeList { array_size, child } => {
                if *array_size > 0 && child.steps_until_next_resize() != usize::MAX {
                    child.advance_null_no_resize(steps * *array_size);
                }
            }
            SetValueNodeKind::List { child_size, child } => {
                *child_size += steps;
                child.advance_null_no_resize(steps);
            }
            SetValueNodeKind::Map {
                child_size,
                key,
                value,
                ..
            } => {
                *child_size += steps;
                key.advance_null_no_resize(steps);
                value.advance_null_no_resize(steps);
            }
            SetValueNodeKind::Struct { children } => {
                for c in children {
                    c.advance_null_no_resize(steps);
                }
            }
            SetValueNodeKind::Union { members, .. } => {
                for m in members {
                    m.advance_null_no_resize(steps);
                }
            }
        }
    }

    /// Executes a single `SetValue(Value())` step in DuckDB's exact DFS order
    /// (`list_vector.cpp:58-60,233-237`, `vector_buffer.cpp:284-289`, `array_vector.cpp:195-198`,
    /// `struct_vector.cpp:191-194`).
    fn apply_null_one(&mut self, tracker: &mut SetValueTracker<'_>) -> Result<(), String> {
        match &mut self.kind {
            SetValueNodeKind::Leaf { .. } => Ok(()),
            SetValueNodeKind::FixedSizeList { array_size, child } => {
                child.apply_null(*array_size, tracker)
            }
            SetValueNodeKind::List { child_size, child } => {
                let next_size = child_size.checked_add(1).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB list NULL SetValue count overflow".to_string()
                })?;
                if next_size > child.cur_cap {
                    child.reserve(next_size, tracker)?;
                }
                child.apply_null_one(tracker)?;
                *child_size = next_size;
                Ok(())
            }
            SetValueNodeKind::Map {
                child_size,
                struct_cap,
                key,
                value,
            } => {
                let next_size = child_size.checked_add(1).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB map NULL SetValue count overflow".to_string()
                })?;
                if next_size > *struct_cap {
                    let next_cap = next_power_of_two_duckdb(next_size).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB map Reserve capacity overflow".to_string()
                    })?;
                    let old_val = duckdb_validity_mask_bytes(*struct_cap);
                    let new_val = duckdb_validity_mask_bytes(next_cap);
                    if new_val != old_val {
                        tracker.replace_live(old_val, new_val)?;
                    }
                    key.reserve(next_cap, tracker)?;
                    value.reserve(next_cap, tracker)?;
                    *struct_cap = next_cap;
                }
                key.apply_null_one(tracker)?;
                value.apply_null_one(tracker)?;
                *child_size = next_size;
                Ok(())
            }
            SetValueNodeKind::Struct { children } => {
                for c in children {
                    c.apply_null_one(tracker)?;
                }
                Ok(())
            }
            SetValueNodeKind::Union { members, .. } => {
                for m in members {
                    m.apply_null_one(tracker)?;
                }
                Ok(())
            }
        }
    }

    /// Recursively applies `count` NULL `SetValue(Value())` calls in exact DuckDB lockstep DFS
    /// resize order while running in O(nodes * log(count)) by skipping resize-free segments
    /// (`array_vector.cpp:195-198`, `list_vector.cpp:58-60,233-237`, `struct_vector.cpp:191-194`).
    fn apply_null(
        &mut self,
        mut rem: usize,
        tracker: &mut SetValueTracker<'_>,
    ) -> Result<(), String> {
        while rem > 0 {
            let safe_batch = self.steps_until_next_resize();
            if safe_batch == usize::MAX {
                return Ok(());
            }
            if safe_batch == 0 {
                self.apply_null_one(tracker)?;
                rem -= 1;
            } else {
                let take = rem.min(safe_batch);
                self.advance_null_no_resize(take);
                rem -= take;
            }
        }
        Ok(())
    }

    /// Recursively applies one active `SetValue(row_idx, resolved_value)` call, preserving exact
    /// DuckDB semantics for empty non-NULL lists (`0` `PushBack`s) vs NULL lists (`1` `PushBack`).
    fn apply_value(
        &mut self,
        vec: libduckdb_sys::duckdb_vector,
        plan: &ColumnExportPlan,
        row_idx: usize,
        tracker: &mut SetValueTracker<'_>,
    ) -> Result<(), String> {
        if vec.is_null() {
            return Err("Null DuckDB vector in UNION SetValue admission".to_string());
        }
        let vec_validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(vec) };
        if !all_valid_at(&[], vec_validity, row_idx) {
            return self.apply_null(1, tracker);
        }
        match (&mut self.kind, plan) {
            (SetValueNodeKind::Leaf { arena: Some(arena), .. }, ColumnExportPlan::VarBinary { .. }) => {
                let data_ptr = unsafe { libduckdb_sys::duckdb_vector_get_data(vec) }
                    as *const libduckdb_sys::duckdb_string_t;
                if data_ptr.is_null() {
                    return Err("Null string vector data pointer in UNION SetValue admission".to_string());
                }
                let s = unsafe { *data_ptr.add(row_idx) };
                let slen = unsafe { libduckdb_sys::duckdb_string_t_length(s) } as usize;
                let added = arena.alloc(slen)?;
                if added > 0 {
                    tracker.add_live(added)?;
                }
                Ok(())
            }
            (SetValueNodeKind::Leaf { .. }, _) => Ok(()),
            (
                SetValueNodeKind::FixedSizeList { array_size, child },
                ColumnExportPlan::FixedSizeList {
                    child: child_plan, ..
                },
            ) => {
                if !child_plan.has_dynamic_setvalue() {
                    return Ok(());
                }
                let child_vec = unsafe { libduckdb_sys::duckdb_array_vector_get_child(vec) };
                let off = row_idx.checked_mul(*array_size).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB array SetValue offset overflow".to_string()
                })?;
                let end = off.checked_add(*array_size).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB array SetValue end overflow".to_string()
                })?;
                for i in off..end {
                    child.apply_value(child_vec, child_plan, i, tracker)?;
                }
                Ok(())
            }
            (
                SetValueNodeKind::List { child_size, child },
                ColumnExportPlan::List {
                    child: child_plan, ..
                },
            ) => {
                let entries = unsafe { libduckdb_sys::duckdb_vector_get_data(vec) }
                    as *const libduckdb_sys::duckdb_list_entry;
                if entries.is_null() {
                    return Err("Null list vector data pointer in UNION SetValue admission".to_string());
                }
                let child_vec = unsafe { libduckdb_sys::duckdb_list_vector_get_child(vec) };
                let child_vec_size = unsafe { libduckdb_sys::duckdb_list_vector_get_size(vec) } as usize;
                let e = unsafe { *entries.add(row_idx) };
                let off = usize::try_from(e.offset).map_err(|_| {
                    "RESOURCE_EXHAUSTED: UNION SetValue list offset exceeds usize".to_string()
                })?;
                let len = usize::try_from(e.length).map_err(|_| {
                    "RESOURCE_EXHAUSTED: UNION SetValue list len exceeds usize".to_string()
                })?;
                let end = off.checked_add(len).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: UNION SetValue list slice overflow".to_string()
                })?;
                if end > child_vec_size {
                    return Err(format!(
                        "Invalid DuckDB UNION SetValue list slice [{off}..{end}) > child size {child_vec_size}"
                    ));
                }
                // Empty non-NULL list performs 0 `PushBack` calls (`list_vector.cpp:239-242`)!
                if len == 0 {
                    return Ok(());
                }
                if child_plan.has_dynamic_setvalue() {
                    // Exact per-element `VectorListBuffer::PushBack` order (`list_vector.cpp:58-60,239-242`,
                    // `vector_buffer.cpp:284-289`): reserve child by +1 only when needed and apply
                    // each element immediately so dynamic descendants grow before later outer resizes!
                    for i in off..end {
                        let next_size = child_size.checked_add(1).ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: UNION SetValue list child count overflow"
                                .to_string()
                        })?;
                        if next_size > child.cur_cap {
                            child.reserve(next_size, tracker)?;
                        }
                        child.apply_value(child_vec, child_plan, i, tracker)?;
                        *child_size = next_size;
                    }
                } else {
                    let target = child_size.checked_add(len).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION SetValue list child count overflow".to_string()
                    })?;
                    while child.cur_cap < target {
                        let step_req = child.cur_cap.checked_add(1).ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: UNION SetValue list Reserve overflow".to_string()
                        })?;
                        child.reserve(step_req, tracker)?;
                    }
                    *child_size = target;
                }
                Ok(())
            }
            (
                SetValueNodeKind::Map {
                    child_size,
                    struct_cap,
                    key,
                    value,
                },
                ColumnExportPlan::Map {
                    key: key_plan,
                    value: val_plan,
                },
            ) => {
                let entries = unsafe { libduckdb_sys::duckdb_vector_get_data(vec) }
                    as *const libduckdb_sys::duckdb_list_entry;
                if entries.is_null() {
                    return Err("Null map vector data pointer in UNION SetValue admission".to_string());
                }
                let struct_child = unsafe { libduckdb_sys::duckdb_list_vector_get_child(vec) };
                let child_vec_size = unsafe { libduckdb_sys::duckdb_list_vector_get_size(vec) } as usize;
                let e = unsafe { *entries.add(row_idx) };
                let off = usize::try_from(e.offset).map_err(|_| {
                    "RESOURCE_EXHAUSTED: UNION SetValue map offset exceeds usize".to_string()
                })?;
                let len = usize::try_from(e.length).map_err(|_| {
                    "RESOURCE_EXHAUSTED: UNION SetValue map len exceeds usize".to_string()
                })?;
                let end = off.checked_add(len).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: UNION SetValue map slice overflow".to_string()
                })?;
                if end > child_vec_size {
                    return Err(format!(
                        "Invalid DuckDB UNION SetValue map slice [{off}..{end}) > child size {child_vec_size}"
                    ));
                }
                if len == 0 {
                    return Ok(());
                }
                if key_plan.has_dynamic_setvalue() || val_plan.has_dynamic_setvalue() {
                    let struct_validity =
                        unsafe { libduckdb_sys::duckdb_vector_get_validity(struct_child) };
                    let key_vec =
                        unsafe { libduckdb_sys::duckdb_struct_vector_get_child(struct_child, 0) };
                    let val_vec =
                        unsafe { libduckdb_sys::duckdb_struct_vector_get_child(struct_child, 1) };
                    for i in off..end {
                        let next_size = child_size.checked_add(1).ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: UNION SetValue map child count overflow"
                                .to_string()
                        })?;
                        if next_size > *struct_cap {
                            let next_cap = next_power_of_two_duckdb(next_size).ok_or_else(|| {
                                "RESOURCE_EXHAUSTED: UNION SetValue map Reserve capacity overflow"
                                    .to_string()
                            })?;
                            let old_val = duckdb_validity_mask_bytes(*struct_cap);
                            let new_val = duckdb_validity_mask_bytes(next_cap);
                            if new_val != old_val {
                                tracker.replace_live(old_val, new_val)?;
                            }
                            key.reserve(next_cap, tracker)?;
                            value.reserve(next_cap, tracker)?;
                            *struct_cap = next_cap;
                        }
                        if !all_valid_at(&[], struct_validity, i) {
                            key.apply_null_one(tracker)?;
                            value.apply_null_one(tracker)?;
                        } else {
                            if key_plan.has_dynamic_setvalue() {
                                key.apply_value(key_vec, key_plan, i, tracker)?;
                            }
                            if val_plan.has_dynamic_setvalue() {
                                value.apply_value(val_vec, val_plan, i, tracker)?;
                            }
                        }
                        *child_size = next_size;
                    }
                } else {
                    let target = child_size.checked_add(len).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION SetValue map child count overflow".to_string()
                    })?;
                    while *struct_cap < target {
                        let step_req = struct_cap.checked_add(1).ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: UNION SetValue map Reserve overflow".to_string()
                        })?;
                        let next_cap = next_power_of_two_duckdb(step_req).ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: UNION SetValue map Reserve capacity overflow"
                                .to_string()
                        })?;
                        let old_val = duckdb_validity_mask_bytes(*struct_cap);
                        let new_val = duckdb_validity_mask_bytes(next_cap);
                        if new_val != old_val {
                            tracker.replace_live(old_val, new_val)?;
                        }
                        key.reserve(next_cap, tracker)?;
                        value.reserve(next_cap, tracker)?;
                        *struct_cap = next_cap;
                    }
                    *child_size = target;
                }
                Ok(())
            }
            (
                SetValueNodeKind::Struct { children },
                ColumnExportPlan::Struct {
                    children: child_plans,
                    ..
                },
            ) => {
                for (idx, (cnode, cplan)) in children.iter_mut().zip(child_plans.iter()).enumerate()
                {
                    let cvec =
                        unsafe { libduckdb_sys::duckdb_struct_vector_get_child(vec, idx as u64) };
                    cnode.apply_value(cvec, cplan, row_idx, tracker)?;
                }
                Ok(())
            }
            (
                SetValueNodeKind::Union { members, .. },
                ColumnExportPlan::Union {
                    members: member_plans,
                    ..
                },
            ) => {
                let tag_vec = unsafe { libduckdb_sys::duckdb_struct_vector_get_child(vec, 0) };
                let tag_validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(tag_vec) };
                if !all_valid_at(&[], tag_validity, row_idx) {
                    return self.apply_null(1, tracker);
                }
                let tag_data =
                    unsafe { libduckdb_sys::duckdb_vector_get_data(tag_vec) } as *const u8;
                if tag_data.is_null() {
                    return Err("Null nested UNION tag vector data pointer in SetValue admission".to_string());
                }
                let tag = unsafe { *tag_data.add(row_idx) } as usize;
                if tag >= members.len() {
                    return Err(format!(
                        "Invalid nested DuckDB UNION tag {tag} >= member count {}",
                        members.len()
                    ));
                }
                for (m_idx, (mnode, mplan)) in
                    members.iter_mut().zip(member_plans.iter()).enumerate()
                {
                    if m_idx == tag {
                        let mvec = unsafe {
                            libduckdb_sys::duckdb_struct_vector_get_child(vec, (m_idx + 1) as u64)
                        };
                        mnode.apply_value(mvec, mplan, row_idx, tracker)?;
                    } else {
                        mnode.apply_null(1, tracker)?;
                    }
                }
                Ok(())
            }
            _ => Err("Mismatched SetValue state node and ColumnExportPlan".to_string()),
        }
    }
}

#[inline]
fn duckdb_hash_vector_bytes(count: usize) -> Result<usize, String> {
    count
        .checked_mul(8)
        .and_then(|v| v.checked_add(duckdb_validity_mask_bytes(count)))
        .and_then(|v| v.checked_add(DUCKDB_VECTOR_BUFFER_OVERHEAD_BYTES))
        .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB hash vector size overflow".to_string())
}

#[inline]
fn duckdb_scalar_key_hash_peak(plan: &ColumnExportPlan) -> Result<usize, String> {
    let slot_bytes = match plan {
        ColumnExportPlan::Null | ColumnExportPlan::Bool { .. } => 1,
        ColumnExportPlan::FixedWidth { elem_bytes }
        | ColumnExportPlan::Decimal {
            phys_bytes: elem_bytes,
            ..
        } => *elem_bytes,
        ColumnExportPlan::UuidString { .. } => 16,
        ColumnExportPlan::Enum { index_bytes, .. } => *index_bytes,
        _ => return Err("Non-scalar plan passed to duckdb_scalar_key_hash_peak".to_string()),
    };
    let input_vec = slot_bytes
        .checked_add(duckdb_validity_mask_bytes(1))
        .and_then(|v| v.checked_add(DUCKDB_VECTOR_BUFFER_OVERHEAD_BYTES))
        .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB scalar key hash vector overflow".to_string())?;
    let result_vec = duckdb_hash_vector_bytes(1)?;
    input_vec
        .checked_add(result_vec)
        .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB scalar key hash peak overflow".to_string())
}

#[derive(Clone, Copy)]
struct VectorHashExtra {
    /// Peak transient extra bytes allocated inside `VectorOperations::Hash` / `CombineHash`
    /// beyond the caller's already-live `input` and initial `hashes` buffer.
    peak: usize,
    /// True iff `hashes` may leave this call as `CONSTANT_VECTOR`.
    out_may_const: bool,
    /// True iff `FlattenHashesForCombine` replaced the caller's `hashes` buffer with a fresh
    /// `max(std_vec_size, count)` flat `HASH` buffer.
    flattened_hashes: bool,
}

fn estimate_struct_children_hash_extra<'a>(
    children: impl IntoIterator<Item = &'a DuckDbSetValueNode>,
    count: usize,
    hashes_cap: usize,
    is_constant: bool,
    first_hash: bool,
    hashes_may_be_constant: bool,
    std_vec_size: usize,
) -> Result<VectorHashExtra, String> {
    let initial_hashes_bytes = duckdb_hash_vector_bytes(hashes_cap)?;
    let mut peak = 0usize;
    let mut cur_may_const = hashes_may_be_constant;
    let mut cur_hashes_cap = hashes_cap;
    let mut cur_grown = 0usize;
    let mut any_flattened = false;
    let mut seen_any = false;

    for (idx, c) in children.into_iter().enumerate() {
        seen_any = true;
        let child_first = first_hash && idx == 0;
        let child_may_const_in = if child_first { false } else { cur_may_const };
        let res = estimate_vector_hash_extra_bytes(
            c,
            count,
            cur_hashes_cap,
            is_constant,
            child_first,
            child_may_const_in,
            std_vec_size,
        )?;
        let step_peak = cur_grown.checked_add(res.peak).ok_or_else(|| {
            "RESOURCE_EXHAUSTED: DuckDB StructLoopHash peak overflow".to_string()
        })?;
        peak = peak.max(step_peak);
        if res.flattened_hashes {
            let new_cap = cur_hashes_cap.max(std_vec_size.max(count));
            let new_bytes = duckdb_hash_vector_bytes(new_cap)?;
            cur_grown = cur_grown.max(new_bytes.saturating_sub(initial_hashes_bytes));
            cur_hashes_cap = new_cap;
            any_flattened = true;
        }
        cur_may_const = res.out_may_const;
    }

    if !seen_any {
        // `StructLoopHash` (`vector_hash.cpp:107-114`): empty struct sets `hashes` to
        // `CONSTANT_VECTOR` on `FIRST_HASH`, otherwise leaves it unchanged.
        return Ok(VectorHashExtra {
            peak: 0,
            out_may_const: if first_hash { true } else { hashes_may_be_constant },
            flattened_hashes: false,
        });
    }

    Ok(VectorHashExtra {
        peak,
        out_may_const: cur_may_const,
        flattened_hashes: any_flattened,
    })
}

/// Recursive peak extra bytes allocated inside `VectorOperations::Hash(input, hashes, count)` /
/// `CombineHash` (`vector_hash.cpp:100-310`) beyond the caller's live `input` and initial `hashes`
/// buffer of capacity `hashes_cap` (closes FA-P1-04 R17 §2.1 for arbitrarily nested keys!).
fn estimate_vector_hash_extra_bytes(
    node: &DuckDbSetValueNode,
    count: usize,
    hashes_cap: usize,
    is_constant: bool,
    first_hash: bool,
    hashes_may_be_constant: bool,
    std_vec_size: usize,
) -> Result<VectorHashExtra, String> {
    let initial_hashes_bytes = duckdb_hash_vector_bytes(hashes_cap)?;
    let flatten_caller_hashes = |may_const: bool| -> Result<(usize, usize, bool), String> {
        if !may_const {
            return Ok((0, 0, false));
        }
        // `FlattenHashesForCombine` (`vector_hash.cpp:138`) -> `StandardVectorBuffer::Flatten`
        // allocates a fresh `max(STANDARD_VECTOR_SIZE, count)` flat `HASH` buffer while the old
        // `hashes` buffer is still alive!
        let new_cap = std_vec_size.max(count);
        let new_bytes = duckdb_hash_vector_bytes(new_cap)?;
        let grown = new_bytes.saturating_sub(initial_hashes_bytes);
        Ok((new_bytes, grown, true))
    };

    match &node.kind {
        SetValueNodeKind::Leaf { .. } => {
            let out_may_const = if is_constant {
                if first_hash {
                    true
                } else {
                    hashes_may_be_constant
                }
            } else {
                false
            };
            Ok(VectorHashExtra {
                peak: 0,
                out_may_const,
                flattened_hashes: false,
            })
        }
        SetValueNodeKind::List { child_size, child } => {
            let (flatten_transient, flatten_grown, flattened_hashes) =
                flatten_caller_hashes(hashes_may_be_constant)?;
            let child_count = *child_size;
            let child_hashes_bytes = duckdb_hash_vector_bytes(child_count)?;
            let mut inner_peak = child_hashes_bytes;
            let mut post_flatten_child_hashes = child_hashes_bytes;
            if child_count > 0 {
                let child_res = estimate_vector_hash_extra_bytes(
                    child,
                    child_count,
                    child_count,
                    false,
                    true,
                    false,
                    std_vec_size,
                )?;
                let with_child = child_hashes_bytes
                    .checked_add(child_res.peak)
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB ListLoopHash child peak overflow".to_string()
                    })?;
                inner_peak = inner_peak.max(with_child);
                if child_res.flattened_hashes {
                    post_flatten_child_hashes =
                        duckdb_hash_vector_bytes(std_vec_size.max(child_count))?;
                }
                if child_res.out_may_const {
                    let flat_new = duckdb_hash_vector_bytes(std_vec_size.max(child_count))?;
                    let with_flat = post_flatten_child_hashes
                        .checked_add(flat_new)
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: DuckDB ListLoopHash flatten peak overflow"
                                .to_string()
                        })?;
                    inner_peak = inner_peak.max(with_flat);
                    post_flatten_child_hashes = flat_new;
                }
            }
            // `SelectionVector unprocessed(count)` + `SelectionVector cursor(count)` (`2 * 4 * count`).
            let sel_bytes = count.checked_mul(8).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB ListLoopHash selection overflow".to_string()
            })?;
            let with_sel = post_flatten_child_hashes
                .checked_add(sel_bytes)
                .ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB ListLoopHash selection peak overflow".to_string()
                })?;
            let during_body = flatten_grown
                .checked_add(inner_peak.max(with_sel))
                .ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB ListLoopHash total peak overflow".to_string()
                })?;
            Ok(VectorHashExtra {
                peak: flatten_transient.max(during_body),
                out_may_const: false,
                flattened_hashes,
            })
        }
        SetValueNodeKind::Map {
            child_size,
            key,
            value,
            ..
        } => {
            // MAP physical layout is `LIST<STRUCT(key, value)>` (`ListLoopHash` -> `StructLoopHash`).
            let (flatten_transient, flatten_grown, flattened_hashes) =
                flatten_caller_hashes(hashes_may_be_constant)?;
            let child_count = *child_size;
            let child_hashes_bytes = duckdb_hash_vector_bytes(child_count)?;
            let mut inner_peak = child_hashes_bytes;
            let mut post_flatten_child_hashes = child_hashes_bytes;
            if child_count > 0 {
                let child_res = estimate_struct_children_hash_extra(
                    [key.as_ref(), value.as_ref()],
                    child_count,
                    child_count,
                    false,
                    true,
                    false,
                    std_vec_size,
                )?;
                let with_child = child_hashes_bytes
                    .checked_add(child_res.peak)
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB Map ListLoopHash child peak overflow"
                            .to_string()
                    })?;
                inner_peak = inner_peak.max(with_child);
                if child_res.flattened_hashes {
                    post_flatten_child_hashes =
                        duckdb_hash_vector_bytes(std_vec_size.max(child_count))?;
                }
                if child_res.out_may_const {
                    let flat_new = duckdb_hash_vector_bytes(std_vec_size.max(child_count))?;
                    let with_flat = post_flatten_child_hashes
                        .checked_add(flat_new)
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: DuckDB Map ListLoopHash flatten peak overflow"
                                .to_string()
                        })?;
                    inner_peak = inner_peak.max(with_flat);
                    post_flatten_child_hashes = flat_new;
                }
            }
            let sel_bytes = count.checked_mul(8).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB Map ListLoopHash selection overflow".to_string()
            })?;
            let with_sel = post_flatten_child_hashes
                .checked_add(sel_bytes)
                .ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB Map ListLoopHash selection peak overflow".to_string()
                })?;
            let during_body = flatten_grown
                .checked_add(inner_peak.max(with_sel))
                .ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB Map ListLoopHash total peak overflow".to_string()
                })?;
            Ok(VectorHashExtra {
                peak: flatten_transient.max(during_body),
                out_may_const: false,
                flattened_hashes,
            })
        }
        SetValueNodeKind::FixedSizeList { array_size, child } => {
            let (flatten_transient, flatten_grown, flattened_hashes) =
                flatten_caller_hashes(hashes_may_be_constant)?;
            let child_count = array_size
                .checked_mul(if is_constant { 1 } else { count })
                .ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: DuckDB ArrayLoopHash child count overflow".to_string()
                })?;
            let child_hashes_bytes = duckdb_hash_vector_bytes(child_count)?;
            let mut inner_peak = child_hashes_bytes;
            if child_count > 0 {
                let child_res = estimate_vector_hash_extra_bytes(
                    child,
                    child_count,
                    child_count,
                    false,
                    true,
                    false,
                    std_vec_size,
                )?;
                let with_child = child_hashes_bytes
                    .checked_add(child_res.peak)
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB ArrayLoopHash child peak overflow".to_string()
                    })?;
                inner_peak = inner_peak.max(with_child);
                if child_res.out_may_const {
                    let cur_child_hashes = if child_res.flattened_hashes {
                        duckdb_hash_vector_bytes(std_vec_size.max(child_count))?
                    } else {
                        child_hashes_bytes
                    };
                    let flat_new = duckdb_hash_vector_bytes(std_vec_size.max(child_count))?;
                    let with_flat = cur_child_hashes.checked_add(flat_new).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: DuckDB ArrayLoopHash flatten peak overflow".to_string()
                    })?;
                    inner_peak = inner_peak.max(with_flat);
                }
            }
            let during_body = flatten_grown.checked_add(inner_peak).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: DuckDB ArrayLoopHash total peak overflow".to_string()
            })?;
            Ok(VectorHashExtra {
                peak: flatten_transient.max(during_body),
                out_may_const: false,
                flattened_hashes,
            })
        }
        SetValueNodeKind::Struct { children } => estimate_struct_children_hash_extra(
            children.iter(),
            count,
            hashes_cap,
            is_constant,
            first_hash,
            hashes_may_be_constant,
            std_vec_size,
        ),
        SetValueNodeKind::Union { tag, members } => estimate_struct_children_hash_extra(
            std::iter::once(tag.as_ref()).chain(members.iter()),
            count,
            hashes_cap,
            is_constant,
            first_hash,
            hashes_may_be_constant,
            std_vec_size,
        ),
    }
}

/// Exact transient peak for a single `MapKeyCheck` -> `Value::Hash()` call (`value.cpp:825-836`,
/// `value.cpp:1713-1725`, `constant_vector.cpp:14-38`, `vector_hash.cpp:100-536`).
/// `Vector input(*this, count_t(1))` allocates a capacity-1 buffer whose nested `LIST`/`MAP`
/// children still allocate default `STANDARD_VECTOR_SIZE = 2,048` slots, populates `input` via
/// `SetValue(0, value)` (expanding nested `LIST`/`MAP`/`StringHeap` arenas), and then executes
/// `VectorOperations::Hash(input, result)` — all while the enclosing `Value::MAP` entries,
/// `unique_keys`, and `UNION` `child_vectors` remain live (closes FA-P1-04 R17 §2.1!).
fn estimate_single_map_key_hash_peak(
    key_vec: libduckdb_sys::duckdb_vector,
    key_plan: &ColumnExportPlan,
    entry_idx: usize,
    std_vec_size: usize,
    budget: &Arc<MemoryBudget>,
    live_base: usize,
) -> Result<usize, String> {
    if key_vec.is_null() {
        return Err("Null DuckDB map key vector in Value::Hash admission".to_string());
    }
    let key_validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(key_vec) };
    if !all_valid_at(&[], key_validity, entry_idx) {
        return Ok(0);
    }
    let result_vec_bytes = duckdb_hash_vector_bytes(1)?;
    let mut key_tracker = SetValueTracker {
        budget,
        fixed_base: live_base,
        std_vec_size,
        live_total: 0,
        peak_total: 0,
        active_val_retained: 0,
    };
    let mut key_node = DuckDbSetValueNode::init(key_plan, 1, &mut key_tracker)?;
    key_node.apply_value(key_vec, key_plan, entry_idx, &mut key_tracker)?;
    let hash_res = estimate_vector_hash_extra_bytes(
        &key_node,
        1,
        1,
        true,
        true,
        false,
        std_vec_size,
    )?;
    let during_hash_extra = result_vec_bytes
        .checked_add(hash_res.peak)
        .ok_or_else(|| "RESOURCE_EXHAUSTED: DuckDB MAP key Value::Hash peak overflow".to_string())?;
    key_tracker.observe_transient(during_hash_extra)?;
    Ok(key_tracker.peak_total)
}

/// Recursive retained + construction-peak estimator for a single row's `Vector::GetValue(row_idx)`
/// inside `ArrowUnionData::Append` (`union_data.cpp:33`, `list_vector.cpp:249-265`,
/// `array_vector.cpp:207-221`, `struct_vector.cpp:204-245`, `value.cpp:785-956`).
/// Closes FA-P1-04 R13 §2.2, R14 §2.2 (all `members.len() + 1` UNION slots + `CopyMemberTypes`),
/// R14 §2.3 (`Value::MAP` dual layers + dual `value_set_t` + rebuilt `STRUCT` entries), and
/// R17 §2.1 (`MapKeyCheck` -> `Value::Hash()` temporary `Vector` + nested hash buffers)!
fn estimate_single_row_value_tree_bytes(
    vec: libduckdb_sys::duckdb_vector,
    plan: &ColumnExportPlan,
    row_idx: usize,
    std_vec_size: usize,
    budget: &Arc<MemoryBudget>,
    base_bytes: usize,
) -> Result<ValueTreeEstimate, String> {
    if vec.is_null() {
        return Err("Null DuckDB vector in UNION Value tree admission".to_string());
    }
    let vec_validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(vec) };
    if !all_valid_at(&[], vec_validity, row_idx) {
        check_export_budget_ceiling(budget, base_bytes, 0, DUCKDB_VALUE_SLOT_BYTES)?;
        return Ok(ValueTreeEstimate {
            retained: DUCKDB_VALUE_SLOT_BYTES,
            peak_extra: 0,
        });
    }

    match plan {
        ColumnExportPlan::Null
        | ColumnExportPlan::Bool { .. }
        | ColumnExportPlan::FixedWidth { .. }
        | ColumnExportPlan::UuidString { .. }
        | ColumnExportPlan::Enum { .. } => {
            check_export_budget_ceiling(budget, base_bytes, 0, DUCKDB_VALUE_SLOT_BYTES)?;
            Ok(ValueTreeEstimate {
                retained: DUCKDB_VALUE_SLOT_BYTES,
                peak_extra: 0,
            })
        }
        ColumnExportPlan::Decimal { .. } => {
            // Non-NULL `Value::DECIMAL` allocates a fresh `DecimalTypeInfo` per element
            // (`flat_vector.cpp:397-413`, `value.cpp:658-663`, `types.cpp:1552`); NULLs already
            // returned `DUCKDB_VALUE_SLOT_BYTES` above since `Value(type)` shares `type`.
            let retained = DUCKDB_VALUE_SLOT_BYTES
                .checked_add(DUCKDB_DECIMAL_TYPE_INFO_BYTES)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION decimal Value size overflow".to_string())?;
            check_export_budget_ceiling(budget, base_bytes, 0, retained)?;
            Ok(ValueTreeEstimate {
                retained,
                peak_extra: 0,
            })
        }
        ColumnExportPlan::VarBinary {
            geometry_crs_type_info_bytes,
            ..
        } => {
            let data_ptr = unsafe { libduckdb_sys::duckdb_vector_get_data(vec) }
                as *const libduckdb_sys::duckdb_string_t;
            if data_ptr.is_null() {
                return Err("Null string vector data pointer in UNION Value admission".to_string());
            }
            let s = unsafe { *data_ptr.add(row_idx) };
            let slen = unsafe { libduckdb_sys::duckdb_string_t_length(s) } as usize;
            let retained = DUCKDB_VALUE_SLOT_BYTES
                .checked_add(DUCKDB_EXTRA_VALUE_INFO_BYTES)
                .and_then(|v| v.checked_add(*geometry_crs_type_info_bytes))
                .and_then(|v| v.checked_add(slen))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION string Value size overflow".to_string())?;
            check_export_budget_ceiling(budget, base_bytes, 0, retained)?;
            Ok(ValueTreeEstimate {
                retained,
                peak_extra: 0,
            })
        }
        ColumnExportPlan::List { child, .. } => {
            let entries = unsafe { libduckdb_sys::duckdb_vector_get_data(vec) }
                as *const libduckdb_sys::duckdb_list_entry;
            if entries.is_null() {
                return Err("Null list vector data pointer in UNION Value admission".to_string());
            }
            let child_vec = unsafe { libduckdb_sys::duckdb_list_vector_get_child(vec) };
            let child_vec_size = unsafe { libduckdb_sys::duckdb_list_vector_get_size(vec) } as usize;
            let e = unsafe { *entries.add(row_idx) };
            let off = usize::try_from(e.offset)
                .map_err(|_| "RESOURCE_EXHAUSTED: UNION list offset exceeds usize".to_string())?;
            let len = usize::try_from(e.length)
                .map_err(|_| "RESOURCE_EXHAUSTED: UNION list length exceeds usize".to_string())?;
            let end = off
                .checked_add(len)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION list slice overflow".to_string())?;
            if end > child_vec_size {
                return Err(format!(
                    "Invalid DuckDB UNION list slice [{off}..{end}) > child size {child_vec_size}"
                ));
            }
            let (vec_ret, vec_realloc) = value_vector_retained_and_realloc(len)?;
            let mut retained = DUCKDB_VALUE_SLOT_BYTES
                .checked_add(DUCKDB_EXTRA_VALUE_INFO_BYTES)
                .and_then(|v| v.checked_add(DUCKDB_LIST_TYPE_INFO_BYTES))
                .and_then(|v| v.checked_add(vec_ret))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION list Value retained overflow".to_string())?;
            let mut max_peak = retained
                .checked_add(vec_realloc)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION list Value peak overflow".to_string())?;
            check_export_budget_ceiling(budget, base_bytes, 0, max_peak)?;
            if matches!(child.as_ref(), ColumnExportPlan::Decimal { .. }) {
                if len > 0 {
                    if child_vec.is_null() {
                        return Err(
                            "Null DuckDB decimal list child vector in UNION Value admission"
                                .to_string(),
                        );
                    }
                    let non_null = count_valid_in_range(child_vec, off, end);
                    let dec_extra = non_null
                        .checked_mul(DUCKDB_DECIMAL_TYPE_INFO_BYTES)
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: UNION decimal list TypeInfo overflow".to_string()
                        })?;
                    retained = retained.checked_add(dec_extra).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION decimal list Value overflow".to_string()
                    })?;
                    let with_realloc = retained.checked_add(vec_realloc).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION decimal list Value peak overflow".to_string()
                    })?;
                    max_peak = max_peak.max(with_realloc);
                    check_export_budget_ceiling(budget, base_bytes, 0, max_peak)?;
                }
            } else if !is_fixed_value_leaf(child) {
                for i in off..end {
                    let cur_base = base_bytes.checked_add(retained).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION nested list Value overflow".to_string()
                    })?;
                    let elem = estimate_single_row_value_tree_bytes(
                        child_vec,
                        child,
                        i,
                        std_vec_size,
                        budget,
                        cur_base,
                    )?;
                    let elem_ret_extra = elem.retained.saturating_sub(DUCKDB_VALUE_SLOT_BYTES);
                    let elem_peak = retained
                        .checked_add(elem_ret_extra)
                        .and_then(|v| v.checked_add(elem.peak_extra))
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: UNION nested list Value peak overflow".to_string()
                        })?;
                    retained = retained.checked_add(elem_ret_extra).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION nested list Value overflow".to_string()
                    })?;
                    let with_realloc = retained.checked_add(vec_realloc).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION nested list Value peak overflow".to_string()
                    })?;
                    max_peak = max_peak.max(elem_peak).max(with_realloc);
                    check_export_budget_ceiling(budget, base_bytes, 0, max_peak)?;
                }
            }
            Ok(ValueTreeEstimate {
                retained,
                peak_extra: max_peak.saturating_sub(retained),
            })
        }
        ColumnExportPlan::Map { key, value } => {
            // FA-P1-04 (R14 §2.3): `VectorListBuffer::GetValue` -> outer `Value::MAP(child_type, values)`
            // (`value.cpp:838-858`) -> inner `Value::MAP(key_type, value_type, keys, values)`
            // (`value.cpp:860-888`) hold BOTH `values` sets, `map_keys`, TWO `value_set_t`
            // `unique_keys` hash sets, and rebuilt per-entry `Value::STRUCT` (`StructTypeInfo`)
            // simultaneously before inner `Value::MAP` returns!
            let entries = unsafe { libduckdb_sys::duckdb_vector_get_data(vec) }
                as *const libduckdb_sys::duckdb_list_entry;
            if entries.is_null() {
                return Err("Null map vector data pointer in UNION Value admission".to_string());
            }
            let struct_child = unsafe { libduckdb_sys::duckdb_list_vector_get_child(vec) };
            let child_vec_size = unsafe { libduckdb_sys::duckdb_list_vector_get_size(vec) } as usize;
            let e = unsafe { *entries.add(row_idx) };
            let off = usize::try_from(e.offset)
                .map_err(|_| "RESOURCE_EXHAUSTED: UNION map offset exceeds usize".to_string())?;
            let len = usize::try_from(e.length)
                .map_err(|_| "RESOURCE_EXHAUSTED: UNION map length exceeds usize".to_string())?;
            let end = off
                .checked_add(len)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION map slice overflow".to_string())?;
            if end > child_vec_size {
                return Err(format!(
                    "Invalid DuckDB UNION map slice [{off}..{end}) > child size {child_vec_size}"
                ));
            }
            let (vec_ret, vec_realloc) = value_vector_retained_and_realloc(len)?;
            let rebuilt_entries = len
                .checked_mul(DUCKDB_MAP_REBUILT_STRUCT_BYTES)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION map rebuilt entries overflow".to_string())?;
            let mut retained = DUCKDB_VALUE_SLOT_BYTES
                .checked_add(DUCKDB_EXTRA_VALUE_INFO_BYTES)
                .and_then(|v| v.checked_add(DUCKDB_MAP_OUTER_TYPE_INFO_BYTES))
                .and_then(|v| v.checked_add(vec_ret))
                .and_then(|v| v.checked_add(rebuilt_entries))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION map Value retained overflow".to_string())?;
            // Simultaneous transient during inner `Value::MAP` (`value.cpp:885`):
            // outer `values` (`vec_ret`) + outer `L * (96 + 128)` STRUCTs + inner `keys` (`vec_ret`)
            // + `vec_realloc` + TWO `unique_keys` sets (`2 * L * 128`).
            let outer_struct_per_entry = DUCKDB_EXTRA_VALUE_INFO_BYTES + DUCKDB_VALUE_SLOT_BYTES * 2;
            let map_build_extra = vec_ret
                .checked_mul(2)
                .and_then(|v| v.checked_add(vec_realloc))
                .and_then(|v| {
                    v.checked_add(
                        len.checked_mul(outer_struct_per_entry + DUCKDB_VALUE_SET_ENTRY_BYTES * 2)?,
                    )
                })
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION map build peak overflow".to_string())?;
            let mut max_peak = retained
                .checked_add(map_build_extra)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION map Value peak overflow".to_string())?;
            check_export_budget_ceiling(budget, base_bytes, 0, max_peak)?;
            if !is_fixed_value_leaf(key) || !is_fixed_value_leaf(value) {
                let key_vec =
                    unsafe { libduckdb_sys::duckdb_struct_vector_get_child(struct_child, 0) };
                let val_vec =
                    unsafe { libduckdb_sys::duckdb_struct_vector_get_child(struct_child, 1) };
                for i in off..end {
                    let cur_base = base_bytes.checked_add(retained).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION map Value overflow".to_string()
                    })?;
                    let k_est = if is_fixed_value_leaf(key) {
                        ValueTreeEstimate {
                            retained: DUCKDB_VALUE_SLOT_BYTES,
                            peak_extra: 0,
                        }
                    } else {
                        estimate_single_row_value_tree_bytes(
                            key_vec,
                            key,
                            i,
                            std_vec_size,
                            budget,
                            cur_base,
                        )?
                    };
                    let k_ret_extra = k_est.retained.saturating_sub(DUCKDB_VALUE_SLOT_BYTES);
                    let v_base = cur_base.checked_add(k_ret_extra).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION map Value overflow".to_string()
                    })?;
                    let v_est = if is_fixed_value_leaf(value) {
                        ValueTreeEstimate {
                            retained: DUCKDB_VALUE_SLOT_BYTES,
                            peak_extra: 0,
                        }
                    } else {
                        estimate_single_row_value_tree_bytes(
                            val_vec,
                            value,
                            i,
                            std_vec_size,
                            budget,
                            v_base,
                        )?
                    };
                    let v_ret_extra = v_est.retained.saturating_sub(DUCKDB_VALUE_SLOT_BYTES);
                    let kv_child_peak = retained
                        .checked_add(k_ret_extra)
                        .and_then(|v| v.checked_add(v_ret_extra))
                        .and_then(|v| v.checked_add(k_est.peak_extra.max(v_est.peak_extra)))
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: UNION map child peak overflow".to_string()
                        })?;
                    retained = retained
                        .checked_add(k_ret_extra)
                        .and_then(|v| v.checked_add(v_ret_extra))
                        .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION map Value overflow".to_string())?;
                    let with_map_build = retained.checked_add(map_build_extra).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION map Value peak overflow".to_string()
                    })?;
                    max_peak = max_peak.max(kv_child_peak).max(with_map_build);
                    check_export_budget_ceiling(budget, base_bytes, 0, max_peak)?;
                }
            }
            // FA-P1-04 (R17 §2.1): after all `len` entries are materialized in `values`, BOTH
            // outer `Value::MAP` (`value.cpp:849`) and inner `Value::MAP` (`value.cpp:878`) call
            // `MapKeyCheck(unique_keys, key)` -> `Value::Hash()` (`value.cpp:1717-1719`) for each
            // non-NULL key WHILE the full `retained + map_build_extra` stays live! Take the MAX
            // single-key hash peak across keys (temporary `Vector input`/`result` drop on return).
            if len > 0 {
                let max_key_hash_peak = if is_scalar_hash_key_leaf(key) {
                    duckdb_scalar_key_hash_peak(key)?
                } else {
                    let key_vec =
                        unsafe { libduckdb_sys::duckdb_struct_vector_get_child(struct_child, 0) };
                    let hash_live_base = base_bytes
                        .checked_add(retained)
                        .and_then(|v| v.checked_add(map_build_extra))
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: UNION map key hash base overflow".to_string()
                        })?;
                    let mut peak = 0usize;
                    for i in off..end {
                        let k_peak = estimate_single_map_key_hash_peak(
                            key_vec,
                            key,
                            i,
                            std_vec_size,
                            budget,
                            hash_live_base,
                        )?;
                        peak = peak.max(k_peak);
                    }
                    peak
                };
                let with_map_build_and_hash = retained
                    .checked_add(map_build_extra)
                    .and_then(|v| v.checked_add(max_key_hash_peak))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION map key hash peak overflow".to_string()
                    })?;
                max_peak = max_peak.max(with_map_build_and_hash);
                check_export_budget_ceiling(budget, base_bytes, 0, max_peak)?;
            }
            Ok(ValueTreeEstimate {
                retained,
                peak_extra: max_peak.saturating_sub(retained),
            })
        }
        ColumnExportPlan::FixedSizeList { array_size, child } => {
            let child_vec = unsafe { libduckdb_sys::duckdb_array_vector_get_child(vec) };
            let off = row_idx.checked_mul(*array_size).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: UNION array offset overflow".to_string()
            })?;
            let end = off.checked_add(*array_size).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: UNION array end overflow".to_string()
            })?;
            let (vec_ret, vec_realloc) = value_vector_retained_and_realloc(*array_size)?;
            let mut retained = DUCKDB_VALUE_SLOT_BYTES
                .checked_add(DUCKDB_EXTRA_VALUE_INFO_BYTES)
                .and_then(|v| v.checked_add(DUCKDB_ARRAY_TYPE_INFO_BYTES))
                .and_then(|v| v.checked_add(vec_ret))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION array Value retained overflow".to_string())?;
            let mut max_peak = retained
                .checked_add(vec_realloc)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION array Value peak overflow".to_string())?;
            check_export_budget_ceiling(budget, base_bytes, 0, max_peak)?;
            if matches!(child.as_ref(), ColumnExportPlan::Decimal { .. }) {
                if *array_size > 0 {
                    if child_vec.is_null() {
                        return Err(
                            "Null DuckDB decimal array child vector in UNION Value admission"
                                .to_string(),
                        );
                    }
                    let non_null = count_valid_in_range(child_vec, off, end);
                    let dec_extra = non_null
                        .checked_mul(DUCKDB_DECIMAL_TYPE_INFO_BYTES)
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: UNION decimal array TypeInfo overflow".to_string()
                        })?;
                    retained = retained.checked_add(dec_extra).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION decimal array Value overflow".to_string()
                    })?;
                    let with_realloc = retained.checked_add(vec_realloc).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION decimal array Value peak overflow".to_string()
                    })?;
                    max_peak = max_peak.max(with_realloc);
                    check_export_budget_ceiling(budget, base_bytes, 0, max_peak)?;
                }
            } else if !is_fixed_value_leaf(child) {
                for i in off..end {
                    let cur_base = base_bytes.checked_add(retained).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION nested array Value overflow".to_string()
                    })?;
                    let elem = estimate_single_row_value_tree_bytes(
                        child_vec,
                        child,
                        i,
                        std_vec_size,
                        budget,
                        cur_base,
                    )?;
                    let elem_ret_extra = elem.retained.saturating_sub(DUCKDB_VALUE_SLOT_BYTES);
                    let elem_peak = retained
                        .checked_add(elem_ret_extra)
                        .and_then(|v| v.checked_add(elem.peak_extra))
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: UNION nested array Value peak overflow".to_string()
                        })?;
                    retained = retained.checked_add(elem_ret_extra).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION nested array Value overflow".to_string()
                    })?;
                    let with_realloc = retained.checked_add(vec_realloc).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION nested array Value peak overflow".to_string()
                    })?;
                    max_peak = max_peak.max(elem_peak).max(with_realloc);
                    check_export_budget_ceiling(budget, base_bytes, 0, max_peak)?;
                }
            }
            Ok(ValueTreeEstimate {
                retained,
                peak_extra: max_peak.saturating_sub(retained),
            })
        }
        ColumnExportPlan::Struct {
            children,
            child_types_copy_bytes,
        } => {
            let (vec_ret, vec_realloc) = value_vector_retained_and_realloc(children.len())?;
            let mut retained = DUCKDB_VALUE_SLOT_BYTES
                .checked_add(DUCKDB_EXTRA_VALUE_INFO_BYTES)
                .and_then(|v| v.checked_add(vec_ret))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION struct Value retained overflow".to_string())?;
            // `value.cpp:787`: `auto child_types = StructType::GetChildTypes(type);` copies field list!
            let mut max_peak = retained
                .checked_add(vec_realloc.max(*child_types_copy_bytes))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION struct Value peak overflow".to_string())?;
            check_export_budget_ceiling(budget, base_bytes, 0, max_peak)?;
            for (idx, child_plan) in children.iter().enumerate() {
                if is_fixed_value_leaf(child_plan) {
                    continue;
                }
                let cvec = unsafe { libduckdb_sys::duckdb_struct_vector_get_child(vec, idx as u64) };
                let cur_base = base_bytes.checked_add(retained).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: UNION nested struct Value overflow".to_string()
                })?;
                let child = estimate_single_row_value_tree_bytes(
                    cvec,
                    child_plan,
                    row_idx,
                    std_vec_size,
                    budget,
                    cur_base,
                )?;
                let child_ret_extra = child.retained.saturating_sub(DUCKDB_VALUE_SLOT_BYTES);
                let child_peak = retained
                    .checked_add(child_ret_extra)
                    .and_then(|v| v.checked_add(child.peak_extra))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION nested struct Value peak overflow".to_string()
                    })?;
                retained = retained.checked_add(child_ret_extra).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: UNION nested struct Value overflow".to_string()
                })?;
                let with_copy = retained
                    .checked_add(vec_realloc.max(*child_types_copy_bytes))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: UNION nested struct Value peak overflow".to_string()
                    })?;
                max_peak = max_peak.max(child_peak).max(with_copy);
                check_export_budget_ceiling(budget, base_bytes, 0, max_peak)?;
            }
            Ok(ValueTreeEstimate {
                retained,
                peak_extra: max_peak.saturating_sub(retained),
            })
        }
        ColumnExportPlan::Union {
            members,
            member_types_copy_bytes,
        } => {
            // FA-P1-04 (R14 §2.2): `Value::UNION` (`value.cpp:902-925`) pushes `tag` + ALL
            // `members.len()` slots (`members.len() + 1` total) into `NestedValueInfo`, AND
            // `UnionType::CopyMemberTypes` + `LogicalType::UNION` (`types.cpp:1774-1805`) allocate
            // a fresh `StructTypeInfo` holding all member names & types on EVERY Value instance!
            let tag_vec = unsafe { libduckdb_sys::duckdb_struct_vector_get_child(vec, 0) };
            let tag_validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(tag_vec) };
            if !all_valid_at(&[], tag_validity, row_idx) {
                check_export_budget_ceiling(budget, base_bytes, 0, DUCKDB_VALUE_SLOT_BYTES)?;
                return Ok(ValueTreeEstimate {
                    retained: DUCKDB_VALUE_SLOT_BYTES,
                    peak_extra: 0,
                });
            }
            let tag_data =
                unsafe { libduckdb_sys::duckdb_vector_get_data(tag_vec) } as *const u8;
            if tag_data.is_null() {
                return Err("Null UNION tag vector data pointer in Value admission".to_string());
            }
            let tag = unsafe { *tag_data.add(row_idx) } as usize;
            if tag >= members.len() {
                return Err(format!(
                    "Invalid DuckDB UNION tag {tag} >= member count {}",
                    members.len()
                ));
            }
            let slot_count = members.len().checked_add(1).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: UNION Value slot count overflow".to_string()
            })?;
            let (vec_ret, vec_realloc) = value_vector_retained_and_realloc(slot_count)?;
            let wrapper_retained = DUCKDB_VALUE_SLOT_BYTES
                .checked_add(DUCKDB_EXTRA_VALUE_INFO_BYTES)
                .and_then(|v| v.checked_add(vec_ret))
                .and_then(|v| v.checked_add(*member_types_copy_bytes))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION Value wrapper overflow".to_string())?;
            // During `CopyMemberTypes` + `members.insert(begin, ...)` + `union_values` push_back,
            // plus `UnionValue::GetTag` (`value.cpp:2049`) copying `StructValue::GetChildren` by value:
            let wrapper_build_extra = vec_realloc
                .max(vec_ret)
                .checked_add(*member_types_copy_bytes)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: UNION Value build peak overflow".to_string())?;
            check_export_budget_ceiling(
                budget,
                base_bytes,
                0,
                wrapper_retained.saturating_add(wrapper_build_extra),
            )?;
            let mvec =
                unsafe { libduckdb_sys::duckdb_struct_vector_get_child(vec, (tag + 1) as u64) };
            let cur_base = base_bytes
                .checked_add(wrapper_retained)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Nested UNION Value overflow".to_string())?;
            let member = estimate_single_row_value_tree_bytes(
                mvec,
                &members[tag],
                row_idx,
                std_vec_size,
                budget,
                cur_base,
            )?;
            let member_ret_extra = member.retained.saturating_sub(DUCKDB_VALUE_SLOT_BYTES);
            let retained = wrapper_retained
                .checked_add(member_ret_extra)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Nested UNION Value overflow".to_string())?;
            let peak_extra = wrapper_build_extra.max(member.peak_extra);
            check_export_budget_ceiling(
                budget,
                base_bytes,
                0,
                retained.checked_add(peak_extra).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: Nested UNION Value peak overflow".to_string()
                })?,
            )?;
            Ok(ValueTreeEstimate {
                retained,
                peak_extra,
            })
        }
    }
}

/// Exact pre-export capacity estimator for a flat `duckdb_vector` mirroring DuckDB 2.0.1's
/// `ArrowAppender` (`arrow_appender.cpp`, `arrow_buffer.hpp` `NextPowerOfTwo`, `append_data.cpp`,
/// `varchar_data.hpp`, `list_data.hpp`, `list_view_data.hpp`, `map_data.hpp`, `enum_data.hpp`,
/// `struct_data.cpp`, `fixed_size_list_data.cpp`, `union_data.cpp`, `bool_data.cpp`,
/// `scalar_data.hpp`).
///
/// Runs strictly BEFORE `duckdb_data_chunk_to_arrow` so oversized native `ArrowBuffer` capacities,
/// `LIST`/`MAP` default-capacity temp `Vector`s, `UNION` temp `Vector`s + per-row `Value` trees,
/// wide-batch ABI objects, and `GEOMETRY`/`BOOL8` internal vectors fail closed with
/// `RESOURCE_EXHAUSTED` before a single output byte is allocated or copied (closes FA-P1-04!).
#[allow(clippy::too_many_arguments)]
fn estimate_vector_arrow_export(
    vec: libduckdb_sys::duckdb_vector,
    plan: &ColumnExportPlan,
    selection: RowSelection<'_>,
    init_cap: usize,
    parent_validities: &[*mut u64],
    prior_resident: usize,
    std_vec_size: usize,
    budget: &Arc<MemoryBudget>,
) -> Result<VectorExportEstimate, String> {
    if vec.is_null() {
        return Err("Null DuckDB vector in Arrow pre-export admission".to_string());
    }
    let row_count = selection.total_rows()?;
    let eff_rows = init_cap.max(row_count);
    let init_val_cap = next_power_of_two_duckdb(init_cap.div_ceil(8))
        .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow validity capacity overflow".to_string())?;
    let final_val_cap = match plan {
        ColumnExportPlan::Null | ColumnExportPlan::Union { .. } => init_val_cap,
        _ => next_power_of_two_duckdb(eff_rows.div_ceil(8))
            .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow validity capacity overflow".to_string())?,
    };
    let val_realloc = if final_val_cap > init_val_cap {
        init_val_cap
    } else {
        0
    };

    match plan {
        ColumnExportPlan::Null => {
            let resident = final_val_cap.saturating_add(ARROW_NODE_OVERHEAD_BYTES);
            check_export_budget_ceiling(budget, prior_resident, resident, 0)?;
            Ok(VectorExportEstimate {
                resident,
                transient: 0,
                node_count: 1,
            })
        }
        ColumnExportPlan::Bool { is_bool8 } => {
            let init_main_raw = if *is_bool8 {
                init_cap
            } else {
                init_cap.div_ceil(8)
            };
            let final_main_raw = if *is_bool8 {
                eff_rows
            } else {
                eff_rows.div_ceil(8)
            };
            let init_main = next_power_of_two_duckdb(init_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow bool capacity overflow".to_string())?;
            let final_main = next_power_of_two_duckdb(final_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow bool capacity overflow".to_string())?;
            let main_realloc = if final_main > init_main { init_main } else { 0 };
            // `ArrowBool8::DuckToArrow` allocates `Vector internal(TINYINT, max(input_size, STANDARD_VECTOR_SIZE))`
            let ext_temp = if *is_bool8 {
                duckdb_vector_init_bytes(
                    plan,
                    row_count.max(std_vec_size),
                    std_vec_size,
                    budget.max_bytes(),
                )?
            } else {
                0
            };
            let resident = final_val_cap
                .checked_add(final_main)
                .and_then(|v| v.checked_add(ARROW_NODE_OVERHEAD_BYTES))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow bool size overflow".to_string())?;
            let transient = val_realloc
                .max(main_realloc)
                .checked_add(ext_temp)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow bool transient overflow".to_string())?;
            check_export_budget_ceiling(budget, prior_resident, resident, transient)?;
            Ok(VectorExportEstimate {
                resident,
                transient,
                node_count: 1,
            })
        }
        ColumnExportPlan::FixedWidth { elem_bytes }
        | ColumnExportPlan::Decimal {
            arrow_bytes: elem_bytes,
            ..
        } => {
            let init_main_raw = init_cap
                .checked_mul(*elem_bytes)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow fixed-width capacity overflow".to_string())?;
            let final_main_raw = eff_rows
                .checked_mul(*elem_bytes)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow fixed-width capacity overflow".to_string())?;
            let init_main = next_power_of_two_duckdb(init_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow fixed-width capacity overflow".to_string())?;
            let final_main = next_power_of_two_duckdb(final_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow fixed-width capacity overflow".to_string())?;
            let main_realloc = if final_main > init_main { init_main } else { 0 };
            // `arrow-array` `align_buffers(true)` may copy >16-byte aligned types (e.g. Decimal256)
            let align_copy = if *elem_bytes > 16 { final_main } else { 0 };
            let resident = final_val_cap
                .checked_add(final_main)
                .and_then(|v| v.checked_add(ARROW_NODE_OVERHEAD_BYTES))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow fixed-width size overflow".to_string())?;
            let transient = val_realloc.max(main_realloc).max(align_copy);
            check_export_budget_ceiling(budget, prior_resident, resident, transient)?;
            Ok(VectorExportEstimate {
                resident,
                transient,
                node_count: 1,
            })
        }
        ColumnExportPlan::VarBinary {
            offset_bytes,
            is_view,
            is_geometry,
            ..
        } => {
            let (init_main_raw, final_main_raw, extra_buf_cap, node_overhead) = if *is_view {
                (
                    init_cap.checked_mul(16).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Arrow string-view main overflow".to_string()
                    })?,
                    eff_rows.checked_mul(16).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Arrow string-view main overflow".to_string()
                    })?,
                    next_power_of_two_duckdb(8).unwrap_or(8),
                    ARROW_NODE_OVERHEAD_BYTES + ARROW_STRING_VIEW_EXTRA_NODE_BYTES,
                )
            } else {
                (
                    init_cap
                        .checked_add(1)
                        .and_then(|n| n.checked_mul(*offset_bytes))
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: Arrow string offset overflow".to_string()
                        })?,
                    eff_rows
                        .checked_add(1)
                        .and_then(|n| n.checked_mul(*offset_bytes))
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: Arrow string offset overflow".to_string()
                        })?,
                    0usize,
                    ARROW_NODE_OVERHEAD_BYTES,
                )
            };
            let init_main = next_power_of_two_duckdb(init_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow string main capacity overflow".to_string())?;
            let final_main = next_power_of_two_duckdb(final_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow string main capacity overflow".to_string())?;
            let main_realloc = if final_main > init_main { init_main } else { 0 };
            let mut sim_cap = next_power_of_two_duckdb(init_cap)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow string aux capacity overflow".to_string())?;
            let mut running_off = 0usize;
            let mut aux_realloc = 0usize;
            // FA-P1-04 (R13 §3.1): `ArrowAppendData::AppendChild` (`append_data.cpp:35`) ALWAYS
            // constructs `Vector internal(BLOB, MaxValue(input_size, STANDARD_VECTOR_SIZE))` for
            // `GEOMETRY` before invoking `Geometry::ToBinary`!
            let mut geom_temp_bytes = if *is_geometry {
                duckdb_vector_init_bytes(
                    plan,
                    row_count.max(std_vec_size),
                    std_vec_size,
                    budget.max_bytes(),
                )?
            } else {
                0usize
            };

            let fixed_base = final_val_cap
                .checked_add(final_main)
                .and_then(|v| v.checked_add(extra_buf_cap))
                .and_then(|v| v.checked_add(node_overhead))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow string fixed base overflow".to_string())?;
            check_export_budget_ceiling(
                budget,
                prior_resident,
                fixed_base.saturating_add(sim_cap),
                val_realloc
                    .max(main_realloc)
                    .saturating_add(geom_temp_bytes),
            )?;

            if row_count > 0 {
                let data_ptr = unsafe { libduckdb_sys::duckdb_vector_get_data(vec) }
                    as *const libduckdb_sys::duckdb_string_t;
                if data_ptr.is_null() {
                    return Err("Null string vector data pointer in Arrow pre-export admission".to_string());
                }
                let vec_validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(vec) };
                selection.for_each_row(|idx| {
                    if !all_valid_at(parent_validities, vec_validity, idx) {
                        return Ok(());
                    }
                    let s = unsafe { *data_ptr.add(idx) };
                    let slen = unsafe { libduckdb_sys::duckdb_string_t_length(s) } as usize;
                    if *is_geometry {
                        geom_temp_bytes = geom_temp_bytes
                            .checked_add(slen)
                            .ok_or_else(|| {
                                "RESOURCE_EXHAUSTED: Geometry export temporary buffer overflow"
                                    .to_string()
                            })?;
                    }
                    if *is_view {
                        // `ArrowVarcharToStringViewData::Append`: strings <= 12 bytes are inlined!
                        if slen > 12 {
                            running_off = running_off.checked_add(slen).ok_or_else(|| {
                                "RESOURCE_EXHAUSTED: Arrow string-view aux overflow".to_string()
                            })?;
                            let needed = next_power_of_two_duckdb(running_off).ok_or_else(|| {
                                "RESOURCE_EXHAUSTED: Arrow string-view aux capacity overflow"
                                    .to_string()
                            })?;
                            if needed > sim_cap {
                                aux_realloc = aux_realloc.max(sim_cap);
                                sim_cap = needed;
                            }
                        }
                    } else {
                        running_off = running_off.checked_add(slen).ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: Arrow string aux overflow".to_string()
                        })?;
                        if *offset_bytes == 4 && running_off > i32::MAX as usize {
                            return Err(format!(
                                "RESOURCE_EXHAUSTED: Regular Arrow string buffer exceeded 2 GiB offset limit ({running_off} bytes)"
                            ));
                        }
                        // Exact match to `varchar_data.hpp:952`: `aux_buffer.resize(current_offset)`
                        let needed = next_power_of_two_duckdb(running_off).ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: Arrow string aux capacity overflow".to_string()
                        })?;
                        if needed > sim_cap {
                            aux_realloc = aux_realloc.max(sim_cap);
                            sim_cap = needed;
                        }
                    }
                    check_export_budget_ceiling(
                        budget,
                        prior_resident,
                        fixed_base.saturating_add(sim_cap),
                        val_realloc
                            .max(main_realloc)
                            .max(aux_realloc)
                            .saturating_add(geom_temp_bytes),
                    )
                })?;
            }

            let resident = fixed_base
                .checked_add(sim_cap)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow string resident overflow".to_string())?;
            let transient = val_realloc
                .max(main_realloc)
                .max(aux_realloc)
                .checked_add(geom_temp_bytes)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow string transient overflow".to_string())?;
            check_export_budget_ceiling(budget, prior_resident, resident, transient)?;
            Ok(VectorExportEstimate {
                resident,
                transient,
                node_count: 1,
            })
        }
        ColumnExportPlan::UuidString { offset_bytes } => {
            let init_main_raw = init_cap
                .checked_add(1)
                .and_then(|n| n.checked_mul(*offset_bytes))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow UUID offset overflow".to_string())?;
            let final_main_raw = eff_rows
                .checked_add(1)
                .and_then(|n| n.checked_mul(*offset_bytes))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow UUID offset overflow".to_string())?;
            let init_main = next_power_of_two_duckdb(init_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow UUID main capacity overflow".to_string())?;
            let final_main = next_power_of_two_duckdb(final_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow UUID main capacity overflow".to_string())?;
            let main_realloc = if final_main > init_main { init_main } else { 0 };
            let mut sim_cap = next_power_of_two_duckdb(init_cap)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow UUID aux capacity overflow".to_string())?;
            let mut running_off = 0usize;
            let mut aux_realloc = 0usize;
            let fixed_base = final_val_cap
                .checked_add(final_main)
                .and_then(|v| v.checked_add(ARROW_NODE_OVERHEAD_BYTES))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow UUID fixed base overflow".to_string())?;
            if row_count > 0 {
                let vec_validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(vec) };
                selection.for_each_row(|idx| {
                    if !all_valid_at(parent_validities, vec_validity, idx) {
                        return Ok(());
                    }
                    // `UUID::STRING_SIZE == 36` (`varchar_data.hpp:882`)
                    running_off = running_off.checked_add(36).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Arrow UUID aux overflow".to_string()
                    })?;
                    let needed = next_power_of_two_duckdb(running_off).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Arrow UUID aux capacity overflow".to_string()
                    })?;
                    if needed > sim_cap {
                        aux_realloc = aux_realloc.max(sim_cap);
                        sim_cap = needed;
                    }
                    check_export_budget_ceiling(
                        budget,
                        prior_resident,
                        fixed_base.saturating_add(sim_cap),
                        val_realloc.max(main_realloc).max(aux_realloc),
                    )
                })?;
            }
            let resident = fixed_base
                .checked_add(sim_cap)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow UUID resident overflow".to_string())?;
            let transient = val_realloc.max(main_realloc).max(aux_realloc);
            check_export_budget_ceiling(budget, prior_resident, resident, transient)?;
            Ok(VectorExportEstimate {
                resident,
                transient,
                node_count: 1,
            })
        }
        ColumnExportPlan::Enum {
            index_bytes,
            dict_resident_bytes,
            dict_realloc_extra,
        } => {
            let init_main_raw = init_cap
                .checked_mul(*index_bytes)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow ENUM index capacity overflow".to_string())?;
            let final_main_raw = eff_rows
                .checked_mul(*index_bytes)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow ENUM index capacity overflow".to_string())?;
            let init_main = next_power_of_two_duckdb(init_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow ENUM index capacity overflow".to_string())?;
            let final_main = next_power_of_two_duckdb(final_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow ENUM index capacity overflow".to_string())?;
            let main_realloc = if final_main > init_main { init_main } else { 0 };
            let resident = final_val_cap
                .checked_add(final_main)
                .and_then(|v| v.checked_add(*dict_resident_bytes))
                .and_then(|v| v.checked_add(ARROW_NODE_OVERHEAD_BYTES))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow ENUM resident overflow".to_string())?;
            let transient = val_realloc.max(main_realloc).max(*dict_realloc_extra);
            check_export_budget_ceiling(budget, prior_resident, resident, transient)?;
            Ok(VectorExportEstimate {
                resident,
                transient,
                node_count: 2,
            })
        }
        ColumnExportPlan::List {
            offset_bytes,
            is_view,
            child,
        } => {
            let (init_main_raw, final_main_raw) = if *is_view {
                (
                    init_cap.checked_mul(*offset_bytes).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Arrow list-view offset overflow".to_string()
                    })?,
                    eff_rows.checked_mul(*offset_bytes).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Arrow list-view offset overflow".to_string()
                    })?,
                )
            } else {
                (
                    init_cap
                        .checked_add(1)
                        .and_then(|n| n.checked_mul(*offset_bytes))
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: Arrow list offset overflow".to_string()
                        })?,
                    eff_rows
                        .checked_add(1)
                        .and_then(|n| n.checked_mul(*offset_bytes))
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: Arrow list offset overflow".to_string()
                        })?,
                )
            };
            let init_main = next_power_of_two_duckdb(init_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow list main capacity overflow".to_string())?;
            let final_main = next_power_of_two_duckdb(final_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow list main capacity overflow".to_string())?;
            let main_realloc = if final_main > init_main { init_main } else { 0 };
            // `ListView` holds both offsets (`main_buffer`) and sizes (`aux_buffer`) of equal width
            let list_meta_bytes = if *is_view {
                final_main.checked_mul(2).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: Arrow list-view metadata overflow".to_string()
                })?
            } else {
                final_main
            };
            let parent_res = final_val_cap
                .checked_add(list_meta_bytes)
                .and_then(|v| v.checked_add(ARROW_NODE_OVERHEAD_BYTES))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow list parent overflow".to_string())?;

            let child_vec = unsafe { libduckdb_sys::duckdb_list_vector_get_child(vec) };
            let child_vec_size = unsafe { libduckdb_sys::duckdb_list_vector_get_size(vec) } as usize;
            let vec_validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(vec) };

            let mut total_child_rows = 0usize;
            let mut non_empty_spans = 0usize;
            let mut single_span = (0usize, 0usize);
            if row_count > 0 {
                let entries = unsafe { libduckdb_sys::duckdb_vector_get_data(vec) }
                    as *const libduckdb_sys::duckdb_list_entry;
                if entries.is_null() {
                    return Err("Null list vector data pointer in Arrow pre-export admission".to_string());
                }
                selection.for_each_row(|idx| {
                    if !all_valid_at(parent_validities, vec_validity, idx) {
                        return Ok(());
                    }
                    let e = unsafe { *entries.add(idx) };
                    let off = usize::try_from(e.offset).map_err(|_| {
                        "RESOURCE_EXHAUSTED: List offset exceeds usize".to_string()
                    })?;
                    let len = usize::try_from(e.length).map_err(|_| {
                        "RESOURCE_EXHAUSTED: List length exceeds usize".to_string()
                    })?;
                    let end = off.checked_add(len).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: List child slice overflow".to_string()
                    })?;
                    if end > child_vec_size {
                        return Err(format!(
                            "Invalid DuckDB list entry slice [{off}..{end}) > child size {child_vec_size}"
                        ));
                    }
                    total_child_rows = total_child_rows.checked_add(len).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Combined list child count overflow".to_string()
                    })?;
                    if *offset_bytes == 4 && total_child_rows > i32::MAX as usize {
                        return Err(format!(
                            "RESOURCE_EXHAUSTED: Regular Arrow list offset exceeded 2 GiB limit ({total_child_rows})"
                        ));
                    }
                    if len > 0 {
                        non_empty_spans += 1;
                        single_span = (off, len);
                    }
                    Ok(())
                })?;
            }

            // `ArrowListData::Append`: `vector<sel_t> child_indices` (4 B/elem, power-of-2 growth)
            let sel_cap = if total_child_rows == 0 {
                0usize
            } else {
                total_child_rows
                    .checked_next_power_of_two()
                    .and_then(|n| n.checked_mul(4))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Arrow list child_indices capacity overflow".to_string()
                    })?
            };
            let sel_push_peak = if sel_cap >= 8 {
                sel_cap.saturating_add(sel_cap / 2)
            } else {
                sel_cap
            };
            // FA-P1-04 (R13 §2.1 & R16 §2.1/§2.2): `ArrowListData::Append` / `ArrowListViewData::Append`
            // 1) Construct `Vector child_copy(child.GetType())` at default `STANDARD_VECTOR_SIZE` (2048);
            // 2) Call `child_copy.Slice(child, child_sel, total_child_rows)` which replaces the default
            //    buffer and IMMEDIATELY flattens any reachable `ARRAY` (including inside `STRUCT`/`UNION`),
            //    retaining `child_slice.retained` inside `child_copy` for the ENTIRE `AppendChild` call!
            let child_copy_init =
                duckdb_vector_init_bytes(child, std_vec_size, std_vec_size, budget.max_bytes())?;
            let child_copy_peak = sel_cap.checked_add(child_copy_init).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: Arrow list child_copy capacity overflow".to_string()
            })?;
            let child_slice = if total_child_rows == 0 && child_vec_size == 0 {
                DuckDbSliceEstimate {
                    retained: 0,
                    build_extra: 0,
                }
            } else {
                duckdb_vector_slice_estimate(
                    child,
                    total_child_rows,
                    std_vec_size,
                    budget.max_bytes(),
                )?
            };
            let slice_build_peak = sel_cap
                .checked_add(child_slice.total_peak()?)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow list slice build overflow".to_string())?;
            check_export_budget_ceiling(
                budget,
                prior_resident,
                parent_res,
                val_realloc
                    .max(main_realloc)
                    .max(sel_push_peak)
                    .max(child_copy_peak)
                    .max(slice_build_peak),
            )?;

            let slice_live = sel_cap.checked_add(child_slice.retained).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: Arrow list retained slice overflow".to_string()
            })?;
            let child_prior = prior_resident
                .checked_add(parent_res)
                .and_then(|v| v.checked_add(slice_live))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow list resident overflow".to_string())?;
            let child_est = if non_empty_spans == 0 {
                estimate_vector_arrow_export(
                    child_vec,
                    child,
                    RowSelection::Range { start: 0, len: 0 },
                    init_cap,
                    &[],
                    child_prior,
                    std_vec_size,
                    budget,
                )?
            } else if non_empty_spans == 1 {
                estimate_vector_arrow_export(
                    child_vec,
                    child,
                    RowSelection::Range {
                        start: single_span.0,
                        len: single_span.1,
                    },
                    init_cap,
                    &[],
                    child_prior,
                    std_vec_size,
                    budget,
                )?
            } else {
                let spans_bytes = non_empty_spans
                    .checked_mul(std::mem::size_of::<(usize, usize)>())
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: List spans allocation overflow".to_string())?;
                let _spans_res = budget
                    .try_reserve(spans_bytes)
                    .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
                let mut spans = Vec::with_capacity(non_empty_spans);
                let entries = unsafe { libduckdb_sys::duckdb_vector_get_data(vec) }
                    as *const libduckdb_sys::duckdb_list_entry;
                selection.for_each_row(|idx| {
                    if !all_valid_at(parent_validities, vec_validity, idx) {
                        return Ok(());
                    }
                    let e = unsafe { *entries.add(idx) };
                    if e.length > 0 {
                        spans.push((e.offset as usize, e.length as usize));
                    }
                    Ok(())
                })?;
                estimate_vector_arrow_export(
                    child_vec,
                    child,
                    RowSelection::Spans(&spans),
                    init_cap,
                    &[],
                    child_prior,
                    std_vec_size,
                    budget,
                )?
            };

            let resident = parent_res
                .checked_add(child_est.resident)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow list resident overflow".to_string())?;
            let during_child = slice_live
                .checked_add(child_est.transient)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow list transient overflow".to_string())?;
            let transient = val_realloc
                .max(main_realloc)
                .max(sel_push_peak)
                .max(child_copy_peak)
                .max(slice_build_peak)
                .max(during_child);
            check_export_budget_ceiling(budget, prior_resident, resident, transient)?;
            Ok(VectorExportEstimate {
                resident,
                transient,
                node_count: 1usize.saturating_add(child_est.node_count),
            })
        }
        ColumnExportPlan::FixedSizeList { array_size, child } => {
            // Input is already flat (`duckdb_fetch_chunk` returns flat vectors, `Union` builds fresh
            // flat `child_vectors`, and `List`/`Map` `Slice` already accounted for `VectorArrayBuffer::
            // FlattenSliceInternal` in `duckdb_vector_slice_estimate`), so `ArrowFixedSizeListData::
            // Append`'s `input.Flatten()` (`fixed_size_list_data.cpp:23`) is a no-op here.
            let parent_res = final_val_cap.saturating_add(ARROW_NODE_OVERHEAD_BYTES);
            check_export_budget_ceiling(budget, prior_resident, parent_res, val_realloc)?;
            let child_vec = unsafe { libduckdb_sys::duckdb_array_vector_get_child(vec) };
            let child_init_cap = init_cap
                .checked_mul(*array_size)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: FixedSizeList child capacity overflow".to_string())?;
            let child_prior = prior_resident
                .checked_add(parent_res)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: FixedSizeList resident overflow".to_string())?;
            let child_est = match selection {
                RowSelection::Range { start, len } => {
                    let c_start = start.checked_mul(*array_size).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: FixedSizeList start overflow".to_string()
                    })?;
                    let c_len = len.checked_mul(*array_size).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: FixedSizeList len overflow".to_string()
                    })?;
                    estimate_vector_arrow_export(
                        child_vec,
                        child,
                        RowSelection::Range {
                            start: c_start,
                            len: c_len,
                        },
                        child_init_cap,
                        &[],
                        child_prior,
                        std_vec_size,
                        budget,
                    )?
                }
                RowSelection::Spans(spans) => {
                    let spans_bytes = spans
                        .len()
                        .checked_mul(std::mem::size_of::<(usize, usize)>())
                        .ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: FixedSizeList spans overflow".to_string()
                        })?;
                    let _spans_res = budget
                        .try_reserve(spans_bytes)
                        .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
                    let mut expanded = Vec::with_capacity(spans.len());
                    for &(off, len) in spans {
                        let c_off = off.checked_mul(*array_size).ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: FixedSizeList span start overflow".to_string()
                        })?;
                        let c_len = len.checked_mul(*array_size).ok_or_else(|| {
                            "RESOURCE_EXHAUSTED: FixedSizeList span len overflow".to_string()
                        })?;
                        expanded.push((c_off, c_len));
                    }
                    estimate_vector_arrow_export(
                        child_vec,
                        child,
                        RowSelection::Spans(&expanded),
                        child_init_cap,
                        &[],
                        child_prior,
                        std_vec_size,
                        budget,
                    )?
                }
            };
            let resident = parent_res
                .checked_add(child_est.resident)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: FixedSizeList resident overflow".to_string())?;
            let transient = val_realloc.max(child_est.transient);
            check_export_budget_ceiling(budget, prior_resident, resident, transient)?;
            Ok(VectorExportEstimate {
                resident,
                transient,
                node_count: 1usize.saturating_add(child_est.node_count),
            })
        }
        ColumnExportPlan::Struct { children, .. } => {
            let mut resident = final_val_cap.saturating_add(ARROW_NODE_OVERHEAD_BYTES);
            let mut transient = val_realloc;
            let mut node_count = 1usize;
            check_export_budget_ceiling(budget, prior_resident, resident, transient)?;
            for (idx, child_plan) in children.iter().enumerate() {
                let cvec = unsafe { libduckdb_sys::duckdb_struct_vector_get_child(vec, idx as u64) };
                let c_prior = prior_resident
                    .checked_add(resident)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: Struct resident overflow".to_string())?;
                let c_est = estimate_vector_arrow_export(
                    cvec,
                    child_plan,
                    selection,
                    init_cap,
                    parent_validities,
                    c_prior,
                    std_vec_size,
                    budget,
                )?;
                resident = resident
                    .checked_add(c_est.resident)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: Struct resident overflow".to_string())?;
                transient = transient.max(c_est.transient);
                node_count = node_count.saturating_add(c_est.node_count);
                check_export_budget_ceiling(budget, prior_resident, resident, transient)?;
            }
            Ok(VectorExportEstimate {
                resident,
                transient,
                node_count,
            })
        }
        ColumnExportPlan::Map { key, value } => {
            let init_main_raw = init_cap
                .checked_add(1)
                .and_then(|n| n.checked_mul(4))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map offset overflow".to_string())?;
            let final_main_raw = eff_rows
                .checked_add(1)
                .and_then(|n| n.checked_mul(4))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map offset overflow".to_string())?;
            let init_main = next_power_of_two_duckdb(init_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map offset capacity overflow".to_string())?;
            let final_main = next_power_of_two_duckdb(final_main_raw)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map offset capacity overflow".to_string())?;
            let main_realloc = if final_main > init_main { init_main } else { 0 };
            // Map wrapper + internal struct wrapper (`map_data.hpp:1188`)
            let parent_res = final_val_cap
                .checked_add(final_main)
                .and_then(|v| v.checked_add(ARROW_NODE_OVERHEAD_BYTES * 2))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map parent overflow".to_string())?;

            let struct_child_vec = unsafe { libduckdb_sys::duckdb_list_vector_get_child(vec) };
            let child_vec_size = unsafe { libduckdb_sys::duckdb_list_vector_get_size(vec) } as usize;
            let vec_validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(vec) };

            let mut total_child_rows = 0usize;
            let mut non_empty_spans = 0usize;
            let mut single_span = (0usize, 0usize);
            if row_count > 0 {
                let entries = unsafe { libduckdb_sys::duckdb_vector_get_data(vec) }
                    as *const libduckdb_sys::duckdb_list_entry;
                if entries.is_null() {
                    return Err("Null map vector data pointer in Arrow pre-export admission".to_string());
                }
                selection.for_each_row(|idx| {
                    if !all_valid_at(parent_validities, vec_validity, idx) {
                        return Ok(());
                    }
                    let e = unsafe { *entries.add(idx) };
                    let off = usize::try_from(e.offset).map_err(|_| {
                        "RESOURCE_EXHAUSTED: Map offset exceeds usize".to_string()
                    })?;
                    let len = usize::try_from(e.length).map_err(|_| {
                        "RESOURCE_EXHAUSTED: Map length exceeds usize".to_string()
                    })?;
                    let end = off.checked_add(len).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Map child slice overflow".to_string()
                    })?;
                    if end > child_vec_size {
                        return Err(format!(
                            "Invalid DuckDB map entry slice [{off}..{end}) > child size {child_vec_size}"
                        ));
                    }
                    total_child_rows = total_child_rows.checked_add(len).ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Combined map entry count overflow".to_string()
                    })?;
                    if total_child_rows > i32::MAX as usize {
                        return Err(format!(
                            "RESOURCE_EXHAUSTED: Arrow map offset exceeded 2 GiB limit ({total_child_rows})"
                        ));
                    }
                    if len > 0 {
                        non_empty_spans += 1;
                        single_span = (off, len);
                    }
                    Ok(())
                })?;
            }

            let sel_cap = if total_child_rows == 0 {
                0usize
            } else {
                total_child_rows
                    .checked_next_power_of_two()
                    .and_then(|n| n.checked_mul(4))
                    .ok_or_else(|| {
                        "RESOURCE_EXHAUSTED: Arrow map child_indices capacity overflow".to_string()
                    })?
            };
            let sel_push_peak = if sel_cap >= 8 {
                sel_cap.saturating_add(sel_cap / 2)
            } else {
                sel_cap
            };
            // FA-P1-04 (R13 §2.1 & R16 §2.2 MAP lifetime): `ArrowMapData::Append` (`map_data.hpp:56-61`):
            // 1) `Vector key_vector_copy(key_type)` -> `key_vector_copy.Slice(...)` (retains `key_slice.retained`);
            // 2) `Vector value_vector_copy(val_type)` (while `key_slice.retained` stays alive!) ->
            //    `value_vector_copy.Slice(...)` (retains BOTH `key_slice.retained + val_slice.retained`!);
            // 3) `key_data.AppendChild(key_vector_copy)` then `value_data.AppendChild(value_vector_copy)`
            //    while `sel_cap + key_slice.retained + val_slice.retained` ALL remain alive!
            let key_copy_init =
                duckdb_vector_init_bytes(key, std_vec_size, std_vec_size, budget.max_bytes())?;
            let key_slice = if total_child_rows == 0 && child_vec_size == 0 {
                DuckDbSliceEstimate {
                    retained: 0,
                    build_extra: 0,
                }
            } else {
                duckdb_vector_slice_estimate(
                    key,
                    total_child_rows,
                    std_vec_size,
                    budget.max_bytes(),
                )?
            };
            let val_copy_init =
                duckdb_vector_init_bytes(value, std_vec_size, std_vec_size, budget.max_bytes())?;
            let val_slice = if total_child_rows == 0 && child_vec_size == 0 {
                DuckDbSliceEstimate {
                    retained: 0,
                    build_extra: 0,
                }
            } else {
                duckdb_vector_slice_estimate(
                    value,
                    total_child_rows,
                    std_vec_size,
                    budget.max_bytes(),
                )?
            };
            let key_init_peak = sel_cap.checked_add(key_copy_init).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: Arrow map key_vector_copy overflow".to_string()
            })?;
            let key_slice_peak = sel_cap
                .checked_add(key_slice.total_peak()?)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map key slice overflow".to_string())?;
            let val_init_peak = sel_cap
                .checked_add(key_slice.retained)
                .and_then(|v| v.checked_add(val_copy_init))
                .ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: Arrow map value_vector_copy overflow".to_string()
                })?;
            let val_slice_peak = sel_cap
                .checked_add(key_slice.retained)
                .and_then(|v| v.checked_add(val_slice.total_peak().ok()?))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map value slice overflow".to_string())?;
            let copy_slice_peak = key_init_peak
                .max(key_slice_peak)
                .max(val_init_peak)
                .max(val_slice_peak);
            check_export_budget_ceiling(
                budget,
                prior_resident,
                parent_res,
                val_realloc
                    .max(main_realloc)
                    .max(sel_push_peak)
                    .max(copy_slice_peak),
            )?;

            let key_vec = unsafe { libduckdb_sys::duckdb_struct_vector_get_child(struct_child_vec, 0) };
            let val_vec = unsafe { libduckdb_sys::duckdb_struct_vector_get_child(struct_child_vec, 1) };

            let mut spans_storage: Vec<(usize, usize)> = Vec::new();
            let _spans_res = if non_empty_spans > 1 {
                let spans_bytes = non_empty_spans
                    .checked_mul(std::mem::size_of::<(usize, usize)>())
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: Map spans allocation overflow".to_string())?;
                let guard = budget
                    .try_reserve(spans_bytes)
                    .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
                spans_storage.reserve_exact(non_empty_spans);
                let entries = unsafe { libduckdb_sys::duckdb_vector_get_data(vec) }
                    as *const libduckdb_sys::duckdb_list_entry;
                selection.for_each_row(|idx| {
                    if !all_valid_at(parent_validities, vec_validity, idx) {
                        return Ok(());
                    }
                    let e = unsafe { *entries.add(idx) };
                    if e.length > 0 {
                        spans_storage.push((e.offset as usize, e.length as usize));
                    }
                    Ok(())
                })?;
                Some(guard)
            } else {
                None
            };
            let child_sel = if non_empty_spans == 0 {
                RowSelection::Range { start: 0, len: 0 }
            } else if non_empty_spans == 1 {
                RowSelection::Range {
                    start: single_span.0,
                    len: single_span.1,
                }
            } else {
                RowSelection::Spans(&spans_storage)
            };

            let both_slices_live = sel_cap
                .checked_add(key_slice.retained)
                .and_then(|v| v.checked_add(val_slice.retained))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map retained slices overflow".to_string())?;
            let key_prior = prior_resident
                .checked_add(parent_res)
                .and_then(|v| v.checked_add(both_slices_live))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map resident overflow".to_string())?;
            let key_est = estimate_vector_arrow_export(
                key_vec,
                key,
                child_sel,
                init_cap,
                &[],
                key_prior,
                std_vec_size,
                budget,
            )?;
            let val_prior = key_prior
                .checked_add(key_est.resident)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map resident overflow".to_string())?;
            let val_est = estimate_vector_arrow_export(
                val_vec,
                value,
                child_sel,
                init_cap,
                &[],
                val_prior,
                std_vec_size,
                budget,
            )?;

            let resident = parent_res
                .checked_add(key_est.resident)
                .and_then(|v| v.checked_add(val_est.resident))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map resident overflow".to_string())?;
            let during_children = both_slices_live
                .checked_add(key_est.transient.max(val_est.transient))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow map transient overflow".to_string())?;
            let transient = val_realloc
                .max(main_realloc)
                .max(sel_push_peak)
                .max(copy_slice_peak)
                .max(during_children);
            check_export_budget_ceiling(budget, prior_resident, resident, transient)?;
            Ok(VectorExportEstimate {
                resident,
                transient,
                node_count: 2usize
                    .saturating_add(key_est.node_count)
                    .saturating_add(val_est.node_count),
            })
        }
        ColumnExportPlan::Union {
            members,
            member_types_copy_bytes,
        } => {
            let init_main = next_power_of_two_duckdb(init_cap)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow union tag capacity overflow".to_string())?;
            let final_main = next_power_of_two_duckdb(eff_rows)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow union tag capacity overflow".to_string())?;
            let main_realloc = if final_main > init_main { init_main } else { 0 };
            let parent_res = final_val_cap
                .checked_add(final_main)
                .and_then(|v| v.checked_add(ARROW_NODE_OVERHEAD_BYTES))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow union parent overflow".to_string())?;

            let union_validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(vec) };
            let mut next_parents = Vec::with_capacity(parent_validities.len() + 1);
            next_parents.extend_from_slice(parent_validities);
            if !union_validity.is_null() {
                next_parents.push(union_validity);
            }

            let mut member_resident_sum = 0usize;
            let mut member_transient_max = 0usize;
            let mut node_count = 1usize;
            for (idx, member_plan) in members.iter().enumerate() {
                // `UnionVector::GetMember(vector, idx)` == `StructVector::GetEntries(vector)[idx + 1]`
                let mvec =
                    unsafe { libduckdb_sys::duckdb_struct_vector_get_child(vec, (idx + 1) as u64) };
                let m_prior = prior_resident
                    .checked_add(parent_res)
                    .and_then(|v| v.checked_add(member_resident_sum))
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow union resident overflow".to_string())?;
                // `ArrowUnionData::Append` feeds fresh flat `child_vectors` to `AppendChild`!
                let m_est = estimate_vector_arrow_export(
                    mvec,
                    member_plan,
                    selection,
                    init_cap,
                    &next_parents,
                    m_prior,
                    std_vec_size,
                    budget,
                )?;
                member_resident_sum = member_resident_sum
                    .checked_add(m_est.resident)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow union resident overflow".to_string())?;
                member_transient_max = member_transient_max.max(m_est.transient);
                node_count = node_count.saturating_add(m_est.node_count);
            }

            let resident = parent_res
                .checked_add(member_resident_sum)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow union resident overflow".to_string())?;
            let base_overhead = val_realloc
                .max(main_realloc)
                .checked_add(*member_types_copy_bytes)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow union base overhead overflow".to_string())?;
            let fixed_base = prior_resident
                .checked_add(resident)
                .and_then(|v| v.checked_add(base_overhead))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow union fixed base overflow".to_string())?;
            check_export_budget_ceiling(budget, fixed_base, 0, 0)?;

            // (A) `union_data.cpp:27-29`: initialize `child_vectors` for EVERY member via exact
            // recursive `DuckDbSetValueNode` state tracker.
            let mut tracker = SetValueTracker {
                budget,
                fixed_base,
                std_vec_size,
                live_total: 0,
                peak_total: 0,
                active_val_retained: 0,
            };
            let mut child_states = Vec::with_capacity(members.len());
            for member_plan in members {
                child_states.push(DuckDbSetValueNode::init(
                    member_plan,
                    row_count,
                    &mut tracker,
                )?);
            }

            // (B) & (C) `union_data.cpp:31-47`: for each row, materialize `input.GetValue(idx)`
            // (exact `Value::UNION`/`Value::MAP`/`Value::STRUCT`/`Value::LIST`/`Value::ARRAY`
            // retained + construction peak, closes R14 §2.2 & §2.3!) and then run recursive
            // `child_vectors[c].SetValue(i, ...)` (exact NULL placeholder doubling, multi-layer
            // `Reserve` second rounding, and `StringHeap` `ArenaAllocator`, closes R14 §2.1!)
            // WHILE `val` stays alive on the stack!
            if row_count > 0 {
                let tag_vec = unsafe { libduckdb_sys::duckdb_struct_vector_get_child(vec, 0) };
                let tag_validity = unsafe { libduckdb_sys::duckdb_vector_get_validity(tag_vec) };
                let tag_data =
                    unsafe { libduckdb_sys::duckdb_vector_get_data(tag_vec) } as *const u8;
                if tag_data.is_null() {
                    return Err(
                        "Null UNION tag vector data pointer in Arrow pre-export admission"
                            .to_string(),
                    );
                }
                selection.for_each_row(|row_idx| {
                    let row_valid = all_valid_at(&next_parents, tag_validity, row_idx);
                    let (active_tag, row_val) = if row_valid {
                        let tag = unsafe { *tag_data.add(row_idx) } as usize;
                        if tag >= members.len() {
                            return Err(format!(
                                "Invalid DuckDB UNION tag {tag} >= member count {}",
                                members.len()
                            ));
                        }
                        let val_base = tracker
                            .fixed_base
                            .checked_add(tracker.live_total)
                            .ok_or_else(|| {
                                "RESOURCE_EXHAUSTED: Arrow union Value base overflow".to_string()
                            })?;
                        let val_est = estimate_single_row_value_tree_bytes(
                            vec,
                            plan,
                            row_idx,
                            std_vec_size,
                            budget,
                            val_base,
                        )?;
                        let val_peak = val_est.total_peak()?;
                        tracker.observe_transient(val_peak)?;
                        (Some(tag), val_est)
                    } else {
                        let null_val = ValueTreeEstimate {
                            retained: DUCKDB_VALUE_SLOT_BYTES,
                            peak_extra: 0,
                        };
                        tracker.observe_transient(DUCKDB_VALUE_SLOT_BYTES)?;
                        (None, null_val)
                    };

                    tracker.active_val_retained = row_val.retained;
                    for (m_idx, (cnode, mplan)) in
                        child_states.iter_mut().zip(members.iter()).enumerate()
                    {
                        if active_tag == Some(m_idx) {
                            let mvec = unsafe {
                                libduckdb_sys::duckdb_struct_vector_get_child(
                                    vec,
                                    (m_idx + 1) as u64,
                                )
                            };
                            cnode.apply_value(mvec, mplan, row_idx, &mut tracker)?;
                        } else {
                            cnode.apply_null(1, &mut tracker)?;
                        }
                    }
                    tracker.active_val_retained = 0;
                    Ok(())
                })?;
            }

            // (D) `union_data.cpp:49-53`: ALL `child_vectors` remain alive while each member's
            // `AppendChild` executes!
            let during_append = tracker
                .live_total
                .checked_add(member_transient_max)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow union AppendChild overflow".to_string())?;
            let transient = base_overhead
                .checked_add(tracker.peak_total.max(during_append))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow union transient overflow".to_string())?;
            check_export_budget_ceiling(budget, prior_resident, resident, transient)?;
            Ok(VectorExportEstimate {
                resident,
                transient,
                node_count,
            })
        }
    }
}

fn estimate_chunk_arrow_export(
    chunk: libduckdb_sys::duckdb_data_chunk,
    row_count: usize,
    plans: &[ColumnExportPlan],
    budget: &Arc<MemoryBudget>,
) -> Result<VectorExportEstimate, String> {
    let chunk_cols = unsafe { libduckdb_sys::duckdb_data_chunk_get_column_count(chunk) } as usize;
    if chunk_cols != plans.len() {
        return Err(format!(
            "DuckDB chunk column count ({chunk_cols}) does not match schema ({})",
            plans.len()
        ));
    }
    let std_vec_size = duckdb_standard_vector_size();
    let selection = RowSelection::Range {
        start: 0,
        len: row_count,
    };
    let mut resident = ARROW_NODE_OVERHEAD_BYTES;
    let mut append_transient = 0usize;
    let mut total_nodes = 1usize;
    for (col_idx, plan) in plans.iter().enumerate() {
        let vec = unsafe { libduckdb_sys::duckdb_data_chunk_get_vector(chunk, col_idx as u64) };
        let col_est = estimate_vector_arrow_export(
            vec,
            plan,
            selection,
            row_count,
            &[],
            resident,
            std_vec_size,
            budget,
        )?;
        resident = resident
            .checked_add(col_est.resident)
            .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow chunk resident overflow".to_string())?;
        append_transient = append_transient.max(col_est.transient);
        total_nodes = total_nodes
            .checked_add(col_est.node_count)
            .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow chunk node count overflow".to_string())?;
        let import_transient = total_nodes
            .checked_mul(ARROW_NODE_IMPORT_TRANSIENT_BYTES)
            .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow import transient overflow".to_string())?;
        let transient = append_transient.max(import_transient);
        check_export_budget_ceiling(budget, 0, resident, transient)?;
    }
    let import_transient = total_nodes
        .checked_mul(ARROW_NODE_IMPORT_TRANSIENT_BYTES)
        .ok_or_else(|| "RESOURCE_EXHAUSTED: Arrow import transient overflow".to_string())?;
    Ok(VectorExportEstimate {
        resident,
        transient: append_transient.max(import_transient),
        node_count: total_nodes,
    })
}

/// Streaming Arrow `RecordBatch` iterator backed by a `duckdb_result` from
/// `duckdb_execute_prepared_streaming`. Propagates mid-stream errors explicitly (P0-05),
/// shares ONE pre-imported `Arc<Schema>` + `DataType::Struct(Fields)` across every yielded batch
/// via `from_ffi_and_data_type` (closes FA-P1-04 R11 §2), and enforces exact pre-export
/// `NextPowerOfTwo` `ArrowBuffer` capacity admission BEFORE calling `duckdb_data_chunk_to_arrow`
/// (closes FA-P1-04 R12 §2!).
pub struct VerifiedArrowStream {
    arrow_options: ArrowOptionsGuard,
    result: DuckDbResultGuard,
    schema: Arc<Schema>,
    struct_data_type: DataType,
    export_plans: Vec<ColumnExportPlan>,
    memory_budget: Option<Arc<MemoryBudget>>,
    shared_schema_res: Option<Arc<MemoryReservation>>,
    exhausted: bool,
}

impl VerifiedArrowStream {
    fn from_result(
        raw: &RawConn,
        mut result: DuckDbResultGuard,
        memory_budget: Option<&Arc<MemoryBudget>>,
    ) -> Result<Self, String> {
        let mut arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options = ptr::null_mut();
        unsafe {
            libduckdb_sys::duckdb_connection_get_arrow_options(raw.as_ptr(), &mut arrow_opts_ptr);
        }
        let arrow_options = ArrowOptionsGuard(arrow_opts_ptr);

        let mut export_res = memory_budget.map(|b| MemoryReservation::empty(b.clone()));
        let col_count = unsafe { libduckdb_sys::duckdb_column_count(&mut result.0) } as usize;
        if col_count > 0 {
            if let Some(ref mut r) = export_res {
                r.reserve_more(64 * 5)
                    .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
            }
        }
        let mut names: Vec<CString> = Vec::with_capacity(col_count.min(64));
        let mut logical_types: Vec<LogicalTypeGuard> = Vec::with_capacity(col_count.min(64));

        for i in 0..col_count {
            let lt = unsafe { libduckdb_sys::duckdb_column_logical_type(&mut result.0, i as u64) };
            if lt.is_null() {
                return Err(format!("Null logical type for result column index {i}"));
            }
            let guard = LogicalTypeGuard(lt);
            let name_ptr = unsafe { libduckdb_sys::duckdb_column_name(&mut result.0, i as u64) };
            let name_len = if name_ptr.is_null() {
                16
            } else {
                unsafe { CStr::from_ptr(name_ptr).to_bytes().len() }
            };
            if let Some(ref mut r) = export_res {
                let _ = crate::engine::schema::reserve_duckdb_column_pre_export(
                    r,
                    name_len,
                    guard.0,
                    arrow_options.0,
                )?;
            }
            let name_str = if name_ptr.is_null() {
                format!("col{i}")
            } else {
                unsafe { CStr::from_ptr(name_ptr).to_string_lossy().into_owned() }
            };
            let type_id = unsafe { libduckdb_sys::duckdb_get_type_id(guard.0) };
            if type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_VARIANT {
                return Err(format!(
                    "VARIANT column '{name_str}' is not supported over Arrow Flight SQL; use CAST(\"{name_str}\" AS JSON) or CAST(\"{name_str}\" AS VARCHAR)"
                ));
            }
            names.push(
                CString::new(name_str)
                    .unwrap_or_else(|_| CString::new(format!("col{i}")).unwrap()),
            );
            logical_types.push(guard);
        }

        let (schema, export_plans) = if col_count == 0 {
            (Arc::new(Schema::empty()), Vec::new())
        } else {
            let raw_types: Vec<libduckdb_sys::duckdb_logical_type> =
                logical_types.iter().map(|g| g.0).collect();
            let (schema, ffi_schema) = export_logical_types_to_arrow_schema(
                arrow_options.0,
                &raw_types,
                &names,
                memory_budget,
            )?;
            // Drop C++ `FFI_ArrowSchema` (releasing DuckDB's 2x `owned_column_names` +
            // `owned_type_names` + `metadata_info` immediately!) and `names` right away.
            drop(ffi_schema);
            drop(names);
            let mut plans = Vec::with_capacity(col_count);
            for (i, lt_guard) in logical_types.iter().enumerate() {
                plans.push(ColumnExportPlan::from_duckdb_and_arrow(
                    lt_guard.0,
                    schema.field(i).data_type(),
                    0,
                    memory_budget,
                )?);
            }
            drop(logical_types);
            (schema, plans)
        };

        // Only 1x resident Rust `Arc<Schema>` (including full `Field::metadata` such as
        // `geoarrow.wkb` CRS!) remains alive, shared via `Arc` across the stream header, every
        // yielded `RecordBatch`, queued channel items, and any spool entry.
        let shared_schema_res = match export_res {
            Some(mut r) => {
                let stream_resident = if col_count == 0 {
                    0
                } else {
                    crate::engine::schema::actual_arrow_schema_resident_bytes(&schema)?
                };
                crate::engine::schema::adjust_schema_reservation_after_import(
                    &mut r,
                    stream_resident,
                )?;
                Some(Arc::new(r))
            }
            None => None,
        };
        let struct_data_type = DataType::Struct(schema.fields().clone());

        Ok(Self {
            arrow_options,
            result,
            schema,
            struct_data_type,
            export_plans,
            memory_budget: memory_budget.cloned(),
            shared_schema_res,
            exhausted: false,
        })
    }

    pub fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }

    /// Clone the shared `Arc<MemoryReservation>` covering this stream's single `Arc<Schema>` so
    /// downstream queues, `InterruptibleBatchStream`, and spools keep it alive until the LAST
    /// holder drops (without double-charging!).
    pub fn shared_schema_reservation(&self) -> Option<Arc<MemoryReservation>> {
        self.shared_schema_res.as_ref().map(Arc::clone)
    }
}

impl Iterator for VerifiedArrowStream {
    type Item = Result<(RecordBatch, Option<MemoryReservation>), String>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.exhausted {
            return None;
        }
        let chunk_raw = unsafe { libduckdb_sys::duckdb_fetch_chunk(self.result.0) };
        if chunk_raw.is_null() {
            self.exhausted = true;
            if let Some(err) = result_error_string(&mut self.result.0) {
                return Some(Err(err));
            }
            return None;
        }
        let chunk_guard = DataChunkGuard(chunk_raw);
        let size = unsafe { libduckdb_sys::duckdb_data_chunk_get_size(chunk_guard.0) } as usize;
        if size == 0 {
            drop(chunk_guard);
            self.exhausted = true;
            if let Some(err) = result_error_string(&mut self.result.0) {
                return Some(Err(err));
            }
            return None;
        }

        // FA-P1-04 (R12 §2): Pre-export capacity admission STRICTLY BEFORE calling
        // `duckdb_data_chunk_to_arrow` (exact DuckDB `NextPowerOfTwo` native ArrowBuffer
        // capacity + transient realloc/selection peak). Oversized chunks fail closed with
        // `RESOURCE_EXHAUSTED` before a single output byte is allocated or copied!
        let mut pre_export_est: Option<VectorExportEstimate> = None;
        let mut batch_res: Option<MemoryReservation> = None;
        if let Some(ref budget) = self.memory_budget {
            let est = match estimate_chunk_arrow_export(
                chunk_guard.0,
                size,
                &self.export_plans,
                budget,
            ) {
                Ok(e) => e,
                Err(err) => {
                    self.exhausted = true;
                    return Some(Err(err));
                }
            };
            let peak_bytes = match est.resident.checked_add(est.transient) {
                Some(v) => v.max(64),
                None => {
                    self.exhausted = true;
                    return Some(Err(
                        "RESOURCE_EXHAUSTED: Arrow chunk export peak reservation overflow"
                            .to_string(),
                    ));
                }
            };
            match budget.try_reserve(peak_bytes) {
                Ok(r) => {
                    batch_res = Some(r);
                    pre_export_est = Some(est);
                }
                Err(msg) => {
                    self.exhausted = true;
                    return Some(Err(format!("RESOURCE_EXHAUSTED: {msg}")));
                }
            }
            #[cfg(test)]
            budget.record_arrow_chunk_export();
        }

        let mut ffi_array = FFI_ArrowArray::empty();
        let mut error_data = unsafe {
            libduckdb_sys::duckdb_data_chunk_to_arrow(
                self.arrow_options.0,
                chunk_guard.0,
                &mut ffi_array as *mut FFI_ArrowArray as *mut libduckdb_sys::ArrowArray,
            )
        };
        drop(chunk_guard);

        if let Err(err) = check_error_data(&mut error_data, "duckdb_data_chunk_to_arrow failed") {
            self.exhausted = true;
            return Some(Err(err));
        }

        // FA-P1-04 (R11 §2): Import directly with pre-built `DataType::Struct(self.schema.fields().clone())`
        // (O(1) `Arc` refcount clone, ZERO per-batch `Field`/`String` allocations!) and attach the
        // exact same `Arc::clone(&self.schema)` to every `RecordBatch`!
        let array_data =
            match unsafe { from_ffi_and_data_type(ffi_array, self.struct_data_type.clone()) } {
                Ok(d) => d,
                Err(e) => {
                    self.exhausted = true;
                    return Some(Err(format!("Failed to import DuckDB Arrow batch: {e}")));
                }
            };
        let struct_array = StructArray::from(array_data);
        let (_, columns, _) = struct_array.into_parts();
        let options = RecordBatchOptions::new().with_row_count(Some(size));
        let batch = match RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options) {
            Ok(b) => b,
            Err(e) => {
                self.exhausted = true;
                return Some(Err(format!("Failed to construct DuckDB RecordBatch: {e}")));
            }
        };

        // Release transient `realloc`/selection export slack while keeping the FULL resident native
        // `ArrowBuffer` capacity (`NextPowerOfTwo`, never underestimated by Arrow's logical len!)
        // plus shared `Arc<Schema>` reservation attached seamlessly to this batch!
        if let (Some(ref mut res), Some(est)) = (batch_res.as_mut(), pre_export_est) {
            let final_resident = est.resident.max(batch.get_array_memory_size()).max(64);
            if final_resident > res.bytes() {
                if let Err(msg) = res.reserve_more(final_resident - res.bytes()) {
                    self.exhausted = true;
                    return Some(Err(format!("RESOURCE_EXHAUSTED: {msg}")));
                }
            } else {
                res.shrink_to(final_resident);
            }
            if let Some(ref s) = self.shared_schema_res {
                res.attach_shared(Arc::clone(s));
            }
        }

        Some(Ok((batch, batch_res)))
    }
}

/// Prepare and strictly verify a read-only SQL statement directly on `raw` (which MUST already
/// be inside a `BEGIN TRANSACTION READ ONLY` snapshot when executing queries).
///
/// Closes P0-01 completely with strict PRE-BIND authorization:
/// 1. Rejects `EXPLAIN ANALYZE` / `EXPLAIN (... ANALYZE ...)`.
/// 2. Pure-parser `duckdb_extract_statements` (ZERO binder, ZERO `EvaluateScalar`): rejects 0 or >1 statements.
/// 3. **PRE-BIND Authorization (BEFORE `duckdb_prepare_extracted_statement` is EVER called!)**:
///    - `PRAGMA ...`: must pass strict syntactic whitelist (`is_strict_safe_pragma_syntax`, verifying
///      zero `=` and at most ONE single-quoted literal or plain identifier argument).
///    - `EXPLAIN ...`: strips leading `EXPLAIN [(...)]` and runs full `verify_ast_no_side_effects`
///      on the inner SQL BEFORE binding!
///    - All other statements: runs full `verify_ast_no_side_effects` (pure parser `json_serialize_sql`,
///      dynamic `duckdb_functions() WHERE has_side_effects = true` blocklist, **default-deny
///      `TABLE_FUNCTION` allowlist** excluding `query`/`query_table`, **constant-only `TABLE_FUNCTION`
///      arguments** preventing bind-time `EvaluateScalar` & parameter re-binding, plus recursive
///      expansion of all referenced views & user scalar/table macros in the SAME frozen snapshot)
///      BEFORE `duckdb_prepare_extracted_statement`!
/// 4. ONLY AFTER pre-bind authorization succeeds: increments optional `binder_counter`, invokes
///    `duckdb_prepare_extracted_statement` (ZERO fallback on failure), and verifies native
///    `duckdb_prepared_statement_type` is strictly read-only.
/// 5. Returns `VerifiedPreparedStmt` holding THAT EXACT prepared handle for direct zero-TOCTOU
///    schema introspection or streaming execution.
pub fn prepare_and_verify_readonly<'a>(
    raw: &'a RawConn,
    sql: &str,
    cls: &SqlClassification,
    binder_counter: Option<&AtomicU64>,
    budget: &Arc<MemoryBudget>,
) -> Result<VerifiedPreparedStmt<'a>, String> {
    let cache = ReadOnlySnapshotCache::new_lazy(budget.clone());
    prepare_and_verify_readonly_with_cache(raw, sql, cls, binder_counter, &cache)
}

/// Variant of `prepare_and_verify_readonly` that reuses a lazy, pre-copy-budgeted
/// `ReadOnlySnapshotCache` within the SAME frozen `BEGIN TRANSACTION READ ONLY` snapshot
/// (eliminating O(N×V) reloads in `GetTables(include_schema=true)` while keeping peak catalog
/// memory strictly bounded by `MemoryBudget`, closes FA-P1-04 & FA-P1-07).
pub fn prepare_and_verify_readonly_with_cache<'a>(
    raw: &'a RawConn,
    sql: &str,
    cls: &SqlClassification,
    binder_counter: Option<&AtomicU64>,
    cache: &ReadOnlySnapshotCache,
) -> Result<VerifiedPreparedStmt<'a>, String> {
    if is_explain_analyze(sql) {
        return Err(
            "PERMISSION_DENIED: EXPLAIN ANALYZE is not permitted in read-only / non-admin mode"
                .to_string(),
        );
    }

    // Step 1: Pure parser split (NEVER invokes Binder or EvaluateScalar)
    let c_sql = CString::new(sql).map_err(|e| format!("SQL contains NUL byte: {e}"))?;
    let mut extracted_ptr: libduckdb_sys::duckdb_extracted_statements = ptr::null_mut();
    let stmt_count = unsafe {
        libduckdb_sys::duckdb_extract_statements(raw.as_ptr(), c_sql.as_ptr(), &mut extracted_ptr)
    };
    let _extracted = ExtractedGuard(extracted_ptr);

    if stmt_count == 0 {
        let err_msg = unsafe {
            let err_ptr = libduckdb_sys::duckdb_extract_statements_error(extracted_ptr);
            if err_ptr.is_null() {
                "Failed to parse SQL statement".to_string()
            } else {
                CStr::from_ptr(err_ptr).to_string_lossy().into_owned()
            }
        };
        return Err(err_msg);
    }

    if stmt_count > 1 {
        return Err(
            "PERMISSION_DENIED: Multi-statement SQL batches are not permitted in read-only / non-admin mode"
                .to_string(),
        );
    }

    // Step 2: PRE-BIND Authorization BEFORE `duckdb_prepare_extracted_statement`!
    // Guarantees DuckDB's Binder (`bind_table_function.cpp` / `EvaluateScalar` / `query_function.cpp`)
    // and metadata `FORCE_REBIND` (`pragma_table_info.cpp`) are NEVER entered for any unauthorized
    // statement, internal view (`duckdb_logs`), side-effecting argument, or disallowed table function.
    let lead = leading_keywords(sql, 2);
    let first_kw = lead.first().map(|s| s.as_str()).unwrap_or("");
    let is_verified_pragma = if first_kw == "PRAGMA" {
        let parsed_pragma = parse_strict_safe_pragma(sql, cls).ok_or_else(|| {
            "PERMISSION_DENIED: Only whitelisted read-only metadata PRAGMAs with constant arguments are permitted"
                .to_string()
        })?;
        // P0-01: `PRAGMA table_info('v')` / `PRAGMA storage_info('v')` call `FORCE_REBIND` on
        // target views during result fetch (`pragma_table_info.cpp:251-287`). Authorize the target
        // object (including internal views & catalog/schema 2-part shorthand!) BEFORE Binder!
        if matches!(parsed_pragma.name.as_str(), "TABLE_INFO" | "STORAGE_INFO") {
            let target = parsed_pragma.target_arg.ok_or_else(|| {
                format!(
                    "PERMISSION_DENIED: PRAGMA {} requires a constant target object name",
                    parsed_pragma.name
                )
            })?;
            verify_target_object_no_side_effects(raw, &target, cache)?;
        } else if parsed_pragma.name == "SHOW_TABLES_EXPANDED" {
            // `PRAGMA show_tables_expanded` enumerates view column definitions; authorize all
            // non-internal views in the frozen snapshot BEFORE entering DuckDB's binder.
            verify_all_user_views_no_side_effects(raw, cache)?;
        }
        true
    } else if first_kw == "EXPLAIN" {
        let inner = extract_explain_inner_sql(sql).ok_or_else(|| {
            "PERMISSION_DENIED: Unable to extract inner statement from EXPLAIN for pre-bind verification"
                .to_string()
        })?;
        verify_ast_no_side_effects(raw, inner, cache)?;
        false
    } else {
        verify_ast_no_side_effects(raw, sql, cache)?;
        false
    };

    // Step 3: Native DuckDB Binder — ONLY reached after pre-bind authorization passed!
    if let Some(counter) = binder_counter {
        counter.fetch_add(1, Ordering::AcqRel);
    }

    let mut prepared_ptr: libduckdb_sys::duckdb_prepared_statement = ptr::null_mut();
    let prep_state = unsafe {
        libduckdb_sys::duckdb_prepare_extracted_statement(
            raw.as_ptr(),
            extracted_ptr,
            0,
            &mut prepared_ptr,
        )
    };
    let prepared = PreparedGuard(prepared_ptr);

    if prep_state != libduckdb_sys::DuckDBSuccess || prepared.0.is_null() {
        let err_msg = unsafe {
            let err_ptr = libduckdb_sys::duckdb_prepare_error(prepared.0);
            if err_ptr.is_null() {
                "Unknown DuckDB prepare error".to_string()
            } else {
                CStr::from_ptr(err_ptr).to_string_lossy().into_owned()
            }
        };
        return Err(err_msg);
    }

    let c_type = unsafe { libduckdb_sys::duckdb_prepared_statement_type(prepared.0) };
    let is_safe_pragma = is_verified_pragma
        && (c_type == libduckdb_sys::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_PRAGMA
            || c_type == libduckdb_sys::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_SELECT);
    if !c_stmt_type_is_strictly_readonly(c_type) && !is_safe_pragma {
        return Err(
            "PERMISSION_DENIED: Non-read-only SQL statement rejected by native parser".to_string(),
        );
    }

    Ok(VerifiedPreparedStmt { raw, prepared })
}

struct ParsedSafePragma {
    name: String,
    target_arg: Option<String>,
}

/// Strictly parse a read-only metadata PRAGMA syntactically BEFORE calling DuckDB's binder.
/// Accepts ONLY:
/// - Bare whitelisted PRAGMA (`PRAGMA version`, `PRAGMA show_tables`, etc.), OR
/// - Single-argument whitelisted PRAGMA whose parenthesized argument is strictly ONE
///   syntactically valid single-quoted SQL string literal (no `||`, no comma, no second literal)
///   or ONE plain identifier, returning the unquoted target name for pre-bind dependency verification.
fn parse_strict_safe_pragma(sql: &str, cls: &SqlClassification) -> Option<ParsedSafePragma> {
    if cls.statements.first() != Some(&StatementKind::Query) || sql.contains('=') {
        return None;
    }
    let toks = leading_keywords(sql, 6);
    if toks.first().map(|s| s.as_str()) != Some("PRAGMA") {
        return None;
    }
    let name = toks.get(1)?.clone();
    match toks.len() {
        2 => Some(ParsedSafePragma {
            name,
            target_arg: None,
        }),
        3 if toks[2] == ";" => Some(ParsedSafePragma {
            name,
            target_arg: None,
        }),
        _ => {
            if toks.get(2).map(|s| s.as_str()) != Some("(") {
                return None;
            }
            let open = sql.find('(')?;
            let close = sql.rfind(')')?;
            if close <= open {
                return None;
            }
            let tail = sql[close + 1..].trim().trim_end_matches(';').trim();
            if !tail.is_empty() {
                return None;
            }
            let inner = sql[open + 1..close].trim();
            if let Some(unquoted) = parse_single_sql_string_literal(inner) {
                Some(ParsedSafePragma {
                    name,
                    target_arg: Some(unquoted),
                })
            } else if is_plain_sql_identifier(inner) {
                Some(ParsedSafePragma {
                    name,
                    target_arg: Some(inner.to_string()),
                })
            } else {
                None
            }
        }
    }
}

/// Parses strictly a SINGLE SQL single-quoted string literal (`'...'` with `''` as the only
/// internal quote escape) and returns its unescaped text iff NOTHING follows the closing quote.
fn parse_single_sql_string_literal(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    if bytes.len() < 2 || bytes[0] != b'\'' {
        return None;
    }
    let mut out = String::with_capacity(s.len().saturating_sub(2));
    let mut i = 1usize;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                out.push('\'');
                i += 2;
                continue;
            }
            // Closing quote MUST be the exact final byte of `s`!
            return if i + 1 == bytes.len() {
                Some(out)
            } else {
                None
            };
        }
        let ch = s[i..].chars().next()?;
        out.push(ch);
        i += ch.len_utf8();
    }
    None
}

/// Split an object name (`v`, `main.v`, `memory.main."my.v"`, ` v_ws `) into `(catalog, schema, table)`,
/// matching DuckDB 2.0.1's `QualifiedName::TryParse` / `TryParseComponents` (`src/parser/qualified_name.cpp`)
/// verbatim:
/// - NEVER trims whitespace around or inside unquoted/quoted components (preserving exact DuckDB identity);
/// - Quoted components (`"..."`) unescape `""` -> `"` and MUST be followed by `.` or EOF;
/// - Unquoted components preserve every byte verbatim until `.` or EOF and reject embedded `"`;
/// - Empty components (`.v`, `a..b`), trailing dot (`v.`), empty input, or >3 components fail closed.
fn parse_qualified_object_name(raw_name: &str) -> Result<(String, String, String), String> {
    if raw_name.is_empty() {
        return Err("PERMISSION_DENIED: Empty target object name in metadata query".to_string());
    }
    let bytes = raw_name.as_bytes();
    let len = bytes.len();
    let mut parts: Vec<String> = Vec::new();
    let mut i = 0usize;

    while i < len {
        if bytes[i] == b'"' {
            i += 1;
            let mut part = String::new();
            let mut closed = false;
            while i < len {
                if bytes[i] == b'"' {
                    if i + 1 < len && bytes[i + 1] == b'"' {
                        part.push('"');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    let ch = raw_name[i..].chars().next().ok_or_else(|| {
                        "PERMISSION_DENIED: Invalid UTF-8 in target object name".to_string()
                    })?;
                    part.push(ch);
                    i += ch.len_utf8();
                }
            }
            if !closed || part.is_empty() {
                return Err(format!(
                    "PERMISSION_DENIED: Malformed quoted object name '{raw_name}'"
                ));
            }
            if i < len && bytes[i] != b'.' {
                return Err(format!(
                    "PERMISSION_DENIED: Unexpected character after quoted identifier in '{raw_name}'"
                ));
            }
            parts.push(part);
        } else {
            let start = i;
            while i < len && bytes[i] != b'.' {
                if bytes[i] == b'"' {
                    return Err(format!(
                        "PERMISSION_DENIED: Unexpected quote inside unquoted object name '{raw_name}'"
                    ));
                }
                i += 1;
            }
            let part = &raw_name[start..i];
            if part.is_empty() {
                return Err(format!(
                    "PERMISSION_DENIED: Malformed empty component in object name '{raw_name}'"
                ));
            }
            parts.push(part.to_string());
        }

        if i < len {
            // Must be '.' here
            i += 1;
            if i == len {
                return Err(format!(
                    "PERMISSION_DENIED: Trailing dot in target object name '{raw_name}'"
                ));
            }
        }
    }

    match parts.len() {
        1 => Ok((String::new(), String::new(), parts.remove(0))),
        2 => {
            let sch = parts.remove(0);
            let tbl = parts.remove(0);
            Ok((String::new(), sch, tbl))
        }
        3 => {
            let cat = parts.remove(0);
            let sch = parts.remove(0);
            let tbl = parts.remove(0);
            Ok((cat, sch, tbl))
        }
        _ => Err(format!(
            "PERMISSION_DENIED: Invalid qualified object name '{raw_name}'"
        )),
    }
}

fn is_plain_sql_identifier(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.')
}

/// Strip leading `EXPLAIN` and optional parenthesized option list `EXPLAIN (FORMAT JSON, ...)`
/// (respecting comments) to return the inner SQL statement for pre-bind AST verification.
fn extract_explain_inner_sql(sql: &str) -> Option<&str> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;

    let skip_ws_comments = |mut pos: usize| -> usize {
        while pos < len {
            while pos < len && bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if pos + 1 < len && bytes[pos] == b'-' && bytes[pos + 1] == b'-' {
                pos += 2;
                while pos < len && bytes[pos] != b'\n' {
                    pos += 1;
                }
                continue;
            }
            if pos + 1 < len && bytes[pos] == b'/' && bytes[pos + 1] == b'*' {
                pos += 2;
                let mut depth = 1usize;
                while pos < len && depth > 0 {
                    if pos + 1 < len && bytes[pos] == b'/' && bytes[pos + 1] == b'*' {
                        depth += 1;
                        pos += 2;
                    } else if pos + 1 < len && bytes[pos] == b'*' && bytes[pos + 1] == b'/' {
                        depth -= 1;
                        pos += 2;
                    } else {
                        pos += 1;
                    }
                }
                continue;
            }
            break;
        }
        pos
    };

    i = skip_ws_comments(i);
    let start = i;
    while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    if !sql[start..i].eq_ignore_ascii_case("EXPLAIN") {
        return None;
    }
    i = skip_ws_comments(i);

    // Optional `EXPLAIN (...)` option list
    if i < len && bytes[i] == b'(' {
        let mut depth = 0usize;
        while i < len {
            match bytes[i] {
                b'\'' => {
                    i += 1;
                    while i < len {
                        if bytes[i] == b'\'' {
                            if i + 1 < len && bytes[i + 1] == b'\'' {
                                i += 2;
                            } else {
                                i += 1;
                                break;
                            }
                        } else {
                            i += 1;
                        }
                    }
                }
                b'(' => {
                    depth += 1;
                    i += 1;
                }
                b')' => {
                    depth = depth.saturating_sub(1);
                    i += 1;
                    if depth == 0 {
                        break;
                    }
                }
                _ => i += 1,
            }
        }
        if depth != 0 {
            return None;
        }
        i = skip_ws_comments(i);
    }

    let inner = sql[i..].trim();
    if inner.is_empty() {
        None
    } else {
        Some(inner)
    }
}

#[derive(Clone)]
struct ViewEntry {
    database_name: String,
    schema_name: String,
    view_name: String,
    /// `None` if DuckDB's `duckdb_views()` reports NULL SQL -> fail closed if referenced!
    sql: Option<String>,
    is_internal: bool,
}

#[derive(Clone)]
struct MacroEntry {
    function_type: String,
    is_internal: bool,
}

#[derive(Clone)]
struct MacroDef {
    function_type: String,
    macro_definition: String,
}

/// Inspect the SQL AST (via `json_serialize_sql`) AND recursively expand ALL referenced
/// views (both user AND built-in `internal` views from `duckdb_views()`, closing the
/// `duckdb_logs` internal-view gap) and macros (`duckdb_functions()`) on `raw` inside the
/// current frozen snapshot. Fails closed on any forbidden side-effecting function,
/// disallowed table function, NULL view definition, unparseable AST, or excessive depth.
fn verify_ast_no_side_effects(
    raw: &RawConn,
    sql: &str,
    snap: &ReadOnlySnapshotCache,
) -> Result<(), String> {
    let mut visited_views: HashSet<(String, String, String)> = HashSet::new();
    let mut visited_macros: HashSet<String> = HashSet::new();

    inspect_select_sql_recursive(
        raw,
        sql,
        snap,
        &mut visited_views,
        &mut visited_macros,
        0,
    )
}

/// Authorize a target object referenced by `PRAGMA table_info('target')` / `PRAGMA storage_info('target')`
/// BEFORE DuckDB's binder or metadata `FORCE_REBIND` runs (`pragma_table_info.cpp:251-287`).
fn verify_target_object_no_side_effects(
    raw: &RawConn,
    raw_target: &str,
    snap: &ReadOnlySnapshotCache,
) -> Result<(), String> {
    let (cat, sch, tbl) = parse_qualified_object_name(raw_target)?;
    let mut visited_views: HashSet<(String, String, String)> = HashSet::new();
    let mut visited_macros: HashSet<String> = HashSet::new();

    verify_referenced_views_recursive(
        raw,
        &[(cat, sch, tbl)],
        snap,
        &mut visited_views,
        &mut visited_macros,
        0,
    )
}

/// Authorize EVERY non-internal user view in the current frozen snapshot BEFORE entering
/// DuckDB's binder (used when column-catalog scans such as `duckdb_columns()`,
/// `information_schema.columns`, `pg_catalog.pg_attribute`, or `PRAGMA show_tables_expanded`
/// may invoke `ViewColumnHelper -> entry.BindView(context)` on cold/unbound user views).
fn verify_all_user_views_no_side_effects(
    raw: &RawConn,
    snap: &ReadOnlySnapshotCache,
) -> Result<(), String> {
    let views = snap.views(raw)?;
    let user_view_refs: Vec<(String, String, String)> = views
        .iter()
        .filter(|v| !v.is_internal)
        .map(|v| {
            (
                v.database_name.clone(),
                v.schema_name.clone(),
                v.view_name.clone(),
            )
        })
        .collect();

    let mut visited_views: HashSet<(String, String, String)> = HashSet::new();
    let mut visited_macros: HashSet<String> = HashSet::new();

    verify_referenced_views_recursive(
        raw,
        &user_view_refs,
        snap,
        &mut visited_views,
        &mut visited_macros,
        0,
    )
}

#[allow(clippy::too_many_arguments)]
fn inspect_select_sql_recursive(
    raw: &RawConn,
    sql: &str,
    snap: &ReadOnlySnapshotCache,
    visited_views: &mut HashSet<(String, String, String)>,
    visited_macros: &mut HashSet<String>,
    depth: usize,
) -> Result<(), String> {
    if depth > MAX_AST_EXPANSION_DEPTH {
        return Err(
            "PERMISSION_DENIED: View/macro nesting depth exceeded read-only verification limit"
                .to_string(),
        );
    }

    let (ast_json, _ast_res) = serialize_sql_ast_budgeted(raw, sql, snap)?;
    let parsed: serde_json::Value = serde_json::from_str(&ast_json).map_err(|e| {
        format!("PERMISSION_DENIED: Failed to parse SQL AST JSON for read-only verification: {e}")
    })?;

    if parsed.get("error").and_then(|v| v.as_bool()).unwrap_or(true) {
        let msg = parsed
            .get("error_message")
            .and_then(|v| v.as_str())
            .unwrap_or("Statement cannot be serialized for side-effect verification");
        return Err(format!(
            "PERMISSION_DENIED: Read-only AST verification failed closed: {msg}"
        ));
    }

    let mut referenced_tables: Vec<(String, String, String)> = Vec::new();
    let mut referenced_fns: Vec<String> = Vec::new();
    let empty_ctes: HashSet<String> = HashSet::new();
    walk_ast_value(
        raw,
        &parsed,
        &empty_ctes,
        snap,
        &mut referenced_tables,
        &mut referenced_fns,
    )?;

    // Drop parsed JSON AST + temporary reservation before recursing into referenced views/macros!
    drop(parsed);
    drop(ast_json);
    drop(_ast_res);

    // Recursively inspect any user-defined scalar or table macros invoked by this query
    if !referenced_fns.is_empty() {
        let macros = snap.macros(raw)?;
        for fn_name in referenced_fns {
            if macros.contains_key(&fn_name) && visited_macros.insert(fn_name.clone()) {
                let defs = snap.get_or_fetch_macro_defs(raw, &fn_name)?;
                for m in defs {
                    let macro_sql = if m.function_type.eq_ignore_ascii_case("table_macro") {
                        m.macro_definition.clone()
                    } else {
                        format!("SELECT {}", m.macro_definition)
                    };
                    inspect_select_sql_recursive(
                        raw,
                        &macro_sql,
                        snap,
                        visited_views,
                        visited_macros,
                        depth + 1,
                    )?;
                }
            }
        }
    }

    // Recursively inspect every referenced view (both user AND internal views!) in the SAME snapshot
    if !referenced_tables.is_empty() {
        verify_referenced_views_recursive(
            raw,
            &referenced_tables,
            snap,
            visited_views,
            visited_macros,
            depth,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn verify_referenced_views_recursive(
    raw: &RawConn,
    referenced_tables: &[(String, String, String)],
    snap: &ReadOnlySnapshotCache,
    visited_views: &mut HashSet<(String, String, String)>,
    visited_macros: &mut HashSet<String>,
    depth: usize,
) -> Result<(), String> {
    if referenced_tables.is_empty() {
        return Ok(());
    }
    let views = snap.views(raw)?;
    for (cat, sch, tbl) in referenced_tables {
        let tbl_lc = tbl.to_ascii_lowercase();
        let sch_lc = sch.to_ascii_lowercase();
        let cat_lc = cat.to_ascii_lowercase();

        for v in views {
            if v.view_name.to_ascii_lowercase() != tbl_lc {
                continue;
            }
            // Match DuckDB's exact 1-part / 2-part / 3-part name resolution rules
            // (`qualified_name.hpp:78-89`, `bind_basetableref.cpp:181-186`, `pragma_table_info.cpp:170-181`):
            // - 1-part (`cat=="" && sch==""`): match any catalog/schema with this view name.
            // - 2-part (`cat=="" && !sch.is_empty()`): single qualifier in DuckDB can resolve to
            //   EITHER a schema (`v.schema_name == sch_lc`) OR a catalog shorthand (`v.database_name == sch_lc`,
            //   e.g. `system.duckdb_logs` -> `system.main.duckdb_logs` or `memory.v_outer_seq`!).
            // - 3-part (`!cat.is_empty() && !sch.is_empty()`): match both catalog and schema.
            if !cat_lc.is_empty() {
                if v.database_name.to_ascii_lowercase() != cat_lc {
                    continue;
                }
                if !sch_lc.is_empty() && v.schema_name.to_ascii_lowercase() != sch_lc {
                    continue;
                }
            } else if !sch_lc.is_empty() {
                let matches_schema = v.schema_name.to_ascii_lowercase() == sch_lc;
                let matches_catalog = v.database_name.to_ascii_lowercase() == sch_lc;
                if !matches_schema && !matches_catalog {
                    continue;
                }
            }
            let key = (
                v.database_name.to_ascii_lowercase(),
                v.schema_name.to_ascii_lowercase(),
                v.view_name.to_ascii_lowercase(),
            );
            if visited_views.insert(key) {
                let view_sql_opt = snap.get_or_fetch_view_sql(raw, v)?;
                let view_sql = view_sql_opt.as_deref().ok_or_else(|| {
                    format!(
                        "PERMISSION_DENIED: Referenced view '{}.{}.{}' has no verifiable SQL definition",
                        v.database_name, v.schema_name, v.view_name
                    )
                })?;
                let body = extract_view_select_body(view_sql).ok_or_else(|| {
                    format!(
                        "PERMISSION_DENIED: Cannot extract SELECT body of referenced view '{}'",
                        v.view_name
                    )
                })?;
                inspect_select_sql_recursive(
                    raw,
                    body,
                    snap,
                    visited_views,
                    visited_macros,
                    depth + 1,
                )?;
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn walk_ast_value(
    raw: &RawConn,
    val: &serde_json::Value,
    active_ctes: &HashSet<String>,
    snap: &ReadOnlySnapshotCache,
    referenced_tables: &mut Vec<(String, String, String)>,
    referenced_fns: &mut Vec<String>,
) -> Result<(), String> {
    match val {
        serde_json::Value::Array(arr) => {
            for item in arr {
                walk_ast_value(
                    raw,
                    item,
                    active_ctes,
                    snap,
                    referenced_tables,
                    referenced_fns,
                )?;
            }
        }
        serde_json::Value::Object(map) => {
            if map.get("type").and_then(|v| v.as_str()) == Some("TABLE_FUNCTION") {
                verify_table_function_node(raw, map, snap, referenced_tables, referenced_fns)?;
            }

            // Check function calls (scalar, aggregate, window, table functions)
            if map.get("class").and_then(|v| v.as_str()) == Some("FUNCTION") {
                if let Some(fn_name) = map.get("function_name").and_then(|v| v.as_str()) {
                    let lc = fn_name.to_ascii_lowercase();
                    let forbidden_fns = snap.forbidden_fns(raw)?;
                    if forbidden_fns.contains(&lc) {
                        return Err(format!(
                            "PERMISSION_DENIED: Function '{fn_name}' has side effects and is not permitted in read-only / non-admin mode"
                        ));
                    }
                    referenced_fns.push(lc);
                }
            }

            // Collect referenced base tables / views (excluding CTEs in current scope)
            if map.get("type").and_then(|v| v.as_str()) == Some("BASE_TABLE") {
                if let Some(tname) = map.get("table_name").and_then(|v| v.as_str()) {
                    if !tname.is_empty() {
                        let cat = map
                            .get("catalog_name")
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        let sch = map
                            .get("schema_name")
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        let is_unqualified_cte = cat.is_empty()
                            && sch.is_empty()
                            && active_ctes.contains(&tname.to_ascii_lowercase());
                        if !is_unqualified_cte {
                            referenced_tables.push((
                                cat.to_string(),
                                sch.to_string(),
                                tname.to_string(),
                            ));
                        }
                    }
                }
            }

            let mut next_ctes_owned: Option<HashSet<String>> = None;
            if let Some(cte_entries) = map
                .get("cte_map")
                .and_then(|m| m.get("map"))
                .and_then(|a| a.as_array())
            {
                if !cte_entries.is_empty() {
                    let mut extended = active_ctes.clone();
                    for entry in cte_entries {
                        walk_ast_value(
                            raw,
                            entry,
                            &extended,
                            snap,
                            referenced_tables,
                            referenced_fns,
                        )?;
                        if let Some(key) = entry.get("key").and_then(|v| v.as_str()) {
                            extended.insert(key.to_ascii_lowercase());
                        }
                    }
                    next_ctes_owned = Some(extended);
                }
            }
            let child_ctes = next_ctes_owned.as_ref().unwrap_or(active_ctes);

            for (k, v) in map {
                if k == "cte_map" {
                    continue;
                }
                walk_ast_value(
                    raw,
                    v,
                    child_ctes,
                    snap,
                    referenced_tables,
                    referenced_fns,
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Strictly authorize a `TABLE_FUNCTION` AST node BEFORE DuckDB's binder is invoked.
fn verify_table_function_node(
    raw: &RawConn,
    tf_map: &serde_json::Map<String, serde_json::Value>,
    snap: &ReadOnlySnapshotCache,
    referenced_tables: &mut Vec<(String, String, String)>,
    referenced_fns: &mut Vec<String>,
) -> Result<(), String> {
    let func_obj = tf_map
        .get("function")
        .and_then(|v| v.as_object())
        .ok_or_else(|| {
            "PERMISSION_DENIED: Malformed TABLE_FUNCTION AST node rejected fail-closed".to_string()
        })?;
    let fn_name = func_obj
        .get("function_name")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            "PERMISSION_DENIED: Unnamed TABLE_FUNCTION rejected fail-closed".to_string()
        })?;
    let lc = fn_name.to_ascii_lowercase();

    let is_allowlisted = SAFE_READONLY_TABLE_FUNCTIONS.contains(&lc.as_str());
    let is_registered_user_table_macro = if is_allowlisted {
        false
    } else {
        snap.macros(raw)?.get(&lc).map_or(false, |entries| {
            entries
                .iter()
                .any(|m| !m.is_internal && m.function_type.eq_ignore_ascii_case("table_macro"))
        })
    };

    if !is_allowlisted && !is_registered_user_table_macro {
        return Err(format!(
            "PERMISSION_DENIED: Table function '{fn_name}' is not permitted in read-only / non-admin mode"
        ));
    }

    // Disallow unknown catalog/schema overrides on built-in table functions
    let schema = func_obj
        .get("schema")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let catalog = func_obj
        .get("catalog")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if !catalog.is_empty()
        && !catalog.eq_ignore_ascii_case("system")
        && !catalog.eq_ignore_ascii_case("memory")
    {
        return Err(format!(
            "PERMISSION_DENIED: Cross-catalog table function '{catalog}.{schema}.{fn_name}' is not permitted in read-only / non-admin mode"
        ));
    }
    if !schema.is_empty()
        && !schema.eq_ignore_ascii_case("main")
        && !schema.eq_ignore_ascii_case("pg_catalog")
        && !schema.eq_ignore_ascii_case("information_schema")
    {
        return Err(format!(
            "PERMISSION_DENIED: Non-main schema table function '{schema}.{fn_name}' is not permitted in read-only / non-admin mode"
        ));
    }

    if is_registered_user_table_macro {
        referenced_fns.push(lc.clone());
    }

    // Strictly validate function serialization shape (`arguments` or legacy `children`, fail closed on missing/malformed!)
    let args = extract_strict_function_args(func_obj, fn_name)?;

    // Strictly verify EVERY argument of this `TABLE_FUNCTION` is a pure constant expression
    // (no scalar function evaluation, no subquery, no runtime parameter `?`/`$1`).
    for arg in args {
        let expr = arg
            .get("expression")
            .or_else(|| Some(arg))
            .ok_or_else(|| {
                "PERMISSION_DENIED: Missing TABLE_FUNCTION argument expression".to_string()
            })?;
        verify_pure_constant_table_arg(expr, fn_name, 0)?;
    }

    // P0-01: `pragma_table_info('target')` / `pragma_storage_info('target')` call `FORCE_REBIND`
    // on target views during result fetch (`pragma_table_info.cpp:251-287`). Extract the target
    // object name and add it to `referenced_tables` so its view definition is recursively authorized
    // BEFORE DuckDB's binder is entered!
    if matches!(lc.as_str(), "pragma_table_info" | "pragma_storage_info") {
        if args.len() != 1 {
            return Err(format!(
                "PERMISSION_DENIED: Table function '{fn_name}' requires exactly one constant string target argument"
            ));
        }
        let expr = args[0].get("expression").unwrap_or(&args[0]);
        let target_str = extract_constant_string_literal(expr).ok_or_else(|| {
            format!(
                "PERMISSION_DENIED: Table function '{fn_name}' target must be a constant string literal"
            )
        })?;
        let qualified = parse_qualified_object_name(&target_str)?;
        referenced_tables.push(qualified);
    } else if matches!(lc.as_str(), "duckdb_columns" | "pragma_show_tables_expanded") {
        // P0-01: `duckdb_columns()` (and views wrapping it such as `information_schema.columns`,
        // `duckdb_columns`, `pg_catalog.pg_attribute`) invokes `ViewColumnHelper -> entry.BindView(context)`
        // on cold/unbound user views (`duckdb_columns.cpp:183-198,245-253`). Register EVERY
        // non-internal view in the frozen snapshot for pre-bind recursive authorization!
        let views = snap.views(raw)?;
        for v in views {
            if !v.is_internal {
                referenced_tables.push((
                    v.database_name.clone(),
                    v.schema_name.clone(),
                    v.view_name.clone(),
                ));
            }
        }
    }

    Ok(())
}

/// Strictly extract a function AST node's argument array supporting DuckDB's modern `"arguments"`
/// shape AND legacy `"children"` storage-compatibility shape.
/// Fails closed if BOTH keys are present, NEITHER key is present, or the value is not a JSON array!
fn extract_strict_function_args<'a>(
    func_obj: &'a serde_json::Map<String, serde_json::Value>,
    fn_name: &str,
) -> Result<&'a [serde_json::Value], String> {
    let has_arguments = func_obj.contains_key("arguments");
    let has_children = func_obj.contains_key("children");
    match (has_arguments, has_children) {
        (true, true) => Err(format!(
            "PERMISSION_DENIED: Ambiguous function AST for '{fn_name}' containing both arguments and children"
        )),
        (false, false) => Err(format!(
            "PERMISSION_DENIED: Malformed function AST for '{fn_name}' missing arguments/children array"
        )),
        (true, false) => func_obj
            .get("arguments")
            .and_then(|v| v.as_array())
            .map(|v| v.as_slice())
            .ok_or_else(|| {
                format!(
                    "PERMISSION_DENIED: Malformed non-array 'arguments' in function AST for '{fn_name}'"
                )
            }),
        (false, true) => func_obj
            .get("children")
            .and_then(|v| v.as_array())
            .map(|v| v.as_slice())
            .ok_or_else(|| {
                format!(
                    "PERMISSION_DENIED: Malformed non-array 'children' in function AST for '{fn_name}'"
                )
            }),
    }
}

/// Extract the string text from a `VALUE_CONSTANT` AST node (`literal.kind == "STRING"` or legacy `value.type == VARCHAR`).
fn extract_constant_string_literal(expr: &serde_json::Value) -> Option<String> {
    let obj = expr.as_object()?;
    if obj.get("class").and_then(|v| v.as_str()) != Some("CONSTANT")
        || obj.get("type").and_then(|v| v.as_str()) != Some("VALUE_CONSTANT")
    {
        return None;
    }
    if let Some(lit) = obj.get("literal").and_then(|v| v.as_object()) {
        if lit.get("kind").and_then(|v| v.as_str()) == Some("STRING") {
            return lit.get("text").and_then(|v| v.as_str()).map(|s| s.to_string());
        }
    }
    // Legacy storage compatibility shape: {"value": {"type": {"id": "VARCHAR"}, "is_null": false, "value": "..."}}
    if let Some(val_obj) = obj.get("value").and_then(|v| v.as_object()) {
        let is_varchar = val_obj
            .get("type")
            .and_then(|t| t.get("id"))
            .and_then(|v| v.as_str())
            == Some("VARCHAR");
        if is_varchar && !val_obj.get("is_null").and_then(|v| v.as_bool()).unwrap_or(true) {
            if let Some(s) = val_obj.get("value").and_then(|v| v.as_str()) {
                return Some(s.to_string());
            }
        }
    }
    None
}

/// Recursively verify that a `TABLE_FUNCTION` argument expression contains ONLY pure constants,
/// named-argument assignments (`name = const`), `CAST(const AS type)`, or pure container
/// constructors (`list_value`, `struct_pack`, `row`, `map`, unary `-`/`+`) — NEVER arbitrary
/// scalar function calls, subqueries, column references, or runtime parameters!
fn verify_pure_constant_table_arg(
    expr: &serde_json::Value,
    tf_name: &str,
    depth: usize,
) -> Result<(), String> {
    if depth > 16 {
        return Err(format!(
            "PERMISSION_DENIED: Table function '{tf_name}' argument nesting exceeded limit"
        ));
    }
    let obj = expr.as_object().ok_or_else(|| {
        format!("PERMISSION_DENIED: Non-object argument in table function '{tf_name}'")
    })?;
    let expr_type = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
    let expr_class = obj.get("class").and_then(|v| v.as_str()).unwrap_or("");

    match (expr_class, expr_type) {
        ("CONSTANT", "VALUE_CONSTANT") => Ok(()),
        // Named parameter syntax `key = value` (e.g. `union_by_name = true`)
        ("COMPARISON", "COMPARE_EQUAL") => {
            let lhs_ok = obj
                .get("left")
                .and_then(|v| v.get("type"))
                .and_then(|v| v.as_str())
                == Some("COLUMN_REF");
            if !lhs_ok {
                return Err(format!(
                    "PERMISSION_DENIED: Non-constant comparison in table function '{tf_name}' argument"
                ));
            }
            let rhs = obj.get("right").ok_or_else(|| {
                format!("PERMISSION_DENIED: Missing RHS in named argument of table function '{tf_name}'")
            })?;
            verify_pure_constant_table_arg(rhs, tf_name, depth + 1)
        }
        // `CAST(literal AS type)`
        ("CAST", "OPERATOR_CAST") => {
            let child = obj.get("child").ok_or_else(|| {
                format!("PERMISSION_DENIED: Missing child in CAST argument of table function '{tf_name}'")
            })?;
            verify_pure_constant_table_arg(child, tf_name, depth + 1)
        }
        // Pure container / unary sign constructors (`['a', 'b']`, `{'k': 1}`, `-5`)
        ("FUNCTION", "FUNCTION") => {
            let fn_name = obj
                .get("function_name")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            if !SAFE_TABLE_FUNC_CONST_CONSTRUCTORS.contains(&fn_name.as_str()) {
                return Err(format!(
                    "PERMISSION_DENIED: Function '{fn_name}' is not permitted inside table function '{tf_name}' arguments in read-only / non-admin mode"
                ));
            }
            let args = extract_strict_function_args(obj, &fn_name)?;
            for a in args {
                let sub = a.get("expression").unwrap_or(a);
                verify_pure_constant_table_arg(sub, tf_name, depth + 1)?;
            }
            Ok(())
        }
        _ => Err(format!(
            "PERMISSION_DENIED: Dynamic/non-constant expression ({expr_class}/{expr_type}) is not permitted inside table function '{tf_name}' arguments in read-only / non-admin mode"
        )),
    }
}

/// Extract the `SELECT ...` body after `CREATE [OR REPLACE] [TEMP] VIEW <name> [(cols)] AS`.
fn extract_view_select_body(ddl: &str) -> Option<&str> {
    let bytes = ddl.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    let mut seen_view = false;

    while i < len {
        match bytes[i] {
            b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
                i += 2;
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < len && bytes[i + 1] == b'*' => {
                i += 2;
                let mut depth = 1usize;
                while i < len && depth > 0 {
                    if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if i + 1 < len && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
            }
            b'\'' => {
                i += 1;
                while i < len {
                    if bytes[i] == b'\'' {
                        if i + 1 < len && bytes[i + 1] == b'\'' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'"' => {
                i += 1;
                while i < len {
                    if bytes[i] == b'"' {
                        if i + 1 < len && bytes[i + 1] == b'"' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'(' => {
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                if paren_depth == 0 {
                    let tok = &ddl[start..i];
                    if !seen_view && tok.eq_ignore_ascii_case("VIEW") {
                        seen_view = true;
                    } else if seen_view && tok.eq_ignore_ascii_case("AS") {
                        let rest = ddl[i..].trim().trim_end_matches(';').trim();
                        if !rest.is_empty() {
                            return Some(rest);
                        }
                    }
                }
            }
            _ => i += 1,
        }
    }
    None
}

/// Page size used ONLY when a catalog exceeds `CATALOG_SINGLE_FETCH_THRESHOLD` rows.
/// Below that threshold, a single 16-byte scalar `(COUNT, SUM(strlen))` pre-check admits the full
/// lightweight metadata projection (NO `sql` or `macro_definition` columns!) in ONE query so
/// normal catalogs (~550 views) validate in ~1ms while huge catalogs stay paged & bounded (FA-P1-04).
const CATALOG_SINGLE_FETCH_THRESHOLD: usize = 1024;
const CATALOG_META_PAGE_SIZE: usize = 512;

fn serialize_sql_ast_budgeted(
    raw: &RawConn,
    sql: &str,
    snap: &ReadOnlySnapshotCache,
) -> Result<(String, MemoryReservation), String> {
    let params = [DuckValue::Text(sql.to_string())];
    // Step 1: 8-byte scalar integer size pre-check BEFORE exporting AST VARCHAR to Arrow!
    let ast_len_i64 = query_optional_scalar_i64_raw(
        raw,
        "SELECT COALESCE(CAST(strlen(CAST(json_serialize_sql(?) AS VARCHAR)) AS BIGINT), -1)",
        &params,
    )?
    .ok_or_else(|| "json_serialize_sql returned no rows".to_string())?;
    if ast_len_i64 < 0 {
        return Err("json_serialize_sql returned NULL".to_string());
    }
    let ast_len = ast_len_i64 as usize;
    // Reserve Arrow export (1x) + Rust String (1x) + conservative serde_json DOM expansion (3x)
    // BEFORE DuckDB exports the JSON string into Arrow/Rust memory!
    let peak_res = snap.try_temp_reserve(ast_len.saturating_mul(5).saturating_add(256))?;

    #[cfg(test)]
    snap.ast_exports.fetch_add(1, Ordering::AcqRel);

    let rows = query_string_rows_raw(
        raw,
        "SELECT CAST(json_serialize_sql(?) AS VARCHAR)",
        &params,
    )?;
    let ast_str = rows
        .into_iter()
        .next()
        .and_then(|mut r| r.pop())
        .flatten()
        .ok_or_else(|| "json_serialize_sql returned no rows".to_string())?;
    Ok((ast_str, peak_res))
}

fn load_forbidden_side_effect_functions_budgeted(
    raw: &RawConn,
    snap: &ReadOnlySnapshotCache,
) -> Result<HashSet<String>, String> {
    let mut set: HashSet<String> = ALWAYS_FORBIDDEN_FUNCTIONS
        .iter()
        .map(|s| s.to_string())
        .collect();
    let allowlist: HashSet<&str> = SAFE_VOLATILE_READONLY_FUNCTIONS.iter().copied().collect();

    // Step 1: Single 16-byte scalar pre-check BEFORE exporting any string bytes to Arrow!
    let (total_cnt, total_bytes_i64) = query_i64_pair_raw(
        raw,
        "SELECT CAST(COUNT(*) AS BIGINT), \
                CAST(COALESCE(SUM(COALESCE(strlen(fn_name), 0) + 32), 0) AS BIGINT) \
         FROM ( \
             SELECT DISTINCT lower(function_name) AS fn_name \
             FROM duckdb_functions() \
             WHERE has_side_effects = true \
         )",
        &[],
    )?;
    if total_cnt <= 0 {
        return Ok(set);
    }
    if (total_cnt as usize) <= CATALOG_SINGLE_FETCH_THRESHOLD {
        let total_bytes = (total_bytes_i64.max(0) as usize).max(64);
        let _temp = snap.try_temp_reserve(total_bytes.saturating_mul(2).max(256))?;
        snap.reserve_bytes(total_bytes)?;
        let rows = query_string_rows_raw(
            raw,
            "SELECT DISTINCT lower(function_name) \
             FROM duckdb_functions() \
             WHERE has_side_effects = true",
            &[],
        )?;
        for mut row in rows {
            if let Some(val_str) = row.pop().flatten() {
                if !allowlist.contains(val_str.as_str()) {
                    set.insert(val_str);
                }
            }
        }
        return Ok(set);
    }

    let mut offset = 0usize;
    loop {
        let size_sql = format!(
            "SELECT CAST(COUNT(*) AS BIGINT), \
                    CAST(COALESCE(SUM(COALESCE(strlen(fn_name), 0) + 32), 0) AS BIGINT) \
             FROM ( \
                 SELECT DISTINCT lower(function_name) AS fn_name \
                 FROM duckdb_functions() \
                 WHERE has_side_effects = true \
                 ORDER BY fn_name \
                 LIMIT {CATALOG_META_PAGE_SIZE} OFFSET {offset} \
             )"
        );
        let (cnt, bytes_i64) = query_i64_pair_raw(raw, &size_sql, &[])?;
        if cnt <= 0 {
            break;
        }
        let page_bytes = (bytes_i64.max(0) as usize).max(64);
        let _page_temp = snap.try_temp_reserve(page_bytes.saturating_mul(2).max(256))?;
        snap.reserve_bytes(page_bytes)?;

        let fetch_sql = format!(
            "SELECT DISTINCT lower(function_name) AS fn_name \
             FROM duckdb_functions() \
             WHERE has_side_effects = true \
             ORDER BY fn_name \
             LIMIT {CATALOG_META_PAGE_SIZE} OFFSET {offset}"
        );
        let rows = query_string_rows_raw(raw, &fetch_sql, &[])?;
        for mut row in rows {
            if let Some(val_str) = row.pop().flatten() {
                if !allowlist.contains(val_str.as_str()) {
                    set.insert(val_str);
                }
            }
        }
        if (cnt as usize) < CATALOG_META_PAGE_SIZE {
            break;
        }
        offset = offset.saturating_add(CATALOG_META_PAGE_SIZE);
    }
    Ok(set)
}

/// Load ONLY lightweight view metadata (`database_name, schema_name, view_name, internal` — NO `sql`!)
/// from `duckdb_views()`, pre-reserving exact `strlen` bytes BEFORE Arrow export (closes FA-P1-04).
/// Individual `sql` texts are loaded on demand via `ReadOnlySnapshotCache::get_or_fetch_view_sql`
/// only for referenced views!
fn load_all_views_budgeted(
    raw: &RawConn,
    snap: &ReadOnlySnapshotCache,
) -> Result<Vec<ViewEntry>, String> {
    let mut out = Vec::new();
    let (total_cnt, total_bytes_i64) = query_i64_pair_raw(
        raw,
        "SELECT CAST(COUNT(*) AS BIGINT), \
                CAST(COALESCE(SUM(COALESCE(strlen(database_name), 0) + COALESCE(strlen(schema_name), 0) + COALESCE(strlen(view_name), 0) + 96), 0) AS BIGINT) \
         FROM duckdb_views()",
        &[],
    )?;
    if total_cnt <= 0 {
        return Ok(out);
    }
    let push_rows = |rows: Vec<Vec<Option<String>>>, dest: &mut Vec<ViewEntry>| {
        for row in rows {
            if row.len() < 4 {
                continue;
            }
            let (Some(database_name), Some(schema_name), Some(view_name)) =
                (row[0].clone(), row[1].clone(), row[2].clone())
            else {
                continue;
            };
            let is_internal = row[3]
                .as_deref()
                .map(|s| s.eq_ignore_ascii_case("true"))
                .unwrap_or(false);
            dest.push(ViewEntry {
                database_name,
                schema_name,
                view_name,
                sql: None,
                is_internal,
            });
        }
    };
    if (total_cnt as usize) <= CATALOG_SINGLE_FETCH_THRESHOLD {
        let total_bytes = (total_bytes_i64.max(0) as usize).max(64);
        let _temp = snap.try_temp_reserve(total_bytes.saturating_mul(2).max(256))?;
        snap.reserve_bytes(total_bytes)?;
        let rows = query_string_rows_raw(
            raw,
            "SELECT database_name, schema_name, view_name, CAST(internal AS VARCHAR) FROM duckdb_views()",
            &[],
        )?;
        push_rows(rows, &mut out);
        return Ok(out);
    }

    let mut offset = 0usize;
    loop {
        let size_sql = format!(
            "SELECT CAST(COUNT(*) AS BIGINT), \
                    CAST(COALESCE(SUM(COALESCE(strlen(database_name), 0) + COALESCE(strlen(schema_name), 0) + COALESCE(strlen(view_name), 0) + 96), 0) AS BIGINT) \
             FROM ( \
                 SELECT database_name, schema_name, view_name \
                 FROM duckdb_views() \
                 ORDER BY database_name, schema_name, view_name \
                 LIMIT {CATALOG_META_PAGE_SIZE} OFFSET {offset} \
             )"
        );
        let (cnt, bytes_i64) = query_i64_pair_raw(raw, &size_sql, &[])?;
        if cnt <= 0 {
            break;
        }
        let page_bytes = (bytes_i64.max(0) as usize).max(64);
        let _page_temp = snap.try_temp_reserve(page_bytes.saturating_mul(2).max(256))?;
        snap.reserve_bytes(page_bytes)?;

        let fetch_sql = format!(
            "SELECT database_name, schema_name, view_name, CAST(internal AS VARCHAR) \
             FROM duckdb_views() \
             ORDER BY database_name, schema_name, view_name \
             LIMIT {CATALOG_META_PAGE_SIZE} OFFSET {offset}"
        );
        let rows = query_string_rows_raw(raw, &fetch_sql, &[])?;
        push_rows(rows, &mut out);
        if (cnt as usize) < CATALOG_META_PAGE_SIZE {
            break;
        }
        offset = offset.saturating_add(CATALOG_META_PAGE_SIZE);
    }
    Ok(out)
}

/// Load ONLY lightweight macro metadata (`function_name, function_type, internal` — NO `macro_definition`!)
/// from `duckdb_functions()`, pre-reserving exact `strlen` bytes BEFORE Arrow export (closes FA-P1-04).
/// Actual `macro_definition` strings are loaded on demand via
/// `ReadOnlySnapshotCache::get_or_fetch_macro_defs` only for invoked macros!
fn load_all_macros_budgeted(
    raw: &RawConn,
    snap: &ReadOnlySnapshotCache,
) -> Result<HashMap<String, Vec<MacroEntry>>, String> {
    let mut map: HashMap<String, Vec<MacroEntry>> = HashMap::new();
    let (total_cnt, total_bytes_i64) = query_i64_pair_raw(
        raw,
        "SELECT CAST(COUNT(*) AS BIGINT), \
                CAST(COALESCE(SUM(COALESCE(strlen(function_name), 0) + COALESCE(strlen(function_type), 0) + 80), 0) AS BIGINT) \
         FROM duckdb_functions() \
         WHERE macro_definition IS NOT NULL",
        &[],
    )?;
    if total_cnt <= 0 {
        return Ok(map);
    }
    let push_rows = |rows: Vec<Vec<Option<String>>>, dest: &mut HashMap<String, Vec<MacroEntry>>| {
        for row in rows {
            if row.len() < 3 {
                continue;
            }
            let (Some(name), Some(function_type)) = (row[0].clone(), row[1].clone()) else {
                continue;
            };
            let is_internal = row[2]
                .as_deref()
                .map(|s| s.eq_ignore_ascii_case("true"))
                .unwrap_or(true);
            dest.entry(name).or_default().push(MacroEntry {
                function_type,
                is_internal,
            });
        }
    };
    if (total_cnt as usize) <= CATALOG_SINGLE_FETCH_THRESHOLD {
        let total_bytes = (total_bytes_i64.max(0) as usize).max(64);
        let _temp = snap.try_temp_reserve(total_bytes.saturating_mul(2).max(256))?;
        snap.reserve_bytes(total_bytes)?;
        let rows = query_string_rows_raw(
            raw,
            "SELECT lower(function_name), function_type, CAST(internal AS VARCHAR) \
             FROM duckdb_functions() \
             WHERE macro_definition IS NOT NULL",
            &[],
        )?;
        push_rows(rows, &mut map);
        return Ok(map);
    }

    let mut offset = 0usize;
    loop {
        let size_sql = format!(
            "SELECT CAST(COUNT(*) AS BIGINT), \
                    CAST(COALESCE(SUM(COALESCE(strlen(fn_name), 0) + COALESCE(strlen(function_type), 0) + 80), 0) AS BIGINT) \
             FROM ( \
                 SELECT lower(function_name) AS fn_name, function_type \
                 FROM duckdb_functions() \
                 WHERE macro_definition IS NOT NULL \
                 ORDER BY fn_name, function_type \
                 LIMIT {CATALOG_META_PAGE_SIZE} OFFSET {offset} \
             )"
        );
        let (cnt, bytes_i64) = query_i64_pair_raw(raw, &size_sql, &[])?;
        if cnt <= 0 {
            break;
        }
        let page_bytes = (bytes_i64.max(0) as usize).max(64);
        let _page_temp = snap.try_temp_reserve(page_bytes.saturating_mul(2).max(256))?;
        snap.reserve_bytes(page_bytes)?;

        let fetch_sql = format!(
            "SELECT lower(function_name) AS fn_name, function_type, CAST(internal AS VARCHAR) \
             FROM duckdb_functions() \
             WHERE macro_definition IS NOT NULL \
             ORDER BY fn_name, function_type \
             LIMIT {CATALOG_META_PAGE_SIZE} OFFSET {offset}"
        );
        let rows = query_string_rows_raw(raw, &fetch_sql, &[])?;
        push_rows(rows, &mut map);
        if (cnt as usize) < CATALOG_META_PAGE_SIZE {
            break;
        }
        offset = offset.saturating_add(CATALOG_META_PAGE_SIZE);
    }
    Ok(map)
}

/// Execute a 1-row scalar BIGINT query (8 bytes) for pre-export size admission checks (FA-P1-04).
fn query_optional_scalar_i64_raw(
    raw: &RawConn,
    sql: &str,
    params: &[DuckValue],
) -> Result<Option<i64>, String> {
    let c_sql = CString::new(sql).map_err(|e| e.to_string())?;
    let mut prep_ptr: libduckdb_sys::duckdb_prepared_statement = ptr::null_mut();
    let rc = unsafe { libduckdb_sys::duckdb_prepare(raw.as_ptr(), c_sql.as_ptr(), &mut prep_ptr) };
    let prep = PreparedGuard(prep_ptr);
    if rc != libduckdb_sys::DuckDBSuccess || prep.0.is_null() {
        let err = unsafe {
            let p = libduckdb_sys::duckdb_prepare_error(prep.0);
            if p.is_null() {
                "Internal size pre-check prepare failed".to_string()
            } else {
                CStr::from_ptr(p).to_string_lossy().into_owned()
            }
        };
        return Err(err);
    }
    for (i, val) in params.iter().enumerate() {
        bind_duckdb_value(prep.0, (i + 1) as u64, val)?;
    }
    let mut raw_res: libduckdb_sys::duckdb_result = unsafe { std::mem::zeroed() };
    let exec_rc =
        unsafe { libduckdb_sys::duckdb_execute_prepared_streaming(prep.0, &mut raw_res) };
    let mut res_guard = DuckDbResultGuard(raw_res);
    if exec_rc != libduckdb_sys::DuckDBSuccess {
        return Err(result_error_string(&mut res_guard.0)
            .unwrap_or_else(|| "Internal size pre-check query failed".to_string()));
    }
    let stream = VerifiedArrowStream::from_result(raw, res_guard, None)?;
    for batch_res in stream {
        let (batch, _) = batch_res?;
        if batch.num_rows() > 0 && batch.num_columns() > 0 {
            let col = batch.column(0);
            if col.is_null(0) {
                return Ok(None);
            }
            if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                return Ok(Some(arr.value(0)));
            }
            let s = arrow::util::display::array_value_to_string(col.as_ref(), 0)
                .map_err(|e| format!("Size pre-check decode failed: {e}"))?;
            let parsed = s
                .parse::<i64>()
                .map_err(|e| format!("Size pre-check i64 parse failed: {e}"))?;
            return Ok(Some(parsed));
        }
    }
    Ok(None)
}

/// Execute a 1-row `(COUNT, SUM_BYTES)` pair BIGINT query (16 bytes) for pre-export page admission.
fn query_i64_pair_raw(
    raw: &RawConn,
    sql: &str,
    params: &[DuckValue],
) -> Result<(i64, i64), String> {
    let c_sql = CString::new(sql).map_err(|e| e.to_string())?;
    let mut prep_ptr: libduckdb_sys::duckdb_prepared_statement = ptr::null_mut();
    let rc = unsafe { libduckdb_sys::duckdb_prepare(raw.as_ptr(), c_sql.as_ptr(), &mut prep_ptr) };
    let prep = PreparedGuard(prep_ptr);
    if rc != libduckdb_sys::DuckDBSuccess || prep.0.is_null() {
        let err = unsafe {
            let p = libduckdb_sys::duckdb_prepare_error(prep.0);
            if p.is_null() {
                "Internal page pre-check prepare failed".to_string()
            } else {
                CStr::from_ptr(p).to_string_lossy().into_owned()
            }
        };
        return Err(err);
    }
    for (i, val) in params.iter().enumerate() {
        bind_duckdb_value(prep.0, (i + 1) as u64, val)?;
    }
    let mut raw_res: libduckdb_sys::duckdb_result = unsafe { std::mem::zeroed() };
    let exec_rc =
        unsafe { libduckdb_sys::duckdb_execute_prepared_streaming(prep.0, &mut raw_res) };
    let mut res_guard = DuckDbResultGuard(raw_res);
    if exec_rc != libduckdb_sys::DuckDBSuccess {
        return Err(result_error_string(&mut res_guard.0)
            .unwrap_or_else(|| "Internal page pre-check query failed".to_string()));
    }
    let stream = VerifiedArrowStream::from_result(raw, res_guard, None)?;
    for batch_res in stream {
        let (batch, _) = batch_res?;
        if batch.num_rows() > 0 && batch.num_columns() >= 2 {
            let read_col = |idx: usize| -> Result<i64, String> {
                let col = batch.column(idx);
                if col.is_null(0) {
                    return Ok(0);
                }
                if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                    Ok(arr.value(0))
                } else {
                    let s = arrow::util::display::array_value_to_string(col.as_ref(), 0)
                        .map_err(|e| format!("Page pre-check decode failed: {e}"))?;
                    s.parse::<i64>()
                        .map_err(|e| format!("Page pre-check i64 parse failed: {e}"))
                }
            };
            return Ok((read_col(0)?, read_col(1)?));
        }
    }
    Ok((0, 0))
}

/// Run an internal metadata query on `raw` (in the current frozen transaction) and collect
/// all VARCHAR columns safely via our Arrow chunk decoder.
fn query_string_rows_raw(
    raw: &RawConn,
    sql: &str,
    params: &[DuckValue],
) -> Result<Vec<Vec<Option<String>>>, String> {
    let c_sql = CString::new(sql).map_err(|e| e.to_string())?;
    let mut prep_ptr: libduckdb_sys::duckdb_prepared_statement = ptr::null_mut();
    let rc = unsafe { libduckdb_sys::duckdb_prepare(raw.as_ptr(), c_sql.as_ptr(), &mut prep_ptr) };
    let prep = PreparedGuard(prep_ptr);
    if rc != libduckdb_sys::DuckDBSuccess || prep.0.is_null() {
        let err = unsafe {
            let p = libduckdb_sys::duckdb_prepare_error(prep.0);
            if p.is_null() {
                "Internal metadata prepare failed".to_string()
            } else {
                CStr::from_ptr(p).to_string_lossy().into_owned()
            }
        };
        return Err(err);
    }

    for (i, val) in params.iter().enumerate() {
        bind_duckdb_value(prep.0, (i + 1) as u64, val)?;
    }

    let mut raw_res: libduckdb_sys::duckdb_result = unsafe { std::mem::zeroed() };
    let exec_rc = unsafe { libduckdb_sys::duckdb_execute_prepared(prep.0, &mut raw_res) };
    let mut res_guard = DuckDbResultGuard(raw_res);
    if exec_rc != libduckdb_sys::DuckDBSuccess {
        return Err(result_error_string(&mut res_guard.0)
            .unwrap_or_else(|| "Internal metadata query failed".to_string()));
    }

    let stream = VerifiedArrowStream::from_result(raw, res_guard, None)?;
    let mut out = Vec::new();
    for batch_res in stream {
        let (batch, _) = batch_res?;
        for row_idx in 0..batch.num_rows() {
            let mut row = Vec::with_capacity(batch.num_columns());
            for col_idx in 0..batch.num_columns() {
                let col = batch.column(col_idx);
                if col.is_null(row_idx) {
                    row.push(None);
                } else if let Some(sa) = col.as_any().downcast_ref::<StringArray>() {
                    row.push(Some(sa.value(row_idx).to_string()));
                } else {
                    let s = arrow::util::display::array_value_to_string(col.as_ref(), row_idx)
                        .map_err(|e| format!("Metadata string decode failed: {e}"))?;
                    row.push(Some(s));
                }
            }
            out.push(row);
        }
    }
    Ok(out)
}

fn bind_duckdb_value(
    prep: libduckdb_sys::duckdb_prepared_statement,
    one_based_idx: u64,
    val: &DuckValue,
) -> Result<(), String> {
    let rc = match val {
        DuckValue::Null => unsafe { libduckdb_sys::duckdb_bind_null(prep, one_based_idx) },
        DuckValue::Boolean(b) => unsafe { libduckdb_sys::duckdb_bind_boolean(prep, one_based_idx, *b) },
        DuckValue::TinyInt(v) => unsafe { libduckdb_sys::duckdb_bind_int8(prep, one_based_idx, *v) },
        DuckValue::SmallInt(v) => unsafe { libduckdb_sys::duckdb_bind_int16(prep, one_based_idx, *v) },
        DuckValue::Int(v) => unsafe { libduckdb_sys::duckdb_bind_int32(prep, one_based_idx, *v) },
        DuckValue::BigInt(v) => unsafe { libduckdb_sys::duckdb_bind_int64(prep, one_based_idx, *v) },
        DuckValue::HugeInt(v) => unsafe {
            libduckdb_sys::duckdb_bind_hugeint(
                prep,
                one_based_idx,
                libduckdb_sys::duckdb_hugeint {
                    lower: *v as u64,
                    upper: (*v >> 64) as i64,
                },
            )
        },
        DuckValue::UTinyInt(v) => unsafe { libduckdb_sys::duckdb_bind_uint8(prep, one_based_idx, *v) },
        DuckValue::USmallInt(v) => unsafe { libduckdb_sys::duckdb_bind_uint16(prep, one_based_idx, *v) },
        DuckValue::UInt(v) => unsafe { libduckdb_sys::duckdb_bind_uint32(prep, one_based_idx, *v) },
        DuckValue::UBigInt(v) => unsafe { libduckdb_sys::duckdb_bind_uint64(prep, one_based_idx, *v) },
        DuckValue::Float(v) => unsafe { libduckdb_sys::duckdb_bind_float(prep, one_based_idx, *v) },
        DuckValue::Double(v) => unsafe { libduckdb_sys::duckdb_bind_double(prep, one_based_idx, *v) },
        DuckValue::Text(s) => unsafe {
            libduckdb_sys::duckdb_bind_varchar_length(
                prep,
                one_based_idx,
                s.as_ptr() as *const c_char,
                s.len() as u64,
            )
        },
        DuckValue::Blob(b) => unsafe {
            libduckdb_sys::duckdb_bind_blob(
                prep,
                one_based_idx,
                b.as_ptr() as *const c_void,
                b.len() as u64,
            )
        },
        DuckValue::Date32(days) => unsafe {
            libduckdb_sys::duckdb_bind_date(
                prep,
                one_based_idx,
                libduckdb_sys::duckdb_date { days: *days },
            )
        },
        DuckValue::Time64(unit, v) => {
            let micros = unit_to_micros(*unit, *v);
            unsafe {
                libduckdb_sys::duckdb_bind_time(
                    prep,
                    one_based_idx,
                    libduckdb_sys::duckdb_time { micros },
                )
            }
        }
        DuckValue::Timestamp(unit, v) => {
            let micros = unit_to_micros(*unit, *v);
            unsafe {
                libduckdb_sys::duckdb_bind_timestamp(
                    prep,
                    one_based_idx,
                    libduckdb_sys::duckdb_timestamp { micros },
                )
            }
        }
        other => {
            return Err(format!(
                "Unsupported parameter type for verified read-only execution: {other:?}"
            ));
        }
    };

    if rc != libduckdb_sys::DuckDBSuccess {
        return Err(format!("Failed to bind parameter at position {one_based_idx}"));
    }
    Ok(())
}

fn unit_to_micros(unit: DuckTimeUnit, val: i64) -> i64 {
    match unit {
        DuckTimeUnit::Second => val.saturating_mul(1_000_000),
        DuckTimeUnit::Millisecond => val.saturating_mul(1_000),
        DuckTimeUnit::Microsecond => val,
        DuckTimeUnit::Nanosecond => val / 1_000,
    }
}

fn result_error_string(res: &mut libduckdb_sys::duckdb_result) -> Option<String> {
    unsafe {
        let p = libduckdb_sys::duckdb_result_error(res);
        if p.is_null() {
            None
        } else {
            let s = CStr::from_ptr(p).to_string_lossy().into_owned();
            if s.is_empty() {
                None
            } else {
                Some(s)
            }
        }
    }
}

fn check_error_data(
    error_data: &mut libduckdb_sys::duckdb_error_data,
    fallback: &str,
) -> Result<(), String> {
    if error_data.is_null() {
        return Ok(());
    }
    let has_err = unsafe { libduckdb_sys::duckdb_error_data_has_error(*error_data) };
    let msg = if has_err {
        unsafe {
            let p = libduckdb_sys::duckdb_error_data_message(*error_data);
            if p.is_null() {
                fallback.to_string()
            } else {
                CStr::from_ptr(p).to_string_lossy().into_owned()
            }
        }
    } else {
        String::new()
    };
    unsafe { libduckdb_sys::duckdb_destroy_error_data(error_data) };
    if has_err {
        Err(msg)
    } else {
        Ok(())
    }
}

fn export_logical_types_to_arrow_schema(
    arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options,
    logical_types: &[libduckdb_sys::duckdb_logical_type],
    names: &[CString],
    memory_budget: Option<&Arc<MemoryBudget>>,
) -> Result<(Arc<Schema>, FFI_ArrowSchema), String> {
    let mut type_ptrs: Vec<libduckdb_sys::duckdb_logical_type> = logical_types.to_vec();
    let mut name_ptrs: Vec<*const c_char> =
        names.iter().map(|n| n.as_ptr() as *const c_char).collect();
    let mut ffi_schema = FFI_ArrowSchema::empty();

    #[cfg(test)]
    if let Some(b) = memory_budget {
        b.record_arrow_schema_export();
    }
    #[cfg(not(test))]
    let _ = memory_budget;

    let mut error_data = unsafe {
        crate::engine::schema::flight_duckdb_to_arrow_schema(
            arrow_opts_ptr,
            type_ptrs.as_mut_ptr(),
            name_ptrs.as_mut_ptr(),
            logical_types.len() as libduckdb_sys::idx_t,
            &mut ffi_schema as *mut FFI_ArrowSchema as *mut libduckdb_sys::ArrowSchema,
        )
    };

    check_error_data(&mut error_data, "duckdb_to_arrow_schema failed")?;

    let schema = Schema::try_from(&ffi_schema)
        .map_err(|e| format!("Failed to import DuckDB Arrow schema: {e}"))?;
    Ok((Arc::new(schema), ffi_schema))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_p0_01_strict_function_args_serialization_shapes() {
        // Modern 0-arg `arguments: []` -> Ok([])
        let ok_empty = json!({"function_name": "duckdb_views", "arguments": []});
        assert_eq!(
            extract_strict_function_args(ok_empty.as_object().unwrap(), "duckdb_views")
                .unwrap()
                .len(),
            0
        );

        // Modern non-empty `arguments: [...]` -> Ok(1)
        let ok_args = json!({"function_name": "range", "arguments": [{"expression": {"class": "CONSTANT", "type": "VALUE_CONSTANT"}}]});
        assert_eq!(
            extract_strict_function_args(ok_args.as_object().unwrap(), "range")
                .unwrap()
                .len(),
            1
        );

        // Legacy storage-compat `children: [...]` -> Ok(1)
        let ok_children = json!({"function_name": "range", "children": [{"class": "CONSTANT", "type": "VALUE_CONSTANT"}]});
        assert_eq!(
            extract_strict_function_args(ok_children.as_object().unwrap(), "range")
                .unwrap()
                .len(),
            1
        );

        // Missing both `arguments` and `children` -> fail closed
        let missing = json!({"function_name": "range"});
        assert!(
            extract_strict_function_args(missing.as_object().unwrap(), "range")
                .unwrap_err()
                .starts_with("PERMISSION_DENIED:")
        );

        // Non-array `arguments` (null / object / string) -> fail closed
        for bad in [
            json!({"function_name": "range", "arguments": null}),
            json!({"function_name": "range", "arguments": {}}),
            json!({"function_name": "range", "children": "bad"}),
        ] {
            assert!(
                extract_strict_function_args(bad.as_object().unwrap(), "range")
                    .unwrap_err()
                    .starts_with("PERMISSION_DENIED:")
            );
        }

        // Ambiguous both `arguments` and `children` -> fail closed
        let both = json!({"function_name": "range", "arguments": [], "children": []});
        assert!(
            extract_strict_function_args(both.as_object().unwrap(), "range")
                .unwrap_err()
                .starts_with("PERMISSION_DENIED:")
        );
    }

    #[test]
    fn test_p0_01_parse_qualified_object_name() {
        // Standard 1/2/3-part names & escaped quotes
        assert_eq!(
            parse_qualified_object_name("v_safe").unwrap(),
            ("".into(), "".into(), "v_safe".into())
        );
        assert_eq!(
            parse_qualified_object_name("main.v_safe").unwrap(),
            ("".into(), "main".into(), "v_safe".into())
        );
        assert_eq!(
            parse_qualified_object_name("system.main.\"duckdb_logs\"").unwrap(),
            ("system".into(), "main".into(), "duckdb_logs".into())
        );
        assert_eq!(
            parse_qualified_object_name("memory.main.\"a.b\"").unwrap(),
            ("memory".into(), "main".into(), "a.b".into())
        );
        assert_eq!(
            parse_qualified_object_name("\"a\"\"b\"").unwrap(),
            ("".into(), "".into(), "a\"b".into())
        );

        // DuckDB `QualifiedName::Parse` verbatim boundary-whitespace preservation!
        assert_eq!(
            parse_qualified_object_name(" v_ws ").unwrap(),
            ("".into(), "".into(), " v_ws ".into())
        );
        assert_eq!(
            parse_qualified_object_name("\" v_ws \"").unwrap(),
            ("".into(), "".into(), " v_ws ".into())
        );
        assert_eq!(
            parse_qualified_object_name("main. v_ws ").unwrap(),
            ("".into(), "main".into(), " v_ws ".into())
        );
        assert_eq!(
            parse_qualified_object_name("memory.main. v_ws ").unwrap(),
            ("memory".into(), "main".into(), " v_ws ".into())
        );

        // Malformed / fail-closed shapes
        for bad in [
            "",
            "a.b.c.d",
            "\"unclosed",
            "\"\"",
            " \"v\"",
            "\"v\" ",
            "v.",
            ".v",
            "a..b",
            "a\"b",
        ] {
            assert!(
                parse_qualified_object_name(bad).is_err(),
                "Expected PERMISSION_DENIED for malformed target '{bad}'"
            );
        }
    }

    #[test]
    fn test_p0_01_extract_constant_string_literal_strict_varchar() {
        let ok_modern = json!({
            "class": "CONSTANT",
            "type": "VALUE_CONSTANT",
            "value": {"type": {"id": "VARCHAR"}, "is_null": false, "value": " v_ws "}
        });
        assert_eq!(
            extract_constant_string_literal(&ok_modern).as_deref(),
            Some(" v_ws ")
        );

        // Legacy non-VARCHAR shape MUST be rejected (return None)
        let bad_int = json!({
            "class": "CONSTANT",
            "type": "VALUE_CONSTANT",
            "value": {"type": {"id": "INTEGER"}, "is_null": false, "value": "123"}
        });
        assert!(extract_constant_string_literal(&bad_int).is_none());

        let bad_null = json!({
            "class": "CONSTANT",
            "type": "VALUE_CONSTANT",
            "value": {"type": {"id": "VARCHAR"}, "is_null": true, "value": "v"}
        });
        assert!(extract_constant_string_literal(&bad_null).is_none());
    }

    #[test]
    fn test_p0_01_visited_views_tuple_dedup_prevents_dot_boundary_collision() {
        use crate::engine::{Engine, EngineConfig};

        let engine = Engine::open(EngineConfig::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024));

        // Two distinct views whose dot-joined string "a.b.c.d" would collide:
        //   (db="a", sch="b.c", view="d") -> SAFE
        //   (db="a.b", sch="c", view="d") -> SAFE
        let two_safe = vec![
            ViewEntry {
                database_name: "a".into(),
                schema_name: "b.c".into(),
                view_name: "d".into(),
                sql: Some("CREATE VIEW d AS SELECT 1 AS x".into()),
                is_internal: false,
            },
            ViewEntry {
                database_name: "a.b".into(),
                schema_name: "c".into(),
                view_name: "d".into(),
                sql: Some("CREATE VIEW d AS SELECT 2 AS x".into()),
                is_internal: false,
            },
        ];
        let snap1 = ReadOnlySnapshotCache::new_lazy(budget.clone());
        let _ = snap1.views.set(two_safe.clone());
        let _ = snap1.macros.set(HashMap::new());
        let refs = vec![
            ("a".into(), "b.c".into(), "d".into()),
            ("a.b".into(), "c".into(), "d".into()),
        ];
        let mut visited_views: HashSet<(String, String, String)> = HashSet::new();
        let mut visited_macros: HashSet<String> = HashSet::new();
        verify_referenced_views_recursive(
            &raw,
            &refs,
            &snap1,
            &mut visited_views,
            &mut visited_macros,
            0,
        )
        .unwrap();
        // Both distinct component tuples MUST be visited once each!
        assert_eq!(visited_views.len(), 2);
        assert!(visited_views.contains(&("a".into(), "b.c".into(), "d".into())));
        assert!(visited_views.contains(&("a.b".into(), "c".into(), "d".into())));

        // Now make the SECOND colliding-dot entry unsafe (`nextval`) -> MUST NOT be skipped!
        let second_unsafe = vec![
            two_safe[0].clone(),
            ViewEntry {
                database_name: "a.b".into(),
                schema_name: "c".into(),
                view_name: "d".into(),
                sql: Some("CREATE VIEW d AS SELECT nextval('seq') AS x".into()),
                is_internal: false,
            },
        ];
        let snap2 = ReadOnlySnapshotCache::new_lazy(budget);
        let _ = snap2.views.set(second_unsafe);
        let _ = snap2.macros.set(HashMap::new());
        let mut visited_views2: HashSet<(String, String, String)> = HashSet::new();
        let mut visited_macros2: HashSet<String> = HashSet::new();
        let err = verify_referenced_views_recursive(
            &raw,
            &refs,
            &snap2,
            &mut visited_views2,
            &mut visited_macros2,
            0,
        )
        .unwrap_err();
        assert!(
            err.starts_with("PERMISSION_DENIED:"),
            "Colliding-dot second view MUST be inspected and blocked, got: {err}"
        );
    }

    #[test]
    fn test_r4_fa_p1_04_lazy_budgeted_snapshot_cache_and_schema_depth() {
        use crate::engine::params::validate_schema_nesting_and_bytes;
        use crate::engine::{Engine, EngineConfig};

        let engine = Engine::open(EngineConfig::default()).unwrap();
        {
            let conn = engine.open_dedicated_connection().unwrap();
            let padding = "x".repeat(1024);
            for i in 0..40 {
                conn.execute_batch(&format!(
                    "CREATE VIEW wide_cat_v_{i} AS SELECT '{padding}' AS pad, {i} AS id;"
                ))
                .unwrap();
            }
        }

        let raw = engine.open_raw_connection().unwrap();
        let _ro = ReadOnlyTxnRollbackGuard::begin(&raw).unwrap();

        // 1. Pure constant query `SELECT 1` with lazy cache loads ZERO catalog tables (`reserved_bytes == 0`)!
        let big_budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024));
        let lazy_const = ReadOnlySnapshotCache::new_lazy(big_budget.clone());
        let cls_const = crate::engine::classify::classify_sql("SELECT 1 AS ok");
        prepare_and_verify_readonly_with_cache(&raw, "SELECT 1 AS ok", &cls_const, None, &lazy_const)
            .unwrap();
        assert_eq!(
            lazy_const.reserved_bytes(),
            0,
            "FA-P1-04: constant SELECT 1 must not materialize catalog snapshot tables!"
        );
        drop(lazy_const);
        assert_eq!(big_budget.used_bytes(), 0);

        // 2. Huge single view SQL (16 KiB) under 16 KiB budget (allowing metadata listing, blocking
        //    huge view SQL + Arrow/DOM peak) MUST reject on scalar `octet_length` pre-check BEFORE
        //    DuckDB exports a SINGLE byte of `sql` to Arrow (`view_sql_export_count() == 0`)!
        {
            let conn = engine.open_dedicated_connection().unwrap();
            let huge = "z".repeat(16 * 1024);
            conn.execute_batch(&format!(
                "CREATE VIEW huge_cat_v AS SELECT '{huge}' AS big_col;"
            ))
            .unwrap();
        }
        let raw2 = engine.open_raw_connection().unwrap();
        let _ro2 = ReadOnlyTxnRollbackGuard::begin(&raw2).unwrap();

        let tight_sql_budget = Arc::new(MemoryBudget::new(24 * 1024));
        {
            let snap_huge = ReadOnlySnapshotCache::new_lazy(tight_sql_budget.clone());
            let cls_huge = crate::engine::classify::classify_sql("SELECT * FROM huge_cat_v");
            let err = prepare_and_verify_readonly_with_cache(
                &raw2,
                "SELECT * FROM huge_cat_v",
                &cls_huge,
                None,
                &snap_huge,
            )
            .err()
            .expect("16 KiB view SQL must fail pre-export admission under 24 KiB budget");
            assert!(
                err.contains("RESOURCE_EXHAUSTED"),
                "Expected RESOURCE_EXHAUSTED on pre-export size admission, got: {err}"
            );
            assert_eq!(
                snap_huge.view_sql_export_count(),
                0,
                "FA-P1-04 VIOLATED: view SQL was exported to Arrow BEFORE budget admission!"
            );
        }
        assert_eq!(
            tight_sql_budget.used_bytes(),
            0,
            "MemoryBudget must refund to 0 immediately after pre-export rejection!"
        );

        // 2a. Oversized SQL AST under tiny 4 KiB budget MUST fail on scalar `octet_length`
        //     pre-check BEFORE exporting AST JSON to Arrow (`ast_export_count() == 0`)!
        let tiny_ast_budget = Arc::new(MemoryBudget::new(4096));
        {
            let snap_ast = ReadOnlySnapshotCache::new_lazy(tiny_ast_budget.clone());
            let big_literal_sql = format!("SELECT '{}' AS huge_lit", "a".repeat(8192));
            let cls_ast = crate::engine::classify::classify_sql(&big_literal_sql);
            let err = prepare_and_verify_readonly_with_cache(
                &raw2,
                &big_literal_sql,
                &cls_ast,
                None,
                &snap_ast,
            )
            .err()
            .expect("8 KiB literal SQL AST must fail pre-export admission under 4 KiB budget");
            assert!(
                err.contains("RESOURCE_EXHAUSTED"),
                "Expected RESOURCE_EXHAUSTED on AST pre-export admission, got: {err}"
            );
            assert_eq!(
                snap_ast.ast_export_count(),
                0,
                "FA-P1-04 VIOLATED: AST JSON was exported to Arrow BEFORE budget admission!"
            );
        }
        assert_eq!(tiny_ast_budget.used_bytes(), 0);

        // 2b. Wide 40-view catalog querying ONLY `wide_cat_v_0` MUST export ONLY that 1 referenced
        //     view's SQL (NOT all 40 views!), keeping peak budget tiny and refunding to 0 on drop!
        let moderate_budget = Arc::new(MemoryBudget::new(256 * 1024));
        {
            let snap_one = ReadOnlySnapshotCache::new_lazy(moderate_budget.clone());
            let cls_one = crate::engine::classify::classify_sql("SELECT * FROM wide_cat_v_0");
            prepare_and_verify_readonly_with_cache(
                &raw2,
                "SELECT * FROM wide_cat_v_0",
                &cls_one,
                None,
                &snap_one,
            )
            .unwrap();
            assert_eq!(
                snap_one.view_sql_export_count(),
                1,
                "FA-P1-04: only the 1 referenced view SQL should be exported on demand!"
            );
        }
        assert_eq!(moderate_budget.used_bytes(), 0);

        // 3. Deeply nested Arrow schemas (>32 levels) MUST be rejected across List, Dictionary value,
        //    AND RunEndEncoded value types!
        let mut dt = DataType::Int32;
        for d in 0..35 {
            dt = DataType::List(Arc::new(Field::new(format!("l{d}"), dt, true)));
        }
        let deep_schema = Schema::new(vec![Field::new("root", dt.clone(), true)]);
        assert!(validate_schema_nesting_and_bytes(&deep_schema).is_err());

        let deep_dict = Schema::new(vec![Field::new(
            "d",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(dt.clone())),
            true,
        )]);
        assert!(
            validate_schema_nesting_and_bytes(&deep_dict).is_err(),
            "FA-P1-04 VIOLATED: deeply nested Dictionary value escaped depth check!"
        );

        let deep_ree = Schema::new(vec![Field::new(
            "r",
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", dt, true)),
            ),
            true,
        )]);
        assert!(
            validate_schema_nesting_and_bytes(&deep_ree).is_err(),
            "FA-P1-04 VIOLATED: deeply nested RunEndEncoded value escaped depth check!"
        );
    }

    /// Direct unit verification for Codex R17 §3.3 & §2.1:
    /// 1. `duckdb_vector_slice_estimate` on `count = 1` `BIGINT[1]` yields exact `retained == 17,152`
    ///    and `build_extra == 4`, independently distinguishing `FlattenSliceInternal`'s 2,048-slot
    ///    leaf floor (`flat_vector.cpp:205`) from `child_copy` default construction.
    /// 2. `estimate_vector_hash_extra_bytes` on `LIST<BIGINT[128]>` with 16 elements accurately
    ///    accounts for both `ListLoopHash` (`child_hashes(16)`) and nested `ArrayLoopHash`
    ///    (`child_hashes(16 * 128)` = 16,384 B + validity + header), plus `FlattenHashesForCombine`
    ///    when a `STRUCT` mixes a constant scalar field with a subsequent `LIST` field.
    #[test]
    fn test_r18_duckdb_vector_slice_small_leaf_floor_and_hash_extra_unit() {
        let bigint_arr_1 = ColumnExportPlan::FixedSizeList {
            array_size: 1,
            child: Box::new(ColumnExportPlan::FixedWidth { elem_bytes: 8 }),
        };
        let slice_est =
            duckdb_vector_slice_estimate(&bigint_arr_1, 1, 2048, 8 * 1024 * 1024).unwrap();
        assert_eq!(
            slice_est.retained, 17_152,
            "count=1 BIGINT[1] slice must preserve FlattenSliceInternal's 2,048-slot leaf floor (128+256 + 128+256+16384 = 17,152 B)"
        );
        assert_eq!(
            slice_est.build_extra, 4,
            "count=1 BIGINT[1] slice build_extra must equal 1 * 1 * 4 B child SelectionVector"
        );

        let list_of_arr = DuckDbSetValueNode {
            cur_cap: 1,
            kind: SetValueNodeKind::List {
                child_size: 16,
                child: Box::new(DuckDbSetValueNode {
                    cur_cap: 2048,
                    kind: SetValueNodeKind::FixedSizeList {
                        array_size: 128,
                        child: Box::new(DuckDbSetValueNode {
                            cur_cap: 2048 * 128,
                            kind: SetValueNodeKind::Leaf {
                                slot_bytes: 8,
                                arena: None,
                            },
                        }),
                    },
                }),
            },
        };
        let hash_res =
            estimate_vector_hash_extra_bytes(&list_of_arr, 1, 1, true, true, false, 2048).unwrap();
        let expected_list_child_hashes = duckdb_hash_vector_bytes(16).unwrap(); // 264
        let expected_arr_child_hashes = duckdb_hash_vector_bytes(16 * 128).unwrap(); // 16,768
        assert_eq!(
            hash_res.peak,
            expected_list_child_hashes + expected_arr_child_hashes,
            "ListLoopHash(16) -> ArrayLoopHash(2048) must account for both nested child_hashes vectors"
        );
        assert!(!hash_res.out_may_const);

        // STRUCT(scalar_const, list_empty): scalar sets hashes to CONSTANT_VECTOR, then list calls
        // FlattenHashesForCombine -> allocates 2048-slot flat HASH buffer (16,768 B)!
        let struct_const_then_list = DuckDbSetValueNode {
            cur_cap: 1,
            kind: SetValueNodeKind::Struct {
                children: vec![
                    DuckDbSetValueNode {
                        cur_cap: 1,
                        kind: SetValueNodeKind::Leaf {
                            slot_bytes: 8,
                            arena: None,
                        },
                    },
                    DuckDbSetValueNode {
                        cur_cap: 1,
                        kind: SetValueNodeKind::List {
                            child_size: 0,
                            child: Box::new(DuckDbSetValueNode {
                                cur_cap: 2048,
                                kind: SetValueNodeKind::Leaf {
                                    slot_bytes: 8,
                                    arena: None,
                                },
                            }),
                        },
                    },
                ],
            },
        };
        let struct_res = estimate_vector_hash_extra_bytes(
            &struct_const_then_list,
            1,
            1,
            true,
            true,
            false,
            2048,
        )
        .unwrap();
        let flat_2048 = duckdb_hash_vector_bytes(2048).unwrap(); // 16,768
        assert_eq!(
            struct_res.peak, flat_2048,
            "Struct(const scalar, empty list) peak occurs during FlattenSliceInternal (new 2048-slot flat HASH buffer = 16,768 B while old 144 B buffer lives)"
        );
        assert!(struct_res.flattened_hashes);
        assert!(!struct_res.out_may_const);

        // With 32 list elements, post-flatten body (grown 16,624 + child_hashes(32) 392 + sel 8 = 17,024)
        // exceeds FlattenSliceInternal's transient 16,768!
        let struct_const_then_list_32 = DuckDbSetValueNode {
            cur_cap: 1,
            kind: SetValueNodeKind::Struct {
                children: vec![
                    DuckDbSetValueNode {
                        cur_cap: 1,
                        kind: SetValueNodeKind::Leaf {
                            slot_bytes: 8,
                            arena: None,
                        },
                    },
                    DuckDbSetValueNode {
                        cur_cap: 1,
                        kind: SetValueNodeKind::List {
                            child_size: 32,
                            child: Box::new(DuckDbSetValueNode {
                                cur_cap: 2048,
                                kind: SetValueNodeKind::Leaf {
                                    slot_bytes: 8,
                                    arena: None,
                                },
                            }),
                        },
                    },
                ],
            },
        };
        let struct_res_32 = estimate_vector_hash_extra_bytes(
            &struct_const_then_list_32,
            1,
            1,
            true,
            true,
            false,
            2048,
        )
        .unwrap();
        let initial_1 = duckdb_hash_vector_bytes(1).unwrap(); // 144
        let expected_struct_peak_32 =
            (flat_2048 - initial_1) + duckdb_hash_vector_bytes(32).unwrap() + 8;
        assert_eq!(
            struct_res_32.peak, expected_struct_peak_32,
            "Struct(const scalar, 32-elem list) must retain post-flatten grown buffer while ListLoopHash allocates child_hashes(32) + SelectionVectors"
        );
        assert!(struct_res_32.flattened_hashes);
        assert!(!struct_res_32.out_may_const);
    }
}

use std::collections::{HashMap, HashSet};
use std::ffi::{c_void, CStr, CString};
use std::os::raw::c_char;
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow::array::{Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray, StructArray};
use arrow::ffi::{from_ffi_and_data_type, FFI_ArrowArray};
#[cfg(test)]
use arrow_schema::Field;
use arrow_schema::{DataType, Schema};
use duckdb::types::{TimeUnit as DuckTimeUnit, Value as DuckValue};

use crate::engine::classify::{
    c_stmt_type_is_strictly_readonly, is_explain_analyze, leading_keywords, SqlClassification,
    StatementKind,
};
use crate::engine::schema::{self, IntrospectedSchema};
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum SourceProvenance {
    UserInput,
    UserCte,
    UserSubquery,
    UserMacro,
    SystemMetadataView,
    ManagedCatalogLeafView,
}

const MEMORY_FUNCTIONS: &[&str] = &[
    "unnest", "generate_series", "range", "repeat", "json_each", "json_tree",
];
const LAKE_READERS: &[&str] = &[
    "read_parquet", "parquet_scan", "read_csv", "read_csv_auto", "csv_scan",
    "read_json", "read_json_auto", "read_ndjson", "read_ndjson_auto", "read_json_objects",
    "read_avro", "read_xlsx", "iceberg_scan",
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
    active: bool,
}

impl<'a> ReadOnlyTxnRollbackGuard<'a> {
    pub fn begin(raw: &'a RawConn) -> Result<Self, String> {
        raw.exec_ignore("BEGIN TRANSACTION READ ONLY")
            .map_err(|e| format!("Failed to launch READ ONLY transaction: {e}"))?;
        Ok(Self { raw, active: true })
    }

    pub(super) fn rollback(mut self) -> Result<(), String> {
        self.raw.exec_ignore("ROLLBACK")?;
        self.active = false;
        Ok(())
    }
}

impl Drop for ReadOnlyTxnRollbackGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            let _ = self.raw.exec_ignore("ROLLBACK");
        }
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
        schema::import_prepared_schemas(self.raw, self.prepared.0, memory_budget, false, false)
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
    proof: super::executor::ViewProof,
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
            proof: Default::default(),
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
    pub(crate) fn prefetch_main_views(&self, raw: &RawConn, names: &[&str]) -> Result<(), String> {
        // Ordered metadata already supplies the requested names. Budget each
        // batch before exporting SQL from this same read-only transaction.
        for group in names.chunks(128) {
            let filter=format!(" FROM duckdb_views() WHERE database_name=current_database() AND schema_name='main' AND NOT internal AND NOT temporary AND view_name IN ({})",vec!["?";group.len()].join(","));
            let params: Vec<_> = group
                .iter()
                .map(|s| DuckValue::Text((*s).to_string()))
                .collect();
            let (_,bytes)=query_i64_pair_raw(raw,&format!("SELECT count(*)::BIGINT,COALESCE(sum(strlen(database_name)+strlen(view_name)+strlen(sql)+256),0)::BIGINT{filter}"),&params)?;
            let bytes = usize::try_from(bytes).map_err(|_| "Invalid catalog size")?;
            let Ok(_temp) = self.try_temp_reserve(bytes.saturating_mul(3).max(512)) else {
                continue;
            };
            if self.reserve_bytes(bytes).is_err() {
                continue;
            }
            let rows = query_string_rows_raw(
                raw,
                &format!("SELECT database_name,schema_name,view_name,sql{filter}"),
                &params,
            )?;
            let mut cache = self
                .view_sql_cache
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            for mut row in rows {
                let sql = row.pop().flatten();
                if let [Some(db), Some(schema), Some(name)] = row.as_slice() {
                    cache.insert((db.clone(), schema.clone(), name.clone()), sql);
                }
            }
        }
        Ok(())
    }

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

/// Streaming Arrow `RecordBatch` iterator backed by a `duckdb_result` from
/// `duckdb_execute_prepared_streaming`. Propagates mid-stream errors explicitly (P0-05) and
/// shares ONE pre-imported `Arc<Schema>` + `DataType::Struct(Fields)` across every yielded batch
/// via `from_ffi_and_data_type` (zero per-batch field-name copies, closes FA-P1-04 R11 §2!).
pub struct VerifiedArrowStream {
    arrow_options: ArrowOptionsGuard,
    result: DuckDbResultGuard,
    schema: Arc<Schema>,
    struct_data_type: DataType,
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
        schema::check_output_columns(col_count)?;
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
                schema::reserve_duckdb_column_pre_export(r, name_len, guard.0)?;
            } else {
                schema::check_name_len(name_len)?;
                schema::estimate_duckdb_logical_type_schema_bytes(guard.0, 0)?;
            }
            let name_str = if name_ptr.is_null() {
                format!("col{i}")
            } else {
                unsafe {
                    CStr::from_ptr(name_ptr)
                        .to_str()
                        .map_err(|_| "INVALID_ARGUMENT: invalid UTF-8 column name")?
                        .to_owned()
                }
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

        let schema = if col_count == 0 {
            Arc::new(Schema::empty())
        } else {
            let raw_types: Vec<libduckdb_sys::duckdb_logical_type> =
                logical_types.iter().map(|g| g.0).collect();
            let schema = schema::export_logical_types_to_arrow_schema(
                raw,
                arrow_options.0,
                &raw_types,
                &names,
                memory_budget,
            )?;
            drop(names);
            drop(logical_types);
            schema
        };

        // Only 1x resident Rust `Arc<Schema>` remains alive (shared via `Arc` across the stream
        // header, every yielded `RecordBatch`, queued channel items, and any spool entry!).
        let bytes = schema::actual_arrow_schema_resident_bytes(&schema)?;
        if let Some(r) = &mut export_res {
            schema::adjust_schema_reservation_after_import(r, bytes)?;
        }
        let shared_schema_res = export_res.map(Arc::new);
        let struct_data_type = DataType::Struct(schema.fields().clone());

        Ok(Self {
            arrow_options,
            result,
            schema,
            struct_data_type,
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

struct DataChunkGuard(libduckdb_sys::duckdb_data_chunk);
impl Drop for DataChunkGuard {
    fn drop(&mut self) {
        unsafe { libduckdb_sys::duckdb_destroy_data_chunk(&mut self.0) };
    }
}

impl Iterator for VerifiedArrowStream {
    type Item = Result<RecordBatch, String>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.exhausted {
            return None;
        }
        let chunk = unsafe { libduckdb_sys::duckdb_fetch_chunk(self.result.0) };
        if chunk.is_null() {
            self.exhausted = true;
            if let Some(err) = result_error_string(&mut self.result.0) {
                return Some(Err(err));
            }
            return None;
        }
        let chunk_guard = DataChunkGuard(chunk);
        let size = unsafe { libduckdb_sys::duckdb_data_chunk_get_size(chunk) };
        if size == 0 {
            self.exhausted = true;
            if let Some(err) = result_error_string(&mut self.result.0) {
                return Some(Err(err));
            }
            return None;
        }

        let mut ffi_array = FFI_ArrowArray::empty();
        let mut error_data = unsafe {
            libduckdb_sys::duckdb_data_chunk_to_arrow(
                self.arrow_options.0,
                chunk,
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
        let options = RecordBatchOptions::new().with_row_count(Some(size as usize));
        match RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options) {
            Ok(batch) => Some(Ok(batch)),
            Err(e) => {
                self.exhausted = true;
                Some(Err(format!("Failed to construct DuckDB RecordBatch: {e}")))
            }
        }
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
pub fn prepare_proven<'a>(
    raw: &'a RawConn,
    sql: &str,
    cls: &SqlClassification,
    counter: Option<&AtomicU64>,
    budget: &Arc<MemoryBudget>,
    proof: super::executor::ViewProof,
) -> Result<VerifiedPreparedStmt<'a>, String> {
    let mut cache = ReadOnlySnapshotCache::new_lazy(budget.clone());
    cache.proof = proof;
    prepare_and_verify_readonly_with_cache(raw, sql, cls, counter, &cache)
}

pub fn verify_publish(
    engine: &super::Engine,
    sql: &str,
    uris: &[String],
) -> Result<(), crate::catalog::publish::Failure> {
    use crate::catalog::publish::Failure;
    if !matches!(
        leading_keywords(sql, 1).first().map(String::as_str),
        Some("SELECT" | "WITH" | "VALUES")
    ) {
        return Err(Failure::Invalid);
    }
    let raw = engine
        .open_raw_connection()
        .map_err(|_| Failure::Internal)?;
    let _txn = ReadOnlyTxnRollbackGuard::begin(&raw).map_err(|_| Failure::Internal)?;
    let c = CString::new(sql).map_err(|_| Failure::Invalid)?;
    let mut ptr = ptr::null_mut();
    let count =
        unsafe { libduckdb_sys::duckdb_extract_statements(raw.as_ptr(), c.as_ptr(), &mut ptr) };
    let _guard = ExtractedGuard(ptr);
    if count != 1 {
        return Err(Failure::Invalid);
    }
    let cache = ReadOnlySnapshotCache::new_lazy(engine.memory_budget.clone());
    inspect_select_sql_recursive(
        &raw,
        sql,
        &cache,
        &mut HashSet::new(),
        &mut HashSet::new(),
        SourceProvenance::ManagedCatalogLeafView,
        0,
        Some(uris),
    )
    .map_err(|e| {
        if e.contains("Catalog view not registered") {
            Failure::Dependency
        } else {
            Failure::Forbidden
        }
    })
}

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
        SourceProvenance::UserInput,
        0,
        None,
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
    source: SourceProvenance,
    depth: usize,
    manifest: Option<&[String]>,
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
        sql,
        source,
        depth,
        manifest,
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
                        SourceProvenance::UserMacro,
                        depth + 1,
                        None,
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
    if depth > MAX_AST_EXPANSION_DEPTH {
        return Err("PERMISSION_DENIED: View nesting limit exceeded".into());
    }
    if referenced_tables.is_empty() {
        return Ok(());
    }
    let views = snap.views(raw)?;
    for (cat, sch, tbl) in referenced_tables {
        let tbl_lc = tbl.to_ascii_lowercase();
        let sch_lc = sch.to_ascii_lowercase();
        let cat_lc = cat.to_ascii_lowercase();

        let metadata = sch_lc == "information_schema"
            && matches!(tbl_lc.as_str(), "tables" | "columns")
            && (cat_lc.is_empty() || cat_lc == "system");
        let mut found = false;
        for v in views {
            if !v.view_name.eq_ignore_ascii_case(&tbl_lc) { continue; }
            let db = v.database_name.to_ascii_lowercase();
            let schema = v.schema_name.to_ascii_lowercase();
            if !cat_lc.is_empty() && db != cat_lc { continue; }
            if !sch_lc.is_empty() && schema != sch_lc && !(cat_lc.is_empty() && db == sch_lc) {
                continue;
            }
            let source = if metadata && db == "system" && schema == "information_schema" && v.is_internal {
                SourceProvenance::SystemMetadataView
            } else if !v.is_internal && schema == "main" && db != "temp"
                && (sch_lc.is_empty() || sch_lc == "main" || db == sch_lc) {
                SourceProvenance::ManagedCatalogLeafView
            } else if sch_lc.is_empty() && schema != "main" {
                continue;
            } else {
                return Err("PERMISSION_DENIED: Unapproved catalog or schema".into());
            };
            found = true;
            let key = (
                v.database_name.to_ascii_lowercase(),
                v.schema_name.to_ascii_lowercase(),
                v.view_name.to_ascii_lowercase(),
            );
            if visited_views.insert(key) {
                if source == SourceProvenance::SystemMetadataView {
                    // The built-in columns view may force rebind on every user view.
                    if tbl_lc == "columns" {
                        let all = views.iter().filter(|v| !v.is_internal).map(|v|
                            (v.database_name.clone(), v.schema_name.clone(), v.view_name.clone())
                        ).collect::<Vec<_>>();
                        verify_referenced_views_recursive(raw, &all, snap, visited_views, visited_macros, depth + 1)?;
                    }
                    continue;
                }
                let view_sql_opt = snap.get_or_fetch_view_sql(raw, v)?;
                let view_sql = view_sql_opt.as_deref().ok_or_else(|| {
                    format!(
                        "PERMISSION_DENIED: Referenced view '{}.{}.{}' has no verifiable SQL definition",
                        v.database_name, v.schema_name, v.view_name
                    )
                })?;
                let identity = raw.managed_views.identity(&v.view_name);
                if !snap.proof.is_empty() {
                    let proved =
                        snap.proof
                            .get(&tbl_lc)
                            .zip(identity.as_ref())
                            .is_some_and(|(m, id)| {
                                id.revision == m.revision
                                    && id.manifest_digest == m.manifest_digest
                                    && m.definition_digest == crate::catalog::sha256(view_sql)
                            });
                    if !proved {
                        return Err(
                            "CATALOG_VIEW_PROOF_MISMATCH: bound view missing or changed".into()
                        );
                    }
                }
                let identity = identity
                    .ok_or("PERMISSION_DENIED: View is not registered in the active catalog")?;
                use sha2::{Digest, Sha256};
                if identity.catalog != v.database_name
                    || identity.hash[..] != Sha256::digest(view_sql.as_bytes())[..]
                    || !v
                        .database_name
                        .eq_ignore_ascii_case(&query_scalar_string_raw(
                            raw,
                            "SELECT current_database()",
                        )?)
                {
                    return Err(
                        "PERMISSION_DENIED: View is not registered in the active catalog".into(),
                    );
                }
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
                    source,
                    depth + 1,
                    identity.uris.as_deref().map(Vec::as_slice),
                )?;
            }
        }
        if !found {
            return Err("PERMISSION_DENIED: Catalog view not registered".into());
        }
    }
    Ok(())
}

// DuckDB 2.0.1 always serializes cte_map on QueryNode and alias/sample on
// TableRef. Other objects (expressions, modifiers, types) also have a "type".
fn verify_node_kind(map: &serde_json::Map<String, serde_json::Value>) -> Result<(), String> {
    let kind = map.get("type").and_then(|v| v.as_str()).unwrap_or("");
    if kind == "COPY_INFO"
        || ((map.contains_key("cte_map") || kind.ends_with("_NODE"))
            && !matches!(kind, "SELECT_NODE" | "SET_OPERATION_NODE" | "RECURSIVE_CTE_NODE" | "CTE_NODE"))
    {
        return Err("PERMISSION_DENIED: Unsupported read-only query node".into());
    }
    if (map.contains_key("alias") && map.contains_key("sample") || kind == "SHOW_REF")
        && !matches!(kind, "BASE_TABLE" | "SUBQUERY" | "JOIN" | "TABLE_FUNCTION"
            | "EXPRESSION_LIST" | "CTE" | "EMPTY" | "PIVOT")
    {
        return Err("PERMISSION_DENIED: Unsupported read-only table reference".into());
    }
    Ok(())
}

// Byte offsets cover the entire reference, including prefix aliases and qualifiers.
// A doubled quote inside an identifier toggles twice, preserving the quoted state.
fn valid_table_slice(sql: &str, loc: u64, len: u64) -> bool {
    let (Ok(start), Ok(length)) = (usize::try_from(loc), usize::try_from(len)) else {
        return false;
    };
    let Some(token) = start.checked_add(length).and_then(|end| sql.get(start..end)) else {
        return false;
    };
    let mut quoted = false;
    let bytes = token.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => quoted = !quoted,
            b'\'' | b'$' | b'`' if !quoted => return false,
            b'-' if !quoted && bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && !matches!(bytes[i], b'\n' | b'\r') {
                    i += 1;
                }
                continue;
            }
            b'/' if !quoted && bytes.get(i + 1) == Some(&b'*') => {
                let mut depth = 1;
                i += 2;
                while i < bytes.len() && depth > 0 {
                    match bytes.get(i..i + 2) {
                        Some(b"/*") => { depth += 1; i += 2; }
                        Some(b"*/") => { depth -= 1; i += 2; }
                        _ => i += 1,
                    }
                }
                if depth != 0 {
                    return false;
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    !token.is_empty() && !quoted
}

#[allow(clippy::too_many_arguments)]
fn walk_ast_value(
    raw: &RawConn,
    val: &serde_json::Value,
    sql: &str,
    source: SourceProvenance,
    depth: usize,
    manifest: Option<&[String]>,
    active_ctes: &HashSet<String>,
    snap: &ReadOnlySnapshotCache,
    referenced_tables: &mut Vec<(String, String, String)>,
    referenced_fns: &mut Vec<String>,
) -> Result<(), String> {
    if depth > MAX_AST_EXPANSION_DEPTH {
        return Err("PERMISSION_DENIED: Read-only SQL nesting limit exceeded".into());
    }
    match val {
        serde_json::Value::Array(arr) => {
            for item in arr {
                walk_ast_value(
                    raw,
                    item,
                    sql,
                    source,
                    depth,
                    manifest,
                    active_ctes,
                    snap,
                    referenced_tables,
                    referenced_fns,
                )?;
            }
        }
        serde_json::Value::Object(map) => {
            verify_node_kind(map)?;
            let (source, depth) = if map.get("type").and_then(|v| v.as_str()) == Some("SUBQUERY")
                || map.get("class").and_then(|v| v.as_str()) == Some("SUBQUERY") {
                (SourceProvenance::UserSubquery, depth + 1)
            } else { (source, depth) };
            if map.get("type").and_then(|v| v.as_str()) == Some("TABLE_FUNCTION") {
                verify_table_function_node(raw, map, snap, source, manifest)?;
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
                // 2.0.1 encodes both strings and identifiers as BASE_TABLE. Inspect the
                // original token before CTE matching, including a literal with a CTE's name.
                let valid = map.get("query_location").and_then(|v| v.as_u64())
                    .zip(map.get("query_location_length").and_then(|v| v.as_u64()))
                    .is_some_and(|(loc, len)| valid_table_slice(sql, loc, len));
                if !valid
                    || map.get("table_name").and_then(|v| v.as_str())
                        .is_none_or(|name| name.is_empty() || name.contains(['/', '\\'])) {
                    return Err("PERMISSION_DENIED: Literal table references are forbidden".into());
                }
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
                            sql,
                            SourceProvenance::UserCte,
                            depth + 1,
                            manifest,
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
                let mut recursive;
                let child_ctes = if k == "right" && val["type"] == "RECURSIVE_CTE_NODE" {
                    recursive = child_ctes.clone();
                    if let Some(n) = val["ctename"].as_str().or_else(|| val["cte_name"].as_str()) {
                        recursive.insert(n.to_ascii_lowercase());
                    }
                    &recursive
                } else {
                    child_ctes
                };
                if k == "cte_map" {
                    continue;
                }
                walk_ast_value(
                    raw,
                    v,
                    sql,
                    source,
                    depth,
                    manifest,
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
    source: SourceProvenance,
    manifest: Option<&[String]>,
) -> Result<(), String> {
    let denied = || "PERMISSION_DENIED: Table function or path not approved for this source".to_owned();
    let func = tf_map.get("function").and_then(|v| v.as_object()).ok_or_else(denied)?;
    let name = func.get("function_name").and_then(|v| v.as_str()).ok_or_else(denied)?.to_ascii_lowercase();
    let lake = source == SourceProvenance::ManagedCatalogLeafView && LAKE_READERS.contains(&name.as_str());
    if !(lake || MEMORY_FUNCTIONS.contains(&name.as_str()))
        || snap.macros(raw)?.get(&name).is_some_and(|entries| entries.iter().any(|m| !m.is_internal && m.function_type.eq_ignore_ascii_case("table_macro")))
        || !matches!(func.get("schema").and_then(|v| v.as_str()), Some("" | "main"))
        || !matches!(func.get("catalog").and_then(|v| v.as_str()), Some("" | "system"))
    {
        return Err(denied());
    }
    let args = extract_strict_function_args(func, &name)?;
    if lake && args.is_empty() { return Err(denied()); }
    for (index, arg) in args.iter().enumerate() {
        let expr = arg.get("expression").unwrap_or(arg);
        verify_pure_constant_table_arg(expr, &name, 0)?;
        if !lake { continue; }
        if index != 0 {
            // Only permit named, non-path options after the sole positional path argument.
            let option = arg.get("name").and_then(|v| v.as_str()).filter(|n| !n.is_empty())
                .or_else(|| expr.pointer("/left/column_names/0").and_then(|v| v.as_str()))
                .ok_or_else(denied)?.to_ascii_lowercase();
            if !matches!(option.as_str(), "union_by_name" | "hive_partitioning" | "filename" |
                "header" | "delim" | "quote" | "escape" | "auto_detect" | "compression" |
                "format" | "columns" | "ignore_errors" | "sample_size" | "file_row_number" |
                "dateformat" | "timestampformat" | "all_varchar" | "sheet" | "range") {
                return Err(denied());
            }
            continue;
        }
        let validate = |e: &serde_json::Value| -> Result<(), String> {
            let uri = extract_constant_string_literal(e).ok_or_else(denied)?;
            if manifest.is_some_and(|list| !list.contains(&uri) || uri.contains(['*', '[', ']']))
                || !crate::config::valid_resource_path(&uri, false)
                || !raw
                    .allowed_directories
                    .iter()
                    .any(|p| uri.starts_with(p) && uri.len() > p.len())
            {
                return Err(denied());
            }
            Ok(())
        };
        if expr.get("function_name").and_then(|v| v.as_str()) == Some("list_value") {
            let items = extract_strict_function_args(expr.as_object().ok_or_else(denied)?, "list_value")?;
            if items.is_empty() || snap.macros(raw)?.contains_key("list_value") { return Err(denied()); }
            for item in items { validate(item.get("expression").unwrap_or(item))?; }
        } else {
            validate(expr)?;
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
        let batch = batch_res?;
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
        let batch = batch_res?;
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
pub(super) fn query_string_rows_raw(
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
        let batch = batch_res?;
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

        let conn = engine.open_dedicated_connection().unwrap();
        conn.execute_batch("CREATE SEQUENCE seq; CREATE VIEW \"a.b\" AS SELECT 1; CREATE VIEW b AS SELECT nextval('seq')").unwrap();
        for name in ["a.b", "b"] {
            engine.managed_views.refresh(&conn, name).unwrap();
        }
        let cache = ReadOnlySnapshotCache::new_lazy(budget);
        let mut visited = HashSet::new();
        let mut macros = HashSet::new();
        verify_referenced_views_recursive(&raw, &[("memory".into(), "main".into(), "a.b".into())],
            &cache, &mut visited, &mut macros, 0).unwrap();
        assert!(visited.contains(&("memory".into(), "main".into(), "a.b".into())));
        assert!(!visited.contains(&("memory".into(), "main.a".into(), "b".into())));
        assert!(verify_referenced_views_recursive(&raw, &[("memory".into(), "main".into(), "b".into())],
            &cache, &mut visited, &mut macros, 0).unwrap_err().contains("PERMISSION_DENIED"));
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
        engine.managed_views.refresh(&engine.open_dedicated_connection().unwrap(), "wide_cat_v_0").unwrap();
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
}

#[test]
fn wave1_user_table_policy() {
    use crate::engine::{Engine, EngineConfig};
    let engine = Engine::open(EngineConfig::default()).unwrap();
    let raw = engine.open_raw_connection().unwrap();
    raw.exec_ignore("CREATE TABLE private_data (i INT); CREATE VIEW unregistered AS SELECT 1; CREATE MACRO nested_read() AS TABLE SELECT * FROM duckdb_views()").unwrap();
    let _ro = ReadOnlyTxnRollbackGuard::begin(&raw).unwrap();
    let cache = ReadOnlySnapshotCache::new_lazy(engine.memory_budget.clone());
    for sql in [
        "SELECT * FROM 's3://b/a.parquet'", "SELECT * FROM '/etc/passwd'",
        "SELECT * FROM read_parquet('file')", "SELECT * FROM glob('*')",
        "SELECT * FROM private_data", "SELECT * FROM unregistered",
        "WITH x AS (SELECT * FROM duckdb_views()) SELECT * FROM x",
        "SELECT * FROM (SELECT * FROM 'file')", "SELECT * FROM nested_read()",
        "SELECT * FROM json_each(?)", "SELECT * FROM json_each(col)",
        "SELECT * FROM json_each(lower('[]'))", "SELECT * FROM json_each((SELECT '[]'))",
    ] {
        let err = verify_ast_no_side_effects(&raw, sql, &cache).expect_err(sql);
        assert!(err.starts_with("PERMISSION_DENIED"), "{sql} {err}");
    }
    for sql in [
        "SELECT * FROM json_each('[1,2,3]')",
        "WITH x AS (SELECT '[1]'::JSON AS j) SELECT j->0, j->>0, json_extract(j,'$') FROM x",
        "SELECT * FROM information_schema.tables",
    ] {
        verify_ast_no_side_effects(&raw, sql, &cache).unwrap();
    }
}

#[test]
fn wave1_managed_paths_and_source_boundaries() {
    let engine = crate::engine::Engine::open(Default::default()).unwrap();
    let mut raw = engine.open_raw_connection().unwrap();
    raw.allowed_directories = vec!["s3://example/allowed/".into()].into();
    let cache = ReadOnlySnapshotCache::new_lazy(engine.memory_budget.clone());
    let check = |sql: &str| {
        inspect_select_sql_recursive(
            &raw,
            sql,
            &cache,
            &mut HashSet::new(),
            &mut HashSet::new(),
            SourceProvenance::ManagedCatalogLeafView,
            1,
            None,
        )
    };
    check("SELECT * FROM read_parquet(['s3://example/allowed/a', 's3://example/allowed/b'], union_by_name=true)").unwrap();
    for sql in [
        "SELECT * FROM read_parquet(['s3://example/allowed/a', 's3://example/elsewhere/b'])",
        "SELECT * FROM read_parquet('s3://example/allowed/../file')",
        "SELECT * FROM read_parquet('s3://example/allowed2/file')",
        "SELECT * FROM read_parquet(?)",
        "SELECT * FROM (SELECT * FROM read_parquet('s3://example/allowed/a'))",
        "WITH c AS (SELECT * FROM read_parquet('s3://example/allowed/a')) SELECT * FROM c",
    ] {
        assert!(check(sql).unwrap_err().contains("PERMISSION_DENIED"), "{sql}");
    }
}

#[test]
fn wave1_reject_write_and_show_nodes() {
    let engine = crate::engine::Engine::open(Default::default()).unwrap();
    let raw = engine.open_raw_connection().unwrap();
    let cache = ReadOnlySnapshotCache::new_lazy(engine.memory_budget.clone());
    for sql in [
        "WITH x AS (COPY (SELECT 1) TO 'never.parquet') SELECT 1",
        "WITH x AS MATERIALIZED (INSERT INTO t VALUES (1)) SELECT 1",
        "WITH x AS (UPDATE t SET i=1) SELECT 1",
        "WITH x AS (DELETE FROM t) SELECT 1",
        "SUMMARIZE 'private_data'", "SUMMARIZE (SELECT 1)", "DESCRIBE 'unregistered'",
        "DESCRIBE", "DESC t", "SHOW private_data", "SHOW ALL TABLES", "SHOW VARIABLES",
    ] {
        let err = verify_ast_no_side_effects(&raw, sql, &cache).expect_err(sql);
        assert!(err.starts_with("PERMISSION_DENIED"), "{sql} {err}");
    }
}

#[test]
fn wave1_table_location() {
    let engine = crate::engine::Engine::open(Default::default()).unwrap();
    let conn = engine.open_dedicated_connection().unwrap();
    conn.execute_batch(r#"CREATE VIEW v AS SELECT 1; CREATE VIEW "a""b'c" AS SELECT 1 AS "d'e""#).unwrap();
    for name in ["v", "a\"b'c"] {
        engine.managed_views.refresh(&conn, name).unwrap();
    }
    let raw = engine.open_raw_connection().unwrap();
    let cache = ReadOnlySnapshotCache::new_lazy(engine.memory_budget.clone());
    assert!(!valid_table_slice("t: $$v$$", 0, 8));
    assert!(!valid_table_slice("v", u64::MAX, 1));
    assert!(!valid_table_slice("视图", 0, 1));
    for sql in ["SELECT * FROM t: 'v'", "SELECT * FROM main.'v'"] {
        let err = verify_ast_no_side_effects(&raw, sql, &cache).expect_err(sql);
        assert!(err.contains("Literal table"), "{sql} {err}");
    }
    for sql in [r#"SELECT "d'e" FROM main."a""b'c""#, "SELECT * FROM v WHERE 'x'='x'"] {
        verify_ast_no_side_effects(&raw, sql, &cache).unwrap();
    }
}

#[test]
fn wave1_closed_node_sets() {
    use serde_json::json;
    for node in [
        json!({"type":"NEW_QUERY", "cte_map":{"map":[]}}),
        json!({"type":"UNKNOWN", "alias":"", "sample":null}),
        json!({"type":"MERGE_QUERY_NODE"}),
        json!({"type":"STATEMENT_NODE"}),
        json!({"type":"COPY_INFO"}),
    ] {
        assert!(verify_node_kind(node.as_object().unwrap()).is_err());
    }
}

#[test]
fn wave2_backticks() {
    assert!(!valid_table_slice("a`b", 0, 3));
    assert!(valid_table_slice("\"a`b\"", 0, 5));
}

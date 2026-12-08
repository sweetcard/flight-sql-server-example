use std::collections::{HashMap, HashSet};
use std::ffi::{c_void, CStr, CString};
use std::os::raw::c_char;
use std::ptr;
use std::sync::Arc;

use arrow::array::{Array, RecordBatch, StringArray, StructArray};
use arrow::ffi::{from_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use arrow_schema::{DataType, Field, Schema};
use duckdb::types::{TimeUnit as DuckTimeUnit, Value as DuckValue};

use crate::engine::classify::{
    c_stmt_type_is_strictly_readonly, is_explain_analyze, leading_keywords, SqlClassification,
    StatementKind,
};
use crate::engine::schema::IntrospectedSchema;
use crate::engine::RawConn;

/// Maximum recursive expansion depth when checking nested views / user macros.
const MAX_AST_EXPANSION_DEPTH: usize = 32;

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

    /// Zero-execution schema introspection on this exact verified prepared statement.
    pub fn introspect_schemas(&self) -> Result<IntrospectedSchema, String> {
        let mut arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options = ptr::null_mut();
        unsafe {
            libduckdb_sys::duckdb_connection_get_arrow_options(
                self.raw.as_ptr(),
                &mut arrow_opts_ptr,
            );
        }
        let _arrow_opts = ArrowOptionsGuard(arrow_opts_ptr);

        let prepared_ptr = self.prepared.0;
        let col_count =
            unsafe { libduckdb_sys::duckdb_prepared_statement_column_count(prepared_ptr) } as usize;
        let dataset_schema = if col_count == 0 {
            Arc::new(Schema::empty())
        } else {
            let mut names: Vec<CString> = Vec::with_capacity(col_count);
            let mut logical_types: Vec<LogicalTypeGuard> = Vec::with_capacity(col_count);

            for i in 0..col_count {
                let name_str = unsafe {
                    let name_ptr = libduckdb_sys::duckdb_prepared_statement_column_name(
                        prepared_ptr,
                        i as u64,
                    );
                    if name_ptr.is_null() {
                        format!("col{i}")
                    } else {
                        let s = CStr::from_ptr(name_ptr).to_string_lossy().into_owned();
                        libduckdb_sys::duckdb_free(name_ptr as *mut c_void);
                        s
                    }
                };
                let lt = unsafe {
                    libduckdb_sys::duckdb_prepared_statement_column_logical_type(
                        prepared_ptr,
                        i as u64,
                    )
                };
                if lt.is_null() {
                    return Err(format!("Null logical type for column '{name_str}'"));
                }
                let guard = LogicalTypeGuard(lt);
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

            let (schema, _ffi_schema) =
                export_logical_types_to_arrow_schema(arrow_opts_ptr, &logical_types, &names)?;
            schema
        };

        let param_count = unsafe { libduckdb_sys::duckdb_nparams(prepared_ptr) } as usize;
        let parameter_schema = if param_count == 0 {
            Arc::new(Schema::empty())
        } else {
            let mut fields = Vec::with_capacity(param_count);
            for i in 0..param_count {
                let field_name = format!("{i}");
                let lt =
                    unsafe { libduckdb_sys::duckdb_param_logical_type(prepared_ptr, (i + 1) as u64) };
                let arrow_type = if lt.is_null() {
                    DataType::Utf8
                } else {
                    let guard = LogicalTypeGuard(lt);
                    let type_id = unsafe { libduckdb_sys::duckdb_get_type_id(guard.0) };
                    if type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_INVALID
                        || type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_SQLNULL
                        || type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_ANY
                    {
                        DataType::Utf8
                    } else {
                        let cname = CString::new(field_name.clone()).unwrap();
                        match export_logical_types_to_arrow_schema(arrow_opts_ptr, &[guard], &[cname])
                        {
                            Ok((s, _)) if !s.fields().is_empty() => s.field(0).data_type().clone(),
                            _ => DataType::Utf8,
                        }
                    }
                };
                fields.push(Field::new(field_name, arrow_type, true));
            }
            Arc::new(Schema::new(fields))
        };

        Ok(IntrospectedSchema {
            dataset_schema,
            parameter_schema,
        })
    }

    /// Bind parameters onto THIS EXACT verified prepared statement handle and execute it
    /// in streaming Arrow mode (`duckdb_execute_prepared_streaming`).
    pub fn bind_and_execute_streaming(
        &self,
        params: &[DuckValue],
    ) -> Result<VerifiedArrowStream, String> {
        let prepared_ptr = self.prepared.0;
        unsafe {
            libduckdb_sys::duckdb_clear_bindings(prepared_ptr);
        }
        for (idx, val) in params.iter().enumerate() {
            let one_based = (idx + 1) as u64;
            bind_duckdb_value(prepared_ptr, one_based, val)?;
        }

        let mut raw_res: libduckdb_sys::duckdb_result = unsafe { std::mem::zeroed() };
        let rc = unsafe { libduckdb_sys::duckdb_execute_prepared_streaming(prepared_ptr, &mut raw_res) };
        let mut res_guard = DuckDbResultGuard(raw_res);

        if rc != libduckdb_sys::DuckDBSuccess {
            let err_msg = result_error_string(&mut res_guard.0)
                .unwrap_or_else(|| "duckdb_execute_prepared_streaming failed".to_string());
            return Err(err_msg);
        }

        VerifiedArrowStream::from_result(self.raw, res_guard)
    }
}

/// Streaming Arrow `RecordBatch` iterator backed by a `duckdb_result` from
/// `duckdb_execute_prepared_streaming`. Propagates mid-stream errors explicitly (P0-05).
pub struct VerifiedArrowStream {
    arrow_options: ArrowOptionsGuard,
    result: DuckDbResultGuard,
    schema: Arc<Schema>,
    ffi_schema: FFI_ArrowSchema,
    exhausted: bool,
}

impl VerifiedArrowStream {
    fn from_result(raw: &RawConn, mut result: DuckDbResultGuard) -> Result<Self, String> {
        let mut arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options = ptr::null_mut();
        unsafe {
            libduckdb_sys::duckdb_connection_get_arrow_options(raw.as_ptr(), &mut arrow_opts_ptr);
        }
        let arrow_options = ArrowOptionsGuard(arrow_opts_ptr);

        let col_count = unsafe { libduckdb_sys::duckdb_column_count(&mut result.0) } as usize;
        let mut names: Vec<CString> = Vec::with_capacity(col_count);
        let mut logical_types: Vec<LogicalTypeGuard> = Vec::with_capacity(col_count);

        for i in 0..col_count {
            let name_str = unsafe {
                let name_ptr = libduckdb_sys::duckdb_column_name(&mut result.0, i as u64);
                if name_ptr.is_null() {
                    format!("col{i}")
                } else {
                    CStr::from_ptr(name_ptr).to_string_lossy().into_owned()
                }
            };
            let lt = unsafe { libduckdb_sys::duckdb_column_logical_type(&mut result.0, i as u64) };
            if lt.is_null() {
                return Err(format!("Null logical type for result column '{name_str}'"));
            }
            let guard = LogicalTypeGuard(lt);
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

        let (schema, ffi_schema) = if col_count == 0 {
            (Arc::new(Schema::empty()), FFI_ArrowSchema::empty())
        } else {
            export_logical_types_to_arrow_schema(arrow_options.0, &logical_types, &names)?
        };

        Ok(Self {
            arrow_options,
            result,
            schema,
            ffi_schema,
            exhausted: false,
        })
    }

    pub fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.schema)
    }
}

impl Iterator for VerifiedArrowStream {
    type Item = Result<RecordBatch, String>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.exhausted {
            return None;
        }
        let mut chunk = unsafe { libduckdb_sys::duckdb_fetch_chunk(self.result.0) };
        if chunk.is_null() {
            self.exhausted = true;
            if let Some(err) = result_error_string(&mut self.result.0) {
                return Some(Err(err));
            }
            return None;
        }
        let size = unsafe { libduckdb_sys::duckdb_data_chunk_get_size(chunk) };
        if size == 0 {
            unsafe { libduckdb_sys::duckdb_destroy_data_chunk(&mut chunk) };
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
        unsafe { libduckdb_sys::duckdb_destroy_data_chunk(&mut chunk) };

        if let Err(err) = check_error_data(&mut error_data, "duckdb_data_chunk_to_arrow failed") {
            self.exhausted = true;
            return Some(Err(err));
        }

        let array_data = match unsafe { from_ffi(ffi_array, &self.ffi_schema) } {
            Ok(d) => d,
            Err(e) => {
                self.exhausted = true;
                return Some(Err(format!("Failed to import DuckDB Arrow batch: {e}")));
            }
        };
        let struct_array = StructArray::from(array_data);
        Some(Ok(RecordBatch::from(&struct_array)))
    }
}

/// Prepare and strictly verify a read-only SQL statement directly on `raw` (which MUST already
/// be inside a `BEGIN TRANSACTION READ ONLY` snapshot when executing queries).
///
/// Closes P0-01 completely:
/// 1. Rejects `EXPLAIN ANALYZE` / `EXPLAIN (... ANALYZE ...)`.
/// 2. Rejects 0 or >1 extracted statements (zero multi-statement smuggling).
/// 3. Strictly requires `duckdb_prepare_extracted_statement == DuckDBSuccess` (ZERO fallback!).
/// 4. Strictly verifies native `duckdb_prepared_statement_type` is read-only.
/// 5. Dynamically queries `duckdb_functions() WHERE has_side_effects = true` on `raw` and
///    inspects the statement AST (via `json_serialize_sql`) plus ALL recursively referenced
///    views and user macros in the SAME frozen MVCC snapshot to block side-effecting scalar
///    and table functions (`nextval`, `setval`, `currval`, `write_log`, `sleep_ms`, `setseed`,
///    `error`, etc.).
/// 6. Returns `VerifiedPreparedStmt` holding THAT EXACT prepared handle for direct zero-TOCTOU
///    schema introspection or streaming execution.
pub fn prepare_and_verify_readonly<'a>(
    raw: &'a RawConn,
    sql: &str,
    cls: &SqlClassification,
) -> Result<VerifiedPreparedStmt<'a>, String> {
    if is_explain_analyze(sql) {
        return Err(
            "PERMISSION_DENIED: EXPLAIN ANALYZE is not permitted in read-only / non-admin mode"
                .to_string(),
        );
    }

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
    let is_safe_pragma = is_strict_safe_pragma(sql, cls, c_type);
    if !c_stmt_type_is_strictly_readonly(c_type) && !is_safe_pragma {
        return Err(
            "PERMISSION_DENIED: Non-read-only SQL statement rejected by native parser".to_string(),
        );
    }

    // Dynamic bound-operation side-effect inspection in the SAME frozen snapshot on `raw`:
    // - Non-ANALYZE EXPLAIN never executes expressions.
    // - Whitelisted read-only PRAGMA has already been restricted to SAFE_READONLY_PRAGMAS
    //   with zero expressions (no `=`, no nested function calls).
    // - All SELECT / RELATION / LOGICAL_PLAN statements MUST pass AST + recursive view & macro inspection.
    if c_type != libduckdb_sys::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_EXPLAIN
        && !is_safe_pragma
    {
        verify_ast_no_side_effects(raw, sql)?;
    }

    Ok(VerifiedPreparedStmt { raw, prepared })
}

/// Strictly verify a read-only metadata PRAGMA (e.g. `PRAGMA version` or `PRAGMA table_info('t')`).
/// Note: DuckDB 2.0.1 reports `DUCKDB_STATEMENT_TYPE_SELECT` for some table-returning PRAGMAs
/// such as `PRAGMA version`, while `json_serialize_sql` rejects `PRAGMA ...`.
/// Ensures zero `=` assignment and zero function-call expressions in arguments.
fn is_strict_safe_pragma(
    sql: &str,
    cls: &SqlClassification,
    c_type: libduckdb_sys::duckdb_statement_type,
) -> bool {
    if cls.statements.first() != Some(&StatementKind::Query) || sql.contains('=') {
        return false;
    }
    let type_ok = c_type == libduckdb_sys::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_PRAGMA
        || c_type == libduckdb_sys::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_SELECT;
    if !type_ok {
        return false;
    }
    let toks = leading_keywords(sql, 6);
    if toks.first().map(|s| s.as_str()) != Some("PRAGMA") {
        return false;
    }
    match toks.len() {
        // Bare `PRAGMA version` / `PRAGMA show_tables` / `PRAGMA database_list` etc. (or trailing `;`)
        2 => true,
        3 if toks[2] == ";" => true,
        // `PRAGMA table_info('foo')` — single literal argument only, no nested parens/functions
        _ => {
            if let Some(open) = sql.find('(') {
                if let Some(close) = sql.rfind(')') {
                    let tail = sql[close + 1..].trim().trim_end_matches(';').trim();
                    let inner = sql[open + 1..close].trim();
                    let is_single_quoted = inner.len() >= 2
                        && inner.starts_with('\'')
                        && inner.ends_with('\'')
                        && !inner[1..inner.len() - 1].contains('(');
                    let is_plain_ident = !inner.is_empty()
                        && inner
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'"' || b == b'.');
                    return tail.is_empty() && (is_single_quoted || is_plain_ident);
                }
            }
            false
        }
    }
}

#[derive(Clone)]
struct ViewEntry {
    database_name: String,
    schema_name: String,
    view_name: String,
    sql: String,
}

#[derive(Clone)]
struct MacroEntry {
    function_type: String,
    macro_definition: String,
}

/// Inspect the SQL AST (via `json_serialize_sql`) AND recursively expand all referenced
/// views (`duckdb_views()`) and user macros (`duckdb_functions()`) on `raw` inside the
/// current frozen snapshot. Fails closed on any forbidden side-effecting function, unparseable
/// AST, or excessive nesting depth.
fn verify_ast_no_side_effects(raw: &RawConn, sql: &str) -> Result<(), String> {
    let forbidden_fns = load_forbidden_side_effect_functions(raw)?;
    let views = load_non_internal_views(raw)?;
    let macros = load_non_internal_macros(raw)?;

    let mut visited_views: HashSet<String> = HashSet::new();
    let mut visited_macros: HashSet<String> = HashSet::new();

    inspect_select_sql_recursive(
        raw,
        sql,
        &forbidden_fns,
        &views,
        &macros,
        &mut visited_views,
        &mut visited_macros,
        0,
    )
}

#[allow(clippy::too_many_arguments)]
fn inspect_select_sql_recursive(
    raw: &RawConn,
    sql: &str,
    forbidden_fns: &HashSet<String>,
    views: &[ViewEntry],
    macros: &HashMap<String, Vec<MacroEntry>>,
    visited_views: &mut HashSet<String>,
    visited_macros: &mut HashSet<String>,
    depth: usize,
) -> Result<(), String> {
    if depth > MAX_AST_EXPANSION_DEPTH {
        return Err(
            "PERMISSION_DENIED: View/macro nesting depth exceeded read-only verification limit"
                .to_string(),
        );
    }

    let ast_json = serialize_sql_ast(raw, sql)?;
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
        &parsed,
        &empty_ctes,
        forbidden_fns,
        &mut referenced_tables,
        &mut referenced_fns,
    )?;

    // Recursively inspect any user-defined scalar or table macros invoked by this query
    for fn_name in referenced_fns {
        if let Some(entries) = macros.get(&fn_name) {
            if visited_macros.insert(fn_name.clone()) {
                for m in entries {
                    let macro_sql = if m.function_type.eq_ignore_ascii_case("table_macro") {
                        m.macro_definition.clone()
                    } else {
                        format!("SELECT {}", m.macro_definition)
                    };
                    inspect_select_sql_recursive(
                        raw,
                        &macro_sql,
                        forbidden_fns,
                        views,
                        macros,
                        visited_views,
                        visited_macros,
                        depth + 1,
                    )?;
                }
            }
        }
    }

    // Recursively inspect every referenced view in the SAME frozen snapshot
    for (cat, sch, tbl) in referenced_tables {
        let tbl_lc = tbl.to_ascii_lowercase();
        let sch_lc = sch.to_ascii_lowercase();
        let cat_lc = cat.to_ascii_lowercase();

        for v in views {
            if v.view_name.to_ascii_lowercase() != tbl_lc {
                continue;
            }
            if !sch_lc.is_empty() && v.schema_name.to_ascii_lowercase() != sch_lc {
                continue;
            }
            if !cat_lc.is_empty() && v.database_name.to_ascii_lowercase() != cat_lc {
                continue;
            }
            let key = format!(
                "{}.{}.{}",
                v.database_name.to_ascii_lowercase(),
                v.schema_name.to_ascii_lowercase(),
                v.view_name.to_ascii_lowercase()
            );
            if visited_views.insert(key) {
                let body = extract_view_select_body(&v.sql).ok_or_else(|| {
                    format!(
                        "PERMISSION_DENIED: Cannot extract SELECT body of referenced view '{}'",
                        v.view_name
                    )
                })?;
                inspect_select_sql_recursive(
                    raw,
                    body,
                    forbidden_fns,
                    views,
                    macros,
                    visited_views,
                    visited_macros,
                    depth + 1,
                )?;
            }
        }
    }

    Ok(())
}

fn walk_ast_value(
    val: &serde_json::Value,
    active_ctes: &HashSet<String>,
    forbidden_fns: &HashSet<String>,
    referenced_tables: &mut Vec<(String, String, String)>,
    referenced_fns: &mut Vec<String>,
) -> Result<(), String> {
    match val {
        serde_json::Value::Array(arr) => {
            for item in arr {
                walk_ast_value(item, active_ctes, forbidden_fns, referenced_tables, referenced_fns)?;
            }
        }
        serde_json::Value::Object(map) => {
            // Check function calls (scalar, aggregate, window, table functions)
            if map.get("class").and_then(|v| v.as_str()) == Some("FUNCTION") {
                if let Some(fn_name) = map.get("function_name").and_then(|v| v.as_str()) {
                    let lc = fn_name.to_ascii_lowercase();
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

            // Handle CTE scope properly:
            // 1. Always walk every CTE definition query BEFORE shielding its name.
            // 2. Extend `next_ctes` with CTE names defined on this node for its sibling fields.
            let mut next_ctes_owned: Option<HashSet<String>> = None;
            if let Some(cte_entries) = map
                .get("cte_map")
                .and_then(|m| m.get("map"))
                .and_then(|a| a.as_array())
            {
                if !cte_entries.is_empty() {
                    let mut extended = active_ctes.clone();
                    for entry in cte_entries {
                        // First walk the CTE's own query with the outer CTE scope (plus prior CTEs)
                        walk_ast_value(
                            entry,
                            &extended,
                            forbidden_fns,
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
                    continue; // Already walked above with exact scoping
                }
                walk_ast_value(v, child_ctes, forbidden_fns, referenced_tables, referenced_fns)?;
            }
        }
        _ => {}
    }
    Ok(())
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

fn serialize_sql_ast(raw: &RawConn, sql: &str) -> Result<String, String> {
    let rows = query_string_rows_raw(
        raw,
        "SELECT CAST(json_serialize_sql(?) AS VARCHAR)",
        &[DuckValue::Text(sql.to_string())],
    )?;
    rows.into_iter()
        .next()
        .and_then(|mut r| r.pop())
        .flatten()
        .ok_or_else(|| "json_serialize_sql returned no rows".to_string())
}

fn load_forbidden_side_effect_functions(raw: &RawConn) -> Result<HashSet<String>, String> {
    let mut set: HashSet<String> = ALWAYS_FORBIDDEN_FUNCTIONS
        .iter()
        .map(|s| s.to_string())
        .collect();
    let allowlist: HashSet<&str> = SAFE_VOLATILE_READONLY_FUNCTIONS.iter().copied().collect();

    let rows = query_string_rows_raw(
        raw,
        "SELECT DISTINCT lower(function_name) FROM duckdb_functions() WHERE has_side_effects = true",
        &[],
    )?;
    for mut row in rows {
        if let Some(Some(name)) = row.pop() {
            if !allowlist.contains(name.as_str()) {
                set.insert(name);
            }
        }
    }
    Ok(set)
}

fn load_non_internal_views(raw: &RawConn) -> Result<Vec<ViewEntry>, String> {
    let rows = query_string_rows_raw(
        raw,
        "SELECT database_name, schema_name, view_name, sql FROM duckdb_views() WHERE NOT internal",
        &[],
    )?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if row.len() >= 4 {
            if let (Some(db), Some(sch), Some(name), Some(sql)) = (
                row[0].as_ref(),
                row[1].as_ref(),
                row[2].as_ref(),
                row[3].as_ref(),
            ) {
                out.push(ViewEntry {
                    database_name: db.clone(),
                    schema_name: sch.clone(),
                    view_name: name.clone(),
                    sql: sql.clone(),
                });
            }
        }
    }
    Ok(out)
}

fn load_non_internal_macros(raw: &RawConn) -> Result<HashMap<String, Vec<MacroEntry>>, String> {
    let rows = query_string_rows_raw(
        raw,
        "SELECT lower(function_name), function_type, macro_definition FROM duckdb_functions() WHERE NOT internal AND macro_definition IS NOT NULL",
        &[],
    )?;
    let mut map: HashMap<String, Vec<MacroEntry>> = HashMap::new();
    for row in rows {
        if row.len() >= 3 {
            if let (Some(name), Some(ftype), Some(def)) =
                (row[0].as_ref(), row[1].as_ref(), row[2].as_ref())
            {
                map.entry(name.clone()).or_default().push(MacroEntry {
                    function_type: ftype.clone(),
                    macro_definition: def.clone(),
                });
            }
        }
    }
    Ok(map)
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

    let stream = VerifiedArrowStream::from_result(raw, res_guard)?;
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

fn export_logical_types_to_arrow_schema(
    arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options,
    logical_types: &[LogicalTypeGuard],
    names: &[CString],
) -> Result<(Arc<Schema>, FFI_ArrowSchema), String> {
    let mut type_ptrs: Vec<libduckdb_sys::duckdb_logical_type> =
        logical_types.iter().map(|g| g.0).collect();
    let mut name_ptrs: Vec<*const c_char> =
        names.iter().map(|n| n.as_ptr() as *const c_char).collect();
    let mut ffi_schema = FFI_ArrowSchema::empty();

    let mut error_data = unsafe {
        libduckdb_sys::duckdb_to_arrow_schema(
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

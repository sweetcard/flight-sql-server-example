use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::ptr;
use std::sync::Arc;

use arrow::ffi::FFI_ArrowSchema;
use arrow_schema::{DataType, Field, Schema};

use crate::engine::classify::{
    c_stmt_type_is_query, c_stmt_type_is_strictly_readonly, SqlClassification, StatementKind,
};
use crate::engine::{quote_ident, RawConn};

/// Result of zero-side-effect C API statement introspection.
pub struct IntrospectedSchema {
    pub dataset_schema: Arc<Schema>,
    pub parameter_schema: Arc<Schema>,
}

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

/// Native DuckDB C API fail-closed read-only verification (closes P0-01 across Prepare AND Execute).
/// Guarantees:
/// - Rejects 0 or >1 extracted statements in read-only / non-admin mode (zero multi-statement smuggling).
/// - Fails closed if DuckDB prepare fails on anything other than an explicit safe unpreparable query.
/// - Strictly verifies DuckDB's native `duckdb_statement_type` is read-only.
pub fn verify_native_readonly(
    raw_conn: &RawConn,
    sql: &str,
    cls: &SqlClassification,
) -> Result<(), String> {
    let c_sql = CString::new(sql).map_err(|e| format!("SQL contains NUL byte: {e}"))?;
    let mut extracted_ptr: libduckdb_sys::duckdb_extracted_statements = ptr::null_mut();
    let stmt_count = unsafe {
        libduckdb_sys::duckdb_extract_statements(raw_conn.as_ptr(), c_sql.as_ptr(), &mut extracted_ptr)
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
            raw_conn.as_ptr(),
            extracted_ptr,
            0,
            &mut prepared_ptr,
        )
    };
    let _prepared = PreparedGuard(prepared_ptr);

    if prep_state != libduckdb_sys::DuckDBSuccess || prepared_ptr.is_null() {
        let err_msg = unsafe {
            let err_ptr = libduckdb_sys::duckdb_prepare_error(prepared_ptr);
            if err_ptr.is_null() {
                "Unknown DuckDB prepare error".to_string()
            } else {
                CStr::from_ptr(err_ptr).to_string_lossy().into_owned()
            }
        };
        let lower = err_msg.to_ascii_lowercase();
        let is_missing_obj = lower.contains("does not exist")
            || lower.contains("catalog error")
            || lower.contains("binder error");
        let is_unpreparable_syntax = lower.contains("not implemented")
            || lower.contains("cannot prepare")
            || lower.contains("pivot");

        // P0-01 fail-closed:
        // - Missing-object / catalog / binder / permission errors MUST NEVER pass here so caller
        //   syncs and re-verifies natively (or rejects)!
        // - Only genuine DuckDB unpreparable read-only syntax (e.g. PIVOT/UNPIVOT) with C-API
        //   confirmed stmt_count == 1 AND zero mutating/admin keywords outside literals may proceed.
        if !is_missing_obj
            && is_unpreparable_syntax
            && cls.kind == StatementKind::Query
            && cls.statement_count == 1
            && cls.is_read_only_unpreparable_candidate
            && has_no_mutation_keywords(sql)
        {
            return Ok(());
        }
        return Err(err_msg);
    }

    let c_type = unsafe { libduckdb_sys::duckdb_prepared_statement_type(prepared_ptr) };
    let is_safe_pragma = c_type
        == libduckdb_sys::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_PRAGMA
        && cls.statements.first() == Some(&StatementKind::Query);
    if !c_stmt_type_is_strictly_readonly(c_type) && !is_safe_pragma {
        return Err(
            "PERMISSION_DENIED: Non-read-only SQL statement rejected by native parser".to_string(),
        );
    }
    Ok(())
}

/// Strict token scanner verifying zero mutating/admin SQL keywords exist outside string literals,
/// quoted identifiers, and SQL comments (hardens the unpreparable read-only fallback, P0-01).
pub fn has_no_mutation_keywords(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;

    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment (nested)
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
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
            continue;
        }
        // Single-quoted string literal
        if b == b'\'' {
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
            continue;
        }
        // Double-quoted identifier
        if b == b'"' {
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
            continue;
        }
        // Dollar-quoted literal ($tag$...$tag$)
        if b == b'$' {
            let mut j = i + 1;
            while j < len && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                j += 1;
            }
            if j < len && bytes[j] == b'$' {
                let tag = &bytes[i..=j];
                i = j + 1;
                while i + tag.len() <= len {
                    if &bytes[i..i + tag.len()] == tag {
                        i += tag.len();
                        break;
                    }
                    i += 1;
                }
                continue;
            }
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = sql[start..i].to_ascii_uppercase();
            if matches!(
                word.as_str(),
                "INSERT"
                    | "UPDATE"
                    | "DELETE"
                    | "MERGE"
                    | "CREATE"
                    | "DROP"
                    | "ALTER"
                    | "TRUNCATE"
                    | "COPY"
                    | "ATTACH"
                    | "DETACH"
                    | "PRAGMA"
                    | "CALL"
                    | "SET"
                    | "RESET"
                    | "EXPORT"
                    | "IMPORT"
                    | "CHECKPOINT"
                    | "VACUUM"
                    | "LOAD"
                    | "INSTALL"
                    | "BEGIN"
                    | "COMMIT"
                    | "ROLLBACK"
                    | "ANALYZE"
                    | "COMMENT"
            ) {
                return false;
            }
            continue;
        }
        i += 1;
    }
    true
}

/// Introspect both dataset_schema and parameter_schema using DuckDB's native C API
/// (`duckdb_extract_statements` + `duckdb_prepare_extracted_statement` + `duckdb_to_arrow_schema`).
///
/// Guarantees:
/// 1. ZERO side effects: `duckdb_extract_statements` only parses; only index 0 is prepared (never executed).
/// 2. 100% Arrow schema fidelity with `ArrowStream::get_schema()` (respects `TimeZone`, `arrow_output_version='1.0'`,
///    `LIST`, `STRUCT`, `MAP`, `DECIMAL`, `ENUM`, `TIMESTAMP_TZ`, etc.).
/// 3. Explicitly rejects bare `VARIANT` output columns with an actionable message (`CAST(... AS JSON)`).
/// 4. Returns empty `dataset_schema` for DDL/DML/COPY/SECRET (unless `RETURNING`), so JDBC 16 routes updates properly.
pub fn introspect_prepared_schemas(
    raw_conn: &RawConn,
    sql: &str,
    cls: &SqlClassification,
    enforce_readonly_native: bool,
) -> Result<IntrospectedSchema, String> {
    let c_sql = CString::new(sql).map_err(|e| format!("SQL contains NUL byte: {e}"))?;

    // Step 1: Parse into extracted statements (ZERO execution, even for multi-statement SQL)
    let mut extracted_ptr: libduckdb_sys::duckdb_extracted_statements = ptr::null_mut();
    let stmt_count = unsafe {
        libduckdb_sys::duckdb_extract_statements(raw_conn.as_ptr(), c_sql.as_ptr(), &mut extracted_ptr)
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

    // P0-01 defense-in-depth: When read-only/non-admin native enforcement is active,
    // fail closed on ANY multi-statement batch (never skip unpreparable trailing statements!).
    if enforce_readonly_native && stmt_count > 1 {
        return Err(
            "PERMISSION_DENIED: Multi-statement SQL batches are not permitted in read-only / non-admin mode"
                .to_string(),
        );
    }

    // For DDL / COMMENT / COPY TO / SECRET / SET / TRANSACTION, never rely on dataset_schema
    // (JDBC 16 treats empty dataset_schema as an update statement and routes to DoPutPreparedStatementUpdate).
    // Still prepare if it might have '?' parameters (e.g. DML).
    let skip_dataset_schema = matches!(
        cls.kind,
        StatementKind::CatalogDdl
            | StatementKind::TempDdl
            | StatementKind::PhysicalTableDdl
            | StatementKind::CopyTo
            | StatementKind::SecretDdl
            | StatementKind::SessionSet
            | StatementKind::Transaction
    ) || (cls.kind == StatementKind::Dml && !cls.has_returning);

    // For DDL/COMMENT/COPY/SECRET without params, we already validated syntax via duckdb_extract_statements!
    if matches!(
        cls.kind,
        StatementKind::CatalogDdl
            | StatementKind::TempDdl
            | StatementKind::PhysicalTableDdl
            | StatementKind::CopyTo
            | StatementKind::SecretDdl
            | StatementKind::SessionSet
            | StatementKind::Transaction
    ) {
        return Ok(IntrospectedSchema {
            dataset_schema: Arc::new(Schema::empty()),
            parameter_schema: Arc::new(Schema::empty()),
        });
    }

    // Step 2: Prepare statement 0 via C API (zero execution)
    let mut prepared_ptr: libduckdb_sys::duckdb_prepared_statement = ptr::null_mut();
    let prep_state = unsafe {
        libduckdb_sys::duckdb_prepare_extracted_statement(
            raw_conn.as_ptr(),
            extracted_ptr,
            0,
            &mut prepared_ptr,
        )
    };
    let _prepared = PreparedGuard(prepared_ptr);

    if prep_state != libduckdb_sys::DuckDBSuccess || prepared_ptr.is_null() {
        let err_msg = unsafe {
            let err_ptr = libduckdb_sys::duckdb_prepare_error(prepared_ptr);
            if err_ptr.is_null() {
                "Unknown DuckDB prepare error".to_string()
            } else {
                CStr::from_ptr(err_ptr).to_string_lossy().into_owned()
            }
        };
        return Err(err_msg);
    }

    let c_stmt_type = unsafe { libduckdb_sys::duckdb_prepared_statement_type(prepared_ptr) };

    // P0-01 defense-in-depth for statement 0 using the already-prepared handle
    if enforce_readonly_native {
        let is_safe_pragma = c_stmt_type
            == libduckdb_sys::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_PRAGMA
            && cls.statements.first() == Some(&StatementKind::Query);
        if !c_stmt_type_is_strictly_readonly(c_stmt_type) && !is_safe_pragma {
            return Err(
                "PERMISSION_DENIED: Non-read-only SQL statement rejected by native parser"
                    .to_string(),
            );
        }
    }

    // Obtain DuckDB's connection Arrow options (includes TimeZone & arrow_output_version='1.0')
    let mut arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options = ptr::null_mut();
    unsafe {
        libduckdb_sys::duckdb_connection_get_arrow_options(raw_conn.as_ptr(), &mut arrow_opts_ptr);
    }
    let _arrow_opts = ArrowOptionsGuard(arrow_opts_ptr);

    // Step 3: Build dataset_schema via duckdb_to_arrow_schema (unless non-query update)
    let is_query_type = c_stmt_type_is_query(c_stmt_type) || cls.has_returning;
    let dataset_schema = if skip_dataset_schema || (!is_query_type && !cls.is_read_only_unpreparable_candidate) {
        Arc::new(Schema::empty())
    } else {
        let col_count =
            unsafe { libduckdb_sys::duckdb_prepared_statement_column_count(prepared_ptr) } as usize;
        if col_count == 0 {
            if cls.is_read_only_unpreparable_candidate {
                // Dynamic queries such as PIVOT/UNPIVOT prepare with 0 columns because output
                // column names depend on runtime data; fall back to execute-and-spool once.
                return Err("Dynamic query output schema is unknown at prepare time".to_string());
            }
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
                        libduckdb_sys::duckdb_free(name_ptr as *mut std::ffi::c_void);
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
                names.push(CString::new(name_str).unwrap_or_else(|_| CString::new(format!("col{i}")).unwrap()));
                logical_types.push(guard);
            }

            export_logical_types_to_arrow_schema(arrow_opts_ptr, &logical_types, &names)?
        }
    };

    // Step 4: Build parameter_schema
    let param_count = unsafe { libduckdb_sys::duckdb_nparams(prepared_ptr) } as usize;
    let parameter_schema = if param_count == 0 {
        Arc::new(Schema::empty())
    } else {
        let mut fields = Vec::with_capacity(param_count);
        for i in 0..param_count {
            let field_name = format!("{i}");
            let lt = unsafe { libduckdb_sys::duckdb_param_logical_type(prepared_ptr, (i + 1) as u64) };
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
                    match export_logical_types_to_arrow_schema(
                        arrow_opts_ptr,
                        &[guard],
                        &[cname],
                    ) {
                        Ok(s) if !s.fields().is_empty() => s.field(0).data_type().clone(),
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

/// Convert a slice of DuckDB logical types + names into an Arrow `Schema` via `duckdb_to_arrow_schema`.
fn export_logical_types_to_arrow_schema(
    arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options,
    logical_types: &[LogicalTypeGuard],
    names: &[CString],
) -> Result<Arc<Schema>, String> {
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

    if !error_data.is_null() {
        let has_err = unsafe { libduckdb_sys::duckdb_error_data_has_error(error_data) };
        let msg = if has_err {
            unsafe {
                let p = libduckdb_sys::duckdb_error_data_message(error_data);
                if p.is_null() {
                    "duckdb_to_arrow_schema failed".to_string()
                } else {
                    CStr::from_ptr(p).to_string_lossy().into_owned()
                }
            }
        } else {
            String::new()
        };
        unsafe { libduckdb_sys::duckdb_destroy_error_data(&mut error_data) };
        if has_err {
            return Err(msg);
        }
    }

    let schema = Schema::try_from(&ffi_schema)
        .map_err(|e| format!("Failed to import DuckDB Arrow schema: {e}"))?;
    Ok(Arc::new(schema))
}

/// Introspect a table/view's Arrow schema for `CommandGetTables(include_schema=true)`.
/// Never executes the view scan (uses `SELECT * FROM <cat>.<sch>.<tbl> LIMIT 0` prepared via C API).
pub fn introspect_table_schema(
    raw_conn: &RawConn,
    catalog: Option<&str>,
    schema: Option<&str>,
    table: &str,
) -> Result<Arc<Schema>, String> {
    let mut qualified = String::new();
    if let Some(c) = catalog.filter(|s| !s.is_empty()) {
        qualified.push_str(&quote_ident(c));
        qualified.push('.');
    }
    if let Some(s) = schema.filter(|s| !s.is_empty()) {
        qualified.push_str(&quote_ident(s));
        qualified.push('.');
    }
    qualified.push_str(&quote_ident(table));

    let sql = format!("SELECT * FROM {qualified} LIMIT 0");
    let cls = crate::engine::classify::classify_sql(&sql);
    let info = introspect_prepared_schemas(raw_conn, &sql, &cls, true)?;
    Ok(info.dataset_schema)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{classify::classify_sql, Engine, EngineConfig};

    #[test]
    fn test_schema_matches_timezone_and_complex_types() {
        let engine = Engine::open(EngineConfig {
            timezone: "Asia/Shanghai".into(),
            ..Default::default()
        })
        .unwrap();
        let raw = engine.open_raw_connection().unwrap();

        let sql = "SELECT CURRENT_TIMESTAMP::TIMESTAMPTZ AS ts, [1,2,3] AS arr, {'a': 1, 'b': 'x'} AS st, MAP {'k': 10} AS mp, 12.34::DECIMAL(10,2) AS dec_v";
        let cls = classify_sql(sql);
        let res = introspect_prepared_schemas(&raw, sql, &cls, true).unwrap();

        assert_eq!(res.dataset_schema.fields().len(), 5);
        // Must match DuckDB's actual Arrow output (Asia/Shanghai or UTC matching session setting, NOT hardcoded mismatch)
        let conn = engine.open_dedicated_connection().unwrap();
        let mut stmt = conn.prepare(sql).unwrap();
        let stream = stmt.stream_arrow([]).unwrap();
        let actual_schema = stream.get_schema();
        assert_eq!(res.dataset_schema.fields(), actual_schema.fields());
    }

    #[test]
    fn test_prepare_ddl_has_zero_side_effects() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();

        let sql = "CREATE TABLE should_not_exist (id INT)";
        let cls = classify_sql(sql);
        let res = introspect_prepared_schemas(&raw, sql, &cls, false).unwrap();
        assert!(res.dataset_schema.fields().is_empty());

        let conn = engine.open_dedicated_connection().unwrap();
        assert!(conn.execute_batch("SELECT * FROM should_not_exist").is_err());
    }

    #[test]
    fn test_variant_rejected_with_guidance() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();

        let sql = "SELECT 42::VARIANT AS v";
        let cls = classify_sql(sql);
        let err = introspect_prepared_schemas(&raw, sql, &cls, true).err().unwrap();
        assert!(err.contains("VARIANT") && err.contains("CAST"));
    }

    #[test]
    fn test_p0_01_native_readonly_blocks_multi_statement_smuggle() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();

        let sql = "SELECT 1; CREATE VIEW smuggled AS SELECT 1";
        let cls = classify_sql(sql);
        let err = introspect_prepared_schemas(&raw, sql, &cls, true).err().unwrap();
        assert!(err.contains("PERMISSION_DENIED"), "unexpected error: {err}");
    }
}

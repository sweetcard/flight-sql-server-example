use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::ptr;
use std::sync::Arc;

use arrow::ffi::FFI_ArrowSchema;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema};

use crate::engine::classify::{
    c_stmt_type_is_query, c_stmt_type_is_strictly_readonly, SqlClassification, StatementKind,
};
use crate::engine::params::{validate_schema_nesting_and_bytes, MAX_SCHEMA_NESTING_DEPTH};
#[cfg(test)]
use crate::engine::readonly_exec::prepare_and_verify_readonly;
use crate::engine::readonly_exec::ReadOnlyTxnRollbackGuard;
use crate::engine::readonly_exec::{prepare_and_verify_readonly_with_cache, ReadOnlySnapshotCache};
use crate::engine::spool::{MemoryBudget, MemoryReservation};
use crate::engine::{quote_ident, RawConn};

/// Result of zero-side-effect C API statement introspection, coupled to its resident
/// `MemoryReservation` (FA-P1-04).
pub struct IntrospectedSchema {
    pub dataset_schema: Arc<Schema>,
    pub parameter_schema: Arc<Schema>,
    pub schema_reservation: MemoryReservation,
}

const MAX_OUTPUT_COLUMNS: usize = 4096;
const MAX_COLUMN_NAME_BYTES: usize = 65_536;
const MAX_SCHEMA_RESIDENT_BYTES: usize = 4 * 1024 * 1024;

pub(crate) fn check_output_columns(count: usize) -> Result<(), String> {
    if count > MAX_OUTPUT_COLUMNS {
        return Err(format!(
            "RESOURCE_EXHAUSTED: output exceeds {MAX_OUTPUT_COLUMNS} columns"
        ));
    }
    Ok(())
}

pub(super) fn check_name_len(len: usize) -> Result<usize, String> {
    if len > MAX_COLUMN_NAME_BYTES {
        return Err(format!(
            "RESOURCE_EXHAUSTED: column name exceeds {MAX_COLUMN_NAME_BYTES} bytes"
        ));
    }
    Ok(len)
}

// Prepared and nested names are allocated by DuckDB. Result column names are borrowed.
struct OwnedName(*const c_char);
impl Drop for OwnedName {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { libduckdb_sys::duckdb_free(self.0 as *mut std::ffi::c_void) };
        }
    }
}
impl OwnedName {
    fn len(&self) -> Result<usize, String> {
        check_name_len(if self.0.is_null() {
            16
        } else {
            unsafe { CStr::from_ptr(self.0).to_bytes().len() }
        })
    }
}

pub(crate) fn actual_arrow_schema_resident_bytes(schema: &Schema) -> Result<usize, String> {
    if schema.fields().is_empty() && schema.metadata().is_empty() {
        return Ok(0);
    }
    let base =
        validate_schema_nesting_and_bytes(schema).map_err(|e| format!("INVALID_ARGUMENT: {e}"))?;
    let bytes = base.saturating_add(schema.fields().len());
    if bytes > MAX_SCHEMA_RESIDENT_BYTES {
        return Err(format!(
            "RESOURCE_EXHAUSTED: Arrow schema exceeds {MAX_SCHEMA_RESIDENT_BYTES} bytes"
        ));
    }
    Ok(bytes)
}

/// Adjust a post-export `MemoryReservation` to retain the EXACT imported resident byte footprint
/// (shrinking excess transient export scratch, or reserving the delta if actual
/// resident metadata exceeds current reservation).
pub(crate) fn adjust_schema_reservation_after_import(
    export_res: &mut MemoryReservation,
    actual_resident: usize,
) -> Result<(), String> {
    let current = export_res.bytes();
    if actual_resident > current {
        export_res
            .reserve_more(actual_resident - current)
            .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
    } else {
        export_res.shrink_to(actual_resident);
    }
    Ok(())
}

/// Estimate visible field names and structure using public type descriptors.
/// Extended metadata such as CRS is only visible after Arrow schema import.
pub(crate) fn estimate_duckdb_logical_type_schema_bytes(
    lt: libduckdb_sys::duckdb_logical_type,
    depth: usize,
) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "INVALID_ARGUMENT: Arrow schema nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    if lt.is_null() {
        return Ok(32);
    }
    let type_id = unsafe { libduckdb_sys::duckdb_get_type_id(lt) };
    match type_id {
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_STRUCT => {
            let count = unsafe { libduckdb_sys::duckdb_struct_type_child_count(lt) } as usize;
            let mut sum = 64usize;
            for i in 0..count {
                let cname_len = OwnedName(unsafe {
                    libduckdb_sys::duckdb_struct_type_child_name(lt, i as u64)
                })
                .len()?
                .max(16);
                let child_lt =
                    unsafe { libduckdb_sys::duckdb_struct_type_child_type(lt, i as u64) };
                let child_guard = LogicalTypeGuard(child_lt);
                let child_b = estimate_duckdb_logical_type_schema_bytes(child_guard.0, depth + 1)?;
                sum = sum
                    .checked_add(cname_len)
                    .and_then(|v| v.checked_add(96))
                    .and_then(|v| v.checked_add(child_b))
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: Struct schema size overflow".to_string())?;
            }
            Ok(sum)
        }
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UNION => {
            let count = unsafe { libduckdb_sys::duckdb_union_type_member_count(lt) } as usize;
            let mut sum = 64usize;
            for i in 0..count {
                let mname_len = OwnedName(unsafe {
                    libduckdb_sys::duckdb_union_type_member_name(lt, i as u64)
                })
                .len()?;
                let member_lt =
                    unsafe { libduckdb_sys::duckdb_union_type_member_type(lt, i as u64) };
                let member_guard = LogicalTypeGuard(member_lt);
                let member_b =
                    estimate_duckdb_logical_type_schema_bytes(member_guard.0, depth + 1)?;
                sum = sum
                    .checked_add(mname_len)
                    .and_then(|v| v.checked_add(96))
                    .and_then(|v| v.checked_add(member_b))
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: Union schema size overflow".to_string())?;
            }
            Ok(sum)
        }
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_LIST => {
            let child_lt = unsafe { libduckdb_sys::duckdb_list_type_child_type(lt) };
            let child_guard = LogicalTypeGuard(child_lt);
            let child_b = estimate_duckdb_logical_type_schema_bytes(child_guard.0, depth + 1)?;
            child_b
                .checked_add(64)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: List schema size overflow".to_string())
        }
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_ARRAY => {
            let child_lt = unsafe { libduckdb_sys::duckdb_array_type_child_type(lt) };
            let child_guard = LogicalTypeGuard(child_lt);
            let child_b = estimate_duckdb_logical_type_schema_bytes(child_guard.0, depth + 1)?;
            child_b
                .checked_add(64)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Array schema size overflow".to_string())
        }
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_MAP => {
            let key_guard =
                LogicalTypeGuard(unsafe { libduckdb_sys::duckdb_map_type_key_type(lt) });
            let val_guard =
                LogicalTypeGuard(unsafe { libduckdb_sys::duckdb_map_type_value_type(lt) });
            let kb = estimate_duckdb_logical_type_schema_bytes(key_guard.0, depth + 1)?;
            let vb = estimate_duckdb_logical_type_schema_bytes(val_guard.0, depth + 1)?;
            kb.checked_add(vb)
                .and_then(|v| v.checked_add(128))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Map schema size overflow".to_string())
        }
        _ => Ok(32),
    }
}

/// Conservative working allowance for schema conversion. Only the imported Arrow
/// fields and metadata are retained against the execution budget.
pub(crate) fn reserve_duckdb_column_pre_export(
    export_res: &mut MemoryReservation,
    name_len: usize,
    lt: libduckdb_sys::duckdb_logical_type,
) -> Result<(), String> {
    check_name_len(name_len)?;
    let nested_b = estimate_duckdb_logical_type_schema_bytes(lt, 0)?;
    let col_base = name_len
        .checked_add(1)
        .and_then(|v| v.checked_add(64))
        .and_then(|v| v.checked_add(nested_b))
        .ok_or_else(|| "RESOURCE_EXHAUSTED: Column schema byte count overflow".to_string())?;
    let export_peak = col_base.checked_mul(5).ok_or_else(|| {
        "RESOURCE_EXHAUSTED: Column schema export reservation overflow".to_string()
    })?;
    export_res
        .reserve_more(export_peak)
        .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
    Ok(())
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

/// RAII guard for `duckdb_param_logical_type` (accepts null pointers cleanly; guarantees
/// `duckdb_destroy_logical_type` runs on EVERY early-return error path including budget and
/// nesting-depth rejections — closes FA-P1-04 R10 §2.2!).
pub(crate) struct ParamLogicalTypeGuard {
    pub(crate) ptr: libduckdb_sys::duckdb_logical_type,
    #[cfg(test)]
    budget: Arc<MemoryBudget>,
}

impl ParamLogicalTypeGuard {
    pub(crate) fn new(ptr: libduckdb_sys::duckdb_logical_type, budget: &Arc<MemoryBudget>) -> Self {
        #[cfg(test)]
        if !ptr.is_null() {
            budget.record_param_lt_acquired();
        }
        #[cfg(not(test))]
        let _ = budget;
        Self {
            ptr,
            #[cfg(test)]
            budget: Arc::clone(budget),
        }
    }
}

impl Drop for ParamLogicalTypeGuard {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            unsafe { libduckdb_sys::duckdb_destroy_logical_type(&mut self.ptr) };
            #[cfg(test)]
            self.budget.record_param_lt_destroyed();
        }
    }
}

/// Native DuckDB C API fail-closed read-only verification (closes P0-01 across Prepare AND Execute).
/// Delegates to `readonly_exec::prepare_and_verify_readonly`:
/// - Rejects `EXPLAIN ANALYZE` / `EXPLAIN (... ANALYZE ...)`.
/// - Rejects 0 or >1 extracted statements (zero multi-statement smuggling).
/// - Strictly fails closed on ANY DuckDB prepare failure (zero text-matching fallback).
/// - Verifies native `duckdb_statement_type` AND dynamically inspects the SQL AST + recursively
///   expanded views/macros against `duckdb_functions() WHERE has_side_effects = true`.
#[cfg(test)]
pub fn verify_native_readonly(
    raw_conn: &RawConn,
    sql: &str,
    cls: &SqlClassification,
) -> Result<(), String> {
    let budget = Arc::new(crate::engine::spool::MemoryBudget::new(64 * 1024 * 1024));
    prepare_and_verify_readonly(raw_conn, sql, cls, None, &budget).map(|_| ())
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
    memory_budget: &Arc<MemoryBudget>,
) -> Result<IntrospectedSchema, String> {
    let c_sql = CString::new(sql).map_err(|e| format!("SQL contains NUL byte: {e}"))?;

    // Step 1: Parse into extracted statements (ZERO execution, even for multi-statement SQL)
    let mut extracted_ptr: libduckdb_sys::duckdb_extracted_statements = ptr::null_mut();
    let stmt_count = unsafe {
        libduckdb_sys::duckdb_extract_statements(
            raw_conn.as_ptr(),
            c_sql.as_ptr(),
            &mut extracted_ptr,
        )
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

    // P0-01 + R2-P1-02: Prepared statements strictly allow a SINGLE native SQL statement across
    // ALL paths (readonly, pooled, and RW transactions) so trailing statements are NEVER silently
    // executed during prepare or silently dropped during execution.
    if stmt_count > 1 {
        if enforce_readonly_native {
            return Err(
                "PERMISSION_DENIED: Multi-statement SQL batches are not permitted in read-only / non-admin mode"
                    .to_string(),
            );
        }
        return Err(
            "INVALID_ARGUMENT: Multi-statement SQL is not supported in prepared statements; submit one statement per prepared request or use unparameterized StatementUpdate"
                .to_string(),
        );
    }

    // FA-P1-01: Reject lexical Transaction control immediately before early-return DDL shortcuts.
    // (Note: `StatementKind::Other` falls through to Step 2 below, which prepares index 0 ONCE —
    // avoiding R2-P2-01 double-consume of DuckDB's moved `unique_ptr<SQLStatement>`!)
    if cls.kind == StatementKind::Transaction {
        return Err(
            "INVALID_ARGUMENT: Explicit SQL transaction control is not allowed via user SQL; use Flight SQL BeginTransaction/EndTransaction API"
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
            schema_reservation: MemoryReservation::empty(memory_budget.clone()),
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

    if c_stmt_type == libduckdb_sys::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_TRANSACTION {
        return Err(
            "INVALID_ARGUMENT: Explicit SQL transaction control is not allowed via user SQL; use Flight SQL BeginTransaction/EndTransaction API"
                .to_string(),
        );
    }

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

    let is_query_type = c_stmt_type_is_query(c_stmt_type) || cls.has_returning;
    import_prepared_schemas(
        raw_conn,
        prepared_ptr,
        memory_budget,
        skip_dataset_schema || (!is_query_type && !cls.is_read_only_unpreparable_candidate),
        cls.is_read_only_unpreparable_candidate,
    )
}

pub(super) fn import_prepared_schemas(
    raw_conn: &RawConn,
    prepared_ptr: libduckdb_sys::duckdb_prepared_statement,
    memory_budget: &Arc<MemoryBudget>,
    skip_dataset: bool,
    dynamic: bool,
) -> Result<IntrospectedSchema, String> {
    // Obtain DuckDB's connection Arrow options (includes TimeZone & arrow_output_version='1.0')
    let mut arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options = ptr::null_mut();
    unsafe {
        libduckdb_sys::duckdb_connection_get_arrow_options(raw_conn.as_ptr(), &mut arrow_opts_ptr);
    }
    let _arrow_opts = ArrowOptionsGuard(arrow_opts_ptr);

    // Step 3: Build dataset_schema via duckdb_to_arrow_schema with incremental pre-export
    // `MemoryBudget` admission on EVERY column BEFORE copying names or invoking C API (FA-P1-04).
    let mut export_res = MemoryReservation::empty(memory_budget.clone());
    let dataset_schema = if skip_dataset {
        Arc::new(Schema::empty())
    } else {
        let col_count =
            unsafe { libduckdb_sys::duckdb_prepared_statement_column_count(prepared_ptr) } as usize;
        check_output_columns(col_count)?;
        if col_count == 0 {
            if dynamic {
                // Dynamic queries such as PIVOT/UNPIVOT prepare with 0 columns because output
                // column names depend on runtime data; fall back to execute-and-spool once.
                return Err("Dynamic query output schema is unknown at prepare time".to_string());
            }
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
                let name = OwnedName(unsafe {
                    libduckdb_sys::duckdb_prepared_statement_column_name(prepared_ptr, i as u64)
                });
                reserve_duckdb_column_pre_export(&mut export_res, name.len()?, guard.0)?;
                let name_str = if name.0.is_null() {
                    format!("col{i}")
                } else {
                    unsafe {
                        CStr::from_ptr(name.0)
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

            let raw_types: Vec<libduckdb_sys::duckdb_logical_type> =
                logical_types.iter().map(|g| g.0).collect();
            let schema = export_logical_types_to_arrow_schema(
                raw_conn,
                arrow_opts_ptr,
                &raw_types,
                &names,
                Some(memory_budget),
            )?;
            drop(names);
            drop(logical_types);
            schema
        }
    };

    let dataset_bytes = actual_arrow_schema_resident_bytes(&dataset_schema)?;
    adjust_schema_reservation_after_import(&mut export_res, dataset_bytes)?;

    // Step 4: Build parameter_schema (incrementally budgeted; RAII guard constructed IMMEDIATELY
    // upon acquiring `duckdb_param_logical_type` so budget/depth errors NEVER leak native handles!)
    let param_count = unsafe { libduckdb_sys::duckdb_nparams(prepared_ptr) } as usize;
    let parameter_schema = if param_count == 0 {
        Arc::new(Schema::empty())
    } else {
        let mut fields = Vec::with_capacity(param_count.min(64));
        let mut param_bytes = 64usize;
        for i in 0..param_count {
            let field_name = format!("{i}");
            let lt_guard = ParamLogicalTypeGuard::new(
                unsafe { libduckdb_sys::duckdb_param_logical_type(prepared_ptr, (i + 1) as u64) },
                memory_budget,
            );
            reserve_duckdb_column_pre_export(&mut export_res, field_name.len(), lt_guard.ptr)?;
            let field = if lt_guard.ptr.is_null() {
                Arc::new(Field::new(field_name, DataType::Utf8, true))
            } else {
                let type_id = unsafe { libduckdb_sys::duckdb_get_type_id(lt_guard.ptr) };
                if type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_INVALID
                    || type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_SQLNULL
                    || type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_ANY
                {
                    Arc::new(Field::new(field_name, DataType::Utf8, true))
                } else {
                    let cname = CString::new(field_name).unwrap();
                    let schema = export_logical_types_to_arrow_schema(
                        raw_conn,
                        arrow_opts_ptr,
                        &[lt_guard.ptr],
                        &[cname],
                        Some(memory_budget),
                    )?;
                    schema
                        .fields()
                        .first()
                        .cloned()
                        .ok_or("Missing Arrow parameter field")?
                }
            };
            param_bytes = param_bytes.saturating_add(
                crate::engine::params::validate_field_nesting_and_bytes(&field, 0)
                    .map_err(|e| format!("INVALID_ARGUMENT: {e}"))?
                    .saturating_add(1),
            );
            if param_bytes > MAX_SCHEMA_RESIDENT_BYTES {
                return Err("RESOURCE_EXHAUSTED: parameter schema exceeds 4 MiB".into());
            }
            adjust_schema_reservation_after_import(
                &mut export_res,
                dataset_bytes.saturating_add(param_bytes),
            )?;
            fields.push(field);
        }
        Arc::new(Schema::new(fields))
    };

    let total =
        dataset_bytes.saturating_add(actual_arrow_schema_resident_bytes(&parameter_schema)?);
    adjust_schema_reservation_after_import(&mut export_res, total)?;

    Ok(IntrospectedSchema {
        dataset_schema,
        parameter_schema,
        schema_reservation: export_res,
    })
}

/// Convert a slice of DuckDB logical types + names into an Arrow `Schema` via `duckdb_to_arrow_schema`.
pub(super) fn export_logical_types_to_arrow_schema(
    raw_conn: &RawConn,
    arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options,
    logical_types: &[libduckdb_sys::duckdb_logical_type],
    names: &[CString],
    memory_budget: Option<&Arc<MemoryBudget>>,
) -> Result<Arc<Schema>, String> {
    let mut type_ptrs: Vec<libduckdb_sys::duckdb_logical_type> = logical_types.to_vec();
    let mut name_ptrs: Vec<*const c_char> =
        names.iter().map(|n| n.as_ptr() as *const c_char).collect();
    // Retry only schema conversion, never prepare, execute or fetch. Each attempt
    // owns a fresh FFI schema and destroys its own error data before any SQL.
    let mut export = || -> Result<Arc<Schema>, String> {
        let mut ffi_schema = FFI_ArrowSchema::empty();

        #[cfg(test)]
        if let Some(b) = memory_budget {
            b.record_arrow_schema_export();
        }
        #[cfg(not(test))]
        let _ = memory_budget;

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
    };
    match export() {
        // Some builds return the same missing-transaction diagnostic in JSON.
        Err(msg)
            if msg.contains("No active transaction")
                || msg.contains(
                    "TransactionContext::ActiveTransaction called without active transaction",
                ) =>
        {
            let txn = ReadOnlyTxnRollbackGuard::begin(raw_conn)?;
            let retried = export();
            txn.rollback()?;
            retried
        }
        result => result,
    }
}

/// Normalize an Arrow `Schema` to the exact wire schema emitted by `arrow_flight::encode::FlightDataEncoder`
/// under its default `DictionaryHandling::Hydrate` mode (recursively stripping `DataType::Dictionary`
/// wrappers to their value types across `List`, `LargeList`, `ListView`, `LargeListView`,
/// `FixedSizeList`, `Struct`, `Union`, `Map`, and `RunEndEncoded`).
///
/// Advertised schemas (`GetFlightInfo`, `CreatePreparedStatement`, `GetTables(include_schema=true)`)
/// MUST match the hydrated DoGet IPC Schema frame byte-for-byte so strict Flight SQL clients
/// (ADBC 1.8, JDBC 16, PyArrow) never reject DuckDB `ENUM` columns with "inconsistent schema".
pub fn hydrate_schema_for_flight(schema: &Schema) -> Schema {
    let fields: Fields = schema
        .fields()
        .iter()
        .map(hydrate_field_for_flight)
        .collect();
    Schema::new(fields).with_metadata(schema.metadata().clone())
}

fn hydrate_field_for_flight(field: &FieldRef) -> Field {
    match field.data_type() {
        DataType::List(inner) => Field::new_list(
            field.name(),
            hydrate_field_for_flight(inner),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        DataType::LargeList(inner) => Field::new_large_list(
            field.name(),
            hydrate_field_for_flight(inner),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        DataType::ListView(inner) => Field::new(
            field.name(),
            DataType::ListView(Arc::new(hydrate_field_for_flight(inner))),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        DataType::LargeListView(inner) => Field::new(
            field.name(),
            DataType::LargeListView(Arc::new(hydrate_field_for_flight(inner))),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        DataType::FixedSizeList(inner, size) => Field::new(
            field.name(),
            DataType::FixedSizeList(Arc::new(hydrate_field_for_flight(inner)), *size),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        DataType::Struct(fields) => {
            let new_fields: Vec<Field> = fields.iter().map(hydrate_field_for_flight).collect();
            Field::new_struct(field.name(), new_fields, field.is_nullable())
                .with_metadata(field.metadata().clone())
        }
        DataType::Union(fields, mode) => {
            let (type_ids, new_fields): (Vec<i8>, Vec<Field>) = fields
                .iter()
                .map(|(type_id, f)| (type_id, hydrate_field_for_flight(f)))
                .unzip();
            Field::new_union(field.name(), type_ids, new_fields, *mode)
                .with_metadata(field.metadata().clone())
        }
        DataType::Dictionary(_, value_type) => {
            let value_field = Field::new(
                field.name(),
                value_type.as_ref().clone(),
                field.is_nullable(),
            );
            hydrate_field_for_flight(&Arc::new(value_field)).with_metadata(field.metadata().clone())
        }
        DataType::RunEndEncoded(run_ends, values) => Field::new(
            field.name(),
            DataType::RunEndEncoded(run_ends.clone(), Arc::new(hydrate_field_for_flight(values))),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        DataType::Map(inner, sorted) => Field::new(
            field.name(),
            DataType::Map(Arc::new(hydrate_field_for_flight(inner)), *sorted),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        _ => field.as_ref().clone(),
    }
}

/// Introspect a table/view's Arrow schema for `CommandGetTables(include_schema=true)`.
/// Never executes the view scan (uses `SELECT * FROM <cat>.<sch>.<tbl> LIMIT 0` prepared via C API).
#[cfg(test)]
pub fn introspect_table_schema(
    raw_conn: &RawConn,
    catalog: Option<&str>,
    schema: Option<&str>,
    table: &str,
) -> Result<Arc<Schema>, String> {
    let _ro_txn = ReadOnlyTxnRollbackGuard::begin(raw_conn)?;
    let budget = Arc::new(crate::engine::spool::MemoryBudget::new(64 * 1024 * 1024));
    let cache = ReadOnlySnapshotCache::new_lazy(budget);
    introspect_table_schema_cached(raw_conn, &cache, catalog, schema, table).map(|(s, _)| s)
}

/// Introspect a table/view's Arrow schema reusing a lazy, pre-copy-budgeted `ReadOnlySnapshotCache`
/// inside an already-open `ReadOnlyTxnRollbackGuard`, returning BOTH the schema and its resident
/// `MemoryReservation` (closes FA-P1-04 & FA-P1-07).
pub fn introspect_table_schema_cached(
    raw_conn: &RawConn,
    cache: &ReadOnlySnapshotCache,
    catalog: Option<&str>,
    schema: Option<&str>,
    table: &str,
) -> Result<(Arc<Schema>, MemoryReservation), String> {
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
    // GetTables only builds this quoted LIMIT 0 from names enumerated in the same
    // frozen snapshot. Physical table schema discovery does not authorize SQL reads.
    if let (Some(db), Some(schema)) = (catalog, schema) {
        if !(schema == "main"
            && raw_conn
                .managed_views
                .identity(table)
                .is_some_and(|id| id.catalog == db))
        {
            let literal = crate::config::escape_sql_literal;
            let check = format!(
            "SELECT count(*)::VARCHAR FROM duckdb_tables() WHERE NOT internal AND database_name='{}' AND schema_name='{}' AND table_name='{}'",
            literal(db), literal(schema), literal(table)
        );
            if crate::engine::readonly_exec::query_scalar_string_raw(raw_conn, &check)? == "1" {
                let info =
                    introspect_prepared_schemas(raw_conn, &sql, &cls, false, cache.budget())?;
                return Ok((info.dataset_schema, info.schema_reservation));
            }
        }
    }
    let verified = prepare_and_verify_readonly_with_cache(raw_conn, &sql, &cls, None, cache)?;
    let info = verified.introspect_schemas(cache.budget())?;
    Ok((info.dataset_schema, info.schema_reservation))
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
        let res =
            introspect_prepared_schemas(&raw, sql, &cls, true, &engine.memory_budget).unwrap();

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
        let res =
            introspect_prepared_schemas(&raw, sql, &cls, false, &engine.memory_budget).unwrap();
        assert!(res.dataset_schema.fields().is_empty());

        let conn = engine.open_dedicated_connection().unwrap();
        assert!(conn
            .execute_batch("SELECT * FROM should_not_exist")
            .is_err());
    }

    #[test]
    fn test_variant_rejected_with_guidance() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();

        let sql = "SELECT 42::VARIANT AS v";
        let cls = classify_sql(sql);
        let err = introspect_prepared_schemas(&raw, sql, &cls, true, &engine.memory_budget)
            .err()
            .unwrap();
        assert!(err.contains("VARIANT") && err.contains("CAST"));
    }

    #[test]
    fn test_p0_01_native_readonly_blocks_multi_statement_smuggle() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();

        let sql = "SELECT 1; CREATE VIEW smuggled AS SELECT 1";
        let cls = classify_sql(sql);
        let err = introspect_prepared_schemas(&raw, sql, &cls, true, &engine.memory_budget)
            .err()
            .unwrap();
        assert!(err.contains("PERMISSION_DENIED"), "unexpected error: {err}");
    }

    #[test]
    fn test_p0_01_prepare_failure_never_admitted_without_native_proof() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();

        // Valid native read-only queries succeed with native DuckDB C API proof
        for ok_sql in ["SELECT 1 AS a", "EXPLAIN SELECT 1 AS a", "PRAGMA version"] {
            let cls = classify_sql(ok_sql);
            assert!(
                verify_native_readonly(&raw, ok_sql, &cls).is_ok(),
                "Expected native read-only proof to pass for: {ok_sql}"
            );
        }

        // ANY statement that fails native DuckDB prepare (including unpreparable PIVOT / missing
        // object / binder error / syntax error / writable CTE) MUST fail closed (never Ok(()))!
        for fail_sql in [
            "PIVOT (SELECT 'A' AS k, 1 AS v) ON k USING SUM(v)",
            "PIVOT nonexistent_pivot_tbl ON k USING SUM(v)",
            "SELECT * FROM nonexistent_view_r5",
            "SHOW TABLES FROM nonexistent_schema",
            "WITH cte AS (SELECT 1 AS x) INSERT INTO t SELECT * FROM cte",
        ] {
            let cls = classify_sql(fail_sql);
            assert!(
                verify_native_readonly(&raw, fail_sql, &cls).is_err(),
                "P0-01 VIOLATED: prepare failure was admitted without native proof for: {fail_sql}"
            );
        }
    }

    #[test]
    fn public_output_limits_and_refund() {
        use crate::engine::readonly_exec::execute_raw_query_streaming;
        let engine = Engine::open(Default::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();
        let budget = &engine.memory_budget;
        let name = "x".repeat(MAX_COLUMN_NAME_BYTES + 1);
        let columns = vec!["1"; MAX_OUTPUT_COLUMNS + 1].join(",");
        for (sql, code) in [
            (format!("SELECT {columns}"), "RESOURCE_EXHAUSTED"),
            (format!("SELECT 1 AS \"{name}\""), "RESOURCE_EXHAUSTED"),
            (format!("SELECT {{'{name}': 1}} AS x"), "RESOURCE_EXHAUSTED"),
            (
                format!("SELECT NULL::INTEGER{} AS x", "[]".repeat(33)),
                "INVALID_ARGUMENT",
            ),
        ] {
            let err = introspect_prepared_schemas(&raw, &sql, &classify_sql(&sql), false, budget)
                .err()
                .unwrap();
            assert!(err.starts_with(code), "{err}");
            let err = execute_raw_query_streaming(&raw, &sql, Some(budget))
                .err()
                .unwrap();
            assert!(err.starts_with(code), "{err}");
            assert_eq!(budget.used_bytes(), 0);
        }
        let child = Field::new("g", DataType::Binary, true)
            .with_metadata([("crs".to_string(), "x".repeat(MAX_SCHEMA_RESIDENT_BYTES))]);
        let schema = Schema::new(vec![Field::new(
            "nested",
            DataType::List(Arc::new(child)),
            true,
        )]);
        assert!(actual_arrow_schema_resident_bytes(&schema)
            .unwrap_err()
            .starts_with("RESOURCE_EXHAUSTED"));
        assert_eq!(
            actual_arrow_schema_resident_bytes(&Schema::empty()).unwrap(),
            0
        );
        assert!(budget.peak_used_bytes() > 0);
    }

    #[test]
    fn geometry_catalog_transaction_paths() {
        use crate::engine::readonly_exec::{
            execute_raw_query_streaming, query_scalar_string_raw, RawPreparedStmt,
        };
        let engine = Engine::open(Default::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();
        let budget = &engine.memory_budget;
        let sql = "SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, 'OGC:CRS84') AS g";
        let cls = classify_sql(sql);
        let prepare = || introspect_prepared_schemas(&raw, sql, &cls, false, budget).unwrap();
        let expected = prepare();
        let schema = &expected.dataset_schema;
        assert_eq!(
            schema.field(0).metadata()["ARROW:extension:name"],
            "geoarrow.wkb"
        );
        assert!(schema.field(0).metadata()["ARROW:extension:metadata"].contains("CRS84"));
        assert_eq!(
            expected.schema_reservation.bytes(),
            actual_arrow_schema_resident_bytes(schema).unwrap()
        );
        raw.exec_ignore("CREATE TABLE writes (id INTEGER)").unwrap();
        raw.exec_ignore("BEGIN").unwrap();
        raw.exec_ignore("INSERT INTO writes VALUES (1)").unwrap();
        assert_eq!(&prepare().dataset_schema, schema);
        raw.exec_ignore("INSERT INTO writes VALUES (2)").unwrap();
        raw.exec_ignore("ROLLBACK").unwrap();
        let count =
            || query_scalar_string_raw(&raw, "SELECT count(*)::VARCHAR FROM writes").unwrap();
        assert_eq!(count(), "0");
        {
            let _txn = ReadOnlyTxnRollbackGuard::begin(&raw).unwrap();
            let verified = prepare_and_verify_readonly(&raw, sql, &cls, None, budget).unwrap();
            assert_eq!(
                &verified.introspect_schemas(budget).unwrap().dataset_schema,
                schema
            );
            let stream = verified
                .bind_and_execute_streaming_checked(&[], Some(budget), || Ok(()))
                .unwrap();
            assert_eq!(&stream.schema(), schema);
            assert_eq!(
                stream.collect::<Result<Vec<_>, _>>().unwrap()[0].num_rows(),
                1
            );
        }
        let many = format!("{sql} FROM range(8192)");
        let stmt = RawPreparedStmt::prepare(&raw, &many).unwrap();
        let stream = stmt
            .bind_and_execute_streaming_checked(&[], Some(budget), || Ok(()))
            .unwrap();
        assert_eq!(&stream.schema(), schema);
        assert_eq!(stream.map(|b| b.unwrap().num_rows()).sum::<usize>(), 8192);
        let returning = format!("INSERT INTO writes VALUES (3) RETURNING {}", &sql[7..]);
        let stream = execute_raw_query_streaming(&raw, &returning, Some(budget)).unwrap();
        assert_eq!(&stream.schema(), schema);
        assert_eq!(
            stream.collect::<Result<Vec<_>, _>>().unwrap()[0].num_rows(),
            1
        );
        assert_eq!(count(), "1");
        drop(expected);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn geometry_metadata_and_wkb_matrix() {
        use crate::engine::readonly_exec::execute_raw_query_streaming;
        use arrow::array::BinaryArray;
        use serde_json::{json, Value};
        let engine = Engine::open(Default::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();
        let budget = &engine.memory_budget;
        let proj = json!({"type":"GeographicCRS", "name":"中文地理🌍", "remarks":"\u{1}中文Ω"});
        let wkt = r#"GEOGCRS["Local",DATUM["World Geodetic System 1984",ELLIPSOID["WGS 84",6378137,298.257223563]],CS[ellipsoidal,2],AXIS["lat",north],AXIS["lon",east]]"#;
        for (crs, expected) in [
            (String::new(), json!({})),
            (
                "EPSG:4326".into(),
                json!({"crs_type":"authority_code","crs":"EPSG:4326"}),
            ),
            (proj.to_string(), json!({"crs_type":"projjson","crs":proj})),
            (wkt.into(), json!({"crs_type":"wkt2:2019","crs":wkt})),
        ] {
            let point = "'POINT(1 2)'::GEOMETRY";
            let expr = if crs.is_empty() {
                point.into()
            } else {
                format!("ST_SetCRS({point}, '{crs}')")
            };
            let sql = format!("SELECT {expr} AS g, {{'inner': {expr}}} AS s");
            let info = introspect_prepared_schemas(&raw, &sql, &classify_sql(&sql), false, budget)
                .unwrap();
            let field = info.dataset_schema.field(0);
            let metadata = field.metadata();
            assert_eq!(metadata["ARROW:extension:name"], "geoarrow.wkb");
            let value: Value = serde_json::from_str(&metadata["ARROW:extension:metadata"]).unwrap();
            assert_eq!(value, expected);
            let DataType::Struct(children) = info.dataset_schema.field(1).data_type() else {
                panic!()
            };
            assert_eq!(children[0].metadata(), metadata);
            for empty in [true, false] {
                let query = format!("{sql} WHERE NOT {empty}");
                let mut stream = execute_raw_query_streaming(&raw, &query, Some(budget)).unwrap();
                assert_eq!(stream.schema(), info.dataset_schema);
                if !empty {
                    let batch = stream.next().unwrap().unwrap();
                    let bytes = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .unwrap()
                        .value(0);
                    assert_eq!(
                        bytes,
                        &[1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 240, 63, 0, 0, 0, 0, 0, 0, 0, 64]
                    );
                }
                assert!(stream.next().is_none());
            }
        }
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn oversized_crs_rejected_after_import() {
        let engine = Engine::open(Default::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();
        let sql = r#"SELECT ST_SetCRS('POINT(1 2)'::GEOMETRY, '{"type":"GeographicCRS","name":"Local","remarks":"' || repeat('x',4194304) || '"}') AS g"#;
        let budget = &engine.memory_budget;
        let err = introspect_prepared_schemas(&raw, sql, &classify_sql(sql), false, budget)
            .err()
            .unwrap();
        assert!(err.starts_with("RESOURCE_EXHAUSTED: Arrow schema"), "{err}");
        assert_eq!(budget.used_bytes(), 0);
    }
}

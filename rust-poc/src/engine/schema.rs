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
use crate::engine::readonly_exec::{prepare_and_verify_readonly, ReadOnlyTxnRollbackGuard};
use crate::engine::readonly_exec::{prepare_and_verify_readonly_with_cache, ReadOnlySnapshotCache};
use crate::engine::spool::{MemoryBudget, MemoryReservation};
use crate::engine::{quote_ident, RawConn};

extern "C" {
    /// Zero-copy byte length of `duckdb::StructType::GetChildName(lt, index)` (`u64::MAX` on error).
    fn flight_duckdb_struct_child_name_len(
        logical_type: libduckdb_sys::duckdb_logical_type,
        index: u64,
    ) -> u64;

    /// Zero-copy byte length of `duckdb::UnionType::GetMemberName(lt, index)` (`u64::MAX` on error).
    fn flight_duckdb_union_member_name_len(
        logical_type: libduckdb_sys::duckdb_logical_type,
        index: u64,
    ) -> u64;

    /// Zero-alloc byte length of `crs.GetIdentifier()` when `WriteCRS` will query the system
    /// catalog (non-PROJJSON CRS), or `0` for no-CRS / complete PROJJSON. Returns `0` on success.
    fn flight_duckdb_geometry_catalog_ident_len(
        logical_type: libduckdb_sys::duckdb_logical_type,
        out_ident_len: *mut u64,
    ) -> i32;

    /// Fail-closed pre-export Arrow schema metadata bound for `GEOMETRY` (including catalog CRS
    /// expansion, `yyjson` read/copy/minify `6*str_len+16` write buffer, `ArrowSchemaMetadata`
    /// serialization, and Rust `Schema::try_from` import). Returns `0` on success, `-1` on error.
    fn flight_duckdb_geometry_schema_meta_bound(
        logical_type: libduckdb_sys::duckdb_logical_type,
        arrow_options: libduckdb_sys::duckdb_arrow_options,
        out_export_peak: *mut u64,
        out_resident_bound: *mut u64,
    ) -> i32;

    /// Transaction-safe wrapper over `duckdb_to_arrow_schema` that opens a temporary autocommit
    /// transaction only when `!HasActiveTransaction() && IsAutoCommit()`, allowing `WriteCRS`
    /// system-catalog lookups (e.g. `OGC:CRS84`, `WKT2`) during autocommit introspection.
    pub(crate) fn flight_duckdb_to_arrow_schema(
        arrow_options: libduckdb_sys::duckdb_arrow_options,
        types: *mut libduckdb_sys::duckdb_logical_type,
        names: *mut *const c_char,
        column_count: libduckdb_sys::idx_t,
        out_schema: *mut libduckdb_sys::ArrowSchema,
    ) -> libduckdb_sys::duckdb_error_data;

    /// Zero-copy view into `PreparedStatement::GetNames()[col_idx].GetIdentifierName()` so
    /// prepared schema introspection enforces `MemoryBudget` admission BEFORE copying column names.
    fn flight_duckdb_prepared_column_name_view(
        prepared_statement: libduckdb_sys::duckdb_prepared_statement,
        col_idx: libduckdb_sys::idx_t,
        out_data: *mut *const c_char,
        out_len: *mut u64,
    ) -> i32;

    /// Direct test entry point into the production `flight_bound_projjson_schema_meta` scanner
    /// so unit tests exercise RFC 8259 escape decoding directly on raw pre-normalized JSON bytes.
    #[cfg(test)]
    pub(crate) fn flight_duckdb_test_bound_projjson_raw(
        data: *const c_char,
        len: u64,
        out_str_pool_alloc: *mut u64,
        out_export_peak: *mut u64,
        out_resident_bound: *mut u64,
    ) -> i32;
}

/// Result of zero-side-effect C API statement introspection, coupled to its resident
/// `MemoryReservation` (FA-P1-04).
pub struct IntrospectedSchema {
    pub dataset_schema: Arc<Schema>,
    pub parameter_schema: Arc<Schema>,
    pub schema_reservation: MemoryReservation,
}

/// Recursively reserve the simultaneous Arrow schema export peak of a DuckDB `duckdb_logical_type`
/// incrementally on `export_res` BEFORE calling `duckdb_to_arrow_schema`, while enforcing
/// `MAX_SCHEMA_NESTING_DEPTH`, using zero-copy struct/union child name inspection and fail-closed
/// `GEOMETRY` CRS metadata bounds (closes FA-P1-04 R19 §2!).
/// Returns this node's approximate 1x resident byte footprint.
pub(crate) fn reserve_duckdb_logical_type_schema_pre_export(
    export_res: &mut MemoryReservation,
    lt: libduckdb_sys::duckdb_logical_type,
    arrow_opts: libduckdb_sys::duckdb_arrow_options,
    depth: usize,
) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "INVALID_ARGUMENT: Arrow schema nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    if lt.is_null() {
        export_res
            .reserve_more(32 * 5)
            .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
        return Ok(32);
    }
    let type_id = unsafe { libduckdb_sys::duckdb_get_type_id(lt) };
    match type_id {
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_STRUCT => {
            let count = unsafe { libduckdb_sys::duckdb_struct_type_child_count(lt) } as usize;
            export_res
                .reserve_more(64 * 5)
                .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
            let mut sum = 64usize;
            for i in 0..count {
                let raw_len = unsafe { flight_duckdb_struct_child_name_len(lt, i as u64) };
                if raw_len == u64::MAX {
                    return Err(
                        "RESOURCE_EXHAUSTED: Failed to inspect STRUCT child field name length"
                            .to_string(),
                    );
                }
                // Unnamed TUPLE maps to DUCKDB_TYPE_STRUCT with empty C++ child name, while
                // ArrowConverter synthesizes `"element{i+1}"` (`arrow_converter.cpp:82`).
                let cname_len = usize::try_from(raw_len)
                    .map_err(|_| "RESOURCE_EXHAUSTED: Struct child name length overflow".to_string())?
                    .max(16);
                let field_base = cname_len
                    .checked_add(96)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: Struct schema size overflow".to_string())?;
                let field_peak = field_base.checked_mul(5).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: Struct schema export reservation overflow".to_string()
                })?;
                export_res
                    .reserve_more(field_peak)
                    .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
                let child_lt =
                    unsafe { libduckdb_sys::duckdb_struct_type_child_type(lt, i as u64) };
                let child_guard = LogicalTypeGuard(child_lt);
                let child_b = reserve_duckdb_logical_type_schema_pre_export(
                    export_res,
                    child_guard.0,
                    arrow_opts,
                    depth + 1,
                )?;
                sum = sum
                    .checked_add(field_base)
                    .and_then(|v| v.checked_add(child_b))
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: Struct schema size overflow".to_string())?;
            }
            Ok(sum)
        }
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UNION => {
            let count = unsafe { libduckdb_sys::duckdb_union_type_member_count(lt) } as usize;
            export_res
                .reserve_more(64 * 5)
                .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
            let mut sum = 64usize;
            for i in 0..count {
                let raw_len = unsafe { flight_duckdb_union_member_name_len(lt, i as u64) };
                if raw_len == u64::MAX {
                    return Err(
                        "RESOURCE_EXHAUSTED: Failed to inspect UNION member name length"
                            .to_string(),
                    );
                }
                let mname_len = usize::try_from(raw_len)
                    .map_err(|_| "RESOURCE_EXHAUSTED: Union member name length overflow".to_string())?;
                let member_base = mname_len
                    .checked_add(96)
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: Union schema size overflow".to_string())?;
                let member_peak = member_base.checked_mul(5).ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: Union schema export reservation overflow".to_string()
                })?;
                export_res
                    .reserve_more(member_peak)
                    .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
                let member_lt =
                    unsafe { libduckdb_sys::duckdb_union_type_member_type(lt, i as u64) };
                let member_guard = LogicalTypeGuard(member_lt);
                let member_b = reserve_duckdb_logical_type_schema_pre_export(
                    export_res,
                    member_guard.0,
                    arrow_opts,
                    depth + 1,
                )?;
                sum = sum
                    .checked_add(member_base)
                    .and_then(|v| v.checked_add(member_b))
                    .ok_or_else(|| "RESOURCE_EXHAUSTED: Union schema size overflow".to_string())?;
            }
            Ok(sum)
        }
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_LIST => {
            export_res
                .reserve_more(64 * 5)
                .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
            let child_lt = unsafe { libduckdb_sys::duckdb_list_type_child_type(lt) };
            let child_guard = LogicalTypeGuard(child_lt);
            let child_b = reserve_duckdb_logical_type_schema_pre_export(
                export_res,
                child_guard.0,
                arrow_opts,
                depth + 1,
            )?;
            child_b
                .checked_add(64)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: List schema size overflow".to_string())
        }
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_ARRAY => {
            export_res
                .reserve_more(64 * 5)
                .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
            let child_lt = unsafe { libduckdb_sys::duckdb_array_type_child_type(lt) };
            let child_guard = LogicalTypeGuard(child_lt);
            let child_b = reserve_duckdb_logical_type_schema_pre_export(
                export_res,
                child_guard.0,
                arrow_opts,
                depth + 1,
            )?;
            child_b
                .checked_add(64)
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Array schema size overflow".to_string())
        }
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_MAP => {
            export_res
                .reserve_more(128 * 5)
                .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
            let key_guard = LogicalTypeGuard(unsafe { libduckdb_sys::duckdb_map_type_key_type(lt) });
            let val_guard =
                LogicalTypeGuard(unsafe { libduckdb_sys::duckdb_map_type_value_type(lt) });
            let kb = reserve_duckdb_logical_type_schema_pre_export(
                export_res,
                key_guard.0,
                arrow_opts,
                depth + 1,
            )?;
            let vb = reserve_duckdb_logical_type_schema_pre_export(
                export_res,
                val_guard.0,
                arrow_opts,
                depth + 1,
            )?;
            kb.checked_add(vb)
                .and_then(|v| v.checked_add(128))
                .ok_or_else(|| "RESOURCE_EXHAUSTED: Map schema size overflow".to_string())
        }
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_GEOMETRY => {
            // Step 1: Zero-alloc check for non-PROJJSON CRS identifier length so `4 * ident_len`
            // (covering `Identifier` + `QualifiedName` + `EntryLookupInfo` copies inside
            // `Catalog::GetSystemCatalog::GetEntry`) is atomically reserved BEFORE any C++ lookup!
            let mut ident_len_u64 = 0u64;
            let ident_rc = unsafe {
                flight_duckdb_geometry_catalog_ident_len(lt, &mut ident_len_u64)
            };
            if ident_rc != 0 {
                return Err(
                    "RESOURCE_EXHAUSTED: Failed to inspect GEOMETRY CRS identifier length"
                        .to_string(),
                );
            }
            let ident_lookup_bytes = usize::try_from(ident_len_u64)
                .ok()
                .and_then(|n| n.checked_mul(4))
                .ok_or_else(|| {
                    "RESOURCE_EXHAUSTED: GEOMETRY CRS identifier lookup size overflow".to_string()
                })?;
            if ident_lookup_bytes > 0 {
                export_res
                    .reserve_more(ident_lookup_bytes)
                    .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
            }

            // Step 2: Compute exact simultaneous export peak & resident bound (mirroring WriteCRS).
            let mut export_peak_u64 = 0u64;
            let mut resident_u64 = 0u64;
            let rc = unsafe {
                flight_duckdb_geometry_schema_meta_bound(
                    lt,
                    arrow_opts,
                    &mut export_peak_u64,
                    &mut resident_u64,
                )
            };
            if rc != 0 {
                return Err(
                    "RESOURCE_EXHAUSTED: Failed to bound GEOMETRY CRS Arrow schema metadata"
                        .to_string(),
                );
            }
            let export_peak = usize::try_from(export_peak_u64)
                .map_err(|_| {
                    "RESOURCE_EXHAUSTED: GEOMETRY CRS schema export peak overflow".to_string()
                })?
                .max(2048);
            let resident = usize::try_from(resident_u64)
                .map_err(|_| {
                    "RESOURCE_EXHAUSTED: GEOMETRY CRS schema resident size overflow".to_string()
                })?
                .max(256);
            let extra_peak = export_peak.saturating_sub(ident_lookup_bytes);
            if extra_peak > 0 {
                export_res
                    .reserve_more(extra_peak)
                    .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
            }
            Ok(resident)
        }
        libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UUID
        | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_HUGEINT
        | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_UHUGEINT
        | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_TIME_TZ
        | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_BIT
        | libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_BIGNUM => {
            export_res
                .reserve_more(64 * 5)
                .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
            Ok(64)
        }
        _ => {
            export_res
                .reserve_more(32 * 5)
                .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
            Ok(32)
        }
    }
}

/// Incrementally reserve the simultaneous C++/FFI/Rust Arrow schema export footprint for one
/// column (5x column name/node copies + recursive child fields & `GEOMETRY` CRS metadata peak)
/// BEFORE pushing its `CString` or calling `duckdb_to_arrow_schema`.
/// Returns this column's approximate 1x resident byte footprint (`col_base`).
pub(crate) fn reserve_duckdb_column_pre_export(
    export_res: &mut MemoryReservation,
    name_len: usize,
    lt: libduckdb_sys::duckdb_logical_type,
    arrow_opts: libduckdb_sys::duckdb_arrow_options,
) -> Result<usize, String> {
    let name_base = name_len
        .checked_add(1)
        .and_then(|v| v.checked_add(64))
        .ok_or_else(|| "RESOURCE_EXHAUSTED: Column schema byte count overflow".to_string())?;
    let name_peak = name_base
        .checked_mul(5)
        .ok_or_else(|| "RESOURCE_EXHAUSTED: Column schema export reservation overflow".to_string())?;
    export_res
        .reserve_more(name_peak)
        .map_err(|msg| format!("RESOURCE_EXHAUSTED: {msg}"))?;
    let nested_b = reserve_duckdb_logical_type_schema_pre_export(export_res, lt, arrow_opts, 0)?;
    name_base
        .checked_add(nested_b)
        .ok_or_else(|| "RESOURCE_EXHAUSTED: Column schema byte count overflow".to_string())
}

/// Zero-alloc exact byte length of `String::from_utf8_lossy(raw_bytes)`.
fn utf8_lossy_byte_len(raw_bytes: &[u8]) -> Result<usize, String> {
    let mut total = 0usize;
    for chunk in raw_bytes.utf8_chunks() {
        total = total
            .checked_add(chunk.valid().len())
            .ok_or_else(|| "RESOURCE_EXHAUSTED: Column schema byte count overflow".to_string())?;
        if !chunk.invalid().is_empty() {
            total = total.checked_add(3).ok_or_else(|| {
                "RESOURCE_EXHAUSTED: Column schema byte count overflow".to_string()
            })?;
        }
    }
    Ok(total)
}

/// Zero-alloc decimal byte length of fallback column name `col{col_idx}`.
fn fallback_col_name_len(col_idx: usize) -> usize {
    let digits = col_idx
        .checked_ilog10()
        .map(|d| d as usize + 1)
        .unwrap_or(1);
    3 + digits
}

/// Enforce `MemoryBudget` admission on a borrowed (zero-copy) column name + `duckdb_logical_type`
/// BEFORE allocating ANY Rust `CString`/`String` copy, reject unsupported `VARIANT` columns, and
/// allocate the single post-admission `CString` for `flight_duckdb_to_arrow_schema`
/// (closes FA-P1-04 R21 §2 across all prepared and executed schema extraction paths).
pub(crate) fn admit_and_copy_borrowed_column_name(
    raw_bytes: Option<&[u8]>,
    col_idx: usize,
    lt: libduckdb_sys::duckdb_logical_type,
    arrow_opts: libduckdb_sys::duckdb_arrow_options,
    export_res: Option<&mut MemoryReservation>,
    #[cfg_attr(not(test), allow(unused_variables))] memory_budget: Option<&Arc<MemoryBudget>>,
) -> Result<CString, String> {
    // Mirror DuckDB's C-string `.c_str()` boundary without allocating: stop at first NUL if any.
    let c_prefix = raw_bytes.map(|bytes| match bytes.iter().position(|&b| b == 0) {
        Some(pos) => &bytes[..pos],
        None => bytes,
    });

    let effective_len = match c_prefix {
        Some(bytes) => utf8_lossy_byte_len(bytes)?,
        None => fallback_col_name_len(col_idx).max(16),
    };

    if let Some(res) = export_res {
        let _ = reserve_duckdb_column_pre_export(res, effective_len, lt, arrow_opts)?;
    }

    let type_id = unsafe { libduckdb_sys::duckdb_get_type_id(lt) };
    if type_id == libduckdb_sys::DUCKDB_TYPE_DUCKDB_TYPE_VARIANT {
        let name_display = match c_prefix {
            Some(bytes) => String::from_utf8_lossy(bytes),
            None => std::borrow::Cow::Owned(format!("col{col_idx}")),
        };
        return Err(format!(
            "VARIANT column '{name_display}' is not supported over Arrow Flight SQL; use CAST(\"{name_display}\" AS JSON) or CAST(\"{name_display}\" AS VARCHAR)"
        ));
    }

    match c_prefix {
        Some(bytes) => {
            #[cfg(test)]
            if let Some(budget) = memory_budget {
                budget.record_schema_col_name_copy((effective_len.saturating_add(1)) as u64);
            }
            match std::str::from_utf8(bytes) {
                Ok(_) => CString::new(bytes)
                    .map_err(|_| format!("Interior NUL in column name at index {col_idx}")),
                Err(_) => {
                    let lossy = String::from_utf8_lossy(bytes).into_owned();
                    CString::new(lossy)
                        .map_err(|_| format!("Interior NUL in column name at index {col_idx}"))
                }
            }
        }
        None => {
            let fallback = format!("col{col_idx}");
            #[cfg(test)]
            if let Some(budget) = memory_budget {
                budget.record_schema_col_name_copy((fallback.len().saturating_add(1)) as u64);
            }
            CString::new(fallback)
                .map_err(|_| format!("Interior NUL in fallback column name at index {col_idx}"))
        }
    }
}

/// Zero-copy inspect prepared statement column name via `flight_duckdb_prepared_column_name_view`,
/// admit its exact byte footprint + logical type against `MemoryBudget` BEFORE any allocation or
/// copy (eliminating `duckdb_prepared_statement_column_name` / `strdup`), and return the single
/// post-admission `CString` (closes FA-P1-04 R21 §2).
pub(crate) fn admit_and_copy_prepared_column_name(
    prepared_ptr: libduckdb_sys::duckdb_prepared_statement,
    col_idx: usize,
    lt: libduckdb_sys::duckdb_logical_type,
    arrow_opts: libduckdb_sys::duckdb_arrow_options,
    export_res: &mut MemoryReservation,
    memory_budget: &Arc<MemoryBudget>,
) -> Result<CString, String> {
    let mut raw_ptr: *const c_char = ptr::null();
    let mut raw_len_u64: u64 = 0;
    let rc = unsafe {
        flight_duckdb_prepared_column_name_view(
            prepared_ptr,
            col_idx as libduckdb_sys::idx_t,
            &mut raw_ptr,
            &mut raw_len_u64,
        )
    };
    if rc != 0 {
        return Err(format!(
            "Failed to inspect prepared column name at index {col_idx}"
        ));
    }
    let raw_len = usize::try_from(raw_len_u64)
        .map_err(|_| "RESOURCE_EXHAUSTED: Prepared column name length overflow".to_string())?;
    let raw_bytes: &[u8] = if raw_len == 0 {
        &[]
    } else {
        if raw_ptr.is_null() {
            return Err(format!(
                "Null prepared column name pointer for non-empty column index {col_idx}"
            ));
        }
        unsafe { std::slice::from_raw_parts(raw_ptr as *const u8, raw_len) }
    };
    admit_and_copy_borrowed_column_name(
        Some(raw_bytes),
        col_idx,
        lt,
        arrow_opts,
        Some(export_res),
        Some(memory_budget),
    )
}

/// Compute the exact post-import resident byte footprint of an imported Arrow `Schema`, including
/// ALL schema-level and nested `Field::metadata` entries (such as `geoarrow.wkb` PROJJSON/WKT2 CRS
/// metadata; closes FA-P1-04 R19 §2 post-import retention gap!).
pub(crate) fn actual_arrow_schema_resident_bytes(schema: &Schema) -> Result<usize, String> {
    if schema.fields().is_empty() && schema.metadata().is_empty() {
        return Ok(0);
    }
    let base =
        validate_schema_nesting_and_bytes(schema).map_err(|e| format!("INVALID_ARGUMENT: {e}"))?;
    Ok(base.saturating_add(schema.fields().len()))
}

/// Adjust a post-export `MemoryReservation` to retain the EXACT imported resident byte footprint
/// (shrinking excess transient C++/yyjson export scratch, or reserving the delta if actual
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
    pub(crate) fn new(
        ptr: libduckdb_sys::duckdb_logical_type,
        budget: &Arc<MemoryBudget>,
    ) -> Self {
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

    // Obtain DuckDB's connection Arrow options (includes TimeZone & arrow_output_version='1.0')
    let mut arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options = ptr::null_mut();
    unsafe {
        libduckdb_sys::duckdb_connection_get_arrow_options(raw_conn.as_ptr(), &mut arrow_opts_ptr);
    }
    let _arrow_opts = ArrowOptionsGuard(arrow_opts_ptr);

    // Step 3: Build dataset_schema via duckdb_to_arrow_schema with incremental pre-export
    // `MemoryBudget` admission on EVERY column BEFORE copying names or invoking C API (FA-P1-04).
    let mut export_res = MemoryReservation::empty(memory_budget.clone());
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
                let c_name = admit_and_copy_prepared_column_name(
                    prepared_ptr,
                    i,
                    guard.0,
                    arrow_opts_ptr,
                    &mut export_res,
                    memory_budget,
                )?;
                names.push(c_name);
                logical_types.push(guard);
            }

            let raw_types: Vec<libduckdb_sys::duckdb_logical_type> =
                logical_types.iter().map(|g| g.0).collect();
            let schema = export_logical_types_to_arrow_schema(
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

    let ds_resident = actual_arrow_schema_resident_bytes(&dataset_schema)?;
    // Step 4: Build parameter_schema (incrementally budgeted; RAII guard constructed IMMEDIATELY
    // upon acquiring `duckdb_param_logical_type` so budget/depth errors NEVER leak native handles!)
    let param_count = unsafe { libduckdb_sys::duckdb_nparams(prepared_ptr) } as usize;
    if param_count > 0 {
        // Release already-freed dataset_schema C++ scratch before reserving parameter export peak.
        adjust_schema_reservation_after_import(&mut export_res, ds_resident)?;
    }
    let parameter_schema = if param_count == 0 {
        Arc::new(Schema::empty())
    } else {
        let mut fields = Vec::with_capacity(param_count.min(64));
        for i in 0..param_count {
            let field_name = format!("{i}");
            let lt_guard = ParamLogicalTypeGuard::new(
                unsafe { libduckdb_sys::duckdb_param_logical_type(prepared_ptr, (i + 1) as u64) },
                memory_budget,
            );
            let _ = reserve_duckdb_column_pre_export(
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
                        Ok(s) if !s.fields().is_empty() => s.field(0).data_type().clone(),
                        _ => DataType::Utf8,
                    }
                }
            };
            fields.push(Field::new(field_name, arrow_type, true));
        }
        Arc::new(Schema::new(fields))
    };

    // Release transient C++/yyjson/FFI export scratch, retaining exact resident footprint of BOTH
    // live `Arc<Schema>`s including full `Field::metadata` (e.g. `geoarrow.wkb` CRS)!
    let ps_resident = actual_arrow_schema_resident_bytes(&parameter_schema)?;
    let total_resident = ds_resident
        .checked_add(ps_resident)
        .ok_or_else(|| "RESOURCE_EXHAUSTED: Schema resident size overflow".to_string())?;
    adjust_schema_reservation_after_import(&mut export_res, total_resident)?;

    Ok(IntrospectedSchema {
        dataset_schema,
        parameter_schema,
        schema_reservation: export_res,
    })
}

/// Convert a slice of DuckDB logical types + names into an Arrow `Schema` via `duckdb_to_arrow_schema`.
fn export_logical_types_to_arrow_schema(
    arrow_opts_ptr: libduckdb_sys::duckdb_arrow_options,
    logical_types: &[libduckdb_sys::duckdb_logical_type],
    names: &[CString],
    memory_budget: Option<&Arc<MemoryBudget>>,
) -> Result<Arc<Schema>, String> {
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
        flight_duckdb_to_arrow_schema(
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
            hydrate_field_for_flight(&Arc::new(value_field))
                .with_metadata(field.metadata().clone())
        }
        DataType::RunEndEncoded(run_ends, values) => Field::new(
            field.name(),
            DataType::RunEndEncoded(
                run_ends.clone(),
                Arc::new(hydrate_field_for_flight(values)),
            ),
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
        let res = introspect_prepared_schemas(&raw, sql, &cls, true, &engine.memory_budget).unwrap();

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
        let res = introspect_prepared_schemas(&raw, sql, &cls, false, &engine.memory_budget).unwrap();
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
        let err = introspect_prepared_schemas(&raw, sql, &cls, true, &engine.memory_budget).err().unwrap();
        assert!(err.contains("VARIANT") && err.contains("CAST"));
    }

    #[test]
    fn test_p0_01_native_readonly_blocks_multi_statement_smuggle() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();

        let sql = "SELECT 1; CREATE VIEW smuggled AS SELECT 1";
        let cls = classify_sql(sql);
        let err = introspect_prepared_schemas(&raw, sql, &cls, true, &engine.memory_budget).err().unwrap();
        assert!(err.contains("PERMISSION_DENIED"), "unexpected error: {err}");
    }

    #[test]
    fn test_p0_01_prepare_failure_never_admitted_without_native_proof() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let raw = engine.open_raw_connection().unwrap();

        // Valid native read-only queries succeed with native DuckDB C API proof
        for ok_sql in [
            "SELECT 1 AS a",
            "EXPLAIN SELECT 1 AS a",
            "PRAGMA version",
        ] {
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
}

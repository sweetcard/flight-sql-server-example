use arrow::array::*;
use arrow::datatypes::{
    ArrowNativeType, Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type,
    UInt64Type, UInt8Type,
};
use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit};
use duckdb::types::{TimeUnit as DuckTimeUnit, Value as DV};

/// Conservative estimate of additional peak memory (beyond the batch's own in-memory Arrow buffers)
/// required when `FlightDataEncoder` encodes `batch` with default `DictionaryHandling::Hydrate`
/// (closes FA-P1-04 Dictionary/REE hydration expansion gap!).
/// - For flat batches (no Dictionary/RunEndEncoded expansion): returns `raw_bytes` (so input `B` +
///   IPC output `B` = `2B`).
/// - For batches containing `Dictionary` or `RunEndEncoded` columns (including nested inside
///   `List`/`Struct`/`Map`/`Union`): walks actual key indices / run lengths and dictionary value
///   lengths with checked arithmetic to compute exact `hydrated_bytes`, then returns
///   `(hydrated_bytes - raw_bytes) + hydrated_bytes` so total reserved memory covers BOTH the full
///   hydrated `RecordBatch` AND its queued IPC `FlightData` buffers BEFORE hydration runs!
pub fn estimate_ipc_encoded_batch_bytes(batch: &RecordBatch) -> Result<usize, String> {
    let raw_bytes = batch.get_array_memory_size().max(64);
    let mut hydrated_bytes = 0usize;
    for col in batch.columns() {
        let col_bytes = estimate_array_hydrated_bytes(col.as_ref(), 0)?;
        hydrated_bytes = hydrated_bytes
            .checked_add(col_bytes)
            .ok_or_else(|| "Arrow batch IPC hydration size overflow".to_string())?;
    }
    let hydrated_bytes = hydrated_bytes.max(raw_bytes);
    let extra_hydration = hydrated_bytes.saturating_sub(raw_bytes);
    if extra_hydration == 0 {
        Ok(raw_bytes)
    } else {
        hydrated_bytes
            .checked_add(extra_hydration)
            .ok_or_else(|| "Arrow batch IPC encoding buffer size overflow".to_string())
    }
}

fn fixed_element_byte_width(dt: &DataType) -> Option<usize> {
    match dt {
        DataType::Null => Some(0),
        DataType::Boolean | DataType::Int8 | DataType::UInt8 => Some(1),
        DataType::Int16 | DataType::UInt16 | DataType::Float16 => Some(2),
        DataType::Int32
        | DataType::UInt32
        | DataType::Float32
        | DataType::Date32
        | DataType::Time32(_)
        | DataType::Decimal32(_, _) => Some(4),
        DataType::Int64
        | DataType::UInt64
        | DataType::Float64
        | DataType::Date64
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Decimal64(_, _)
        | DataType::Interval(IntervalUnit::YearMonth) => Some(8),
        DataType::Decimal128(_, _)
        | DataType::Interval(IntervalUnit::DayTime | IntervalUnit::MonthDayNano) => Some(16),
        DataType::Decimal256(_, _) => Some(32),
        DataType::FixedSizeBinary(w) => Some((*w).max(0) as usize),
        _ => None,
    }
}

fn estimate_single_value_hydrated_bytes(
    values: &dyn Array,
    idx: usize,
    depth: usize,
) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    if idx >= values.len() {
        return Err("Dictionary/REE value index out of bounds".to_string());
    }
    if values.is_null(idx) {
        return Ok(match values.data_type() {
            DataType::LargeUtf8 | DataType::LargeBinary => 8,
            DataType::Utf8View | DataType::BinaryView => 16,
            DataType::Utf8 | DataType::Binary => 4,
            dt => fixed_element_byte_width(dt).unwrap_or(8),
        });
    }
    if let Some(w) = fixed_element_byte_width(values.data_type()) {
        return Ok(w);
    }
    match values.data_type() {
        DataType::Utf8 => {
            let a = values
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| "Expected Utf8 dictionary values".to_string())?;
            a.value(idx)
                .len()
                .checked_add(4)
                .ok_or_else(|| "Utf8 element size overflow".to_string())
        }
        DataType::LargeUtf8 => {
            let a = values
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| "Expected LargeUtf8 dictionary values".to_string())?;
            a.value(idx)
                .len()
                .checked_add(8)
                .ok_or_else(|| "LargeUtf8 element size overflow".to_string())
        }
        DataType::Utf8View => {
            let a = values
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| "Expected Utf8View dictionary values".to_string())?;
            a.value(idx)
                .len()
                .checked_add(16)
                .ok_or_else(|| "Utf8View element size overflow".to_string())
        }
        DataType::Binary => {
            let a = values
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| "Expected Binary dictionary values".to_string())?;
            a.value(idx)
                .len()
                .checked_add(4)
                .ok_or_else(|| "Binary element size overflow".to_string())
        }
        DataType::LargeBinary => {
            let a = values
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| "Expected LargeBinary dictionary values".to_string())?;
            a.value(idx)
                .len()
                .checked_add(8)
                .ok_or_else(|| "LargeBinary element size overflow".to_string())
        }
        DataType::BinaryView => {
            let a = values
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or_else(|| "Expected BinaryView dictionary values".to_string())?;
            a.value(idx)
                .len()
                .checked_add(16)
                .ok_or_else(|| "BinaryView element size overflow".to_string())
        }
        _ => {
            // Nested container value (List/Struct/Map/Union/nested Dictionary): slice 1 element and recurse
            let single = values.slice(idx, 1);
            estimate_array_hydrated_bytes(single.as_ref(), depth + 1)
        }
    }
}

fn estimate_dictionary_hydrated<K: arrow::datatypes::ArrowDictionaryKeyType>(
    col: &dyn Array,
    depth: usize,
) -> Result<usize, String> {
    let dict = col
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| "Failed to downcast DictionaryArray for IPC budget estimation".to_string())?;
    let keys = dict.keys();
    let values = dict.values();
    let mut cached_elem_sizes: Vec<Option<usize>> = vec![None; values.len()];
    let validity_bytes = (keys.len().saturating_add(7)) / 8;
    let mut total = validity_bytes.saturating_add(64);
    let null_elem_size = match values.data_type() {
        DataType::LargeUtf8 | DataType::LargeBinary => 8,
        DataType::Utf8View | DataType::BinaryView => 16,
        DataType::Utf8 | DataType::Binary => 4,
        dt => fixed_element_byte_width(dt).unwrap_or(8),
    };
    for i in 0..keys.len() {
        let elem_bytes = if keys.is_null(i) {
            null_elem_size
        } else {
            let raw_key = keys.value(i);
            let idx = raw_key
                .to_usize()
                .ok_or_else(|| "Negative or invalid Dictionary key index".to_string())?;
            if idx >= values.len() {
                return Err("Dictionary key index out of bounds".to_string());
            }
            if let Some(sz) = cached_elem_sizes[idx] {
                sz
            } else {
                let sz = estimate_single_value_hydrated_bytes(values.as_ref(), idx, depth + 1)?;
                cached_elem_sizes[idx] = Some(sz);
                sz
            }
        };
        total = total
            .checked_add(elem_bytes)
            .ok_or_else(|| "Dictionary IPC hydration byte count overflow".to_string())?;
    }
    Ok(total.max(col.get_array_memory_size()))
}

fn estimate_ree_hydrated<R: arrow::datatypes::RunEndIndexType>(
    col: &dyn Array,
    depth: usize,
) -> Result<usize, String> {
    let ree = col
        .as_any()
        .downcast_ref::<RunArray<R>>()
        .ok_or_else(|| "Failed to downcast RunArray for IPC budget estimation".to_string())?;
    let run_ends = ree.run_ends().values();
    let values = ree.values();
    let mut prev_end: usize = 0;
    let mut total: usize = 64;
    for (run_idx, end_val) in run_ends.iter().enumerate() {
        let end_u = end_val
            .to_usize()
            .ok_or_else(|| "Invalid negative RunEndEncoded run_end".to_string())?;
        if end_u < prev_end {
            return Err("Non-monotonic RunEndEncoded run_ends".to_string());
        }
        let run_len = end_u - prev_end;
        prev_end = end_u;
        let elem_sz = estimate_single_value_hydrated_bytes(values.as_ref(), run_idx, depth + 1)?;
        let run_bytes = run_len
            .checked_mul(elem_sz)
            .ok_or_else(|| "RunEndEncoded expansion size overflow".to_string())?;
        total = total
            .checked_add(run_bytes)
            .ok_or_else(|| "RunEndEncoded total size overflow".to_string())?;
    }
    Ok(total.max(col.get_array_memory_size()))
}

fn estimate_array_hydrated_bytes(col: &dyn Array, depth: usize) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    match col.data_type() {
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => estimate_dictionary_hydrated::<Int8Type>(col, depth),
            DataType::Int16 => estimate_dictionary_hydrated::<Int16Type>(col, depth),
            DataType::Int32 => estimate_dictionary_hydrated::<Int32Type>(col, depth),
            DataType::Int64 => estimate_dictionary_hydrated::<Int64Type>(col, depth),
            DataType::UInt8 => estimate_dictionary_hydrated::<UInt8Type>(col, depth),
            DataType::UInt16 => estimate_dictionary_hydrated::<UInt16Type>(col, depth),
            DataType::UInt32 => estimate_dictionary_hydrated::<UInt32Type>(col, depth),
            DataType::UInt64 => estimate_dictionary_hydrated::<UInt64Type>(col, depth),
            other => Err(format!("Unsupported Dictionary key type: {other:?}")),
        },
        DataType::RunEndEncoded(run_ends_field, _) => match run_ends_field.data_type() {
            DataType::Int16 => estimate_ree_hydrated::<Int16Type>(col, depth),
            DataType::Int32 => estimate_ree_hydrated::<Int32Type>(col, depth),
            DataType::Int64 => estimate_ree_hydrated::<Int64Type>(col, depth),
            other => Err(format!("Unsupported RunEndEncoded run_ends type: {other:?}")),
        },
        DataType::List(_) => {
            let a = col
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| "Expected ListArray".to_string())?;
            let child = estimate_array_hydrated_bytes(a.values().as_ref(), depth + 1)?;
            let own = col
                .get_array_memory_size()
                .saturating_sub(a.values().get_array_memory_size());
            own.checked_add(child)
                .ok_or_else(|| "ListArray IPC hydration size overflow".to_string())
        }
        DataType::LargeList(_) => {
            let a = col
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| "Expected LargeListArray".to_string())?;
            let child = estimate_array_hydrated_bytes(a.values().as_ref(), depth + 1)?;
            let own = col
                .get_array_memory_size()
                .saturating_sub(a.values().get_array_memory_size());
            own.checked_add(child)
                .ok_or_else(|| "LargeListArray IPC hydration size overflow".to_string())
        }
        DataType::ListView(_) => {
            let a = col
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| "Expected ListViewArray".to_string())?;
            let child = estimate_array_hydrated_bytes(a.values().as_ref(), depth + 1)?;
            let own = col
                .get_array_memory_size()
                .saturating_sub(a.values().get_array_memory_size());
            own.checked_add(child)
                .ok_or_else(|| "ListViewArray IPC hydration size overflow".to_string())
        }
        DataType::LargeListView(_) => {
            let a = col
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| "Expected LargeListViewArray".to_string())?;
            let child = estimate_array_hydrated_bytes(a.values().as_ref(), depth + 1)?;
            let own = col
                .get_array_memory_size()
                .saturating_sub(a.values().get_array_memory_size());
            own.checked_add(child)
                .ok_or_else(|| "LargeListViewArray IPC hydration size overflow".to_string())
        }
        DataType::FixedSizeList(_, _) => {
            let a = col
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| "Expected FixedSizeListArray".to_string())?;
            let child = estimate_array_hydrated_bytes(a.values().as_ref(), depth + 1)?;
            let own = col
                .get_array_memory_size()
                .saturating_sub(a.values().get_array_memory_size());
            own.checked_add(child)
                .ok_or_else(|| "FixedSizeListArray IPC hydration size overflow".to_string())
        }
        DataType::Map(_, _) => {
            let a = col
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| "Expected MapArray".to_string())?;
            let child = estimate_array_hydrated_bytes(a.entries(), depth + 1)?;
            let own = col
                .get_array_memory_size()
                .saturating_sub(a.entries().get_array_memory_size());
            own.checked_add(child)
                .ok_or_else(|| "MapArray IPC hydration size overflow".to_string())
        }
        DataType::Struct(_) => {
            let a = col
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| "Expected StructArray".to_string())?;
            let mut sum = (a.len().saturating_add(7)) / 8;
            for child in a.columns() {
                sum = sum
                    .checked_add(estimate_array_hydrated_bytes(child.as_ref(), depth + 1)?)
                    .ok_or_else(|| "StructArray IPC hydration size overflow".to_string())?;
            }
            Ok(sum.max(col.get_array_memory_size()))
        }
        DataType::Union(fields, _) => {
            let a = col
                .as_any()
                .downcast_ref::<UnionArray>()
                .ok_or_else(|| "Expected UnionArray".to_string())?;
            let mut sum = a.len().saturating_mul(8);
            for (type_id, _) in fields.iter() {
                sum = sum
                    .checked_add(estimate_array_hydrated_bytes(
                        a.child(type_id).as_ref(),
                        depth + 1,
                    )?)
                    .ok_or_else(|| "UnionArray IPC hydration size overflow".to_string())?;
            }
            Ok(sum.max(col.get_array_memory_size()))
        }
        _ => Ok(col.get_array_memory_size()),
    }
}

/// Conservative estimate of memory footprint when an Arrow parameter `RecordBatch` is stored and
/// expanded row-by-row into DuckDB bind values (FA-P1-04). Accounts for Arrow buffers, variable-
/// length / complex type stringification & cloning peaks (2x buffer factor for varlen/nested),
/// and per-row / per-cell Rust allocation overhead.
pub fn estimate_expanded_param_bytes(batch: &RecordBatch) -> usize {
    let arrow_bytes = batch.get_array_memory_size().max(64);
    let rows = batch.num_rows();
    let cols = batch.num_columns();
    let mut extra_copy_bytes = 0usize;
    for col in batch.columns() {
        extra_copy_bytes = extra_copy_bytes.saturating_add(estimate_varlen_expansion(col.as_ref()));
    }
    let cell_overhead = rows
        .saturating_mul(cols)
        .saturating_mul(std::mem::size_of::<DV>().max(48))
        .saturating_add(rows.saturating_mul(32));
    arrow_bytes
        .saturating_add(extra_copy_bytes)
        .saturating_add(cell_overhead)
}

fn estimate_varlen_expansion(col: &dyn Array) -> usize {
    match col.data_type() {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => col.get_array_memory_size(),
        DataType::Dictionary(_, _) => {
            // Dictionary-encoded values can expand dramatically on per-row decoding
            col.get_array_memory_size()
                .saturating_mul(2)
                .saturating_add(col.len().saturating_mul(32))
        }
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::Struct(_)
        | DataType::Map(_, _)
        | DataType::Union(_, _)
        | DataType::RunEndEncoded(_, _) => {
            // Complex & run-end-encoded types stringify/expand when bound via row decoding
            col.get_array_memory_size()
                .saturating_mul(2)
                .saturating_add(col.len().saturating_mul(64))
        }
        _ => 0,
    }
}

/// Maximum permitted nesting depth for Arrow schemas (closes FA-P1-04 unbounded schema depth).
pub const MAX_SCHEMA_NESTING_DEPTH: usize = 32;

/// Validate Arrow schema nesting depth (`<= MAX_SCHEMA_NESTING_DEPTH`) recursively across ALL
/// Arrow `DataType` variants (including `Dictionary` keys/values and `RunEndEncoded` run_ends/values)
/// and compute its conservative memory estimate including field/schema metadata (closes FA-P1-04).
pub fn validate_schema_nesting_and_bytes(schema: &Schema) -> Result<usize, String> {
    let mut total = 64usize;
    for (k, v) in schema.metadata() {
        total = total.saturating_add(k.len()).saturating_add(v.len()).saturating_add(32);
    }
    for f in schema.fields() {
        total = total.saturating_add(validate_field_nesting_and_bytes(f.as_ref(), 0)?);
    }
    Ok(total)
}

fn validate_field_nesting_and_bytes(field: &Field, depth: usize) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow schema nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    let mut total = field.name().len().saturating_add(64);
    for (k, v) in field.metadata() {
        total = total.saturating_add(k.len()).saturating_add(v.len()).saturating_add(24);
    }
    total = total.saturating_add(validate_data_type_nesting_and_bytes(
        field.data_type(),
        depth,
    )?);
    Ok(total)
}

/// Exhaustively validate every `arrow_schema::DataType` variant with zero wildcard fallthrough
/// (compiler-enforced exhaustiveness; closes FA-P1-04 `Dictionary` / `RunEndEncoded` depth gap).
fn validate_data_type_nesting_and_bytes(dt: &DataType, depth: usize) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow schema nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    match dt {
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => Ok(32),
        DataType::Timestamp(_, tz) => Ok(32usize.saturating_add(tz.as_deref().map_or(0, str::len))),
        DataType::List(inner)
        | DataType::LargeList(inner)
        | DataType::ListView(inner)
        | DataType::LargeListView(inner)
        | DataType::FixedSizeList(inner, _)
        | DataType::Map(inner, _) => validate_field_nesting_and_bytes(inner.as_ref(), depth + 1),
        DataType::Struct(fields) => {
            let mut total = 32usize;
            for child in fields {
                total = total.saturating_add(validate_field_nesting_and_bytes(
                    child.as_ref(),
                    depth + 1,
                )?);
            }
            Ok(total)
        }
        DataType::Union(fields, _) => {
            let mut total = 32usize;
            for (_, child) in fields.iter() {
                total = total.saturating_add(validate_field_nesting_and_bytes(
                    child.as_ref(),
                    depth + 1,
                )?);
            }
            Ok(total)
        }
        DataType::Dictionary(k, v) => {
            let kb = validate_data_type_nesting_and_bytes(k.as_ref(), depth + 1)?;
            let vb = validate_data_type_nesting_and_bytes(v.as_ref(), depth + 1)?;
            Ok(32usize.saturating_add(kb).saturating_add(vb))
        }
        DataType::RunEndEncoded(run_ends, values) => {
            let rb = validate_field_nesting_and_bytes(run_ends.as_ref(), depth + 1)?;
            let vb = validate_field_nesting_and_bytes(values.as_ref(), depth + 1)?;
            Ok(32usize.saturating_add(rb).saturating_add(vb))
        }
    }
}

/// Total logical row count across parameter batches.
pub fn count_param_rows(params: &[RecordBatch]) -> usize {
    params.iter().map(|b| b.num_rows()).sum()
}

/// Extract a single parameter row directly from a `RecordBatch` without expanding the entire
/// batch slice into a cloned `Vec<Vec<DV>>` (FA-P1-04).
pub fn extract_param_row(batch: &RecordBatch, row_idx: usize) -> Result<Vec<DV>, String> {
    let mut row = Vec::with_capacity(batch.num_columns());
    for col_idx in 0..batch.num_columns() {
        let col = batch.column(col_idx);
        row.push(extract_cell_value(col.as_ref(), row_idx)?);
    }
    Ok(row)
}

/// Convert all rows across all Arrow `RecordBatch`es into DuckDB `Value` parameter rows.
/// Fixes the P1 defect where only row 0 of batch 0 was bound (batch inserts / multi-row prepared updates).
#[allow(dead_code)]
pub fn arrow_params_to_duckdb_rows(params: &[RecordBatch]) -> Result<Vec<Vec<DV>>, String> {
    let mut rows = Vec::with_capacity(count_param_rows(params));
    for batch in params {
        for row_idx in 0..batch.num_rows() {
            rows.push(extract_param_row(batch, row_idx)?);
        }
    }
    Ok(rows)
}

fn extract_cell_value(col: &dyn Array, row_idx: usize) -> Result<DV, String> {
    if *col.data_type() == DataType::Null || col.is_null(row_idx) {
        return Ok(DV::Null);
    }

    let val = match col.data_type() {
        DataType::Boolean => DV::Boolean(
            col.as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or("Expected BooleanArray")?
                .value(row_idx),
        ),
        DataType::Int8 => DV::TinyInt(
            col.as_any()
                .downcast_ref::<Int8Array>()
                .ok_or("Expected Int8Array")?
                .value(row_idx),
        ),
        DataType::Int16 => DV::SmallInt(
            col.as_any()
                .downcast_ref::<Int16Array>()
                .ok_or("Expected Int16Array")?
                .value(row_idx),
        ),
        DataType::Int32 => DV::Int(
            col.as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("Expected Int32Array")?
                .value(row_idx),
        ),
        DataType::Int64 => DV::BigInt(
            col.as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("Expected Int64Array")?
                .value(row_idx),
        ),
        DataType::UInt8 => DV::UTinyInt(
            col.as_any()
                .downcast_ref::<UInt8Array>()
                .ok_or("Expected UInt8Array")?
                .value(row_idx),
        ),
        DataType::UInt16 => DV::USmallInt(
            col.as_any()
                .downcast_ref::<UInt16Array>()
                .ok_or("Expected UInt16Array")?
                .value(row_idx),
        ),
        DataType::UInt32 => DV::UInt(
            col.as_any()
                .downcast_ref::<UInt32Array>()
                .ok_or("Expected UInt32Array")?
                .value(row_idx),
        ),
        DataType::UInt64 => DV::UBigInt(
            col.as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or("Expected UInt64Array")?
                .value(row_idx),
        ),
        DataType::Float32 => DV::Float(
            col.as_any()
                .downcast_ref::<Float32Array>()
                .ok_or("Expected Float32Array")?
                .value(row_idx),
        ),
        DataType::Float64 => DV::Double(
            col.as_any()
                .downcast_ref::<Float64Array>()
                .ok_or("Expected Float64Array")?
                .value(row_idx),
        ),
        DataType::Utf8 => DV::Text(
            col.as_any()
                .downcast_ref::<StringArray>()
                .ok_or("Expected StringArray")?
                .value(row_idx)
                .to_string(),
        ),
        DataType::LargeUtf8 => DV::Text(
            col.as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or("Expected LargeStringArray")?
                .value(row_idx)
                .to_string(),
        ),
        DataType::Utf8View => DV::Text(
            col.as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or("Expected StringViewArray")?
                .value(row_idx)
                .to_string(),
        ),
        DataType::Binary => DV::Blob(
            col.as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or("Expected BinaryArray")?
                .value(row_idx)
                .to_vec(),
        ),
        DataType::LargeBinary => DV::Blob(
            col.as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or("Expected LargeBinaryArray")?
                .value(row_idx)
                .to_vec(),
        ),
        DataType::BinaryView => DV::Blob(
            col.as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or("Expected BinaryViewArray")?
                .value(row_idx)
                .to_vec(),
        ),
        DataType::FixedSizeBinary(_) => DV::Blob(
            col.as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or("Expected FixedSizeBinaryArray")?
                .value(row_idx)
                .to_vec(),
        ),
        DataType::Date32 => DV::Date32(
            col.as_any()
                .downcast_ref::<Date32Array>()
                .ok_or("Expected Date32Array")?
                .value(row_idx),
        ),
        DataType::Date64 => {
            let ms = col
                .as_any()
                .downcast_ref::<Date64Array>()
                .ok_or("Expected Date64Array")?
                .value(row_idx);
            DV::Date32((ms / 86_400_000) as i32)
        }
        DataType::Time32(TimeUnit::Second) => {
            let s = col
                .as_any()
                .downcast_ref::<Time32SecondArray>()
                .ok_or("Expected Time32SecondArray")?
                .value(row_idx);
            DV::Time64(DuckTimeUnit::Second, s as i64)
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let ms = col
                .as_any()
                .downcast_ref::<Time32MillisecondArray>()
                .ok_or("Expected Time32MillisecondArray")?
                .value(row_idx);
            DV::Time64(DuckTimeUnit::Millisecond, ms as i64)
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let us = col
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .ok_or("Expected Time64MicrosecondArray")?
                .value(row_idx);
            DV::Time64(DuckTimeUnit::Microsecond, us)
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let ns = col
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .ok_or("Expected Time64NanosecondArray")?
                .value(row_idx);
            DV::Time64(DuckTimeUnit::Nanosecond, ns)
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            let v = col
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .ok_or("Expected TimestampSecondArray")?
                .value(row_idx);
            DV::Timestamp(DuckTimeUnit::Second, v)
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let v = col
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .ok_or("Expected TimestampMillisecondArray")?
                .value(row_idx);
            DV::Timestamp(DuckTimeUnit::Millisecond, v)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let v = col
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or("Expected TimestampMicrosecondArray")?
                .value(row_idx);
            DV::Timestamp(DuckTimeUnit::Microsecond, v)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let v = col
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or("Expected TimestampNanosecondArray")?
                .value(row_idx);
            DV::Timestamp(DuckTimeUnit::Nanosecond, v)
        }
        _ => {
            let s = arrow::util::display::array_value_to_string(col, row_idx)
                .map_err(|e| format!("Failed to display parameter at row {row_idx}: {e}"))?;
            DV::Text(s)
        }
    };
    Ok(val)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;

    #[test]
    fn test_multi_row_and_multi_batch_params() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("a"), None])),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![3])),
                Arc::new(StringArray::from(vec![Some("c")])),
            ],
        )
        .unwrap();

        let rows = arrow_params_to_duckdb_rows(&[b1, b2]).unwrap();
        assert_eq!(rows.len(), 3);
        assert!(matches!(rows[0][0], DV::Int(1)));
        assert!(matches!(&rows[0][1], DV::Text(s) if s == "a"));
        assert!(matches!(rows[1][0], DV::Int(2)));
        assert!(matches!(rows[1][1], DV::Null));
        assert!(matches!(rows[2][0], DV::Int(3)));
        assert!(matches!(&rows[2][1], DV::Text(s) if s == "c"));
    }
}

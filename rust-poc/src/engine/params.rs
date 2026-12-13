use arrow::array::*;
use arrow::datatypes::{
    ArrowNativeType, Int16Type, Int32Type, Int64Type, Int8Type, UInt16Type, UInt32Type,
    UInt64Type, UInt8Type,
};
use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit};
use duckdb::types::{TimeUnit as DuckTimeUnit, Value as DV};

/// Exact per-slice memory peak breakdown for `FlightDataEncoder` under default
/// `DictionaryHandling::Hydrate` with single-frame encoding (`max_flight_data_size = usize::MAX`,
/// guaranteeing `set_reserve_scratch(false)` and at most ONE `FlightData` frame queued at a time).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpcSliceBudget {
    /// Active hydrated Arrow buffer bytes for this slice (unpadded logical buffers).
    pub hydrated_bytes: usize,
    /// Exact 64-byte-aligned IPC body byte length written to `IpcBodySink::Write` (`Vec<u8>`).
    pub ipc_body_bytes: usize,
    /// Temporary buffers allocated inside `arrow-ipc/writer.rs` during encoding (non-zero offset
    /// `reencode_offsets` tables and non-byte-aligned validity/boolean bitmaps) that coexist with
    /// the input slice and the IPC body `Vec<u8>`.
    pub ipc_encode_scratch_bytes: usize,
    /// Temporary scratch peak allocated during `arrow_cast` / `arrow_select::take` (e.g., nullable
    /// `take_bytes` `source_ranges: Vec<(usize, usize)>`, `take_nulls` bitmaps, `take_list`
    /// average-length pre-allocations, `take_fixed_size_list`, `take_run`, and intermediate
    /// `cast_dict_values` for nested dictionaries).
    pub take_scratch_bytes: usize,
    /// Total additional peak memory (beyond the already-reserved input batch) required to hydrate
    /// and IPC-encode this slice into a single `FlightData` frame, including `Vec` capacity
    /// doubling when multiple buffers or 64-byte alignment padding writes occur.
    pub ipc_peak_bytes: usize,
    /// Whether any column (or nested child) in this slice requires Dictionary hydration.
    pub has_dictionary: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct ArraySliceBudget {
    hydrated_bytes: usize,
    ipc_body_bytes: usize,
    ipc_write_ops: usize,
    ipc_encode_scratch_bytes: usize,
    take_scratch_bytes: usize,
    ipc_meta_entries: usize,
    has_dictionary: bool,
}

impl ArraySliceBudget {
    fn checked_add(self, other: Self, ctx: &str) -> Result<Self, String> {
        Ok(Self {
            hydrated_bytes: self
                .hydrated_bytes
                .checked_add(other.hydrated_bytes)
                .ok_or_else(|| format!("{ctx}: hydrated byte count overflow"))?,
            ipc_body_bytes: self
                .ipc_body_bytes
                .checked_add(other.ipc_body_bytes)
                .ok_or_else(|| format!("{ctx}: IPC body byte count overflow"))?,
            ipc_write_ops: self
                .ipc_write_ops
                .checked_add(other.ipc_write_ops)
                .ok_or_else(|| format!("{ctx}: IPC write op count overflow"))?,
            ipc_encode_scratch_bytes: self
                .ipc_encode_scratch_bytes
                .checked_add(other.ipc_encode_scratch_bytes)
                .ok_or_else(|| format!("{ctx}: IPC encode scratch byte count overflow"))?,
            take_scratch_bytes: self
                .take_scratch_bytes
                .checked_add(other.take_scratch_bytes)
                .ok_or_else(|| format!("{ctx}: take scratch byte count overflow"))?,
            ipc_meta_entries: self
                .ipc_meta_entries
                .checked_add(other.ipc_meta_entries)
                .ok_or_else(|| format!("{ctx}: IPC metadata entry count overflow"))?,
            has_dictionary: self.has_dictionary || other.has_dictionary,
        })
    }
}

/// Record one Arrow IPC buffer written via `encode_sink_buffer` (`arrow-ipc/src/writer.rs:2729`),
/// accumulating its 64-byte-aligned body length, `IpcBodySink::Write` `extend_from_slice` call
/// count (data + optional padding), and Flatbuffer metadata entry count.
#[inline]
fn record_ipc_buffer(
    ipc_body_bytes: &mut usize,
    ipc_write_ops: &mut usize,
    ipc_meta_entries: &mut usize,
    raw_len: usize,
) -> Result<(), String> {
    *ipc_meta_entries = ipc_meta_entries
        .checked_add(1)
        .ok_or_else(|| "IPC metadata entry count overflow".to_string())?;
    if raw_len == 0 {
        return Ok(());
    }
    let rem = raw_len % 64;
    let pad = if rem == 0 { 0 } else { 64 - rem };
    let aligned = raw_len
        .checked_add(pad)
        .ok_or_else(|| "IPC aligned buffer byte count overflow".to_string())?;
    *ipc_body_bytes = ipc_body_bytes
        .checked_add(aligned)
        .ok_or_else(|| "IPC body byte count overflow".to_string())?;
    let ops = if pad > 0 { 2 } else { 1 };
    *ipc_write_ops = ipc_write_ops
        .checked_add(ops)
        .ok_or_else(|| "IPC write op count overflow".to_string())?;
    Ok(())
}

/// Exact validity bitmap byte length written by `arrow-ipc/writer.rs:2433-2437` (`null_count > 0`)
/// and optional bit-shift scratch when `nulls.inner().offset() % 8 != 0` (rounded up to 8-byte
/// `u64` word chunks to match `BooleanBuffer::sliced()` in `arrow-buffer/boolean.rs:519-521`).
#[inline]
fn validity_bitmap_ipc_bytes(col: &dyn Array) -> Result<(usize, usize), String> {
    match col.nulls() {
        Some(n) if n.null_count() > 0 => {
            let bmp = col
                .len()
                .checked_add(7)
                .map(|v| v / 8)
                .ok_or_else(|| "Arrow validity bitmap byte count overflow".to_string())?;
            let reencode_scratch = if n.inner().offset() % 8 != 0 {
                bmp.checked_add(7)
                    .map(|v| (v / 8) * 8)
                    .ok_or_else(|| "Arrow validity bitmap u64 scratch overflow".to_string())?
            } else {
                0
            };
            Ok((bmp, reencode_scratch))
        }
        _ => Ok((0, 0)),
    }
}

/// Checked helper for `(len + 7) / 8 + 64` validity bitmap + alignment slack when a null buffer is present.
#[inline]
fn checked_bitmap_bytes(has_nulls: bool, len: usize) -> Result<usize, String> {
    if !has_nulls {
        return Ok(0);
    }
    len.checked_add(7)
        .map(|v| v / 8)
        .and_then(|v| v.checked_add(64))
        .ok_or_else(|| "Arrow validity bitmap byte count overflow".to_string())
}

/// Unwrap outermost `DataType::Dictionary(_, v)` layers to obtain the hydrated value type seen
/// by `arrow_cast::cast::dictionary::unpack_dictionary`'s outer `take(...)` call.
fn unwrap_dictionary_value_type(mut dt: &DataType) -> &DataType {
    while let DataType::Dictionary(_, v) = dt {
        dt = v.as_ref();
    }
    dt
}

/// Returns `true` if `dt` is or recursively contains any `DataType::Dictionary`.
fn data_type_has_dictionary(dt: &DataType) -> bool {
    match dt {
        DataType::Dictionary(_, _) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => data_type_has_dictionary(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| data_type_has_dictionary(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_has_dictionary(f.data_type())),
        DataType::RunEndEncoded(_, values) => data_type_has_dictionary(values.data_type()),
        _ => false,
    }
}

/// Returns `true` if `dt` is or recursively contains any `DataType::RunEndEncoded`.
fn data_type_has_ree(dt: &DataType) -> bool {
    match dt {
        DataType::RunEndEncoded(_, _) => true,
        DataType::Dictionary(_, v) => data_type_has_ree(v.as_ref()),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => data_type_has_ree(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| data_type_has_ree(f.data_type())),
        DataType::Union(fields, _) => fields.iter().any(|(_, f)| data_type_has_ree(f.data_type())),
        _ => false,
    }
}

/// Returns `true` if `dt` is or recursively contains any `DataType::Union`.
fn data_type_has_union(dt: &DataType) -> bool {
    match dt {
        DataType::Union(_, _) => true,
        DataType::Dictionary(_, v) => data_type_has_union(v.as_ref()),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => data_type_has_union(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| data_type_has_union(f.data_type())),
        DataType::RunEndEncoded(_, values) => data_type_has_union(values.data_type()),
        _ => false,
    }
}

/// Returns `true` if `dt` is or recursively contains any `List`, `LargeList`, or `Map`.
fn data_type_has_list_or_map(dt: &DataType) -> bool {
    match dt {
        DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _) => true,
        DataType::Dictionary(_, v) => data_type_has_list_or_map(v.as_ref()),
        DataType::ListView(f) | DataType::LargeListView(f) | DataType::FixedSizeList(f, _) => {
            data_type_has_list_or_map(f.data_type())
        }
        DataType::Struct(fields) => fields.iter().any(|f| data_type_has_list_or_map(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_has_list_or_map(f.data_type())),
        DataType::RunEndEncoded(_, values) => data_type_has_list_or_map(values.data_type()),
        _ => false,
    }
}

/// Recursively compute `(ipc_meta_entries, ipc_buffer_slots)` for an Arrow `DataType` subtree
/// (unwrapping any `Dictionary` layers to its hydrated wire layout). Used to bound FlatBuffer
/// `FieldNode`/`Buffer` metadata vectors AND per-buffer 64-byte alignment padding across
/// arbitrary nested types (closes FA-P1-04).
fn estimate_datatype_ipc_meta_and_buffers(
    dt: &DataType,
    depth: usize,
) -> Result<(usize, usize), String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow type nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    match dt {
        DataType::Dictionary(_, v) => estimate_datatype_ipc_meta_and_buffers(v.as_ref(), depth + 1),
        DataType::Null => Ok((1, 0)),
        DataType::Utf8 | DataType::Binary | DataType::LargeUtf8 | DataType::LargeBinary => {
            Ok((4, 3))
        }
        DataType::Utf8View | DataType::BinaryView => Ok((4, 3)),
        DataType::List(f) | DataType::LargeList(f) | DataType::Map(f, _) => {
            let (cm, cb) = estimate_datatype_ipc_meta_and_buffers(f.data_type(), depth + 1)?;
            Ok((
                cm.checked_add(3)
                    .ok_or_else(|| "IPC meta entry overflow".to_string())?,
                cb.checked_add(2)
                    .ok_or_else(|| "IPC buffer slot overflow".to_string())?,
            ))
        }
        DataType::ListView(f) | DataType::LargeListView(f) => {
            let (cm, cb) = estimate_datatype_ipc_meta_and_buffers(f.data_type(), depth + 1)?;
            Ok((
                cm.checked_add(4)
                    .ok_or_else(|| "IPC meta entry overflow".to_string())?,
                cb.checked_add(3)
                    .ok_or_else(|| "IPC buffer slot overflow".to_string())?,
            ))
        }
        DataType::FixedSizeList(f, _) => {
            let (cm, cb) = estimate_datatype_ipc_meta_and_buffers(f.data_type(), depth + 1)?;
            Ok((
                cm.checked_add(2)
                    .ok_or_else(|| "IPC meta entry overflow".to_string())?,
                cb.checked_add(1)
                    .ok_or_else(|| "IPC buffer slot overflow".to_string())?,
            ))
        }
        DataType::Struct(fields) => {
            let mut m = 2usize; // FieldNode + validity buffer
            let mut b = 1usize;
            for f in fields.iter() {
                let (cm, cb) = estimate_datatype_ipc_meta_and_buffers(f.data_type(), depth + 1)?;
                m = m
                    .checked_add(cm)
                    .ok_or_else(|| "Struct IPC meta entry overflow".to_string())?;
                b = b
                    .checked_add(cb)
                    .ok_or_else(|| "Struct IPC buffer slot overflow".to_string())?;
            }
            Ok((m, b))
        }
        DataType::Union(fields, mode) => {
            let own_bufs = if matches!(mode, arrow_schema::UnionMode::Dense) {
                2usize
            } else {
                1usize
            };
            let mut m = 1usize + own_bufs;
            let mut b = own_bufs;
            for (_, f) in fields.iter() {
                let (cm, cb) = estimate_datatype_ipc_meta_and_buffers(f.data_type(), depth + 1)?;
                m = m
                    .checked_add(cm)
                    .ok_or_else(|| "Union IPC meta entry overflow".to_string())?;
                b = b
                    .checked_add(cb)
                    .ok_or_else(|| "Union IPC buffer slot overflow".to_string())?;
            }
            Ok((m, b))
        }
        DataType::RunEndEncoded(_, values) => {
            let (vm, vb) = estimate_datatype_ipc_meta_and_buffers(values.data_type(), depth + 1)?;
            Ok((
                vm.checked_add(3)
                    .ok_or_else(|| "REE IPC meta entry overflow".to_string())?,
                vb.checked_add(1)
                    .ok_or_else(|| "REE IPC buffer slot overflow".to_string())?,
            ))
        }
        _ => Ok((3, 2)),
    }
}

/// Conservative estimate of peak additional memory (beyond the already-reserved input `RecordBatch`)
/// required when `FlightDataEncoder` hydrates and IPC-encodes a single pre-sliced `RecordBatch`
/// (`max_flight_data_size = usize::MAX` -> 1 frame, `set_reserve_scratch(false)`).
///
/// Accounts for:
/// 1. Exact active slice hydrated bytes across all 8 Dictionary key types, nested containers,
///    and sliced views (without allocating an unbudgeted per-dictionary `Vec<Option<usize>>` cache);
/// 2. `arrow_select::take` temporary allocations including nullable `take_bytes` `source_ranges`
///    (`non_null_count * 2 * size_of::<usize>()`), `take_nulls` bitmaps, `take_list` average-length
///    pre-allocations (`(visible_child_len / values.len()) * keys.len()`), `take_fixed_size_list`,
///    `take_run`, and intermediate `cast_dict_values` for nested dictionaries;
/// 3. `arrow-ipc/writer.rs` non-zero-offset `reencode_offsets` temporary offset tables, unaligned
///    bitmap re-encoding, all attached `Utf8View`/`BinaryView` data buffers, per-node 64-byte
///    alignment padding, Flatbuffer metadata, and `IpcBodySink::Write` `Vec<u8>` capacity doubling
///    when multiple buffers or padding writes occur.
pub fn estimate_ipc_slice_budget(batch: &RecordBatch) -> Result<IpcSliceBudget, String> {
    let mut acc = ArraySliceBudget::default();
    for col in batch.columns() {
        let col_budget = estimate_array_slice_budget(col.as_ref(), 0)?;
        acc = acc.checked_add(col_budget, "Arrow batch IPC slice budget")?;
    }
    // Each FieldNode or Buffer FlatBuffer struct is 16 B (`arrow-ipc/gen/Message.rs:354`,
    // `gen/Schema.rs:1141`), plus `nodes`/`buffers` vectors (16 B/entry), FlatBufferBuilder
    // growth (up to 32 B/entry), and `finished_data().to_vec()` copy (16 B/entry) => 64 B/entry + 256 B.
    let ipc_header_bytes = acc
        .ipc_meta_entries
        .checked_mul(64)
        .and_then(|v| v.checked_add(256))
        .ok_or_else(|| "Arrow batch IPC header metadata overflow".to_string())?;
    // Under Rust's `Vec` amortized doubling (`IpcBodySink::Write`, writer.rs:108-115), a single
    // 64-byte-aligned buffer write allocates exact `ipc_body_bytes`, whereas 2+ writes (multiple
    // buffers or trailing alignment padding) can grow `Vec::capacity()` up to `2 * ipc_body_bytes`.
    let ipc_vec_cap_upper = if acc.ipc_write_ops >= 2 {
        acc.ipc_body_bytes
            .checked_mul(2)
            .ok_or_else(|| "Arrow batch IPC Vec capacity overflow".to_string())?
    } else {
        acc.ipc_body_bytes
    };
    let ipc_encode_peak = ipc_vec_cap_upper
        .checked_add(acc.ipc_encode_scratch_bytes)
        .and_then(|v| v.checked_add(ipc_header_bytes))
        .ok_or_else(|| "Arrow batch IPC encode peak overflow".to_string())?;

    let ipc_peak_bytes = if acc.has_dictionary {
        // Phase 1 (hydration): hydrated output + take scratch coexist;
        // Phase 2 (IPC encode of 1 frame): hydrated output + IPC Vec capacity + reencode scratch coexist.
        let phase_extra = acc.take_scratch_bytes.max(ipc_encode_peak);
        acc.hydrated_bytes
            .checked_add(phase_extra)
            .ok_or_else(|| "Arrow batch IPC hydration peak overflow".to_string())?
    } else {
        // Non-dictionary batch: hydrate_dictionaries is zero-copy Arc::clone; IPC encode allocates
        // `ipc_vec_cap_upper` + any non-zero-offset / unaligned-bitmap temporary scratch + header.
        ipc_encode_peak
    };
    Ok(IpcSliceBudget {
        hydrated_bytes: acc.hydrated_bytes,
        ipc_body_bytes: acc.ipc_body_bytes,
        ipc_encode_scratch_bytes: acc.ipc_encode_scratch_bytes,
        take_scratch_bytes: acc.take_scratch_bytes,
        ipc_peak_bytes: ipc_peak_bytes.max(64),
        has_dictionary: acc.has_dictionary,
    })
}

/// Convenience wrapper returning the required additional peak reservation bytes for `batch`.
#[cfg(test)]
pub fn estimate_ipc_encoded_batch_bytes(batch: &RecordBatch) -> Result<usize, String> {
    estimate_ipc_slice_budget(batch).map(|b| b.ipc_peak_bytes)
}

/// Choose the maximal row slice length starting at `row_offset` whose estimated hydrated +
/// take-scratch footprint stays within `target_bytes` (always returning at least `1` row when
/// `row_offset < batch.num_rows()` so irreducible oversized single rows are passed to
/// `estimate_ipc_slice_budget` and cleanly rejected with `RESOURCE_EXHAUSTED` before hydration!).
///
/// Pre-slicing by hydrated byte budget eliminates `FlightDataEncoder`'s equal-row-count splitting
/// and `arrow-ipc`'s `set_reserve_scratch(true)` multi-frame capacity amplification on skewed
/// batches (FA-P1-04).
pub fn next_ipc_slice_row_len(
    batch: &RecordBatch,
    row_offset: usize,
    target_bytes: usize,
) -> Result<usize, String> {
    let num_rows = batch.num_rows();
    if row_offset >= num_rows {
        return Ok(0);
    }
    let cap = target_bytes.max(1);
    let mut acc_bytes = 0usize;
    let mut count = 0usize;
    for row in row_offset..num_rows {
        let mut row_bytes = 0usize;
        for col in batch.columns() {
            let cell = estimate_row_hydrated_and_scratch_bytes(col.as_ref(), row, 0)?;
            row_bytes = row_bytes
                .checked_add(cell)
                .ok_or_else(|| "Arrow row IPC slice byte count overflow".to_string())?;
        }
        let next_acc = acc_bytes
            .checked_add(row_bytes)
            .ok_or_else(|| "Arrow slice cumulative byte count overflow".to_string())?;
        if count > 0 && next_acc > cap {
            break;
        }
        acc_bytes = next_acc;
        count += 1;
        if acc_bytes >= cap {
            break;
        }
    }
    Ok(count.max(1))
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

/// Recursive physical byte footprint of a single NULL slot materialized by `arrow_select::take`.
/// Critically, `take_fixed_size_list` (`arrow-select/take.rs:1215-1299`) allocates `size * child`
/// zeroed child slots EVEN WHEN EVERY OUTER KEY IS NULL, and `take_struct` materializes one slot
/// per child column (closes FA-P1-04).
fn checked_null_slot_width(dt: &DataType, depth: usize) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    match dt {
        DataType::Dictionary(_, v) => checked_null_slot_width(v.as_ref(), depth + 1),
        DataType::LargeUtf8 | DataType::LargeBinary | DataType::LargeList(_) => Ok(8),
        DataType::Utf8View | DataType::BinaryView | DataType::LargeListView(_) => Ok(16),
        DataType::Utf8 | DataType::Binary | DataType::List(_) | DataType::Map(_, _) => Ok(4),
        DataType::ListView(_) => Ok(8),
        DataType::FixedSizeList(child, size) => {
            let vlen = (*size).max(0) as usize;
            let cw = checked_null_slot_width(child.data_type(), depth + 1)?;
            vlen.checked_mul(cw)
                .and_then(|v| v.checked_add(1))
                .ok_or_else(|| "FixedSizeList null slot byte width overflow".to_string())
        }
        DataType::Struct(fields) => {
            let mut sum = 1usize;
            for f in fields.iter() {
                let cw = checked_null_slot_width(f.data_type(), depth + 1)?;
                sum = sum
                    .checked_add(cw)
                    .ok_or_else(|| "Struct null slot byte width overflow".to_string())?;
            }
            Ok(sum)
        }
        other => Ok(fixed_element_byte_width(other).unwrap_or(8)),
    }
}

/// Zero-allocation per-row estimate (hydrated + take-scratch) for `col[row]`, used by
/// `next_ipc_slice_row_len` to split skewed batches by hydrated byte budget.
fn estimate_row_hydrated_and_scratch_bytes(
    col: &dyn Array,
    row: usize,
    depth: usize,
) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    if row >= col.len() {
        return Err("Row index out of bounds during IPC slice sizing".to_string());
    }
    if let Some(w) = fixed_element_byte_width(col.data_type()) {
        return Ok(w.max(1));
    }
    match col.data_type() {
        DataType::Utf8 => {
            let a = col
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| "Expected StringArray".to_string())?;
            let offsets = a.value_offsets();
            let start = offsets[row].as_usize();
            let end = offsets[row + 1].as_usize();
            end.checked_sub(start)
                .and_then(|v| v.checked_add(4))
                .ok_or_else(|| "Utf8 row offset overflow".to_string())
        }
        DataType::LargeUtf8 => {
            let a = col
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| "Expected LargeStringArray".to_string())?;
            let offsets = a.value_offsets();
            let start = offsets[row].as_usize();
            let end = offsets[row + 1].as_usize();
            end.checked_sub(start)
                .and_then(|v| v.checked_add(8))
                .ok_or_else(|| "LargeUtf8 row offset overflow".to_string())
        }
        DataType::Binary => {
            let a = col
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| "Expected BinaryArray".to_string())?;
            let offsets = a.value_offsets();
            let start = offsets[row].as_usize();
            let end = offsets[row + 1].as_usize();
            end.checked_sub(start)
                .and_then(|v| v.checked_add(4))
                .ok_or_else(|| "Binary row offset overflow".to_string())
        }
        DataType::LargeBinary => {
            let a = col
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| "Expected LargeBinaryArray".to_string())?;
            let offsets = a.value_offsets();
            let start = offsets[row].as_usize();
            let end = offsets[row + 1].as_usize();
            end.checked_sub(start)
                .and_then(|v| v.checked_add(8))
                .ok_or_else(|| "LargeBinary row offset overflow".to_string())
        }
        DataType::Utf8View => {
            let a = col
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| "Expected StringViewArray".to_string())?;
            let len = (a.views()[row] as u32) as usize;
            let ool = if len > 12 { len } else { 0 };
            ool.checked_add(16)
                .ok_or_else(|| "Utf8View row size overflow".to_string())
        }
        DataType::BinaryView => {
            let a = col
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or_else(|| "Expected BinaryViewArray".to_string())?;
            let len = (a.views()[row] as u32) as usize;
            let ool = if len > 12 { len } else { 0 };
            ool.checked_add(16)
                .ok_or_else(|| "BinaryView row size overflow".to_string())
        }
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => estimate_dict_row_bytes::<Int8Type>(col, row, depth),
            DataType::Int16 => estimate_dict_row_bytes::<Int16Type>(col, row, depth),
            DataType::Int32 => estimate_dict_row_bytes::<Int32Type>(col, row, depth),
            DataType::Int64 => estimate_dict_row_bytes::<Int64Type>(col, row, depth),
            DataType::UInt8 => estimate_dict_row_bytes::<UInt8Type>(col, row, depth),
            DataType::UInt16 => estimate_dict_row_bytes::<UInt16Type>(col, row, depth),
            DataType::UInt32 => estimate_dict_row_bytes::<UInt32Type>(col, row, depth),
            DataType::UInt64 => estimate_dict_row_bytes::<UInt64Type>(col, row, depth),
            other => Err(format!("Unsupported Dictionary key type: {other:?}")),
        },
        DataType::List(_) => {
            let a = col
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| "Expected ListArray".to_string())?;
            let offsets = a.value_offsets();
            let start = offsets[row].as_usize();
            let end = offsets[row + 1].as_usize();
            let len = end
                .checked_sub(start)
                .ok_or_else(|| "Invalid ListArray offsets".to_string())?;
            if len == 0 {
                return Ok(4);
            }
            let sub = a.values().slice(start, len);
            let b = estimate_array_slice_budget(sub.as_ref(), depth + 1)?;
            b.hydrated_bytes
                .checked_add(b.take_scratch_bytes)
                .and_then(|v| v.checked_add(4))
                .ok_or_else(|| "ListArray row size overflow".to_string())
        }
        DataType::LargeList(_) => {
            let a = col
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| "Expected LargeListArray".to_string())?;
            let offsets = a.value_offsets();
            let start = offsets[row].as_usize();
            let end = offsets[row + 1].as_usize();
            let len = end
                .checked_sub(start)
                .ok_or_else(|| "Invalid LargeListArray offsets".to_string())?;
            if len == 0 {
                return Ok(8);
            }
            let sub = a.values().slice(start, len);
            let b = estimate_array_slice_budget(sub.as_ref(), depth + 1)?;
            b.hydrated_bytes
                .checked_add(b.take_scratch_bytes)
                .and_then(|v| v.checked_add(8))
                .ok_or_else(|| "LargeListArray row size overflow".to_string())
        }
        DataType::ListView(_) => {
            let a = col
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| "Expected ListViewArray".to_string())?;
            let start = a.value_offsets()[row].as_usize();
            let len = a.value_sizes()[row].as_usize();
            if len == 0 {
                return Ok(8);
            }
            let sub = a.values().slice(start, len);
            let b = estimate_array_slice_budget(sub.as_ref(), depth + 1)?;
            b.hydrated_bytes
                .checked_add(b.take_scratch_bytes)
                .and_then(|v| v.checked_add(8))
                .ok_or_else(|| "ListViewArray row size overflow".to_string())
        }
        DataType::LargeListView(_) => {
            let a = col
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| "Expected LargeListViewArray".to_string())?;
            let start = a.value_offsets()[row].as_usize();
            let len = a.value_sizes()[row].as_usize();
            if len == 0 {
                return Ok(16);
            }
            let sub = a.values().slice(start, len);
            let b = estimate_array_slice_budget(sub.as_ref(), depth + 1)?;
            b.hydrated_bytes
                .checked_add(b.take_scratch_bytes)
                .and_then(|v| v.checked_add(16))
                .ok_or_else(|| "LargeListViewArray row size overflow".to_string())
        }
        DataType::FixedSizeList(_, size) => {
            let a = col
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| "Expected FixedSizeListArray".to_string())?;
            let vlen = (*size).max(0) as usize;
            if vlen == 0 {
                return Ok(1);
            }
            let start = row
                .checked_mul(vlen)
                .ok_or_else(|| "FixedSizeList row offset overflow".to_string())?;
            let sub = a.values().slice(start, vlen);
            let b = estimate_array_slice_budget(sub.as_ref(), depth + 1)?;
            b.hydrated_bytes
                .checked_add(b.take_scratch_bytes)
                .ok_or_else(|| "FixedSizeList row size overflow".to_string())
        }
        DataType::Map(_, _) => {
            let a = col
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| "Expected MapArray".to_string())?;
            let offsets = a.value_offsets();
            let start = offsets[row].as_usize();
            let end = offsets[row + 1].as_usize();
            let len = end
                .checked_sub(start)
                .ok_or_else(|| "Invalid MapArray offsets".to_string())?;
            if len == 0 {
                return Ok(4);
            }
            let sub = a.entries().slice(start, len);
            let b = estimate_array_slice_budget(&sub, depth + 1)?;
            b.hydrated_bytes
                .checked_add(b.take_scratch_bytes)
                .and_then(|v| v.checked_add(4))
                .ok_or_else(|| "MapArray row size overflow".to_string())
        }
        DataType::Struct(_) => {
            let a = col
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| "Expected StructArray".to_string())?;
            let mut sum = 1usize;
            for child in a.columns() {
                let c = estimate_row_hydrated_and_scratch_bytes(child.as_ref(), row, depth + 1)?;
                sum = sum
                    .checked_add(c)
                    .ok_or_else(|| "StructArray row size overflow".to_string())?;
            }
            Ok(sum)
        }
        DataType::Union(fields, _) => {
            let a = col
                .as_any()
                .downcast_ref::<UnionArray>()
                .ok_or_else(|| "Expected UnionArray".to_string())?;
            let tid = a.type_id(row);
            let val_idx = a.value_offset(row);
            if fields.iter().any(|(id, _)| id == tid) {
                let c = estimate_row_hydrated_and_scratch_bytes(
                    a.child(tid).as_ref(),
                    val_idx,
                    depth + 1,
                )?;
                c.checked_add(8)
                    .ok_or_else(|| "UnionArray row size overflow".to_string())
            } else {
                Ok(8)
            }
        }
        DataType::RunEndEncoded(_, values) => {
            if data_type_has_dictionary(values.data_type()) {
                return Err(
                    "RunEndEncoded containing Dictionary values is not supported for Flight IPC hydration"
                        .to_string(),
                );
            }
            let single = col.slice(row, 1);
            let b = estimate_array_slice_budget(single.as_ref(), depth + 1)?;
            b.hydrated_bytes
                .checked_add(b.take_scratch_bytes)
                .ok_or_else(|| "RunEndEncoded row size overflow".to_string())
        }
        _ => {
            let single = col.slice(row, 1);
            let b = estimate_array_slice_budget(single.as_ref(), depth + 1)?;
            b.hydrated_bytes
                .checked_add(b.take_scratch_bytes)
                .ok_or_else(|| "Arrow row size overflow".to_string())
        }
    }
}

fn estimate_dict_row_bytes<K: arrow::datatypes::ArrowDictionaryKeyType>(
    col: &dyn Array,
    row: usize,
    depth: usize,
) -> Result<usize, String> {
    let dict = col
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| "Expected DictionaryArray".to_string())?;
    let keys = dict.keys();
    let values = dict.values();
    if data_type_has_ree(values.data_type()) || data_type_has_union(values.data_type()) {
        return Err(
            "Dictionary containing RunEndEncoded or Union values is not supported for Flight IPC hydration"
                .to_string(),
        );
    }
    let narrow_key_widen = if std::mem::size_of::<K::Native>() < 4 {
        4usize
    } else {
        0usize
    };
    let nullable_scratch = if keys.null_count() > 0 || values.null_count() > 0 {
        2 * std::mem::size_of::<usize>()
    } else {
        0
    };
    if keys.is_null(row) {
        let nw = checked_null_slot_width(values.data_type(), depth + 1)?;
        return nw
            .checked_add(narrow_key_widen)
            .ok_or_else(|| "Dictionary null row size overflow".to_string());
    }
    let idx = keys
        .value(row)
        .to_usize()
        .ok_or_else(|| "Negative or invalid Dictionary key index".to_string())?;
    if idx >= values.len() {
        return Err("Dictionary key index out of bounds".to_string());
    }
    let elem = estimate_row_hydrated_and_scratch_bytes(values.as_ref(), idx, depth + 1)?;
    elem.checked_add(nullable_scratch)
        .and_then(|v| v.checked_add(narrow_key_widen))
        .ok_or_else(|| "Dictionary row size overflow".to_string())
}

fn estimate_single_dict_value_budget<K: arrow::datatypes::ArrowDictionaryKeyType>(
    values: &dyn Array,
    idx: usize,
    depth: usize,
) -> Result<(usize, usize), String> {
    let dict = values
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| "Expected nested DictionaryArray".to_string())?;
    if dict.keys().is_null(idx) {
        return Ok((checked_null_slot_width(dict.values().data_type(), depth + 1)?, 0));
    }
    let inner_idx = dict
        .keys()
        .value(idx)
        .to_usize()
        .ok_or_else(|| "Negative or invalid nested Dictionary key index".to_string())?;
    if inner_idx >= dict.values().len() {
        return Err("Nested Dictionary key index out of bounds".to_string());
    }
    estimate_single_value_budget(dict.values().as_ref(), inner_idx, depth + 1)
}

fn estimate_single_value_budget(
    values: &dyn Array,
    idx: usize,
    depth: usize,
) -> Result<(usize, usize), String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    if idx >= values.len() {
        return Err("Dictionary/REE value index out of bounds".to_string());
    }
    // Only short-circuit NULL leaf values! For container types (`Struct`, `FixedSizeList`, `List`,
    // `LargeList`, `Map`, `Dictionary`, etc.), `arrow_select::take` (`take.rs:291-317`) passes
    // valid outer indices straight to physical child columns regardless of the parent null bitmap
    // (closes FA-P1-04 NULL Struct with non-null child payload!).
    let is_container = matches!(
        values.data_type(),
        DataType::Dictionary(_, _)
            | DataType::Struct(_)
            | DataType::FixedSizeList(_, _)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Map(_, _)
            | DataType::Union(_, _)
    );
    if !is_container && values.is_null(idx) {
        return Ok((checked_null_slot_width(values.data_type(), depth + 1)?, 0));
    }
    if let Some(w) = fixed_element_byte_width(values.data_type()) {
        return Ok((w, 0));
    }
    match values.data_type() {
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => estimate_single_dict_value_budget::<Int8Type>(values, idx, depth),
            DataType::Int16 => estimate_single_dict_value_budget::<Int16Type>(values, idx, depth),
            DataType::Int32 => estimate_single_dict_value_budget::<Int32Type>(values, idx, depth),
            DataType::Int64 => estimate_single_dict_value_budget::<Int64Type>(values, idx, depth),
            DataType::UInt8 => estimate_single_dict_value_budget::<UInt8Type>(values, idx, depth),
            DataType::UInt16 => estimate_single_dict_value_budget::<UInt16Type>(values, idx, depth),
            DataType::UInt32 => estimate_single_dict_value_budget::<UInt32Type>(values, idx, depth),
            DataType::UInt64 => estimate_single_dict_value_budget::<UInt64Type>(values, idx, depth),
            other => Err(format!("Unsupported nested Dictionary key type: {other:?}")),
        },
        DataType::Utf8 => {
            let a = values
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| "Expected Utf8 dictionary values".to_string())?;
            let offsets = a.value_offsets();
            let byte_len = offsets[idx + 1]
                .as_usize()
                .checked_sub(offsets[idx].as_usize())
                .ok_or_else(|| "Invalid Utf8 value offsets".to_string())?;
            let sz = byte_len
                .checked_add(4)
                .ok_or_else(|| "Utf8 element size overflow".to_string())?;
            Ok((sz, 0))
        }
        DataType::LargeUtf8 => {
            let a = values
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| "Expected LargeUtf8 dictionary values".to_string())?;
            let offsets = a.value_offsets();
            let byte_len = offsets[idx + 1]
                .as_usize()
                .checked_sub(offsets[idx].as_usize())
                .ok_or_else(|| "Invalid LargeUtf8 value offsets".to_string())?;
            let sz = byte_len
                .checked_add(8)
                .ok_or_else(|| "LargeUtf8 element size overflow".to_string())?;
            Ok((sz, 0))
        }
        DataType::Utf8View | DataType::BinaryView => {
            // 16-byte view struct slot per row; ALL attached `data_buffers()` are accounted for
            // verbatim via `collect_retained_view_buffers` because `take_byte_view` (`take.rs:990-999`)
            // clones the entire buffer list even when unreferenced!
            Ok((16, 0))
        }
        DataType::Binary => {
            let a = values
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| "Expected Binary dictionary values".to_string())?;
            let offsets = a.value_offsets();
            let byte_len = offsets[idx + 1]
                .as_usize()
                .checked_sub(offsets[idx].as_usize())
                .ok_or_else(|| "Invalid Binary value offsets".to_string())?;
            let sz = byte_len
                .checked_add(4)
                .ok_or_else(|| "Binary element size overflow".to_string())?;
            Ok((sz, 0))
        }
        DataType::LargeBinary => {
            let a = values
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| "Expected LargeBinary dictionary values".to_string())?;
            let offsets = a.value_offsets();
            let byte_len = offsets[idx + 1]
                .as_usize()
                .checked_sub(offsets[idx].as_usize())
                .ok_or_else(|| "Invalid LargeBinary value offsets".to_string())?;
            let sz = byte_len
                .checked_add(8)
                .ok_or_else(|| "LargeBinary element size overflow".to_string())?;
            Ok((sz, 0))
        }
        DataType::List(_) => {
            let a = values
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| "Expected ListArray dictionary values".to_string())?;
            let offsets = a.value_offsets();
            let start = offsets[idx].as_usize();
            let end = offsets[idx + 1].as_usize();
            let child_len = end
                .checked_sub(start)
                .ok_or_else(|| "Invalid ListArray offsets".to_string())?;
            if child_len == 0 {
                return Ok((4, 0));
            }
            let sub = a.values().slice(start, child_len);
            let b = estimate_array_slice_budget(sub.as_ref(), depth + 1)?;
            let sz = b
                .hydrated_bytes
                .checked_add(4)
                .ok_or_else(|| "ListArray dictionary value overflow".to_string())?;
            Ok((sz, child_len))
        }
        DataType::LargeList(_) => {
            let a = values
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| "Expected LargeListArray dictionary values".to_string())?;
            let offsets = a.value_offsets();
            let start = offsets[idx].as_usize();
            let end = offsets[idx + 1].as_usize();
            let child_len = end
                .checked_sub(start)
                .ok_or_else(|| "Invalid LargeListArray offsets".to_string())?;
            if child_len == 0 {
                return Ok((8, 0));
            }
            let sub = a.values().slice(start, child_len);
            let b = estimate_array_slice_budget(sub.as_ref(), depth + 1)?;
            let sz = b
                .hydrated_bytes
                .checked_add(8)
                .ok_or_else(|| "LargeListArray dictionary value overflow".to_string())?;
            Ok((sz, child_len))
        }
        DataType::Map(_, _) => {
            let a = values
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| "Expected MapArray dictionary values".to_string())?;
            let offsets = a.value_offsets();
            let start = offsets[idx].as_usize();
            let end = offsets[idx + 1].as_usize();
            let child_len = end
                .checked_sub(start)
                .ok_or_else(|| "Invalid MapArray offsets".to_string())?;
            if child_len == 0 {
                return Ok((4, 0));
            }
            let sub = a.entries().slice(start, child_len);
            let b = estimate_array_slice_budget(&sub, depth + 1)?;
            let sz = b
                .hydrated_bytes
                .checked_add(4)
                .ok_or_else(|| "MapArray dictionary value overflow".to_string())?;
            Ok((sz, child_len))
        }
        DataType::FixedSizeList(_, size) => {
            let a = values
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| "Expected FixedSizeListArray dictionary values".to_string())?;
            let vlen = (*size).max(0) as usize;
            if vlen == 0 {
                return Ok((1, 0));
            }
            let start = idx
                .checked_mul(vlen)
                .ok_or_else(|| "FixedSizeList dictionary offset overflow".to_string())?;
            let sub = a.values().slice(start, vlen);
            let b = estimate_array_slice_budget(sub.as_ref(), depth + 1)?;
            let min_w = checked_null_slot_width(values.data_type(), depth + 1)?;
            Ok((b.hydrated_bytes.max(min_w), vlen))
        }
        DataType::Struct(_) => {
            // `take_struct` (`arrow-select/take.rs:291-317`) takes EVERY child column at `idx`
            // unconditionally, even when `StructArray::is_null(idx)` is `true`!
            let a = values
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| "Expected StructArray dictionary values".to_string())?;
            let mut sum_bytes = 1usize;
            let mut sum_child_slots = 0usize;
            for child in a.columns() {
                let (cb, cs) = estimate_single_value_budget(child.as_ref(), idx, depth + 1)?;
                sum_bytes = sum_bytes
                    .checked_add(cb)
                    .ok_or_else(|| "StructArray dictionary value byte overflow".to_string())?;
                sum_child_slots = sum_child_slots
                    .checked_add(cs)
                    .ok_or_else(|| "StructArray dictionary child slot overflow".to_string())?;
            }
            let min_w = checked_null_slot_width(values.data_type(), depth + 1)?;
            Ok((sum_bytes.max(min_w), sum_child_slots))
        }
        _ => {
            let single = values.slice(idx, 1);
            let b = estimate_array_slice_budget(single.as_ref(), depth + 1)?;
            Ok((b.hydrated_bytes, 1))
        }
    }
}

/// Collect the byte lengths of ALL `data_buffers()` attached to any `Utf8View`/`BinaryView`
/// array reachable inside `values` (unwrapping nested `Dictionary` and container arrays), since
/// `arrow_select::take::take_byte_view` (`take.rs:990-999`) clones the entire data buffer list
/// even if selected keys only point to inline views or NULLs, and `arrow-ipc/writer.rs:2479`
/// writes every attached buffer verbatim (closes FA-P1-04).
fn collect_retained_view_buffers(
    arr: &dyn Array,
    depth: usize,
    out: &mut Vec<usize>,
) -> Result<(), String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    match arr.data_type() {
        DataType::Utf8View => {
            let a = arr
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| "Expected StringViewArray".to_string())?;
            for db in a.data_buffers().iter() {
                out.push(db.len());
            }
        }
        DataType::BinaryView => {
            let a = arr
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or_else(|| "Expected BinaryViewArray".to_string())?;
            for db in a.data_buffers().iter() {
                out.push(db.len());
            }
        }
        DataType::Dictionary(k, _) => {
            let inner: &dyn Array = match k.as_ref() {
                DataType::Int8 => arr.as_any().downcast_ref::<DictionaryArray<Int8Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::Int16 => arr.as_any().downcast_ref::<DictionaryArray<Int16Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::Int32 => arr.as_any().downcast_ref::<DictionaryArray<Int32Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::Int64 => arr.as_any().downcast_ref::<DictionaryArray<Int64Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt8 => arr.as_any().downcast_ref::<DictionaryArray<UInt8Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt16 => arr.as_any().downcast_ref::<DictionaryArray<UInt16Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt32 => arr.as_any().downcast_ref::<DictionaryArray<UInt32Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt64 => arr.as_any().downcast_ref::<DictionaryArray<UInt64Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                other => return Err(format!("Unsupported Dictionary key type: {other:?}")),
            };
            collect_retained_view_buffers(inner, depth + 1, out)?;
        }
        DataType::List(_) => {
            let a = arr.as_any().downcast_ref::<ListArray>().ok_or("Expected ListArray")?;
            collect_retained_view_buffers(a.values().as_ref(), depth + 1, out)?;
        }
        DataType::LargeList(_) => {
            let a = arr.as_any().downcast_ref::<LargeListArray>().ok_or("Expected LargeListArray")?;
            collect_retained_view_buffers(a.values().as_ref(), depth + 1, out)?;
        }
        DataType::ListView(_) => {
            let a = arr.as_any().downcast_ref::<ListViewArray>().ok_or("Expected ListViewArray")?;
            collect_retained_view_buffers(a.values().as_ref(), depth + 1, out)?;
        }
        DataType::LargeListView(_) => {
            let a = arr.as_any().downcast_ref::<LargeListViewArray>().ok_or("Expected LargeListViewArray")?;
            collect_retained_view_buffers(a.values().as_ref(), depth + 1, out)?;
        }
        DataType::FixedSizeList(_, _) => {
            let a = arr.as_any().downcast_ref::<FixedSizeListArray>().ok_or("Expected FixedSizeListArray")?;
            collect_retained_view_buffers(a.values().as_ref(), depth + 1, out)?;
        }
        DataType::Map(_, _) => {
            let a = arr.as_any().downcast_ref::<MapArray>().ok_or("Expected MapArray")?;
            collect_retained_view_buffers(a.entries(), depth + 1, out)?;
        }
        DataType::Struct(_) => {
            let a = arr.as_any().downcast_ref::<StructArray>().ok_or("Expected StructArray")?;
            for c in a.columns() {
                collect_retained_view_buffers(c.as_ref(), depth + 1, out)?;
            }
        }
        DataType::Union(fields, _) => {
            let a = arr.as_any().downcast_ref::<UnionArray>().ok_or("Expected UnionArray")?;
            for (tid, _) in fields.iter() {
                collect_retained_view_buffers(a.child(tid).as_ref(), depth + 1, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Count nullable variable-width byte leaf columns reachable via `take` on `values` (so `take_struct`
/// calling `take_bytes` on multiple nullable string/binary children accounts for every `source_ranges`).
fn count_nullable_byte_leaves(
    arr: &dyn Array,
    outer_has_nulls: bool,
    depth: usize,
) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    let has_nulls = outer_has_nulls || arr.null_count() > 0;
    match arr.data_type() {
        DataType::Utf8 | DataType::Binary | DataType::LargeUtf8 | DataType::LargeBinary => {
            Ok(if has_nulls { 1 } else { 0 })
        }
        DataType::Dictionary(k, _) => {
            let inner: &dyn Array = match k.as_ref() {
                DataType::Int8 => arr.as_any().downcast_ref::<DictionaryArray<Int8Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::Int16 => arr.as_any().downcast_ref::<DictionaryArray<Int16Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::Int32 => arr.as_any().downcast_ref::<DictionaryArray<Int32Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::Int64 => arr.as_any().downcast_ref::<DictionaryArray<Int64Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt8 => arr.as_any().downcast_ref::<DictionaryArray<UInt8Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt16 => arr.as_any().downcast_ref::<DictionaryArray<UInt16Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt32 => arr.as_any().downcast_ref::<DictionaryArray<UInt32Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt64 => arr.as_any().downcast_ref::<DictionaryArray<UInt64Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                other => return Err(format!("Unsupported Dictionary key type: {other:?}")),
            };
            count_nullable_byte_leaves(inner, has_nulls, depth + 1)
        }
        DataType::Struct(_) => {
            let a = arr.as_any().downcast_ref::<StructArray>().ok_or("Expected StructArray")?;
            let mut sum = 0usize;
            for c in a.columns() {
                sum = sum
                    .checked_add(count_nullable_byte_leaves(c.as_ref(), has_nulls, depth + 1)?)
                    .ok_or_else(|| "Struct nullable leaf count overflow".to_string())?;
            }
            Ok(sum)
        }
        DataType::Union(fields, _) => {
            let a = arr.as_any().downcast_ref::<UnionArray>().ok_or("Expected UnionArray")?;
            let mut sum = 0usize;
            for (tid, _) in fields.iter() {
                sum = sum
                    .checked_add(count_nullable_byte_leaves(
                        a.child(tid).as_ref(),
                        has_nulls,
                        depth + 1,
                    )?)
                    .ok_or_else(|| "Union nullable leaf count overflow".to_string())?;
            }
            Ok(sum)
        }
        _ => Ok(0),
    }
}

/// Recursive `take_fixed_size_list` child index scratch (`len * vlen * size_of::<usize>()`),
/// traversing nested `FixedSizeList`, `Struct`, and `Union` fields.
fn estimate_fsl_index_scratch(
    dt: &DataType,
    len: usize,
    depth: usize,
) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow type nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    match dt {
        DataType::Dictionary(_, v) => estimate_fsl_index_scratch(v.as_ref(), len, depth + 1),
        DataType::FixedSizeList(child, size) => {
            let vlen = (*size).max(0) as usize;
            let child_len = len
                .checked_mul(vlen)
                .ok_or_else(|| "Dictionary take_fixed_size_list child length overflow".to_string())?;
            let own = child_len
                .checked_mul(std::mem::size_of::<usize>())
                .ok_or_else(|| "Dictionary take_fixed_size_list scratch overflow".to_string())?;
            let nested = estimate_fsl_index_scratch(child.data_type(), child_len, depth + 1)?;
            own.checked_add(nested)
                .ok_or_else(|| "Dictionary nested take_fixed_size_list scratch overflow".to_string())
        }
        DataType::Struct(fields) => {
            let mut sum = 0usize;
            for f in fields.iter() {
                sum = sum
                    .checked_add(estimate_fsl_index_scratch(f.data_type(), len, depth + 1)?)
                    .ok_or_else(|| "Struct take_fixed_size_list scratch overflow".to_string())?;
            }
            Ok(sum)
        }
        DataType::Union(fields, _) => {
            let mut sum = 0usize;
            for (_, f) in fields.iter() {
                sum = sum
                    .checked_add(estimate_fsl_index_scratch(f.data_type(), len, depth + 1)?)
                    .ok_or_else(|| "Union take_fixed_size_list scratch overflow".to_string())?;
            }
            Ok(sum)
        }
        _ => Ok(0),
    }
}

/// Element count of entry `idx` inside a `List`/`LargeList`/`Map` (or nested `Dictionary` wrapping one).
fn dict_list_entry_len(arr: &dyn Array, idx: usize, depth: usize) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    if idx >= arr.len() || arr.is_null(idx) {
        return Ok(0);
    }
    match arr.data_type() {
        DataType::List(_) => {
            let a = arr.as_any().downcast_ref::<ListArray>().ok_or("Expected ListArray")?;
            let offs = a.value_offsets();
            offs[idx + 1]
                .as_usize()
                .checked_sub(offs[idx].as_usize())
                .ok_or_else(|| "Invalid ListArray offsets".to_string())
        }
        DataType::LargeList(_) => {
            let a = arr.as_any().downcast_ref::<LargeListArray>().ok_or("Expected LargeListArray")?;
            let offs = a.value_offsets();
            offs[idx + 1]
                .as_usize()
                .checked_sub(offs[idx].as_usize())
                .ok_or_else(|| "Invalid LargeListArray offsets".to_string())
        }
        DataType::Map(_, _) => {
            let a = arr.as_any().downcast_ref::<MapArray>().ok_or("Expected MapArray")?;
            let offs = a.value_offsets();
            offs[idx + 1]
                .as_usize()
                .checked_sub(offs[idx].as_usize())
                .ok_or_else(|| "Invalid MapArray offsets".to_string())
        }
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => dict_list_entry_len_typed::<Int8Type>(arr, idx, depth),
            DataType::Int16 => dict_list_entry_len_typed::<Int16Type>(arr, idx, depth),
            DataType::Int32 => dict_list_entry_len_typed::<Int32Type>(arr, idx, depth),
            DataType::Int64 => dict_list_entry_len_typed::<Int64Type>(arr, idx, depth),
            DataType::UInt8 => dict_list_entry_len_typed::<UInt8Type>(arr, idx, depth),
            DataType::UInt16 => dict_list_entry_len_typed::<UInt16Type>(arr, idx, depth),
            DataType::UInt32 => dict_list_entry_len_typed::<UInt32Type>(arr, idx, depth),
            DataType::UInt64 => dict_list_entry_len_typed::<UInt64Type>(arr, idx, depth),
            other => Err(format!("Unsupported Dictionary key type: {other:?}")),
        },
        _ => Ok(0),
    }
}

fn dict_list_entry_len_typed<K: arrow::datatypes::ArrowDictionaryKeyType>(
    arr: &dyn Array,
    idx: usize,
    depth: usize,
) -> Result<usize, String> {
    let d = arr
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or("Expected nested DictionaryArray")?;
    if d.keys().is_null(idx) {
        return Ok(0);
    }
    let inner_idx = d
        .keys()
        .value(idx)
        .to_usize()
        .ok_or_else(|| "Negative or invalid nested Dictionary key index".to_string())?;
    if inner_idx >= d.values().len() {
        return Err("Nested Dictionary key index out of bounds".to_string());
    }
    dict_list_entry_len(d.values().as_ref(), inner_idx, depth + 1)
}

/// Extract the unit element byte width of the innermost `List`/`LargeList`/`Map`'s child array
/// after unwrapping any outer `Dictionary` layers.
fn innermost_list_child_unit_bytes(arr: &dyn Array, depth: usize) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    match arr.data_type() {
        DataType::Dictionary(k, _) => {
            let inner: &dyn Array = match k.as_ref() {
                DataType::Int8 => arr.as_any().downcast_ref::<DictionaryArray<Int8Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::Int16 => arr.as_any().downcast_ref::<DictionaryArray<Int16Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::Int32 => arr.as_any().downcast_ref::<DictionaryArray<Int32Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::Int64 => arr.as_any().downcast_ref::<DictionaryArray<Int64Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt8 => arr.as_any().downcast_ref::<DictionaryArray<UInt8Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt16 => arr.as_any().downcast_ref::<DictionaryArray<UInt16Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt32 => arr.as_any().downcast_ref::<DictionaryArray<UInt32Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                DataType::UInt64 => arr.as_any().downcast_ref::<DictionaryArray<UInt64Type>>().ok_or("Expected DictionaryArray")?.values().as_ref(),
                other => return Err(format!("Unsupported Dictionary key type: {other:?}")),
            };
            innermost_list_child_unit_bytes(inner, depth + 1)
        }
        DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _) => {
            let (vis, child_arr): (usize, ArrayRef) = match arr.data_type() {
                DataType::List(_) => {
                    let a = arr.as_any().downcast_ref::<ListArray>().ok_or("Expected ListArray")?;
                    let offs = a.value_offsets();
                    let f = offs[0].as_usize();
                    let l = offs[a.len()].as_usize();
                    let v = l.checked_sub(f).ok_or("Invalid ListArray offsets")?;
                    (v, a.values().slice(f, v))
                }
                DataType::LargeList(_) => {
                    let a = arr.as_any().downcast_ref::<LargeListArray>().ok_or("Expected LargeListArray")?;
                    let offs = a.value_offsets();
                    let f = offs[0].as_usize();
                    let l = offs[a.len()].as_usize();
                    let v = l.checked_sub(f).ok_or("Invalid LargeListArray offsets")?;
                    (v, a.values().slice(f, v))
                }
                DataType::Map(_, _) => {
                    let a = arr.as_any().downcast_ref::<MapArray>().ok_or("Expected MapArray")?;
                    let offs = a.value_offsets();
                    let f = offs[0].as_usize();
                    let l = offs[a.len()].as_usize();
                    let v = l.checked_sub(f).ok_or("Invalid MapArray offsets")?;
                    (v, std::sync::Arc::new(a.entries().slice(f, v)) as ArrayRef)
                }
                _ => unreachable!(),
            };
            let eff_child_dt = unwrap_dictionary_value_type(child_arr.data_type());
            if let Some(w) = fixed_element_byte_width(eff_child_dt) {
                Ok(w.max(1))
            } else if vis == 0 {
                Ok(std::mem::size_of::<usize>())
            } else {
                let cb = estimate_array_slice_budget(child_arr.as_ref(), depth + 1)?;
                Ok((cb.hydrated_bytes / vis).max(std::mem::size_of::<usize>()))
            }
        }
        _ => Ok(std::mem::size_of::<usize>()),
    }
}

/// Maximum logical row slots walked lazily when resolving nested `Dictionary`/`FixedSizeList`
/// chains in `estimate_take_list_avg_prealloc` (bounds CPU time with ZERO heap allocation).
const MAX_LAZY_ROW_MAP_SLOTS: usize = 1_048_576;

/// Zero-allocation lazy row-transform layer stored in a fixed-depth stack array
/// (`[RowTransform; MAX_SCHEMA_NESTING_DEPTH + 1]`) so nested-dictionary pre-allocation
/// estimation NEVER allocates a `Vec<Option<usize>>` before `MemoryBudget` admission (closes
/// FA-P1-04 R10 §2.4!).
#[derive(Clone, Copy)]
enum RowTransform<'a> {
    Dict(&'a dyn Array),
    FixedSizeList { vlen: usize },
}

fn dict_lookup_key_at<K: arrow::datatypes::ArrowDictionaryKeyType>(
    arr: &dyn Array,
    idx: usize,
) -> Result<Option<usize>, String> {
    let d = arr
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| "Expected nested DictionaryArray".to_string())?;
    if idx >= d.keys().len() {
        return Err("Nested Dictionary row map index out of bounds".to_string());
    }
    if d.keys().is_null(idx) {
        return Ok(None);
    }
    let target = d
        .keys()
        .value(idx)
        .to_usize()
        .ok_or_else(|| "Negative or invalid nested Dictionary key index".to_string())?;
    if target >= d.values().len() {
        return Err("Nested Dictionary key index out of bounds".to_string());
    }
    Ok(Some(target))
}

fn dict_lookup_key(arr: &dyn Array, idx: usize) -> Result<Option<usize>, String> {
    match arr.data_type() {
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => dict_lookup_key_at::<Int8Type>(arr, idx),
            DataType::Int16 => dict_lookup_key_at::<Int16Type>(arr, idx),
            DataType::Int32 => dict_lookup_key_at::<Int32Type>(arr, idx),
            DataType::Int64 => dict_lookup_key_at::<Int64Type>(arr, idx),
            DataType::UInt8 => dict_lookup_key_at::<UInt8Type>(arr, idx),
            DataType::UInt16 => dict_lookup_key_at::<UInt16Type>(arr, idx),
            DataType::UInt32 => dict_lookup_key_at::<UInt32Type>(arr, idx),
            DataType::UInt64 => dict_lookup_key_at::<UInt64Type>(arr, idx),
            other => Err(format!("Unsupported Dictionary key type: {other:?}")),
        },
        _ => Err("Expected DictionaryArray in RowTransform".to_string()),
    }
}

fn dict_values_ref(arr: &dyn Array) -> Result<&dyn Array, String> {
    match arr.data_type() {
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => Ok(arr
                .as_any()
                .downcast_ref::<DictionaryArray<Int8Type>>()
                .ok_or("Expected DictionaryArray")?
                .values()
                .as_ref()),
            DataType::Int16 => Ok(arr
                .as_any()
                .downcast_ref::<DictionaryArray<Int16Type>>()
                .ok_or("Expected DictionaryArray")?
                .values()
                .as_ref()),
            DataType::Int32 => Ok(arr
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .ok_or("Expected DictionaryArray")?
                .values()
                .as_ref()),
            DataType::Int64 => Ok(arr
                .as_any()
                .downcast_ref::<DictionaryArray<Int64Type>>()
                .ok_or("Expected DictionaryArray")?
                .values()
                .as_ref()),
            DataType::UInt8 => Ok(arr
                .as_any()
                .downcast_ref::<DictionaryArray<UInt8Type>>()
                .ok_or("Expected DictionaryArray")?
                .values()
                .as_ref()),
            DataType::UInt16 => Ok(arr
                .as_any()
                .downcast_ref::<DictionaryArray<UInt16Type>>()
                .ok_or("Expected DictionaryArray")?
                .values()
                .as_ref()),
            DataType::UInt32 => Ok(arr
                .as_any()
                .downcast_ref::<DictionaryArray<UInt32Type>>()
                .ok_or("Expected DictionaryArray")?
                .values()
                .as_ref()),
            DataType::UInt64 => Ok(arr
                .as_any()
                .downcast_ref::<DictionaryArray<UInt64Type>>()
                .ok_or("Expected DictionaryArray")?
                .values()
                .as_ref()),
            other => Err(format!("Unsupported Dictionary key type: {other:?}")),
        },
        _ => Err("Expected DictionaryArray".to_string()),
    }
}

fn resolve_row_transform_slot(
    transforms: &[RowTransform<'_>],
    slot: usize,
    total_fsl_stride: usize,
) -> Result<Option<usize>, String> {
    let mut rem = slot;
    let mut stride = total_fsl_stride;
    let mut cur = rem / stride;
    rem %= stride;
    for &t in transforms {
        match t {
            RowTransform::Dict(arr) => match dict_lookup_key(arr, cur)? {
                Some(next) => cur = next,
                None => return Ok(None),
            },
            RowTransform::FixedSizeList { vlen } => {
                stride /= vlen;
                let sub = rem / stride;
                rem %= stride;
                cur = cur
                    .checked_mul(vlen)
                    .and_then(|v| v.checked_add(sub))
                    .ok_or_else(|| "FixedSizeList row transform index overflow".to_string())?;
            }
        }
    }
    Ok(Some(cur))
}

/// Compute `arrow_select::take::take_list`'s average-length pre-allocation (`take.rs:1015-1038`)
/// for `List`/`LargeList`/`Map` columns — preserving exact post-cast row mapping & row count
/// across arbitrarily nested `Dictionary` -> `Struct` -> `FixedSizeList` -> `List`/`LargeList`/`Map`
/// combinations using a ZERO-ALLOCATION stack transform chain (closes FA-P1-04 R10 §2.4)!
fn estimate_take_list_avg_prealloc(
    values: &dyn Array,
    keys_len: usize,
    depth: usize,
) -> Result<usize, String> {
    if !data_type_has_list_or_map(values.data_type()) {
        return Ok(0);
    }
    let mut stack = [RowTransform::FixedSizeList { vlen: 1 }; MAX_SCHEMA_NESTING_DEPTH + 1];
    estimate_take_list_avg_prealloc_lazy(values, &mut stack, 0, values.len(), 1, keys_len, depth)
}

fn estimate_take_list_avg_prealloc_lazy<'a>(
    values: &'a dyn Array,
    stack: &mut [RowTransform<'a>; MAX_SCHEMA_NESTING_DEPTH + 1],
    t_len: usize,
    logical_len: usize,
    total_fsl_stride: usize,
    keys_len: usize,
    depth: usize,
) -> Result<usize, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    if keys_len == 0 || !data_type_has_list_or_map(values.data_type()) {
        return Ok(0);
    }
    let val_len = if t_len == 0 { values.len() } else { logical_len };
    if val_len == 0 {
        return Ok(0);
    }
    match values.data_type() {
        DataType::Dictionary(_, _) => {
            if t_len >= stack.len() {
                return Err(format!(
                    "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
                ));
            }
            let inner_vals = dict_values_ref(values)?;
            let next_logical_len = if t_len == 0 { values.len() } else { logical_len };
            if next_logical_len > MAX_LAZY_ROW_MAP_SLOTS {
                return Err(format!(
                    "Nested Dictionary expansion exceeds maximum estimation slot bound ({MAX_LAZY_ROW_MAP_SLOTS})"
                ));
            }
            stack[t_len] = RowTransform::Dict(values);
            estimate_take_list_avg_prealloc_lazy(
                inner_vals,
                stack,
                t_len + 1,
                next_logical_len,
                total_fsl_stride,
                keys_len,
                depth + 1,
            )
        }
        DataType::Struct(_) => {
            // `take_struct` forwards the outer indices to every child column while preserving the
            // exact post-cast transform stack and row count produced by any enclosing Dictionary cast!
            let a = values
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or("Expected StructArray")?;
            let mut sum = 0usize;
            for c in a.columns() {
                sum = sum
                    .checked_add(estimate_take_list_avg_prealloc_lazy(
                        c.as_ref(),
                        stack,
                        t_len,
                        logical_len,
                        total_fsl_stride,
                        keys_len,
                        depth + 1,
                    )?)
                    .ok_or_else(|| "Struct take_list avg prealloc overflow".to_string())?;
            }
            Ok(sum)
        }
        DataType::FixedSizeList(_, size) => {
            let a = values
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or("Expected FixedSizeListArray")?;
            let vlen = (*size).max(0) as usize;
            if vlen == 0 {
                return Ok(0);
            }
            let child_keys_len = keys_len
                .checked_mul(vlen)
                .ok_or_else(|| "FixedSizeList take_list keys_len overflow".to_string())?;
            if t_len == 0 {
                estimate_take_list_avg_prealloc_lazy(
                    a.values().as_ref(),
                    stack,
                    0,
                    a.values().len(),
                    1,
                    child_keys_len,
                    depth + 1,
                )
            } else {
                if t_len >= stack.len() {
                    return Err(format!(
                        "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
                    ));
                }
                let next_logical_len = logical_len
                    .checked_mul(vlen)
                    .ok_or_else(|| "FixedSizeList row_map expansion overflow".to_string())?;
                let next_stride = total_fsl_stride
                    .checked_mul(vlen)
                    .ok_or_else(|| "FixedSizeList stride overflow".to_string())?;
                if next_logical_len > MAX_LAZY_ROW_MAP_SLOTS {
                    return Err(format!(
                        "Nested Dictionary FixedSizeList expansion exceeds safe estimation bound ({MAX_LAZY_ROW_MAP_SLOTS})"
                    ));
                }
                stack[t_len] = RowTransform::FixedSizeList { vlen };
                estimate_take_list_avg_prealloc_lazy(
                    a.values().as_ref(),
                    stack,
                    t_len + 1,
                    next_logical_len,
                    next_stride,
                    child_keys_len,
                    depth + 1,
                )
            }
        }
        DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _) => {
            let (vis, child_arr): (usize, ArrayRef) = match values.data_type() {
                DataType::List(_) => {
                    let a = values
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .ok_or_else(|| "Expected ListArray".to_string())?;
                    let offs = a.value_offsets();
                    let vis_first = offs[0].as_usize();
                    let vis_last = offs[a.len()].as_usize();
                    let v = vis_last
                        .checked_sub(vis_first)
                        .ok_or_else(|| "Invalid ListArray offsets".to_string())?;
                    (v, a.values().slice(vis_first, v))
                }
                DataType::LargeList(_) => {
                    let a = values
                        .as_any()
                        .downcast_ref::<LargeListArray>()
                        .ok_or_else(|| "Expected LargeListArray".to_string())?;
                    let offs = a.value_offsets();
                    let vis_first = offs[0].as_usize();
                    let vis_last = offs[a.len()].as_usize();
                    let v = vis_last
                        .checked_sub(vis_first)
                        .ok_or_else(|| "Invalid LargeListArray offsets".to_string())?;
                    (v, a.values().slice(vis_first, v))
                }
                DataType::Map(_, _) => {
                    let a = values
                        .as_any()
                        .downcast_ref::<MapArray>()
                        .ok_or_else(|| "Expected MapArray".to_string())?;
                    let offs = a.value_offsets();
                    let vis_first = offs[0].as_usize();
                    let vis_last = offs[a.len()].as_usize();
                    let v = vis_last
                        .checked_sub(vis_first)
                        .ok_or_else(|| "Invalid MapArray offsets".to_string())?;
                    (v, std::sync::Arc::new(a.entries().slice(vis_first, v)) as ArrayRef)
                }
                _ => unreachable!(),
            };
            if t_len > 0 && data_type_has_list_or_map(child_arr.data_type()) {
                return Err(
                    "Nested Dictionary containing multi-level List/Map values is not supported for Flight IPC hydration"
                        .to_string(),
                );
            }
            let total_child_len = if t_len == 0 {
                vis
            } else {
                let transforms = &stack[..t_len];
                let mut s = 0usize;
                for slot in 0..val_len {
                    if let Some(idx) =
                        resolve_row_transform_slot(transforms, slot, total_fsl_stride)?
                    {
                        let el = dict_list_entry_len(values, idx, depth + 1)?;
                        s = s.checked_add(el).ok_or_else(|| {
                            "Mapped List/Map expanded child length overflow".to_string()
                        })?;
                    }
                }
                s
            };
            let own_prealloc = if total_child_len == 0 {
                0usize
            } else {
                let est_child_len = (total_child_len / val_len)
                    .checked_mul(keys_len)
                    .ok_or_else(|| "take_list estimated child length overflow".to_string())?;
                let child_unit_bytes = innermost_list_child_unit_bytes(values, depth + 1)?;
                let data_prealloc = est_child_len
                    .checked_mul(child_unit_bytes)
                    .ok_or_else(|| "take_list prealloc byte count overflow".to_string())?;
                let idx_prealloc = est_child_len
                    .checked_mul(std::mem::size_of::<usize>())
                    .ok_or_else(|| "take_list child index prealloc overflow".to_string())?;
                data_prealloc.max(idx_prealloc)
            };
            // Recurse into nested List/Struct children when not under a nested dict transform
            let nested_keys = (total_child_len / val_len)
                .checked_mul(keys_len)
                .unwrap_or(keys_len)
                .max(keys_len);
            let mut child_stack =
                [RowTransform::FixedSizeList { vlen: 1 }; MAX_SCHEMA_NESTING_DEPTH + 1];
            let nested_prealloc = estimate_take_list_avg_prealloc_lazy(
                child_arr.as_ref(),
                &mut child_stack,
                0,
                child_arr.len(),
                1,
                nested_keys,
                depth + 1,
            )?;
            own_prealloc
                .checked_add(nested_prealloc)
                .ok_or_else(|| "Nested take_list avg prealloc overflow".to_string())
        }
        _ => Ok(0),
    }
}

fn estimate_dictionary_slice_budget<K: arrow::datatypes::ArrowDictionaryKeyType>(
    col: &dyn Array,
    depth: usize,
) -> Result<ArraySliceBudget, String> {
    let dict = col
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| "Failed to downcast DictionaryArray for IPC budget estimation".to_string())?;
    let keys = dict.keys();
    let values = dict.values();
    if data_type_has_ree(values.data_type()) || data_type_has_union(values.data_type()) {
        return Err(
            "Dictionary containing RunEndEncoded or Union values is not supported for Flight IPC hydration"
                .to_string(),
        );
    }
    let len = keys.len();
    let eff_val_dt = unwrap_dictionary_value_type(values.data_type());

    let has_any_nulls = keys.null_count() > 0 || values.null_count() > 0;
    let validity_bytes = if has_any_nulls {
        len.checked_add(7)
            .map(|v| v / 8)
            .ok_or_else(|| "Dictionary validity bitmap overflow".to_string())?
    } else {
        0
    };
    // `take_nulls` (`arrow-select/take.rs:561-567`) can reuse a bit-offset sliced key null bitmap,
    // which `arrow-ipc/writer.rs` later re-encodes in `u64` words during IPC serialization!
    let key_bitmap_ipc_scratch = if keys
        .nulls()
        .map_or(false, |n| n.null_count() > 0 && n.inner().offset() % 8 != 0)
    {
        validity_bytes
            .checked_add(7)
            .map(|v| (v / 8) * 8)
            .ok_or_else(|| "Dictionary key bitmap IPC scratch overflow".to_string())?
    } else {
        0
    };
    let mut hydrated_bytes = checked_bitmap_bytes(has_any_nulls, len)?;
    // Trailing offset sentinel (`len + 1` offsets in `take_bytes` / `take_list`)
    let extra_offset_slot = match eff_val_dt {
        DataType::LargeUtf8 | DataType::LargeBinary | DataType::LargeList(_) => 8usize,
        DataType::Utf8 | DataType::Binary | DataType::List(_) | DataType::Map(_, _) => 4usize,
        _ => 0usize,
    };
    hydrated_bytes = hydrated_bytes
        .checked_add(extra_offset_slot)
        .ok_or_else(|| "Dictionary offset sentinel overflow".to_string())?;

    let mut take_scratch_bytes = 0usize;
    // `arrow_cast::cast::dictionary::unpack_dictionary` first runs `cast_with_options(values, to_type)`
    // when `values` itself contains a nested Dictionary!
    if data_type_has_dictionary(values.data_type()) {
        let val_b = estimate_array_slice_budget(values.as_ref(), depth + 1)?;
        take_scratch_bytes = take_scratch_bytes
            .checked_add(val_b.hydrated_bytes)
            .and_then(|v| v.checked_add(val_b.take_scratch_bytes))
            .ok_or_else(|| "Nested dictionary values hydration scratch overflow".to_string())?;
    }

    // `arrow_select::take::take` (`take.rs:76-89, 1651-1668`) widens Int8/UInt8/Int16/UInt16
    // dictionary keys into a freshly allocated `UInt32Array` (`len * 4` bytes + key bitmap) that
    // coexists simultaneously with `offsets` and nullable `source_ranges` throughout `take_impl`!
    if std::mem::size_of::<K::Native>() < 4 {
        let widened_indices = len
            .checked_mul(4)
            .and_then(|v| {
                checked_bitmap_bytes(keys.null_count() > 0, len)
                    .ok()
                    .and_then(|b| v.checked_add(b))
            })
            .ok_or_else(|| "Dictionary narrow-key to_indices widening scratch overflow".to_string())?;
        take_scratch_bytes = take_scratch_bytes
            .checked_add(widened_indices)
            .ok_or_else(|| "Dictionary narrow-key to_indices total scratch overflow".to_string())?;
    }

    let null_elem_size = checked_null_slot_width(eff_val_dt, depth + 1)?;
    let mut valid_output_count = 0usize;
    let mut expanded_child_slots = 0usize;
    let mut payload_only_bytes = 0usize;

    for i in 0..len {
        if keys.is_null(i) {
            hydrated_bytes = hydrated_bytes
                .checked_add(null_elem_size)
                .ok_or_else(|| "Dictionary IPC hydration byte count overflow".to_string())?;
        } else {
            let idx = keys
                .value(i)
                .to_usize()
                .ok_or_else(|| "Negative or invalid Dictionary key index".to_string())?;
            if idx >= values.len() {
                return Err("Dictionary key index out of bounds".to_string());
            }
            // Valid key index `idx`: ALWAYS inspect `estimate_single_value_budget` (even when
            // `values.is_null(idx)` is true for container types like `Struct`, where `take_struct`
            // passes the valid index straight to non-null child columns — closes FA-P1-04!).
            valid_output_count += 1;
            let (elem_bytes, child_slots) =
                estimate_single_value_budget(values.as_ref(), idx, depth + 1)?;
            hydrated_bytes = hydrated_bytes
                .checked_add(elem_bytes)
                .ok_or_else(|| "Dictionary IPC hydration byte count overflow".to_string())?;
            if !values.is_null(idx) {
                payload_only_bytes = payload_only_bytes
                    .checked_add(elem_bytes)
                    .ok_or_else(|| "Dictionary payload byte count overflow".to_string())?;
            }
            expanded_child_slots = expanded_child_slots
                .checked_add(child_slots)
                .ok_or_else(|| "Dictionary nested child slot count overflow".to_string())?;
        }
    }

    // `take_byte_view` (`arrow-select/take.rs:990-999`) clones ALL `data_buffers()` from any
    // `Utf8View`/`BinaryView` leaf even when unreferenced by selected keys, and `arrow-ipc/writer.rs:2479`
    // serializes every buffer verbatim!
    let mut view_buf_lens: Vec<usize> = Vec::new();
    collect_retained_view_buffers(values.as_ref(), depth, &mut view_buf_lens)?;
    let mut view_buf_total = 0usize;
    for &bl in &view_buf_lens {
        view_buf_total = view_buf_total
            .checked_add(bl)
            .ok_or_else(|| "Dictionary ByteView retained data_buffers overflow".to_string())?;
    }
    hydrated_bytes = hydrated_bytes
        .checked_add(view_buf_total)
        .ok_or_else(|| "Dictionary ByteView hydrated byte count overflow".to_string())?;

    // Account for `arrow_select::take` temporary buffers that coexist with output + input:
    // 1. `take_nulls` output null bitmap when keys or values have nulls
    if has_any_nulls {
        let null_bmp = checked_bitmap_bytes(true, len)?;
        take_scratch_bytes = take_scratch_bytes
            .checked_add(null_bmp)
            .ok_or_else(|| "Dictionary take_nulls scratch overflow".to_string())?;
    }
    // 2. `take_bytes` nullable path (`arrow-select 60.2 take.rs:913`): allocates
    //    `source_ranges = Vec::<(usize, usize)>::with_capacity(valid_output_count)` (16 B/valid on
    //    64-bit) simultaneously with widened `to_indices`, `offsets`, `values`, and input!
    let nullable_byte_leaves = count_nullable_byte_leaves(values.as_ref(), has_any_nulls, depth)?;
    let ranges_multiplier = if has_any_nulls {
        nullable_byte_leaves.max(1)
    } else {
        nullable_byte_leaves
    };
    if ranges_multiplier > 0 {
        let ranges_bytes = valid_output_count
            .checked_mul(2 * std::mem::size_of::<usize>())
            .and_then(|v| v.checked_mul(ranges_multiplier))
            .ok_or_else(|| "Dictionary nullable take source_ranges scratch overflow".to_string())?;
        take_scratch_bytes = take_scratch_bytes
            .checked_add(ranges_bytes)
            .ok_or_else(|| "Dictionary nullable take scratch overflow".to_string())?;
    }
    // 3. `take_list` / `take_map` / `take_fixed_size_list` index buffers AND `take_list`'s
    //    average-length pre-allocation (`arrow-select/take.rs:1015-1038`), recursively across
    //    nested `Dictionary`, `FixedSizeList`, `Struct`, and `Union`!
    let avg_prealloc = estimate_take_list_avg_prealloc(values.as_ref(), len, depth + 1)?;
    let fsl_extra = estimate_fsl_index_scratch(eff_val_dt, len, depth + 1)?;
    let needs_container_idx_scratch = matches!(
        eff_val_dt,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Map(_, _)
            | DataType::Struct(_)
    );
    let container_base = if needs_container_idx_scratch {
        expanded_child_slots
            .checked_mul(std::mem::size_of::<usize>())
            .and_then(|v| {
                len.checked_mul(2 * std::mem::size_of::<usize>())
                    .and_then(|l| v.checked_add(l))
            })
            .ok_or_else(|| "Dictionary container take scratch overflow".to_string())?
    } else {
        0
    };
    let list_scratch = container_base
        .checked_add(avg_prealloc)
        .and_then(|v| v.checked_add(fsl_extra))
        .ok_or_else(|| "Dictionary take_list/fsl scratch overflow".to_string())?;
    take_scratch_bytes = take_scratch_bytes
        .checked_add(list_scratch)
        .ok_or_else(|| "Dictionary take_list total scratch overflow".to_string())?;

    // Account for 64-byte-aligned IPC body + write ops of the hydrated output buffers
    let mut ipc_body_bytes = 0usize;
    let mut ipc_write_ops = 0usize;
    let mut ipc_meta_entries = 1usize; // FieldNode
    record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, validity_bytes)?;
    match eff_val_dt {
        DataType::Utf8 | DataType::Binary => {
            let off_len = len
                .checked_add(1)
                .and_then(|n| n.checked_mul(4))
                .ok_or_else(|| "Dictionary hydrated offsets overflow".to_string())?;
            let val_len = payload_only_bytes.saturating_sub(valid_output_count.saturating_mul(4));
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, off_len)?;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, val_len)?;
        }
        DataType::LargeUtf8 | DataType::LargeBinary => {
            let off_len = len
                .checked_add(1)
                .and_then(|n| n.checked_mul(8))
                .ok_or_else(|| "Dictionary hydrated large offsets overflow".to_string())?;
            let val_len = payload_only_bytes.saturating_sub(valid_output_count.saturating_mul(8));
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, off_len)?;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, val_len)?;
        }
        DataType::Utf8View | DataType::BinaryView => {
            let views_len = len
                .checked_mul(16)
                .ok_or_else(|| "Dictionary hydrated ByteView views overflow".to_string())?;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, views_len)?;
            for &bl in &view_buf_lens {
                record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, bl)?;
            }
            ipc_write_ops = ipc_write_ops.max(2);
        }
        _ => {
            let (nested_meta, nested_bufs) =
                estimate_datatype_ipc_meta_and_buffers(eff_val_dt, depth + 1)?;
            let non_view_hydrated = hydrated_bytes.saturating_sub(view_buf_total);
            record_ipc_buffer(
                &mut ipc_body_bytes,
                &mut ipc_write_ops,
                &mut ipc_meta_entries,
                non_view_hydrated,
            )?;
            for &bl in &view_buf_lens {
                record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, bl)?;
            }
            // Worst-case 64-byte alignment padding across every nested IPC buffer slot in `eff_val_dt`
            let nested_pad_bound = nested_bufs
                .checked_mul(64)
                .ok_or_else(|| "Dictionary nested IPC alignment padding overflow".to_string())?;
            ipc_body_bytes = ipc_body_bytes
                .checked_add(nested_pad_bound)
                .ok_or_else(|| "Dictionary nested IPC body byte count overflow".to_string())?;
            ipc_write_ops = ipc_write_ops.max(2);
            ipc_meta_entries = ipc_meta_entries
                .checked_add(nested_meta)
                .ok_or_else(|| "Dictionary nested IPC metadata entry overflow".to_string())?;
        }
    }

    Ok(ArraySliceBudget {
        hydrated_bytes,
        ipc_body_bytes,
        ipc_write_ops,
        ipc_encode_scratch_bytes: key_bitmap_ipc_scratch,
        take_scratch_bytes,
        ipc_meta_entries,
        has_dictionary: true,
    })
}

fn estimate_ree_slice_budget<R: arrow::datatypes::RunEndIndexType>(
    col: &dyn Array,
    depth: usize,
) -> Result<ArraySliceBudget, String> {
    let ree = col
        .as_any()
        .downcast_ref::<RunArray<R>>()
        .ok_or_else(|| "Failed to downcast RunArray for IPC budget estimation".to_string())?;
    let run_ends = ree.run_ends().values();
    let values = ree.values();
    if data_type_has_dictionary(values.data_type()) {
        return Err(
            "RunEndEncoded containing Dictionary values is not supported for Flight IPC hydration"
                .to_string(),
        );
    }
    let slice_start = ree.offset();
    let slice_end = slice_start
        .checked_add(ree.len())
        .ok_or_else(|| "RunEndEncoded slice range overflow".to_string())?;

    let mut prev_end: usize = 0;
    let mut first_active_run: Option<usize> = None;
    let mut last_active_run: usize = 0;
    for (run_idx, end_val) in run_ends.iter().enumerate() {
        let end_u = end_val
            .to_usize()
            .ok_or_else(|| "Invalid negative RunEndEncoded run_end".to_string())?;
        if end_u <= prev_end {
            return Err("Non-strictly-increasing RunEndEncoded run_ends".to_string());
        }
        if ree.len() > 0 && end_u > slice_start && prev_end < slice_end {
            if first_active_run.is_none() {
                first_active_run = Some(run_idx);
            }
            last_active_run = run_idx + 1;
        }
        prev_end = end_u;
    }

    let Some(start_run) = first_active_run else {
        // `arrow-ipc/writer.rs:1322-1324,2666-2681` recursively serializes the empty values
        // subtree (including 64B-aligned zero offsets for empty Utf8/List) plus 4 metadata entries
        // (REE FieldNode + run_ends FieldNode + run_ends validity slot + run_ends data slot).
        let empty_vals = values.slice(0, 0);
        let empty_vb = estimate_array_slice_budget(empty_vals.as_ref(), depth + 1)?;
        return Ok(ArraySliceBudget {
            hydrated_bytes: empty_vb.hydrated_bytes,
            ipc_body_bytes: empty_vb.ipc_body_bytes,
            ipc_write_ops: empty_vb.ipc_write_ops,
            ipc_encode_scratch_bytes: empty_vb.ipc_encode_scratch_bytes,
            take_scratch_bytes: 0,
            ipc_meta_entries: empty_vb.ipc_meta_entries.saturating_add(4),
            has_dictionary: false,
        });
    };
    let active_runs = last_active_run - start_run;
    let run_ends_bytes = active_runs
        .checked_mul(std::mem::size_of::<R::Native>())
        .ok_or_else(|| "RunEndEncoded run_ends byte count overflow".to_string())?;
    let active_vals = values.slice(start_run, active_runs);
    let val_budget = estimate_array_slice_budget(active_vals.as_ref(), depth + 1)?;
    let mut ipc_body_bytes = val_budget.ipc_body_bytes;
    let mut ipc_write_ops = val_budget.ipc_write_ops;
    // Parent REE FieldNode + run_ends FieldNode + run_ends validity slot = 3 (+ 1 from record_ipc_buffer = 4)
    let mut ipc_meta_entries = val_budget.ipc_meta_entries.saturating_add(3);
    record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, run_ends_bytes)?;
    // `arrow-ipc/writer.rs:1326-1346`: BOTH non-zero start AND prefix slices (`slice_end < prev_end`)
    // allocate a fresh adjusted `run_ends` buffer!
    let reencode_runs = if slice_start > 0 || slice_end < prev_end {
        run_ends_bytes
    } else {
        0
    };
    Ok(ArraySliceBudget {
        hydrated_bytes: run_ends_bytes
            .checked_add(val_budget.hydrated_bytes)
            .ok_or_else(|| "RunEndEncoded hydrated byte count overflow".to_string())?,
        ipc_body_bytes,
        ipc_write_ops,
        ipc_encode_scratch_bytes: val_budget
            .ipc_encode_scratch_bytes
            .checked_add(reencode_runs)
            .ok_or_else(|| "RunEndEncoded IPC scratch overflow".to_string())?,
        take_scratch_bytes: val_budget.take_scratch_bytes,
        ipc_meta_entries,
        has_dictionary: val_budget.has_dictionary,
    })
}

fn estimate_array_slice_budget(col: &dyn Array, depth: usize) -> Result<ArraySliceBudget, String> {
    if depth > MAX_SCHEMA_NESTING_DEPTH {
        return Err(format!(
            "Arrow array nesting depth exceeds maximum allowed limit ({MAX_SCHEMA_NESTING_DEPTH})"
        ));
    }
    let len = col.len();
    if let Some(w) = fixed_element_byte_width(col.data_type()) {
        let (bmp_bytes, bmp_scratch) = validity_bitmap_ipc_bytes(col)?;
        let (data_bytes, bool_scratch) = if matches!(col.data_type(), DataType::Boolean) {
            let b = len
                .checked_add(7)
                .map(|v| v / 8)
                .ok_or_else(|| "Boolean array size overflow".to_string())?;
            let bs = if col
                .as_any()
                .downcast_ref::<BooleanArray>()
                .map_or(false, |a| a.values().offset() % 8 != 0)
            {
                b.checked_add(7)
                    .map(|v| (v / 8) * 8)
                    .ok_or_else(|| "Boolean array u64 scratch overflow".to_string())?
            } else {
                0
            };
            (b, bs)
        } else {
            let d = len
                .checked_mul(w)
                .ok_or_else(|| "Fixed-width array size overflow".to_string())?;
            (d, 0)
        };
        let mut ipc_body_bytes = 0usize;
        let mut ipc_write_ops = 0usize;
        let mut ipc_meta_entries = 1usize; // FieldNode
        if !matches!(col.data_type(), DataType::Null) {
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, bmp_bytes)?;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, data_bytes)?;
        }
        let total = data_bytes
            .checked_add(bmp_bytes)
            .ok_or_else(|| "Fixed-width array total size overflow".to_string())?;
        return Ok(ArraySliceBudget {
            hydrated_bytes: total,
            ipc_body_bytes,
            ipc_write_ops,
            ipc_encode_scratch_bytes: bmp_scratch
                .checked_add(bool_scratch)
                .ok_or_else(|| "Fixed-width IPC scratch overflow".to_string())?,
            take_scratch_bytes: 0,
            ipc_meta_entries,
            has_dictionary: false,
        });
    }
    match col.data_type() {
        DataType::Utf8 | DataType::Binary => {
            let (first, data, off_bytes) = if matches!(col.data_type(), DataType::Utf8) {
                let a = col
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| "Expected StringArray".to_string())?;
                let offsets = a.value_offsets();
                let first = offsets[0].as_usize();
                let data = offsets[len]
                    .as_usize()
                    .checked_sub(first)
                    .ok_or_else(|| "Invalid StringArray offsets".to_string())?;
                let off_bytes = len
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(4))
                    .ok_or_else(|| "StringArray offsets byte count overflow".to_string())?;
                (first, data, off_bytes)
            } else {
                let a = col
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .ok_or_else(|| "Expected BinaryArray".to_string())?;
                let offsets = a.value_offsets();
                let first = offsets[0].as_usize();
                let data = offsets[len]
                    .as_usize()
                    .checked_sub(first)
                    .ok_or_else(|| "Invalid BinaryArray offsets".to_string())?;
                let off_bytes = len
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(4))
                    .ok_or_else(|| "BinaryArray offsets byte count overflow".to_string())?;
                (first, data, off_bytes)
            };
            let (bmp_bytes, bmp_scratch) = validity_bitmap_ipc_bytes(col)?;
            // `arrow-ipc/writer.rs:2293-2314`: non-zero starting offset allocates a fresh re-based
            // offset table of `(len + 1) * 4` bytes simultaneously with IPC body and input!
            let reencode_scratch = if first != 0 || len == 0 { off_bytes } else { 0 };
            let mut ipc_body_bytes = 0usize;
            let mut ipc_write_ops = 0usize;
            let mut ipc_meta_entries = 1usize;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, bmp_bytes)?;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, off_bytes)?;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, data)?;
            let total = data
                .checked_add(off_bytes)
                .and_then(|v| v.checked_add(bmp_bytes))
                .ok_or_else(|| "ByteArray total byte count overflow".to_string())?;
            Ok(ArraySliceBudget {
                hydrated_bytes: total,
                ipc_body_bytes,
                ipc_write_ops,
                ipc_encode_scratch_bytes: bmp_scratch
                    .checked_add(reencode_scratch)
                    .ok_or_else(|| "ByteArray IPC scratch overflow".to_string())?,
                take_scratch_bytes: 0,
                ipc_meta_entries,
                has_dictionary: false,
            })
        }
        DataType::LargeUtf8 | DataType::LargeBinary => {
            let (first, data, off_bytes) = if matches!(col.data_type(), DataType::LargeUtf8) {
                let a = col
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or_else(|| "Expected LargeStringArray".to_string())?;
                let offsets = a.value_offsets();
                let first = offsets[0].as_usize();
                let data = offsets[len]
                    .as_usize()
                    .checked_sub(first)
                    .ok_or_else(|| "Invalid LargeStringArray offsets".to_string())?;
                let off_bytes = len
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(8))
                    .ok_or_else(|| "LargeStringArray offsets byte count overflow".to_string())?;
                (first, data, off_bytes)
            } else {
                let a = col
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .ok_or_else(|| "Expected LargeBinaryArray".to_string())?;
                let offsets = a.value_offsets();
                let first = offsets[0].as_usize();
                let data = offsets[len]
                    .as_usize()
                    .checked_sub(first)
                    .ok_or_else(|| "Invalid LargeBinaryArray offsets".to_string())?;
                let off_bytes = len
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(8))
                    .ok_or_else(|| "LargeBinaryArray offsets byte count overflow".to_string())?;
                (first, data, off_bytes)
            };
            let (bmp_bytes, bmp_scratch) = validity_bitmap_ipc_bytes(col)?;
            let reencode_scratch = if first != 0 || len == 0 { off_bytes } else { 0 };
            let mut ipc_body_bytes = 0usize;
            let mut ipc_write_ops = 0usize;
            let mut ipc_meta_entries = 1usize;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, bmp_bytes)?;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, off_bytes)?;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, data)?;
            let total = data
                .checked_add(off_bytes)
                .and_then(|v| v.checked_add(bmp_bytes))
                .ok_or_else(|| "LargeByteArray total byte count overflow".to_string())?;
            Ok(ArraySliceBudget {
                hydrated_bytes: total,
                ipc_body_bytes,
                ipc_write_ops,
                ipc_encode_scratch_bytes: bmp_scratch
                    .checked_add(reencode_scratch)
                    .ok_or_else(|| "LargeByteArray IPC scratch overflow".to_string())?,
                take_scratch_bytes: 0,
                ipc_meta_entries,
                has_dictionary: false,
            })
        }
        DataType::Utf8View | DataType::BinaryView => {
            // `arrow-ipc/writer.rs:2462-2490` serializes ALL attached data buffers verbatim!
            let (views_len_bytes, data_bufs): (usize, &[arrow::buffer::Buffer]) =
                if matches!(col.data_type(), DataType::Utf8View) {
                    let a = col
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .ok_or_else(|| "Expected StringViewArray".to_string())?;
                    (
                        len.checked_mul(16)
                            .ok_or_else(|| "StringViewArray views size overflow".to_string())?,
                        a.data_buffers(),
                    )
                } else {
                    let a = col
                        .as_any()
                        .downcast_ref::<BinaryViewArray>()
                        .ok_or_else(|| "Expected BinaryViewArray".to_string())?;
                    (
                        len.checked_mul(16)
                            .ok_or_else(|| "BinaryViewArray views size overflow".to_string())?,
                        a.data_buffers(),
                    )
                };
            let (bmp_bytes, bmp_scratch) = validity_bitmap_ipc_bytes(col)?;
            let mut ipc_body_bytes = 0usize;
            let mut ipc_write_ops = 0usize;
            let mut ipc_meta_entries = 1usize;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, bmp_bytes)?;
            record_ipc_buffer(
                &mut ipc_body_bytes,
                &mut ipc_write_ops,
                &mut ipc_meta_entries,
                views_len_bytes,
            )?;
            let mut total = views_len_bytes
                .checked_add(bmp_bytes)
                .ok_or_else(|| "ByteViewArray header size overflow".to_string())?;
            for db in data_bufs {
                record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, db.len())?;
                total = total
                    .checked_add(db.len())
                    .ok_or_else(|| "ByteViewArray data buffer size overflow".to_string())?;
            }
            Ok(ArraySliceBudget {
                hydrated_bytes: total,
                ipc_body_bytes,
                ipc_write_ops,
                ipc_encode_scratch_bytes: bmp_scratch,
                take_scratch_bytes: 0,
                ipc_meta_entries,
                has_dictionary: false,
            })
        }
        DataType::Dictionary(k, _) => match k.as_ref() {
            DataType::Int8 => estimate_dictionary_slice_budget::<Int8Type>(col, depth),
            DataType::Int16 => estimate_dictionary_slice_budget::<Int16Type>(col, depth),
            DataType::Int32 => estimate_dictionary_slice_budget::<Int32Type>(col, depth),
            DataType::Int64 => estimate_dictionary_slice_budget::<Int64Type>(col, depth),
            DataType::UInt8 => estimate_dictionary_slice_budget::<UInt8Type>(col, depth),
            DataType::UInt16 => estimate_dictionary_slice_budget::<UInt16Type>(col, depth),
            DataType::UInt32 => estimate_dictionary_slice_budget::<UInt32Type>(col, depth),
            DataType::UInt64 => estimate_dictionary_slice_budget::<UInt64Type>(col, depth),
            other => Err(format!("Unsupported Dictionary key type: {other:?}")),
        },
        DataType::RunEndEncoded(run_ends_field, _) => match run_ends_field.data_type() {
            DataType::Int16 => estimate_ree_slice_budget::<Int16Type>(col, depth),
            DataType::Int32 => estimate_ree_slice_budget::<Int32Type>(col, depth),
            DataType::Int64 => estimate_ree_slice_budget::<Int64Type>(col, depth),
            other => Err(format!("Unsupported RunEndEncoded run_ends type: {other:?}")),
        },
        DataType::List(_) => {
            let a = col
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| "Expected ListArray".to_string())?;
            let offsets = a.value_offsets();
            let first = offsets[0].as_usize();
            let last = offsets[len].as_usize();
            let child_len = last
                .checked_sub(first)
                .ok_or_else(|| "Invalid ListArray visible offset span".to_string())?;
            let visible = a.values().slice(first, child_len);
            let child = estimate_array_slice_budget(visible.as_ref(), depth + 1)?;
            let off_bytes = len
                .checked_add(1)
                .and_then(|n| n.checked_mul(4))
                .ok_or_else(|| "ListArray offsets byte count overflow".to_string())?;
            let (bmp_bytes, bmp_scratch) = validity_bitmap_ipc_bytes(col)?;
            let reencode_scratch = if first != 0 || len == 0 { off_bytes } else { 0 };
            let mut own = ArraySliceBudget {
                hydrated_bytes: off_bytes
                    .checked_add(bmp_bytes)
                    .ok_or_else(|| "ListArray metadata size overflow".to_string())?,
                ipc_body_bytes: 0,
                ipc_write_ops: 0,
                ipc_encode_scratch_bytes: bmp_scratch
                    .checked_add(reencode_scratch)
                    .ok_or_else(|| "ListArray IPC scratch overflow".to_string())?,
                take_scratch_bytes: if child.has_dictionary { off_bytes } else { 0 },
                ipc_meta_entries: 1,
                has_dictionary: false,
            };
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, bmp_bytes)?;
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, off_bytes)?;
            own.checked_add(child, "ListArray IPC hydration")
        }
        DataType::LargeList(_) => {
            let a = col
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| "Expected LargeListArray".to_string())?;
            let offsets = a.value_offsets();
            let first = offsets[0].as_usize();
            let last = offsets[len].as_usize();
            let child_len = last
                .checked_sub(first)
                .ok_or_else(|| "Invalid LargeListArray visible offset span".to_string())?;
            let visible = a.values().slice(first, child_len);
            let child = estimate_array_slice_budget(visible.as_ref(), depth + 1)?;
            let off_bytes = len
                .checked_add(1)
                .and_then(|n| n.checked_mul(8))
                .ok_or_else(|| "LargeListArray offsets byte count overflow".to_string())?;
            let (bmp_bytes, bmp_scratch) = validity_bitmap_ipc_bytes(col)?;
            let reencode_scratch = if first != 0 || len == 0 { off_bytes } else { 0 };
            let mut own = ArraySliceBudget {
                hydrated_bytes: off_bytes
                    .checked_add(bmp_bytes)
                    .ok_or_else(|| "LargeListArray metadata size overflow".to_string())?,
                ipc_body_bytes: 0,
                ipc_write_ops: 0,
                ipc_encode_scratch_bytes: bmp_scratch
                    .checked_add(reencode_scratch)
                    .ok_or_else(|| "LargeListArray IPC scratch overflow".to_string())?,
                take_scratch_bytes: if child.has_dictionary { off_bytes } else { 0 },
                ipc_meta_entries: 1,
                has_dictionary: false,
            };
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, bmp_bytes)?;
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, off_bytes)?;
            own.checked_add(child, "LargeListArray IPC hydration")
        }
        DataType::ListView(_) => {
            let a = col
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| "Expected ListViewArray".to_string())?;
            let child = estimate_array_slice_budget(a.values().as_ref(), depth + 1)?;
            let (bmp_bytes, bmp_scratch) = validity_bitmap_ipc_bytes(col)?;
            let off_or_sz = len
                .checked_mul(4)
                .ok_or_else(|| "ListViewArray offsets overflow".to_string())?;
            let mut own = ArraySliceBudget {
                hydrated_bytes: off_or_sz
                    .checked_mul(2)
                    .and_then(|v| v.checked_add(bmp_bytes))
                    .ok_or_else(|| "ListViewArray metadata size overflow".to_string())?,
                ipc_body_bytes: 0,
                ipc_write_ops: 0,
                ipc_encode_scratch_bytes: bmp_scratch,
                take_scratch_bytes: if child.has_dictionary {
                    off_or_sz
                        .checked_mul(2)
                        .ok_or_else(|| "ListViewArray take scratch overflow".to_string())?
                } else {
                    0
                },
                ipc_meta_entries: 1,
                has_dictionary: false,
            };
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, bmp_bytes)?;
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, off_or_sz)?;
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, off_or_sz)?;
            own.checked_add(child, "ListViewArray IPC hydration")
        }
        DataType::LargeListView(_) => {
            let a = col
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| "Expected LargeListViewArray".to_string())?;
            let child = estimate_array_slice_budget(a.values().as_ref(), depth + 1)?;
            let (bmp_bytes, bmp_scratch) = validity_bitmap_ipc_bytes(col)?;
            let off_or_sz = len
                .checked_mul(8)
                .ok_or_else(|| "LargeListViewArray offsets overflow".to_string())?;
            let mut own = ArraySliceBudget {
                hydrated_bytes: off_or_sz
                    .checked_mul(2)
                    .and_then(|v| v.checked_add(bmp_bytes))
                    .ok_or_else(|| "LargeListViewArray metadata size overflow".to_string())?,
                ipc_body_bytes: 0,
                ipc_write_ops: 0,
                ipc_encode_scratch_bytes: bmp_scratch,
                take_scratch_bytes: if child.has_dictionary {
                    off_or_sz
                        .checked_mul(2)
                        .ok_or_else(|| "LargeListViewArray take scratch overflow".to_string())?
                } else {
                    0
                },
                ipc_meta_entries: 1,
                has_dictionary: false,
            };
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, bmp_bytes)?;
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, off_or_sz)?;
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, off_or_sz)?;
            own.checked_add(child, "LargeListViewArray IPC hydration")
        }
        DataType::FixedSizeList(_, _) => {
            let a = col
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| "Expected FixedSizeListArray".to_string())?;
            let child = estimate_array_slice_budget(a.values().as_ref(), depth + 1)?;
            let (bmp_bytes, bmp_scratch) = validity_bitmap_ipc_bytes(col)?;
            let mut own = ArraySliceBudget {
                hydrated_bytes: bmp_bytes,
                ipc_body_bytes: 0,
                ipc_write_ops: 0,
                ipc_encode_scratch_bytes: bmp_scratch,
                take_scratch_bytes: 0,
                ipc_meta_entries: 1,
                has_dictionary: false,
            };
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, bmp_bytes)?;
            own.checked_add(child, "FixedSizeListArray IPC hydration")
        }
        DataType::Map(_, _) => {
            let a = col
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| "Expected MapArray".to_string())?;
            let offsets = a.value_offsets();
            let first = offsets[0].as_usize();
            let last = offsets[len].as_usize();
            let child_len = last
                .checked_sub(first)
                .ok_or_else(|| "Invalid MapArray visible offset span".to_string())?;
            let visible = a.entries().slice(first, child_len);
            let child = estimate_array_slice_budget(&visible, depth + 1)?;
            let off_bytes = len
                .checked_add(1)
                .and_then(|n| n.checked_mul(4))
                .ok_or_else(|| "MapArray offsets byte count overflow".to_string())?;
            let (bmp_bytes, bmp_scratch) = validity_bitmap_ipc_bytes(col)?;
            let reencode_scratch = if first != 0 || len == 0 { off_bytes } else { 0 };
            let mut own = ArraySliceBudget {
                hydrated_bytes: off_bytes
                    .checked_add(bmp_bytes)
                    .ok_or_else(|| "MapArray metadata size overflow".to_string())?,
                ipc_body_bytes: 0,
                ipc_write_ops: 0,
                ipc_encode_scratch_bytes: bmp_scratch
                    .checked_add(reencode_scratch)
                    .ok_or_else(|| "MapArray IPC scratch overflow".to_string())?,
                take_scratch_bytes: if child.has_dictionary { off_bytes } else { 0 },
                ipc_meta_entries: 1,
                has_dictionary: false,
            };
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, bmp_bytes)?;
            record_ipc_buffer(&mut own.ipc_body_bytes, &mut own.ipc_write_ops, &mut own.ipc_meta_entries, off_bytes)?;
            own.checked_add(child, "MapArray IPC hydration")
        }
        DataType::Struct(_) => {
            let a = col
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| "Expected StructArray".to_string())?;
            let (bmp_bytes, bmp_scratch) = validity_bitmap_ipc_bytes(col)?;
            let mut acc = ArraySliceBudget {
                hydrated_bytes: bmp_bytes,
                ipc_body_bytes: 0,
                ipc_write_ops: 0,
                ipc_encode_scratch_bytes: bmp_scratch,
                take_scratch_bytes: 0,
                ipc_meta_entries: 1,
                has_dictionary: false,
            };
            record_ipc_buffer(&mut acc.ipc_body_bytes, &mut acc.ipc_write_ops, &mut acc.ipc_meta_entries, bmp_bytes)?;
            for child in a.columns() {
                let cb = estimate_array_slice_budget(child.as_ref(), depth + 1)?;
                acc = acc.checked_add(cb, "StructArray IPC hydration")?;
            }
            Ok(acc)
        }
        DataType::Union(fields, mode) => {
            let a = col
                .as_any()
                .downcast_ref::<UnionArray>()
                .ok_or_else(|| "Expected UnionArray".to_string())?;
            let dense_offs = if matches!(mode, arrow_schema::UnionMode::Dense) {
                len.checked_mul(4)
                    .ok_or_else(|| "Dense UnionArray offsets overflow".to_string())?
            } else {
                0
            };
            let mut acc = ArraySliceBudget {
                hydrated_bytes: len
                    .checked_add(dense_offs)
                    .ok_or_else(|| "UnionArray header size overflow".to_string())?,
                ipc_body_bytes: 0,
                ipc_write_ops: 0,
                ipc_encode_scratch_bytes: 0,
                take_scratch_bytes: 0,
                ipc_meta_entries: 1,
                has_dictionary: false,
            };
            record_ipc_buffer(&mut acc.ipc_body_bytes, &mut acc.ipc_write_ops, &mut acc.ipc_meta_entries, len)?;
            if dense_offs > 0 {
                record_ipc_buffer(&mut acc.ipc_body_bytes, &mut acc.ipc_write_ops, &mut acc.ipc_meta_entries, dense_offs)?;
            }
            for (type_id, _) in fields.iter() {
                let cb = estimate_array_slice_budget(a.child(type_id).as_ref(), depth + 1)?;
                acc = acc.checked_add(cb, "UnionArray IPC hydration")?;
            }
            Ok(acc)
        }
        _ => {
            let sz = col.get_array_memory_size().max(64);
            let mut ipc_body_bytes = 0usize;
            let mut ipc_write_ops = 0usize;
            let mut ipc_meta_entries = 2usize;
            record_ipc_buffer(&mut ipc_body_bytes, &mut ipc_write_ops, &mut ipc_meta_entries, sz)?;
            Ok(ArraySliceBudget {
                hydrated_bytes: sz,
                ipc_body_bytes,
                ipc_write_ops: ipc_write_ops.max(2),
                ipc_encode_scratch_bytes: 0,
                take_scratch_bytes: 0,
                ipc_meta_entries,
                has_dictionary: false,
            })
        }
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

pub(super) fn validate_field_nesting_and_bytes(
    field: &Field,
    depth: usize,
) -> Result<usize, String> {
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

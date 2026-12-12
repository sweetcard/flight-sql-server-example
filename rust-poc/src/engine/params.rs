use arrow::array::*;
use arrow_schema::{DataType, TimeUnit};
use duckdb::types::{TimeUnit as DuckTimeUnit, Value as DV};

/// Conservative estimate of memory footprint when an Arrow parameter `RecordBatch` is stored and
/// expanded row-by-row into DuckDB bind values (FA-P1-04). Accounts for both Arrow array buffers
/// AND per-row / per-cell Rust allocation overhead so compact boolean/null/dictionary columns
/// cannot amplify past the global memory budget.
pub fn estimate_expanded_param_bytes(batch: &RecordBatch) -> usize {
    let arrow_bytes = batch.get_array_memory_size().max(64);
    let rows = batch.num_rows();
    let cols = batch.num_columns();
    let cell_overhead = rows
        .saturating_mul(cols)
        .saturating_mul(std::mem::size_of::<DV>().max(32))
        .saturating_add(rows.saturating_mul(24));
    arrow_bytes.saturating_add(cell_overhead)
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

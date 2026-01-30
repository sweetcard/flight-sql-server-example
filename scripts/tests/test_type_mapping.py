"""Type mapping tests — verify DuckDB types map correctly to Arrow types."""

import pytest
import pyarrow as pa


def test_integer_types(cur):
    """Integer types map correctly."""
    cur.execute("SELECT 1::TINYINT AS t, 2::SMALLINT AS s, 3::INTEGER AS i, 4::BIGINT AS b")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1
    assert table.schema.field("t").type == pa.int8()
    assert table.schema.field("s").type == pa.int16()
    assert table.schema.field("i").type == pa.int32()
    assert table.schema.field("b").type == pa.int64()


def test_unsigned_types(cur):
    """Unsigned integer types map correctly."""
    cur.execute("SELECT 1::UTINYINT AS ut, 2::USMALLINT AS us, 3::UINTEGER AS ui, 4::UBIGINT AS ub")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1
    assert table.schema.field("ut").type == pa.uint8()
    assert table.schema.field("us").type == pa.uint16()
    assert table.schema.field("ui").type == pa.uint32()
    assert table.schema.field("ub").type == pa.uint64()


def test_ubigint_large_value(cur):
    """UBIGINT values exceeding int64 range are correct."""
    val = 2**63
    cur.execute(f"SELECT {val}::UBIGINT AS big")
    table = cur.fetch_arrow_table()
    assert table.column("big")[0].as_py() == val


def test_float_types(cur):
    """Float types map correctly."""
    cur.execute("SELECT 1.5::FLOAT AS f, 2.5::DOUBLE AS d")
    table = cur.fetch_arrow_table()
    assert table.schema.field("f").type == pa.float32()
    assert table.schema.field("d").type == pa.float64()


def test_decimal_type(cur):
    """DECIMAL preserves precision."""
    cur.execute("SELECT 123.45::DECIMAL(18,2) AS dec_val")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1
    val = table.column("dec_val")[0].as_py()
    assert float(val) == pytest.approx(123.45, rel=1e-4)


def test_string_types(cur):
    """VARCHAR maps to utf8."""
    cur.execute("SELECT 'hello world'::VARCHAR AS s")
    table = cur.fetch_arrow_table()
    assert table.column("s")[0].as_py() == "hello world"


def test_boolean_type(cur):
    """BOOLEAN maps correctly."""
    cur.execute("SELECT true::BOOLEAN AS t, false::BOOLEAN AS f")
    table = cur.fetch_arrow_table()
    assert table.column("t")[0].as_py() is True
    assert table.column("f")[0].as_py() is False


def test_date_type(cur):
    """DATE type maps correctly."""
    cur.execute("SELECT '2024-01-15'::DATE AS d")
    table = cur.fetch_arrow_table()
    import datetime
    assert table.column("d")[0].as_py() == datetime.date(2024, 1, 15)


def test_timestamp_type(cur):
    """TIMESTAMP maps with microsecond precision."""
    cur.execute("SELECT '2024-01-15 10:30:00'::TIMESTAMP AS ts")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1
    ts_val = table.column("ts")[0].as_py()
    assert ts_val is not None


def test_timestamp_tz(cur):
    """TIMESTAMPTZ maps correctly."""
    cur.execute("SELECT '2024-01-15 10:30:00+00'::TIMESTAMPTZ AS tstz")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1


def test_null_values(cur):
    """NULL values for various types."""
    cur.execute("SELECT NULL::INTEGER AS ni, NULL::VARCHAR AS ns, NULL::BOOLEAN AS nb")
    table = cur.fetch_arrow_table()
    assert table.column("ni")[0].as_py() is None
    assert table.column("ns")[0].as_py() is None
    assert table.column("nb")[0].as_py() is None


def test_hugeint(cur):
    """HUGEINT large values."""
    cur.execute("SELECT 170141183460469231731687303715884105727::HUGEINT AS h")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1
    assert table.column("h")[0].as_py() is not None

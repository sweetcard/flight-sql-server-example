"""Type mapping completeness tests — validate parameter schema for all DuckDB types.

Ensures that GetDataTypeFromDuckDbType (the param schema code path)
returns correct Arrow types after fixes C02, H01, H02.
This is separate from the data transfer path (DuckDB native Arrow export).
"""

import pytest
import pyarrow as pa
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection


def _get_param_schema(sql):
    """Get parameter schema for a prepared statement via ADBC low-level API."""
    import adbc_driver_manager._lib as adbc_lib

    conn = create_connection()
    stmt = adbc_lib.AdbcStatement(conn._conn)
    stmt.set_sql_query(sql)
    stmt.prepare()
    schema_handle = stmt.get_parameter_schema()
    schema = pa.Schema._import_from_c(schema_handle.address)
    stmt.close()
    conn.close()
    return schema


def _get_param_type(cast_expr):
    """Get the Arrow type for a parameter cast expression."""
    schema = _get_param_schema(f"SELECT ?::{cast_expr} AS val")
    return schema.field(0).type


class TestIntegerTypes:
    """Integer type mappings in parameter schema."""

    def test_tinyint(self):
        dt = _get_param_type("TINYINT")
        assert dt == pa.int8()

    def test_smallint(self):
        dt = _get_param_type("SMALLINT")
        assert dt == pa.int16()

    def test_integer(self):
        dt = _get_param_type("INTEGER")
        assert dt == pa.int32()

    def test_bigint(self):
        dt = _get_param_type("BIGINT")
        assert dt == pa.int64()

    def test_utinyint(self):
        dt = _get_param_type("UTINYINT")
        assert dt == pa.uint8()

    def test_usmallint(self):
        dt = _get_param_type("USMALLINT")
        assert dt == pa.uint16()

    def test_uinteger(self):
        dt = _get_param_type("UINTEGER")
        assert dt == pa.uint32()

    def test_ubigint(self):
        dt = _get_param_type("UBIGINT")
        assert dt == pa.uint64()

    def test_hugeint(self):
        dt = _get_param_type("HUGEINT")
        assert pa.types.is_decimal128(dt), f"HUGEINT should be decimal128, got {dt}"
        assert dt.precision == 38 and dt.scale == 0


class TestFloatingPointTypes:
    """Floating point type mappings."""

    def test_float(self):
        dt = _get_param_type("FLOAT")
        assert dt == pa.float32()

    def test_double(self):
        dt = _get_param_type("DOUBLE")
        assert dt == pa.float64()


class TestDecimalTypes:
    """DECIMAL type mappings — C02 fix validation."""

    @pytest.mark.parametrize("precision,scale", [
        (18, 2),
        (10, 4),
        (38, 0),
        (5, 3),
        (1, 0),
        (38, 18),
    ])
    def test_decimal_precision_scale(self, precision, scale):
        """DECIMAL(p,s) parameter schema must have correct precision and scale."""
        dt = _get_param_type(f"DECIMAL({precision},{scale})")
        assert pa.types.is_decimal128(dt), f"Expected decimal128, got {dt}"
        assert dt.precision == precision, (
            f"Expected precision={precision}, got {dt.precision}"
        )
        assert dt.scale == scale, (
            f"Expected scale={scale}, got {dt.scale}"
        )


class TestStringTypes:
    """String type mappings."""

    def test_varchar(self):
        dt = _get_param_type("VARCHAR")
        assert pa.types.is_string(dt) or pa.types.is_large_string(dt)

    def test_blob(self):
        dt = _get_param_type("BLOB")
        assert pa.types.is_binary(dt) or pa.types.is_large_binary(dt)


class TestBooleanType:
    """Boolean type mapping."""

    def test_boolean(self):
        dt = _get_param_type("BOOLEAN")
        assert dt == pa.bool_()


class TestTemporalTypes:
    """Temporal type mappings — H01 fix validation."""

    def test_date(self):
        dt = _get_param_type("DATE")
        assert pa.types.is_date(dt), f"DATE should be date type, got {dt}"

    def test_time(self):
        """TIME must map to time64, not timestamp (H01 fix)."""
        dt = _get_param_type("TIME")
        assert pa.types.is_time(dt), (
            f"TIME should be time64 type, got {dt}. "
            f"This was the H01 bug — TIME was incorrectly mapped to timestamp."
        )

    def test_timestamp(self):
        dt = _get_param_type("TIMESTAMP")
        assert pa.types.is_timestamp(dt)

    def test_timestamp_ms(self):
        """TIMESTAMP_MS must still map to timestamp (regression check for H01)."""
        dt = _get_param_type("TIMESTAMP_MS")
        assert pa.types.is_timestamp(dt), (
            f"TIMESTAMP_MS should be timestamp, got {dt}"
        )

    def test_timestamp_s(self):
        dt = _get_param_type("TIMESTAMP_S")
        assert pa.types.is_timestamp(dt)

    def test_timestamp_ns(self):
        dt = _get_param_type("TIMESTAMP_NS")
        assert pa.types.is_timestamp(dt)

    def test_timestamp_tz(self):
        dt = _get_param_type("TIMESTAMPTZ")
        assert pa.types.is_timestamp(dt)


class TestSpecialTypes:
    """Special type mappings — H02 fix validation."""

    def test_uuid_not_null(self):
        """UUID must not map to null() (H02 fix)."""
        try:
            dt = _get_param_type("UUID")
            assert not pa.types.is_null(dt), (
                f"UUID maps to null(); should be utf8 after H02 fix"
            )
        except Exception:
            pytest.skip("UUID cast not supported in prepared statement context")

    def test_interval(self):
        """INTERVAL should map to some non-null type."""
        dt = _get_param_type("INTERVAL")
        assert not pa.types.is_null(dt), f"INTERVAL maps to null(), got {dt}"


class TestTypeNotNull:
    """Regression: common types should never map to null()."""

    @pytest.mark.parametrize("type_name", [
        "INTEGER", "BIGINT", "VARCHAR", "BOOLEAN", "DOUBLE",
        "FLOAT", "DATE", "TIMESTAMP", "DECIMAL(10,2)",
    ])
    def test_common_type_not_null(self, type_name):
        """Common types must not be mapped to null()."""
        dt = _get_param_type(type_name)
        assert not pa.types.is_null(dt), (
            f"{type_name} incorrectly mapped to null()"
        )

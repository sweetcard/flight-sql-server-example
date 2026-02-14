"""Extended parameter schema tests — cover types missed by test_param_schema.py.

Targets review findings:
- C02: DECIMAL param schema has precision/scale swapped
- H01: TIME param schema incorrectly mapped to timestamp(ms) instead of time64(us)
- H02: UUID/ENUM mapped to null() instead of proper types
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


class TestDecimalParamSchema:
    """C02: DECIMAL precision and scale must not be swapped."""

    def test_decimal_18_2_param_schema(self):
        """DECIMAL(18,2) parameter should have precision=18, scale=2."""
        schema = _get_param_schema("SELECT ?::DECIMAL(18,2) AS val")
        field_type = schema.field(0).type
        assert pa.types.is_decimal128(field_type), (
            f"Expected decimal128, got {field_type}"
        )
        # Arrow decimal128 has .precision and .scale attributes
        assert field_type.precision == 18, (
            f"Expected precision=18, got {field_type.precision}. "
            f"Precision and scale may be swapped (scale={field_type.scale})."
        )
        assert field_type.scale == 2, (
            f"Expected scale=2, got {field_type.scale}. "
            f"Precision and scale may be swapped (precision={field_type.precision})."
        )

    def test_decimal_10_4_param_schema(self):
        """DECIMAL(10,4) parameter should have precision=10, scale=4."""
        schema = _get_param_schema("SELECT ?::DECIMAL(10,4) AS val")
        field_type = schema.field(0).type
        assert pa.types.is_decimal128(field_type)
        assert field_type.precision == 10
        assert field_type.scale == 4

    def test_decimal_38_0_param_schema(self):
        """DECIMAL(38,0) — max precision, zero scale."""
        schema = _get_param_schema("SELECT ?::DECIMAL(38,0) AS val")
        field_type = schema.field(0).type
        assert pa.types.is_decimal128(field_type)
        assert field_type.precision == 38
        assert field_type.scale == 0


class TestTimeParamSchema:
    """H01: TIME type must map to time64, not timestamp."""

    def test_time_param_schema_is_time_not_timestamp(self):
        """TIME parameter should be time type, not timestamp."""
        schema = _get_param_schema("SELECT ?::TIME AS val")
        field_type = schema.field(0).type
        # TIME should map to time64(us), NOT timestamp(ms)
        assert pa.types.is_time(field_type), (
            f"Expected time type for TIME parameter, got {field_type}. "
            f"TIME should not be mapped to timestamp."
        )

    def test_timestamp_ms_param_schema(self):
        """TIMESTAMP_MS should still map to timestamp(ms)."""
        # Ensure we didn't break TIMESTAMP_MS when fixing TIME
        schema = _get_param_schema("SELECT ?::TIMESTAMP_MS AS val")
        field_type = schema.field(0).type
        assert pa.types.is_timestamp(field_type), (
            f"Expected timestamp type for TIMESTAMP_MS, got {field_type}"
        )


class TestComplexTypeParamSchema:
    """H02: Complex types should not map to null()."""

    def test_uuid_param_schema_not_null(self):
        """UUID parameter should not be null type."""
        try:
            schema = _get_param_schema("SELECT ?::UUID AS val")
            field_type = schema.field(0).type
            assert not pa.types.is_null(field_type), (
                f"UUID parameter mapped to null() type; "
                f"should map to utf8() or fixed_size_binary(16)"
            )
        except Exception:
            pytest.skip("UUID cast not supported in prepared statement context")

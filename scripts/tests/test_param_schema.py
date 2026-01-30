"""Prepared statement parameter schema tests — verify GetDataTypeFromDuckDbType code path."""

import pytest
import pyarrow as pa
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, FLIGHT_PASSWORD, FLIGHT_USERNAME, SERVER_HOST, SERVER_PORT


def _get_param_schema_via_flight(sql):
    """Use ADBC low-level API to get parameter schema for a prepared statement."""
    import adbc_driver_manager._lib as adbc_lib

    conn = create_connection()
    # Create a low-level ADBC statement from the connection
    stmt = adbc_lib.AdbcStatement(conn._conn)
    stmt.set_sql_query(sql)
    stmt.prepare()
    schema_handle = stmt.get_parameter_schema()
    # Import via Arrow C Data Interface
    schema = pa.Schema._import_from_c(schema_handle.address)
    stmt.close()
    conn.close()
    return schema


def test_integer_param_schemas():
    """Integer type parameters have correct schema."""
    # Using CAST to force DuckDB to report expected param type
    schema = _get_param_schema_via_flight("SELECT ?::INTEGER AS val")
    assert schema.field(0).type == pa.int32()


def test_bigint_param_schema():
    """BIGINT parameter schema."""
    schema = _get_param_schema_via_flight("SELECT ?::BIGINT AS val")
    assert schema.field(0).type == pa.int64()


def test_ubigint_param_schema():
    """UBIGINT parameter schema should be uint64, not int64."""
    schema = _get_param_schema_via_flight("SELECT ?::UBIGINT AS val")
    assert schema.field(0).type == pa.uint64()


def test_varchar_param_schema():
    """VARCHAR parameter schema."""
    schema = _get_param_schema_via_flight("SELECT ?::VARCHAR AS val")
    assert schema.field(0).type == pa.utf8()


def test_boolean_param_schema():
    """BOOLEAN parameter schema."""
    schema = _get_param_schema_via_flight("SELECT ?::BOOLEAN AS val")
    assert schema.field(0).type == pa.bool_()


def test_double_param_schema():
    """DOUBLE parameter schema."""
    schema = _get_param_schema_via_flight("SELECT ?::DOUBLE AS val")
    assert schema.field(0).type == pa.float64()

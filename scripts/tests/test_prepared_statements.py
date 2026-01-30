"""Prepared statement tests."""

import pytest
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import execute_dml


def test_parameterized_select(cur):
    """SELECT with parameter binding."""
    cur.execute("SELECT * FROM nation WHERE n_nationkey = ?", parameters=[5])
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1
    assert table.column("n_nationkey")[0].as_py() == 5


def test_multiple_parameters(cur):
    """Multiple parameters in WHERE clause."""
    cur.execute(
        "SELECT * FROM nation WHERE n_nationkey >= ? AND n_nationkey <= ?",
        parameters=[5, 10],
    )
    table = cur.fetch_arrow_table()
    assert table.num_rows > 0
    for val in table.column("n_nationkey"):
        assert 5 <= val.as_py() <= 10


def test_parameterized_insert(conn):
    """Parameterized INSERT."""
    table_name = f"prep_ins_{uuid4().hex[:8]}"
    cur = conn.cursor()
    try:
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER, val VARCHAR)")
        execute_dml(cur, f"INSERT INTO {table_name} VALUES (?, ?)", parameters=[1, "test"])
        cur.execute(f"SELECT * FROM {table_name}")
        table = cur.fetch_arrow_table()
        assert table.num_rows == 1
        assert table.column("id")[0].as_py() == 1
        assert table.column("val")[0].as_py() == "test"
    finally:
        execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
        cur.close()


def test_prepared_reexecute_different_params(conn):
    """Different parameter values across executions."""
    cur1 = conn.cursor()
    cur1.execute("SELECT * FROM nation WHERE n_nationkey = ?", parameters=[1])
    t1 = cur1.fetch_arrow_table()
    assert t1.num_rows == 1
    cur1.close()

    cur2 = conn.cursor()
    cur2.execute("SELECT * FROM nation WHERE n_nationkey = ?", parameters=[2])
    t2 = cur2.fetch_arrow_table()
    assert t2.num_rows == 1
    assert t2.column("n_nationkey")[0].as_py() == 2
    cur2.close()


def test_null_parameter(conn):
    """NULL parameter value."""
    table_name = f"prep_null_{uuid4().hex[:8]}"
    cur = conn.cursor()
    try:
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER, val VARCHAR)")
        execute_dml(cur, f"INSERT INTO {table_name} VALUES (?, ?)", parameters=[1, None])
        cur.execute(f"SELECT * FROM {table_name}")
        table = cur.fetch_arrow_table()
        assert table.column("val")[0].as_py() is None
    finally:
        execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
        cur.close()


def test_parameter_type_string_roundtrip(cur):
    """String parameter roundtrip."""
    cur.execute("SELECT ?::VARCHAR AS val", parameters=["hello world"])
    table = cur.fetch_arrow_table()
    assert table.column("val")[0].as_py() == "hello world"


def test_parameter_type_numeric_roundtrip(cur):
    """Numeric parameter roundtrip."""
    cur.execute("SELECT ?::INTEGER AS val", parameters=[42])
    table = cur.fetch_arrow_table()
    assert table.column("val")[0].as_py() == 42


def test_typed_integer_parameter(conn):
    """Integer parameter preserves type (not converted to string)."""
    table_name = f"prep_int_{uuid4().hex[:8]}"
    cur = conn.cursor()
    try:
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")
        execute_dml(cur, f"INSERT INTO {table_name} VALUES (?)", parameters=[42])
        cur.execute(f"SELECT id FROM {table_name}")
        table = cur.fetch_arrow_table()
        assert table.column("id")[0].as_py() == 42
    finally:
        execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
        cur.close()


def test_typed_float_parameter(cur):
    """Float parameter preserves type."""
    cur.execute("SELECT ?::DOUBLE AS val", parameters=[3.14])
    table = cur.fetch_arrow_table()
    assert abs(table.column("val")[0].as_py() - 3.14) < 1e-10


def test_typed_boolean_parameter(cur):
    """Boolean parameter preserves type."""
    cur.execute("SELECT ?::BOOLEAN AS val", parameters=[True])
    table = cur.fetch_arrow_table()
    assert table.column("val")[0].as_py() is True

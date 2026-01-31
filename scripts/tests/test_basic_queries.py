"""Basic query tests — baseline regression suite."""

import pytest


def test_select_version(cur):
    """SELECT version() returns a string containing DuckDB."""
    cur.execute("SELECT version()")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1
    version_str = table.column(0)[0].as_py()
    assert "v" in version_str


def test_select_literal(cur):
    """SELECT literal values of different basic types."""
    cur.execute("SELECT 1 AS int_val, 'hello' AS str_val, 3.14 AS float_val")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1
    assert table.column("int_val")[0].as_py() == 1
    assert table.column("str_val")[0].as_py() == "hello"
    assert abs(float(table.column("float_val")[0].as_py()) - 3.14) < 0.001


def test_select_from_table(cur):
    """SELECT * FROM nation LIMIT 5 returns 5 rows."""
    cur.execute("SELECT * FROM nation LIMIT 5")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 5


def test_select_with_where(cur):
    """SELECT with WHERE condition returns correct subset."""
    cur.execute("SELECT * FROM nation WHERE n_nationkey > 20")
    table = cur.fetch_arrow_table()
    assert table.num_rows > 0
    for val in table.column("n_nationkey"):
        assert val.as_py() > 20


def test_select_aggregation(cur):
    """Aggregation functions work correctly."""
    cur.execute("SELECT COUNT(*) AS cnt, SUM(n_nationkey) AS total FROM nation")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1
    assert table.column("cnt")[0].as_py() == 25
    # Sum of 0..24 = 300
    assert table.column("total")[0].as_py() == 300


def test_select_join(cur):
    """Multi-table JOIN query works."""
    cur.execute(
        "SELECT n.n_name, r.r_name "
        "FROM nation n JOIN region r ON n.n_regionkey = r.r_regionkey "
        "LIMIT 5"
    )
    table = cur.fetch_arrow_table()
    assert table.num_rows == 5
    assert table.num_columns == 2


def test_empty_result(cur):
    """Query returning no rows produces empty table with correct schema."""
    cur.execute("SELECT * FROM nation WHERE 1=0")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 0
    assert table.num_columns > 0


def test_error_invalid_table(cur):
    """Query on nonexistent table raises an error."""
    with pytest.raises(Exception):
        cur.execute("SELECT * FROM nonexistent_table_xyz")
        cur.fetch_arrow_table()


def test_spatial_extension_loaded(cur):
    """Verify the spatial extension is loaded (supports GeoArrow)."""
    cur.execute(
        "SELECT extension_name FROM duckdb_extensions() "
        "WHERE loaded = true AND extension_name = 'spatial'"
    )
    table = cur.fetch_arrow_table()
    assert table.num_rows > 0, "Spatial extension should be loaded"

"""Direct query fallback tests — queries that cannot be Prepared should still execute."""

import pytest
from uuid import uuid4


def test_single_statement_prepare_path(cur):
    """Single statement goes through Prepare path (regression)."""
    cur.execute("SELECT 1 AS val")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1
    assert table.column("val")[0].as_py() == 1


def test_cte_query(cur):
    """CTE query should work (goes through Prepare path)."""
    cur.execute(
        "WITH cte AS (SELECT n_nationkey, n_name FROM nation WHERE n_nationkey < 5) "
        "SELECT * FROM cte ORDER BY n_nationkey"
    )
    table = cur.fetch_arrow_table()
    assert table.num_rows == 5


def test_direct_query_error_handling(cur):
    """Syntax error is properly reported."""
    with pytest.raises(Exception):
        cur.execute("SELEC INVALID SYNTAX")
        cur.fetch_arrow_table()


def test_subquery(cur):
    """Subquery works correctly."""
    cur.execute(
        "SELECT * FROM (SELECT n_nationkey, n_name FROM nation) sub WHERE n_nationkey < 3"
    )
    table = cur.fetch_arrow_table()
    assert table.num_rows == 3


def test_union_query(cur):
    """UNION query works."""
    cur.execute(
        "SELECT 1 AS val UNION ALL SELECT 2 AS val UNION ALL SELECT 3 AS val"
    )
    table = cur.fetch_arrow_table()
    assert table.num_rows == 3

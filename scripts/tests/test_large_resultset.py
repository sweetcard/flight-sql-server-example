"""Large result set tests — streaming, memory pressure, concurrent big queries."""

import threading
import pytest
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, execute_dml


@pytest.mark.timeout(60)
def test_large_resultset_single_query():
    """SELECT * FROM lineitem — verify row count, columns, and no NULLs in key column."""
    conn = create_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM lineitem")
    table = cur.fetch_arrow_table()

    assert table.num_rows >= 60000, f"Expected ≥60000 rows, got {table.num_rows}"
    assert table.num_columns == 16, f"Expected 16 columns, got {table.num_columns}"

    # l_orderkey should have no NULLs
    orderkeys = table.column("l_orderkey")
    null_count = orderkeys.null_count
    assert null_count == 0, f"l_orderkey has {null_count} NULLs"

    cur.close()
    conn.close()


@pytest.mark.timeout(180)
def test_large_resultset_concurrent():
    """30 threads each SELECT * FROM lineitem — all return same row count."""
    errors = []
    row_counts = []
    lock = threading.Lock()

    def worker(tid):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute("SELECT * FROM lineitem")
                table = cur.fetch_arrow_table()
                with lock:
                    row_counts.append(table.num_rows)
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(30)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=150)

    assert len(errors) == 0, f"Errors: {errors}"
    assert len(row_counts) == 30, f"Expected 30 results, got {len(row_counts)}"
    assert all(c >= 60000 for c in row_counts), f"Some counts < 60000: {row_counts}"
    assert all(c == row_counts[0] for c in row_counts), f"Inconsistent counts: {row_counts}"


@pytest.mark.timeout(300)
def test_dynamic_large_table_streaming():
    """Create 1M row table via generate_series, read back and verify."""
    table_name = f"large_gen_{uuid4().hex[:8]}"
    conn = create_connection()
    cur = conn.cursor()

    execute_dml(
        cur,
        f"""CREATE TABLE {table_name} AS
            SELECT
                id,
                id * 2 AS value_a,
                id * 3 AS value_b,
                'row_' || CAST(id AS VARCHAR) AS label
            FROM generate_series(1, 1000000) t(id)""",
    )

    cur.execute(f"SELECT * FROM {table_name} ORDER BY id")
    table = cur.fetch_arrow_table()

    assert table.num_rows == 1000000, f"Expected 1000000 rows, got {table.num_rows}"

    ids = table.column("id")
    value_a = table.column("value_a")
    value_b = table.column("value_b")

    # First and last row checks
    assert ids[0].as_py() == 1, f"First id: {ids[0].as_py()}"
    assert ids[-1].as_py() == 1000000, f"Last id: {ids[-1].as_py()}"

    # Sample checks at known positions (more samples for 1M)
    for idx in [0, 99, 999, 9999, 49999, 99999, 499999, 999999]:
        row_id = ids[idx].as_py()
        assert value_a[idx].as_py() == row_id * 2, f"Row {row_id}: value_a mismatch"
        assert value_b[idx].as_py() == row_id * 3, f"Row {row_id}: value_b mismatch"

    execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
    cur.close()
    conn.close()


@pytest.mark.timeout(180)
def test_concurrent_large_and_small_queries():
    """15 heavy (lineitem GROUP BY) + 50 light (SELECT 1 x10) — zero errors."""
    errors = []
    heavy_results = []
    lock = threading.Lock()

    def heavy_worker(tid):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute(
                    """SELECT l_returnflag, l_linestatus, COUNT(*) AS cnt
                       FROM lineitem
                       GROUP BY l_returnflag, l_linestatus
                       ORDER BY l_returnflag, l_linestatus"""
                )
                table = cur.fetch_arrow_table()
                with lock:
                    heavy_results.append(table.num_rows)
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append(("heavy", tid, e))

    def light_worker(tid):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                for _ in range(10):
                    cur.execute("SELECT 1 AS val")
                    result = cur.fetch_arrow_table()
                    assert result.column("val")[0].as_py() == 1
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append(("light", tid, e))

    heavy_threads = [threading.Thread(target=heavy_worker, args=(i,)) for i in range(15)]
    light_threads = [threading.Thread(target=light_worker, args=(i,)) for i in range(50)]
    all_threads = heavy_threads + light_threads

    for t in all_threads:
        t.start()
    for t in all_threads:
        t.join(timeout=90)

    assert len(errors) == 0, f"Errors: {errors}"
    assert len(heavy_results) == 15, f"Expected 15 heavy results, got {len(heavy_results)}"
    assert all(r == heavy_results[0] for r in heavy_results), (
        f"Inconsistent heavy results: {heavy_results}"
    )

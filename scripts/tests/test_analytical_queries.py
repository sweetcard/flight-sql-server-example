"""Analytical query concurrency tests — deterministic results under parallel execution."""

import threading
import pytest
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection


def _serialize_table(table):
    """Convert Arrow table to a hashable tuple of tuples for comparison."""
    return tuple(
        tuple(col[i].as_py() for col in [table.column(c) for c in range(table.num_columns)])
        for i in range(table.num_rows)
    )


def _run_concurrent_query(sql, num_threads, timeout=90):
    """Run the same query in num_threads threads, return (errors, serialized_results)."""
    errors = []
    results = []
    lock = threading.Lock()

    def worker(tid):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute(sql)
                table = cur.fetch_arrow_table()
                serialized = _serialize_table(table)
                with lock:
                    results.append(serialized)
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=timeout)

    return errors, results


@pytest.mark.timeout(180)
def test_concurrent_tpch_aggregations():
    """50 threads: lineitem aggregation by returnflag+linestatus — all identical."""
    sql = """
        SELECT l_returnflag, l_linestatus,
               SUM(l_quantity) AS sum_qty,
               SUM(l_extendedprice) AS sum_price,
               COUNT(*) AS cnt
        FROM lineitem
        GROUP BY l_returnflag, l_linestatus
        ORDER BY l_returnflag, l_linestatus
    """
    errors, results = _run_concurrent_query(sql, 50)

    assert len(errors) == 0, f"Errors: {errors}"
    assert len(results) == 50, f"Expected 50 results, got {len(results)}"
    assert all(r == results[0] for r in results), "Not all aggregation results are identical"


@pytest.mark.timeout(180)
def test_concurrent_joins():
    """50 threads: customer→orders→lineitem JOIN, TOP 10 revenue — all identical."""
    sql = """
        SELECT c_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue
        FROM customer
        JOIN orders ON c_custkey = o_custkey
        JOIN lineitem ON o_orderkey = l_orderkey
        GROUP BY c_name
        ORDER BY revenue DESC
        LIMIT 10
    """
    errors, results = _run_concurrent_query(sql, 50)

    assert len(errors) == 0, f"Errors: {errors}"
    assert len(results) == 50, f"Expected 50 results, got {len(results)}"
    assert all(r == results[0] for r in results), "Not all JOIN results are identical"


@pytest.mark.timeout(180)
def test_concurrent_subqueries():
    """40 threads: orders with o_totalprice > avg, TOP 20 — all identical."""
    sql = """
        SELECT o_orderkey, o_custkey, o_totalprice
        FROM orders
        WHERE o_totalprice > (SELECT AVG(o_totalprice) FROM orders)
        ORDER BY o_totalprice DESC
        LIMIT 20
    """
    errors, results = _run_concurrent_query(sql, 40)

    assert len(errors) == 0, f"Errors: {errors}"
    assert len(results) == 40, f"Expected 40 results, got {len(results)}"
    assert all(r == results[0] for r in results), "Not all subquery results are identical"


@pytest.mark.timeout(180)
def test_concurrent_window_functions():
    """40 threads: RANK + ROW_NUMBER window functions on lineitem — all identical."""
    sql = """
        SELECT l_orderkey, l_linenumber, l_extendedprice,
               ROW_NUMBER() OVER (PARTITION BY l_orderkey ORDER BY l_linenumber) AS line_rn,
               RANK() OVER (PARTITION BY l_orderkey ORDER BY l_extendedprice DESC) AS price_rank
        FROM lineitem
        WHERE l_orderkey <= 100
        ORDER BY l_orderkey, l_linenumber
    """
    errors, results = _run_concurrent_query(sql, 40)

    assert len(errors) == 0, f"Errors: {errors}"
    assert len(results) == 40, f"Expected 40 results, got {len(results)}"
    assert all(r == results[0] for r in results), "Not all window function results are identical"

    # Verify window function properties on first result
    if results:
        for row in results[0]:
            line_rn = row[3]  # line_rn
            price_rank = row[4]  # price_rank
            assert line_rn >= 1, f"line_rn should be ≥1, got {line_rn}"
            assert price_rank >= 1, f"price_rank should be ≥1, got {price_rank}"


@pytest.mark.timeout(180)
def test_mixed_query_complexity():
    """30 simple + 20 medium + 10 heavy queries concurrently — all correct."""
    errors = []

    def simple_worker(tid):
        """Point query on nation table."""
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute("SELECT n_name FROM nation WHERE n_nationkey = 0")
                table = cur.fetch_arrow_table()
                assert table.num_rows == 1, f"Expected 1 row, got {table.num_rows}"
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append(("simple", tid, e))

    def medium_worker(tid):
        """Aggregation by shipmode."""
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute(
                    """SELECT l_shipmode, COUNT(*) AS cnt
                       FROM lineitem
                       GROUP BY l_shipmode
                       ORDER BY l_shipmode"""
                )
                table = cur.fetch_arrow_table()
                assert table.num_rows > 0, "Expected rows from shipmode aggregation"
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append(("medium", tid, e))

    def heavy_worker(tid):
        """Multi-table JOIN with aggregation."""
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute(
                    """SELECT n_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue
                       FROM customer
                       JOIN orders ON c_custkey = o_custkey
                       JOIN lineitem ON o_orderkey = l_orderkey
                       JOIN supplier ON l_suppkey = s_suppkey
                       JOIN nation ON s_nationkey = n_nationkey
                       GROUP BY n_name
                       ORDER BY revenue DESC
                       LIMIT 5"""
                )
                table = cur.fetch_arrow_table()
                assert table.num_rows > 0, "Expected rows from heavy JOIN"
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append(("heavy", tid, e))

    simple_threads = [threading.Thread(target=simple_worker, args=(i,)) for i in range(30)]
    medium_threads = [threading.Thread(target=medium_worker, args=(i,)) for i in range(20)]
    heavy_threads = [threading.Thread(target=heavy_worker, args=(i,)) for i in range(10)]
    all_threads = simple_threads + medium_threads + heavy_threads

    for t in all_threads:
        t.start()
    for t in all_threads:
        t.join(timeout=90)

    assert len(errors) == 0, f"Errors in {len(errors)} threads: {errors}"

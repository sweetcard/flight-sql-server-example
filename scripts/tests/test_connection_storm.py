"""Connection storm tests — connection lifecycle, resource leaks, and resilience."""

import threading
import pytest
import time
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, execute_dml


@pytest.mark.timeout(300)
def test_connection_storm():
    """Phase 1: 500 sequential connect→SELECT 1→close. Phase 2: 150 concurrent."""
    errors = []

    # Phase 1: sequential
    for i in range(500):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute("SELECT 1 AS val")
                result = cur.fetch_arrow_table()
                assert result.column("val")[0].as_py() == 1
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append(("sequential", i, e))

    assert len(errors) == 0, f"Phase 1 errors: {errors}"

    # Phase 2: concurrent
    def worker(tid):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute("SELECT 1 AS val")
                result = cur.fetch_arrow_table()
                assert result.column("val")[0].as_py() == 1
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append(("concurrent", tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(150)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=120)

    assert len(errors) == 0, f"Phase 2 errors: {errors}"


@pytest.mark.timeout(120)
def test_connection_leak_detection():
    """Open 100 connections, close only 50 (leak 50), then verify 100 new connections work."""
    leaked_conns = []
    errors = []

    # Open 100 connections, close only first 50
    for i in range(100):
        conn = create_connection()
        if i < 50:
            conn.close()
        else:
            leaked_conns.append(conn)

    # Open 100 new connections and execute a query on each
    for i in range(100):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute("SELECT 1 AS val")
                result = cur.fetch_arrow_table()
                assert result.column("val")[0].as_py() == 1
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((i, e))

    assert len(errors) == 0, f"New connection errors after leak: {errors}"

    # Cleanup leaked connections
    for conn in leaked_conns:
        try:
            conn.close()
        except Exception:
            pass


@pytest.mark.timeout(120)
def test_abandoned_transaction_leak():
    """50 threads: begin txn→INSERT→close without commit. Verify no data persisted."""
    table_name = f"txn_leak_{uuid4().hex[:8]}"
    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER, thread_id INTEGER)")
    setup_cur.close()
    setup_conn.close()

    errors = []

    def worker(tid):
        try:
            conn = create_connection(autocommit=False)
            try:
                cur = conn.cursor()
                execute_dml(cur, f"INSERT INTO {table_name} VALUES ({tid}, {tid})")
                # Intentionally NOT committing — just close
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append(("abandon", tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(50)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=90)

    assert len(errors) == 0, f"Abandon phase errors: {errors}"

    # Verify no data persisted
    verify_errors = []
    for i in range(50):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
                cnt = cur.fetch_arrow_table().column("cnt")[0].as_py()
                assert cnt == 0, f"Leaked data: expected 0 rows, got {cnt}"
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            verify_errors.append((i, e))

    assert len(verify_errors) == 0, f"Verify phase errors: {verify_errors}"

    # Cleanup
    cleanup_conn = create_connection()
    cleanup_cur = cleanup_conn.cursor()
    execute_dml(cleanup_cur, f"DROP TABLE IF EXISTS {table_name}")
    cleanup_cur.close()
    cleanup_conn.close()


@pytest.mark.timeout(120)
def test_prepared_statement_accumulation():
    """Single connection creates 300 cursors without closing; parallel queries still work."""
    errors = []

    # Create 300 cursors on a single connection
    accum_conn = create_connection()
    cursors = []
    for i in range(300):
        cur = accum_conn.cursor()
        cur.execute(f"SELECT {i} AS val")
        cur.fetch_arrow_table()
        cursors.append(cur)

    # 10 parallel threads query nation table
    def verifier(tid):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute("SELECT * FROM nation")
                table = cur.fetch_arrow_table()
                assert table.num_rows == 25, f"Expected 25 rows, got {table.num_rows}"
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((tid, e))

    threads = [threading.Thread(target=verifier, args=(i,)) for i in range(30)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert len(errors) == 0, f"Verification errors: {errors}"

    # Cleanup cursors
    for cur in cursors:
        try:
            cur.close()
        except Exception:
            pass
    accum_conn.close()

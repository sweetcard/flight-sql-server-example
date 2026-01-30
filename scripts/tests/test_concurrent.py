"""Concurrency tests — multi-threaded safety."""

import threading
import pytest
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection


def test_concurrent_selects():
    """10 concurrent SELECT queries should all succeed."""
    errors = []

    def worker(i):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute(f"SELECT {i}, n_name FROM nation ORDER BY n_nationkey")
                table = cur.fetch_arrow_table()
                assert len(table) == 25
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((i, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert len(errors) == 0, f"Errors: {errors}"


def test_concurrent_prepared_statements():
    """Multiple threads each using prepared statements."""
    errors = []

    def worker(i):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute(
                    "SELECT * FROM nation WHERE n_nationkey = ?", parameters=[i % 25]
                )
                table = cur.fetch_arrow_table()
                assert table.num_rows == 1
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((i, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert len(errors) == 0, f"Errors: {errors}"


def test_concurrent_metadata():
    """Multiple threads calling metadata APIs."""
    errors = []

    def worker(i):
        try:
            conn = create_connection()
            try:
                conn.adbc_get_info()
                conn.adbc_get_table_types()
            finally:
                conn.close()
        except Exception as e:
            errors.append((i, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert len(errors) == 0, f"Errors: {errors}"


def test_concurrent_transactions():
    """Multiple threads each running their own transaction."""
    from uuid import uuid4
    from conftest import execute_dml

    table_name = f"conc_txn_{uuid4().hex[:8]}"
    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER, thread_id INTEGER)")
    errors = []

    def worker(i):
        try:
            conn = create_connection(autocommit=False)
            try:
                cur = conn.cursor()
                execute_dml(cur, f"INSERT INTO {table_name} VALUES ({i}, {i})")
                conn.commit()
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((i, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert len(errors) == 0, f"Errors: {errors}"

    # Verify all inserts succeeded
    setup_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    assert setup_cur.fetch_arrow_table().column("cnt")[0].as_py() == 10

    execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
    setup_cur.close()
    setup_conn.close()


def test_concurrent_auth():
    """Multiple threads authenticating simultaneously."""
    errors = []

    def worker(i):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute("SELECT 1 AS val")
                table = cur.fetch_arrow_table()
                assert table.num_rows == 1
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((i, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert len(errors) == 0, f"Errors: {errors}"


def test_rapid_connect_disconnect():
    """Rapidly create and close 20 connections."""
    errors = []

    def worker(i):
        try:
            conn = create_connection()
            cur = conn.cursor()
            cur.execute("SELECT 1")
            cur.fetch_arrow_table()
            cur.close()
            conn.close()
        except Exception as e:
            errors.append((i, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert len(errors) == 0, f"Errors: {errors}"

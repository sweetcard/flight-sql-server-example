"""High-concurrency stress tests — pressure-test the Flight SQL server."""

import threading
import pytest
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, execute_dml


@pytest.mark.timeout(180)
def test_high_concurrency_writes():
    """100 threads each INSERT 20 rows — total 2000 rows, none lost."""
    table_name = f"stress_writes_{uuid4().hex[:8]}"
    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER, thread_id INTEGER)")
    errors = []

    def worker(tid):
        try:
            conn = create_connection(autocommit=False)
            try:
                cur = conn.cursor()
                for j in range(20):
                    row_id = tid * 20 + j
                    execute_dml(cur, f"INSERT INTO {table_name} VALUES ({row_id}, {tid})")
                conn.commit()
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(100)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=120)

    assert len(errors) == 0, f"Errors in {len(errors)} threads: {errors}"

    setup_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    assert setup_cur.fetch_arrow_table().column("cnt")[0].as_py() == 2000

    execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
    setup_cur.close()
    setup_conn.close()


@pytest.mark.timeout(180)
def test_concurrent_read_write_mix():
    """20 writers + 50 readers running concurrently — no errors, final count correct."""
    table_name = f"stress_rw_{uuid4().hex[:8]}"
    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER, thread_id INTEGER)")
    errors = []
    rows_per_writer = 15

    def writer(tid):
        try:
            conn = create_connection(autocommit=False)
            try:
                cur = conn.cursor()
                for j in range(rows_per_writer):
                    row_id = tid * rows_per_writer + j
                    execute_dml(cur, f"INSERT INTO {table_name} VALUES ({row_id}, {tid})")
                conn.commit()
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append(("writer", tid, e))

    def reader(tid):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                for _ in range(10):
                    cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
                    cnt = cur.fetch_arrow_table().column("cnt")[0].as_py()
                    assert cnt >= 0  # basic sanity
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append(("reader", tid, e))

    writers = [threading.Thread(target=writer, args=(i,)) for i in range(20)]
    readers = [threading.Thread(target=reader, args=(i,)) for i in range(50)]
    all_threads = writers + readers

    for t in all_threads:
        t.start()
    for t in all_threads:
        t.join(timeout=90)

    assert len(errors) == 0, f"Errors: {errors}"

    setup_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    assert setup_cur.fetch_arrow_table().column("cnt")[0].as_py() == 20 * rows_per_writer

    execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
    setup_cur.close()
    setup_conn.close()


@pytest.mark.timeout(180)
def test_concurrent_multi_statement_transactions():
    """50 threads each run CREATE TEMP → INSERT → SELECT → DROP in one transaction."""
    errors = []

    def worker(tid):
        try:
            conn = create_connection(autocommit=False)
            try:
                cur = conn.cursor()
                temp_table = f"temp_multi_{tid}"
                execute_dml(cur, f"CREATE TEMP TABLE {temp_table} (id INTEGER, val INTEGER)")
                execute_dml(cur, f"INSERT INTO {temp_table} VALUES ({tid}, {tid * 10})")
                cur.execute(f"SELECT val FROM {temp_table} WHERE id = {tid}")
                result = cur.fetch_arrow_table()
                assert result.num_rows == 1
                assert result.column("val")[0].as_py() == tid * 10
                execute_dml(cur, f"DROP TABLE IF EXISTS {temp_table}")
                conn.commit()
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(50)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=90)

    assert len(errors) == 0, f"Errors in {len(errors)} threads: {errors}"


@pytest.mark.timeout(180)
def test_stress_rapid_transactions():
    """60 threads × 10 rapid commit cycles = 600 rows total."""
    table_name = f"stress_rapid_{uuid4().hex[:8]}"
    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER, thread_id INTEGER)")
    errors = []
    cycles = 10

    def worker(tid):
        try:
            for c in range(cycles):
                conn = create_connection(autocommit=False)
                try:
                    cur = conn.cursor()
                    row_id = tid * cycles + c
                    execute_dml(cur, f"INSERT INTO {table_name} VALUES ({row_id}, {tid})")
                    conn.commit()
                    cur.close()
                finally:
                    conn.close()
        except Exception as e:
            errors.append((tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(60)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=120)

    assert len(errors) == 0, f"Errors in {len(errors)} threads: {errors}"

    setup_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    assert setup_cur.fetch_arrow_table().column("cnt")[0].as_py() == 600

    execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
    setup_cur.close()
    setup_conn.close()


@pytest.mark.timeout(180)
def test_concurrent_rollback_no_side_effect():
    """50 threads all INSERT then rollback — final count must be 0."""
    table_name = f"stress_rb_{uuid4().hex[:8]}"
    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER, thread_id INTEGER)")
    errors = []

    def worker(tid):
        try:
            conn = create_connection(autocommit=False)
            try:
                cur = conn.cursor()
                execute_dml(cur, f"INSERT INTO {table_name} VALUES ({tid}, {tid})")
                conn.rollback()
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(50)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=90)

    assert len(errors) == 0, f"Errors in {len(errors)} threads: {errors}"

    setup_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    assert setup_cur.fetch_arrow_table().column("cnt")[0].as_py() == 0

    execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
    setup_cur.close()
    setup_conn.close()

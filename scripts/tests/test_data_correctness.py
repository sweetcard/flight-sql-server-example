"""Data correctness tests — invariant verification under concurrency."""

import threading
import random
import time
import pytest
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, execute_dml


@pytest.mark.timeout(180)
def test_transfer_atomicity():
    """Transfer conservation: 10 accounts, 50 threads do random transfers, SUM stays constant."""
    table_name = f"acct_{uuid4().hex[:8]}"
    num_accounts = 10
    initial_balance = 1000
    total_expected = num_accounts * initial_balance
    transfer_amount = 100
    num_threads = 50
    transfers_per_thread = 10
    max_retries = 100

    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER PRIMARY KEY, balance INTEGER)")
    for i in range(num_accounts):
        execute_dml(setup_cur, f"INSERT INTO {table_name} VALUES ({i}, {initial_balance})")
    setup_cur.close()
    setup_conn.close()

    errors = []

    def worker(tid):
        rng = random.Random(tid)
        try:
            for _ in range(transfers_per_thread):
                src, dst = rng.sample(range(num_accounts), 2)
                for attempt in range(max_retries):
                    conn = create_connection(autocommit=False)
                    try:
                        cur = conn.cursor()
                        execute_dml(
                            cur,
                            f"UPDATE {table_name} SET balance = balance - {transfer_amount} WHERE id = {src}",
                        )
                        execute_dml(
                            cur,
                            f"UPDATE {table_name} SET balance = balance + {transfer_amount} WHERE id = {dst}",
                        )
                        conn.commit()
                        cur.close()
                        break  # success
                    except Exception:
                        try:
                            conn.rollback()
                        except Exception:
                            pass
                        if attempt == max_retries - 1:
                            raise
                        # Random backoff to reduce contention
                        time.sleep(rng.uniform(0.001, 0.02))
                    finally:
                        conn.close()
        except Exception as e:
            errors.append((tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=90)

    assert len(errors) == 0, f"Errors in {len(errors)} threads: {errors}"

    # Verify conservation invariant
    verify_conn = create_connection()
    verify_cur = verify_conn.cursor()
    verify_cur.execute(f"SELECT SUM(balance) AS total FROM {table_name}")
    total = verify_cur.fetch_arrow_table().column("total")[0].as_py()
    assert total == total_expected, f"Balance mismatch: expected {total_expected}, got {total}"

    execute_dml(verify_cur, f"DROP TABLE IF EXISTS {table_name}")
    verify_cur.close()
    verify_conn.close()


@pytest.mark.timeout(180)
def test_counter_increment_correctness():
    """50 threads × 10 increments with conflict retry — final value must be 500."""
    table_name = f"counter_{uuid4().hex[:8]}"
    num_threads = 50
    increments_per_thread = 10
    max_retries = 200

    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER PRIMARY KEY, val INTEGER)")
    execute_dml(setup_cur, f"INSERT INTO {table_name} VALUES (1, 0)")
    setup_cur.close()
    setup_conn.close()

    errors = []

    def worker(tid):
        rng = random.Random(tid)
        try:
            for _ in range(increments_per_thread):
                for attempt in range(max_retries):
                    conn = create_connection(autocommit=False)
                    try:
                        cur = conn.cursor()
                        cur.execute(f"SELECT val FROM {table_name} WHERE id = 1")
                        current = cur.fetch_arrow_table().column("val")[0].as_py()
                        execute_dml(
                            cur,
                            f"UPDATE {table_name} SET val = {current + 1} WHERE id = 1",
                        )
                        conn.commit()
                        cur.close()
                        break
                    except Exception:
                        try:
                            conn.rollback()
                        except Exception:
                            pass
                        if attempt == max_retries - 1:
                            raise
                        # Exponential backoff with jitter to reduce contention
                        base = min(0.005 * (2 ** min(attempt, 7)), 1.0)
                        time.sleep(rng.uniform(0, base))
                    finally:
                        conn.close()
        except Exception as e:
            errors.append((tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=120)

    assert len(errors) == 0, f"Errors in {len(errors)} threads: {errors}"

    verify_conn = create_connection()
    verify_cur = verify_conn.cursor()
    verify_cur.execute(f"SELECT val FROM {table_name} WHERE id = 1")
    final_val = verify_cur.fetch_arrow_table().column("val")[0].as_py()
    assert final_val == num_threads * increments_per_thread, (
        f"Lost updates: expected {num_threads * increments_per_thread}, got {final_val}"
    )

    execute_dml(verify_cur, f"DROP TABLE IF EXISTS {table_name}")
    verify_cur.close()
    verify_conn.close()


@pytest.mark.timeout(180)
def test_batch_write_data_integrity():
    """Write 2000 rows, read them all back, verify every value."""
    table_name = f"batch_{uuid4().hex[:8]}"
    num_rows = 2000

    write_conn = create_connection()
    write_cur = write_conn.cursor()
    execute_dml(write_cur, f"CREATE TABLE {table_name} (id INTEGER, value INTEGER, label VARCHAR)")

    for i in range(num_rows):
        execute_dml(write_cur, f"INSERT INTO {table_name} VALUES ({i}, {i * 100}, 'row_{i}')")
    write_cur.close()
    write_conn.close()

    # Verify with a fresh connection
    read_conn = create_connection()
    read_cur = read_conn.cursor()

    read_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    assert read_cur.fetch_arrow_table().column("cnt")[0].as_py() == num_rows

    read_cur.execute(f"SELECT id, value, label FROM {table_name} ORDER BY id")
    table = read_cur.fetch_arrow_table()
    assert table.num_rows == num_rows

    ids = table.column("id").to_pylist()
    values = table.column("value").to_pylist()
    labels = table.column("label").to_pylist()

    for i in range(num_rows):
        assert ids[i] == i, f"Row {i}: expected id={i}, got {ids[i]}"
        assert values[i] == i * 100, f"Row {i}: expected value={i * 100}, got {values[i]}"
        assert labels[i] == f"row_{i}", f"Row {i}: expected label='row_{i}', got '{labels[i]}'"

    execute_dml(read_cur, f"DROP TABLE IF EXISTS {table_name}")
    read_cur.close()
    read_conn.close()


@pytest.mark.timeout(180)
def test_concurrent_insert_unique_constraint():
    """100 threads each INSERT a distinct id with PRIMARY KEY — all succeed, each id unique."""
    table_name = f"uniq_{uuid4().hex[:8]}"
    num_threads = 100

    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER PRIMARY KEY, thread_id INTEGER)")
    errors = []

    def worker(tid):
        try:
            conn = create_connection(autocommit=False)
            try:
                cur = conn.cursor()
                execute_dml(cur, f"INSERT INTO {table_name} VALUES ({tid}, {tid})")
                conn.commit()
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert len(errors) == 0, f"Errors in {len(errors)} threads: {errors}"

    setup_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    assert setup_cur.fetch_arrow_table().column("cnt")[0].as_py() == num_threads

    # Verify each id appears exactly once
    setup_cur.execute(f"SELECT id FROM {table_name} ORDER BY id")
    ids = setup_cur.fetch_arrow_table().column("id").to_pylist()
    assert ids == list(range(num_threads))

    execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
    setup_cur.close()
    setup_conn.close()


@pytest.mark.timeout(180)
def test_concurrent_update_different_rows():
    """50 threads each UPDATE their own row — all succeed with correct values."""
    table_name = f"upd_diff_{uuid4().hex[:8]}"
    num_threads = 50

    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER PRIMARY KEY, val INTEGER)")
    for i in range(num_threads):
        execute_dml(setup_cur, f"INSERT INTO {table_name} VALUES ({i}, 0)")
    errors = []

    def worker(tid):
        try:
            conn = create_connection(autocommit=False)
            try:
                cur = conn.cursor()
                execute_dml(cur, f"UPDATE {table_name} SET val = {tid * 100} WHERE id = {tid}")
                conn.commit()
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append((tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(num_threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert len(errors) == 0, f"Errors in {len(errors)} threads: {errors}"

    setup_cur.execute(f"SELECT id, val FROM {table_name} ORDER BY id")
    table = setup_cur.fetch_arrow_table()
    ids = table.column("id").to_pylist()
    vals = table.column("val").to_pylist()
    for i in range(num_threads):
        assert ids[i] == i
        assert vals[i] == i * 100, f"Row {i}: expected val={i * 100}, got {vals[i]}"

    execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
    setup_cur.close()
    setup_conn.close()

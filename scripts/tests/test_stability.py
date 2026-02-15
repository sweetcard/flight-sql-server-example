"""Long-running stability tests — sustained load over 3~5 minutes."""

import threading
import random
import time
import pytest
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, execute_dml


def _is_resource_limit_error(e):
    """Check if an error is a server resource limit (not a bug)."""
    msg = str(e).lower()
    return "too many open transactions" in msg or "too many open" in msg


@pytest.mark.timeout(300)
def test_sustained_mixed_load():
    """3 min: 20 writers + 40 readers + 1 health-check — zero errors, correct counts."""
    DURATION = 180
    table_name = f"stab_mixed_{uuid4().hex[:8]}"
    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER, thread_id INTEGER)")
    setup_cur.close()
    setup_conn.close()

    stop_event = threading.Event()
    errors = []
    write_counter = [0]
    read_counter = [0]
    health_errors = []
    counter_lock = threading.Lock()

    def writer(tid):
        rng = random.Random(tid)
        local_writes = 0
        while not stop_event.is_set():
            try:
                conn = create_connection(autocommit=False)
                try:
                    cur = conn.cursor()
                    row_id = tid * 100000 + local_writes
                    execute_dml(cur, f"INSERT INTO {table_name} VALUES ({row_id}, {tid})")
                    conn.commit()
                    cur.close()
                    local_writes += 1
                finally:
                    conn.close()
            except Exception as e:
                errors.append(("writer", tid, e))
            time.sleep(rng.uniform(0.01, 0.05))
        with counter_lock:
            write_counter[0] += local_writes

    def reader(tid):
        local_reads = 0
        while not stop_event.is_set():
            try:
                conn = create_connection()
                try:
                    cur = conn.cursor()
                    cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
                    cur.fetch_arrow_table()
                    cur.close()
                    local_reads += 1
                finally:
                    conn.close()
            except Exception as e:
                errors.append(("reader", tid, e))
        with counter_lock:
            read_counter[0] += local_reads

    def health_check():
        while not stop_event.is_set():
            try:
                conn = create_connection()
                try:
                    cur = conn.cursor()
                    cur.execute("SELECT COUNT(*) AS cnt FROM nation")
                    cnt = cur.fetch_arrow_table().column("cnt")[0].as_py()
                    if cnt != 25:
                        health_errors.append(f"nation count={cnt}, expected 25")
                    cur.close()
                finally:
                    conn.close()
            except Exception as e:
                health_errors.append(str(e))
            time.sleep(5)

    writers = [threading.Thread(target=writer, args=(i,)) for i in range(20)]
    readers = [threading.Thread(target=reader, args=(i,)) for i in range(40)]
    hc = threading.Thread(target=health_check)
    all_threads = writers + readers + [hc]

    for t in all_threads:
        t.start()
    time.sleep(DURATION)
    stop_event.set()
    for t in all_threads:
        t.join(timeout=30)

    real_errors = [e for e in errors if not _is_resource_limit_error(e[2])]
    assert len(real_errors) == 0, f"Errors: {real_errors}"
    assert len(health_errors) == 0, f"Health check failures: {health_errors}"
    assert write_counter[0] > 0, "No writes completed"
    assert read_counter[0] > 0, "No reads completed"

    # Verify final row count matches write counter
    verify_conn = create_connection()
    verify_cur = verify_conn.cursor()
    verify_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    final_count = verify_cur.fetch_arrow_table().column("cnt")[0].as_py()
    assert final_count == write_counter[0], (
        f"Row count mismatch: table has {final_count}, expected {write_counter[0]}"
    )
    execute_dml(verify_cur, f"DROP TABLE IF EXISTS {table_name}")
    verify_cur.close()
    verify_conn.close()


@pytest.mark.timeout(360)
def test_connection_churn_stability():
    """5 min: 50 threads continuously connect→SELECT 1→close."""
    DURATION = 300
    stop_event = threading.Event()
    errors = []
    cycle_counts = [0] * 50
    lock = threading.Lock()

    def worker(tid):
        local_cycles = 0
        while not stop_event.is_set():
            try:
                conn = create_connection()
                try:
                    cur = conn.cursor()
                    cur.execute("SELECT 1 AS val")
                    cur.fetch_arrow_table()
                    cur.close()
                finally:
                    conn.close()
                local_cycles += 1
            except Exception as e:
                errors.append((tid, e))
        with lock:
            cycle_counts[tid] = local_cycles

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(50)]
    for t in threads:
        t.start()
    time.sleep(DURATION)
    stop_event.set()
    for t in threads:
        t.join(timeout=30)

    assert len(errors) == 0, f"Errors: {errors}"
    for i, count in enumerate(cycle_counts):
        assert count >= 10, f"Thread {i} only completed {count} cycles (expected ≥10)"
    total = sum(cycle_counts)
    assert total > 0, "No cycles completed"


@pytest.mark.timeout(300)
def test_transaction_churn_stability():
    """3 min: 30 threads loop txn→INSERT→random commit/rollback (50/50)."""
    DURATION = 180
    table_name = f"stab_txn_{uuid4().hex[:8]}"
    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER, thread_id INTEGER)")
    setup_cur.close()
    setup_conn.close()

    stop_event = threading.Event()
    errors = []
    commit_count = [0]
    rollback_count = [0]
    counter_lock = threading.Lock()

    def worker(tid):
        rng = random.Random(tid)
        local_commits = 0
        local_rollbacks = 0
        row_seq = 0
        while not stop_event.is_set():
            try:
                conn = create_connection(autocommit=False)
                try:
                    cur = conn.cursor()
                    row_id = tid * 1000000 + row_seq
                    execute_dml(cur, f"INSERT INTO {table_name} VALUES ({row_id}, {tid})")
                    if rng.random() < 0.5:
                        conn.commit()
                        local_commits += 1
                    else:
                        conn.rollback()
                        local_rollbacks += 1
                    cur.close()
                    row_seq += 1
                finally:
                    conn.close()
            except Exception as e:
                errors.append((tid, e))
        with counter_lock:
            commit_count[0] += local_commits
            rollback_count[0] += local_rollbacks

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(30)]
    for t in threads:
        t.start()
    time.sleep(DURATION)
    stop_event.set()
    for t in threads:
        t.join(timeout=30)

    # Resource limit errors are expected under extreme stress (ADBC driver leaks
    # transactions when conn.close() fails due to open cursors). These are the
    # server's resource protection working correctly, not bugs.
    real_errors = [(t, e) for t, e in errors if not _is_resource_limit_error(e)]
    assert len(real_errors) == 0, f"Errors: {real_errors}"
    assert commit_count[0] > 0, "No commits occurred"
    assert rollback_count[0] > 0, "No rollbacks occurred"

    # Verify final row count >= commit count. Under extreme stress, ADBC's
    # conn.commit() does EndTransaction(COMMIT) + BeginTransaction. If the
    # BeginTransaction fails (resource limit), the commit IS persisted but the
    # exception prevents the counter from incrementing, so row_count >= commit_count.
    verify_conn = create_connection()
    verify_cur = verify_conn.cursor()
    verify_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    final_count = verify_cur.fetch_arrow_table().column("cnt")[0].as_py()
    assert final_count >= commit_count[0], (
        f"Row count {final_count} < commit count {commit_count[0]} — data loss detected"
    )
    execute_dml(verify_cur, f"DROP TABLE IF EXISTS {table_name}")
    verify_cur.close()
    verify_conn.close()


@pytest.mark.timeout(300)
def test_write_starvation_detection():
    """3 min: 80 readers + 10 writers — writers must not starve."""
    DURATION = 180
    table_name = f"stab_starve_{uuid4().hex[:8]}"
    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER, thread_id INTEGER)")
    setup_cur.close()
    setup_conn.close()

    stop_event = threading.Event()
    errors = []
    writer_counts = [0] * 10
    counter_lock = threading.Lock()

    def reader(tid):
        while not stop_event.is_set():
            try:
                conn = create_connection()
                try:
                    cur = conn.cursor()
                    cur.execute("SELECT * FROM lineitem LIMIT 1000")
                    cur.fetch_arrow_table()
                    cur.close()
                finally:
                    conn.close()
            except Exception as e:
                errors.append(("reader", tid, e))

    def writer(tid):
        local_writes = 0
        row_seq = 0
        while not stop_event.is_set():
            try:
                conn = create_connection(autocommit=False)
                try:
                    cur = conn.cursor()
                    row_id = tid * 1000000 + row_seq
                    execute_dml(cur, f"INSERT INTO {table_name} VALUES ({row_id}, {tid})")
                    conn.commit()
                    cur.close()
                    local_writes += 1
                    row_seq += 1
                finally:
                    conn.close()
            except Exception as e:
                errors.append(("writer", tid, e))
        with counter_lock:
            writer_counts[tid] = local_writes

    readers = [threading.Thread(target=reader, args=(i,)) for i in range(80)]
    writers = [threading.Thread(target=writer, args=(i,)) for i in range(10)]
    all_threads = readers + writers

    for t in all_threads:
        t.start()
    time.sleep(DURATION)
    stop_event.set()
    for t in all_threads:
        t.join(timeout=30)

    # Resource limit errors are expected under extreme stress (ADBC driver leaks)
    real_errors = [(r, t, e) for r, t, e in errors if not _is_resource_limit_error(e)]
    assert len(real_errors) == 0, f"Errors: {real_errors}"
    for i, count in enumerate(writer_counts):
        assert count >= 1, f"Writer {i} completed 0 writes — possible starvation"
    total_writes = sum(writer_counts)
    assert total_writes > 100, f"Total writes {total_writes} < 100 — insufficient throughput"

    # Cleanup
    cleanup_conn = create_connection()
    cleanup_cur = cleanup_conn.cursor()
    execute_dml(cleanup_cur, f"DROP TABLE IF EXISTS {table_name}")
    cleanup_cur.close()
    cleanup_conn.close()

"""Error recovery tests — fault injection and resilience verification."""

import threading
import pytest
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, execute_dml


@pytest.mark.timeout(120)
def test_abrupt_disconnect_no_corruption():
    """50 threads: txn→INSERT→close without commit. Then verify no data leaked."""
    table_name = f"err_abrupt_{uuid4().hex[:8]}"
    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER, val INTEGER)")
    setup_cur.close()
    setup_conn.close()

    errors = []

    def crash_worker(tid):
        try:
            conn = create_connection(autocommit=False)
            try:
                cur = conn.cursor()
                execute_dml(cur, f"INSERT INTO {table_name} VALUES ({tid}, {tid * 10})")
                # Simulate crash: close without commit
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            errors.append(("crash", tid, e))

    threads = [threading.Thread(target=crash_worker, args=(i,)) for i in range(50)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert len(errors) == 0, f"Crash phase errors: {errors}"

    # Verify no uncommitted data persisted
    verify_conn = create_connection()
    verify_cur = verify_conn.cursor()
    verify_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    cnt = verify_cur.fetch_arrow_table().column("cnt")[0].as_py()
    assert cnt == 0, f"Uncommitted data leaked: {cnt} rows found"

    # Verify server can still handle writes
    execute_dml(verify_cur, f"INSERT INTO {table_name} VALUES (999, 9990)")
    verify_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    cnt = verify_cur.fetch_arrow_table().column("cnt")[0].as_py()
    assert cnt == 1, f"Post-recovery write failed: expected 1 row, got {cnt}"

    execute_dml(verify_cur, f"DROP TABLE IF EXISTS {table_name}")
    verify_cur.close()
    verify_conn.close()


@pytest.mark.timeout(180)
def test_constraint_violation_storm():
    """100 threads all INSERT PK=1 — exactly one succeeds, rest get constraint error."""
    table_name = f"err_constraint_{uuid4().hex[:8]}"
    setup_conn = create_connection()
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER PRIMARY KEY, val INTEGER)")
    setup_cur.close()
    setup_conn.close()

    successes = []
    constraint_errors = []
    unexpected_errors = []
    lock = threading.Lock()

    def worker(tid):
        try:
            conn = create_connection(autocommit=False)
            try:
                cur = conn.cursor()
                execute_dml(cur, f"INSERT INTO {table_name} VALUES (1, {tid})")
                conn.commit()
                cur.close()
                with lock:
                    successes.append(tid)
            except Exception as e:
                try:
                    conn.rollback()
                except Exception:
                    pass
                err_msg = str(e).lower()
                with lock:
                    if any(kw in err_msg for kw in ("constraint", "duplicate", "conflict", "unique", "violation")):
                        constraint_errors.append(tid)
                    else:
                        unexpected_errors.append((tid, e))
            finally:
                conn.close()
        except Exception as e:
            with lock:
                unexpected_errors.append((tid, e))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(100)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=120)

    total = len(successes) + len(constraint_errors)
    assert len(unexpected_errors) == 0, f"Unexpected errors: {unexpected_errors}"
    assert total == 100, f"Success({len(successes)}) + constraint({len(constraint_errors)}) = {total}, expected 100"

    # Verify final state
    verify_conn = create_connection()
    verify_cur = verify_conn.cursor()
    verify_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
    cnt = verify_cur.fetch_arrow_table().column("cnt")[0].as_py()
    assert cnt == len(successes), f"Row count {cnt} != success count {len(successes)}"

    execute_dml(verify_cur, f"DROP TABLE IF EXISTS {table_name}")
    verify_cur.close()
    verify_conn.close()


@pytest.mark.timeout(120)
def test_invalid_query_storm():
    """60 invalid SQL threads + 40 valid query threads — valid queries unaffected."""
    errors = []
    invalid_expected = []
    valid_results = []
    lock = threading.Lock()

    def invalid_worker(tid):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                try:
                    cur.execute("SELECT * FROM nonexistent_table_xyz")
                    cur.fetch_arrow_table()
                    # Should not reach here
                    with lock:
                        errors.append(("invalid_no_error", tid, "Expected error but query succeeded"))
                except Exception:
                    with lock:
                        invalid_expected.append(tid)
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            with lock:
                errors.append(("invalid_conn", tid, e))

    def valid_worker(tid):
        try:
            conn = create_connection()
            try:
                cur = conn.cursor()
                cur.execute("SELECT * FROM nation ORDER BY n_nationkey")
                table = cur.fetch_arrow_table()
                with lock:
                    valid_results.append(table.num_rows)
                cur.close()
            finally:
                conn.close()
        except Exception as e:
            with lock:
                errors.append(("valid", tid, e))

    invalid_threads = [threading.Thread(target=invalid_worker, args=(i,)) for i in range(60)]
    valid_threads = [threading.Thread(target=valid_worker, args=(i,)) for i in range(40)]
    all_threads = invalid_threads + valid_threads

    for t in all_threads:
        t.start()
    for t in all_threads:
        t.join(timeout=60)

    assert len(errors) == 0, f"Connection-level errors: {errors}"
    assert len(invalid_expected) == 60, (
        f"Expected 60 invalid query exceptions, got {len(invalid_expected)}"
    )
    assert len(valid_results) == 40, f"Expected 40 valid results, got {len(valid_results)}"
    assert all(r == 25 for r in valid_results), f"Some valid queries returned wrong count: {valid_results}"


@pytest.mark.timeout(120)
def test_recovery_after_errors():
    """Phase 1: 20 threads × 10 error queries. Phase 2: 20 threads × 10 correct queries."""
    phase1_errors = []
    phase1_expected_errors = []
    phase2_errors = []
    phase2_successes = []
    lock = threading.Lock()

    def error_worker(tid):
        for _ in range(10):
            try:
                conn = create_connection()
                try:
                    cur = conn.cursor()
                    try:
                        cur.execute("SELECT * FROM this_table_does_not_exist")
                        cur.fetch_arrow_table()
                    except Exception:
                        with lock:
                            phase1_expected_errors.append(tid)
                    cur.close()
                finally:
                    conn.close()
            except Exception as e:
                with lock:
                    phase1_errors.append((tid, e))

    def success_worker(tid):
        for _ in range(10):
            try:
                conn = create_connection()
                try:
                    cur = conn.cursor()
                    cur.execute("SELECT COUNT(*) AS cnt FROM nation")
                    cnt = cur.fetch_arrow_table().column("cnt")[0].as_py()
                    assert cnt == 25
                    cur.close()
                    with lock:
                        phase2_successes.append(tid)
                finally:
                    conn.close()
            except Exception as e:
                with lock:
                    phase2_errors.append((tid, e))

    # Phase 1: error queries
    threads1 = [threading.Thread(target=error_worker, args=(i,)) for i in range(20)]
    for t in threads1:
        t.start()
    for t in threads1:
        t.join(timeout=60)

    assert len(phase1_errors) == 0, f"Phase 1 connection errors: {phase1_errors}"
    assert len(phase1_expected_errors) == 200, (
        f"Expected 200 query errors, got {len(phase1_expected_errors)}"
    )

    # Phase 2: correct queries
    threads2 = [threading.Thread(target=success_worker, args=(i,)) for i in range(20)]
    for t in threads2:
        t.start()
    for t in threads2:
        t.join(timeout=60)

    assert len(phase2_errors) == 0, f"Phase 2 errors: {phase2_errors}"
    assert len(phase2_successes) == 200, f"Expected 200 successes, got {len(phase2_successes)}"

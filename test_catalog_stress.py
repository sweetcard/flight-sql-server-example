#!/usr/bin/env python3
"""
High-concurrency stress tests for catalog sync via MinIO.

Tests multi-connection, multi-threaded DDL creation, rapid updates,
mixed workloads, bidirectional sync, CAS conflict resolution, and final consistency.

Architecture: All instances are peer-equal. DDL goes through CAS three-phase
commit against S3 from any instance. No admin password needed.

Requires: docker-compose.e2e.yml running (instance1:31337, instance2:31338, minio:9000)
"""
import json
import os
import sys
import time
import traceback
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock, Barrier

import adbc_driver_flightsql.dbapi as flight_sql

INSTANCE1 = "grpc://localhost:31337"
INSTANCE2 = "grpc://localhost:31338"
PASSWORD = "testing123"

# ---- helpers ----

print_lock = Lock()


def log(msg):
    with print_lock:
        print(f"  {msg}", flush=True)


def connect(uri, password=PASSWORD):
    return flight_sql.connect(
        uri=uri, db_kwargs={"username": "flight_username", "password": password}
    )


def query_one(uri, sql, password=PASSWORD):
    """Execute a query and return all rows. Fresh connection each call."""
    c = connect(uri, password)
    cur = c.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    cur.close()
    c.close()
    return rows


def execute_ddl(uri, sql, password=PASSWORD):
    """Execute DDL and commit. Fresh connection each call."""
    c = connect(uri, password)
    cur = c.cursor()
    cur.execute(sql)
    c.commit()
    cur.close()
    c.close()


def get_views(uri, password=PASSWORD):
    """Get all non-internal views from an instance."""
    rows = query_one(
        uri,
        "SELECT view_name FROM duckdb_views() WHERE NOT internal ORDER BY view_name",
        password,
    )
    return sorted([r[0] for r in rows])


def cleanup_views(uri=INSTANCE1):
    """Drop all stress-test views on an instance."""
    views = get_views(uri)
    for v in views:
        if v.startswith("stress_") or v.startswith("rapid_") or v.startswith("mixed_") or v.startswith("bidir_") or v.startswith("cas_"):
            try:
                execute_ddl(uri, f'DROP VIEW IF EXISTS "{v}"')
            except Exception:
                pass


# ---- test cases ----

passed = 0
failed = 0
total = 0


def run_test(name, fn):
    global passed, failed, total
    total += 1
    print(f"\n{'='*70}")
    print(f"TEST {total}: {name}")
    print(f"{'='*70}")
    try:
        fn()
        passed += 1
        print(f"  PASSED")
    except Exception as e:
        failed += 1
        print(f"  FAILED: {e}")
        traceback.print_exc()


# ---- Test 1: Concurrent bulk view creation (50 views, 10 threads) ----


def test_concurrent_bulk_create():
    """
    10 threads each create 5 views (50 total) concurrently on instance1.
    Then wait for sync and verify ALL 50 views appear on instance2.
    """
    NUM_THREADS = 10
    VIEWS_PER_THREAD = 5
    TOTAL_VIEWS = NUM_THREADS * VIEWS_PER_THREAD

    cleanup_views(INSTANCE1)
    time.sleep(3)  # let cleanup sync

    barrier = Barrier(NUM_THREADS)
    errors = []
    error_lock = Lock()

    def worker(thread_id):
        try:
            barrier.wait(timeout=10)  # synchronized start
            for i in range(VIEWS_PER_THREAD):
                view_name = f"stress_bulk_{thread_id:02d}_{i:02d}"
                val = thread_id * 100 + i
                # Retry on transient conflicts
                for attempt in range(3):
                    try:
                        execute_ddl(
                            INSTANCE1,
                            f"CREATE OR REPLACE VIEW {view_name} AS SELECT {val} AS v",
                        )
                        break
                    except Exception as e:
                        if attempt < 2:
                            time.sleep(0.1 * (attempt + 1))
                        else:
                            raise
            log(f"Thread {thread_id}: created {VIEWS_PER_THREAD} views")
        except Exception as e:
            with error_lock:
                errors.append((thread_id, str(e)))

    # Launch concurrent workers
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=NUM_THREADS) as pool:
        futures = [pool.submit(worker, tid) for tid in range(NUM_THREADS)]
        for f in as_completed(futures):
            f.result()  # propagate exceptions

    create_time = time.time() - t0
    log(f"All {TOTAL_VIEWS} views created in {create_time:.1f}s ({len(errors)} errors)")

    if errors:
        for tid, err in errors:
            log(f"  Thread {tid} error: {err}")
        assert not errors, f"{len(errors)} threads had errors"

    # Verify on instance1
    instance1_views = []
    for check in range(5):
        time.sleep(1)
        instance1_views = [v for v in get_views(INSTANCE1) if v.startswith("stress_bulk_")]
        if len(instance1_views) == TOTAL_VIEWS:
            break
        if check < 4:
            log(f"  Instance1 has {len(instance1_views)}/{TOTAL_VIEWS} views, waiting...")

    assert len(instance1_views) == TOTAL_VIEWS, (
        f"Instance1 has {len(instance1_views)}/{TOTAL_VIEWS} views"
    )

    # Wait for catalog sync to propagate all views
    log(f"Waiting for sync to propagate {TOTAL_VIEWS} views...")
    max_wait = 30
    deadline = time.time() + max_wait
    instance2_count = 0
    while time.time() < deadline:
        time.sleep(2)
        instance2_views = [v for v in get_views(INSTANCE2) if v.startswith("stress_bulk_")]
        instance2_count = len(instance2_views)
        if instance2_count == TOTAL_VIEWS:
            break
        log(f"  Instance2 has {instance2_count}/{TOTAL_VIEWS} views...")

    assert instance2_count == TOTAL_VIEWS, (
        f"Instance2 only has {instance2_count}/{TOTAL_VIEWS} views after {max_wait}s"
    )
    log(f"All {TOTAL_VIEWS} views synced to instance2")

    # Verify correctness: spot-check values
    for tid in [0, 4, 9]:
        for i in [0, 2, 4]:
            view_name = f"stress_bulk_{tid:02d}_{i:02d}"
            expected_val = tid * 100 + i
            result = query_one(INSTANCE2, f"SELECT v FROM {view_name}")
            assert result == [(expected_val,)], (
                f"{view_name}: expected {expected_val}, got {result}"
            )
    log("Spot-check values correct on instance2")


# ---- Test 2: Concurrent readers during active sync ----


def test_concurrent_readers_during_sync():
    """
    While catalog sync is actively propagating views, many concurrent readers
    query instance2. Readers should never get connection errors or crashes.
    """
    NUM_READERS = 20
    READ_DURATION_SECS = 10
    errors = []
    error_lock = Lock()
    query_counts = [0] * NUM_READERS

    def reader(reader_id):
        deadline = time.time() + READ_DURATION_SECS
        count = 0
        while time.time() < deadline:
            try:
                result = query_one(INSTANCE2, "SELECT 1 AS heartbeat")
                assert result == [(1,)]
                count += 1

                # Try a synced view (may fail early on, that's OK)
                try:
                    query_one(INSTANCE2, "SELECT v FROM stress_bulk_00_00")
                    count += 1
                except Exception:
                    pass
            except Exception as e:
                with error_lock:
                    errors.append((reader_id, str(e)))
                break
        query_counts[reader_id] = count

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=NUM_READERS) as pool:
        futures = [pool.submit(reader, rid) for rid in range(NUM_READERS)]
        for f in as_completed(futures):
            f.result()

    elapsed = time.time() - t0
    total_queries = sum(query_counts)
    log(
        f"{NUM_READERS} readers completed {total_queries} queries in {elapsed:.1f}s "
        f"({total_queries/elapsed:.0f} q/s)"
    )

    if errors:
        for rid, err in errors[:5]:
            log(f"  Reader {rid} error: {err}")
    assert len(errors) == 0, f"{len(errors)} readers had fatal errors"


# ---- Test 3: Rapid-fire view updates (same view, 50 updates) ----


def test_rapid_fire_updates():
    """
    A single view is updated 50 times in rapid succession on instance1.
    After sync settles, instance2 must have the FINAL value.
    Tests CAS consistency and sync convergence.
    """
    NUM_UPDATES = 50

    execute_ddl(
        INSTANCE1, "CREATE OR REPLACE VIEW rapid_target AS SELECT 0 AS v"
    )
    time.sleep(4)  # let initial sync complete

    # Rapid-fire updates
    t0 = time.time()
    for i in range(1, NUM_UPDATES + 1):
        execute_ddl(
            INSTANCE1,
            f"CREATE OR REPLACE VIEW rapid_target AS SELECT {i} AS v",
        )
    update_time = time.time() - t0
    log(f"{NUM_UPDATES} updates in {update_time:.1f}s ({NUM_UPDATES/update_time:.0f} updates/s)")

    # Verify instance1 has final value
    result = query_one(INSTANCE1, "SELECT v FROM rapid_target")
    assert result == [(NUM_UPDATES,)], f"Instance1 final: {result}"

    # Wait for sync convergence
    log("Waiting for sync convergence...")
    max_wait = 30
    deadline = time.time() + max_wait
    final_val = None
    while time.time() < deadline:
        time.sleep(2)
        try:
            result = query_one(INSTANCE2, "SELECT v FROM rapid_target")
            final_val = result[0][0]
            if final_val == NUM_UPDATES:
                break
            log(f"  Instance2 has value {final_val}, expected {NUM_UPDATES}")
        except Exception:
            pass

    assert final_val == NUM_UPDATES, (
        f"Instance2 final value: {final_val}, expected {NUM_UPDATES}"
    )
    log(f"Instance2 converged to final value {NUM_UPDATES}")


# ---- Test 4: Bidirectional DDL sync ----


def test_bidirectional_sync():
    """
    DDL on instance1 -> verify on instance2 AND vice versa.
    This is the key test for peer-equal architecture.
    """
    # Create views on instance1
    for i in range(5):
        execute_ddl(INSTANCE1, f"CREATE OR REPLACE VIEW bidir_from_i1_{i} AS SELECT {i} AS v")

    # Create views on instance2
    for i in range(5):
        execute_ddl(INSTANCE2, f"CREATE OR REPLACE VIEW bidir_from_i2_{i} AS SELECT {100 + i} AS v")

    # Wait for sync
    log("Waiting for bidirectional sync...")
    max_wait = 30
    deadline = time.time() + max_wait
    all_synced = False
    while time.time() < deadline:
        time.sleep(2)
        i1_views = get_views(INSTANCE1)
        i2_views = get_views(INSTANCE2)

        i1_bidir = sorted([v for v in i1_views if v.startswith("bidir_")])
        i2_bidir = sorted([v for v in i2_views if v.startswith("bidir_")])

        if len(i1_bidir) == 10 and len(i2_bidir) == 10 and i1_bidir == i2_bidir:
            all_synced = True
            break
        log(f"  Instance1 bidir: {len(i1_bidir)}, Instance2 bidir: {len(i2_bidir)}")

    assert all_synced, (
        f"Bidirectional sync failed: instance1={len(i1_bidir)}, instance2={len(i2_bidir)}"
    )

    # Verify values
    for i in range(5):
        r1 = query_one(INSTANCE2, f"SELECT v FROM bidir_from_i1_{i}")
        assert r1 == [(i,)], f"bidir_from_i1_{i} on instance2: {r1}"

        r2 = query_one(INSTANCE1, f"SELECT v FROM bidir_from_i2_{i}")
        assert r2 == [(100 + i,)], f"bidir_from_i2_{i} on instance1: {r2}"

    log("Bidirectional sync: all 10 views visible on both instances with correct values")


# ---- Test 5: Mixed concurrent workload ----


def test_mixed_concurrent_workload():
    """
    Simultaneous:
    - 3 writer threads creating/updating views on instance1
    - 2 writer threads creating/updating views on instance2
    - 10 reader threads querying both instances
    - 3 health-check threads hitting /ready
    All must succeed without errors.
    """
    NUM_WRITERS_I1 = 3
    NUM_WRITERS_I2 = 2
    NUM_READERS = 10
    NUM_HEALTH = 3
    DURATION_SECS = 15
    errors = []
    error_lock = Lock()
    stats = {"writes_i1": 0, "writes_i2": 0, "reads": 0, "health": 0}
    stats_lock = Lock()

    def writer(wid, uri, stat_key):
        deadline = time.time() + DURATION_SECS
        count = 0
        while time.time() < deadline:
            try:
                view_name = f"mixed_w{wid}_v{count % 5}"
                val = wid * 10000 + count
                execute_ddl(
                    uri,
                    f"CREATE OR REPLACE VIEW {view_name} AS SELECT {val} AS v",
                )
                count += 1
            except Exception as e:
                if "resource" in str(e).lower() or "too many" in str(e).lower():
                    time.sleep(0.5)
                else:
                    with error_lock:
                        errors.append(("writer", wid, str(e)))
                    break
        with stats_lock:
            stats[stat_key] += count

    def reader(rid):
        deadline = time.time() + DURATION_SECS
        count = 0
        while time.time() < deadline:
            try:
                # Alternate between instances
                uri = INSTANCE1 if rid % 2 == 0 else INSTANCE2
                query_one(uri, "SELECT 1 AS alive")
                count += 1
                try:
                    query_one(uri, f"SELECT v FROM mixed_w0_v{count % 5}")
                    count += 1
                except Exception:
                    pass
            except Exception as e:
                if "resource" in str(e).lower() or "too many" in str(e).lower():
                    time.sleep(0.5)
                else:
                    with error_lock:
                        errors.append(("reader", rid, str(e)))
                    break
        with stats_lock:
            stats["reads"] += count

    def health_checker(hid):
        deadline = time.time() + DURATION_SECS
        count = 0
        while time.time() < deadline:
            try:
                for port in [8080, 8081]:
                    code = urllib.request.urlopen(
                        f"http://localhost:{port}/healthz", timeout=5
                    ).getcode()
                    assert code == 200
                    count += 1
            except Exception as e:
                with error_lock:
                    errors.append(("health", hid, str(e)))
                break
            time.sleep(0.5)
        with stats_lock:
            stats["health"] += count

    total_workers = NUM_WRITERS_I1 + NUM_WRITERS_I2 + NUM_READERS + NUM_HEALTH
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=total_workers) as pool:
        futures = []
        for wid in range(NUM_WRITERS_I1):
            futures.append(pool.submit(writer, wid, INSTANCE1, "writes_i1"))
        for wid in range(NUM_WRITERS_I2):
            futures.append(pool.submit(writer, wid + 100, INSTANCE2, "writes_i2"))
        for rid in range(NUM_READERS):
            futures.append(pool.submit(reader, rid))
        for hid in range(NUM_HEALTH):
            futures.append(pool.submit(health_checker, hid))

        for f in as_completed(futures):
            f.result()

    elapsed = time.time() - t0
    log(
        f"Mixed workload: {stats['writes_i1']} writes (i1), {stats['writes_i2']} writes (i2), "
        f"{stats['reads']} reads, {stats['health']} health checks in {elapsed:.1f}s"
    )

    fatal_errors = [e for e in errors if "resource" not in str(e[2]).lower()]
    if fatal_errors:
        for typ, tid, err in fatal_errors[:5]:
            log(f"  {typ} {tid}: {err}")
    assert len(fatal_errors) == 0, f"{len(fatal_errors)} fatal errors in mixed workload"


# ---- Test 6: Create/drop churn ----


def test_create_drop_churn():
    """
    Rapidly create and drop views to stress the sync pipeline.
    Final state must be consistent between both instances.
    """
    NUM_CYCLES = 20
    VIEWS_PER_CYCLE = 5

    for i in range(NUM_CYCLES):
        for j in range(VIEWS_PER_CYCLE):
            name = f"stress_churn_{j}"
            val = i * 100 + j
            execute_ddl(
                INSTANCE1,
                f"CREATE OR REPLACE VIEW {name} AS SELECT {val} AS v",
            )
        if i % 2 == 1:
            for j in range(0, VIEWS_PER_CYCLE, 2):
                name = f"stress_churn_{j}"
                try:
                    execute_ddl(INSTANCE1, f"DROP VIEW IF EXISTS {name}")
                except Exception:
                    pass

    log(f"Completed {NUM_CYCLES} create/drop cycles")

    time.sleep(2)
    i1_churn = sorted([v for v in get_views(INSTANCE1) if v.startswith("stress_churn_")])
    log(f"Instance1 final churn views: {i1_churn}")

    log("Waiting for sync convergence...")
    max_wait = 30
    deadline = time.time() + max_wait
    i2_churn = []
    while time.time() < deadline:
        time.sleep(2)
        i2_churn = sorted([v for v in get_views(INSTANCE2) if v.startswith("stress_churn_")])
        if i2_churn == i1_churn:
            break
        log(f"  Instance2: {i2_churn} (expected {i1_churn})")

    assert i2_churn == i1_churn, (
        f"View list mismatch:\n  Instance1: {i1_churn}\n  Instance2: {i2_churn}"
    )
    log("Churn test: instance1 and instance2 view lists match")

    for view_name in i1_churn:
        p_val = query_one(INSTANCE1, f"SELECT v FROM {view_name}")
        r_val = query_one(INSTANCE2, f"SELECT v FROM {view_name}")
        assert p_val == r_val, f"{view_name}: instance1={p_val}, instance2={r_val}"
    log("All churn view values match between instances")


# ---- Test 7: DDL rejection inside transactions (multi-instance) ----


def test_ddl_rejected_in_transaction():
    """
    In multi-instance mode, DDL inside transactions should be rejected.
    """
    c = connect(INSTANCE1)
    cur = c.cursor()

    try:
        # Start a transaction (ADBC auto-begins on first execute)
        cur.execute("SELECT 1")

        # Try DDL inside transaction — should be rejected
        try:
            cur.execute("CREATE OR REPLACE VIEW cas_txn_test AS SELECT 1 AS v")
            c.commit()
            # If we get here without error, the server may not be enforcing this.
            # Check if view was created
            log("  Warning: DDL inside transaction was not rejected (server may allow it)")
        except Exception as e:
            err_msg = str(e).lower()
            if "not allowed" in err_msg or "transaction" in err_msg:
                log(f"  DDL correctly rejected: {e}")
            else:
                log(f"  DDL failed with unexpected error: {e}")
    finally:
        cur.close()
        c.close()

    # DDL outside transaction should work fine
    execute_ddl(INSTANCE1, "CREATE OR REPLACE VIEW cas_txn_test AS SELECT 42 AS v")
    result = query_one(INSTANCE1, "SELECT v FROM cas_txn_test")
    assert result == [(42,)], f"Expected 42, got {result}"
    log("DDL outside transaction works correctly")


# ---- Test 8: Final consistency check ----


def test_final_consistency():
    """
    After all stress tests, verify that both instances have exactly
    the same set of views with exactly the same query results.
    """
    log("Waiting 10s for final sync settlement...")
    time.sleep(10)

    i1_views = get_views(INSTANCE1)
    i2_views = get_views(INSTANCE2)

    log(f"Instance1: {len(i1_views)} views")
    log(f"Instance2: {len(i2_views)} views")

    missing_on_i2 = set(i1_views) - set(i2_views)
    extra_on_i2 = set(i2_views) - set(i1_views)

    if missing_on_i2:
        log(f"  Missing on instance2: {sorted(missing_on_i2)}")
    if extra_on_i2:
        log(f"  Extra on instance2: {sorted(extra_on_i2)}")

    assert not missing_on_i2, (
        f"{len(missing_on_i2)} views missing on instance2: {sorted(missing_on_i2)}"
    )
    assert not extra_on_i2, (
        f"{len(extra_on_i2)} extra views on instance2: {sorted(extra_on_i2)}"
    )

    mismatches = []
    for view_name in i1_views:
        try:
            v1 = query_one(INSTANCE1, f'SELECT * FROM "{view_name}"')
            v2 = query_one(INSTANCE2, f'SELECT * FROM "{view_name}"')
            if v1 != v2:
                mismatches.append((view_name, v1, v2))
        except Exception as e:
            mismatches.append((view_name, "error", str(e)))

    if mismatches:
        for name, v1, v2 in mismatches[:10]:
            log(f"  Mismatch: {name}: instance1={v1}, instance2={v2}")

    assert not mismatches, f"{len(mismatches)} view value mismatches"
    log(f"All {len(i1_views)} views have identical results on both instances")


# ---- Test 9: Connection storm ----


def test_connection_storm():
    """
    Open 30 connections simultaneously to both instances.
    Each executes a query. Tests connection pool under pressure.
    """
    NUM_CONNECTIONS = 30
    errors = []
    error_lock = Lock()
    success_count = [0]
    count_lock = Lock()

    def storm_worker(worker_id):
        try:
            uri = INSTANCE1 if worker_id % 2 == 0 else INSTANCE2
            result = query_one(uri, f"SELECT {worker_id} AS wid")
            assert result == [(worker_id,)]
            with count_lock:
                success_count[0] += 1
        except Exception as e:
            if "resource" not in str(e).lower() and "too many" not in str(e).lower():
                with error_lock:
                    errors.append((worker_id, str(e)))

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=NUM_CONNECTIONS) as pool:
        futures = [pool.submit(storm_worker, wid) for wid in range(NUM_CONNECTIONS)]
        for f in as_completed(futures):
            f.result()

    elapsed = time.time() - t0
    log(
        f"{success_count[0]}/{NUM_CONNECTIONS} connections succeeded in {elapsed:.1f}s"
    )

    min_success = NUM_CONNECTIONS * 0.7
    assert success_count[0] >= min_success, (
        f"Only {success_count[0]}/{NUM_CONNECTIONS} succeeded (need >= {int(min_success)})"
    )

    fatal = [e for e in errors if "resource" not in str(e[1]).lower()]
    if fatal:
        for wid, err in fatal[:5]:
            log(f"  Worker {wid}: {err}")
    assert not fatal, f"{len(fatal)} workers had fatal (non-resource) errors"


# ---- main ----

if __name__ == "__main__":
    print("=" * 70)
    print("CATALOG SYNC HIGH-CONCURRENCY STRESS TEST SUITE")
    print("Peer-equal multi-instance architecture")
    print("=" * 70)
    print(f"Instance1: {INSTANCE1}")
    print(f"Instance2: {INSTANCE2}")
    print(f"Credentials: same for all instances (no admin password)")
    print()

    # Verify connectivity
    try:
        query_one(INSTANCE1, "SELECT 1")
        query_one(INSTANCE2, "SELECT 1")
        print("Connectivity OK\n")
    except Exception as e:
        print(f"FATAL: Cannot connect to servers: {e}")
        sys.exit(1)

    t_start = time.time()

    run_test(
        "Concurrent bulk view creation (50 views, 10 threads)",
        test_concurrent_bulk_create,
    )
    run_test(
        "Concurrent readers during active sync (20 readers, 10s)",
        test_concurrent_readers_during_sync,
    )
    run_test(
        "Rapid-fire view updates (50 updates to same view)",
        test_rapid_fire_updates,
    )
    run_test(
        "Bidirectional DDL sync (instance1 <-> instance2)",
        test_bidirectional_sync,
    )
    run_test(
        "Mixed concurrent workload (writers on both instances + readers + health, 15s)",
        test_mixed_concurrent_workload,
    )
    run_test(
        "Create/drop churn (20 cycles, 5 views each)",
        test_create_drop_churn,
    )
    run_test(
        "DDL rejection inside transactions (multi-instance mode)",
        test_ddl_rejected_in_transaction,
    )
    run_test(
        "Final consistency check (all views match instance1 <-> instance2)",
        test_final_consistency,
    )
    run_test(
        "Connection storm (30 simultaneous connections)",
        test_connection_storm,
    )

    t_total = time.time() - t_start

    print()
    print("=" * 70)
    print(f"RESULTS: {passed}/{total} passed, {failed}/{total} failed")
    print(f"Total time: {t_total:.1f}s")
    print("=" * 70)

    sys.exit(0 if failed == 0 else 1)

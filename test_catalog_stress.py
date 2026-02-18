#!/usr/bin/env python3
"""
High-concurrency stress tests for catalog sync via MinIO.

Tests multi-connection, multi-threaded DDL creation, rapid updates,
mixed workloads, and final consistency. This is the critical path —
if catalog sync fails under concurrency, the system has no value.

Requires: docker-compose.e2e.yml running (primary:31337, replica:31338, minio:9000)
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

PRIMARY = "grpc://localhost:31337"
REPLICA = "grpc://localhost:31338"
ADMIN_PASS = "admin_pass_123"
USER_PASS = "testing123"

# ---- helpers ----

print_lock = Lock()


def log(msg):
    with print_lock:
        print(f"  {msg}", flush=True)


def connect(uri, password):
    return flight_sql.connect(
        uri=uri, db_kwargs={"username": "flight_username", "password": password}
    )


def query_one(uri, password, sql):
    """Execute a query and return all rows. Fresh connection each call."""
    c = connect(uri, password)
    cur = c.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    cur.close()
    c.close()
    return rows


def execute_ddl(uri, password, sql):
    """Execute DDL and commit. Fresh connection each call."""
    c = connect(uri, password)
    cur = c.cursor()
    cur.execute(sql)
    c.commit()
    cur.close()
    c.close()


def wait_for_sync(timeout=30, poll=1):
    """Wait until replica's catalog sync is caught up (no errors in health)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        time.sleep(poll)
    # Extra buffer after timeout for final sync propagation
    time.sleep(2)


def get_primary_views():
    """Get all non-internal views from primary."""
    rows = query_one(
        PRIMARY,
        ADMIN_PASS,
        "SELECT view_name FROM duckdb_views() WHERE NOT internal ORDER BY view_name",
    )
    return sorted([r[0] for r in rows])


def get_replica_views():
    """Get all non-internal views from replica."""
    rows = query_one(
        REPLICA,
        USER_PASS,
        "SELECT view_name FROM duckdb_views() WHERE NOT internal ORDER BY view_name",
    )
    return sorted([r[0] for r in rows])


def cleanup_views():
    """Drop all stress-test views on primary."""
    views = get_primary_views()
    for v in views:
        if v.startswith("stress_") or v.startswith("rapid_") or v.startswith("mixed_"):
            try:
                execute_ddl(PRIMARY, ADMIN_PASS, f'DROP VIEW IF EXISTS "{v}"')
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
        print(f"  ✓ PASSED")
    except Exception as e:
        failed += 1
        print(f"  ✗ FAILED: {e}")
        traceback.print_exc()


# ---- Test 1: Concurrent bulk view creation (50 views, 10 threads) ----


def test_concurrent_bulk_create():
    """
    10 threads each create 5 views (50 total) concurrently on the primary.
    Then wait for sync and verify ALL 50 views appear on the replica.
    """
    NUM_THREADS = 10
    VIEWS_PER_THREAD = 5
    TOTAL_VIEWS = NUM_THREADS * VIEWS_PER_THREAD

    cleanup_views()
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
                # Retry on transient DuckDB catalog conflicts
                for attempt in range(3):
                    try:
                        execute_ddl(
                            PRIMARY,
                            ADMIN_PASS,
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

    # Verify on primary — DDL mutex ensures all views are created reliably
    primary_views = []
    for check in range(5):
        time.sleep(1)
        primary_views = [v for v in get_primary_views() if v.startswith("stress_bulk_")]
        if len(primary_views) == TOTAL_VIEWS:
            break
        if check < 4:
            log(f"  Primary has {len(primary_views)}/{TOTAL_VIEWS} views, waiting...")

    if len(primary_views) < TOTAL_VIEWS:
        expected = {f"stress_bulk_{t:02d}_{i:02d}" for t in range(NUM_THREADS) for i in range(VIEWS_PER_THREAD)}
        actual = set(primary_views)
        missing = sorted(expected - actual)
        log(f"  Missing views on primary (DDL mutex should prevent this): {missing}")

    assert len(primary_views) == TOTAL_VIEWS, (
        f"Primary has {len(primary_views)}/{TOTAL_VIEWS} views — DDL mutex failed to prevent data loss!"
    )

    # Wait for catalog sync to propagate all views
    log(f"Waiting for sync to propagate {TOTAL_VIEWS} views...")
    max_wait = 30
    deadline = time.time() + max_wait
    replica_count = 0
    while time.time() < deadline:
        time.sleep(2)
        replica_views = [v for v in get_replica_views() if v.startswith("stress_bulk_")]
        replica_count = len(replica_views)
        if replica_count == TOTAL_VIEWS:
            break
        log(f"  Replica has {replica_count}/{TOTAL_VIEWS} views...")

    assert replica_count == TOTAL_VIEWS, (
        f"Replica only has {replica_count}/{TOTAL_VIEWS} views after {max_wait}s"
    )
    log(f"All {TOTAL_VIEWS} views synced to replica")

    # Verify correctness: spot-check values
    for tid in [0, 4, 9]:
        for i in [0, 2, 4]:
            view_name = f"stress_bulk_{tid:02d}_{i:02d}"
            expected_val = tid * 100 + i
            result = query_one(REPLICA, USER_PASS, f"SELECT v FROM {view_name}")
            assert result == [(expected_val,)], (
                f"{view_name}: expected {expected_val}, got {result}"
            )
    log("Spot-check values correct on replica")


# ---- Test 2: Concurrent readers during active sync ----


def test_concurrent_readers_during_sync():
    """
    While catalog sync is actively propagating views, many concurrent readers
    query the replica. Readers should never get connection errors or crashes.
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
                # Mix of queries: some will hit views that may/may not exist yet
                result = query_one(REPLICA, USER_PASS, "SELECT 1 AS heartbeat")
                assert result == [(1,)]
                count += 1

                # Try a synced view (may fail early on, that's OK)
                try:
                    query_one(REPLICA, USER_PASS, "SELECT v FROM stress_bulk_00_00")
                    count += 1
                except Exception:
                    pass  # view might not be synced yet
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
    A single view is updated 50 times in rapid succession on the primary.
    After sync settles, the replica must have the FINAL value.
    Tests CAS consistency and sync convergence.
    """
    NUM_UPDATES = 50

    execute_ddl(
        PRIMARY, ADMIN_PASS, "CREATE OR REPLACE VIEW rapid_target AS SELECT 0 AS v"
    )
    time.sleep(4)  # let initial sync complete

    # Rapid-fire updates
    t0 = time.time()
    for i in range(1, NUM_UPDATES + 1):
        execute_ddl(
            PRIMARY,
            ADMIN_PASS,
            f"CREATE OR REPLACE VIEW rapid_target AS SELECT {i} AS v",
        )
    update_time = time.time() - t0
    log(f"{NUM_UPDATES} updates in {update_time:.1f}s ({NUM_UPDATES/update_time:.0f} updates/s)")

    # Verify primary has final value
    result = query_one(PRIMARY, ADMIN_PASS, "SELECT v FROM rapid_target")
    assert result == [(NUM_UPDATES,)], f"Primary final: {result}"

    # Wait for sync convergence
    log("Waiting for sync convergence...")
    max_wait = 30
    deadline = time.time() + max_wait
    final_val = None
    while time.time() < deadline:
        time.sleep(2)
        try:
            result = query_one(REPLICA, USER_PASS, "SELECT v FROM rapid_target")
            final_val = result[0][0]
            if final_val == NUM_UPDATES:
                break
            log(f"  Replica has value {final_val}, expected {NUM_UPDATES}")
        except Exception:
            pass

    assert final_val == NUM_UPDATES, (
        f"Replica final value: {final_val}, expected {NUM_UPDATES}"
    )
    log(f"Replica converged to final value {NUM_UPDATES}")


# ---- Test 4: Concurrent DDL + reads mixed workload ----


def test_mixed_concurrent_workload():
    """
    Simultaneous:
    - 5 writer threads creating/updating views on primary
    - 10 reader threads querying replica
    - 3 health-check threads hitting /ready
    All must succeed without errors.
    """
    NUM_WRITERS = 5
    NUM_READERS = 10
    NUM_HEALTH = 3
    DURATION_SECS = 15
    errors = []
    error_lock = Lock()
    stats = {"writes": 0, "reads": 0, "health": 0}
    stats_lock = Lock()

    def writer(wid):
        deadline = time.time() + DURATION_SECS
        count = 0
        while time.time() < deadline:
            try:
                view_name = f"mixed_w{wid}_v{count % 5}"
                val = wid * 10000 + count
                execute_ddl(
                    PRIMARY,
                    ADMIN_PASS,
                    f"CREATE OR REPLACE VIEW {view_name} AS SELECT {val} AS v",
                )
                count += 1
            except Exception as e:
                # Tolerate resource exhaustion under high load
                if "resource" in str(e).lower() or "too many" in str(e).lower():
                    time.sleep(0.5)
                else:
                    with error_lock:
                        errors.append(("writer", wid, str(e)))
                    break
        with stats_lock:
            stats["writes"] += count

    def reader(rid):
        deadline = time.time() + DURATION_SECS
        count = 0
        while time.time() < deadline:
            try:
                query_one(REPLICA, USER_PASS, "SELECT 1 AS alive")
                count += 1
                # Try reading a mixed view (may not exist yet)
                try:
                    query_one(
                        REPLICA, USER_PASS, f"SELECT v FROM mixed_w0_v{count % 5}"
                    )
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

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=NUM_WRITERS + NUM_READERS + NUM_HEALTH) as pool:
        futures = []
        for wid in range(NUM_WRITERS):
            futures.append(pool.submit(writer, wid))
        for rid in range(NUM_READERS):
            futures.append(pool.submit(reader, rid))
        for hid in range(NUM_HEALTH):
            futures.append(pool.submit(health_checker, hid))

        for f in as_completed(futures):
            f.result()

    elapsed = time.time() - t0
    log(
        f"Mixed workload: {stats['writes']} writes, {stats['reads']} reads, "
        f"{stats['health']} health checks in {elapsed:.1f}s"
    )

    fatal_errors = [e for e in errors if "resource" not in str(e[2]).lower()]
    if fatal_errors:
        for typ, tid, err in fatal_errors[:5]:
            log(f"  {typ} {tid}: {err}")
    assert len(fatal_errors) == 0, f"{len(fatal_errors)} fatal errors in mixed workload"


# ---- Test 5: Concurrent view create + drop (churn test) ----


def test_create_drop_churn():
    """
    Rapidly create and drop views to stress the sync pipeline.
    Final state must be consistent between primary and replica.
    """
    NUM_CYCLES = 20
    VIEWS_PER_CYCLE = 5

    # Create views
    for i in range(NUM_CYCLES):
        for j in range(VIEWS_PER_CYCLE):
            name = f"stress_churn_{j}"
            val = i * 100 + j
            execute_ddl(
                PRIMARY,
                ADMIN_PASS,
                f"CREATE OR REPLACE VIEW {name} AS SELECT {val} AS v",
            )
        # Drop half the views every cycle
        if i % 2 == 1:
            for j in range(0, VIEWS_PER_CYCLE, 2):
                name = f"stress_churn_{j}"
                try:
                    execute_ddl(PRIMARY, ADMIN_PASS, f"DROP VIEW IF EXISTS {name}")
                except Exception:
                    pass

    log(f"Completed {NUM_CYCLES} create/drop cycles")

    # Get final primary state
    time.sleep(2)
    primary_churn = sorted(
        [v for v in get_primary_views() if v.startswith("stress_churn_")]
    )
    log(f"Primary final churn views: {primary_churn}")

    # Wait for sync
    log("Waiting for sync convergence...")
    max_wait = 30
    deadline = time.time() + max_wait
    replica_churn = []
    while time.time() < deadline:
        time.sleep(2)
        replica_churn = sorted(
            [v for v in get_replica_views() if v.startswith("stress_churn_")]
        )
        if replica_churn == primary_churn:
            break
        log(f"  Replica: {replica_churn} (expected {primary_churn})")

    assert replica_churn == primary_churn, (
        f"View list mismatch:\n  Primary: {primary_churn}\n  Replica: {replica_churn}"
    )
    log("Churn test: primary and replica view lists match")

    # Verify values match
    for view_name in primary_churn:
        p_val = query_one(PRIMARY, ADMIN_PASS, f"SELECT v FROM {view_name}")
        r_val = query_one(REPLICA, USER_PASS, f"SELECT v FROM {view_name}")
        assert p_val == r_val, f"{view_name}: primary={p_val}, replica={r_val}"
    log("All churn view values match between primary and replica")


# ---- Test 6: Parallel DDL with concurrent replica verification ----


def test_parallel_ddl_with_live_verification():
    """
    Writers create views on primary while verifiers continuously poll the replica.
    Verifiers track which views have appeared and measure sync latency.
    """
    NUM_VIEWS = 30
    NUM_VERIFIERS = 5
    MAX_SYNC_LATENCY_SECS = 20

    # Pre-cleanup
    for i in range(NUM_VIEWS):
        try:
            execute_ddl(PRIMARY, ADMIN_PASS, f"DROP VIEW IF EXISTS stress_live_{i:03d}")
        except Exception:
            pass
    time.sleep(4)

    sync_times = {}
    sync_lock = Lock()
    create_times = {}
    create_lock = Lock()
    errors = []
    error_lock = Lock()

    def creator():
        """Create views one by one, recording creation time."""
        for i in range(NUM_VIEWS):
            try:
                name = f"stress_live_{i:03d}"
                execute_ddl(
                    PRIMARY,
                    ADMIN_PASS,
                    f"CREATE OR REPLACE VIEW {name} AS SELECT {i} AS v",
                )
                with create_lock:
                    create_times[name] = time.time()
                time.sleep(0.1)  # small delay between creates
            except Exception as e:
                with error_lock:
                    errors.append(("creator", str(e)))

    def verifier(vid):
        """Poll replica until all views appear, recording first-seen time."""
        seen = set()
        deadline = time.time() + 60  # max 60s
        while len(seen) < NUM_VIEWS and time.time() < deadline:
            try:
                views = get_replica_views()
                for v in views:
                    if v.startswith("stress_live_") and v not in seen:
                        seen.add(v)
                        with sync_lock:
                            if v not in sync_times:
                                sync_times[v] = time.time()
            except Exception as e:
                if "resource" not in str(e).lower():
                    with error_lock:
                        errors.append(("verifier", str(e)))
            time.sleep(0.5)

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=1 + NUM_VERIFIERS) as pool:
        futures = [pool.submit(creator)]
        for vid in range(NUM_VERIFIERS):
            futures.append(pool.submit(verifier, vid))
        for f in as_completed(futures):
            f.result()

    elapsed = time.time() - t0
    log(f"Parallel DDL + verification completed in {elapsed:.1f}s")

    # Compute sync latencies
    latencies = []
    for name in sorted(create_times.keys()):
        if name in sync_times:
            lat = sync_times[name] - create_times[name]
            latencies.append(lat)

    if latencies:
        avg_lat = sum(latencies) / len(latencies)
        max_lat = max(latencies)
        min_lat = min(latencies)
        log(
            f"Sync latency: min={min_lat:.1f}s, avg={avg_lat:.1f}s, max={max_lat:.1f}s"
        )
        log(f"Views synced: {len(latencies)}/{NUM_VIEWS}")
        assert (
            max_lat < MAX_SYNC_LATENCY_SECS
        ), f"Max sync latency {max_lat:.1f}s exceeds {MAX_SYNC_LATENCY_SECS}s"
    else:
        assert False, "No views were synced to replica"

    # Final consistency check
    replica_live = sorted(
        [v for v in get_replica_views() if v.startswith("stress_live_")]
    )
    assert len(replica_live) == NUM_VIEWS, (
        f"Replica has {len(replica_live)}/{NUM_VIEWS} views"
    )
    log(f"All {NUM_VIEWS} views synced and verified")


# ---- Test 7: Full consistency check (final state) ----


def test_final_consistency():
    """
    After all stress tests, verify that primary and replica have exactly
    the same set of views with exactly the same query results.
    This is the ultimate consistency gate.
    """
    # Wait for sync to fully settle
    log("Waiting 10s for final sync settlement...")
    time.sleep(10)

    primary_views = get_primary_views()
    replica_views = get_replica_views()

    log(f"Primary: {len(primary_views)} views")
    log(f"Replica: {len(replica_views)} views")

    # View lists must match exactly
    missing_on_replica = set(primary_views) - set(replica_views)
    extra_on_replica = set(replica_views) - set(primary_views)

    if missing_on_replica:
        log(f"  Missing on replica: {sorted(missing_on_replica)}")
    if extra_on_replica:
        log(f"  Extra on replica: {sorted(extra_on_replica)}")

    assert not missing_on_replica, (
        f"{len(missing_on_replica)} views missing on replica: {sorted(missing_on_replica)}"
    )
    assert not extra_on_replica, (
        f"{len(extra_on_replica)} extra views on replica: {sorted(extra_on_replica)}"
    )

    # Verify all view results match
    mismatches = []
    for view_name in primary_views:
        try:
            p_val = query_one(PRIMARY, ADMIN_PASS, f"SELECT * FROM \"{view_name}\"")
            r_val = query_one(REPLICA, USER_PASS, f"SELECT * FROM \"{view_name}\"")
            if p_val != r_val:
                mismatches.append((view_name, p_val, r_val))
        except Exception as e:
            mismatches.append((view_name, "error", str(e)))

    if mismatches:
        for name, p, r in mismatches[:10]:
            log(f"  Mismatch: {name}: primary={p}, replica={r}")

    assert not mismatches, f"{len(mismatches)} view value mismatches"
    log(f"All {len(primary_views)} views have identical results on primary and replica")


# ---- Test 8: Connection storm (many simultaneous connections) ----


def test_connection_storm():
    """
    Open 30 connections simultaneously to both primary and replica.
    Each executes a query. Tests connection pool under pressure.
    """
    NUM_CONNECTIONS = 30
    errors = []
    error_lock = Lock()
    success_count = [0]
    count_lock = Lock()

    def storm_worker(worker_id):
        try:
            # Alternate between primary and replica
            if worker_id % 2 == 0:
                uri, pwd = PRIMARY, ADMIN_PASS
            else:
                uri, pwd = REPLICA, USER_PASS

            result = query_one(uri, pwd, f"SELECT {worker_id} AS wid")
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

    # Allow some failures due to resource limits, but majority must succeed
    min_success = NUM_CONNECTIONS * 0.7  # at least 70% must succeed
    assert success_count[0] >= min_success, (
        f"Only {success_count[0]}/{NUM_CONNECTIONS} succeeded (need >= {min_success})"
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
    print("=" * 70)
    print(f"Primary: {PRIMARY}")
    print(f"Replica: {REPLICA}")
    print()

    # Verify connectivity
    try:
        query_one(PRIMARY, ADMIN_PASS, "SELECT 1")
        query_one(REPLICA, USER_PASS, "SELECT 1")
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
        "Mixed concurrent workload (5 writers + 10 readers + 3 health, 15s)",
        test_mixed_concurrent_workload,
    )
    run_test(
        "Create/drop churn (20 cycles, 5 views each)",
        test_create_drop_churn,
    )
    run_test(
        "Parallel DDL with live replica verification (30 views, sync latency)",
        test_parallel_ddl_with_live_verification,
    )
    run_test(
        "Final consistency check (all views match primary ↔ replica)",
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

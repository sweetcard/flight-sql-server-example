#!/usr/bin/env python3
"""
High-concurrency stress tests for catalog sync via MinIO.

Uses docker compose --scale for K8s-like peer-equal deployment.
Instances are discovered dynamically via `docker compose ps`.

Architecture: All instances are peer-equal. DDL goes through CAS three-phase
commit against S3 from any instance. No admin password needed.

Requires: docker compose -f docker-compose.e2e.yml up -d [--scale flight=N]
"""
import json
import os
import random
import subprocess
import sys
import time
import traceback
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock, Barrier

import adbc_driver_flightsql.dbapi as flight_sql

# ---- Dynamic instance discovery ----

COMPOSE_FILE = os.environ.get("COMPOSE_FILE", "docker-compose.e2e.yml")
PASSWORD = "testing123"


def discover_instances(compose_file=COMPOSE_FILE):
    """
    Discover flight instances via `docker compose ps --format json`.
    Returns (grpc_uris, health_ports) sorted by container name for deterministic ordering.
    """
    result = subprocess.run(
        ["docker", "compose", "-f", compose_file, "ps", "--format", "json", "flight"],
        capture_output=True, text=True, check=True,
    )

    # Handle both JSON array and newline-delimited JSON formats
    raw = result.stdout.strip()
    try:
        containers = json.loads(raw)
        if not isinstance(containers, list):
            containers = [containers]
    except json.JSONDecodeError:
        containers = [json.loads(line) for line in raw.split("\n") if line.strip()]

    entries = []
    for c in containers:
        if c.get("State") != "running":
            continue
        grpc_port = None
        health_port = None
        for pub in c.get("Publishers", []):
            if pub["TargetPort"] == 31337 and pub.get("PublishedPort"):
                grpc_port = pub["PublishedPort"]
            elif pub["TargetPort"] == 8080 and pub.get("PublishedPort"):
                health_port = pub["PublishedPort"]
        if grpc_port:
            entries.append((c.get("Name", ""), grpc_port, health_port))

    # Sort by container name for deterministic ordering
    entries.sort(key=lambda e: e[0])

    instances = [f"grpc://localhost:{e[1]}" for e in entries]
    health_ports = [e[2] for e in entries if e[2] is not None]

    if not instances:
        raise RuntimeError(
            f"No running flight containers found. "
            f"Run: docker compose -f {compose_file} up -d"
        )

    return instances, health_ports


# Discover instances at import time
INSTANCES, HEALTH_PORTS = discover_instances()
NUM_INSTANCES = len(INSTANCES)

# ---- Helpers ----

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


def random_instance():
    """Pick a random instance URI."""
    return random.choice(INSTANCES)


def cleanup_views(uri=None):
    """Drop all stress-test views on an instance."""
    target = uri or INSTANCES[0]
    views = get_views(target)
    prefixes = ("stress_", "rapid_", "mixed_", "bidir_", "cas_", "nway_", "sust_", "storm_")
    for v in views:
        if any(v.startswith(p) for p in prefixes):
            try:
                execute_ddl(target, f'DROP VIEW IF EXISTS "{v}"')
            except Exception:
                pass


def wait_all_synced(expected_views, prefix_filter=None, timeout=60):
    """Wait until all instances have the expected view set."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        time.sleep(2)
        all_match = True
        for idx, uri in enumerate(INSTANCES):
            views = get_views(uri)
            if prefix_filter:
                views = [v for v in views if v.startswith(prefix_filter)]
            if sorted(views) != sorted(expected_views):
                all_match = False
                break
        if all_match:
            return True
    return False


# ---- Test framework ----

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


# ==================================================================
# Test 1: Concurrent bulk view creation (scaled by instance count)
# ==================================================================

def test_concurrent_bulk_create():
    """
    4 threads per instance, each creating 10 views.
    Then wait for sync and verify all views appear on ALL instances.
    """
    THREADS_PER_INSTANCE = 4
    VIEWS_PER_THREAD = 10
    NUM_THREADS = THREADS_PER_INSTANCE * NUM_INSTANCES
    TOTAL_VIEWS = NUM_THREADS * VIEWS_PER_THREAD

    cleanup_views()
    time.sleep(5)  # let cleanup sync

    barrier = Barrier(NUM_THREADS)
    errors = []
    error_lock = Lock()

    def worker(thread_id):
        try:
            barrier.wait(timeout=15)
            target = INSTANCES[thread_id % NUM_INSTANCES]
            for i in range(VIEWS_PER_THREAD):
                view_name = f"stress_bulk_{thread_id:02d}_{i:02d}"
                val = thread_id * 1000 + i
                for attempt in range(5):
                    try:
                        execute_ddl(
                            target,
                            f"CREATE OR REPLACE VIEW {view_name} AS SELECT {val} AS v",
                        )
                        break
                    except Exception as e:
                        if attempt < 4:
                            time.sleep(0.2 * (attempt + 1))
                        else:
                            raise
            log(f"Thread {thread_id} → replica {thread_id % NUM_INSTANCES}: created {VIEWS_PER_THREAD} views")
        except Exception as e:
            with error_lock:
                errors.append((thread_id, str(e)))

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=NUM_THREADS) as pool:
        futures = [pool.submit(worker, tid) for tid in range(NUM_THREADS)]
        for f in as_completed(futures):
            f.result()

    create_time = time.time() - t0
    log(f"All {TOTAL_VIEWS} views created in {create_time:.1f}s ({len(errors)} errors)")

    if errors:
        for tid, err in errors[:5]:
            log(f"  Thread {tid} error: {err}")
        assert not errors, f"{len(errors)} threads had errors"

    # Wait for all instances to sync
    log(f"Waiting for all {NUM_INSTANCES} replicas to sync {TOTAL_VIEWS} views...")
    deadline = time.time() + 90
    while time.time() < deadline:
        time.sleep(3)
        counts = []
        for uri in INSTANCES:
            views = [v for v in get_views(uri) if v.startswith("stress_bulk_")]
            counts.append(len(views))
        if all(c == TOTAL_VIEWS for c in counts):
            break
        log(f"  View counts: {counts} (need {TOTAL_VIEWS} on each)")

    # Verify all instances
    for idx, uri in enumerate(INSTANCES):
        views = [v for v in get_views(uri) if v.startswith("stress_bulk_")]
        assert len(views) == TOTAL_VIEWS, (
            f"Replica {idx} has {len(views)}/{TOTAL_VIEWS} views"
        )
    log(f"All {TOTAL_VIEWS} views synced to all {NUM_INSTANCES} replicas")

    # Spot-check values on random instances
    spot_threads = [0, NUM_THREADS // 4, NUM_THREADS // 2, NUM_THREADS - 1]
    for tid in spot_threads:
        for i in [0, 5, 9]:
            view_name = f"stress_bulk_{tid:02d}_{i:02d}"
            expected_val = tid * 1000 + i
            target = random_instance()
            result = query_one(target, f"SELECT v FROM {view_name}")
            assert result == [(expected_val,)], (
                f"{view_name}: expected {expected_val}, got {result}"
            )
    log("Spot-check values correct across replicas")


# ==================================================================
# Test 2: Concurrent readers during active sync (scaled)
# ==================================================================

def test_concurrent_readers_during_sync():
    """
    10 readers per instance query for 30 seconds.
    Readers should never get connection errors or crashes.
    """
    NUM_READERS = 10 * NUM_INSTANCES
    READ_DURATION_SECS = 30
    errors = []
    error_lock = Lock()
    query_counts = [0] * NUM_READERS

    def reader(reader_id):
        deadline = time.time() + READ_DURATION_SECS
        count = 0
        while time.time() < deadline:
            try:
                uri = INSTANCES[reader_id % NUM_INSTANCES]
                result = query_one(uri, "SELECT 1 AS heartbeat")
                assert result == [(1,)]
                count += 1

                try:
                    query_one(uri, "SELECT v FROM stress_bulk_00_00")
                    count += 1
                except Exception:
                    pass
            except Exception as e:
                if "resource" not in str(e).lower() and "too many" not in str(e).lower():
                    with error_lock:
                        errors.append((reader_id, str(e)))
                    break
                time.sleep(0.3)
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

    fatal = [e for e in errors if "resource" not in str(e[1]).lower()]
    if fatal:
        for rid, err in fatal[:5]:
            log(f"  Reader {rid} error: {err}")
    assert len(fatal) == 0, f"{len(fatal)} readers had fatal errors"


# ==================================================================
# Test 3: Rapid-fire view updates (scaled by instance count)
# ==================================================================

def test_rapid_fire_updates():
    """
    A single view is updated N times in rapid succession, round-robin
    across all instances. Tests CAS consistency and sync convergence.
    """
    NUM_UPDATES = 40 * NUM_INSTANCES  # scale with replicas

    execute_ddl(INSTANCES[0], "CREATE OR REPLACE VIEW rapid_target AS SELECT 0 AS v")
    time.sleep(5)

    t0 = time.time()
    for i in range(1, NUM_UPDATES + 1):
        target = INSTANCES[i % NUM_INSTANCES]
        execute_ddl(
            target,
            f"CREATE OR REPLACE VIEW rapid_target AS SELECT {i} AS v",
        )
    update_time = time.time() - t0
    log(f"{NUM_UPDATES} updates in {update_time:.1f}s ({NUM_UPDATES/update_time:.0f} updates/s)")

    # Wait for all instances to converge
    log("Waiting for convergence on all replicas...")
    max_wait = 60
    deadline = time.time() + max_wait
    converged = False
    while time.time() < deadline:
        time.sleep(2)
        values = []
        for uri in INSTANCES:
            try:
                result = query_one(uri, "SELECT v FROM rapid_target")
                values.append(result[0][0])
            except Exception:
                values.append(None)
        if all(v == NUM_UPDATES for v in values):
            converged = True
            break
        log(f"  Values across replicas: {values}")

    assert converged, f"Not all replicas converged to {NUM_UPDATES}"
    log(f"All {NUM_INSTANCES} replicas converged to final value {NUM_UPDATES}")


# ==================================================================
# Test 4: N-way DDL sync (all instances create views)
# ==================================================================

def test_nway_sync():
    """
    Each instance creates 5 views. After sync, all views
    must be visible on ALL instances with correct values.
    """
    VIEWS_PER_INSTANCE = 5
    TOTAL_VIEWS = NUM_INSTANCES * VIEWS_PER_INSTANCE

    for inst_idx, uri in enumerate(INSTANCES):
        for i in range(VIEWS_PER_INSTANCE):
            val = (inst_idx + 1) * 100 + i
            execute_ddl(uri, f"CREATE OR REPLACE VIEW nway_i{inst_idx}_{i} AS SELECT {val} AS v")

    log(f"Waiting for N-way sync of {TOTAL_VIEWS} views across {NUM_INSTANCES} replicas...")
    deadline = time.time() + 90
    all_synced = False
    while time.time() < deadline:
        time.sleep(3)
        counts = []
        for uri in INSTANCES:
            views = [v for v in get_views(uri) if v.startswith("nway_")]
            counts.append(len(views))
        if all(c == TOTAL_VIEWS for c in counts):
            all_synced = True
            break
        log(f"  View counts: {counts} (need {TOTAL_VIEWS})")

    assert all_synced, f"N-way sync failed: view counts = {counts}"

    # Verify values — check each view on a different replica
    for inst_idx in range(NUM_INSTANCES):
        for i in range(VIEWS_PER_INSTANCE):
            expected = (inst_idx + 1) * 100 + i
            check_uri = INSTANCES[(inst_idx + 2) % NUM_INSTANCES]
            result = query_one(check_uri, f"SELECT v FROM nway_i{inst_idx}_{i}")
            assert result == [(expected,)], (
                f"nway_i{inst_idx}_{i}: expected {expected}, got {result}"
            )

    log(f"N-way sync: all {TOTAL_VIEWS} views correct on all {NUM_INSTANCES} replicas")


# ==================================================================
# Test 5: Mixed concurrent workload (60s, heavy)
# ==================================================================

def test_mixed_concurrent_workload():
    """
    Simultaneous for 60 seconds:
    - 5 writer threads per instance, each creating/updating views
    - 6 reader threads per instance
    - 1 health-check thread per instance
    All must succeed without fatal errors.
    """
    NUM_WRITERS_PER_INSTANCE = 5
    NUM_READERS_PER_INSTANCE = 6
    NUM_WRITERS = NUM_WRITERS_PER_INSTANCE * NUM_INSTANCES
    NUM_READERS = NUM_READERS_PER_INSTANCE * NUM_INSTANCES
    NUM_HEALTH = NUM_INSTANCES
    DURATION_SECS = 60
    errors = []
    error_lock = Lock()
    stats = {"writes": [0] * NUM_INSTANCES, "reads": 0, "health": 0}
    stats_lock = Lock()

    def writer(wid, inst_idx):
        uri = INSTANCES[inst_idx]
        deadline = time.time() + DURATION_SECS
        count = 0
        while time.time() < deadline:
            try:
                view_name = f"mixed_i{inst_idx}_w{wid}_v{count % 5}"
                val = inst_idx * 100000 + wid * 10000 + count
                execute_ddl(
                    uri,
                    f"CREATE OR REPLACE VIEW {view_name} AS SELECT {val} AS v",
                )
                count += 1
            except Exception as e:
                err_str = str(e).lower()
                if "resource" in err_str or "too many" in err_str or "conflict" in err_str:
                    time.sleep(0.5)
                else:
                    with error_lock:
                        errors.append(("writer", f"r{inst_idx}_w{wid}", str(e)))
                    break
        with stats_lock:
            stats["writes"][inst_idx] += count

    def reader(rid):
        deadline = time.time() + DURATION_SECS
        count = 0
        while time.time() < deadline:
            try:
                uri = INSTANCES[rid % NUM_INSTANCES]
                query_one(uri, "SELECT 1 AS alive")
                count += 1
                try:
                    query_one(uri, f"SELECT v FROM mixed_i0_w0_v{count % 5}")
                    count += 1
                except Exception:
                    pass
            except Exception as e:
                err_str = str(e).lower()
                if "resource" in err_str or "too many" in err_str:
                    time.sleep(0.3)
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
                port = HEALTH_PORTS[hid % len(HEALTH_PORTS)]
                code = urllib.request.urlopen(
                    f"http://localhost:{port}/healthz", timeout=5
                ).getcode()
                assert code == 200
                count += 1
            except Exception as e:
                err_str = str(e).lower()
                if "timed out" not in err_str and "connection refused" not in err_str:
                    with error_lock:
                        errors.append(("health", hid, str(e)))
                    break
            time.sleep(0.5)
        with stats_lock:
            stats["health"] += count

    total_workers = NUM_WRITERS + NUM_READERS + NUM_HEALTH
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=total_workers) as pool:
        futures = []
        for inst_idx in range(NUM_INSTANCES):
            for wid in range(NUM_WRITERS_PER_INSTANCE):
                futures.append(pool.submit(writer, wid, inst_idx))
        for rid in range(NUM_READERS):
            futures.append(pool.submit(reader, rid))
        for hid in range(NUM_HEALTH):
            futures.append(pool.submit(health_checker, hid))

        for f in as_completed(futures):
            f.result()

    elapsed = time.time() - t0
    write_counts = ", ".join(f"r{i}={stats['writes'][i]}" for i in range(NUM_INSTANCES))
    log(
        f"Mixed workload: writes ({write_counts}), "
        f"{stats['reads']} reads, {stats['health']} health checks in {elapsed:.1f}s"
    )

    fatal_errors = [e for e in errors if "resource" not in str(e[-1]).lower() and "conflict" not in str(e[-1]).lower()]
    if fatal_errors:
        for parts in fatal_errors[:5]:
            log(f"  {parts[0]} {parts[1]}: {parts[-1]}")
    assert len(fatal_errors) == 0, f"{len(fatal_errors)} fatal errors in mixed workload"


# ==================================================================
# Test 6: Create/drop churn (scaled, across instances)
# ==================================================================

def test_create_drop_churn():
    """
    10 create/drop cycles per instance, alternating which replica performs DDL.
    Final state must be consistent across all instances.
    """
    NUM_CYCLES = 10 * NUM_INSTANCES
    VIEWS_PER_CYCLE = 5

    for i in range(NUM_CYCLES):
        target = INSTANCES[i % NUM_INSTANCES]
        for j in range(VIEWS_PER_CYCLE):
            name = f"stress_churn_{j}"
            val = i * 100 + j
            execute_ddl(
                target,
                f"CREATE OR REPLACE VIEW {name} AS SELECT {val} AS v",
            )
        if i % 2 == 1:
            for j in range(0, VIEWS_PER_CYCLE, 2):
                name = f"stress_churn_{j}"
                try:
                    execute_ddl(target, f"DROP VIEW IF EXISTS {name}")
                except Exception:
                    pass

    log(f"Completed {NUM_CYCLES} create/drop cycles across {NUM_INSTANCES} replicas")

    time.sleep(3)
    ref_churn = sorted([v for v in get_views(INSTANCES[0]) if v.startswith("stress_churn_")])
    log(f"Replica 0 final churn views: {ref_churn}")

    log("Waiting for sync convergence on all replicas...")
    deadline = time.time() + 60
    all_match = False
    while time.time() < deadline:
        time.sleep(3)
        match = True
        for idx in range(1, NUM_INSTANCES):
            churn = sorted([v for v in get_views(INSTANCES[idx]) if v.startswith("stress_churn_")])
            if churn != ref_churn:
                match = False
                break
        if match:
            all_match = True
            break

    assert all_match, "Churn view lists don't match across all replicas"
    log(f"Churn test: all {NUM_INSTANCES} replicas have matching view lists")

    for view_name in ref_churn:
        vals = []
        for uri in INSTANCES:
            vals.append(query_one(uri, f"SELECT v FROM {view_name}"))
        assert all(v == vals[0] for v in vals), f"{view_name}: values differ: {vals}"
    log("All churn view values match across all replicas")


# ==================================================================
# Test 7: DDL via ADBC auto-transaction (all instances)
# ==================================================================

def test_ddl_via_adbc_auto_transaction():
    """
    ADBC always wraps queries in auto-transactions. DDL through CAS must work
    on every instance. Verify each instance can create and sync a view.
    """
    for idx, uri in enumerate(INSTANCES):
        val = (idx + 1) * 111
        execute_ddl(uri, f"CREATE OR REPLACE VIEW cas_txn_i{idx} AS SELECT {val} AS v")
        result = query_one(uri, f"SELECT v FROM cas_txn_i{idx}")
        assert result == [(val,)], f"Replica {idx}: expected {val}, got {result}"
    log(f"DDL works through ADBC auto-transaction on all {NUM_INSTANCES} replicas")

    time.sleep(8)
    for idx in range(NUM_INSTANCES):
        val = (idx + 1) * 111
        check = INSTANCES[(idx + 2) % NUM_INSTANCES]
        result = query_one(check, f"SELECT v FROM cas_txn_i{idx}")
        assert result == [(val,)], f"cas_txn_i{idx} not synced: {result}"
    log(f"All CAS views synced across replicas")


# ==================================================================
# Test 8: Sustained load (120 seconds continuous DDL + reads)
# ==================================================================

def test_sustained_load():
    """
    120 seconds of continuous load:
    - 2 writer threads per instance creating/updating views
    - 4 reader threads per instance
    Tests for memory leaks, connection pool exhaustion, and catalog corruption.
    Reports stats every 30 seconds.
    """
    DURATION_SECS = 120
    NUM_WRITERS = 2 * NUM_INSTANCES
    NUM_READERS = 4 * NUM_INSTANCES
    errors = []
    error_lock = Lock()
    write_count = [0]
    read_count = [0]
    count_lock = Lock()

    t_start = time.time()

    def writer(wid):
        count = 0
        deadline = time.time() + DURATION_SECS
        while time.time() < deadline:
            try:
                uri = INSTANCES[wid % NUM_INSTANCES]
                view_name = f"sust_w{wid}_v{count % 10}"
                val = wid * 100000 + count
                execute_ddl(uri, f"CREATE OR REPLACE VIEW {view_name} AS SELECT {val} AS v")
                count += 1
            except Exception as e:
                err_str = str(e).lower()
                if "resource" in err_str or "too many" in err_str or "conflict" in err_str:
                    time.sleep(0.5)
                else:
                    with error_lock:
                        errors.append(("writer", wid, str(e)))
                    time.sleep(1)
        with count_lock:
            write_count[0] += count

    def reader(rid):
        count = 0
        deadline = time.time() + DURATION_SECS
        while time.time() < deadline:
            try:
                uri = INSTANCES[rid % NUM_INSTANCES]
                query_one(uri, "SELECT 1")
                count += 1
            except Exception as e:
                err_str = str(e).lower()
                if "resource" in err_str or "too many" in err_str:
                    time.sleep(0.3)
                else:
                    with error_lock:
                        errors.append(("reader", rid, str(e)))
                    time.sleep(1)
        with count_lock:
            read_count[0] += count

    def monitor():
        """Print stats every 30 seconds."""
        deadline = time.time() + DURATION_SECS
        interval = 30
        next_report = time.time() + interval
        while time.time() < deadline:
            time.sleep(5)
            if time.time() >= next_report:
                elapsed = time.time() - t_start
                with count_lock:
                    w = write_count[0]
                    r = read_count[0]
                log(f"  [{elapsed:.0f}s] writes={w}, reads={r}, errors={len(errors)}")
                next_report = time.time() + interval

    total_workers = NUM_WRITERS + NUM_READERS + 1  # +1 for monitor
    with ThreadPoolExecutor(max_workers=total_workers) as pool:
        futures = []
        for wid in range(NUM_WRITERS):
            futures.append(pool.submit(writer, wid))
        for rid in range(NUM_READERS):
            futures.append(pool.submit(reader, rid))
        futures.append(pool.submit(monitor))

        for f in as_completed(futures):
            f.result()

    elapsed = time.time() - t_start
    log(
        f"Sustained load: {write_count[0]} writes, {read_count[0]} reads "
        f"in {elapsed:.1f}s ({len(errors)} errors)"
    )

    # After sustained load, verify all instances are still healthy
    for port in HEALTH_PORTS:
        try:
            code = urllib.request.urlopen(f"http://localhost:{port}/healthz", timeout=5).getcode()
            assert code == 200, f"Health port {port} returned {code}"
        except Exception as e:
            assert False, f"Health check failed on port {port}: {e}"
    log("All replicas healthy after sustained load")

    # Verify consistency: pick a few sustained views and check across instances
    time.sleep(10)  # let sync settle
    reference_views = [v for v in get_views(INSTANCES[0]) if v.startswith("sust_")]
    for idx in range(1, NUM_INSTANCES):
        other_views = [v for v in get_views(INSTANCES[idx]) if v.startswith("sust_")]
        assert sorted(reference_views) == sorted(other_views), (
            f"Replica {idx} sust_ views differ: {len(reference_views)} vs {len(other_views)}"
        )
    log(f"Consistency: all replicas have same {len(reference_views)} sustained views")

    fatal = [e for e in errors if "resource" not in str(e[-1]).lower() and "conflict" not in str(e[-1]).lower()]
    assert len(fatal) == 0, f"{len(fatal)} fatal errors during sustained load"


# ==================================================================
# Test 9: Final consistency check (all views match across all replicas)
# ==================================================================

def test_final_consistency():
    """
    After all stress tests, verify that all instances have exactly
    the same set of views with exactly the same query results.
    """
    log("Waiting 15s for final sync settlement...")
    time.sleep(15)

    all_views = []
    for idx, uri in enumerate(INSTANCES):
        views = get_views(uri)
        all_views.append(views)
        log(f"Replica {idx}: {len(views)} views")

    reference = all_views[0]
    for idx in range(1, NUM_INSTANCES):
        missing = set(reference) - set(all_views[idx])
        extra = set(all_views[idx]) - set(reference)
        if missing:
            log(f"  Missing on replica {idx}: {sorted(list(missing)[:10])}...")
        if extra:
            log(f"  Extra on replica {idx}: {sorted(list(extra)[:10])}...")
        assert not missing and not extra, (
            f"Replica {idx}: {len(missing)} missing, {len(extra)} extra views"
        )

    # Verify values on a sample of views
    mismatches = []
    sample = reference[:50] if len(reference) > 50 else reference
    for view_name in sample:
        try:
            vals = []
            for uri in INSTANCES:
                vals.append(query_one(uri, f'SELECT * FROM "{view_name}"'))
            if not all(v == vals[0] for v in vals):
                mismatches.append((view_name, vals))
        except Exception as e:
            mismatches.append((view_name, str(e)))

    if mismatches:
        for item in mismatches[:5]:
            log(f"  Mismatch: {item}")

    assert not mismatches, f"{len(mismatches)} view value mismatches"
    log(f"All {len(reference)} views have identical results on all {NUM_INSTANCES} replicas")


# ==================================================================
# Test 10: Connection storm (20 per replica, all instances)
# ==================================================================

def test_connection_storm():
    """
    Open 20 connections per replica simultaneously.
    Each executes a query. Tests connection pool under extreme pressure.
    """
    CONNS_PER_REPLICA = 20
    NUM_CONNECTIONS = CONNS_PER_REPLICA * NUM_INSTANCES
    errors = []
    error_lock = Lock()
    success_count = [0]
    count_lock = Lock()

    def storm_worker(worker_id):
        try:
            uri = INSTANCES[worker_id % NUM_INSTANCES]
            result = query_one(uri, f"SELECT {worker_id} AS wid")
            assert result == [(worker_id,)]
            with count_lock:
                success_count[0] += 1
        except Exception as e:
            err_str = str(e).lower()
            if "resource" not in err_str and "too many" not in err_str:
                with error_lock:
                    errors.append((worker_id, str(e)))

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=NUM_CONNECTIONS) as pool:
        futures = [pool.submit(storm_worker, wid) for wid in range(NUM_CONNECTIONS)]
        for f in as_completed(futures):
            f.result()

    elapsed = time.time() - t0
    log(f"{success_count[0]}/{NUM_CONNECTIONS} connections succeeded in {elapsed:.1f}s")

    min_success = int(NUM_CONNECTIONS * 0.8)
    assert success_count[0] >= min_success, (
        f"Only {success_count[0]}/{NUM_CONNECTIONS} succeeded (need >= {min_success})"
    )

    fatal = [e for e in errors if "resource" not in str(e[1]).lower()]
    if fatal:
        for wid, err in fatal[:5]:
            log(f"  Worker {wid}: {err}")
    assert not fatal, f"{len(fatal)} workers had fatal (non-resource) errors"


# ==================================================================
# Main
# ==================================================================

if __name__ == "__main__":
    print("=" * 70)
    print("CATALOG SYNC HIGH-CONCURRENCY STRESS TEST SUITE")
    print(f"Peer-equal multi-instance architecture ({NUM_INSTANCES} replicas)")
    print(f"Discovered via: docker compose -f {COMPOSE_FILE} ps")
    print("=" * 70)
    for idx, uri in enumerate(INSTANCES):
        health = f"  (health :{HEALTH_PORTS[idx]})" if idx < len(HEALTH_PORTS) else ""
        print(f"  Replica {idx}: {uri}{health}")
    print(f"  Credentials: same for all replicas (no admin password)")
    print()

    # Verify connectivity to all instances
    try:
        for idx, uri in enumerate(INSTANCES):
            query_one(uri, "SELECT 1")
        print(f"Connectivity OK — all {NUM_INSTANCES} replicas reachable\n")
    except Exception as e:
        print(f"FATAL: Cannot connect to servers: {e}")
        sys.exit(1)

    t_start = time.time()

    run_test(
        f"Concurrent bulk view creation ({NUM_INSTANCES} replicas, 4 threads each)",
        test_concurrent_bulk_create,
    )
    run_test(
        f"Concurrent readers during active sync ({10*NUM_INSTANCES} readers, 30s)",
        test_concurrent_readers_during_sync,
    )
    run_test(
        f"Rapid-fire view updates ({40*NUM_INSTANCES} updates across replicas)",
        test_rapid_fire_updates,
    )
    run_test(
        f"N-way DDL sync ({NUM_INSTANCES} replicas, {5*NUM_INSTANCES} views)",
        test_nway_sync,
    )
    run_test(
        f"Mixed concurrent workload ({5*NUM_INSTANCES} writers + {6*NUM_INSTANCES} readers, 60s)",
        test_mixed_concurrent_workload,
    )
    run_test(
        f"Create/drop churn ({10*NUM_INSTANCES} cycles, {NUM_INSTANCES} replicas)",
        test_create_drop_churn,
    )
    run_test(
        f"DDL via ADBC auto-transaction (all {NUM_INSTANCES} replicas)",
        test_ddl_via_adbc_auto_transaction,
    )
    run_test(
        f"Sustained load (120s, {2*NUM_INSTANCES} writers + {4*NUM_INSTANCES} readers)",
        test_sustained_load,
    )
    run_test(
        f"Final consistency check (all views match across {NUM_INSTANCES} replicas)",
        test_final_consistency,
    )
    run_test(
        f"Connection storm ({20*NUM_INSTANCES} simultaneous connections)",
        test_connection_storm,
    )

    t_total = time.time() - t_start

    print()
    print("=" * 70)
    print(f"RESULTS: {passed}/{total} passed, {failed}/{total} failed")
    print(f"Total time: {t_total:.1f}s")
    print(f"Replicas: {NUM_INSTANCES} (discovered dynamically)")
    print("=" * 70)

    sys.exit(0 if failed == 0 else 1)

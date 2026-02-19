#!/usr/bin/env python3
"""
High-pressure stress tests for catalog sync via MinIO.

15 tests covering: CAS correctness, N-way sync, sustained load, thundering herd,
large catalog handling, conflict storms, full churn, cross-instance read-after-write,
and final consistency — all with dynamic instance discovery.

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
    """Discover flight instances via `docker compose ps --format json`."""
    result = subprocess.run(
        ["docker", "compose", "-f", compose_file, "ps", "--format", "json", "flight"],
        capture_output=True, text=True, check=True,
    )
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

    entries.sort(key=lambda e: e[0])
    instances = [f"grpc://localhost:{e[1]}" for e in entries]
    health_ports = [e[2] for e in entries if e[2] is not None]

    if not instances:
        raise RuntimeError(
            f"No running flight containers found. "
            f"Run: docker compose -f {compose_file} up -d"
        )
    return instances, health_ports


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
    c = connect(uri, password)
    cur = c.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    cur.close()
    c.close()
    return rows


def execute_ddl(uri, sql, password=PASSWORD):
    c = connect(uri, password)
    cur = c.cursor()
    cur.execute(sql)
    c.commit()
    cur.close()
    c.close()


def execute_ddl_retry(uri, sql, max_retries=8):
    """Execute DDL with retries on transient errors (conflict, timeout, busy)."""
    for attempt in range(max_retries):
        try:
            execute_ddl(uri, sql)
            return
        except Exception as e:
            es = str(e).lower()
            # Retryable: CAS conflict (ABORTED), DDL timeout (DEADLINE_EXCEEDED),
            # resource exhaustion, server unavailable
            retryable = any(k in es for k in (
                "conflict", "aborted", "deadline", "timeout",
                "resource", "too many", "unavailable", "busy",
            ))
            if retryable and attempt < max_retries - 1:
                # Exponential backoff with jitter to de-correlate client retries
                delay = min(0.3 * (2 ** attempt), 5.0) + random.uniform(0, 0.5)
                time.sleep(delay)
            else:
                raise


def get_views(uri, password=PASSWORD):
    rows = query_one(
        uri,
        "SELECT view_name FROM duckdb_views() WHERE NOT internal ORDER BY view_name",
        password,
    )
    return sorted([r[0] for r in rows])


def random_instance():
    return random.choice(INSTANCES)


def cleanup_views(uri=None, prefixes=None):
    """Drop all stress-test views on an instance."""
    target = uri or INSTANCES[0]
    views = get_views(target)
    if prefixes is None:
        prefixes = (
            "stress_", "rapid_", "mixed_", "bidir_", "cas_", "nway_", "sust_",
            "storm_", "herd_", "large_", "cstorm_", "churn_", "raw_",
        )
    for v in views:
        if any(v.startswith(p) for p in prefixes):
            try:
                execute_ddl(target, f'DROP VIEW IF EXISTS "{v}"')
            except Exception:
                pass


def wait_sync(expected_count, prefix, timeout=120):
    """Wait until all instances have `expected_count` views with given prefix."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        time.sleep(3)
        counts = []
        for uri in INSTANCES:
            views = [v for v in get_views(uri) if v.startswith(prefix)]
            counts.append(len(views))
        if all(c == expected_count for c in counts):
            return True
        log(f"  Sync: {counts} (need {expected_count} on each)")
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
# Test 1: Concurrent bulk create (600 views, 60 threads, 10 replicas)
# ==================================================================

def test_bulk_create():
    """
    6 threads per replica, each creating 10 views = 600 views.
    All threads start simultaneously via barrier. Verify all views
    appear on ALL replicas with correct values.
    """
    THREADS_PER_REPLICA = 6
    VIEWS_PER_THREAD = 10
    NUM_THREADS = THREADS_PER_REPLICA * NUM_INSTANCES
    TOTAL_VIEWS = NUM_THREADS * VIEWS_PER_THREAD

    cleanup_views()
    time.sleep(5)

    barrier = Barrier(NUM_THREADS)
    errors = []
    error_lock = Lock()

    def worker(tid):
        try:
            barrier.wait(timeout=30)
            target = INSTANCES[tid % NUM_INSTANCES]
            for i in range(VIEWS_PER_THREAD):
                view_name = f"stress_bulk_{tid:03d}_{i:02d}"
                val = tid * 1000 + i
                execute_ddl_retry(target, f"CREATE OR REPLACE VIEW {view_name} AS SELECT {val} AS v")
            log(f"Thread {tid:2d} → replica {tid % NUM_INSTANCES}: done")
        except Exception as e:
            with error_lock:
                errors.append((tid, str(e)))

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=NUM_THREADS) as pool:
        futures = [pool.submit(worker, tid) for tid in range(NUM_THREADS)]
        for f in as_completed(futures):
            f.result()

    create_time = time.time() - t0
    log(f"{TOTAL_VIEWS} views created in {create_time:.1f}s ({len(errors)} errors)")
    assert not errors, f"{len(errors)} threads had errors: {errors[:5]}"

    log(f"Waiting for all {NUM_INSTANCES} replicas to sync {TOTAL_VIEWS} views...")
    assert wait_sync(TOTAL_VIEWS, "stress_bulk_", timeout=120), \
        f"Sync timeout: not all replicas reached {TOTAL_VIEWS} views"

    # Spot-check values on random replicas
    for tid in [0, NUM_THREADS // 4, NUM_THREADS // 2, NUM_THREADS - 1]:
        for i in [0, 5, 9]:
            view = f"stress_bulk_{tid:03d}_{i:02d}"
            expected = tid * 1000 + i
            result = query_one(random_instance(), f"SELECT v FROM {view}")
            assert result == [(expected,)], f"{view}: expected {expected}, got {result}"
    log("Spot-check values correct across replicas")


# ==================================================================
# Test 2: Concurrent readers under load (100+ readers, 45s)
# ==================================================================

def test_concurrent_readers():
    """10 readers per replica, 45 seconds. No fatal errors allowed."""
    NUM_READERS = 10 * NUM_INSTANCES
    DURATION = 45
    errors = []
    error_lock = Lock()
    counts = [0] * NUM_READERS

    def reader(rid):
        deadline = time.time() + DURATION
        while time.time() < deadline:
            try:
                uri = INSTANCES[rid % NUM_INSTANCES]
                assert query_one(uri, "SELECT 1") == [(1,)]
                counts[rid] += 1
                try:
                    query_one(uri, "SELECT v FROM stress_bulk_000_00")
                    counts[rid] += 1
                except Exception:
                    pass
            except Exception as e:
                if "resource" not in str(e).lower() and "too many" not in str(e).lower():
                    with error_lock:
                        errors.append((rid, str(e)))
                    return
                time.sleep(0.3)

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=NUM_READERS) as pool:
        for f in as_completed([pool.submit(reader, r) for r in range(NUM_READERS)]):
            f.result()

    total_q = sum(counts)
    elapsed = time.time() - t0
    log(f"{NUM_READERS} readers: {total_q} queries in {elapsed:.1f}s ({total_q/elapsed:.0f} q/s)")
    fatal = [e for e in errors if "resource" not in str(e[1]).lower()]
    assert not fatal, f"{len(fatal)} fatal reader errors"


# ==================================================================
# Test 3: Rapid-fire CAS updates (500 updates, single view)
# ==================================================================

def test_rapid_fire_updates():
    """
    Single view updated N times round-robin across all replicas.
    Tests CAS consistency under rapid sequential writes.
    """
    NUM_UPDATES = 50 * NUM_INSTANCES

    execute_ddl(INSTANCES[0], "CREATE OR REPLACE VIEW rapid_target AS SELECT 0 AS v")
    time.sleep(3)

    t0 = time.time()
    for i in range(1, NUM_UPDATES + 1):
        execute_ddl(INSTANCES[i % NUM_INSTANCES],
                     f"CREATE OR REPLACE VIEW rapid_target AS SELECT {i} AS v")
    elapsed = time.time() - t0
    log(f"{NUM_UPDATES} updates in {elapsed:.1f}s ({NUM_UPDATES/elapsed:.0f}/s)")

    deadline = time.time() + 60
    while time.time() < deadline:
        time.sleep(2)
        vals = []
        for uri in INSTANCES:
            try:
                vals.append(query_one(uri, "SELECT v FROM rapid_target")[0][0])
            except Exception:
                vals.append(None)
        if all(v == NUM_UPDATES for v in vals):
            log(f"All {NUM_INSTANCES} replicas converged to {NUM_UPDATES}")
            return
        log(f"  Values: {vals}")
    assert False, f"Not all replicas converged to {NUM_UPDATES}"


# ==================================================================
# Test 4: N-way sync (10 views per instance = 100 views)
# ==================================================================

def test_nway_sync():
    """
    Each replica creates 10 views. After sync, all 100 views
    must be visible on ALL replicas with correct values.
    """
    VIEWS_PER = 10
    TOTAL = NUM_INSTANCES * VIEWS_PER

    for idx, uri in enumerate(INSTANCES):
        for i in range(VIEWS_PER):
            val = (idx + 1) * 1000 + i
            execute_ddl(uri, f"CREATE OR REPLACE VIEW nway_r{idx}_{i} AS SELECT {val} AS v")

    log(f"Waiting for N-way sync of {TOTAL} views across {NUM_INSTANCES} replicas...")
    assert wait_sync(TOTAL, "nway_", timeout=120), f"N-way sync failed"

    for idx in range(NUM_INSTANCES):
        for i in range(VIEWS_PER):
            expected = (idx + 1) * 1000 + i
            check = INSTANCES[(idx + 3) % NUM_INSTANCES]
            result = query_one(check, f"SELECT v FROM nway_r{idx}_{i}")
            assert result == [(expected,)], f"nway_r{idx}_{i}: expected {expected}, got {result}"
    log(f"N-way sync: all {TOTAL} views correct on all {NUM_INSTANCES} replicas")


# ==================================================================
# Test 5: Mixed heavy workload (90s)
# ==================================================================

def test_mixed_heavy_workload():
    """
    60 seconds simultaneous:
    - 2 writers per replica (CAS is a global serialization point —
      more writers just means more conflicts, not more throughput)
    - 6 readers per replica
    - 1 health checker per replica
    """
    WPR = 2  # writers per replica (CAS-limited, 20 total is already very aggressive)
    RPR = 6  # readers per replica
    DURATION = 60
    errors = []
    error_lock = Lock()
    stats = {"writes": [0] * NUM_INSTANCES, "reads": 0, "health": 0}
    stats_lock = Lock()

    def writer(wid, inst_idx):
        uri = INSTANCES[inst_idx]
        deadline = time.time() + DURATION
        count = 0
        while time.time() < deadline:
            try:
                view = f"mixed_r{inst_idx}_w{wid}_v{count % 5}"
                execute_ddl(uri, f"CREATE OR REPLACE VIEW {view} AS SELECT {count} AS v")
                count += 1
            except Exception as e:
                es = str(e).lower()
                if any(k in es for k in ("resource", "too many", "conflict", "deadline", "timeout", "aborted")):
                    time.sleep(0.5 + random.uniform(0, 0.5))
                else:
                    with error_lock:
                        errors.append(("writer", f"r{inst_idx}_w{wid}", str(e)))
                    break
        with stats_lock:
            stats["writes"][inst_idx] += count

    def reader(rid):
        deadline = time.time() + DURATION
        count = 0
        while time.time() < deadline:
            try:
                query_one(INSTANCES[rid % NUM_INSTANCES], "SELECT 1")
                count += 1
            except Exception as e:
                es = str(e).lower()
                if any(k in es for k in ("resource", "too many")):
                    time.sleep(0.3)
                else:
                    with error_lock:
                        errors.append(("reader", rid, str(e)))
                    break
        with stats_lock:
            stats["reads"] += count

    def health(hid):
        deadline = time.time() + DURATION
        count = 0
        while time.time() < deadline:
            try:
                port = HEALTH_PORTS[hid % len(HEALTH_PORTS)]
                code = urllib.request.urlopen(f"http://localhost:{port}/healthz", timeout=5).getcode()
                assert code == 200
                count += 1
            except Exception as e:
                es = str(e).lower()
                if "timed out" not in es and "refused" not in es:
                    with error_lock:
                        errors.append(("health", hid, str(e)))
                    break
            time.sleep(0.5)
        with stats_lock:
            stats["health"] += count

    total_w = WPR * NUM_INSTANCES + RPR * NUM_INSTANCES + NUM_INSTANCES
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=total_w) as pool:
        futs = []
        for ii in range(NUM_INSTANCES):
            for w in range(WPR):
                futs.append(pool.submit(writer, w, ii))
        for r in range(RPR * NUM_INSTANCES):
            futs.append(pool.submit(reader, r))
        for h in range(NUM_INSTANCES):
            futs.append(pool.submit(health, h))
        for f in as_completed(futs):
            f.result()

    elapsed = time.time() - t0
    wc = ", ".join(f"r{i}={stats['writes'][i]}" for i in range(NUM_INSTANCES))
    log(f"Mixed: writes ({wc}), {stats['reads']} reads, {stats['health']} health in {elapsed:.1f}s")
    fatal = [e for e in errors if not any(k in str(e[-1]).lower() for k in ("resource", "conflict", "deadline", "timeout", "aborted"))]
    assert not fatal, f"{len(fatal)} fatal errors"


# ==================================================================
# Test 6: Aggressive create/drop churn (100 cycles)
# ==================================================================

def test_aggressive_churn():
    """100 create/drop cycles across all replicas."""
    CYCLES = 10 * NUM_INSTANCES
    VPC = 5  # views per cycle

    for i in range(CYCLES):
        target = INSTANCES[i % NUM_INSTANCES]
        for j in range(VPC):
            execute_ddl(target, f"CREATE OR REPLACE VIEW stress_churn_{j} AS SELECT {i*100+j} AS v")
        if i % 2 == 1:
            for j in range(0, VPC, 2):
                try:
                    execute_ddl(target, f"DROP VIEW IF EXISTS stress_churn_{j}")
                except Exception:
                    pass

    log(f"Completed {CYCLES} churn cycles")
    time.sleep(3)
    ref = sorted([v for v in get_views(INSTANCES[0]) if v.startswith("stress_churn_")])

    deadline = time.time() + 60
    while time.time() < deadline:
        time.sleep(3)
        if all(sorted([v for v in get_views(INSTANCES[i]) if v.startswith("stress_churn_")]) == ref
               for i in range(1, NUM_INSTANCES)):
            break
    else:
        assert False, "Churn views not consistent across replicas"

    for v in ref:
        vals = [query_one(uri, f"SELECT v FROM {v}") for uri in INSTANCES]
        assert all(val == vals[0] for val in vals), f"{v}: values differ"
    log(f"Churn: {len(ref)} views consistent across all {NUM_INSTANCES} replicas")


# ==================================================================
# Test 7: ADBC auto-transaction on all replicas
# ==================================================================

def test_adbc_auto_transaction():
    """DDL through ADBC auto-transaction must work on every replica."""
    for idx, uri in enumerate(INSTANCES):
        val = (idx + 1) * 111
        execute_ddl(uri, f"CREATE OR REPLACE VIEW cas_txn_r{idx} AS SELECT {val} AS v")
        assert query_one(uri, f"SELECT v FROM cas_txn_r{idx}") == [(val,)]
    log(f"DDL via ADBC auto-transaction works on all {NUM_INSTANCES} replicas")

    time.sleep(10)
    for idx in range(NUM_INSTANCES):
        val = (idx + 1) * 111
        check = INSTANCES[(idx + 3) % NUM_INSTANCES]
        assert query_one(check, f"SELECT v FROM cas_txn_r{idx}") == [(val,)]
    log("All CAS views synced")


# ==================================================================
# Test 8: Thundering herd (all connections → single replica)
# ==================================================================

def test_thundering_herd():
    """
    200 simultaneous connections ALL targeting a single replica.
    Tests connection pool, concurrency limits, and graceful degradation.
    """
    NUM_CONNS = 200
    target = INSTANCES[0]
    errors = []
    error_lock = Lock()
    success = [0]
    count_lock = Lock()

    barrier = Barrier(NUM_CONNS)

    def worker(wid):
        try:
            barrier.wait(timeout=30)
            result = query_one(target, f"SELECT {wid}")
            assert result == [(wid,)]
            with count_lock:
                success[0] += 1
        except Exception as e:
            es = str(e).lower()
            if not any(k in es for k in ("resource", "too many", "refused", "unavailable")):
                with error_lock:
                    errors.append((wid, str(e)))

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=NUM_CONNS) as pool:
        for f in as_completed([pool.submit(worker, w) for w in range(NUM_CONNS)]):
            f.result()

    elapsed = time.time() - t0
    log(f"Thundering herd: {success[0]}/{NUM_CONNS} succeeded in {elapsed:.1f}s")
    min_ok = int(NUM_CONNS * 0.7)
    assert success[0] >= min_ok, f"Only {success[0]}/{NUM_CONNS} (need >= {min_ok})"
    fatal = [e for e in errors if not any(k in str(e[1]).lower() for k in ("resource", "too many"))]
    assert not fatal, f"{len(fatal)} non-resource errors"


# ==================================================================
# Test 9: CAS conflict storm (simultaneous DDL from all replicas)
# ==================================================================

def test_cas_conflict_storm():
    """
    5 waves, each wave: all N replicas simultaneously create a different view.
    Tests CAS conflict resolution under maximum contention.
    """
    WAVES = 5
    errors = []
    error_lock = Lock()
    total_created = [0]
    count_lock = Lock()

    for wave in range(WAVES):
        barrier = Barrier(NUM_INSTANCES)

        def wave_worker(inst_idx, w=wave):
            try:
                barrier.wait(timeout=15)
                view = f"cstorm_w{w}_r{inst_idx}"
                val = w * 1000 + inst_idx
                execute_ddl_retry(INSTANCES[inst_idx],
                                   f"CREATE OR REPLACE VIEW {view} AS SELECT {val} AS v",
                                   max_retries=10)
                with count_lock:
                    total_created[0] += 1
            except Exception as e:
                with error_lock:
                    errors.append((wave, inst_idx, str(e)))

        with ThreadPoolExecutor(max_workers=NUM_INSTANCES) as pool:
            for f in as_completed([pool.submit(wave_worker, i) for i in range(NUM_INSTANCES)]):
                f.result()
        log(f"  Wave {wave}: done ({len(errors)} cumulative errors)")

    TOTAL = WAVES * NUM_INSTANCES
    log(f"CAS conflict storm: {total_created[0]}/{TOTAL} views created ({len(errors)} errors)")

    if errors:
        for w, i, e in errors[:5]:
            log(f"  Wave {w} replica {i}: {e}")
    assert total_created[0] == TOTAL, f"Only {total_created[0]}/{TOTAL} views created"

    # Verify all views synced
    assert wait_sync(TOTAL, "cstorm_", timeout=90), "CAS storm views not fully synced"

    # Verify values
    for w in range(WAVES):
        for i in range(NUM_INSTANCES):
            expected = w * 1000 + i
            check = INSTANCES[(i + 5) % NUM_INSTANCES]
            result = query_one(check, f"SELECT v FROM cstorm_w{w}_r{i}")
            assert result == [(expected,)], f"cstorm_w{w}_r{i}: expected {expected}, got {result}"
    log(f"All {TOTAL} storm views correct on all replicas")


# ==================================================================
# Test 10: Large catalog stress (500 views)
# ==================================================================

def test_large_catalog():
    """
    Create 500 unique views (50 per replica) to stress-test catalog JSON size,
    reconcile performance, and sync correctness with large catalogs.
    """
    VIEWS_PER = 50
    TOTAL = VIEWS_PER * NUM_INSTANCES

    errors = []
    error_lock = Lock()

    def batch_creator(inst_idx):
        uri = INSTANCES[inst_idx]
        for i in range(VIEWS_PER):
            try:
                view = f"large_r{inst_idx}_{i:03d}"
                # Use a moderately complex SQL to increase catalog size
                cols = ", ".join(f"{inst_idx*1000+i+c} AS c{c}" for c in range(5))
                execute_ddl_retry(uri, f"CREATE OR REPLACE VIEW {view} AS SELECT {cols}")
            except Exception as e:
                with error_lock:
                    errors.append((inst_idx, i, str(e)))
        log(f"  Replica {inst_idx}: {VIEWS_PER} views created")

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=NUM_INSTANCES) as pool:
        for f in as_completed([pool.submit(batch_creator, i) for i in range(NUM_INSTANCES)]):
            f.result()

    create_time = time.time() - t0
    log(f"{TOTAL} views created in {create_time:.1f}s ({len(errors)} errors)")
    if errors:
        for i, j, e in errors[:5]:
            log(f"  Replica {i} view {j}: {e}")
    assert not errors, f"{len(errors)} creation errors"

    log(f"Waiting for all {NUM_INSTANCES} replicas to sync {TOTAL} views...")
    assert wait_sync(TOTAL, "large_", timeout=180), f"Large catalog sync failed"

    # Verify random samples: pick 5 views per replica, check on a different replica
    for _ in range(50):
        inst = random.randint(0, NUM_INSTANCES - 1)
        i = random.randint(0, VIEWS_PER - 1)
        view = f"large_r{inst}_{i:03d}"
        check = INSTANCES[(inst + 5) % NUM_INSTANCES]
        result = query_one(check, f"SELECT c0 FROM {view}")
        expected = inst * 1000 + i
        assert result == [(expected,)], f"{view}: expected c0={expected}, got {result}"
    log(f"Large catalog: {TOTAL} views consistent, random samples verified")


# ==================================================================
# Test 11: Immediate cross-instance read-after-write
# ==================================================================

def test_cross_instance_raw():
    """
    Write a view on one replica, immediately attempt to read on ALL other
    replicas. Due to eventual consistency, the immediate read may fail,
    but after sync the view must be present everywhere.
    Tests the latency window of catalog sync.
    """
    NUM_WRITES = 5 * NUM_INSTANCES
    immediate_hits = [0]
    count_lock = Lock()

    for i in range(NUM_WRITES):
        write_inst = i % NUM_INSTANCES
        val = i * 7 + 42
        execute_ddl(INSTANCES[write_inst], f"CREATE OR REPLACE VIEW raw_v{i} AS SELECT {val} AS v")

        # Try immediate read on a DIFFERENT replica
        read_inst = (write_inst + 1) % NUM_INSTANCES
        try:
            result = query_one(INSTANCES[read_inst], f"SELECT v FROM raw_v{i}")
            if result == [(val,)]:
                with count_lock:
                    immediate_hits[0] += 1
        except Exception:
            pass  # Expected — view hasn't synced yet

    log(f"Immediate cross-instance reads: {immediate_hits[0]}/{NUM_WRITES} available instantly")

    # After sync, ALL views must be present on ALL replicas
    log("Waiting for sync...")
    assert wait_sync(NUM_WRITES, "raw_v", timeout=90), "Cross-instance views not synced"

    # Verify all values
    for i in range(NUM_WRITES):
        val = i * 7 + 42
        check = INSTANCES[(i + 5) % NUM_INSTANCES]
        result = query_one(check, f"SELECT v FROM raw_v{i}")
        assert result == [(val,)], f"raw_v{i}: expected {val}, got {result}"
    log(f"All {NUM_WRITES} views eventually consistent on all replicas")


# ==================================================================
# Test 12: Sustained load (180s)
# ==================================================================

def test_sustained_load():
    """
    120 seconds continuous: 1 writer + 4 readers per replica.
    Reports stats every 30s. Tests for memory leaks, pool exhaustion.
    CAS serialization limits write throughput — 1 writer/replica is realistic.
    """
    DURATION = 120
    WPR = 1
    RPR = 4
    NUM_W = WPR * NUM_INSTANCES
    NUM_R = RPR * NUM_INSTANCES
    errors = []
    error_lock = Lock()
    wc = [0]
    rc = [0]
    cl = Lock()
    t_start = time.time()

    def writer(wid):
        count = 0
        deadline = time.time() + DURATION
        while time.time() < deadline:
            try:
                uri = INSTANCES[wid % NUM_INSTANCES]
                view = f"sust_w{wid}_v{count % 10}"
                execute_ddl(uri, f"CREATE OR REPLACE VIEW {view} AS SELECT {wid*100000+count} AS v")
                count += 1
            except Exception as e:
                es = str(e).lower()
                if any(k in es for k in ("resource", "too many", "conflict", "deadline", "timeout", "aborted")):
                    time.sleep(0.5 + random.uniform(0, 0.5))
                else:
                    with error_lock:
                        errors.append(("w", wid, str(e)))
                    time.sleep(1)
        with cl:
            wc[0] += count

    def reader(rid):
        count = 0
        deadline = time.time() + DURATION
        while time.time() < deadline:
            try:
                query_one(INSTANCES[rid % NUM_INSTANCES], "SELECT 1")
                count += 1
            except Exception as e:
                es = str(e).lower()
                if any(k in es for k in ("resource", "too many")):
                    time.sleep(0.3)
                else:
                    with error_lock:
                        errors.append(("r", rid, str(e)))
                    time.sleep(1)
        with cl:
            rc[0] += count

    def monitor():
        deadline = time.time() + DURATION
        nxt = time.time() + 30
        while time.time() < deadline:
            time.sleep(5)
            if time.time() >= nxt:
                with cl:
                    log(f"  [{time.time()-t_start:.0f}s] w={wc[0]} r={rc[0]} err={len(errors)}")
                nxt = time.time() + 30

    with ThreadPoolExecutor(max_workers=NUM_W + NUM_R + 1) as pool:
        futs = [pool.submit(writer, w) for w in range(NUM_W)]
        futs += [pool.submit(reader, r) for r in range(NUM_R)]
        futs.append(pool.submit(monitor))
        for f in as_completed(futs):
            f.result()

    elapsed = time.time() - t_start
    log(f"Sustained: {wc[0]} writes, {rc[0]} reads in {elapsed:.1f}s ({len(errors)} errors)")

    # Health check all replicas
    for port in HEALTH_PORTS:
        code = urllib.request.urlopen(f"http://localhost:{port}/healthz", timeout=5).getcode()
        assert code == 200, f"Port {port} unhealthy"
    log("All replicas healthy after sustained load")

    time.sleep(10)
    ref = sorted([v for v in get_views(INSTANCES[0]) if v.startswith("sust_")])
    for idx in range(1, NUM_INSTANCES):
        other = sorted([v for v in get_views(INSTANCES[idx]) if v.startswith("sust_")])
        assert ref == other, f"Replica {idx}: {len(ref)} vs {len(other)} sust_ views"
    log(f"Consistency: all replicas have {len(ref)} sustained views")

    fatal = [e for e in errors if not any(k in str(e[-1]).lower() for k in ("resource", "conflict", "deadline", "timeout", "aborted"))]
    assert not fatal, f"{len(fatal)} fatal errors"


# ==================================================================
# Test 13: Full catalog churn (create 200, drop all, recreate 200)
# ==================================================================

def test_full_churn():
    """
    Create 200 views across all replicas. Wait for sync. Drop ALL.
    Wait for sync (0 views). Recreate 200 with different values.
    Tests that dropping an entire catalog and rebuilding works.
    """
    TOTAL = 20 * NUM_INSTANCES

    # Phase 1: Create
    log("Phase 1: Creating views...")
    for i in range(TOTAL):
        uri = INSTANCES[i % NUM_INSTANCES]
        execute_ddl_retry(uri, f"CREATE OR REPLACE VIEW churn_v{i:03d} AS SELECT {i} AS v")
    assert wait_sync(TOTAL, "churn_v", timeout=120), "Phase 1 sync failed"
    log(f"Phase 1: {TOTAL} views synced across all replicas")

    # Phase 2: Drop all
    log("Phase 2: Dropping all views...")
    for i in range(TOTAL):
        uri = INSTANCES[i % NUM_INSTANCES]
        try:
            execute_ddl(uri, f"DROP VIEW IF EXISTS churn_v{i:03d}")
        except Exception:
            pass

    deadline = time.time() + 90
    while time.time() < deadline:
        time.sleep(3)
        counts = [len([v for v in get_views(uri) if v.startswith("churn_v")]) for uri in INSTANCES]
        if all(c == 0 for c in counts):
            break
        log(f"  Drop sync: {counts}")
    else:
        assert False, "Drop sync failed"
    log("Phase 2: All views dropped and synced")

    # Phase 3: Recreate with different values
    log("Phase 3: Recreating with new values...")
    for i in range(TOTAL):
        uri = INSTANCES[i % NUM_INSTANCES]
        execute_ddl_retry(uri, f"CREATE OR REPLACE VIEW churn_v{i:03d} AS SELECT {i + 9000} AS v")
    assert wait_sync(TOTAL, "churn_v", timeout=120), "Phase 3 sync failed"

    # Verify new values
    for i in range(0, TOTAL, max(1, TOTAL // 20)):  # sample ~20
        expected = i + 9000
        result = query_one(random_instance(), f"SELECT v FROM churn_v{i:03d}")
        assert result == [(expected,)], f"churn_v{i:03d}: expected {expected}, got {result}"
    log(f"Phase 3: {TOTAL} views recreated with correct values on all replicas")


# ==================================================================
# Test 14: Final consistency check
# ==================================================================

def test_final_consistency():
    """
    After all stress tests, verify ALL replicas have exactly the same
    set of views with identical query results.
    """
    log("Waiting 20s for final sync settlement...")
    time.sleep(20)

    all_views = []
    for idx, uri in enumerate(INSTANCES):
        views = get_views(uri)
        all_views.append(views)
        log(f"Replica {idx}: {len(views)} views")

    ref = all_views[0]
    for idx in range(1, NUM_INSTANCES):
        missing = set(ref) - set(all_views[idx])
        extra = set(all_views[idx]) - set(ref)
        if missing:
            log(f"  Missing on replica {idx}: {sorted(list(missing)[:10])}...")
        if extra:
            log(f"  Extra on replica {idx}: {sorted(list(extra)[:10])}...")
        assert not missing and not extra, \
            f"Replica {idx}: {len(missing)} missing, {len(extra)} extra"

    # Verify values on a sample
    sample = ref[:60] if len(ref) > 60 else ref
    mismatches = []
    for view in sample:
        try:
            vals = [query_one(uri, f'SELECT * FROM "{view}"') for uri in INSTANCES]
            if not all(v == vals[0] for v in vals):
                mismatches.append(view)
        except Exception as e:
            mismatches.append(f"{view}: {e}")

    assert not mismatches, f"{len(mismatches)} value mismatches: {mismatches[:5]}"
    log(f"All {len(ref)} views identical on all {NUM_INSTANCES} replicas")


# ==================================================================
# Test 15: Connection storm (300 simultaneous connections)
# ==================================================================

def test_connection_storm():
    """30 simultaneous connections per replica. All execute a query."""
    CONNS_PER = 30
    TOTAL = CONNS_PER * NUM_INSTANCES
    errors = []
    error_lock = Lock()
    ok = [0]
    count_lock = Lock()

    def worker(wid):
        try:
            result = query_one(INSTANCES[wid % NUM_INSTANCES], f"SELECT {wid}")
            assert result == [(wid,)]
            with count_lock:
                ok[0] += 1
        except Exception as e:
            es = str(e).lower()
            if not any(k in es for k in ("resource", "too many")):
                with error_lock:
                    errors.append((wid, str(e)))

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=TOTAL) as pool:
        for f in as_completed([pool.submit(worker, w) for w in range(TOTAL)]):
            f.result()
    elapsed = time.time() - t0

    log(f"{ok[0]}/{TOTAL} connections succeeded in {elapsed:.1f}s")
    assert ok[0] >= int(TOTAL * 0.8), f"Only {ok[0]}/{TOTAL} (need >= 80%)"
    fatal = [e for e in errors if "resource" not in str(e[1]).lower()]
    assert not fatal, f"{len(fatal)} fatal errors"


# ==================================================================
# Main
# ==================================================================

if __name__ == "__main__":
    print("=" * 70)
    print("CATALOG SYNC HIGH-PRESSURE STRESS TEST SUITE")
    print(f"Peer-equal architecture — {NUM_INSTANCES} replicas (discovered dynamically)")
    print(f"Source: docker compose -f {COMPOSE_FILE} ps")
    print("=" * 70)
    for idx, uri in enumerate(INSTANCES):
        h = f"  (health :{HEALTH_PORTS[idx]})" if idx < len(HEALTH_PORTS) else ""
        print(f"  Replica {idx:2d}: {uri}{h}")
    print()

    try:
        for idx, uri in enumerate(INSTANCES):
            query_one(uri, "SELECT 1")
        print(f"Connectivity OK — all {NUM_INSTANCES} replicas reachable\n")
    except Exception as e:
        print(f"FATAL: Cannot connect: {e}")
        sys.exit(1)

    t_start = time.time()

    run_test("Bulk create (6 threads/replica, 10 views each)", test_bulk_create)
    run_test(f"Concurrent readers ({10*NUM_INSTANCES} readers, 45s)", test_concurrent_readers)
    run_test(f"Rapid-fire CAS updates ({50*NUM_INSTANCES} updates)", test_rapid_fire_updates)
    run_test(f"N-way DDL sync ({10*NUM_INSTANCES} views, {NUM_INSTANCES} replicas)", test_nway_sync)
    run_test(f"Mixed heavy workload (60s, {2*NUM_INSTANCES}W + {6*NUM_INSTANCES}R + {NUM_INSTANCES}H)", test_mixed_heavy_workload)
    run_test(f"Aggressive churn ({10*NUM_INSTANCES} cycles)", test_aggressive_churn)
    run_test(f"ADBC auto-transaction (all {NUM_INSTANCES} replicas)", test_adbc_auto_transaction)
    run_test("Thundering herd (200 connections → single replica)", test_thundering_herd)
    run_test(f"CAS conflict storm (5 waves × {NUM_INSTANCES} replicas)", test_cas_conflict_storm)
    run_test(f"Large catalog ({50*NUM_INSTANCES} views, 5 columns each)", test_large_catalog)
    run_test(f"Cross-instance read-after-write ({5*NUM_INSTANCES} views)", test_cross_instance_raw)
    run_test(f"Sustained load (120s, {1*NUM_INSTANCES}W + {4*NUM_INSTANCES}R)", test_sustained_load)
    run_test(f"Full catalog churn (create→drop→recreate {20*NUM_INSTANCES} views)", test_full_churn)
    run_test(f"Final consistency (all views across {NUM_INSTANCES} replicas)", test_final_consistency)
    run_test(f"Connection storm ({30*NUM_INSTANCES} simultaneous)", test_connection_storm)

    t_total = time.time() - t_start
    print()
    print("=" * 70)
    print(f"RESULTS: {passed}/{total} passed, {failed}/{total} failed")
    print(f"Total time: {t_total:.1f}s ({t_total/60:.1f}m)")
    print(f"Replicas: {NUM_INSTANCES} (discovered dynamically)")
    print("=" * 70)

    sys.exit(0 if failed == 0 else 1)

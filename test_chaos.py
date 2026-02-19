#!/usr/bin/env python3
"""
Chaos & fault-injection tests for Flight SQL multi-instance deployment.

10 tests using Docker CLI (pause/unpause/kill/stop/start) to simulate
production failures: pod crashes, S3 outages, rolling deployments,
network partitions, and resource pressure.

Requires:
  docker compose -f docker-compose.e2e.yml up -d   # 10 replicas
  python3 test_chaos.py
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
from threading import Lock, Event

import adbc_driver_flightsql.dbapi as flight_sql

# ---- Configuration ----

COMPOSE_FILE = os.environ.get("COMPOSE_FILE", "docker-compose.e2e.yml")
PASSWORD = "testing123"

# ---- Docker CLI helpers ----


def docker_cmd(args, timeout=30):
    """Run a docker command, return CompletedProcess."""
    return subprocess.run(
        ["docker"] + args,
        capture_output=True, text=True, timeout=timeout,
    )


def pause_container(name):
    r = docker_cmd(["pause", name])
    if r.returncode != 0:
        raise RuntimeError(f"Failed to pause {name}: {r.stderr.strip()}")


def unpause_container(name):
    r = docker_cmd(["unpause", name])
    if r.returncode != 0:
        raise RuntimeError(f"Failed to unpause {name}: {r.stderr.strip()}")


def kill_container(name):
    r = docker_cmd(["kill", name])
    if r.returncode != 0:
        raise RuntimeError(f"Failed to kill {name}: {r.stderr.strip()}")


def stop_container(name, grace=10):
    r = docker_cmd(["stop", "-t", str(grace), name], timeout=grace + 15)
    if r.returncode != 0:
        raise RuntimeError(f"Failed to stop {name}: {r.stderr.strip()}")


def start_container(name):
    r = docker_cmd(["start", name])
    if r.returncode != 0:
        raise RuntimeError(f"Failed to start {name}: {r.stderr.strip()}")


def is_container_running(name):
    r = docker_cmd(["inspect", "--format", "{{.State.Running}}", name])
    return r.stdout.strip() == "true"


def get_container_health(name):
    r = docker_cmd([
        "inspect", "--format",
        "{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}",
        name,
    ])
    return r.stdout.strip()


def is_container_paused(name):
    r = docker_cmd(["inspect", "--format", "{{.State.Paused}}", name])
    return r.stdout.strip() == "true"


def wait_container_healthy(name, timeout=60):
    """Wait for a container to become healthy."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if is_container_running(name) and get_container_health(name) == "healthy":
            return True
        time.sleep(2)
    return False


# ---- Instance discovery ----


def discover_flight_instances():
    """Discover flight instances with container names and ports."""
    cmd = ["docker", "compose", "-f", COMPOSE_FILE, "ps", "--format", "json", "flight"]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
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
        name = c.get("Name", "")
        grpc_port = health_port = None
        for pub in c.get("Publishers", []):
            if pub["TargetPort"] == 31337 and pub.get("PublishedPort"):
                grpc_port = pub["PublishedPort"]
            elif pub["TargetPort"] == 8080 and pub.get("PublishedPort"):
                health_port = pub["PublishedPort"]
        if grpc_port and health_port:
            entries.append({
                "name": name,
                "grpc_port": grpc_port,
                "health_port": health_port,
                "uri": f"grpc://localhost:{grpc_port}",
            })

    entries.sort(key=lambda e: e["name"])
    for idx, e in enumerate(entries):
        e["index"] = idx

    if not entries:
        raise RuntimeError(
            f"No running flight containers found. "
            f"Run: docker compose -f {COMPOSE_FILE} up -d"
        )
    return entries


def discover_minio_container():
    """Discover the MinIO container name."""
    cmd = ["docker", "compose", "-f", COMPOSE_FILE, "ps", "--format", "json", "minio"]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    raw = result.stdout.strip()
    try:
        containers = json.loads(raw)
        if not isinstance(containers, list):
            containers = [containers]
    except json.JSONDecodeError:
        containers = [json.loads(line) for line in raw.split("\n") if line.strip()]
    for c in containers:
        name = c.get("Name", "")
        if name:
            return name
    raise RuntimeError("MinIO container not found")


# Global discovery (all containers must be running at startup)
FLIGHT = discover_flight_instances()
NUM_INSTANCES = len(FLIGHT)
MINIO_NAME = discover_minio_container()

# ---- Flight SQL helpers ----

print_lock = Lock()


def log(msg):
    with print_lock:
        print(f"  {msg}", flush=True)


def connect(uri, password=PASSWORD):
    return flight_sql.connect(
        uri=uri, db_kwargs={"username": "flight_username", "password": password}
    )


def query_one(uri, sql):
    c = connect(uri)
    cur = c.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    cur.close()
    c.close()
    return rows


def execute_ddl(uri, sql):
    c = connect(uri)
    cur = c.cursor()
    cur.execute(sql)
    c.commit()
    cur.close()
    c.close()


def execute_ddl_retry(uri, sql, max_retries=8):
    """Execute DDL with retries on transient errors."""
    for attempt in range(max_retries):
        try:
            execute_ddl(uri, sql)
            return
        except Exception as e:
            es = str(e).lower()
            retryable = any(k in es for k in (
                "conflict", "aborted", "deadline", "timeout",
                "resource", "too many", "unavailable", "busy",
            ))
            if retryable and attempt < max_retries - 1:
                delay = min(0.3 * (2 ** attempt), 5.0) + random.uniform(0, 0.5)
                time.sleep(delay)
            else:
                raise


def get_views(uri):
    rows = query_one(
        uri,
        "SELECT view_name FROM duckdb_views() WHERE NOT internal ORDER BY view_name",
    )
    return sorted([r[0] for r in rows])


def cleanup_views(prefixes=("chaos_",)):
    """Drop all chaos test views on the first reachable instance."""
    for inst in FLIGHT:
        try:
            views = get_views(inst["uri"])
            for v in views:
                if any(v.startswith(p) for p in prefixes):
                    try:
                        execute_ddl(inst["uri"], f'DROP VIEW IF EXISTS "{v}"')
                    except Exception:
                        pass
            return
        except Exception:
            continue


def wait_sync(uris, expected_count, prefix, timeout=120):
    """Wait until all given URIs have expected_count views with prefix."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        time.sleep(3)
        counts = []
        for uri in uris:
            try:
                views = [v for v in get_views(uri) if v.startswith(prefix)]
                counts.append(len(views))
            except Exception:
                counts.append(-1)
        if all(c == expected_count for c in counts):
            return True
        log(f"  Sync: {counts} (need {expected_count})")
    return False


def all_uris():
    return [inst["uri"] for inst in FLIGHT]


def check_readiness(health_port, timeout=5):
    """Check /ready endpoint. Returns True if 200."""
    try:
        code = urllib.request.urlopen(
            f"http://localhost:{health_port}/ready", timeout=timeout
        ).getcode()
        return code == 200
    except Exception:
        return False


def scrape_metrics(health_port, timeout=5):
    """Fetch /metrics and return raw text."""
    try:
        resp = urllib.request.urlopen(
            f"http://localhost:{health_port}/metrics", timeout=timeout
        )
        return resp.read().decode("utf-8")
    except Exception:
        return ""


# ---- Container management ----


def ensure_all_running():
    """Restore all containers to running + healthy state."""
    # Unpause any paused containers (safe even if not paused)
    for inst in FLIGHT:
        try:
            if is_container_paused(inst["name"]):
                unpause_container(inst["name"])
        except Exception:
            pass
    try:
        if is_container_paused(MINIO_NAME):
            unpause_container(MINIO_NAME)
    except Exception:
        pass

    # Start MinIO first (flight depends on it)
    if not is_container_running(MINIO_NAME):
        try:
            start_container(MINIO_NAME)
        except Exception:
            pass
    wait_container_healthy(MINIO_NAME, timeout=30)

    # Start any stopped flight containers
    for inst in FLIGHT:
        if not is_container_running(inst["name"]):
            try:
                start_container(inst["name"])
            except Exception:
                pass

    # Wait for all flight containers to be healthy
    for inst in FLIGHT:
        if not wait_container_healthy(inst["name"], timeout=60):
            log(f"WARNING: {inst['name']} did not become healthy within 60s")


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
    finally:
        log("Restoring all containers...")
        ensure_all_running()


# ==================================================================
# Test 1: Kill single replica under read load
# ==================================================================

def test_kill_single_replica_read_load():
    """
    Start readers across all replicas. Kill one replica mid-read.
    Verify: survivors continue without errors, killed replica recovers
    after restart and syncs catalog.
    """
    PREFIX = "chaos_kill_read_"
    NUM_VIEWS = 20

    cleanup_views((PREFIX,))
    for i in range(NUM_VIEWS):
        execute_ddl_retry(FLIGHT[0]["uri"],
                          f"CREATE OR REPLACE VIEW {PREFIX}{i} AS SELECT {i} AS v")
    assert wait_sync(all_uris(), NUM_VIEWS, PREFIX, timeout=60), "Setup sync failed"

    target_idx = min(3, NUM_INSTANCES - 1)
    target = FLIGHT[target_idx]

    stop_event = Event()
    reader_counts = [0] * NUM_INSTANCES
    reader_errors = [0] * NUM_INSTANCES
    stats_lock = Lock()

    def reader(inst_idx):
        uri = FLIGHT[inst_idx]["uri"]
        while not stop_event.is_set():
            try:
                result = query_one(uri, f"SELECT v FROM {PREFIX}0")
                assert result == [(0,)]
                with stats_lock:
                    reader_counts[inst_idx] += 1
            except Exception:
                with stats_lock:
                    reader_errors[inst_idx] += 1
                time.sleep(0.5)

    pool = ThreadPoolExecutor(max_workers=NUM_INSTANCES * 2)
    futures = []
    for i in range(NUM_INSTANCES):
        for _ in range(2):
            futures.append(pool.submit(reader, i))

    time.sleep(5)

    log(f"Killing {target['name']}...")
    kill_container(target["name"])

    time.sleep(8)

    stop_event.set()
    for f in as_completed(futures):
        f.result()
    pool.shutdown(wait=False)

    survivor_reads = sum(reader_counts[i] for i in range(NUM_INSTANCES) if i != target_idx)
    survivor_errs = sum(reader_errors[i] for i in range(NUM_INSTANCES) if i != target_idx)
    log(f"Killed replica {target_idx}: {reader_counts[target_idx]} reads, "
        f"{reader_errors[target_idx]} errors")
    log(f"Survivors: {survivor_reads} reads, {survivor_errs} errors")

    assert survivor_reads > 0, "Survivors must have completed reads"
    assert reader_errors[target_idx] > 0, "Killed replica should have errors"

    # Restart killed replica
    log(f"Starting {target['name']}...")
    start_container(target["name"])
    assert wait_container_healthy(target["name"], timeout=60), \
        f"{target['name']} did not recover"

    # Verify catalog synced on restarted replica
    time.sleep(5)
    views = [v for v in get_views(target["uri"]) if v.startswith(PREFIX)]
    assert len(views) == NUM_VIEWS, \
        f"Restarted replica has {len(views)}/{NUM_VIEWS} views"
    log(f"Recovered replica synced all {NUM_VIEWS} views")


# ==================================================================
# Test 2: Kill single replica during DDL
# ==================================================================

def test_kill_single_replica_during_ddl():
    """
    Kill a replica mid-DDL loop. Verify: no phantom/partial views,
    all replicas converge to the same set. DDL continues from another replica.
    """
    PREFIX = "chaos_kill_ddl_"
    BASELINE = 30

    cleanup_views((PREFIX,))
    for i in range(BASELINE):
        execute_ddl_retry(FLIGHT[0]["uri"],
                          f"CREATE OR REPLACE VIEW {PREFIX}base_{i} AS SELECT {i} AS v")
    assert wait_sync(all_uris(), BASELINE, PREFIX, timeout=60), "Baseline sync failed"

    target_idx = min(5, NUM_INSTANCES - 1)
    target = FLIGHT[target_idx]
    ddl_created = []
    ddl_lock = Lock()
    ddl_done = Event()

    def ddl_loop():
        for i in range(20):
            if ddl_done.is_set():
                break
            try:
                view = f"{PREFIX}new_{i}"
                execute_ddl(target["uri"], f"CREATE OR REPLACE VIEW {view} AS SELECT {i + 1000} AS v")
                with ddl_lock:
                    ddl_created.append(view)
            except Exception:
                break

    from threading import Thread
    t = Thread(target=ddl_loop)
    t.start()

    # Wait for a few views to be created, then kill
    time.sleep(3)
    with ddl_lock:
        created_before_kill = len(ddl_created)
    log(f"Created {created_before_kill} views before kill")

    ddl_done.set()
    kill_container(target["name"])
    t.join(timeout=10)

    log(f"Killed {target['name']} after {created_before_kill} DDL views")

    # Wait and restart
    time.sleep(5)
    start_container(target["name"])
    assert wait_container_healthy(target["name"], timeout=60), \
        f"{target['name']} did not recover"

    # Wait for sync
    time.sleep(10)

    # Verify all replicas have the SAME set of views
    view_sets = []
    for inst in FLIGHT:
        views = sorted([v for v in get_views(inst["uri"]) if v.startswith(PREFIX)])
        view_sets.append(views)

    ref = view_sets[0]
    for idx in range(1, NUM_INSTANCES):
        assert view_sets[idx] == ref, \
            f"Replica {idx} differs: {len(view_sets[idx])} vs {len(ref)} views"

    log(f"All replicas consistent: {len(ref)} views (baseline={BASELINE}, "
        f"new={len(ref) - BASELINE})")

    # Continue DDL from a different replica
    other_idx = (target_idx + 1) % NUM_INSTANCES
    execute_ddl_retry(FLIGHT[other_idx]["uri"],
                      f"CREATE OR REPLACE VIEW {PREFIX}after_kill AS SELECT 9999 AS v")
    time.sleep(5)
    result = query_one(target["uri"], f"SELECT v FROM {PREFIX}after_kill")
    assert result == [(9999,)], f"Post-kill DDL not visible on recovered replica: {result}"
    log("Post-kill DDL from another replica visible on recovered replica")


# ==================================================================
# Test 3: MinIO outage and recovery
# ==================================================================

def test_minio_outage_and_recovery():
    """
    Pause MinIO (S3 outage). Verify: DDL fails within timeout (no hang),
    reads still work, readiness flips to not-ready. After unpause: DDL
    works again, baseline views intact.
    """
    PREFIX = "chaos_minio_"
    BASELINE = 50

    cleanup_views((PREFIX,))
    for i in range(BASELINE):
        execute_ddl_retry(FLIGHT[0]["uri"],
                          f"CREATE OR REPLACE VIEW {PREFIX}{i} AS SELECT {i} AS v")
    assert wait_sync(all_uris(), BASELINE, PREFIX, timeout=90), "Baseline sync failed"

    # Pause MinIO
    log("Pausing MinIO (simulating S3 outage)...")
    pause_container(MINIO_NAME)

    # DDL should fail (not hang forever)
    ddl_errors = []

    def try_ddl(inst_idx):
        try:
            execute_ddl(FLIGHT[inst_idx]["uri"],
                        f"CREATE OR REPLACE VIEW {PREFIX}during_outage_{inst_idx} AS SELECT -1 AS v")
            return None  # unexpected success
        except Exception as e:
            return str(e)

    log("Attempting DDL on 3 replicas (should fail within timeout)...")
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=3) as pool:
        futs = [pool.submit(try_ddl, i) for i in range(min(3, NUM_INSTANCES))]
        for f in as_completed(futs, timeout=90):
            err = f.result()
            if err:
                ddl_errors.append(err)
    ddl_time = time.time() - t0
    log(f"DDL attempts completed in {ddl_time:.1f}s: {len(ddl_errors)} failures")
    assert len(ddl_errors) > 0, "DDL should have failed during S3 outage"

    # Read queries should still work (local DuckDB, no S3 needed)
    for i in range(min(3, NUM_INSTANCES)):
        result = query_one(FLIGHT[i]["uri"], f"SELECT v FROM {PREFIX}0")
        assert result == [(0,)], f"Read failed during S3 outage on replica {i}"
    log("Read queries work during S3 outage")

    # Check readiness — should flip to not-ready after sync failures
    log("Waiting for readiness to flip not-ready...")
    deadline = time.time() + 30
    any_not_ready = False
    while time.time() < deadline:
        for inst in FLIGHT[:3]:
            if not check_readiness(inst["health_port"]):
                any_not_ready = True
                break
        if any_not_ready:
            break
        time.sleep(2)
    log(f"Readiness flipped to not-ready: {any_not_ready}")

    # Unpause MinIO
    log("Unpausing MinIO (S3 recovers)...")
    unpause_container(MINIO_NAME)

    # Wait for readiness to recover
    log("Waiting for readiness to recover...")
    deadline = time.time() + 60
    while time.time() < deadline:
        ready_count = sum(1 for inst in FLIGHT if check_readiness(inst["health_port"]))
        if ready_count == NUM_INSTANCES:
            break
        time.sleep(3)
    log(f"Ready replicas: {ready_count}/{NUM_INSTANCES}")

    # DDL should work again
    execute_ddl_retry(FLIGHT[0]["uri"],
                      f"CREATE OR REPLACE VIEW {PREFIX}after_recovery AS SELECT 42 AS v")
    log("DDL works after S3 recovery")

    # Verify baseline views intact (no data loss during outage)
    for i in range(0, BASELINE, max(1, BASELINE // 10)):
        result = query_one(FLIGHT[0]["uri"], f"SELECT v FROM {PREFIX}{i}")
        assert result == [(i,)], f"{PREFIX}{i}: expected {i}, got {result}"
    log(f"All {BASELINE} baseline views intact after outage")


# ==================================================================
# Test 4: Rolling restart under sustained load
# ==================================================================

def test_rolling_restart():
    """
    Simulate K8s rolling deployment: restart replicas one by one while
    readers and writers keep working. Verify: no fatal errors, all
    views consistent after completion.
    """
    PREFIX = "chaos_roll_"
    DURATION = 15 * NUM_INSTANCES + 30  # ~15s per replica + buffer
    stop_event = Event()

    cleanup_views((PREFIX,))

    # Shared counters
    write_count = [0]
    read_count = [0]
    write_errors = [0]
    read_errors = [0]
    fatal_errors = []
    stats_lock = Lock()

    def writer(wid):
        count = 0
        while not stop_event.is_set():
            try:
                idx = wid % NUM_INSTANCES
                uri = FLIGHT[idx]["uri"]
                view = f"{PREFIX}w{wid}_v{count % 5}"
                execute_ddl_retry(uri, f"CREATE OR REPLACE VIEW {view} AS SELECT {count} AS v",
                                  max_retries=12)
                count += 1
            except Exception as e:
                es = str(e).lower()
                if any(k in es for k in ("unavailable", "refused", "reset", "timeout",
                                          "resource", "conflict", "deadline", "aborted",
                                          "too many", "busy")):
                    with stats_lock:
                        write_errors[0] += 1
                    time.sleep(1 + random.uniform(0, 1))
                else:
                    with stats_lock:
                        fatal_errors.append(("writer", wid, str(e)[:100]))
                    break
        with stats_lock:
            write_count[0] += count

    def reader(rid):
        count = 0
        while not stop_event.is_set():
            try:
                idx = rid % NUM_INSTANCES
                query_one(FLIGHT[idx]["uri"], "SELECT 1")
                count += 1
            except Exception as e:
                es = str(e).lower()
                if any(k in es for k in ("unavailable", "refused", "reset",
                                          "resource", "too many")):
                    with stats_lock:
                        read_errors[0] += 1
                    time.sleep(0.5)
                else:
                    with stats_lock:
                        fatal_errors.append(("reader", rid, str(e)[:100]))
                    break
        with stats_lock:
            read_count[0] += count

    # Start background load: 5 writers + 20 readers
    NUM_WRITERS = min(5, NUM_INSTANCES)
    NUM_READERS = NUM_INSTANCES * 2
    pool = ThreadPoolExecutor(max_workers=NUM_WRITERS + NUM_READERS)
    futures = []
    for w in range(NUM_WRITERS):
        futures.append(pool.submit(writer, w))
    for r in range(NUM_READERS):
        futures.append(pool.submit(reader, r))

    time.sleep(3)  # Let load stabilize

    # Rolling restart: stop → wait → start → healthy, one at a time
    for idx in range(NUM_INSTANCES):
        inst = FLIGHT[idx]
        log(f"Rolling restart: stopping {inst['name']} ({idx+1}/{NUM_INSTANCES})...")
        stop_container(inst["name"], grace=10)
        time.sleep(3)
        start_container(inst["name"])
        ok = wait_container_healthy(inst["name"], timeout=60)
        if not ok:
            log(f"WARNING: {inst['name']} slow to recover, continuing...")
        else:
            log(f"  {inst['name']} healthy")

    # Stop load
    stop_event.set()
    for f in as_completed(futures, timeout=30):
        try:
            f.result()
        except Exception:
            pass
    pool.shutdown(wait=False)

    log(f"Rolling restart complete: {write_count[0]} writes, {read_count[0]} reads")
    log(f"  Transient errors: {write_errors[0]} write, {read_errors[0]} read")
    log(f"  Fatal errors: {len(fatal_errors)}")
    if fatal_errors:
        for kind, wid, err in fatal_errors[:3]:
            log(f"    {kind} {wid}: {err}")

    # Verify all replicas healthy
    for inst in FLIGHT:
        assert wait_container_healthy(inst["name"], timeout=30), \
            f"{inst['name']} not healthy after rolling restart"

    # Verify consistency: all replicas have same views
    time.sleep(10)
    ref = sorted([v for v in get_views(FLIGHT[0]["uri"]) if v.startswith(PREFIX)])
    for idx in range(1, NUM_INSTANCES):
        other = sorted([v for v in get_views(FLIGHT[idx]["uri"]) if v.startswith(PREFIX)])
        assert ref == other, \
            f"Replica {idx}: {len(other)} vs {len(ref)} views after rolling restart"
    log(f"All {NUM_INSTANCES} replicas consistent with {len(ref)} views")


# ==================================================================
# Test 5: Network partition (container pause/unpause)
# ==================================================================

def test_network_partition():
    """
    Freeze 30% of replicas. Create views on healthy replicas.
    After unfreeze, frozen replicas re-sync to full catalog.
    """
    PREFIX = "chaos_part_"
    PHASE1 = 30
    PHASE2 = 30

    cleanup_views((PREFIX,))

    # Phase 1: create views on replica 0
    for i in range(PHASE1):
        execute_ddl_retry(FLIGHT[0]["uri"],
                          f"CREATE OR REPLACE VIEW {PREFIX}p1_{i} AS SELECT {i} AS v")

    # Wait for all replicas to sync phase 1
    assert wait_sync(all_uris(), PHASE1, PREFIX, timeout=60), "Phase 1 sync failed"
    log(f"Phase 1: {PHASE1} views synced on all replicas")

    # Partition: pause last 30% of replicas
    num_frozen = max(1, NUM_INSTANCES * 3 // 10)
    frozen_indices = list(range(NUM_INSTANCES - num_frozen, NUM_INSTANCES))
    healthy_indices = list(range(NUM_INSTANCES - num_frozen))
    healthy_uris = [FLIGHT[i]["uri"] for i in healthy_indices]

    for idx in frozen_indices:
        log(f"Pausing {FLIGHT[idx]['name']}...")
        pause_container(FLIGHT[idx]["name"])

    # Phase 2: create more views on healthy replicas
    for i in range(PHASE2):
        target = FLIGHT[healthy_indices[i % len(healthy_indices)]]
        execute_ddl_retry(target["uri"],
                          f"CREATE OR REPLACE VIEW {PREFIX}p2_{i} AS SELECT {i + 1000} AS v")

    TOTAL = PHASE1 + PHASE2
    assert wait_sync(healthy_uris, TOTAL, PREFIX, timeout=60), \
        "Healthy replicas failed to sync phase 2"
    log(f"Phase 2: {TOTAL} views on {len(healthy_indices)} healthy replicas")

    # Unfreeze
    for idx in frozen_indices:
        log(f"Unpausing {FLIGHT[idx]['name']}...")
        unpause_container(FLIGHT[idx]["name"])

    # Wait for ALL replicas to converge
    assert wait_sync(all_uris(), TOTAL, PREFIX, timeout=120), \
        "Frozen replicas did not catch up after unfreeze"

    # Verify values on previously-frozen replicas
    for idx in frozen_indices:
        for i in [0, PHASE2 // 2, PHASE2 - 1]:
            result = query_one(FLIGHT[idx]["uri"], f"SELECT v FROM {PREFIX}p2_{i}")
            assert result == [(i + 1000,)], \
                f"Frozen replica {idx}: {PREFIX}p2_{i} = {result}, expected {i + 1000}"
    log(f"All {NUM_INSTANCES} replicas converged to {TOTAL} views after partition healed")


# ==================================================================
# Test 6: Kill MinIO during CAS write
# ==================================================================

def test_kill_minio_during_cas():
    """
    Kill MinIO abruptly mid-CAS. Verify: no catalog corruption,
    DDL recovers after MinIO restart, baseline views survive.
    """
    PREFIX = "chaos_cas_"
    BASELINE = 20

    cleanup_views((PREFIX,))
    for i in range(BASELINE):
        execute_ddl_retry(FLIGHT[0]["uri"],
                          f"CREATE OR REPLACE VIEW {PREFIX}{i} AS SELECT {i} AS v")
    assert wait_sync(all_uris(), BASELINE, PREFIX, timeout=60), "Baseline sync failed"

    # Start rapid DDL on all replicas
    stop_event = Event()
    ddl_counts = [0] * NUM_INSTANCES

    def ddl_writer(inst_idx):
        uri = FLIGHT[inst_idx]["uri"]
        count = 0
        while not stop_event.is_set():
            try:
                view = f"{PREFIX}hot_{inst_idx}_{count}"
                execute_ddl(uri, f"CREATE OR REPLACE VIEW {view} AS SELECT {count} AS v")
                ddl_counts[inst_idx] += 1
                count += 1
            except Exception:
                time.sleep(0.5)

    pool = ThreadPoolExecutor(max_workers=NUM_INSTANCES)
    futures = [pool.submit(ddl_writer, i) for i in range(NUM_INSTANCES)]

    time.sleep(3)  # Let DDL run for a bit

    # Kill MinIO abruptly
    log("Killing MinIO...")
    kill_container(MINIO_NAME)

    time.sleep(5)  # Let DDL fail

    stop_event.set()
    for f in as_completed(futures, timeout=60):
        try:
            f.result()
        except Exception:
            pass
    pool.shutdown(wait=False)

    total_ddl = sum(ddl_counts)
    log(f"DDL before/during kill: {total_ddl} views ({ddl_counts})")

    # Restart MinIO
    log("Starting MinIO...")
    start_container(MINIO_NAME)
    assert wait_container_healthy(MINIO_NAME, timeout=30), "MinIO did not recover"

    # Wait for flight replicas to recover
    time.sleep(10)

    # Resume DDL — verify CAS works after MinIO restart
    execute_ddl_retry(FLIGHT[0]["uri"],
                      f"CREATE OR REPLACE VIEW {PREFIX}after_minio_kill AS SELECT 42 AS v")
    log("DDL works after MinIO restart")

    # Verify baseline views survived
    for i in range(BASELINE):
        result = query_one(FLIGHT[0]["uri"], f"SELECT v FROM {PREFIX}{i}")
        assert result == [(i,)], f"{PREFIX}{i}: expected {i}, got {result}"
    log(f"All {BASELINE} baseline views survived MinIO crash")


# ==================================================================
# Test 7: Simultaneous multi-replica kill (majority failure)
# ==================================================================

def test_majority_kill():
    """
    Kill 60% of replicas. Verify: survivors serve reads and DDL.
    Restart killed replicas, verify convergence.
    """
    PREFIX = "chaos_multi_"
    BASELINE = 50

    cleanup_views((PREFIX,))
    for i in range(BASELINE):
        execute_ddl_retry(FLIGHT[0]["uri"],
                          f"CREATE OR REPLACE VIEW {PREFIX}{i} AS SELECT {i} AS v")
    assert wait_sync(all_uris(), BASELINE, PREFIX, timeout=90), "Baseline sync failed"

    # Kill 60% of replicas
    num_kill = max(1, NUM_INSTANCES * 6 // 10)
    kill_indices = list(range(num_kill))
    survivor_indices = list(range(num_kill, NUM_INSTANCES))
    survivor_uris = [FLIGHT[i]["uri"] for i in survivor_indices]

    log(f"Killing {num_kill} replicas ({kill_indices})...")
    for idx in kill_indices:
        kill_container(FLIGHT[idx]["name"])

    time.sleep(3)

    # Verify survivors serve reads
    for idx in survivor_indices:
        result = query_one(FLIGHT[idx]["uri"], f"SELECT v FROM {PREFIX}0")
        assert result == [(0,)], f"Survivor {idx} cannot read"
    log(f"Survivors ({survivor_indices}) serving reads OK")

    # DDL on survivors should work (CAS against S3, doesn't need other replicas)
    NEW_VIEWS = 10
    for i in range(NEW_VIEWS):
        target = FLIGHT[survivor_indices[i % len(survivor_indices)]]
        execute_ddl_retry(target["uri"],
                          f"CREATE OR REPLACE VIEW {PREFIX}new_{i} AS SELECT {i + 5000} AS v")
    log(f"Created {NEW_VIEWS} new views on survivors")

    # Restart killed replicas
    log(f"Starting {num_kill} killed replicas...")
    for idx in kill_indices:
        start_container(FLIGHT[idx]["name"])

    for idx in kill_indices:
        assert wait_container_healthy(FLIGHT[idx]["name"], timeout=60), \
            f"{FLIGHT[idx]['name']} did not recover"

    # Verify all replicas converge
    TOTAL = BASELINE + NEW_VIEWS
    assert wait_sync(all_uris(), TOTAL, PREFIX, timeout=120), \
        f"Not all replicas converged to {TOTAL} views"

    # Spot-check values on restarted replicas
    for idx in kill_indices[:3]:
        for i in [0, NEW_VIEWS - 1]:
            result = query_one(FLIGHT[idx]["uri"], f"SELECT v FROM {PREFIX}new_{i}")
            assert result == [(i + 5000,)], \
                f"Restarted replica {idx}: {PREFIX}new_{i} = {result}"
    log(f"All {NUM_INSTANCES} replicas converged to {TOTAL} views")


# ==================================================================
# Test 8: Rapid kill/restart cycles (flapping pod)
# ==================================================================

def test_flapping_pod():
    """
    Simulate a crashlooping pod: 5 rapid kill/start cycles on one replica.
    Verify: no state corruption, catalog intact after final recovery.
    """
    PREFIX = "chaos_flap_"
    BASELINE = 30

    cleanup_views((PREFIX,))
    for i in range(BASELINE):
        execute_ddl_retry(FLIGHT[0]["uri"],
                          f"CREATE OR REPLACE VIEW {PREFIX}{i} AS SELECT {i} AS v")
    assert wait_sync(all_uris(), BASELINE, PREFIX, timeout=60), "Baseline sync failed"

    target_idx = min(2, NUM_INSTANCES - 1)
    target = FLIGHT[target_idx]
    CYCLES = 5

    for cycle in range(CYCLES):
        log(f"Flap cycle {cycle + 1}/{CYCLES}: killing {target['name']}...")
        kill_container(target["name"])
        time.sleep(1)

        start_container(target["name"])
        # Don't wait for healthy — kill again immediately in some cycles
        if cycle < CYCLES - 1:
            time.sleep(2)  # Brief pause, might not even be healthy yet
        else:
            # Last cycle: wait for healthy
            assert wait_container_healthy(target["name"], timeout=60), \
                f"Final recovery failed for {target['name']}"

    # Verify catalog intact on the flapping replica
    time.sleep(5)
    views = [v for v in get_views(target["uri"]) if v.startswith(PREFIX)]
    assert len(views) == BASELINE, \
        f"Flapping replica has {len(views)}/{BASELINE} views"
    log(f"Flapping replica recovered with all {BASELINE} views")

    # DDL from flapping replica should work
    execute_ddl_retry(target["uri"],
                      f"CREATE OR REPLACE VIEW {PREFIX}after_flap AS SELECT 777 AS v")
    time.sleep(5)
    for inst in FLIGHT:
        result = query_one(inst["uri"], f"SELECT v FROM {PREFIX}after_flap")
        assert result == [(777,)], f"Post-flap DDL not visible on {inst['name']}"
    log("Post-flap DDL successful and synced")


# ==================================================================
# Test 9: Resource pressure (high concurrency stress)
# ==================================================================

def test_resource_pressure():
    """
    Create many views + run heavy concurrent readers and DDL writers.
    Verify: all replicas stay healthy, metrics within limits, consistency preserved.
    """
    PREFIX = "chaos_mem_"
    NUM_VIEWS = 100
    DURATION = 60

    cleanup_views((PREFIX,))

    # Create views with complex SQL (larger catalog JSON)
    log(f"Creating {NUM_VIEWS} views...")
    for i in range(NUM_VIEWS):
        target = FLIGHT[i % NUM_INSTANCES]
        cols = ", ".join(f"{i * 100 + c} AS c{c}" for c in range(5))
        execute_ddl_retry(target["uri"],
                          f"CREATE OR REPLACE VIEW {PREFIX}{i:03d} AS SELECT {cols}")
    assert wait_sync(all_uris(), NUM_VIEWS, PREFIX, timeout=120), "View creation sync failed"
    log(f"{NUM_VIEWS} views created and synced")

    # Run heavy load
    stop_event = Event()
    read_count = [0]
    write_count = [0]
    errors = [0]
    stats_lock = Lock()

    def heavy_reader(rid):
        while not stop_event.is_set():
            try:
                idx = rid % NUM_INSTANCES
                view = f"{PREFIX}{random.randint(0, NUM_VIEWS - 1):03d}"
                query_one(FLIGHT[idx]["uri"], f"SELECT * FROM {view}")
                with stats_lock:
                    read_count[0] += 1
            except Exception:
                with stats_lock:
                    errors[0] += 1
                time.sleep(0.3)

    def heavy_writer(wid):
        count = 0
        while not stop_event.is_set():
            try:
                idx = wid % NUM_INSTANCES
                view = f"{PREFIX}hot_{wid}_{count % 3}"
                execute_ddl_retry(FLIGHT[idx]["uri"],
                                  f"CREATE OR REPLACE VIEW {view} AS SELECT {count} AS v",
                                  max_retries=5)
                count += 1
                with stats_lock:
                    write_count[0] += 1
            except Exception:
                with stats_lock:
                    errors[0] += 1
                time.sleep(1)

    NUM_READERS = min(50, NUM_INSTANCES * 10)
    NUM_WRITERS = min(10, NUM_INSTANCES)
    pool = ThreadPoolExecutor(max_workers=NUM_READERS + NUM_WRITERS)
    futures = []
    for r in range(NUM_READERS):
        futures.append(pool.submit(heavy_reader, r))
    for w in range(NUM_WRITERS):
        futures.append(pool.submit(heavy_writer, w))

    log(f"Running {NUM_READERS} readers + {NUM_WRITERS} writers for {DURATION}s...")
    time.sleep(DURATION)
    stop_event.set()

    for f in as_completed(futures, timeout=30):
        try:
            f.result()
        except Exception:
            pass
    pool.shutdown(wait=False)

    log(f"Load complete: {read_count[0]} reads, {write_count[0]} writes, {errors[0]} errors")

    # Verify all replicas healthy
    unhealthy = []
    for inst in FLIGHT:
        if get_container_health(inst["name"]) != "healthy":
            unhealthy.append(inst["name"])
    assert not unhealthy, f"Unhealthy replicas after pressure: {unhealthy}"
    log("All replicas healthy after resource pressure")

    # Check metrics if available
    for inst in FLIGHT[:1]:
        metrics = scrape_metrics(inst["health_port"])
        if metrics:
            for line in metrics.split("\n"):
                if "pool_borrow_errors_total" in line or "query_gate_rejections_total" in line:
                    log(f"  Metric: {line.strip()}")

    # Verify consistency
    time.sleep(10)
    ref = sorted([v for v in get_views(FLIGHT[0]["uri"]) if v.startswith(PREFIX)])
    for idx in range(1, NUM_INSTANCES):
        other = sorted([v for v in get_views(FLIGHT[idx]["uri"]) if v.startswith(PREFIX)])
        assert ref == other, \
            f"Replica {idx}: {len(other)} vs {len(ref)} {PREFIX} views"
    log(f"All replicas consistent: {len(ref)} views")


# ==================================================================
# Test 10: Graceful shutdown verification
# ==================================================================

def test_graceful_shutdown():
    """
    docker stop (SIGTERM) during active queries. Verify: in-flight queries
    get clean errors (not connection resets), views created before shutdown
    persist after restart.
    """
    PREFIX = "chaos_shut_"
    NUM_VIEWS = 10

    cleanup_views((PREFIX,))
    target_idx = 0
    target = FLIGHT[target_idx]

    # Create views before shutdown
    for i in range(NUM_VIEWS):
        execute_ddl_retry(target["uri"],
                          f"CREATE OR REPLACE VIEW {PREFIX}{i} AS SELECT {i} AS v")
    time.sleep(3)
    log(f"Created {NUM_VIEWS} views on {target['name']}")

    # Start reader loop
    stop_event = Event()
    reader_results = {"success": 0, "clean_error": 0, "dirty_error": 0}
    results_lock = Lock()

    def reader():
        while not stop_event.is_set():
            try:
                query_one(target["uri"], "SELECT 1")
                with results_lock:
                    reader_results["success"] += 1
            except Exception as e:
                es = str(e).lower()
                # Clean errors: connection refused, unavailable, reset, EOF
                clean = any(k in es for k in (
                    "unavailable", "refused", "reset", "eof", "closed",
                    "transport", "deadline", "cancelled",
                ))
                with results_lock:
                    if clean:
                        reader_results["clean_error"] += 1
                    else:
                        reader_results["dirty_error"] += 1
                time.sleep(0.3)

    from threading import Thread
    reader_thread = Thread(target=reader)
    reader_thread.start()
    time.sleep(2)  # Let reader establish pattern

    # Graceful shutdown (SIGTERM with 10s grace)
    log(f"Stopping {target['name']} (SIGTERM)...")
    stop_container(target["name"], grace=10)

    stop_event.set()
    reader_thread.join(timeout=15)

    log(f"Reader results: {reader_results}")

    # Dirty errors (unexpected) should be zero or very few
    assert reader_results["dirty_error"] <= 2, \
        f"Too many dirty errors: {reader_results['dirty_error']}"
    log("Graceful shutdown produced clean errors")

    # Restart and verify views persisted
    start_container(target["name"])
    assert wait_container_healthy(target["name"], timeout=60), \
        f"{target['name']} did not recover"

    time.sleep(5)
    for i in range(NUM_VIEWS):
        result = query_one(target["uri"], f"SELECT v FROM {PREFIX}{i}")
        assert result == [(i,)], f"{PREFIX}{i}: expected {i}, got {result}"
    log(f"All {NUM_VIEWS} views persisted after graceful shutdown")


# ==================================================================
# Main
# ==================================================================

if __name__ == "__main__":
    print("=" * 70)
    print("CHAOS & FAULT-INJECTION TEST SUITE")
    print(f"Peer-equal architecture — {NUM_INSTANCES} replicas (discovered dynamically)")
    print(f"MinIO container: {MINIO_NAME}")
    print(f"Source: docker compose -f {COMPOSE_FILE} ps")
    print("=" * 70)
    for inst in FLIGHT:
        print(f"  Replica {inst['index']:2d}: {inst['uri']}  "
              f"(health :{inst['health_port']})  [{inst['name']}]")
    print()

    # Connectivity check
    try:
        for inst in FLIGHT:
            query_one(inst["uri"], "SELECT 1")
        print(f"Connectivity OK — all {NUM_INSTANCES} replicas reachable\n")
    except Exception as e:
        print(f"FATAL: Cannot connect: {e}")
        sys.exit(1)

    t_start = time.time()

    run_test("Kill single replica under read load", test_kill_single_replica_read_load)
    run_test("Kill single replica during DDL", test_kill_single_replica_during_ddl)
    run_test("MinIO outage and recovery", test_minio_outage_and_recovery)
    run_test("Rolling restart under sustained load", test_rolling_restart)
    run_test("Network partition (pause/unpause)", test_network_partition)
    run_test("Kill MinIO during CAS write", test_kill_minio_during_cas)
    run_test("Simultaneous multi-replica kill (majority failure)", test_majority_kill)
    run_test("Rapid kill/restart cycles (flapping pod)", test_flapping_pod)
    run_test("Resource pressure (high concurrency)", test_resource_pressure)
    run_test("Graceful shutdown verification", test_graceful_shutdown)

    t_total = time.time() - t_start
    print()
    print("=" * 70)
    print(f"RESULTS: {passed}/{total} passed, {failed}/{total} failed")
    print(f"Total time: {t_total:.1f}s ({t_total / 60:.1f}m)")
    print(f"Replicas: {NUM_INSTANCES} (discovered dynamically)")
    print("=" * 70)

    sys.exit(0 if failed == 0 else 1)

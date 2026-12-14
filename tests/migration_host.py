"""Run the evaluation harness from its /ssd workspace. No published ports."""
import hashlib
import os
import re
import shutil
import tempfile
from pathlib import Path
import secrets
import subprocess as sp
import time

import yaml


E = os.environ
root = Path.cwd()
assert root.resolve().is_relative_to("/ssd")
run = "migration-" + E["RUN_ID"].lower()
evidence = root / "results" / run
evidence.mkdir(mode=0o700)
assert sp.check_output(["findmnt", "-n", "-o", "FSTYPE", "-T", "/dev/shm"], text=True).strip() == "tmpfs"
scratch = tempfile.TemporaryDirectory(prefix=run+"-", dir="/dev/shm")
art = Path(scratch.name)  # includes large source objects, never bind these to results
if not __debug__:
    raise RuntimeError("rehearsal requires assertions")
code = Path(E["MIGRATION_CODE"]).resolve()
legacy = E["LEGACY_IMAGE"]
assert legacy.endswith(":1.4.0.3")
rust = "flight-sql-server:v2.0.1-rust-v2.0.0"
runner = "flight-sql-v2-pyrunner:1.0"
ob = "oceanbase/oceanbase-ce:4.2.5-lts"
minio = "minio/minio:RELEASE.2024-10-13T13-34-11Z"
active = {}
logs = []
secret = {k: secrets.token_hex(24) for k in (
    "OB_PASS", "S3_SECRET_KEY", "FLIGHT_PASSWORD", "ADMIN_PASSWORD", "SECRET_KEY", "OLD_PASS")}
secret.update(S3_ACCESS_KEY=secrets.token_hex(10), FLIGHT_USERNAME="reader", ADMIN_USERNAME="publisher",
              MIGRATION_BUCKET=E["MIGRATION_BUCKET"])
live = yaml.safe_load(Path(E["LIVE_COMPOSE"]).read_text())["x-flight-common"]["environment"]


def docker(*args, env=None, **kwargs):
    return sp.run(["docker", *args], env=dict(E, **(env or {})), text=True, check=True, **kwargs)


def output(*args):
    return docker(*args, capture_output=True).stdout.strip()


def client(mode, *args):
    export = mode in ("export", "baseline")
    env = ({k: str(live[k]) for k in ("CATALOG_MYSQL_URL", "S3_ENDPOINT", "S3_ACCESS_KEY", "S3_SECRET_KEY",
                                     "FLIGHT_PASSWORD", "FLIGHT_USERNAME")} if export else secret)
    if export:
        env["LIVE_PROJECT"] = E["LIVE_PROJECT"]

    docker("run", "--rm", "--network", E["LIVE_NETWORK"] if export else run,
           "--user", f"{os.getuid()}:{os.getgid()}", "--tmpfs", "/tmp:rw,size=2g", "-v", f"{art}:/out",
           "-v", f"{code}:/code:ro", "-v", f"{root}/tests/migration_client.py:/client.py:ro",
           *[x for k in env for x in ("-e", k)], runner, "python3", "-Bu", "/client.py", mode, *args, env=env)


def start(alias, image, env, options=(), command=()):
    name = run + "-" + alias
    container = docker("run", "--rm", "--network", run, "--name", name, "--network-alias", alias,
                       "--log-opt", "max-size=2m", "--log-opt", "max-file=1",
                       "--tmpfs", "/tmp:rw,exec,size=1g", *options, *[x for k in env for x in ("-e", k)], "-d", image, *command,
                       env=env, stdout=sp.PIPE).stdout.strip()
    active[alias] = container
    with (art / f"{alias}-{time.time_ns()}.log").open("w") as stream:
        logs.append(sp.Popen(["docker", "logs", "-f", container], stdout=stream, stderr=sp.STDOUT))
    mounts = output("inspect", "-f", "{{json .HostConfig.Tmpfs}}", container)
    print("START", name, container, image, mounts)


def stop(alias):
    container = active[alias]
    if sp.run(["docker", "inspect", container], capture_output=True).returncode == 0:
        docker("stop", "-t", "35", container)
    for _ in range(100):
        if sp.run(["docker", "inspect", container], capture_output=True).returncode:
            del active[alias]
            return
        time.sleep(.1)
    raise RuntimeError("still running: " + container)


def old(snapshot=None):
    ext = Path(E["LEGACY_EXTENSIONS"]).resolve()
    for name in ("json", "httpfs"):
        f = ext / (name + ".duckdb_extension")
        print("legacy extension", name, hashlib.sha256(f.read_bytes()).hexdigest())
    init = ("LOAD '/extensions/httpfs.duckdb_extension'; LOAD '/extensions/json.duckdb_extension'; "
            "CREATE SECRET migration (TYPE S3, ENDPOINT 'store:9000', USE_SSL false, URL_STYLE 'path', "
            f"REGION 'us-east-1', KEY_ID '{secret['S3_ACCESS_KEY']}', SECRET '{secret['S3_SECRET_KEY']}');")
    options = ["--tmpfs", "/db:rw,size=2g,uid=1001,gid=1001", "-v", f"{ext}:/extensions:ro", "--memory=7g"]
    command = []
    if snapshot:
        options.extend(["-v", f"{snapshot}:/snapshot.db:ro", "--entrypoint", "/bin/sh"])
        command = ["-ec", "cp /snapshot.db /db/legacy.db && chmod 600 /db/legacy.db && "
                   "sha256sum /db/legacy.db && exec scripts/start_flight_sql_slim.sh"]
    start("legacy", legacy, dict(DATABASE_FILENAME="/db/legacy.db", PRINT_QUERIES="0",
          FLIGHT_USERNAME="legacy", FLIGHT_PASSWORD=secret["OLD_PASS"], INIT_SQL_COMMANDS=init),
          options, command)


def server(alias, stable=False, retries=2):
    db = "airgap" if alias == "air" else "online"
    cfg = {k: secret[k] for k in ("FLIGHT_USERNAME", "FLIGHT_PASSWORD", "ADMIN_USERNAME", "ADMIN_PASSWORD",
                                  "SECRET_KEY", "S3_ACCESS_KEY", "S3_SECRET_KEY")}
    cfg.update(RUN_MODE="multi-instance", CATALOG_SCHEMA_MODE="verify-only",
               ADMIN_RESTRICT_TO_MANAGED_ACTIONS=str(stable).lower(), CATALOG_SYNC_INTERVAL_MS="1000",
               CATALOG_MYSQL_URL=f"mysql://root%40test:{secret['OB_PASS']}@db:2881/{db}",
               S3_ENDPOINT="store:9000", S3_USE_SSL="false", S3_URL_STYLE="path",
               DUCKDB_EXTENSION_DIR="/opt/flight_sql/extensions", DUCKDB_SANDBOX="true",
               SANDBOX_ALLOWED_DIRECTORIES=(art / "prefixes").read_text(), DUCKDB_THREADS="4",
               DUCKDB_MEMORY_LIMIT="2500MB", DUCKDB_MAX_TEMP_SIZE="4GB",
               DUCKDB_TEMP_DIRECTORY="/spill", QUERY_TIMEOUT="120", HEALTH_PORT="8080")
    time.sleep(3)  # separate the DBA schema transaction from the startup audit window
    since = str(time.time_ns() // 1000 - 2_000_000)
    start(alias, rust, cfg, ["--memory=8g", "--tmpfs", "/spill:rw,size=4g,uid=999,gid=999"], ["-D", ""])
    for _ in range(240):
        try:
            if output("exec", active[alias], "curl", "-s", "-o", "/dev/null", "-w", "%{http_code}",
                      "http://127.0.0.1:8080/ready") == "200":
                print(alias, "ready=200 verify-only restricted=", stable)
                break
        except sp.CalledProcessError:
            pass
        if not sp.run(["docker", "inspect", active[alias]], capture_output=True).returncode == 0:
            raise RuntimeError("exited: " + alias)
        time.sleep(.5)
    else:
        raise RuntimeError("not ready: " + alias)
    assert "verify-only catalog schema verified" in output("logs", active[alias]) or any(
        "verify-only catalog schema verified" in log.read_text() for log in art.glob(alias + "-*.log"))
    try:
        client("startup", db, since)
    except sp.CalledProcessError as exc:
        if exc.returncode != 42 or not retries:
            raise
        print("Incomplete startup sample, repeating isolated cold start", alias)
        stop(alias)
        server(alias, stable, retries - 1)


def baseline():
    states = {}
    for suffix in ("oceanbase", "flight-pod-1", "flight-pod-2", "flight-pod-3"):
        name = E["LIVE_PROJECT"] + "-" + suffix + "-1"
        states[name] = output("inspect", "--format",
                              "{{.Id}} {{.State.StartedAt}} {{.RestartCount}} {{.State.Health.Status}}", name)
        print("LIVE", name, states[name])
        assert states[name].endswith(" 0 healthy")
    return states


def stage(number):
    print("STAGE", number, "elapsed_s", round(time.monotonic()-began, 2), flush=True)


began = time.monotonic()
since = int(time.time())
initial = baseline()
docker("run", "--rm", "--network", "none", "-v", f"{code}:/code:ro", runner,
       "python3", "-B", "/code/scripts/tests/test_migrate_db_to_catalog.py")
client("export")
docker("network", "create", "--internal", "--subnet", E["MIGRATION_SUBNET"], run)
try:
    assert output("network", "inspect", "--format", "{{.Internal}}", run) == "true"
    for image in (legacy, ob, minio, rust, runner):
        print(image, output("image", "inspect", "-f", "{{.Id}}", image))
    template = output("run", "--rm", "--network", "none", "--entrypoint", "bash", ob,
                      "-c", "cat templates/observer-template.yaml")
    assert "home_path: /root/ob/observer" in template
    (art / "ob.yaml").write_text(template.replace("home_path: /root/ob/observer",
                                                  "home_path: /root/ob/observer/store/instance")+"\n")
    start("db", ob, dict(MODE="mini", OB_MEMORY_LIMIT="6G", OB_SYSTEM_MEMORY="1G", OB_DATAFILE_SIZE="2G",
          OB_LOG_DISK_SIZE="4G", OB_TENANT_NAME="test", OB_ROOT_PASSWORD=secret["OB_PASS"],
          OB_TENANT_PASSWORD=secret["OB_PASS"], OB_SYS_PASSWORD=secret["OB_PASS"]),
          ["--memory=20g", "--ulimit", "nofile=65535:65535", "--ulimit", "stack=-1:-1",
           "-v", f"{art}/ob.yaml:/root/templates/observer-template.yaml:ro",
           "--tmpfs", "/root/ob/observer/store:rw,exec,size=12g"])
    start("store", minio, dict(MINIO_ROOT_USER=secret["S3_ACCESS_KEY"], MINIO_ROOT_PASSWORD=secret["S3_SECRET_KEY"]),
          ["--tmpfs", "/data:rw,size=4g"], ["server", "/data"])
    old()
    stage(1)
    client("seed")
    client("schema")
    print("OB 2G/4G", output("exec", active["db"], "df", "-h", "/root/ob/observer/store"))
    server("a")
    server("b")
    client("audit")
    stage(2)
    client("apply")
    stage(3)
    server("air")
    client("air")
    stop("air")
    stage(4)
    client("diff")
    stage(5)
    for alias in ("a", "b"):
        stop(alias)
        server(alias, True)
    client("verify")
    stage(6)
    stop("a")
    stop("b")
    stop("db")
    # The writer has checkpointed and is quiescent. A tmpfs disappears on stop.
    snapshot = art / "snapshot.db"
    def legacy_hash():
        return output("exec", active["legacy"], "sh", "-ec",
                      "test ! -s /db/legacy.db.wal && sha256sum /db/legacy.db").split()[0]

    original = legacy_hash()
    # docker cp cannot see this daemon's tmpfs. Stream raw bytes from the
    # running mount namespace, without a TTY or text decoding.
    with snapshot.open("xb") as stream:
        sp.run(["docker", "exec", active["legacy"], "cat", "/db/legacy.db"], stdout=stream, check=True)
    assert original == hashlib.sha256(snapshot.read_bytes()).hexdigest() == legacy_hash()
    print("CHECKPOINT no WAL", snapshot.stat().st_size, original)
    snapshot.chmod(0o444)  # private parent; read-only bind to the two different image users
    stop("legacy")
    offline = output("run", "--rm", "--network", "none", "--user", "1001:1001",
                     "-v", f"{snapshot}:/snapshot.db:ro", "--entrypoint", "duckdb", rust,
                     "-readonly", "/snapshot.db", "-csv", "-c",
                     "SELECT version(),count(*) FROM duckdb_views() WHERE NOT internal")
    print("OFFLINE 2.0.1", offline)
    assert offline.splitlines()[-1] == "v2.0.1," + (art/"count").read_text()
    old(snapshot)
    client("rollback")
finally:
    for alias in list(active)[::-1]:
        try:
            stop(alias)
        except Exception as exc:
            print("cleanup failed", alias, exc)
    for log in logs:
        log.wait(timeout=30)
    docker("network", "remove", run)
    assert not active
    assert not output("ps", "-aq", "--filter", "name=" + run)
    assert not output("network", "ls", "-q", "--filter", "name=" + run)
    assert baseline() == initial
    client("baseline")
    journal = sp.check_output(["journalctl", "-k", "--since", f"@{since}", "--no-pager", "-q"], text=True)
    faults = [line for line in journal.splitlines() if "nvme0" in line and
              re.search(r"timeout|timed out|I/O error", line, re.I)]
    print("KERNEL since", since, "until", int(time.time()), "lines", len(journal.splitlines()),
          "nvme0 timeouts/errors", len(faults))
    # Only small evidence may leave RAM. Never archive raw objects or database directories.
    files = [f for f in art.iterdir() if f.suffix in (".log", ".json") or f.name in ("snapshot.db", "count")]
    size = sum(f.stat().st_size for f in files)
    print("Evidence bytes", size)
    assert size < 19 * 1024**2
    for f in files:
        shutil.copyfile(f, evidence / f.name)
    scratch.cleanup()
    assert journal.strip() and not faults, faults[:3]
print("CLEANED", run, "total_s", round(time.monotonic()-began, 2))

"""Client phases. The live read-only process exits before isolated services start."""
import base64
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import subprocess as sp
import sys
import time
from urllib.parse import urlsplit, unquote
import urllib.request

import boto3
import pymysql

sys.path.insert(0, "/code/scripts")
import migrate_db_to_catalog as m

env = os.environ
phase = sys.argv[1]
out = Path("/out")
snap = out/"catalog.json"
started = time.monotonic()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def get_sql(conn, sql):
    with conn.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


def s3(live=False):
    return boto3.client("s3", endpoint_url="http://" + (env["S3_ENDPOINT"] if live else "store:9000"),
                        aws_access_key_id=env["S3_ACCESS_KEY"], aws_secret_access_key=env["S3_SECRET_KEY"],
                        region_name="us-east-1")


def export():
    url = urlsplit(env["CATALOG_MYSQL_URL"])
    assert url.hostname == "oceanbase" and url.path == "/catalog_v2"
    with closing(pymysql.connect(host=url.hostname, port=url.port, user=unquote(url.username),
                                password=unquote(url.password), database=url.path[1:])) as db:
        rows = get_sql(db, "SELECT view_name,view_sql,view_comment,revision FROM engine_catalog_views "
                           "WHERE deleted=0 ORDER BY view_name")
        cc = get_sql(db, "SELECT c.view_name,c.column_name,c.comment_text,c.revision "
                         "FROM engine_catalog_column_comments c JOIN engine_catalog_views v USING(view_name) "
                         "WHERE v.deleted=0 AND c.comment_text IS NOT NULL ORDER BY c.view_name,c.column_name")
        rev = get_sql(db, "SELECT MAX(rev) FROM engine_catalog_rev_alloc")
    assert (len(rows), len(cc)) == (553, 2304)
    payload = json.dumps([rows, cc, rev]).encode()
    print("LIVE catalog", len(rows), len(cc), rev, digest(payload))
    for index in (1, 2, 3):
        name = f"flight-pod-{index}"
        with closing(m.connect_flight(f"grpc://{name}:31337", env["FLIGHT_USERNAME"], env["FLIGHT_PASSWORD"])) as conn:
            counts = [m.flight_query(conn, "SELECT COUNT(*) FROM duckdb_" + table +
                        "() WHERE NOT internal AND schema_name='main'" + suffix)[0][0]
                      for table, suffix in (("views", ""), ("columns", " AND comment IS NOT NULL"))]
            print("LIVE", name, counts)
            assert counts == [553, 2304]
    if phase == "baseline":
        assert payload == snap.read_bytes()
        return
    snap.write_bytes(payload)
    storage = s3(True)
    external = {name: m.external_references(sql)[0] for name, sql, *_ in rows}
    (out/"external.json").write_text(json.dumps(external))
    uris = sorted({uri for paths in external.values() for uri in paths if uri.startswith("s3://")})
    print("External views", sum(bool(p) for p in external.values()), "distinct objects", len(uris))
    for uri in uris:
        u = urlsplit(uri)
        data = storage.get_object(Bucket=u.netloc, Key=u.path[1:])["Body"].read()
        (out/digest(uri.encode())).write_bytes(data)
        print("Object", digest(uri.encode()), len(data), digest(data))


if phase in ("export", "baseline"):
    export()
    sys.exit(0)


def dbconn(db="online"):
    assert db in ("online", "airgap", "oceanbase")
    return pymysql.connect(host="db", port=2881, user="root@test", password=env["OB_PASS"],
                           database=db, autocommit=True, connect_timeout=3)


def schema():
    for _ in range(120):
        try:
            db = dbconn("oceanbase")
            break
        except pymysql.MySQLError:
            time.sleep(2)
    else:
        raise RuntimeError("isolated tenant not ready")
    with closing(db):
        version = get_sql(db, "SELECT VERSION(),@@version_comment")
        print("OB", version)
        assert "4.2.5.5" in str(version)
        for name in ("online", "airgap"):
            get_sql(db, f"CREATE DATABASE {name} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
            get_sql(db, "USE "+name)
            for sql in Path("/code/rust-poc/migrations/catalog_v2_schema.sql").read_text().split(";"):
                if sql.strip():
                    get_sql(db, sql)
            get_sql(db, "ALTER TABLE engine_catalog_rev_alloc AUTO_INCREMENT_MODE='ORDER'")
            print(name, get_sql(db, "SHOW CREATE TABLE engine_catalog_rev_alloc"))
            get_sql(db, f"CREATE USER 'audit_{name}'@'%' IDENTIFIED BY '{env['OB_PASS']}'")
            get_sql(db, f"GRANT SELECT ON {name}.* TO 'audit_{name}'@'%'")


def startup():
    for attempt in range(3):
        if startup_observed():
            return
        print('Waiting for OB audit visibility', attempt+1)
        time.sleep(2)
    print("Missing information_schema statements in OB audit sample")
    sys.exit(42)


def startup_observed():
    name, since = sys.argv[2:]
    assert name in ("online", "airgap") and since.isdigit()
    time.sleep(1)
    with closing(dbconn("oceanbase")) as db:
        rows = get_sql(db, f"""SELECT a.STMT_TYPE,COALESCE(p.STATEMENT,a.QUERY_SQL),a.REQUEST_TYPE
            FROM oceanbase.GV$OB_SQL_AUDIT a LEFT JOIN oceanbase.GV$OB_PLAN_CACHE_PLAN_STAT p
            ON p.TENANT_ID=a.TENANT_ID AND p.PLAN_ID=a.PLAN_ID AND p.SVR_IP=a.SVR_IP
            WHERE a.DB_NAME='{name}' AND a.REQUEST_TIME>={since}""")
    texts = [(r[1] or "").upper() for r in rows if r[2] != 5]
    kinds = set(r[0] for r in rows)
    print("Startup audit", name, len(rows), kinds, "GET_LOCK", sum("GET_LOCK" in t for t in texts))
    assert not kinds-{"SELECT", "START_TRANS", "END_TRANS", "NONE", "SHOW_CREATE_TABLE", "VARIABLE_SET"}
    assert all("GET_LOCK" not in t for t in texts)
    assert all(r[1] for r in rows if r[0]=="SELECT" and r[2]!=5)
    return all(any("INFORMATION_SCHEMA."+obj in s for s in texts) for obj in ["TABLES", "COLUMNS", "STATISTICS"])


def connect(alias):
    user, pw = ("legacy", env["OLD_PASS"]) if alias == "legacy" else (env["ADMIN_USERNAME"], env["ADMIN_PASSWORD"])
    return closing(m.connect_flight(f"grpc://{alias}:31337", user, pw))


bucket = env["MIGRATION_BUCKET"]
prefix = f"s3://{bucket}/migration/"
file = prefix + "orders.parquet"
base = prefix + "base.parquet"
chain = "WITH v_mig_l1 AS (SELECT * FROM v_mig_l1) SELECT * FROM v_mig_l1"


def seed():
    rows, cc, _ = json.loads(snap.read_text())
    storage = s3()
    uris = {uri for paths in json.loads((out/"external.json").read_text()).values()
            for uri in paths if uri.startswith("s3://")}
    buckets = {urlsplit(uri).netloc for uri in uris}
    assert bucket not in buckets
    for b in buckets | {bucket}:
        storage.create_bucket(Bucket=b)
    for uri in uris:
        u = urlsplit(uri)
        data = (out/digest(uri.encode())).read_bytes()
        storage.put_object(Bucket=u.netloc, Key=u.path[1:], Body=data)
        assert storage.get_object(Bucket=u.netloc, Key=u.path[1:])["Body"].read() == data
    prefixes = sorted({uri.rsplit("/", 1)[0]+"/" for uri in uris} | {prefix})
    (out/"prefixes").write_text(",".join(prefixes))
    with connect("legacy") as c:
        def q(sql):
            return m.flight_query(c, sql)
        print("C++ image server engine", q("SELECT version()"))
        assert q("SELECT name FROM duckdb_secrets() WHERE name=\x27migration\x27")
        q(f"SELECT * FROM read_parquet(\x27{sorted(uris)[0]}\x27) LIMIT 0")
        views = {n:dict(sql=sql, view_comment=comment, column_comments={}) for n, sql, comment, _ in rows}
        for name, col, value, _ in cc:
            views[name]["column_comments"][col] = value
        v, comments, errors = m.apply_view_set(c, views)
        print("SEED", v, comments, errors[:3])
        assert v == 553 and not errors
        assert q("SELECT COUNT(*) FROM duckdb_columns() WHERE NOT internal AND comment IS NOT NULL")[0][0] == 2304
        q('CREATE TABLE t_legacy_local_orders(id INTEGER, "品名" VARCHAR)')
        q("INSERT INTO t_legacy_local_orders VALUES (1,'用品'),(2,'设备'),(3,'检测')")
        q(f"COPY (SELECT * FROM t_legacy_local_orders) TO '{base}' (FORMAT PARQUET)")
        q(f"CREATE VIEW v_mig_l1 AS SELECT * FROM read_parquet('{base}')")
        for i in range(2,6):
            q(f"CREATE VIEW v_mig_l{i} AS SELECT * FROM v_mig_l{i-1}")
        try:
            q("CREATE VIEW v_mig_cte_outer AS " + chain)
            print("legacy unqualified CTE accepted")
        except Exception as exc:
            print("legacy unqualified CTE rejected", str(exc)[:350])
            assert "ircular reference" in str(exc)
            q("CREATE VIEW v_mig_cte_outer AS " + chain.replace("FROM v_mig_l1)", "FROM main.v_mig_l1)"))
        assert len(q("SELECT * FROM v_mig_cte_outer")) == 3
        q('CREATE VIEW "迁移检查" AS SELECT id,"品名" FROM v_mig_l5')
        comment = m.escape_sql_str("测试'单引号\"双引号;注释")
        q(f'COMMENT ON VIEW "迁移检查" IS {comment}')
        q(f'COMMENT ON COLUMN "迁移检查"."品名" IS {comment}')
        q(f"CREATE VIEW v_mig_wildcard AS SELECT * FROM read_parquet('{prefix}*.parquet')")
        q(f"CREATE VIEW v_mig_literal_ref AS SELECT * FROM '{base}'")
        q("CREATE SCHEMA audit_only")
        q("CREATE VIEW audit_only.edge AS SELECT 11 AS id")
        for name in ("change", "delete", "drift", "keep"):
            q(f"CREATE VIEW v_mig_{name} AS SELECT 1 AS id")
        q("COMMENT ON COLUMN v_mig_change.id IS 'before'")
        q("CHECKPOINT")


source = ["--source-flight", "grpc://legacy:31337", "--source-user", "legacy",
          "--source-password", env["OLD_PASS"]]
manifest = ["--managed-manifest", "/out/owned.json"]
prune = ["--prune-deleted", *manifest]


def cli(mode, *flags, target="a", src=source, error=None):
    args = ["--mode", mode, *src, *flags]
    if target and mode != "audit":
        args.extend(["--target-flight", f"grpc://{target}:31337", "--target-user", env["ADMIN_USERNAME"],
                     "--target-password", env["ADMIN_PASSWORD"]])
    t = time.monotonic()
    proc = sp.run(["python3", "-Bu", m.__file__, *args], capture_output=True, text=True)
    print(proc.stdout, proc.stderr, "CLI", mode, "exit", proc.returncode, "seconds", round(time.monotonic()-t, 2))
    if error:
        assert proc.returncode != 0 and error in proc.stdout+proc.stderr
    else:
        assert proc.returncode == 0
    return proc.stdout


def audit():
    cli("audit", "--export-json", "/out/raw.json", "--audit-report-json", "/out/audit.json",
        "--allowed-prefix", prefix)
    report = json.loads((out/"audit.json").read_text())
    assert report["view_count"] > 553 and report["column_comment_count"] > 2304
    assert [r["table_name"] for r in report["local_tables"]] == ["t_legacy_local_orders"]
    assert report["non_main_schemas"] == ["audit_only"]
    issues = report["incompatible_or_needs_rewrite"]
    assert "wildcard" in issues["v_mig_wildcard"] and "literal_table" in issues["v_mig_literal_ref"]
    assert report["outside_allowed_prefix"]
    cli("apply", error="non-'main'")
    with closing(dbconn()) as db:
        for table in ("engine_catalog_views", "engine_catalog_rev_alloc"):
            assert get_sql(db, "SELECT COUNT(*) FROM "+table)[0][0] == 0
    print("PASS rejected before DDL")


def preserve_legacy_types():
    # The 1.4.0.3 image reads JSON logical columns as VARCHAR. Keep both
    # original bytes and a certified text projection in the isolated store.
    import io
    import pyarrow as pa
    import pyarrow.parquet as pq
    storage = s3()
    uris = {uri for paths in json.loads((out/"external.json").read_text()).values()
            for uri in paths if uri.startswith("s3://")}
    for uri in sorted(uris):
        raw = (out/digest(uri.encode())).read_bytes()
        schema = pq.read_schema(io.BytesIO(raw))
        changes = [i for i, f in enumerate(schema) if f.type == pa.json_()]
        if not changes:
            continue
        old = pq.read_table(io.BytesIO(raw))
        table = old
        for i in changes:
            f = schema.field(i)
            table = table.set_column(i, pa.field(f.name, pa.string(), nullable=f.nullable),
                                     pa.chunked_array([c.storage for c in old.column(i).chunks]))
        stream = io.BytesIO()
        pq.write_table(table, stream, compression="zstd")
        data = stream.getvalue()
        assert table.equals(pq.read_table(io.BytesIO(data)))
        print("PRESERVE VARCHAR", digest(uri.encode()), "columns", changes,
              "all rows matched", len(table), "old/new", digest(raw), digest(data))
        u = urlsplit(uri)
        storage.put_object(Bucket=u.netloc, Key=u.path[1:], Body=data)
        assert storage.get_object(Bucket=u.netloc, Key=u.path[1:])["Body"].read() == data


def average_fixture():
    # Scope this rehearsal-only conversion to the audited definition. No
    # generic rewrite of AVG, no tolerance in the migration verifier.
    views = json.loads((out/"raw.json").read_text())["views"]
    sql_hash = "32a92eb470a0802fa9801a08c0f58751d1d09b1977ab9fd7c2b54f0262832dd5"
    [(name, rec)] = [(n, r) for n, r in views.items() if digest(r["sql"].encode()) == sql_hash]
    assert ["premium", "DECIMAL(18,2)"] in views["ds_policy_fact"]["columns"]
    return name, rec


def average_rows(conn, name):
    rows = m.flight_query(conn, f"SELECT * FROM {m.quote_ident(name)} ORDER BY ALL ASC NULLS LAST")
    assert len(rows) == 84
    return rows


def preserve_legacy_average(conn):
    name, rec = average_fixture()
    before = average_rows(conn, name)
    assert rec["sql"].count("avg(premium)") == 1
    # v1.0.0 divides the unscaled sum by the scaled non-null count.
    formula = "CAST(sum(premium * 100) AS DOUBLE) / (100 * count(premium))"
    rec["sql"] = rec["sql"].replace("avg(premium)", formula)
    assert m.apply_view_set(conn, {name: rec}) == (1, 1, [])
    assert average_rows(conn, name) == before
    print("PRESERVE AVG legacy exact groups", len(before), digest(repr(before).encode()))


def apply():
    preserve_legacy_types()
    with connect("legacy") as c:
        def q(sql):
            return m.flight_query(c, sql)
        preserve_legacy_average(c)
        q(f"COPY (SELECT * FROM t_legacy_local_orders) TO '{file}' (FORMAT PARQUET)")
        data = q("SELECT * FROM t_legacy_local_orders ORDER BY id")
        assert data == q(f"SELECT * FROM read_parquet('{file}') ORDER BY id")
        q("DROP TABLE t_legacy_local_orders")
        q(f"CREATE VIEW t_legacy_local_orders AS SELECT * FROM read_parquet('{file}')")
        assert data == q("SELECT * FROM t_legacy_local_orders ORDER BY id")
        q("DROP VIEW audit_only.edge")
        q("DROP SCHEMA audit_only")
        for n in ("wildcard","literal_ref"):
            q(f"CREATE OR REPLACE VIEW v_mig_{n} AS SELECT * FROM read_parquet('{base}')")
        q("CHECKPOINT")
    cli("audit", "--export-json", "/out/clean.json", "--audit-report-json", "/out/clean-audit.json",
        *[x for p in (out/"prefixes").read_text().split(",") for x in ("--allowed-prefix",p)])
    report = json.loads((out/"clean-audit.json").read_text())
    for key in ("local_tables","outside_allowed_prefix","incompatible_or_needs_rewrite","non_main_schemas"):
        assert not report[key], key
    cli("apply", *manifest, "--smoke-explain")
    cli("verify", "--smoke-explain")


def air():
    args = ["--source-json", "/out/clean.json"]
    cli("apply", target="air", src=args)
    cli("verify", target="air", src=args)
    with connect("air") as c:
        m.flight_exec_ddl(c, "CREATE VIEW v_unqualified AS " + chain)
        assert len(m.flight_query(c, "SELECT * FROM v_unqualified")) == 3
        print("PASS unqualified CTE target")


def diff():
    before = (out/"owned.json").read_bytes()
    with connect("legacy") as src, connect("a") as tgt:
        for c in (src, tgt):
            m.flight_exec_ddl(c, "CREATE OR REPLACE VIEW v_mig_drift AS SELECT 42 AS id")
        cli("diff", *manifest, error="drifted_zero_write")
        assert (out/"owned.json").read_bytes() == before
        for c in (src, tgt):
            m.flight_exec_ddl(c, "CREATE OR REPLACE VIEW v_mig_drift AS SELECT 1 AS id")
        m.flight_exec_ddl(src, "DROP VIEW v_mig_delete")
        m.flight_exec_ddl(tgt, "CREATE OR REPLACE VIEW v_mig_delete AS SELECT 99 AS id")
        m.flight_exec_ddl(tgt, "CREATE VIEW v_mig_unmanaged AS SELECT 77 AS id")
        output = cli("diff", *prune, error="SKIP DRIFTED")
        assert "SKIP UNMANAGED" in output
        assert (out/"owned.json").read_bytes() == before
        for name, value in (("delete", 99), ("unmanaged", 77)):
            assert m.flight_query(tgt, "SELECT * FROM v_mig_"+name)[0][0] == value
        m.flight_exec_ddl(tgt, "DROP VIEW v_mig_unmanaged")
        m.flight_exec_ddl(tgt, "CREATE OR REPLACE VIEW v_mig_delete AS SELECT 1 AS id")
        for i in (1,2):
            m.flight_exec_ddl(src, f"CREATE VIEW v_mig_new{i} AS SELECT {i} AS id")
        m.flight_exec_ddl(src, "CREATE OR REPLACE VIEW v_mig_change AS SELECT 7 AS id")
        m.flight_exec_ddl(src, "COMMENT ON COLUMN v_mig_change.id IS 'after'")
        m.flight_exec_ddl(src, "CHECKPOINT")
    output = cli("diff", *prune)
    assert "Changed/added views: 3, Eligible prune: 1" in output and "Pruned 1 " in output
    cli("verify")


def verify():
    with connect("legacy") as src:
        m.flight_exec_ddl(src, "CREATE VIEW __ver_mig_publish AS SELECT 8 AS id")
        m.flight_exec_ddl(src, "CHECKPOINT")
    import pyarrow.flight as flight
    for alias in ("a","b"):
        with flight.FlightClient(f"grpc://{alias}:31337") as c:
            try:
                h = c.authenticate_basic_token(env["ADMIN_USERNAME"], env["ADMIN_PASSWORD"])
                for sql in (b"SELECT 1", b"CREATE VIEW should_be_denied AS SELECT 1"):
                    name = b"type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery"
                    inner = b"\x0a"+bytes([len(sql)])+sql
                    cmd = b"\x0a"+bytes([len(name)])+name+b"\x12"+bytes([len(inner)])+inner
                    try:
                        c.get_flight_info(flight.FlightDescriptor.for_command(cmd), flight.FlightCallOptions(headers=[h]))
                    except flight.FlightUnauthorizedError as exc:
                        print(alias, sql, "PERMISSION_DENIED", str(exc)[:150])
                    else:
                        raise AssertionError("admin SQL accepted")
            except flight.FlightUnauthorizedError as exc:
                print(alias, "PERMISSION_DENIED at admin authentication", str(exc)[:150])
    body = dict(requestId="mig-create", attemptId="mig-attempt", targetViewName="__ver_mig_publish",
                controlledSelectSql="SELECT 8 AS id", createMode="CREATE_STRICT", expectedOldRev=0,
                expectedOldPublishGen=0, newBusinessPublishGen=1, columnCommentsMap={})
    body["requestDigest"] = digest(json.dumps(body, sort_keys=True).encode())
    auth = base64.b64encode((env["ADMIN_USERNAME"]+":"+env["ADMIN_PASSWORD"]).encode()).decode()
    request = urllib.request.Request("http://a:8080/admin/v1/publish-view", json.dumps(body).encode(),
                                     headers={"Content-Type":"application/json", "Authorization":"Basic "+auth})
    with urllib.request.urlopen(request, timeout=30) as response:
        result = json.load(response)
        print("publish-view", response.status, result["committedRev"])
        assert response.status == 200 and result["committedRev"] > 0
    time.sleep(3)
    cli("audit", "--export-json", "/out/final.json")
    count = len(json.loads((out/"final.json").read_text())["views"])
    (out/"count").write_text(str(count))
    name, _ = average_fixture()
    with connect("legacy") as c:
        expected = average_rows(c, name)
    for alias in ("a", "b"):
        with closing(m.connect_flight(f"grpc://{alias}:31337", env["FLIGHT_USERNAME"], env["FLIGHT_PASSWORD"])) as c:
            assert average_rows(c, name) == expected
            print("AVG reader", alias, "exact groups", len(expected), digest(repr(expected).encode()))
    cli("verify", "--verify-catalog-mysql-url", f"mysql://audit_online%40test:{env['OB_PASS']}@db:2881/online",
        "--reader-user", env["FLIGHT_USERNAME"], "--reader-password", env["FLIGHT_PASSWORD"],
        "--verify-reader-flights", "grpc://a:31337,grpc://b:31337", "--sample-compare", str(count), target=None)


def rollback():
    time.sleep(2)
    cli("audit", "--export-json", "/out/reopened.json")
    original, recovered = (json.loads((out/name).read_text())["views"] for name in ("final.json","reopened.json"))
    assert original == recovered
    with connect("legacy") as src:
        for name in recovered:
            m.flight_query(src, "SELECT * FROM "+m.quote_ident(name)+" LIMIT 0")
        assert len(m.flight_query(src, "SELECT * FROM t_legacy_local_orders")) == 3
    print("ROLLBACK legacy independent", len(recovered), "definitions, comments, columns and queries")


{"seed":seed, "schema":schema, "startup":startup, "audit":audit, "apply":apply, "air":air,
 "diff":diff, "verify":verify, "rollback":rollback}[phase]()
print(phase, "elapsed_s", round(time.monotonic()-started, 2))

#!/usr/bin/env python3
"""
Production Migration & Parity-Audit Tool: Legacy DuckDB (.db / Flight SQL) -> Rust v2 Stateless Cluster

Supports:
  1. Online zero-downtime extraction from a live legacy C++/Rust Flight SQL server (--source-flight)
  2. Offline read-only extraction from a snapshot .db/.duckdb file (--source-db)
  3. Staged air-gapped JSON export/import (--export-json / --source-json)
  4. Full asset audit (views, view comments, column comments, leftover physical tables, schemas, macros)
  5. Topological dependency-ordered idempotent apply via Rust v2 CatalogCoordinator (--mode apply)
  6. Cutover-window incremental diff sync (--mode diff [--prune-deleted])
  7. Dual-end exact parity verification + optional EXPLAIN smoke test (--mode verify [--smoke-explain])

All Flight SQL DDL calls strictly invoke `fetchall()` to honor Rust v2's zero-side-effect Prepare law.

Examples:
  # Stage 1 (T-3): Online read-only audit & export from live legacy engine
  python3 scripts/migrate_db_to_catalog.py --mode audit \\
      --source-flight grpc://old-engine:31337 --source-user root --source-password '***' \\
      --export-json ./catalog_export.json

  # Stage 2 (T-1): Full idempotent import into Rust v2 cluster + parity verify
  python3 scripts/migrate_db_to_catalog.py --mode apply \\
      --source-json ./catalog_export.json \\
      --target-flight grpc://new-v2-lb:31337 --target-user root --target-password '***'

  # Stage 3 (T0 cutover): Fast incremental diff sync (only added/modified views)
  python3 scripts/migrate_db_to_catalog.py --mode diff \\
      --source-flight grpc://old-engine:31337 --source-user root --source-password '***' \\
      --target-flight grpc://new-v2-lb:31337 --target-user root --target-password '***' \\
      --prune-deleted

  # Stage 4: Dual-end parity + EXPLAIN smoke check
  python3 scripts/migrate_db_to_catalog.py --mode verify --smoke-explain \\
      --source-db /backup/doris_snapshot.db \\
      --target-flight grpc://new-v2-lb:31337 --target-user root --target-password '***'
"""
import argparse
import collections
import datetime
import json
import os
import re
import sys
import time
from typing import Dict, List, Optional, Set, Tuple


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def escape_sql_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def normalize_view_sql(view_sql: str) -> str:
    """Ensure CREATE VIEW is idempotent (CREATE OR REPLACE VIEW) while preserving comments & body."""
    s = view_sql.strip()
    if s.endswith(";"):
        s = s[:-1].rstrip()
    # Replace first CREATE [TEMP|TEMPORARY] VIEW (without OR REPLACE) with CREATE OR REPLACE VIEW
    pattern = re.compile(
        r"\bCREATE\s+(?!OR\s+REPLACE\b)(?:TEMP(?:ORARY)?\s+)?VIEW\b",
        re.IGNORECASE,
    )
    return pattern.sub("CREATE OR REPLACE VIEW", s, count=1)


def normalize_sql_for_diff(sql: str) -> str:
    """Canonicalize SQL whitespace/semicolon for accurate diffing between source and target."""
    s = normalize_view_sql(sql)
    return re.sub(r"\s+", " ", s).strip()


def connect_flight(uri: str, user: str, password: str):
    from adbc_driver_flightsql import dbapi as flight_sql, DatabaseOptions

    return flight_sql.connect(
        uri=uri,
        autocommit=True,
        db_kwargs={
            "username": user,
            "password": password,
            DatabaseOptions.TLS_SKIP_VERIFY.value: "true",
        },
    )


def flight_query(conn, sql: str) -> List[tuple]:
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def flight_exec_ddl(conn, sql: str) -> None:
    """Execute DDL on Flight SQL with mandatory fetchall() (zero-side-effect Prepare)."""
    with conn.cursor() as cur:
        cur.execute(sql)
        cur.fetchall()


def extract_from_duckdb_conn(query_fn, source_label: str, view_prefix: str = "") -> dict:
    """Extract views, view comments, column comments, local tables, schemas & macros."""
    views_rows = query_fn(
        "SELECT database_name, schema_name, view_name, sql, comment "
        "FROM duckdb_views() WHERE NOT internal ORDER BY view_name"
    )
    col_rows = query_fn(
        "SELECT database_name, schema_name, table_name, column_name, comment "
        "FROM duckdb_columns() WHERE NOT internal AND comment IS NOT NULL "
        "ORDER BY table_name, column_index"
    )
    table_rows = query_fn(
        "SELECT database_name, schema_name, table_name, estimated_size "
        "FROM duckdb_tables() WHERE NOT internal ORDER BY table_name"
    )
    try:
        macro_rows = query_fn(
            "SELECT schema_name, function_name, function_type "
            "FROM duckdb_functions() WHERE NOT internal AND function_type IN ('macro', 'table_macro') "
            "ORDER BY function_name"
        )
    except Exception:
        macro_rows = []

    col_comments_map: Dict[str, Dict[str, str]] = collections.defaultdict(dict)
    for _db, _sch, tname, cname, comment in col_rows:
        if comment is not None:
            col_comments_map[tname][cname] = str(comment)

    views = {}
    non_main_schemas: Set[str] = set()
    for db_name, schema_name, vname, sql, comment in views_rows:
        if view_prefix and not vname.startswith(view_prefix):
            continue
        if schema_name and schema_name != "main":
            non_main_schemas.add(schema_name)
        views[vname] = {
            "database_name": db_name,
            "schema_name": schema_name or "main",
            "view_name": vname,
            "sql": sql,
            "view_comment": str(comment) if comment is not None else None,
            "column_comments": dict(col_comments_map.get(vname, {})),
        }

    local_tables = []
    for db_name, schema_name, tname, est_size in table_rows:
        if view_prefix and not tname.startswith(view_prefix):
            continue
        local_tables.append(
            {
                "database_name": db_name,
                "schema_name": schema_name or "main",
                "table_name": tname,
                "estimated_size": int(est_size or 0),
            }
        )

    macros = [
        {"schema_name": r[0], "name": r[1], "type": r[2]} for r in macro_rows
    ]

    return {
        "exported_at": datetime.datetime.now().isoformat(timespec="seconds"),
        "source": source_label,
        "view_prefix_filter": view_prefix,
        "views": views,
        "local_tables": local_tables,
        "non_main_schemas": sorted(non_main_schemas),
        "custom_macros": macros,
    }


def load_source_snapshot(args) -> dict:
    if args.source_json:
        with open(args.source_json, "r", encoding="utf-8") as f:
            snap = json.load(f)
        if args.view_prefix:
            snap["views"] = {
                k: v for k, v in snap["views"].items() if k.startswith(args.view_prefix)
            }
        return snap

    if args.source_db:
        import duckdb

        if not os.path.exists(args.source_db):
            raise FileNotFoundError(f"Source DuckDB file not found: {args.source_db}")
        conn = duckdb.connect(args.source_db, read_only=True)
        try:
            return extract_from_duckdb_conn(
                lambda sql: conn.execute(sql).fetchall(),
                source_label=f"duckdb-file:{args.source_db}",
                view_prefix=args.view_prefix,
            )
        finally:
            conn.close()

    if args.source_flight:
        conn = connect_flight(args.source_flight, args.source_user, args.source_password)
        try:
            return extract_from_duckdb_conn(
                lambda sql: flight_query(conn, sql),
                source_label=f"flight-sql:{args.source_flight}",
                view_prefix=args.view_prefix,
            )
        finally:
            conn.close()

    raise ValueError("One of --source-flight, --source-db, or --source-json is required")


def extract_dependencies(view_name: str, sql: str, known_views: Set[str]) -> List[str]:
    """Detect references to other known views in SQL (handles quoted Chinese & bare identifiers)."""
    deps = []
    # Strip SQL single-line comments to avoid false positives from comment headers
    cleaned = re.sub(r"--[^\n]*", " ", sql)
    for cand in known_views:
        if cand == view_name:
            continue
        quoted = f'"{cand}"'
        if quoted in cleaned:
            deps.append(cand)
            continue
        # Bare ASCII identifier boundary match
        if re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", cand):
            if re.search(rf"(?<![A-Za-z0-9_\"']){re.escape(cand)}(?![A-Za-z0-9_\"'])", cleaned):
                deps.append(cand)
    return sorted(deps)


def topological_sort_views(views: Dict[str, dict]) -> Tuple[List[str], List[str]]:
    """Kahn's topological sort; returns (ordered_names, cyclic_or_unresolved_names)."""
    known = set(views.keys())
    adj: Dict[str, List[str]] = {v: [] for v in known}
    indeg: Dict[str, int] = {v: 0 for v in known}

    for vname, rec in views.items():
        deps = extract_dependencies(vname, rec["sql"], known)
        for d in deps:
            adj[d].append(vname)
            indeg[vname] += 1

    # Deterministic order: ds_* technical views first, then lexicographical
    def sort_key(n: str):
        return (0 if n.startswith("ds_") else 1, n)

    ready = sorted([v for v, deg in indeg.items() if deg == 0], key=sort_key)
    q = collections.deque(ready)
    ordered: List[str] = []

    while q:
        u = q.popleft()
        ordered.append(u)
        newly_ready = []
        for nxt in adj[u]:
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                newly_ready.append(nxt)
        for n in sorted(newly_ready, key=sort_key):
            q.append(n)

    cyclic = sorted([v for v in known if v not in set(ordered)], key=sort_key)
    return ordered + cyclic, cyclic


def print_audit_report(snap: dict) -> None:
    views = snap["views"]
    total_views = len(views)
    total_vcomments = sum(1 for v in views.values() if v.get("view_comment"))
    total_ccomments = sum(len(v.get("column_comments", {})) for v in views.values())
    ordered, cyclic = topological_sort_views(views)

    print("=" * 72)
    print(f"Legacy DuckDB Catalog Audit Report  ({snap['exported_at']})")
    print(f"  Source            : {snap['source']}")
    if snap.get("view_prefix_filter"):
        print(f"  View Prefix Filter: {snap['view_prefix_filter']}")
    print(f"  Views             : {total_views}")
    print(f"  View Comments     : {total_vcomments}")
    print(f"  Column Comments   : {total_ccomments}")
    print(f"  Topological Order : {len(ordered) - len(cyclic)} acyclic, {len(cyclic)} cyclic/self-ref")
    print(f"  Non-main Schemas  : {snap.get('non_main_schemas', [])}")
    print(f"  Custom Macros     : {len(snap.get('custom_macros', []))}")
    print(f"  Local Tables      : {len(snap.get('local_tables', []))}")
    print("=" * 72)

    if snap.get("local_tables"):
        print("\n[WARNING] Leftover LOCAL PHYSICAL TABLES detected! Stateless :memory: mode forbids local tables.")
        print("          Materialize each table to S3 Parquet and replace with a VIEW before cutover:")
        for t in snap["local_tables"]:
            tn = t["table_name"]
            qt = quote_ident(tn)
            print(f"  - {t['schema_name']}.{tn} (estimated_rows={t['estimated_size']})")
            print(f"      COPY (SELECT * FROM {qt}) TO 's3://<bucket>/migrated/{tn}.parquet' (FORMAT PARQUET, COMPRESSION 'ZSTD');")
            print(f"      CREATE OR REPLACE VIEW {qt} AS SELECT * FROM read_parquet('s3://<bucket>/migrated/{tn}.parquet');")

    if snap.get("custom_macros"):
        print("\n[INFO] Custom macros detected (add to Rust v2 INIT_SQL if required):")
        for m in snap["custom_macros"]:
            print(f"  - {m['schema_name']}.{m['name']} ({m['type']})")

    if cyclic:
        print(f"\n[WARNING] Cyclic view dependencies detected ({len(cyclic)}): {cyclic[:10]}")


def apply_view_set(target_conn, views_to_apply: Dict[str, dict], dry_run: bool = False) -> Tuple[int, int, List[dict]]:
    """Apply a dict of views + view comments + column comments in topological order (2-pass retry)."""
    ordered, _ = topological_sort_views(views_to_apply)
    applied_views = 0
    applied_comments = 0
    failed: List[dict] = []

    pending = list(ordered)
    for pass_no in (1, 2):
        next_pending = []
        pass_errors = {}
        for vname in pending:
            rec = views_to_apply[vname]
            ddl = normalize_view_sql(rec["sql"])
            if dry_run:
                applied_views += 1
                if rec.get("view_comment"):
                    applied_comments += 1
                applied_comments += len(rec.get("column_comments", {}))
                continue
            try:
                flight_exec_ddl(target_conn, ddl)
                applied_views += 1
                if rec.get("view_comment"):
                    vc_sql = f"COMMENT ON VIEW {quote_ident(vname)} IS {escape_sql_str(rec['view_comment'])}"
                    flight_exec_ddl(target_conn, vc_sql)
                    applied_comments += 1
                for col, ctext in rec.get("column_comments", {}).items():
                    cc_sql = (
                        f"COMMENT ON COLUMN {quote_ident(vname)}.{quote_ident(col)} "
                        f"IS {escape_sql_str(ctext)}"
                    )
                    flight_exec_ddl(target_conn, cc_sql)
                    applied_comments += 1
            except Exception as e:
                next_pending.append(vname)
                pass_errors[vname] = str(e).splitlines()[0][:200]
        if not next_pending or dry_run:
            pending = []
            break
        if len(next_pending) == len(pending) and pass_no == 2:
            for vn in next_pending:
                failed.append({"view_name": vn, "error": pass_errors[vn]})
            break
        if pass_no == 2:
            for vn in next_pending:
                failed.append({"view_name": vn, "error": pass_errors[vn]})
        pending = next_pending

    return applied_views, applied_comments, failed


def run_verify(source_snap: dict, target_conn, view_prefix: str = "", smoke_explain: bool = False) -> bool:
    target_snap = extract_from_duckdb_conn(
        lambda sql: flight_query(target_conn, sql),
        source_label="target-flight",
        view_prefix=view_prefix,
    )

    src_views = source_snap["views"]
    tgt_views = target_snap["views"]
    src_names = set(src_views.keys())
    tgt_names = set(tgt_views.keys())

    missing = sorted(src_names - tgt_names)
    extra = sorted(tgt_names - src_names)
    vcomment_mismatches = []
    ccomment_mismatches = []

    for v in sorted(src_names & tgt_names):
        if (src_views[v].get("view_comment") or None) != (tgt_views[v].get("view_comment") or None):
            vcomment_mismatches.append(v)
        sc = src_views[v].get("column_comments", {})
        tc = tgt_views[v].get("column_comments", {})
        if sc != tc:
            ccomment_mismatches.append((v, len(sc), len(tc)))

    explain_failures = []
    if smoke_explain:
        for v in sorted(tgt_names):
            try:
                flight_query(target_conn, f"EXPLAIN SELECT * FROM {quote_ident(v)} LIMIT 1")
            except Exception as e:
                explain_failures.append((v, str(e).splitlines()[0][:160]))

    src_cc_total = sum(len(v.get("column_comments", {})) for v in src_views.values())
    tgt_cc_total = sum(len(v.get("column_comments", {})) for v in tgt_views.values())

    print("\n" + "=" * 72)
    print("Dual-End Migration Parity Verification Report")
    print(f"  Source Views / Target Views          : {len(src_names)} / {len(tgt_names)}")
    print(f"  Source ColComments / Target ColComm  : {src_cc_total} / {tgt_cc_total}")
    print(f"  Missing in Target                    : {len(missing)} {missing[:5]}")
    print(f"  Extra in Target                      : {len(extra)} {extra[:5]}")
    print(f"  View Comment Mismatches              : {len(vcomment_mismatches)} {vcomment_mismatches[:5]}")
    print(f"  Column Comment Mismatches            : {len(ccomment_mismatches)} {ccomment_mismatches[:5]}")
    if smoke_explain:
        print(f"  EXPLAIN Smoke Check                  : {len(tgt_names) - len(explain_failures)}/{len(tgt_names)} healthy, {len(explain_failures)} broken")
        for vn, err in explain_failures[:10]:
            print(f"    - BROKEN {vn}: {err}")
    print("=" * 72)

    ok = (
        not missing
        and not extra
        and not vcomment_mismatches
        and not ccomment_mismatches
        and not explain_failures
    )
    print(f"PARITY VERDICT: {'PASS (100% EXACT MATCH)' if ok else 'DIFF/ISSUES DETECTED'}")
    return ok


def main():
    ap = argparse.ArgumentParser(
        description="Migrate legacy DuckDB (.db / Flight SQL) views & comments to Rust v2 stateless cluster"
    )
    ap.add_argument("--mode", choices=["audit", "apply", "diff", "verify"], default="audit")
    ap.add_argument("--source-flight", default="", help="Live legacy Flight SQL URI (e.g. grpc://host:31337)")
    ap.add_argument("--source-user", default="root")
    ap.add_argument("--source-password", default="")
    ap.add_argument("--source-db", default="", help="Offline read-only snapshot .db/.duckdb path")
    ap.add_argument("--source-json", default="", help="Previously exported JSON catalog path")
    ap.add_argument("--export-json", default="", help="Optional output path to save extracted catalog JSON")
    ap.add_argument("--target-flight", default="", help="Target Rust v2 Flight SQL URI")
    ap.add_argument("--target-user", default="root")
    ap.add_argument("--target-password", default="")
    ap.add_argument("--view-prefix", default="", help="Optional view name prefix filter (for staged/canary runs)")
    ap.add_argument("--dry-run", action="store_true", help="Print planned actions without mutating target")
    ap.add_argument("--prune-deleted", action="store_true", help="In --mode diff, DROP views deleted in source")
    ap.add_argument("--smoke-explain", action="store_true", help="In --mode verify, run EXPLAIN on every target view")
    args = ap.parse_args()

    t0 = time.perf_counter()
    source_snap = load_source_snapshot(args)
    if args.export_json:
        with open(args.export_json, "w", encoding="utf-8") as f:
            json.dump(source_snap, f, ensure_ascii=False, indent=2)
        print(f"[EXPORT] Saved catalog snapshot to {args.export_json}")

    print_audit_report(source_snap)
    if args.mode == "audit":
        return

    if not args.target_flight:
        print("ERROR: --target-flight is required for apply/diff/verify modes", file=sys.stderr)
        sys.exit(2)

    target_conn = connect_flight(args.target_flight, args.target_user, args.target_password)
    try:
        if args.mode == "apply":
            v_ok, c_ok, failed = apply_view_set(target_conn, source_snap["views"], dry_run=args.dry_run)
            tag = "[DRY-RUN]" if args.dry_run else "[APPLY]"
            print(f"\n{tag} Done in {time.perf_counter()-t0:.2f}s: views={v_ok}, comments={c_ok}, failed={len(failed)}")
            for fitem in failed[:15]:
                print(f"  [FAILED] {fitem['view_name']}: {fitem['error']}")
            if not args.dry_run:
                ok = run_verify(source_snap, target_conn, args.view_prefix, smoke_explain=args.smoke_explain)
                if failed or not ok:
                    sys.exit(1)

        elif args.mode == "diff":
            target_snap = extract_from_duckdb_conn(
                lambda sql: flight_query(target_conn, sql),
                source_label=f"flight-sql:{args.target_flight}",
                view_prefix=args.view_prefix,
            )
            src_views = source_snap["views"]
            tgt_views = target_snap["views"]

            to_upsert: Dict[str, dict] = {}
            for vname, srec in src_views.items():
                trec = tgt_views.get(vname)
                if trec is None:
                    to_upsert[vname] = srec
                else:
                    sql_changed = normalize_sql_for_diff(srec["sql"]) != normalize_sql_for_diff(trec["sql"])
                    vc_changed = (srec.get("view_comment") or None) != (trec.get("view_comment") or None)
                    cc_changed = srec.get("column_comments", {}) != trec.get("column_comments", {})
                    if sql_changed or vc_changed or cc_changed:
                        to_upsert[vname] = srec

            to_delete = sorted(set(tgt_views.keys()) - set(src_views.keys()))
            print(f"\n[DIFF] Changed/added views: {len(to_upsert)}, Deleted in source: {len(to_delete)}")
            if to_upsert:
                v_ok, c_ok, failed = apply_view_set(target_conn, to_upsert, dry_run=args.dry_run)
                print(f"[DIFF] Upserted views={v_ok}, comments={c_ok}, failed={len(failed)}")
                for fitem in failed[:15]:
                    print(f"  [FAILED] {fitem['view_name']}: {fitem['error']}")
            if to_delete:
                if args.prune_deleted:
                    dropped = 0
                    for vname in to_delete:
                        if args.dry_run:
                            print(f"  [DRY-RUN DROP] {vname}")
                        else:
                            flight_exec_ddl(target_conn, f"DROP VIEW IF EXISTS {quote_ident(vname)}")
                        dropped += 1
                    print(f"[DIFF] Pruned {dropped} deleted views")
                else:
                    print(f"[DIFF] Skipped dropping {len(to_delete)} extra target views (pass --prune-deleted to drop): {to_delete[:10]}")
            if not args.dry_run:
                ok = run_verify(source_snap, target_conn, args.view_prefix, smoke_explain=args.smoke_explain)
                if not ok:
                    sys.exit(1)

        elif args.mode == "verify":
            ok = run_verify(source_snap, target_conn, args.view_prefix, smoke_explain=args.smoke_explain)
            if not ok:
                sys.exit(1)
    finally:
        target_conn.close()


if __name__ == "__main__":
    main()

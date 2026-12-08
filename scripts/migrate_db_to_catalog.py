#!/usr/bin/env python3
"""
Production Migration & Parity-Audit Tool: Legacy DuckDB (.db / Flight SQL) -> Rust v2 Stateless Cluster

Supports:
  1. Online zero-downtime extraction from a live legacy C++/Rust Flight SQL server (--source-flight)
  2. Offline read-only extraction from a snapshot .db/.duckdb file (--source-db)
  3. Staged air-gapped JSON export/import (--export-json / --source-json) with strict scope guardrails
  4. Full asset audit (views, view comments, column comments, column schemas, leftover physical tables, schemas, macros)
  5. Topological dependency-ordered idempotent apply via Rust v2 CatalogCoordinator (--mode apply)
  6. Cutover-window incremental diff sync (--mode diff [--prune-deleted]) with fail-closed scope & error guards
  7. Dual-end exact parity verification (SQL definition, comments, column schema) + optional EXPLAIN smoke test

All Flight SQL DDL calls strictly invoke `fetchall()` to honor Rust v2's zero-side-effect Prepare law.
"""
import argparse
import collections
import datetime
import json
import os
import sys
import time
from typing import Dict, List, Optional, Set, Tuple


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def escape_sql_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def tokenize_sql(sql: str) -> List[Tuple[str, str, int, int]]:
    """Comment-, quote-, and dollar-literal-aware SQL lexer.

    Returns list of `(kind, text, start, end)` where `kind` is one of:
    `'SPACE'`, `'COMMENT'`, `'STRING'`, `'IDENT'`, `'WORD'`, `'SYMBOL'`.
    """
    n = len(sql)
    i = 0
    tokens: List[Tuple[str, str, int, int]] = []

    while i < n:
        ch = sql[i]
        # Whitespace
        if ch.isspace():
            start = i
            while i < n and sql[i].isspace():
                i += 1
            tokens.append(("SPACE", sql[start:i], start, i))
            continue

        # Line comment --
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            start = i
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            tokens.append(("COMMENT", sql[start:i], start, i))
            continue

        # Nested block comment /* ... */
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            start = i
            i += 2
            depth = 1
            while i < n and depth > 0:
                if i + 1 < n and sql[i] == "/" and sql[i + 1] == "*":
                    depth += 1
                    i += 2
                elif i + 1 < n and sql[i] == "*" and sql[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            tokens.append(("COMMENT", sql[start:i], start, i))
            continue

        # Single-quoted string literal ('...')
        if ch == "'":
            start = i
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            tokens.append(("STRING", sql[start:i], start, i))
            continue

        # Double-quoted identifier ("...")
        if ch == '"':
            start = i
            i += 1
            while i < n:
                if sql[i] == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            tokens.append(("IDENT", sql[start:i], start, i))
            continue

        # Dollar-quoted string ($tag$...$tag$)
        if ch == "$":
            j = i + 1
            while j < n and (sql[j].isalnum() or sql[j] == "_"):
                j += 1
            if j < n and sql[j] == "$":
                tag = sql[i : j + 1]
                start = i
                end_pos = sql.find(tag, j + 1)
                if end_pos != -1:
                    i = end_pos + len(tag)
                else:
                    i = n
                tokens.append(("STRING", sql[start:i], start, i))
                continue

        # Word / unquoted identifier (supports ASCII + Unicode e.g. Chinese identifiers)
        if ch.isalpha() or ch == "_" or ord(ch) >= 128:
            start = i
            i += 1
            while i < n and (sql[i].isalnum() or sql[i] == "_" or ord(sql[i]) >= 128):
                i += 1
            tokens.append(("WORD", sql[start:i], start, i))
            continue

        # Number literal
        if ch.isdigit():
            start = i
            while i < n and (sql[i].isdigit() or sql[i] == "."):
                i += 1
            tokens.append(("WORD", sql[start:i], start, i))
            continue

        tokens.append(("SYMBOL", ch, i, i + 1))
        i += 1

    return tokens


def unquote_ident(tok_kind: str, tok_text: str) -> str:
    if tok_kind == "IDENT" and len(tok_text) >= 2 and tok_text[0] == '"' and tok_text[-1] == '"':
        return tok_text[1:-1].replace('""', '"')
    return tok_text


def normalize_view_sql(view_sql: str) -> str:
    """Rewrite ONLY the leading `CREATE [TEMP|TEMPORARY] VIEW` header to `CREATE OR REPLACE VIEW`.

    Never modifies string literals, comments, or body SQL (closes P0-08).
    """
    s = view_sql.strip()
    while s.endswith(";"):
        s = s[:-1].rstrip()

    tokens = [t for t in tokenize_sql(s) if t[0] not in ("SPACE", "COMMENT")]
    if not tokens:
        return s

    # Leading statement MUST start with CREATE
    if tokens[0][0] != "WORD" or tokens[0][1].upper() != "CREATE":
        return s

    idx = 1
    # Already CREATE OR REPLACE -> return untouched!
    if (
        idx + 1 < len(tokens)
        and tokens[idx][0] == "WORD"
        and tokens[idx][1].upper() == "OR"
        and tokens[idx + 1][0] == "WORD"
        and tokens[idx + 1][1].upper() == "REPLACE"
    ):
        return s

    # Optional TEMP / TEMPORARY
    if (
        idx < len(tokens)
        and tokens[idx][0] == "WORD"
        and tokens[idx][1].upper() in ("TEMP", "TEMPORARY")
    ):
        idx += 1

    if idx < len(tokens) and tokens[idx][0] == "WORD" and tokens[idx][1].upper() == "VIEW":
        start_pos = tokens[0][2]
        end_pos = tokens[idx][3]
        return s[:start_pos] + "CREATE OR REPLACE VIEW" + s[end_pos:]

    return s


def normalize_sql_for_diff(sql: str) -> str:
    """Lexer-aware SQL canonicalization preserving string & quoted-identifier literals verbatim (closes P0-08).

    Strips comments and normalizes whitespace/keyword case ONLY outside string/quoted-identifier literals.
    """
    s = normalize_view_sql(sql)
    tokens = tokenize_sql(s)
    parts: List[str] = []
    for kind, text, _st, _en in tokens:
        if kind in ("SPACE", "COMMENT"):
            continue
        if kind == "STRING":
            # Preserve exact whitespace and case inside string literals!
            parts.append(text)
        elif kind == "IDENT":
            # Preserve exact quoted identifier bytes!
            parts.append(text)
        elif kind == "WORD":
            parts.append(text.upper())
        else:
            parts.append(text)
    while parts and parts[-1] == ";":
        parts.pop()
    return " ".join(parts)


def connect_flight(
    uri: str,
    user: str,
    password: str,
    tls_skip_verify: bool = False,
    tls_root_certs: str = "",
):
    from adbc_driver_flightsql import dbapi as flight_sql, DatabaseOptions

    db_kwargs = {
        "username": user,
        "password": password,
    }
    # P1-19: Verify TLS certificates by default; skip only on explicit --tls-skip-verify opt-in
    if tls_skip_verify:
        db_kwargs[DatabaseOptions.TLS_SKIP_VERIFY.value] = "true"
    if tls_root_certs:
        with open(tls_root_certs, "r", encoding="utf-8") as f:
            db_kwargs[DatabaseOptions.TLS_ROOT_CERTS.value] = f.read()

    return flight_sql.connect(
        uri=uri,
        autocommit=True,
        db_kwargs=db_kwargs,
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


def extract_from_duckdb_conn(
    query_fn,
    source_label: str,
    view_prefix: str = "",
    allow_non_main_schema: bool = False,
) -> dict:
    """Extract views, view comments, column comments, column schemas, local tables, schemas & macros."""
    views_rows = query_fn(
        "SELECT database_name, schema_name, view_name, sql, comment "
        "FROM duckdb_views() WHERE NOT internal ORDER BY schema_name, view_name"
    )
    col_rows = query_fn(
        "SELECT database_name, schema_name, table_name, column_name, data_type, comment "
        "FROM duckdb_columns() WHERE NOT internal "
        "ORDER BY schema_name, table_name, column_index"
    )
    table_rows = query_fn(
        "SELECT database_name, schema_name, table_name, estimated_size "
        "FROM duckdb_tables() WHERE NOT internal ORDER BY schema_name, table_name"
    )
    try:
        macro_rows = query_fn(
            "SELECT schema_name, function_name, function_type "
            "FROM duckdb_functions() WHERE NOT internal AND function_type IN ('macro', 'table_macro') "
            "ORDER BY function_name"
        )
    except Exception:
        macro_rows = []

    # Key column metadata by (schema_name, table_name) to avoid cross-schema collision (P1-05)
    col_comments_map: Dict[Tuple[str, str], Dict[str, str]] = collections.defaultdict(dict)
    col_schema_map: Dict[Tuple[str, str], List[List[str]]] = collections.defaultdict(list)
    for row in col_rows:
        if len(row) == 6:
            _db, sch, tname, cname, dtype, comment = row
        else:
            # Backward-compat with 5-col mocks in tests
            _db, sch, tname, cname, comment = row
            dtype = ""
        sch_key = sch or "main"
        if dtype:
            col_schema_map[(sch_key, tname)].append([str(cname), str(dtype)])
        if comment is not None:
            col_comments_map[(sch_key, tname)][str(cname)] = str(comment)

    views: Dict[str, dict] = {}
    non_main_schemas: Set[str] = set()
    schemas_seen: Set[str] = set()
    collisions: List[str] = []

    for db_name, schema_name, vname, sql, comment in views_rows:
        if view_prefix and not vname.startswith(view_prefix):
            continue
        sch = schema_name or "main"
        schemas_seen.add(sch)
        if sch != "main":
            non_main_schemas.add(sch)
        if vname in views:
            collisions.append(f"{views[vname]['schema_name']}.{vname} vs {sch}.{vname}")
            continue
        views[vname] = {
            "database_name": db_name,
            "schema_name": sch,
            "view_name": vname,
            "sql": sql,
            "view_comment": str(comment) if comment is not None else None,
            "column_comments": dict(col_comments_map.get((sch, vname), {})),
            "columns": list(col_schema_map.get((sch, vname), [])),
        }

    # P1-05: Fail fast instead of silently overwriting duplicate view names across schemas!
    if collisions:
        raise ValueError(
            f"Duplicate view names across different schemas detected (stateless catalog is single-schema 'main'): {collisions}"
        )
    if non_main_schemas and not allow_non_main_schema:
        raise ValueError(
            f"Views in non-'main' schemas detected ({sorted(non_main_schemas)}); "
            f"Rust v2 stateless catalog currently supports only 'main' schema. "
            f"Migrate or pass --allow-non-main-schema to inspect in audit mode."
        )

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
        "manifest_version": 2,
        "exported_at": datetime.datetime.now().isoformat(timespec="seconds"),
        "source": source_label,
        "view_prefix_filter": view_prefix,
        "scope": {
            "view_prefix_filter": view_prefix,
            "full_export": not bool(view_prefix),
            "schemas": sorted(schemas_seen) or ["main"],
        },
        "views": views,
        "local_tables": local_tables,
        "non_main_schemas": sorted(non_main_schemas),
        "custom_macros": macros,
    }


def resolve_effective_scope(source_snap: dict, cli_prefix: str) -> str:
    """Enforce P0-07 scope compatibility between source snapshot manifest and target CLI prefix.

    Refuses to run a partial (prefixed) snapshot against an unscoped target or conflicting prefix!
    """
    scope = source_snap.get("scope") or {}
    snap_prefix = scope.get("view_prefix_filter", source_snap.get("view_prefix_filter", "")) or ""
    full_export = scope.get("full_export", not bool(snap_prefix))

    if snap_prefix:
        if not cli_prefix:
            raise ValueError(
                f"Scope mismatch (P0-07): source snapshot is restricted to view_prefix='{snap_prefix}', "
                f"but CLI --view-prefix is empty (would enumerate unscoped target views!). "
                f"Pass --view-prefix '{snap_prefix}' explicitly."
            )
        if not cli_prefix.startswith(snap_prefix):
            raise ValueError(
                f"Scope mismatch (P0-07): CLI --view-prefix '{cli_prefix}' is outside snapshot scope '{snap_prefix}'."
            )
        return cli_prefix

    if not full_export and not cli_prefix:
        raise ValueError(
            "Scope mismatch (P0-07): source snapshot is marked non-full without a view_prefix_filter."
        )
    return cli_prefix


def load_source_snapshot(args) -> dict:
    allow_non_main = getattr(args, "allow_non_main_schema", False) or args.mode == "audit"
    if args.source_json:
        with open(args.source_json, "r", encoding="utf-8") as f:
            snap = json.load(f)
        # Validate scope compatibility before filtering (P0-07)
        if args.mode in ("apply", "diff", "verify"):
            eff_prefix = resolve_effective_scope(snap, args.view_prefix)
        else:
            eff_prefix = args.view_prefix or (snap.get("scope") or {}).get(
                "view_prefix_filter", snap.get("view_prefix_filter", "")
            )
        if eff_prefix:
            snap["views"] = {
                k: v for k, v in snap["views"].items() if k.startswith(eff_prefix)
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
                allow_non_main_schema=allow_non_main,
            )
        finally:
            conn.close()

    if args.source_flight:
        conn = connect_flight(
            args.source_flight,
            args.source_user,
            args.source_password,
            tls_skip_verify=getattr(args, "tls_skip_verify", False),
            tls_root_certs=getattr(args, "tls_root_certs", ""),
        )
        try:
            return extract_from_duckdb_conn(
                lambda sql: flight_query(conn, sql),
                source_label=f"flight-sql:{args.source_flight}",
                view_prefix=args.view_prefix,
                allow_non_main_schema=allow_non_main,
            )
        finally:
            conn.close()

    raise ValueError("One of --source-flight, --source-db, or --source-json is required")


def extract_dependencies(view_name: str, sql: str, known_views: Set[str]) -> List[str]:
    """Lexer-based relation dependency extractor (closes P2-02).

    - Ignores comments, string literals, projection column names, and CTE shadows.
    - Matches case-insensitively and supports quoted/unquoted Chinese & ASCII identifiers.
    """
    lower_map = {k.lower(): k for k in known_views}
    self_lower = view_name.lower()

    tokens = [t for t in tokenize_sql(sql) if t[0] not in ("SPACE", "COMMENT")]

    # Find top-level AS after CREATE ... VIEW <name> [(cols)] to skip view header
    paren_depth = 0
    saw_view = False
    body_start = 0
    for idx, (kind, text, _s, _e) in enumerate(tokens):
        if kind == "SYMBOL" and text == "(":
            paren_depth += 1
        elif kind == "SYMBOL" and text == ")":
            paren_depth = max(0, paren_depth - 1)
        elif paren_depth == 0 and kind == "WORD":
            u = text.upper()
            if not saw_view and u == "VIEW":
                saw_view = True
            elif saw_view and u == "AS":
                body_start = idx + 1
                break

    body = tokens[body_start:]

    # Collect CTE names defined via `WITH [RECURSIVE] <name> [(cols)] AS (`
    cte_names: Set[str] = set()
    i = 0
    if body and body[0][0] == "WORD" and body[0][1].upper() == "WITH":
        i = 1
        if i < len(body) and body[i][0] == "WORD" and body[i][1].upper() == "RECURSIVE":
            i += 1
        while i < len(body):
            if body[i][0] in ("WORD", "IDENT"):
                cte_name = unquote_ident(body[i][0], body[i][1]).lower()
                # Scan forward over optional column list to AS (
                j = i + 1
                if j < len(body) and body[j][0] == "SYMBOL" and body[j][1] == "(":
                    d = 1
                    j += 1
                    while j < len(body) and d > 0:
                        if body[j][0] == "SYMBOL" and body[j][1] == "(":
                            d += 1
                        elif body[j][0] == "SYMBOL" and body[j][1] == ")":
                            d -= 1
                        j += 1
                if j < len(body) and body[j][0] == "WORD" and body[j][1].upper() == "AS":
                    cte_names.add(cte_name)
                    j += 1
                    if j < len(body) and body[j][0] == "WORD" and body[j][1].upper() in ("NOT", "MATERIALIZED"):
                        while j < len(body) and not (body[j][0] == "SYMBOL" and body[j][1] == "("):
                            j += 1
                    if j < len(body) and body[j][0] == "SYMBOL" and body[j][1] == "(":
                        d = 1
                        j += 1
                        while j < len(body) and d > 0:
                            if body[j][0] == "SYMBOL" and body[j][1] == "(":
                                d += 1
                            elif body[j][0] == "SYMBOL" and body[j][1] == ")":
                                d -= 1
                            j += 1
                    if j < len(body) and body[j][0] == "SYMBOL" and body[j][1] == ",":
                        i = j + 1
                        continue
            break

    # Extract relation identifiers ONLY in FROM / JOIN clauses (including comma-separated FROM items)
    clause_terminators = {
        "WHERE", "GROUP", "ORDER", "HAVING", "LIMIT", "OFFSET", "QUALIFY",
        "WINDOW", "UNION", "INTERSECT", "EXCEPT", "SELECT", "ON", "USING",
        "SET", "VALUES", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "NATURAL",
        "SEMI", "ANTI", "POSITIONAL", "ASOF", "JOIN", "PIVOT", "UNPIVOT",
    }
    deps: Set[str] = set()
    n = len(body)
    i = 0

    def consume_relation(pos: int) -> int:
        # Skip optional LATERAL
        if pos < n and body[pos][0] == "WORD" and body[pos][1].upper() == "LATERAL":
            pos += 1
        if pos >= n or body[pos][0] not in ("WORD", "IDENT"):
            return pos
        # Skip table functions like read_parquet(...)
        parts = [unquote_ident(body[pos][0], body[pos][1])]
        p = pos + 1
        while p + 1 < n and body[p][0] == "SYMBOL" and body[p][1] == "." and body[p + 1][0] in ("WORD", "IDENT"):
            parts.append(unquote_ident(body[p + 1][0], body[p + 1][1]))
            p += 2
        if p < n and body[p][0] == "SYMBOL" and body[p][1] == "(":
            # Function call like read_parquet(...), not a view reference
            return p
        rel_name = parts[-1]
        rl = rel_name.lower()
        if rl != self_lower and rl not in cte_names and rl in lower_map:
            deps.add(lower_map[rl])
        return p

    while i < n:
        kind, text, _s, _e = body[i]
        if kind == "WORD" and text.upper() in ("FROM", "JOIN"):
            kw = text.upper()
            i = consume_relation(i + 1)
            # Handle comma-separated relations in FROM a, b AS alias, c
            if kw == "FROM":
                while i < n:
                    tk, tt, _s2, _e2 = body[i]
                    if tk == "SYMBOL" and tt == ",":
                        i = consume_relation(i + 1)
                        continue
                    if tk == "SYMBOL" and tt in (")", ";"):
                        break
                    if tk == "WORD" and tt.upper() in clause_terminators:
                        break
                    i += 1
                continue
        i += 1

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
    total_vcomments = sum(1 for v in views.values() if v.get("view_comment") is not None)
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


def apply_view_set(
    target_conn,
    views_to_apply: Dict[str, dict],
    dry_run: bool = False,
) -> Tuple[int, int, List[dict]]:
    """Apply a dict of views + view comments + column comments in topological order.

    Progress-driven multi-pass loop with deduplicated per-view success accounting (closes P2-02).
    """
    ordered, _ = topological_sort_views(views_to_apply)
    succeeded_views: Set[str] = set()
    succeeded_comments_per_view: Dict[str, int] = {}
    failed: List[dict] = []

    pending = list(ordered)
    max_passes = max(4, len(pending))
    pass_errors: Dict[str, str] = {}

    for _pass_no in range(max_passes):
        if not pending:
            break
        next_pending = []
        progress = 0
        for vname in pending:
            rec = views_to_apply[vname]
            ddl = normalize_view_sql(rec["sql"])
            if dry_run:
                succeeded_views.add(vname)
                c_cnt = (1 if rec.get("view_comment") is not None else 0) + len(
                    rec.get("column_comments", {})
                )
                succeeded_comments_per_view[vname] = c_cnt
                progress += 1
                continue
            try:
                flight_exec_ddl(target_conn, ddl)
                c_cnt = 0
                if rec.get("view_comment") is not None:
                    vc_sql = f"COMMENT ON VIEW {quote_ident(vname)} IS {escape_sql_str(rec['view_comment'])}"
                    flight_exec_ddl(target_conn, vc_sql)
                    c_cnt += 1
                for col, ctext in rec.get("column_comments", {}).items():
                    cc_sql = (
                        f"COMMENT ON COLUMN {quote_ident(vname)}.{quote_ident(col)} "
                        f"IS {escape_sql_str(ctext)}"
                    )
                    flight_exec_ddl(target_conn, cc_sql)
                    c_cnt += 1
                succeeded_views.add(vname)
                succeeded_comments_per_view[vname] = c_cnt
                pass_errors.pop(vname, None)
                progress += 1
            except Exception as e:
                next_pending.append(vname)
                pass_errors[vname] = str(e).splitlines()[0][:240]

        pending = next_pending
        if dry_run or progress == 0:
            break

    for vn in pending:
        failed.append({"view_name": vn, "error": pass_errors.get(vn, "Unknown apply error")})

    return len(succeeded_views), sum(succeeded_comments_per_view.values()), failed


def run_verify(
    source_snap: dict,
    target_conn,
    view_prefix: str = "",
    smoke_explain: bool = False,
) -> bool:
    """Verify exact dual-end parity: view set, normalized SQL definition, view/column comments, column schema (P0-08)."""
    effective_prefix = resolve_effective_scope(source_snap, view_prefix)
    target_snap = extract_from_duckdb_conn(
        lambda sql: flight_query(target_conn, sql),
        source_label="target-flight",
        view_prefix=effective_prefix,
    )

    src_views = source_snap["views"]
    tgt_views = target_snap["views"]
    src_names = set(src_views.keys())
    tgt_names = set(tgt_views.keys())

    missing = sorted(src_names - tgt_names)
    extra = sorted(tgt_names - src_names)
    sql_mismatches = []
    schema_mismatches = []
    vcomment_mismatches = []
    ccomment_mismatches = []

    for v in sorted(src_names & tgt_names):
        srec = src_views[v]
        trec = tgt_views[v]
        if normalize_sql_for_diff(srec["sql"]) != normalize_sql_for_diff(trec["sql"]):
            sql_mismatches.append(v)
        # Distinguish NULL (None) from empty string ("")!
        if srec.get("view_comment") != trec.get("view_comment"):
            vcomment_mismatches.append(v)
        sc = srec.get("column_comments", {})
        tc = trec.get("column_comments", {})
        if sc != tc:
            ccomment_mismatches.append((v, len(sc), len(tc)))
        s_cols = srec.get("columns")
        t_cols = trec.get("columns")
        if s_cols and t_cols and s_cols != t_cols:
            schema_mismatches.append((v, len(s_cols), len(t_cols)))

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
    print(f"  Effective Scope Prefix               : {effective_prefix or '(FULL)'}")
    print(f"  Source Views / Target Views          : {len(src_names)} / {len(tgt_names)}")
    print(f"  Source ColComments / Target ColComm  : {src_cc_total} / {tgt_cc_total}")
    print(f"  Missing in Target                    : {len(missing)} {missing[:5]}")
    print(f"  Extra in Target                      : {len(extra)} {extra[:5]}")
    print(f"  SQL Definition Mismatches            : {len(sql_mismatches)} {sql_mismatches[:5]}")
    print(f"  Column Schema Mismatches             : {len(schema_mismatches)} {schema_mismatches[:5]}")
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
        and not sql_mismatches
        and not schema_mismatches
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
    ap.add_argument("--prune-deleted", action="store_true", help="In --mode diff, DROP views deleted in source (scoped strictly)")
    ap.add_argument("--smoke-explain", action="store_true", help="In --mode verify, run EXPLAIN on every target view")
    ap.add_argument("--tls-skip-verify", action="store_true", help="Skip TLS certificate verification (opt-in for self-signed certs only)")
    ap.add_argument("--tls-root-certs", default="", help="Optional custom PEM CA bundle path for TLS verification")
    ap.add_argument("--allow-non-main-schema", action="store_true", help="Allow inspecting non-'main' schemas in audit mode")
    args = ap.parse_args()

    t0 = time.perf_counter()
    try:
        source_snap = load_source_snapshot(args)
    except Exception as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(2)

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

    try:
        effective_prefix = resolve_effective_scope(source_snap, args.view_prefix)
    except ValueError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(2)

    target_conn = connect_flight(
        args.target_flight,
        args.target_user,
        args.target_password,
        tls_skip_verify=args.tls_skip_verify,
        tls_root_certs=args.tls_root_certs,
    )
    try:
        if args.mode == "apply":
            v_ok, c_ok, failed = apply_view_set(target_conn, source_snap["views"], dry_run=args.dry_run)
            tag = "[DRY-RUN]" if args.dry_run else "[APPLY]"
            print(f"\n{tag} Done in {time.perf_counter()-t0:.2f}s: views={v_ok}, comments={c_ok}, failed={len(failed)}")
            for fitem in failed[:15]:
                print(f"  [FAILED] {fitem['view_name']}: {fitem['error']}")
            if not args.dry_run:
                ok = run_verify(source_snap, target_conn, effective_prefix, smoke_explain=args.smoke_explain)
                if failed or not ok:
                    sys.exit(1)

        elif args.mode == "diff":
            target_snap = extract_from_duckdb_conn(
                lambda sql: flight_query(target_conn, sql),
                source_label=f"flight-sql:{args.target_flight}",
                view_prefix=effective_prefix,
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
                    vc_changed = srec.get("view_comment") != trec.get("view_comment")
                    cc_changed = srec.get("column_comments", {}) != trec.get("column_comments", {})
                    if sql_changed or vc_changed or cc_changed:
                        to_upsert[vname] = srec

            # P0-07: Restrict deletion candidates strictly to verified effective scope
            to_delete = sorted(
                v for v in (set(tgt_views.keys()) - set(src_views.keys()))
                if not effective_prefix or v.startswith(effective_prefix)
            )
            print(f"\n[DIFF] Scope={effective_prefix or '(FULL)'} | Changed/added views: {len(to_upsert)}, Deleted in source: {len(to_delete)}")

            upsert_failed: List[dict] = []
            if to_upsert:
                v_ok, c_ok, upsert_failed = apply_view_set(target_conn, to_upsert, dry_run=args.dry_run)
                print(f"[DIFF] Upserted views={v_ok}, comments={c_ok}, failed={len(upsert_failed)}")
                for fitem in upsert_failed[:15]:
                    print(f"  [FAILED] {fitem['view_name']}: {fitem['error']}")

            # P0-08: Abort pruning immediately if ANY upsert failed!
            if upsert_failed and to_delete and args.prune_deleted:
                print(
                    f"[ABORT] Skipping --prune-deleted ({len(to_delete)} views) because {len(upsert_failed)} upsert(s) failed!",
                    file=sys.stderr,
                )
            elif to_delete:
                if args.prune_deleted:
                    dropped = 0
                    drop_failed = []
                    for vname in to_delete:
                        if args.dry_run:
                            print(f"  [DRY-RUN DROP] {vname}")
                            dropped += 1
                        else:
                            try:
                                flight_exec_ddl(target_conn, f"DROP VIEW IF EXISTS {quote_ident(vname)}")
                                dropped += 1
                            except Exception as e:
                                drop_failed.append((vname, str(e).splitlines()[0][:160]))
                    print(f"[DIFF] Pruned {dropped} deleted views (failed={len(drop_failed)})")
                    if drop_failed:
                        for vn, err in drop_failed[:15]:
                            print(f"  [DROP FAILED] {vn}: {err}", file=sys.stderr)
                        sys.exit(1)
                else:
                    print(f"[DIFF] Skipped dropping {len(to_delete)} extra target views (pass --prune-deleted to drop): {to_delete[:10]}")

            if not args.dry_run:
                ok = run_verify(source_snap, target_conn, effective_prefix, smoke_explain=args.smoke_explain)
                if upsert_failed or not ok:
                    sys.exit(1)

        elif args.mode == "verify":
            ok = run_verify(source_snap, target_conn, effective_prefix, smoke_explain=args.smoke_explain)
            if not ok:
                sys.exit(1)
    finally:
        target_conn.close()


if __name__ == "__main__":
    main()

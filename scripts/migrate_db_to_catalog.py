#!/usr/bin/env python3
"""
Production Migration & Parity-Audit Tool: Legacy DuckDB (.db / Flight SQL) -> Rust v2 Stateless Cluster

Supports:
  1. Online zero-downtime extraction from a live legacy C++/Rust Flight SQL server (--source-flight)
  2. Offline read-only extraction from a snapshot .db/.duckdb file (--source-db)
  3. Staged air-gapped JSON export/import (--export-json / --source-json) with recomputed scope manifest
  4. Full asset audit (views, view comments, column comments, column schemas, leftover physical tables, schemas, macros)
  5. Topological dependency-ordered idempotent apply via Rust v2 CatalogCoordinator (--mode apply)
  6. Cutover-window incremental diff sync (--mode diff [--prune-deleted --managed-manifest <file>])
  7. Strict dual-end exact parity verification (SQL definition, comments, mandatory column schema) + EXPLAIN smoke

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


ASCII_SQL_KEYWORDS: Set[str] = {
    "ALL", "ALTER", "AND", "ANTI", "AS", "ASC", "ASOF", "BETWEEN", "BY", "CASE",
    "CAST", "COLLATE", "COMMENT", "CREATE", "CROSS", "CUBE", "DEFAULT", "DELETE",
    "DESC", "DESCRIBE", "DISTINCT", "DROP", "ELSE", "END", "ESCAPE", "EXCEPT",
    "EXISTS", "EXPLAIN", "FALSE", "FETCH", "FILTER", "FIRST", "FOLLOWING", "FOR",
    "FROM", "FULL", "GROUP", "GROUPING", "HAVING", "IF", "ILIKE", "IN", "INNER",
    "INSERT", "INTERSECT", "INTERVAL", "INTO", "IS", "JOIN", "LAST", "LATERAL",
    "LEFT", "LIKE", "LIMIT", "MATERIALIZED", "NATURAL", "NOT", "NULL", "NULLS",
    "OFFSET", "ON", "OR", "ORDER", "OUTER", "OVER", "PARTITION", "PIVOT",
    "POSITIONAL", "PRECEDING", "QUALIFY", "RANGE", "RECURSIVE", "REPLACE",
    "RIGHT", "ROLLUP", "ROW", "ROWS", "SELECT", "SEMI", "SET", "SETS", "SHOW",
    "SIMILAR", "SOME", "SUMMARIZE", "TABLE", "TEMP", "TEMPORARY", "THEN", "TO",
    "TRUE", "TRY_CAST", "UNBOUNDED", "UNION", "UNNEST", "UNPIVOT", "UPDATE",
    "USING", "VALUES", "VIEW", "WHEN", "WHERE", "WINDOW", "WITH", "WITHIN",
}


def ascii_upper(s: str) -> str:
    """ASCII-only uppercase that NEVER folds Unicode characters like `ß` -> `SS` (closes P0-08 M12)."""
    return "".join(chr(ord(c) - 32) if "a" <= c <= "z" else c for c in s)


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
        if ch.isspace():
            start = i
            while i < n and sql[i].isspace():
                i += 1
            tokens.append(("SPACE", sql[start:i], start, i))
            continue

        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            start = i
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            tokens.append(("COMMENT", sql[start:i], start, i))
            continue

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

        if ch.isalpha() or ch == "_" or ord(ch) >= 128:
            start = i
            i += 1
            while i < n and (sql[i].isalnum() or sql[i] == "_" or ord(sql[i]) >= 128):
                i += 1
            tokens.append(("WORD", sql[start:i], start, i))
            continue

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

    if tokens[0][0] != "WORD" or ascii_upper(tokens[0][1]) != "CREATE":
        return s

    idx = 1
    if (
        idx + 1 < len(tokens)
        and tokens[idx][0] == "WORD"
        and ascii_upper(tokens[idx][1]) == "OR"
        and tokens[idx + 1][0] == "WORD"
        and ascii_upper(tokens[idx + 1][1]) == "REPLACE"
    ):
        return s

    if (
        idx < len(tokens)
        and tokens[idx][0] == "WORD"
        and ascii_upper(tokens[idx][1]) in ("TEMP", "TEMPORARY")
    ):
        idx += 1

    if idx < len(tokens) and tokens[idx][0] == "WORD" and ascii_upper(tokens[idx][1]) == "VIEW":
        start_pos = tokens[0][2]
        end_pos = tokens[idx][3]
        return s[:start_pos] + "CREATE OR REPLACE VIEW" + s[end_pos:]

    return s


def normalize_sql_for_diff(sql: str) -> str:
    """Lexer-aware SQL canonicalization preserving string literals, quoted identifiers,
    Unicode identifiers, AND all word casing verbatim (closes P0-08 JSON `.a`/`.A` AND
    `struct_pack(unnest := 1)` vs `struct_pack(UNNEST := 1)`!).

    - Normalizes leading `CREATE [OR REPLACE] VIEW` header via `normalize_view_sql`.
    - Strips SQL comments and normalizes whitespace outside string/ident literals.
    - Never folds word casing in the query body (DuckDB's canonical `duckdb_views().sql`
      already preserves exact keyword, identifier, JSON key, and named-argument casing).
    """
    s = normalize_view_sql(sql)
    tokens = tokenize_sql(s)
    parts: List[str] = []
    for kind, text, _st, _en in tokens:
        if kind in ("SPACE", "COMMENT"):
            continue
        parts.append(text)
    while parts and parts[-1] == ";":
        parts.pop()
    return " ".join(parts)


def compute_view_sql_sha256(sql: str) -> str:
    import hashlib
    return hashlib.sha256(normalize_sql_for_diff(sql).encode("utf-8")).hexdigest()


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


def validate_snapshot_schemas(snap: dict, allow_non_main_schema: bool = False) -> None:
    """Enforce single-schema `'main'` contract across BOTH live extraction AND `--source-json` (closes P1-05 M16)."""
    if allow_non_main_schema:
        return
    non_main: Set[str] = set()
    for vname, rec in (snap.get("views") or {}).items():
        sch = (rec.get("schema_name") or "main").strip()
        if sch != "main":
            non_main.add(f"{sch}.{vname}")
    if non_main:
        raise ValueError(
            f"Unsupported non-'main' schema view(s) in snapshot ({sorted(non_main)[:10]}); "
            f"Rust v2 stateless catalog currently manages only 'main' schema. "
            f"Refusing mutation before sending any DDL."
        )


def extract_from_duckdb_conn(
    query_fn,
    source_label: str,
    view_prefix: str = "",
    allow_non_main_schema: bool = False,
) -> dict:
    """Extract views, view comments, column comments, column schemas, local tables, schemas & macros."""
    views_rows = query_fn(
        "SELECT database_name, schema_name, view_name, sql, comment "
        "FROM duckdb_views() WHERE NOT internal ORDER BY database_name, schema_name, view_name"
    )
    col_rows = query_fn(
        "SELECT database_name, schema_name, table_name, column_name, data_type, comment "
        "FROM duckdb_columns() WHERE NOT internal "
        "ORDER BY database_name, schema_name, table_name, column_index"
    )
    table_rows = query_fn(
        "SELECT database_name, schema_name, table_name, estimated_size "
        "FROM duckdb_tables() WHERE NOT internal ORDER BY database_name, schema_name, table_name"
    )
    try:
        macro_rows = query_fn(
            "SELECT schema_name, function_name, function_type "
            "FROM duckdb_functions() WHERE NOT internal AND function_type IN ('macro', 'table_macro') "
            "ORDER BY function_name"
        )
    except Exception:
        macro_rows = []

    # Key column metadata by (database_name, schema_name, table_name) (P1-05)
    col_comments_map: Dict[Tuple[str, str, str], Dict[str, str]] = collections.defaultdict(dict)
    col_schema_map: Dict[Tuple[str, str, str], List[List[str]]] = collections.defaultdict(list)
    for row in col_rows:
        if len(row) == 6:
            db, sch, tname, cname, dtype, comment = row
        else:
            db, sch, tname, cname, comment = row
            dtype = ""
        db_key = db or ""
        sch_key = sch or "main"
        if dtype:
            col_schema_map[(db_key, sch_key, tname)].append([str(cname), str(dtype)])
        if comment is not None:
            col_comments_map[(db_key, sch_key, tname)][str(cname)] = str(comment)

    views: Dict[str, dict] = {}
    non_main_schemas: Set[str] = set()
    schemas_seen: Set[str] = set()
    collisions: List[str] = []

    for db_name, schema_name, vname, sql, comment in views_rows:
        if view_prefix and not vname.startswith(view_prefix):
            continue
        db_key = db_name or ""
        sch = schema_name or "main"
        schemas_seen.add(sch)
        if sch != "main":
            non_main_schemas.add(sch)
        if vname in views:
            prev = views[vname]
            collisions.append(
                f"{prev['database_name']}.{prev['schema_name']}.{vname} vs {db_key}.{sch}.{vname}"
            )
            continue
        views[vname] = {
            "database_name": db_key,
            "schema_name": sch,
            "view_name": vname,
            "sql": sql,
            "view_comment": str(comment) if comment is not None else None,
            "column_comments": dict(col_comments_map.get((db_key, sch, vname), {})),
            "columns": list(col_schema_map.get((db_key, sch, vname), [])),
        }

    if collisions:
        raise ValueError(
            f"Duplicate view names across different catalogs/schemas detected (stateless catalog is single-schema 'main'): {collisions}"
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

    snap = {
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
    validate_snapshot_schemas(snap, allow_non_main_schema=allow_non_main_schema)
    return snap


def resolve_effective_scope(source_snap: dict, cli_prefix: str) -> str:
    """Enforce P0-07 scope compatibility between source snapshot manifest and target CLI prefix."""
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
    # P1-05: `--allow-non-main-schema` is STRICTLY restricted to read-only audit mode!
    if getattr(args, "allow_non_main_schema", False) and args.mode != "audit":
        raise ValueError(
            "--allow-non-main-schema is only allowed in --mode audit; stateless multi-instance targets only support schema 'main'."
        )
    allow_non_main = args.mode == "audit"
    if args.source_json:
        with open(args.source_json, "r", encoding="utf-8") as f:
            snap = json.load(f)
        scope = snap.get("scope") or {}
        snap_prefix = scope.get("view_prefix_filter", snap.get("view_prefix_filter", "")) or ""
        snap_full = scope.get("full_export", not bool(snap_prefix))

        if args.mode in ("apply", "diff", "verify"):
            eff_prefix = resolve_effective_scope(snap, args.view_prefix)
        else:
            # In audit mode, if narrowing an existing snapshot with --view-prefix, verify compatibility!
            if snap_prefix and args.view_prefix and not args.view_prefix.startswith(snap_prefix):
                raise ValueError(
                    f"Scope mismatch (P0-07): CLI --view-prefix '{args.view_prefix}' conflicts with snapshot scope '{snap_prefix}'."
                )
            eff_prefix = args.view_prefix or snap_prefix

        if eff_prefix:
            snap["views"] = {
                k: v for k, v in (snap.get("views") or {}).items() if k.startswith(eff_prefix)
            }
            snap["local_tables"] = [
                t for t in (snap.get("local_tables") or [])
                if t.get("table_name", "").startswith(eff_prefix)
            ]

        # P0-07 (M01-M02): ALWAYS recompute & persist effective scope on the snapshot so any
        # secondary `--export-json` faithfully records its narrowed scope and `full_export=False`!
        schemas_seen = sorted({(v.get("schema_name") or "main") for v in (snap.get("views") or {}).values()}) or ["main"]
        snap["manifest_version"] = 2
        snap["view_prefix_filter"] = eff_prefix
        snap["scope"] = {
            "view_prefix_filter": eff_prefix,
            "full_export": bool(snap_full and not eff_prefix),
            "schemas": schemas_seen,
        }
        snap["non_main_schemas"] = sorted(s for s in schemas_seen if s != "main")

        # P1-05 (M16): Enforce single-schema 'main' check on JSON inputs BEFORE sending any DDL!
        validate_snapshot_schemas(snap, allow_non_main_schema=allow_non_main)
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
    """Lexer-based relation dependency extractor (closes P2-02)."""
    lower_map = {k.lower(): k for k in known_views}
    self_lower = view_name.lower()

    tokens = [t for t in tokenize_sql(sql) if t[0] not in ("SPACE", "COMMENT")]

    paren_depth = 0
    saw_view = False
    body_start = 0
    for idx, (kind, text, _s, _e) in enumerate(tokens):
        if kind == "SYMBOL" and text == "(":
            paren_depth += 1
        elif kind == "SYMBOL" and text == ")":
            paren_depth = max(0, paren_depth - 1)
        elif paren_depth == 0 and kind == "WORD":
            u = ascii_upper(text)
            if not saw_view and u == "VIEW":
                saw_view = True
            elif saw_view and u == "AS":
                body_start = idx + 1
                break

    body = tokens[body_start:]

    cte_names: Set[str] = set()
    i = 0
    if body and body[0][0] == "WORD" and ascii_upper(body[0][1]) == "WITH":
        i = 1
        if i < len(body) and body[i][0] == "WORD" and ascii_upper(body[i][1]) == "RECURSIVE":
            i += 1
        while i < len(body):
            if body[i][0] in ("WORD", "IDENT"):
                cte_name = unquote_ident(body[i][0], body[i][1]).lower()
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
                if j < len(body) and body[j][0] == "WORD" and ascii_upper(body[j][1]) == "AS":
                    cte_names.add(cte_name)
                    j += 1
                    if j < len(body) and body[j][0] == "WORD" and ascii_upper(body[j][1]) in ("NOT", "MATERIALIZED"):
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
        if pos < n and body[pos][0] == "WORD" and ascii_upper(body[pos][1]) == "LATERAL":
            pos += 1
        if pos >= n or body[pos][0] not in ("WORD", "IDENT"):
            return pos
        parts = [unquote_ident(body[pos][0], body[pos][1])]
        p = pos + 1
        while p + 1 < n and body[p][0] == "SYMBOL" and body[p][1] == "." and body[p + 1][0] in ("WORD", "IDENT"):
            parts.append(unquote_ident(body[p + 1][0], body[p + 1][1]))
            p += 2
        if p < n and body[p][0] == "SYMBOL" and body[p][1] == "(":
            return p
        rel_name = parts[-1]
        rl = rel_name.lower()
        if rl != self_lower and rl not in cte_names and rl in lower_map:
            deps.add(lower_map[rl])
        return p

    while i < n:
        kind, text, _s, _e = body[i]
        if kind == "WORD" and ascii_upper(text) in ("FROM", "JOIN"):
            kw = ascii_upper(text)
            i = consume_relation(i + 1)
            if kw == "FROM":
                while i < n:
                    tk, tt, _s2, _e2 = body[i]
                    if tk == "SYMBOL" and tt == ",":
                        i = consume_relation(i + 1)
                        continue
                    if tk == "SYMBOL" and tt in (")", ";"):
                        break
                    if tk == "WORD" and ascii_upper(tt) in clause_terminators:
                        break
                    i += 1
                continue
        i += 1

    return sorted(deps)


def topological_sort_views(views: Dict[str, dict]) -> Tuple[List[str], List[str]]:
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


def load_existing_manifest(
    managed_manifest_path: str,
    target_uri: str = "",
) -> Tuple[Dict[str, dict], Optional[dict]]:
    """Load an existing managed manifest (v2 list or v3 entry-map with sql_sha256 & target binding)."""
    if not managed_manifest_path or not os.path.exists(managed_manifest_path):
        return {}, None
    with open(managed_manifest_path, "r", encoding="utf-8") as f:
        manifest = json.load(f)
    m_target = manifest.get("target_flight") or ""
    if m_target and target_uri and m_target != target_uri:
        raise ValueError(
            f"Managed manifest target '{m_target}' does not match current --target-flight '{target_uri}'"
        )
    entries: Dict[str, dict] = {}
    raw_entries = manifest.get("managed_entries")
    if isinstance(raw_entries, dict):
        for k, v in raw_entries.items():
            entries[k] = dict(v) if isinstance(v, dict) else {}
    else:
        for name in manifest.get("managed_views") or []:
            entries[name] = {}
    return entries, manifest


def load_prune_authority(
    managed_manifest_path: str,
    prune_list_path: str,
    effective_prefix: str,
    target_uri: str = "",
) -> Tuple[Optional[Dict[str, Optional[str]]], Set[str]]:
    """Load verified ownership map (`view_name -> expected_sql_sha256 or None`) and explicit prune list.
    Closes P0-07 (M03-M05 + independent target recreation drift protection).
    """
    manifest_map: Optional[Dict[str, Optional[str]]] = None
    explicit_list: Set[str] = set()
    if managed_manifest_path:
        entries, manifest = load_existing_manifest(managed_manifest_path, target_uri=target_uri)
        if manifest is None:
            raise FileNotFoundError(f"Managed manifest not found: {managed_manifest_path}")
        m_prefix = (manifest.get("scope") or {}).get("view_prefix_filter", "") or ""
        if m_prefix and effective_prefix and not effective_prefix.startswith(m_prefix):
            raise ValueError(
                f"Managed manifest scope '{m_prefix}' conflicts with effective scope '{effective_prefix}'"
            )
        if m_prefix and not effective_prefix:
            raise ValueError(
                f"Managed manifest is scoped to '{m_prefix}', cannot apply to unscoped target"
            )
        manifest_map = {k: (v.get("sql_sha256") or None) for k, v in entries.items()}
    if prune_list_path:
        with open(prune_list_path, "r", encoding="utf-8") as f:
            raw = json.load(f)
        explicit_list = set(raw if isinstance(raw, list) else raw.get("prune_views", []))
    return manifest_map, explicit_list


def merge_manifest_scope_prefix(existing_manifest: Optional[dict], effective_prefix: str) -> str:
    """Preserve a broader pre-existing manifest scope header when running a narrower diff/apply (P0-07).
    E.g., existing `team_` merged with narrowed `team_a` keeps `team_` so later `team_` runs stay valid.
    """
    if not existing_manifest:
        return effective_prefix
    prev_prefix = (existing_manifest.get("scope") or {}).get("view_prefix_filter", "") or ""
    if not prev_prefix:
        return ""
    if effective_prefix.startswith(prev_prefix):
        return prev_prefix
    return effective_prefix


def save_managed_manifest(
    path: str,
    effective_prefix: str,
    managed_entries: Dict[str, dict],
    target_uri: str = "",
) -> None:
    """Atomically publish managed manifest v3 (only called AFTER verify succeeds, P0-07)."""
    payload = {
        "manifest_version": 3,
        "updated_at": datetime.datetime.now().isoformat(timespec="seconds"),
        "target_flight": target_uri,
        "scope": {
            "view_prefix_filter": effective_prefix,
            "full_export": not bool(effective_prefix),
        },
        "managed_views": sorted(managed_entries.keys()),
        "managed_entries": {k: managed_entries[k] for k in sorted(managed_entries.keys())},
    }
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp_path = f"{path}.tmp.{os.getpid()}"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, path)


def run_verify(
    source_snap: dict,
    target_conn,
    view_prefix: str = "",
    smoke_explain: bool = False,
) -> bool:
    """Verify exact dual-end parity: view set, normalized SQL definition, view/column comments,
    and MANDATORY column schema on both sides (missing columns fails verify, closes P0-08 M10-M11).
    """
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
    missing_schema_evidence = []
    vcomment_mismatches = []
    ccomment_mismatches = []

    for v in sorted(src_names & tgt_names):
        srec = src_views[v]
        trec = tgt_views[v]
        if normalize_sql_for_diff(srec["sql"]) != normalize_sql_for_diff(trec["sql"]):
            sql_mismatches.append(v)
        if srec.get("view_comment") != trec.get("view_comment"):
            vcomment_mismatches.append(v)
        sc = srec.get("column_comments", {})
        tc = trec.get("column_comments", {})
        if sc != tc:
            ccomment_mismatches.append((v, len(sc), len(tc)))

        # P0-08 (M10-M11): Both source AND target MUST provide non-empty column schema evidence!
        s_cols = srec.get("columns")
        t_cols = trec.get("columns")
        if not s_cols or not t_cols:
            missing_schema_evidence.append(v)
        elif s_cols != t_cols:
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
    print(f"  Missing Column Schema Evidence       : {len(missing_schema_evidence)} {missing_schema_evidence[:5]}")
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
        and not missing_schema_evidence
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
    ap.add_argument("--prune-deleted", action="store_true", help="In --mode diff, DROP previously managed or explicitly approved views deleted in source")
    ap.add_argument("--managed-manifest", default="", help="JSON state file recording views owned/migrated by this tool (required for safe --prune-deleted)")
    ap.add_argument("--adopt-existing", action="store_true", help="Explicitly adopt pre-existing identical target views into --managed-manifest (default: zero-write views are NOT adopted)")
    ap.add_argument("--force-prune-drifted", action="store_true", help="Allow pruning a managed view even if its target SQL diverged from the manifest hash")
    ap.add_argument("--prune-list", default="", help="Optional JSON file listing explicitly approved view names allowed to be pruned")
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
            existing_entries, existing_manifest = (
                load_existing_manifest(args.managed_manifest, target_uri=args.target_flight)
                if args.managed_manifest
                else ({}, None)
            )
            v_ok, c_ok, failed = apply_view_set(target_conn, source_snap["views"], dry_run=args.dry_run)
            tag = "[DRY-RUN]" if args.dry_run else "[APPLY]"
            print(f"\n{tag} Done in {time.perf_counter()-t0:.2f}s: views={v_ok}, comments={c_ok}, failed={len(failed)}")
            for fitem in failed[:15]:
                print(f"  [FAILED] {fitem['view_name']}: {fitem['error']}")
            if not args.dry_run:
                ok = run_verify(source_snap, target_conn, effective_prefix, smoke_explain=args.smoke_explain)
                if failed or not ok:
                    sys.exit(1)
                # Publish manifest atomically ONLY after verify succeeds, preserving out-of-scope entries!
                if args.managed_manifest:
                    merged_entries = dict(existing_entries)
                    for vname, srec in source_snap["views"].items():
                        merged_entries[vname] = {"sql_sha256": compute_view_sql_sha256(srec["sql"])}
                    manifest_scope = merge_manifest_scope_prefix(existing_manifest, effective_prefix)
                    save_managed_manifest(
                        args.managed_manifest,
                        manifest_scope,
                        merged_entries,
                        target_uri=args.target_flight,
                    )

        elif args.mode == "diff":
            existing_entries, existing_manifest = (
                load_existing_manifest(args.managed_manifest, target_uri=args.target_flight)
                if args.managed_manifest
                else ({}, None)
            )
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

            extra_in_scope = sorted(
                v for v in (set(tgt_views.keys()) - set(src_views.keys()))
                if not effective_prefix or v.startswith(effective_prefix)
            )

            # P0-07 (M03-M05 + legacy hashless v2 protection + independent recreation drift guard):
            # Prune ONLY views backed by:
            #   (a) explicit one-shot `--prune-list`, OR
            #   (b) v3 `--managed-manifest` entry with a verified `sql_sha256` matching target's SQL!
            # Legacy v2 manifest entries lacking `sql_sha256` are NOT silently dropped unless
            # `--force-prune-drifted` is explicitly passed.
            to_delete: List[Tuple[str, Optional[str]]] = []
            unmanaged_extra: List[str] = []
            drifted_extra: List[str] = []
            legacy_unverified_extra: List[str] = []
            if args.prune_deleted and extra_in_scope:
                try:
                    manifest_map, explicit_list = load_prune_authority(
                        args.managed_manifest,
                        args.prune_list,
                        effective_prefix,
                        target_uri=args.target_flight,
                    )
                except Exception as e:
                    print(f"ERROR: {e}", file=sys.stderr)
                    sys.exit(2)
                if manifest_map is None and not explicit_list:
                    print(
                        f"ERROR: --prune-deleted requires --managed-manifest <file> or --prune-list <file> "
                        f"to prove ownership before dropping {len(extra_in_scope)} extra view(s): {extra_in_scope[:10]}",
                        file=sys.stderr,
                    )
                    sys.exit(2)
                for vname in extra_in_scope:
                    if vname in explicit_list:
                        to_delete.append((vname, None))
                    elif manifest_map is not None and vname in manifest_map:
                        recorded_hash = manifest_map[vname]
                        if not recorded_hash:
                            if args.force_prune_drifted:
                                to_delete.append((vname, None))
                            else:
                                legacy_unverified_extra.append(vname)
                        else:
                            current_hash = compute_view_sql_sha256(tgt_views[vname]["sql"])
                            if recorded_hash != current_hash and not args.force_prune_drifted:
                                drifted_extra.append(vname)
                            else:
                                to_delete.append((vname, None if args.force_prune_drifted else recorded_hash))
                    else:
                        unmanaged_extra.append(vname)
            else:
                unmanaged_extra = extra_in_scope

            print(
                f"\n[DIFF] Scope={effective_prefix or '(FULL)'} | Changed/added views: {len(to_upsert)}, "
                f"Eligible prune: {len(to_delete)}, Unmanaged/skipped extra: {len(unmanaged_extra)}, "
                f"Drifted/protected: {len(drifted_extra)}, Legacy-unverified: {len(legacy_unverified_extra)}"
            )
            if unmanaged_extra and args.prune_deleted:
                print(f"  [SKIP UNMANAGED] Not in managed manifest / prune list (preserved): {unmanaged_extra[:10]}")
            if legacy_unverified_extra and args.prune_deleted:
                print(
                    f"  [SKIP LEGACY-UNVERIFIED] Legacy manifest entry lacks sql_sha256 (preserved; use --prune-list or --force-prune-drifted): {legacy_unverified_extra[:10]}"
                )
            if drifted_extra and args.prune_deleted:
                print(
                    f"  [SKIP DRIFTED] Target SQL diverged from manifest generation (preserved; pass --force-prune-drifted to override): {drifted_extra[:10]}"
                )

            upsert_failed: List[dict] = []
            if to_upsert:
                v_ok, c_ok, upsert_failed = apply_view_set(target_conn, to_upsert, dry_run=args.dry_run)
                print(f"[DIFF] Upserted views={v_ok}, comments={c_ok}, failed={len(upsert_failed)}")
                for fitem in upsert_failed[:15]:
                    print(f"  [FAILED] {fitem['view_name']}: {fitem['error']}")

            actually_dropped: Set[str] = set()
            drifted_at_drop: List[str] = []
            if upsert_failed and to_delete and args.prune_deleted:
                print(
                    f"[ABORT] Skipping --prune-deleted ({len(to_delete)} views) because {len(upsert_failed)} upsert(s) failed!",
                    file=sys.stderr,
                )
            elif to_delete and args.prune_deleted:
                dropped = 0
                drop_failed = []
                for vname, expected_hash in to_delete:
                    if args.dry_run:
                        print(f"  [DRY-RUN DROP] {vname}")
                        dropped += 1
                    else:
                        try:
                            # P0-07 pre-drop live hash verification: re-check live target definition
                            # immediately before DROP so concurrent independent recreation after scan
                            # is detected and preserved instead of silently dropped!
                            if expected_hash:
                                live_snap = extract_from_duckdb_conn(
                                    lambda sql: flight_query(target_conn, sql),
                                    source_label="target-predrop-check",
                                    view_prefix=vname,
                                )
                                live_rec = (live_snap.get("views") or {}).get(vname)
                                if live_rec is None:
                                    actually_dropped.add(vname)
                                    continue
                                live_hash = compute_view_sql_sha256(live_rec["sql"])
                                if live_hash != expected_hash:
                                    drifted_at_drop.append(vname)
                                    print(
                                        f"  [SKIP DRIFTED-AT-DROP] '{vname}' changed on target before DROP (preserved)!",
                                        file=sys.stderr,
                                    )
                                    continue
                            flight_exec_ddl(target_conn, f"DROP VIEW IF EXISTS {quote_ident(vname)}")
                            dropped += 1
                            actually_dropped.add(vname)
                        except Exception as e:
                            drop_failed.append((vname, str(e).splitlines()[0][:160]))
                print(f"[DIFF] Pruned {dropped} deleted managed views (failed={len(drop_failed)}, drifted_at_drop={len(drifted_at_drop)})")
                if drop_failed or drifted_at_drop:
                    for vn, err in drop_failed[:15]:
                        print(f"  [DROP FAILED] {vn}: {err}", file=sys.stderr)
                    sys.exit(1)
            elif extra_in_scope and not args.prune_deleted:
                print(f"[DIFF] Skipped dropping {len(extra_in_scope)} extra target views (pass --prune-deleted --managed-manifest <file>): {extra_in_scope[:10]}")

            if not args.dry_run:
                ok = run_verify(source_snap, target_conn, effective_prefix, smoke_explain=args.smoke_explain)
                if upsert_failed or not ok:
                    sys.exit(1)
                # P0-07: Publish manifest ONLY after verify passes!
                # Preserve out-of-scope entries & broader header scope; record ONLY previously owned
                # views + actually upserted views (zero-write pre-existing views are NEVER silently adopted!).
                if args.managed_manifest:
                    merged_entries = {
                        k: v for k, v in existing_entries.items() if k not in actually_dropped
                    }
                    for vname, srec in to_upsert.items():
                        merged_entries[vname] = {"sql_sha256": compute_view_sql_sha256(srec["sql"])}
                    if args.adopt_existing:
                        for vname, srec in src_views.items():
                            merged_entries.setdefault(
                                vname, {"sql_sha256": compute_view_sql_sha256(srec["sql"])}
                            )
                    else:
                        # Only refresh hash for entries that ALREADY hold verified v3 sql_sha256
                        # (NEVER auto-upgrade hashless legacy v2 entries on a zero-write diff!).
                        for vname, srec in src_views.items():
                            if vname in merged_entries and merged_entries[vname].get("sql_sha256"):
                                merged_entries[vname] = {
                                    "sql_sha256": compute_view_sql_sha256(srec["sql"])
                                }
                    manifest_scope = merge_manifest_scope_prefix(existing_manifest, effective_prefix)
                    save_managed_manifest(
                        args.managed_manifest,
                        manifest_scope,
                        merged_entries,
                        target_uri=args.target_flight,
                    )

        elif args.mode == "verify":
            ok = run_verify(source_snap, target_conn, effective_prefix, smoke_explain=args.smoke_explain)
            if not ok:
                sys.exit(1)
    finally:
        target_conn.close()


if __name__ == "__main__":
    main()

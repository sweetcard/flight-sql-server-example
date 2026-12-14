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
import re
from contextlib import closing
from urllib.parse import unquote, urlsplit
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


_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")


def ascii_lower(s: str) -> str:
    return s.translate(_LOWER)


def within(name, prefix):
    return ascii_lower(name).startswith(ascii_lower(prefix))


def aligned(records, names):
    """Retain original spellings, but line up corresponding identifiers for comparisons."""
    preferred = {ascii_lower(n): n for n in names}
    result = {}
    seen = set()
    for name, record in records.items():
        key = ascii_lower(name)
        if key in seen:
            raise ValueError(f"ASCII name collision: {name}")
        seen.add(key)
        result[preferred.get(key, name)] = record
    return result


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


def definition_tokens(sql):
    # Separate parity from the byte contract used by existing v3 manifests.
    tokens = [(k, t) for k, t, *_ in tokenize_sql(normalize_view_sql(sql))
              if k not in ("COMMENT", "SPACE")]
    if tokens[:4] == [("WORD", w) for w in ("CREATE", "OR", "REPLACE", "VIEW")] and len(tokens) > 4:
        if (len(tokens) > 6 and ascii_lower(unquote_ident(*tokens[4])) == "main"
                and tokens[5][1] == "."):
            del tokens[4:6]
        tokens[4] = ("NAME", ascii_lower(unquote_ident(*tokens[4])))
    for i, (kind, text) in enumerate(tokens):
        if kind == "IDENT":
            name = unquote_ident(kind, text)
            if (re.fullmatch(r"[^\W\d]\w*", name)
                    and ascii_upper(name) not in ASCII_SQL_KEYWORDS | {"CURRENT_DATE", "CURRENT_TIMESTAMP", "CURRENT_TIME", "DEFAULT"}):
                tokens[i] = ("WORD", name)
    # 2.0 prints ((a INNER JOIN b ON ...) INNER JOIN c ON ...).
    # Only unwrap the unaliased left spine of FROM. Never flatten the
    # right operand of a join or expression/subquery parentheses.
    pairs = parentheses(tokens)
    remove = set()
    for pos, token in enumerate(tokens):
        if token != ("WORD", "FROM"):
            continue
        i = pos + 1
        while i in pairs:
            end = pairs[i]
            if end + 1 < len(tokens) and tokens[end + 1][1] not in (
                    ")", "INNER", "WHERE", "GROUP", "ORDER", "HAVING", "LIMIT", "QUALIFY"):
                break
            j = i + 1
            join = False
            while j < end:
                if tokens[j][1] in ("SELECT", "WITH", "UNION", "EXCEPT", "INTERSECT", ","):
                    join = False
                    break
                if tokens[j:j+2] == [("WORD", "INNER"), ("WORD", "JOIN")]:
                    join = True
                j = pairs.get(j, j) + 1
            if not join:
                break
            remove.update((i, end))
            i += 1
    return [token for i, token in enumerate(tokens) if i not in remove]


def same_definition(left, right):
    return definition_tokens(left) == definition_tokens(right)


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


def name_issues(snap):
    seen = {}
    collisions = list(snap.get("collisions", []))
    trailing = []
    for name, rec in snap["views"].items():
        key = ascii_lower(name)
        if key in seen:
            collisions.append(f"{seen[key]} vs {name}")
        seen[key] = name
        if name.endswith(" "):
            trailing.append({"view": name})
        columns = {col[0] for col in rec.get("columns", [])} | set(rec.get("column_comments", {}))
        for column in sorted(columns):
            if column.endswith(" "):
                trailing.append({"view": name, "column": column})
    return collisions, trailing


def validate_snapshot_schemas(snap: dict, allow_non_main_schema: bool = False) -> None:
    """Enforce single-schema `'main'` contract across BOTH live extraction AND `--source-json` (closes P1-05 M16)."""
    if allow_non_main_schema:
        return
    non_main: Set[str] = set()
    for vname, rec in (snap.get("views") or {}).items():
        sch = ascii_lower(rec.get("schema_name") or "main")
        if sch != "main":
            non_main.add(f"{sch}.{vname}")
    if non_main:
        raise ValueError(
            f"Unsupported non-'main' schema view(s) in snapshot ({sorted(non_main)[:10]}); "
            f"Rust v2 stateless catalog currently manages only 'main' schema. "
            f"Refusing mutation before sending any DDL."
        )


    collisions, trailing = name_issues(snap)
    if collisions or trailing:
        raise ValueError(f"ASCII collisions={collisions}, trailing_spaces={trailing}. No DDL sent.")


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
    macro_rows = query_fn(
        "SELECT schema_name, function_name, function_type "
        "FROM duckdb_functions() WHERE NOT internal AND function_type IN ('macro', 'table_macro') "
        "ORDER BY function_name"
    )

    # Key column metadata by (database_name, schema_name, table_name) (P1-05)
    col_comments_map: Dict[Tuple[str, str, str], Dict[str, str]] = collections.defaultdict(dict)
    col_schema_map: Dict[Tuple[str, str, str], List[List[str]]] = collections.defaultdict(list)
    view_ids = collections.defaultdict(list)
    for db, sch, name, *_ in views_rows:
        ident = (db or "", sch or "main", name)
        view_ids[tuple(map(ascii_lower, ident))].append(ident)
    for row in col_rows:
        if len(row) == 6:
            db, sch, tname, cname, dtype, comment = row
        else:
            db, sch, tname, cname, comment = row
            dtype = ""
        db_key = db or ""
        sch_key = sch or "main"
        identity = (db_key, sch_key, tname)
        matches = view_ids.get(tuple(map(ascii_lower, identity)), [])
        if len(matches) == 1:
            identity = matches[0]
        if dtype:
            col_schema_map[identity].append([str(cname), str(dtype)])
        if comment is not None:
            col_comments_map[identity][str(cname)] = str(comment)

    views: Dict[str, dict] = {}
    non_main_schemas: Set[str] = set()
    schemas_seen: Set[str] = set()
    collisions: List[str] = []

    for db_name, schema_name, vname, sql, comment in views_rows:
        if view_prefix and not within(vname, view_prefix):
            continue
        db_key = db_name or ""
        sch = schema_name or "main"
        schemas_seen.add(sch)
        if ascii_lower(sch) != "main":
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

    local_tables = []
    for db_name, schema_name, tname, est_size in table_rows:
        if view_prefix and not within(tname, view_prefix):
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
        "collisions": collisions,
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
        if not within(cli_prefix, snap_prefix):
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
            if snap_prefix and args.view_prefix and not within(args.view_prefix, snap_prefix):
                raise ValueError(
                    f"Scope mismatch (P0-07): CLI --view-prefix '{args.view_prefix}' conflicts with snapshot scope '{snap_prefix}'."
                )
            eff_prefix = args.view_prefix or snap_prefix

        if eff_prefix:
            snap["views"] = {
                k: v for k, v in (snap.get("views") or {}).items() if within(k, eff_prefix)
            }
            snap["local_tables"] = [
                t for t in (snap.get("local_tables") or [])
                if within(t.get("table_name", ""), eff_prefix)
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
        snap["non_main_schemas"] = sorted(s for s in schemas_seen if ascii_lower(s) != "main")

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


def compact_tokens(sql):
    return [(kind, text) for kind, text, *_ in tokenize_sql(sql) if kind not in ("SPACE", "COMMENT")]


def parentheses(tokens):
    stack, pairs = [], {}
    for i, (_, token) in enumerate(tokens):
        if token == "(":
            stack.append(i)
        elif token == ")" and stack:
            pairs[stack.pop()] = i
    return pairs


def extract_dependencies(view_name: str, sql: str, known_views: Set[str]) -> List[str]:
    names = {ascii_lower(n): n for n in known_views}
    tokens = compact_tokens(sql)
    pairs = parentheses(tokens)
    deps = set()

    def word(i):
        return ascii_upper(tokens[i][1]) if i < len(tokens) else ""

    def ident(i):
        return ascii_lower(unquote_ident(*tokens[i]))

    def scan(i, end, inherited):
        hidden = set(inherited)
        if word(i) == "WITH":
            i += 1
            recursive = word(i) == "RECURSIVE"
            i += int(recursive)
            while i < end:
                name = ident(i)
                i += 1
                if i in pairs:  # column aliases
                    i = pairs[i] + 1
                if word(i) != "AS":
                    break
                i += 1
                while word(i) in ("NOT", "MATERIALIZED"):
                    i += 1
                if i not in pairs:
                    break
                scan(i + 1, pairs[i], hidden | {name} if recursive else hidden)
                hidden.add(name)
                i = pairs[i] + 1
                if word(i) != ",":
                    break
                i += 1

        in_from = False
        while i < end:
            if i in pairs:
                scan(i + 1, pairs[i], hidden)
                i = pairs[i] + 1
                continue
            kw = word(i)
            i += 1
            if kw in ("WHERE", "HAVING", "GROUP", "ORDER", "LIMIT", "QUALIFY", "WINDOW",
                      "UNION", "INTERSECT", "EXCEPT", "SELECT", "OFFSET"):
                in_from = False
            if kw not in ("FROM", "JOIN") and not (in_from and kw == ","):
                continue
            in_from = True
            if word(i) == "LATERAL":
                i += 1
            if i >= end or tokens[i][0] not in ("WORD", "IDENT"):
                continue
            first = i
            while i + 2 < end and word(i + 1) == "." and tokens[i + 2][0] in ("WORD", "IDENT"):
                i += 2
            key = ident(i)
            if (word(i + 1) != "(" and key in names and key != ascii_lower(view_name)
                    and (i != first or key not in hidden)):
                deps.add(names[key])
            i += 1

    start = 0
    if word(0) == "CREATE":
        start = next((i + 1 for i in range(len(tokens)) if word(i) == "AS"), 0)
    scan(start, len(tokens), set())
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
        return (0 if within(n, "ds_") else 1, ascii_lower(n), n)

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


def string_value(text):
    if text.startswith("$"):
        size = text.index("$", 1) + 1
        return text[size:-size]
    return text[1:-1].replace("''", "'")


def external_references(sql):
    tokens = compact_tokens(sql)
    pairs = parentheses(tokens)
    paths, reasons = set(), set()
    for i, (kind, text) in enumerate(tokens):
        prev = ascii_lower(tokens[i-1][1]) if i else ""
        # Legacy duckdb_views() renders FROM 's3://...' as FROM "s3://...".
        if kind == "IDENT" and prev in ("from", "join", "lateral"):
            value = unquote_ident(kind, text)
            if not re.match(r"^(?:[a-zA-Z][\w+.-]*://|/|\.\.?/|[a-zA-Z]:[\\/])", value):
                continue
        elif kind == "STRING":
            value = string_value(text)
        else:
            continue
        if prev in ("from", "join", "lateral"):
            reasons.add("literal_table")
            paths.add(value)
        elif re.match(r"^(?:[a-zA-Z][\w+.-]*://|/|\.\.?/|[a-zA-Z]:[\\/])", value):
            paths.add(value)
    for start, end in pairs.items():
        if not start:
            continue
        func = ascii_lower(unquote_ident(*tokens[start-1]))
        if not (func.startswith("read_") or func in ("parquet_scan", "csv_scan", "glob")):
            continue
        depth = 0
        for kind, text in tokens[start+1:end]:
            if text == "," and not depth:
                break
            if text in ("[", "("):
                depth += 1
            elif text in ("]", ")"):
                depth -= 1
            elif kind == "STRING":
                value = string_value(text)
                paths.add(value)
                if any(c in value for c in "*?["):
                    reasons.add("wildcard")
    return sorted(paths), sorted(reasons)


def path_allowed(path, prefixes):
    if ".." in unquote(path).replace("\\", "/").split("/"):
        return False
    return any(path == p or path.startswith(p if p.endswith("/") else p + "/") for p in prefixes if p)


def audit_report(snap, prefixes):
    views = snap["views"]
    collisions, trailing = name_issues(snap)
    report = dict(view_count=len(views),
                  column_comment_count=sum(len(r.get("column_comments", {})) for r in views.values()),
                  non_main_schemas=snap.get("non_main_schemas", []),
                  non_main_views=[n for n, r in views.items() if ascii_lower(r.get("schema_name") or "main") != "main"],
                  custom_macros=snap.get("custom_macros", []), local_tables=[],
                  collisions=collisions, trailing_spaces=trailing,
                  incompatible_or_needs_rewrite={}, outside_allowed_prefix={}, external_files={})
    for t in snap.get("local_tables", []):
        table = ".".join(quote_ident(t[k]) for k in ("database_name", "schema_name", "table_name") if t.get(k))
        path = "'s3://<bucket>/<unique-key>.parquet'"
        report["local_tables"].append(dict(t,
            copy_sql=f"COPY (SELECT * FROM {table}) TO {path} (FORMAT PARQUET, COMPRESSION 'ZSTD');",
            view_sql=f"CREATE VIEW {quote_ident(t['table_name'])} AS SELECT * FROM read_parquet({path});"))
    for name, record in views.items():
        paths, issues = external_references(record["sql"])
        if paths:
            report["external_files"][name] = paths
        if issues:
            report["incompatible_or_needs_rewrite"][name] = issues
        outside = [p for p in paths if prefixes and not path_allowed(p, prefixes)]
        if outside:
            report["outside_allowed_prefix"][name] = outside
    return report


def print_audit_report(snap: dict, prefixes=(), path="") -> None:
    report = audit_report(snap, prefixes)
    _, cyclic = topological_sort_views(snap["views"])
    report["cyclic_or_blocked"] = cyclic
    report["view_comment_count"] = sum(r.get("view_comment") is not None for r in snap["views"].values())
    print("Legacy DuckDB Catalog Audit Report")
    for key, value in report.items():
        if key != "external_files":
            print(f"  {key}: {json.dumps(value, ensure_ascii=False)}")
    if path:
        with open(path, "w", encoding="utf-8") as stream:
            json.dump(report, stream, ensure_ascii=False, indent=2)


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
    aligned(entries, ())  # reject ambiguous ownership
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
        if m_prefix and effective_prefix and not within(effective_prefix, m_prefix):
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
    if within(effective_prefix, prev_prefix):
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


def column_keys(cols):
    return [(ascii_lower(name), dtype) for name, dtype in cols]


def run_verify(
    source_snap: dict,
    target_conn,
    view_prefix: str = "",
    smoke_explain: bool = False,
    verified_target=None,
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
    tgt_views = aligned(target_snap["views"], src_views)
    if verified_target is not None:
        verified_target.update(tgt_views)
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
        if not same_definition(srec["sql"], trec["sql"]):
            sql_mismatches.append(v)
        if srec.get("view_comment") != trec.get("view_comment"):
            vcomment_mismatches.append(v)
        sc = srec.get("column_comments", {})
        tc = trec.get("column_comments", {})
        if sc != aligned(tc, sc):
            ccomment_mismatches.append((v, len(sc), len(tc)))

        # P0-08 (M10-M11): Both source AND target MUST provide non-empty column schema evidence!
        s_cols = srec.get("columns")
        t_cols = trec.get("columns")
        if not s_cols or not t_cols:
            missing_schema_evidence.append(v)
        elif column_keys(s_cols) != column_keys(t_cols):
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


def check_zero_write(names, entries, target):
    drifted = []
    for name in names:
        recorded = entries.get(name, {}).get("sql_sha256")
        if recorded and recorded != compute_view_sql_sha256(target[name]["sql"]):
            drifted.append(name)
    if drifted:
        print(f"ERROR: drifted_zero_write={sorted(drifted)}. Review ownership before explicit --adopt-existing.",
              file=sys.stderr)
        sys.exit(1)


def verify_catalog(url, snap, prefix):
    import pymysql
    u = urlsplit(url)
    if u.scheme != "mysql" or not u.hostname or not u.path.strip("/"):
        raise ValueError("Expected mysql://user:password@host:port/database")
    with closing(pymysql.connect(host=u.hostname, port=u.port or 3306, user=unquote(u.username or ""),
                                 password=unquote(u.password or ""), database=unquote(u.path[1:]),
                                 charset="utf8mb4", autocommit=False)) as db, db.cursor() as cur:
        def rows(query):
            cur.execute(query)
            return cur.fetchall()

        version = " ".join(rows("SELECT VERSION(), @@version_comment")[0])
        order = "N/A"
        if "oceanbase" in ascii_lower(version):
            ddl = rows("SHOW CREATE TABLE engine_catalog_rev_alloc")[0][1]
            if not re.search(r"\bAUTO_INCREMENT_MODE\s*=\s*['\"]?ORDER\b", ddl, re.I):
                raise ValueError("OceanBase requires AUTO_INCREMENT_MODE=ORDER")
            order = "ORDER"
        allocated, required = rows("SELECT COALESCE(MAX(rev),0), "
                                   "(SELECT COALESCE(MAX(revision),0) FROM engine_catalog_views) "
                                   "FROM engine_catalog_rev_alloc")[0]
        views = {}
        missing_keys = missing_digests = 0
        for name, key, digest, sql, comment in rows(
                "SELECT view_name,canonical_key,definition_digest,view_sql,view_comment "
                "FROM engine_catalog_views WHERE deleted=0"):
            missing_keys += key is None
            missing_digests += digest is None
            if key != ascii_lower(name) or not digest:
                raise ValueError(f"Invalid canonical_key or definition_digest: {name}")
            if within(name, prefix):
                views[name] = dict(sql=sql, view_comment=comment, column_comments={})
        for name, col, value in rows("SELECT view_name,column_name,comment_text "
                                     "FROM engine_catalog_column_comments WHERE comment_text IS NOT NULL"):
            if within(name, prefix):
                views[name]["column_comments"][col] = value
        source = snap["views"]
        views = aligned(views, source)
        comments = sum(len(v["column_comments"]) for v in views.values())
        print(f"Catalog active={len(views)} column_comments={comments} canonical_key_null={missing_keys} "
              f"definition_digest_null={missing_digests} allocated={allocated} required={required} "
              f"AUTO_INCREMENT_MODE={order}")
        if allocated < required or set(views) != set(source):
            raise ValueError("Catalog revision or active view set mismatch")
        for name, v in views.items():
            expected = source[name]
            cc = expected.get("column_comments", {})
            if (not same_definition(v["sql"], expected["sql"]) or v["view_comment"] != expected.get("view_comment")
                    or aligned(v["column_comments"], cc) != cc):
                raise ValueError(f"Catalog definition/comment mismatch: {name}")


def open_endpoint(args, uri, user, password):
    return connect_flight(uri, user, password, args.tls_skip_verify, args.tls_root_certs)


def samples(query, names):
    result = {}
    for name in names:
        table = quote_ident(name)
        result[name] = (query(f"SELECT COUNT(*) FROM {table}"),
                        query(f"SELECT * FROM {table} ORDER BY ALL ASC NULLS LAST LIMIT 10"))
    return result


def verify_endpoints(args, snap):
    views = snap["views"]
    if args.verify_catalog_mysql_url:
        verify_catalog(args.verify_catalog_mysql_url, snap, args.view_prefix)
    expected = {}
    if args.sample_compare:
        names = sorted(views, key=ascii_lower)[:args.sample_compare]
        if args.source_db:
            import duckdb
            with closing(duckdb.connect(args.source_db, read_only=True)) as source:
                expected = samples(lambda sql: source.execute(sql).fetchall(), names)
        else:
            with closing(open_endpoint(args, args.source_flight, args.source_user, args.source_password)) as source:
                expected = samples(lambda sql: flight_query(source, sql), names)

    readers = [u.strip() for u in args.verify_reader_flights.split(",")] if args.verify_reader_flights else []
    if len(set(readers)) != len(readers) or "" in readers:
        raise ValueError("Specify distinct reader endpoints")
    endpoints = [(uri, args.reader_user, args.reader_password) for uri in readers]
    if expected and not readers:
        endpoints.append((args.target_flight, args.target_user, args.target_password))
    for uri, user, password in endpoints:
        with closing(open_endpoint(args, uri, user, password)) as client:
            def query(sql):
                return flight_query(client, sql)

            if readers:
                columns = collections.defaultdict(list)
                for name, col, dtype in query("SELECT table_name,column_name,data_type FROM information_schema.columns "
                                              "WHERE table_schema='main' ORDER BY table_name,ordinal_position"):
                    columns[ascii_lower(name)].append((col, dtype))
                for name, record in views.items():
                    query(f"SELECT * FROM {quote_ident(name)} LIMIT 0")
                    actual = columns[ascii_lower(name)]
                    if not actual or column_keys(actual) != column_keys(record["columns"]):
                        raise ValueError(f"Reader column type mismatch: {name}")
                print(f"Reader {uri} LIMIT 0 and schema {len(views)}/{len(views)}")
            if expected:
                for name, value in expected.items():
                    if samples(query, [name])[name] != value:
                        raise ValueError(f"COUNT or ordered sample mismatch: {name}")
                print(f"Samples {uri} count and ordered rows {len(expected)}/{len(expected)}")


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
    ap.add_argument("--audit-report-json", default="")
    ap.add_argument("--allowed-prefix", action="append", default=[])
    ap.add_argument("--verify-catalog-mysql-url", default=os.getenv("MIGRATION_VERIFY_URL", ""))
    ap.add_argument("--verify-reader-flights", default="")
    ap.add_argument("--reader-user", default="")
    ap.add_argument("--reader-password", default=os.getenv("MIGRATION_READER_PASSWORD", ""))
    ap.add_argument("--sample-compare", type=int, default=0, metavar="N",
                    help="Compare COUNT(*) and first 10 ordered rows for the first N views on each endpoint")
    args = ap.parse_args()
    if args.sample_compare < 0 or (args.sample_compare and (args.source_json or not (args.source_flight or args.source_db))):
        ap.error("--sample-compare requires a live or file source and non-negative N")
    if args.verify_reader_flights and not (args.reader_user and args.reader_password):
        ap.error("Reader credentials required")
    if args.mode != "verify" and (args.verify_reader_flights or args.sample_compare or args.verify_catalog_mysql_url):
        ap.error("Post-migration checks require --mode verify")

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

    print_audit_report(source_snap, args.allowed_prefix, args.audit_report_json)
    if args.mode == "audit":
        return

    if args.mode == "verify":
        # In steady state neither identity can query duckdb_views(). Validate
        # definitions/comments in the shared catalog and schemas via the readers.
        if not args.target_flight and not (args.verify_reader_flights and args.verify_catalog_mysql_url):
            ap.error("Provide --target-flight or both catalog and reader checks")
        try:
            if args.target_flight:
                with closing(open_endpoint(args, args.target_flight, args.target_user, args.target_password)) as target:
                    if not run_verify(source_snap, target, args.view_prefix, args.smoke_explain):
                        sys.exit(1)
            verify_endpoints(args, source_snap)
        except Exception as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            sys.exit(1)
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
            existing_entries = aligned(existing_entries, source_snap["views"])
            v_ok, c_ok, failed = apply_view_set(target_conn, source_snap["views"], dry_run=args.dry_run)
            tag = "[DRY-RUN]" if args.dry_run else "[APPLY]"
            print(f"\n{tag} Done in {time.perf_counter()-t0:.2f}s: views={v_ok}, comments={c_ok}, failed={len(failed)}")
            for fitem in failed[:15]:
                print(f"  [FAILED] {fitem['view_name']}: {fitem['error']}")
            if not args.dry_run:
                verified = {}
                ok = run_verify(source_snap, target_conn, effective_prefix, args.smoke_explain, verified)
                if failed or not ok:
                    sys.exit(1)
                # Publish manifest atomically ONLY after verify succeeds, preserving out-of-scope entries!
                if args.managed_manifest:
                    merged_entries = dict(existing_entries)
                    for vname, srec in source_snap["views"].items():
                        merged_entries[vname] = {"sql_sha256": compute_view_sql_sha256(verified[vname]["sql"])}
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
            tgt_views = aligned(target_snap["views"], src_views)
            existing_entries = aligned(existing_entries, list(src_views) + list(tgt_views))

            to_upsert: Dict[str, dict] = {}
            for vname, srec in src_views.items():
                trec = tgt_views.get(vname)
                if trec is None:
                    to_upsert[vname] = srec
                else:
                    sql_changed = not same_definition(srec["sql"], trec["sql"])
                    vc_changed = srec.get("view_comment") != trec.get("view_comment")
                    sc = srec.get("column_comments", {})
                    cc_changed = sc != aligned(trec.get("column_comments", {}), sc)
                    if sql_changed or vc_changed or cc_changed:
                        to_upsert[vname] = srec

            # Preflight all zero-write entries before even unrelated upserts or drops.
            if not args.adopt_existing:
                check_zero_write(src_views.keys() - to_upsert.keys(), existing_entries, tgt_views)

            extra_in_scope = sorted(
                v for v in (set(tgt_views.keys()) - set(src_views.keys()))
                if not effective_prefix or within(v, effective_prefix)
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
                explicit_list = set(aligned(dict.fromkeys(explicit_list), tgt_views))
                if manifest_map is not None:
                    manifest_map = aligned(manifest_map, tgt_views)
                for vname in extra_in_scope:
                    if vname in explicit_list:
                        to_delete.append((vname, compute_view_sql_sha256(tgt_views[vname]["sql"])))
                    elif manifest_map is not None and vname in manifest_map:
                        recorded_hash = manifest_map[vname]
                        if not recorded_hash:
                            if args.force_prune_drifted:
                                to_delete.append((vname, compute_view_sql_sha256(tgt_views[vname]["sql"])))
                            else:
                                legacy_unverified_extra.append(vname)
                        else:
                            current_hash = compute_view_sql_sha256(tgt_views[vname]["sql"])
                            if recorded_hash != current_hash and not args.force_prune_drifted:
                                drifted_extra.append(vname)
                            else:
                                to_delete.append((vname, current_hash))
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
                                live_rec = aligned(live_snap["views"], [vname]).get(vname)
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
                verified = {}
                ok = run_verify(source_snap, target_conn, effective_prefix, args.smoke_explain, verified)
                if upsert_failed or not ok:
                    sys.exit(1)
                # P0-07: Publish manifest ONLY after verify passes!
                # Preserve out-of-scope entries & broader header scope; record ONLY previously owned
                # views + actually upserted views (zero-write pre-existing views are NEVER silently adopted!).
                if args.managed_manifest:
                    merged_entries = {
                        k: v for k, v in existing_entries.items() if k not in actually_dropped
                    }
                    written = set(to_upsert)
                    if args.adopt_existing:
                        written.update(src_views)
                    check_zero_write(src_views.keys() - written, existing_entries, verified)
                    for vname in written:
                        merged_entries[vname] = {"sql_sha256": compute_view_sql_sha256(verified[vname]["sql"])}
                    manifest_scope = merge_manifest_scope_prefix(existing_manifest, effective_prefix)
                    save_managed_manifest(
                        args.managed_manifest,
                        manifest_scope,
                        merged_entries,
                        target_uri=args.target_flight,
                    )

    finally:
        target_conn.close()


if __name__ == "__main__":
    main()

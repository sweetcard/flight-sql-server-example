use crate::error::FlightSqlError;
use crate::run_mode::RunMode;

/// High-level semantic category of a single SQL statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementKind {
    /// Proven read-only query returning a result set (SELECT, read-only WITH, VALUES, TABLE, FROM, PIVOT, UNPIVOT, EXPLAIN, DESCRIBE, SHOW, SUMMARIZE, safe metadata PRAGMA).
    Query,
    /// Shared catalog metadata DDL synchronized across cluster replicas:
    /// CREATE/DROP/ALTER VIEW, COMMENT ON VIEW, COMMENT ON COLUMN.
    CatalogDdl,
    /// Session-scoped temporary table/view DDL (CREATE TEMP TABLE/VIEW).
    TempDdl,
    /// Local physical table / schema / macro / attach DDL (forbidden in multi-instance stateless mode).
    PhysicalTableDdl,
    /// DML statements (INSERT, UPDATE, DELETE, MERGE, writable WITH ... INSERT/UPDATE/DELETE).
    Dml,
    /// COPY ... TO ... export (e.g. DataEase COPY TO s3://).
    CopyTo,
    /// CREATE/DROP SECRET.
    SecretDdl,
    /// Session settings (SET, RESET, USE).
    SessionSet,
    /// Explicit SQL transaction control (BEGIN, COMMIT, ROLLBACK, START TRANSACTION).
    Transaction,
    /// Potentially side-effecting PRAGMA or CALL procedures.
    PragmaOrCall,
    /// Unknown / other statements (CHECKPOINT, VACUUM, LOAD, INSTALL, EXPORT/IMPORT DATABASE, etc.) — default-deny for restricted callers.
    Other,
}

#[derive(Debug, Clone)]
pub struct SqlClassification {
    /// Classification of the leading statement (drives primary routing).
    pub kind: StatementKind,
    /// Per-statement classifications across ALL statements in the batch (closes P0-01 multi-statement bypass).
    pub statements: Vec<StatementKind>,
    pub statement_count: usize,
    pub is_write: bool,
    pub is_dirty_session: bool,
    pub has_returning: bool,
    pub is_copy_to: bool,
    pub is_read_only_unpreparable_candidate: bool,
    /// True iff `statement_count > 1` and EVERY sub-statement is `COMMENT ON VIEW` / `COMMENT ON COLUMN`
    /// (the sole multi-statement Catalog DDL batch permitted on unparameterized `StatementUpdate`, FA-P1-09).
    pub is_homogeneous_comment_batch: bool,
}

/// Read-only metadata PRAGMAs safe to allow as `Query` even in readonly / non-admin mode.
const SAFE_READONLY_PRAGMAS: &[&str] = &[
    "VERSION",
    "TABLE_INFO",
    "DATABASE_LIST",
    "SHOW_TABLES",
    "SHOW_TABLES_EXPANDED",
    "DATABASE_SIZE",
    "STORAGE_INFO",
    "COLLATIONS",
    "FUNCTIONS",
    "METADATA_INFO",
    "PLATFORM",
    "USER_AGENT",
];

fn classify_single_statement(stmt: &str) -> (StatementKind, bool, bool) {
    let tokens = leading_keywords(stmt, 6);
    let has_returning = contains_top_level_keyword(stmt, "RETURNING");

    let t0 = tokens.first().map(|s| s.as_str()).unwrap_or("");
    let t1 = tokens.get(1).map(|s| s.as_str()).unwrap_or("");
    let t2 = tokens.get(2).map(|s| s.as_str()).unwrap_or("");

    let kind = match t0 {
        "SELECT" | "VALUES" | "TABLE" | "FROM" | "DESCRIBE" | "DESC" | "SHOW" | "SUMMARIZE"
        | "PIVOT" | "UNPIVOT" => StatementKind::Query,

        // EXPLAIN ANALYZE (including parenthesized `EXPLAIN (ANALYZE) ...` / `EXPLAIN (FORMAT JSON, ANALYZE) ...`)
        // actually executes its inner statement; classify as non-readonly so restricted callers cannot run it.
        "EXPLAIN" => {
            if is_explain_analyze(stmt) {
                StatementKind::PragmaOrCall
            } else {
                StatementKind::Query
            }
        }

        "WITH" => scan_keywords(stmt, |word, top, body| {
            if !top && !body {
                return None;
            }
            match word.to_ascii_uppercase().as_str() {
                "COPY" => Some(StatementKind::CopyTo),
                "INSERT" | "UPDATE" | "DELETE" | "MERGE" => Some(StatementKind::Dml),
                _ => None,
            }
        }).unwrap_or(StatementKind::Query),

        "PRAGMA" => {
            if SAFE_READONLY_PRAGMAS.contains(&t1) && !stmt.contains('=') {
                StatementKind::Query
            } else {
                StatementKind::PragmaOrCall
            }
        }

        "CALL" => StatementKind::PragmaOrCall,

        "COMMENT" if t1 == "ON" => {
            if t2 == "VIEW" || t2 == "COLUMN" {
                StatementKind::CatalogDdl
            } else {
                StatementKind::PhysicalTableDdl
            }
        }

        "CREATE" => {
            // Handle CREATE [OR REPLACE] [TEMP|TEMPORARY|PERSISTENT] <OBJECT>
            let mut idx = 1;
            if t1 == "OR" && t2 == "REPLACE" {
                idx = 3;
            }
            let mut is_temp = false;
            if let Some(tok) = tokens.get(idx).map(|s| s.as_str()) {
                if tok == "TEMP" || tok == "TEMPORARY" {
                    is_temp = true;
                    idx += 1;
                } else if tok == "PERSISTENT" {
                    idx += 1;
                }
            }
            match tokens.get(idx).map(|s| s.as_str()).unwrap_or("") {
                "VIEW" => {
                    if is_temp {
                        StatementKind::TempDdl
                    } else {
                        StatementKind::CatalogDdl
                    }
                }
                "SECRET" => StatementKind::SecretDdl,
                "TABLE" if is_temp => StatementKind::TempDdl,
                _ => StatementKind::PhysicalTableDdl,
            }
        }

        "DROP" => {
            let mut idx = 1;
            let mut is_temp = false;
            if t1 == "TEMP" || t1 == "TEMPORARY" {
                is_temp = true;
                idx = 2;
            }
            match tokens.get(idx).map(|s| s.as_str()).unwrap_or("") {
                "VIEW" => {
                    if is_temp {
                        StatementKind::TempDdl
                    } else {
                        StatementKind::CatalogDdl
                    }
                }
                "SECRET" => StatementKind::SecretDdl,
                "TABLE" if is_temp => StatementKind::TempDdl,
                _ => StatementKind::PhysicalTableDdl,
            }
        }

        "ALTER" => match t1 {
            "VIEW" => StatementKind::CatalogDdl,
            _ => StatementKind::PhysicalTableDdl,
        },

        "TRUNCATE" | "ATTACH" | "DETACH" => StatementKind::PhysicalTableDdl,

        "INSERT" | "UPDATE" | "DELETE" | "MERGE" => StatementKind::Dml,

        "COPY" => {
            if contains_top_level_keyword(stmt, "TO") && !contains_top_level_keyword(stmt, "FROM") {
                StatementKind::CopyTo
            } else if t1 == "(" || contains_top_level_keyword(stmt, "TO") {
                StatementKind::CopyTo
            } else {
                StatementKind::Dml
            }
        }

        "SET" | "RESET" | "USE" => StatementKind::SessionSet,

        "BEGIN" | "COMMIT" | "ROLLBACK" | "ABORT" | "END" => StatementKind::Transaction,
        "START" if t1 == "TRANSACTION" => StatementKind::Transaction,

        _ => StatementKind::Other,
    };

    let is_read_only_unpreparable_candidate = matches!(
        t0,
        "PIVOT" | "UNPIVOT" | "SUMMARIZE" | "SHOW" | "DESCRIBE" | "DESC" | "EXPLAIN"
    ) && kind == StatementKind::Query;

    (kind, has_returning, is_read_only_unpreparable_candidate)
}

fn kind_is_write(kind: StatementKind) -> bool {
    !matches!(kind, StatementKind::Query)
}

/// Classify a SQL string across ALL statements (comment/literal-aware lexical scanner).
pub fn classify_sql(sql: &str) -> SqlClassification {
    let raw_stmts = split_sql_statements(sql);
    let stmts: Vec<&str> = if raw_stmts.is_empty() {
        vec![sql]
    } else {
        raw_stmts.iter().map(|s| s.as_str()).collect()
    };

    let mut kinds = Vec::with_capacity(stmts.len());
    let mut any_write = false;
    let mut any_dirty_session = false;
    let mut first_has_returning = false;
    let mut first_unprep = false;

    for (i, seg) in stmts.iter().enumerate() {
        let (k, has_ret, unprep) = classify_single_statement(seg);
        if i == 0 {
            first_has_returning = has_ret;
            first_unprep = unprep;
        }
        if kind_is_write(k) {
            any_write = true;
        }
        if matches!(
            k,
            StatementKind::SessionSet
                | StatementKind::TempDdl
                | StatementKind::Transaction
                | StatementKind::PragmaOrCall
                | StatementKind::Other
        ) {
            any_dirty_session = true;
        }
        kinds.push(k);
    }

    let first_kind = kinds.first().copied().unwrap_or(StatementKind::Other);
    let statement_count = kinds.len();
    let is_copy_to = kinds.contains(&StatementKind::CopyTo);
    let is_homogeneous_comment_batch = statement_count > 1
        && stmts.iter().all(|seg| {
            let kw = leading_keywords(seg, 3);
            kw.first().map(|s| s.as_str()) == Some("COMMENT")
                && kw.get(1).map(|s| s.as_str()) == Some("ON")
                && matches!(kw.get(2).map(|s| s.as_str()), Some("VIEW" | "COLUMN"))
        });

    SqlClassification {
        kind: first_kind,
        statements: kinds,
        statement_count,
        is_write: any_write,
        is_dirty_session: any_dirty_session,
        has_returning: first_has_returning,
        is_copy_to,
        is_read_only_unpreparable_candidate: first_unprep && statement_count == 1,
        is_homogeneous_comment_batch,
    }
}

/// Map DuckDB C API `duckdb_statement_type` to whether it produces a query result set.
#[allow(non_upper_case_globals)]
pub fn c_stmt_type_is_query(stmt_type: libduckdb_sys::duckdb_statement_type) -> bool {
    use libduckdb_sys::*;
    matches!(
        stmt_type,
        duckdb_statement_type_DUCKDB_STATEMENT_TYPE_SELECT
            | duckdb_statement_type_DUCKDB_STATEMENT_TYPE_EXPLAIN
            | duckdb_statement_type_DUCKDB_STATEMENT_TYPE_PRAGMA
            | duckdb_statement_type_DUCKDB_STATEMENT_TYPE_CALL
            | duckdb_statement_type_DUCKDB_STATEMENT_TYPE_RELATION
            | duckdb_statement_type_DUCKDB_STATEMENT_TYPE_LOGICAL_PLAN
    )
}

/// Strict DuckDB C API read-only query check (excludes side-effecting PRAGMA/CALL/MULTI/DML/DDL/SET).
#[allow(non_upper_case_globals)]
pub fn c_stmt_type_is_strictly_readonly(stmt_type: libduckdb_sys::duckdb_statement_type) -> bool {
    use libduckdb_sys::*;
    matches!(
        stmt_type,
        duckdb_statement_type_DUCKDB_STATEMENT_TYPE_SELECT
            | duckdb_statement_type_DUCKDB_STATEMENT_TYPE_EXPLAIN
            | duckdb_statement_type_DUCKDB_STATEMENT_TYPE_RELATION
            | duckdb_statement_type_DUCKDB_STATEMENT_TYPE_LOGICAL_PLAN
    )
}

/// Enforce runtime access policies across EVERY statement in the batch (closes P0-01 & P0-06).
pub fn check_policy(
    cls: &SqlClassification,
    readonly: bool,
    run_mode: RunMode,
    role: &str,
    has_admin_password: bool,
    in_txn: bool,
) -> Result<(), FlightSqlError> {
    let any_catalog_ddl = cls.statements.contains(&StatementKind::CatalogDdl);

    for &stmt_kind in &cls.statements {
        // P0-06 / FA-P1-01: Forbid ad-hoc SQL transaction control across ALL user SQL paths
        // (both pooled AND inside explicit Flight transactions — only TransactionManager may execute BEGIN/COMMIT/ROLLBACK!)
        if stmt_kind == StatementKind::Transaction {
            return Err(FlightSqlError::InvalidArgument(
                "Explicit SQL transaction control (BEGIN/COMMIT/ROLLBACK/END/ABORT) is not allowed via user SQL; use Flight SQL BeginTransaction/EndTransaction API".to_string(),
            ));
        }

        // P0-01: Read-only mode permits ONLY proven read-only queries (blocks writes, PRAGMA/CALL, SET, Other)
        if readonly && stmt_kind != StatementKind::Query {
            return Err(FlightSqlError::PermissionDenied(
                "Server is in read-only mode: non-query operations are not permitted".to_string(),
            ));
        }

        // P0-01: Admin role separation applies to EVERY statement in the batch (strictly read-only Query for non-admin)
        if has_admin_password && role != "admin" {
            if stmt_kind != StatementKind::Query {
                return Err(FlightSqlError::PermissionDenied(
                    "Admin privileges required for DDL/DML/COPY/SECRET/PRAGMA/SET operations"
                        .to_string(),
                ));
            }
        }

        // P0-01: Stateless multi-instance guardrails apply to EVERY statement in the batch
        if run_mode == RunMode::MultiInstance {
            if matches!(
                stmt_kind,
                StatementKind::PhysicalTableDdl | StatementKind::Other
            ) {
                return Err(FlightSqlError::PermissionDenied(
                    "Local physical tables and unsupported admin statements are disabled in stateless multi-instance mode; use CREATE VIEW on external storage or CREATE TEMP TABLE".to_string(),
                ));
            }
            if stmt_kind == StatementKind::CatalogDdl && in_txn {
                return Err(FlightSqlError::InvalidArgument(
                    "Catalog view/comment DDL cannot run inside an explicit transaction in multi-instance mode".to_string(),
                ));
            }
        }
    }

    // P0-01 + FA-P1-09: In multi-instance mode, disallow multi-statement batches that contain ANY
    // CatalogDdl or mix writes with queries, EXCEPT homogeneous `COMMENT ON VIEW/COLUMN` batches
    // (which are validated per-statement by `CatalogCoordinator` on unparameterized StatementUpdate).
    if run_mode == RunMode::MultiInstance
        && cls.statement_count > 1
        && (any_catalog_ddl || cls.is_write)
        && !cls.is_homogeneous_comment_batch
    {
        return Err(FlightSqlError::InvalidArgument(
            "Multi-statement DDL/write batches are not supported in multi-instance mode; submit one statement per request".to_string(),
        ));
    }

    Ok(())
}

/// Split SQL into individual non-empty statements, respecting comments and string/dollar literals.
pub fn split_sql_statements(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;

    while i < len {
        match bytes[i] {
            b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
                i += 2;
                // Match DuckDB base_tokenizer.cpp:591-598 — `--` comments end on EITHER `\n` or `\r`!
                while i < len && bytes[i] != b'\n' && bytes[i] != b'\r' {
                    i += 1;
                }
            }
            b'/' if i + 1 < len && bytes[i + 1] == b'*' => {
                i += 2;
                let mut depth = 1usize;
                while i < len && depth > 0 {
                    if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if i + 1 < len && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
            }
            b'\'' => {
                i += 1;
                while i < len {
                    if bytes[i] == b'\'' {
                        if i + 1 < len && bytes[i + 1] == b'\'' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'"' => {
                i += 1;
                while i < len {
                    if bytes[i] == b'"' {
                        if i + 1 < len && bytes[i + 1] == b'"' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'$' => {
                if let Some(tag_end) = parse_dollar_tag(bytes, i) {
                    let tag = &bytes[i..=tag_end];
                    i = tag_end + 1;
                    while i + tag.len() <= len {
                        if &bytes[i..i + tag.len()] == tag {
                            i += tag.len();
                            break;
                        }
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            b';' => {
                let seg = sql[start..i].trim();
                if !seg.is_empty() && !is_only_comments(seg) {
                    out.push(seg.to_string());
                }
                i += 1;
                start = i;
            }
            _ => i += 1,
        }
    }

    let tail = sql[start..].trim();
    if !tail.is_empty() && !is_only_comments(tail) {
        out.push(tail.to_string());
    }
    out
}

fn parse_dollar_tag(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start) != Some(&b'$') {
        return None;
    }
    let mut j = start + 1;
    while j < bytes.len() {
        if bytes[j] == b'$' {
            return Some(j);
        }
        if !(bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
            return None;
        }
        j += 1;
    }
    None
}

fn is_only_comments(sql: &str) -> bool {
    leading_keywords(sql, 1).is_empty()
}

/// Return `true` if a statement is `EXPLAIN ANALYZE ...` or `EXPLAIN (... ANALYZE ...) ...`.
/// Fails closed if `EXPLAIN (` does not close within the leading option token window.
pub fn is_explain_analyze(sql: &str) -> bool {
    let tokens = leading_keywords(sql, 24);
    if tokens.first().map(|s| s.as_str()) != Some("EXPLAIN") {
        return false;
    }
    match tokens.get(1).map(|s| s.as_str()) {
        Some("ANALYZE") => true,
        Some("(") => {
            for tok in tokens.iter().skip(2) {
                if tok == ")" {
                    return false;
                }
                if tok == "ANALYZE" {
                    return true;
                }
            }
            // Unclosed or overly long EXPLAIN (...) option list: fail closed
            true
        }
        _ => false,
    }
}

/// Extract up to `max_tokens` leading SQL keywords/tokens (uppercased), skipping comments and whitespace.
pub fn leading_keywords(sql: &str, max_tokens: usize) -> Vec<String> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut tokens = Vec::with_capacity(max_tokens);

    while i < len && tokens.len() < max_tokens {
        while i < len && (bytes[i].is_ascii_whitespace() || bytes[i] == 0x0b) {
            i += 1;
        }
        if i >= len {
            break;
        }
        if bytes[i] == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            // Match DuckDB base_tokenizer.cpp:591-598 — `--` comments end on EITHER `\n` or `\r`!
            while i < len && bytes[i] != b'\n' && bytes[i] != b'\r' {
                i += 1;
            }
            continue;
        }
        if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i < len && depth > 0 {
                if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if i + 1 < len && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            let start = i;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(sql[start..i].to_ascii_uppercase());
        } else if bytes[i] == b'(' {
            tokens.push("(".to_string());
            i += 1;
        } else if bytes[i] == b'"' {
            let start = i;
            i += 1;
            while i < len {
                if bytes[i] == b'"' {
                    if i + 1 < len && bytes[i + 1] == b'"' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            tokens.push(sql[start..i].to_string());
        } else {
            tokens.push((bytes[i] as char).to_string());
            i += 1;
        }
    }

    tokens
}

/// Check if an uppercase keyword appears at top level (outside quotes, comments, and parentheses).
fn contains_top_level_keyword(sql: &str, kw: &str) -> bool {
    scan_keywords(sql, |word, top, _| (top && word.eq_ignore_ascii_case(kw)).then_some(())).is_some()
}

/// Report the top-level and CTE body positions of each unquoted word.
fn scan_keywords<T>(sql: &str, mut visit: impl FnMut(&str, bool, bool) -> Option<T>) -> Option<T> {
    #[derive(Clone, Copy)]
    enum Cte { Other, As, Not, Materialized, Body }
    let mut cte = Cte::Other;
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut paren_depth = 0usize;

    while i < len {
        match bytes[i] {
            b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
                i += 2;
                // Match DuckDB base_tokenizer.cpp:591-598 — `--` comments end on EITHER `\n` or `\r`!
                while i < len && bytes[i] != b'\n' && bytes[i] != b'\r' {
                    i += 1;
                }
            }
            b'/' if i + 1 < len && bytes[i + 1] == b'*' => {
                i += 2;
                let mut depth = 1usize;
                while i < len && depth > 0 {
                    if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if i + 1 < len && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
            }
            b'\'' => {
                cte = Cte::Other;
                i += 1;
                while i < len {
                    if bytes[i] == b'\'' {
                        if i + 1 < len && bytes[i + 1] == b'\'' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'"' => {
                cte = Cte::Other;
                i += 1;
                while i < len {
                    if bytes[i] == b'"' {
                        if i + 1 < len && bytes[i + 1] == b'"' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'$' => {
                cte = Cte::Other;
                if let Some(end) = parse_dollar_tag(bytes, i) {
                    let tag = &sql[i..=end];
                    i = end + 1;
                    i += sql[i..].find(tag).map_or(len - i, |pos| pos + tag.len());
                } else {
                    i += 1;
                }
            }
            b'(' => {
                cte = match cte {
                    Cte::As | Cte::Materialized | Cte::Body => Cte::Body,
                    _ => Cte::Other,
                };
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                cte = Cte::Other;
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &sql[start..i];
                if let Some(result) = visit(word, paren_depth == 0, matches!(cte, Cte::Body)) {
                    return Some(result);
                }
                cte = match cte {
                    _ if word.eq_ignore_ascii_case("AS") => Cte::As,
                    Cte::As if word.eq_ignore_ascii_case("NOT") => Cte::Not,
                    Cte::As | Cte::Not if word.eq_ignore_ascii_case("MATERIALIZED") => Cte::Materialized,
                    _ => Cte::Other,
                };
            }
            b if b.is_ascii_whitespace() => i += 1,
            _ => {
                cte = Cte::Other;
                i += 1;
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_duckdb_extensions_and_comments() {
        let c = classify_sql("-- lead comment\nCREATE OR REPLACE VIEW \"客户视图\" AS SELECT 1");
        assert_eq!(c.kind, StatementKind::CatalogDdl);
        assert!(c.is_write);

        let c = classify_sql("COMMENT ON VIEW \"客户视图\" IS '说明'");
        assert_eq!(c.kind, StatementKind::CatalogDdl);

        let c = classify_sql("COMMENT ON COLUMN \"客户视图\".\"col1\" IS '列说明'");
        assert_eq!(c.kind, StatementKind::CatalogDdl);

        let c = classify_sql("PIVOT (SELECT 'a' AS k, 1 AS v) ON k USING SUM(v)");
        assert_eq!(c.kind, StatementKind::Query);
        assert!(!c.is_write);
        assert!(c.is_read_only_unpreparable_candidate);

        let c = classify_sql("COPY (SELECT 1) TO 's3://bucket/a.parquet' (FORMAT PARQUET, COMPRESSION 'ZSTD')");
        assert_eq!(c.kind, StatementKind::CopyTo);
        assert!(c.is_copy_to);
        assert!(c.is_write);

        let c = classify_sql("CREATE TEMP TABLE t_tmp AS SELECT 1");
        assert_eq!(c.kind, StatementKind::TempDdl);
        assert!(c.is_dirty_session);

        let c = classify_sql("CREATE TABLE phys (id INT)");
        assert_eq!(c.kind, StatementKind::PhysicalTableDdl);
    }

    #[test]
    fn test_p0_01_multi_statement_and_writable_cte_blocked() {
        // Multi-statement smuggling write after SELECT 1 MUST be blocked
        let smuggle_drop = classify_sql("SELECT 1; DROP VIEW important_view");
        assert!(smuggle_drop.is_write);
        assert!(check_policy(&smuggle_drop, true, RunMode::SingleNode, "user", false, false).is_err());
        assert!(check_policy(&smuggle_drop, false, RunMode::SingleNode, "user", true, false).is_err());
        assert!(check_policy(&smuggle_drop, false, RunMode::MultiInstance, "admin", true, false).is_err());

        let smuggle_tbl = classify_sql("SELECT 1; CREATE TABLE illegal_local (a INT)");
        assert!(check_policy(&smuggle_tbl, false, RunMode::MultiInstance, "admin", true, false).is_err());

        // Writable CTE MUST be classified as Dml and blocked in readonly / non-admin
        let wcte = classify_sql("WITH x AS (SELECT 1 AS a) INSERT INTO t SELECT * FROM x");
        assert_eq!(wcte.kind, StatementKind::Dml);
        assert!(check_policy(&wcte, true, RunMode::SingleNode, "user", false, false).is_err());
        assert!(check_policy(&wcte, false, RunMode::SingleNode, "user", true, false).is_err());

        // Side-effecting PRAGMA / CALL / Unknown statements blocked in readonly & non-admin
        let pragma_set = classify_sql("PRAGMA threads=1");
        assert_eq!(pragma_set.kind, StatementKind::PragmaOrCall);
        assert!(check_policy(&pragma_set, true, RunMode::SingleNode, "user", false, false).is_err());
        assert!(check_policy(&pragma_set, false, RunMode::SingleNode, "user", true, false).is_err());

        let call_proc = classify_sql("CALL duckdb_checkpoint()");
        assert_eq!(call_proc.kind, StatementKind::PragmaOrCall);
        assert!(check_policy(&call_proc, true, RunMode::SingleNode, "user", false, false).is_err());

        let unknown = classify_sql("CHECKPOINT");
        assert_eq!(unknown.kind, StatementKind::Other);
        assert!(check_policy(&unknown, true, RunMode::SingleNode, "user", false, false).is_err());
        assert!(check_policy(&unknown, false, RunMode::MultiInstance, "admin", true, false).is_err());

        // Safe readonly PRAGMA allowed
        let safe_pragma = classify_sql("PRAGMA version");
        assert_eq!(safe_pragma.kind, StatementKind::Query);
        assert!(check_policy(&safe_pragma, true, RunMode::MultiInstance, "user", true, false).is_ok());

        // EXPLAIN (ANALYZE) and non-admin TEMP DDL MUST be blocked (P0-01)
        let exp_an = classify_sql("EXPLAIN (FORMAT JSON, ANALYZE) SELECT 1");
        assert_eq!(exp_an.kind, StatementKind::PragmaOrCall);
        assert!(check_policy(&exp_an, true, RunMode::SingleNode, "user", false, false).is_err());
        assert!(check_policy(&exp_an, false, RunMode::SingleNode, "user", true, false).is_err());

        let tmp_ddl = classify_sql("CREATE TEMP TABLE t_nonadmin (x INT)");
        assert_eq!(tmp_ddl.kind, StatementKind::TempDdl);
        assert!(check_policy(&tmp_ddl, false, RunMode::SingleNode, "user", true, false).is_err());
        assert!(check_policy(&tmp_ddl, false, RunMode::SingleNode, "admin", true, false).is_ok());
    }

    #[test]
    fn test_p0_06_pooled_sql_transaction_rejected() {
        for sql in ["BEGIN TRANSACTION", "COMMIT", "ROLLBACK", "ABORT", "END", "START TRANSACTION"] {
            let cls = classify_sql(sql);
            assert_eq!(cls.kind, StatementKind::Transaction, "SQL={sql}");
            // FA-P1-01: Rejected on BOTH pooled connections AND inside explicit Flight transactions!
            assert!(check_policy(&cls, false, RunMode::SingleNode, "admin", false, false).is_err());
            assert!(check_policy(&cls, false, RunMode::MultiInstance, "admin", false, false).is_err());
            assert!(check_policy(&cls, false, RunMode::SingleNode, "admin", false, true).is_err());
            assert!(check_policy(&cls, false, RunMode::MultiInstance, "admin", false, true).is_err());
        }
    }

    #[test]
    fn test_split_respects_semicolons_in_strings() {
        let stmts = split_sql_statements("SELECT 'a;b' AS s; -- trailing comment\n");
        assert_eq!(stmts.len(), 1);
        assert_eq!(stmts[0], "SELECT 'a;b' AS s");

        let multi = split_sql_statements("SELECT 1; SELECT 2");
        assert_eq!(multi.len(), 2);
    }

    #[test]
    fn test_policy_readonly_and_multi_instance() {
        let view_ddl = classify_sql("CREATE OR REPLACE VIEW v1 AS SELECT 1");
        assert!(check_policy(&view_ddl, true, RunMode::SingleNode, "user", false, false).is_err());
        assert!(check_policy(&view_ddl, false, RunMode::MultiInstance, "user", false, false).is_ok());
        assert!(check_policy(&view_ddl, false, RunMode::MultiInstance, "user", false, true).is_err());
        assert!(check_policy(&view_ddl, false, RunMode::MultiInstance, "user", true, false).is_err());
        assert!(check_policy(&view_ddl, false, RunMode::MultiInstance, "admin", true, false).is_ok());

        let tbl_ddl = classify_sql("CREATE TABLE t1 (x INT)");
        assert!(check_policy(&tbl_ddl, false, RunMode::MultiInstance, "admin", true, false).is_err());
        assert!(check_policy(&tbl_ddl, false, RunMode::SingleNode, "admin", true, false).is_ok());
    }
}

#[test]
fn wave1_cte_write_classification() {
    for (kw, kind) in [
        ("COPY", StatementKind::CopyTo),
        ("INSERT", StatementKind::Dml),
        ("UPDATE", StatementKind::Dml),
        ("DELETE", StatementKind::Dml),
        ("MERGE", StatementKind::Dml),
    ] {
        for hint in ["", "MATERIALIZED", "NOT MATERIALIZED"] {
            let sql = format!("WITH a AS (SELECT 1), b AS {hint} (/* comment */ (({kw} t))) SELECT 1");
            let cls = classify_sql(&sql);
            assert_eq!(cls.kind, kind, "{sql}");
            assert!(cls.is_write);
        }
    }
    for sql in [
        "WITH a AS (SELECT 'AS (COPY' AS x) SELECT * FROM a",
        "WITH a AS (SELECT 1 AS \"DELETE\") SELECT $$UPDATE$$ FROM a",
        "WITH a AS (SELECT 1) SELECT (SELECT 2) FROM a /* COPY */",
    ] {
        assert!(!classify_sql(sql).is_write, "{sql}");
    }
}

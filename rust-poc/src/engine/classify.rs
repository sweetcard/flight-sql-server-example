use crate::error::FlightSqlError;
use crate::run_mode::RunMode;

/// High-level semantic category of a SQL statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementKind {
    /// Read-only query returning a result set (SELECT, WITH, VALUES, TABLE, FROM, PIVOT, UNPIVOT, EXPLAIN, DESCRIBE, SHOW, SUMMARIZE, PRAGMA, CALL).
    Query,
    /// Shared catalog metadata DDL synchronized across cluster replicas:
    /// CREATE/DROP/ALTER VIEW, COMMENT ON VIEW, COMMENT ON COLUMN.
    CatalogDdl,
    /// Session-scoped temporary table/view DDL (CREATE TEMP TABLE/VIEW).
    TempDdl,
    /// Local physical table / schema / macro / attach DDL (forbidden in multi-instance stateless mode).
    PhysicalTableDdl,
    /// DML statements (INSERT, UPDATE, DELETE, MERGE).
    Dml,
    /// COPY ... TO ... export (e.g. DataEase COPY TO s3://).
    CopyTo,
    /// CREATE/DROP SECRET.
    SecretDdl,
    /// Session settings (SET, RESET, USE).
    SessionSet,
    /// Explicit transaction control (BEGIN, COMMIT, ROLLBACK).
    Transaction,
    /// Other statements (CHECKPOINT, VACUUM, LOAD, etc.).
    Other,
}

#[derive(Debug, Clone)]
pub struct SqlClassification {
    pub kind: StatementKind,
    pub statement_count: usize,
    pub is_write: bool,
    pub is_dirty_session: bool,
    pub has_returning: bool,
    pub is_copy_to: bool,
    pub is_read_only_unpreparable_candidate: bool,
}

/// Classify a SQL string using a comment/literal-aware lexical scanner (never rejects valid DuckDB SQL).
pub fn classify_sql(sql: &str) -> SqlClassification {
    let statements = split_sql_statements(sql);
    let statement_count = statements.len().max(1);
    let first = statements.first().map(|s| s.as_str()).unwrap_or(sql);
    let tokens = leading_keywords(first, 6);
    let has_returning = contains_top_level_keyword(first, "RETURNING");

    let t0 = tokens.first().map(|s| s.as_str()).unwrap_or("");
    let t1 = tokens.get(1).map(|s| s.as_str()).unwrap_or("");
    let t2 = tokens.get(2).map(|s| s.as_str()).unwrap_or("");
    let t3 = tokens.get(3).map(|s| s.as_str()).unwrap_or("");
    let t4 = tokens.get(4).map(|s| s.as_str()).unwrap_or("");

    let kind = match t0 {
        "SELECT" | "WITH" | "VALUES" | "TABLE" | "FROM" | "EXPLAIN" | "DESCRIBE" | "DESC"
        | "SHOW" | "SUMMARIZE" | "PIVOT" | "UNPIVOT" | "PRAGMA" | "CALL" => StatementKind::Query,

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
            let mut is_persistent = false;
            if let Some(tok) = tokens.get(idx).map(|s| s.as_str()) {
                if tok == "TEMP" || tok == "TEMPORARY" {
                    is_temp = true;
                    idx += 1;
                } else if tok == "PERSISTENT" {
                    is_persistent = true;
                    idx += 1;
                }
            }
            let _ = is_persistent;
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
            if t1 == "TEMP" || t1 == "TEMPORARY" {
                idx = 2;
            }
            match tokens.get(idx).map(|s| s.as_str()).unwrap_or("") {
                "VIEW" => StatementKind::CatalogDdl,
                "SECRET" => StatementKind::SecretDdl,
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
            if contains_top_level_keyword(first, "TO") && !contains_top_level_keyword(first, "FROM")
            {
                StatementKind::CopyTo
            } else if t1 == "(" || contains_top_level_keyword(first, "TO") {
                StatementKind::CopyTo
            } else {
                StatementKind::Dml
            }
        }

        "SET" | "RESET" | "USE" => StatementKind::SessionSet,

        "BEGIN" | "COMMIT" | "ROLLBACK" | "ABORT" => StatementKind::Transaction,
        "START" if t1 == "TRANSACTION" => StatementKind::Transaction,

        _ => {
            let _ = (t3, t4);
            StatementKind::Other
        }
    };

    let is_write = matches!(
        kind,
        StatementKind::CatalogDdl
            | StatementKind::TempDdl
            | StatementKind::PhysicalTableDdl
            | StatementKind::Dml
            | StatementKind::CopyTo
            | StatementKind::SecretDdl
    );

    let is_dirty_session = matches!(kind, StatementKind::SessionSet | StatementKind::TempDdl);
    let is_copy_to = kind == StatementKind::CopyTo;
    let is_read_only_unpreparable_candidate = matches!(
        t0,
        "PIVOT" | "UNPIVOT" | "SUMMARIZE" | "SHOW" | "DESCRIBE" | "DESC" | "EXPLAIN" | "CALL" | "PRAGMA"
    );

    SqlClassification {
        kind,
        statement_count,
        is_write,
        is_dirty_session,
        has_returning,
        is_copy_to,
        is_read_only_unpreparable_candidate,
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

/// Enforce runtime access policies (readonly, admin role separation, multi-instance guardrails).
pub fn check_policy(
    cls: &SqlClassification,
    readonly: bool,
    run_mode: RunMode,
    role: &str,
    has_admin_password: bool,
    in_txn: bool,
) -> Result<(), FlightSqlError> {
    if readonly && cls.is_write {
        return Err(FlightSqlError::PermissionDenied(
            "Server is in read-only mode: write operations are not permitted".to_string(),
        ));
    }

    if has_admin_password && role != "admin" {
        if matches!(
            cls.kind,
            StatementKind::CatalogDdl
                | StatementKind::PhysicalTableDdl
                | StatementKind::Dml
                | StatementKind::CopyTo
                | StatementKind::SecretDdl
        ) {
            return Err(FlightSqlError::PermissionDenied(
                "Admin privileges required for DDL/DML/COPY/SECRET operations".to_string(),
            ));
        }
    }

    if run_mode == RunMode::MultiInstance {
        if cls.kind == StatementKind::PhysicalTableDdl {
            return Err(FlightSqlError::PermissionDenied(
                "Local physical tables are disabled in stateless multi-instance mode; use CREATE VIEW on external storage or CREATE TEMP TABLE".to_string(),
            ));
        }
        if cls.kind == StatementKind::CatalogDdl && in_txn {
            return Err(FlightSqlError::InvalidArgument(
                "Catalog view/comment DDL cannot run inside an explicit transaction in multi-instance mode".to_string(),
            ));
        }
        if cls.statement_count > 1 && cls.kind == StatementKind::CatalogDdl {
            return Err(FlightSqlError::InvalidArgument(
                "Multi-statement Catalog DDL batches are not supported in multi-instance mode; submit one DDL statement per request".to_string(),
            ));
        }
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
                while i < len && bytes[i] != b'\n' {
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

/// Extract up to `max_tokens` leading SQL keywords/tokens (uppercased), skipping comments and whitespace.
pub fn leading_keywords(sql: &str, max_tokens: usize) -> Vec<String> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut tokens = Vec::with_capacity(max_tokens);

    while i < len && tokens.len() < max_tokens {
        // Skip whitespace
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= len {
            break;
        }
        // Skip -- comments
        if bytes[i] == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Skip /* */ comments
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
        // Word token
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
            // Any other punctuation (e.g. number, dot)
            tokens.push((bytes[i] as char).to_string());
            i += 1;
        }
    }

    tokens
}

/// Check if an uppercase keyword appears at top level (outside quotes, comments, and parentheses).
fn contains_top_level_keyword(sql: &str, kw: &str) -> bool {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut paren_depth = 0usize;

    while i < len {
        match bytes[i] {
            b'-' if i + 1 < len && bytes[i + 1] == b'-' => {
                i += 2;
                while i < len && bytes[i] != b'\n' {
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
            b'(' => {
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                if paren_depth == 0 && sql[start..i].eq_ignore_ascii_case(kw) {
                    return true;
                }
            }
            _ => i += 1,
        }
    }
    false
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

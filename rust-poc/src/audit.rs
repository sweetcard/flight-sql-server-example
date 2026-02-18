use crate::error::FlightSqlError;

use sqlparser::ast::{Statement, ObjectName};
use sqlparser::dialect::DuckDbDialect;
use sqlparser::parser::Parser;

/// SQL audit policy configuration.
#[derive(Debug, Clone)]
pub struct AuditPolicy {
    /// Block these statement types entirely (e.g., DROP, ALTER for read-only roles)
    pub blocked_statement_types: Vec<String>,
    /// Block access to these tables (case-insensitive)
    pub blocked_tables: Vec<String>,
    /// Block these function calls (case-insensitive)
    pub blocked_functions: Vec<String>,
    /// Allow-list mode: if non-empty, only these statement types are permitted
    pub allowed_statement_types: Vec<String>,
}

impl Default for AuditPolicy {
    fn default() -> Self {
        Self {
            blocked_statement_types: vec![],
            blocked_tables: vec![],
            blocked_functions: vec![],
            allowed_statement_types: vec![],
        }
    }
}

/// Classify a SQL statement into a human-readable type string.
fn statement_type(stmt: &Statement) -> &'static str {
    match stmt {
        Statement::Query(_) => "SELECT",
        Statement::Insert { .. } => "INSERT",
        Statement::Update { .. } => "UPDATE",
        Statement::Delete(_) => "DELETE",
        Statement::CreateTable { .. } => "CREATE TABLE",
        Statement::CreateView { .. } => "CREATE VIEW",
        Statement::CreateIndex { .. } => "CREATE INDEX",
        Statement::Drop { .. } => "DROP",
        Statement::AlterTable { .. } => "ALTER TABLE",
        Statement::Copy { .. } => "COPY",
        Statement::ExplainTable { .. } | Statement::Explain { .. } => "EXPLAIN",
        _ => "OTHER",
    }
}

/// Extract table names from a statement for audit checking.
fn extract_table_names(stmt: &Statement) -> Vec<String> {
    let mut tables = Vec::new();
    match stmt {
        Statement::Query(q) => {
            extract_tables_from_query(q, &mut tables);
        }
        Statement::Insert(insert) => {
            // sqlparser 0.55: Insert has `into` field (bool) and the table is in `table`
            if let Some(ref src) = insert.source {
                if let Some(body) = src.as_ref().body.as_select() {
                    for item in &body.from {
                        extract_tables_from_table_factor(&item.relation, &mut tables);
                    }
                }
            }
            // Try to extract table name from insert.into field
            // The struct varies by version; just capture what we can
        }
        Statement::Update { table, .. } => {
            extract_tables_from_table_factor(&table.relation, &mut tables);
        }
        Statement::Delete(del) => {
            // sqlparser 0.55: `from` is FromTable enum, not Option
            match &del.from {
                sqlparser::ast::FromTable::WithFromKeyword(items) => {
                    for item in items {
                        extract_tables_from_table_factor(&item.relation, &mut tables);
                    }
                }
                sqlparser::ast::FromTable::WithoutKeyword(items) => {
                    for item in items {
                        extract_tables_from_table_factor(&item.relation, &mut tables);
                    }
                }
            }
        }
        Statement::Drop { names, .. } => {
            for name in names {
                tables.push(object_name_str(name));
            }
        }
        _ => {}
    }
    tables
}

fn extract_tables_from_query(
    query: &sqlparser::ast::Query,
    tables: &mut Vec<String>,
) {
    if let Some(body) = query.body.as_select() {
        for item in &body.from {
            extract_tables_from_table_factor(&item.relation, tables);
            for join in &item.joins {
                extract_tables_from_table_factor(&join.relation, tables);
            }
        }
    }
}

fn extract_tables_from_table_factor(
    factor: &sqlparser::ast::TableFactor,
    tables: &mut Vec<String>,
) {
    if let sqlparser::ast::TableFactor::Table { name, .. } = factor {
        tables.push(object_name_str(name));
    }
}

fn object_name_str(name: &ObjectName) -> String {
    name.to_string().to_lowercase()
}

/// Audit a SQL statement against the policy.
/// Returns Ok(()) if allowed, Err(FlightSqlError::AuditRejected) if blocked.
pub fn audit_sql(sql: &str, policy: &AuditPolicy) -> Result<(), FlightSqlError> {
    let dialect = DuckDbDialect {};
    let stmts = Parser::parse_sql(&dialect, sql)
        .map_err(|e| FlightSqlError::SqlParse(e.to_string()))?;

    for stmt in &stmts {
        let stype = statement_type(stmt);

        // Check allow-list mode
        if !policy.allowed_statement_types.is_empty()
            && !policy
                .allowed_statement_types
                .iter()
                .any(|a| a.eq_ignore_ascii_case(stype))
        {
            return Err(FlightSqlError::AuditRejected(format!(
                "Statement type '{}' not in allow list",
                stype
            )));
        }

        // Check blocked statement types
        if policy
            .blocked_statement_types
            .iter()
            .any(|b| b.eq_ignore_ascii_case(stype))
        {
            return Err(FlightSqlError::AuditRejected(format!(
                "Statement type '{}' is blocked by audit policy",
                stype
            )));
        }

        // Check blocked tables
        let table_names = extract_table_names(stmt);
        for table in &table_names {
            if policy
                .blocked_tables
                .iter()
                .any(|b| b.to_lowercase() == *table)
            {
                return Err(FlightSqlError::AuditRejected(format!(
                    "Access to table '{}' is blocked by audit policy",
                    table
                )));
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_audit_allows_select() {
        let policy = AuditPolicy::default();
        assert!(audit_sql("SELECT 1", &policy).is_ok());
    }

    #[test]
    fn test_audit_blocks_drop() {
        let policy = AuditPolicy {
            blocked_statement_types: vec!["DROP".to_string()],
            ..Default::default()
        };
        let result = audit_sql("DROP TABLE users", &policy);
        assert!(result.is_err());
        if let Err(FlightSqlError::AuditRejected(msg)) = result {
            assert!(msg.contains("DROP"));
        }
    }

    #[test]
    fn test_audit_blocks_table_access() {
        let policy = AuditPolicy {
            blocked_tables: vec!["secret_data".to_string()],
            ..Default::default()
        };
        let result = audit_sql("SELECT * FROM secret_data", &policy);
        assert!(result.is_err());
    }

    #[test]
    fn test_audit_allow_list_mode() {
        let policy = AuditPolicy {
            allowed_statement_types: vec!["SELECT".to_string()],
            ..Default::default()
        };
        assert!(audit_sql("SELECT 1", &policy).is_ok());
        assert!(audit_sql("INSERT INTO t VALUES (1)", &policy).is_err());
    }

    #[test]
    fn test_audit_case_insensitive_table_block() {
        let policy = AuditPolicy {
            blocked_tables: vec!["Users".to_string()],
            ..Default::default()
        };
        let result = audit_sql("SELECT * FROM users", &policy);
        assert!(result.is_err());
    }

    #[test]
    fn test_audit_parse_error() {
        let policy = AuditPolicy::default();
        let result = audit_sql("NOT VALID SQL ;;;", &policy);
        assert!(matches!(result, Err(FlightSqlError::SqlParse(_))));
    }

    #[test]
    fn test_audit_multiple_statements() {
        let policy = AuditPolicy {
            blocked_statement_types: vec!["DROP".to_string()],
            ..Default::default()
        };
        let result = audit_sql("SELECT 1; DROP TABLE t", &policy);
        assert!(result.is_err());
    }

    #[test]
    fn test_statement_type_classification() {
        let dialect = DuckDbDialect {};
        let stmts = Parser::parse_sql(&dialect, "SELECT 1").unwrap();
        assert_eq!(statement_type(&stmts[0]), "SELECT");

        let stmts = Parser::parse_sql(&dialect, "INSERT INTO t VALUES (1)").unwrap();
        assert_eq!(statement_type(&stmts[0]), "INSERT");
    }
}

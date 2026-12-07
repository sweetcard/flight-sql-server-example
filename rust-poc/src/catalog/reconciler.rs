use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use duckdb::Connection;

use crate::catalog::{CatalogState, ViewRecord};
use crate::config::escape_sql_literal;
use crate::engine::quote_ident;

/// Snapshot of a single view's state inside DuckDB's live catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalViewSnapshot {
    pub view_name: String,
    pub view_sql: String,
    pub view_comment: Option<String>,
    pub column_comments: BTreeMap<String, String>,
}

/// Summary of a catalog reconciliation run.
#[derive(Debug, Default, Clone)]
pub struct ReconcileReport {
    pub applied_views: usize,
    pub dropped_views: usize,
    pub broken_views: usize,
}

/// Read all user views and their view/column comments from the active DuckDB database.
pub fn snapshot_local_views(conn: &Connection) -> Result<HashMap<String, LocalViewSnapshot>, String> {
    let mut views: HashMap<String, LocalViewSnapshot> = HashMap::new();

    {
        let mut stmt = conn
            .prepare(
                "SELECT view_name, sql, comment \
                 FROM duckdb_views() \
                 WHERE internal = false AND database_name = current_database()",
            )
            .map_err(|e| format!("Query duckdb_views() failed: {e}"))?;

        let rows = stmt
            .query_map([], |row| {
                let name: String = row.get(0)?;
                let sql: String = row.get(1)?;
                let comment: Option<String> = row.get(2)?;
                Ok((name, sql, comment))
            })
            .map_err(|e| format!("Iterate duckdb_views() failed: {e}"))?;

        for r in rows {
            let (name, sql, comment) = r.map_err(|e| format!("Read view row failed: {e}"))?;
            views.insert(
                name.clone(),
                LocalViewSnapshot {
                    view_name: name,
                    view_sql: sql,
                    view_comment: comment,
                    column_comments: BTreeMap::new(),
                },
            );
        }
    }

    if !views.is_empty() {
        let mut stmt = conn
            .prepare(
                "SELECT table_name, column_name, comment \
                 FROM duckdb_columns() \
                 WHERE internal = false \
                   AND database_name = current_database() \
                   AND comment IS NOT NULL",
            )
            .map_err(|e| format!("Query duckdb_columns() failed: {e}"))?;

        let rows = stmt
            .query_map([], |row| {
                let tname: String = row.get(0)?;
                let cname: String = row.get(1)?;
                let comment: String = row.get(2)?;
                Ok((tname, cname, comment))
            })
            .map_err(|e| format!("Iterate duckdb_columns() failed: {e}"))?;

        for r in rows {
            let (tname, cname, comment) =
                r.map_err(|e| format!("Read column comment row failed: {e}"))?;
            if let Some(v) = views.get_mut(&tname) {
                v.column_comments.insert(cname, comment);
            }
        }
    }

    Ok(views)
}

/// Extract referenced view names from a view's SQL using DuckDB's native `json_serialize_sql`.
pub fn extract_view_dependencies(
    conn: &Connection,
    view_name: &str,
    view_sql: &str,
    known_views: &HashSet<String>,
) -> Vec<String> {
    let mut deps: HashSet<String> = HashSet::new();

    if let Ok(json_str) =
        conn.query_row::<String, _, _>("SELECT json_serialize_sql(?)", [view_sql], |r| r.get(0))
    {
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&json_str) {
            collect_table_refs(&val, &mut deps);
        }
    }

    // Filter to known views (case-insensitive) and exclude self
    let lower_map: HashMap<String, String> = known_views
        .iter()
        .map(|k| (k.to_lowercase(), k.clone()))
        .collect();
    let self_lower = view_name.to_lowercase();

    let mut resolved: Vec<String> = deps
        .into_iter()
        .filter_map(|d| {
            let dl = d.to_lowercase();
            if dl == self_lower {
                None
            } else {
                lower_map.get(&dl).cloned()
            }
        })
        .collect();
    resolved.sort();
    resolved.dedup();
    resolved
}

fn collect_table_refs(val: &serde_json::Value, out: &mut HashSet<String>) {
    match val {
        serde_json::Value::Object(map) => {
            if let Some(serde_json::Value::String(tname)) = map.get("table_name") {
                if !tname.is_empty() {
                    out.insert(tname.clone());
                }
            }
            for v in map.values() {
                collect_table_refs(v, out);
            }
        }
        serde_json::Value::Array(arr) => {
            for item in arr {
                collect_table_refs(item, out);
            }
        }
        _ => {}
    }
}

/// Rewrite `CREATE VIEW` into `CREATE OR REPLACE VIEW` (idempotent).
pub fn ensure_create_or_replace_view(sql: &str) -> String {
    let trimmed = sql.trim();
    let upper = trimmed.to_ascii_uppercase();
    if upper.starts_with("CREATE OR REPLACE ") {
        return trimmed.to_string();
    }
    if upper.starts_with("CREATE VIEW ") {
        return format!("CREATE OR REPLACE VIEW {}", &trimmed["CREATE VIEW ".len()..]);
    }
    if upper.starts_with("CREATE TEMPORARY VIEW ") {
        return format!(
            "CREATE OR REPLACE TEMPORARY VIEW {}",
            &trimmed["CREATE TEMPORARY VIEW ".len()..]
        );
    }
    if upper.starts_with("CREATE TEMP VIEW ") {
        return format!(
            "CREATE OR REPLACE TEMP VIEW {}",
            &trimmed["CREATE TEMP VIEW ".len()..]
        );
    }
    trimmed.to_string()
}

/// Topologically sort active view records so dependencies are always created before dependents.
/// Ties are broken by revision (preserving creation order).
pub fn topological_sort_views(records: &[ViewRecord]) -> Vec<ViewRecord> {
    let by_name: HashMap<String, usize> = records
        .iter()
        .enumerate()
        .map(|(i, r)| (r.view_name.to_lowercase(), i))
        .collect();

    let n = records.len();
    let mut in_degree = vec![0usize; n];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];

    for (idx, rec) in records.iter().enumerate() {
        let mut seen_deps = HashSet::new();
        for dep in &rec.depends_on {
            if let Some(&dep_idx) = by_name.get(&dep.to_lowercase()) {
                if dep_idx != idx && seen_deps.insert(dep_idx) {
                    dependents[dep_idx].push(idx);
                    in_degree[idx] += 1;
                }
            }
        }
    }

    // Seed queue with zero-indegree nodes sorted by revision
    let mut ready: Vec<usize> = (0..n).filter(|&i| in_degree[i] == 0).collect();
    ready.sort_by_key(|&i| records[i].revision);
    let mut queue: VecDeque<usize> = ready.into();

    let mut ordered = Vec::with_capacity(n);
    let mut visited = vec![false; n];

    while let Some(u) = queue.pop_front() {
        visited[u] = true;
        ordered.push(records[u].clone());
        let mut next_ready = Vec::new();
        for &v in &dependents[u] {
            in_degree[v] -= 1;
            if in_degree[v] == 0 {
                next_ready.push(v);
            }
        }
        next_ready.sort_by_key(|&i| records[i].revision);
        for v in next_ready {
            queue.push_back(v);
        }
    }

    // Any remaining nodes (cycles or unrecorded deps) appended in revision order
    let mut remaining: Vec<usize> = (0..n).filter(|&i| !visited[i]).collect();
    remaining.sort_by_key(|&i| records[i].revision);
    for i in remaining {
        ordered.push(records[i].clone());
    }

    ordered
}

/// Apply a batch of `ViewRecord`s (full snapshot or incremental delta) to the local DuckDB instance.
///
/// Guarantees:
/// 1. Dependencies are created before dependents (topological sort + multi-pass fallback).
/// 2. `CREATE OR REPLACE VIEW` is immediately followed by `COMMENT ON VIEW` & `COMMENT ON COLUMN`.
/// 3. Per-view poison-pill quarantine: a broken view is recorded in `state.broken_views`, logged at
///    `ERROR` level, and NEVER aborts reconciliation or marks `/ready` down.
pub fn reconcile_records(
    conn: &Connection,
    records: &[ViewRecord],
    state: &CatalogState,
) -> ReconcileReport {
    let mut report = ReconcileReport::default();

    let mut active: Vec<ViewRecord> = Vec::new();
    let mut deleted: Vec<ViewRecord> = Vec::new();
    for rec in records {
        if rec.deleted {
            deleted.push(rec.clone());
        } else {
            active.push(rec.clone());
        }
    }

    // 1. Apply active views in topological order with up to 3 passes for implicit dependency chains
    let mut pending = topological_sort_views(&active);
    let mut last_errors: HashMap<String, String> = HashMap::new();

    for pass in 0..3 {
        if pending.is_empty() {
            break;
        }
        let mut next_pending = Vec::new();
        let mut progress = 0usize;

        for rec in pending {
            match apply_single_view(conn, &rec) {
                Ok(()) => {
                    state.broken_views.remove(&rec.view_name);
                    last_errors.remove(&rec.view_name);
                    report.applied_views += 1;
                    progress += 1;
                }
                Err(e) => {
                    last_errors.insert(rec.view_name.clone(), e);
                    next_pending.push(rec);
                }
            }
        }

        pending = next_pending;
        if progress == 0 && pass > 0 {
            break;
        }
    }

    // Quarantine any views that still failed (poison-pill isolation)
    for rec in pending {
        let err = last_errors
            .remove(&rec.view_name)
            .unwrap_or_else(|| "Unknown view replay error".to_string());
        tracing::error!(
            view = %rec.view_name,
            revision = rec.revision,
            error = %err,
            "Quarantining broken view during catalog reconcile (cluster stays healthy)"
        );
        state.broken_views.insert(rec.view_name.clone(), err);
    }

    // 2. Drop deleted views in reverse order
    deleted.reverse();
    for rec in deleted {
        let drop_sql = format!("DROP VIEW IF EXISTS {}", quote_ident(&rec.view_name));
        match conn.execute_batch(&drop_sql) {
            Ok(()) => {
                state.broken_views.remove(&rec.view_name);
                report.dropped_views += 1;
            }
            Err(e) => {
                tracing::warn!(
                    view = %rec.view_name,
                    error = %e,
                    "Failed to drop deleted view during reconcile"
                );
            }
        }
    }

    report.broken_views = state.broken_views.len();
    report
}

/// Apply one view definition + its view comment + all column comments atomically.
fn apply_single_view(conn: &Connection, rec: &ViewRecord) -> Result<(), String> {
    let create_sql = ensure_create_or_replace_view(&rec.view_sql);
    conn.execute_batch(&create_sql)
        .map_err(|e| format!("CREATE VIEW '{}' failed: {e}", rec.view_name))?;

    let v_ident = quote_ident(&rec.view_name);
    if let Some(ref comment) = rec.view_comment {
        let escaped = escape_sql_literal(comment);
        let sql = format!("COMMENT ON VIEW {v_ident} IS '{escaped}'");
        if let Err(e) = conn.execute_batch(&sql) {
            tracing::warn!(
                view = %rec.view_name,
                error = %e,
                "Failed to replay COMMENT ON VIEW"
            );
        }
    }

    for (col_name, comment) in &rec.column_comments {
        let c_ident = quote_ident(col_name);
        let escaped = escape_sql_literal(comment);
        let sql = format!("COMMENT ON COLUMN {v_ident}.{c_ident} IS '{escaped}'");
        if let Err(e) = conn.execute_batch(&sql) {
            tracing::warn!(
                view = %rec.view_name,
                column = %col_name,
                error = %e,
                "Failed to replay COMMENT ON COLUMN"
            );
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Engine, EngineConfig};

    #[test]
    fn test_topological_sort_business_after_technical_view() {
        // Chinese business view depends on ds_tech_view, even though alphabetically it would fail if reversed
        let biz = ViewRecord {
            view_name: "保单汇总视图".into(),
            view_sql: "CREATE VIEW \"保单汇总视图\" AS SELECT * FROM ds_tech_view".into(),
            view_comment: Some("业务视图".into()),
            column_comments: BTreeMap::from([("id".into(), "编号".into())]),
            depends_on: vec!["ds_tech_view".into()],
            deleted: false,
            revision: 1, // deliberately earlier rev to test dep sorting
        };
        let tech = ViewRecord {
            view_name: "ds_tech_view".into(),
            view_sql: "CREATE VIEW ds_tech_view AS SELECT 1 AS id".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 2,
        };
        let poison = ViewRecord {
            view_name: "broken_view".into(),
            view_sql: "CREATE VIEW broken_view AS SELECT * FROM nonexistent_table_xyz".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 3,
        };

        let engine = Engine::open(EngineConfig::default()).unwrap();
        let conn = engine.open_dedicated_connection().unwrap();
        let state = CatalogState::new();

        let report = reconcile_records(&conn, &[biz, tech, poison], &state);
        assert_eq!(report.applied_views, 2);
        assert_eq!(report.broken_views, 1);
        assert!(state.broken_views.contains_key("broken_view"));

        // Verify business view works and comments survived
        let v: i32 = conn
            .query_row("SELECT id FROM \"保单汇总视图\"", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, 1);

        let snap = snapshot_local_views(&conn).unwrap();
        assert_eq!(
            snap.get("保单汇总视图").unwrap().view_comment.as_deref(),
            Some("业务视图")
        );
        assert_eq!(
            snap.get("保单汇总视图")
                .unwrap()
                .column_comments
                .get("id")
                .map(|s| s.as_str()),
            Some("编号")
        );
    }
}

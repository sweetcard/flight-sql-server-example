use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use duckdb::Connection;

use crate::catalog::{canonical_view_key, CatalogState, ViewRecord};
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
    pub failed_drops: usize,
    pub broken_views: usize,
    pub digest_mismatch: bool,
}

/// Read all user views and their view/column comments from the active DuckDB database.
pub fn snapshot_local_views(conn: &Connection) -> Result<HashMap<String, LocalViewSnapshot>, String> {
    let mut views: HashMap<String, LocalViewSnapshot> = HashMap::new();

    {
        let mut stmt = conn
            .prepare(
                "SELECT view_name, sql, comment \
                 FROM duckdb_views() \
                 WHERE internal = false AND database_name = current_database() AND schema_name = 'main'",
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
                   AND schema_name = 'main' \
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

/// Strip the leading `CREATE [OR REPLACE] [TEMP|TEMPORARY] VIEW <name> [(cols)] AS` header
/// (respecting comments, quotes, and parentheses) so DuckDB's `json_serialize_sql` receives the
/// pure SELECT/WITH/VALUES query body (closes P1-04).
pub fn extract_view_query_body(view_sql: &str) -> Option<&str> {
    let bytes = view_sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    let mut saw_view = false;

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
                if paren_depth == 0 {
                    let word = &view_sql[start..i];
                    if !saw_view && word.eq_ignore_ascii_case("VIEW") {
                        saw_view = true;
                    } else if saw_view && word.eq_ignore_ascii_case("AS") {
                        let body = view_sql[i..].trim().trim_end_matches(';').trim();
                        if !body.is_empty() {
                            return Some(body);
                        }
                        return None;
                    }
                }
            }
            _ => i += 1,
        }
    }
    None
}

/// Extract referenced view names from a view's SQL using DuckDB's native `json_serialize_sql`
/// on the extracted query body (P1-04: verifies `error != true` and filters CTE shadows).
pub fn extract_view_dependencies(
    conn: &Connection,
    view_name: &str,
    view_sql: &str,
    known_views: &HashSet<String>,
) -> Vec<String> {
    let mut deps: HashSet<String> = HashSet::new();

    let query_body = extract_view_query_body(view_sql).unwrap_or(view_sql);

    let mut serialized_ok = false;
    if let Ok(json_str) =
        conn.query_row::<String, _, _>("SELECT json_serialize_sql(?)", [query_body], |r| r.get(0))
    {
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&json_str) {
            if val.get("error").and_then(|v| v.as_bool()) == Some(true) {
                let err_clean = val
                    .get("error_message")
                    .and_then(|v| v.as_str())
                    .map(crate::config::sanitize_error_message);
                tracing::debug!(
                    view = %view_name,
                    error = ?err_clean,
                    "json_serialize_sql returned error for view query body; falling back"
                );
            } else {
                collect_table_refs(&val, &HashSet::new(), &mut deps);
                serialized_ok = true;
            }
        }
    }

    if !serialized_ok {
        tracing::debug!(
            view = %view_name,
            "Dependency extraction could not serialize view query AST"
        );
    }

    // Filter to known views (ASCII case-insensitive matching DuckDB, FA-P1-10), exclude self and CTE names that shadow views
    let lower_map: HashMap<String, String> = known_views
        .iter()
        .map(|k| (canonical_view_key(k), k.clone()))
        .collect();
    let self_lower = canonical_view_key(view_name);

    let mut resolved: Vec<String> = deps
        .into_iter()
        .filter_map(|d| {
            let dl = canonical_view_key(&d);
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

fn collect_table_refs(
    val: &serde_json::Value,
    active: &HashSet<String>,
    out: &mut HashSet<String>,
) {
    use serde_json::Value;
    match val {
        Value::Object(map) => {
            let mut scope = active.clone();
            if let Some(entries) = val.pointer("/cte_map/map").and_then(Value::as_array) {
                for entry in entries {
                    collect_table_refs(entry, &scope, out);
                    if let Some(name) = entry["key"].as_str() {
                        scope.insert(canonical_view_key(name));
                    }
                }
            }
            if val["type"] == "BASE_TABLE" {
                if let Some(name) = val["table_name"].as_str() {
                    let qualified = ["schema_name", "catalog_name"]
                        .iter()
                        .any(|k| val[*k].as_str().is_some_and(|v| !v.is_empty()));
                    if qualified || !scope.contains(&canonical_view_key(name)) {
                        out.insert(name.into());
                    }
                }
            }
            for (k, v) in map {
                if k == "cte_map" {
                    continue;
                }
                if val["type"] == "RECURSIVE_CTE_NODE" && k == "right" {
                    let mut recursive = scope.clone();
                    if let Some(name) = val["ctename"].as_str().or_else(|| val["cte_name"].as_str())
                    {
                        recursive.insert(canonical_view_key(name));
                    }
                    collect_table_refs(v, &recursive, out);
                } else {
                    collect_table_refs(v, &scope, out);
                }
            }
        }
        Value::Array(arr) => {
            for v in arr {
                collect_table_refs(v, active, out);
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
        .map(|(i, r)| (canonical_view_key(&r.view_name), i))
        .collect();

    let n = records.len();
    let mut in_degree = vec![0usize; n];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];

    for (idx, rec) in records.iter().enumerate() {
        let mut seen_deps = HashSet::new();
        for dep in &rec.depends_on {
            if let Some(&dep_idx) = by_name.get(&canonical_view_key(dep)) {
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
/// 1. Stale-record guard (P2-07): skips any record whose revision <= local confirmed `applied_view_revs`.
/// 2. Progress-driven multi-pass loop (P1-04): resolves arbitrary-depth view dependency chains.
/// 3. Strict local confirmation (P0-04): ONLY confirms `(view_name, rev)` in `state.applied_view_revs`
///    after `CREATE OR REPLACE VIEW` + `COMMENT ON VIEW` + all `COMMENT ON COLUMN` (or `DROP VIEW`)
///    succeed locally; failed views are quarantined (and NOT marked applied), failed drops stay unconfirmed.
pub fn reconcile_records(
    conn: &Connection,
    records: &[ViewRecord],
    state: &CatalogState,
) -> ReconcileReport {
    let mut report = ReconcileReport::default();

    let mut active: Vec<ViewRecord> = Vec::new();
    let mut deleted: Vec<ViewRecord> = Vec::new();
    for rec in records {
        // P2-07 + FA-P1-08 + FA-P1-10: Never regress a view if this replica already applied an
        // equal/newer revision OR already observed & quarantined a STRICTLY NEWER revision (`r3 > r2`)!
        // Retrying the exact same quarantined revision (`r3 == r3`) remains allowed for self-healing.
        let cur_applied = state.get_applied_rev(&rec.view_name).unwrap_or(0);
        let cur_quarantined = state.get_quarantined_rev(&rec.view_name).unwrap_or(0);
        let needs_drop_retry = state.has_unresolved_drop_failure(&rec.view_name);
        if !needs_drop_retry && (rec.revision <= cur_applied || rec.revision < cur_quarantined) {
            continue;
        }
        if needs_drop_retry && rec.revision < cur_quarantined {
            continue;
        }
        if rec.deleted {
            deleted.push(rec.clone());
        } else {
            active.push(rec.clone());
        }
    }

    // 1. Apply active views in topological order with progress-driven multi-pass loop (P1-04)
    let mut pending = topological_sort_views(&active);
    let mut last_errors: HashMap<String, String> = HashMap::new();
    let max_passes = pending.len().max(4);

    for _pass in 0..max_passes {
        if pending.is_empty() {
            break;
        }
        let mut next_pending = Vec::new();
        let mut progress = 0usize;

        for rec in pending {
            state.managed_views.revoke(&rec.view_name);
            state
                .applied_view_meta
                .remove(&canonical_view_key(&rec.view_name));
            match apply_single_view(conn, &rec).and_then(|_| {
                let (db,sql):(String,String)=conn.query_row(
                    "SELECT database_name,sql FROM duckdb_views() WHERE database_name=current_database() AND schema_name='main' AND NOT internal AND NOT temporary AND translate(view_name,'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz')=?",
                    [canonical_view_key(&rec.view_name)],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|"Cannot verify installed view".to_string())?;
                state.managed_views.install(db,&sql,&rec)
            }) {
                Ok(meta) => {
                    state.applied_view_meta.insert(canonical_view_key(&rec.view_name),meta);
                    state.confirm_applied(&rec.view_name, rec.revision);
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
        if progress == 0 {
            break;
        }
    }

    // Quarantine any views that still failed WITHOUT marking them in applied_view_revs (P0-04 / FA-P1-08).
    // FA-P1-08: Drop any stale local `main.<view>` so a quarantined view NEVER continues serving an
    // outdated local definition (e.g. D1 from INIT_SQL or a prior revision) after authoritative D2 fails!
    for rec in pending {
        let raw_err = last_errors
            .remove(&rec.view_name)
            .unwrap_or_else(|| "Unknown view replay error".to_string());
        report.digest_mismatch |= raw_err.contains("definition digest mismatch");
        let err = crate::config::sanitize_error_message(&raw_err);
        let drop_stale_sql = format!("DROP VIEW IF EXISTS main.{}", quote_ident(&rec.view_name));
        match conn.execute_batch(&drop_stale_sql) {
            Ok(()) => {
                // Stale local definition confirmed absent -> clear any prior unresolved drop failure!
                state.mark_drop_resolved(&rec.view_name, rec.revision);
            }
            Err(drop_err) => {
                report.failed_drops += 1;
                // FA-P1-08: Record per-object unresolved drop failure immediately revoking `/ready`
                // across BOTH inline refresh and background sync!
                state.mark_drop_failed(&rec.view_name, rec.revision);
                tracing::error!(
                    view = %rec.view_name,
                    revision = rec.revision,
                    error = %crate::config::sanitize_error_message(&drop_err.to_string()),
                    "Failed to drop stale local view while quarantining broken revision"
                );
            }
        }
        tracing::error!(
            view = %rec.view_name,
            revision = rec.revision,
            error = %err,
            "Quarantining broken view during catalog reconcile (stale local definition dropped; will retry)"
        );
        state.mark_quarantined(&rec.view_name, rec.revision, err);
    }

    // 2. Drop deleted views in reverse order; only confirm in applied_view_revs on Ok (P0-04)
    deleted.reverse();
    for rec in deleted {
        state
            .applied_view_meta
            .remove(&canonical_view_key(&rec.view_name));
        state.managed_views.revoke(&rec.view_name);
        let drop_sql = format!("DROP VIEW IF EXISTS {}", quote_ident(&rec.view_name));
        match conn.execute_batch(&drop_sql) {
            Ok(()) => {
                state.confirm_applied(&rec.view_name, rec.revision);
                report.dropped_views += 1;
            }
            Err(e) => {
                report.failed_drops += 1;
                state.mark_drop_failed(&rec.view_name, rec.revision);
                tracing::error!(
                    view = %rec.view_name,
                    revision = rec.revision,
                    error = %crate::config::sanitize_error_message(&e.to_string()),
                    "Failed to drop deleted view during reconcile (left unconfirmed for retry)"
                );
            }
        }
    }

    report.broken_views = state.broken_views.len();
    report
}

/// Apply one view definition + its view comment + all column comments atomically inside a
/// local DuckDB transaction (FA-P1-08). Any comment failure rolls back the entire view apply so
/// readers NEVER observe a half-updated view with missing or stale comments!
fn apply_single_view(conn: &Connection, rec: &ViewRecord) -> Result<(), String> {
    conn.execute_batch("BEGIN TRANSACTION")
        .map_err(|e| format!("BEGIN view apply tx for '{}' failed: {e}", rec.view_name))?;

    let apply_res = (|| -> Result<(), String> {
        let create_sql = ensure_create_or_replace_view(&rec.view_sql);
        conn.execute_batch(&create_sql)
            .map_err(|e| format!("CREATE VIEW '{}' failed: {e}", rec.view_name))?;

        let v_ident = quote_ident(&rec.view_name);
        if let Some(ref comment) = rec.view_comment {
            let escaped = escape_sql_literal(comment);
            let sql = format!("COMMENT ON VIEW {v_ident} IS '{escaped}'");
            conn.execute_batch(&sql)
                .map_err(|e| format!("COMMENT ON VIEW '{}' failed: {e}", rec.view_name))?;
        }

        for (col_name, comment) in &rec.column_comments {
            let c_ident = quote_ident(col_name);
            let escaped = escape_sql_literal(comment);
            let sql = format!("COMMENT ON COLUMN {v_ident}.{c_ident} IS '{escaped}'");
            conn.execute_batch(&sql).map_err(|e| {
                format!(
                    "COMMENT ON COLUMN '{}'.'{}' failed: {e}",
                    rec.view_name, col_name
                )
            })?;
        }
        Ok(())
    })();

    match apply_res {
        Ok(()) => {
            if let Err(e) = conn.execute_batch("COMMIT") {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(format!("COMMIT view apply for '{}' failed: {e}", rec.view_name));
            }
            Ok(())
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Engine, EngineConfig};

    #[test]
    fn test_p1_04_extract_dependencies_and_deep_reverse_chain() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let conn = engine.open_dedicated_connection().unwrap();

        let known: HashSet<String> = ["v_base", "v_cte_shadow", "v_mid"]
            .into_iter()
            .map(String::from)
            .collect();

        // Real CREATE VIEW with CTE shadowing `v_cte_shadow` and real dependency on `v_base`
        let ddl = "CREATE VIEW \"v_mid\" AS WITH v_cte_shadow AS (SELECT 1 AS x) SELECT a.id, c.x FROM v_base a, v_cte_shadow c";
        let deps = extract_view_dependencies(&conn, "v_mid", ddl, &known);
        assert_eq!(deps, vec!["v_base".to_string()]);

        // 5-layer chain in REVERSE revision order (v5 rev=1 .. v1 rev=5) with empty depends_on
        // must STILL succeed in a single reconcile via progress-driven multi-pass loop (P1-04)!
        let chain = vec![
            ViewRecord {
                publish_gen: 0,
                definition_digest: None,
                manifest_digest: None,
                allowed_manifest_uris: None,
                view_name: "v5".into(),
                view_sql: "CREATE VIEW v5 AS SELECT * FROM v4".into(),
                view_comment: None,
                column_comments: BTreeMap::new(),
                depends_on: vec![],
                deleted: false,
                revision: 1,
            },
            ViewRecord {
                publish_gen: 0,
                definition_digest: None,
                manifest_digest: None,
                allowed_manifest_uris: None,
                view_name: "v4".into(),
                view_sql: "CREATE VIEW v4 AS SELECT * FROM v3".into(),
                view_comment: None,
                column_comments: BTreeMap::new(),
                depends_on: vec![],
                deleted: false,
                revision: 2,
            },
            ViewRecord {
                publish_gen: 0,
                definition_digest: None,
                manifest_digest: None,
                allowed_manifest_uris: None,
                view_name: "v3".into(),
                view_sql: "CREATE VIEW v3 AS SELECT * FROM v2".into(),
                view_comment: None,
                column_comments: BTreeMap::new(),
                depends_on: vec![],
                deleted: false,
                revision: 3,
            },
            ViewRecord {
                publish_gen: 0,
                definition_digest: None,
                manifest_digest: None,
                allowed_manifest_uris: None,
                view_name: "v2".into(),
                view_sql: "CREATE VIEW v2 AS SELECT * FROM v1".into(),
                view_comment: None,
                column_comments: BTreeMap::new(),
                depends_on: vec![],
                deleted: false,
                revision: 4,
            },
            ViewRecord {
                publish_gen: 0,
                definition_digest: None,
                manifest_digest: None,
                allowed_manifest_uris: None,
                view_name: "v1".into(),
                view_sql: "CREATE VIEW v1 AS SELECT 42 AS answer".into(),
                view_comment: None,
                column_comments: BTreeMap::new(),
                depends_on: vec![],
                deleted: false,
                revision: 5,
            },
        ];

        let state = CatalogState::new();
        let report = reconcile_records(&conn, &chain, &state);
        assert_eq!(report.applied_views, 5);
        assert_eq!(report.broken_views, 0);
        let ans: i32 = conn
            .query_row("SELECT answer FROM v5", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ans, 42);
    }

    #[test]
    fn test_topological_sort_business_after_technical_view() {
        let biz = ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "保单汇总视图".into(),
            view_sql: "CREATE VIEW \"保单汇总视图\" AS SELECT * FROM ds_tech_view".into(),
            view_comment: Some("业务视图".into()),
            column_comments: BTreeMap::from([("id".into(), "编号".into())]),
            depends_on: vec!["ds_tech_view".into()],
            deleted: false,
            revision: 1,
        };
        let tech = ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "ds_tech_view".into(),
            view_sql: "CREATE VIEW ds_tech_view AS SELECT 1 AS id".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 2,
        };
        let poison = ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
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
        // Quarantined view MUST NOT be in applied_view_revs (P0-04)
        assert!(!state.applied_view_revs.contains_key("broken_view"));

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

    #[test]
    fn wave1_replay_registers_installed_case_and_exact_definition() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let conn = engine.open_dedicated_connection().unwrap();
        let state = CatalogState::new();
        let record = ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "FaLiveCase".into(),
            view_sql: "CREATE VIEW falivecase AS SELECT 2 AS v".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 1,
        };
        let report = reconcile_records(&conn, &[record], &state);
        assert_eq!((report.applied_views, report.broken_views), (1, 0));
        let installed = || conn.query_row(
            "SELECT sql FROM duckdb_views() WHERE view_name='falivecase'", [],
            |r| r.get::<_, String>(0),
        ).unwrap();
        assert!(state.managed_views.matches("memory", "FaLiveCase", &installed()));
        conn.execute_batch("CREATE OR REPLACE VIEW falivecase AS SELECT 3 AS v").unwrap();
        assert!(!state.managed_views.matches("memory", "falivecase", &installed()));
    }

    #[test]
    fn test_fa_p1_10_reconciler_no_mixed_case_stale_regression() {
        let engine = Engine::open(EngineConfig::default()).unwrap();
        let conn = engine.open_dedicated_connection().unwrap();
        let state = CatalogState::new();

        // Simulate Pod 2 applying rev 2 (`falivecase` -> SELECT 2) locally before a stale
        // background sync delta arrives carrying rev 1 (`FaLiveCase` -> SELECT 1)!
        conn.execute_batch("CREATE OR REPLACE VIEW falivecase AS SELECT 2 AS v")
            .unwrap();
        state.confirm_applied("falivecase", 2);

        let stale_delta = vec![ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "FaLiveCase".into(),
            view_sql: "CREATE VIEW FaLiveCase AS SELECT 1 AS v".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec![],
            deleted: false,
            revision: 1,
        }];
        let report = reconcile_records(&conn, &stale_delta, &state);
        assert_eq!(
            report.applied_views, 0,
            "Stale mixed-case delta MUST be skipped via canonical_view_key!"
        );
        let v: i32 = conn
            .query_row("SELECT v FROM FaLiveCase", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, 2, "Stale mixed-case delta regressed local view from rev 2 to rev 1!");
    }
}

#[test]
fn wave2_cte_scopes() {
    let c = Connection::open_in_memory().unwrap();
    let names = HashSet::from(["v_base".to_string()]);
    for sql in [
        "WITH v_base AS (SELECT * FROM v_base) SELECT * FROM v_base",
        "WITH v_base AS (SELECT 1) SELECT * FROM main.v_base",
        "SELECT * FROM (WITH v_base AS (SELECT 1) SELECT * FROM v_base) UNION ALL SELECT * FROM v_base"
    ] {
        assert_eq!(extract_view_dependencies(&c, "v2", sql, &names), ["v_base"], "{sql}");
    }
    assert!(extract_view_dependencies(&c, "v2", "WITH RECURSIVE v_base(i) AS (VALUES (1) UNION ALL SELECT i+1 FROM v_base WHERE i<3) SELECT * FROM v_base",&names).is_empty());
}

#[test]
fn wave2_reverse_revision_cte_replays_in_topological_order() {
    let conn = Connection::open_in_memory().unwrap();
    let base = ViewRecord {
        view_name: "v_base".into(),
        view_sql: "CREATE VIEW v_base AS SELECT 9 AS i".into(),
        view_comment: None,
        column_comments: BTreeMap::new(),
        depends_on: vec![],
        deleted: false,
        revision: 2,
        publish_gen: 1,
        definition_digest: None,
        manifest_digest: None,
        allowed_manifest_uris: None,
    };
    let mut top = base.clone();
    top.revision = 1;
    top.view_name = "v_top".into();
    top.view_sql =
        "CREATE VIEW v_top AS WITH v_base AS (SELECT * FROM v_base) SELECT * FROM v_base".into();
    top.depends_on = extract_view_dependencies(
        &conn,
        &top.view_name,
        &top.view_sql,
        &HashSet::from([base.view_name.clone()]),
    );
    let records = [top, base];
    assert_eq!(topological_sort_views(&records)[0].view_name, "v_base");
    let state = CatalogState::new();
    assert_eq!(reconcile_records(&conn, &records, &state).applied_views, 2);
    assert_eq!(
        conn.query_row("SELECT i FROM v_top", [], |r| r.get::<_, i32>(0))
            .unwrap(),
        9
    );
}

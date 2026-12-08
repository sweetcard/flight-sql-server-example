use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::catalog::reconciler::{
    extract_view_dependencies, reconcile_records, snapshot_local_views,
};
use crate::catalog::{CatalogMutation, CatalogState, CatalogStore, UpsertMode};
use crate::engine::Engine;
use crate::error::FlightSqlError;

/// Single authoritative entry point for all Catalog DDL (`CREATE/DROP/ALTER VIEW`,
/// `COMMENT ON VIEW`, `COMMENT ON COLUMN`) in multi-instance stateless mode.
///
/// Protocol: **Validate-in-TX (ROLLBACK) → Atomic Commit to CatalogStore (with optimistic base-rev
/// check + CreateStrict/CreateIfNotExists/Replace preconditions) → Apply Locally**.
/// - Closes P0-04 stale writer masking: if another replica updated the view definition before this
///   pod's `COMMENT ON VIEW/COLUMN`, `STALE_BASE_REV` triggers an inline refresh & single retry on
///   the fresh authoritative definition!
/// - Closes P1-02: distinguishes `CreateStrict`, `CreateIfNotExists`, `Replace`, and `ALTER VIEW RENAME`.
/// - Preserves full column comments atomically on `ALTER VIEW ... RENAME TO ...`.
/// - Enforces single-schema `'main'` contract (P1-05 & P1-21).
pub struct CatalogCoordinator {
    store: Arc<dyn CatalogStore>,
    engine: Arc<Engine>,
    state: Arc<CatalogState>,
    instance_id: String,
}

impl CatalogCoordinator {
    pub fn new(
        store: Arc<dyn CatalogStore>,
        engine: Arc<Engine>,
        state: Arc<CatalogState>,
        instance_id: String,
    ) -> Self {
        Self {
            store,
            engine,
            state,
            instance_id,
        }
    }

    /// Pull & reconcile latest catalog delta inline while caller ALREADY holds `ddl_mutex`
    /// (deadlock-free refresh for stale base-revision retry & `CreateIfNotExists` no-op sync).
    async fn refresh_local_under_ddl_lock(&self) -> Result<(), FlightSqlError> {
        // Omit quarantined revs on explicit conflict/no-op refresh so broken views also self-heal.
        let effective_revs = self.state.snapshot_effective_revs(false);
        let delta = self.store.load_delta(&effective_revs, None).await?;
        if !delta.records.is_empty() {
            let engine = self.engine.clone();
            let state = self.state.clone();
            let records = delta.records;
            let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
                let conn = engine.open_dedicated_connection()?;
                Ok(reconcile_records(&conn, &records, &state))
            })
            .await
            .map_err(|e| FlightSqlError::Internal(format!("Inline refresh join error: {e}")))?
            .map_err(FlightSqlError::Internal)?;
            if report.failed_drops == 0 {
                self.state.set_applied_fingerprint(Some(delta.fingerprint));
                self.state.advance_revision(delta.head_rev);
            }
        }
        Ok(())
    }

    pub async fn execute_catalog_ddl(&self, sql: &str) -> Result<i64, FlightSqlError> {
        let _ddl_guard = self.engine.ddl_mutex.lock().await;

        let upsert_mode = detect_upsert_mode(sql);
        let is_create_or_replace = is_create_or_replace_view(sql);

        // Retry bounded times after inline authoritative refresh on `STALE_BASE_REV`
        // (closes P0-04 stale writer masking while maintaining liveness under multi-pod contention).
        // Outer `await_with_deadline` also bounds total wall-clock time to `query_timeout`.
        const MAX_STALE_ATTEMPTS: u8 = 32;
        for attempt in 0..MAX_STALE_ATTEMPTS {
            // Snapshot locally confirmed per-view revisions BEFORE Phase 1 validation
            let local_revs: HashMap<String, i64> = self
                .state
                .applied_view_revs
                .iter()
                .map(|e| (e.key().clone(), *e.value()))
                .collect();

            // Phase 1: Validate inside a rolled-back DuckDB transaction & compute exact semantic diff
            let engine = self.engine.clone();
            let sql_owned = sql.to_string();
            let mutations = tokio::task::spawn_blocking(move || -> Result<Vec<CatalogMutation>, String> {
                let conn = engine.open_dedicated_connection()?;
                let before = snapshot_local_views(&conn)?;
                let before_non_main = count_non_main_views(&conn)?;

                conn.execute_batch("BEGIN TRANSACTION")
                    .map_err(|e| format!("BEGIN validation tx failed: {e}"))?;

                let exec_res = conn.execute_batch(&sql_owned);
                if let Err(e) = exec_res {
                    let _ = conn.execute_batch("ROLLBACK");
                    return Err(format!("DDL validation failed: {e}"));
                }

                // P1-05: Enforce single-schema 'main' contract in stateless multi-instance mode
                let after_non_main = match count_non_main_views(&conn) {
                    Ok(c) => c,
                    Err(e) => {
                        let _ = conn.execute_batch("ROLLBACK");
                        return Err(e);
                    }
                };
                if after_non_main != before_non_main {
                    let _ = conn.execute_batch("ROLLBACK");
                    return Err(
                        "Views in non-'main' schemas are not supported in stateless multi-instance mode"
                            .to_string(),
                    );
                }

                let after = match snapshot_local_views(&conn) {
                    Ok(s) => s,
                    Err(e) => {
                        let _ = conn.execute_batch("ROLLBACK");
                        return Err(e);
                    }
                };

                let known_views: HashSet<String> = after.keys().cloned().collect();
                let mut muts = Vec::new();

                // Detect dropped views
                for name in before.keys() {
                    if !after.contains_key(name) {
                        muts.push(CatalogMutation::DeleteView {
                            view_name: name.clone(),
                        });
                    }
                }

                // Detect created, renamed, replaced, or comment-updated views
                for (name, after_v) in &after {
                    match before.get(name) {
                        None => {
                            let deps = extract_view_dependencies(
                                &conn,
                                name,
                                &after_v.view_sql,
                                &known_views,
                            );
                            // Preserves ALL column comments on new/renamed views (closes Rename metadata loss!)
                            muts.push(CatalogMutation::UpsertView {
                                view_name: name.clone(),
                                view_sql: after_v.view_sql.clone(),
                                view_comment: after_v.view_comment.clone(),
                                column_comments: after_v.column_comments.clone(),
                                depends_on: deps,
                                mode: upsert_mode,
                            });
                        }
                        Some(before_v) => {
                            let base_rev = local_revs.get(name).copied();
                            let comment_changed = before_v.view_comment != after_v.view_comment
                                || before_v.column_comments != after_v.column_comments;
                            if before_v.view_sql != after_v.view_sql
                                || (is_create_or_replace && comment_changed)
                            {
                                let deps = extract_view_dependencies(
                                    &conn,
                                    name,
                                    &after_v.view_sql,
                                    &known_views,
                                );
                                muts.push(CatalogMutation::UpsertView {
                                    view_name: name.clone(),
                                    view_sql: after_v.view_sql.clone(),
                                    view_comment: after_v.view_comment.clone(),
                                    column_comments: after_v.column_comments.clone(),
                                    depends_on: deps,
                                    mode: upsert_mode,
                                });
                            } else {
                                if before_v.view_comment != after_v.view_comment {
                                    muts.push(CatalogMutation::UpdateViewComment {
                                        view_name: name.clone(),
                                        comment: after_v.view_comment.clone(),
                                        expected_base_rev: base_rev,
                                    });
                                }
                                for (col, ctext) in &after_v.column_comments {
                                    if before_v.column_comments.get(col) != Some(ctext) {
                                        muts.push(CatalogMutation::UpsertColumnComment {
                                            view_name: name.clone(),
                                            column_name: col.clone(),
                                            comment: Some(ctext.clone()),
                                            expected_base_rev: base_rev,
                                        });
                                    }
                                }
                                for col in before_v.column_comments.keys() {
                                    if !after_v.column_comments.contains_key(col) {
                                        muts.push(CatalogMutation::UpsertColumnComment {
                                            view_name: name.clone(),
                                            column_name: col.clone(),
                                            comment: None,
                                            expected_base_rev: base_rev,
                                        });
                                    }
                                }
                            }
                        }
                    }
                }

                // Empty-diff fallbacks in 'main' schema:
                // 1) DROP VIEW [IF EXISTS] (heals quarantined poison-pill views)
                // 2) CREATE OR REPLACE VIEW whose SQL matches this pod's local copy while
                //    authoritative CatalogStore may hold a newer definition from another pod
                if muts.is_empty() {
                    if let Some(dropped_name) = parse_drop_view_target(&sql_owned) {
                        muts.push(CatalogMutation::DeleteView {
                            view_name: dropped_name,
                        });
                    } else if is_create_or_replace {
                        if let Some(target_name) = parse_create_or_replace_view_target(&sql_owned) {
                            let matched = after
                                .get_key_value(&target_name)
                                .or_else(|| {
                                    after
                                        .iter()
                                        .find(|(k, _)| k.eq_ignore_ascii_case(&target_name))
                                });
                            if let Some((actual_name, after_v)) = matched {
                                let deps = extract_view_dependencies(
                                    &conn,
                                    actual_name,
                                    &after_v.view_sql,
                                    &known_views,
                                );
                                muts.push(CatalogMutation::UpsertView {
                                    view_name: actual_name.clone(),
                                    view_sql: after_v.view_sql.clone(),
                                    view_comment: after_v.view_comment.clone(),
                                    column_comments: after_v.column_comments.clone(),
                                    depends_on: deps,
                                    mode: UpsertMode::Replace,
                                });
                            }
                        }
                    }
                }

                let _ = conn.execute_batch("ROLLBACK");

                Ok(muts)
            })
            .await
            .map_err(|e| FlightSqlError::Internal(format!("DDL validation task join error: {e}")))?
            .map_err(FlightSqlError::InvalidArgument)?;

            // Phase 2: Commit ALL mutations atomically in ONE database transaction (P1-01, P1-02, P1-07)
            let assigned = match self.store.apply_mutations(&mutations, &self.instance_id).await {
                Ok(a) => a,
                Err(e) if attempt + 1 < MAX_STALE_ATTEMPTS && e.to_string().contains("STALE_BASE_REV") => {
                    // P0-04 Blocker #1: Another pod updated the view's SQL since our last sync.
                    // Immediately refresh local DuckDB to authoritative definition (D2) and re-validate + retry!
                    tracing::debug!(
                        attempt = attempt + 1,
                        error = %e,
                        "Stale base revision detected during catalog comment DDL; refreshing local catalog and retrying"
                    );
                    self.refresh_local_under_ddl_lock().await?;
                    continue;
                }
                Err(e) => return Err(e),
            };

            // If `CreateIfNotExists` observed an already-existing authoritative view (applied == false),
            // do NOT apply stale local SQL — refresh local DuckDB from the authoritative catalog instead!
            if assigned.iter().any(|r| !r.applied) {
                self.refresh_local_under_ddl_lock().await?;
                return Ok(0);
            }

            // Phase 3: Apply locally (writer gets 0ms read-your-writes)
            if !mutations.is_empty() {
                let engine = self.engine.clone();
                let sql_apply = sql.to_string();
                tokio::task::spawn_blocking(move || -> Result<(), String> {
                    let conn = engine.open_dedicated_connection()?;
                    conn.execute_batch(&sql_apply)
                        .map_err(|e| format!("Local DDL apply failed after store commit: {e}"))
                })
                .await
                .map_err(|e| FlightSqlError::Internal(format!("DDL apply join error: {e}")))?
                .map_err(FlightSqlError::Internal)?;

                let mut max_rev = 0i64;
                for res in &assigned {
                    if res.applied {
                        self.state.confirm_applied(&res.view_name, res.revision);
                        if res.revision > max_rev {
                            max_rev = res.revision;
                        }
                    }
                }
                if max_rev > 0 {
                    let _ = self.state.applied_revision.compare_exchange(
                        max_rev - 1,
                        max_rev,
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                    );
                }
            }

            return Ok(0);
        }

        Err(FlightSqlError::CatalogStore(
            "Catalog DDL conflict persisted after refresh retry".to_string(),
        ))
    }
}

fn count_non_main_views(conn: &duckdb::Connection) -> Result<i64, String> {
    conn.query_row(
        "SELECT COUNT(*) FROM duckdb_views() \
         WHERE internal = false AND database_name = current_database() AND schema_name <> 'main'",
        [],
        |r| r.get(0),
    )
    .map_err(|e| format!("Query non-main views failed: {e}"))
}

/// Determine authoritative upsert mode from leading SQL keywords (P1-02).
fn detect_upsert_mode(sql: &str) -> UpsertMode {
    let toks = crate::engine::classify::leading_keywords(sql, 7);
    let t0 = toks.first().map(|s| s.as_str()).unwrap_or("");
    let t1 = toks.get(1).map(|s| s.as_str()).unwrap_or("");
    let t2 = toks.get(2).map(|s| s.as_str()).unwrap_or("");
    let t3 = toks.get(3).map(|s| s.as_str()).unwrap_or("");
    let t4 = toks.get(4).map(|s| s.as_str()).unwrap_or("");

    // `ALTER VIEW old RENAME TO new` MUST fail if `new` already exists authoritatively!
    if t0 == "ALTER" && t1 == "VIEW" {
        return UpsertMode::CreateStrict;
    }
    if t0 == "CREATE" {
        if t1 == "OR" && t2 == "REPLACE" {
            return UpsertMode::Replace;
        }
        if t1 == "VIEW" {
            if t2 == "IF" && t3 == "NOT" && t4 == "EXISTS" {
                return UpsertMode::CreateIfNotExists;
            }
            return UpsertMode::CreateStrict;
        }
    }
    UpsertMode::Replace
}

fn is_create_or_replace_view(sql: &str) -> bool {
    let toks = crate::engine::classify::leading_keywords(sql, 5);
    toks.first().map(|s| s.as_str()) == Some("CREATE")
        && toks.get(1).map(|s| s.as_str()) == Some("OR")
        && toks.get(2).map(|s| s.as_str()) == Some("REPLACE")
        && toks.get(3).map(|s| s.as_str()) == Some("VIEW")
}

/// Extract `'main'`-schema view name from `CREATE OR REPLACE VIEW [cat.][main.]<name> ...`.
fn parse_create_or_replace_view_target(sql: &str) -> Option<String> {
    let tokens = tokenize_preserving_case(sql);
    let mut idx = 0usize;
    if !tokens.get(idx)?.eq_ignore_ascii_case("CREATE") {
        return None;
    }
    idx += 1;
    if !tokens.get(idx)?.eq_ignore_ascii_case("OR") {
        return None;
    }
    idx += 1;
    if !tokens.get(idx)?.eq_ignore_ascii_case("REPLACE") {
        return None;
    }
    idx += 1;
    if !tokens.get(idx)?.eq_ignore_ascii_case("VIEW") {
        return None;
    }
    idx += 1;

    let mut parts: Vec<&str> = Vec::new();
    let first = tokens.get(idx)?;
    if matches!(first.as_str(), "." | ";" | "(" | ")") {
        return None;
    }
    parts.push(first.as_str());
    idx += 1;

    while tokens.get(idx).map(|s| s.as_str()) == Some(".") {
        idx += 1;
        let next = tokens.get(idx)?;
        if matches!(next.as_str(), "." | ";" | "(" | ")") {
            return None;
        }
        parts.push(next.as_str());
        idx += 1;
    }

    if parts.len() == 2 {
        if !unquote_ident_token(parts[0]).eq_ignore_ascii_case("main") {
            return None;
        }
    } else if parts.len() == 3 {
        if !unquote_ident_token(parts[1]).eq_ignore_ascii_case("main") {
            return None;
        }
    } else if parts.len() > 3 {
        return None;
    }

    Some(unquote_ident_token(parts.last()?))
}

/// Tokenize SQL preserving original identifier casing and stripping `--` / `/* */` comments (P1-21).
fn tokenize_preserving_case(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut out = Vec::new();

    while i < len {
        while i < len && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= len {
            break;
        }
        if bytes[i] == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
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
        if bytes[i] == b'"' {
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
            out.push(sql[start..i].to_string());
            continue;
        }
        if matches!(bytes[i], b'.' | b';' | b',' | b'(' | b')') {
            out.push((bytes[i] as char).to_string());
            i += 1;
            continue;
        }
        let start = i;
        while i < len {
            let b = bytes[i];
            if b.is_ascii_whitespace()
                || matches!(b, b'.' | b';' | b',' | b'(' | b')' | b'"' | b'\'')
                || (b == b'-' && i + 1 < len && bytes[i + 1] == b'-')
                || (b == b'/' && i + 1 < len && bytes[i + 1] == b'*')
            {
                break;
            }
            i += 1;
        }
        if i > start {
            out.push(sql[start..i].to_string());
        } else {
            i += 1;
        }
    }
    out
}

fn unquote_ident_token(raw: &str) -> String {
    if raw.starts_with('"') && raw.ends_with('"') && raw.len() >= 2 {
        raw[1..raw.len() - 1].replace("\"\"", "\"")
    } else {
        raw.to_string()
    }
}

/// Extract the exact `'main'`-schema view name from `DROP VIEW [IF EXISTS] [cat.][main.]<name> [CASCADE|RESTRICT]`.
/// Rejects non-`'main'` schema qualifiers so an empty-diff DROP on another schema NEVER tombstones
/// a managed `'main'` view of the same bare name (closes P1-21 & P1-05).
fn parse_drop_view_target(sql: &str) -> Option<String> {
    let tokens = tokenize_preserving_case(sql);
    let mut idx = 0usize;

    if !tokens.get(idx)?.eq_ignore_ascii_case("DROP") {
        return None;
    }
    idx += 1;

    if tokens
        .get(idx)
        .map(|s| s.eq_ignore_ascii_case("TEMP") || s.eq_ignore_ascii_case("TEMPORARY"))
        .unwrap_or(false)
    {
        return None;
    }
    if !tokens.get(idx)?.eq_ignore_ascii_case("VIEW") {
        return None;
    }
    idx += 1;

    if tokens.get(idx).map(|s| s.eq_ignore_ascii_case("IF")).unwrap_or(false)
        && tokens
            .get(idx + 1)
            .map(|s| s.eq_ignore_ascii_case("EXISTS"))
            .unwrap_or(false)
    {
        idx += 2;
    }

    let mut parts: Vec<&str> = Vec::new();
    let first = tokens.get(idx)?;
    if first == "." || first == ";" {
        return None;
    }
    parts.push(first.as_str());
    idx += 1;

    while tokens.get(idx).map(|s| s.as_str()) == Some(".") {
        idx += 1;
        let next = tokens.get(idx)?;
        if next == "." || next == ";" {
            return None;
        }
        parts.push(next.as_str());
        idx += 1;
    }

    while let Some(tok) = tokens.get(idx) {
        if tok == ";" || tok.eq_ignore_ascii_case("CASCADE") || tok.eq_ignore_ascii_case("RESTRICT")
        {
            idx += 1;
        } else {
            return None;
        }
    }

    // Enforce single-schema 'main' contract when schema qualifier is provided (P1-21)
    if parts.len() == 2 {
        let sch = unquote_ident_token(parts[0]);
        if !sch.eq_ignore_ascii_case("main") {
            return None;
        }
    } else if parts.len() == 3 {
        let sch = unquote_ident_token(parts[1]);
        if !sch.eq_ignore_ascii_case("main") {
            return None;
        }
    } else if parts.len() > 3 {
        return None;
    }

    Some(unquote_ident_token(parts.last()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::memory_store::MemoryCatalogStore;
    use crate::catalog::reconciler::reconcile_records;
    use crate::engine::EngineConfig;

    #[test]
    fn test_p1_21_parse_drop_view_target_comments_and_quotes() {
        assert_eq!(
            parse_drop_view_target("DROP VIEW IF EXISTS my_View -- trailing comment word\n"),
            Some("my_View".to_string())
        );
        assert_eq!(
            parse_drop_view_target("DROP VIEW IF EXISTS main.v_orders /* comment */ CASCADE;"),
            Some("v_orders".to_string())
        );
        assert_eq!(
            parse_drop_view_target("DROP VIEW IF EXISTS main.\"a.b\" -- c"),
            Some("a.b".to_string())
        );
        assert_eq!(
            parse_drop_view_target("DROP VIEW \"保单\"\"视图\""),
            Some("保单\"视图".to_string())
        );
        // Non-main schema DROP MUST NOT strip to bare name and tombstone main.v_orders!
        assert_eq!(
            parse_drop_view_target("DROP VIEW IF EXISTS other_schema.v_orders"),
            None
        );
        assert_eq!(parse_drop_view_target("DROP TEMP VIEW t_local"), None);
    }

    #[tokio::test]
    async fn test_round2_stale_comment_d1_d2_and_if_not_exists_and_rename_col_comments() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine_a = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_a = Arc::new(CatalogState::new());
        let coord_a = CatalogCoordinator::new(store.clone(), engine_a.clone(), state_a.clone(), "pod-a".into());

        let engine_b = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_b = Arc::new(CatalogState::new());
        let coord_b = CatalogCoordinator::new(store.clone(), engine_b.clone(), state_b.clone(), "pod-b".into());

        // 1. Both Pod A and Pod B start with v_shared = D1 (SELECT 1 AS val)
        coord_a
            .execute_catalog_ddl("CREATE VIEW v_shared AS SELECT 1 AS val")
            .await
            .unwrap();
        coord_a
            .execute_catalog_ddl("COMMENT ON COLUMN v_shared.val IS '初始列注'")
            .await
            .unwrap();
        {
            let delta = store.load_all().await.unwrap();
            let conn_b = engine_b.open_dedicated_connection().unwrap();
            reconcile_records(&conn_b, &delta.records, &state_b);
        }

        // 2. Pod A replaces v_shared with D2 (SELECT 2 AS val), Pod B has NOT polled yet!
        coord_a
            .execute_catalog_ddl("CREATE OR REPLACE VIEW v_shared AS SELECT 2 AS val")
            .await
            .unwrap();

        // 3. Stale Pod B writes COMMENT ON VIEW v_shared -> MUST detect STALE_BASE_REV,
        //    refresh to D2, and apply comment on D2 (NEVER confirm D1 at latest rev)!
        coord_b
            .execute_catalog_ddl("COMMENT ON VIEW v_shared IS '新视图注释'")
            .await
            .unwrap();

        let conn_b = engine_b.open_dedicated_connection().unwrap();
        let val_b: i32 = conn_b
            .query_row("SELECT val FROM v_shared", [], |r| r.get(0))
            .unwrap();
        assert_eq!(val_b, 2, "Pod B must have D2 (val=2), NOT stale D1!");
        let snap_b = snapshot_local_views(&conn_b).unwrap();
        assert_eq!(
            snap_b.get("v_shared").unwrap().view_comment.as_deref(),
            Some("新视图注释")
        );

        // 4. Stale Pod B runs CREATE VIEW IF NOT EXISTS on a view already created by Pod A -> MUST keep Pod A's definition!
        coord_a
            .execute_catalog_ddl("CREATE VIEW v_ine AS SELECT 111 AS x")
            .await
            .unwrap();
        coord_b
            .execute_catalog_ddl("CREATE VIEW IF NOT EXISTS v_ine AS SELECT 999 AS x")
            .await
            .unwrap();
        let x_b: i32 = conn_b
            .query_row("SELECT x FROM v_ine", [], |r| r.get(0))
            .unwrap();
        assert_eq!(x_b, 111, "CREATE VIEW IF NOT EXISTS must preserve Pod A's authoritative view!");

        // 5. ALTER VIEW RENAME MUST preserve column comments in authoritative store and peer!
        coord_a
            .execute_catalog_ddl("COMMENT ON COLUMN v_ine.x IS '保留列注'")
            .await
            .unwrap();
        coord_a
            .execute_catalog_ddl("ALTER VIEW v_ine RENAME TO v_ine_renamed")
            .await
            .unwrap();
        let delta = store.load_all().await.unwrap();
        let renamed_rec = delta
            .records
            .iter()
            .find(|r| r.view_name == "v_ine_renamed" && !r.deleted)
            .expect("v_ine_renamed must exist in store");
        assert_eq!(
            renamed_rec.column_comments.get("x").map(|s| s.as_str()),
            Some("保留列注"),
            "ALTER VIEW RENAME must preserve column comments in CatalogStore!"
        );
    }

    #[tokio::test]
    async fn test_p1_01_and_p1_02_atomic_rename_and_plain_create_conflict() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine_a = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_a = Arc::new(CatalogState::new());
        let coord_a = CatalogCoordinator::new(store.clone(), engine_a.clone(), state_a.clone(), "pod-a".into());

        coord_a
            .execute_catalog_ddl("CREATE VIEW v_unique AS SELECT 1 AS id")
            .await
            .unwrap();

        let engine_b = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_b = Arc::new(CatalogState::new());
        let coord_b = CatalogCoordinator::new(store.clone(), engine_b.clone(), state_b.clone(), "pod-b".into());
        assert!(coord_b
            .execute_catalog_ddl("CREATE VIEW v_unique AS SELECT 2 AS id")
            .await
            .is_err());

        // Rename to an ALREADY existing target view MUST fail authoritatively (P1-02)
        coord_a
            .execute_catalog_ddl("CREATE VIEW v_target_taken AS SELECT 9 AS id")
            .await
            .unwrap();
        coord_b
            .execute_catalog_ddl("CREATE VIEW v_src_b AS SELECT 5 AS id")
            .await
            .unwrap();
        assert!(coord_b
            .execute_catalog_ddl("ALTER VIEW v_src_b RENAME TO v_target_taken")
            .await
            .is_err());

        coord_a
            .execute_catalog_ddl("ALTER VIEW v_unique RENAME TO v_renamed")
            .await
            .unwrap();

        let delta = store.load_all().await.unwrap();
        let active: Vec<&str> = delta
            .records
            .iter()
            .filter(|r| !r.deleted)
            .map(|r| r.view_name.as_str())
            .collect();
        assert!(active.contains(&"v_renamed"));
        assert!(!active.contains(&"v_unique"));
    }

    #[tokio::test]
    async fn test_same_sql_replace_clears_comments_and_multi_comment_batch_no_self_stale() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine_a = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_a = Arc::new(CatalogState::new());
        let coord_a = CatalogCoordinator::new(store.clone(), engine_a.clone(), state_a.clone(), "pod-a".into());

        let engine_b = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_b = Arc::new(CatalogState::new());
        let coord_b = CatalogCoordinator::new(store.clone(), engine_b.clone(), state_b.clone(), "pod-b".into());

        // 1. Create view + BOTH view comment & column comment (exact Suite A2 pattern!)
        coord_a
            .execute_catalog_ddl("CREATE OR REPLACE VIEW \"四川分司保单汇总\" AS SELECT 1 AS \"总保费汇总\", 2 AS \"件数\"")
            .await
            .unwrap();
        coord_a
            .execute_catalog_ddl(
                "COMMENT ON VIEW \"四川分司保单汇总\" IS '初始视图注'; \
                 COMMENT ON COLUMN \"四川分司保单汇总\".\"总保费汇总\" IS '初始列注1'; \
                 COMMENT ON COLUMN \"四川分司保单汇总\".\"件数\" IS '初始列注2';",
            )
            .await
            .unwrap();

        // Sync Pod B to same rev
        {
            let delta = store.load_all().await.unwrap();
            let conn_b = engine_b.open_dedicated_connection().unwrap();
            reconcile_records(&conn_b, &delta.records, &state_b);
        }

        // 2. Re-run CREATE OR REPLACE VIEW with IDENTICAL SQL -> clears view + column comments
        //    without triggering self-STALE_BASE_REV!
        coord_a
            .execute_catalog_ddl("CREATE OR REPLACE VIEW \"四川分司保单汇总\" AS SELECT 1 AS \"总保费汇总\", 2 AS \"件数\"")
            .await
            .unwrap();

        let delta = store.load_all().await.unwrap();
        let rec = delta
            .records
            .iter()
            .find(|r| r.view_name == "四川分司保单汇总" && !r.deleted)
            .unwrap();
        assert_eq!(rec.view_comment, None);
        assert!(rec.column_comments.is_empty());

        // 3. Stale Pod B runs multi-comment batch against outdated local rev -> detects STALE_BASE_REV,
        //    refreshes once, and commits BOTH view + column comments atomically!
        coord_b
            .execute_catalog_ddl(
                "COMMENT ON VIEW \"四川分司保单汇总\" IS '刷新后视图注'; \
                 COMMENT ON COLUMN \"四川分司保单汇总\".\"总保费汇总\" IS '刷新后列注';",
            )
            .await
            .unwrap();

        let delta2 = store.load_all().await.unwrap();
        let rec2 = delta2
            .records
            .iter()
            .find(|r| r.view_name == "四川分司保单汇总" && !r.deleted)
            .unwrap();
        assert_eq!(rec2.view_comment.as_deref(), Some("刷新后视图注"));
        assert_eq!(
            rec2.column_comments.get("总保费汇总").map(|s| s.as_str()),
            Some("刷新后列注")
        );

        // 4. Pod A changes view to D2 (no comments); stale Pod B (still holding D1 locally with no comments)
        //    executes CREATE OR REPLACE VIEW back to D1 -> MUST still commit D1 authoritatively!
        coord_a
            .execute_catalog_ddl("CREATE OR REPLACE VIEW v_idemp AS SELECT 1 AS x")
            .await
            .unwrap();
        {
            let delta = store.load_all().await.unwrap();
            let conn_b = engine_b.open_dedicated_connection().unwrap();
            reconcile_records(&conn_b, &delta.records, &state_b);
        }
        coord_a
            .execute_catalog_ddl("CREATE OR REPLACE VIEW v_idemp AS SELECT 2 AS x")
            .await
            .unwrap();
        coord_b
            .execute_catalog_ddl("CREATE OR REPLACE VIEW v_idemp AS SELECT 1 AS x")
            .await
            .unwrap();

        let delta3 = store.load_all().await.unwrap();
        let rec3 = delta3
            .records
            .iter()
            .find(|r| r.view_name == "v_idemp" && !r.deleted)
            .unwrap();
        assert!(
            rec3.view_sql.contains("SELECT 1"),
            "CREATE OR REPLACE VIEW matching stale local SQL must still overwrite remote D2, got: {}",
            rec3.view_sql
        );
    }
}

use std::collections::HashSet;
use std::sync::Arc;

use crate::catalog::reconciler::{extract_view_dependencies, snapshot_local_views};
use crate::catalog::{CatalogMutation, CatalogState, CatalogStore};
use crate::engine::Engine;
use crate::error::FlightSqlError;

/// Single authoritative entry point for all Catalog DDL (`CREATE/DROP/ALTER VIEW`,
/// `COMMENT ON VIEW`, `COMMENT ON COLUMN`) in multi-instance stateless mode.
///
/// Protocol: **Validate-in-TX (ROLLBACK) → Atomic Commit to CatalogStore → Apply Locally**.
/// - Invalid SQL or missing external source fails BEFORE touching CatalogStore.
/// - Multi-mutation DDLs (e.g. `ALTER VIEW old RENAME TO new`) commit in a single atomic TX (P1-01).
/// - Plain `CREATE VIEW` enforces `require_absent` under `FOR UPDATE` (P1-02).
/// - Successful commit applies locally immediately and confirms per-view revisions ONLY after
///   local execution succeeds (P0-04).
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

    pub async fn execute_catalog_ddl(&self, sql: &str) -> Result<i64, FlightSqlError> {
        let _ddl_guard = self.engine.ddl_mutex.lock().await;

        let plain_create_view = is_plain_create_view_without_replace(sql);

        // Phase 1: Validate inside a rolled-back DuckDB transaction & compute exact semantic diff
        let engine = self.engine.clone();
        let sql_owned = sql.to_string();
        let mutations = tokio::task::spawn_blocking(move || -> Result<Vec<CatalogMutation>, String> {
            let conn = engine.open_dedicated_connection()?;
            let before = snapshot_local_views(&conn)?;

            conn.execute_batch("BEGIN TRANSACTION")
                .map_err(|e| format!("BEGIN validation tx failed: {e}"))?;

            let exec_res = conn.execute_batch(&sql_owned);
            if let Err(e) = exec_res {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(format!("DDL validation failed: {e}"));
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

            // Detect created, replaced, or comment-updated views
            for (name, after_v) in &after {
                match before.get(name) {
                    None => {
                        let deps =
                            extract_view_dependencies(&conn, name, &after_v.view_sql, &known_views);
                        muts.push(CatalogMutation::UpsertView {
                            view_name: name.clone(),
                            view_sql: after_v.view_sql.clone(),
                            view_comment: after_v.view_comment.clone(),
                            depends_on: deps,
                            require_absent: plain_create_view,
                        });
                    }
                    Some(before_v) => {
                        if before_v.view_sql != after_v.view_sql {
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
                                depends_on: deps,
                                require_absent: false,
                            });
                        } else {
                            if before_v.view_comment != after_v.view_comment {
                                muts.push(CatalogMutation::UpdateViewComment {
                                    view_name: name.clone(),
                                    comment: after_v.view_comment.clone(),
                                });
                            }
                            // Detect added/updated column comments
                            for (col, ctext) in &after_v.column_comments {
                                if before_v.column_comments.get(col) != Some(ctext) {
                                    muts.push(CatalogMutation::UpsertColumnComment {
                                        view_name: name.clone(),
                                        column_name: col.clone(),
                                        comment: Some(ctext.clone()),
                                    });
                                }
                            }
                            // Detect removed column comments
                            for col in before_v.column_comments.keys() {
                                if !after_v.column_comments.contains_key(col) {
                                    muts.push(CatalogMutation::UpsertColumnComment {
                                        view_name: name.clone(),
                                        column_name: col.clone(),
                                        comment: None,
                                    });
                                }
                            }
                        }
                    }
                }
            }

            let _ = conn.execute_batch("ROLLBACK");

            // If `DROP VIEW [IF EXISTS] <name>` produced an empty local diff (e.g. the view was
            // quarantined as a broken poison-pill view and never existed in local `:memory:`),
            // still emit DeleteView so CatalogStore tombstones it and heals the quarantine across all pods.
            if muts.is_empty() {
                if let Some(dropped_name) = parse_drop_view_target(&sql_owned) {
                    muts.push(CatalogMutation::DeleteView {
                        view_name: dropped_name,
                    });
                }
            }

            Ok(muts)
        })
        .await
        .map_err(|e| FlightSqlError::Internal(format!("DDL validation task join error: {e}")))?
        .map_err(FlightSqlError::InvalidArgument)?;

        // Phase 2: Commit ALL mutations atomically in ONE database transaction (P1-01, P1-02, P1-07)
        let assigned = self
            .store
            .apply_mutations(&mutations, &self.instance_id)
            .await?;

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

            // Confirm per-view revisions ONLY after local apply succeeded (P0-04).
            // Do NOT blindly overwrite `last_applied_fingerprint` because peer pods may have
            // committed other views in between; let CatalogSyncer reconcile any gap cleanly.
            let mut max_rev = 0i64;
            for (vname, rev) in &assigned {
                self.state.confirm_applied(vname, *rev);
                if *rev > max_rev {
                    max_rev = *rev;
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

        Ok(0)
    }
}

/// Returns true iff the statement is plain `CREATE VIEW <name> ...` (without `OR REPLACE` and without `IF NOT EXISTS`).
fn is_plain_create_view_without_replace(sql: &str) -> bool {
    let toks = crate::engine::classify::leading_keywords(sql, 6);
    if toks.first().map(|s| s.as_str()) != Some("CREATE") {
        return false;
    }
    if toks.get(1).map(|s| s.as_str()) != Some("VIEW") {
        return false;
    }
    !(toks.get(2).map(|s| s.as_str()) == Some("IF")
        && toks.get(3).map(|s| s.as_str()) == Some("NOT")
        && toks.get(4).map(|s| s.as_str()) == Some("EXISTS"))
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
        // Line comment
        if bytes[i] == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment (nested)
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
        // Double-quoted identifier (preserves spaces, dots, Chinese, escaped `""`)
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
        // Single-character punctuation
        if matches!(bytes[i], b'.' | b';' | b',' | b'(' | b')') {
            out.push((bytes[i] as char).to_string());
            i += 1;
            continue;
        }
        // Unquoted identifier / keyword (supports UTF-8 non-ASCII unquoted names too)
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

/// Extract the exact view name from `DROP VIEW [IF EXISTS] [cat.][sch.]<name> [CASCADE|RESTRICT]`
/// without ever falling back to whitespace splitting (closes P1-21).
fn parse_drop_view_target(sql: &str) -> Option<String> {
    let tokens = tokenize_preserving_case(sql);
    let mut idx = 0usize;

    if !tokens.get(idx)?.eq_ignore_ascii_case("DROP") {
        return None;
    }
    idx += 1;

    // Never emit CatalogStore DeleteView for TEMP / TEMPORARY views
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

    // Consume strict `[ident .]* ident` sequence (reject ambiguity if trailing tokens aren't CASCADE/RESTRICT/;)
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

    // Remaining tokens may only be optional CASCADE/RESTRICT and optional `;`
    while let Some(tok) = tokens.get(idx) {
        if tok == ";" || tok.eq_ignore_ascii_case("CASCADE") || tok.eq_ignore_ascii_case("RESTRICT")
        {
            idx += 1;
        } else {
            return None;
        }
    }

    let raw = *parts.last()?;
    if raw.starts_with('"') && raw.ends_with('"') && raw.len() >= 2 {
        Some(raw[1..raw.len() - 1].replace("\"\"", "\""))
    } else {
        Some(raw.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::memory_store::MemoryCatalogStore;
    use crate::catalog::reconciler::reconcile_records;
    use crate::engine::EngineConfig;

    #[test]
    fn test_p1_21_parse_drop_view_target_comments_and_quotes() {
        // Trailing line comment MUST NOT confuse target name!
        assert_eq!(
            parse_drop_view_target("DROP VIEW IF EXISTS my_View -- trailing comment word\n"),
            Some("my_View".to_string())
        );
        // Trailing block comment
        assert_eq!(
            parse_drop_view_target("DROP VIEW IF EXISTS main.v_orders /* comment */ CASCADE;"),
            Some("v_orders".to_string())
        );
        // Quoted dot inside identifier
        assert_eq!(
            parse_drop_view_target("DROP VIEW IF EXISTS main.\"a.b\" -- c"),
            Some("a.b".to_string())
        );
        // Chinese identifier with escaped double quote
        assert_eq!(
            parse_drop_view_target("DROP VIEW \"保单\"\"视图\""),
            Some("保单\"视图".to_string())
        );
        // TEMP view returns None
        assert_eq!(parse_drop_view_target("DROP TEMP VIEW t_local"), None);
    }

    #[tokio::test]
    async fn test_p1_01_and_p1_02_atomic_rename_and_plain_create_conflict() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine_a = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_a = Arc::new(CatalogState::new());
        let coord_a = CatalogCoordinator::new(store.clone(), engine_a.clone(), state_a.clone(), "pod-a".into());

        // Plain CREATE VIEW on Pod A succeeds
        coord_a
            .execute_catalog_ddl("CREATE VIEW v_unique AS SELECT 1 AS id")
            .await
            .unwrap();

        // Stale Pod B (has not synced v_unique yet!) attempts plain CREATE VIEW v_unique -> MUST fail (P1-02)
        let engine_b = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_b = Arc::new(CatalogState::new());
        let coord_b = CatalogCoordinator::new(store.clone(), engine_b.clone(), state_b.clone(), "pod-b".into());
        assert!(coord_b
            .execute_catalog_ddl("CREATE VIEW v_unique AS SELECT 2 AS id")
            .await
            .is_err());

        // Atomic ALTER VIEW RENAME commits delete(old) + upsert(new) in one transaction (P1-01)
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
        assert_eq!(active, vec!["v_renamed"]);
    }

    #[tokio::test]
    async fn test_validate_commit_apply_and_replicate_to_peer() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine_a = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_a = Arc::new(CatalogState::new());
        let coord = CatalogCoordinator::new(store.clone(), engine_a.clone(), state_a.clone(), "pod-a".into());

        // Invalid DDL must fail validation and NOT pollute store
        assert!(coord.execute_catalog_ddl("CREATE VIEW bad AS SELECT * FROM no_such_table").await.is_err());
        let delta = store.load_all().await.unwrap();
        assert!(delta.records.is_empty());

        // Valid view + dependent Chinese view + view comment + column comment
        coord.execute_catalog_ddl("CREATE OR REPLACE VIEW ds_base AS SELECT 1 AS id, '四川' AS prov").await.unwrap();
        coord.execute_catalog_ddl("CREATE OR REPLACE VIEW \"保单视图\" AS SELECT id, prov FROM ds_base").await.unwrap();
        coord.execute_catalog_ddl("COMMENT ON VIEW \"保单视图\" IS '四川保单'").await.unwrap();
        coord.execute_catalog_ddl("COMMENT ON COLUMN \"保单视图\".\"prov\" IS '省份'").await.unwrap();

        // Replicate onto a completely fresh stateless :memory: peer pod B
        let engine_b = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_b = Arc::new(CatalogState::new());
        let delta = store.load_all().await.unwrap();
        assert_eq!(delta.records.len(), 2);

        let conn_b = engine_b.open_dedicated_connection().unwrap();
        let report = reconcile_records(&conn_b, &delta.records, &state_b);
        assert_eq!(report.applied_views, 2);
        assert_eq!(report.broken_views, 0);
        state_b.advance_revision(delta.head_rev);

        let prov: String = conn_b
            .query_row("SELECT prov FROM \"保单视图\"", [], |r| r.get(0))
            .unwrap();
        assert_eq!(prov, "四川");
    }
}

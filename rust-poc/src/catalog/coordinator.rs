use std::collections::HashSet;
use std::sync::Arc;

use crate::catalog::reconciler::{extract_view_dependencies, snapshot_local_views};
use crate::catalog::{CatalogState, CatalogStore};
use crate::engine::Engine;
use crate::error::FlightSqlError;

/// Exact semantic mutation discovered by validating a Catalog DDL statement
/// inside a rolled-back DuckDB transaction.
#[derive(Debug)]
enum CatalogMutation {
    UpsertView {
        view_name: String,
        view_sql: String,
        view_comment: Option<String>,
        depends_on: Vec<String>,
    },
    UpdateViewComment {
        view_name: String,
        comment: Option<String>,
    },
    UpsertColumnComment {
        view_name: String,
        column_name: String,
        comment: Option<String>,
    },
    DeleteView {
        view_name: String,
    },
}

/// Single authoritative entry point for all Catalog DDL (`CREATE/DROP/ALTER VIEW`,
/// `COMMENT ON VIEW`, `COMMENT ON COLUMN`) in multi-instance stateless mode.
///
/// Protocol: **Validate-in-TX (ROLLBACK) → Commit to CatalogStore → Apply Locally**.
/// - Invalid SQL or missing external source fails BEFORE touching CatalogStore.
/// - CatalogStore failure leaves local DuckDB untouched (rolled back).
/// - Successful commit applies locally immediately (0ms RYW on writer replica).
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

        // Phase 2: Commit exact mutations to shared CatalogStore (OceanBase / MySQL)
        let mut latest_rev = self.state.applied_revision();
        for m in &mutations {
            let rev = match m {
                CatalogMutation::UpsertView {
                    view_name,
                    view_sql,
                    view_comment,
                    depends_on,
                } => {
                    self.store
                        .upsert_view(
                            view_name,
                            view_sql,
                            view_comment.as_deref(),
                            depends_on,
                            &self.instance_id,
                        )
                        .await?
                }
                CatalogMutation::UpdateViewComment { view_name, comment } => {
                    self.store
                        .update_view_comment(view_name, comment.as_deref(), &self.instance_id)
                        .await?
                }
                CatalogMutation::UpsertColumnComment {
                    view_name,
                    column_name,
                    comment,
                } => {
                    self.store
                        .upsert_column_comment(
                            view_name,
                            column_name,
                            comment.as_deref(),
                            &self.instance_id,
                        )
                        .await?
                }
                CatalogMutation::DeleteView { view_name } => {
                    self.store.mark_deleted(view_name, &self.instance_id).await?
                }
            };
            if rev > latest_rev {
                latest_rev = rev;
            }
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

            // NOTE: Do NOT advance `self.state.applied_revision` to `latest_rev` here when
            // peer pods may have committed intermediate revisions between `applied_revision`
            // and `latest_rev`. Only advance when `latest_rev == prev + 1` (zero gap);
            // otherwise let CatalogSyncer pull all intermediate revisions gap-free.
            let _ = self.state.applied_revision.compare_exchange(
                latest_rev - 1,
                latest_rev,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            );
            for m in &mutations {
                match m {
                    CatalogMutation::UpsertView { view_name, .. }
                    | CatalogMutation::DeleteView { view_name } => {
                        self.state.broken_views.remove(view_name);
                    }
                    _ => {}
                }
            }
        }

        Ok(0)
    }
}

/// Extract the unqualified view name from `DROP VIEW [IF EXISTS] [cat.][sch.]<name>`.
fn parse_drop_view_target(sql: &str) -> Option<String> {
    let tokens = crate::engine::classify::leading_keywords(sql, 8);
    if tokens.first().map(|s| s.as_str()) != Some("DROP") {
        return None;
    }
    let mut idx = 1usize;
    if matches!(tokens.get(idx).map(|s| s.as_str()), Some("TEMP" | "TEMPORARY")) {
        return None;
    }
    if tokens.get(idx).map(|s| s.as_str()) != Some("VIEW") {
        return None;
    }
    idx += 1;
    if tokens.get(idx).map(|s| s.as_str()) == Some("IF")
        && tokens.get(idx + 1).map(|s| s.as_str()) == Some("EXISTS")
    {
        idx += 2;
    }
    // Consume optional dot-separated qualifiers (catalog.schema.view_name) and keep the final identifier
    let mut last_ident: Option<&str> = None;
    while let Some(tok) = tokens.get(idx).map(|s| s.as_str()) {
        if tok == "." {
            idx += 1;
            continue;
        }
        if tok.eq_ignore_ascii_case("CASCADE") || tok.eq_ignore_ascii_case("RESTRICT") || tok == ";" {
            break;
        }
        last_ident = Some(tok);
        idx += 1;
    }
    let raw = last_ident?;
    if raw.starts_with('"') && raw.ends_with('"') && raw.len() >= 2 {
        Some(raw[1..raw.len() - 1].replace("\"\"", "\""))
    } else {
        // leading_keywords uppercases unquoted tokens; extract original-case unquoted ident from SQL
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let last_word = trimmed
            .split_whitespace()
            .rev()
            .find(|w| !w.eq_ignore_ascii_case("CASCADE") && !w.eq_ignore_ascii_case("RESTRICT"))?;
        let unqual = last_word.rsplit('.').next().unwrap_or(last_word);
        Some(unqual.trim_matches('"').to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::memory_store::MemoryCatalogStore;
    use crate::catalog::reconciler::reconcile_records;
    use crate::engine::EngineConfig;

    #[tokio::test]
    async fn test_validate_commit_apply_and_replicate_to_peer() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine_a = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_a = Arc::new(CatalogState::new());
        let coord = CatalogCoordinator::new(store.clone(), engine_a.clone(), state_a.clone(), "pod-a".into());

        // Invalid DDL must fail validation and NOT pollute store
        assert!(coord.execute_catalog_ddl("CREATE VIEW bad AS SELECT * FROM no_such_table").await.is_err());
        let (_, all) = store.load_all().await.unwrap();
        assert!(all.is_empty());

        // Valid view + dependent Chinese view + view comment + column comment
        coord.execute_catalog_ddl("CREATE OR REPLACE VIEW ds_base AS SELECT 1 AS id, '四川' AS prov").await.unwrap();
        coord.execute_catalog_ddl("CREATE OR REPLACE VIEW \"保单视图\" AS SELECT id, prov FROM ds_base").await.unwrap();
        coord.execute_catalog_ddl("COMMENT ON VIEW \"保单视图\" IS '四川保单'").await.unwrap();
        coord.execute_catalog_ddl("COMMENT ON COLUMN \"保单视图\".\"prov\" IS '省份'").await.unwrap();

        // Replicate onto a completely fresh stateless :memory: peer pod B
        let engine_b = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_b = Arc::new(CatalogState::new());
        let (rev, records) = store.load_all().await.unwrap();
        assert_eq!(records.len(), 2);

        let conn_b = engine_b.open_dedicated_connection().unwrap();
        let report = reconcile_records(&conn_b, &records, &state_b);
        assert_eq!(report.applied_views, 2);
        assert_eq!(report.broken_views, 0);
        state_b.advance_revision(rev);

        let prov: String = conn_b
            .query_row("SELECT prov FROM \"保单视图\"", [], |r| r.get(0))
            .unwrap();
        assert_eq!(prov, "四川");
    }
}

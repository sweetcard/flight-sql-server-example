mod managed;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::catalog::reconciler::{
    extract_view_dependencies, reconcile_records, snapshot_local_views,
};
use crate::catalog::{canonical_view_key, CatalogMutation, CatalogState, CatalogStore, UpsertMode};
use crate::engine::Engine;
use crate::error::FlightSqlError;

/// Maximum concurrent queued + active Catalog DDL operations per replica (FA-P1-06).
const MAX_PENDING_CATALOG_DDL: usize = 64;

struct DdlCallerCancelGuard {
    token: CancellationToken,
    armed: bool,
}

impl DdlCallerCancelGuard {
    fn new(token: CancellationToken) -> Self {
        Self { token, armed: true }
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for DdlCallerCancelGuard {
    fn drop(&mut self) {
        if self.armed {
            self.token.cancel();
        }
    }
}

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
    ddl_queue: Arc<Semaphore>,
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
            ddl_queue: Arc::new(Semaphore::new(MAX_PENDING_CATALOG_DDL)),
        }
    }

    #[allow(dead_code)]
    pub fn with_max_pending_ddl(mut self, max_pending: usize) -> Self {
        self.ddl_queue = Arc::new(Semaphore::new(max_pending.max(1)));
        self
    }

    /// Execute a Catalog DDL without an external deadline (used in tests).
    #[cfg(test)]
    pub async fn execute_catalog_ddl(&self, sql: &str) -> Result<i64, FlightSqlError> {
        self.execute_catalog_ddl_with_deadline(sql, None, true).await
    }

    /// Execute a Catalog DDL with bounded queue depth, pre-commit deadline/cancellation checks,
    /// and a cancel-safe detached commit boundary (closes R3-P0-01 AND FA-P1-06).
    /// - `allow_comment_batch` must ONLY be `true` for unparameterized `DoPutStatementUpdate`
    ///   (FA-P1-09 entry boundary invariant).
    /// - If the caller times out or disconnects BEFORE Phase 2 (`store.apply_mutations`), the
    ///   queued/validating DDL aborts cleanly and NEVER commits to CatalogStore.
    /// - Once Phase 2 begins, the detached task retains `ddl_mutex` through Phase 2 + Phase 3
    ///   local apply + `confirm_applied`, logging `op_id` and final outcome.
    pub async fn execute_catalog_ddl_with_deadline(
        &self,
        sql: &str,
        deadline: Option<Instant>,
        allow_comment_batch: bool,
    ) -> Result<i64, FlightSqlError> {
        if let Some(dl) = deadline {
            if Instant::now() >= dl {
                return Err(FlightSqlError::DeadlineExceeded(
                    "Catalog DDL deadline expired before enqueueing".to_string(),
                ));
            }
        }
        let queue_permit = self.ddl_queue.clone().try_acquire_owned().map_err(|_| {
            FlightSqlError::ResourceExhausted(format!(
                "Catalog DDL queue limit ({MAX_PENDING_CATALOG_DDL}) reached; please retry"
            ))
        })?;

        let store = self.store.clone();
        let engine = self.engine.clone();
        let state = self.state.clone();
        let instance_id = self.instance_id.clone();
        let sql_owned = sql.to_string();
        let op_id = uuid::Uuid::new_v4().to_string();
        let cancel_tok = CancellationToken::new();
        let mut cancel_guard = DdlCallerCancelGuard::new(cancel_tok.clone());

        let task_cancel = cancel_tok.clone();
        let handle = tokio::spawn(async move {
            let _queue_permit = queue_permit;
            // Acquire `ddl_mutex` bounded by BOTH caller cancellation AND absolute deadline (FA-P1-06)
            let _ddl_guard = match deadline {
                Some(dl) => {
                    let rem = dl.saturating_duration_since(Instant::now());
                    if rem.is_zero() || task_cancel.is_cancelled() {
                        tracing::info!(op_id = %op_id, "Catalog DDL aborted in queue before acquiring ddl_mutex");
                        return Err(FlightSqlError::DeadlineExceeded(
                            "Catalog DDL timed out or cancelled while waiting in queue".to_string(),
                        ));
                    }
                    tokio::select! {
                        biased;
                        _ = task_cancel.cancelled() => {
                            tracing::info!(op_id = %op_id, "Catalog DDL cancelled by caller while waiting for ddl_mutex");
                            return Err(FlightSqlError::DeadlineExceeded(
                                "Catalog DDL cancelled before acquiring ddl_mutex".to_string(),
                            ));
                        }
                        res = tokio::time::timeout(rem, engine.ddl_mutex.clone().lock_owned()) => {
                            match res {
                                Ok(guard) => guard,
                                Err(_) => {
                                    tracing::info!(op_id = %op_id, "Catalog DDL deadline expired while waiting for ddl_mutex");
                                    return Err(FlightSqlError::DeadlineExceeded(
                                        "Catalog DDL deadline expired while waiting for ddl_mutex".to_string(),
                                    ));
                                }
                            }
                        }
                    }
                }
                None => {
                    tokio::select! {
                        biased;
                        _ = task_cancel.cancelled() => {
                            tracing::info!(op_id = %op_id, "Catalog DDL cancelled by caller while waiting for ddl_mutex");
                            return Err(FlightSqlError::DeadlineExceeded(
                                "Catalog DDL cancelled before acquiring ddl_mutex".to_string(),
                            ));
                        }
                        guard = engine.ddl_mutex.clone().lock_owned() => guard,
                    }
                }
            };

            execute_catalog_ddl_locked(
                store,
                engine,
                state,
                instance_id,
                sql_owned,
                op_id,
                deadline,
                task_cancel,
                allow_comment_batch,
            )
            .await
        });

        let res = match deadline {
            Some(dl) => {
                let rem = dl.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return Err(FlightSqlError::DeadlineExceeded(
                        "Catalog DDL exceeded execution timeout".to_string(),
                    ));
                }
                match tokio::time::timeout(rem, handle).await {
                    Ok(joined) => joined
                        .map_err(|e| FlightSqlError::Internal(format!("Catalog DDL task panicked: {e}")))?,
                    Err(_) => {
                        // Drop `cancel_guard` -> cancels `cancel_tok` if Phase 2 hasn't started yet!
                        return Err(FlightSqlError::DeadlineExceeded(
                            "Catalog DDL exceeded execution timeout".to_string(),
                        ));
                    }
                }
            }
            None => handle
                .await
                .map_err(|e| FlightSqlError::Internal(format!("Catalog DDL task panicked: {e}")))?,
        };
        cancel_guard.disarm();
        res
    }
}

/// Pull & reconcile latest catalog delta inline while caller ALREADY holds `ddl_mutex`
/// (deadlock-free refresh for stale base-revision retry & `CreateIfNotExists` no-op sync).
/// Fails closed if `report.failed_drops > 0` (closes P0-04).
async fn refresh_local_under_ddl_lock(
    store: &Arc<dyn CatalogStore>,
    engine: &Arc<Engine>,
    state: &Arc<CatalogState>,
) -> Result<(), FlightSqlError> {
    // Omit quarantined revs on explicit conflict/no-op refresh so broken views also self-heal.
    let effective_revs = state.snapshot_effective_revs(false);
    let delta = store.load_delta(&effective_revs, None).await?;
    if !delta.records.is_empty() {
        let engine_c = engine.clone();
        let state_c = state.clone();
        let records = delta.records;
        let report = tokio::task::spawn_blocking(move || -> Result<_, String> {
            let conn = engine_c.open_dedicated_connection()?;
            Ok(reconcile_records(&conn, &records, &state_c))
        })
        .await
        .map_err(|e| FlightSqlError::Internal(format!("Inline refresh join error: {e}")))?
        .map_err(FlightSqlError::Internal)?;
        if report.failed_drops > 0 || state.has_unresolved_drop_failures() {
            state.set_applied_fingerprint(None);
            return Err(FlightSqlError::Internal(format!(
                "Inline catalog refresh had {} failed/unresolved local DROP VIEW operation(s)",
                report.failed_drops.max(state.unresolved_drop_failures.len())
            )));
        }
        state.set_applied_fingerprint(Some(delta.fingerprint));
        state.advance_revision(delta.head_rev);
    } else if state.has_unresolved_drop_failures() {
        state.set_applied_fingerprint(None);
        return Err(FlightSqlError::Internal(
            "Inline catalog refresh still has unresolved local DROP VIEW failure(s)".to_string(),
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_arguments)]
async fn execute_catalog_ddl_locked(
    store: Arc<dyn CatalogStore>,
    engine: Arc<Engine>,
    state: Arc<CatalogState>,
    instance_id: String,
    sql: String,
    op_id: String,
    deadline: Option<Instant>,
    cancel_tok: CancellationToken,
    allow_comment_batch: bool,
) -> Result<i64, FlightSqlError> {
    let check_precommit_abort = |stage: &str| -> Result<(), FlightSqlError> {
        if cancel_tok.is_cancelled() {
            tracing::info!(op_id = %op_id, stage, "Catalog DDL aborted due to caller cancellation before commit");
            return Err(FlightSqlError::DeadlineExceeded(format!(
                "Catalog DDL cancelled before {stage}"
            )));
        }
        if let Some(dl) = deadline {
            if Instant::now() >= dl {
                tracing::info!(op_id = %op_id, stage, "Catalog DDL aborted due to deadline before commit");
                return Err(FlightSqlError::DeadlineExceeded(format!(
                    "Catalog DDL deadline expired before {stage}"
                )));
            }
        }
        Ok(())
    };

    let upsert_mode = detect_upsert_mode(&sql);
    let is_create_or_replace = is_create_or_replace_view(&sql);
    let is_alter_rename = is_alter_view_rename(&sql);

    const MAX_STALE_ATTEMPTS: u8 = 32;
    let mut ine_refreshed = false;

    for attempt in 0..MAX_STALE_ATTEMPTS {
        check_precommit_abort("validation")?;

        // Snapshot locally confirmed per-view revisions keyed by canonical ASCII key (FA-P1-10)
        let local_revs: HashMap<String, i64> = state
            .applied_view_revs
            .iter()
            .map(|e| (canonical_view_key(e.key()), *e.value()))
            .collect();

        // Phase 1: Validate inside a rolled-back DuckDB transaction & compute exact semantic diff
        let engine_c = engine.clone();
        let sql_owned = sql.clone();
        let mutations = tokio::task::spawn_blocking(move || -> Result<Vec<CatalogMutation>, String> {
            // FA-P1-01 + FA-P1-09: Native parse & transaction-control check via DuckDB PEG
            // parser BEFORE precheck & transaction validation.
            // Multi-statement Catalog DDL is allowed ONLY for homogeneous `COMMENT ON` batches
            // (DataEase / Suite A2 pattern); mixed or multi CREATE/DROP/ALTER DDL is rejected.
            let sub_stmts = {
                let raw_chk = engine_c.open_raw_connection()?;
                let native_cnt = crate::engine::readonly_exec::reject_native_transaction_control(
                    &raw_chk,
                    &sql_owned,
                    true,
                )?;
                let subs = crate::engine::classify::split_sql_statements(&sql_owned);
                if subs.is_empty() || subs.len() != native_cnt {
                    return Err("Catalog DDL statement count mismatch".to_string());
                }
                if subs.len() > 1 {
                    if !allow_comment_batch {
                        return Err(
                            "Multi-statement COMMENT ON catalog batches are only allowed via unparameterized StatementUpdate"
                                .to_string(),
                        );
                    }
                    for sub in &subs {
                        let kw = crate::engine::classify::leading_keywords(sub, 3);
                        if !(kw.first().map(|s| s.as_str()) == Some("COMMENT")
                            && kw.get(1).map(|s| s.as_str()) == Some("ON")
                            && matches!(kw.get(2).map(|s| s.as_str()), Some("VIEW" | "COLUMN")))
                        {
                            return Err(
                                "Multi-statement catalog DDL is only supported for homogeneous COMMENT ON VIEW/COLUMN batches; submit CREATE/DROP/ALTER VIEW one statement at a time"
                                    .to_string(),
                            );
                        }
                    }
                }
                subs
            };

            let conn = engine_c.open_dedicated_connection()?;
            let current_db: String = conn
                .query_row("SELECT current_database()", [], |r| r.get(0))
                .map_err(|e| format!("Query current_database failed: {e}"))?;

            // FA-P1-09: Reject foreign-catalog, non-main, trailing-space, or malformed targets on EVERY sub-statement BEFORE validation!
            for sub in &sub_stmts {
                validate_catalog_ddl_target_precheck(sub, &current_db)?;
            }

            let before = snapshot_local_views(&conn)?;
            let before_non_main = snapshot_non_main_views(&conn)?;

            conn.execute_batch("BEGIN TRANSACTION")
                .map_err(|e| format!("BEGIN validation tx failed: {e}"))?;

            let exec_res = conn.execute_batch(&sql_owned);
            if let Err(e) = exec_res {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(format!("DDL validation failed: {e}"));
            }

            // P1-05 / FA-P1-09: Enforce single-catalog, single-schema 'main' contract across ALL attached catalogs!
            let after_non_main = match snapshot_non_main_views(&conn) {
                Ok(s) => s,
                Err(e) => {
                    let _ = conn.execute_batch("ROLLBACK");
                    return Err(e);
                }
            };
            if after_non_main != before_non_main {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(
                    "DDL targeting foreign catalogs or non-'main' schemas is not supported in stateless multi-instance mode"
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
            let before_by_ckey: HashMap<String, (&String, &crate::catalog::reconciler::LocalViewSnapshot)> =
                before
                    .iter()
                    .map(|(k, v)| (canonical_view_key(k), (k, v)))
                    .collect();
            let after_by_ckey: HashMap<String, (&String, &crate::catalog::reconciler::LocalViewSnapshot)> =
                after
                    .iter()
                    .map(|(k, v)| (canonical_view_key(k), (k, v)))
                    .collect();
            let mut muts = Vec::new();

            // FA-P1-10: Match `before` and `after` by canonical ASCII key so a case-variant
            // `CREATE OR REPLACE VIEW falivecase` replacing `FaLiveCase` emits a single UpsertView
            // rather than a spurious DeleteView + UpsertView pair!
            let dropped: Vec<String> = before_by_ckey
                .iter()
                .filter(|(ck, _)| !after_by_ckey.contains_key(*ck))
                .map(|(_, (name, _))| (*name).clone())
                .collect();
            let created: Vec<String> = after_by_ckey
                .iter()
                .filter(|(ck, _)| !before_by_ckey.contains_key(*ck))
                .map(|(_, (name, _))| (*name).clone())
                .collect();

            // P0-04 / P1-02 / FA-P1-10: Emit atomic authoritative `RenameView` with mandatory `expected_base_rev`
            // (including case-only renames where `old_name != new_name` share the same canonical key!).
            let case_only_rename: Option<(String, String)> = if is_alter_rename
                && dropped.is_empty()
                && created.is_empty()
            {
                before_by_ckey.iter().find_map(|(ck, (old_n, _))| {
                    after_by_ckey.get(ck).and_then(|(new_n, _)| {
                        if old_n != new_n {
                            Some(((*old_n).clone(), (*new_n).clone()))
                        } else {
                            None
                        }
                    })
                })
            } else {
                None
            };

            if is_alter_rename && dropped.len() == 1 && created.len() == 1 {
                let old_name = dropped[0].clone();
                let new_name = created[0].clone();
                let after_v = after
                    .get(&new_name)
                    .ok_or_else(|| format!("Renamed view '{new_name}' missing from post-DDL snapshot"))?;
                let deps = extract_view_dependencies(
                    &conn,
                    &new_name,
                    &after_v.view_sql,
                    &known_views,
                );
                let base_rev = Some(
                    local_revs
                        .get(&canonical_view_key(&old_name))
                        .copied()
                        .unwrap_or(0),
                );
                muts.push(CatalogMutation::RenameView {
                    old_name,
                    new_name,
                    new_view_sql: after_v.view_sql.clone(),
                    depends_on: deps,
                    expected_base_rev: base_rev,
                });
            } else if let Some((old_name, new_name)) = case_only_rename {
                let after_v = after
                    .get(&new_name)
                    .ok_or_else(|| format!("Renamed view '{new_name}' missing from post-DDL snapshot"))?;
                let deps = extract_view_dependencies(
                    &conn,
                    &new_name,
                    &after_v.view_sql,
                    &known_views,
                );
                let base_rev = Some(
                    local_revs
                        .get(&canonical_view_key(&old_name))
                        .copied()
                        .unwrap_or(0),
                );
                muts.push(CatalogMutation::RenameView {
                    old_name,
                    new_name,
                    new_view_sql: after_v.view_sql.clone(),
                    depends_on: deps,
                    expected_base_rev: base_rev,
                });
            } else {
                // Detect dropped views
                for name in dropped {
                    muts.push(CatalogMutation::DeleteView { view_name: name });
                }

                // Detect created, replaced, or comment-updated views (matched by canonical ASCII key)
                for (name, after_v) in &after {
                    match before_by_ckey.get(&canonical_view_key(name)).map(|(_, v)| *v) {
                        None => {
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
                        }
                        Some(before_v) => {
                            // P0-04 / P1-02: ALWAYS pass `Some(...)` (default 0 if locally unconfirmed/quarantined)
                            // so CatalogStore NEVER skips authoritative base-revision verification!
                            let base_rev = Some(
                                local_revs
                                    .get(&canonical_view_key(name))
                                    .copied()
                                    .unwrap_or(0),
                            );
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
            }

            // FA-P1-09: For pure `COMMENT ON VIEW/COLUMN` statement(s) (single OR homogeneous batch),
            // ALWAYS generate explicit deduplicated final intents for EVERY targeted view/column from
            // `after` with per-view `expected_base_rev` — even when some targets matched stale local
            // cache while other targets in the same batch differed!
            let all_comment_stmts = sub_stmts.iter().all(|sub| {
                let kw = crate::engine::classify::leading_keywords(sub, 3);
                kw.first().map(|s| s.as_str()) == Some("COMMENT")
                    && kw.get(1).map(|s| s.as_str()) == Some("ON")
                    && matches!(kw.get(2).map(|s| s.as_str()), Some("VIEW" | "COLUMN"))
            });
            if all_comment_stmts {
                muts.clear();
                // FA-P1-09: Fail closed if ANY target in the single or batch `COMMENT ON` statement
                // fails to parse OR refers to a non-managed object (e.g., an init-SQL physical table
                // in `main`) OR an unresolvable column — NEVER silently skip a sub-statement while
                // replaying the whole SQL string on the writer pod!
                let mut seen_idx: HashMap<(String, Option<String>), usize> = HashMap::new();
                for sub in &sub_stmts {
                    if let Some(target_name) = parse_comment_on_view_target(sub, &current_db) {
                        let matched = after.get_key_value(&target_name).or_else(|| {
                            after
                                .iter()
                                .find(|(k, _)| k.eq_ignore_ascii_case(&target_name))
                        });
                        let Some((actual_name, after_v)) = matched else {
                            let _ = conn.execute_batch("ROLLBACK");
                            return Err(format!(
                                "COMMENT ON VIEW target '{target_name}' is not a managed view in '{current_db}.main'"
                            ));
                        };
                        let ckey = canonical_view_key(actual_name);
                        let m = CatalogMutation::UpdateViewComment {
                            view_name: actual_name.clone(),
                            comment: after_v.view_comment.clone(),
                            expected_base_rev: Some(
                                local_revs.get(&ckey).copied().unwrap_or(0),
                            ),
                        };
                        let dedup_key = (ckey, None);
                        if let Some(&pos) = seen_idx.get(&dedup_key) {
                            muts[pos] = m;
                        } else {
                            seen_idx.insert(dedup_key, muts.len());
                            muts.push(m);
                        }
                    } else if let Some((target_view, target_col)) =
                        parse_comment_on_column_target(sub, &current_db)
                    {
                        let matched = after.get_key_value(&target_view).or_else(|| {
                            after
                                .iter()
                                .find(|(k, _)| k.eq_ignore_ascii_case(&target_view))
                        });
                        let Some((actual_name, after_v)) = matched else {
                            let _ = conn.execute_batch("ROLLBACK");
                            return Err(format!(
                                "COMMENT ON COLUMN target '{target_view}.{target_col}' does not refer to a managed view in '{current_db}.main'"
                            ));
                        };
                        let ckey = canonical_view_key(actual_name);
                        let (actual_col, col_comment) = match after_v
                            .column_comments
                            .iter()
                            .find(|(c, _)| c.eq_ignore_ascii_case(&target_col))
                        {
                            Some((c, v)) => (c.clone(), Some(v.clone())),
                            None => {
                                let Some(resolved) =
                                    resolve_live_view_column_name(&conn, actual_name, &target_col)
                                else {
                                    let _ = conn.execute_batch("ROLLBACK");
                                    return Err(format!(
                                        "COMMENT ON COLUMN target '{actual_name}.{target_col}' could not be resolved on managed view '{actual_name}'"
                                    ));
                                };
                                (resolved, None)
                            }
                        };
                        let col_ckey = canonical_view_key(&actual_col);
                        let m = CatalogMutation::UpsertColumnComment {
                            view_name: actual_name.clone(),
                            column_name: actual_col,
                            comment: col_comment,
                            expected_base_rev: Some(
                                local_revs.get(&ckey).copied().unwrap_or(0),
                            ),
                        };
                        let dedup_key = (ckey, Some(col_ckey));
                        if let Some(&pos) = seen_idx.get(&dedup_key) {
                            muts[pos] = m;
                        } else {
                            seen_idx.insert(dedup_key, muts.len());
                            muts.push(m);
                        }
                    } else {
                        let _ = conn.execute_batch("ROLLBACK");
                        return Err(
                            "COMMENT ON target must reference a managed view or view column in current catalog 'main' schema"
                                .to_string(),
                        );
                    }
                }
            }

            // Empty-diff fallbacks for DROP VIEW / CREATE OR REPLACE VIEW in managed current_db.'main'
            if muts.is_empty() && !all_comment_stmts {
                match parse_drop_view_target_checked(&sql_owned, &current_db) {
                    DropParseResult::ManagedMain(dropped_name) => {
                        muts.push(CatalogMutation::DeleteView {
                            view_name: dropped_name,
                        });
                    }
                    DropParseResult::RejectedForeign(msg) => {
                        let _ = conn.execute_batch("ROLLBACK");
                        return Err(msg);
                    }
                    DropParseResult::NotDropView => {
                        if is_create_or_replace {
                            if let Some(target_name) =
                                parse_create_or_replace_view_target(&sql_owned, &current_db)
                            {
                                let matched = after.get_key_value(&target_name).or_else(|| {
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
                }
            }

            let _ = conn.execute_batch("ROLLBACK");

            // FA-P1-09: Only explicit managed `CREATE VIEW IF NOT EXISTS` or `DROP VIEW IF EXISTS`
            // may return an empty mutation set (no-op); reject any other empty-diff DDL so foreign-catalog
            // or unresolvable statements can NEVER return a false Ok(0)!
            if muts.is_empty() && upsert_mode != UpsertMode::CreateIfNotExists {
                return Err(
                    "Catalog DDL produced no managed main-schema catalog mutation (foreign catalog, non-view target, or unsupported syntax)"
                        .to_string(),
                );
            }

            Ok(muts)
        })
        .await
        .map_err(|e| FlightSqlError::Internal(format!("DDL validation task join error: {e}")))?
        .map_err(FlightSqlError::InvalidArgument)?;

        // P0-04 / P1-02: If `CREATE VIEW IF NOT EXISTS` produced empty diff on a potentially stale pod
        // (view exists locally, but another pod may have already dropped it in CatalogStore!),
        // refresh local DuckDB ONCE and re-validate before treating it as a no-op!
        if mutations.is_empty() && upsert_mode == UpsertMode::CreateIfNotExists && !ine_refreshed {
            check_precommit_abort("ine_refresh")?;
            ine_refreshed = true;
            refresh_local_under_ddl_lock(&store, &engine, &state).await?;
            continue;
        }

        // FA-P1-06: Final pre-commit check — if caller timed out or cancelled before authoritative DB commit,
        // abort cleanly WITHOUT writing to CatalogStore!
        check_precommit_abort("store_commit")?;

        // Phase 2 (point of no return): Commit ALL mutations atomically in ONE database transaction
        tracing::debug!(op_id = %op_id, attempt, mutations = mutations.len(), "Catalog DDL entering authoritative commit");
        let assigned = match store.apply_mutations(&mutations, &instance_id).await {
            Ok(a) => a,
            Err(e)
                if attempt + 1 < MAX_STALE_ATTEMPTS
                    && e.to_string().contains("STALE_BASE_REV") =>
            {
                check_precommit_abort("stale_retry_refresh")?;
                let jitter = 2 + u64::from(uuid::Uuid::new_v4().as_bytes()[0] % 14);
                tokio::time::sleep(std::time::Duration::from_millis(jitter)).await;
                tracing::debug!(
                    op_id = %op_id,
                    attempt = attempt + 1,
                    error = %crate::config::sanitize_error_message(&e.to_string()),
                    "Stale base revision detected during catalog DDL; refreshing local catalog and retrying"
                );
                refresh_local_under_ddl_lock(&store, &engine, &state).await?;
                continue;
            }
            Err(e) => {
                tracing::warn!(
                    op_id = %op_id,
                    error = %crate::config::sanitize_error_message(&e.to_string()),
                    "Catalog DDL commit failed"
                );
                return Err(e);
            }
        };

        // If `CreateIfNotExists` observed an already-existing authoritative view (applied == false),
        // do NOT apply stale local SQL — refresh local DuckDB from the authoritative catalog instead!
        if assigned.iter().any(|r| !r.applied) {
            refresh_local_under_ddl_lock(&store, &engine, &state).await?;
            return Ok(0);
        }

        // Phase 3: Apply locally (writer gets 0ms read-your-writes) while STILL holding `_ddl_guard`
        if !mutations.is_empty() {
            let engine_c = engine.clone();
            let sql_apply = sql.clone();
            let applied_mutations = mutations.clone();
            tokio::task::spawn_blocking(move || -> Result<(), String> {
                let conn = engine_c.open_dedicated_connection()?;
                conn.execute_batch(&sql_apply)
                    .map_err(|e| format!("Local DDL apply failed after store commit: {e}"))?;
                for mutation in &applied_mutations {
                    match mutation {
                        CatalogMutation::DeleteView { view_name } => engine_c.managed_views.revoke(view_name),
                        CatalogMutation::RenameView { old_name, new_name, .. } => {
                            engine_c.managed_views.revoke(old_name);
                            engine_c.managed_views.refresh(&conn, new_name)?;
                        }
                        CatalogMutation::UpsertView { view_name, .. } => engine_c.managed_views.refresh(&conn, view_name)?,
                        _ => {}
                    }
                }
                Ok(())
            })
            .await
            .map_err(|e| FlightSqlError::Internal(format!("DDL apply join error: {e}")))?
            .map_err(FlightSqlError::Internal)?;

            let mut max_rev = 0i64;
            for res in &assigned {
                if res.applied {
                    let k = canonical_view_key(&res.view_name);
                    let previous = state.applied_view_meta.remove(&k);
                    if let Some(id) = engine.managed_views.advance_identity(&k, res.revision) {
                        let digest: String = id.hash.iter().map(|b| format!("{b:02x}")).collect();
                        let publish_gen = previous
                            .filter(|(_, m)| {
                                m.definition_digest == digest
                                    && m.manifest_digest == id.manifest_digest
                            })
                            .map_or(0, |(_, m)| m.publish_gen);
                        state.applied_view_meta.insert(
                            k,
                            super::AppliedViewMeta {
                                revision: res.revision,
                                publish_gen,
                                definition_digest: digest,
                                manifest_digest: id.manifest_digest,
                            },
                        );
                    }
                    state.confirm_applied(&res.view_name, res.revision);
                    if res.revision > max_rev {
                        max_rev = res.revision;
                    }
                }
            }
            if max_rev > 0 {
                let _ = state.applied_revision.compare_exchange(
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

fn snapshot_non_main_views(
    conn: &duckdb::Connection,
) -> Result<
    (
        Vec<(String, String, String, String, Option<String>)>,
        Vec<(String, String, String, String, String)>,
    ),
    String,
> {
    // FA-P1-09: Cover ALL foreign catalogs (`database_name <> current_database()`) AND non-main schemas!
    let mut stmt = conn
        .prepare(
            "SELECT database_name, schema_name, view_name, COALESCE(sql, ''), comment \
             FROM duckdb_views() \
             WHERE internal = false AND (database_name <> current_database() OR schema_name <> 'main') \
             ORDER BY database_name, schema_name, view_name",
        )
        .map_err(|e| format!("Prepare non-main/foreign views snapshot failed: {e}"))?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<String>>(4)?,
            ))
        })
        .map_err(|e| format!("Query non-main/foreign views snapshot failed: {e}"))?;
    let mut views = Vec::new();
    for r in rows {
        views.push(r.map_err(|e| format!("Read non-main/foreign view row failed: {e}"))?);
    }

    let mut cstmt = conn
        .prepare(
            "SELECT database_name, schema_name, table_name, column_name, comment \
             FROM duckdb_columns() \
             WHERE internal = false \
               AND (database_name <> current_database() OR schema_name <> 'main') \
               AND comment IS NOT NULL \
             ORDER BY database_name, schema_name, table_name, column_name",
        )
        .map_err(|e| format!("Prepare non-main/foreign col comments snapshot failed: {e}"))?;
    let crows = cstmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })
        .map_err(|e| format!("Query non-main/foreign col comments snapshot failed: {e}"))?;
    let mut col_comments = Vec::new();
    for r in crows {
        col_comments.push(r.map_err(|e| format!("Read non-main/foreign col comment row failed: {e}"))?);
    }
    Ok((views, col_comments))
}

/// Strict pre-validation target check (FA-P1-09): parses the target object of every Catalog DDL
/// (`CREATE VIEW`, `DROP VIEW`, `ALTER VIEW`, `COMMENT ON VIEW`, `COMMENT ON COLUMN`) and
/// explicitly rejects foreign catalogs (`cat != current_db`), non-`main` schemas, or malformed targets!
fn validate_catalog_ddl_target_precheck(sql: &str, current_db: &str) -> Result<(), String> {
    let tokens = tokenize_preserving_case(sql);
    let mut idx = 0usize;
    let first = tokens
        .get(idx)
        .ok_or_else(|| "Empty catalog DDL statement".to_string())?;
    fn read_qualified<'a>(tokens: &'a [String], start: usize) -> Result<(Vec<&'a str>, usize), String> {
        let mut i = start;
        let tok = tokens
            .get(i)
            .ok_or_else(|| "Missing target object name in catalog DDL".to_string())?;
        if matches!(tok.as_str(), "." | ";" | "(" | ")") {
            return Err(format!("Invalid target token '{tok}' in catalog DDL"));
        }
        let mut parts = vec![tok.as_str()];
        i += 1;
        while tokens.get(i).map(|s| s.as_str()) == Some(".") {
            i += 1;
            let next = tokens
                .get(i)
                .ok_or_else(|| "Dangling '.' in catalog DDL target name".to_string())?;
            if matches!(next.as_str(), "." | ";" | "(" | ")") {
                return Err(format!("Invalid target token '{next}' after '.' in catalog DDL"));
            }
            parts.push(next.as_str());
            i += 1;
        }
        Ok((parts, i))
    }

    if first.eq_ignore_ascii_case("CREATE") {
        idx += 1;
        if tokens.get(idx).map(|s| s.eq_ignore_ascii_case("OR")).unwrap_or(false)
            && tokens.get(idx + 1).map(|s| s.eq_ignore_ascii_case("REPLACE")).unwrap_or(false)
        {
            idx += 2;
        }
        if !tokens.get(idx).map(|s| s.eq_ignore_ascii_case("VIEW")).unwrap_or(false) {
            return Err("Only CREATE [OR REPLACE] VIEW is supported in catalog DDL".to_string());
        }
        idx += 1;
        if tokens.get(idx).map(|s| s.eq_ignore_ascii_case("IF")).unwrap_or(false)
            && tokens.get(idx + 1).map(|s| s.eq_ignore_ascii_case("NOT")).unwrap_or(false)
            && tokens.get(idx + 2).map(|s| s.eq_ignore_ascii_case("EXISTS")).unwrap_or(false)
        {
            idx += 3;
        }
        let (parts, next_i) = read_qualified(&tokens, idx)?;
        let view_name = extract_managed_main_name(&parts, current_db)?;
        reject_trailing_space_ident("view", &view_name)?;
        // FA-P1-09: Enforce strict grammar boundary immediately after `<target>` so a truncated
        // prefix can NEVER hide trailing `.schema.view` qualifiers!
        match tokens.get(next_i).map(|s| s.as_str()) {
            Some("(") => {}
            Some(tok) if tok.eq_ignore_ascii_case("AS") => {}
            other => {
                return Err(format!(
                    "Unexpected token {other:?} after CREATE VIEW target name (expected '(' or 'AS')"
                ));
            }
        }
        Ok(())
    } else if first.eq_ignore_ascii_case("DROP") {
        match parse_drop_view_target_checked(sql, current_db) {
            DropParseResult::ManagedMain(name) => {
                reject_trailing_space_ident("view", &name)?;
                Ok(())
            }
            DropParseResult::RejectedForeign(msg) => Err(msg),
            DropParseResult::NotDropView => {
                Err("Only DROP VIEW [IF EXISTS] in managed main schema is supported".to_string())
            }
        }
    } else if first.eq_ignore_ascii_case("ALTER") {
        idx += 1;
        if !tokens.get(idx).map(|s| s.eq_ignore_ascii_case("VIEW")).unwrap_or(false) {
            return Err("Only ALTER VIEW is supported in catalog DDL".to_string());
        }
        idx += 1;
        if tokens.get(idx).map(|s| s.eq_ignore_ascii_case("IF")).unwrap_or(false)
            && tokens.get(idx + 1).map(|s| s.eq_ignore_ascii_case("EXISTS")).unwrap_or(false)
        {
            idx += 2;
        }
        let (src_parts, next_i) = read_qualified(&tokens, idx)?;
        let src_name = extract_managed_main_name(&src_parts, current_db)?;
        reject_trailing_space_ident("view", &src_name)?;
        if !(tokens.get(next_i).map(|s| s.eq_ignore_ascii_case("RENAME")).unwrap_or(false)
            && tokens.get(next_i + 1).map(|s| s.eq_ignore_ascii_case("TO")).unwrap_or(false))
        {
            return Err("Only ALTER VIEW <name> RENAME TO <new_name> is supported in catalog DDL".to_string());
        }
        let (dst_parts, after_dst) = read_qualified(&tokens, next_i + 2)?;
        let dst_name = extract_managed_main_name(&dst_parts, current_db)?;
        reject_trailing_space_ident("view", &dst_name)?;
        for tok in tokens.iter().skip(after_dst) {
            if tok != ";" {
                return Err(format!(
                    "Unexpected trailing token '{tok}' after ALTER VIEW RENAME target"
                ));
            }
        }
        Ok(())
    } else if first.eq_ignore_ascii_case("COMMENT") {
        idx += 1;
        if !tokens.get(idx).map(|s| s.eq_ignore_ascii_case("ON")).unwrap_or(false) {
            return Err("Malformed COMMENT statement".to_string());
        }
        idx += 1;
        let obj_kind = tokens
            .get(idx)
            .ok_or_else(|| "Missing object kind in COMMENT ON".to_string())?;
        idx += 1;
        if obj_kind.eq_ignore_ascii_case("VIEW") {
            let (parts, next_i) = read_qualified(&tokens, idx)?;
            let view_name = extract_managed_main_name(&parts, current_db)?;
            reject_trailing_space_ident("view", &view_name)?;
            if !tokens.get(next_i).map(|s| s.eq_ignore_ascii_case("IS")).unwrap_or(false) {
                return Err("Expected 'IS' after COMMENT ON VIEW target".to_string());
            }
            Ok(())
        } else if obj_kind.eq_ignore_ascii_case("COLUMN") {
            let (parts, next_i) = read_qualified(&tokens, idx)?;
            if parts.len() < 2 {
                return Err("COMMENT ON COLUMN requires <view>.<column>".to_string());
            }
            let col_name = unquote_ident_token(parts[parts.len() - 1]);
            let view_name = extract_managed_main_name(&parts[..parts.len() - 1], current_db)?;
            reject_trailing_space_ident("view", &view_name)?;
            reject_trailing_space_ident("column", &col_name)?;
            if !tokens.get(next_i).map(|s| s.eq_ignore_ascii_case("IS")).unwrap_or(false) {
                return Err("Expected 'IS' after COMMENT ON COLUMN target".to_string());
            }
            Ok(())
        } else {
            Err(format!(
                "COMMENT ON {obj_kind} is not supported in stateless multi-instance mode (only VIEW/COLUMN)"
            ))
        }
    } else {
        Err(format!(
            "Unsupported catalog DDL statement starting with '{first}'"
        ))
    }
}

/// Reject trailing ASCII space on managed catalog identifiers (FA-P1-10) so Rust's `canonical_view_key`
/// forms an exact 1-to-1 bijection with MySQL/OceanBase `utf8mb4_bin` (PAD SPACE collation).
fn reject_trailing_space_ident(kind: &str, name: &str) -> Result<(), String> {
    if name.ends_with(' ') {
        return Err(format!(
            "Catalog {kind} name '{name}' with trailing space is not supported in stateless multi-instance mode"
        ));
    }
    Ok(())
}

/// Look up the canonical column spelling of `target_col` on managed view `view_name` inside DuckDB.
fn resolve_live_view_column_name(
    conn: &duckdb::Connection,
    view_name: &str,
    target_col: &str,
) -> Option<String> {
    let mut stmt = conn
        .prepare(
            "SELECT column_name FROM duckdb_columns() \
             WHERE internal = false AND database_name = current_database() \
               AND schema_name = 'main' AND table_name = ?",
        )
        .ok()?;
    let rows = stmt
        .query_map([view_name], |r| r.get::<_, String>(0))
        .ok()?;
    for col in rows.flatten() {
        if col.eq_ignore_ascii_case(target_col) {
            return Some(col);
        }
    }
    None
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

fn is_alter_view_rename(sql: &str) -> bool {
    let toks = crate::engine::classify::leading_keywords(sql, 4);
    toks.first().map(|s| s.as_str()) == Some("ALTER")
        && toks.get(1).map(|s| s.as_str()) == Some("VIEW")
        && sql.to_ascii_uppercase().contains("RENAME")
}

/// Validate a 1-, 2-, or 3-part object name against `current_db.'main'` (P1-05 & P1-21).
fn extract_managed_main_name(parts: &[&str], current_db: &str) -> Result<String, String> {
    match parts.len() {
        1 => Ok(unquote_ident_token(parts[0])),
        2 => {
            let sch = unquote_ident_token(parts[0]);
            if sch.eq_ignore_ascii_case("main") {
                Ok(unquote_ident_token(parts[1]))
            } else {
                Err(format!(
                    "Views in non-'main' schema '{sch}' are not supported in stateless multi-instance mode"
                ))
            }
        }
        3 => {
            let cat = unquote_ident_token(parts[0]);
            let sch = unquote_ident_token(parts[1]);
            if !cat.eq_ignore_ascii_case(current_db) {
                return Err(format!(
                    "Views in foreign catalog '{cat}' (expected '{current_db}') are not supported in stateless multi-instance mode"
                ));
            }
            if !sch.eq_ignore_ascii_case("main") {
                return Err(format!(
                    "Views in non-'main' schema '{sch}' are not supported in stateless multi-instance mode"
                ));
            }
            Ok(unquote_ident_token(parts[2]))
        }
        _ => Err("Unsupported multi-part view qualifier in stateless multi-instance mode".to_string()),
    }
}

/// Extract `'main'`-schema view name from `CREATE OR REPLACE VIEW [cat.][main.]<name> ...`.
fn parse_create_or_replace_view_target(sql: &str, current_db: &str) -> Option<String> {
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

    extract_managed_main_name(&parts, current_db).ok()
}

/// Extract target view name from `COMMENT ON VIEW [cat.][main.]<name> IS ...` (closes empty-diff C1->C2->C1!).
fn parse_comment_on_view_target(sql: &str, current_db: &str) -> Option<String> {
    let tokens = tokenize_preserving_case(sql);
    let mut idx = 0usize;
    if !tokens.get(idx)?.eq_ignore_ascii_case("COMMENT") {
        return None;
    }
    idx += 1;
    if !tokens.get(idx)?.eq_ignore_ascii_case("ON") {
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

    if !tokens.get(idx)?.eq_ignore_ascii_case("IS") {
        return None;
    }
    extract_managed_main_name(&parts, current_db).ok()
}

/// Extract `(view_name, col_name)` from `COMMENT ON COLUMN [cat.][main.]<view>.<col> IS ...`.
fn parse_comment_on_column_target(sql: &str, current_db: &str) -> Option<(String, String)> {
    let tokens = tokenize_preserving_case(sql);
    let mut idx = 0usize;
    if !tokens.get(idx)?.eq_ignore_ascii_case("COMMENT") {
        return None;
    }
    idx += 1;
    if !tokens.get(idx)?.eq_ignore_ascii_case("ON") {
        return None;
    }
    idx += 1;
    if !tokens.get(idx)?.eq_ignore_ascii_case("COLUMN") {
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

    if !tokens.get(idx)?.eq_ignore_ascii_case("IS") || parts.len() < 2 {
        return None;
    }
    let col_name = unquote_ident_token(parts.last()?);
    let view_name = extract_managed_main_name(&parts[..parts.len() - 1], current_db).ok()?;
    Some((view_name, col_name))
}

/// Tokenize SQL preserving original identifier casing and stripping `--` (CR & LF terminated,
/// matching DuckDB `base_tokenizer.cpp:591-598`) / nested `/* */` comments (P1-21 & FA-P1-09).
fn tokenize_preserving_case(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut out = Vec::new();

    while i < len {
        while i < len && (bytes[i].is_ascii_whitespace() || bytes[i] == 0x0b) {
            i += 1;
        }
        if i >= len {
            break;
        }
        if bytes[i] == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            // Match DuckDB base_tokenizer.cpp:591-598 — `--` ends on EITHER `\n` OR `\r`!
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
        if bytes[i] == b'\'' {
            let start = i;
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
            out.push(sql[start..i].to_string());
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
                || b == 0x0b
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

#[derive(Debug, PartialEq, Eq)]
enum DropParseResult {
    NotDropView,
    ManagedMain(String),
    RejectedForeign(String),
}

/// Parse `DROP VIEW [IF EXISTS] [cat.][main.]<name> [CASCADE|RESTRICT]` against `current_db.'main'`.
/// Explicitly rejects non-`'main'` schemas AND foreign attached catalogs instead of silently
/// succeeding or stripping to bare name and tombstoning a managed `'main'` view (closes P1-21 & P1-05).
fn parse_drop_view_target_checked(sql: &str, current_db: &str) -> DropParseResult {
    let tokens = tokenize_preserving_case(sql);
    let mut idx = 0usize;

    if !tokens.get(idx).map(|s| s.eq_ignore_ascii_case("DROP")).unwrap_or(false) {
        return DropParseResult::NotDropView;
    }
    idx += 1;

    if tokens
        .get(idx)
        .map(|s| s.eq_ignore_ascii_case("TEMP") || s.eq_ignore_ascii_case("TEMPORARY"))
        .unwrap_or(false)
    {
        return DropParseResult::NotDropView;
    }
    if !tokens.get(idx).map(|s| s.eq_ignore_ascii_case("VIEW")).unwrap_or(false) {
        return DropParseResult::NotDropView;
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
    let Some(first) = tokens.get(idx) else {
        return DropParseResult::NotDropView;
    };
    if first == "." || first == ";" {
        return DropParseResult::NotDropView;
    }
    parts.push(first.as_str());
    idx += 1;

    while tokens.get(idx).map(|s| s.as_str()) == Some(".") {
        idx += 1;
        let Some(next) = tokens.get(idx) else {
            return DropParseResult::NotDropView;
        };
        if next == "." || next == ";" {
            return DropParseResult::NotDropView;
        }
        parts.push(next.as_str());
        idx += 1;
    }

    while let Some(tok) = tokens.get(idx) {
        if tok == ";" || tok.eq_ignore_ascii_case("CASCADE") || tok.eq_ignore_ascii_case("RESTRICT")
        {
            idx += 1;
        } else {
            return DropParseResult::NotDropView;
        }
    }

    match extract_managed_main_name(&parts, current_db) {
        Ok(name) => DropParseResult::ManagedMain(name),
        Err(msg) => DropParseResult::RejectedForeign(msg),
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
        assert_eq!(
            parse_drop_view_target_checked("DROP VIEW IF EXISTS my_View -- trailing comment word\n", "doris"),
            DropParseResult::ManagedMain("my_View".to_string())
        );
        assert_eq!(
            parse_drop_view_target_checked("DROP VIEW IF EXISTS main.v_orders /* comment */ CASCADE;", "doris"),
            DropParseResult::ManagedMain("v_orders".to_string())
        );
        assert_eq!(
            parse_drop_view_target_checked("DROP VIEW IF EXISTS doris.main.v_orders", "doris"),
            DropParseResult::ManagedMain("v_orders".to_string())
        );
        assert_eq!(
            parse_drop_view_target_checked("DROP VIEW IF EXISTS main.\"a.b\" -- c", "doris"),
            DropParseResult::ManagedMain("a.b".to_string())
        );
        assert_eq!(
            parse_drop_view_target_checked("DROP VIEW \"保单\"\"视图\"", "doris"),
            DropParseResult::ManagedMain("保单\"视图".to_string())
        );
        // Non-main schema AND foreign attached catalog MUST be explicitly rejected!
        assert!(matches!(
            parse_drop_view_target_checked("DROP VIEW IF EXISTS other_schema.v_orders", "doris"),
            DropParseResult::RejectedForeign(_)
        ));
        assert!(matches!(
            parse_drop_view_target_checked("DROP VIEW IF EXISTS foreign_cat.main.v_orders", "doris"),
            DropParseResult::RejectedForeign(_)
        ));
        assert_eq!(
            parse_drop_view_target_checked("DROP TEMP VIEW t_local", "doris"),
            DropParseResult::NotDropView
        );
    }

    #[tokio::test]
    async fn test_r3_stale_rename_preserves_d2_same_value_comment_and_stale_ine_recreate() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine_a = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_a = Arc::new(CatalogState::new());
        let coord_a = CatalogCoordinator::new(store.clone(), engine_a.clone(), state_a.clone(), "pod-a".into());

        let engine_b = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_b = Arc::new(CatalogState::new());
        let coord_b = CatalogCoordinator::new(store.clone(), engine_b.clone(), state_b.clone(), "pod-b".into());

        // 1. Both pods start with v_old = D1 (val=1) + col comment 'C1'
        coord_a
            .execute_catalog_ddl("CREATE VIEW v_old AS SELECT 1 AS val")
            .await
            .unwrap();
        coord_a
            .execute_catalog_ddl("COMMENT ON COLUMN v_old.val IS 'C1'")
            .await
            .unwrap();
        {
            let delta = store.load_all().await.unwrap();
            let conn_b = engine_b.open_dedicated_connection().unwrap();
            reconcile_records(&conn_b, &delta.records, &state_b);
        }

        // 2. Pod A replaces v_old with D2 (val=2) + col comment 'C2' (Pod B still stale on D1!)
        coord_a
            .execute_catalog_ddl("CREATE OR REPLACE VIEW v_old AS SELECT 2 AS val")
            .await
            .unwrap();
        coord_a
            .execute_catalog_ddl("COMMENT ON COLUMN v_old.val IS 'C2'")
            .await
            .unwrap();

        // 3. Stale Pod B renames v_old -> v_new: MUST NOT overwrite D2 with stale D1!
        coord_b
            .execute_catalog_ddl("ALTER VIEW v_old RENAME TO v_new")
            .await
            .unwrap();

        let delta = store.load_all().await.unwrap();
        let rec_new = delta
            .records
            .iter()
            .find(|r| r.view_name == "v_new" && !r.deleted)
            .expect("v_new must be active in store");
        assert!(
            rec_new.view_sql.contains("SELECT 2"),
            "Stale rename MUST preserve authoritative D2, got: {}",
            rec_new.view_sql
        );
        assert_eq!(
            rec_new.column_comments.get("val").map(|s| s.as_str()),
            Some("C2"),
            "Stale rename MUST preserve D2's authoritative column comment!"
        );
        let conn_b = engine_b.open_dedicated_connection().unwrap();
        let val_b: i32 = conn_b
            .query_row("SELECT val FROM v_new", [], |r| r.get(0))
            .unwrap();
        assert_eq!(val_b, 2, "Pod B local v_new must query authoritative D2 (2)!");

        // Verify a fresh 3rd replica (Pod C) reconciling from CatalogStore gets v_new = D2 (val=2) + 'C2'!
        let engine_c = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state_c = Arc::new(CatalogState::new());
        let conn_c = engine_c.open_dedicated_connection().unwrap();
        reconcile_records(&conn_c, &delta.records, &state_c);
        let val_c: i32 = conn_c
            .query_row("SELECT val FROM v_new", [], |r| r.get(0))
            .unwrap();
        assert_eq!(val_c, 2, "Pod C reconciled v_new must exist and query authoritative D2 (2)!");
        let snap_c = snapshot_local_views(&conn_c).unwrap();
        assert_eq!(
            snap_c.get("v_new").unwrap().column_comments.get("val").map(|s| s.as_str()),
            Some("C2"),
            "Pod C reconciled v_new must preserve D2 column comment!"
        );

        // 4. Same-value comment C1 -> Pod A sets C2 -> stale Pod B (still cached C1) sets back to C1!
        coord_a
            .execute_catalog_ddl("CREATE VIEW v_cmt AS SELECT 1 AS k")
            .await
            .unwrap();
        coord_a
            .execute_catalog_ddl("COMMENT ON VIEW v_cmt IS 'C1'")
            .await
            .unwrap();
        {
            let delta = store.load_all().await.unwrap();
            reconcile_records(&conn_b, &delta.records, &state_b);
        }
        coord_a
            .execute_catalog_ddl("COMMENT ON VIEW v_cmt IS 'C2'")
            .await
            .unwrap();
        coord_b
            .execute_catalog_ddl("COMMENT ON VIEW v_cmt IS 'C1'")
            .await
            .unwrap();
        let delta_c = store.load_all().await.unwrap();
        let rec_c = delta_c
            .records
            .iter()
            .find(|r| r.view_name == "v_cmt" && !r.deleted)
            .unwrap();
        assert_eq!(
            rec_c.view_comment.as_deref(),
            Some("C1"),
            "Same-value comment back to C1 on stale Pod B MUST reach store and overwrite C2!"
        );

        // 5. Stale Pod B still sees v_drop locally, Pod A drops v_drop, Pod B runs CREATE VIEW IF NOT EXISTS -> MUST recreate!
        coord_a
            .execute_catalog_ddl("CREATE VIEW v_drop AS SELECT 10 AS x")
            .await
            .unwrap();
        {
            let delta = store.load_all().await.unwrap();
            reconcile_records(&conn_b, &delta.records, &state_b);
        }
        coord_a
            .execute_catalog_ddl("DROP VIEW v_drop")
            .await
            .unwrap();
        coord_b
            .execute_catalog_ddl("CREATE VIEW IF NOT EXISTS v_drop AS SELECT 20 AS x")
            .await
            .unwrap();
        let delta_d = store.load_all().await.unwrap();
        let rec_d = delta_d
            .records
            .iter()
            .find(|r| r.view_name == "v_drop" && !r.deleted)
            .expect("Stale CREATE VIEW IF NOT EXISTS after remote DROP must recreate v_drop!");
        assert!(rec_d.view_sql.contains("SELECT 20"));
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

    #[tokio::test]
    async fn test_r3_p0_01_rpc_timeout_does_not_release_ddl_mutex_early() {
        use async_trait::async_trait;
        use crate::catalog::{AppliedMutationResult, CatalogDelta, CatalogFingerprint};
        use tokio::sync::Notify;

        struct DelayedStore {
            inner: MemoryCatalogStore,
            entered: Arc<Notify>,
            release: Arc<Notify>,
        }

        #[async_trait]
        impl CatalogStore for DelayedStore {
            async fn ensure_schema(&self) -> Result<(), FlightSqlError> {
                self.inner.ensure_schema().await
            }
            async fn load_all(&self) -> Result<CatalogDelta, FlightSqlError> {
                self.inner.load_all().await
            }
            async fn load_delta(
                &self,
                applied_revs: &HashMap<String, i64>,
                last_applied_fp: Option<&CatalogFingerprint>,
            ) -> Result<CatalogDelta, FlightSqlError> {
                self.inner.load_delta(applied_revs, last_applied_fp).await
            }
            async fn apply_mutations(
                &self,
                mutations: &[CatalogMutation],
                updated_by: &str,
            ) -> Result<Vec<AppliedMutationResult>, FlightSqlError> {
                self.entered.notify_one();
                self.release.notified().await;
                self.inner.apply_mutations(mutations, updated_by).await
            }
        }

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let store = Arc::new(DelayedStore {
            inner: MemoryCatalogStore::new(),
            entered: entered.clone(),
            release: release.clone(),
        });
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state = Arc::new(CatalogState::new());
        let coord = CatalogCoordinator::new(store.clone(), engine.clone(), state.clone(), "pod-1".into());

        // Start DDL 1 (R1) and drop the outer RPC future deterministically AFTER Phase 2
        // (`store.apply_mutations`) has ALREADY begun (simulating timeout/disconnect waiting for DB ACK).
        let entered_c = entered.clone();
        let rpc_fut = coord.execute_catalog_ddl("CREATE OR REPLACE VIEW v_lock AS SELECT 1 AS ver");
        tokio::pin!(rpc_fut);
        tokio::select! {
            _ = &mut rpc_fut => panic!("DDL 1 should remain paused inside DelayedStore::apply_mutations"),
            _ = entered_c.notified() => {
                // Phase 2 has entered `apply_mutations`; now drop the outer RPC future!
            }
        }
        drop(rpc_fut);

        // Even AFTER outer RPC future was dropped mid-commit, ddl_mutex MUST STILL be held!
        assert!(
            engine.ddl_mutex.try_lock().is_err(),
            "R3-P0-01 VIOLATED: ddl_mutex was released before detached DDL task finished!"
        );

        // Release store so detached task finishes R1 cleanly, then immediately apply R2
        release.notify_waiters();
        let _guard = engine.ddl_mutex.lock().await;
        drop(_guard);

        // Now submit R2 (immediately release)
        let release2 = release.clone();
        tokio::spawn(async move {
            entered.notified().await;
            release2.notify_one();
        });
        coord
            .execute_catalog_ddl("CREATE OR REPLACE VIEW v_lock AS SELECT 2 AS ver")
            .await
            .unwrap();

        let conn = engine.open_dedicated_connection().unwrap();
        let ver: i32 = conn
            .query_row("SELECT ver FROM v_lock", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ver, 2, "Local DuckDB must hold R2 (ver=2) without R1 overwrite!");
    }

    #[tokio::test]
    async fn test_r4_p0_04_unconfirmed_local_d1_cannot_comment_and_mask_quarantined_d2() {
        use std::collections::BTreeMap;
        use crate::catalog::ViewRecord;

        let store = Arc::new(MemoryCatalogStore::new());
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state = Arc::new(CatalogState::new());
        let coord = CatalogCoordinator::new(store.clone(), engine.clone(), state.clone(), "pod-1".into());

        // Simulate local INIT_SQL D1 (val=1) present in DuckDB while authoritative store has D2
        // referencing a currently missing dependency (quarantined, so local applied_view_revs has NO entry!).
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE VIEW v_quar AS SELECT 1 AS val").unwrap();
        }
        store.insert_raw_record(ViewRecord {
            publish_gen: 0,
            definition_digest: None,
            manifest_digest: None,
            allowed_manifest_uris: None,
            view_name: "v_quar".into(),
            view_sql: "CREATE VIEW v_quar AS SELECT val FROM missing_dep_tbl".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: vec!["missing_dep_tbl".into()],
            deleted: false,
            revision: 5,
        });

        // Attempting COMMENT ON VIEW v_quar on unconfirmed D1 MUST FAIL (first STALE_BASE_REV
        // triggers inline refresh which drops stale local D1 on quarantine under FA-P1-08, so retry
        // fails with `does not exist`), NEVER confirming D1 at rev=6 and leaving stale D1 gone!
        let err = coord
            .execute_catalog_ddl("COMMENT ON VIEW v_quar IS 'should_fail'")
            .await
            .unwrap_err();
        let err_s = err.to_string();
        assert!(
            err_s.contains("STALE_BASE_REV") || err_s.contains("does not exist"),
            "Expected STALE_BASE_REV or quarantined view drop error, got: {err_s}"
        );
        assert!(
            !state.applied_view_revs.contains_key("v_quar"),
            "Unconfirmed local D1 must NEVER be confirmed in applied_view_revs!"
        );
        let conn = engine.open_dedicated_connection().unwrap();
        assert!(
            conn.query_row("SELECT * FROM v_quar", [], |r| r.get::<_, i32>(0))
                .is_err(),
            "FA-P1-08: stale local D1 must be dropped after inline refresh quarantines D2!"
        );
    }

    #[tokio::test]
    async fn test_fa_p1_06_timed_out_queued_ddl_aborts_before_store_commit() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state = Arc::new(CatalogState::new());
        let coord = CatalogCoordinator::new(store.clone(), engine.clone(), state, "pod-1".into());

        // Hold ddl_mutex to simulate a slow preceding DDL blocking the queue
        let held_guard = engine.ddl_mutex.clone().lock_owned().await;
        let deadline = Some(std::time::Instant::now() + std::time::Duration::from_millis(50));
        let err = coord
            .execute_catalog_ddl_with_deadline(
                "CREATE VIEW v_queued_timeout AS SELECT 1 AS x",
                deadline,
                true,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, FlightSqlError::DeadlineExceeded(_)),
            "Expected DeadlineExceeded for queued DDL, got: {err}"
        );

        // Release preceding lock and allow any lingering task to settle
        drop(held_guard);
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;

        let all = store.load_all().await.unwrap();
        assert!(
            all.records.is_empty(),
            "FA-P1-06 VIOLATED: timed-out queued DDL still committed to CatalogStore!"
        );
    }

    #[tokio::test]
    async fn test_fa_p1_09_foreign_catalog_ddl_rejected_and_fa_p1_10_case_canonical_key() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state = Arc::new(CatalogState::new());
        let coord = CatalogCoordinator::new(store.clone(), engine.clone(), state, "pod-1".into());

        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch(
                "ATTACH ':memory:' AS aux_cat;
                 CREATE VIEW aux_cat.main.ext_v AS SELECT 1 AS x;",
            )
            .unwrap();
        }

        // FA-P1-09: Foreign-catalog DDL (CREATE / COMMENT ON COLUMN / DROP) MUST explicitly fail, NEVER Ok(0)!
        for foreign_sql in [
            "COMMENT ON COLUMN aux_cat.main.ext_v.x IS 'ext_comment'",
            "CREATE VIEW aux_cat.main.ext_v2 AS SELECT 2 AS y",
            "DROP VIEW aux_cat.main.ext_v",
            "COMMENT ON VIEW aux_cat.main.ext_v IS 'ext_view_comment'",
        ] {
            let res = coord.execute_catalog_ddl(foreign_sql).await;
            assert!(
                res.is_err(),
                "FA-P1-09 VIOLATED: foreign-catalog DDL returned Ok instead of Err: {foreign_sql}"
            );
        }

        // FA-P1-10: Case-variant view names (`CaseView` vs `caseview`) map to ONE canonical key!
        coord
            .execute_catalog_ddl("CREATE VIEW CaseView AS SELECT 1 AS val")
            .await
            .unwrap();
        coord
            .execute_catalog_ddl("CREATE OR REPLACE VIEW caseview AS SELECT 2 AS val")
            .await
            .unwrap();

        let delta = store.load_all().await.unwrap();
        assert_eq!(
            delta.records.len(),
            1,
            "FA-P1-10 VIOLATED: case-variant views created duplicate catalog records!"
        );
        assert_eq!(
            delta.head_rev,
            2,
            "FA-P1-10: case-variant replace must emit a single UpsertView (rev 2), not Delete+Upsert!"
        );
        let conn = engine.open_dedicated_connection().unwrap();
        let val: i32 = conn
            .query_row("SELECT val FROM CaseView", [], |r| r.get(0))
            .unwrap();
        assert_eq!(val, 2);
    }

    #[tokio::test]
    async fn test_r3_fa_p1_09_cr_comment_foreign_ddl_and_fa_p1_10_case_rename_and_trailing_space() {
        let store = Arc::new(MemoryCatalogStore::new());
        let engine = Arc::new(Engine::open(EngineConfig::default()).unwrap());
        let state = Arc::new(CatalogState::new());
        let coord = CatalogCoordinator::new(store.clone(), engine.clone(), state, "pod-1".into());

        // Create managed view named `aux_cat` + attached foreign catalog `aux_cat`
        coord
            .execute_catalog_ddl("CREATE VIEW aux_cat AS SELECT 777 AS safe_val")
            .await
            .unwrap();
        {
            let conn = engine.open_dedicated_connection().unwrap();
            conn.execute_batch(
                "ATTACH ':memory:' AS aux_cat;
                 CREATE VIEW aux_cat.main.ext_v AS SELECT 1 AS x;",
            )
            .unwrap();
        }

        // FA-P1-09: CR-terminated `--` comments + multi-statement mixed DDL MUST be rejected
        // AND must NEVER tombstone managed view `aux_cat`!
        for bad_sql in [
            "CREATE VIEW aux_cat --c\r.main.ext_v2 AS SELECT 1 AS x",
            "DROP VIEW IF EXISTS aux_cat --c\r.main.ext_v",
            "COMMENT ON VIEW aux_cat --c\r.main.ext_v IS 'bad'",
            "CREATE VIEW v_mix_1 AS SELECT 1; DROP VIEW aux_cat.main.ext_v",
            "COMMENT ON VIEW aux_cat IS 'ok'; COMMENT ON VIEW aux_cat.main.ext_v IS 'bad'",
            "CREATE VIEW \"v_trail \" AS SELECT 1 AS a",
            "COMMENT ON COLUMN aux_cat.\"col_trail \" IS 'x'",
        ] {
            assert!(
                coord.execute_catalog_ddl(bad_sql).await.is_err(),
                "Expected error for '{bad_sql}'"
            );
        }

        // Managed view `aux_cat` MUST remain intact and active!
        let all = store.load_all().await.unwrap();
        assert!(all.records.iter().any(|r| r.view_name == "aux_cat" && !r.deleted));

        // FA-P1-10: Case-only `ALTER VIEW CaseRen RENAME TO caseren` updates canonical record cleanly!
        coord
            .execute_catalog_ddl("CREATE VIEW CaseRen AS SELECT 11 AS k")
            .await
            .unwrap();
        coord
            .execute_catalog_ddl("ALTER VIEW CaseRen RENAME TO caseren")
            .await
            .unwrap();
        let all2 = store.load_all().await.unwrap();
        let renamed: Vec<&crate::catalog::ViewRecord> = all2
            .records
            .iter()
            .filter(|r| crate::catalog::canonical_view_key(&r.view_name) == "caseren" && !r.deleted)
            .collect();
        assert_eq!(renamed.len(), 1);
        assert_eq!(renamed[0].view_name, "caseren");
    }

    #[tokio::test]
    async fn test_r4_fa_p1_09_real_flight_homogeneous_comment_batch_and_mixed_stale_target() {
        use crate::engine::executor::{ConnTarget, Executor};
        use crate::engine::spool::ReservedBatches;
        use crate::middleware::metrics::MetricsState;
        use crate::middleware::query_gate::QueryGate;
        use crate::run_mode::RunMode;

        let store = Arc::new(MemoryCatalogStore::new());
        let mut cfg_a = EngineConfig::default();
        cfg_a.run_mode = RunMode::MultiInstance;
        let engine_a = Arc::new(Engine::open(cfg_a.clone()).unwrap());
        let state_a = Arc::new(CatalogState::new());
        let coord_a = Arc::new(CatalogCoordinator::new(
            store.clone(),
            engine_a.clone(),
            state_a.clone(),
            "pod-a".into(),
        ));
        let metrics_a = MetricsState::new().metrics;
        let gate_a = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let exec_a = Executor::new(engine_a.clone(), gate_a, metrics_a, Some(coord_a.clone()), None);

        let engine_b = Arc::new(Engine::open(cfg_a).unwrap());
        let state_b = Arc::new(CatalogState::new());
        let coord_b = Arc::new(CatalogCoordinator::new(
            store.clone(),
            engine_b.clone(),
            state_b.clone(),
            "pod-b".into(),
        ));
        let metrics_b = MetricsState::new().metrics;
        let gate_b = Arc::new(QueryGate::new(16, tokio_util::sync::CancellationToken::new()));
        let exec_b = Executor::new(engine_b.clone(), gate_b, metrics_b, Some(coord_b.clone()), None);

        // 1. Setup views A & B (plus a local init-style physical table `local_seed`) on Pod A/B
        for eng in [&engine_a, &engine_b] {
            let conn = eng.open_dedicated_connection().unwrap();
            conn.execute_batch("CREATE TABLE local_seed (k INT);").unwrap();
        }
        let empty_a = Arc::new(ReservedBatches::empty(engine_a.memory_budget.clone()));
        exec_a
            .execute_statement_update_unparameterized("CREATE VIEW v_batch_a AS SELECT 1 AS c1", ConnTarget::Pooled, "admin", None)
            .await
            .unwrap();
        exec_a
            .execute_statement_update_unparameterized("CREATE VIEW v_batch_b AS SELECT 2 AS c2", ConnTarget::Pooled, "admin", None)
            .await
            .unwrap();
        exec_a
            .execute_statement_update_unparameterized(
                "COMMENT ON VIEW v_batch_a IS '甲'; COMMENT ON VIEW v_batch_b IS '旧';",
                ConnTarget::Pooled,
                "admin",
                None,
            )
            .await
            .unwrap();
        {
            let delta = store.load_all().await.unwrap();
            let conn_b = engine_b.open_dedicated_connection().unwrap();
            reconcile_records(&conn_b, &delta.records, &state_b);
        }

        // 2. Pod A changes `v_batch_a` from `甲` -> `乙` (Pod B is now stale on A, fresh on B!)
        exec_a
            .execute_statement_update_unparameterized("COMMENT ON VIEW v_batch_a IS '乙'", ConnTarget::Pooled, "admin", None)
            .await
            .unwrap();

        // 3. Stale Pod B submits a homogeneous COMMENT batch through real `DoPutStatementUpdate` entry
        //    (`execute_statement_update_unparameterized`) restoring A -> `甲` AND changing B -> `丙`!
        let empty_b = Arc::new(ReservedBatches::empty(engine_b.memory_budget.clone()));
        exec_b
            .execute_statement_update_unparameterized(
                "COMMENT ON VIEW v_batch_a IS '甲'; COMMENT ON VIEW v_batch_b IS '丙';",
                ConnTarget::Pooled,
                "admin",
                None,
            )
            .await
            .unwrap();

        // Authoritative store MUST reflect BOTH A='甲' AND B='丙' (never drop A's intent!)
        let final_delta = store.load_all().await.unwrap();
        let rec_a = final_delta.records.iter().find(|r| r.view_name == "v_batch_a").unwrap();
        let rec_b = final_delta.records.iter().find(|r| r.view_name == "v_batch_b").unwrap();
        assert_eq!(rec_a.view_comment.as_deref(), Some("甲"), "FA-P1-09 VIOLATED: stale target A intent dropped!");
        assert_eq!(rec_b.view_comment.as_deref(), Some("丙"));

        // 4. FA-P1-09: Prepared/generic `execute_update_reserved` MUST reject multi-statement COMMENT batches!
        assert!(exec_b
            .execute_update_reserved(
                "COMMENT ON VIEW v_batch_a IS 'no'; COMMENT ON VIEW v_batch_b IS 'no';",
                ConnTarget::Pooled,
                empty_b.clone(),
                "admin",
                None,
            )
            .await
            .is_err());

        // 5. FA-P1-09: Mixed managed view + local physical table column in COMMENT batch MUST FAIL CLOSED
        //    and leave OB, writer Pod B, and peer Pod A completely untouched!
        let err_unmanaged = exec_b
            .execute_statement_update_unparameterized(
                "COMMENT ON VIEW v_batch_a IS 'changed'; COMMENT ON COLUMN local_seed.k IS 'local only';",
                ConnTarget::Pooled,
                "admin",
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err_unmanaged.message().contains("not refer to a managed view"),
            "unexpected error for unmanaged target: {}",
            err_unmanaged.message()
        );
        // Verify authoritative store, Pod B (writer), and Pod A (peer) ALL unchanged
        let after_reject = store.load_all().await.unwrap();
        assert_eq!(
            after_reject.records.iter().find(|r| r.view_name == "v_batch_a").unwrap().view_comment.as_deref(),
            Some("甲"),
            "FA-P1-09 VIOLATED: store mutated by rejected mixed COMMENT batch!"
        );
        for (label, eng, expected_v_comment) in [("pod-b", &engine_b, Some("甲")), ("pod-a", &engine_a, Some("乙"))] {
            let conn = eng.open_dedicated_connection().unwrap();
            let vc: Option<String> = conn
                .query_row(
                    "SELECT comment FROM duckdb_views() WHERE internal = false AND schema_name = 'main' AND view_name = 'v_batch_a'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(vc.as_deref(), expected_v_comment, "{label} v_batch_a comment mutated!");
            let tc: Option<String> = conn
                .query_row(
                    "SELECT comment FROM duckdb_columns() WHERE internal = false AND schema_name = 'main' AND table_name = 'local_seed' AND column_name = 'k'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(tc, None, "FA-P1-09 VIOLATED: {label} local_seed.k comment mutated!");
        }

        // Mixed multi-statement DDL (CREATE + COMMENT) MUST STILL be rejected!
        assert!(exec_b
            .execute_statement_update_unparameterized(
                "CREATE VIEW v_mixed_no AS SELECT 1; COMMENT ON VIEW v_mixed_no IS 'no';",
                ConnTarget::Pooled,
                "admin",
                None,
            )
            .await
            .is_err());
        let _ = empty_a;
    }
}

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use mysql_async::prelude::*;
use mysql_async::{IsolationLevel, Opts, Pool, PoolConstraints, PoolOpts, TxOpts};

use crate::catalog::{
    AppliedMutationResult, CatalogDelta, CatalogFingerprint, CatalogMutation, CatalogStore,
    UpsertMode, ViewRecord,
};
use crate::error::FlightSqlError;

/// Maximum retry attempts for deterministic pre-commit OceanBase / MySQL contention errors
/// (lock wait timeout 1205, deadlock 1213, OB statement timeout 4012, OB clog disk hang 6325).
const MAX_TX_RETRIES: u32 = 4;

/// Production default `CatalogStore` backed by OceanBase (MySQL mode) or MySQL 8.0.
///
/// Key consistency guarantees:
/// - **Pure-read snapshot polling** (`load_all` / `load_delta`): runs inside a single consistent
///   read snapshot (`START TRANSACTION WITH CONSISTENT SNAPSHOT`), NEVER pre-acknowledges rows
///   inside the store, and diffs `(view_name, revision)` directly against the caller's confirmed
///   `applied_revs` whenever the `(MAX(revision), SUM(revision))` fingerprint changes (closes
///   P0-03, P0-04, P2-07).
/// - **Atomic multi-mutation commit** (`apply_mutations`): locks all target views in sorted order
///   within one transaction, validates pre-state (`require_absent`, active parent for comments),
///   verifies strict revision monotonicity (`new_rev > existing_rev`), and NEVER retries ambiguous
///   `tx.commit()` ACK-loss errors (closes P1-01, P1-02, P1-03, P1-07).
pub struct MysqlCatalogStore {
    pool: Pool,
    /// Last revision threshold at which background `rev_alloc` pruning was scheduled (P2-01).
    last_pruned_rev: AtomicI64,
}

enum TxAttemptError {
    /// Deterministic pre-commit contention error (transaction guaranteed rolled back -> safe to retry).
    PreCommitRetryable(FlightSqlError),
    /// Non-retryable error or ambiguous `COMMIT` ACK-loss error (NEVER blindly re-execute, P1-03).
    Fatal(FlightSqlError),
}

/// Only pre-commit lock/deadlock/timeout contention errors are safe to retry automatically.
/// Connection-loss errors (`2006`, `2013`, `Lost connection`, `gone away`) during/after commit
/// are intentionally excluded so an ACK-lost commit cannot re-execute and clobber a newer write (P1-03).
fn is_precommit_retryable_db_error(msg: &str) -> bool {
    msg.contains("1205")
        || msg.contains("1213")
        || msg.contains("4012")
        || msg.contains("4013")
        || msg.contains("4030")
        || msg.contains("6325")
        || msg.contains("Lock wait timeout")
        || msg.contains("Deadlock")
        || msg.contains("Statement timeout")
        || msg.contains("ob clog disk hang")
}

fn classify_precommit_err(context: &str, err: mysql_async::Error) -> TxAttemptError {
    let msg = format!("{context}: {err}");
    let fs_err = FlightSqlError::CatalogStore(msg.clone());
    if is_precommit_retryable_db_error(&msg) {
        TxAttemptError::PreCommitRetryable(fs_err)
    } else {
        TxAttemptError::Fatal(fs_err)
    }
}

async fn retry_catalog_tx<F, Fut, T>(op_name: &str, mut f: F) -> Result<T, FlightSqlError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, TxAttemptError>>,
{
    let mut attempt = 0u32;
    loop {
        match f().await {
            Ok(v) => return Ok(v),
            Err(TxAttemptError::Fatal(e)) => return Err(e),
            Err(TxAttemptError::PreCommitRetryable(e)) => {
                attempt += 1;
                if attempt >= MAX_TX_RETRIES {
                    return Err(e);
                }
                let delay_ms = 25u64 * (1u64 << (attempt - 1)); // 25ms, 50ms, 100ms
                tracing::warn!(
                    op = op_name,
                    attempt,
                    delay_ms,
                    error = %e,
                    "Pre-commit CatalogStore contention error, retrying"
                );
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
        }
    }
}

impl MysqlCatalogStore {
    pub fn from_url(url: &str) -> Result<Self, FlightSqlError> {
        let opts = Opts::from_url(url)
            .map_err(|e| FlightSqlError::CatalogStore(format!("Invalid CATALOG_MYSQL_URL: {e}")))?;
        let constraints = PoolConstraints::new(2, 16)
            .ok_or_else(|| FlightSqlError::CatalogStore("Invalid MySQL pool constraints".into()))?;
        let pool_opts = PoolOpts::default().with_constraints(constraints);
        let builder = mysql_async::OptsBuilder::from_opts(opts).pool_opts(pool_opts);
        let pool = Pool::new(builder);
        Ok(Self {
            pool,
            last_pruned_rev: AtomicI64::new(0),
        })
    }

    /// Lockless revision allocation via InnoDB/OceanBase `AUTO_INCREMENT`.
    async fn next_revision(tx: &mut mysql_async::Transaction<'_>) -> Result<i64, TxAttemptError> {
        tx.exec_drop("INSERT INTO engine_catalog_rev_alloc () VALUES ()", ())
            .await
            .map_err(|e| classify_precommit_err("Allocate catalog rev failed", e))?;

        let rev = tx.last_insert_id().ok_or_else(|| {
            TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                "engine_catalog_rev_alloc did not return last_insert_id".into(),
            ))
        })? as i64;

        Ok(rev)
    }

    /// Stride-based background pruning of `engine_catalog_rev_alloc` (P2-01):
    /// fires once every >= 1000 revisions regardless of OceanBase step/jump size,
    /// keeping the latest 200 rows so AUTO_INCREMENT monotonicity survives restarts.
    fn maybe_prune_rev_alloc(&self, rev: i64) {
        let prev = self.last_pruned_rev.load(Ordering::Relaxed);
        if rev >= prev.saturating_add(1000) && rev > 200 {
            if self
                .last_pruned_rev
                .compare_exchange(prev, rev, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                let pool = self.pool.clone();
                let cutoff = rev - 200;
                tokio::spawn(async move {
                    match pool.get_conn().await {
                        Ok(mut conn) => {
                            if let Err(e) = conn
                                .exec_drop(
                                    "DELETE FROM engine_catalog_rev_alloc WHERE rev < ?",
                                    (cutoff,),
                                )
                                .await
                            {
                                tracing::warn!(cutoff, error = %e, "Background rev_alloc prune failed");
                            }
                        }
                        Err(e) => {
                            tracing::warn!(cutoff, error = %e, "Background rev_alloc prune connect failed");
                        }
                    }
                });
            }
        }
    }

    async fn read_fingerprint_tx(
        tx: &mut mysql_async::Transaction<'_>,
    ) -> Result<CatalogFingerprint, FlightSqlError> {
        let row: Option<(i64, String)> = tx
            .query_first(
                "SELECT COALESCE(MAX(revision), 0), CAST(COALESCE(SUM(revision), 0) AS CHAR) \
                 FROM engine_catalog_views",
            )
            .await
            .map_err(|e| {
                FlightSqlError::CatalogStore(format!("Read catalog fingerprint failed: {e}"))
            })?;
        Ok(row.unwrap_or_else(|| (0, "0".to_string())))
    }

    async fn fetch_column_comments_tx(
        tx: &mut mysql_async::Transaction<'_>,
        view_names: &[String],
    ) -> Result<HashMap<String, BTreeMap<String, String>>, FlightSqlError> {
        if view_names.is_empty() {
            return Ok(HashMap::new());
        }

        let mut map: HashMap<String, BTreeMap<String, String>> = HashMap::new();
        for chunk in view_names.chunks(200) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "SELECT view_name, column_name, comment_text \
                 FROM engine_catalog_column_comments \
                 WHERE view_name IN ({placeholders}) AND comment_text IS NOT NULL \
                 ORDER BY view_name, column_name"
            );
            let params: Vec<mysql_async::Value> = chunk
                .iter()
                .map(|s| mysql_async::Value::from(s.as_str()))
                .collect();
            let rows: Vec<(String, String, String)> = tx
                .exec(&sql, mysql_async::Params::Positional(params))
                .await
                .map_err(|e| {
                    FlightSqlError::CatalogStore(format!("Query column comments failed: {e}"))
                })?;
            for (vname, cname, ctext) in rows {
                map.entry(vname).or_default().insert(cname, ctext);
            }
        }
        Ok(map)
    }

    async fn fetch_views_by_names_tx(
        tx: &mut mysql_async::Transaction<'_>,
        view_names: &[String],
    ) -> Result<Vec<(String, String, Option<String>, String, i8, i64)>, FlightSqlError> {
        let mut out = Vec::new();
        for chunk in view_names.chunks(200) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "SELECT view_name, view_sql, view_comment, depends_on_json, deleted, revision \
                 FROM engine_catalog_views \
                 WHERE view_name IN ({placeholders}) \
                 ORDER BY revision ASC"
            );
            let params: Vec<mysql_async::Value> = chunk
                .iter()
                .map(|s| mysql_async::Value::from(s.as_str()))
                .collect();
            let mut rows: Vec<(String, String, Option<String>, String, i8, i64)> = tx
                .exec(&sql, mysql_async::Params::Positional(params))
                .await
                .map_err(|e| {
                    FlightSqlError::CatalogStore(format!("Fetch views by names failed: {e}"))
                })?;
            out.append(&mut rows);
        }
        out.sort_by_key(|r| r.5);
        Ok(out)
    }
}

#[async_trait]
impl CatalogStore for MysqlCatalogStore {
    async fn ensure_schema(&self) -> Result<(), FlightSqlError> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("MySQL connect failed: {e}")))?;

        conn.query_drop(
            "CREATE TABLE IF NOT EXISTS engine_catalog_rev_alloc ( \
                rev BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY \
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Create rev_alloc table failed: {e}")))?;

        conn.query_drop(
            "CREATE TABLE IF NOT EXISTS engine_catalog_views ( \
                view_name VARCHAR(255) NOT NULL PRIMARY KEY, \
                view_sql LONGTEXT NOT NULL, \
                view_comment TEXT NULL, \
                depends_on_json TEXT NOT NULL, \
                deleted TINYINT(1) NOT NULL DEFAULT 0, \
                revision BIGINT NOT NULL, \
                updated_by VARCHAR(64) NOT NULL DEFAULT '', \
                updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, \
                INDEX idx_views_revision (revision), \
                INDEX idx_views_updated_at (updated_at) \
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Create views table failed: {e}")))?;

        if let Err(e) = conn
            .query_drop(
                "ALTER TABLE engine_catalog_views ADD INDEX idx_views_updated_at (updated_at)",
            )
            .await
        {
            let msg = e.to_string();
            if !msg.contains("1061") && !msg.contains("Duplicate key name") {
                tracing::debug!(error = %msg, "Optional idx_views_updated_at migration skipped");
            }
        }

        conn.query_drop(
            "CREATE TABLE IF NOT EXISTS engine_catalog_column_comments ( \
                view_name VARCHAR(255) NOT NULL, \
                column_name VARCHAR(255) NOT NULL, \
                comment_text TEXT NULL, \
                revision BIGINT NOT NULL, \
                updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, \
                PRIMARY KEY (view_name, column_name), \
                INDEX idx_col_comments_revision (revision) \
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        )
        .await
        .map_err(|e| {
            FlightSqlError::CatalogStore(format!("Create column comments table failed: {e}"))
        })?;

        // Seamless upgrade seed: ensure engine_catalog_rev_alloc starts strictly above any
        // pre-existing revision in engine_catalog_views or legacy engine_catalog_seq.
        let max_view_rev: i64 = conn
            .query_first("SELECT COALESCE(MAX(revision), 0) FROM engine_catalog_views")
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Read max view rev failed: {e}")))?
            .unwrap_or(0);
        let legacy_seq_rev: i64 = match conn
            .query_first::<i64, _>("SELECT rev FROM engine_catalog_seq WHERE id = 1")
            .await
        {
            Ok(v) => v.unwrap_or(0),
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("1146") || msg.contains("doesn't exist") {
                    0
                } else {
                    return Err(FlightSqlError::CatalogStore(format!(
                        "Read legacy engine_catalog_seq failed: {e}"
                    )));
                }
            }
        };
        let current_alloc_rev: i64 = conn
            .query_first("SELECT COALESCE(MAX(rev), 0) FROM engine_catalog_rev_alloc")
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Read max alloc rev failed: {e}")))?
            .unwrap_or(0);

        let seed = max_view_rev.max(legacy_seq_rev);
        if seed > current_alloc_rev {
            conn.exec_drop(
                "INSERT IGNORE INTO engine_catalog_rev_alloc (rev) VALUES (?)",
                (seed,),
            )
            .await
            .map_err(|e| {
                FlightSqlError::CatalogStore(format!("Seed rev_alloc table failed: {e}"))
            })?;
        }
        self.last_pruned_rev
            .store(current_alloc_rev.max(seed), Ordering::Relaxed);

        Ok(())
    }

    async fn load_all(&self) -> Result<CatalogDelta, FlightSqlError> {
        // Single consistent snapshot read (P2-07): fingerprint, view defs, tombstones & col comments
        // all come from the exact same MVCC read view!
        let mut tx_opts = TxOpts::default();
        tx_opts
            .with_isolation_level(IsolationLevel::RepeatableRead)
            .with_consistent_snapshot(true);
        let mut tx = self
            .pool
            .start_transaction(tx_opts)
            .await
            .map_err(|e| {
                FlightSqlError::CatalogStore(format!("Start snapshot TX for load_all failed: {e}"))
            })?;

        let fp = Self::read_fingerprint_tx(&mut tx).await?;
        let rows: Vec<(String, String, Option<String>, String, i8, i64)> = tx
            .query(
                "SELECT view_name, view_sql, view_comment, depends_on_json, deleted, revision \
                 FROM engine_catalog_views \
                 ORDER BY revision ASC",
            )
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("load_all views failed: {e}")))?;

        let active_names: Vec<String> = rows
            .iter()
            .filter(|r| r.4 == 0)
            .map(|r| r.0.clone())
            .collect();
        let mut col_map = Self::fetch_column_comments_tx(&mut tx, &active_names).await?;

        tx.commit().await.map_err(|e| {
            FlightSqlError::CatalogStore(format!("Commit load_all snapshot failed: {e}"))
        })?;

        let mut records = Vec::with_capacity(rows.len());
        let mut highest = fp.0;
        for (view_name, view_sql, view_comment, deps_json, deleted, revision) in rows {
            if revision > highest {
                highest = revision;
            }
            let is_deleted = deleted != 0;
            let depends_on: Vec<String> = if is_deleted {
                Vec::new()
            } else {
                serde_json::from_str(&deps_json).unwrap_or_default()
            };
            let column_comments = if is_deleted {
                BTreeMap::new()
            } else {
                col_map.remove(&view_name).unwrap_or_default()
            };
            records.push(ViewRecord {
                view_name,
                view_sql,
                view_comment,
                column_comments,
                depends_on,
                deleted: is_deleted,
                revision,
            });
        }

        Ok(CatalogDelta {
            head_rev: highest,
            fingerprint: fp,
            records,
        })
    }

    async fn load_delta(
        &self,
        applied_revs: &HashMap<String, i64>,
        last_applied_fp: Option<&CatalogFingerprint>,
    ) -> Result<CatalogDelta, FlightSqlError> {
        // Ultra-lightweight 1-RTT fast path: single atomic SELECT without opening a transaction
        // when the catalog fingerprint matches the caller's last confirmed applied fingerprint.
        if let Some(expected_fp) = last_applied_fp {
            let mut conn = self.pool.get_conn().await.map_err(|e| {
                FlightSqlError::CatalogStore(format!("MySQL connect for fast-path poll failed: {e}"))
            })?;
            let row: Option<(i64, String)> = conn
                .query_first(
                    "SELECT COALESCE(MAX(revision), 0), CAST(COALESCE(SUM(revision), 0) AS CHAR) \
                     FROM engine_catalog_views",
                )
                .await
                .map_err(|e| {
                    FlightSqlError::CatalogStore(format!("Read catalog fingerprint failed: {e}"))
                })?;
            let fast_fp = row.unwrap_or_else(|| (0, "0".to_string()));
            if &fast_fp == expected_fp {
                return Ok(CatalogDelta {
                    head_rev: fast_fp.0,
                    fingerprint: fast_fp,
                    records: Vec::new(),
                });
            }
        }

        // Pure-read consistent MVCC snapshot (REPEATABLE READ + WITH CONSISTENT SNAPSHOT)
        // whenever a change is detected or no confirmed fingerprint exists yet (closes P0-03, P0-04, P2-07).
        let mut tx_opts = TxOpts::default();
        tx_opts
            .with_isolation_level(IsolationLevel::RepeatableRead)
            .with_consistent_snapshot(true);
        let mut tx = self
            .pool
            .start_transaction(tx_opts)
            .await
            .map_err(|e| {
                FlightSqlError::CatalogStore(format!(
                    "Start snapshot TX for load_delta failed: {e}"
                ))
            })?;

        let fp = Self::read_fingerprint_tx(&mut tx).await?;
        if last_applied_fp == Some(&fp) {
            let _ = tx.commit().await;
            return Ok(CatalogDelta {
                head_rev: fp.0,
                fingerprint: fp,
                records: Vec::new(),
            });
        }

        // Exact per-view diff inside the SAME consistent read snapshot (no 30s window fragility!).
        // Even if late-committing A=100 (updated_at > 30s ago) becomes visible in the same poll
        // as C=102, comparing EVERY `(view_name, revision)` against confirmed `applied_revs`
        // mathematically guarantees BOTH A and C are returned!
        let all_revs: Vec<(String, i64)> = tx
            .query("SELECT view_name, revision FROM engine_catalog_views")
            .await
            .map_err(|e| {
                FlightSqlError::CatalogStore(format!("Snapshot per-view revision scan failed: {e}"))
            })?;

        let missing_names: Vec<String> = all_revs
            .into_iter()
            .filter(|(name, rev)| *rev > applied_revs.get(name).copied().unwrap_or(0))
            .map(|(name, _)| name)
            .collect();

        let unseen_rows = if missing_names.is_empty() {
            Vec::new()
        } else {
            Self::fetch_views_by_names_tx(&mut tx, &missing_names).await?
        };

        let active_names: Vec<String> = unseen_rows
            .iter()
            .filter(|r| r.4 == 0)
            .map(|r| r.0.clone())
            .collect();
        let mut col_map = Self::fetch_column_comments_tx(&mut tx, &active_names).await?;

        tx.commit().await.map_err(|e| {
            FlightSqlError::CatalogStore(format!("Commit load_delta snapshot failed: {e}"))
        })?;

        let mut records = Vec::with_capacity(unseen_rows.len());
        let mut highest = fp.0;
        for (view_name, view_sql, view_comment, deps_json, deleted, revision) in unseen_rows {
            if revision > highest {
                highest = revision;
            }
            let is_deleted = deleted != 0;
            let depends_on: Vec<String> = if is_deleted {
                Vec::new()
            } else {
                serde_json::from_str(&deps_json).unwrap_or_default()
            };
            let column_comments = if is_deleted {
                BTreeMap::new()
            } else {
                col_map.remove(&view_name).unwrap_or_default()
            };
            records.push(ViewRecord {
                view_name,
                view_sql,
                view_comment,
                column_comments,
                depends_on,
                deleted: is_deleted,
                revision,
            });
        }

        Ok(CatalogDelta {
            head_rev: highest,
            fingerprint: fp,
            records,
        })
    }

    async fn apply_mutations(
        &self,
        mutations: &[CatalogMutation],
        updated_by: &str,
    ) -> Result<Vec<AppliedMutationResult>, FlightSqlError> {
        if mutations.is_empty() {
            return Ok(Vec::new());
        }

        // Deterministic sorted view lock order prevents cross-rename deadlocks (P1-01).
        let target_names: Vec<String> = mutations
            .iter()
            .flat_map(|m| m.affected_view_names())
            .map(|s| s.to_string())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        let assigned = retry_catalog_tx("apply_mutations", || async {
            let mut tx = self
                .pool
                .start_transaction(TxOpts::default())
                .await
                .map_err(|e| classify_precommit_err("Start TX failed", e))?;

            // Lock all target view rows in deterministic alphabetical order
            let placeholders = vec!["?"; target_names.len()].join(",");
            let lock_sql = format!(
                "SELECT view_name, revision, deleted \
                 FROM engine_catalog_views \
                 WHERE view_name IN ({placeholders}) \
                 ORDER BY view_name ASC \
                 FOR UPDATE"
            );
            let lock_params: Vec<mysql_async::Value> = target_names
                .iter()
                .map(|s| mysql_async::Value::from(s.as_str()))
                .collect();
            let locked_rows: Vec<(String, i64, i8)> = tx
                .exec(&lock_sql, mysql_async::Params::Positional(lock_params))
                .await
                .map_err(|e| classify_precommit_err("Lock view rows failed", e))?;

            let mut state_map: HashMap<String, (i64, bool)> = locked_rows
                .into_iter()
                .map(|(n, rev, del)| (n, (rev, del != 0)))
                .collect();

            // Preserve pre-batch authoritative revisions so multiple comment mutations on the
            // same view within one atomic batch all validate against the locked initial rev!
            let initial_revs: HashMap<String, i64> = state_map
                .iter()
                .map(|(n, (rev, _))| (n.clone(), *rev))
                .collect();

            let mut out: Vec<AppliedMutationResult> = Vec::with_capacity(mutations.len());

            for m in mutations {
                match m {
                    CatalogMutation::UpsertView {
                        view_name,
                        view_sql,
                        view_comment,
                        column_comments,
                        depends_on,
                        mode,
                    } => {
                        let existing = state_map.get(view_name).copied();
                        let deps_json =
                            serde_json::to_string(depends_on).unwrap_or_else(|_| "[]".to_string());

                        // P1-02: Enforce authoritative pre-state for CreateStrict / CreateIfNotExists
                        if let Some((existing_rev, false)) = existing {
                            match mode {
                                UpsertMode::CreateStrict => {
                                    return Err(TxAttemptError::Fatal(
                                        FlightSqlError::InvalidArgument(format!(
                                            "Catalog Error: View with name \"{view_name}\" already exists!"
                                        )),
                                    ));
                                }
                                UpsertMode::CreateIfNotExists => {
                                    out.push(AppliedMutationResult {
                                        view_name: view_name.clone(),
                                        revision: existing_rev,
                                        applied: false,
                                    });
                                    continue;
                                }
                                UpsertMode::Replace => {}
                            }
                        }

                        let rev = Self::next_revision(&mut tx).await?;
                        // P1-07: Enforce strict per-view revision monotonicity after FOR UPDATE
                        if let Some((prev_rev, _)) = existing {
                            if rev <= prev_rev {
                                return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                    format!(
                                        "Non-monotonic catalog revision for '{view_name}': allocated {rev} <= existing {prev_rev}"
                                    ),
                                )));
                            }
                        }

                        match mode {
                            UpsertMode::CreateStrict => {
                                match existing {
                                    None => {
                                        // Plain INSERT (no ON DUPLICATE KEY UPDATE): primary key atomically
                                        // serializes dual-miss concurrent first-create races even under READ-COMMITTED!
                                        if let Err(e) = tx
                                            .exec_drop(
                                                "INSERT INTO engine_catalog_views \
                                                    (view_name, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                                                 VALUES (?, ?, ?, ?, 0, ?, ?)",
                                                (
                                                    view_name,
                                                    view_sql,
                                                    view_comment.as_deref(),
                                                    &deps_json,
                                                    rev,
                                                    updated_by,
                                                ),
                                            )
                                            .await
                                        {
                                            let emsg = e.to_string();
                                            if emsg.contains("1062") || emsg.contains("Duplicate entry") {
                                                return Err(TxAttemptError::Fatal(
                                                    FlightSqlError::InvalidArgument(format!(
                                                        "Catalog Error: View with name \"{view_name}\" already exists!"
                                                    )),
                                                ));
                                            }
                                            return Err(classify_precommit_err("Insert view failed", e));
                                        }
                                    }
                                    Some((prev_rev, true)) => {
                                        tx.exec_drop(
                                            "UPDATE engine_catalog_views \
                                             SET view_sql = ?, view_comment = ?, depends_on_json = ?, deleted = 0, revision = ?, updated_by = ? \
                                             WHERE view_name = ? AND deleted = 1 AND revision = ?",
                                            (
                                                view_sql,
                                                view_comment.as_deref(),
                                                &deps_json,
                                                rev,
                                                updated_by,
                                                view_name,
                                                prev_rev,
                                            ),
                                        )
                                        .await
                                        .map_err(|e| classify_precommit_err("Revive tombstone view failed", e))?;
                                        if tx.affected_rows() != 1 {
                                            return Err(TxAttemptError::Fatal(
                                                FlightSqlError::InvalidArgument(format!(
                                                    "Catalog Error: View with name \"{view_name}\" already exists!"
                                                )),
                                            ));
                                        }
                                    }
                                    Some((_, false)) => unreachable!(),
                                }
                            }

                            UpsertMode::CreateIfNotExists => {
                                match existing {
                                    None => {
                                        // INSERT IGNORE atomically preserves concurrent winner on dual-miss race (P1-02)
                                        tx.exec_drop(
                                            "INSERT IGNORE INTO engine_catalog_views \
                                                (view_name, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                                             VALUES (?, ?, ?, ?, 0, ?, ?)",
                                            (
                                                view_name,
                                                view_sql,
                                                view_comment.as_deref(),
                                                &deps_json,
                                                rev,
                                                updated_by,
                                            ),
                                        )
                                        .await
                                        .map_err(|e| classify_precommit_err("Insert ignore view failed", e))?;
                                        if tx.affected_rows() == 0 {
                                            let cur_rev: i64 = tx
                                                .exec_first(
                                                    "SELECT revision FROM engine_catalog_views WHERE view_name = ?",
                                                    (view_name,),
                                                )
                                                .await
                                                .map_err(|e| classify_precommit_err("Read existing view rev failed", e))?
                                                .unwrap_or(0);
                                            out.push(AppliedMutationResult {
                                                view_name: view_name.clone(),
                                                revision: cur_rev,
                                                applied: false,
                                            });
                                            continue;
                                        }
                                    }
                                    Some((prev_rev, true)) => {
                                        tx.exec_drop(
                                            "UPDATE engine_catalog_views \
                                             SET view_sql = ?, view_comment = ?, depends_on_json = ?, deleted = 0, revision = ?, updated_by = ? \
                                             WHERE view_name = ? AND deleted = 1 AND revision = ?",
                                            (
                                                view_sql,
                                                view_comment.as_deref(),
                                                &deps_json,
                                                rev,
                                                updated_by,
                                                view_name,
                                                prev_rev,
                                            ),
                                        )
                                        .await
                                        .map_err(|e| classify_precommit_err("Revive view if-not-exists failed", e))?;
                                        if tx.affected_rows() == 0 {
                                            out.push(AppliedMutationResult {
                                                view_name: view_name.clone(),
                                                revision: prev_rev,
                                                applied: false,
                                            });
                                            continue;
                                        }
                                    }
                                    Some((_, false)) => unreachable!(),
                                }
                            }

                            UpsertMode::Replace => {
                                // P1-07: Guard ON DUPLICATE KEY UPDATE strictly by `VALUES(revision) > revision`
                                // and verify authoritative revision equals `rev` even on dual-miss race.
                                tx.exec_drop(
                                    "INSERT INTO engine_catalog_views \
                                        (view_name, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                                     VALUES (?, ?, ?, ?, 0, ?, ?) \
                                     ON DUPLICATE KEY UPDATE \
                                        view_sql = IF(VALUES(revision) > revision, VALUES(view_sql), view_sql), \
                                        view_comment = IF(VALUES(revision) > revision, VALUES(view_comment), view_comment), \
                                        depends_on_json = IF(VALUES(revision) > revision, VALUES(depends_on_json), depends_on_json), \
                                        deleted = IF(VALUES(revision) > revision, 0, deleted), \
                                        updated_by = IF(VALUES(revision) > revision, VALUES(updated_by), updated_by), \
                                        revision = GREATEST(revision, VALUES(revision))",
                                    (
                                        view_name,
                                        view_sql,
                                        view_comment.as_deref(),
                                        &deps_json,
                                        rev,
                                        updated_by,
                                    ),
                                )
                                .await
                                .map_err(|e| classify_precommit_err("Upsert view failed", e))?;

                                let stored_rev: Option<i64> = tx
                                    .exec_first(
                                        "SELECT revision FROM engine_catalog_views WHERE view_name = ?",
                                        (view_name,),
                                    )
                                    .await
                                    .map_err(|e| classify_precommit_err("Verify upsert revision failed", e))?;
                                if stored_rev != Some(rev) {
                                    return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                        format!(
                                            "Non-monotonic catalog revision conflict for '{view_name}': allocated {rev}, stored {stored_rev:?}"
                                        ),
                                    )));
                                }
                            }
                        }

                        // Sync column comments atomically AFTER parent view succeeded
                        // (clears old comments on REPLACE and preserves all column comments on ALTER VIEW RENAME!).
                        tx.exec_drop(
                            "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
                            (view_name,),
                        )
                        .await
                        .map_err(|e| {
                            classify_precommit_err("Clear old column comments failed", e)
                        })?;

                        for (col_name, ctext) in column_comments {
                            tx.exec_drop(
                                "INSERT INTO engine_catalog_column_comments \
                                    (view_name, column_name, comment_text, revision) \
                                 VALUES (?, ?, ?, ?)",
                                (view_name, col_name, ctext, rev),
                            )
                            .await
                            .map_err(|e| {
                                classify_precommit_err("Insert view column comment failed", e)
                            })?;
                        }

                        state_map.insert(view_name.clone(), (rev, false));
                        out.push(AppliedMutationResult {
                            view_name: view_name.clone(),
                            revision: rev,
                            applied: true,
                        });
                    }

                    CatalogMutation::UpdateViewComment {
                        view_name,
                        comment,
                        expected_base_rev,
                    } => {
                        let Some(&(prev_rev, is_deleted)) = state_map.get(view_name) else {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{view_name}\" does not exist"),
                            )));
                        };
                        if is_deleted {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{view_name}\" was deleted"),
                            )));
                        }
                        // P0-04 / Blocker #1: Reject stale writer commenting on outdated view definition!
                        if let Some(exp) = expected_base_rev {
                            let base_rev = initial_revs.get(view_name).copied().unwrap_or(prev_rev);
                            if base_rev != *exp {
                                return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                    format!(
                                        "STALE_BASE_REV: view '{view_name}' expected rev {exp}, authoritative rev {base_rev}"
                                    ),
                                )));
                            }
                        }

                        let rev = Self::next_revision(&mut tx).await?;
                        if rev <= prev_rev {
                            return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                format!(
                                    "Non-monotonic catalog revision for '{view_name}': allocated {rev} <= existing {prev_rev}"
                                ),
                            )));
                        }

                        tx.exec_drop(
                            "UPDATE engine_catalog_views \
                             SET view_comment = ?, revision = ?, updated_by = ? \
                             WHERE view_name = ? AND deleted = 0",
                            (comment.as_deref(), rev, updated_by, view_name),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Update view comment failed", e))?;

                        state_map.insert(view_name.clone(), (rev, false));
                        out.push(AppliedMutationResult {
                            view_name: view_name.clone(),
                            revision: rev,
                            applied: true,
                        });
                    }

                    CatalogMutation::UpsertColumnComment {
                        view_name,
                        column_name,
                        comment,
                        expected_base_rev,
                    } => {
                        let Some(&(prev_rev, is_deleted)) = state_map.get(view_name) else {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{view_name}\" does not exist"),
                            )));
                        };
                        if is_deleted {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{view_name}\" was deleted"),
                            )));
                        }
                        // P0-04 / Blocker #1: Reject stale writer commenting on outdated view definition!
                        if let Some(exp) = expected_base_rev {
                            let base_rev = initial_revs.get(view_name).copied().unwrap_or(prev_rev);
                            if base_rev != *exp {
                                return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                    format!(
                                        "STALE_BASE_REV: view '{view_name}' expected rev {exp}, authoritative rev {base_rev}"
                                    ),
                                )));
                            }
                        }

                        let rev = Self::next_revision(&mut tx).await?;
                        if rev <= prev_rev {
                            return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                format!(
                                    "Non-monotonic catalog revision for '{view_name}': allocated {rev} <= existing {prev_rev}"
                                ),
                            )));
                        }

                        tx.exec_drop(
                            "INSERT INTO engine_catalog_column_comments \
                                (view_name, column_name, comment_text, revision) \
                             VALUES (?, ?, ?, ?) \
                             ON DUPLICATE KEY UPDATE \
                                comment_text = VALUES(comment_text), \
                                revision = VALUES(revision)",
                            (view_name, column_name, comment.as_deref(), rev),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Upsert col comment failed", e))?;

                        tx.exec_drop(
                            "UPDATE engine_catalog_views \
                             SET revision = ?, updated_by = ? \
                             WHERE view_name = ? AND deleted = 0",
                            (rev, updated_by, view_name),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Bump view rev failed", e))?;

                        state_map.insert(view_name.clone(), (rev, false));
                        out.push(AppliedMutationResult {
                            view_name: view_name.clone(),
                            revision: rev,
                            applied: true,
                        });
                    }

                    CatalogMutation::DeleteView { view_name } => {
                        let rev = Self::next_revision(&mut tx).await?;
                        if let Some(&(prev_rev, _)) = state_map.get(view_name) {
                            if rev <= prev_rev {
                                return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                    format!(
                                        "Non-monotonic catalog revision for '{view_name}': allocated {rev} <= existing {prev_rev}"
                                    ),
                                )));
                            }
                        }

                        tx.exec_drop(
                            "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
                            (view_name,),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Delete col comments failed", e))?;

                        // P1-07: Guard ON DUPLICATE KEY UPDATE strictly by `VALUES(revision) > revision`
                        // and verify stored revision equals `rev` even on dual-miss concurrent race.
                        tx.exec_drop(
                            "INSERT INTO engine_catalog_views \
                                (view_name, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                             VALUES (?, '', NULL, '[]', 1, ?, ?) \
                             ON DUPLICATE KEY UPDATE \
                                view_sql = IF(VALUES(revision) > revision, '', view_sql), \
                                deleted = IF(VALUES(revision) > revision, 1, deleted), \
                                view_comment = IF(VALUES(revision) > revision, NULL, view_comment), \
                                depends_on_json = IF(VALUES(revision) > revision, '[]', depends_on_json), \
                                updated_by = IF(VALUES(revision) > revision, VALUES(updated_by), updated_by), \
                                revision = GREATEST(revision, VALUES(revision))",
                            (view_name, rev, updated_by),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Mark view deleted failed", e))?;

                        let stored_rev: Option<i64> = tx
                            .exec_first(
                                "SELECT revision FROM engine_catalog_views WHERE view_name = ?",
                                (view_name,),
                            )
                            .await
                            .map_err(|e| classify_precommit_err("Verify delete revision failed", e))?;
                        if stored_rev != Some(rev) {
                            return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                format!(
                                    "Non-monotonic catalog revision conflict on delete '{view_name}': allocated {rev}, stored {stored_rev:?}"
                                ),
                            )));
                        }

                        state_map.insert(view_name.clone(), (rev, true));
                        out.push(AppliedMutationResult {
                            view_name: view_name.clone(),
                            revision: rev,
                            applied: true,
                        });
                    }

                    CatalogMutation::RenameView {
                        old_name,
                        new_name,
                        new_view_sql,
                        depends_on,
                        expected_base_rev,
                    } => {
                        let Some(&(old_prev_rev, old_deleted)) = state_map.get(old_name) else {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{old_name}\" does not exist"),
                            )));
                        };
                        if old_deleted {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{old_name}\" was deleted"),
                            )));
                        }
                        if let Some(&(_, false)) = state_map.get(new_name) {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View with name \"{new_name}\" already exists!"),
                            )));
                        }
                        // P0-04 / P1-02: Verify writer's base revision for `old_name` so a stale pod
                        // refreshes to D2 before renaming AND cannot drop D2 or its comments!
                        if let Some(exp) = expected_base_rev {
                            let base_rev = initial_revs.get(old_name).copied().unwrap_or(old_prev_rev);
                            if base_rev != *exp {
                                return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                    format!(
                                        "STALE_BASE_REV: view '{old_name}' expected rev {exp}, authoritative rev {base_rev}"
                                    ),
                                )));
                            }
                        }

                        // Read authoritative source comment & column comments inside this FOR UPDATE tx
                        let src_row: Option<(Option<String>,)> = tx
                            .exec_first(
                                "SELECT view_comment \
                                 FROM engine_catalog_views \
                                 WHERE view_name = ? AND deleted = 0",
                                (old_name,),
                            )
                            .await
                            .map_err(|e| classify_precommit_err("Read rename source view failed", e))?;
                        let Some((auth_comment,)) = src_row else {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{old_name}\" does not exist"),
                            )));
                        };
                        let auth_deps_json =
                            serde_json::to_string(depends_on).unwrap_or_else(|_| "[]".to_string());
                        let auth_col_comments: Vec<(String, String)> = tx
                            .exec(
                                "SELECT column_name, comment_text \
                                 FROM engine_catalog_column_comments \
                                 WHERE view_name = ? AND comment_text IS NOT NULL \
                                 ORDER BY column_name",
                                (old_name,),
                            )
                            .await
                            .map_err(|e| classify_precommit_err("Read rename source col comments failed", e))?;

                        let rev_new = Self::next_revision(&mut tx).await?;
                        let new_existing = state_map.get(new_name).copied();
                        if let Some((new_prev_rev, _)) = new_existing {
                            if rev_new <= new_prev_rev {
                                return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                    format!(
                                        "Non-monotonic catalog revision for '{new_name}': allocated {rev_new} <= existing {new_prev_rev}"
                                    ),
                                )));
                            }
                        }

                        match new_existing {
                            None => {
                                if let Err(e) = tx
                                    .exec_drop(
                                        "INSERT INTO engine_catalog_views \
                                            (view_name, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                                         VALUES (?, ?, ?, ?, 0, ?, ?)",
                                        (
                                            new_name,
                                            new_view_sql,
                                            auth_comment.as_deref(),
                                            &auth_deps_json,
                                            rev_new,
                                            updated_by,
                                        ),
                                    )
                                    .await
                                {
                                    let emsg = e.to_string();
                                    if emsg.contains("1062") || emsg.contains("Duplicate entry") {
                                        return Err(TxAttemptError::Fatal(
                                            FlightSqlError::InvalidArgument(format!(
                                                "Catalog Error: View with name \"{new_name}\" already exists!"
                                            )),
                                        ));
                                    }
                                    return Err(classify_precommit_err("Insert rename target failed", e));
                                }
                            }
                            Some((new_prev_rev, true)) => {
                                tx.exec_drop(
                                    "UPDATE engine_catalog_views \
                                     SET view_sql = ?, view_comment = ?, depends_on_json = ?, deleted = 0, revision = ?, updated_by = ? \
                                     WHERE view_name = ? AND deleted = 1 AND revision = ?",
                                    (
                                        new_view_sql,
                                        auth_comment.as_deref(),
                                        &auth_deps_json,
                                        rev_new,
                                        updated_by,
                                        new_name,
                                        new_prev_rev,
                                    ),
                                )
                                .await
                                .map_err(|e| classify_precommit_err("Revive rename target failed", e))?;
                                if tx.affected_rows() != 1 {
                                    return Err(TxAttemptError::Fatal(
                                        FlightSqlError::InvalidArgument(format!(
                                            "Catalog Error: View with name \"{new_name}\" already exists!"
                                        )),
                                    ));
                                }
                            }
                            Some((_, false)) => unreachable!(),
                        }

                        // Move authoritative column comments to `new_name`
                        tx.exec_drop(
                            "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
                            (new_name,),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Clear rename target col comments failed", e))?;
                        for (col_name, ctext) in &auth_col_comments {
                            tx.exec_drop(
                                "INSERT INTO engine_catalog_column_comments \
                                    (view_name, column_name, comment_text, revision) \
                                 VALUES (?, ?, ?, ?)",
                                (new_name, col_name, ctext, rev_new),
                            )
                            .await
                            .map_err(|e| classify_precommit_err("Copy rename col comment failed", e))?;
                        }

                        // Tombstone `old_name` atomically in the SAME transaction
                        let rev_old = Self::next_revision(&mut tx).await?;
                        if rev_old <= old_prev_rev {
                            return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                format!(
                                    "Non-monotonic catalog revision for '{old_name}': allocated {rev_old} <= existing {old_prev_rev}"
                                ),
                            )));
                        }
                        tx.exec_drop(
                            "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
                            (old_name,),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Delete renamed source col comments failed", e))?;
                        tx.exec_drop(
                            "UPDATE engine_catalog_views \
                             SET view_sql = '', view_comment = NULL, depends_on_json = '[]', deleted = 1, revision = ?, updated_by = ? \
                             WHERE view_name = ? AND deleted = 0",
                            (rev_old, updated_by, old_name),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Tombstone renamed source failed", e))?;

                        state_map.insert(new_name.clone(), (rev_new, false));
                        state_map.insert(old_name.clone(), (rev_old, true));
                        out.push(AppliedMutationResult {
                            view_name: new_name.clone(),
                            revision: rev_new,
                            applied: true,
                        });
                        out.push(AppliedMutationResult {
                            view_name: old_name.clone(),
                            revision: rev_old,
                            applied: true,
                        });
                    }
                }
            }

            // P1-03: Commit failures are NEVER blindly retried because DB commit state is ambiguous
            tx.commit().await.map_err(|e| {
                TxAttemptError::Fatal(FlightSqlError::CatalogStore(format!(
                    "Commit apply_mutations failed (ambiguous commit state; not retried): {e}"
                )))
            })?;

            Ok(out)
        })
        .await?;

        if let Some(max_rev) = assigned.iter().filter(|r| r.applied).map(|r| r.revision).max() {
            self.maybe_prune_rev_alloc(max_rev);
        }
        Ok(assigned)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_precommit_retryable_classification() {
        // Pre-commit contention errors ARE retryable
        assert!(is_precommit_retryable_db_error(
            "Server error: `ERROR 4012 (25000): Statement timeout occurred`"
        ));
        assert!(is_precommit_retryable_db_error(
            "Server error: `ERROR 1205 (HY000): Lock wait timeout exceeded`"
        ));
        assert!(is_precommit_retryable_db_error(
            "Server error: `ERROR 6325 (HY000): ob clog disk hang`"
        ));
        assert!(is_precommit_retryable_db_error(
            "Deadlock found when trying to get lock"
        ));

        // Ambiguous connection-drop / syntax errors MUST NOT be blindly retried (P1-03)
        assert!(!is_precommit_retryable_db_error(
            "Lost connection to MySQL server during query (2013)"
        ));
        assert!(!is_precommit_retryable_db_error(
            "MySQL server has gone away (2006)"
        ));
        assert!(!is_precommit_retryable_db_error(
            "ERROR 1064 (42000): You have an error in your SQL syntax"
        ));
        assert!(!is_precommit_retryable_db_error("Access denied for user"));
    }
}

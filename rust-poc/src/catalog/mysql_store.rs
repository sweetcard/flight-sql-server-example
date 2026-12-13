mod controlled;
use super::publish;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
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
    verify_only: bool,
    /// Last revision threshold at which background `rev_alloc` pruning was scheduled (P2-01).
    last_pruned_rev: AtomicI64,
}

type ViewRow = (
    String,
    String,
    Option<String>,
    String,
    i8,
    i64,
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
);
fn schema_err(e: mysql_async::Error) -> FlightSqlError {
    FlightSqlError::CatalogStore(format!("Catalog schema failed: {e}"))
}
async fn ensure_order(c: &mut mysql_async::Conn, auto: bool) -> Result<(), FlightSqlError> {
    let version: String = c
        .query_first("SELECT CONCAT(VERSION(),@@version_comment)")
        .await
        .map_err(schema_err)?
        .ok_or_else(|| FlightSqlError::CatalogStore("No DB version".into()))?;
    if !version.to_ascii_lowercase().contains("oceanbase") {
        return Ok(());
    }
    for pass in 0..2 {
        let row: Option<(String, String)> = c
            .query_first("SHOW CREATE TABLE engine_catalog_rev_alloc")
            .await
            .map_err(schema_err)?;
        if row.is_some_and(|(_, sql)| {
            sql.to_ascii_uppercase()
                .split_whitespace()
                .collect::<String>()
                .contains("AUTO_INCREMENT_MODE='ORDER'")
        }) {
            return Ok(());
        }
        if !auto || pass == 1 {
            break;
        }
        c.query_drop("ALTER TABLE engine_catalog_rev_alloc AUTO_INCREMENT_MODE = 'ORDER'")
            .await
            .map_err(schema_err)?;
    }
    Err(FlightSqlError::CatalogStore(
        "OceanBase requires AUTO_INCREMENT_MODE = 'ORDER'".into(),
    ))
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
    pub fn from_url(url: &str, min: usize, max: usize, verify_only: bool) -> Result<Self, FlightSqlError> {
        let opts = Opts::from_url(url)
            .map_err(|_| FlightSqlError::CatalogStore("Invalid CATALOG_MYSQL_URL".into()))?;
        let constraints = PoolConstraints::new(min, max)
            .ok_or_else(|| FlightSqlError::CatalogStore("Invalid MySQL pool constraints".into()))?;
        let pool_opts = PoolOpts::default().with_constraints(constraints);
        let builder = mysql_async::OptsBuilder::from_opts(opts).pool_opts(pool_opts);
        let pool = Pool::new(builder);
        Ok(Self {
            pool,
            verify_only,
            last_pruned_rev: AtomicI64::new(0),
        })
    }

    /// Deliberately isolated from every migration, advisory lock and data repair.
    async fn verify_schema(conn: &mut mysql_async::Conn) -> Result<(), FlightSqlError> {
        let fail = |msg: String| FlightSqlError::CatalogStore(format!("verify-only: {msg}"));
        const ALLOC: &str = "engine_catalog_rev_alloc";
        const VIEWS: &str = "engine_catalog_views";
        const RECEIPTS: &str = "engine_catalog_publish_receipts";
        const COMMENTS: &str = "engine_catalog_column_comments";
        let tables: Vec<(String, String)> = conn.query(
            "SELECT TABLE_NAME, TABLE_COLLATION FROM information_schema.TABLES
             WHERE TABLE_SCHEMA=DATABASE() AND TABLE_TYPE='BASE TABLE'
             AND TABLE_NAME IN ('engine_catalog_rev_alloc','engine_catalog_views','engine_catalog_column_comments','engine_catalog_publish_receipts')"
        ).await.map_err(|e| fail(e.to_string()))?;
        for table in [ALLOC, VIEWS, COMMENTS, RECEIPTS] {
            if !tables.iter().any(|(t,c)| t == table && (table == ALLOC || c == "utf8mb4_bin")) {
                return Err(fail(format!("missing table or incorrect collation: {table}")));
            }
        }
        type Column = (String, String, String, String, Option<String>, String, String);
        let columns: Vec<Column> = conn.query(
            "SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, IS_NULLABLE, COLLATION_NAME, COLUMN_TYPE, EXTRA
             FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE()
             AND TABLE_NAME IN ('engine_catalog_rev_alloc','engine_catalog_views','engine_catalog_column_comments','engine_catalog_publish_receipts')"
        ).await.map_err(|e| fail(e.to_string()))?;
        for (table, name, ty, nullable) in [
            (VIEWS, "publish_gen", "bigint", false),
            (VIEWS, "definition_digest", "varchar(64)", true),
            (VIEWS, "manifest_digest", "varchar(128)", true),
            (VIEWS, "allowed_manifest_uris", "mediumtext", true),
            (RECEIPTS, "request_id", "varchar(128)", false),
            (RECEIPTS, "attempt_id", "varchar(128)", false),
            (RECEIPTS, "target_view_name", "varchar(255)", false),
            (RECEIPTS, "canonical_key", "varchar(255)", false),
            (RECEIPTS, "request_digest", "varchar(128)", false),
            (RECEIPTS, "status", "varchar(32)", false),
            (RECEIPTS, "committed_rev", "bigint", false),
            (RECEIPTS, "previous_rev", "bigint", false),
            (RECEIPTS, "previous_publish_gen", "bigint", false),
            (RECEIPTS, "new_publish_gen", "bigint", false),
            (RECEIPTS, "definition_digest", "varchar(64)", true),
            (RECEIPTS, "manifest_digest", "varchar(128)", true),
            (RECEIPTS, "updated_by", "varchar(64)", false),
            (RECEIPTS, "created_at", "timestamp", false),
            (ALLOC, "rev", "bigint", false),
            (VIEWS, "view_name", "varchar(255)", false),
            (VIEWS, "canonical_key", "varchar(255)", true),
            (VIEWS, "view_sql", "longtext", false),
            (VIEWS, "view_comment", "text", true),
            (VIEWS, "depends_on_json", "text", false),
            (VIEWS, "deleted", "tinyint", false),
            (VIEWS, "revision", "bigint", false),
            (VIEWS, "updated_by", "varchar(64)", false),
            (VIEWS, "updated_at", "timestamp", false),
            (COMMENTS, "view_name", "varchar(255)", false),
            (COMMENTS, "column_name", "varchar(255)", false),
            (COMMENTS, "comment_text", "text", true),
            (COMMENTS, "revision", "bigint", false),
            (COMMENTS, "updated_at", "timestamp", false),
        ] {
            let valid = columns.iter().any(|(t,n,dt,null,coll,ct,extra)| {
                let actual = if dt == "varchar" {ct} else {dt};
                t == table && n == name && actual == ty && !ct.contains("unsigned")
                    && (null == "YES") == nullable
                    && (!matches!(dt.as_str(), "varchar" | "text" | "longtext" | "mediumtext")
                        || coll.as_deref() == Some("utf8mb4_bin"))
                    && (table != ALLOC || extra.contains("auto_increment"))
            });
            if !valid { return Err(fail(format!("missing or incompatible column {table}.{name}"))); }
        }
        let indexes: Vec<(String, String, i64, String, Option<i64>)> = conn.query(
            "SELECT TABLE_NAME, INDEX_NAME, NON_UNIQUE, COLUMN_NAME, SUB_PART
             FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE()
             AND TABLE_NAME IN ('engine_catalog_rev_alloc','engine_catalog_views','engine_catalog_column_comments','engine_catalog_publish_receipts')
             ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX"
        ).await.map_err(|e| fail(e.to_string()))?;
        for (table, index, non_unique, expected) in [
            (ALLOC, "PRIMARY", 0, &["rev"][..]),
            (RECEIPTS, "PRIMARY", 0, &["request_id"]),
            (
                RECEIPTS,
                "idx_publish_receipts_target_digest",
                1,
                &["canonical_key", "request_digest"],
            ),
            (
                RECEIPTS,
                "idx_publish_receipts_created_at",
                1,
                &["created_at"],
            ),
            (VIEWS, "PRIMARY", 0, &["view_name"]),
            (VIEWS, "uk_views_canonical_key", 0, &["canonical_key"]),
            (VIEWS, "idx_views_revision", 1, &["revision"]),
            (COMMENTS, "PRIMARY", 0, &["view_name", "column_name"]),
            (COMMENTS, "idx_col_comments_revision", 1, &["revision"]),
        ] {
            let actual = indexes.iter().filter(|(t,i, ..)| t == table && i == index)
                .map(|(_,_,u,c,part)| (*u, c.as_str(), *part));
            if !actual.eq(expected.iter().map(|c| (non_unique, *c, None))) {
                return Err(fail(format!("missing or incompatible index {table}.{index}")));
            }
        }
        // Compare both watermarks in one statement so concurrent catalog writes
        // cannot give the allocator and the view table different snapshots.
        let missing: Option<u64> = conn.query_first(
            "SELECT COUNT(*) FROM engine_catalog_views WHERE deleted = 0 AND canonical_key IS NULL"
        ).await.map_err(|e| fail(e.to_string()))?;
        if missing != Some(0) {
            return Err(fail("active views with NULL canonical_key".into()));
        }
        let watermarks: Option<(i64, i64)> = conn.query_first(
            "SELECT COALESCE(MAX(rev), 0),
                    (SELECT COALESCE(MAX(revision), 0) FROM engine_catalog_views)
             FROM engine_catalog_rev_alloc"
        ).await.map_err(|e| fail(e.to_string()))?;
        if !watermarks.is_some_and(|(allocated, required)| allocated >= required) {
            return Err(fail("engine_catalog_rev_alloc behind view revisions".into()));
        }
        let missing:Option<u64>=conn.query_first("SELECT COUNT(*) FROM engine_catalog_views WHERE deleted=0 AND definition_digest IS NULL").await.map_err(schema_err)?;
        if missing != Some(0) {
            return Err(fail("active views with NULL definition_digest".into()));
        }
        ensure_order(conn, false).await?;
        tracing::info!("verify-only catalog schema verified");
        Ok(())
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
    ) -> Result<Vec<ViewRow>, FlightSqlError> {
        let mut out = Vec::new();
        for chunk in view_names.chunks(200) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "SELECT view_name, view_sql, view_comment, depends_on_json, deleted, revision, publish_gen, definition_digest, manifest_digest, allowed_manifest_uris \
                 FROM engine_catalog_views \
                 WHERE view_name IN ({placeholders}) \
                 ORDER BY revision ASC"
            );
            let params: Vec<mysql_async::Value> = chunk
                .iter()
                .map(|s| mysql_async::Value::from(s.as_str()))
                .collect();
            let mut rows: Vec<ViewRow> = tx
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
    async fn lookup(&self, q: &publish::Lookup) -> publish::Result<Option<publish::Receipt>> {
        controlled::lookup(&mut self.pool.get_conn().await?, q, false).await
    }
    async fn controlled(
        &self,
        i: &publish::Intent,
        by: &str,
    ) -> publish::Result<(publish::Receipt, bool)> {
        controlled::commit(self, i, by).await
    }
    async fn ensure_schema(&self) -> Result<(), FlightSqlError> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("MySQL connect failed: {e}")))?;

        if self.verify_only {
            return Self::verify_schema(&mut conn).await;
        }

        // FA-P1-10: Strictly serialize concurrent pod startup DDL migrations via MySQL/OceanBase
        // advisory lock; fail closed if lock acquisition times out (`0`), fails (`None`), or errors!
        let got_lock: Option<i64> = conn
            .query_first("SELECT GET_LOCK('flight_catalog_schema_migrate', 120)")
            .await
            .map_err(|e| {
                FlightSqlError::CatalogStore(format!(
                    "Acquire catalog schema migration lock failed: {e}"
                ))
            })?;
        if got_lock != Some(1) {
            return Err(FlightSqlError::CatalogStore(format!(
                "Failed to acquire exclusive catalog schema migration lock (GET_LOCK returned {got_lock:?})"
            )));
        }

        let init_res: Result<(), FlightSqlError> = async {
            // The DBA bootstrap and automatic creation share one DDL source.
            for ddl in include_str!("../../migrations/catalog_v2_schema.sql")
                .split(';').map(str::trim).filter(|sql| !sql.is_empty())
            {
                conn.query_drop(ddl).await.map_err(|e| {
                    FlightSqlError::CatalogStore(format!("Create catalog table failed: {e}"))
                })?;
            }

            let present:Vec<String>=conn.query("SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='engine_catalog_views'").await.map_err(schema_err)?;
            for spec in [
                "publish_gen BIGINT NOT NULL DEFAULT 0",
                "definition_digest VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL",
                "manifest_digest VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL",
                "allowed_manifest_uris MEDIUMTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL",
            ] {
                if !present.iter().any(|k|Some(k.as_str())==spec.split_whitespace().next()){
                    conn.query_drop(format!("ALTER TABLE engine_catalog_views ADD COLUMN {spec}")).await.map_err(schema_err)?;
                }
            }
            ensure_order(&mut conn,true).await?;
            // Inspect existing columns & FULL-LENGTH index compositions strictly (FA-P1-10: SUB_PART must be NULL!)
            let existing_stats: Vec<(String, i64, String, Option<i64>)> = conn
                .query(
                    "SELECT INDEX_NAME, NON_UNIQUE, COLUMN_NAME, SUB_PART \
                     FROM information_schema.STATISTICS \
                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'engine_catalog_views' \
                     ORDER BY INDEX_NAME, SEQ_IN_INDEX",
                )
                .await
                .map_err(|e| {
                    FlightSqlError::CatalogStore(format!("Inspect catalog indexes failed: {e}"))
                })?;
            let has_idx = |name: &str| {
                existing_stats
                    .iter()
                    .any(|(idx, _, _, _)| idx.eq_ignore_ascii_case(name))
            };
            let uk_cols: Vec<(i64, String, Option<i64>)> = existing_stats
                .iter()
                .filter(|(idx, _, _, _)| idx.eq_ignore_ascii_case("uk_views_canonical_key"))
                .map(|(_, non_uniq, col, sub_part)| {
                    (*non_uniq, col.to_ascii_lowercase(), *sub_part)
                })
                .collect();

            if !has_idx("idx_views_updated_at") {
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
            }

            // FA-P1-10: Detect pre-existing ASCII case-colliding OR trailing-space view_name rows
            // BEFORE adding `uk_views_canonical_key` or migrating collations!
            let existing_names: Vec<String> = conn
                .query("SELECT view_name FROM engine_catalog_views")
                .await
                .map_err(|e| {
                    FlightSqlError::CatalogStore(format!("Scan existing view names failed: {e}"))
                })?;
            let mut seen_canonical: HashMap<String, String> =
                HashMap::with_capacity(existing_names.len());
            for name in &existing_names {
                if name.ends_with(' ') {
                    return Err(FlightSqlError::CatalogStore(format!(
                        "Unsupported pre-existing view_name '{name}' ends with ASCII space (conflicts with MySQL/OceanBase PAD SPACE collation)"
                    )));
                }
                let ckey = crate::catalog::canonical_view_key(name);
                if let Some(prev) = seen_canonical.insert(ckey, name.clone()) {
                    return Err(FlightSqlError::CatalogStore(format!(
                        "Conflicting case-variant views in engine_catalog_views: '{prev}' vs '{name}' (DuckDB identifiers are ASCII case-insensitive)"
                    )));
                }
            }

            // FA-P1-10: Also scan child `engine_catalog_column_comments` keys for trailing ASCII space
            // so pre-existing child rows cannot collide under MySQL/OceanBase PAD SPACE collation!
            let existing_child_keys: Vec<(String, String)> = conn
                .query("SELECT view_name, column_name FROM engine_catalog_column_comments")
                .await
                .map_err(|e| {
                    FlightSqlError::CatalogStore(format!(
                        "Scan existing column comment keys failed: {e}"
                    ))
                })?;
            for (cv, cc) in &existing_child_keys {
                if cv.ends_with(' ') || cc.ends_with(' ') {
                    return Err(FlightSqlError::CatalogStore(format!(
                        "Unsupported pre-existing column comment key ('{cv}', '{cc}') ends with ASCII space (conflicts with MySQL/OceanBase PAD SPACE collation)"
                    )));
                }
            }

            let col_info: Vec<(String, String, Option<String>)> = conn
                .query(
                    "SELECT TABLE_NAME, COLUMN_NAME, COLLATION_NAME \
                     FROM information_schema.COLUMNS \
                     WHERE TABLE_SCHEMA = DATABASE() \
                       AND TABLE_NAME IN ('engine_catalog_views', 'engine_catalog_column_comments') \
                       AND COLUMN_NAME IN ('view_name', 'column_name', 'canonical_key')",
                )
                .await
                .map_err(|e| {
                    FlightSqlError::CatalogStore(format!("Inspect catalog column collations failed: {e}"))
                })?;
            let has_canonical_col = col_info.iter().any(|(t, c, _)| {
                t.eq_ignore_ascii_case("engine_catalog_views")
                    && c.eq_ignore_ascii_case("canonical_key")
            });

            if !has_canonical_col {
                if let Err(e) = conn
                    .query_drop(
                        "ALTER TABLE engine_catalog_views \
                         ADD COLUMN canonical_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL",
                    )
                    .await
                {
                    let msg = e.to_string();
                    if !msg.contains("1060") && !msg.contains("Duplicate column") {
                        return Err(FlightSqlError::CatalogStore(format!(
                            "Add canonical_key column failed: {e}"
                        )));
                    }
                }
            }

            // FA-P1-10: Upgrade ALL key columns (including `canonical_key`!) to `utf8mb4_bin`;
            // fail closed on migration error so misconfigured collations are NEVER silently tolerated!
            for (tbl, col, coll) in &col_info {
                if coll.as_deref() != Some("utf8mb4_bin") {
                    let nullability = if col.eq_ignore_ascii_case("canonical_key") {
                        "NULL"
                    } else {
                        "NOT NULL"
                    };
                    let alter_sql = format!(
                        "ALTER TABLE {tbl} MODIFY COLUMN {col} VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin {nullability}"
                    );
                    conn.query_drop(&alter_sql).await.map_err(|e| {
                        FlightSqlError::CatalogStore(format!(
                            "Failed to migrate {tbl}.{col} collation from {coll:?} to utf8mb4_bin: {e}"
                        ))
                    })?;
                    tracing::info!(
                        table = %tbl,
                        column = %col,
                        "Migrated catalog key column collation to utf8mb4_bin"
                    );
                }
            }

            // Backfill EVERY NULL or mismatched canonical_key row using Rust's exact ASCII canonical_view_key!
            let all_key_rows: Vec<(String, Option<String>)> = conn
                .query("SELECT view_name, canonical_key FROM engine_catalog_views")
                .await
                .map_err(|e| {
                    FlightSqlError::CatalogStore(format!("Scan canonical_key rows failed: {e}"))
                })?;
            for (vname, existing_ckey) in all_key_rows {
                let expected_ckey = crate::catalog::canonical_view_key(&vname);
                if existing_ckey.as_deref() != Some(expected_ckey.as_str()) {
                    conn.exec_drop(
                        "UPDATE engine_catalog_views SET canonical_key = ? WHERE view_name = ?",
                        (&expected_ckey, &vname),
                    )
                    .await
                    .map_err(|e| {
                        FlightSqlError::CatalogStore(format!(
                            "Backfill canonical_key for '{vname}' failed: {e}"
                        ))
                    })?;
                }
            }

            if uk_cols.is_empty() {
                if let Err(e) = conn
                    .query_drop(
                        "ALTER TABLE engine_catalog_views ADD UNIQUE INDEX uk_views_canonical_key (canonical_key)",
                    )
                    .await
                {
                    let msg = e.to_string();
                    if !msg.contains("1061") && !msg.contains("Duplicate key name") {
                        return Err(FlightSqlError::CatalogStore(format!(
                            "Add uk_views_canonical_key unique index failed: {e}"
                        )));
                    }
                }
            } else if uk_cols != vec![(0i64, "canonical_key".to_string(), None)] {
                return Err(FlightSqlError::CatalogStore(format!(
                    "Existing index uk_views_canonical_key has invalid composition {uk_cols:?} (expected full-length unique single-column (canonical_key) with SUB_PART=NULL)"
                )));
            }

            if let Ok(Some(sql_mode)) = conn.query_first::<String, _>("SELECT @@sql_mode").await {
                if !sql_mode.contains("STRICT_ALL_TABLES") && !sql_mode.contains("STRICT_TRANS_TABLES") {
                    tracing::warn!(
                        sql_mode = %sql_mode,
                        "Catalog DB sql_mode is non-strict; Rust pre-flight capacity validation and strict INSERT remain active"
                    );
                }
            }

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
        .await;

        let _ = conn
            .query_drop("SELECT RELEASE_LOCK('flight_catalog_schema_migrate')")
            .await;

        init_res
    }

    async fn backfill(&self, rows: Vec<(String, i64, String)>) -> Result<(), FlightSqlError> {
        if rows.is_empty() {
            return Ok(());
        }
        if self.verify_only {
            return Err(FlightSqlError::CatalogStore(
                "Missing definition_digest".into(),
            ));
        }
        let mut conn = self.pool.get_conn().await.map_err(schema_err)?;
        if conn
            .query_first::<i64, _>("SELECT GET_LOCK('flight_catalog_schema_migrate',120)")
            .await
            .map_err(schema_err)?
            != Some(1)
        {
            return Err(FlightSqlError::CatalogStore("Backfill lock failed".into()));
        }
        let res=async {
            let mut tx=conn.start_transaction(TxOpts::default()).await.map_err(schema_err)?;
            for (name,rev,digest) in rows {
                tx.exec_drop("UPDATE engine_catalog_views SET definition_digest=?,updated_at=updated_at WHERE view_name=? AND revision=? AND deleted=0 AND definition_digest IS NULL",(&digest,&name,rev)).await.map_err(schema_err)?;
                if tx.affected_rows()!=1 && tx.exec_first::<String,_,_>("SELECT definition_digest FROM engine_catalog_views WHERE view_name=? AND revision=? AND deleted=0 FOR UPDATE",(&name,rev)).await.map_err(schema_err)?.as_ref()!=Some(&digest){
                    return Err(FlightSqlError::CatalogStore("Revision or digest changed during backfill".into()));
                }
            }
            tx.commit().await.map_err(schema_err)
        }.await;
        conn.query_drop("SELECT RELEASE_LOCK('flight_catalog_schema_migrate')")
            .await
            .map_err(schema_err)?;
        res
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
        let rows: Vec<ViewRow> = tx
            .query(
                "SELECT view_name, view_sql, view_comment, depends_on_json, deleted, revision, publish_gen, definition_digest, manifest_digest, allowed_manifest_uris \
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
        for (
            view_name,
            view_sql,
            view_comment,
            deps_json,
            deleted,
            revision,
            publish_gen,
            definition_digest,
            manifest_digest,
            uris,
        ) in rows
        {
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
                publish_gen,
                definition_digest,
                manifest_digest,
                allowed_manifest_uris: uris
                    .map(|j| serde_json::from_str(&j))
                    .transpose()
                    .map_err(|_| FlightSqlError::CatalogStore("Malformed manifest".into()))?,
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
            .filter(|(name, rev)| {
                let ckey = crate::catalog::canonical_view_key(name);
                let seen = applied_revs
                    .get(&ckey)
                    .or_else(|| applied_revs.get(name))
                    .copied()
                    .unwrap_or(0);
                *rev > seen
            })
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
        for (
            view_name,
            view_sql,
            view_comment,
            deps_json,
            deleted,
            revision,
            publish_gen,
            definition_digest,
            manifest_digest,
            uris,
        ) in unseen_rows
        {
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
                publish_gen,
                definition_digest,
                manifest_digest,
                allowed_manifest_uris: uris
                    .map(|j| serde_json::from_str(&j))
                    .transpose()
                    .map_err(|_| FlightSqlError::CatalogStore("Malformed manifest".into()))?,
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

        // FA-P1-10: Strictly validate field capacities BEFORE touching MySQL/OceanBase so
        // silent column truncation (even under non-strict SQL modes) is impossible!
        validate_mysql_mutation_capacities(mutations)?;

        // Deterministic sorted canonical keys prevent cross-rename deadlocks AND handle case variants (FA-P1-10).
        let target_canonical: Vec<String> = mutations
            .iter()
            .flat_map(|m| m.affected_view_names())
            .map(crate::catalog::canonical_view_key)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        let assigned = retry_catalog_tx("apply_mutations", || async {
            let mut tx = self
                .pool
                .start_transaction(TxOpts::default())
                .await
                .map_err(|e| classify_precommit_err("Start TX failed", e))?;

            // FA-P1-10: Lock all target view rows via the `utf8mb4_bin` `canonical_key` unique index.
            // Separately lock any external-writer rows with `canonical_key IS NULL` and match them in
            // Rust with `canonical_view_key()` (NEVER relying on SQL `LOWER()`, which folds Unicode
            // accents like `É` -> `é` differently from DuckDB's ASCII-only `StringUtil::CIEquals`!).
            let target_set: HashSet<&str> = target_canonical.iter().map(|s| s.as_str()).collect();
            let placeholders = vec!["?"; target_canonical.len()].join(",");
            let lock_sql = format!(
                "SELECT view_name, revision, deleted \
                 FROM engine_catalog_views \
                 WHERE canonical_key IN ({placeholders}) \
                 ORDER BY view_name ASC \
                 FOR UPDATE"
            );
            let lock_params: Vec<mysql_async::Value> = target_canonical
                .iter()
                .map(|s| mysql_async::Value::from(s.as_str()))
                .collect();
            let mut locked_rows: Vec<(String, i64, i8)> = tx
                .exec(&lock_sql, mysql_async::Params::Positional(lock_params))
                .await
                .map_err(|e| classify_precommit_err("Lock view rows failed", e))?;

            let null_key_rows: Vec<(String, i64, i8)> = tx
                .query(
                    "SELECT view_name, revision, deleted \
                     FROM engine_catalog_views \
                     WHERE canonical_key IS NULL \
                     ORDER BY view_name ASC \
                     FOR UPDATE",
                )
                .await
                .map_err(|e| classify_precommit_err("Lock unkeyed view rows failed", e))?;
            for row in null_key_rows {
                let ckey = crate::catalog::canonical_view_key(&row.0);
                if target_set.contains(ckey.as_str()) {
                    locked_rows.push(row);
                }
            }

            // Canonical key -> (stored_pk_name, revision, deleted)
            let mut state_map: HashMap<String, (String, i64, bool)> = HashMap::new();
            for (stored_name, rev, del) in locked_rows {
                let ckey = crate::catalog::canonical_view_key(&stored_name);
                if let Some((prev_pk, _, _)) =
                    state_map.insert(ckey, (stored_name.clone(), rev, del != 0))
                {
                    return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(format!(
                        "Conflicting case-variant rows in engine_catalog_views: '{prev_pk}' vs '{stored_name}'"
                    ))));
                }
            }

            // Preserve pre-batch authoritative revisions keyed by canonical key!
            let initial_revs: HashMap<String, i64> = state_map
                .iter()
                .map(|(k, (_, rev, _))| (k.clone(), *rev))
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
                        let ckey = crate::catalog::canonical_view_key(view_name);
                        let existing = state_map.get(&ckey).cloned();
                        let deps_json =
                            serde_json::to_string(depends_on).unwrap_or_else(|_| "[]".to_string());
                        let mut pk_name = existing
                            .as_ref()
                            .map(|(pk, _, _)| pk.clone())
                            .unwrap_or_else(|| view_name.clone());

                        // P1-02: Enforce authoritative pre-state for CreateStrict / CreateIfNotExists
                        if let Some((ref existing_pk, existing_rev, false)) = existing {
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
                                        view_name: existing_pk.clone(),
                                        revision: existing_rev,
                                        applied: false,
                                    });
                                    continue;
                                }
                                UpsertMode::Replace => {}
                            }
                        }

                        let rev = Self::next_revision(&mut tx).await?;
                        if let Some((_, prev_rev, _)) = existing {
                            if rev <= prev_rev {
                                return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                    format!(
                                        "Non-monotonic catalog revision for '{view_name}': allocated {rev} <= existing {prev_rev}"
                                    ),
                                )));
                            }
                        }

                        match mode {
                            UpsertMode::CreateStrict => match existing {
                                None => {
                                    if let Err(e) = tx
                                        .exec_drop(
                                            "INSERT INTO engine_catalog_views \
                                                (view_name, canonical_key, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                                             VALUES (?, ?, ?, ?, ?, 0, ?, ?)",
                                            (
                                                &pk_name,
                                                &ckey,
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
                                Some((ref existing_pk, prev_rev, true)) => {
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
                                            existing_pk,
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
                                Some((_, _, false)) => unreachable!(),
                            },

                            UpsertMode::CreateIfNotExists => match existing {
                                None => {
                                    // FA-P1-10: Strict INSERT (NO `INSERT IGNORE`) so truncation/constraint errors
                                    // are NEVER silently masked; catch ONLY duplicate key (1062) on PK or `uk_views_canonical_key`!
                                    if let Err(e) = tx
                                        .exec_drop(
                                            "INSERT INTO engine_catalog_views \
                                                (view_name, canonical_key, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                                             VALUES (?, ?, ?, ?, ?, 0, ?, ?)",
                                            (
                                                &pk_name,
                                                &ckey,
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
                                            let cur_row: Option<(String, i64, i8)> = tx
                                                .exec_first(
                                                    "SELECT view_name, revision, deleted FROM engine_catalog_views WHERE canonical_key = ?",
                                                    (&ckey,),
                                                )
                                                .await
                                                .map_err(|e2| {
                                                    classify_precommit_err(
                                                        "Read existing view rev failed",
                                                        e2,
                                                    )
                                                })?;
                                            match cur_row {
                                                Some((cur_name, cur_rev, 0))
                                                    if crate::catalog::canonical_view_key(&cur_name) == ckey =>
                                                {
                                                    out.push(AppliedMutationResult {
                                                        view_name: cur_name,
                                                        revision: cur_rev,
                                                        applied: false,
                                                    });
                                                    continue;
                                                }
                                                other => {
                                                    return Err(TxAttemptError::Fatal(
                                                        FlightSqlError::CatalogStore(format!(
                                                            "Duplicate key on CREATE VIEW IF NOT EXISTS '{pk_name}' did not match an active canonical view (found {other:?})"
                                                        )),
                                                    ));
                                                }
                                            }
                                        }
                                        return Err(classify_precommit_err(
                                            "Insert if-not-exists view failed",
                                            e,
                                        ));
                                    }
                                }
                                Some((ref existing_pk, prev_rev, true)) => {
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
                                            existing_pk,
                                            prev_rev,
                                        ),
                                    )
                                    .await
                                    .map_err(|e| classify_precommit_err("Revive view if-not-exists failed", e))?;
                                    if tx.affected_rows() == 0 {
                                        out.push(AppliedMutationResult {
                                            view_name: existing_pk.clone(),
                                            revision: prev_rev,
                                            applied: false,
                                        });
                                        continue;
                                    }
                                }
                                Some((_, _, false)) => unreachable!(),
                            },

                            UpsertMode::Replace => {
                                tx.exec_drop(
                                    "INSERT INTO engine_catalog_views \
                                        (view_name, canonical_key, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                                     VALUES (?, ?, ?, ?, ?, 0, ?, ?) \
                                     ON DUPLICATE KEY UPDATE \
                                        canonical_key = COALESCE(canonical_key, VALUES(canonical_key)), \
                                        view_sql = IF(VALUES(revision) > revision, VALUES(view_sql), view_sql), \
                                        view_comment = IF(VALUES(revision) > revision, VALUES(view_comment), view_comment), \
                                        depends_on_json = IF(VALUES(revision) > revision, VALUES(depends_on_json), depends_on_json), \
                                        deleted = IF(VALUES(revision) > revision, 0, deleted), \
                                        updated_by = IF(VALUES(revision) > revision, VALUES(updated_by), updated_by), \
                                        revision = GREATEST(revision, VALUES(revision))",
                                    (
                                        &pk_name,
                                        &ckey,
                                        view_sql,
                                        view_comment.as_deref(),
                                        &deps_json,
                                        rev,
                                        updated_by,
                                    ),
                                )
                                .await
                                .map_err(|e| classify_precommit_err("Upsert view failed", e))?;

                                let stored_row: Option<(String, i64)> = tx
                                    .exec_first(
                                        "SELECT view_name, revision FROM engine_catalog_views WHERE canonical_key = ?",
                                        (&ckey,),
                                    )
                                    .await
                                    .map_err(|e| classify_precommit_err("Verify upsert revision failed", e))?;
                                match stored_row {
                                    Some((stored_pk, stored_rev))
                                        if stored_rev == rev
                                            && crate::catalog::canonical_view_key(&stored_pk) == ckey =>
                                    {
                                        // Sync exact stored PK spelling so child comments always match parent PK!
                                        pk_name = stored_pk;
                                    }
                                    other => {
                                        return Err(TxAttemptError::Fatal(
                                            FlightSqlError::CatalogStore(format!(
                                                "Catalog key/revision mismatch after upsert '{pk_name}': expected (ckey='{ckey}', rev={rev}), stored {other:?}"
                                            )),
                                        ));
                                    }
                                }
                            }
                        }

                        // Sync column comments atomically AFTER parent view succeeded using exact `pk_name`
                        tx.exec_drop(
                            "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
                            (&pk_name,),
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
                                (&pk_name, col_name, ctext, rev),
                            )
                            .await
                            .map_err(|e| {
                                classify_precommit_err("Insert view column comment failed", e)
                            })?;
                        }

                        state_map.insert(ckey, (pk_name.clone(), rev, false));
                        out.push(AppliedMutationResult {
                            view_name: pk_name,
                            revision: rev,
                            applied: true,
                        });
                    }

                    CatalogMutation::UpdateViewComment {
                        view_name,
                        comment,
                        expected_base_rev,
                    } => {
                        let ckey = crate::catalog::canonical_view_key(view_name);
                        let Some((pk_name, prev_rev, is_deleted)) = state_map.get(&ckey).cloned() else {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{view_name}\" does not exist"),
                            )));
                        };
                        if is_deleted {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{view_name}\" was deleted"),
                            )));
                        }
                        if let Some(exp) = expected_base_rev {
                            let base_rev = initial_revs.get(&ckey).copied().unwrap_or(prev_rev);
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
                                    "Non-monotonic catalog revision for '{pk_name}': allocated {rev} <= existing {prev_rev}"
                                ),
                            )));
                        }

                        tx.exec_drop(
                            "UPDATE engine_catalog_views \
                             SET view_comment = ?, revision = ?, updated_by = ? \
                             WHERE view_name = ? AND deleted = 0",
                            (comment.as_deref(), rev, updated_by, &pk_name),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Update view comment failed", e))?;

                        state_map.insert(ckey, (pk_name.clone(), rev, false));
                        out.push(AppliedMutationResult {
                            view_name: pk_name,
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
                        let ckey = crate::catalog::canonical_view_key(view_name);
                        let Some((pk_name, prev_rev, is_deleted)) = state_map.get(&ckey).cloned() else {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{view_name}\" does not exist"),
                            )));
                        };
                        if is_deleted {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{view_name}\" was deleted"),
                            )));
                        }
                        if let Some(exp) = expected_base_rev {
                            let base_rev = initial_revs.get(&ckey).copied().unwrap_or(prev_rev);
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
                                    "Non-monotonic catalog revision for '{pk_name}': allocated {rev} <= existing {prev_rev}"
                                ),
                            )));
                        }

                        // FA-P1-10: Prevent duplicate case-variant column comment rows (`X` vs `x`)
                        // under `utf8mb4_bin` so clearing a column comment can NEVER resurrect an older
                        // differently-cased row on replay/restart!
                        let existing_cols: Vec<String> = tx
                            .exec(
                                "SELECT column_name FROM engine_catalog_column_comments \
                                 WHERE view_name = ? FOR UPDATE",
                                (&pk_name,),
                            )
                            .await
                            .map_err(|e| classify_precommit_err("Lock col comments failed", e))?;
                        let target_col_ckey = crate::catalog::canonical_view_key(column_name);
                        for existing_col in existing_cols {
                            if crate::catalog::canonical_view_key(&existing_col) == target_col_ckey
                                && (comment.is_none() || existing_col != *column_name)
                            {
                                tx.exec_drop(
                                    "DELETE FROM engine_catalog_column_comments \
                                     WHERE view_name = ? AND column_name = ?",
                                    (&pk_name, &existing_col),
                                )
                                .await
                                .map_err(|e| {
                                    classify_precommit_err("Delete case-variant col comment failed", e)
                                })?;
                            }
                        }

                        if let Some(comment_str) = comment.as_deref() {
                            tx.exec_drop(
                                "INSERT INTO engine_catalog_column_comments \
                                    (view_name, column_name, comment_text, revision) \
                                 VALUES (?, ?, ?, ?) \
                                 ON DUPLICATE KEY UPDATE \
                                    comment_text = VALUES(comment_text), \
                                    revision = VALUES(revision)",
                                (&pk_name, column_name, comment_str, rev),
                            )
                            .await
                            .map_err(|e| classify_precommit_err("Upsert col comment failed", e))?;
                        }

                        tx.exec_drop(
                            "UPDATE engine_catalog_views \
                             SET revision = ?, updated_by = ? \
                             WHERE view_name = ? AND deleted = 0",
                            (rev, updated_by, &pk_name),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Bump view rev failed", e))?;

                        state_map.insert(ckey, (pk_name.clone(), rev, false));
                        out.push(AppliedMutationResult {
                            view_name: pk_name,
                            revision: rev,
                            applied: true,
                        });
                    }

                    CatalogMutation::DeleteView { view_name } => {
                        let ckey = crate::catalog::canonical_view_key(view_name);
                        let existing = state_map.get(&ckey).cloned();
                        let pk_name = existing
                            .as_ref()
                            .map(|(pk, _, _)| pk.clone())
                            .unwrap_or_else(|| view_name.clone());

                        let rev = Self::next_revision(&mut tx).await?;
                        if let Some((_, prev_rev, _)) = existing {
                            if rev <= prev_rev {
                                return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                    format!(
                                        "Non-monotonic catalog revision for '{pk_name}': allocated {rev} <= existing {prev_rev}"
                                    ),
                                )));
                            }
                        }

                        tx.exec_drop(
                            "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
                            (&pk_name,),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Delete col comments failed", e))?;

                        tx.exec_drop(
                            "INSERT INTO engine_catalog_views \
                                (view_name, canonical_key, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                             VALUES (?, ?, '', NULL, '[]', 1, ?, ?) \
                             ON DUPLICATE KEY UPDATE \
                                canonical_key = COALESCE(canonical_key, VALUES(canonical_key)), \
                                view_sql = IF(VALUES(revision) > revision, '', view_sql), \
                                deleted = IF(VALUES(revision) > revision, 1, deleted), \
                                view_comment = IF(VALUES(revision) > revision, NULL, view_comment), \
                                depends_on_json = IF(VALUES(revision) > revision, '[]', depends_on_json), \
                                updated_by = IF(VALUES(revision) > revision, VALUES(updated_by), updated_by), \
                                revision = GREATEST(revision, VALUES(revision))",
                            (&pk_name, &ckey, rev, updated_by),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Mark view deleted failed", e))?;

                        let stored_del: Option<(String, i64)> = tx
                            .exec_first(
                                "SELECT view_name, revision FROM engine_catalog_views WHERE canonical_key = ?",
                                (&ckey,),
                            )
                            .await
                            .map_err(|e| classify_precommit_err("Verify delete revision failed", e))?;
                        match stored_del {
                            Some((stored_pk, stored_rev))
                                if stored_rev == rev
                                    && crate::catalog::canonical_view_key(&stored_pk) == ckey => {}
                            other => {
                                return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                    format!(
                                        "Catalog key/revision mismatch on delete '{pk_name}': expected (ckey='{ckey}', rev={rev}), stored {other:?}"
                                    ),
                                )));
                            }
                        }

                        state_map.insert(ckey, (pk_name.clone(), rev, true));
                        out.push(AppliedMutationResult {
                            view_name: pk_name,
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
                        let old_ckey = crate::catalog::canonical_view_key(old_name);
                        let new_ckey = crate::catalog::canonical_view_key(new_name);
                        let Some((old_pk, old_prev_rev, old_deleted)) =
                            state_map.get(&old_ckey).cloned()
                        else {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{old_name}\" does not exist"),
                            )));
                        };
                        if old_deleted {
                            return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                format!("Catalog Error: View \"{old_name}\" was deleted"),
                            )));
                        }
                        if old_ckey != new_ckey {
                            if let Some((_, _, false)) = state_map.get(&new_ckey) {
                                return Err(TxAttemptError::Fatal(FlightSqlError::InvalidArgument(
                                    format!("Catalog Error: View with name \"{new_name}\" already exists!"),
                                )));
                            }
                        }
                        if let Some(exp) = expected_base_rev {
                            let base_rev = initial_revs.get(&old_ckey).copied().unwrap_or(old_prev_rev);
                            if base_rev != *exp {
                                return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                    format!(
                                        "STALE_BASE_REV: view '{old_name}' expected rev {exp}, authoritative rev {base_rev}"
                                    ),
                                )));
                            }
                        }

                        let src_row: Option<(Option<String>,)> = tx
                            .exec_first(
                                "SELECT view_comment \
                                 FROM engine_catalog_views \
                                 WHERE view_name = ? AND deleted = 0",
                                (&old_pk,),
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
                                (&old_pk,),
                            )
                            .await
                            .map_err(|e| classify_precommit_err("Read rename source col comments failed", e))?;

                        let rev_new = Self::next_revision(&mut tx).await?;
                        let new_existing = state_map.get(&new_ckey).cloned();
                        let new_pk = new_existing
                            .as_ref()
                            .map(|(pk, _, _)| pk.clone())
                            .unwrap_or_else(|| new_name.clone());
                        if let Some((_, new_prev_rev, _)) = new_existing {
                            if rev_new <= new_prev_rev {
                                return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                    format!(
                                        "Non-monotonic catalog revision for '{new_pk}': allocated {rev_new} <= existing {new_prev_rev}"
                                    ),
                                )));
                            }
                        }

                        match new_existing {
                            None => {
                                if let Err(e) = tx
                                    .exec_drop(
                                        "INSERT INTO engine_catalog_views \
                                            (view_name, canonical_key, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                                         VALUES (?, ?, ?, ?, ?, 0, ?, ?)",
                                        (
                                            &new_pk,
                                            &new_ckey,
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
                            Some((ref existing_new_pk, new_prev_rev, true)) => {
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
                                        existing_new_pk,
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
                            Some((_, _, false)) => {
                                // FA-P1-10: Case-only `ALTER VIEW CaseRen RENAME TO caseren` MUST
                                // migrate BOTH parent PK `view_name` AND child `engine_catalog_column_comments`
                                // keys to exact `new_name` inside the same atomic transaction, then
                                // verify stored spelling, child count, and revision!
                                tx.exec_drop(
                                    "UPDATE engine_catalog_views \
                                     SET view_name = ?, canonical_key = ?, view_sql = ?, view_comment = ?, depends_on_json = ?, deleted = 0, revision = ?, updated_by = ? \
                                     WHERE view_name = ? AND deleted = 0",
                                    (
                                        new_name,
                                        &old_ckey,
                                        new_view_sql,
                                        auth_comment.as_deref(),
                                        &auth_deps_json,
                                        rev_new,
                                        updated_by,
                                        &old_pk,
                                    ),
                                )
                                .await
                                .map_err(|e| classify_precommit_err("Case-only rename update failed", e))?;

                                if old_pk != *new_name {
                                    // Clear any stray orphan rows under `new_name` and migrate all column comments atomically
                                    tx.exec_drop(
                                        "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
                                        (new_name,),
                                    )
                                    .await
                                    .map_err(|e| classify_precommit_err("Clear orphan target col comments failed", e))?;
                                    tx.exec_drop(
                                        "UPDATE engine_catalog_column_comments \
                                         SET view_name = ?, revision = ? \
                                         WHERE view_name = ?",
                                        (new_name, rev_new, &old_pk),
                                    )
                                    .await
                                    .map_err(|e| classify_precommit_err("Migrate case-only rename col comments failed", e))?;
                                }

                                let stored_row: Option<(String, i64)> = tx
                                    .exec_first(
                                        "SELECT view_name, revision FROM engine_catalog_views WHERE canonical_key = ? AND deleted = 0",
                                        (&old_ckey,),
                                    )
                                    .await
                                    .map_err(|e| classify_precommit_err("Verify case-only rename parent failed", e))?;
                                if stored_row.as_ref() != Some(&(new_name.clone(), rev_new)) {
                                    return Err(TxAttemptError::Fatal(
                                        FlightSqlError::CatalogStore(format!(
                                            "Case-only rename parent verification failed: expected ({new_name:?}, {rev_new}), stored {stored_row:?}"
                                        )),
                                    ));
                                }
                                let stored_child_cnt: i64 = tx
                                    .exec_first(
                                        "SELECT COUNT(*) FROM engine_catalog_column_comments WHERE view_name = ? AND comment_text IS NOT NULL",
                                        (new_name,),
                                    )
                                    .await
                                    .map_err(|e| classify_precommit_err("Verify case-only rename child comments failed", e))?
                                    .unwrap_or(0);
                                if stored_child_cnt != auth_col_comments.len() as i64 {
                                    return Err(TxAttemptError::Fatal(
                                        FlightSqlError::CatalogStore(format!(
                                            "Case-only rename child comment count mismatch for '{new_name}': expected {}, found {stored_child_cnt}",
                                            auth_col_comments.len()
                                        )),
                                    ));
                                }

                                state_map.insert(old_ckey, (new_name.clone(), rev_new, false));
                                out.push(AppliedMutationResult {
                                    view_name: new_name.clone(),
                                    revision: rev_new,
                                    applied: true,
                                });
                                continue;
                            }
                        }

                        tx.exec_drop(
                            "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
                            (&new_pk,),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Clear rename target col comments failed", e))?;
                        for (col_name, ctext) in &auth_col_comments {
                            tx.exec_drop(
                                "INSERT INTO engine_catalog_column_comments \
                                    (view_name, column_name, comment_text, revision) \
                                 VALUES (?, ?, ?, ?)",
                                (&new_pk, col_name, ctext, rev_new),
                            )
                            .await
                            .map_err(|e| classify_precommit_err("Copy rename col comment failed", e))?;
                        }

                        let rev_old = Self::next_revision(&mut tx).await?;
                        if rev_old <= old_prev_rev {
                            return Err(TxAttemptError::Fatal(FlightSqlError::CatalogStore(
                                format!(
                                    "Non-monotonic catalog revision for '{old_pk}': allocated {rev_old} <= existing {old_prev_rev}"
                                ),
                            )));
                        }
                        tx.exec_drop(
                            "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
                            (&old_pk,),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Delete renamed source col comments failed", e))?;
                        tx.exec_drop(
                            "UPDATE engine_catalog_views \
                             SET view_sql = '', view_comment = NULL, depends_on_json = '[]', deleted = 1, revision = ?, updated_by = ? \
                             WHERE view_name = ? AND deleted = 0",
                            (rev_old, updated_by, &old_pk),
                        )
                        .await
                        .map_err(|e| classify_precommit_err("Tombstone renamed source failed", e))?;

                        state_map.insert(new_ckey, (new_pk.clone(), rev_new, false));
                        state_map.insert(old_ckey, (old_pk.clone(), rev_old, true));
                        out.push(AppliedMutationResult {
                            view_name: new_pk,
                            revision: rev_new,
                            applied: true,
                        });
                        out.push(AppliedMutationResult {
                            view_name: old_pk,
                            revision: rev_old,
                            applied: true,
                        });
                    }
                }
            }

            for m in mutations {
                let (name,sql)=match m {
                    CatalogMutation::UpsertView{view_name,view_sql,..}=>(view_name,view_sql),
                    CatalogMutation::RenameView{new_name,new_view_sql,..}=>(new_name,new_view_sql),
                    _=>continue,
                };
                if out.iter().any(|r| r.applied && r.view_name.eq_ignore_ascii_case(name)){
                    tx.exec_drop("UPDATE engine_catalog_views SET definition_digest=?, publish_gen=0, manifest_digest=NULL, allowed_manifest_uris=NULL WHERE canonical_key=? AND deleted=0",(super::sha256(sql),super::canonical_view_key(name))).await.map_err(|e|classify_precommit_err("Update definition digest",e))?;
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

const MAX_CATALOG_IDENT_LEN: usize = 255;
const MAX_CATALOG_TEXT_BYTES: usize = 65_535;
const MAX_CATALOG_DEPS_JSON_BYTES: usize = 65_000;
const MAX_CATALOG_VIEW_SQL_BYTES: usize = 16 * 1024 * 1024;

/// Strict pre-flight capacity & key-domain checks preventing silent MySQL/OB column truncation
/// AND MySQL/OB `utf8mb4_bin` PAD SPACE trailing-space collisions (FA-P1-10).
fn validate_mysql_mutation_capacities(mutations: &[CatalogMutation]) -> Result<(), FlightSqlError> {
    let check_ident = |kind: &str, name: &str| -> Result<(), FlightSqlError> {
        if name.is_empty() {
            return Err(FlightSqlError::InvalidArgument(format!(
                "Catalog {kind} name must not be empty"
            )));
        }
        if name.ends_with(' ') {
            return Err(FlightSqlError::InvalidArgument(format!(
                "Catalog {kind} name '{name}' with trailing ASCII space is not supported in stateless multi-instance mode"
            )));
        }
        if name.chars().count() > MAX_CATALOG_IDENT_LEN || name.len() > MAX_CATALOG_IDENT_LEN {
            return Err(FlightSqlError::InvalidArgument(format!(
                "Catalog {kind} name exceeds maximum length ({MAX_CATALOG_IDENT_LEN} bytes/chars)"
            )));
        }
        Ok(())
    };
    let check_text = |field: &str, val: Option<&str>| -> Result<(), FlightSqlError> {
        if let Some(s) = val {
            if s.len() > MAX_CATALOG_TEXT_BYTES {
                return Err(FlightSqlError::InvalidArgument(format!(
                    "Catalog {field} ({} bytes) exceeds maximum TEXT capacity ({MAX_CATALOG_TEXT_BYTES} bytes)",
                    s.len()
                )));
            }
        }
        Ok(())
    };
    let check_sql = |sql: &str| -> Result<(), FlightSqlError> {
        if sql.len() > MAX_CATALOG_VIEW_SQL_BYTES {
            return Err(FlightSqlError::InvalidArgument(format!(
                "Catalog view_sql ({} bytes) exceeds maximum allowed size ({MAX_CATALOG_VIEW_SQL_BYTES} bytes)",
                sql.len()
            )));
        }
        Ok(())
    };

    for m in mutations {
        match m {
            CatalogMutation::UpsertView {
                view_name,
                view_sql,
                view_comment,
                column_comments,
                depends_on,
                ..
            } => {
                check_ident("view", view_name)?;
                check_sql(view_sql)?;
                check_text("view_comment", view_comment.as_deref())?;
                for (col, ctext) in column_comments {
                    check_ident("column", col)?;
                    check_text("comment_text", Some(ctext.as_str()))?;
                }
                let deps_json = serde_json::to_string(depends_on).map_err(|e| {
                    FlightSqlError::InvalidArgument(format!("Serialize depends_on failed: {e}"))
                })?;
                if deps_json.len() > MAX_CATALOG_DEPS_JSON_BYTES {
                    return Err(FlightSqlError::InvalidArgument(format!(
                        "Catalog view depends_on_json ({} bytes) exceeds maximum capacity ({MAX_CATALOG_DEPS_JSON_BYTES} bytes)",
                        deps_json.len()
                    )));
                }
            }
            CatalogMutation::UpdateViewComment {
                view_name,
                comment,
                ..
            } => {
                check_ident("view", view_name)?;
                check_text("view_comment", comment.as_deref())?;
            }
            CatalogMutation::DeleteView { view_name } => {
                check_ident("view", view_name)?;
            }
            CatalogMutation::UpsertColumnComment {
                view_name,
                column_name,
                comment,
                ..
            } => {
                check_ident("view", view_name)?;
                check_ident("column", column_name)?;
                check_text("comment_text", comment.as_deref())?;
            }
            CatalogMutation::RenameView {
                old_name,
                new_name,
                new_view_sql,
                depends_on,
                ..
            } => {
                check_ident("view", old_name)?;
                check_ident("view", new_name)?;
                check_sql(new_view_sql)?;
                let deps_json = serde_json::to_string(depends_on).map_err(|e| {
                    FlightSqlError::InvalidArgument(format!("Serialize depends_on failed: {e}"))
                })?;
                if deps_json.len() > MAX_CATALOG_DEPS_JSON_BYTES {
                    return Err(FlightSqlError::InvalidArgument(format!(
                        "Catalog view depends_on_json ({} bytes) exceeds maximum capacity ({MAX_CATALOG_DEPS_JSON_BYTES} bytes)",
                        deps_json.len()
                    )));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fa_p1_10_mutation_capacity_validation_rejects_truncation() {
        let too_long = "v".repeat(256);
        let err = validate_mysql_mutation_capacities(&[CatalogMutation::DeleteView {
            view_name: too_long,
        }])
        .unwrap_err();
        assert!(err.to_string().contains("255"));

        let too_many_deps: Vec<String> = (0..5000).map(|i| format!("view_dep_{i:06}")).collect();
        let err2 = validate_mysql_mutation_capacities(&[CatalogMutation::UpsertView {
            view_name: "v_ok".into(),
            view_sql: "CREATE VIEW v_ok AS SELECT 1".into(),
            view_comment: None,
            column_comments: BTreeMap::new(),
            depends_on: too_many_deps,
            mode: UpsertMode::CreateIfNotExists,
        }])
        .unwrap_err();
        assert!(err2.to_string().contains("depends_on_json"));

        // FA-P1-10: Reject trailing spaces (PAD SPACE bijection), >65535B comments, and >16MiB SQL
        let err_trail_v = validate_mysql_mutation_capacities(&[CatalogMutation::DeleteView {
            view_name: "v_trail ".into(),
        }])
        .unwrap_err();
        assert!(err_trail_v.to_string().contains("trailing ASCII space"));

        let err_trail_c = validate_mysql_mutation_capacities(&[CatalogMutation::UpsertColumnComment {
            view_name: "v_ok".into(),
            column_name: "col_trail ".into(),
            comment: Some("ok".into()),
            expected_base_rev: None,
        }])
        .unwrap_err();
        assert!(err_trail_c.to_string().contains("trailing ASCII space"));

        let err_big_vc = validate_mysql_mutation_capacities(&[CatalogMutation::UpdateViewComment {
            view_name: "v_ok".into(),
            comment: Some("c".repeat(65_536)),
            expected_base_rev: None,
        }])
        .unwrap_err();
        assert!(err_big_vc.to_string().contains("view_comment"));

        let err_big_cc = validate_mysql_mutation_capacities(&[CatalogMutation::UpsertColumnComment {
            view_name: "v_ok".into(),
            column_name: "c1".into(),
            comment: Some("c".repeat(65_536)),
            expected_base_rev: None,
        }])
        .unwrap_err();
        assert!(err_big_cc.to_string().contains("comment_text"));
    }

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

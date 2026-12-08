use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use dashmap::DashMap;
use mysql_async::prelude::*;
use mysql_async::{Opts, Pool, PoolConstraints, PoolOpts, TxOpts};

use crate::catalog::{CatalogStore, ViewRecord};
use crate::error::FlightSqlError;

/// Maximum retry attempts for transient OceanBase / MySQL write errors
/// (lock wait timeout 1205, deadlock 1213, OB statement timeout 4012, OB clog disk hang 6325).
const MAX_TX_RETRIES: u32 = 4;

/// Production default `CatalogStore` backed by OceanBase (MySQL mode) or MySQL 8.0.
///
/// Uses a lockless `AUTO_INCREMENT` allocator (`engine_catalog_rev_alloc`) paired with two
/// normalized tables:
/// - `engine_catalog_views` (1 row per view, indexed by `revision` and `updated_at`)
/// - `engine_catalog_column_comments` (1 row per `(view_name, column_name)`)
///
/// Eliminates BOTH S3 single-file CAS storms AND OceanBase single-row `engine_catalog_seq`
/// lock contention (`ERROR 4012` / `ERROR 1205`), while guaranteeing gap-free incremental
/// polling under out-of-order concurrent commits via a `(MAX(revision), SUM(revision))`
/// fingerprint and per-view `seen_view_revs` watermark.
pub struct MysqlCatalogStore {
    pool: Pool,
    /// Last observed `(max_rev, sum_rev_decimal)` from `engine_catalog_views`.
    last_fingerprint: Mutex<Option<(i64, String)>>,
    /// Per-view highest revision already delivered by `load_all` / `load_since`.
    seen_view_revs: DashMap<String, i64>,
}

fn is_retryable_db_error(msg: &str) -> bool {
    msg.contains("1205")
        || msg.contains("1213")
        || msg.contains("4012")
        || msg.contains("4013")
        || msg.contains("4030")
        || msg.contains("6325")
        || msg.contains("2013")
        || msg.contains("2006")
        || msg.contains("Lock wait timeout")
        || msg.contains("Deadlock")
        || msg.contains("Statement timeout")
        || msg.contains("ob clog disk hang")
        || msg.contains("Lost connection")
        || msg.contains("gone away")
}

async fn retry_catalog_tx<F, Fut, T>(op_name: &str, mut f: F) -> Result<T, FlightSqlError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, FlightSqlError>>,
{
    let mut attempt = 0u32;
    loop {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) => {
                attempt += 1;
                let msg = e.to_string();
                if attempt >= MAX_TX_RETRIES || !is_retryable_db_error(&msg) {
                    return Err(e);
                }
                let delay_ms = 25u64 * (1u64 << (attempt - 1)); // 25ms, 50ms, 100ms
                tracing::warn!(
                    op = op_name,
                    attempt,
                    delay_ms,
                    error = %msg,
                    "Transient CatalogStore write error, retrying"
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
            last_fingerprint: Mutex::new(None),
            seen_view_revs: DashMap::new(),
        })
    }

    /// Lockless monotonic revision allocation via InnoDB/OceanBase `AUTO_INCREMENT`.
    /// Unlike `UPDATE engine_catalog_seq SET rev = rev + 1 WHERE id = 1`, concurrent writers
    /// operating on different views hold zero shared row locks.
    async fn next_revision(tx: &mut mysql_async::Transaction<'_>) -> Result<i64, FlightSqlError> {
        tx.exec_drop("INSERT INTO engine_catalog_rev_alloc () VALUES ()", ())
            .await
            .map_err(|e| {
                FlightSqlError::CatalogStore(format!("Allocate catalog rev failed: {e}"))
            })?;

        let rev = tx.last_insert_id().ok_or_else(|| {
            FlightSqlError::CatalogStore(
                "engine_catalog_rev_alloc did not return last_insert_id".into(),
            )
        })? as i64;

        Ok(rev)
    }

    /// Periodically prune old rows from `engine_catalog_rev_alloc` in the background,
    /// keeping the latest 200 rows so AUTO_INCREMENT monotonicity survives restarts while
    /// bounding table size to ~1,200 rows (~32 KB).
    fn maybe_prune_rev_alloc(&self, rev: i64) {
        if rev > 1000 && rev % 1000 == 0 {
            let pool = self.pool.clone();
            let cutoff = rev - 200;
            tokio::spawn(async move {
                if let Ok(mut conn) = pool.get_conn().await {
                    let _ = conn
                        .exec_drop("DELETE FROM engine_catalog_rev_alloc WHERE rev < ?", (cutoff,))
                        .await;
                }
            });
        }
    }

    async fn read_fingerprint(conn: &mut mysql_async::Conn) -> Result<(i64, String), FlightSqlError> {
        let row: Option<(i64, String)> = conn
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

    async fn fetch_column_comments_for(
        conn: &mut mysql_async::Conn,
        view_names: &[String],
    ) -> Result<HashMap<String, BTreeMap<String, String>>, FlightSqlError> {
        if view_names.is_empty() {
            return Ok(HashMap::new());
        }

        let mut map: HashMap<String, BTreeMap<String, String>> = HashMap::new();
        // Batch IN clauses to stay well below max_allowed_packet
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
            let rows: Vec<(String, String, String)> = conn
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

    async fn fetch_views_by_names(
        conn: &mut mysql_async::Conn,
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
            let mut rows: Vec<(String, String, Option<String>, String, i8, i64)> = conn
                .exec(&sql, mysql_async::Params::Positional(params))
                .await
                .map_err(|e| {
                    FlightSqlError::CatalogStore(format!("Fetch views by names failed: {e}"))
                })?;
            out.append(&mut rows);
        }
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

        // Lockless AUTO_INCREMENT revision allocator table (replaces single-row engine_catalog_seq)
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

        // Idempotent index migration for pre-existing tables created without idx_views_updated_at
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
        let legacy_seq_rev: i64 = conn
            .query_first("SELECT rev FROM engine_catalog_seq WHERE id = 1")
            .await
            .ok()
            .flatten()
            .unwrap_or(0);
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

        Ok(())
    }

    async fn load_all(&self) -> Result<(i64, Vec<ViewRecord>), FlightSqlError> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("MySQL connect failed: {e}")))?;

        let (fp_rev, fp_sum) = Self::read_fingerprint(&mut conn).await?;

        // Load all rows (active + tombstones) so `seen_view_revs` tracks tombstones too
        let rows: Vec<(String, String, Option<String>, String, i8, i64)> = conn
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
        let mut col_map = Self::fetch_column_comments_for(&mut conn, &active_names).await?;

        self.seen_view_revs.clear();
        let mut records = Vec::with_capacity(active_names.len());
        let mut highest = fp_rev;
        for (view_name, view_sql, view_comment, deps_json, deleted, revision) in rows {
            if revision > highest {
                highest = revision;
            }
            self.seen_view_revs.insert(view_name.clone(), revision);
            if deleted != 0 {
                continue;
            }
            let depends_on: Vec<String> = serde_json::from_str(&deps_json).unwrap_or_default();
            let column_comments = col_map.remove(&view_name).unwrap_or_default();
            records.push(ViewRecord {
                view_name,
                view_sql,
                view_comment,
                column_comments,
                depends_on,
                deleted: false,
                revision,
            });
        }

        *self.last_fingerprint.lock().unwrap() = Some((fp_rev, fp_sum));
        Ok((highest, records))
    }

    async fn load_since(&self, since_rev: i64) -> Result<(i64, Vec<ViewRecord>), FlightSqlError> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("MySQL connect failed: {e}")))?;

        // Fast path: index-only fingerprint check `(MAX(revision), SUM(revision))`.
        // Because every committed DDL strictly increases `SUM(revision)`, out-of-order concurrent
        // commits (e.g. T1 rev=100 committing after T2 rev=101) always mutate the fingerprint.
        let (head_rev, sum_rev) = Self::read_fingerprint(&mut conn).await?;
        let prev_fp = self.last_fingerprint.lock().unwrap().clone();
        if prev_fp.as_ref() == Some(&(head_rev, sum_rev.clone())) && head_rev <= since_rev {
            return Ok((since_rev, Vec::new()));
        }

        // Pull rows newer than `since_rev` PLUS a 30s server-clock sliding window to catch
        // any out-of-order concurrent commit whose `revision <= since_rev`.
        let candidate_rows: Vec<(String, String, Option<String>, String, i8, i64)> = conn
            .exec(
                "SELECT view_name, view_sql, view_comment, depends_on_json, deleted, revision \
                 FROM engine_catalog_views \
                 WHERE revision > ? OR updated_at >= DATE_SUB(NOW(), INTERVAL 30 SECOND) \
                 ORDER BY revision ASC",
                (since_rev,),
            )
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("load_since views failed: {e}")))?;

        let mut unseen_rows: Vec<(String, String, Option<String>, String, i8, i64)> = candidate_rows
            .into_iter()
            .filter(|r| {
                let seen = self
                    .seen_view_revs
                    .get(&r.0)
                    .map(|v| *v)
                    .unwrap_or(0);
                r.5 > seen
            })
            .collect();

        // Safety net: if fingerprint changed (out-of-order TX open > 30s) but sliding window
        // missed it, scan lightweight `(view_name, revision)` pairs to find the exact delta.
        if unseen_rows.is_empty() && prev_fp.as_ref() != Some(&(head_rev, sum_rev.clone())) {
            let all_revs: Vec<(String, i64)> = conn
                .query("SELECT view_name, revision FROM engine_catalog_views")
                .await
                .map_err(|e| {
                    FlightSqlError::CatalogStore(format!("Fallback rev scan failed: {e}"))
                })?;
            let missing_names: Vec<String> = all_revs
                .into_iter()
                .filter(|(name, rev)| {
                    let seen = self.seen_view_revs.get(name).map(|v| *v).unwrap_or(0);
                    *rev > seen
                })
                .map(|(name, _)| name)
                .collect();
            if !missing_names.is_empty() {
                unseen_rows = Self::fetch_views_by_names(&mut conn, &missing_names).await?;
            }
        }

        let active_names: Vec<String> = unseen_rows
            .iter()
            .filter(|r| r.4 == 0)
            .map(|r| r.0.clone())
            .collect();
        let mut col_map = Self::fetch_column_comments_for(&mut conn, &active_names).await?;

        let mut records = Vec::with_capacity(unseen_rows.len());
        let mut highest = head_rev.max(since_rev);
        for (view_name, view_sql, view_comment, deps_json, deleted, revision) in unseen_rows {
            if revision > highest {
                highest = revision;
            }
            self.seen_view_revs
                .entry(view_name.clone())
                .and_modify(|v| {
                    if revision > *v {
                        *v = revision;
                    }
                })
                .or_insert(revision);
            let depends_on: Vec<String> = serde_json::from_str(&deps_json).unwrap_or_default();
            let column_comments = col_map.remove(&view_name).unwrap_or_default();
            records.push(ViewRecord {
                view_name,
                view_sql,
                view_comment,
                column_comments,
                depends_on,
                deleted: deleted != 0,
                revision,
            });
        }

        *self.last_fingerprint.lock().unwrap() = Some((head_rev, sum_rev));
        Ok((highest, records))
    }

    async fn upsert_view(
        &self,
        view_name: &str,
        view_sql: &str,
        view_comment: Option<&str>,
        depends_on: &[String],
        updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let deps_json = serde_json::to_string(depends_on).unwrap_or_else(|_| "[]".to_string());
        let rev = retry_catalog_tx("upsert_view", || async {
            let mut tx = self
                .pool
                .start_transaction(TxOpts::default())
                .await
                .map_err(|e| FlightSqlError::CatalogStore(format!("Start TX failed: {e}")))?;

            // Serialize concurrent writers targeting the SAME view_name only (other views run lock-free)
            let _: Option<i64> = tx
                .exec_first(
                    "SELECT revision FROM engine_catalog_views WHERE view_name = ? FOR UPDATE",
                    (view_name,),
                )
                .await
                .map_err(|e| FlightSqlError::CatalogStore(format!("Lock view row failed: {e}")))?;

            let rev = Self::next_revision(&mut tx).await?;

            // DuckDB `CREATE OR REPLACE VIEW` resets previous column comments on the view
            tx.exec_drop(
                "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
                (view_name,),
            )
            .await
            .map_err(|e| {
                FlightSqlError::CatalogStore(format!("Clear old column comments failed: {e}"))
            })?;

            tx.exec_drop(
                "INSERT INTO engine_catalog_views \
                    (view_name, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                 VALUES (?, ?, ?, ?, 0, ?, ?) \
                 ON DUPLICATE KEY UPDATE \
                    view_sql = IF(VALUES(revision) >= revision, VALUES(view_sql), view_sql), \
                    view_comment = IF(VALUES(revision) >= revision, VALUES(view_comment), view_comment), \
                    depends_on_json = IF(VALUES(revision) >= revision, VALUES(depends_on_json), depends_on_json), \
                    deleted = IF(VALUES(revision) >= revision, 0, deleted), \
                    updated_by = IF(VALUES(revision) >= revision, VALUES(updated_by), updated_by), \
                    revision = GREATEST(revision, VALUES(revision))",
                (view_name, view_sql, view_comment, &deps_json, rev, updated_by),
            )
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Upsert view failed: {e}")))?;

            tx.commit().await.map_err(|e| {
                FlightSqlError::CatalogStore(format!("Commit upsert_view failed: {e}"))
            })?;

            Ok(rev)
        })
        .await?;

        self.maybe_prune_rev_alloc(rev);
        Ok(rev)
    }

    async fn update_view_comment(
        &self,
        view_name: &str,
        comment: Option<&str>,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let rev = retry_catalog_tx("update_view_comment", || async {
            let mut tx = self
                .pool
                .start_transaction(TxOpts::default())
                .await
                .map_err(|e| FlightSqlError::CatalogStore(format!("Start TX failed: {e}")))?;

            let _: Option<i64> = tx
                .exec_first(
                    "SELECT revision FROM engine_catalog_views WHERE view_name = ? FOR UPDATE",
                    (view_name,),
                )
                .await
                .map_err(|e| FlightSqlError::CatalogStore(format!("Lock view row failed: {e}")))?;

            let rev = Self::next_revision(&mut tx).await?;

            tx.exec_drop(
                "UPDATE engine_catalog_views \
                 SET view_comment = ?, revision = GREATEST(revision, ?), updated_by = ? \
                 WHERE view_name = ? AND deleted = 0",
                (comment, rev, updated_by, view_name),
            )
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Update view comment failed: {e}")))?;

            tx.commit().await.map_err(|e| {
                FlightSqlError::CatalogStore(format!("Commit view comment failed: {e}"))
            })?;

            Ok(rev)
        })
        .await?;

        self.maybe_prune_rev_alloc(rev);
        Ok(rev)
    }

    async fn upsert_column_comment(
        &self,
        view_name: &str,
        column_name: &str,
        comment: Option<&str>,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let rev = retry_catalog_tx("upsert_column_comment", || async {
            let mut tx = self
                .pool
                .start_transaction(TxOpts::default())
                .await
                .map_err(|e| FlightSqlError::CatalogStore(format!("Start TX failed: {e}")))?;

            let _: Option<i64> = tx
                .exec_first(
                    "SELECT revision FROM engine_catalog_views WHERE view_name = ? FOR UPDATE",
                    (view_name,),
                )
                .await
                .map_err(|e| FlightSqlError::CatalogStore(format!("Lock view row failed: {e}")))?;

            let rev = Self::next_revision(&mut tx).await?;

            tx.exec_drop(
                "INSERT INTO engine_catalog_column_comments \
                    (view_name, column_name, comment_text, revision) \
                 VALUES (?, ?, ?, ?) \
                 ON DUPLICATE KEY UPDATE \
                    comment_text = VALUES(comment_text), \
                    revision = GREATEST(revision, VALUES(revision))",
                (view_name, column_name, comment, rev),
            )
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Upsert col comment failed: {e}")))?;

            // Bump parent view's revision so incremental pollers pick up the updated column comment
            tx.exec_drop(
                "UPDATE engine_catalog_views \
                 SET revision = GREATEST(revision, ?), updated_by = ? \
                 WHERE view_name = ? AND deleted = 0",
                (rev, updated_by, view_name),
            )
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Bump view rev failed: {e}")))?;

            tx.commit().await.map_err(|e| {
                FlightSqlError::CatalogStore(format!("Commit col comment failed: {e}"))
            })?;

            Ok(rev)
        })
        .await?;

        self.maybe_prune_rev_alloc(rev);
        Ok(rev)
    }

    async fn mark_deleted(
        &self,
        view_name: &str,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let rev = retry_catalog_tx("mark_deleted", || async {
            let mut tx = self
                .pool
                .start_transaction(TxOpts::default())
                .await
                .map_err(|e| FlightSqlError::CatalogStore(format!("Start TX failed: {e}")))?;

            let _: Option<i64> = tx
                .exec_first(
                    "SELECT revision FROM engine_catalog_views WHERE view_name = ? FOR UPDATE",
                    (view_name,),
                )
                .await
                .map_err(|e| FlightSqlError::CatalogStore(format!("Lock view row failed: {e}")))?;

            let rev = Self::next_revision(&mut tx).await?;

            tx.exec_drop(
                "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
                (view_name,),
            )
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Delete col comments failed: {e}")))?;

            tx.exec_drop(
                "INSERT INTO engine_catalog_views \
                    (view_name, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
                 VALUES (?, '', NULL, '[]', 1, ?, ?) \
                 ON DUPLICATE KEY UPDATE \
                    deleted = IF(VALUES(revision) >= revision, 1, deleted), \
                    view_comment = IF(VALUES(revision) >= revision, NULL, view_comment), \
                    updated_by = IF(VALUES(revision) >= revision, VALUES(updated_by), updated_by), \
                    revision = GREATEST(revision, VALUES(revision))",
                (view_name, rev, updated_by),
            )
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Mark view deleted failed: {e}")))?;

            tx.commit().await.map_err(|e| {
                FlightSqlError::CatalogStore(format!("Commit mark_deleted failed: {e}"))
            })?;

            Ok(rev)
        })
        .await?;

        self.maybe_prune_rev_alloc(rev);
        Ok(rev)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_retryable_db_error_detection() {
        assert!(is_retryable_db_error(
            "Server error: `ERROR 4012 (25000): Statement timeout occurred`"
        ));
        assert!(is_retryable_db_error(
            "Server error: `ERROR 1205 (HY000): Lock wait timeout exceeded`"
        ));
        assert!(is_retryable_db_error(
            "Server error: `ERROR 6325 (HY000): ob clog disk hang`"
        ));
        assert!(is_retryable_db_error("Deadlock found when trying to get lock"));
        assert!(!is_retryable_db_error("ERROR 1064 (42000): You have an error in your SQL syntax"));
        assert!(!is_retryable_db_error("Access denied for user"));
    }
}

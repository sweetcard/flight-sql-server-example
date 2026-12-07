use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use mysql_async::prelude::*;
use mysql_async::{Opts, Pool, PoolConstraints, PoolOpts, TxOpts};

use crate::catalog::{CatalogStore, ViewRecord};
use crate::error::FlightSqlError;

/// Production default `CatalogStore` backed by OceanBase (MySQL mode) or MySQL 8.0.
///
/// Uses a monotonic sequence table (`engine_catalog_seq`) paired with two normalized tables:
/// - `engine_catalog_views` (1 row per view, indexed by `revision`)
/// - `engine_catalog_column_comments` (1 row per `(view_name, column_name)`)
///
/// Eliminates S3 single-file CAS storms completely (Gate G4: 3.40s vs 424–1,047s, 0 conflicts).
pub struct MysqlCatalogStore {
    pool: Pool,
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
        Ok(Self { pool })
    }

    async fn next_revision(tx: &mut mysql_async::Transaction<'_>) -> Result<i64, FlightSqlError> {
        tx.exec_drop(
            "UPDATE engine_catalog_seq SET rev = rev + 1 WHERE id = 1",
            (),
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Increment catalog seq failed: {e}")))?;

        let rev: Option<i64> = tx
            .exec_first("SELECT rev FROM engine_catalog_seq WHERE id = 1", ())
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Read catalog seq failed: {e}")))?;

        rev.ok_or_else(|| {
            FlightSqlError::CatalogStore("engine_catalog_seq seed row missing".into())
        })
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
            let params: Vec<mysql_async::Value> =
                chunk.iter().map(|s| mysql_async::Value::from(s.as_str())).collect();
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
            "CREATE TABLE IF NOT EXISTS engine_catalog_seq ( \
                id TINYINT NOT NULL PRIMARY KEY, \
                rev BIGINT NOT NULL DEFAULT 0 \
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Create seq table failed: {e}")))?;

        conn.query_drop(
            "INSERT IGNORE INTO engine_catalog_seq (id, rev) VALUES (1, 0)",
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Seed seq table failed: {e}")))?;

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
                INDEX idx_views_revision (revision) \
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Create views table failed: {e}")))?;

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

        Ok(())
    }

    async fn load_all(&self) -> Result<(i64, Vec<ViewRecord>), FlightSqlError> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("MySQL connect failed: {e}")))?;

        let max_rev: i64 = conn
            .query_first("SELECT rev FROM engine_catalog_seq WHERE id = 1")
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Read max rev failed: {e}")))?
            .unwrap_or(0);

        let rows: Vec<(String, String, Option<String>, String, i8, i64)> = conn
            .query(
                "SELECT view_name, view_sql, view_comment, depends_on_json, deleted, revision \
                 FROM engine_catalog_views \
                 WHERE deleted = 0 \
                 ORDER BY revision ASC",
            )
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("load_all views failed: {e}")))?;

        let view_names: Vec<String> = rows.iter().map(|r| r.0.clone()).collect();
        let mut col_map = Self::fetch_column_comments_for(&mut conn, &view_names).await?;

        let mut records = Vec::with_capacity(rows.len());
        let mut highest = max_rev;
        for (view_name, view_sql, view_comment, deps_json, deleted, revision) in rows {
            if revision > highest {
                highest = revision;
            }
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

        Ok((highest, records))
    }

    async fn load_since(&self, since_rev: i64) -> Result<(i64, Vec<ViewRecord>), FlightSqlError> {
        let mut conn = self
            .pool
            .get_conn()
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("MySQL connect failed: {e}")))?;

        // Fast path: check sequence head first (single PK lookup)
        let head_rev: i64 = conn
            .query_first("SELECT rev FROM engine_catalog_seq WHERE id = 1")
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Read head rev failed: {e}")))?
            .unwrap_or(0);

        if head_rev <= since_rev {
            return Ok((since_rev, Vec::new()));
        }

        let rows: Vec<(String, String, Option<String>, String, i8, i64)> = conn
            .exec(
                "SELECT view_name, view_sql, view_comment, depends_on_json, deleted, revision \
                 FROM engine_catalog_views \
                 WHERE revision > ? \
                 ORDER BY revision ASC",
                (since_rev,),
            )
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("load_since views failed: {e}")))?;

        let active_names: Vec<String> = rows
            .iter()
            .filter(|r| r.4 == 0)
            .map(|r| r.0.clone())
            .collect();
        let mut col_map = Self::fetch_column_comments_for(&mut conn, &active_names).await?;

        let mut records = Vec::with_capacity(rows.len());
        let mut highest = head_rev;
        for (view_name, view_sql, view_comment, deps_json, deleted, revision) in rows {
            if revision > highest {
                highest = revision;
            }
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
        let mut tx = self
            .pool
            .start_transaction(TxOpts::default())
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Start TX failed: {e}")))?;

        let rev = Self::next_revision(&mut tx).await?;

        // DuckDB `CREATE OR REPLACE VIEW` resets previous column comments on the view
        tx.exec_drop(
            "DELETE FROM engine_catalog_column_comments WHERE view_name = ?",
            (view_name,),
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Clear old column comments failed: {e}")))?;

        tx.exec_drop(
            "INSERT INTO engine_catalog_views \
                (view_name, view_sql, view_comment, depends_on_json, deleted, revision, updated_by) \
             VALUES (?, ?, ?, ?, 0, ?, ?) \
             ON DUPLICATE KEY UPDATE \
                view_sql = VALUES(view_sql), \
                view_comment = VALUES(view_comment), \
                depends_on_json = VALUES(depends_on_json), \
                deleted = 0, \
                revision = VALUES(revision), \
                updated_by = VALUES(updated_by)",
            (view_name, view_sql, view_comment, &deps_json, rev, updated_by),
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Upsert view failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Commit upsert_view failed: {e}")))?;

        Ok(rev)
    }

    async fn update_view_comment(
        &self,
        view_name: &str,
        comment: Option<&str>,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let mut tx = self
            .pool
            .start_transaction(TxOpts::default())
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Start TX failed: {e}")))?;

        let rev = Self::next_revision(&mut tx).await?;

        tx.exec_drop(
            "UPDATE engine_catalog_views \
             SET view_comment = ?, revision = ?, updated_by = ? \
             WHERE view_name = ? AND deleted = 0",
            (comment, rev, updated_by, view_name),
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Update view comment failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Commit view comment failed: {e}")))?;

        Ok(rev)
    }

    async fn upsert_column_comment(
        &self,
        view_name: &str,
        column_name: &str,
        comment: Option<&str>,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let mut tx = self
            .pool
            .start_transaction(TxOpts::default())
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Start TX failed: {e}")))?;

        let rev = Self::next_revision(&mut tx).await?;

        tx.exec_drop(
            "INSERT INTO engine_catalog_column_comments \
                (view_name, column_name, comment_text, revision) \
             VALUES (?, ?, ?, ?) \
             ON DUPLICATE KEY UPDATE \
                comment_text = VALUES(comment_text), \
                revision = VALUES(revision)",
            (view_name, column_name, comment, rev),
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Upsert col comment failed: {e}")))?;

        // Bump parent view's revision so incremental pollers pick up the updated column comment
        tx.exec_drop(
            "UPDATE engine_catalog_views \
             SET revision = ?, updated_by = ? \
             WHERE view_name = ? AND deleted = 0",
            (rev, updated_by, view_name),
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Bump view rev failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Commit col comment failed: {e}")))?;

        Ok(rev)
    }

    async fn mark_deleted(
        &self,
        view_name: &str,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let mut tx = self
            .pool
            .start_transaction(TxOpts::default())
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Start TX failed: {e}")))?;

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
                deleted = 1, \
                view_comment = NULL, \
                revision = VALUES(revision), \
                updated_by = VALUES(updated_by)",
            (view_name, rev, updated_by),
        )
        .await
        .map_err(|e| FlightSqlError::CatalogStore(format!("Mark view deleted failed: {e}")))?;

        tx.commit()
            .await
            .map_err(|e| FlightSqlError::CatalogStore(format!("Commit mark_deleted failed: {e}")))?;

        Ok(rev)
    }
}

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use async_trait::async_trait;

use crate::catalog::{CatalogStore, ViewRecord};
use crate::error::FlightSqlError;

#[allow(dead_code)]
struct Inner {
    rev: i64,
    views: HashMap<String, ViewRecord>,
}

/// Deterministic in-memory `CatalogStore` for unit and multi-replica integration tests.
#[allow(dead_code)]
pub struct MemoryCatalogStore {
    inner: Mutex<Inner>,
}

#[allow(dead_code)]
impl MemoryCatalogStore {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                rev: 0,
                views: HashMap::new(),
            }),
        }
    }
}

#[async_trait]
impl CatalogStore for MemoryCatalogStore {
    async fn ensure_schema(&self) -> Result<(), FlightSqlError> {
        Ok(())
    }

    async fn load_all(&self) -> Result<(i64, Vec<ViewRecord>), FlightSqlError> {
        let g = self.inner.lock().unwrap();
        let mut records: Vec<ViewRecord> = g
            .views
            .values()
            .filter(|v| !v.deleted)
            .cloned()
            .collect();
        records.sort_by_key(|v| v.revision);
        Ok((g.rev, records))
    }

    async fn load_since(&self, since_rev: i64) -> Result<(i64, Vec<ViewRecord>), FlightSqlError> {
        let g = self.inner.lock().unwrap();
        if g.rev <= since_rev {
            return Ok((since_rev, Vec::new()));
        }
        let mut records: Vec<ViewRecord> = g
            .views
            .values()
            .filter(|v| v.revision > since_rev)
            .cloned()
            .collect();
        records.sort_by_key(|v| v.revision);
        Ok((g.rev, records))
    }

    async fn upsert_view(
        &self,
        view_name: &str,
        view_sql: &str,
        view_comment: Option<&str>,
        depends_on: &[String],
        _updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let mut g = self.inner.lock().unwrap();
        g.rev += 1;
        let rev = g.rev;
        g.views.insert(
            view_name.to_string(),
            ViewRecord {
                view_name: view_name.to_string(),
                view_sql: view_sql.to_string(),
                view_comment: view_comment.map(|s| s.to_string()),
                column_comments: BTreeMap::new(),
                depends_on: depends_on.to_vec(),
                deleted: false,
                revision: rev,
            },
        );
        Ok(rev)
    }

    async fn update_view_comment(
        &self,
        view_name: &str,
        comment: Option<&str>,
        _updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let mut g = self.inner.lock().unwrap();
        g.rev += 1;
        let rev = g.rev;
        if let Some(v) = g.views.get_mut(view_name) {
            if !v.deleted {
                v.view_comment = comment.map(|s| s.to_string());
                v.revision = rev;
            }
        }
        Ok(rev)
    }

    async fn upsert_column_comment(
        &self,
        view_name: &str,
        column_name: &str,
        comment: Option<&str>,
        _updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let mut g = self.inner.lock().unwrap();
        g.rev += 1;
        let rev = g.rev;
        if let Some(v) = g.views.get_mut(view_name) {
            if !v.deleted {
                match comment {
                    Some(c) => {
                        v.column_comments
                            .insert(column_name.to_string(), c.to_string());
                    }
                    None => {
                        v.column_comments.remove(column_name);
                    }
                }
                v.revision = rev;
            }
        }
        Ok(rev)
    }

    async fn mark_deleted(
        &self,
        view_name: &str,
        _updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let mut g = self.inner.lock().unwrap();
        g.rev += 1;
        let rev = g.rev;
        g.views.insert(
            view_name.to_string(),
            ViewRecord {
                view_name: view_name.to_string(),
                view_sql: String::new(),
                view_comment: None,
                column_comments: BTreeMap::new(),
                depends_on: Vec::new(),
                deleted: true,
                revision: rev,
            },
        );
        Ok(rev)
    }
}

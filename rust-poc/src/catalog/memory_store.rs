use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use async_trait::async_trait;

use crate::catalog::{CatalogDelta, CatalogFingerprint, CatalogMutation, CatalogStore, ViewRecord};
use crate::error::FlightSqlError;

#[allow(dead_code)]
struct Inner {
    rev: i64,
    views: HashMap<String, ViewRecord>,
}

#[allow(dead_code)]
impl Inner {
    fn fingerprint(&self) -> CatalogFingerprint {
        let max_rev = self.views.values().map(|v| v.revision).max().unwrap_or(0);
        let sum_rev: i128 = self.views.values().map(|v| v.revision as i128).sum();
        (max_rev, sum_rev.to_string())
    }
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

    /// Inject a record with an explicit revision (for testing P0-03 out-of-order late-commit visibility).
    pub fn insert_raw_record(&self, rec: ViewRecord) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if rec.revision > g.rev {
            g.rev = rec.revision;
        }
        g.views.insert(rec.view_name.clone(), rec);
    }
}

#[async_trait]
impl CatalogStore for MemoryCatalogStore {
    async fn ensure_schema(&self) -> Result<(), FlightSqlError> {
        Ok(())
    }

    async fn load_all(&self) -> Result<CatalogDelta, FlightSqlError> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let fp = g.fingerprint();
        let mut records: Vec<ViewRecord> = g.views.values().cloned().collect();
        records.sort_by_key(|v| v.revision);
        Ok(CatalogDelta {
            head_rev: fp.0.max(g.rev),
            fingerprint: fp,
            records,
        })
    }

    async fn load_delta(
        &self,
        applied_revs: &HashMap<String, i64>,
        last_applied_fp: Option<&CatalogFingerprint>,
    ) -> Result<CatalogDelta, FlightSqlError> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let fp = g.fingerprint();
        if last_applied_fp == Some(&fp) {
            return Ok(CatalogDelta {
                head_rev: fp.0,
                fingerprint: fp,
                records: Vec::new(),
            });
        }
        let mut records: Vec<ViewRecord> = g
            .views
            .values()
            .filter(|v| v.revision > applied_revs.get(&v.view_name).copied().unwrap_or(0))
            .cloned()
            .collect();
        records.sort_by_key(|v| v.revision);
        Ok(CatalogDelta {
            head_rev: fp.0,
            fingerprint: fp,
            records,
        })
    }

    async fn apply_mutations(
        &self,
        mutations: &[CatalogMutation],
        _updated_by: &str,
    ) -> Result<Vec<(String, i64)>, FlightSqlError> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());

        // Atomic validation pass before mutating state (P1-01 + P1-02)
        let mut staged = g.views.clone();
        let mut staged_rev = g.rev;
        let mut assigned = Vec::with_capacity(mutations.len());

        for m in mutations {
            match m {
                CatalogMutation::UpsertView {
                    view_name,
                    view_sql,
                    view_comment,
                    depends_on,
                    require_absent,
                } => {
                    if *require_absent {
                        if let Some(existing) = staged.get(view_name) {
                            if !existing.deleted {
                                return Err(FlightSqlError::InvalidArgument(format!(
                                    "View '{view_name}' already exists"
                                )));
                            }
                        }
                    }
                    staged_rev += 1;
                    let rev = staged_rev;
                    staged.insert(
                        view_name.clone(),
                        ViewRecord {
                            view_name: view_name.clone(),
                            view_sql: view_sql.clone(),
                            view_comment: view_comment.clone(),
                            column_comments: BTreeMap::new(),
                            depends_on: depends_on.clone(),
                            deleted: false,
                            revision: rev,
                        },
                    );
                    assigned.push((view_name.clone(), rev));
                }
                CatalogMutation::UpdateViewComment { view_name, comment } => {
                    let Some(v) = staged.get_mut(view_name) else {
                        return Err(FlightSqlError::InvalidArgument(format!(
                            "View '{view_name}' does not exist"
                        )));
                    };
                    if v.deleted {
                        return Err(FlightSqlError::InvalidArgument(format!(
                            "View '{view_name}' was deleted"
                        )));
                    }
                    staged_rev += 1;
                    let rev = staged_rev;
                    v.view_comment = comment.clone();
                    v.revision = rev;
                    assigned.push((view_name.clone(), rev));
                }
                CatalogMutation::UpsertColumnComment {
                    view_name,
                    column_name,
                    comment,
                } => {
                    let Some(v) = staged.get_mut(view_name) else {
                        return Err(FlightSqlError::InvalidArgument(format!(
                            "View '{view_name}' does not exist"
                        )));
                    };
                    if v.deleted {
                        return Err(FlightSqlError::InvalidArgument(format!(
                            "View '{view_name}' was deleted"
                        )));
                    }
                    staged_rev += 1;
                    let rev = staged_rev;
                    match comment {
                        Some(c) => {
                            v.column_comments.insert(column_name.clone(), c.clone());
                        }
                        None => {
                            v.column_comments.remove(column_name);
                        }
                    }
                    v.revision = rev;
                    assigned.push((view_name.clone(), rev));
                }
                CatalogMutation::DeleteView { view_name } => {
                    staged_rev += 1;
                    let rev = staged_rev;
                    staged.insert(
                        view_name.clone(),
                        ViewRecord {
                            view_name: view_name.clone(),
                            view_sql: String::new(),
                            view_comment: None,
                            column_comments: BTreeMap::new(),
                            depends_on: Vec::new(),
                            deleted: true,
                            revision: rev,
                        },
                    );
                    assigned.push((view_name.clone(), rev));
                }
            }
        }

        g.views = staged;
        g.rev = staged_rev;
        Ok(assigned)
    }
}

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use async_trait::async_trait;

use crate::catalog::{
    canonical_view_key, AppliedMutationResult, CatalogDelta, CatalogFingerprint, CatalogMutation,
    CatalogStore, UpsertMode, ViewRecord,
};
use crate::error::FlightSqlError;

#[allow(dead_code)]
struct Inner {
    rev: i64,
    receipts: HashMap<String, super::publish::Receipt>,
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
                receipts: HashMap::new(),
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
        g.views.insert(canonical_view_key(&rec.view_name), rec);
    }
}

#[async_trait]
impl CatalogStore for MemoryCatalogStore {
    async fn lookup(
        &self,
        q: &super::publish::Lookup,
    ) -> super::publish::Result<Option<super::publish::Receipt>> {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(g.receipts
            .values()
            .filter(|r| {
                q.request_id.as_ref().is_none_or(|id| id == &r.request_id)
                    && q.target_view_name.as_ref().is_none_or(|n| {
                        n.eq_ignore_ascii_case(&r.target_view_name)
                            && q.request_digest.as_ref() == Some(&r.request_digest)
                    })
            })
            .max_by_key(|r| r.committed_rev)
            .cloned())
    }
    async fn controlled(
        &self,
        i: &super::publish::Intent,
        by: &str,
    ) -> super::publish::Result<(super::publish::Receipt, bool)> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(r) = g.receipts.get(&i.request_id) {
            return Ok((i.replay(r.clone())?, true));
        }
        let attempt = g
            .receipts
            .values()
            .find(|r| r.committed_rev == i.expected && r.status == "COMMITTED")
            .map(|r| r.attempt_id.as_str());
        let prev = i.check(&g.views, attempt)?;
        g.rev += 1;
        let mut rec = i.record.clone();
        rec.revision = g.rev;
        let r = i.receipt(prev, g.rev, by);
        g.views.insert(canonical_view_key(&rec.view_name), rec);
        g.receipts.insert(i.request_id.clone(), r.clone());
        Ok((r, false))
    }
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
            .filter(|v| {
                let ckey = canonical_view_key(&v.view_name);
                let seen = applied_revs
                    .get(&ckey)
                    .or_else(|| applied_revs.get(&v.view_name))
                    .copied()
                    .unwrap_or(0);
                v.revision > seen
            })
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
    ) -> Result<Vec<AppliedMutationResult>, FlightSqlError> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());

        let mut staged = g.views.clone();
        let initial_revs: HashMap<String, i64> = staged
            .iter()
            .map(|(n, v)| (n.clone(), v.revision))
            .collect();
        let mut staged_rev = g.rev;
        let mut assigned = Vec::with_capacity(mutations.len());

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
                    let vkey = canonical_view_key(view_name);
                    if let Some(existing) = staged.get(&vkey) {
                        if !existing.deleted {
                            match mode {
                                UpsertMode::CreateStrict => {
                                    return Err(FlightSqlError::InvalidArgument(format!(
                                        "Catalog Error: View with name \"{view_name}\" already exists!"
                                    )));
                                }
                                UpsertMode::CreateIfNotExists => {
                                    assigned.push(AppliedMutationResult {
                                        view_name: existing.view_name.clone(),
                                        revision: existing.revision,
                                        applied: false,
                                    });
                                    continue;
                                }
                                UpsertMode::Replace => {}
                            }
                        }
                    }
                    staged_rev += 1;
                    let rev = staged_rev;
                    staged.insert(
                        vkey,
                        ViewRecord {
                            publish_gen: 0,
                            definition_digest: None,
                            manifest_digest: None,
                            allowed_manifest_uris: None,
                            view_name: view_name.clone(),
                            view_sql: view_sql.clone(),
                            view_comment: view_comment.clone(),
                            column_comments: column_comments.clone(),
                            depends_on: depends_on.clone(),
                            deleted: false,
                            revision: rev,
                        },
                    );
                    assigned.push(AppliedMutationResult {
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
                    let vkey = canonical_view_key(view_name);
                    let Some(v) = staged.get_mut(&vkey) else {
                        return Err(FlightSqlError::InvalidArgument(format!(
                            "View '{view_name}' does not exist"
                        )));
                    };
                    if v.deleted {
                        return Err(FlightSqlError::InvalidArgument(format!(
                            "View '{view_name}' was deleted"
                        )));
                    }
                    if let Some(exp) = expected_base_rev {
                        let base_rev = initial_revs.get(&vkey).copied().unwrap_or(v.revision);
                        if base_rev != *exp {
                            return Err(FlightSqlError::CatalogStore(format!(
                                "STALE_BASE_REV: view '{view_name}' expected rev {exp}, authoritative rev {base_rev}"
                            )));
                        }
                    }
                    staged_rev += 1;
                    let rev = staged_rev;
                    v.view_comment = comment.clone();
                    v.revision = rev;
                    assigned.push(AppliedMutationResult {
                        view_name: v.view_name.clone(),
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
                    let vkey = canonical_view_key(view_name);
                    let Some(v) = staged.get_mut(&vkey) else {
                        return Err(FlightSqlError::InvalidArgument(format!(
                            "View '{view_name}' does not exist"
                        )));
                    };
                    if v.deleted {
                        return Err(FlightSqlError::InvalidArgument(format!(
                            "View '{view_name}' was deleted"
                        )));
                    }
                    if let Some(exp) = expected_base_rev {
                        let base_rev = initial_revs.get(&vkey).copied().unwrap_or(v.revision);
                        if base_rev != *exp {
                            return Err(FlightSqlError::CatalogStore(format!(
                                "STALE_BASE_REV: view '{view_name}' expected rev {exp}, authoritative rev {base_rev}"
                            )));
                        }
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
                    assigned.push(AppliedMutationResult {
                        view_name: v.view_name.clone(),
                        revision: rev,
                        applied: true,
                    });
                }
                CatalogMutation::DeleteView { view_name } => {
                    let vkey = canonical_view_key(view_name);
                    staged_rev += 1;
                    let rev = staged_rev;
                    staged.insert(
                        vkey,
                        ViewRecord {
                            publish_gen: 0,
                            definition_digest: None,
                            manifest_digest: None,
                            allowed_manifest_uris: None,
                            view_name: view_name.clone(),
                            view_sql: String::new(),
                            view_comment: None,
                            column_comments: BTreeMap::new(),
                            depends_on: Vec::new(),
                            deleted: true,
                            revision: rev,
                        },
                    );
                    assigned.push(AppliedMutationResult {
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
                    let old_key = canonical_view_key(old_name);
                    let new_key = canonical_view_key(new_name);
                    let Some(src) = staged.get(&old_key).cloned() else {
                        return Err(FlightSqlError::InvalidArgument(format!(
                            "View '{old_name}' does not exist"
                        )));
                    };
                    if src.deleted {
                        return Err(FlightSqlError::InvalidArgument(format!(
                            "View '{old_name}' was deleted"
                        )));
                    }
                    if old_key != new_key {
                        if let Some(dst) = staged.get(&new_key) {
                            if !dst.deleted {
                                return Err(FlightSqlError::InvalidArgument(format!(
                                    "Catalog Error: View with name \"{new_name}\" already exists!"
                                )));
                            }
                        }
                    }
                    if let Some(exp) = expected_base_rev {
                        let base_rev = initial_revs.get(&old_key).copied().unwrap_or(src.revision);
                        if base_rev != *exp {
                            return Err(FlightSqlError::CatalogStore(format!(
                                "STALE_BASE_REV: view '{old_name}' expected rev {exp}, authoritative rev {base_rev}"
                            )));
                        }
                    }
                    staged_rev += 1;
                    let rev_new = staged_rev;
                    staged.insert(
                        new_key.clone(),
                        ViewRecord {
                            publish_gen: 0,
                            definition_digest: None,
                            manifest_digest: None,
                            allowed_manifest_uris: None,
                            view_name: new_name.clone(),
                            view_sql: new_view_sql.clone(),
                            view_comment: src.view_comment,
                            column_comments: src.column_comments,
                            depends_on: depends_on.clone(),
                            deleted: false,
                            revision: rev_new,
                        },
                    );
                    assigned.push(AppliedMutationResult {
                        view_name: new_name.clone(),
                        revision: rev_new,
                        applied: true,
                    });
                    if old_key != new_key {
                        staged_rev += 1;
                        let rev_old = staged_rev;
                        staged.insert(
                            old_key,
                            ViewRecord {
                                publish_gen: 0,
                                definition_digest: None,
                                manifest_digest: None,
                                allowed_manifest_uris: None,
                                view_name: src.view_name.clone(),
                                view_sql: String::new(),
                                view_comment: None,
                                column_comments: BTreeMap::new(),
                                depends_on: Vec::new(),
                                deleted: true,
                                revision: rev_old,
                            },
                        );
                        assigned.push(AppliedMutationResult {
                            view_name: src.view_name,
                            revision: rev_old,
                            applied: true,
                        });
                    }
                }
            }
        }

        g.views = staged;
        g.rev = staged_rev;
        Ok(assigned)
    }
}

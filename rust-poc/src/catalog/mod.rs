pub mod coordinator;
pub mod memory_store;
pub mod mysql_store;
pub mod publish;
pub mod reconciler;
pub mod syncer;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use dashmap::DashMap;

use crate::error::FlightSqlError;

/// Fingerprint of the authoritative `engine_catalog_views` table: `(MAX(revision), SUM(revision))`.
pub type CatalogFingerprint = (i64, String);

/// Canonical persisted metadata for a single DuckDB view in the shared CatalogStore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewRecord {
    pub publish_gen: i64,
    pub definition_digest: Option<String>,
    pub manifest_digest: Option<String>,
    pub allowed_manifest_uris: Option<Vec<String>>,
    pub view_name: String,
    pub view_sql: String,
    pub view_comment: Option<String>,
    pub column_comments: BTreeMap<String, String>,
    pub depends_on: Vec<String>,
    pub deleted: bool,
    pub revision: i64,
}

/// Consistent snapshot delta returned by `CatalogStore::load_all` / `load_delta`.
/// Reading never mutates store-internal acknowledgement state (closes P0-04).
#[derive(Debug, Clone)]
pub struct CatalogDelta {
    pub head_rev: i64,
    pub fingerprint: CatalogFingerprint,
    pub records: Vec<ViewRecord>,
}

/// Write semantics for `CatalogMutation::UpsertView` enforced authoritatively under `FOR UPDATE` (P1-02 + P1-07).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpsertMode {
    /// Plain `CREATE VIEW` or target of `ALTER VIEW ... RENAME TO <new>`: MUST fail if an active view already exists.
    CreateStrict,
    /// `CREATE VIEW IF NOT EXISTS`: MUST keep the existing authoritative view untouched if already active (no-op).
    CreateIfNotExists,
    /// `CREATE OR REPLACE VIEW`: atomically replaces existing view strictly if `new_rev > existing_rev`.
    Replace,
}

/// Result for a single mutated view returned by `CatalogStore::apply_mutations`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedMutationResult {
    pub view_name: String,
    pub revision: i64,
    /// False when `CreateIfNotExists` observed an already-active authoritative view and left it untouched.
    pub applied: bool,
}

/// Exact semantic mutation discovered by validating a Catalog DDL statement
/// inside a rolled-back DuckDB transaction.
#[derive(Debug, Clone)]
pub enum CatalogMutation {
    UpsertView {
        view_name: String,
        view_sql: String,
        view_comment: Option<String>,
        /// Full column comments for this view (critical for preserving column comments on `ALTER VIEW RENAME`).
        column_comments: BTreeMap<String, String>,
        depends_on: Vec<String>,
        mode: UpsertMode,
    },
    UpdateViewComment {
        view_name: String,
        comment: Option<String>,
        /// Writer's locally confirmed revision for `view_name` when validating this comment.
        /// Store rejects with `STALE_BASE_REV` if authoritative revision moved ahead (closes P0-04 stale writer).
        expected_base_rev: Option<i64>,
    },
    UpsertColumnComment {
        view_name: String,
        column_name: String,
        comment: Option<String>,
        /// Writer's locally confirmed revision for `view_name` when validating this comment (closes P0-04 stale writer).
        expected_base_rev: Option<i64>,
    },
    DeleteView {
        view_name: String,
    },
    /// Atomic authoritative rename (closes P0-04 / P1-02 stale rename overwriting D2):
    /// Validates `old_name` active + `new_name` unused + `expected_base_rev` under `FOR UPDATE`
    /// (guaranteeing `new_view_sql` was produced by DuckDB from the exact authoritative `old_name` rev),
    /// writes `new_view_sql` + `depends_on`, copies authoritative `view_comment` & ALL `column_comments`
    /// directly inside the store transaction, and tombstones `old_name`.
    RenameView {
        old_name: String,
        new_name: String,
        new_view_sql: String,
        depends_on: Vec<String>,
        expected_base_rev: Option<i64>,
    },
}

impl CatalogMutation {
    pub fn affected_view_names(&self) -> Vec<&str> {
        match self {
            CatalogMutation::UpsertView { view_name, .. }
            | CatalogMutation::UpdateViewComment { view_name, .. }
            | CatalogMutation::UpsertColumnComment { view_name, .. }
            | CatalogMutation::DeleteView { view_name } => vec![view_name.as_str()],
            CatalogMutation::RenameView {
                old_name, new_name, ..
            } => vec![old_name.as_str(), new_name.as_str()],
        }
    }
}

/// Pluggable shared metadata store backing stateless `:memory:` DuckDB replicas.
/// Default production implementation: `MysqlCatalogStore` (OceanBase MySQL mode / MySQL 8.0).
#[async_trait]
pub trait CatalogStore: Send + Sync {
    async fn lookup(&self, _q: &publish::Lookup) -> publish::Result<Option<publish::Receipt>> {
        Err(publish::Failure::Unavailable)
    }
    async fn controlled(
        &self,
        _intent: &publish::Intent,
        _by: &str,
    ) -> publish::Result<(publish::Receipt, bool)> {
        Err(publish::Failure::Unavailable)
    }
    /// Ensure required tables / seed rows exist (idempotent).
    async fn ensure_schema(&self) -> Result<(), FlightSqlError>;
    async fn backfill(&self, _rows: Vec<(String, i64, String)>) -> Result<(), FlightSqlError> {
        Ok(())
    }

    /// Full consistent snapshot load for cold start (active views + tombstones, P1-23 + P2-07).
    /// Pure read — never pre-acknowledges local application state.
    async fn load_all(&self) -> Result<CatalogDelta, FlightSqlError>;

    /// Pure-read incremental delta load against the caller's confirmed local `applied_revs`
    /// and `last_applied_fp` (closes P0-03 & P0-04).
    ///
    /// Fast path: if the consistent snapshot fingerprint equals `last_applied_fp`, returns empty `records`.
    /// Otherwise scans `(view_name, revision)` inside the SAME consistent read snapshot and returns
    /// EVERY view whose authoritative revision exceeds `applied_revs.get(name)` (zero sliding-window gaps).
    async fn load_delta(
        &self,
        applied_revs: &HashMap<String, i64>,
        last_applied_fp: Option<&CatalogFingerprint>,
    ) -> Result<CatalogDelta, FlightSqlError>;

    /// Atomically commit a set of mutations in a single database transaction with sorted row-lock
    /// order, pre-state verification (P1-02), and strict revision monotonicity check (P1-07).
    async fn apply_mutations(
        &self,
        mutations: &[CatalogMutation],
        updated_by: &str,
    ) -> Result<Vec<AppliedMutationResult>, FlightSqlError>;

    /// Convenience wrapper for single-view upsert.
    #[allow(dead_code)]
    async fn upsert_view(
        &self,
        view_name: &str,
        view_sql: &str,
        view_comment: Option<&str>,
        depends_on: &[String],
        updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let res = self
            .apply_mutations(
                &[CatalogMutation::UpsertView {
                    view_name: view_name.to_string(),
                    view_sql: view_sql.to_string(),
                    view_comment: view_comment.map(|s| s.to_string()),
                    column_comments: BTreeMap::new(),
                    depends_on: depends_on.to_vec(),
                    mode: UpsertMode::Replace,
                }],
                updated_by,
            )
            .await?;
        Ok(res.into_iter().map(|r| r.revision).max().unwrap_or(0))
    }

    /// Convenience wrapper for single view comment update.
    #[allow(dead_code)]
    async fn update_view_comment(
        &self,
        view_name: &str,
        comment: Option<&str>,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let res = self
            .apply_mutations(
                &[CatalogMutation::UpdateViewComment {
                    view_name: view_name.to_string(),
                    comment: comment.map(|s| s.to_string()),
                    expected_base_rev: None,
                }],
                updated_by,
            )
            .await?;
        Ok(res.into_iter().map(|r| r.revision).max().unwrap_or(0))
    }

    /// Convenience wrapper for single column comment upsert.
    #[allow(dead_code)]
    async fn upsert_column_comment(
        &self,
        view_name: &str,
        column_name: &str,
        comment: Option<&str>,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let res = self
            .apply_mutations(
                &[CatalogMutation::UpsertColumnComment {
                    view_name: view_name.to_string(),
                    column_name: column_name.to_string(),
                    comment: comment.map(|s| s.to_string()),
                    expected_base_rev: None,
                }],
                updated_by,
            )
            .await?;
        Ok(res.into_iter().map(|r| r.revision).max().unwrap_or(0))
    }

    /// Convenience wrapper for single view tombstone.
    #[allow(dead_code)]
    async fn mark_deleted(
        &self,
        view_name: &str,
        updated_by: &str,
    ) -> Result<i64, FlightSqlError> {
        let res = self
            .apply_mutations(
                &[CatalogMutation::DeleteView {
                    view_name: view_name.to_string(),
                }],
                updated_by,
            )
            .await?;
        Ok(res.into_iter().map(|r| r.revision).max().unwrap_or(0))
    }
}

/// Canonical DuckDB identifier key (ASCII case-insensitive, matching DuckDB `StringUtil::CIEquals`, FA-P1-10).
/// Used uniformly across `CatalogState`, `CatalogStore`, `CatalogCoordinator`, and `reconciler`.
pub fn canonical_view_key(name: &str) -> String {
    name.to_ascii_lowercase()
}

/// Only a matching catalog and exact installed definition grant access.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppliedViewMeta {
    pub revision: i64,
    pub publish_gen: i64,
    pub definition_digest: String,
    pub manifest_digest: Option<String>,
}
#[derive(Clone, Default)]
pub struct ViewIdentity {
    pub catalog: String,
    pub hash: [u8; 32],
    pub manifest_digest: Option<String>,
    pub uris: Option<Arc<Vec<String>>>,
    pub revision: i64,
}
pub fn sha256(sql: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(sql.as_bytes()))
}
type ViewIdentities = HashMap<String, ViewIdentity>;

#[derive(Clone, Default)]
pub struct ManagedViews(Arc<std::sync::RwLock<ViewIdentities>>);

impl ManagedViews {
    pub fn refresh(&self, conn: &duckdb::Connection, name: &str) -> Result<(), String> {
        use sha2::{Digest, Sha256};
        self.revoke(name);
        // Store display names may keep the original case after CREATE OR REPLACE.
        // DuckDB identifiers fold ASCII only. SQL lower() would merge Unicode names.
        let (db, sql): (String, String) = conn.query_row(
            "SELECT database_name, sql FROM duckdb_views()
             WHERE database_name=current_database() AND schema_name='main'
               AND NOT internal AND NOT temporary
               AND translate(view_name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')=?",
            [canonical_view_key(name)], |r| Ok((r.get(0)?, r.get(1)?))
        ).map_err(|_| "Cannot verify installed main view definition".to_string())?;
        self.0
            .write()
            .map_err(|_| "View registry unavailable")?
            .insert(
                canonical_view_key(name),
                ViewIdentity {
                    catalog: db,
                    hash: Sha256::digest(sql.as_bytes()).into(),
                    ..Default::default()
                },
            );
        Ok(())
    }

    /// SingleNode owns just the default catalog. Build the replacement off-lock,
    /// then publish it in one step, including when the last view was dropped.
    pub(crate) fn replace_local(&self, rows: impl IntoIterator<Item = (String, String, String)>) -> Result<(), String> {
        use sha2::{Digest, Sha256};
        let snapshot = rows
            .into_iter()
            .map(|(db, name, sql)| {
                (
                    canonical_view_key(&name),
                    ViewIdentity {
                        catalog: db,
                        hash: Sha256::digest(sql.as_bytes()).into(),
                        ..Default::default()
                    },
                )
            })
            .collect();
        *self.0.write().map_err(|_| "View registry unavailable")? = snapshot;
        Ok(())
    }

    pub fn revoke(&self, name: &str) {
        if let Ok(mut views) = self.0.write() {
            views.remove(&canonical_view_key(name));
        }
    }

    pub fn identity(&self, name: &str) -> Option<ViewIdentity> {
        self.0.read().ok()?.get(&canonical_view_key(name)).cloned()
    }
    pub fn install(
        &self,
        db: String,
        sql: &str,
        rec: &ViewRecord,
    ) -> Result<AppliedViewMeta, String> {
        use sha2::{Digest, Sha256};
        let digest = sha256(sql);
        if rec
            .definition_digest
            .as_ref()
            .is_some_and(|expected| expected != &digest)
        {
            return Err("Installed definition digest mismatch".into());
        }
        if rec.manifest_digest.is_some() != rec.allowed_manifest_uris.is_some()
            || rec
                .allowed_manifest_uris
                .as_ref()
                .is_some_and(Vec::is_empty)
        {
            return Err("Invalid manifest metadata".into());
        }
        self.0
            .write()
            .map_err(|_| "View registry unavailable")?
            .insert(
                canonical_view_key(&rec.view_name),
                ViewIdentity {
                    catalog: db,
                    hash: Sha256::digest(sql.as_bytes()).into(),
                    revision: rec.revision,
                    manifest_digest: rec.manifest_digest.clone(),
                    uris: rec.allowed_manifest_uris.clone().map(Arc::new),
                },
            );
        Ok(AppliedViewMeta {
            revision: rec.revision,
            publish_gen: rec.publish_gen,
            definition_digest: digest,
            manifest_digest: rec.manifest_digest.clone(),
        })
    }

    // The legacy DDL writer already refreshed the installed SQL after commit.
    // A comment-only mutation advances the revision without losing its manifest.
    pub fn advance_identity(&self, name: &str, revision: i64) -> Option<ViewIdentity> {
        let mut views = self.0.write().ok()?;
        let id = views.get_mut(&canonical_view_key(name))?;
        id.revision = revision;
        Some(id.clone())
    }

    pub fn matches(&self, db: &str, name: &str, sql: &str) -> bool {
        use sha2::{Digest, Sha256};
        let key = canonical_view_key(name);
        let digest = Sha256::digest(sql.as_bytes());
        self.0.read().is_ok_and(|views| {
            views
                .get(&key)
                .is_some_and(|v| v.catalog == db && v.hash[..] == digest[..])
        })
    }
}

/// Runtime observability, local confirmation watermarks, and quarantine state for catalog sync.
pub struct CatalogState {
    pub applied_view_meta: DashMap<String, AppliedViewMeta>,
    pub catalog_digest: Mutex<Option<String>>,
    pub managed_views: ManagedViews,
    pub applied_revision: AtomicI64,
    pub initial_sync_done: AtomicBool,
    pub last_sync_epoch_secs: AtomicU64,
    pub consecutive_errors: AtomicU64,
    /// Per-view revision CONFIRMED applied locally in DuckDB (active views and confirmed drops, P0-04).
    pub applied_view_revs: DashMap<String, i64>,
    /// Quarantined poison-pill views (`view_name -> last_error_message`).
    pub broken_views: DashMap<String, String>,
    /// Revision at which a quarantined view last failed (allows periodic self-healing retry without tight-looping).
    pub quarantined_view_revs: DashMap<String, i64>,
    /// Last epoch (secs) when quarantined views were re-attempted.
    pub last_quarantine_retry_epoch: AtomicU64,
    /// Last snapshot fingerprint whose local reconciliation completed with zero unconfirmed drop errors.
    last_applied_fingerprint: Mutex<Option<CatalogFingerprint>>,
    /// Per-object unresolved local `DROP VIEW` failures (canonical key -> revision whose stale local
    /// drop failed). ONLY removed when that exact object is successfully dropped or replaced by a
    /// valid definition at `rev >= failed_rev` (closes FA-P1-08).
    pub unresolved_drop_failures: DashMap<String, i64>,
    /// Derived from `!unresolved_drop_failures.is_empty()` and shared with `HealthState` so `/ready`
    /// immediately returns 503 whenever ANY local drop failure remains unresolved (FA-P1-08).
    pub drop_failure_unhealthy: Arc<AtomicBool>,
}

impl CatalogState {
    pub fn new() -> Self {
        Self {
            applied_view_meta: DashMap::new(),
            catalog_digest: Mutex::new(None),
            managed_views: ManagedViews::default(),
            applied_revision: AtomicI64::new(0),
            initial_sync_done: AtomicBool::new(false),
            last_sync_epoch_secs: AtomicU64::new(0),
            consecutive_errors: AtomicU64::new(0),
            applied_view_revs: DashMap::new(),
            broken_views: DashMap::new(),
            quarantined_view_revs: DashMap::new(),
            last_quarantine_retry_epoch: AtomicU64::new(0),
            last_applied_fingerprint: Mutex::new(None),
            unresolved_drop_failures: DashMap::new(),
            drop_failure_unhealthy: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn with_drop_failure_flag(mut self, flag: Arc<AtomicBool>) -> Self {
        self.drop_failure_unhealthy = flag;
        self.sync_drop_health();
        self
    }

    fn sync_drop_health(&self) {
        self.drop_failure_unhealthy
            .store(!self.unresolved_drop_failures.is_empty(), Ordering::SeqCst);
    }

    /// Record an unresolved local `DROP VIEW` failure for `view_name` at `rev` and immediately
    /// revoke `/ready` (503) across both background sync AND inline refresh (FA-P1-08).
    pub fn mark_drop_failed(&self, view_name: &str, rev: i64) {
        let key = canonical_view_key(view_name);
        self.unresolved_drop_failures
            .entry(key)
            .and_modify(|cur| {
                if rev > *cur {
                    *cur = rev;
                }
            })
            .or_insert(rev);
        self.sync_drop_health();
    }

    /// Clear an unresolved local `DROP VIEW` failure for `view_name` ONLY once the object has been
    /// dropped or replaced cleanly at `rev >= failed_rev`, restoring `/ready` only when ALL
    /// unresolved drop failures have cleared (FA-P1-08).
    pub fn mark_drop_resolved(&self, view_name: &str, rev: i64) {
        let key = canonical_view_key(view_name);
        let _ = self
            .unresolved_drop_failures
            .remove_if(&key, |_, failed_rev| rev >= *failed_rev);
        self.sync_drop_health();
    }

    pub fn has_unresolved_drop_failures(&self) -> bool {
        !self.unresolved_drop_failures.is_empty()
    }

    pub fn has_unresolved_drop_failure(&self, view_name: &str) -> bool {
        self.unresolved_drop_failures
            .contains_key(&canonical_view_key(view_name))
    }

    pub fn applied_revision(&self) -> i64 {
        self.applied_revision.load(Ordering::SeqCst)
    }

    pub fn advance_revision(&self, rev: i64) {
        self.applied_revision.fetch_max(rev, Ordering::SeqCst);
    }

    /// Record that `view_name` at `rev` has been CONFIRMED applied (or dropped) locally in DuckDB.
    /// FA-P1-08: NEVER clears a quarantine for a HIGHER revision (`rev < q_rev`).
    pub fn confirm_applied(&self, view_name: &str, rev: i64) {
        let key = canonical_view_key(view_name);
        if let Some(q_rev) = self.quarantined_view_revs.get(&key).map(|e| *e.value()) {
            if rev < q_rev {
                return;
            }
        }
        self.applied_view_revs
            .entry(key.clone())
            .and_modify(|cur| {
                if rev > *cur {
                    *cur = rev;
                }
            })
            .or_insert(rev);
        self.broken_views.remove(&key);
        self.quarantined_view_revs.remove(&key);
        self.mark_drop_resolved(view_name, rev);
    }

    /// Record a quarantined (broken) view WITHOUT confirming it in `applied_view_revs`.
    /// Monotonic on revision so an older failure never overwrites a newer quarantined revision.
    pub fn mark_quarantined(&self, view_name: &str, rev: i64, err: String) {
        let key = canonical_view_key(view_name);
        if let Some(cur_q) = self.quarantined_view_revs.get(&key).map(|e| *e.value()) {
            if rev < cur_q {
                return;
            }
        }
        self.broken_views.insert(key.clone(), err);
        self.quarantined_view_revs.insert(key, rev);
        self.last_quarantine_retry_epoch
            .store(now_epoch_secs(), Ordering::Relaxed);
    }

    pub fn is_broken(&self, view_name: &str) -> bool {
        self.broken_views.contains_key(&canonical_view_key(view_name))
    }

    pub fn get_applied_rev(&self, view_name: &str) -> Option<i64> {
        self.applied_view_revs
            .get(&canonical_view_key(view_name))
            .map(|e| *e.value())
    }

    pub fn get_quarantined_rev(&self, view_name: &str) -> Option<i64> {
        self.quarantined_view_revs
            .get(&canonical_view_key(view_name))
            .map(|e| *e.value())
    }

    /// Return confirmed local revisions per view. When `include_quarantined` is false,
    /// quarantined views are omitted so `load_delta` re-fetches and retries them for self-healing.
    pub fn snapshot_effective_revs(&self, include_quarantined: bool) -> HashMap<String, i64> {
        let mut map = HashMap::with_capacity(
            self.applied_view_revs.len() + self.quarantined_view_revs.len(),
        );
        for e in self.applied_view_revs.iter() {
            map.insert(e.key().clone(), *e.value());
        }
        if include_quarantined {
            for e in self.quarantined_view_revs.iter() {
                // FA-P1-08: NEVER suppress objects with unresolved drop failures from delta polling!
                if self.unresolved_drop_failures.contains_key(e.key()) {
                    continue;
                }
                map.entry(e.key().clone())
                    .and_modify(|cur| {
                        if *e.value() > *cur {
                            *cur = *e.value();
                        }
                    })
                    .or_insert(*e.value());
            }
        }
        // FA-P1-08: Always omit views with unresolved drop failures so load_delta re-fetches & retries them!
        for e in self.unresolved_drop_failures.iter() {
            map.remove(e.key());
        }
        map
    }

    pub fn last_applied_fingerprint(&self) -> Option<CatalogFingerprint> {
        self.last_applied_fingerprint
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn set_applied_fingerprint(&self, fp: Option<CatalogFingerprint>) {
        *self
            .last_applied_fingerprint
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = fp;
    }

    pub fn mark_sync_success(&self) {
        let now = now_epoch_secs();
        self.last_sync_epoch_secs.store(now, Ordering::SeqCst);
        self.consecutive_errors.store(0, Ordering::SeqCst);
    }

    pub fn mark_sync_error(&self) -> u64 {
        self.consecutive_errors.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn sync_lag_secs(&self) -> u64 {
        let last = self.last_sync_epoch_secs.load(Ordering::SeqCst);
        if last == 0 {
            return 0;
        }
        now_epoch_secs().saturating_sub(last)
    }
}

pub fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

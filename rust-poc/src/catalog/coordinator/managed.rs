use super::{refresh_local_under_ddl_lock, CatalogCoordinator};
use crate::catalog::{
    canonical_view_key as key,
    publish::*,
    reconciler::{extract_view_dependencies, reconcile_records},
    sha256, ViewRecord,
};
use crate::config::escape_sql_literal;
use crate::engine::{quote_ident, readonly_exec::verify_publish, Engine};
use std::sync::Arc;

fn validate(engine: &Engine, p: Publish) -> Result<Intent> {
    let name = &p.target_view_name;
    let uris = p
        .manifest_ref
        .as_ref()
        .map(|m| m.allowed_manifest_uris.clone());
    verify_publish(
        engine,
        &p.controlled_select_sql,
        uris.as_deref().unwrap_or_default(),
    )?;
    let conn = engine
        .open_dedicated_connection()
        .map_err(|_| Failure::Internal)?;
    let ident = quote_ident(name);
    conn.execute_batch("BEGIN").map_err(|_| Failure::Internal)?;
    let run = || -> Result<_> {
        conn.execute_batch(&format!(
            "CREATE OR REPLACE VIEW main.{ident} AS {}",
            p.controlled_select_sql
        ))
        .map_err(|_| Failure::Invalid)?;
        if let Some(c) = &p.view_comment {
            conn.execute_batch(&format!(
                "COMMENT ON VIEW main.{ident} IS '{}'",
                escape_sql_literal(c)
            ))
            .map_err(|_| Failure::Invalid)?;
        }
        for (col, c) in &p.column_comments_map {
            conn.execute_batch(&format!(
                "COMMENT ON COLUMN main.{ident}.{} IS '{}'",
                quote_ident(col),
                escape_sql_literal(c)
            ))
            .map_err(|_| Failure::Invalid)?;
        }
        let sql:String=conn.query_row("SELECT sql FROM duckdb_views() WHERE database_name=current_database() AND schema_name='main' AND NOT internal AND NOT temporary AND translate(view_name,'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz')=?",[key(name)],|r|r.get(0)).map_err(|_|Failure::Invalid)?;
        let mut stmt=conn.prepare("SELECT view_name FROM duckdb_views() WHERE database_name=current_database() AND schema_name='main' AND NOT internal AND NOT temporary").map_err(|_|Failure::Internal)?;
        let names = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|_| Failure::Internal)?
            .collect::<std::result::Result<_, _>>()
            .map_err(|_| Failure::Internal)?;
        let depends = extract_view_dependencies(&conn, name, &sql, &names);
        conn.prepare(&format!("SELECT * FROM main.{ident} LIMIT 0"))
            .map_err(|_| Failure::Invalid)?;
        Ok((sql, depends))
    };
    let result = run();
    conn.execute_batch("ROLLBACK")
        .map_err(|_| Failure::Internal)?;
    let (sql, depends_on) = result?;
    let mut deps = p.immutable_deps_closure;
    for n in &depends_on {
        let id = engine
            .managed_views
            .identity(n)
            .ok_or(Failure::Dependency)?;
        deps.push(Dependency {
            view_name: n.clone(),
            min_rev: Some(id.revision),
            definition_digest: Some(id.hash.iter().map(|b| format!("{b:02x}")).collect()),
            manifest_digest: id.manifest_digest,
        });
    }
    Ok(Intent {
        request_id: p.request_id,
        attempt: p.attempt_id,
        digest: p.request_digest,
        expected: p.expected_old_rev,
        generation: p.expected_old_publish_gen,
        deps,
        record: ViewRecord {
            view_name: p.target_view_name,
            definition_digest: Some(sha256(&sql)),
            view_sql: sql,
            view_comment: p.view_comment,
            column_comments: p.column_comments_map,
            depends_on,
            deleted: false,
            revision: 0,
            publish_gen: p.new_business_publish_gen,
            manifest_digest: p.manifest_ref.map(|m| m.manifest_digest),
            allowed_manifest_uris: uris,
        },
    })
}

impl CatalogCoordinator {
    pub async fn receipt(&self, q: Lookup) -> Result<Option<Receipt>> {
        q.validate()?;
        self.store.lookup(&q).await
    }
    pub async fn publish(self: Arc<Self>, mut p: Publish) -> Result<(Receipt, bool)> {
        p.validate(&self.engine.config.allowed_directories)?;
        let _permit = self
            .ddl_queue
            .try_acquire()
            .map_err(|_| Failure::Unavailable)?;
        let _ddl = self.engine.ddl_mutex.lock().await;
        // A committed request remains replayable even after its dependencies disappear.
        if let Some(r) = self
            .receipt(Lookup {
                request_id: Some(p.request_id.clone()),
                ..Default::default()
            })
            .await?
        {
            if r.status == "COMMITTED"
                && key(&r.target_view_name) == key(&p.target_view_name)
                && r.request_digest == p.request_digest
                && r.new_publish_gen == p.new_business_publish_gen
            {
                return Ok((r, true));
            }
            return Err(Failure::Idempotency);
        }
        refresh_local_under_ddl_lock(&self.store, &self.engine, &self.state)
            .await
            .map_err(|_| Failure::Unavailable)?;
        for d in &p.immutable_deps_closure {
            let meta = self
                .state
                .applied_view_meta
                .get(&key(&d.view_name))
                .ok_or(Failure::Dependency)?;
            if meta.revision < d.min_rev.unwrap_or(0)
                || d.definition_digest
                    .as_ref()
                    .is_some_and(|s| s != &meta.definition_digest)
                || d.manifest_digest.is_some() && d.manifest_digest != meta.manifest_digest
            {
                return Err(Failure::Dependency);
            }
        }
        let engine = self.engine.clone();
        let intent = tokio::task::spawn_blocking(move || validate(&engine, p))
            .await
            .map_err(|_| Failure::Internal)??;
        self.apply_controlled(intent).await
    }
    pub async fn drop_orphan(self: Arc<Self>, p: DropOrphan) -> Result<(Receipt, bool)> {
        let intent = p.intent()?;
        let _permit = self
            .ddl_queue
            .try_acquire()
            .map_err(|_| Failure::Unavailable)?;
        let _ddl = self.engine.ddl_mutex.lock().await;
        self.apply_controlled(intent).await
    }
    async fn apply_controlled(&self, i: Intent) -> Result<(Receipt, bool)> {
        let (receipt, replay) = self.store.controlled(&i, &self.instance_id).await?;
        if replay {
            return Ok((receipt, true));
        }
        let mut rec = i.record;
        rec.revision = receipt.committed_rev;
        let engine = self.engine.clone();
        let state = self.state.clone();
        let name = rec.view_name.clone();
        let ok = tokio::task::spawn_blocking(move || {
            let Ok(conn) = engine.open_dedicated_connection() else {
                return false;
            };
            let report = reconcile_records(&conn, std::slice::from_ref(&rec), &state);
            report.failed_drops == 0
                && state.get_applied_rev(&rec.view_name) == Some(rec.revision)
                && !state.is_broken(&rec.view_name)
        })
        .await
        .unwrap_or(false);
        if !ok {
            self.state.managed_views.revoke(&name);
            self.state.applied_view_meta.remove(&key(&name));
            self.state.mark_quarantined(
                &name,
                receipt.committed_rev,
                "Committed local replay failed".into(),
            );
            self.state.set_applied_fingerprint(None);
            return Err(Failure::Local(Box::new(receipt)));
        }
        Ok((receipt, false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{memory_store::MemoryCatalogStore, CatalogState};
    #[tokio::test]
    async fn wave2_committed_local_failure_receipt_and_jump() {
        let engine = Arc::new(Engine::open(Default::default()).unwrap());
        let mut state = CatalogState::new();
        state.managed_views = engine.managed_views.clone();
        let c = Arc::new(CatalogCoordinator::new(
            Arc::new(MemoryCatalogStore::new()),
            engine,
            Arc::new(state),
            "test".into(),
        ));
        let p:Publish=serde_json::from_str(r#"{"requestId":"r","requestDigest":"digest","attemptId":"a","targetViewName":"__ver_t","createMode":"CREATE_STRICT","controlledSelectSql":"SELECT 9 AS i","columnCommentsMap":{"i":"o';k"},"expectedOldRev":0,"expectedOldPublishGen":0,"newBusinessPublishGen":4}"#).unwrap();
        let (first, replay) = c.clone().publish(p.clone()).await.unwrap();
        assert!(!replay);
        assert!(c.clone().publish(p.clone()).await.unwrap().1);
        let mut changed = p.clone();
        changed.new_business_publish_gen = 7;
        assert!(matches!(
            c.clone().publish(changed.clone()).await,
            Err(Failure::Idempotency)
        ));
        changed.request_id = "second".into();
        changed.create_mode = Mode::Replace;
        changed.expected_old_rev = first.committed_rev;
        changed.expected_old_publish_gen = 4;
        let mut intent = validate(&c.engine, changed).unwrap();
        intent
            .record
            .column_comments
            .insert("absent".into(), "bad".into());
        let _lock = c.engine.ddl_mutex.lock().await;
        assert!(matches!(
            c.apply_controlled(intent).await,
            Err(Failure::Local(_))
        ));
        let r = c
            .receipt(Lookup {
                request_id: Some("second".into()),
                ..Default::default()
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!((r.previous_publish_gen, r.new_publish_gen), (4, 7));
        assert!(c.state.is_broken("__ver_t") && !c.state.applied_view_meta.contains_key("__ver_t"));
    }
}

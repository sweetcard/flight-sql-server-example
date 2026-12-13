use super::{retry_catalog_tx, MysqlCatalogStore, TxAttemptError, ViewRecord};
use crate::catalog::{canonical_view_key as key, publish::*};
use mysql_async::{prelude::*, Row, TxOpts};
use std::collections::{BTreeMap, BTreeSet, HashMap};

type AttemptError = TxAttemptError<Failure>;
type Attempt<T> = std::result::Result<T, AttemptError>;

impl From<Failure> for AttemptError {
    fn from(failure: Failure) -> Self {
        Self::Fatal(failure)
    }
}

impl From<mysql_async::Error> for AttemptError {
    fn from(error: mysql_async::Error) -> Self {
        match error {
            mysql_async::Error::Server(e)
                if matches!(e.code, 1205 | 1213 | 4012 | 4013 | 4030 | 6325) =>
            {
                Self::PreCommitRetryable(Failure::Unavailable)
            }
            _ => Self::Fatal(Failure::Unavailable),
        }
    }
}

pub(super) async fn lookup(c: &mut impl Queryable, q: &Lookup) -> Result<Option<Receipt>> {
    read_receipt(c, q, false).await.map_err(|e| match e {
        AttemptError::Fatal(f) | AttemptError::PreCommitRetryable(f) => f,
    })
}

async fn read_receipt(c: &mut impl Queryable, q: &Lookup, lock: bool) -> Attempt<Option<Receipt>> {
    q.validate()?;
    let mut sql=String::from("SELECT request_id,attempt_id,target_view_name,request_digest,status,committed_rev,previous_rev,previous_publish_gen,new_publish_gen,definition_digest,manifest_digest,updated_by,CAST(created_at AS CHAR) FROM engine_catalog_publish_receipts WHERE ");
    let mut p = Vec::new();
    if let Some(id) = &q.request_id {
        sql.push_str("request_id=?");
        p.push(id.clone());
    }
    if let Some(n) = &q.target_view_name {
        if !p.is_empty() {
            sql.push_str(" AND ");
        }
        sql.push_str("canonical_key=? AND request_digest=?");
        p.push(key(n));
        p.push(q.request_digest.clone().ok_or(Failure::Invalid)?);
    }
    sql.push_str(" ORDER BY committed_rev DESC LIMIT 1");
    if lock {
        sql.push_str(" FOR UPDATE");
    }
    let row: Option<Row> = c.exec_first(sql, p).await?;
    row.map(|r| -> Result<_> {
        macro_rules! col {
            ($n:literal) => {
                r.get_opt($n)
                    .ok_or(Failure::Internal)?
                    .map_err(|_| Failure::Internal)?
            };
        }
        Ok(Receipt {
            request_id: col!(0),
            attempt_id: col!(1),
            target_view_name: col!(2),
            request_digest: col!(3),
            status: col!(4),
            committed_rev: col!(5),
            previous_rev: col!(6),
            previous_publish_gen: col!(7),
            new_publish_gen: col!(8),
            definition_digest: col!(9),
            manifest_digest: col!(10),
            updated_by: col!(11),
            created_at: col!(12),
        })
    })
    .transpose()
    .map_err(Into::into)
}

const LOCK_VIEWS: &str = "SELECT view_name,revision,publish_gen,deleted,definition_digest,manifest_digest,depends_on_json \
    FROM engine_catalog_views FORCE INDEX (uk_views_canonical_key)";
const ACTIVE_REFS: &str =
    "SELECT view_name, depends_on_json FROM engine_catalog_views WHERE deleted = 0";

fn lock_sql(drop_orphan: bool, count: usize) -> String {
    if drop_orphan {
        format!("{LOCK_VIEWS} WHERE canonical_key = ? FOR UPDATE")
    } else {
        let params = vec!["?"; count].join(",");
        format!(
            "{LOCK_VIEWS} WHERE canonical_key IN ({params}) ORDER BY canonical_key ASC FOR UPDATE"
        )
    }
}

fn check_references(k: &str, rows: Vec<(String, String)>) -> Result<()> {
    for (_, json) in rows {
        let deps: Vec<String> = serde_json::from_str(&json).map_err(|_| Failure::Internal)?;
        if deps.iter().any(|n| key(n) == k) {
            return Err(Failure::Referenced);
        }
    }
    Ok(())
}

enum Prepared {
    Write(Receipt),
    Replay(Receipt),
    DuplicateView,
    DuplicateReceipt,
}

pub(super) async fn commit(
    store: &MysqlCatalogStore,
    i: &Intent,
    by: &str,
) -> Result<(Receipt, bool)> {
    let q = Lookup {
        request_id: Some(i.request_id.clone()),
        ..Default::default()
    };
    let (tx, prepared) = retry_catalog_tx("controlled", || async {
        let mut opts = TxOpts::default();
        opts.with_isolation_level(mysql_async::IsolationLevel::ReadCommitted);
        let mut tx = store.pool.start_transaction(opts).await?;
        match prepare(&mut tx, i, by, &q).await {
            Ok(p) => Ok((tx, p)),
            Err(e) => {
                tx.rollback()
                    .await
                    .map_err(|_| AttemptError::Fatal(Failure::Unavailable))?;
                Err(e)
            }
        }
    })
    .await?;

    // Never retry a COMMIT, even if the server reports a contention code.
    if let Prepared::Write(r) = prepared {
        tx.commit().await?;
        store.maybe_prune_rev_alloc(r.committed_rev);
        return Ok((r, false));
    }
    tx.rollback().await?;
    if let Prepared::Replay(old) = prepared {
        return Ok((i.replay(old)?, true));
    }
    // An absent key may race another insert under READ COMMITTED. Only observe the winner.
    let mut conn = store.pool.get_conn().await?;
    if let Some(old) = lookup(&mut conn, &q).await? {
        return Ok((i.replay(old)?, true));
    }
    if matches!(prepared, Prepared::DuplicateReceipt) {
        return Err(Failure::Unavailable);
    }
    let (actual, current) = conn
        .exec_first(
            "SELECT revision,publish_gen FROM engine_catalog_views WHERE canonical_key=?",
            (key(&i.record.view_name),),
        )
        .await?
        .ok_or(Failure::Unavailable)?;
    Err(Failure::Conflict {
        target: i.record.view_name.clone(),
        expected: i.expected,
        generation: i.generation,
        actual,
        current,
    })
}

async fn prepare(
    tx: &mut mysql_async::Transaction<'_>,
    i: &Intent,
    by: &str,
    q: &Lookup,
) -> Attempt<Prepared> {
    if let Some(old) = read_receipt(tx, q, true).await? {
        return Ok(Prepared::Replay(old));
    }
    let rec = &i.record;
    let k = key(&rec.view_name);
    let mut keys = BTreeSet::from([k.clone()]);
    if !rec.deleted {
        keys.extend(i.deps.iter().map(|d| key(&d.view_name)));
    }
    // Phase 1: every publisher referencing k locks the same row as the orphan drop.
    let query = lock_sql(rec.deleted, keys.len());
    let args = keys.iter().cloned().collect::<Vec<_>>();
    type Locked = (String, i64, i64, i8, Option<String>, Option<String>, String);
    let mut rows: Vec<Locked> = tx.exec(query, args).await?;
    let legacy: Vec<Locked> = tx
        .query(format!(
            "{LOCK_VIEWS} WHERE canonical_key IS NULL ORDER BY view_name ASC FOR UPDATE"
        ))
        .await?;
    rows.extend(legacy.into_iter().filter(|r| keys.contains(&key(&r.0))));
    let mut views = HashMap::new();
    for (view_name, revision, publish_gen, deleted, definition_digest, manifest_digest, json) in
        rows
    {
        let depends_on = if deleted == 0 {
            serde_json::from_str(&json).map_err(|_| Failure::Internal)?
        } else {
            vec![]
        };
        if views
            .insert(
                key(&view_name),
                ViewRecord {
                    view_name,
                    revision,
                    publish_gen,
                    deleted: deleted != 0,
                    definition_digest,
                    manifest_digest,
                    depends_on,
                    view_sql: String::new(),
                    view_comment: None,
                    column_comments: BTreeMap::new(),
                    allowed_manifest_uris: None,
                },
            )
            .is_some()
        {
            return Err(Failure::Internal.into());
        }
    }
    let attempt: Option<String> = if rec.deleted {
        tx.exec_first("SELECT attempt_id FROM engine_catalog_publish_receipts WHERE canonical_key=? AND committed_rev=? AND status='COMMITTED' FOR UPDATE",(&k,i.expected)).await?
    } else {
        None
    };
    // A simultaneous publication may have finished while we waited for its row.
    if let Some(old) = read_receipt(tx, q, true).await? {
        return Ok(Prepared::Replay(old));
    }
    let prev = i.check(&views, attempt.as_deref())?;
    if rec.deleted {
        // Phase 2: a separate RC snapshot sees references committed while waiting for k,
        // including rows before k in primary-key order. Never lock the whole catalog.
        check_references(&k, tx.query(ACTIVE_REFS).await?)?;
    }
    let rev = MysqlCatalogStore::next_revision(tx)
        .await
        .map_err(|e| match e {
            TxAttemptError::PreCommitRetryable(_) => {
                AttemptError::PreCommitRetryable(Failure::Unavailable)
            }
            TxAttemptError::Fatal(_) => AttemptError::Fatal(Failure::Unavailable),
        })?;
    if rev <= prev.0 {
        return Err(Failure::Internal.into());
    }
    let r = i.receipt(prev, rev, by);
    let deps = serde_json::to_string(&rec.depends_on).map_err(|_| Failure::Invalid)?;
    if deps.len() > 65535 {
        return Err(Failure::Invalid.into());
    }
    let uris = rec
        .allowed_manifest_uris
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|_| Failure::Invalid)?;
    if let Some(old) = views.get(&k) {
        tx.exec_drop(
            "DELETE FROM engine_catalog_column_comments WHERE view_name=?",
            (&old.view_name,),
        )
        .await?;
        tx.exec_drop("UPDATE engine_catalog_views SET canonical_key=?,view_sql=?,view_comment=?,depends_on_json=?,deleted=?,revision=?,publish_gen=?,definition_digest=?,manifest_digest=?,allowed_manifest_uris=?,updated_by=? WHERE view_name=?",
 (&k,&rec.view_sql,&rec.view_comment,&deps,rec.deleted,rev,rec.publish_gen,&rec.definition_digest,&rec.manifest_digest,&uris,by,&old.view_name)).await?;
    } else {
        let inserted=tx.exec_drop("INSERT INTO engine_catalog_views(canonical_key,view_sql,view_comment,depends_on_json,deleted,revision,publish_gen,definition_digest,manifest_digest,allowed_manifest_uris,updated_by,view_name) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
 (&k,&rec.view_sql,&rec.view_comment,&deps,rec.deleted,rev,rec.publish_gen,&rec.definition_digest,&rec.manifest_digest,&uris,by,&rec.view_name)).await;
        if matches!(&inserted,Err(mysql_async::Error::Server(e)) if e.code==1062) {
            return Ok(Prepared::DuplicateView);
        }
        inserted?;
    }
    let pk = views.get(&k).map_or(&rec.view_name, |v| &v.view_name);
    for (col, text) in &rec.column_comments {
        tx.exec_drop("INSERT INTO engine_catalog_column_comments(view_name,column_name,comment_text,revision) VALUES(?,?,?,?)",(pk,col,text,rev)).await?;
    }
    let sql="INSERT INTO engine_catalog_publish_receipts(request_id,attempt_id,target_view_name,canonical_key,request_digest,status,committed_rev,previous_rev,previous_publish_gen,new_publish_gen,definition_digest,manifest_digest,updated_by) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)";
    let inserted = tx
        .exec_drop(
            sql,
            mysql_async::Params::Positional(vec![
                r.request_id.clone().into(),
                r.attempt_id.clone().into(),
                r.target_view_name.clone().into(),
                k.into(),
                r.request_digest.clone().into(),
                r.status.clone().into(),
                rev.into(),
                r.previous_rev.into(),
                r.previous_publish_gen.into(),
                r.new_publish_gen.into(),
                r.definition_digest.clone().into(),
                r.manifest_digest.clone().into(),
                by.into(),
            ]),
        )
        .await;
    if matches!(&inserted,Err(mysql_async::Error::Server(e)) if e.code==1062) {
        return Ok(Prepared::DuplicateReceipt);
    }
    inserted?;
    Ok(Prepared::Write(r))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wave2_r2_orphan_lock_then_active_snapshot() {
        let drop_sql = lock_sql(true, 1);
        assert!(drop_sql.ends_with("WHERE canonical_key = ? FOR UPDATE"));
        let publish_sql = lock_sql(false, 2);
        assert!(publish_sql
            .ends_with("WHERE canonical_key IN (?,?) ORDER BY canonical_key ASC FOR UPDATE"));
        assert!(ACTIVE_REFS.ends_with("WHERE deleted = 0"));
        for name in ["2026_kpi", "KPI_Report"] {
            let fresh = vec![(name.into(), r#"["__VER_race"]"#.into())];
            assert!(matches!(
                check_references("__ver_race", fresh),
                Err(Failure::Referenced)
            ));
        }
        assert!(check_references("__ver_race", vec![("BizView".into(), "[]".into())]).is_ok());
    }

    #[tokio::test]
    async fn wave2_r2_contention_only_retry() {
        use std::cell::Cell;
        for code in [1205, 1213, 4012, 4013, 4030, 6325, 1062, 2006, 2013] {
            let error = mysql_async::Error::Server(mysql_async::ServerError {
                code,
                message: "sample 1205".into(),
                state: "HY000".into(),
            });
            assert_eq!(
                matches!(
                    AttemptError::from(error),
                    AttemptError::PreCommitRetryable(_)
                ),
                !matches!(code, 1062 | 2006 | 2013)
            );
        }
        for failure in [
            Failure::Dependency,
            Failure::Idempotency,
            Failure::Referenced,
            Failure::Attempt,
            Failure::Conflict {
                target: "x".into(),
                expected: 1,
                generation: 1,
                actual: 2,
                current: 2,
            },
        ] {
            assert!(matches!(
                AttemptError::from(failure),
                AttemptError::Fatal(_)
            ));
        }
        let calls = Cell::new(0);
        let result: Result<()> = retry_catalog_tx("test", || async {
            calls.set(calls.get() + 1);
            if calls.get() == 1 {
                Err(AttemptError::PreCommitRetryable(Failure::Unavailable))
            } else {
                Err(Failure::Dependency.into())
            }
        })
        .await;
        assert!(matches!(result, Err(Failure::Dependency)));
        assert_eq!(calls.get(), 2);
    }
}

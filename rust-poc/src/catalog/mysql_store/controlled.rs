use super::{MysqlCatalogStore, ViewRecord};
use crate::catalog::{canonical_view_key as key, publish::*};
use mysql_async::{prelude::*, Row, TxOpts};
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub(super) async fn lookup(
    c: &mut impl Queryable,
    q: &Lookup,
    lock: bool,
) -> Result<Option<Receipt>> {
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
    row.map(|r| {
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
}

// No advisory lock or write retry. An absent key may race another insert
// under READ COMMITTED. After a duplicate key, only observe the winner.
pub(super) async fn commit(
    store: &MysqlCatalogStore,
    i: &Intent,
    by: &str,
) -> Result<(Receipt, bool)> {
    let mut conn = store.pool.get_conn().await?;
    let mut opts = TxOpts::default();
    opts.with_isolation_level(mysql_async::IsolationLevel::ReadCommitted);
    let mut tx = conn.start_transaction(opts).await?;
    let q = Lookup {
        request_id: Some(i.request_id.clone()),
        ..Default::default()
    };
    if let Some(old) = lookup(&mut tx, &q, true).await? {
        tx.rollback().await?;
        return Ok((i.replay(old)?, true));
    }
    let rec = &i.record;
    let k = key(&rec.view_name);
    let keys: BTreeSet<_> = std::iter::once(k.clone())
        .chain(i.deps.iter().map(|d| key(&d.view_name)))
        .collect();
    let mut query=String::from("SELECT view_name,revision,publish_gen,deleted,definition_digest,manifest_digest,depends_on_json FROM engine_catalog_views");
    let mut args = vec![];
    if !rec.deleted {
        query.push_str(&format!(
            " WHERE canonical_key IN ({}) OR canonical_key IS NULL",
            vec!["?"; keys.len()].join(",")
        ));
        args.extend(keys.iter().cloned());
    }
    query.push_str(" ORDER BY canonical_key FOR UPDATE");
    type Locked = (String, i64, i64, i8, Option<String>, Option<String>, String);
    let rows: Vec<Locked> = tx.exec(query, args).await?;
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
            return Err(Failure::Internal);
        }
    }
    let attempt: Option<String> = if rec.deleted {
        tx.exec_first("SELECT attempt_id FROM engine_catalog_publish_receipts WHERE canonical_key=? AND committed_rev=? AND status='COMMITTED' FOR UPDATE",(&k,i.expected)).await?
    } else {
        None
    };
    // A simultaneous publication may have finished while we waited for its row.
    if let Some(old) = lookup(&mut tx, &q, true).await? {
        tx.rollback().await?;
        return Ok((i.replay(old)?, true));
    }
    let prev = i.check(&views, attempt.as_deref())?;
    let rev = MysqlCatalogStore::next_revision(&mut tx)
        .await
        .map_err(|_| Failure::Unavailable)?;
    if rev <= prev.0 {
        return Err(Failure::Internal);
    }
    let r = i.receipt(prev, rev, by);
    let deps = serde_json::to_string(&rec.depends_on).map_err(|_| Failure::Invalid)?;
    if deps.len() > 65535 {
        return Err(Failure::Invalid);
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
            tx.rollback().await?;
            if let Some(old) = lookup(&mut conn, &q, false).await? {
                return Ok((i.replay(old)?, true));
            }
            let (actual, current) = conn
                .exec_first(
                    "SELECT revision,publish_gen FROM engine_catalog_views WHERE canonical_key=?",
                    (&k,),
                )
                .await?
                .ok_or(Failure::Unavailable)?;
            return Err(Failure::Conflict {
                target: rec.view_name.clone(),
                expected: i.expected,
                generation: i.generation,
                actual,
                current,
            });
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
        tx.rollback().await?;
        let old = lookup(&mut conn, &q, false)
            .await?
            .ok_or(Failure::Unavailable)?;
        return Ok((i.replay(old)?, true));
    }
    inserted?;
    tx.commit().await?;
    Ok((r, false))
}

//! Shared controlled-write contract. Each store evaluates these rules under its write lock.
use super::{canonical_view_key as key, sha256, ViewRecord};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Manifest {
    pub manifest_digest: String,
    pub allowed_manifest_uris: Vec<String>,
}
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Dependency {
    pub view_name: String,
    pub min_rev: Option<i64>,
    pub definition_digest: Option<String>,
    pub manifest_digest: Option<String>,
}
#[derive(Deserialize, Clone, PartialEq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Mode {
    CreateStrict,
    Replace,
}
#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Publish {
    pub request_id: String,
    pub attempt_id: String,
    pub target_view_name: String,
    pub create_mode: Mode,
    pub controlled_select_sql: String,
    pub view_comment: Option<String>,
    pub column_comments_map: BTreeMap<String, String>,
    pub manifest_ref: Option<Manifest>,
    #[serde(default)]
    pub immutable_deps_closure: Vec<Dependency>,
    pub expected_old_rev: i64,
    pub expected_old_publish_gen: i64,
    pub new_business_publish_gen: i64,
    pub request_digest: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DropOrphan {
    pub request_id: String,
    pub attempt_id: String,
    pub target_view_name: String,
    pub expected_old_rev: i64,
    pub sealed_order_proof: String,
}
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Lookup {
    pub request_id: Option<String>,
    pub target_view_name: Option<String>,
    pub request_digest: Option<String>,
}
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Receipt {
    pub request_id: String,
    pub attempt_id: String,
    pub target_view_name: String,
    pub request_digest: String,
    pub status: String,
    pub committed_rev: i64,
    pub previous_rev: i64,
    pub previous_publish_gen: i64,
    pub new_publish_gen: i64,
    pub definition_digest: Option<String>,
    pub manifest_digest: Option<String>,
    pub updated_by: String,
    pub created_at: String,
}
#[derive(Debug)]
pub enum Failure {
    Invalid,
    Forbidden,
    Unavailable,
    Internal,
    Dependency,
    Referenced,
    Attempt,
    Idempotency,
    Conflict {
        target: String,
        expected: i64,
        generation: i64,
        actual: i64,
        current: i64,
    },
    Local(Box<Receipt>),
}
impl From<mysql_async::Error> for Failure {
    fn from(_: mysql_async::Error) -> Self {
        Self::Unavailable
    }
}
pub type Result<T> = std::result::Result<T, Failure>;
pub fn token(v: &str, max: usize) -> bool {
    !v.trim().is_empty() && v.len() <= max && !v.ends_with(' ') && !v.chars().any(char::is_control)
}
pub fn name(v: &str) -> bool {
    token(v, 255) && !v.contains('.')
}
fn comment(v: &str) -> bool {
    v.len() <= 65535 && !v.contains('\0')
}
impl Lookup {
    pub fn validate(&self) -> Result<()> {
        if self.request_id.is_none() && self.target_view_name.is_none()
            || self.target_view_name.is_some() != self.request_digest.is_some()
            || self.request_id.as_ref().is_some_and(|s| !token(s, 128))
            || self.target_view_name.as_ref().is_some_and(|s| !name(s))
            || self.request_digest.as_ref().is_some_and(|s| !token(s, 128))
        {
            return Err(Failure::Invalid);
        }
        Ok(())
    }
}
impl Publish {
    pub fn validate(&mut self, dirs: &[String]) -> Result<()> {
        let mut cols = HashSet::new();
        if !token(&self.request_id, 128)
            || !token(&self.attempt_id, 128)
            || !token(&self.request_digest, 128)
            || !name(&self.target_view_name)
            || self.expected_old_publish_gen < 0
            || self.new_business_publish_gen <= self.expected_old_publish_gen
            || match self.create_mode {
                Mode::CreateStrict => {
                    self.expected_old_rev != 0 || self.expected_old_publish_gen != 0
                }
                Mode::Replace => self.expected_old_rev <= 0,
            }
            || self.controlled_select_sql.trim().is_empty()
            || self.controlled_select_sql.len() > 512 * 1024
            || self.controlled_select_sql.contains('\0')
            || self.view_comment.as_ref().is_some_and(|v| !comment(v))
            || self
                .column_comments_map
                .iter()
                .any(|(k, v)| !name(k) || !cols.insert(key(k)) || !comment(v))
            || self.immutable_deps_closure.iter().any(|d| {
                !name(&d.view_name)
                    || d.min_rev.is_some_and(|r| r < 0)
                    || d.definition_digest
                        .as_ref()
                        .is_some_and(|v| v.len() != 64 || !v.bytes().all(|b| b.is_ascii_hexdigit()))
                    || d.manifest_digest.as_ref().is_some_and(|v| !token(v, 128))
            })
        {
            return Err(Failure::Invalid);
        }
        for dep in &mut self.immutable_deps_closure {
            if let Some(digest) = &mut dep.definition_digest {
                digest.make_ascii_lowercase();
            }
        }
        if let Some(m) = &self.manifest_ref {
            if !token(&m.manifest_digest, 128) || m.allowed_manifest_uris.is_empty() {
                return Err(Failure::Invalid);
            }
            if m.allowed_manifest_uris.iter().any(|v| {
                v.contains(['*', '[', ']'])
                    || !crate::config::valid_resource_path(v, false)
                    || !dirs.iter().any(|p| v.starts_with(p) && v.len() > p.len())
            }) {
                return Err(Failure::Forbidden);
            }
        }
        Ok(())
    }
}
pub struct Intent {
    pub record: ViewRecord,
    pub request_id: String,
    pub attempt: String,
    pub digest: String,
    pub expected: i64,
    pub generation: i64,
    pub deps: Vec<Dependency>,
}
impl DropOrphan {
    pub fn intent(self) -> Result<Intent> {
        let n = &self.target_view_name;
        if !name(n)
            || !(n.starts_with("__ver_") || n.starts_with("__tech_"))
            || !token(&self.request_id, 128)
            || !token(&self.attempt_id, 128)
            || self.sealed_order_proof.trim().is_empty()
            || self.expected_old_rev <= 0
        {
            return Err(Failure::Invalid);
        }
        let digest = sha256(
            &serde_json::to_string(&(
                key(n),
                &self.attempt_id,
                self.expected_old_rev,
                &self.sealed_order_proof,
            ))
            .map_err(|_| Failure::Invalid)?,
        );
        Ok(Intent {
            digest,
            request_id: self.request_id,
            attempt: self.attempt_id,
            expected: self.expected_old_rev,
            generation: 0,
            deps: vec![],
            record: ViewRecord {
                view_name: self.target_view_name,
                view_sql: String::new(),
                view_comment: None,
                column_comments: BTreeMap::new(),
                depends_on: vec![],
                deleted: true,
                revision: 0,
                publish_gen: 0,
                definition_digest: None,
                manifest_digest: None,
                allowed_manifest_uris: None,
            },
        })
    }
}
impl Intent {
    pub fn status(&self) -> &'static str {
        if self.record.deleted {
            "ORPHAN_DROPPED"
        } else {
            "COMMITTED"
        }
    }
    pub fn replay(&self, r: Receipt) -> Result<Receipt> {
        if self.status() != r.status
            || key(&self.record.view_name) != key(&r.target_view_name)
            || self.digest != r.request_digest
            || self.record.publish_gen != r.new_publish_gen
        {
            return Err(Failure::Idempotency);
        }
        Ok(r)
    }
    pub fn check(
        &self,
        views: &HashMap<String, ViewRecord>,
        attempt: Option<&str>,
    ) -> Result<(i64, i64)> {
        let k = key(&self.record.view_name);
        let old = views.get(&k);
        let (actual, current) = old.map_or((0, 0), |r| (r.revision, r.publish_gen));
        let active = old.is_some_and(|r| !r.deleted);
        for d in &self.deps {
            if !views.get(&key(&d.view_name)).is_some_and(|r| {
                !r.deleted
                    && r.revision >= d.min_rev.unwrap_or(0)
                    && (d.definition_digest.is_none() || d.definition_digest == r.definition_digest)
                    && (d.manifest_digest.is_none() || d.manifest_digest == r.manifest_digest)
            }) {
                return Err(Failure::Dependency);
            }
        }
        if if self.expected == 0 {
            active
        } else {
            !active
                || actual != self.expected
                || (!self.record.deleted && current != self.generation)
        } {
            return Err(Failure::Conflict {
                target: self.record.view_name.clone(),
                expected: self.expected,
                generation: self.generation,
                actual,
                current,
            });
        }
        if self.record.deleted {
            if attempt.is_some_and(|a| a != self.attempt) {
                return Err(Failure::Attempt);
            }
            if views
                .values()
                .any(|r| !r.deleted && r.depends_on.iter().any(|n| key(n) == k))
            {
                return Err(Failure::Referenced);
            }
        }
        Ok((actual, current))
    }
    pub fn receipt(
        &self,
        (previous_rev, previous_publish_gen): (i64, i64),
        committed_rev: i64,
        by: &str,
    ) -> Receipt {
        Receipt {
            request_id: self.request_id.clone(),
            attempt_id: self.attempt.clone(),
            target_view_name: self.record.view_name.clone(),
            request_digest: self.digest.clone(),
            status: self.status().into(),
            committed_rev,
            previous_rev,
            previous_publish_gen,
            new_publish_gen: self.record.publish_gen,
            definition_digest: self.record.definition_digest.clone(),
            manifest_digest: self.record.manifest_digest.clone(),
            updated_by: by.into(),
            created_at: super::now_epoch_secs().to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wave2_r2_hex_closure() {
        let mut p: Publish = serde_json::from_value(serde_json::json!({
            "requestId":"request", "requestDigest":"digest", "attemptId":"attempt",
            "targetViewName":"biz", "controlledSelectSql":"SELECT * FROM v",
            "createMode":"CREATE_STRICT", "columnCommentsMap":{},
            "expectedOldRev":0, "expectedOldPublishGen":0, "newBusinessPublishGen":1,
            "immutableDepsClosure":[
                {"viewName":"V", "definitionDigest":"AB".repeat(32), "manifestDigest":"AB"},
                {"viewName":"v", "definitionDigest":"ab".repeat(32)}
            ]
        }))
        .unwrap();
        p.validate(&[]).unwrap();
        for dep in &p.immutable_deps_closure {
            assert_eq!(dep.definition_digest, Some("ab".repeat(32)));
        }
        assert_eq!(
            p.immutable_deps_closure[0].manifest_digest.as_deref(),
            Some("AB")
        );
        p.immutable_deps_closure[0].definition_digest = Some("x".repeat(64));
        assert!(matches!(p.validate(&[]), Err(Failure::Invalid)));
    }
}

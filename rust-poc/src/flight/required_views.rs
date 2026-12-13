use crate::{
    catalog::canonical_view_key as key,
    engine::executor::{Executor, ViewProof},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};
use tonic::{metadata::MetadataMap, Status};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RequiredViewSpec {
    pub view_name: String,
    pub min_rev: i64,
    pub definition_digest: Option<String>,
    pub manifest_digest: Option<String>,
}
pub type Specs = Vec<RequiredViewSpec>;
fn invalid() -> Status {
    Status::invalid_argument("Invalid or inconsistent x-required-views")
}
fn stricter(a: &mut Option<String>, b: &Option<String>) -> Result<(), Status> {
    if b.is_some() {
        if a.is_some() && a != b {
            return Err(invalid());
        }
        a.clone_from(b);
    }
    Ok(())
}
pub fn merge(a: &[RequiredViewSpec], b: &[RequiredViewSpec]) -> Result<Specs, Status> {
    let mut map = BTreeMap::<String, RequiredViewSpec>::new();
    for v in a.iter().chain(b) {
        if !crate::catalog::publish::token(&v.view_name, 255)
            || v.min_rev < 1
            || v.definition_digest
                .as_ref()
                .is_some_and(|d| d.len() != 64 || !d.bytes().all(|b| b.is_ascii_hexdigit()))
            || v.manifest_digest
                .as_ref()
                .is_some_and(|d| !crate::catalog::publish::token(d, 128))
        {
            return Err(invalid());
        }
        let k = key(&v.view_name);
        let e = map.entry(k.clone()).or_insert_with(|| RequiredViewSpec {
            view_name: k,
            min_rev: v.min_rev,
            definition_digest: None,
            manifest_digest: None,
        });
        e.min_rev = e.min_rev.max(v.min_rev);
        let digest = v.definition_digest.as_ref().map(|s| s.to_ascii_lowercase());
        stricter(&mut e.definition_digest, &digest)?;
        stricter(&mut e.manifest_digest, &v.manifest_digest)?;
    }
    if map.len() > 128 {
        return Err(invalid());
    }
    Ok(map.into_values().collect())
}
fn decode(bytes: &[u8]) -> Result<Specs, Status> {
    if bytes.len() > 65536 {
        return Err(invalid());
    }
    let v: Specs = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    if v.len() > 128 {
        return Err(invalid());
    }
    merge(&[], &v)
}
pub fn parse(h: &MetadataMap) -> Result<Specs, Status> {
    let mut a = h.get_all("x-required-views").iter();
    let ascii = a.next().map(|v| decode(v.as_bytes())).transpose()?;
    let mut b = h.get_all_bin("x-required-views-bin").iter();
    let binary = b
        .next()
        .map(|v| decode(&v.to_bytes().map_err(|_| invalid())?))
        .transpose()?;
    if a.next().is_some()
        || b.next().is_some()
        || ascii.is_some() && binary.is_some() && ascii != binary
    {
        return Err(invalid());
    }
    Ok(ascii.or(binary).unwrap_or_default())
}
pub fn cost(v: &Specs) -> usize {
    v.iter()
        .map(|s| {
            128 + s.view_name.len()
                + s.definition_digest.as_ref().map_or(0, String::len)
                + s.manifest_digest.as_ref().map_or(0, String::len)
        })
        .sum()
}

impl Executor {
    pub async fn proven(
        &self,
        specs: &Specs,
        timeout: Option<Duration>,
    ) -> Result<(Self, Option<Duration>), Status> {
        let mut scoped = self.clone();
        if specs.is_empty() {
            return Ok((scoped, timeout));
        }
        let start = Instant::now();
        let unavailable =
            || Status::unavailable("CATALOG_VIEW_NOT_READY: required catalog state unavailable");
        let syncer = self.syncer.as_ref().ok_or_else(unavailable)?;
        let bound = self
            .effective_metadata_timeout(timeout)
            .unwrap_or(Duration::from_secs(30));
        let deadline = start.checked_add(bound).ok_or_else(unavailable)?;
        let verify = || -> Option<ViewProof> {
            let s = &syncer.state;
            let mut proof = std::collections::HashMap::new();
            for v in specs {
                let k = key(&v.view_name);
                let m = s.applied_view_meta.get(&k)?.clone();
                if s.is_broken(&k)
                    || s.has_unresolved_drop_failure(&k)
                    || s.get_applied_rev(&k) != Some(m.revision)
                    || m.revision < v.min_rev
                    || v.definition_digest
                        .as_ref()
                        .is_some_and(|d| d != &m.definition_digest)
                    || v.manifest_digest.is_some() && v.manifest_digest != m.manifest_digest
                {
                    return None;
                }
                proof.insert(k, m);
            }
            Some(proof.into())
        };
        scoped.proof = if let Some(p) = verify() {
            p
        } else {
            syncer
                .sync_now_for_views(specs, deadline)
                .await
                .map_err(|_| unavailable())?;
            verify().ok_or_else(unavailable)?
        };
        Ok((scoped, timeout.map(|t| t.saturating_sub(start.elapsed()))))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wave2_r2_case_insensitive_hex_headers() {
        let mut h = MetadataMap::new();
        let specs = serde_json::json!([
            {"viewName":"V", "minRev":2, "definitionDigest":"AB".repeat(32)},
            {"viewName":"v", "minRev":3, "definitionDigest":"ab".repeat(32)}
        ]);
        h.insert("x-required-views", specs.to_string().parse().unwrap());
        let binary = serde_json::json!([specs[1]]);
        h.insert_bin(
            "x-required-views-bin",
            tonic::metadata::MetadataValue::from_bytes(binary.to_string().as_bytes()),
        );
        let merged = parse(&h).unwrap();
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].definition_digest, Some("ab".repeat(32)));
        assert_eq!(merged[0].min_rev, 3);
        let mut conflicting = merged.clone();
        conflicting[0].definition_digest = Some("cd".repeat(32));
        assert!(merge(&merged, &conflicting).is_err());
    }

    #[test]
    fn wave2_merge_headers() {
        let mut h = MetadataMap::new();
        let body = r#"[{"viewName":"V","minRev":1},{"viewName":"v","minRev":4}]"#;
        h.insert("x-required-views", body.parse().unwrap());
        h.insert_bin(
            "x-required-views-bin",
            tonic::metadata::MetadataValue::from_bytes(body.as_bytes()),
        );
        assert_eq!(parse(&h).unwrap()[0].min_rev, 4);
        h.insert_bin(
            "x-required-views-bin",
            tonic::metadata::MetadataValue::from_bytes(b"[]"),
        );
        assert!(parse(&h).is_err());
        for bad in [
            r#"[{"viewName":"a ","minRev":1}]"#,
            r#"[{"viewName":"a","minRev":0}]"#,
            r#"[{"viewName":"a","minRev":1,"definitionDigest":"z"}]"#,
        ] {
            assert!(decode(bad.as_bytes()).is_err());
        }
        assert!(decode(&vec![32; 65537]).is_err());
    }
}

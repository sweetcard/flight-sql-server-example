use std::collections::{HashMap, HashSet};

use crate::catalog::{Catalog, ViewDef};

/// Compute the DDL commands needed to reconcile `local` state to match `remote` catalog.
/// Returns a list of SQL commands in dependency order.
pub fn reconcile_core(local: &Catalog, remote: &Catalog) -> Vec<String> {
    let mut commands = Vec::new();

    // Views to drop: in local but not in remote
    let remote_views: HashSet<&String> = remote.views.keys().collect();
    let local_views: HashSet<&String> = local.views.keys().collect();

    for name in local_views.difference(&remote_views) {
        commands.push(format!("DROP VIEW IF EXISTS {}", quote_identifier(name)));
    }

    // Views to create or replace: in remote but different from local
    let ordered = topological_sort(&remote.views);
    for name in &ordered {
        if let Some(remote_def) = remote.views.get(name) {
            let needs_update = match local.views.get(name) {
                None => true,
                Some(local_def) => local_def.sql != remote_def.sql,
            };
            if needs_update {
                // Always drop first — the view may exist in DuckDB even if
                // not tracked in the local catalog (e.g., concurrent CAS on same instance).
                commands.push(format!("DROP VIEW IF EXISTS {}", quote_identifier(name)));
                commands.push(remote_def.sql.clone());
            }
        }
    }

    commands
}

/// Compute what DDL the local instance needs to apply.
/// Same as reconcile_core but logs what was done.
pub fn reconcile_local(local: &Catalog, remote: &Catalog) -> Vec<String> {
    let cmds = reconcile_core(local, remote);
    if !cmds.is_empty() {
        tracing::info!(
            "Reconciling: {} DDL commands (local v{} → remote v{})",
            cmds.len(),
            local.version,
            remote.version
        );
    }
    cmds
}

/// Quote a SQL identifier to prevent injection.
pub fn quote_identifier(name: &str) -> String {
    // Double any embedded double-quotes, then wrap in double-quotes
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Topological sort of views by their dependency graph.
/// Views with no dependencies come first.
pub fn topological_sort(views: &std::collections::BTreeMap<String, ViewDef>) -> Vec<String> {
    let mut in_degree: HashMap<&str, usize> = HashMap::new();
    let mut dependents: HashMap<&str, Vec<&str>> = HashMap::new();

    for (name, def) in views {
        in_degree.entry(name.as_str()).or_insert(0);
        for dep in &def.depends_on {
            if views.contains_key(dep) {
                *in_degree.entry(name.as_str()).or_insert(0) += 1;
                dependents
                    .entry(dep.as_str())
                    .or_default()
                    .push(name.as_str());
            }
        }
    }

    let mut queue: Vec<&str> = in_degree
        .iter()
        .filter(|(_, &deg)| deg == 0)
        .map(|(&name, _)| name)
        .collect();
    queue.sort(); // deterministic order

    let mut result = Vec::new();
    while let Some(name) = queue.pop() {
        result.push(name.to_string());
        if let Some(deps) = dependents.get(name) {
            for dep in deps {
                if let Some(deg) = in_degree.get_mut(dep) {
                    *deg -= 1;
                    if *deg == 0 {
                        queue.push(dep);
                        queue.sort();
                    }
                }
            }
        }
    }

    // Any remaining views (cycles) get appended at the end
    for name in views.keys() {
        if !result.contains(name) {
            result.push(name.clone());
        }
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Catalog, ViewDef};

    fn make_view(sql: &str, deps: &[&str]) -> ViewDef {
        ViewDef {
            sql: sql.to_string(),
            depends_on: deps.iter().map(|s| s.to_string()).collect(),
        }
    }

    #[test]
    fn test_reconcile_add_new_view() {
        let local = Catalog::new("inst-1");
        let mut remote = Catalog::new("inst-2");
        remote.views.insert(
            "v1".to_string(),
            make_view("CREATE VIEW v1 AS SELECT 1", &[]),
        );

        let cmds = reconcile_core(&local, &remote);
        // Always DROP IF EXISTS + CREATE (defensive against stale DuckDB state)
        assert_eq!(cmds.len(), 2);
        assert!(cmds[0].contains("DROP VIEW"));
        assert!(cmds[1].contains("CREATE VIEW v1"));
    }

    #[test]
    fn test_reconcile_drop_removed_view() {
        let mut local = Catalog::new("inst-1");
        local.views.insert(
            "v1".to_string(),
            make_view("CREATE VIEW v1 AS SELECT 1", &[]),
        );
        let remote = Catalog::new("inst-2");

        let cmds = reconcile_core(&local, &remote);
        assert_eq!(cmds.len(), 1);
        assert!(cmds[0].contains("DROP VIEW"));
    }

    #[test]
    fn test_reconcile_update_changed_view() {
        let mut local = Catalog::new("inst-1");
        local.views.insert(
            "v1".to_string(),
            make_view("CREATE VIEW v1 AS SELECT 1", &[]),
        );

        let mut remote = Catalog::new("inst-2");
        remote.views.insert(
            "v1".to_string(),
            make_view("CREATE VIEW v1 AS SELECT 2", &[]),
        );

        let cmds = reconcile_core(&local, &remote);
        // Update generates: DROP VIEW IF EXISTS + CREATE VIEW
        assert_eq!(cmds.len(), 2);
        assert!(cmds[0].contains("DROP VIEW"));
        assert!(cmds[1].contains("SELECT 2"));
    }

    #[test]
    fn test_reconcile_no_change() {
        let mut local = Catalog::new("inst-1");
        local.views.insert(
            "v1".to_string(),
            make_view("CREATE VIEW v1 AS SELECT 1", &[]),
        );

        let mut remote = Catalog::new("inst-2");
        remote.views.insert(
            "v1".to_string(),
            make_view("CREATE VIEW v1 AS SELECT 1", &[]),
        );

        let cmds = reconcile_core(&local, &remote);
        assert!(cmds.is_empty());
    }

    #[test]
    fn test_topological_sort_no_deps() {
        let mut views = std::collections::BTreeMap::new();
        views.insert("b".to_string(), make_view("CREATE VIEW b AS SELECT 1", &[]));
        views.insert("a".to_string(), make_view("CREATE VIEW a AS SELECT 1", &[]));

        let order = topological_sort(&views);
        // Alphabetical since no deps
        assert_eq!(order, vec!["b", "a"]); // popped from sorted vec
    }

    #[test]
    fn test_topological_sort_with_deps() {
        let mut views = std::collections::BTreeMap::new();
        views.insert(
            "child".to_string(),
            make_view("CREATE VIEW child AS SELECT * FROM parent", &["parent"]),
        );
        views.insert(
            "parent".to_string(),
            make_view("CREATE VIEW parent AS SELECT 1", &[]),
        );

        let order = topological_sort(&views);
        let parent_pos = order.iter().position(|x| x == "parent").unwrap();
        let child_pos = order.iter().position(|x| x == "child").unwrap();
        assert!(parent_pos < child_pos);
    }

    #[test]
    fn test_quote_identifier_simple() {
        assert_eq!(quote_identifier("my_view"), "\"my_view\"");
    }

    #[test]
    fn test_quote_identifier_with_quotes() {
        assert_eq!(quote_identifier("my\"view"), "\"my\"\"view\"");
    }
}

//! Who may view an application, worked out as Spark's history server does
//! (`FsHistoryProvider.createSecurityManager` + `SecurityManager.checkUIViewPermissions`).
//!
//! An attempt is viewable by its owner (`sparkUser`), by the users in the
//! app's `spark.admin.acls` and `spark.ui.view.acls`, by members of the groups
//! in `spark.admin.acls.groups` and `spark.ui.view.acls.groups`, and by the
//! history server's own admins (`spark.history.ui.admin.acls[.groups]`).
//! `*` in any list lets everyone in. All of this applies only with
//! `spark.history.ui.acls.enable=true`.

use serde::{Deserialize, Serialize};

use crate::config::Conf;
use crate::status::store::AppStore;

pub const WILDCARD: &str = "*";

/// The users and groups an attempt's own settings let in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppAcls {
    pub users: Vec<String>,
    pub groups: Vec<String>,
}

pub fn split_list(s: &str) -> impl Iterator<Item = String> + '_ {
    s.split(',').map(str::trim).filter(|x| !x.is_empty()).map(String::from)
}

impl AppAcls {
    pub fn new(owner: &str, props: &[(String, String)]) -> AppAcls {
        let get = |k: &str| props.iter().rev().find(|(pk, _)| pk == k).map(|(_, v)| v.as_str()).unwrap_or("");
        let mut users: Vec<String> = Some(owner.trim().to_string()).filter(|o| !o.is_empty()).into_iter().collect();
        users.extend(split_list(get("spark.admin.acls")));
        users.extend(split_list(get("spark.ui.view.acls")));
        let mut groups: Vec<String> = split_list(get("spark.admin.acls.groups")).collect();
        groups.extend(split_list(get("spark.ui.view.acls.groups")));
        users.sort();
        users.dedup();
        groups.sort();
        groups.dedup();
        AppAcls { users, groups }
    }

    pub fn of(store: &AppStore, owner: &str) -> AppAcls {
        let props = store.environment.as_ref().map(|e| e.spark_properties.as_slice()).unwrap_or(&[]);
        AppAcls::new(owner, props)
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn from_json(s: &str) -> Option<AppAcls> {
        serde_json::from_str(s).ok()
    }

    pub fn admits(&self, user: &str, groups: &[String]) -> bool {
        admits(&self.users, &self.groups, user, groups)
    }
}

fn admits(users: &[String], acl_groups: &[String], user: &str, groups: &[String]) -> bool {
    users.iter().any(|u| u == WILDCARD || u == user)
        || acl_groups.iter().any(|g| g == WILDCARD || groups.iter().any(|ug| ug == g))
}

/// The person making a request, as the authenticating proxy in front of
/// Ember names them. `user: None` means no identity was supplied.
#[derive(Debug, Clone, Default)]
pub struct Viewer {
    pub user: Option<String>,
    pub groups: Vec<String>,
}

/// The server-wide side of the ACLs.
#[derive(Debug, Clone, Default)]
pub struct Policy {
    pub enabled: bool,
    pub admins: Vec<String>,
    pub admin_groups: Vec<String>,
}

impl Policy {
    pub fn from_conf(conf: &Conf) -> Policy {
        Policy {
            enabled: conf.get_bool("spark.history.ui.acls.enable", false),
            admins: split_list(conf.get("spark.history.ui.admin.acls").unwrap_or("")).collect(),
            admin_groups: split_list(conf.get("spark.history.ui.admin.acls.groups").unwrap_or("")).collect(),
        }
    }

    /// Unrestricted: ACLs off, no identity (Spark lets a request without a
    /// remote user through), or a history admin.
    pub fn is_admin(&self, v: &Viewer) -> bool {
        match &v.user {
            _ if !self.enabled => true,
            None => true,
            Some(u) => admits(&self.admins, &self.admin_groups, u, &v.groups),
        }
    }

    pub fn can_view(&self, v: &Viewer, acls: &AppAcls) -> bool {
        self.is_admin(v) || v.user.as_deref().is_some_and(|u| acls.admits(u, &v.groups))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props(kv: &[(&str, &str)]) -> Vec<(String, String)> {
        kv.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    fn viewer(u: &str, g: &[&str]) -> Viewer {
        Viewer { user: Some(u.into()), groups: g.iter().map(|s| s.to_string()).collect() }
    }

    #[test]
    fn spark_rules() {
        let acls = AppAcls::new("alice", &props(&[("spark.ui.view.acls", "bob, carol"), ("spark.ui.view.acls.groups", "analysts"), ("spark.admin.acls", "dan")]));
        let p = Policy { enabled: true, admins: vec!["root".into()], admin_groups: vec!["platform".into()] };
        assert!(p.can_view(&viewer("alice", &[]), &acls), "owner");
        assert!(p.can_view(&viewer("bob", &[]), &acls), "view acl");
        assert!(p.can_view(&viewer("dan", &[]), &acls), "app admin acl");
        assert!(p.can_view(&viewer("erin", &["analysts"]), &acls), "view group");
        assert!(p.can_view(&viewer("root", &[]), &acls), "history admin");
        assert!(p.can_view(&viewer("frank", &["platform"]), &acls), "history admin group");
        assert!(!p.can_view(&viewer("mallory", &["guests"]), &acls));
        assert!(p.can_view(&Viewer::default(), &acls), "no identity: Spark lets it through");
        let open = AppAcls::new("alice", &props(&[("spark.ui.view.acls", "*")]));
        assert!(p.can_view(&viewer("mallory", &[]), &open));
        let off = Policy { enabled: false, ..p };
        assert!(off.can_view(&viewer("mallory", &[]), &acls));
        assert_eq!(AppAcls::from_json(&acls.to_json()), Some(acls));
    }
}

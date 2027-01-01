//! IAM policy edits: read the policy, add a member to a role if missing, write it back with
//! the read's etag (retrying when someone else changed it in between).

use super::api_err;
use crate::rest::Rest;
use rondine::{Error, Result};
use serde_json::{json, Value};

/// An IAM principal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Member {
    ServiceAccount(String),
    AllUsers,
}

impl Member {
    pub fn principal(&self) -> String {
        match self {
            Member::ServiceAccount(email) => format!("serviceAccount:{email}"),
            Member::AllUsers => "allUsers".to_owned(),
        }
    }
}

/// How a resource's policy is read and written.
#[derive(Debug, Clone)]
pub(crate) enum PolicyApi {
    /// `POST {resource}:getIamPolicy` / `POST {resource}:setIamPolicy {policy}`
    /// (Resource Manager, IAM, Cloud Tasks).
    Methods { resource_url: String },
    /// The same, but read with `GET` (Pub/Sub, Secret Manager, Cloud Run); `POST` answers 404.
    ReadWithGet { resource_url: String },
    /// `GET {bucket}/iam` / `PUT {bucket}/iam` (Cloud Storage).
    Storage { bucket_url: String },
}

/// Adds `member` to `role` in `policy`; returns whether it changed.
pub(crate) fn add_member(policy: &mut Value, role: &str, member: &str) -> bool {
    if !policy["bindings"].is_array() {
        policy["bindings"] = json!([]);
    }
    let bindings = policy["bindings"].as_array_mut().expect("just made an array");
    // conditional bindings are left alone; ours are unconditional
    if let Some(b) = bindings.iter_mut().find(|b| b["role"] == role && b["condition"].is_null()) {
        let members = b["members"].as_array_mut();
        match members {
            Some(m) if m.iter().any(|x| x == member) => false,
            Some(m) => {
                m.push(json!(member));
                true
            }
            None => {
                b["members"] = json!([member]);
                true
            }
        }
    } else {
        bindings.push(json!({ "role": role, "members": [member] }));
        true
    }
}

/// Adds `member` to `role` under the condition `expression`; returns whether it changed.
pub(crate) fn add_member_if(policy: &mut Value, role: &str, member: &str, expression: &str) -> bool {
    if !policy["bindings"].is_array() {
        policy["bindings"] = json!([]);
    }
    let bindings = policy["bindings"].as_array_mut().expect("just made an array");
    match bindings.iter_mut().find(|b| b["role"] == role && b["condition"]["expression"] == expression) {
        Some(b) => match b["members"].as_array_mut() {
            Some(m) if m.iter().any(|x| x == member) => return false,
            Some(m) => m.push(json!(member)),
            None => b["members"] = json!([member]),
        },
        None => bindings.push(json!({ "role": role, "members": [member], "condition": { "title": "rondine: one database", "expression": expression } })),
    }
    // Google refuses or drops conditions in older versions
    policy["version"] = json!(3);
    true
}

/// Removes `member` from every binding of `role` but the one under the condition `expression`; returns whether it
/// changed.
pub(crate) fn remove_member_elsewhere(policy: &mut Value, role: &str, member: &str, expression: &str) -> bool {
    remove_member_where(policy, role, member, |b| b["condition"]["expression"] != expression)
}

/// Removes `member` from every binding of `role`; returns whether it changed.
pub(crate) fn remove_member(policy: &mut Value, role: &str, member: &str) -> bool {
    remove_member_where(policy, role, member, |_| true)
}

fn remove_member_where(policy: &mut Value, role: &str, member: &str, which: impl Fn(&Value) -> bool) -> bool {
    let mut changed = false;
    if let Some(bindings) = policy["bindings"].as_array_mut() {
        for b in bindings.iter_mut().filter(|b| b["role"] == role && which(b)) {
            if let Some(m) = b["members"].as_array_mut() {
                let before = m.len();
                m.retain(|x| x != member);
                changed |= m.len() != before;
            }
        }
        bindings.retain(|b| b["members"].as_array().is_some_and(|m| !m.is_empty()));
    }
    changed
}

async fn edit(rest: &Rest, api: &PolicyApi, what: &str, f: &(dyn Fn(&mut Value) -> bool + Sync)) -> Result<bool> {
    for _ in 0..5 {
        let mut policy = read(rest, api, what).await?;
        if !f(&mut policy) {
            return Ok(false);
        }
        let res = match api {
            PolicyApi::Methods { resource_url } | PolicyApi::ReadWithGet { resource_url } => rest.post(&format!("{resource_url}:setIamPolicy"), &json!({ "policy": policy })).await,
            PolicyApi::Storage { bucket_url } => rest.json(reqwest::Method::PUT, &format!("{bucket_url}/iam"), Some(&policy)).await,
        };
        match res {
            Ok(_) => return Ok(true),
            // concurrent change (etag mismatch): read again
            Err(e) if e.is_conflict() || e.status == 412 => continue,
            Err(e) => return Err(api_err(what)(e)),
        }
    }
    Err(Error::unavailable(format!("{what}: the IAM policy kept changing")))
}

pub(crate) async fn grant(rest: &Rest, api: &PolicyApi, role: &str, member: &Member, what: &str) -> Result<bool> {
    let m = member.principal();
    edit(rest, api, what, &|p| add_member(p, role, &m)).await
}

pub(crate) async fn grant_if(rest: &Rest, api: &PolicyApi, role: &str, member: &Member, expression: &str, what: &str) -> Result<bool> {
    let m = member.principal();
    edit(rest, api, what, &|p| add_member_if(p, role, &m, expression)).await
}

pub(crate) async fn revoke_elsewhere(rest: &Rest, api: &PolicyApi, role: &str, member: &Member, expression: &str, what: &str) -> Result<bool> {
    let m = member.principal();
    edit(rest, api, what, &|p| remove_member_elsewhere(p, role, &m, expression)).await
}

pub(crate) async fn revoke(rest: &Rest, api: &PolicyApi, role: &str, member: &Member, what: &str) -> Result<bool> {
    let m = member.principal();
    edit(rest, api, what, &|p| remove_member(p, role, &m)).await
}

/// The current policy of a resource.
pub(crate) async fn read(rest: &Rest, api: &PolicyApi, what: &str) -> Result<Value> {
    match api {
        PolicyApi::Methods { resource_url } => {
            rest.post(&format!("{resource_url}:getIamPolicy"), &json!({ "options": { "requestedPolicyVersion": 3 } })).await
        }
        PolicyApi::ReadWithGet { resource_url } => rest.get(&format!("{resource_url}:getIamPolicy?options.requestedPolicyVersion=3")).await,
        PolicyApi::Storage { bucket_url } => rest.get(&format!("{bucket_url}/iam")).await,
    }
    .map_err(api_err(what))
}

/// Whether the policy already has the binding.
pub(crate) fn has_member(policy: &Value, role: &str, member: &Member) -> bool {
    let m = member.principal();
    policy["bindings"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|b| b["role"] == role && b["members"].as_array().is_some_and(|ms| ms.iter().any(|x| x == m.as_str())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_role_moves_from_the_project_to_one_database() {
        let (role, me, one) = ("roles/datastore.user", "serviceAccount:me", "resource.name == \"projects/p/databases/a\"");
        let others = json!([{ "role": role, "members": ["serviceAccount:other", me] }, { "role": "roles/x", "members": [me] }]);
        let mut p = json!({ "etag": "BwX", "version": 1, "bindings": others });
        assert!(add_member_if(&mut p, role, me, one));
        assert!(!add_member_if(&mut p, role, me, one), "idempotent");
        assert_eq!(p["version"], 3);
        assert!(remove_member_elsewhere(&mut p, role, me, one) && !remove_member_elsewhere(&mut p, role, me, one));
        let b = p["bindings"].as_array().unwrap();
        assert_eq!((&b[0]["members"], &b[1]["members"], &b[2]["members"]), (&json!(["serviceAccount:other"]), &json!([me]), &json!([me])));
        assert_eq!(b[2]["condition"]["expression"], one);
        // to another database, and away
        assert!(add_member_if(&mut p, role, me, "b") && remove_member_elsewhere(&mut p, role, me, "b"));
        assert_eq!(p["bindings"].as_array().unwrap().len(), 3, "the empty binding is dropped");
        assert!(remove_member(&mut p, role, me));
        assert_eq!(p["bindings"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn edits_bindings() {
        let mut p = json!({ "etag": "BwX", "bindings": [{ "role": "roles/run.invoker", "members": ["user:a@b.c"] }] });
        let sa = Member::ServiceAccount("ev@p.iam.gserviceaccount.com".into());
        assert!(add_member(&mut p, "roles/run.invoker", &sa.principal()));
        assert!(!add_member(&mut p, "roles/run.invoker", &sa.principal()), "idempotent");
        assert!(add_member(&mut p, "roles/run.invoker", &Member::AllUsers.principal()));
        assert!(has_member(&p, "roles/run.invoker", &sa));
        assert_eq!(p["etag"], "BwX", "the etag is sent back unchanged");
        assert!(add_member(&mut p, "roles/pubsub.publisher", &sa.principal()));
        assert_eq!(p["bindings"].as_array().unwrap().len(), 2);
        assert!(remove_member(&mut p, "roles/pubsub.publisher", &sa.principal()));
        assert_eq!(p["bindings"].as_array().unwrap().len(), 1, "empty bindings are dropped");
        let mut empty = json!({});
        assert!(add_member(&mut empty, "roles/x", "allUsers"));
        // conditional bindings are never edited
        let mut c = json!({ "bindings": [{ "role": "roles/x", "members": ["allUsers"], "condition": { "expression": "true" } }] });
        assert!(add_member(&mut c, "roles/x", "allUsers"));
        assert_eq!(c["bindings"].as_array().unwrap().len(), 2);
    }
}

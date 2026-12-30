//! Role assignments: what the function app's identity may do, and who deploys.

use super::logs;
use super::resources::{Ids, API_AUTH, API_COSMOS};
use super::spec::{hash, Names, TargetSpec};
use super::target::{step, Change, Clients, Step};
use crate::auth::ARM_SCOPE;
use base64::Engine;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::time::Duration;

/// Built-in role definition ids.
pub mod roles {
    pub const STORAGE_BLOB_DATA_OWNER: &str = "b7e6dc6d-f1e8-4753-8033-0f276bb0955b";
    pub const STORAGE_BLOB_DATA_CONTRIBUTOR: &str = "ba92f5b4-2d11-453d-a403-e96b0029c9fe";
    pub const STORAGE_QUEUE_DATA_CONTRIBUTOR: &str = "974c5e8b-45b9-4653-ba55-5f855dd0fb88";
    pub const STORAGE_QUEUE_DATA_MESSAGE_SENDER: &str = "c6a89b2d-59bc-44d0-9896-0f6e12d7b80a";
    pub const KEY_VAULT_SECRETS_USER: &str = "4633458b-17de-408a-b874-0445c86b69e6";
    pub const KEY_VAULT_SECRETS_OFFICER: &str = "b86a8fe4-44ce-4948-aee5-eccb2c155cd7";
    pub const MONITORING_METRICS_PUBLISHER: &str = "3913510d-42f4-4e42-8a64-420c390055eb";
    /// Asks OpenAI's models in one Azure AI resource, and can't read its keys.
    pub const OPENAI_USER: &str = "5e0bd9bd-7b93-4f28-af87-19fc36ad61bd";
    /// All other models; Azure has no narrower role for them.
    pub const COGNITIVE_SERVICES_USER: &str = "a97b65f3-24c7-4388-baec-2e87135dc908";
    /// Loads images from a registry.
    pub const ACR_PULL: &str = "7f951dda-4ed3-4680-a7ca-43fe172d538d";
    /// Starts, reads and stops a Container Apps job.
    pub const JOBS_OPERATOR: &str = "b9a307c4-5aa3-4b52-ba60-2b17c136cd7b";
    /// Cosmos DB Built-in Data Contributor (a Cosmos DB SQL role, not an Azure RBAC role).
    pub const COSMOS_DATA_CONTRIBUTOR: &str = "00000000-0000-0000-0000-000000000002";
}

/// A deterministic role assignment name (a GUID) for scope + role + principal, so assigning
/// is idempotent and `down` can find what `up` created.
pub fn assignment_name(scope: &str, role: &str, principal: &str) -> String {
    let h = hash(&format!("{}|{role}|{principal}", scope.to_lowercase()), 32);
    format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..32])
}

/// The Azure RBAC role assignments of the function app's identity: (scope, role).
pub(super) fn function_roles(t: &TargetSpec, ids: &Ids, n: &Names) -> Vec<(String, &'static str)> {
    let mut all = vec![
        // the host (AzureWebJobsStorage, deployments) and the app's buckets live in this account
        (ids.storage(n), roles::STORAGE_BLOB_DATA_OWNER),
        (ids.storage(n), roles::STORAGE_QUEUE_DATA_CONTRIBUTOR),
        (ids.vault(n), roles::KEY_VAULT_SECRETS_USER),
    ];
    all.extend(logs::component(t, ids, n).map(|id| (id, roles::MONITORING_METRICS_PUBLISHER)));
    all
}

fn role_assignment_body(ids: &Ids, scope: &str, role: &str, principal: &str, kind: &str) -> Value {
    json!({ "properties": { "roleDefinitionId": ids.role_definition(scope, role), "principalId": principal, "principalType": kind } })
}

pub(super) async fn assign_role(c: &Clients, ids: &Ids, scope: &str, role: &str, principal: &str, kind: &str) -> Result<()> {
    let path = format!("{scope}/providers/Microsoft.Authorization/roleAssignments/{}", assignment_name(scope, role, principal));
    // a new identity takes a moment to replicate to Entra ID
    for attempt in 0..12 {
        let r = c.arm.put_raw(&path, API_AUTH, &role_assignment_body(ids, scope, role, principal, kind)).await?;
        match r.status {
            200 | 201 => return Ok(()),
            409 if r.error_code() == "RoleAssignmentExists" => return Ok(()),
            400 if r.error_code() == "PrincipalNotFound" && attempt < 11 => tokio::time::sleep(Duration::from_secs(5)).await,
            _ => return Err(Error::unavailable(format!("role assignment on {scope}: HTTP {}: {}", r.status, r.error_text()))),
        }
    }
    Err(Error::unavailable("role assignment: the principal did not appear"))
}

pub(super) fn cosmos_assignment_path(ids: &Ids, n: &Names, principal: &str, db: &str) -> String {
    let scope = format!("{}/dbs/{db}", ids.cosmos(n));
    format!("{}/sqlRoleAssignments/{}", ids.cosmos(n), assignment_name(&scope, roles::COSMOS_DATA_CONTRIBUTOR, principal))
}

fn cosmos_assignment_body(ids: &Ids, n: &Names, principal: &str, db: &str) -> Value {
    json!({ "properties": {
        "roleDefinitionId": format!("{}/sqlRoleDefinitions/{}", ids.cosmos(n), roles::COSMOS_DATA_CONTRIBUTOR),
        "scope": format!("{}/dbs/{db}", ids.cosmos(n)),
        "principalId": principal,
    }})
}

/// The object id (`oid`) of the identity a token belongs to.
fn token_object_id(token: &str) -> Option<String> {
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(payload.trim_end_matches('=')).ok()?;
    let v: Value = serde_json::from_slice(&bytes).ok()?;
    v["oid"].as_str().map(str::to_owned)
}

pub(super) async fn deployer(c: &Clients) -> Result<(String, &'static str)> {
    let token = c.credential.token(ARM_SCOPE).await?.token;
    let payload = token.split('.').nth(1).unwrap_or_default();
    let claims: Value = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or(Value::Null);
    let oid = token_object_id(&token).ok_or_else(|| Error::unavailable("cannot tell who is signed in (no `oid` in the token)"))?;
    // app-only tokens (service principals, managed identities) carry `idtyp: app`
    let kind = if claims["idtyp"] == "app" { "ServicePrincipal" } else { "User" };
    Ok((oid, kind))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn plan(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, principal: &str, models: Vec<(String, &'static str)>, have_cosmos: bool, db: &str, steps: &mut Vec<Step>) -> Result<()> {
    let mut missing = 0;
    for (scope, role) in function_roles(t, ids, n).into_iter().chain(models) {
        let path = format!("{scope}/providers/Microsoft.Authorization/roleAssignments/{}", assignment_name(&scope, role, principal));
        if c.arm.get(&path, API_AUTH).await?.is_none() {
            missing += 1;
        }
    }
    if have_cosmos && c.arm.get(&cosmos_assignment_path(ids, n, principal, db), API_COSMOS).await?.is_none() {
        missing += 1;
    }
    let change = if missing == 0 { Change::Keep } else { Change::Update(format!("{missing} role assignment(s) missing")) };
    steps.push(step("permissions", "managed identity", &n.function_app(), change));
    Ok(())
}

pub(super) async fn apply(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, principal: &str, models: &[(String, &'static str)], db: &str) -> Result<()> {
    for (scope, role) in function_roles(t, ids, n).into_iter().chain(models.iter().cloned()) {
        assign_role(c, ids, &scope, role, principal, "ServicePrincipal").await?;
    }
    c.arm.put(&cosmos_assignment_path(ids, n, principal, db), API_COSMOS, &cosmos_assignment_body(ids, n, principal, db)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::providers::providers;
    use super::super::spec::Logs;
    use super::super::target::tests::spec;
    use super::*;

    #[test]
    fn role_scopes_are_exactly_the_targets_resources() {
        let t = spec("prod");
        let n = Names::new(&t);
        let ids = Ids::new("sub-1", &n);
        let rg = format!("/subscriptions/sub-1/resourceGroups/{}", n.resource_group());
        for (scope, _) in function_roles(&t, &ids, &n) {
            assert!(scope.starts_with(&format!("{rg}/providers/")), "{scope} is narrower than the resource group");
        }
        let mut shared = t.clone();
        shared.logs = Logs::Existing("/subscriptions/sub-2/resourceGroups/g/providers/Microsoft.Insights/components/x".into());
        let (scope, role) = function_roles(&shared, &ids, &n).pop().unwrap();
        assert_eq!((scope.rsplit('/').next(), role), (Some("x"), roles::MONITORING_METRICS_PUBLISHER));
        assert!(ids.role_definition(&scope, role).starts_with("/subscriptions/sub-2/"));
        shared.logs = Logs::Off;
        assert!(!function_roles(&shared, &ids, &n).iter().any(|(_, r)| *r == roles::MONITORING_METRICS_PUBLISHER));
        assert!(providers(&shared, false, false).len() == 4 && providers(&t, false, false).len() == 6 && providers(&t, true, true).len() == 10);
        let roles: Vec<&str> = function_roles(&t, &ids, &n).iter().map(|(_, r)| *r).collect();
        assert!(roles.contains(&roles::KEY_VAULT_SECRETS_USER) && !roles.contains(&roles::KEY_VAULT_SECRETS_OFFICER), "read-only secrets");
        let cosmos = cosmos_assignment_body(&ids, &n, "p", "orders");
        assert_eq!(cosmos["properties"]["scope"], format!("{}/dbs/orders", ids.cosmos(&n)));
        let a = assignment_name("/x", "r", "p");
        assert_eq!(a, assignment_name("/X", "r", "p"), "scopes are case-insensitive");
        assert_ne!(a, assignment_name("/x", "r", "q"));
        assert_eq!(a.len(), 36);
        let body = role_assignment_body(&ids, &ids.storage(&n), roles::STORAGE_QUEUE_DATA_CONTRIBUTOR, "p", "ServicePrincipal");
        assert_eq!(body["properties"]["roleDefinitionId"], format!("/subscriptions/sub-1/providers/Microsoft.Authorization/roleDefinitions/{}", roles::STORAGE_QUEUE_DATA_CONTRIBUTOR));
    }

    #[test]
    fn reads_the_object_id_from_a_token() {
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"oid":"abc","idtyp":"app"}"#);
        assert_eq!(token_object_id(&format!("h.{payload}.s")).as_deref(), Some("abc"));
        assert_eq!(token_object_id("garbage"), None);
    }
}

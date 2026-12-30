//! What every topic shares: resource ids and API versions, ownership tags, and the identity check.

use super::spec::{Names, TargetSpec};
use super::target::Clients;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};

pub(super) const API_RG: &str = "2021-04-01";
pub(super) const API_SUB: &str = "2022-12-01";
pub(super) const API_STORAGE: &str = "2023-05-01";
pub(super) const API_COSMOS: &str = "2024-11-15";
pub(super) const API_WEB: &str = "2024-04-01";
pub(super) const API_AUTH: &str = "2022-04-01";

// ------------------------------------------------------------------ helpers

/// Ownership tags: `rondine:app`, `rondine:env`, `rondine:target`, `rondine:resource`.
pub fn tags(t: &TargetSpec, resource: &str) -> Value {
    json!({
        "rondine:app": t.app,
        "rondine:env": t.env,
        "rondine:target": t.target,
        "rondine:resource": resource,
    })
}

pub(super) fn tag_map(resource: &Value) -> HashMap<String, String> {
    resource["tags"]
        .as_object()
        .map(|m| m.iter().filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned()))).collect())
        .unwrap_or_default()
}

/// Errors if a resource with our name exists but is not ours (other env, other app, untagged).
pub fn check_owner(kind: &str, physical: &str, tags: &HashMap<String, String>, t: &TargetSpec) -> Result<()> {
    let get = |k: &str| tags.get(k).map(String::as_str);
    match (get("rondine:app"), get("rondine:env"), get("rondine:target")) {
        (None, _, _) => Err(Error::conflict(format!("{kind} `{physical}` exists but is not managed by rondine; refusing to touch it"))),
        (Some(app), Some(env), Some(target)) if app == t.app && env == t.env && target == t.target => Ok(()),
        (Some(app), env, target) => Err(Error::conflict(format!(
            "{kind} `{physical}` belongs to app `{app}`, env `{}`, target `{}`; refusing to touch it",
            env.unwrap_or("?"),
            target.unwrap_or("?")
        ))),
    }
}

/// Signed-in identity check: the target's declared subscription must be the one the
/// credential reaches (and belong to the declared tenant). Returns the subscription id.
pub(super) async fn identity(c: &Clients, t: &TargetSpec) -> Result<String> {
    let want = t.account.clone().ok_or_else(|| {
        Error::invalid(format!("target `{}` declares no Azure subscription; add `.subscription(\"<id>\")`", t.target))
    })?;
    let sub = c
        .arm
        .get(&format!("/subscriptions/{want}"), API_SUB)
        .await
        .map_err(|e| Error::unavailable(format!("cannot verify the Azure identity; run `rondine login`: {}", e.message())))?
        .ok_or_else(|| {
            Error::invalid(format!(
                "the signed-in Azure identity cannot see subscription {want}, which target `{}` deploys to; refusing to continue",
                t.target
            ))
        })?;
    let got = sub["subscriptionId"].as_str().unwrap_or_default();
    if !got.eq_ignore_ascii_case(&want) {
        return Err(Error::invalid(format!("signed in to subscription {got}, but target `{}` deploys to {want}; refusing to continue", t.target)));
    }
    if let Some(tenant) = &t.tenant {
        let tid = sub["tenantId"].as_str().unwrap_or_default();
        // a tenant may be declared by domain; only compare ids
        if tenant.len() == 36 && tenant.contains('-') && !tid.eq_ignore_ascii_case(tenant) {
            return Err(Error::invalid(format!("subscription {want} belongs to tenant {tid}, not {tenant}; refusing to continue")));
        }
    }
    if sub["state"].as_str().is_some_and(|s| s != "Enabled") {
        return Err(Error::invalid(format!("subscription {want} is {}", sub["state"])));
    }
    Ok(want)
}

/// The tenant of the subscription (Key Vault needs it).
pub(super) async fn tenant_of(c: &Clients, sub: &str) -> Result<String> {
    let s = c.arm.get(&format!("/subscriptions/{sub}"), API_SUB).await?.unwrap_or(Value::Null);
    s["tenantId"].as_str().map(str::to_owned).ok_or_else(|| Error::unavailable("subscription has no tenant id"))
}

/// ARM resource ids of the target.
pub(super) struct Ids {
    pub(super) sub: String,
    pub(super) rg: String,
}

impl Ids {
    pub(super) fn new(sub: &str, n: &Names) -> Self {
        Ids { sub: sub.to_owned(), rg: n.resource_group() }
    }
    pub(super) fn group(&self) -> String {
        format!("/subscriptions/{}/resourceGroups/{}", self.sub, self.rg)
    }
    pub(super) fn resource(&self, kind: &str, name: &str) -> String {
        format!("{}/providers/{kind}/{name}", self.group())
    }
    pub(super) fn storage(&self, n: &Names) -> String {
        self.resource("Microsoft.Storage/storageAccounts", &n.storage_account())
    }
    pub(super) fn cosmos(&self, n: &Names) -> String {
        self.resource("Microsoft.DocumentDB/databaseAccounts", &n.cosmos_account())
    }
    pub(super) fn vault(&self, n: &Names) -> String {
        self.resource("Microsoft.KeyVault/vaults", &n.key_vault())
    }
    pub(super) fn workspace(&self, n: &Names) -> String {
        self.resource("Microsoft.OperationalInsights/workspaces", &n.logs())
    }
    pub(super) fn insights(&self, n: &Names) -> String {
        self.resource("Microsoft.Insights/components", &n.logs())
    }
    pub(super) fn plan(&self, n: &Names) -> String {
        self.resource("Microsoft.Web/serverfarms", &n.plan())
    }
    pub(super) fn site(&self, n: &Names) -> String {
        self.resource("Microsoft.Web/sites", &n.function_app())
    }
    pub(super) fn role_definition(&self, scope: &str, role: &str) -> String {
        // an existing Application Insights component can be in another subscription
        let sub = scope.split('/').nth(2).unwrap_or(&self.sub);
        format!("/subscriptions/{sub}/providers/Microsoft.Authorization/roleDefinitions/{role}")
    }
}

pub(super) fn names_of(items: &[Value]) -> BTreeSet<String> {
    items.iter().filter_map(|v| v["name"].as_str().map(str::to_owned)).collect()
}

pub(super) async fn ensure_owned(c: &Clients, t: &TargetSpec, kind: &str, path: &str, api: &str, name: &str) -> Result<Option<Value>> {
    let existing = c.arm.get(path, api).await?;
    if let Some(r) = &existing {
        check_owner(kind, name, &tag_map(r), t)?;
    }
    Ok(existing)
}

#[cfg(test)]
mod tests {
    use super::super::target::tests::spec;
    use super::*;

    #[test]
    fn only_our_resources_are_touched() {
        let ours: HashMap<String, String> = tag_map(&json!({ "tags": tags(&spec("prod"), "orders") }));
        assert!(check_owner("table", "x", &ours, &spec("prod")).is_ok());
        let err = check_owner("table", "x", &ours, &spec("test")).unwrap_err();
        assert!(err.message().contains("belongs to app `orders`, env `prod`"), "{err}");
        assert!(check_owner("table", "x", &HashMap::new(), &spec("prod")).unwrap_err().message().contains("not managed by rondine"));
    }
}

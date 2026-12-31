//! The Worker script: its state in the account, cron triggers, workers.dev address and upload.

use super::api::Part;
use super::script::{workers_dev_url, ScriptBinding, DEPLOYMENT_VAR};
use super::spec::TargetSpec;
use super::target::Clients;
use rondine::Result;
use serde_json::Value;

/// What the account says about the script.
#[derive(Debug, Clone, Default)]
pub(super) struct ScriptState {
    pub(super) migration_tag: Option<String>,
    pub(super) modified_on: Option<String>,
    pub(super) deployment: Option<String>,
    pub(super) bindings: Vec<Value>,
}

pub(super) async fn script(c: &Clients, account: &str, name: &str) -> Result<Option<ScriptState>> {
    let scripts = c.api.get(&format!("/accounts/{account}/workers/scripts")).await?.unwrap_or(Value::Null);
    let Some(s) = scripts.as_array().and_then(|a| a.iter().find(|s| s["id"] == name)).cloned() else { return Ok(None) };
    let settings = c.api.get(&format!("/accounts/{account}/workers/scripts/{name}/settings")).await?.unwrap_or(Value::Null);
    let bindings = settings["bindings"].as_array().cloned().unwrap_or_default();
    let deployment = bindings.iter().find(|b| b["name"] == DEPLOYMENT_VAR).and_then(|b| b["text"].as_str()).map(str::to_owned);
    Ok(Some(ScriptState {
        migration_tag: s["migration_tag"].as_str().filter(|t| !t.is_empty()).map(str::to_owned),
        modified_on: s["modified_on"].as_str().map(str::to_owned),
        deployment,
        bindings,
    }))
}

pub(super) async fn schedules(c: &Clients, account: &str, script: &str) -> Result<Vec<String>> {
    let v = c.api.get(&format!("/accounts/{account}/workers/scripts/{script}/schedules")).await?.unwrap_or(Value::Null);
    let mut out: Vec<String> =
        v["schedules"].as_array().map(|a| a.iter().filter_map(|s| s["cron"].as_str().map(str::to_owned)).collect()).unwrap_or_default();
    out.sort();
    Ok(out)
}

pub(super) async fn account_subdomain(c: &Clients, account: &str) -> Result<Option<String>> {
    Ok(c.api
        .get(&format!("/accounts/{account}/workers/subdomain"))
        .await?
        .and_then(|v| v["subdomain"].as_str().filter(|s| !s.is_empty()).map(str::to_owned)))
}

pub(super) async fn workers_dev_enabled(c: &Clients, account: &str, script: &str) -> Result<bool> {
    Ok(c.api.get(&format!("/accounts/{account}/workers/scripts/{script}/subdomain")).await?.is_some_and(|v| v["enabled"] == true))
}

/// The public URL presigned blob URLs use.
pub(super) fn public_url(t: &TargetSpec, script: &str, subdomain: Option<&str>) -> Option<String> {
    t.public_url.clone().or_else(|| t.domain.as_ref().map(|d| format!("https://{d}"))).or_else(|| subdomain.map(|s| workers_dev_url(script, s)))
}

/// The bindings the account reports, in the shape rondine uploads (to compare).
pub(super) fn reported_config(bindings: &[Value]) -> Vec<ScriptBinding> {
    bindings
        .iter()
        .filter(|b| b["name"] != DEPLOYMENT_VAR)
        .filter_map(|b| serde_json::from_value::<ScriptBinding>(b.clone()).ok())
        .collect()
}

pub(super) async fn upload(c: &Clients, account: &str, script: &str, meta: &Value, parts: &[Part]) -> Result<()> {
    c.api.put_multipart(&format!("/accounts/{account}/workers/scripts/{script}"), meta, parts).await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::super::script::{config_bindings, marker, sample_manifest};
    use super::super::secrets::check_refs;
    use super::super::spec::sample_target;
    use super::*;

    #[test]
    fn reported_bindings_compare_with_uploaded() {
        let t = sample_target();
        let mut b = config_bindings(&t, &sample_manifest(), Some("db"), None).unwrap();
        b.push(marker(&t, "code", "cfg", false));
        let reported: Vec<Value> = serde_json::to_value(&b).unwrap().as_array().unwrap().clone();
        assert_eq!(reported_config(&reported).len(), b.len() - 1, "marker excluded");
        assert!(public_url(&t, "s", Some("acme")).unwrap().ends_with("s.acme.workers.dev"));
        let mut refs = t.clone();
        refs.secret_refs.insert("X".into(), "y".into());
        assert!(check_refs(&refs).is_err());
    }
}

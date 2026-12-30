//! What jobs need: a registry with the app's program as a container image, an identity that may load it, a
//! Container Apps environment and a job for every size in use. The containers can't use the identity.
//!
//! While no job runs, only the registry costs something.

use super::permissions::{assign_role, roles};
use super::resources::{check_owner, ensure_owned, tag_map, tags, Ids};
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{step, Change, Clients, Step};
use super::{logs, package::Artifact};
use crate::auth::ARM_SCOPE;
use crate::jobs::API;
use crate::util::transport;
use rondine::jobs::Size;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::time::Duration;

pub(super) const ENVIRONMENTS: &str = "Microsoft.App/managedEnvironments";
pub(super) const REGISTRIES: &str = "Microsoft.ContainerRegistry/registries";
pub(super) const IDENTITIES: &str = "Microsoft.ManagedIdentity/userAssignedIdentities";
const JOBS: &str = "Microsoft.App/jobs";
const API_REGISTRY: &str = "2023-07-01";
const API_IDENTITY: &str = "2023-01-31";
const API_DIAGNOSTICS: &str = "2021-05-01-preview";
/// The image's name in the registry.
const IMAGE: &str = "app";
/// The tag with the hash of the code.
const CODE: &str = "rondine:code";
/// The most that Container Apps takes, 68 years: Rondine ends jobs by itself.
const LONGEST: i64 = 2_147_483_647;

/// The sizes the app's jobs have.
pub(super) fn sizes(m: &ManifestSpec) -> Vec<Size> {
    Size::ALL.into_iter().filter(|s| m.jobs.iter().any(|j| j.size == *s)).collect()
}

/// What the app may do with its own jobs: (scope, role).
pub(super) fn roles(m: &ManifestSpec, ids: &Ids, n: &Names) -> Vec<(String, &'static str)> {
    sizes(m).into_iter().map(|s| (ids.resource(JOBS, &n.job(s)), roles::JOBS_OPERATOR)).collect()
}

/// Every resource that jobs can need: (kind for people, type, name, size of a job).
fn resources(n: &Names) -> Vec<(&'static str, &'static str, String, Option<Size>)> {
    let mut all: Vec<_> = Size::ALL.into_iter().map(|s| ("job", JOBS, n.job(s), Some(s))).collect();
    all.push(("container environment", ENVIRONMENTS, n.jobs(), None));
    all.push(("registry", REGISTRIES, n.registry(), None));
    all.push(("identity", IDENTITIES, n.jobs(), None));
    all
}

fn find<'a>(inventory: &'a [Value], kind: &str, name: &str) -> Option<&'a Value> {
    inventory.iter().find(|r| r["type"].as_str().is_some_and(|k| k.eq_ignore_ascii_case(kind)) && r["name"] == name)
}

pub(super) fn plan(t: &TargetSpec, m: &ManifestSpec, n: &Names, inventory: &[Value], code: Option<&str>, steps: &mut Vec<Step>) -> Result<()> {
    let wanted = sizes(m);
    for (kind, arm_type, name, size) in resources(n) {
        let want = size.map_or(!wanted.is_empty(), |s| wanted.contains(&s));
        let found = find(inventory, arm_type, &name);
        if let Some(r) = found {
            check_owner(kind, &name, &tag_map(r), t)?;
        }
        let change = match (want, found) {
            (false, None) => continue,
            (false, Some(_)) => Change::Delete,
            (true, None) => Change::Create,
            (true, Some(r)) if size.is_some() && code.is_some_and(|c| tag_map(r).get(CODE).map(String::as_str) != Some(c)) => Change::Update("new code".into()),
            _ => Change::Keep,
        };
        steps.push(step(kind, size.map_or("jobs", Size::name), &name, change));
    }
    Ok(())
}

/// The registry takes neither a sign-in token nor a password: it gives out a token of its own for one image.
async fn registry_token(c: &Clients, host: &str, tenant: &str) -> Result<String> {
    let what = "container registry sign-in";
    let ask = |path: &'static str, form: Vec<(&'static str, String)>| async move {
        let body = form.iter().map(|(k, v)| format!("{k}={}", crate::util::pct(v, false))).collect::<Vec<_>>().join("&");
        let req = c.http.post(format!("https://{host}/oauth2/{path}")).header("content-type", "application/x-www-form-urlencoded");
        let res = req.timeout(Duration::from_secs(30)).body(body).send().await.map_err(transport(what))?;
        let status = res.status();
        let v: Value = serde_json::from_slice(&res.bytes().await.map_err(transport(what))?).unwrap_or(Value::Null);
        // the answer to a refusal has no token in it
        if status.is_success() { Ok(v) } else { Err(Error::unavailable(format!("{what}: HTTP {}: {}", status.as_u16(), v["errors"]))) }
    };
    let token = |v: &Value, k: &str| v[k].as_str().map(str::to_owned).ok_or_else(|| Error::unavailable(format!("{what}: no {k}")));
    let signed_in = c.credential.token(ARM_SCOPE).await?.token;
    let service = ("service", host.to_owned());
    let first = ask("exchange", vec![("grant_type", "access_token".into()), service.clone(), ("tenant", tenant.into()), ("access_token", signed_in)]).await?;
    let scope = ("scope", format!("repository:{IMAGE}:pull,push"));
    let second = ask("token", vec![("grant_type", "refresh_token".into()), service, scope, ("refresh_token", token(&first, "refresh_token")?)]).await?;
    token(&second, "access_token")
}

/// A few times, `pause` apart: a new registry has no address, and a new permission no effect, for a while.
async fn patiently<T, F: std::future::Future<Output = Result<T>>>(pause: Duration, attempt: impl Fn() -> F) -> Result<T> {
    for _ in 0..12 {
        if let Ok(v) = attempt().await {
            return Ok(v);
        }
        tokio::time::sleep(pause).await;
    }
    attempt().await
}

fn environment_body(t: &TargetSpec, logs: bool) -> Value {
    // through Azure Monitor, because the workspace takes no lines from those who only know its key
    let destination = if logs { json!("azure-monitor") } else { Value::Null };
    json!({
        "location": t.region,
        "tags": tags(t, "jobs"),
        "properties": {
            "appLogsConfiguration": { "destination": destination },
            "workloadProfiles": [{ "name": "Consumption", "workloadProfileType": "Consumption" }],
        }
    })
}

fn job_body(t: &TargetSpec, ids: &Ids, n: &Names, size: Size, image: &str, code: &str) -> Value {
    let identity = ids.resource(IDENTITIES, &n.jobs());
    let mut all = tags(t, "jobs");
    all[CODE] = json!(code);
    json!({
        "location": t.region,
        "tags": all,
        "identity": { "type": "UserAssigned", "userAssignedIdentities": { identity.as_str(): {} } },
        "properties": {
            "environmentId": ids.resource(ENVIRONMENTS, &n.jobs()),
            "workloadProfileName": "Consumption",
            "configuration": {
                "triggerType": "Manual",
                "manualTriggerConfig": { "parallelism": 1, "replicaCompletionCount": 1 },
                "replicaTimeout": LONGEST,
                // Rondine tries again by itself, from the last checkpoint
                "replicaRetryLimit": 0,
                "registries": [{ "server": format!("{}.azurecr.io", n.registry()), "identity": identity }],
                // it is for loading the image only
                "identitySettings": [{ "identity": identity, "lifecycle": "None" }],
            },
            "template": { "containers": [{
                "name": "job", "image": image,
                "resources": { "cpu": size.cpus(), "memory": format!("{}Gi", size.memory_mb() / 1024) },
            }] },
        }
    })
}

async fn ensure_environment(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let path = ids.resource(ENVIRONMENTS, &n.jobs());
    let workspace = logs::workspace(c, t, ids, n).await?;
    let body = environment_body(t, workspace.is_some());
    let found = ensure_owned(c, t, "container environment", &path, API, &n.jobs()).await?;
    let same = |v: &Value| {
        let p = &v["properties"];
        p["provisioningState"] == "Succeeded" && p["appLogsConfiguration"]["destination"] == body["properties"]["appLogsConfiguration"]["destination"]
    };
    if !found.as_ref().is_some_and(same) {
        log(format!("container environment {} (the first time takes a few minutes)", n.jobs()));
        c.arm.put(&path, API, &body).await?;
    }
    let settings = format!("{path}/providers/Microsoft.Insights/diagnosticSettings/rondine");
    match workspace {
        Some(w) => {
            let body = json!({ "properties": { "workspaceId": w, "logs": [{ "category": "ContainerAppConsoleLogs", "enabled": true }] } });
            c.arm.put_plain(&settings, API_DIAGNOSTICS, &body).await.map(drop)
        }
        None => c.arm.delete(&settings, API_DIAGNOSTICS).await,
    }
}

async fn ensure_image(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, tenant: &str, artifact: &Artifact) -> Result<String> {
    let (registry, identity) = (ids.resource(REGISTRIES, &n.registry()), ids.resource(IDENTITIES, &n.jobs()));
    ensure_owned(c, t, "registry", &registry, API_REGISTRY, &n.registry()).await?;
    ensure_owned(c, t, "identity", &identity, API_IDENTITY, &n.jobs()).await?;
    let body = json!({ "location": t.region, "tags": tags(t, "jobs"), "sku": { "name": "Basic" }, "properties": { "adminUserEnabled": false } });
    c.arm.put(&registry, API_REGISTRY, &body).await?;
    let made = c.arm.put(&identity, API_IDENTITY, &json!({ "location": t.region, "tags": tags(t, "jobs") })).await?;
    let principal = made["properties"]["principalId"].as_str().ok_or_else(|| Error::unavailable("the identity of the jobs has no ID"))?;
    assign_role(c, ids, &registry, roles::ACR_PULL, principal, "ServicePrincipal").await?;

    let image = rondine_fetch::image::build(&artifact.binary, "amd64")?;
    let host = format!("{}.azurecr.io", n.registry());
    let token = patiently(Duration::from_secs(5), || registry_token(c, &host, tenant)).await?;
    rondine_fetch::image::push(&format!("{host}/{IMAGE}"), &format!("Bearer {token}"), &image, &artifact.hash).await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, ids: &Ids, n: &Names, tenant: &str, artifact: &Artifact, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let wanted = sizes(m);
    if wanted.is_empty() {
        return Ok(());
    }
    let (image, ()) = tokio::try_join!(ensure_image(c, t, ids, n, tenant, artifact), ensure_environment(c, t, ids, n, log))?;
    log(format!("image {image}"));
    for size in wanted {
        let path = ids.resource(JOBS, &n.job(size));
        ensure_owned(c, t, "job", &path, API, &n.job(size)).await?;
        let body = job_body(t, ids, n, size, &image, &artifact.hash);
        // Azure looks at the image, for which the identity needs its new permission
        patiently(Duration::from_secs(15), || c.arm.put(&path, API, &body)).await?;
        log(format!("jobs {}", n.job(size)));
    }
    Ok(())
}

/// Deletes the jobs of all sizes but `keep`, and the rest too if none is left.
pub(super) async fn delete(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, keep: &[Size], inventory: &[Value], log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for (kind, arm_type, name, size) in resources(n) {
        let Some(found) = find(inventory, arm_type, &name).filter(|_| size.map_or(keep.is_empty(), |s| !keep.contains(&s))) else { continue };
        check_owner(kind, &name, &tag_map(found), t)?;
        let api = match arm_type {
            REGISTRIES => API_REGISTRY,
            IDENTITIES => API_IDENTITY,
            _ => API,
        };
        if arm_type == ENVIRONMENTS {
            log(format!("waiting for Azure to delete the {kind} {name} (can take 15 minutes)"));
        }
        c.arm.delete(&ids.resource(arm_type, &name), api).await?;
        log(format!("{kind} {name}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::spec::JobSpec;
    use super::super::target::tests::{manifest, spec};
    use super::*;

    #[test]
    fn the_preview() {
        let t = spec("prod");
        let n = Names::new(&t);
        let mut m = manifest();
        let show = |m: &ManifestSpec, inventory: &[Value]| {
            let mut steps = Vec::new();
            plan(&t, m, &n, inventory, Some("new"), &mut steps).unwrap();
            steps.iter().map(|s| format!("{} {}: {}", s.kind, s.logical, s.change)).collect::<Vec<_>>()
        };
        assert!(show(&m, &[]).is_empty(), "an app without jobs doesn't hear of them");
        m.jobs = vec![JobSpec { size: Size::Large }];
        assert_eq!(show(&m, &[]), ["job large: create", "container environment jobs: create", "registry jobs: create", "identity jobs: create"]);

        let mut old = tags(&t, "jobs");
        old[CODE] = json!("old");
        let there: Vec<Value> = resources(&n).into_iter().filter(|r| r.3 != Some(Size::Medium)).map(|(_, k, name, _)| json!({ "type": k, "name": name, "tags": old })).collect();
        assert_eq!(show(&m, &there), ["job small: delete", "job large: update (new code)", "container environment jobs: no change", "registry jobs: no change", "identity jobs: no change"]);
        m.jobs.clear();
        assert!(show(&m, &there).iter().all(|s| s.ends_with("delete")));
    }

    #[test]
    fn containers_have_no_identity() {
        let t = spec("prod");
        let n = Names::new(&t);
        let ids = Ids::new("sub-1", &n);
        let b = job_body(&t, &ids, &n, Size::Medium, "r/app@sha256:a", "c");
        let config = &b["properties"]["configuration"];
        assert_eq!((&config["identitySettings"][0]["lifecycle"], &config["replicaRetryLimit"]), (&json!("None"), &json!(0)));
        assert_eq!(b["properties"]["template"]["containers"][0]["resources"], json!({ "cpu": 2, "memory": "4Gi" }));
        assert!(environment_body(&t, false)["properties"]["appLogsConfiguration"]["destination"].is_null());

        let mut m = manifest();
        m.jobs = vec![JobSpec { size: Size::Small }, JobSpec { size: Size::Small }];
        let mine = roles(&m, &ids, &n);
        assert!(mine.len() == 1 && mine[0].0.ends_with("/providers/Microsoft.App/jobs/orders-prod-azure-eu-small"), "{mine:?}");
        let settings = super::super::function::app_settings(&t, &n, &m, &Default::default(), None);
        let account = t.account.clone().unwrap();
        assert_eq!(format!("{}small", settings[crate::jobs::JOBS_VAR]), format!("https://management.azure.com{}", Ids::new(&account, &n).resource(JOBS, &n.job(Size::Small))));
    }
}

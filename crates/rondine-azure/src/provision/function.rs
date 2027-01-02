//! The function app: its plan, settings and code, and asking the running app to do something.

use super::access::{self, Access};
use super::buckets::blob_endpoint;
use super::models;
use super::package::{Artifact, COSMOS_CONNECTION, STORAGE_CONNECTION};
use super::permissions::{assign_role, assignment_name, cosmos_assignment_path, deployer, function_roles, roles};
use super::queues::queue_endpoint;
use super::resources::{check_owner, tag_map, tags, Ids, API_AUTH, API_COSMOS, API_WEB};
use super::secrets::{secret_ref, store_secret, vault_uri};
use super::spec::{ManifestSpec, Names, TargetSpec, DEPLOYMENT_CONTAINER};
use super::tables::cosmos_endpoint;
use super::target::{status, step, Change, Clients, Step};
use crate::auth::ARM_SCOPE;
use crate::bindings::env_key;
use crate::keyvault::secret_url;
use crate::util::transport;
use rondine::compute::Compute;
use rondine::cors::ALLOWED_ORIGINS_VAR;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

/// The app settings of the function app: the bindings contract, variables, secret references
/// and the identity-based connections of the host and the triggers. `access` says how the apps it
/// calls are called, `insights` where log lines go (a connection string).
pub fn app_settings(t: &TargetSpec, n: &Names, m: &ManifestSpec, access: &BTreeMap<String, Access>, insights: Option<&str>) -> BTreeMap<String, String> {
    let mut s = BTreeMap::new();
    let mut set = |k: &str, v: String| {
        s.insert(k.to_owned(), v);
    };
    set("RONDINE_REGION", t.target.clone());
    set("RONDINE_TARGET", t.target.clone());
    set("RONDINE_COSMOS_ENDPOINT", cosmos_endpoint(n));
    set("RONDINE_COSMOS_DATABASE", n.database(&m.app));
    set("RONDINE_STORAGE_ACCOUNT", n.storage_account());
    set("RONDINE_KEYVAULT_URI", vault_uri(n));
    if !m.jobs.is_empty() {
        let ids = Ids::new(t.account.as_deref().unwrap_or_default(), n);
        set(crate::jobs::JOBS_VAR, format!("{}{}", super::arm::ARM_ENDPOINT, ids.resource("Microsoft.App/jobs", &n.job_prefix())));
    }
    for tb in &m.tables {
        set(&format!("RONDINE_TABLE_{}", env_key(&tb.name)), n.container(&tb.name));
    }
    for b in &m.buckets {
        set(&format!("RONDINE_BUCKET_{}", env_key(&b.name)), n.blob_container(&b.name));
    }
    for q in &m.queues {
        set(&format!("RONDINE_QUEUE_{}", env_key(&q.name)), n.queue(&q.name));
    }
    for sec in &m.secrets {
        set(&format!("RONDINE_SECRET_{}", sec.name), secret_ref(t, n, &sec.name));
    }
    for v in &m.vars {
        if let Some(value) = t.vars.get(&v.name).or(v.default.as_ref()) {
            set(&v.name, value.clone());
        }
    }
    for name in rondine::log::SETTINGS {
        if let Some(value) = t.vars.get(name) {
            set(name, value.clone());
        }
    }
    if t.private {
        set(rondine::calls::PRIVATE_VAR, "1".to_owned());
    }
    if let Some(v) = rondine::calls::addresses(&m.calls, &t.callees, |app, at| {
        let host = format!("{}.azurewebsites.net", Names::new(&t.callee(app, at)).function_app());
        access.get(app).unwrap_or(&Access::Key).address(app, &host)
    }) {
        set(rondine::calls::CALLS_VAR, v);
    }
    for (k, v) in rondine::front::vars(&t.domain) {
        set(k, v);
    }
    if let Some(a) = &t.assets {
        set(rondine::assets::ASSETS_VAR, a.id.clone());
    }
    if !t.allowed_origins.is_empty() {
        set(ALLOWED_ORIGINS_VAR, t.allowed_origins.join(" "));
    }
    if let Some(connection) = insights {
        set("APPLICATIONINSIGHTS_CONNECTION_STRING", connection.to_owned());
        set("APPLICATIONINSIGHTS_AUTHENTICATION_STRING", "Authorization=AAD".to_owned());
    }
    // identity-based connections (system-assigned identity: the endpoint is enough)
    set("AzureWebJobsStorage__accountName", n.storage_account());
    set(&format!("{COSMOS_CONNECTION}__accountEndpoint"), cosmos_endpoint(n));
    set(&format!("{STORAGE_CONNECTION}__queueServiceUri"), queue_endpoint(n));
    s
}

pub(super) fn plan_body(t: &TargetSpec) -> Value {
    json!({
        "location": t.region,
        "kind": "functionapp",
        "sku": { "tier": "FlexConsumption", "name": "FC1" },
        "tags": tags(t, "plan"),
        "properties": { "reserved": true }
    })
}

/// The settings the function app was deployed with.
const COMPUTE_TAG: &str = "rondine:compute";

fn scale(c: &Compute) -> Value {
    let ready: Vec<Value> = c.always_on.iter().map(|n| json!({ "name": "http", "instanceCount": n })).collect();
    let mut out = json!({
        "maximumInstanceCount": c.max_instances.unwrap_or(100),
        "instanceMemoryMB": c.memory_mb.unwrap_or(2048),
        "alwaysReady": ready
    });
    if let Some(n) = c.requests_per_instance {
        out["triggers"] = json!({ "http": { "perInstanceConcurrency": n } });
    }
    out
}

pub(super) fn site_tags(t: &TargetSpec, code: Option<&str>, registration: Option<&str>) -> Value {
    let mut all = tags(t, "function");
    if let Some(h) = code {
        all["rondine:code"] = json!(h);
    }
    if let Some(id) = registration {
        all[access::REGISTRATION_TAG] = json!(id);
    }
    all[COMPUTE_TAG] = json!(t.compute.label());
    all
}

pub(super) fn site_body(t: &TargetSpec, n: &Names, ids: &Ids, settings: &BTreeMap<String, String>, code: Option<&str>, registration: Option<&str>) -> Value {
    let site_tags = site_tags(t, code, registration);
    json!({
        "location": t.region,
        "kind": "functionapp,linux",
        "identity": { "type": "SystemAssigned" },
        "tags": site_tags,
        "properties": {
            "serverFarmId": ids.plan(n),
            "httpsOnly": true,
            "siteConfig": {
                "minTlsVersion": "1.2",
                // Azure answers browsers' preflight requests itself, so the app never sees them
                "cors": { "allowedOrigins": t.allowed_origins, "supportCredentials": false },
                "appSettings": settings.iter().map(|(k, v)| json!({ "name": k, "value": v })).collect::<Vec<_>>()
            },
            "functionAppConfig": {
                "deployment": { "storage": {
                    "type": "blobContainer",
                    "value": format!("{}/{DEPLOYMENT_CONTAINER}", blob_endpoint(n)),
                    "authentication": { "type": "SystemAssignedIdentity" }
                }},
                "scaleAndConcurrency": scale(&t.compute),
                "runtime": { "name": "custom", "version": "1.0" }
            }
        }
    })
}

/// The preview line of the deployed function app.
pub(super) fn site_change(t: &TargetSpec, s: &Value, site_tags: &HashMap<String, String>, settings: &Value, want: &BTreeMap<String, String>, artifact_hash: Option<&str>) -> Change {
    let deployed = site_tags.get("rondine:code").cloned();
    let have: BTreeMap<String, String> = settings["properties"]
        .as_object()
        .map(|m| m.iter().filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned()))).collect())
        .unwrap_or_default();
    let had = Compute::from_label(site_tags.get(COMPUTE_TAG).map(String::as_str));
    if artifact_hash.is_some_and(|h| Some(h) != deployed.as_deref()) {
        Change::Update(t.compute.new_code(&had))
    } else if let Some(changes) = t.compute.changes_from(&had) {
        Change::Update(changes)
    } else if want.iter().any(|(k, v)| have.get(k) != Some(v)) || have.keys().any(|k| !want.contains_key(k) && (k.starts_with("RONDINE_") || k.starts_with("APPLICATIONINSIGHTS_"))) {
        Change::Update("configuration".into())
    } else if s["properties"]["state"].as_str().is_some_and(|st| st != "Running") {
        Change::Update(format!("the app is {}", s["properties"]["state"]))
    } else {
        Change::Keep
    }
}

pub(super) async fn plan_functions(c: &Clients, ids: &Ids, n: &Names, want_functions: &[(String, Value)], steps: &mut Vec<Step>) -> Result<()> {
    let site_name = n.function_app();
    let deployed_fns = c.arm.list(&format!("{}/functions", ids.site(n)), API_WEB).await?;
    let have_fns: BTreeMap<String, Value> = deployed_fns
        .iter()
        .filter_map(|f| {
            let name = f["name"].as_str()?.rsplit('/').next()?.to_owned();
            Some((name, f["properties"]["config"].clone()))
        })
        .collect();
    for (name, def) in want_functions {
        let change = match have_fns.get(name) {
            None => Change::Create,
            Some(cfg) => {
                let want_schedule = def["bindings"][0]["schedule"].as_str();
                let have_schedule = cfg["bindings"][0]["schedule"].as_str();
                match (want_schedule, have_schedule) {
                    (Some(w), Some(h)) if w != h => Change::Update(format!("{h} → {w}")),
                    _ => Change::Keep,
                }
            }
        };
        steps.push(step("function", name, &site_name, change));
    }
    for name in have_fns.keys().filter(|h| !want_functions.iter().any(|(w, _)| w == *h)) {
        steps.push(step("function", name, &site_name, Change::Delete));
    }
    Ok(())
}

/// Uploads the package. It is several megabytes, so a dropped connection starts it again, `pause`
/// apart; so does a 409, the answer while the server still works on an upload that was cut off.
async fn upload(http: &reqwest::Client, base: &str, token: &str, zip: &[u8], pause: Duration) -> Result<()> {
    const ATTEMPTS: u32 = 6;
    for attempt in 1.. {
        let sent = http
            .post(format!("{base}/api/publish?RemoteBuild=false&Deployer=rondine"))
            .bearer_auth(token)
            .header("content-type", "application/zip")
            .body(zip.to_vec())
            .timeout(Duration::from_secs(600))
            .send()
            .await;
        match sent {
            Ok(res) if res.status().is_success() => return Ok(()),
            Ok(res) if res.status().as_u16() == 409 && (2..ATTEMPTS).contains(&attempt) => {}
            // the deployment endpoint restarts when the app's settings change
            Ok(res) if matches!(res.status().as_u16(), 502..=504) && attempt < ATTEMPTS => {}
            Ok(res) => {
                let status = res.status().as_u16();
                return Err(Error::unavailable(format!("deployment: HTTP {status}: {}", res.text().await.unwrap_or_default().chars().take(300).collect::<String>())));
            }
            // too slow for the limit once is too slow again
            Err(e) if attempt == ATTEMPTS || e.is_timeout() && !e.is_connect() => return Err(transport("deployment")(e)),
            Err(_) => {}
        }
        tokio::time::sleep(pause * attempt).await;
    }
    unreachable!("the last attempt returns")
}

/// Deploys the package through the app's deployment endpoint (OneDeploy) and waits.
pub(super) async fn deploy(c: &Clients, scm_host: &str, artifact: &Artifact) -> Result<()> {
    let token = c.credential.token(ARM_SCOPE).await?.token;
    let base = format!("https://{scm_host}");
    upload(&c.http, &base, &token, &artifact.zip, Duration::from_secs(5)).await?;
    for _ in 0..120 {
        // no answer counts as "not finished yet"
        let v: Value = match c.http.get(format!("{base}/api/deployments/latest")).bearer_auth(&token).send().await {
            Ok(r) => r.bytes().await.ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or(Value::Null),
            Err(_) => Value::Null,
        };
        match v["status"].as_i64() {
            Some(4) => return Ok(()),
            Some(3) => return Err(Error::unavailable(format!("deployment failed: {}", v["status_text"]))),
            _ => tokio::time::sleep(Duration::from_secs(5)).await,
        }
    }
    Err(Error::unavailable("deployment did not finish within 10 minutes"))
}

pub(super) async fn remove_compute(c: &Clients, t: &TargetSpec, m: &ManifestSpec, account: &str, ids: &Ids, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    if let Some(site) = c.arm.get(&ids.site(n), API_WEB).await? {
        check_owner("function app", &n.function_app(), &tag_map(&site), t)?;
        for a in access::called_apps(c, t, m, account).await?.into_iter().filter_map(|(_, _, a)| a) {
            access::revoke(c, &a, n, site["identity"]["principalId"].as_str()).await?;
        }
        if let Some(principal) = site["identity"]["principalId"].as_str() {
            for (scope, role) in function_roles(t, ids, n) {
                let path = format!("{scope}/providers/Microsoft.Authorization/roleAssignments/{}", assignment_name(&scope, role, principal));
                c.arm.delete(&path, API_AUTH).await?;
            }
            models::revoke_others(c, account, principal, &[]).await?;
            if c.arm.get(&ids.cosmos(n), API_COSMOS).await?.is_some() {
                c.arm.delete(&cosmos_assignment_path(ids, n, principal, &n.database(&m.app)), API_COSMOS).await?;
            }
        }
        c.arm.delete(&ids.site(n), API_WEB).await?;
        log(format!("function app {}", n.function_app()));
    }
    if let Some(p) = c.arm.get(&ids.plan(n), API_WEB).await? {
        check_owner("plan", &n.plan(), &tag_map(&p), t)?;
        c.arm.delete(&ids.plan(n), API_WEB).await?;
        log(format!("plan {}", n.plan()));
    }
    Ok(())
}

/// How long one ticket serves the requests of this process. A ticket is valid for two minutes, so a request
/// arrives with at least one of them left.
const TICKET_SHARED_MS: i64 = 60_000;

/// The key of a ticket in the app's vault. The vault has one secret for the ticket, so requests that run at the
/// same time share a ticket: with one each, a later one would replace an earlier one that the app hasn't checked
/// yet. `rondine export` and `rondine import` send several steps at once, for minutes or hours.
async fn ticket_key(c: &Clients, t: &TargetSpec, n: &Names, ids: &Ids) -> Result<String> {
    let vault = vault_uri(n);
    // held while a ticket is stored, so that those who wait get the new one
    let mut shared = SHARED_TICKETS.lock().await;
    let now = rondine::Timestamp::from_millis(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as i64);
    if let Some(key) = shared_key(&shared, &vault, now.as_millis()) {
        return Ok(key);
    }
    if !shared.contains_key(&vault) {
        let (oid, kind) = deployer(c).await?;
        assign_role(c, ids, &ids.vault(n), roles::KEY_VAULT_SECRETS_OFFICER, &oid, kind).await?;
    }
    let key = crate::util::hex(&crate::util::random_bytes::<32>());
    let ticket = serde_json::to_string(&rondine::operate::Ticket::new(crate::util::sha256_hex(key.as_bytes()), now))?;
    let secret = crate::platform::OPERATE_SECRET;
    store_secret(c, t, secret, &secret_url(&vault, secret), &ticket, false).await?;
    shared.insert(vault, (key.clone(), now.as_millis()));
    Ok(key)
}

/// By vault: the key of the ticket that this process stored last, and when. A time of 0: the app refused it.
type SharedTickets = std::collections::HashMap<String, (String, i64)>;
static SHARED_TICKETS: std::sync::LazyLock<tokio::sync::Mutex<SharedTickets>> = std::sync::LazyLock::new(Default::default);

/// The key to share, if the ticket is young enough and wasn't refused.
fn shared_key(shared: &SharedTickets, vault: &str, now_ms: i64) -> Option<String> {
    shared.get(vault).filter(|(_, at)| now_ms - at < TICKET_SHARED_MS).map(|(key, _)| key.clone())
}

/// The app refused `key`: another command on the same app has replaced the ticket in the vault, which has room
/// for one. The next request stores a new one. Requests that were refused with the same key make one between
/// them: only the first finds its key still there, and a key that replaced it is left alone.
fn forget_refused(shared: &mut SharedTickets, vault: &str, key: &str) {
    if let Some((held, at)) = shared.get_mut(vault) {
        if held == key {
            *at = 0;
        }
    }
}

/// Asks the deployed app to do something (see [`rondine::operate`]); the ticket is in the Key Vault.
pub async fn operate(c: &Clients, t: &TargetSpec, op: &rondine::operate::Operation) -> Result<Value> {
    let st = status(c, t).await?;
    let url = st.url.filter(|_| st.deployed).ok_or_else(|| Error::invalid("nothing is deployed here; run `rondine up` first"))?;
    let n = Names::new(t);
    let ids = Ids::new(&st.account, &n);
    let key = ticket_key(c, t, &n, &ids).await?;
    let mut req = c.http.post(format!("{}{}", url.trim_end_matches('/'), rondine::operate::ROUTE)).header(rondine::operate::KEY_HEADER, &key).header("content-type", "application/json").body(serde_json::to_vec(op)?);
    if t.private && t.app_registration.is_none() {
        req = req.header("x-functions-key", access::default_key(c, &ids.site(&n)).await?);
    }
    let failed = |e: reqwest::Error| Error::unavailable(format!("the app: {}", e.without_url()));
    let res = req.timeout(Duration::from_secs(120)).send().await.map_err(failed)?;
    let status = res.status().as_u16();
    if status == 404 {
        forget_refused(&mut *SHARED_TICKETS.lock().await, &vault_uri(&n), &key);
    }
    rondine::operate::Answer::from_http(status, &res.bytes().await.map_err(failed)?)
}

#[cfg(test)]
mod tests {
    use super::super::target::tests::{manifest, spec};
    use super::*;

    #[test]
    fn a_refused_ticket_is_not_shared_again() {
        let mut shared = SharedTickets::new();
        let now = 1_800_000_000_000;
        shared.insert("v".into(), ("k1".into(), now));
        assert_eq!(shared_key(&shared, "v", now + 59_000).as_deref(), Some("k1"));
        assert_eq!(shared_key(&shared, "v", now + 60_000), None, "a ticket is shared for a minute");
        assert_eq!(shared_key(&shared, "other", now), None);
        // the app refused it: the next request makes a new one, and the role is not assigned again
        forget_refused(&mut shared, "v", "k1");
        assert_eq!(shared_key(&shared, "v", now + 1), None);
        assert!(shared.contains_key("v"));
        // a step that was refused with the old key afterwards doesn't take the new one away
        shared.insert("v".into(), ("k2".into(), now + 2));
        forget_refused(&mut shared, "v", "k1");
        assert_eq!(shared_key(&shared, "v", now + 3).as_deref(), Some("k2"));
    }

    #[test]
    fn sizes() {
        assert_eq!(scale(&Compute::default()), json!({ "maximumInstanceCount": 100, "instanceMemoryMB": 2048, "alwaysReady": [] }));
        let c = Compute { memory_mb: Some(4096), max_instances: Some(5), requests_per_instance: Some(8), always_on: Some(2) };
        assert_eq!(scale(&c)["alwaysReady"], json!([{ "name": "http", "instanceCount": 2 }]));
        assert_eq!(scale(&c)["triggers"]["http"]["perInstanceConcurrency"], 8);
    }

    #[test]
    fn settings_carry_the_bindings_contract() {
        let mut t = spec("prod");
        t.vars.insert("SUPPORT_EMAIL".into(), "help@acme.com".into());
        t.vars.insert(rondine::sign_in::SIGN_IN_VAR.into(), "who".into());
        t.secret_refs.insert("STRIPE_KEY".into(), "https://corp.vault.azure.net/secrets/stripe".into());
        let m = manifest();
        let n = Names::new(&t);
        assert!(!app_settings(&t, &n, &m, &BTreeMap::new(), None).contains_key("APPLICATIONINSIGHTS_AUTHENTICATION_STRING"));
        let s = app_settings(&t, &n, &m, &BTreeMap::new(), Some("InstrumentationKey=x"));
        assert_eq!(s["APPLICATIONINSIGHTS_CONNECTION_STRING"], "InstrumentationKey=x");
        assert_eq!(s["SUPPORT_EMAIL"], "help@acme.com");
        assert_eq!(s["FOOTER"], "thanks");
        assert_eq!(s[rondine::sign_in::SIGN_IN_VAR], "who");
        assert_eq!(s["RONDINE_SECRET_WEBHOOK_TOKEN"], "WEBHOOK-TOKEN");
        assert_eq!(s["RONDINE_SECRET_STRIPE_KEY"], "https://corp.vault.azure.net/secrets/stripe");
        assert_eq!(s["RONDINE_TABLE_ORDERS"], "orders");
        assert_eq!(s["RONDINE_QUEUE_RENDER_INVOICE"], "render-invoice");
        assert_eq!(s["RONDINE_COSMOS_DATABASE"], "orders");
        assert_eq!(s["AzureWebJobsStorage__accountName"], n.storage_account());
        assert!(s["RONDINE_COSMOS__accountEndpoint"].starts_with("https://orders-prod-azure-eu-"));
        // the runtime reads back exactly what the provisioner writes
        let b = crate::Bindings::from_vars(s.clone());
        assert_eq!(b.container("orders").unwrap(), "orders");
        assert_eq!(b.queue_endpoint, format!("https://{}.queue.core.windows.net", n.storage_account()));
        assert!(!s.values().any(|v| v.contains("help@acme.com") && v.starts_with("https")), "no values leak into refs");
    }

    /// A server that answers one connection after the other; `None` hangs up without an answer.
    async fn answers(list: &'static [Option<&'static str>]) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let served = tokio::spawn(async move {
            for answer in list {
                let (mut socket, _) = listener.accept().await.unwrap();
                let _ = socket.read(&mut [0u8; 8192]).await;
                if let Some(status) = answer {
                    let res = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
                    let _ = socket.write_all(res.as_bytes()).await;
                }
            }
        });
        (base, served)
    }

    #[tokio::test]
    async fn a_dropped_upload_starts_again() {
        let send = |base: String| async move { upload(&reqwest::Client::new(), &base, "t", b"zip", Duration::ZERO).await };

        let (base, served) = answers(&[None, Some("409 Conflict"), Some("202 Accepted")]).await;
        send(base).await.unwrap();
        served.await.unwrap();

        // a refusal is final: the second answer is never asked for
        let (base, served) = answers(&[Some("403 Forbidden"), Some("202 Accepted")]).await;
        assert!(send(base).await.unwrap_err().to_string().contains("403"));
        assert!(!served.is_finished());
        served.abort();

        let (base, served) = answers(&[None, None, None, None]).await;
        assert!(send(base).await.is_err(), "gives up after a few attempts");
        served.await.unwrap();
    }
}

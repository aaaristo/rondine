//! The reconciler for one Azure target: read what exists (ARM and data-plane reads), compare
//! with what the app needs, and apply idempotent steps. Deterministic names plus `rondine:*`
//! tags are the only state; nothing is stored anywhere else.
//!
//! Inventory: one resource group per app, environment and target holding a storage account
//! (blob containers per bucket, queues per queue plus `-poison`, the deployment container), a
//! Cosmos DB account (serverless, strong consistency, local auth off) with one database and a
//! container per table plus the lease container, a Key Vault (RBAC) and a Flex Consumption plan
//! and function app with a system-assigned managed identity. The identity gets data-plane roles
//! on exactly these resources. Log lines go to an Application Insights component on a Log
//! Analytics workspace.

use super::access::{self, Access};
use super::arm::Arm;
use super::function::{deploy, plan_body, plan_functions, remove_compute, site_body, site_change, site_tags};
use super::lock::{check_unlocked, group_tags, is_locked, lock_change, set_locks};
use super::package::{functions, Artifact};
use super::providers::{providers, register, unregistered};
use super::resources::{names_of, tenant_of};
use super::spec::{Logs, ManifestSpec, Names, TargetSpec, DEPLOYMENT_CONTAINER, LEASE_CONTAINER};
use super::{buckets, jobs, lock, logs, models, permissions, queues, restore, secrets, tables, uploads};
use crate::auth::{Credential, DefaultCredential};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

pub use super::function::{app_settings, operate};
pub use super::lock::data_locked;
pub use super::permissions::{assignment_name, roles};
pub use super::resources::{check_owner, tags};
pub use super::secrets::{secret_set, secret_status, secret_value, SecretStatus};
pub(super) use super::resources::{ensure_owned, identity, tag_map, Ids, API_AUTH, API_COSMOS, API_RG, API_STORAGE, API_WEB};
pub(super) use super::tables::cosmos_body;

/// ARM access for one target, plus the credential for data-plane calls (Key Vault secrets).
pub struct Clients {
    pub arm: Arm,
    pub http: reqwest::Client,
    pub credential: Credential,
}

impl Clients {
    pub fn new(http: reqwest::Client, credential: Credential) -> Self {
        Clients { arm: Arm::new(http.clone(), credential.clone()), http, credential }
    }

    /// Credentials for a developer machine or CI: a service principal / workload identity from
    /// `AZURE_*` variables, else the Azure CLI signed in to `tenant`.
    pub fn developer(tenant: Option<&str>) -> Self {
        let http = crate::platform::http_client();
        Self::new(http.clone(), Arc::new(DefaultCredential::developer(http, tenant)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Create,
    Update(String),
    Keep,
    Delete,
    /// Exists and is ours, but the app no longer declares it. Kept; `down --delete-data` removes it.
    Orphan,
    /// Nothing to apply, but something needs a person (a secret without a value, for example).
    Attention(String),
}

impl fmt::Display for Change {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Change::Create => write!(f, "create"),
            Change::Update(why) => write!(f, "update ({why})"),
            Change::Keep => write!(f, "no change"),
            Change::Delete => write!(f, "delete"),
            Change::Orphan => write!(f, "orphaned (kept)"),
            Change::Attention(what) => write!(f, "attention: {what}"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Step {
    pub kind: &'static str,
    pub logical: String,
    pub physical: String,
    pub change: Change,
}

#[derive(Debug, Clone)]
pub struct Plan {
    /// The subscription id.
    pub account: String,
    pub steps: Vec<Step>,
}

impl Plan {
    pub fn has_changes(&self) -> bool {
        self.steps.iter().any(|s| !matches!(s.change, Change::Keep | Change::Orphan | Change::Attention(_)))
    }
}

#[derive(Debug, Clone, Default)]
pub struct Outputs {
    pub url: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct Status {
    pub account: String,
    pub deployed: bool,
    pub code: Option<String>,
    pub last_modified: Option<String>,
    pub url: Option<String>,
}

pub(super) fn step(kind: &'static str, logical: &str, physical: &str, change: Change) -> Step {
    Step { kind, logical: logical.to_owned(), physical: physical.to_owned(), change }
}

/// App setting names the platform reserves; declared variables must not use them.
fn reserved_setting(name: &str) -> bool {
    let up = name.to_uppercase();
    ["WEBSITE_", "SCM_", "APPSETTING_", "AZUREWEBJOBS", "FUNCTIONS_", "APPLICATIONINSIGHTS_", "IDENTITY_", "MSI_"]
        .iter()
        .any(|p| up.starts_with(p))
}

/// Checks Azure-specific naming rules the portable rules do not cover.
pub fn check_manifest(m: &ManifestSpec) -> Result<()> {
    let mut errs = Vec::new();
    for v in &m.vars {
        if reserved_setting(&v.name) {
            errs.push(format!("variable `{}` uses a name App Service reserves", v.name));
        }
    }
    for b in &m.buckets {
        if b.name == DEPLOYMENT_CONTAINER || b.name.starts_with("azure-webjobs") {
            errs.push(format!("bucket `{}` uses a name the Functions host needs", b.name));
        }
    }
    for q in &m.queues {
        if q.name.starts_with("azure-webjobs") {
            errs.push(format!("queue `{}` uses a name the Functions host needs", q.name));
        }
        if let Some(base) = q.name.strip_suffix("-poison") {
            if m.queues.iter().any(|o| o.name == base) {
                errs.push(format!("queue `{}` collides with the dead-letter queue of `{base}`", q.name));
            }
        }
    }
    for tb in &m.tables {
        if tb.name == LEASE_CONTAINER {
            errs.push(format!("table `{}` uses the name of the change feed lease container", tb.name));
        }
    }
    if errs.is_empty() {
        Ok(())
    } else {
        Err(Error::invalid(errs.join("; ")))
    }
}

// --------------------------------------------------------------------- plan

/// Reads the target's subscription and compares it with what the app needs. Read-only.
pub async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact_hash: Option<&str>) -> Result<Plan> {
    let account = identity(c, t).await?;
    check_manifest(m)?;
    let n = Names::new(t);
    let ids = Ids::new(&account, &n);
    let mut steps = Vec::new();
    let mut access = models::needed(c, &account, t, m).await?;
    access.extend(jobs::roles(m, &ids, &n));

    let group = c.arm.get(&ids.group(), API_RG).await?;
    if let Some(g) = &group {
        check_owner("resource group", &ids.rg, &tag_map(g), t)?;
    }
    steps.push(step("resource group", "target", &ids.rg, if group.is_some() { Change::Keep } else { Change::Create }));
    if let Some(change) = lock_change(t.lock_data, group.as_ref().is_some_and(is_locked)) {
        steps.push(step("lock", "data", &ids.rg, change));
    }
    let inventory = if group.is_some() { c.arm.list(&format!("{}/resources", ids.group()), API_RG).await? } else { Vec::new() };
    for provider in unregistered(c, &account, &providers(t, !m.upload_handlers.is_empty(), !m.jobs.is_empty()), &inventory).await? {
        steps.push(step("service", "used by the app", provider, Change::Update("register in this subscription".into())));
    }
    let find = |kind: &str, name: &str| {
        inventory.iter().find(|r| r["type"].as_str().is_some_and(|k| k.eq_ignore_ascii_case(kind)) && r["name"] == name).cloned()
    };
    let mut top = |kind: &'static str, arm_type: &str, logical: &str, name: String| -> Result<bool> {
        match find(arm_type, &name) {
            Some(r) => {
                check_owner(kind, &name, &tag_map(&r), t)?;
                steps.push(step(kind, logical, &name, Change::Keep));
                Ok(true)
            }
            None => {
                steps.push(step(kind, logical, &name, Change::Create));
                Ok(false)
            }
        }
    };
    let have_storage = top("storage account", "Microsoft.Storage/storageAccounts", "blobs and queues", n.storage_account())?;
    let have_cosmos = top("cosmos account", "Microsoft.DocumentDB/databaseAccounts", "documents", n.cosmos_account())?;
    let have_vault = top("key vault", "Microsoft.KeyVault/vaults", "secrets", n.key_vault())?;
    let mut have_logs = false;
    if t.logs == Logs::Managed {
        have_logs = top("log workspace", "Microsoft.OperationalInsights/workspaces", "logs", n.logs())?;
        top("application insights", "Microsoft.Insights/components", "logs", n.logs())?;
    }
    let _ = top("plan", "Microsoft.Web/serverfarms", "flex consumption", n.plan())?;
    if let (Some(days), true) = (t.log_days, have_logs) {
        if !logs::keeps(c, &ids, &n, days).await? {
            steps.push(step("logs", "app", &n.logs(), Change::Update(format!("keep for {days} days"))));
        }
    }

    if t.logs != Logs::Managed && find("Microsoft.OperationalInsights/workspaces", &n.logs()).is_some() {
        steps.push(step("log workspace", "no longer used", &n.logs(), Change::Orphan));
    }
    let insights = logs::existing_connection(c, t, &ids, &n).await?;
    if let Logs::Existing(id) = &t.logs {
        let change = if insights.is_some() { Change::Keep } else { Change::Attention("does not exist, or you may not read it".into()) };
        steps.push(step("application insights", "existing, for logs", id.rsplit('/').next().unwrap_or(id), change));
    }

    tables::plan_backups(c, t, &ids, &n, have_cosmos, &mut steps).await?;
    lock::plan(c, t, &ids, &n, have_cosmos, have_storage, &mut steps).await?;

    tables::plan(c, m, &ids, &n, have_cosmos, &mut steps).await?;

    let (blobs, queues) = buckets::plan_account(c, t, &ids, &n, have_storage, &mut steps).await?;
    let (have_blobs, have_queues) = (names_of(&blobs), names_of(&queues));
    buckets::plan(m, &n, &have_blobs, &mut steps);
    queues::plan(m, &n, &have_queues, &mut steps);
    uploads::plan(c, m, &ids, &n, find(uploads::TOPICS, &n.upload_topic()).is_some(), &mut steps).await?;

    secrets::plan(c, t, m, &n, have_vault, &mut steps).await?;

    jobs::plan(t, m, &n, &inventory, artifact_hash, &mut steps)?;

    // compute
    let site_name = n.function_app();
    let site = match find("Microsoft.Web/sites", &site_name) {
        Some(_) => c.arm.get(&ids.site(&n), API_WEB).await?,
        None => None,
    };
    let want_functions = functions(m, t)?;
    // how this app is protected, and how it calls others
    let wanted = if t.private { t.app_registration.as_deref() } else { None };
    let mut registration = None;
    if let Some(name) = wanted {
        registration = access::find_registration(c, &tenant_of(c, &account).await?, name).await?;
        let physical = registration.as_ref().map_or("created if you may", |r| r.client_id.as_str());
        steps.push(step("app registration", name, physical, if registration.is_some() { Change::Keep } else { Change::Create }));
    }
    let called = access::called_apps(c, t, m, &account).await?;
    let how = access::access_of(called.iter().filter_map(|(_, _, a)| a.as_ref()));
    for (name, at, app) in &called {
        let physical = Names::new(at).function_app();
        let change = match app {
            None => Change::Attention("not deployed; deploy that app first".into()),
            Some(a) => {
                let allowed = match (&a.access, &site) {
                    (_, None) => false,
                    (Access::Key, _) => have_vault && access::find_key(c, a, &n).await?.is_some(),
                    (Access::Registration(_), Some(s)) => access::accepts(c, a, s["identity"]["principalId"].as_str().unwrap_or_default()).await?,
                };
                if allowed { Change::Keep } else { Change::Create }
            }
        };
        steps.push(step("call", name, &physical, change));
    }
    match &site {
        None => {
            steps.push(step("function app", "app", &site_name, Change::Create));
            steps.push(step("permissions", "managed identity", &site_name, Change::Create));
            for (name, _) in &want_functions {
                steps.push(step("function", name, &site_name, Change::Create));
            }
        }
        Some(s) => {
            let site_tags = tag_map(s);
            check_owner("function app", &site_name, &site_tags, t)?;
            if site_tags.get(access::REGISTRATION_TAG) != registration.as_ref().map(|r| &r.client_id) {
                steps.push(step("access", "function app", &site_name, Change::Update("who may call it".into())));
            }
            let settings = c.arm.post(&format!("{}/config/appsettings/list", ids.site(&n)), API_WEB, None).await?;
            let want = app_settings(t, &n, m, &how, insights.as_deref());
            let change = site_change(t, s, &site_tags, &settings, &want, artifact_hash);
            steps.push(step("function app", "app", &site_name, change));

            let principal = s["identity"]["principalId"].as_str().unwrap_or_default();
            permissions::plan(c, t, &ids, &n, principal, access, have_cosmos, &n.database(&m.app), &mut steps).await?;

            plan_functions(c, &ids, &n, &want_functions, &mut steps).await?;
        }
    }
    Ok(Plan { account, steps })
}

// -------------------------------------------------------------------- apply

async fn ensure_group(c: &Clients, t: &TargetSpec, ids: &Ids) -> Result<()> {
    let have = c.arm.get(&ids.group(), API_RG).await?;
    if let Some(g) = &have {
        check_owner("resource group", &ids.rg, &tag_map(g), t)?;
    }
    c.arm.put(&ids.group(), API_RG, &json!({ "location": t.region, "tags": group_tags(t, have.as_ref()) })).await?;
    Ok(())
}

/// Creates or updates everything the app needs on this target and deploys `artifact`
/// (from [`super::package`]). Never deletes data.
pub async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact: &Artifact, log: &(dyn Fn(String) + Sync)) -> Result<Outputs> {
    let account = identity(c, t).await?;
    check_manifest(m)?;
    let n = Names::new(t);
    let ids = Ids::new(&account, &n);
    let tenant = tenant_of(c, &account).await?;

    // what this app needs from others comes first: without it, nothing is changed
    let mut called = Vec::new();
    for (name, at, app) in access::called_apps(c, t, m, &account).await? {
        called.push(app.ok_or_else(|| {
            Error::invalid(format!("this app calls `{name}`, which is not deployed in env `{}`, target `{}`; deploy it first", at.env, at.target))
        })?);
    }
    if let Logs::Existing(id) = &t.logs {
        if logs::existing_connection(c, t, &ids, &n).await?.is_none() {
            return Err(Error::invalid(format!("there is no Application Insights `{id}`, or you may not read it")));
        }
    }
    let registration = match t.app_registration.as_deref().filter(|_| t.private) {
        Some(name) => {
            let r = access::ensure_registration(c, t, &tenant, name).await?;
            log(format!("app registration {name}"));
            Some(r)
        }
        None => None,
    };

    let inventory = c.arm.list(&format!("{}/resources", ids.group()), API_RG).await?;
    let missing = unregistered(c, &account, &providers(t, !m.upload_handlers.is_empty(), !m.jobs.is_empty()), &inventory).await?;
    if !missing.is_empty() {
        log(format!("registering {} (can take a few minutes)", missing.join(", ")));
        register(c, &account, &missing, Duration::from_secs(10)).await?;
    }

    ensure_group(c, t, &ids).await?;
    log(format!("resource group {}", ids.rg));

    buckets::apply(c, t, m, &ids, &n, log).await?;
    queues::apply(c, m, &ids, &n, log).await?;
    uploads::apply(c, t, m, &ids, &n, log).await?;
    buckets::publish_assets(c, t, &ids, &n, log).await?;
    tables::apply(c, t, m, &ids, &n, log).await?;

    if let Some(on) = t.lock_data {
        if set_locks(c, &ids, &n, on).await? {
            log(format!("deletion locks {}", if on { "on" } else { "off" }));
        }
    }

    secrets::apply(c, t, &ids, &n, &tenant, log).await?;
    secrets::store_call_keys(c, t, &n, &called, log).await?;
    secrets::ensure_piece_key(c, t, &n, m, log).await?;

    // compute
    let insights = logs::ensure(c, t, &ids, &n).await?;
    if let Some(id) = logs::component(t, &ids, &n) {
        log(format!("application insights {}", id.rsplit('/').next().unwrap_or(&id)));
    }
    if let (Logs::Managed, Some(days)) = (&t.logs, t.log_days) {
        if !logs::keeps(c, &ids, &n, days).await? {
            logs::keep(c, &ids, &n, days).await?;
            log(format!("logs, kept for {days} days"));
        }
    }
    jobs::apply(c, t, m, &ids, &n, &tenant, artifact, log).await?;
    let settings = app_settings(t, &n, m, &access::access_of(&called), insights.as_deref());
    ensure_owned(c, t, "plan", &ids.plan(&n), API_WEB, &n.plan()).await?;
    c.arm.put(&ids.plan(&n), API_WEB, &plan_body(t)).await?;
    let site_name = n.function_app();
    let existing = ensure_owned(c, t, "function app", &ids.site(&n), API_WEB, &site_name).await?;
    let deployed = existing.as_ref().and_then(|s| tag_map(s).get("rondine:code").cloned());
    let site = c.arm.put(&ids.site(&n), API_WEB, &site_body(t, &n, &ids, &settings, deployed.as_deref(), registration.as_ref().map(|r| r.client_id.as_str()))).await?;
    log(format!("function app {site_name}"));
    let principal = site["identity"]["principalId"].as_str().ok_or_else(|| Error::unavailable("the function app has no managed identity"))?.to_owned();

    // permissions: data-plane roles on exactly this target's resources
    let models = models::needed(c, &account, t, m).await?;
    let mut all = models.clone();
    all.extend(jobs::roles(m, &ids, &n));
    permissions::apply(c, t, &ids, &n, &principal, &all, &n.database(&m.app)).await?;
    log("permissions".to_owned());
    for a in called.iter().filter(|a| a.access != Access::Key) {
        access::accept(c, a, &principal).await?;
        log(format!("access to {}", a.name));
    }
    // on before the code that relies on it, off only after the code that no longer does
    if registration.is_some() {
        access::protect(c, &ids.site(&n), &principal, &tenant, registration.as_ref()).await?;
        log("only its callers may call it".to_owned());
    }

    // before the app switches: if this stops halfway, the next `up` finishes it
    if restore::data_in_use(c, t).await? != t.data {
        let g = c.arm.get(&ids.group(), API_RG).await?.unwrap_or(Value::Null);
        let mut tags = g["tags"].as_object().cloned().unwrap_or_default();
        restore::mark_in_use(t, &mut tags);
        c.arm.put(&ids.group(), API_RG, &json!({ "location": t.region, "tags": tags })).await?;
        log(format!("tables in use: {}", t.data.as_deref().unwrap_or("original")));
    }

    // configuration (replaces every setting, so removed variables disappear)
    c.arm.put_plain(&format!("{}/config/appsettings", ids.site(&n)), API_WEB, &json!({ "properties": settings })).await?;

    // code
    if deployed.as_deref() != Some(artifact.hash.as_str()) {
        let scm = site["properties"]["enabledHostNames"]
            .as_array()
            .and_then(|h| h.iter().filter_map(Value::as_str).find(|h| h.contains(".scm.")))
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{site_name}.scm.azurewebsites.net"));
        deploy(c, &scm, artifact).await?;
        let site_tags = site_tags(t, Some(&artifact.hash), registration.as_ref().map(|r| r.client_id.as_str()));
        c.arm.send(reqwest::Method::PATCH, &ids.site(&n), API_WEB, Some(&json!({ "tags": site_tags }))).await?;
        log(format!("function app {site_name} (new code {})", artifact.hash));
    }
    if registration.is_none() && access::protect(c, &ids.site(&n), &principal, &tenant, None).await? {
        log("app registration no longer used".to_owned());
    }
    // nothing starts these any more
    jobs::delete(c, t, &ids, &n, &jobs::places(m), &inventory, log).await?;
    // the app no longer asks these
    if models::revoke_others(c, &account, &principal, &models).await? > 0 {
        log("access to models it no longer uses removed".to_owned());
    }
    let host = site["properties"]["defaultHostName"].as_str().map(|h| format!("https://{h}/"));
    if let Some(u) = &host {
        log(format!("url {u}"));
    }
    Ok(Outputs { url: host })
}

// --------------------------------------------------------------- status/down

pub async fn status(c: &Clients, t: &TargetSpec) -> Result<Status> {
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let ids = Ids::new(&account, &n);
    let Some(site) = c.arm.get(&ids.site(&n), API_WEB).await? else {
        return Ok(Status { account, ..Default::default() });
    };
    check_owner("function app", &n.function_app(), &tag_map(&site), t)?;
    Ok(Status {
        account,
        deployed: true,
        code: tag_map(&site).get("rondine:code").cloned(),
        last_modified: site["properties"]["lastModifiedTimeUtc"].as_str().map(str::to_owned),
        url: site["properties"]["defaultHostName"].as_str().map(|h| format!("https://{h}/")),
    })
}

/// Removes the function app, its plan and its role assignments. The storage account, the
/// Cosmos DB account, the Key Vault and the logs are kept unless `delete_data` is set; then the whole
/// resource group is deleted, but only if everything in it is tagged for this target.
/// Re-runnable: what is already gone counts as removed.
pub async fn down(c: &Clients, t: &TargetSpec, m: &ManifestSpec, delete_data: bool, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let ids = Ids::new(&account, &n);
    let Some(group) = c.arm.get(&ids.group(), API_RG).await? else { return Ok(()) };
    check_owner("resource group", &ids.rg, &tag_map(&group), t)?;
    if delete_data {
        check_unlocked(t, is_locked(&group))?;
    }

    // the locks also keep permissions on the locked accounts from being removed
    let relock = set_locks(c, &ids, &n, false).await?;
    let removed = remove_compute(c, t, m, &account, &ids, &n, log).await;
    if relock && !delete_data {
        set_locks(c, &ids, &n, true).await?;
    }
    removed?;
    let inventory = c.arm.list(&format!("{}/resources", ids.group()), API_RG).await?;
    if !delete_data {
        return jobs::delete(c, t, &ids, &n, &[], &inventory, log).await;
    }
    for r in inventory.iter().filter(|r| !logs::added_by_azure(r)) {
        let name = r["name"].as_str().unwrap_or_default();
        check_owner(r["type"].as_str().unwrap_or("resource"), name, &tag_map(r), t)?;
    }
    if let Some(name) = &t.app_registration {
        if access::delete_registration(c, t, &tenant_of(c, &account).await?, name).await? {
            log(format!("app registration {name}"));
        }
    }
    logs::delete(c, &ids, &n).await?;
    // Azure deletes the rest meanwhile, if one resource takes long
    log(format!("waiting for Azure to delete the resource group {} (can take 20 minutes or more after jobs)", ids.rg));
    c.arm.delete(&ids.group(), API_RG).await?;
    log(format!("resource group {} (data deleted; the key vault stays soft-deleted for 7 days and is recovered by the next `up`)", ids.rg));
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::super::spec::{BucketSpec, QueueSpec, SecretSpec, TableSpec, VarSpec};
    use super::super::buckets::{host_owned, keeps_files, storage_body, with_cors};
    use super::super::secrets::vault_body;
    use super::super::tables::{container_body, has_backups};
    use super::*;
    use std::collections::BTreeMap;

    pub(crate) fn spec(env: &str) -> TargetSpec {
        let mut t = super::super::spec::tests::target();
        t.env = env.into();
        t
    }

    pub(crate) fn manifest() -> ManifestSpec {
        ManifestSpec {
            calls: vec![],
            models: vec![],
            jobs: vec![],
            pieces: vec![],
            app: "orders".into(),
            tables: vec![TableSpec { name: "orders".into(), indexes: vec![] }],
            buckets: vec![BucketSpec { name: "invoices".into() }],
            queues: vec![QueueSpec { name: "render-invoice".into(), max_attempts: 5 }],
            change_handlers: vec![],
            message_handlers: vec![],
            upload_handlers: vec![],
            schedules: vec![],
            vars: vec![VarSpec { name: "SUPPORT_EMAIL".into(), default: None }, VarSpec { name: "FOOTER".into(), default: Some("thanks".into()) }],
            secrets: vec![SecretSpec { name: "WEBHOOK_TOKEN".into() }, SecretSpec { name: "STRIPE_KEY".into() }],
        }
    }

    #[test]
    fn backups_of_documents_and_files() {
        let mut t = spec("prod");
        assert!(cosmos_body(&t)["properties"].get("backupPolicy").is_none(), "left as it is");
        t.backup_days = Some(7);
        let body = cosmos_body(&t);
        assert_eq!(body["properties"]["backupPolicy"]["continuousModeProperties"]["tier"], "Continuous7Days");
        assert!(has_backups(&body, Some(7)) && !has_backups(&body, Some(30)) && has_backups(&body, Some(0)));
        let blobs = with_cors(&json!({}), json!([]), Some(7));
        assert!(keeps_files(&blobs, Some(7)) && !keeps_files(&blobs, Some(30)) && keeps_files(&blobs, None));
        assert!(!keeps_files(&blobs, Some(0)) && keeps_files(&json!({}), Some(0)));
    }

    #[test]
    fn arm_bodies() {
        let t = spec("prod");
        let n = Names::new(&t);
        let ids = Ids::new("sub-1", &n);
        let storage = storage_body(&t);
        assert_eq!(storage["properties"]["allowSharedKeyAccess"], false);
        assert_eq!(storage["tags"]["rondine:env"], "prod");
        let cosmos = cosmos_body(&t);
        assert_eq!(cosmos["properties"]["disableLocalAuth"], true);
        assert_eq!(cosmos["properties"]["capabilities"][0]["name"], "EnableServerless");
        assert_eq!(cosmos["properties"]["consistencyPolicy"]["defaultConsistencyLevel"], "Strong");
        let c = container_body("orders", "/pk");
        assert_eq!(c["properties"]["resource"]["defaultTtl"], -1);
        assert_eq!(c["properties"]["resource"]["partitionKey"]["paths"][0], "/pk");
        assert_eq!(vault_body(&t, "tid", false)["properties"]["enableRbacAuthorization"], true);
        assert_eq!(vault_body(&t, "tid", true)["properties"]["createMode"], "recover");
        assert_eq!(plan_body(&t)["sku"]["tier"], "FlexConsumption");
        let site = site_body(&t, &n, &ids, &BTreeMap::from([("A".to_owned(), "1".to_owned())]), Some("abc"), None);
        assert_eq!(site["identity"]["type"], "SystemAssigned");
        assert_eq!(site["tags"]["rondine:code"], "abc");
        assert_eq!(site["properties"]["functionAppConfig"]["runtime"]["name"], "custom");
        assert_eq!(site["properties"]["functionAppConfig"]["deployment"]["storage"]["authentication"]["type"], "SystemAssignedIdentity");
        assert!(site["properties"]["serverFarmId"].as_str().unwrap().ends_with(&format!("/serverfarms/{}", n.plan())));
        assert_eq!(site["properties"]["siteConfig"]["appSettings"][0], json!({ "name": "A", "value": "1" }));
        assert_eq!(site["properties"]["siteConfig"]["cors"]["allowedOrigins"], json!(t.allowed_origins));
    }

    #[test]
    fn manifest_checks() {
        let mut m = manifest();
        assert!(check_manifest(&m).is_ok());
        m.vars.push(VarSpec { name: "WEBSITE_X".into(), default: None });
        m.queues.push(QueueSpec { name: "render-invoice-poison".into(), max_attempts: 1 });
        let err = check_manifest(&m).unwrap_err().message().to_owned();
        assert!(err.contains("WEBSITE_X") && err.contains("dead-letter queue of `render-invoice`"), "{err}");
        assert!(host_owned("azure-webjobs-hosts") && !host_owned("invoices"));
    }
}

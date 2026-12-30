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
use super::{logs, models};
use super::restore;
use super::package::{functions, Artifact, COSMOS_CONNECTION, STORAGE_CONNECTION};
use super::spec::{hash, Logs, ManifestSpec, Names, TargetSpec, DEPLOYMENT_CONTAINER, LEASE_CONTAINER};
use crate::auth::{Credential, DefaultCredential, ARM_SCOPE};
use crate::bindings::env_key;
use crate::keyvault::{secret_url, KeyVault};
use crate::util::transport;
use base64::Engine;
use rondine::compute::Compute;
use rondine::cors::{ALLOWED_ORIGINS_VAR, PREFLIGHT_MAX_AGE_SECS};
use rondine::{Error, Result};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

pub(super) const API_RG: &str = "2021-04-01";
const API_SUB: &str = "2022-12-01";
pub(super) const API_STORAGE: &str = "2023-05-01";
pub(super) const API_COSMOS: &str = "2024-11-15";
const API_VAULT: &str = "2023-07-01";
pub(super) const API_WEB: &str = "2024-04-01";
pub(super) const API_AUTH: &str = "2022-04-01";

/// Built-in role definition ids.
pub mod roles {
    pub const STORAGE_BLOB_DATA_OWNER: &str = "b7e6dc6d-f1e8-4753-8033-0f276bb0955b";
    pub const STORAGE_BLOB_DATA_CONTRIBUTOR: &str = "ba92f5b4-2d11-453d-a403-e96b0029c9fe";
    pub const STORAGE_QUEUE_DATA_CONTRIBUTOR: &str = "974c5e8b-45b9-4653-ba55-5f855dd0fb88";
    pub const KEY_VAULT_SECRETS_USER: &str = "4633458b-17de-408a-b874-0445c86b69e6";
    pub const KEY_VAULT_SECRETS_OFFICER: &str = "b86a8fe4-44ce-4948-aee5-eccb2c155cd7";
    pub const MONITORING_METRICS_PUBLISHER: &str = "3913510d-42f4-4e42-8a64-420c390055eb";
    /// Asks OpenAI's models in one Azure AI resource, and can't read its keys.
    pub const OPENAI_USER: &str = "5e0bd9bd-7b93-4f28-af87-19fc36ad61bd";
    /// All other models; Azure has no narrower role for them.
    pub const COGNITIVE_SERVICES_USER: &str = "a97b65f3-24c7-4388-baec-2e87135dc908";
    /// Cosmos DB Built-in Data Contributor (a Cosmos DB SQL role, not an Azure RBAC role).
    pub const COSMOS_DATA_CONTRIBUTOR: &str = "00000000-0000-0000-0000-000000000002";
}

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

/// Whether a secret exists and holds a value; never reads the value.
pub enum SecretStatus {
    Set,
    Missing,
}

/// The preview line of the data lock, if it matters.
fn lock_change(want: Option<bool>, have: bool) -> Option<Change> {
    match (want, have) {
        (Some(true), true) => Some(Change::Keep),
        (Some(true), false) => Some(Change::Create),
        (Some(false), true) => Some(Change::Delete),
        (None, true) => Some(Change::Attention("still on; `.allow_data_deletion()` on the environment takes it off".into())),
        (_, false) => None,
    }
}

/// Fails if the data of this target may not be deleted.
fn check_unlocked(t: &TargetSpec, locked: bool) -> Result<()> {
    if locked || t.lock_data == Some(true) {
        return Err(Error::conflict(format!(
            "the data of `{}` in env `{}` is locked; to delete it, add `.allow_data_deletion()` to the environment and run `rondine up {}` first",
            t.target, t.env, t.env
        )));
    }
    Ok(())
}

fn step(kind: &'static str, logical: &str, physical: &str, change: Change) -> Step {
    Step { kind, logical: logical.to_owned(), physical: physical.to_owned(), change }
}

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
async fn tenant_of(c: &Clients, sub: &str) -> Result<String> {
    let s = c.arm.get(&format!("/subscriptions/{sub}"), API_SUB).await?.unwrap_or(Value::Null);
    s["tenantId"].as_str().map(str::to_owned).ok_or_else(|| Error::unavailable("subscription has no tenant id"))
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
    fn resource(&self, kind: &str, name: &str) -> String {
        format!("{}/providers/{kind}/{name}", self.group())
    }
    pub(super) fn storage(&self, n: &Names) -> String {
        self.resource("Microsoft.Storage/storageAccounts", &n.storage_account())
    }
    pub(super) fn cosmos(&self, n: &Names) -> String {
        self.resource("Microsoft.DocumentDB/databaseAccounts", &n.cosmos_account())
    }
    fn vault(&self, n: &Names) -> String {
        self.resource("Microsoft.KeyVault/vaults", &n.key_vault())
    }
    pub(super) fn workspace(&self, n: &Names) -> String {
        self.resource("Microsoft.OperationalInsights/workspaces", &n.logs())
    }
    pub(super) fn insights(&self, n: &Names) -> String {
        self.resource("Microsoft.Insights/components", &n.logs())
    }
    fn plan(&self, n: &Names) -> String {
        self.resource("Microsoft.Web/serverfarms", &n.plan())
    }
    pub(super) fn site(&self, n: &Names) -> String {
        self.resource("Microsoft.Web/sites", &n.function_app())
    }
    fn role_definition(&self, scope: &str, role: &str) -> String {
        // an existing Application Insights component can be in another subscription
        let sub = scope.split('/').nth(2).unwrap_or(&self.sub);
        format!("/subscriptions/{sub}/providers/Microsoft.Authorization/roleDefinitions/{role}")
    }
}

fn cosmos_endpoint(n: &Names) -> String {
    format!("https://{}.documents.azure.com:443/", n.cosmos_account())
}
fn vault_uri(n: &Names) -> String {
    format!("https://{}.vault.azure.net", n.key_vault())
}
fn blob_endpoint(n: &Names) -> String {
    format!("https://{}.blob.core.windows.net", n.storage_account())
}
fn queue_endpoint(n: &Names) -> String {
    format!("https://{}.queue.core.windows.net", n.storage_account())
}

/// The Key Vault secret a declared secret resolves to on this target (name or URI).
fn secret_ref(t: &TargetSpec, n: &Names, name: &str) -> String {
    t.secret_refs.get(name).cloned().unwrap_or_else(|| n.secret(name))
}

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

/// A deterministic role assignment name (a GUID) for scope + role + principal, so assigning
/// is idempotent and `down` can find what `up` created.
pub fn assignment_name(scope: &str, role: &str, principal: &str) -> String {
    let h = hash(&format!("{}|{role}|{principal}", scope.to_lowercase()), 32);
    format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..32])
}

/// The Azure RBAC role assignments of the function app's identity: (scope, role).
fn function_roles(t: &TargetSpec, ids: &Ids, n: &Names) -> Vec<(String, &'static str)> {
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

async fn assign_role(c: &Clients, ids: &Ids, scope: &str, role: &str, principal: &str, kind: &str) -> Result<()> {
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

fn cosmos_assignment_path(ids: &Ids, n: &Names, principal: &str, db: &str) -> String {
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

async fn deployer(c: &Clients) -> Result<(String, &'static str)> {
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

fn desired_containers(m: &ManifestSpec, n: &Names) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = m.buckets.iter().map(|b| (b.name.clone(), n.blob_container(&b.name))).collect();
    out.push(("deployments".into(), DEPLOYMENT_CONTAINER.into()));
    out
}

fn desired_queues(m: &ManifestSpec, n: &Names) -> Vec<(String, String)> {
    m.queues
        .iter()
        .flat_map(|q| [(q.name.clone(), n.queue(&q.name)), (format!("{}-poison", q.name), crate::queues::poison_queue(&n.queue(&q.name)))])
        .collect()
}

fn names_of(items: &[Value]) -> BTreeSet<String> {
    items.iter().filter_map(|v| v["name"].as_str().map(str::to_owned)).collect()
}

/// Host-managed storage entities that are neither declared nor orphans.
fn host_owned(name: &str) -> bool {
    name.starts_with("azure-webjobs") || name.starts_with("scm-") || name.starts_with("app-package-")
}

// -------------------------------------------------------- resource providers

/// The Azure services (resource providers) a target uses, with a resource type of each that
/// every deployed target has. A new subscription has them switched off, and creating a
/// resource through the REST API does not switch them on.
const PROVIDERS: [(&str, &str); 6] = [
    ("Microsoft.Storage", "Microsoft.Storage/storageAccounts"),
    ("Microsoft.DocumentDB", "Microsoft.DocumentDB/databaseAccounts"),
    ("Microsoft.KeyVault", "Microsoft.KeyVault/vaults"),
    ("Microsoft.Web", "Microsoft.Web/serverfarms"),
    ("Microsoft.OperationalInsights", "Microsoft.OperationalInsights/workspaces"),
    ("Microsoft.Insights", "Microsoft.Insights/components"),
];

/// Those of [`PROVIDERS`] that `t` uses.
fn providers(t: &TargetSpec) -> Vec<(&'static str, &'static str)> {
    let logs = ["Microsoft.OperationalInsights", "Microsoft.Insights"];
    PROVIDERS.into_iter().filter(|(p, _)| t.logs == Logs::Managed || !logs.contains(p)).collect()
}

async fn is_registered(c: &Clients, sub: &str, provider: &str) -> Result<bool> {
    let v = c.arm.get(&format!("/subscriptions/{sub}/providers/{provider}"), API_RG).await?;
    Ok(v.is_some_and(|v| v["registrationState"] == "Registered"))
}

/// The providers this subscription still has to register. One with a resource in `inventory`
/// is registered already, so a deployed target costs no extra calls (the answers are large).
async fn unregistered(c: &Clients, sub: &str, providers: &[(&'static str, &'static str)], inventory: &[Value]) -> Result<Vec<&'static str>> {
    let in_use = |kind: &str| inventory.iter().any(|r| r["type"].as_str().is_some_and(|k| k.eq_ignore_ascii_case(kind)));
    let ask = providers.iter().filter(|(_, kind)| !in_use(kind)).map(|(provider, _)| async move {
        Ok::<_, Error>((*provider, is_registered(c, sub, provider).await?))
    });
    Ok(futures::future::try_join_all(ask).await?.into_iter().filter(|(_, ok)| !ok).map(|(p, _)| p).collect())
}

/// Registers `providers` and waits until all are ready, `poll` apart. `down` leaves them
/// registered: that is free, and other resources in the subscription may rely on it.
async fn register(c: &Clients, sub: &str, providers: &[&'static str], poll: Duration) -> Result<()> {
    futures::future::try_join_all(providers.iter().map(|provider| async move {
        c.arm.post(&format!("/subscriptions/{sub}/providers/{provider}/register"), API_RG, None).await?;
        for _ in 0..60 {
            if is_registered(c, sub, provider).await? {
                return Ok(());
            }
            tokio::time::sleep(poll).await;
        }
        Err(Error::unavailable(format!("{provider} is still being registered in subscription {sub}; run the command again in a few minutes")))
    }))
    .await
    .map(|_| ())
}

// --------------------------------------------------------------------- plan

/// Reads the target's subscription and compares it with what the app needs. Read-only.
pub async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact_hash: Option<&str>) -> Result<Plan> {
    let account = identity(c, t).await?;
    check_manifest(m)?;
    let n = Names::new(t);
    let ids = Ids::new(&account, &n);
    let mut steps = Vec::new();
    let models = models::needed(c, &account, t, m).await?;

    let group = c.arm.get(&ids.group(), API_RG).await?;
    if let Some(g) = &group {
        check_owner("resource group", &ids.rg, &tag_map(g), t)?;
    }
    steps.push(step("resource group", "target", &ids.rg, if group.is_some() { Change::Keep } else { Change::Create }));
    if let Some(change) = lock_change(t.lock_data, group.as_ref().is_some_and(is_locked)) {
        steps.push(step("lock", "data", &ids.rg, change));
    }
    let inventory = if group.is_some() { c.arm.list(&format!("{}/resources", ids.group()), API_RG).await? } else { Vec::new() };
    for provider in unregistered(c, &account, &providers(t), &inventory).await? {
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

    if t.backup_days.is_some_and(|d| d > 0) {
        let account = if have_cosmos { c.arm.get(&ids.cosmos(&n), API_COSMOS).await?.unwrap_or(Value::Null) } else { Value::Null };
        let change = if !have_cosmos {
            Change::Create
        } else if has_backups(&account, t.backup_days) {
            Change::Keep
        } else {
            Change::Update("continuous backups; this can't be undone".into())
        };
        steps.push(step("backups", "documents", &n.cosmos_account(), change));
    }
    if let (Some(on), true) = (t.lock_data, have_cosmos && have_storage) {
        let have = c.arm.get(&lock_path(&ids.cosmos(&n)), API_LOCK).await?.is_some() && c.arm.get(&lock_path(&ids.storage(&n)), API_LOCK).await?.is_some();
        if have != on {
            steps.push(step("lock", "accounts", &ids.rg, if on { Change::Create } else { Change::Delete }));
        }
    }

    // data
    let db = n.database(&m.app);
    let containers = if have_cosmos {
        c.arm.list(&format!("{}/sqlDatabases/{db}/containers", ids.cosmos(&n)), API_COSMOS).await?
    } else {
        Vec::new()
    };
    let have_containers = names_of(&containers);
    for tb in &m.tables {
        let physical = n.container(&tb.name);
        let change = if have_containers.contains(&physical) { Change::Keep } else { Change::Create };
        steps.push(step("table", &tb.name, &format!("{db}/{physical}"), change));
    }
    let lease = if have_containers.contains(LEASE_CONTAINER) { Change::Keep } else { Change::Create };
    steps.push(step("table", "change feed leases", &format!("{db}/{LEASE_CONTAINER}"), lease));
    for name in &have_containers {
        if name != LEASE_CONTAINER && !m.tables.iter().any(|tb| &n.container(&tb.name) == name) {
            steps.push(step("table", "no longer declared", &format!("{db}/{name}"), Change::Orphan));
        }
    }

    let (blobs, queues) = if have_storage {
        let sa = ids.storage(&n);
        let blob_service = c.arm.get(&format!("{sa}/blobServices/default"), API_STORAGE).await?.unwrap_or(Value::Null);
        if !keeps_files(&blob_service, t.backup_days) {
            steps.push(step("backups", "files", &n.storage_account(), Change::Update("how long deleted files are kept".into())));
        }
        if cors_of(&blob_service) != wanted_cors(t) {
            steps.push(step("blob service", "browser access", &n.storage_account(), Change::Update("websites that may use presigned URLs".into())));
        }
        (
            c.arm.list(&format!("{sa}/blobServices/default/containers"), API_STORAGE).await?,
            c.arm.list(&format!("{sa}/queueServices/default/queues"), API_STORAGE).await?,
        )
    } else {
        (Vec::new(), Vec::new())
    };
    let (have_blobs, have_queues) = (names_of(&blobs), names_of(&queues));
    let want_blobs = desired_containers(m, &n);
    for (logical, physical) in &want_blobs {
        steps.push(step("bucket", logical, physical, if have_blobs.contains(physical) { Change::Keep } else { Change::Create }));
    }
    for name in have_blobs.iter().filter(|b| !host_owned(b) && !want_blobs.iter().any(|(_, p)| p == *b)) {
        steps.push(step("bucket", "no longer declared", name, Change::Orphan));
    }
    let want_queues = desired_queues(m, &n);
    for (logical, physical) in &want_queues {
        steps.push(step("queue", logical, physical, if have_queues.contains(physical) { Change::Keep } else { Change::Create }));
    }
    for name in have_queues.iter().filter(|q| !host_owned(q) && !want_queues.iter().any(|(_, p)| p == *q)) {
        steps.push(step("queue", "no longer declared", name, Change::Orphan));
    }

    // secrets: values are never read, only whether they exist
    for sec in &m.secrets {
        let reference = secret_ref(t, &n, &sec.name);
        let status = if have_vault { secret_status(c, t, &sec.name).await? } else { SecretStatus::Missing };
        let change = match status {
            SecretStatus::Set => Change::Keep,
            SecretStatus::Missing if t.secret_refs.contains_key(&sec.name) => Change::Attention("the referenced secret does not exist".into()),
            SecretStatus::Missing => Change::Attention(format!("no value yet: rondine secret set {} {}", t.env, sec.name)),
        };
        steps.push(step("secret", &sec.name, &reference, change));
    }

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
            let deployed = site_tags.get("rondine:code").cloned();
            if site_tags.get(access::REGISTRATION_TAG) != registration.as_ref().map(|r| &r.client_id) {
                steps.push(step("access", "function app", &site_name, Change::Update("who may call it".into())));
            }
            let settings = c.arm.post(&format!("{}/config/appsettings/list", ids.site(&n)), API_WEB, None).await?;
            let have: BTreeMap<String, String> = settings["properties"]
                .as_object()
                .map(|m| m.iter().filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned()))).collect())
                .unwrap_or_default();
            let want = app_settings(t, &n, m, &how, insights.as_deref());
            let had = Compute::from_label(site_tags.get(COMPUTE_TAG).map(String::as_str));
            let change = if artifact_hash.is_some_and(|h| Some(h) != deployed.as_deref()) {
                Change::Update(t.compute.new_code(&had))
            } else if let Some(changes) = t.compute.changes_from(&had) {
                Change::Update(changes)
            } else if want.iter().any(|(k, v)| have.get(k) != Some(v)) || have.keys().any(|k| !want.contains_key(k) && (k.starts_with("RONDINE_") || k.starts_with("APPLICATIONINSIGHTS_"))) {
                Change::Update("configuration".into())
            } else if s["properties"]["state"].as_str().is_some_and(|st| st != "Running") {
                Change::Update(format!("the app is {}", s["properties"]["state"]))
            } else {
                Change::Keep
            };
            steps.push(step("function app", "app", &site_name, change));

            let principal = s["identity"]["principalId"].as_str().unwrap_or_default();
            let mut missing = 0;
            for (scope, role) in function_roles(t, &ids, &n).into_iter().chain(models) {
                let path = format!("{scope}/providers/Microsoft.Authorization/roleAssignments/{}", assignment_name(&scope, role, principal));
                if c.arm.get(&path, API_AUTH).await?.is_none() {
                    missing += 1;
                }
            }
            if have_cosmos && c.arm.get(&cosmos_assignment_path(&ids, &n, principal, &db), API_COSMOS).await?.is_none() {
                missing += 1;
            }
            let change = if missing == 0 { Change::Keep } else { Change::Update(format!("{missing} role assignment(s) missing")) };
            steps.push(step("permissions", "managed identity", &site_name, change));

            let deployed_fns = c.arm.list(&format!("{}/functions", ids.site(&n)), API_WEB).await?;
            let have_fns: BTreeMap<String, Value> = deployed_fns
                .iter()
                .filter_map(|f| {
                    let name = f["name"].as_str()?.rsplit('/').next()?.to_owned();
                    Some((name, f["properties"]["config"].clone()))
                })
                .collect();
            for (name, def) in &want_functions {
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
        }
    }
    Ok(Plan { account, steps })
}

// -------------------------------------------------------------------- apply

/// The blob service's CORS rule that lets the allowed websites use presigned URLs; empty if
/// there are none.
fn wanted_cors(t: &TargetSpec) -> Value {
    if t.allowed_origins.is_empty() {
        return json!([]);
    }
    json!([{
        "allowedOrigins": t.allowed_origins,
        "allowedMethods": ["GET", "HEAD", "PUT"],
        "allowedHeaders": ["*"],
        "exposedHeaders": ["*"],
        "maxAgeInSeconds": PREFLIGHT_MAX_AGE_SECS,
    }])
}

fn cors_of(blob_service: &Value) -> Value {
    let rules = &blob_service["properties"]["cors"]["corsRules"];
    if rules.is_array() { rules.clone() } else { json!([]) }
}

/// Whether deleted and overwritten files are kept as long as wanted.
fn keeps_files(blob_service: &Value, days: Option<u32>) -> bool {
    let kept = |k: &str| {
        let p = &blob_service["properties"][k];
        if p["enabled"] == true { p["days"].as_u64().unwrap_or(0) as u32 } else { 0 }
    };
    days.is_none_or(|d| kept("deleteRetentionPolicy") == d && kept("containerDeleteRetentionPolicy") == d)
}

/// Point-in-time backups of the documents. An account never goes back from continuous backups.
fn backup_policy(days: u32) -> Value {
    json!({ "type": "Continuous", "continuousModeProperties": { "tier": if days > 7 { "Continuous30Days" } else { "Continuous7Days" } } })
}

fn has_backups(cosmos: &Value, days: Option<u32>) -> bool {
    let Some(days) = days.filter(|d| *d > 0) else { return true };
    let (have, want) = (&cosmos["properties"]["backupPolicy"], backup_policy(days));
    have["type"] == want["type"] && have["continuousModeProperties"]["tier"] == want["continuousModeProperties"]["tier"]
}

const API_LOCK: &str = "2020-05-01";

/// The management lock on an account that holds data: nobody can delete the account before it is
/// taken off. It doesn't cover single documents and files.
fn lock_path(account: &str) -> String {
    format!("{account}/providers/Microsoft.Authorization/locks/rondine-data")
}

async fn set_locks(c: &Clients, ids: &Ids, n: &Names, on: bool) -> Result<bool> {
    let mut changed = false;
    let mut accounts = vec![(ids.storage(n), API_STORAGE)];
    // with every restored copy
    for r in c.arm.list(&format!("{}/resources", ids.group()), API_RG).await? {
        if r["type"].as_str().is_some_and(|v| v.eq_ignore_ascii_case("Microsoft.DocumentDB/databaseAccounts")) {
            accounts.extend(r["id"].as_str().map(|id| (id.to_owned(), API_COSMOS)));
        }
    }
    for (account, api) in accounts {
        let path = lock_path(&account);
        if c.arm.get(&account, api).await?.is_none() || c.arm.get(&path, API_LOCK).await?.is_some() == on {
            continue;
        }
        if on {
            let body = json!({ "properties": { "level": "CanNotDelete", "notes": "Production data. Taken off by rondine when the environment allows deleting its data." } });
            c.arm.put_plain(&path, API_LOCK, &body).await?;
        } else {
            c.arm.delete(&path, API_LOCK).await?;
        }
        changed = true;
    }
    Ok(changed)
}

/// The blob service settings with other CORS rules: a PUT replaces all of them, so what someone
/// else set (soft delete, versioning) is sent back unchanged.
fn with_cors(blob_service: &Value, rules: Value, backup_days: Option<u32>) -> Value {
    let mut properties = blob_service["properties"].as_object().cloned().unwrap_or_default();
    properties.insert("cors".into(), json!({ "corsRules": rules }));
    if let Some(days) = backup_days {
        let keep = if days > 0 { json!({ "enabled": true, "days": days }) } else { json!({ "enabled": false }) };
        properties.insert("deleteRetentionPolicy".into(), keep.clone());
        properties.insert("containerDeleteRetentionPolicy".into(), keep);
    }
    json!({ "properties": properties })
}

fn storage_body(t: &TargetSpec) -> Value {
    json!({
        "location": t.region,
        "kind": "StorageV2",
        "sku": { "name": "Standard_LRS" },
        "tags": tags(t, "storage"),
        "properties": {
            "allowSharedKeyAccess": false,
            "allowBlobPublicAccess": false,
            "minimumTlsVersion": "TLS1_2",
            "supportsHttpsTrafficOnly": true,
            "defaultToOAuthAuthentication": true
        }
    })
}

pub(super) fn cosmos_body(t: &TargetSpec) -> Value {
    let mut body = json!({
        "location": t.region,
        "kind": "GlobalDocumentDB",
        "tags": tags(t, "documents"),
        "properties": {
            "databaseAccountOfferType": "Standard",
            "locations": [{ "locationName": t.region, "failoverPriority": 0, "isZoneRedundant": false }],
            "capabilities": [{ "name": "EnableServerless" }],
            // reads see every acknowledged write, like DynamoDB consistent reads; the REST
            // client keeps no session tokens, so weaker levels could read stale versions
            "consistencyPolicy": { "defaultConsistencyLevel": "Strong" },
            "disableLocalAuth": true,
            "minimalTlsVersion": "Tls12"
        }
    });
    if let Some(days) = t.backup_days.filter(|d| *d > 0) {
        body["properties"]["backupPolicy"] = backup_policy(days);
    }
    body
}

fn container_body(id: &str, pk_path: &str) -> Value {
    json!({ "properties": { "resource": {
        "id": id,
        "partitionKey": { "paths": [pk_path], "kind": "Hash", "version": 2 },
        "defaultTtl": -1
    }}})
}

fn vault_body(t: &TargetSpec, tenant: &str, recover: bool) -> Value {
    let mut props = json!({
        "tenantId": tenant,
        "sku": { "family": "A", "name": "standard" },
        "enableRbacAuthorization": true,
        "enableSoftDelete": true,
        "softDeleteRetentionInDays": 7,
        "publicNetworkAccess": "Enabled"
    });
    if recover {
        props["createMode"] = json!("recover");
    }
    json!({ "location": t.region, "tags": tags(t, "secrets"), "properties": props })
}

fn plan_body(t: &TargetSpec) -> Value {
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

fn site_tags(t: &TargetSpec, code: Option<&str>, registration: Option<&str>) -> Value {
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

fn site_body(t: &TargetSpec, n: &Names, ids: &Ids, settings: &BTreeMap<String, String>, code: Option<&str>, registration: Option<&str>) -> Value {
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

/// The data lock is a tag on the resource group, which a plain `down` leaves behind.
const LOCK_TAG: &str = "rondine:data-lock";

fn is_locked(group: &Value) -> bool {
    group["tags"][LOCK_TAG] == "true"
}

/// The group's tags after `up`: a PUT replaces them all, so what others added is sent back.
fn group_tags(t: &TargetSpec, group: Option<&Value>) -> Value {
    let mut all = group.and_then(|g| g["tags"].as_object()).cloned().unwrap_or_default();
    all.extend(tags(t, "target").as_object().cloned().unwrap_or_default());
    match t.lock_data {
        Some(true) => drop(all.insert(LOCK_TAG.into(), "true".into())),
        Some(false) => drop(all.remove(LOCK_TAG)),
        None => {}
    }
    Value::Object(all)
}

async fn ensure_group(c: &Clients, t: &TargetSpec, ids: &Ids) -> Result<()> {
    let have = c.arm.get(&ids.group(), API_RG).await?;
    if let Some(g) = &have {
        check_owner("resource group", &ids.rg, &tag_map(g), t)?;
    }
    c.arm.put(&ids.group(), API_RG, &json!({ "location": t.region, "tags": group_tags(t, have.as_ref()) })).await?;
    Ok(())
}

/// Whether the data lock is on in the cloud, whatever the deploy crate says now.
pub async fn data_locked(c: &Clients, t: &TargetSpec, _: &ManifestSpec) -> Result<bool> {
    let account = identity(c, t).await?;
    let ids = Ids::new(&account, &Names::new(t));
    Ok(c.arm.get(&ids.group(), API_RG).await?.is_some_and(|g| is_locked(&g)))
}

pub(super) async fn ensure_owned(c: &Clients, t: &TargetSpec, kind: &str, path: &str, api: &str, name: &str) -> Result<Option<Value>> {
    let existing = c.arm.get(path, api).await?;
    if let Some(r) = &existing {
        check_owner(kind, name, &tag_map(r), t)?;
    }
    Ok(existing)
}

async fn ensure_vault(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, tenant: &str) -> Result<()> {
    let path = ids.vault(n);
    let existing = ensure_owned(c, t, "key vault", &path, API_VAULT, &n.key_vault()).await?;
    let recover = existing.is_none()
        && c.arm
            .get(&format!("/subscriptions/{}/providers/Microsoft.KeyVault/locations/{}/deletedVaults/{}", ids.sub, t.region, n.key_vault()), API_VAULT)
            .await?
            .is_some();
    c.arm.put(&path, API_VAULT, &vault_body(t, tenant, recover)).await?;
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
async fn deploy(c: &Clients, scm_host: &str, artifact: &Artifact) -> Result<()> {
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
    let missing = unregistered(c, &account, &providers(t), &inventory).await?;
    if !missing.is_empty() {
        log(format!("registering {} (can take a few minutes)", missing.join(", ")));
        register(c, &account, &missing, Duration::from_secs(10)).await?;
    }

    ensure_group(c, t, &ids).await?;
    log(format!("resource group {}", ids.rg));

    // blobs and queues
    let sa = ids.storage(&n);
    ensure_owned(c, t, "storage account", &sa, API_STORAGE, &n.storage_account()).await?;
    c.arm.put(&sa, API_STORAGE, &storage_body(t)).await?;
    log(format!("storage account {}", n.storage_account()));
    let blob_service = format!("{sa}/blobServices/default");
    let have = c.arm.get(&blob_service, API_STORAGE).await?.unwrap_or(Value::Null);
    if cors_of(&have) != wanted_cors(t) || !keeps_files(&have, t.backup_days) {
        c.arm.put_plain(&blob_service, API_STORAGE, &with_cors(&have, wanted_cors(t), t.backup_days)).await?;
        log("browser access to blobs, and how long deleted files are kept".to_owned());
    }
    for (_, container) in desired_containers(m, &n) {
        c.arm.put(&format!("{sa}/blobServices/default/containers/{container}"), API_STORAGE, &json!({ "properties": { "publicAccess": "None" } })).await?;
        log(format!("blob container {container}"));
    }
    for (_, queue) in desired_queues(m, &n) {
        c.arm.put(&format!("{sa}/queueServices/default/queues/{queue}"), API_STORAGE, &json!({ "properties": {} })).await?;
        log(format!("queue {queue}"));
    }

    if let Some(a) = &t.assets {
        let container = n.blob_container(rondine::assets::BUCKET);
        let (oid, kind) = deployer(c).await?;
        // this account takes no shared keys, so whoever deploys gets access to this one container
        assign_role(c, &ids, &format!("{sa}/blobServices/default/containers/{container}"), roles::STORAGE_BLOB_DATA_CONTRIBUTOR, &oid, kind).await?;
        let account = n.storage_account();
        let bindings = crate::bindings::Bindings { buckets: HashMap::from([(crate::bindings::env_key(rondine::assets::BUCKET), container)]), ..Default::default() };
        let auth = crate::storage::StorageAuth::Token(c.credential.clone());
        let storage = crate::storage::Storage::new(c.http.clone(), &account, &format!("https://{account}.blob.core.windows.net"), &format!("https://{account}.queue.core.windows.net"), auth);
        let store = crate::blobs::AzureBlobStore::new(Arc::new(storage), Arc::new(bindings));
        // a new role takes up to a few minutes to work
        let mut attempt = 0;
        while let Err(e) = rondine::blob::BlobStore::list(&store, rondine::assets::BUCKET, "", None, 1).await {
            attempt += 1;
            if attempt == 60 || !e.to_string().contains("403") {
                return Err(e);
            }
            if attempt == 1 {
                log("waiting for access to the static files (can take a few minutes)".to_owned());
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        let new = a.publish(&store).await?;
        log(format!("static files ({} files, {new} new)", a.index.len()));
    }

    // documents
    let cosmos = ids.cosmos(&n);
    ensure_owned(c, t, "cosmos account", &cosmos, API_COSMOS, &n.cosmos_account()).await?;
    c.arm.put(&cosmos, API_COSMOS, &cosmos_body(t)).await?;
    log(format!("cosmos account {}", n.cosmos_account()));
    let db = n.database(&m.app);
    c.arm.put(&format!("{cosmos}/sqlDatabases/{db}"), API_COSMOS, &json!({ "properties": { "resource": { "id": db } } })).await?;
    for tb in &m.tables {
        let container = n.container(&tb.name);
        c.arm.put(&format!("{cosmos}/sqlDatabases/{db}/containers/{container}"), API_COSMOS, &container_body(&container, crate::docs::PK_PATH)).await?;
        log(format!("table {db}/{container}"));
    }
    c.arm.put(&format!("{cosmos}/sqlDatabases/{db}/containers/{LEASE_CONTAINER}"), API_COSMOS, &container_body(LEASE_CONTAINER, "/id")).await?;

    if let Some(on) = t.lock_data {
        if set_locks(c, &ids, &n, on).await? {
            log(format!("deletion locks {}", if on { "on" } else { "off" }));
        }
    }

    // secrets
    ensure_vault(c, t, &ids, &n, &tenant).await?;
    log(format!("key vault {}", n.key_vault()));
    if let Ok((oid, kind)) = deployer(c).await {
        // so `rondine secret set` works for whoever deploys
        assign_role(c, &ids, &ids.vault(&n), roles::KEY_VAULT_SECRETS_OFFICER, &oid, kind).await?;
    }

    // the keys for the apps it calls
    for a in called.iter().filter(|a| a.access == Access::Key) {
        let key = access::ensure_key(c, a, &n).await?;
        let url = secret_url(&vault_uri(&n), &access::key_secret(&a.name));
        store_secret(c, t, &access::key_secret(&a.name), &url, &key, true).await?;
        log(format!("key to call {}", a.name));
    }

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
    for (scope, role) in function_roles(t, &ids, &n).into_iter().chain(models.iter().cloned()) {
        assign_role(c, &ids, &scope, role, &principal, "ServicePrincipal").await?;
    }
    c.arm.put(&cosmos_assignment_path(&ids, &n, &principal, &db), API_COSMOS, &cosmos_assignment_body(&ids, &n, &principal, &db)).await?;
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
    if !delete_data {
        return Ok(());
    }
    let inventory = c.arm.list(&format!("{}/resources", ids.group()), API_RG).await?;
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
    c.arm.delete(&ids.group(), API_RG).await?;
    log(format!("resource group {} (data deleted; the key vault stays soft-deleted for 7 days and is recovered by the next `up`)", ids.rg));
    Ok(())
}

async fn remove_compute(c: &Clients, t: &TargetSpec, m: &ManifestSpec, account: &str, ids: &Ids, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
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

// ------------------------------------------------------------------ secrets

fn vault_client(c: &Clients) -> KeyVault {
    KeyVault::new(c.http.clone(), c.credential.clone())
}

pub async fn secret_status(c: &Clients, t: &TargetSpec, name: &str) -> Result<SecretStatus> {
    let n = Names::new(t);
    if !t.secret_refs.contains_key(name) {
        let ids = Ids::new(&identity(c, t).await?, &n);
        if c.arm.get(&ids.vault(&n), API_VAULT).await?.is_none() {
            return Ok(SecretStatus::Missing); // never deployed, so there is no address to ask
        }
    }
    let url = secret_url(&vault_uri(&n), &secret_ref(t, &n, name));
    match vault_client(c).describe(&url).await {
        Ok(Some(_)) => Ok(SecretStatus::Set),
        Ok(None) => Ok(SecretStatus::Missing),
        Err(e) => Err(e),
    }
}

/// The value of a secret, for copying an encryption key to another target of the same environment.
pub async fn secret_value(c: &Clients, t: &TargetSpec, name: &str) -> Result<Option<String>> {
    let n = Names::new(t);
    vault_client(c).get(&secret_url(&vault_uri(&n), &secret_ref(t, &n, name))).await
}

/// Stores a secret's value in the target's Key Vault (the vault must exist: run `up` first).
/// Secrets that a target references (`secret_ref`) are managed outside rondine.
pub async fn secret_set(c: &Clients, t: &TargetSpec, name: &str, value: &str) -> Result<String> {
    let account = identity(c, t).await?;
    if let Some(r) = t.secret_refs.get(name) {
        return Err(Error::invalid(format!("target `{}` takes `{name}` from the existing secret `{r}`; set it there", t.target)));
    }
    let n = Names::new(t);
    let ids = Ids::new(&account, &n);
    let vault = c
        .arm
        .get(&ids.vault(&n), API_VAULT)
        .await?
        .ok_or_else(|| Error::invalid(format!("target `{}` has no key vault yet; run `rondine up` first", t.target)))?;
    check_owner("key vault", &n.key_vault(), &tag_map(&vault), t)?;
    let (oid, kind) = deployer(c).await?;
    assign_role(c, &ids, &ids.vault(&n), roles::KEY_VAULT_SECRETS_OFFICER, &oid, kind).await?;
    let url = secret_url(&vault_uri(&n), &n.secret(name));
    store_secret(c, t, name, &url, value, false).await
}

/// Asks the deployed app to do something (see [`rondine::operate`]); the ticket is in the Key Vault.
pub async fn operate(c: &Clients, t: &TargetSpec, op: &rondine::operate::Operation) -> Result<Value> {
    let st = status(c, t).await?;
    let url = st.url.filter(|_| st.deployed).ok_or_else(|| Error::invalid("nothing is deployed here; run `rondine up` first"))?;
    let n = Names::new(t);
    let ids = Ids::new(&st.account, &n);
    let key = crate::util::hex(&crate::util::random_bytes::<32>());
    let (oid, kind) = deployer(c).await?;
    assign_role(c, &ids, &ids.vault(&n), roles::KEY_VAULT_SECRETS_OFFICER, &oid, kind).await?;
    let now = rondine::Timestamp::from_millis(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as i64);
    let ticket = serde_json::to_string(&rondine::operate::Ticket::new(crate::util::sha256_hex(key.as_bytes()), now))?;
    let secret = crate::platform::OPERATE_SECRET;
    store_secret(c, t, secret, &secret_url(&vault_uri(&n), secret), &ticket, false).await?;
    let mut req = c.http.post(format!("{}{}", url.trim_end_matches('/'), rondine::operate::ROUTE)).header(rondine::operate::KEY_HEADER, &key).header("content-type", "application/json").body(serde_json::to_vec(op)?);
    if t.private && t.app_registration.is_none() {
        req = req.header("x-functions-key", access::default_key(c, &ids.site(&n)).await?);
    }
    let failed = |e: reqwest::Error| Error::unavailable(format!("the app: {}", e.without_url()));
    let res = req.timeout(Duration::from_secs(120)).send().await.map_err(failed)?;
    let status = res.status().as_u16();
    rondine::operate::Answer::from_http(status, &res.bytes().await.map_err(failed)?)
}

/// Writes a secret of this target. `only_if_new`: not if it already has this value.
async fn store_secret(c: &Clients, t: &TargetSpec, name: &str, url: &str, value: &str, only_if_new: bool) -> Result<String> {
    let kv = vault_client(c);
    let pairs: Vec<(String, String)> = tags(t, name)
        .as_object()
        .map(|m: &Map<String, Value>| m.iter().map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_owned())).collect())
        .unwrap_or_default();
    // a new role assignment takes up to a few minutes to apply to the data plane
    let mut last = None;
    for _ in 0..24 {
        match kv.describe(url).await {
            Ok(Some(existing)) => {
                let tags: HashMap<String, String> =
                    existing.iter().filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned()))).collect();
                check_owner("secret", &Names::new(t).secret(name), &tags, t)?;
                if only_if_new && kv.get(url).await?.as_deref() == Some(value) {
                    return Ok(url.to_owned());
                }
            }
            Ok(None) => {}
            Err(e) if e.message().contains("access denied") || e.message().contains("HTTP 403") => {
                last = Some(e);
                tokio::time::sleep(Duration::from_secs(10)).await;
                continue;
            }
            Err(e) => return Err(e),
        }
        return kv.set(url, value, &pairs).await;
    }
    Err(last.unwrap_or_else(|| Error::unavailable("Key Vault did not accept the secret")))
}

#[cfg(test)]
mod tests {
    use super::super::spec::{BucketSpec, QueueSpec, SecretSpec, TableSpec, VarSpec};
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(scale(&Compute::default()), json!({ "maximumInstanceCount": 100, "instanceMemoryMB": 2048, "alwaysReady": [] }));
        let c = Compute { memory_mb: Some(4096), max_instances: Some(5), requests_per_instance: Some(8), always_on: Some(2) };
        assert_eq!(scale(&c)["alwaysReady"], json!([{ "name": "http", "instanceCount": 2 }]));
        assert_eq!(scale(&c)["triggers"]["http"]["perInstanceConcurrency"], 8);
    }

    #[test]
    fn the_data_lock_stays_until_it_is_taken_off() {
        let mut t = super::super::spec::tests::target();
        t.lock_data = Some(true);
        let mut group = json!({ "tags": { "cost-center": "42" } });
        group["tags"] = group_tags(&t, Some(&group));
        assert!(is_locked(&group));
        assert_eq!(group["tags"]["cost-center"], "42", "other people's tags are kept");
        // no longer marked as production: still locked
        t.lock_data = None;
        group["tags"] = group_tags(&t, Some(&group));
        assert!(is_locked(&group) && check_unlocked(&t, is_locked(&group)).is_err());
        assert!(matches!(lock_change(t.lock_data, true), Some(Change::Attention(_))));
        // allowed in code, but not deployed yet: still locked
        t.lock_data = Some(false);
        assert!(check_unlocked(&t, is_locked(&group)).is_err());
        group["tags"] = group_tags(&t, Some(&group));
        assert!(!is_locked(&group) && check_unlocked(&t, false).is_ok());
        // never deployed with the lock, but marked as production
        t.lock_data = Some(true);
        assert!(check_unlocked(&t, false).is_err());
    }

    #[test]
    fn browser_access_keeps_the_other_blob_settings() {
        let mut t = super::super::spec::tests::target();
        assert_eq!(cors_of(&Value::Null), wanted_cors(&t), "nothing to do without allowed websites");
        t.allowed_origins = vec!["https://app.acme.com".into()];
        let have = json!({ "properties": { "deleteRetentionPolicy": { "enabled": true, "days": 7 }, "cors": { "corsRules": [] } } });
        let body = with_cors(&have, wanted_cors(&t), None);
        assert_eq!(body["properties"]["deleteRetentionPolicy"]["days"], 7);
        assert_eq!(cors_of(&body), wanted_cors(&t));
        assert_eq!(cors_of(&body)[0]["allowedOrigins"], json!(["https://app.acme.com"]));
    }

    fn spec(env: &str) -> TargetSpec {
        let mut t = super::super::spec::tests::target();
        t.env = env.into();
        t
    }

    fn manifest() -> ManifestSpec {
        ManifestSpec {
            calls: vec![],
            models: vec![],
            app: "orders".into(),
            tables: vec![TableSpec { name: "orders".into(), indexes: vec![] }],
            buckets: vec![BucketSpec { name: "invoices".into() }],
            queues: vec![QueueSpec { name: "render-invoice".into(), max_attempts: 5 }],
            change_handlers: vec![],
            message_handlers: vec![],
            schedules: vec![],
            vars: vec![VarSpec { name: "SUPPORT_EMAIL".into(), default: None }, VarSpec { name: "FOOTER".into(), default: Some("thanks".into()) }],
            secrets: vec![SecretSpec { name: "WEBHOOK_TOKEN".into() }, SecretSpec { name: "STRIPE_KEY".into() }],
        }
    }

    #[test]
    fn only_our_resources_are_touched() {
        let ours: HashMap<String, String> = tag_map(&json!({ "tags": tags(&spec("prod"), "orders") }));
        assert!(check_owner("table", "x", &ours, &spec("prod")).is_ok());
        let err = check_owner("table", "x", &ours, &spec("test")).unwrap_err();
        assert!(err.message().contains("belongs to app `orders`, env `prod`"), "{err}");
        assert!(check_owner("table", "x", &HashMap::new(), &spec("prod")).unwrap_err().message().contains("not managed by rondine"));
    }

    #[test]
    fn settings_carry_the_bindings_contract() {
        let mut t = spec("prod");
        t.vars.insert("SUPPORT_EMAIL".into(), "help@acme.com".into());
        t.secret_refs.insert("STRIPE_KEY".into(), "https://corp.vault.azure.net/secrets/stripe".into());
        let m = manifest();
        let n = Names::new(&t);
        assert!(!app_settings(&t, &n, &m, &BTreeMap::new(), None).contains_key("APPLICATIONINSIGHTS_AUTHENTICATION_STRING"));
        let s = app_settings(&t, &n, &m, &BTreeMap::new(), Some("InstrumentationKey=x"));
        assert_eq!(s["APPLICATIONINSIGHTS_CONNECTION_STRING"], "InstrumentationKey=x");
        assert_eq!(s["SUPPORT_EMAIL"], "help@acme.com");
        assert_eq!(s["FOOTER"], "thanks");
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
        assert!(providers(&shared).len() == 4 && providers(&t).len() == 6);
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
    fn manifest_checks() {
        let mut m = manifest();
        assert!(check_manifest(&m).is_ok());
        m.vars.push(VarSpec { name: "WEBSITE_X".into(), default: None });
        m.queues.push(QueueSpec { name: "render-invoice-poison".into(), max_attempts: 1 });
        let err = check_manifest(&m).unwrap_err().message().to_owned();
        assert!(err.contains("WEBSITE_X") && err.contains("dead-letter queue of `render-invoice`"), "{err}");
        assert!(host_owned("azure-webjobs-hosts") && !host_owned("invoices"));
    }

    #[test]
    fn reads_the_object_id_from_a_token() {
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"oid":"abc","idtyp":"app"}"#);
        assert_eq!(token_object_id(&format!("h.{payload}.s")).as_deref(), Some("abc"));
        assert_eq!(token_object_id("garbage"), None);
    }

    /// A fake Resource Manager: a provider is `Registered` on the second look after `register`.
    async fn fake_arm(registered: &[&str]) -> (Clients, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let registered: Vec<String> = registered.iter().map(|s| s.to_string()).collect();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let calls = log.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                let line = head.lines().next().unwrap_or_default().split('?').next().unwrap_or_default().to_owned();
                let provider = line.split("/providers/").nth(1).unwrap_or_default().trim_end_matches("/register").to_owned();
                let state = {
                    let mut calls = calls.lock().unwrap();
                    calls.push(line.clone());
                    let post = calls.iter().position(|c| *c == format!("POST /subscriptions/s/providers/{provider}/register"));
                    let looks = post.map_or(0, |p| calls[p..].iter().filter(|c| **c == format!("GET /subscriptions/s/providers/{provider}")).count());
                    if registered.contains(&provider) || looks >= 2 { "Registered" } else { "NotRegistered" }
                };
                let body = json!({ "namespace": provider, "registrationState": state }).to_string();
                // like the real one, refuses a POST that does not state its length
                let refused = line.starts_with("POST") && !head.to_ascii_lowercase().contains("content-length:");
                let status = if refused { "411 Length Required" } else { "200 OK" };
                let res = format!("HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = socket.write_all(res.as_bytes()).await;
            }
        });
        let mut c = Clients::new(reqwest::Client::new(), Arc::new(crate::auth::StaticToken("t".into())));
        c.arm = c.arm.with_endpoint(&endpoint);
        (c, log)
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

    #[tokio::test]
    async fn a_new_subscription_gets_the_services_registered() {
        let (c, calls) = fake_arm(&["Microsoft.Storage"]).await;
        // a vault exists already, so Key Vault is not even asked about
        let inventory = [json!({ "type": "microsoft.keyvault/vaults", "name": "v" })];
        let missing = unregistered(&c, "s", &PROVIDERS, &inventory).await.unwrap();
        assert_eq!(missing, ["Microsoft.DocumentDB", "Microsoft.Web", "Microsoft.OperationalInsights", "Microsoft.Insights"]);
        assert!(!calls.lock().unwrap().iter().any(|l| l.contains("KeyVault") || l.starts_with("POST")), "asking changes nothing");

        register(&c, "s", &missing, Duration::from_millis(1)).await.unwrap();
        let calls = calls.lock().unwrap();
        let posts: BTreeSet<&str> = calls.iter().filter(|l| l.starts_with("POST")).map(String::as_str).collect();
        assert_eq!(posts.len(), 4, "{posts:?}");
        for p in &missing {
            let get = format!("GET /subscriptions/s/providers/{p}");
            assert_eq!(calls.iter().filter(|l| **l == get).count(), 3, "one check, then waits until registered");
        }
    }
}

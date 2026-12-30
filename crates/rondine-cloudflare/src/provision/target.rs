//! The reconciler for one Cloudflare target: read what exists, compare with what the app
//! needs, and apply idempotent steps. Deterministic names (and the script's deployment
//! marker) are the only state.

use super::api::{Api, Part};
use super::build::Bundle;
use super::script::{
    check_owner, config_bindings, config_hash, consumers, crons, delete_migration, marker, metadata, migrations_for, queue_names,
    workers_dev_url, ConsumerSpec, Deployment, ScriptBinding, DEPLOYMENT_VAR, EMPTY_SCRIPT, MIGRATION_TAG, PARKED_SCRIPT,
};
use super::spec::{ManifestSpec, Names, TargetSpec};
use crate::bindings::{DOCS_BINDING, PARTITION_CLASS, SIGNING_KEY_BINDING};
use crate::wire::INDEX_SCHEMA;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// API access for one target.
#[derive(Debug, Clone)]
pub struct Clients {
    pub api: Api,
}

impl Clients {
    pub fn new(api: Api) -> Self {
        Clients { api }
    }

    /// With the token from `CLOUDFLARE_API_TOKEN`, or else the user's login to `cf` or Wrangler.
    pub fn developer(tools: &super::build::Tools, target: &TargetSpec) -> Result<Self> {
        Ok(Clients { api: Api::developer(tools, target)? })
    }

    /// With the token from `CLOUDFLARE_API_TOKEN`.
    pub fn from_env() -> Result<Self> {
        Ok(Clients { api: Api::from_env()? })
    }
}

/// The script package: see [`super::build`].
pub type Artifact = Bundle;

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
    /// The script exists and runs the app (not parked by `down`).
    pub deployed: bool,
    pub code: Option<String>,
    pub last_modified: Option<String>,
    pub url: Option<String>,
}

/// Whether a secret has a value; never reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

// ------------------------------------------------------------------ reading

/// Checks that the token, or the login, reaches the target's declared account. There is no other
/// check that works for both: Cloudflare's `tokens/verify` only knows API tokens.
pub(super) async fn identity(c: &Clients, t: &TargetSpec) -> Result<String> {
    let account = t.account()?.to_owned();
    match c.api.get(&format!("/accounts/{account}")).await {
        Ok(Some(_)) => Ok(account),
        Err(e) if e.kind() == rondine::ErrorKind::Unavailable => Err(e),
        other => {
            let why = other.err().map(|e| format!(": {}", e.message())).unwrap_or_default();
            Err(Error::invalid(format!(
                "this Cloudflare sign-in cannot access account {account}, which target `{}` deploys to; refusing to continue{why}",
                t.target
            )))
        }
    }
}

async fn find_d1(c: &Clients, account: &str, name: &str) -> Result<Option<String>> {
    let dbs = c.api.list(&format!("/accounts/{account}/d1/database?name={name}")).await?;
    Ok(dbs.into_iter().find(|d| d["name"] == name).and_then(|d| d["uuid"].as_str().map(str::to_owned)))
}

async fn bucket_exists(c: &Clients, account: &str, name: &str) -> Result<bool> {
    Ok(c.api.get(&format!("/accounts/{account}/r2/buckets/{name}")).await?.is_some())
}

/// Queue name → queue object (with `queue_id` and `consumers`).
pub(super) async fn queues(c: &Clients, account: &str) -> Result<BTreeMap<String, Value>> {
    Ok(c.api
        .list(&format!("/accounts/{account}/queues"))
        .await?
        .into_iter()
        .filter_map(|q| Some((q["queue_name"].as_str()?.to_owned(), q)))
        .collect())
}

pub(super) fn queue_id(q: &Value) -> Result<&str> {
    q["queue_id"].as_str().ok_or_else(|| Error::internal("queue without queue_id"))
}

/// The consumers of `script` on a queue.
fn script_consumers<'a>(q: &'a Value, script: &str) -> Vec<&'a Value> {
    q["consumers"]
        .as_array()
        .map(|cs| cs.iter().filter(|c| c["script"] == script || c["service"] == script || c["script_name"] == script).collect())
        .unwrap_or_default()
}

fn consumer_matches(have: &Value, want: &ConsumerSpec) -> bool {
    have["settings"]["max_retries"].as_u64() == Some(u64::from(want.max_retries))
        && have["settings"]["batch_size"].as_u64() == Some(u64::from(super::script::CONSUMER_BATCH_SIZE))
        && have["dead_letter_queue"].as_str().filter(|s| !s.is_empty()) == want.dead_letter_queue.as_deref()
}

/// What the account says about the script.
#[derive(Debug, Clone, Default)]
pub(super) struct ScriptState {
    migration_tag: Option<String>,
    modified_on: Option<String>,
    pub(super) deployment: Option<String>,
    bindings: Vec<Value>,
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

pub(super) async fn secrets(c: &Clients, account: &str, script: &str) -> Result<BTreeSet<String>> {
    let v = c.api.get(&format!("/accounts/{account}/workers/scripts/{script}/secrets")).await?.unwrap_or(Value::Null);
    Ok(v.as_array().map(|a| a.iter().filter_map(|s| s["name"].as_str().map(str::to_owned)).collect()).unwrap_or_default())
}

async fn schedules(c: &Clients, account: &str, script: &str) -> Result<Vec<String>> {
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

async fn workers_dev_enabled(c: &Clients, account: &str, script: &str) -> Result<bool> {
    Ok(c.api.get(&format!("/accounts/{account}/workers/scripts/{script}/subdomain")).await?.is_some_and(|v| v["enabled"] == true))
}

/// The public URL presigned blob URLs use.
pub(super) fn public_url(t: &TargetSpec, script: &str, subdomain: Option<&str>) -> Option<String> {
    t.public_url.clone().or_else(|| subdomain.map(|s| workers_dev_url(script, s)))
}

fn check_refs(t: &TargetSpec) -> Result<()> {
    if let Some(name) = t.secret_refs.keys().next() {
        return Err(Error::invalid(format!(
            "target `{}` references an existing secret for `{name}`; Cloudflare targets keep secrets on the Worker, set it with `rondine secret set`",
            t.target
        )));
    }
    Ok(())
}

/// The bindings the account reports, in the shape rondine uploads (to compare).
fn reported_config(bindings: &[Value]) -> Vec<ScriptBinding> {
    bindings
        .iter()
        .filter(|b| b["name"] != DEPLOYMENT_VAR)
        .filter_map(|b| serde_json::from_value::<ScriptBinding>(b.clone()).ok())
        .collect()
}

// ------------------------------------------------------------------- plan

/// Read-only: what `apply` would change. `artifact_hash` is the bundle about to be deployed.
pub async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact_hash: Option<&str>) -> Result<Plan> {
    check_refs(t)?;
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let script_name = n.script();
    let mut steps = Vec::new();

    let db = if m.has_indexes() {
        let name = n.index_db();
        let id = find_d1(c, &account, &name).await?;
        steps.push(step("d1", "secondary indexes", &name, if id.is_some() { Change::Keep } else { Change::Create }));
        id
    } else {
        None
    };
    for b in &m.buckets {
        let physical = n.bucket(&b.name);
        let change = if bucket_exists(c, &account, &physical).await? { Change::Keep } else { Change::Create };
        steps.push(step("bucket", &b.name, &physical, change));
        if t.backup_days.is_some_and(|d| d > 0) && b.name != rondine::assets::BUCKET {
            steps.push(step("backups", &b.name, &physical, Change::Attention("Cloudflare keeps no backups of files; tables are covered".into())));
        }
    }
    let have_queues = queues(c, &account).await?;
    for q in queue_names(t, m) {
        steps.push(step("queue", &q, &q, if have_queues.contains_key(&q) { Change::Keep } else { Change::Create }));
    }

    let subdomain = account_subdomain(c, &account).await?;
    let url = public_url(t, &script_name, subdomain.as_deref());
    let state = script(c, &account, &script_name).await?;
    for (app, at) in t.deployed_callees(&m.calls) {
        let name = Names::new(&at).script();
        let found = script(c, &account, &name).await?.is_some();
        steps.push(step("call", &app, &name, if found { Change::Keep } else { Change::Attention("not deployed; deploy that app first".into()) }));
    }
    let locked = state.as_ref().and_then(|s| s.deployment.as_deref()).and_then(Deployment::parse).is_some_and(|d| d.locked);
    if let Some(change) = lock_change(t.lock_data, locked) {
        steps.push(step("lock", "data", &script_name, change));
    }
    match &state {
        None => steps.push(step("worker", "app", &script_name, Change::Create)),
        Some(s) => {
            let deployed = check_owner(t, &script_name, s.deployment.as_deref())?;
            migrations_for(s.migration_tag.as_deref())?;
            // the D1 id is only known once it exists; compare with a placeholder otherwise
            let want = config_bindings(t, m, Some(db.as_deref().unwrap_or("<new>")), url.clone())?;
            let change = if deployed.code == "parked" {
                Change::Update("start the app again".into())
            } else if artifact_hash.is_some_and(|h| h != deployed.code) {
                Change::Update("new code".into())
            } else if deployed.config != config_hash(&want) || reported_config(&s.bindings).len() != want.len() {
                Change::Update("configuration".into())
            } else {
                Change::Keep
            };
            steps.push(step("worker", "app", &script_name, change));
        }
    }

    // secrets: values are never read, only whether they exist
    let have_secrets = if state.is_some() { secrets(c, &account, &script_name).await? } else { BTreeSet::new() };
    steps.push(step(
        "secret",
        "presigning key",
        SIGNING_KEY_BINDING,
        if have_secrets.contains(SIGNING_KEY_BINDING) { Change::Keep } else { Change::Create },
    ));
    for sec in &m.secrets {
        let change = if have_secrets.contains(&sec.name) {
            Change::Keep
        } else {
            Change::Attention(format!("no value yet: rondine secret set {} {}", t.env, sec.name))
        };
        steps.push(step("secret", &sec.name, &format!("{script_name}/{}", sec.name), change));
    }

    let wanted = consumers(t, m);
    for cs in &wanted {
        let change = match have_queues.get(&cs.queue).map(|q| script_consumers(q, &script_name)) {
            Some(have) if have.iter().any(|h| consumer_matches(h, cs)) => Change::Keep,
            Some(have) if !have.is_empty() => Change::Update("consumer settings".into()),
            _ => Change::Create,
        };
        steps.push(step("consumer", &cs.queue, &script_name, change));
    }
    for q in queue_names(t, m) {
        if !wanted.iter().any(|w| w.queue == q) && have_queues.get(&q).is_some_and(|v| !script_consumers(v, &script_name).is_empty()) {
            steps.push(step("consumer", "no longer consumed", &q, Change::Delete));
        }
    }

    let want_crons = crons(t, m)?;
    let have_crons = if state.is_some() { schedules(c, &account, &script_name).await? } else { Vec::new() };
    for cron in &want_crons {
        steps.push(step("cron", cron, &script_name, if have_crons.contains(cron) { Change::Keep } else { Change::Create }));
    }
    for cron in have_crons.iter().filter(|h| !want_crons.contains(h)) {
        steps.push(step("cron", "no longer declared", cron, Change::Delete));
    }

    match &subdomain {
        None => steps.push(step(
            "route",
            "workers.dev",
            &script_name,
            Change::Attention("the account has no workers.dev subdomain; register one in the dashboard or set a custom domain".into()),
        )),
        Some(sub) => {
            let enabled = state.is_some() && workers_dev_enabled(c, &account, &script_name).await?;
            steps.push(step("route", "workers.dev", &workers_dev_url(&script_name, sub), if enabled { Change::Keep } else { Change::Create }));
        }
    }
    Ok(Plan { account, steps })
}

// ------------------------------------------------------------------ apply

pub(super) fn random_hex(bytes: usize) -> String {
    let mut b = vec![0u8; bytes];
    getrandom::getrandom(&mut b).expect("OS randomness");
    b.iter().map(|x| format!("{x:02x}")).collect()
}

async fn ensure_d1(c: &Clients, account: &str, name: &str, log: &(dyn Fn(String) + Sync)) -> Result<String> {
    let id = match find_d1(c, account, name).await? {
        Some(id) => id,
        None => {
            let created = c.api.post(&format!("/accounts/{account}/d1/database"), &json!({ "name": name })).await?;
            log(format!("d1 {name}"));
            created["uuid"].as_str().ok_or_else(|| Error::internal("D1 create returned no uuid"))?.to_owned()
        }
    };
    for sql in INDEX_SCHEMA {
        c.api.post(&format!("/accounts/{account}/d1/database/{id}/query"), &json!({ "sql": sql })).await?;
    }
    Ok(id)
}

async fn upload(c: &Clients, account: &str, script: &str, meta: &Value, parts: &[Part]) -> Result<()> {
    c.api.put_multipart(&format!("/accounts/{account}/workers/scripts/{script}"), meta, parts).await.map(|_| ())
}

async fn delete_consumers(c: &Clients, account: &str, script: &str, queues_: &BTreeMap<String, Value>, names: &[String], log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for name in names {
        let Some(q) = queues_.get(name) else { continue };
        let qid = queue_id(q)?;
        for cons in script_consumers(q, script) {
            if let Some(cid) = cons["consumer_id"].as_str() {
                c.api.delete(&format!("/accounts/{account}/queues/{qid}/consumers/{cid}")).await?;
                log(format!("consumer of {name}"));
            }
        }
    }
    Ok(())
}

/// Creates or updates everything the app needs, then deploys `artifact`. Idempotent.
pub async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact: &Artifact, log: &(dyn Fn(String) + Sync)) -> Result<Outputs> {
    check_refs(t)?;
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let script_name = n.script();

    // ownership first, before creating anything
    let state = script(c, &account, &script_name).await?;
    let was_locked = match &state {
        Some(s) => check_owner(t, &script_name, s.deployment.as_deref())?.locked,
        None => false,
    };
    for (app, at) in t.deployed_callees(&m.calls) {
        if script(c, &account, &Names::new(&at).script()).await?.is_none() {
            return Err(Error::invalid(format!("this app calls `{app}`, which is not deployed in env `{}`, target `{}`; deploy it first", at.env, at.target)));
        }
    }
    let migrations = migrations_for(state.as_ref().and_then(|s| s.migration_tag.as_deref()))?;

    let db = if m.has_indexes() { Some(ensure_d1(c, &account, &n.index_db(), log).await?) } else { None };
    for b in &m.buckets {
        let physical = n.bucket(&b.name);
        if !bucket_exists(c, &account, &physical).await? {
            c.api.post(&format!("/accounts/{account}/r2/buckets"), &json!({ "name": physical })).await?;
            log(format!("bucket {physical}"));
        }
    }
    if let Some(a) = &t.assets {
        let store = super::api::R2Rest { api: &c.api, account: &account, bucket: n.bucket(rondine::assets::BUCKET) };
        let new = a.publish(&store).await?;
        log(format!("static files ({} files, {new} new)", a.index.len()));
    }
    let mut have_queues = queues(c, &account).await?;
    for q in queue_names(t, m) {
        if !have_queues.contains_key(&q) {
            c.api.post(&format!("/accounts/{account}/queues"), &json!({ "queue_name": q })).await?;
            log(format!("queue {q}"));
        }
    }

    let subdomain = account_subdomain(c, &account).await?;
    let url = public_url(t, &script_name, subdomain.as_deref());
    let mut bindings = config_bindings(t, m, db.as_deref(), url.clone())?;
    let config = config_hash(&bindings);
    bindings.push(marker(t, &artifact.hash, &config, t.lock_data.unwrap_or(was_locked)));
    upload(c, &account, &script_name, &metadata(&artifact.main_module, &bindings, migrations), &artifact.modules).await?;
    log(format!("worker {script_name} (code {})", artifact.hash));

    if !secrets(c, &account, &script_name).await?.contains(SIGNING_KEY_BINDING) {
        c.api
            .put(
                &format!("/accounts/{account}/workers/scripts/{script_name}/secrets"),
                &json!({ "name": SIGNING_KEY_BINDING, "text": random_hex(32), "type": "secret_text" }),
            )
            .await?;
        log("secret presigning key".into());
    }

    have_queues = queues(c, &account).await?;
    let wanted = consumers(t, m);
    for cs in &wanted {
        let q = have_queues.get(&cs.queue).ok_or_else(|| Error::unavailable(format!("queue {} is not visible yet; run again", cs.queue)))?;
        let qid = queue_id(q)?;
        let have = script_consumers(q, &script_name);
        if have.iter().any(|h| consumer_matches(h, cs)) {
            continue;
        }
        match have.first().and_then(|h| h["consumer_id"].as_str()) {
            Some(cid) => {
                c.api.put(&format!("/accounts/{account}/queues/{qid}/consumers/{cid}"), &cs.api_body(&script_name)).await?;
            }
            None => {
                c.api.post(&format!("/accounts/{account}/queues/{qid}/consumers"), &cs.api_body(&script_name)).await?;
            }
        }
        log(format!("consumer of {}", cs.queue));
    }
    let unconsumed: Vec<String> = queue_names(t, m).into_iter().filter(|q| !wanted.iter().any(|w| &w.queue == q)).collect();
    delete_consumers(c, &account, &script_name, &have_queues, &unconsumed, log).await?;

    let body: Vec<Value> = crons(t, m)?.into_iter().map(|cron| json!({ "cron": cron })).collect();
    c.api.put(&format!("/accounts/{account}/workers/scripts/{script_name}/schedules"), &Value::Array(body)).await?;

    match &subdomain {
        Some(_) => {
            c.api.post(&format!("/accounts/{account}/workers/scripts/{script_name}/subdomain"), &json!({ "enabled": true })).await?;
        }
        None => log("attention: the account has no workers.dev subdomain; the Worker has no public URL yet".into()),
    }
    Ok(Outputs { url })
}

// ------------------------------------------------------------------ status

pub async fn status(c: &Clients, t: &TargetSpec) -> Result<Status> {
    let account = identity(c, t).await?;
    let script_name = Names::new(t).script();
    let Some(s) = script(c, &account, &script_name).await? else {
        return Ok(Status { account, ..Default::default() });
    };
    let d = check_owner(t, &script_name, s.deployment.as_deref())?;
    let url = match account_subdomain(c, &account).await? {
        Some(sub) if workers_dev_enabled(c, &account, &script_name).await? => public_url(t, &script_name, Some(&sub)),
        _ => t.public_url.clone(),
    };
    Ok(Status { account, deployed: d.code != "parked", code: Some(d.code), last_modified: s.modified_on, url })
}

/// Asks the deployed app to do something (see [`rondine::operate`]); the ticket is in the app's D1 database.
pub async fn operate(c: &Clients, t: &TargetSpec, op: &rondine::operate::Operation) -> Result<Value> {
    use sha2::Digest;
    let st = status(c, t).await?;
    if !st.deployed {
        return Err(Error::invalid("nothing is deployed here; run `rondine up` first"));
    }
    let url = st.url.ok_or_else(|| Error::invalid("the Worker has no address; turn on workers.dev for the account"))?;
    let db = find_d1(c, &st.account, &Names::new(t).index_db()).await?.ok_or_else(|| Error::invalid("the app has no database with indexes"))?;
    let key = random_hex(32);
    let hash: String = sha2::Sha256::digest(key.as_bytes()).iter().map(|b| format!("{b:02x}")).collect();
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as i64;
    let ticket = rondine::operate::Ticket::new(hash, rondine::Timestamp::from_millis(now));
    let path = format!("/accounts/{}/d1/database/{db}/query", st.account);
    let query = |sql: &str, params: Value| {
        let body = json!({ "sql": sql, "params": params });
        let path = &path;
        async move { c.api.post(path, &body).await }
    };
    query(crate::wire::OPERATE_SCHEMA, json!([])).await?;
    query("INSERT INTO rn_operate (hash, until) VALUES (?1, ?2)", json!([ticket.hash, ticket.until])).await?;
    let url = format!("{}{}", url.trim_end_matches('/'), rondine::operate::ROUTE);
    let asked = c.api.ask_worker(&url, (rondine::operate::KEY_HEADER, &key), op).await;
    // it expires anyway
    let _ = query("DELETE FROM rn_operate WHERE hash = ?1 OR until < ?2", json!([ticket.hash, now])).await;
    let (status, text) = asked?;
    rondine::operate::Answer::from_http(status, text.as_bytes())
}

// ----------------------------------------------------------------- secrets

pub async fn secret_status(c: &Clients, t: &TargetSpec, name: &str) -> Result<SecretStatus> {
    let account = identity(c, t).await?;
    let script_name = Names::new(t).script();
    if script(c, &account, &script_name).await?.is_none() {
        return Ok(SecretStatus::Missing);
    }
    Ok(if secrets(c, &account, &script_name).await?.contains(name) { SecretStatus::Set } else { SecretStatus::Missing })
}

/// Stores a secret on the target's Worker. Workers secrets belong to a script, so the
/// target must be deployed first (`rondine up`); the value survives later deploys.
pub async fn secret_set(c: &Clients, t: &TargetSpec, name: &str, value: &str) -> Result<String> {
    check_refs(t)?;
    let account = identity(c, t).await?;
    if name.starts_with("RONDINE_") && !rondine::encrypted::is_key_name(name) {
        return Err(Error::invalid(format!("`{name}` is reserved for rondine")));
    }
    let script_name = Names::new(t).script();
    let state = script(c, &account, &script_name)
        .await?
        .ok_or_else(|| Error::invalid(format!("Worker `{script_name}` does not exist yet; run `rondine up {}` first", t.env)))?;
    check_owner(t, &script_name, state.deployment.as_deref())?;
    c.api
        .put(
            &format!("/accounts/{account}/workers/scripts/{script_name}/secrets"),
            &json!({ "name": name, "text": value, "type": "secret_text" }),
        )
        .await?;
    Ok(format!("{script_name}/{name}"))
}

// -------------------------------------------------------------------- down

async fn empty_bucket(c: &Clients, account: &str, bucket: &str) -> Result<()> {
    loop {
        let objects = c.api.get(&format!("/accounts/{account}/r2/buckets/{bucket}/objects?per_page=1000")).await?.unwrap_or(Value::Null);
        let keys: Vec<String> =
            objects.as_array().map(|a| a.iter().filter_map(|o| o["key"].as_str().map(str::to_owned)).collect()).unwrap_or_default();
        if keys.is_empty() {
            return Ok(());
        }
        for k in keys {
            let key = crate::presign::encode_path(&k).replace('/', "%2F");
            c.api.delete(&format!("/accounts/{account}/r2/buckets/{bucket}/objects/{key}")).await?;
        }
    }
}

/// Whether the data lock is on in the cloud, whatever the deploy crate says now.
pub async fn data_locked(c: &Clients, t: &TargetSpec, _: &ManifestSpec) -> Result<bool> {
    let account = identity(c, t).await?;
    let state = script(c, &account, &Names::new(t).script()).await?;
    Ok(state.and_then(|s| s.deployment).as_deref().and_then(Deployment::parse).is_some_and(|d| d.locked))
}

/// Stops the app. Without `delete_data` the Worker is replaced by a parked script that keeps
/// the partition class (so every document stays), its queue consumers, cron triggers and
/// workers.dev route are removed, and D1, R2 and the queues are kept. With `delete_data`,
/// the partition class is deleted by a migration (which deletes all documents), then the
/// Worker, the D1 database, the buckets (emptied first) and the queues. Idempotent; only
/// touches resources with this target's names, and a Worker only if its marker names this
/// app, env and target.
pub async fn down(c: &Clients, t: &TargetSpec, m: &ManifestSpec, delete_data: bool, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let script_name = n.script();
    let all_queues = queue_names(t, m);
    let have_queues = queues(c, &account).await?;
    if delete_data {
        check_unlocked(t, false)?;
    }

    if let Some(s) = script(c, &account, &script_name).await? {
        let deployed = check_owner(t, &script_name, s.deployment.as_deref())?;
        if delete_data {
            check_unlocked(t, deployed.locked)?;
        }
        delete_consumers(c, &account, &script_name, &have_queues, &all_queues, log).await?;
        c.api.put(&format!("/accounts/{account}/workers/scripts/{script_name}/schedules"), &json!([])).await?;
        if delete_data {
            if s.migration_tag.as_deref() == Some(MIGRATION_TAG) {
                let parts = [Part { name: "index.js".into(), content_type: "application/javascript+module".into(), bytes: EMPTY_SCRIPT.into() }];
                let bindings = vec![marker(t, "deleted", "", false)];
                upload(c, &account, &script_name, &metadata("index.js", &bindings, Some(delete_migration())), &parts).await?;
                log(format!("documents of {script_name} (data deleted)"));
            }
            c.api.delete(&format!("/accounts/{account}/workers/scripts/{script_name}?force=true")).await?;
            log(format!("worker {script_name}"));
        } else {
            let _ = c.api.post(&format!("/accounts/{account}/workers/scripts/{script_name}/subdomain"), &json!({ "enabled": false })).await;
            let parts = [Part { name: "index.js".into(), content_type: "application/javascript+module".into(), bytes: PARKED_SCRIPT.into() }];
            let bindings = vec![
                ScriptBinding::DurableObjectNamespace { name: DOCS_BINDING.into(), class_name: PARTITION_CLASS.into() },
                marker(t, "parked", "", deployed.locked),
            ];
            let migrations = migrations_for(s.migration_tag.as_deref())?;
            upload(c, &account, &script_name, &metadata("index.js", &bindings, migrations), &parts).await?;
            log(format!("worker {script_name} (stopped; documents kept)"));
        }
    }
    if !delete_data {
        return Ok(());
    }
    if let Some(id) = find_d1(c, &account, &n.index_db()).await? {
        c.api.delete(&format!("/accounts/{account}/d1/database/{id}")).await?;
        log(format!("d1 {} (data deleted)", n.index_db()));
    }
    for b in &m.buckets {
        let physical = n.bucket(&b.name);
        if bucket_exists(c, &account, &physical).await? {
            empty_bucket(c, &account, &physical).await?;
            c.api.delete(&format!("/accounts/{account}/r2/buckets/{physical}")).await?;
            log(format!("bucket {physical} (data deleted)"));
        }
    }
    for q in &all_queues {
        if let Some(v) = have_queues.get(q) {
            c.api.delete(&format!("/accounts/{account}/queues/{}", queue_id(v)?)).await?;
            log(format!("queue {q} (messages deleted)"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::script::sample_manifest;
    use super::super::spec::sample_target;
    use super::*;

    #[test]
    fn consumers_compare() {
        let t = sample_target();
        let want = &consumers(&t, &sample_manifest())[0];
        let have = json!({
            "consumer_id": "c1",
            "script": "orders-prod-edge",
            "settings": { "batch_size": 10, "max_retries": 4, "max_wait_time_ms": 1000 },
            "dead_letter_queue": "orders-prod-edge-render-invoice-dlq"
        });
        assert!(consumer_matches(&have, want));
        let mut other = have.clone();
        other["settings"]["max_retries"] = json!(2);
        assert!(!consumer_matches(&other, want));
        let q = json!({ "queue_id": "q1", "consumers": [have, { "script": "someone-else" }] });
        assert_eq!(script_consumers(&q, "orders-prod-edge").len(), 1);
    }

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

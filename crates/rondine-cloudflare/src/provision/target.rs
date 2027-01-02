//! The reconciler for one Cloudflare target: read what exists, compare with what the app
//! needs, and apply idempotent steps. Deterministic names (and the script's deployment
//! marker) are the only state.

use super::api::{Api, Part};
use super::jobs;
use super::mail;
use super::buckets::{delete_buckets, ensure_buckets, plan_buckets};
use super::build::Bundle;
use super::domain::{attach, detach, plan_domain, zone_for};
use super::function::{account_subdomain, public_url, reported_config, schedules, script, upload, workers_dev_enabled};
use super::queues::{delete_consumers, ensure_consumers, plan_consumers, queue_id, queues};
use super::script::{
    check_owner, config_bindings, config_hash, crons, delete_migration, had_jobs, marker, marker_with_mail, metadata, migrations_for, queue_names,
    workers_dev_url, Deployment, ScriptBinding, EMPTY_SCRIPT, PARKED_SCRIPT,
};
use super::secrets::{check_refs, ensure_signing_key, plan_secrets, random_hex, secrets};
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::uploads::{apply_uploads, plan_uploads};
use super::tables::{delete_d1, ensure_d1, find_d1, plan_d1};
use crate::bindings::{DOCS_BINDING, PARTITION_CLASS};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeSet;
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
    /// The DNS record of the Custom Domain, which Cloudflare makes.
    pub records: Vec<rondine::front::Record>,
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

pub(super) fn step(kind: &'static str, logical: &str, physical: &str, change: Change) -> Step {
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

// ------------------------------------------------------------------- plan

fn deployed_code(state: &Option<super::function::ScriptState>) -> Option<String> {
    state.as_ref()?.deployment.as_deref().and_then(Deployment::parse).map(|d| d.code)
}

/// Read-only: what `apply` would change. `artifact_hash` is the bundle about to be deployed.
pub async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact_hash: Option<&str>) -> Result<Plan> {
    check_refs(t)?;
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let script_name = n.script();
    let mut steps = Vec::new();

    let db = plan_d1(c, &account, &n, m, &mut steps).await?;
    plan_buckets(c, t, &account, &n, m, &mut steps).await?;
    let have_queues = queues(c, &account).await?;
    for q in queue_names(t, m) {
        steps.push(step("queue", &q, &q, if have_queues.contains_key(&q) { Change::Keep } else { Change::Create }));
    }

    plan_uploads(c, &account, &n, m, &have_queues, &mut steps).await?;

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
            migrations_for(s.migration_tag.as_deref(), !m.jobs.is_empty(), !m.pieces.is_empty())?;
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

    let new_code = deployed_code(&state).zip(artifact_hash).is_some_and(|(have, want)| have != want);
    jobs::plan(c, &account, &n, m, state.as_ref().and_then(|s| s.migration_tag.as_deref()), new_code, &mut steps).await?;

    // secrets: values are never read, only whether they exist
    let have_secrets = if state.is_some() { secrets(c, &account, &script_name).await? } else { BTreeSet::new() };
    plan_secrets(t, m, &script_name, &have_secrets, &mut steps);

    plan_consumers(t, m, &script_name, &have_queues, &mut steps);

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
    let old = state.as_ref().and_then(|s| s.deployment.as_deref()).and_then(Deployment::parse);
    let (old, old_mail) = old.map(|d| (d.domain, d.mail)).unwrap_or_default();
    let records = plan_domain(c, &account, &script_name, t.domain.as_deref(), old.as_deref(), &mut steps).await?;
    steps.extend(mail::plan_rules(c, Some(&account), &script_name, &m.receives(&t.vars), &old_mail).await?);
    Ok(Plan { account, steps, records })
}

// ------------------------------------------------------------------ apply

/// Creates or updates everything the app needs, then deploys `artifact`. Idempotent.
pub async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact: &Artifact, log: &(dyn Fn(String) + Sync)) -> Result<Outputs> {
    check_refs(t)?;
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let script_name = n.script();

    // ownership first, before creating anything
    let state = script(c, &account, &script_name).await?;
    let before = match &state {
        Some(s) => Some(check_owner(t, &script_name, s.deployment.as_deref())?),
        None => None,
    };
    let was_locked = before.as_ref().is_some_and(|d| d.locked);
    for (app, at) in t.deployed_callees(&m.calls) {
        if script(c, &account, &Names::new(&at).script()).await?.is_none() {
            return Err(Error::invalid(format!("this app calls `{app}`, which is not deployed in env `{}`, target `{}`; deploy it first", at.env, at.target)));
        }
    }
    let zone = match &t.domain {
        Some(d) => Some(zone_for(c, Some(&account), d).await?),
        None => None,
    };
    let receives = m.receives(&t.vars);
    mail::check_rules(c, Some(&account), &script_name, &receives).await?;
    let old_mail = before.as_ref().map(|d| d.mail.clone()).unwrap_or_default();
    let old_mail = mail::stale(c, Some(&account), &script_name, &receives, &old_mail).await?;
    let tag = state.as_ref().and_then(|s| s.migration_tag.as_deref());
    let has_jobs = !m.jobs.is_empty();
    let migrations = migrations_for(tag, has_jobs, !m.pieces.is_empty())?;
    // before anything changes, because it can take minutes or fail
    let images = if has_jobs { Some(jobs::publish(c, &account, &n, m, artifact, log).await?) } else { None };

    let db = if m.has_indexes() { Some(ensure_d1(c, &account, &n.index_db(), log).await?) } else { None };
    ensure_buckets(c, &account, &n, m, log).await?;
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

    // while the marker still says that it is ours
    if let Some(old) = before.as_ref().and_then(|d| d.domain.as_deref()).filter(|old| t.domain.as_deref() != Some(*old)) {
        detach(c, &account, &script_name, old, log).await?;
    }

    let subdomain = account_subdomain(c, &account).await?;
    let url = public_url(t, &script_name, subdomain.as_deref());
    let mut bindings = config_bindings(t, m, db.as_deref(), url.clone())?;
    let config = config_hash(&bindings);
    // also the addresses from before, until their rules are gone: an error in between must not lose them
    let all: Vec<String> = receives.iter().map(|(_, a)| a).chain(&old_mail).cloned().collect();
    bindings.push(marker_with_mail(t, &artifact.hash, &config, t.lock_data.unwrap_or(was_locked), all));
    let mut meta = metadata(&artifact.main_module, &bindings, migrations);
    if t.domain.is_some() {
        meta["cache_options"] = json!({ "enabled": true });
    }
    if let Some(images) = &images {
        jobs::attach(&mut meta, &n, images);
    }
    upload(c, &account, &script_name, &meta, &artifact.modules).await?;
    log(format!("worker {script_name} (code {})", artifact.hash));
    if has_jobs {
        jobs::ensure_application(c, &account, &n, log).await?;
        jobs::tidy(c, &account, &n, &artifact.hash, before.as_ref(), log).await;
    } else if had_jobs(tag) {
        jobs::delete_application(c, &account, &n, log).await?;
        jobs::delete_images(c, &account, &n, &[]).await?;
    }

    ensure_signing_key(c, &account, &script_name, log).await?;

    have_queues = queues(c, &account).await?;
    ensure_consumers(c, t, &account, &script_name, m, &have_queues, log).await?;
    // last: R2 sends its messages in a form that the code before didn't know
    apply_uploads(c, &account, &n, m, &have_queues, log).await?;

    let body: Vec<Value> = crons(t, m)?.into_iter().map(|cron| json!({ "cron": cron })).collect();
    c.api.put(&format!("/accounts/{account}/workers/scripts/{script_name}/schedules"), &Value::Array(body)).await?;

    match &subdomain {
        Some(_) => {
            c.api.post(&format!("/accounts/{account}/workers/scripts/{script_name}/subdomain"), &json!({ "enabled": true })).await?;
        }
        None => log("attention: the account has no workers.dev subdomain; the Worker has no public URL yet".into()),
    }
    if let (Some(d), Some(z)) = (&t.domain, &zone) {
        attach(c, z, &script_name, d, log).await?;
    }
    // last: the Worker has to know its mailboxes before their emails come
    mail::ensure_rules(c, Some(&account), &script_name, &receives, &old_mail, log).await?;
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
    // the domain may not work yet
    let own = account_subdomain(c, &st.account).await?.map(|sub| workers_dev_url(&Names::new(t).script(), &sub));
    let url = own.or(st.url).ok_or_else(|| Error::invalid("the Worker has no address; turn on workers.dev for the account"))?;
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

// -------------------------------------------------------------------- down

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
        if let Some(d) = &deployed.domain {
            detach(c, &account, &script_name, d, log).await?;
        }
        mail::remove_rules(c, Some(&account), &script_name, &deployed.mail, log).await?;
        delete_consumers(c, &account, &script_name, &have_queues, &all_queues, log).await?;
        c.api.put(&format!("/accounts/{account}/workers/scripts/{script_name}/schedules"), &json!([])).await?;
        if had_jobs(s.migration_tag.as_deref()) {
            jobs::delete_application(c, &account, &n, log).await?;
            jobs::delete_images(c, &account, &n, &[]).await?;
        }
        if delete_data {
            if let Some(migration) = delete_migration(s.migration_tag.as_deref()) {
                let parts = [Part { name: "index.js".into(), content_type: "application/javascript+module".into(), bytes: EMPTY_SCRIPT.into() }];
                let bindings = vec![marker(t, "deleted", "", false)];
                upload(c, &account, &script_name, &metadata("index.js", &bindings, Some(migration)), &parts).await?;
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
            let migrations = migrations_for(s.migration_tag.as_deref(), false, false)?;
            upload(c, &account, &script_name, &metadata("index.js", &bindings, migrations), &parts).await?;
            log(format!("worker {script_name} (stopped; documents kept)"));
        }
    }
    if !delete_data {
        return Ok(());
    }
    delete_d1(c, &account, &n, log).await?;
    // a bucket or queue that rules refer to may refuse to go
    let without = ManifestSpec { upload_handlers: Vec::new(), ..m.clone() };
    apply_uploads(c, &account, &n, &without, &have_queues, log).await?;
    delete_buckets(c, &account, &n, m, log).await?;
    for q in &all_queues {
        if let Some(v) = have_queues.get(q) {
            c.api.delete(&format!("/accounts/{account}/queues/{}", queue_id(v)?)).await?;
            log(format!("queue {q} (messages deleted)"));
        }
    }
    Ok(())
}

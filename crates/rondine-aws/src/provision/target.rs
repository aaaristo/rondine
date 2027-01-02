//! The reconciler for one AWS target: read what exists, compare with what the app needs,
//! and apply idempotent steps. Deterministic names plus `rondine:*` tags are the only
//! state; nothing is stored anywhere else.

use super::backup::{self, Protection};
use super::function::{function_change, function_env, function_info, function_url, mappings};
use super::leftovers::{self, Leftovers};
use super::lock::{any_locked, check_unlocked, set_data_lock};
use super::permissions::{delete_role, ensure_role, function_policy, LAMBDA_TRUST};
use super::scaling::{compute_of, instances_fit};
use super::schedules::apply_schedules;
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::{buckets, function, jobs, lock, logs, mail, permissions, queues, restore, schedules, secrets, tables, uploads, ensure_bucket, ensure_bucket_cors, ensure_queue, ensure_table, err, Tags};
use aws_sdk_lambda::types::Environment;
use rondine::{Error, Result};
use std::collections::{BTreeMap, HashMap};
use std::fmt;

pub(super) use super::queues::existing_queue_url;
pub(super) use super::tables::table_tags;

/// SDK clients for one target (one account and region).
pub struct Clients {
    pub ddb: aws_sdk_dynamodb::Client,
    pub s3: aws_sdk_s3::Client,
    pub sqs: aws_sdk_sqs::Client,
    pub lambda: aws_sdk_lambda::Client,
    pub iam: aws_sdk_iam::Client,
    pub scheduler: aws_sdk_scheduler::Client,
    /// The older API of SES: only it knows about receiving.
    pub ses: aws_sdk_ses::Client,
    pub sts: aws_sdk_sts::Client,
    pub secrets: aws_sdk_secretsmanager::Client,
    pub logs: aws_sdk_cloudwatchlogs::Client,
    pub cloudwatch: aws_sdk_cloudwatch::Client,
    pub acm: aws_sdk_acm::Client,
    pub cloudfront: aws_sdk_cloudfront::Client,
    pub route53: aws_sdk_route53::Client,
    /// For services without an SDK here.
    pub(crate) signer: crate::signer::Signer,
}

impl Clients {
    pub fn new(sdk: &aws_config::SdkConfig, s3_path_style: bool) -> Self {
        let s3 = aws_sdk_s3::config::Builder::from(sdk).force_path_style(s3_path_style).build();
        // these are the same for every region, and CloudFront only takes certificates from there
        let global = sdk.to_builder().region(aws_config::Region::new("us-east-1")).build();
        Clients {
            acm: aws_sdk_acm::Client::new(&global),
            cloudfront: aws_sdk_cloudfront::Client::new(&global),
            route53: aws_sdk_route53::Client::new(&global),
            ddb: aws_sdk_dynamodb::Client::new(sdk),
            s3: aws_sdk_s3::Client::from_conf(s3),
            sqs: aws_sdk_sqs::Client::new(sdk),
            lambda: aws_sdk_lambda::Client::new(sdk),
            iam: aws_sdk_iam::Client::new(sdk),
            scheduler: aws_sdk_scheduler::Client::new(sdk),
            ses: aws_sdk_ses::Client::new(sdk),
            sts: aws_sdk_sts::Client::new(sdk),
            secrets: aws_sdk_secretsmanager::Client::new(sdk),
            logs: aws_sdk_cloudwatchlogs::Client::new(sdk),
            cloudwatch: aws_sdk_cloudwatch::Client::new(sdk),
            signer: crate::signer::Signer::new(sdk),
        }
    }
}

/// The function package: a zip holding the `bootstrap` executable.
pub struct Artifact {
    pub zip: Vec<u8>,
    /// SHA-256 of the executable; stored as the `rondine:code` tag.
    pub hash: String,
    /// The executable itself, for the container of the jobs.
    pub binary: Vec<u8>,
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

// ------------------------------------------------------------------ helpers

pub(super) async fn identity(c: &Clients, t: &TargetSpec) -> Result<String> {
    let id = c
        .sts
        .get_caller_identity()
        .send()
        .await
        .map_err(|e| Error::unavailable(format!("cannot verify the AWS identity; run `rondine login`: {e:?}")))?;
    let account = id.account().unwrap_or_default().to_owned();
    if let Some(want) = &t.account {
        if want != &account {
            return Err(Error::invalid(format!(
                "signed in to AWS account {account}, but target `{}` deploys to account {want}; refusing to continue",
                t.target
            )));
        }
    }
    Ok(account)
}

pub(super) fn tags_of(t: &TargetSpec) -> Tags {
    Tags { app: t.app.clone(), env: t.env.clone(), target: t.target.clone() }
}

/// Errors if a resource with our name exists but is not ours (other env, other app, untagged).
pub(super) fn check_owner(kind: &str, physical: &str, tags: &HashMap<String, String>, t: &TargetSpec) -> Result<()> {
    let get = |k: &str| tags.get(k).map(String::as_str);
    match (get("rondine:app"), get("rondine:env"), get("rondine:target")) {
        (None, _, _) => Err(Error::conflict(format!(
            "{kind} `{physical}` exists but is not managed by rondine; refusing to touch it"
        ))),
        (Some(app), Some(env), Some(target)) if app == t.app && env == t.env && target == t.target => Ok(()),
        (Some(app), env, target) => Err(Error::conflict(format!(
            "{kind} `{physical}` belongs to app `{app}`, env `{}`, target `{}`; refusing to touch it",
            env.unwrap_or("?"),
            target.unwrap_or("?")
        ))),
    }
}

pub(super) fn step(kind: &'static str, logical: &str, physical: &str, change: Change) -> Step {
    Step { kind, logical: logical.to_owned(), physical: physical.to_owned(), change }
}

// --------------------------------------------------------------------- plan

/// Reads the target's account and compares it with what the app needs. Read-only.
pub async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact_hash: Option<&str>) -> Result<Plan> {
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let mut steps = Vec::new();

    // identity
    permissions::plan(c, t, &n, &mut steps).await?;

    // data
    tables::plan(c, t, m, &n, &mut steps).await?;
    buckets::plan(c, t, m, &n, &account, &mut steps).await?;
    let queue_urls = queues::plan(c, t, m, &n, &mut steps).await?;
    uploads::plan(c, t, m, &n, &account, &mut steps).await?;

    // secrets: values are never read, only whether they exist
    secrets::plan(c, t, m, &n, &mut steps).await?;

    // compute
    let function = n.function();
    let func = function_info(c, &function).await?;
    let place = jobs::plan(c, t, m, &n, artifact_hash, &mut steps).await?;
    instances_fit(c, &t.compute, &func.as_ref().map(compute_of).unwrap_or_default()).await?;
    match &func {
        None => steps.push(step("function", "app", &function, Change::Create)),
        Some(f) => {
            check_owner("function", &function, &f.tags.clone().unwrap_or_default(), t)?;
            let env = function_env(t, &n, m, &account, &queue_urls, place.as_deref());
            steps.push(step("function", "app", &function, function_change(f, t, &env, artifact_hash, queue_urls.len() == m.queues.len())));
        }
    }
    if let Some(days) = t.log_days {
        let group = logs::group(&n);
        let change = match logs::retention(&c.logs, &group).await? {
            None => Change::Create,
            Some(Some(have)) if have == days => Change::Keep,
            Some(have) => {
                let have = have.map_or("forever".to_owned(), |d| format!("for {d} days"));
                Change::Update(format!("keep for {days} days instead of {have}"))
            }
        };
        steps.push(step("logs", "app", &group, change));
    }
    function::plan_url(c, t, &function, func.is_some(), &mut steps).await?;

    for (app, at) in t.deployed_callees(&m.calls) {
        let name = Names::new(&at).function();
        let found = function_info(c, &name).await?.is_some();
        steps.push(step("call", &app, &name, if found { Change::Keep } else { Change::Attention("not deployed yet; calls to it will fail".into()) }));
    }

    // event sources
    let existing = if func.is_some() { mappings(c, &function).await? } else { HashMap::new() };
    function::plan_triggers(c, t, m, &n, &account, &existing, &mut steps).await?;

    // schedules
    schedules::plan(c, t, m, &n, &mut steps).await?;
    mail::plan(c, t, m, &n, &account, &mut steps).await?;

    // orphans: ours by name prefix and tags, no longer declared
    tables::plan_orphans(c, m, &n, &mut steps).await?;
    let left = leftovers::find(c, t, m, &account, false).await?;
    steps.extend(left.ours.iter().map(|l| step(l.kind, "no longer declared", &l.physical, Change::Orphan)));

    lock::plan(c, t, m, &n, &account, &left, &mut steps).await?;
    Ok(Plan { account, steps })
}

// -------------------------------------------------------------------- apply

/// Creates or updates everything the app needs on this target. Never deletes data.
pub async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact: &Artifact, log: &(dyn Fn(String) + Sync)) -> Result<Outputs> {
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let tags = tags_of(t);

    let role = ensure_role(c, &n.role(), LAMBDA_TRUST, &function_policy(t, &n, m, &account), &tags, "function").await?;
    log(format!("role {}", n.role()));
    for tb in &m.tables {
        ensure_table(&c.ddb, &n.table(&tb.name), tb, &tags).await?;
        log(format!("table {}", n.table(&tb.name)));
    }
    for b in &m.buckets {
        let physical = n.bucket(&b.name, &account, &t.region);
        ensure_bucket(&c.s3, &physical, &b.name, &t.region, &tags).await?;
        ensure_bucket_cors(&c.s3, &physical, &t.allowed_origins).await?;
        backup::uploads(&c.s3, &physical, false).await?;
        if b.name == rondine::mailbox::BUCKET {
            backup::expire(&c.s3, &physical, rondine::mailbox::KEEP_DAYS).await?;
        }
        log(format!("bucket {physical}"));
    }
    buckets::publish_assets(c, t, &n, &account, log).await?;
    let mut queue_urls = BTreeMap::new();
    for q in &m.queues {
        let url = ensure_queue(&c.sqs, &n.queue(&q.name), &q.name, q.max_attempts, &tags).await?;
        log(format!("queue {}", n.queue(&q.name)));
        queue_urls.insert(q.name.clone(), url);
    }
    uploads::apply(c, t, m, &n, &account, queue_urls.get(rondine::arrivals::QUEUE), log).await?;
    if let Some(on) = t.lock_data {
        let left = leftovers::find(c, t, m, &account, false).await?;
        set_data_lock(c, t, m, &account, &left, on, log).await?;
    }
    let mut protected = false;
    for tb in &m.tables {
        protected |= backup::table(&c.ddb, &n.table(&tb.name), Protection { days: t.backup_days, lock: t.lock_data }, false).await?;
    }
    for b in m.buckets.iter().filter(|b| ![rondine::assets::BUCKET, rondine::mailbox::BUCKET].contains(&b.name.as_str())) {
        if let Some(days) = t.backup_days {
            protected |= backup::bucket(&c.s3, &n.bucket(&b.name, &account, &t.region), days, false).await?;
        }
    }
    if protected {
        log("backups and deletion protection".to_owned());
    }

    // before the app switches: if this stops halfway, the next `up` finishes it
    restore::new_streams(c, t, m).await?;
    restore::set_in_use(c, t, log).await?;

    if let Some(days) = t.log_days {
        if logs::ensure_retention(&c.logs, &logs::group(&n), days).await? {
            log(format!("logs {}, kept for {days} days", logs::group(&n)));
        }
    }

    let place = jobs::apply(c, t, m, &n, &account, artifact, &tags, log).await?;

    // function
    let function = n.function();
    let env = Environment::builder().set_variables(Some(function_env(t, &n, m, &account, &queue_urls, place.as_deref()))).build();
    let mut fn_tags: HashMap<String, String> = tags.pairs("function").into_iter().collect();
    fn_tags.insert("rondine:code".into(), artifact.hash.clone());
    let function_arn = function::ensure_function(c, t, &function, artifact, &role, env, fn_tags, log).await?;

    let url = function::ensure_access(c, t, &function, &function_arn, log).await?;

    // event sources
    function::apply_triggers(c, t, m, &n, &account, &function, log).await?;

    // schedules
    apply_schedules(c, t, &n, m, &tags, &function_arn, log).await?;
    // last: the function has to know its mailboxes before their emails come
    mail::apply(c, t, m, &n, &account, &function_arn, log).await?;
    if m.jobs.is_empty() {
        // now that nothing starts them any more
        jobs::delete(c, t, &n, true, log).await?;
    }
    Ok(Outputs { url })
}

// --------------------------------------------------------------- status/down

pub async fn status(c: &Clients, t: &TargetSpec) -> Result<Status> {
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let Some(f) = function_info(c, &n.function()).await? else {
        return Ok(Status { account, ..Default::default() });
    };
    Ok(Status {
        account,
        deployed: true,
        code: f.tags.as_ref().and_then(|t| t.get("rondine:code")).cloned(),
        last_modified: f.configuration().and_then(|c| c.last_modified()).map(str::to_owned),
        url: function_url(c, &n.function()).await?,
    })
}

/// Asks the deployed app to do something, by invoking its function (see [`rondine::operate`]).
pub async fn operate(c: &Clients, t: &TargetSpec, op: &rondine::operate::Operation) -> Result<serde_json::Value> {
    identity(c, t).await?;
    let name = Names::new(t).function();
    let payload = aws_sdk_lambda::primitives::Blob::new(serde_json::json!({ "rondine": "operate", "operation": op }).to_string());
    let out = c.lambda.invoke().function_name(&name).payload(payload).send().await.map_err(|e| match e.as_service_error() {
        Some(s) if s.is_resource_not_found_exception() => Error::invalid("nothing is deployed here; run `rondine up` first"),
        _ => err("Invoke")(e),
    })?;
    let body = out.payload().map(|b| b.as_ref()).unwrap_or_default();
    if out.function_error().is_some() {
        let text = String::from_utf8_lossy(body);
        return Err(Error::unavailable(match text.contains("unrecognized event") {
            true => "the app does not accept this command; deploy it with this version of Rondine first".to_owned(),
            false => format!("the function failed: {text}"),
        }));
    }
    rondine::operate::Answer::from_http(200, body)
}

/// Deleting something that is already gone counts as success: teardown must be re-runnable.
pub(super) fn ignore_missing<T, E: aws_sdk_lambda::error::ProvideErrorMetadata + std::fmt::Debug, R>(
    res: std::result::Result<T, aws_sdk_lambda::error::SdkError<E, R>>,
    is_missing: impl Fn(&E) -> bool,
    what: &str,
) -> Result<()>
where
    R: std::fmt::Debug,
{
    match res {
        Ok(_) => Ok(()),
        Err(e) if e.as_service_error().is_some_and(&is_missing) => Ok(()),
        Err(e) => Err(err(what)(e)),
    }
}

/// Removes the function and everything around it. Tables, buckets, queues and secrets are kept
/// unless `delete_data` is set. Only resources tagged for this app, env and target are touched.
pub async fn down(c: &Clients, t: &TargetSpec, m: &ManifestSpec, delete_data: bool, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let account = identity(c, t).await?;
    let mut left = Leftovers::default();
    if delete_data {
        left = leftovers::find(c, t, m, &account, true).await?;
        let locked = any_locked(c, t, m, &account, &left).await?;
        check_unlocked(t, locked)?;
    }
    let n = Names::new(t);

    mail::delete(c, t, &n, &account, log).await?;
    schedules::delete(c, &n, log).await?;
    if delete_role(c, &n.scheduler_role(), t).await? {
        log(format!("role {}", n.scheduler_role()));
    }
    function::delete(c, t, &n, log).await?;
    if delete_role(c, &n.role(), t).await? {
        log(format!("role {}", n.role()));
    }
    jobs::delete(c, t, &n, m.jobs.is_empty(), log).await?;
    if !delete_data {
        return Ok(());
    }
    if logs::delete(c, &logs::group(&n)).await? {
        log(format!("logs {} (deleted)", logs::group(&n)));
    }
    tables::delete(c, t, m, &left, log).await?;
    buckets::delete(c, t, m, &n, &account, &left, log).await?;
    queues::delete(c, t, m, &n, &left, log).await?;
    secrets::delete(c, t, m, &n, &left, log).await?;
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    pub(crate) fn spec(env: &str) -> TargetSpec {
        TargetSpec {
            app: "orders".into(),
            env: env.into(),
            target: "aws-eu".into(),
            region: "eu-west-1".into(),
            account: None,
            suffix: None,
            leader: true,
            vars: Default::default(),
            secret_refs: Default::default(),
            allowed_origins: Default::default(),
            data: None,
            lock_data: None,
            backup_days: None,
            log_days: None,
            assets: None,
            private: false,
            callees: Default::default(),
            domain: Default::default(),
            compute: Default::default(),
        }
    }

    #[test]
    fn only_our_resources_are_touched() {
        let ours: HashMap<String, String> =
            tags_of(&spec("prod")).pairs("orders").into_iter().collect();
        assert!(check_owner("table", "x", &ours, &spec("prod")).is_ok());
        let err = check_owner("table", "x", &ours, &spec("test")).unwrap_err();
        assert!(err.message().contains("belongs to app `orders`, env `prod`"), "{err}");
        assert!(check_owner("table", "x", &HashMap::new(), &spec("prod")).unwrap_err().message().contains("not managed by rondine"));
    }
}

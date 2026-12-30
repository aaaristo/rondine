//! The reconciler for one AWS target: read what exists, compare with what the app needs,
//! and apply idempotent steps. Deterministic names plus `rondine:*` tags are the only
//! state; nothing is stored anywhere else.

use super::backup::{self, Protection};
use super::{logs, restore};
use super::spec::{ManifestSpec, Names, ScheduleSpec, TargetSpec};
use super::{bucket_cors, build, ensure_bucket, ensure_bucket_cors, ensure_queue, ensure_table, err, read_bucket_tags, to_aws_cron, wanted_cors, write_bucket_tags, Tags, FUNCTION_TIMEOUT_SECS, QUEUE_VISIBILITY_SECS};
use crate::attr::gsi_name;
use crate::bindings::env_key;
use rondine::compute::Compute;
use rondine::cors::ALLOWED_ORIGINS_VAR;
use rondine::{Error, Result};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::time::Duration;

/// SDK clients for one target (one account and region).
pub struct Clients {
    pub ddb: aws_sdk_dynamodb::Client,
    pub s3: aws_sdk_s3::Client,
    pub sqs: aws_sdk_sqs::Client,
    pub lambda: aws_sdk_lambda::Client,
    pub iam: aws_sdk_iam::Client,
    pub scheduler: aws_sdk_scheduler::Client,
    pub sts: aws_sdk_sts::Client,
    pub secrets: aws_sdk_secretsmanager::Client,
    pub logs: aws_sdk_cloudwatchlogs::Client,
    pub cloudwatch: aws_sdk_cloudwatch::Client,
}

impl Clients {
    pub fn new(sdk: &aws_config::SdkConfig, s3_path_style: bool) -> Self {
        let s3 = aws_sdk_s3::config::Builder::from(sdk).force_path_style(s3_path_style).build();
        Clients {
            ddb: aws_sdk_dynamodb::Client::new(sdk),
            s3: aws_sdk_s3::Client::from_conf(s3),
            sqs: aws_sdk_sqs::Client::new(sdk),
            lambda: aws_sdk_lambda::Client::new(sdk),
            iam: aws_sdk_iam::Client::new(sdk),
            scheduler: aws_sdk_scheduler::Client::new(sdk),
            sts: aws_sdk_sts::Client::new(sdk),
            secrets: aws_sdk_secretsmanager::Client::new(sdk),
            logs: aws_sdk_cloudwatchlogs::Client::new(sdk),
            cloudwatch: aws_sdk_cloudwatch::Client::new(sdk),
        }
    }
}

/// The function package: a zip holding the `bootstrap` executable.
pub struct Artifact {
    pub zip: Vec<u8>,
    /// SHA-256 of the executable; stored as the `rondine:code` tag.
    pub hash: String,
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

/// The data lock (see [`data_locked`]).
const LOCK_TAG: &str = "rondine:data-lock";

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

fn table_arn(region: &str, account: &str, name: &str) -> String {
    format!("arn:aws:dynamodb:{region}:{account}:table/{name}")
}
fn queue_arn(region: &str, account: &str, name: &str) -> String {
    format!("arn:aws:sqs:{region}:{account}:{name}")
}

fn desired_schedules<'a>(m: &'a ManifestSpec, t: &TargetSpec) -> Vec<&'a ScheduleSpec> {
    m.schedules.iter().filter(|s| s.run == "every_region" || t.leader).collect()
}

fn tick_input(name: &str) -> String {
    json!({ "rondine": "tick", "schedule": name, "scheduled_at": "<aws.scheduler.scheduled-time>" }).to_string()
}

fn function_env(
    t: &TargetSpec,
    n: &Names,
    m: &ManifestSpec,
    account: &str,
    queue_urls: &BTreeMap<String, String>,
) -> HashMap<String, String> {
    let mut env = HashMap::new();
    env.insert("RONDINE_REGION".to_owned(), t.target.clone());
    env.insert("RONDINE_TARGET".to_owned(), t.target.clone());
    for tb in &m.tables {
        env.insert(format!("RONDINE_TABLE_{}", env_key(&tb.name)), n.table(&tb.name));
    }
    for b in &m.buckets {
        env.insert(format!("RONDINE_BUCKET_{}", env_key(&b.name)), n.bucket(&b.name, account, &t.region));
    }
    for (q, url) in queue_urls {
        env.insert(format!("RONDINE_QUEUE_{}", env_key(q)), url.clone());
    }
    for v in &m.vars {
        if let Some(value) = t.vars.get(&v.name).or(v.default.as_ref()) {
            env.insert(v.name.clone(), value.clone());
        }
    }
    for name in rondine::log::SETTINGS {
        if let Some(value) = t.vars.get(name) {
            env.insert(name.to_owned(), value.clone());
        }
    }
    if t.private {
        env.insert(rondine::calls::PRIVATE_VAR.to_owned(), "1".to_owned());
    }
    if let Some(v) = rondine::calls::addresses(&m.calls, &t.callees, |app, at| format!("lambda:{}", Names::new(&t.callee(app, at)).function())) {
        env.insert(rondine::calls::CALLS_VAR.to_owned(), v);
    }
    if let Some(a) = &t.assets {
        env.insert(rondine::assets::ASSETS_VAR.to_owned(), a.id.clone());
    }
    if !t.allowed_origins.is_empty() {
        env.insert(ALLOWED_ORIGINS_VAR.to_owned(), t.allowed_origins.join(" "));
    }
    for s in &m.secrets {
        env.insert(format!("RONDINE_SECRET_{}", s.name), secret_id(t, n, &s.name));
    }
    env
}

/// The Secrets Manager secret a declared secret resolves to on this target.
fn secret_id(t: &TargetSpec, n: &Names, name: &str) -> String {
    t.secret_refs.get(name).cloned().unwrap_or_else(|| n.secret(name))
}

fn secret_arn_pattern(region: &str, account: &str, id: &str) -> String {
    if id.starts_with("arn:") {
        id.to_owned()
    } else {
        // Secrets Manager appends a random 6-character suffix to secret ARNs
        format!("arn:aws:secretsmanager:{region}:{account}:secret:{id}-??????")
    }
}

/// Whether a secret exists and holds a value; never reads the value.
pub enum SecretStatus {
    Set,
    Missing,
}

pub async fn secret_status(c: &Clients, t: &TargetSpec, name: &str) -> Result<SecretStatus> {
    let id = secret_id(t, &Names::new(t), name);
    match c.secrets.describe_secret().secret_id(&id).send().await {
        Ok(d) if d.deleted_date().is_none() && d.last_changed_date().is_some() => Ok(SecretStatus::Set),
        Ok(_) => Ok(SecretStatus::Missing),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(SecretStatus::Missing),
        Err(e) => Err(err("DescribeSecret")(e)),
    }
}

/// The value of a secret, for copying an encryption key to another target of the same environment.
pub async fn secret_value(c: &Clients, t: &TargetSpec, name: &str) -> Result<Option<String>> {
    let id = secret_id(t, &Names::new(t), name);
    match c.secrets.get_secret_value().secret_id(&id).send().await {
        Ok(v) => Ok(v.secret_string),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(None),
        Err(e) => Err(err("GetSecretValue")(e)),
    }
}

/// Stores a secret's value in the target's managed secret (created and tagged if needed).
/// Secrets that a target references (`secret_ref`) are managed outside rondine.
pub async fn secret_set(c: &Clients, t: &TargetSpec, name: &str, value: &str) -> Result<String> {
    identity(c, t).await?;
    if let Some(r) = t.secret_refs.get(name) {
        return Err(Error::invalid(format!(
            "target `{}` takes `{name}` from the existing secret `{r}`; set it there",
            t.target
        )));
    }
    let id = Names::new(t).secret(name);
    match c.secrets.describe_secret().secret_id(&id).send().await {
        Ok(d) => {
            let tags = d.tags().iter().filter_map(|t| Some((t.key()?.to_owned(), t.value()?.to_owned()))).collect();
            check_owner("secret", &id, &tags, t)?;
            c.secrets.put_secret_value().secret_id(&id).secret_string(value).send().await.map_err(err("PutSecretValue"))?;
        }
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => {
            let mut req = c.secrets.create_secret().name(&id).secret_string(value);
            for (k, v) in tags_of(t).pairs(name) {
                req = req.tags(aws_sdk_secretsmanager::types::Tag::builder().key(k).value(v).build());
            }
            req.send().await.map_err(err("CreateSecret"))?;
        }
        Err(e) => return Err(err("DescribeSecret")(e)),
    }
    Ok(id)
}

pub(super) async fn existing_queue_url(c: &Clients, name: &str) -> Result<Option<String>> {
    match c.sqs.get_queue_url().queue_name(name).send().await {
        Ok(o) => Ok(o.queue_url),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_queue_does_not_exist()) => Ok(None),
        Err(e) => Err(err("GetQueueUrl")(e)),
    }
}

async fn queue_visibility(c: &Clients, url: &str) -> Result<i32> {
    use aws_sdk_sqs::types::QueueAttributeName;
    let out = c
        .sqs
        .get_queue_attributes()
        .queue_url(url)
        .attribute_names(QueueAttributeName::VisibilityTimeout)
        .send()
        .await
        .map_err(err("GetQueueAttributes"))?;
    Ok(out.attributes.and_then(|a| a.get(&QueueAttributeName::VisibilityTimeout).and_then(|v| v.parse().ok())).unwrap_or(0))
}

async fn queue_tags(c: &Clients, url: &str) -> Result<HashMap<String, String>> {
    Ok(c.sqs.list_queue_tags().queue_url(url).send().await.map_err(err("ListQueueTags"))?.tags.unwrap_or_default())
}

pub(super) async fn table_tags(c: &Clients, arn: &str) -> Result<HashMap<String, String>> {
    let out = c.ddb.list_tags_of_resource().resource_arn(arn).send().await.map_err(err("ListTagsOfResource"))?;
    Ok(out.tags().iter().map(|t| (t.key().to_owned(), t.value().to_owned())).collect())
}

async fn bucket_tags(c: &Clients, name: &str) -> Result<HashMap<String, String>> {
    read_bucket_tags(&c.s3, name).await
}

/// One resource that holds data, with its tags.
struct DataResource {
    id: DataId,
    physical: String,
    tags: HashMap<String, String>,
}

enum DataId {
    /// By ARN.
    Table(String),
    Bucket,
    /// By URL.
    Queue(String),
}

impl DataResource {
    fn locked(&self) -> bool {
        self.tags.get(LOCK_TAG).is_some_and(|v| v == "true")
    }
    /// Static files come from the release, so they need no backups.
    fn is_assets(&self, n: &Names, account: &str, t: &TargetSpec) -> bool {
        self.physical == n.bucket(rondine::assets::BUCKET, account, &t.region)
    }
}

/// The app's tables, buckets and queues that exist. The data lock is a tag on each of them,
/// because they are what a plain `down` leaves behind.
async fn data_resources(c: &Clients, t: &TargetSpec, m: &ManifestSpec, account: &str) -> Result<Vec<DataResource>> {
    let n = Names::new(t);
    let mut out = Vec::new();
    for tb in &m.tables {
        let physical = n.table(&tb.name);
        match c.ddb.describe_table().table_name(&physical).send().await {
            Ok(d) => {
                let arn = d.table().and_then(|t| t.table_arn()).unwrap_or_default().to_owned();
                let tags = table_tags(c, &arn).await?;
                out.push(DataResource { id: DataId::Table(arn), physical, tags });
            }
            Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => {}
            Err(e) => return Err(err("DescribeTable")(e)),
        }
    }
    for b in &m.buckets {
        let physical = n.bucket(&b.name, account, &t.region);
        match c.s3.head_bucket().bucket(&physical).send().await {
            Ok(_) => {
                let tags = bucket_tags(c, &physical).await?;
                out.push(DataResource { id: DataId::Bucket, physical, tags });
            }
            Err(e) if e.as_service_error().is_some_and(|s| s.is_not_found()) => {}
            Err(e) => return Err(err("HeadBucket")(e)),
        }
    }
    for q in &m.queues {
        let physical = n.queue(&q.name);
        if let Some(url) = existing_queue_url(c, &physical).await? {
            let tags = queue_tags(c, &url).await?;
            out.push(DataResource { id: DataId::Queue(url), physical, tags });
        }
    }
    Ok(out)
}

/// Whether the data lock is on in the cloud, whatever the deploy crate says now.
pub async fn data_locked(c: &Clients, t: &TargetSpec, m: &ManifestSpec) -> Result<bool> {
    let account = identity(c, t).await?;
    Ok(data_resources(c, t, m, &account).await?.iter().any(DataResource::locked))
}

async fn set_data_lock(c: &Clients, t: &TargetSpec, m: &ManifestSpec, account: &str, on: bool, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let mut changed = false;
    for r in data_resources(c, t, m, account).await? {
        if r.locked() == on {
            continue;
        }
        check_owner("data resource", &r.physical, &r.tags, t)?;
        changed = true;
        match (&r.id, on) {
            (DataId::Table(arn), true) => {
                let tag = build(aws_sdk_dynamodb::types::Tag::builder().key(LOCK_TAG).value("true").build())?;
                c.ddb.tag_resource().resource_arn(arn).tags(tag).send().await.map_err(err("TagResource"))?;
            }
            (DataId::Table(arn), false) => {
                c.ddb.untag_resource().resource_arn(arn).tag_keys(LOCK_TAG).send().await.map_err(err("UntagResource"))?;
            }
            (DataId::Bucket, _) => {
                let mut tags = r.tags.clone();
                tags.remove(LOCK_TAG);
                if on {
                    tags.insert(LOCK_TAG.to_owned(), "true".to_owned());
                }
                write_bucket_tags(&c.s3, &r.physical, &tags).await?;
            }
            (DataId::Queue(url), true) => {
                c.sqs.tag_queue().queue_url(url).tags(LOCK_TAG, "true").send().await.map_err(err("TagQueue"))?;
            }
            (DataId::Queue(url), false) => {
                c.sqs.untag_queue().queue_url(url).tag_keys(LOCK_TAG).send().await.map_err(err("UntagQueue"))?;
            }
        }
    }
    if changed {
        log(format!("data lock {}", if on { "on" } else { "off" }));
    }
    Ok(())
}

async fn role_arn(c: &Clients, name: &str) -> Result<Option<(String, HashMap<String, String>)>> {
    match c.iam.get_role().role_name(name).send().await {
        Ok(o) => {
            let role = o.role.ok_or_else(|| Error::internal("GetRole returned no role"))?;
            let tags = role.tags().iter().map(|t| (t.key().to_owned(), t.value().to_owned())).collect();
            Ok(Some((role.arn().to_owned(), tags)))
        }
        Err(e) if e.as_service_error().is_some_and(|s| s.is_no_such_entity_exception()) => Ok(None),
        Err(e) => Err(err("GetRole")(e)),
    }
}

async fn function_info(c: &Clients, name: &str) -> Result<Option<aws_sdk_lambda::operation::get_function::GetFunctionOutput>> {
    match c.lambda.get_function().function_name(name).send().await {
        Ok(o) => Ok(Some(o)),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(None),
        Err(e) => Err(err("GetFunction")(e)),
    }
}

async fn function_url(c: &Clients, name: &str) -> Result<Option<String>> {
    // where always-on instances answer, if there are any
    if let Some((url, _)) = function_url_config(c, name, Some(ALIAS)).await? {
        return Ok(Some(url));
    }
    Ok(function_url_config(c, name, None).await?.map(|(url, _)| url))
}

/// The function URL and whether it streams responses (`RESPONSE_STREAM`), which every
/// rondine function URL must, so SSE and streamed bodies reach the client as they are written.
async fn function_url_config(c: &Clients, name: &str, alias: Option<&str>) -> Result<Option<(String, bool)>> {
    use aws_sdk_lambda::types::InvokeMode;
    match c.lambda.get_function_url_config().function_name(name).set_qualifier(alias.map(str::to_owned)).send().await {
        Ok(o) => Ok(Some((o.function_url().to_owned(), o.invoke_mode() == Some(&InvokeMode::ResponseStream)))),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(None),
        Err(e) => Err(err("GetFunctionUrlConfig")(e)),
    }
}

async fn mappings(c: &Clients, function: &str) -> Result<HashMap<String, String>> {
    let mut out = HashMap::new();
    let mut marker = None;
    loop {
        let page = c
            .lambda
            .list_event_source_mappings()
            .function_name(function)
            .set_marker(marker)
            .send()
            .await
            .map_err(err("ListEventSourceMappings"))?;
        for m in page.event_source_mappings() {
            if let (Some(arn), Some(uuid)) = (m.event_source_arn(), m.uuid()) {
                out.insert(arn.to_owned(), uuid.to_owned());
            }
        }
        match page.next_marker {
            Some(m) => marker = Some(m),
            None => return Ok(out),
        }
    }
}

async fn stream_arn(c: &Clients, table: &str) -> Result<Option<String>> {
    match c.ddb.describe_table().table_name(table).send().await {
        Ok(d) => Ok(d.table().and_then(|t| t.latest_stream_arn()).map(str::to_owned)),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(None),
        Err(e) => Err(err("DescribeTable")(e)),
    }
}

async fn group_schedules(c: &Clients, group: &str) -> Result<Option<HashMap<String, String>>> {
    match c.scheduler.get_schedule_group().name(group).send().await {
        Ok(_) => {}
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => return Ok(None),
        Err(e) => return Err(err("GetScheduleGroup")(e)),
    }
    let mut out = HashMap::new();
    let mut token = None;
    loop {
        let page =
            c.scheduler.list_schedules().group_name(group).set_next_token(token).send().await.map_err(err("ListSchedules"))?;
        for s in page.schedules() {
            if let Some(name) = s.name() {
                let full = c.scheduler.get_schedule().group_name(group).name(name).send().await.map_err(err("GetSchedule"))?;
                out.insert(name.to_owned(), full.schedule_expression().unwrap_or_default().to_owned());
            }
        }
        match page.next_token {
            Some(t) => token = Some(t),
            None => return Ok(Some(out)),
        }
    }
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

// --------------------------------------------------------------------- plan

/// Reads the target's account and compares it with what the app needs. Read-only.
pub async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact_hash: Option<&str>) -> Result<Plan> {
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let mut steps = Vec::new();

    // identity
    let role = n.role();
    match role_arn(c, &role).await? {
        Some((_, tags)) => {
            check_owner("IAM role", &role, &tags, t)?;
            steps.push(step("role", "function", &role, Change::Keep));
        }
        None => steps.push(step("role", "function", &role, Change::Create)),
    }

    // data
    for tb in &m.tables {
        let physical = n.table(&tb.name);
        match c.ddb.describe_table().table_name(&physical).send().await {
            Ok(d) => {
                let desc = d.table().ok_or_else(|| Error::internal("DescribeTable returned no table"))?;
                check_owner("table", &physical, &table_tags(c, desc.table_arn().unwrap_or_default()).await?, t)?;
                let have: BTreeSet<&str> = desc.global_secondary_indexes().iter().filter_map(|g| g.index_name()).collect();
                let missing: Vec<&str> =
                    tb.indexes.iter().filter(|ix| !have.contains(gsi_name(&ix.name).as_str())).map(|ix| ix.name.as_str()).collect();
                let change =
                    if missing.is_empty() { Change::Keep } else { Change::Update(format!("add index {}", missing.join(", "))) };
                steps.push(step("table", &tb.name, &physical, change));
            }
            Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => {
                steps.push(step("table", &tb.name, &physical, Change::Create))
            }
            Err(e) => return Err(err("DescribeTable")(e)),
        }
    }
    for b in &m.buckets {
        let physical = n.bucket(&b.name, &account, &t.region);
        if c.s3.head_bucket().bucket(&physical).send().await.is_ok() {
            check_owner("bucket", &physical, &bucket_tags(c, &physical).await?, t)?;
            let same = bucket_cors(&c.s3, &physical).await? == wanted_cors(&t.allowed_origins)?;
            let change = if same { Change::Keep } else { Change::Update("websites that may use presigned URLs".into()) };
            steps.push(step("bucket", &b.name, &physical, change));
        } else {
            steps.push(step("bucket", &b.name, &physical, Change::Create));
        }
    }
    let mut queue_urls = BTreeMap::new();
    for q in &m.queues {
        let physical = n.queue(&q.name);
        match existing_queue_url(c, &physical).await? {
            Some(url) => {
                check_owner("queue", &physical, &queue_tags(c, &url).await?, t)?;
                let change = if queue_visibility(c, &url).await? < QUEUE_VISIBILITY_SECS {
                    Change::Update("longer visibility timeout for the 15-minute function timeout".into())
                } else {
                    Change::Keep
                };
                queue_urls.insert(q.name.clone(), url);
                steps.push(step("queue", &q.name, &physical, change));
            }
            None => steps.push(step("queue", &q.name, &physical, Change::Create)),
        }
    }

    // secrets: values are never read, only whether they exist
    for sec in &m.secrets {
        let id = secret_id(t, &n, &sec.name);
        let change = match secret_status(c, t, &sec.name).await? {
            SecretStatus::Set => Change::Keep,
            SecretStatus::Missing if t.secret_refs.contains_key(&sec.name) => {
                Change::Attention("the referenced secret does not exist".into())
            }
            SecretStatus::Missing => Change::Attention(format!("no value yet: rondine secret set {} {}", t.env, sec.name)),
        };
        steps.push(step("secret", &sec.name, &id, change));
    }

    // compute
    let function = n.function();
    let func = function_info(c, &function).await?;
    instances_fit(c, &t.compute, &func.as_ref().map(compute_of).unwrap_or_default()).await?;
    match &func {
        None => steps.push(step("function", "app", &function, Change::Create)),
        Some(f) => {
            check_owner("function", &function, &f.tags.clone().unwrap_or_default(), t)?;
            let deployed_code = f.tags.as_ref().and_then(|t| t.get("rondine:code")).cloned();
            let env_now = f
                .configuration()
                .and_then(|c| c.environment())
                .and_then(|e| e.variables())
                .cloned()
                .unwrap_or_default();
            let env_want = function_env(t, &n, m, &account, &queue_urls);
            let failed = f.configuration().and_then(|c| c.state()) == Some(&aws_sdk_lambda::types::State::Failed);
            let change = if failed {
                Change::Update("the function is in a failed state; it will be redeployed".into())
            } else if artifact_hash.is_some_and(|h| Some(h) != deployed_code.as_deref()) {
                Change::Update(t.compute.new_code(&compute_of(f)))
            } else if let Some(changes) = t.compute.changes_from(&compute_of(f)) {
                Change::Update(changes)
            } else if queue_urls.len() != m.queues.len()
                || env_now != env_want
                || f.configuration().and_then(|c| c.timeout()) != Some(FUNCTION_TIMEOUT_SECS)
            {
                Change::Update("configuration".into())
            } else {
                Change::Keep
            };
            steps.push(step("function", "app", &function, change));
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
    let url = if func.is_some() { function_url_config(c, &function, None).await? } else { None };
    let url_change = match &url {
        Some(_) if t.private => Change::Delete,
        None if t.private => Change::Keep,
        None => Change::Create,
        Some((_, false)) => Change::Update("switch to response streaming".into()),
        Some((_, true)) => Change::Keep,
    };
    if t.private && url.is_none() {
        steps.push(step("access", "private", "only apps that call this one", url_change));
    } else {
        steps.push(step("url", "https endpoint", url.as_ref().map_or(function.as_str(), |(u, _)| u.as_str()), url_change));
    }

    for (app, at) in t.deployed_callees(&m.calls) {
        let name = Names::new(&at).function();
        let found = function_info(c, &name).await?.is_some();
        steps.push(step("call", &app, &name, if found { Change::Keep } else { Change::Attention("not deployed yet; calls to it will fail".into()) }));
    }

    // event sources
    let existing = if func.is_some() { mappings(c, &function).await? } else { HashMap::new() };
    let mut wanted_arns = BTreeSet::new();
    for table in m.change_handlers.iter().map(|h| h.table.clone()).collect::<BTreeSet<_>>() {
        let physical = n.table(&table);
        let arn = stream_arn(c, &physical).await?;
        let change = match &arn {
            Some(a) if existing.contains_key(a) => Change::Keep,
            _ => Change::Create,
        };
        if let Some(a) = arn {
            wanted_arns.insert(a);
        }
        steps.push(step("trigger", &format!("change feed of {table}"), &physical, change));
    }
    for q in m.message_handlers.iter().map(|h| h.queue.clone()).collect::<BTreeSet<_>>() {
        let physical = n.queue(&q);
        let arn = queue_arn(&t.region, &account, &physical);
        let change = if existing.contains_key(&arn) { Change::Keep } else { Change::Create };
        wanted_arns.insert(arn);
        steps.push(step("trigger", &format!("queue {q}"), &physical, change));
    }
    for arn in existing.keys().filter(|a| !wanted_arns.contains(*a)) {
        steps.push(step("trigger", "no longer needed", arn, Change::Delete));
    }

    // schedules
    let group = n.schedule_group();
    let have = group_schedules(c, &group).await?.unwrap_or_default();
    let want = desired_schedules(m, t);
    for s in &want {
        let expr = to_aws_cron(&s.cron)?;
        let physical = n.schedule(&s.name);
        let change = match have.get(&physical) {
            None => Change::Create,
            Some(e) if e != &expr => Change::Update(format!("{e} → {expr}")),
            Some(_) => Change::Keep,
        };
        steps.push(step("schedule", &s.name, &format!("{group}/{physical}"), change));
    }
    for name in have.keys().filter(|h| !want.iter().any(|s| &n.schedule(&s.name) == *h)) {
        steps.push(step("schedule", "no longer declared", &format!("{group}/{name}"), Change::Delete));
    }

    // orphans: ours by name prefix and tags, no longer declared
    let prefix = format!("{}-", n.base);
    let declared_tables: BTreeSet<String> = m.tables.iter().map(|tb| n.table(&tb.name)).collect();
    let mut start = None;
    loop {
        let page = c.ddb.list_tables().set_exclusive_start_table_name(start).send().await.map_err(err("ListTables"))?;
        for name in page.table_names() {
            if name.starts_with(&n.copies()) && !declared_tables.contains(name) {
                steps.push(step("table", "not in use", name, Change::Orphan));
            } else if name.starts_with(&prefix) && !declared_tables.contains(name) {
                steps.push(step("table", "no longer declared", name, Change::Orphan));
            }
        }
        match page.last_evaluated_table_name {
            Some(s) => start = Some(s),
            None => break,
        }
    }
    let declared_queues: BTreeSet<String> =
        m.queues.iter().flat_map(|q| [n.queue(&q.name), format!("{}-dlq", n.queue(&q.name))]).collect();
    let listed = c.sqs.list_queues().queue_name_prefix(&prefix).send().await.map_err(err("ListQueues"))?;
    for url in listed.queue_urls() {
        let name = url.rsplit('/').next().unwrap_or_default();
        if !declared_queues.contains(name) {
            steps.push(step("queue", "no longer declared", name, Change::Orphan));
        }
    }

    let data = data_resources(c, t, m, &account).await?;
    let expected = m.tables.len() + m.buckets.len() + m.queues.len();
    let locked = match t.lock_data {
        // on only if nothing is left out, such as a table added since
        Some(true) => data.len() == expected && data.iter().all(DataResource::locked),
        _ => data.iter().any(DataResource::locked),
    };
    if let Some(change) = lock_change(t.lock_data, locked).filter(|_| expected > 0) {
        steps.push(step("lock", "data", &n.base, change));
    }
    let want = Protection { days: t.backup_days, lock: t.lock_data };
    if want.days.is_some() || want.lock.is_some() {
        let mut differs = data.iter().filter(|r| !matches!(r.id, DataId::Queue(_))).count() < m.tables.len() + m.buckets.len();
        for r in &data {
            differs |= match (&r.id, want.days) {
                (DataId::Table(_), _) => backup::table(&c.ddb, &r.physical, want, true).await?,
                (DataId::Bucket, Some(days)) if !r.is_assets(&n, &account, t) => backup::bucket(&c.s3, &r.physical, days, true).await?,
                _ => false,
            };
        }
        let what = match want.days {
            Some(0) => "none".to_owned(),
            Some(d) => format!("{d} days"),
            None => "deletion protection".to_owned(),
        };
        steps.push(step("backups", &what, &n.base, if differs { Change::Update("backups and deletion protection".into()) } else { Change::Keep }));
    }
    Ok(Plan { account, steps })
}

// -------------------------------------------------------------------- apply

const LAMBDA_TRUST: &str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}"#;
const SCHEDULER_TRUST: &str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"scheduler.amazonaws.com"},"Action":"sts:AssumeRole"}]}"#;

async fn ensure_role(c: &Clients, name: &str, trust: &str, policy: &str, tags: &Tags, logical: &str) -> Result<String> {
    let arn = match role_arn(c, name).await? {
        Some((arn, _)) => arn,
        None => {
            let mut req = c.iam.create_role().role_name(name).assume_role_policy_document(trust);
            for (k, v) in tags.pairs(logical) {
                req = req.tags(build(aws_sdk_iam::types::Tag::builder().key(k).value(v).build())?);
            }
            req.send().await.map_err(err("CreateRole"))?.role.map(|r| r.arn().to_owned()).unwrap_or_default()
        }
    };
    c.iam
        .put_role_policy()
        .role_name(name)
        .policy_name("rondine")
        .policy_document(policy)
        .send()
        .await
        .map_err(err("PutRolePolicy"))?;
    Ok(arn)
}

fn function_policy(t: &TargetSpec, n: &Names, m: &ManifestSpec, account: &str) -> String {
    let r = &t.region;
    let tables: Vec<String> = m.tables.iter().map(|tb| table_arn(r, account, &n.table(&tb.name))).collect();
    let indexes: Vec<String> = tables.iter().map(|a| format!("{a}/index/*")).collect();
    let streams: Vec<String> = tables.iter().map(|a| format!("{a}/stream/*")).collect();
    let buckets: Vec<String> = m.buckets.iter().map(|b| format!("arn:aws:s3:::{}", n.bucket(&b.name, account, r))).collect();
    let objects: Vec<String> = buckets.iter().map(|b| format!("{b}/*")).collect();
    let queues: Vec<String> = m
        .queues
        .iter()
        .flat_map(|q| {
            let name = n.queue(&q.name);
            [queue_arn(r, account, &name), queue_arn(r, account, &format!("{name}-dlq"))]
        })
        .collect();
    let mut statements = vec![json!({
        "Effect": "Allow",
        "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
        "Resource": "*"
    })];
    let mut add = |actions: &[&str], resources: Vec<String>| {
        if !resources.is_empty() {
            statements.push(json!({ "Effect": "Allow", "Action": actions, "Resource": resources }));
        }
    };
    add(
        &["dynamodb:GetItem", "dynamodb:BatchGetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:Query", "dynamodb:TransactWriteItems", "dynamodb:ConditionCheckItem", "dynamodb:DescribeTable"],
        tables.iter().chain(&indexes).cloned().collect(),
    );
    add(&["dynamodb:DescribeStream", "dynamodb:GetRecords", "dynamodb:GetShardIterator", "dynamodb:ListStreams"], streams);
    add(&["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], objects);
    add(&["s3:ListBucket"], buckets);
    add(
        &["sqs:SendMessage", "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes", "sqs:ChangeMessageVisibility"],
        queues,
    );
    add(
        &["secretsmanager:GetSecretValue"],
        m.secrets.iter().map(|s| secret_arn_pattern(r, account, &secret_id(t, n, &s.name))).collect(),
    );
    let callees = t.deployed_callees(&m.calls);
    add(&["lambda:InvokeFunction"], callees.iter().map(|(_, c)| format!("arn:aws:lambda:{r}:{account}:function:{}", Names::new(c).function())).collect());
    add(&["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"], model_arns(t, m, account));
    json!({ "Version": "2012-10-17", "Statement": statements }).to_string()
}

/// The Bedrock models this environment chose.
fn model_arns(t: &TargetSpec, m: &ManifestSpec, account: &str) -> Vec<String> {
    let r = &t.region;
    let mut arns: Vec<String> = Vec::new();
    for model in &m.models {
        let default = m.vars.iter().find(|v| v.name == model.var).and_then(|v| v.default.as_ref());
        let Some(id) = t.vars.get(&model.var).or(default).and_then(|s| rondine::hosted::parse(s)).filter(|h| h.service == "bedrock").map(|h| h.model) else {
            continue;
        };
        match id.split_once('.') {
            // a profile sends requests to the model in one of its Regions; `global` ones also need it without a Region
            Some((area, model)) if ["eu", "us", "us-gov", "apac", "jp", "au", "ca", "global"].contains(&area) => {
                arns.push(format!("arn:aws:bedrock:{r}:{account}:inference-profile/{id}"));
                arns.push(format!("arn:aws:bedrock:*::foundation-model/{model}"));
            }
            _ => arns.push(format!("arn:aws:bedrock:{r}::foundation-model/{id}")),
        }
    }
    arns.sort();
    arns.dedup();
    arns
}

async fn wait_function(c: &Clients, name: &str) -> Result<()> {
    use aws_sdk_lambda::types::{LastUpdateStatus, State};
    for _ in 0..180 {
        let cfg = c.lambda.get_function_configuration().function_name(name).send().await.map_err(err("GetFunctionConfiguration"))?;
        let active = cfg.state() == Some(&State::Active);
        let updating = cfg.last_update_status() == Some(&LastUpdateStatus::InProgress);
        if cfg.state() == Some(&State::Failed) {
            return Err(Error::unavailable(format!("function {name} failed: {}", cfg.state_reason().unwrap_or_default())));
        }
        if active && !updating {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Err(Error::unavailable(format!("function {name} did not become active")))
}

/// The settings the function was deployed with.
const COMPUTE_TAG: &str = "rondine:compute";
const DEFAULT_MEMORY_MB: u32 = 512;
/// Always-on instances only exist for a published version, which this alias names.
const ALIAS: &str = "live";

fn compute_of(f: &aws_sdk_lambda::operation::get_function::GetFunctionOutput) -> Compute {
    Compute::from_label(f.tags.as_ref().and_then(|t| t.get(COMPUTE_TAG)).map(String::as_str))
}

async fn has_alias(c: &Clients, function: &str) -> Result<bool> {
    match c.lambda.get_alias().function_name(function).name(ALIAS).send().await {
        Ok(_) => Ok(true),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(false),
        Err(e) => Err(err("GetAlias")(e)),
    }
}

/// Sets the scaling, after the function has its new code and configuration. Whether requests should go to
/// the alias. What Rondine never set is left alone.
/// The fewest instances AWS keeps for functions without a reservation. It is 100 in accounts with the usual
/// limit, and 10 in new ones, so below 10 AWS refuses in any case.
const UNRESERVED_MIN: i64 = 10;

fn too_few_instances(setting: &str, n: u32, why: &str) -> Error {
    Error::invalid(format!(
        "AWS does not accept `{setting}({n})`: it takes these instances from the limit all functions in the Region share, and too few would remain. \
         Ask for a higher \"Concurrent executions\" of Lambda in Service Quotas, or remove `{setting}` ({why})"
    ))
}

/// The setting that takes instances from the shared limit. Always-on ones are part of the maximum if there is one.
fn takes(compute: &Compute) -> Option<(&'static str, u32)> {
    compute.max_instances.map(|n| ("max_instances", n)).or(compute.always_on.map(|n| ("always_on", n)))
}

fn check_instances(want: &Compute, had: &Compute, limit: i64, unreserved: i64) -> Result<()> {
    let Some((setting, n)) = takes(want) else { return Ok(()) };
    let had = takes(had).map_or(0, |(_, n)| n as i64);
    if n as i64 > had && unreserved + had - (n as i64) < UNRESERVED_MIN {
        return Err(too_few_instances(setting, n, &format!("the limit is {limit}, {unreserved} of them are free, and at least {UNRESERVED_MIN} must stay free")));
    }
    Ok(())
}

/// Says before anything changes that AWS will refuse the instances.
async fn instances_fit(c: &Clients, want: &Compute, had: &Compute) -> Result<()> {
    if takes(want).is_none() {
        return Ok(());
    }
    // without the permission to look, AWS answers when the setting is made
    let Ok(out) = c.lambda.get_account_settings().send().await else { return Ok(()) };
    let Some(l) = out.account_limit() else { return Ok(()) };
    match l.unreserved_concurrent_executions() {
        Some(free) => check_instances(want, had, l.concurrent_executions() as i64, free as i64),
        None => Ok(()),
    }
}

async fn ensure_compute(c: &Clients, function: &str, t: &TargetSpec, arn: &str, log: &(dyn Fn(String) + Sync)) -> Result<bool> {
    let had = function_info(c, function).await?.as_ref().map(compute_of).unwrap_or_default();
    let want = &t.compute;
    let alias = has_alias(c, function).await?;

    // always-on instances can't be more than the maximum, not even for a moment
    let shrinks = want.max_instances.is_some_and(|max| had.always_on.is_some_and(|on| on > max));
    // asked for whatever the tag says: a deployment that stopped halfway may have left paid instances
    if alias && (want.always_on.is_none() || shrinks) {
        ignore_missing(
            c.lambda.delete_provisioned_concurrency_config().function_name(function).qualifier(ALIAS).send().await,
            |e| e.is_resource_not_found_exception(),
            "DeleteProvisionedConcurrencyConfig",
        )?;
    }
    if let Some(n) = want.max_instances {
        c.lambda.put_function_concurrency().function_name(function).reserved_concurrent_executions(n as i32).send().await.map_err(|e| {
            match e.as_service_error() {
                Some(s) if s.is_invalid_parameter_value_exception() => too_few_instances("max_instances", n, s.meta().message().unwrap_or_default()),
                _ => err("PutFunctionConcurrency")(e),
            }
        })?;
        log(format!("at most {n} instances"));
    } else if had.max_instances.is_some() {
        ignore_missing(
            c.lambda.delete_function_concurrency().function_name(function).send().await,
            |e| e.is_resource_not_found_exception(),
            "DeleteFunctionConcurrency",
        )?;
        log("no maximum of instances".to_owned());
    }

    // an alias someone uses must follow the code also when nothing is always on any more
    let live = alias || want.always_on.is_some();
    if live {
        let out = c.lambda.publish_version().function_name(function).send().await.map_err(err("PublishVersion"))?;
        let version = out.version().ok_or_else(|| Error::internal("PublishVersion returned no version"))?.to_owned();
        wait_version(c, function, &version).await?;
        if alias {
            c.lambda.update_alias().function_name(function).name(ALIAS).function_version(&version).send().await.map_err(err("UpdateAlias"))?;
        } else {
            c.lambda.create_alias().function_name(function).name(ALIAS).function_version(&version).send().await.map_err(err("CreateAlias"))?;
        }
        if let Some(n) = want.always_on {
            c.lambda
                .put_provisioned_concurrency_config()
                .function_name(function)
                .qualifier(ALIAS)
                .provisioned_concurrent_executions(n as i32)
                .send()
                .await
                .map_err(|e| match e.as_service_error() {
                    Some(s) if s.is_invalid_parameter_value_exception() => too_few_instances("always_on", n, s.meta().message().unwrap_or_default()),
                    _ => err("PutProvisionedConcurrencyConfig")(e),
                })?;
            log(format!("{n} instance(s) always on; AWS takes a few minutes to start them"));
        }
        delete_old_versions(c, function, &version).await;
    }
    c.lambda.tag_resource().resource(arn).tags(COMPUTE_TAG, want.label()).send().await.map_err(err("TagResource"))?;
    Ok(live)
}

async fn wait_version(c: &Clients, function: &str, version: &str) -> Result<()> {
    use aws_sdk_lambda::types::State;
    for _ in 0..180 {
        let cfg = c.lambda.get_function_configuration().function_name(function).qualifier(version).send().await.map_err(err("GetFunctionConfiguration"))?;
        match cfg.state() {
            Some(State::Pending) => tokio::time::sleep(Duration::from_secs(1)).await,
            Some(State::Failed) => return Err(Error::unavailable(format!("version {version} failed: {}", cfg.state_reason().unwrap_or_default()))),
            _ => return Ok(()),
        }
    }
    Err(Error::unavailable(format!("version {version} did not become active")))
}

/// Published versions count against the storage for code. AWS may still move instances away from the
/// previous one, so it stays until the next deployment. Failing to delete one is no reason to stop.
async fn delete_old_versions(c: &Clients, function: &str, current: &str) {
    let mut found = Vec::new();
    let mut marker = None;
    loop {
        let Ok(page) = c.lambda.list_versions_by_function().function_name(function).set_marker(marker).send().await else { return };
        found.extend(page.versions().iter().filter_map(|v| v.version()?.parse::<u64>().ok()));
        marker = page.next_marker().map(str::to_owned);
        if marker.is_none() {
            break;
        }
    }
    found.sort_unstable();
    found.retain(|v| v.to_string() != current);
    found.pop();
    for v in found {
        let _ = c.lambda.delete_function().function_name(function).qualifier(v.to_string()).send().await;
    }
}

/// The public HTTPS endpoint; the app does its own authentication.
async fn ensure_public_url(c: &Clients, function: &str, alias: Option<&str>, log: &(dyn Fn(String) + Sync)) -> Result<String> {
    use aws_sdk_lambda::types::{FunctionUrlAuthType, InvokeMode};
    let url = match function_url_config(c, function, alias).await? {
        Some((u, true)) => u,
        Some((u, false)) => {
            c.lambda
                .update_function_url_config()
                .function_name(function)
                .set_qualifier(alias.map(str::to_owned))
                .invoke_mode(InvokeMode::ResponseStream)
                .send()
                .await
                .map_err(err("UpdateFunctionUrlConfig"))?;
            u
        }
        None => {
            let out = c
                .lambda
                .create_function_url_config()
                .function_name(function)
                .set_qualifier(alias.map(str::to_owned))
                .auth_type(FunctionUrlAuthType::None)
                .invoke_mode(InvokeMode::ResponseStream)
                .send()
                .await
                .map_err(err("CreateFunctionUrlConfig"))?;
            out.function_url().to_owned()
        }
    };
    let url_permission = c
        .lambda
        .add_permission()
        .function_name(function)
        .set_qualifier(alias.map(str::to_owned))
        .statement_id("rondine-url")
        .action("lambda:InvokeFunctionUrl")
        .principal("*")
        .function_url_auth_type(FunctionUrlAuthType::None)
        .send()
        .await;
    if let Err(e) = url_permission {
        if !e.as_service_error().is_some_and(|s| s.is_resource_conflict_exception()) {
            return Err(err("AddPermission")(e));
        }
    }
    // required for public function URLs since 2025 (lambda:InvokeFunction via the URL only)
    let invoke_permission = c
        .lambda
        .add_permission()
        .function_name(function)
        .set_qualifier(alias.map(str::to_owned))
        .statement_id("rondine-url-invoke")
        .action("lambda:InvokeFunction")
        .principal("*")
        .invoked_via_function_url(true)
        .send()
        .await;
    if let Err(e) = invoke_permission {
        if !e.as_service_error().is_some_and(|s| s.is_resource_conflict_exception()) {
            log(format!("note: could not add the InvokeFunction permission for the URL: {e:?}"));
        }
    }
    log(format!("url {url}"));
    Ok(url)
}

/// Takes the public endpoint away: callers invoke the function itself.
async fn remove_public_url(c: &Clients, function: &str, alias: Option<&str>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    if function_url_config(c, function, alias).await?.is_some() {
        c.lambda.delete_function_url_config().function_name(function).set_qualifier(alias.map(str::to_owned)).send().await.map_err(err("DeleteFunctionUrlConfig"))?;
        log("url removed (private)".to_owned());
    }
    for id in ["rondine-url", "rondine-url-invoke"] {
        ignore_missing(
            c.lambda.remove_permission().function_name(function).set_qualifier(alias.map(str::to_owned)).statement_id(id).send().await,
            |e| e.is_resource_not_found_exception(),
            "RemovePermission",
        )?;
    }
    Ok(())
}

/// Creates or updates everything the app needs on this target. Never deletes data.
pub async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact: &Artifact, log: &(dyn Fn(String) + Sync)) -> Result<Outputs> {
    use aws_sdk_lambda::primitives::Blob;
    use aws_sdk_lambda::types::{Architecture, Environment, EventSourcePosition, FunctionCode, FunctionResponseType, Runtime};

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
        log(format!("bucket {physical}"));
    }
    if let Some(a) = &t.assets {
        let physical = n.bucket(rondine::assets::BUCKET, &account, &t.region);
        let buckets = HashMap::from([(crate::bindings::env_key(rondine::assets::BUCKET), physical)]);
        let store = crate::blobs::S3BlobStore::new(c.s3.clone(), std::sync::Arc::new(crate::bindings::Bindings { buckets, ..Default::default() }));
        let new = a.publish(&store).await?;
        log(format!("static files ({} files, {new} new)", a.index.len()));
    }
    let mut queue_urls = BTreeMap::new();
    for q in &m.queues {
        let url = ensure_queue(&c.sqs, &n.queue(&q.name), &q.name, q.max_attempts, &tags).await?;
        log(format!("queue {}", n.queue(&q.name)));
        queue_urls.insert(q.name.clone(), url);
    }
    if let Some(on) = t.lock_data {
        set_data_lock(c, t, m, &account, on, log).await?;
    }
    let mut protected = false;
    for tb in &m.tables {
        protected |= backup::table(&c.ddb, &n.table(&tb.name), Protection { days: t.backup_days, lock: t.lock_data }, false).await?;
    }
    for b in m.buckets.iter().filter(|b| b.name != rondine::assets::BUCKET) {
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

    // function
    let function = n.function();
    let env = Environment::builder().set_variables(Some(function_env(t, &n, m, &account, &queue_urls))).build();
    let mut fn_tags: HashMap<String, String> = tags.pairs("function").into_iter().collect();
    fn_tags.insert("rondine:code".into(), artifact.hash.clone());
    if let Some(f) = function_info(c, &function).await? {
        if f.configuration().and_then(|c| c.state()) == Some(&aws_sdk_lambda::types::State::Failed) {
            ignore_missing(c.lambda.delete_function().function_name(&function).send().await, |e| e.is_resource_not_found_exception(), "DeleteFunction")?;
            log(format!("function {function} was in a failed state; recreating it"));
        }
    }
    match function_info(c, &function).await? {
        None => {
            // IAM is eventually consistent: a new role may not be assumable for a few seconds
            let mut attempt = 0;
            loop {
                let res = c
                    .lambda
                    .create_function()
                    .function_name(&function)
                    .runtime(Runtime::Providedal2023)
                    .architectures(Architecture::Arm64)
                    .handler("bootstrap")
                    .role(&role)
                    .code(FunctionCode::builder().zip_file(Blob::new(artifact.zip.clone())).build())
                    .timeout(FUNCTION_TIMEOUT_SECS)
                    .memory_size(t.compute.memory_mb.unwrap_or(DEFAULT_MEMORY_MB) as i32)
                    .environment(env.clone())
                    .set_tags(Some(fn_tags.clone()))
                    .send()
                    .await;
                match res {
                    Ok(_) => break,
                    Err(e) if attempt < 20 && e.as_service_error().is_some_and(|s| s.is_invalid_parameter_value_exception()) => {
                        attempt += 1;
                        tokio::time::sleep(Duration::from_secs(3)).await;
                    }
                    Err(e) => return Err(err("CreateFunction")(e)),
                }
            }
            log(format!("function {function} (created)"));
        }
        Some(f) => {
            let deployed = f.tags.as_ref().and_then(|t| t.get("rondine:code")).cloned();
            let had = compute_of(&f);
            wait_function(c, &function).await?;
            if deployed.as_deref() != Some(artifact.hash.as_str()) {
                c.lambda
                    .update_function_code()
                    .function_name(&function)
                    .zip_file(Blob::new(artifact.zip.clone()))
                    .architectures(Architecture::Arm64)
                    .send()
                    .await
                    .map_err(err("UpdateFunctionCode"))?;
                wait_function(c, &function).await?;
                log(format!("function {function} (new code)"));
            }
            c.lambda
                .update_function_configuration()
                .function_name(&function)
                .role(&role)
                .environment(env)
                .timeout(FUNCTION_TIMEOUT_SECS)
                // left alone if Rondine never set it
                .set_memory_size(t.compute.memory_mb.or(had.memory_mb.map(|_| DEFAULT_MEMORY_MB)).map(|m| m as i32))
                .send()
                .await
                .map_err(err("UpdateFunctionConfiguration"))?;
            let arn = f.configuration().and_then(|c| c.function_arn()).unwrap_or_default().to_owned();
            c.lambda.tag_resource().resource(arn).set_tags(Some(fn_tags)).send().await.map_err(err("TagResource"))?;
        }
    }
    wait_function(c, &function).await?;
    let function_arn = function_info(c, &function)
        .await?
        .and_then(|f| f.configuration().and_then(|c| c.function_arn()).map(str::to_owned))
        .ok_or_else(|| Error::internal("function has no ARN"))?;

    let url = if t.private {
        if has_alias(c, &function).await? {
            remove_public_url(c, &function, Some(ALIAS), log).await?;
        }
        remove_public_url(c, &function, None, log).await?;
        ensure_compute(c, &function, t, &function_arn, log).await?;
        None
    } else {
        let url = ensure_public_url(c, &function, None, log).await?;
        match ensure_compute(c, &function, t, &function_arn, log).await? {
            // the first address keeps working
            true => Some(ensure_public_url(c, &function, Some(ALIAS), log).await?),
            false => Some(url),
        }
    };

    // event sources
    let existing = mappings(c, &function).await?;
    let mut wanted = BTreeSet::new();
    for table in m.change_handlers.iter().map(|h| h.table.clone()).collect::<BTreeSet<_>>() {
        let arn = stream_arn(c, &n.table(&table)).await?.ok_or_else(|| Error::internal(format!("table {table} has no stream")))?;
        if !existing.contains_key(&arn) {
            c.lambda
                .create_event_source_mapping()
                .function_name(&function)
                .event_source_arn(&arn)
                .starting_position(EventSourcePosition::TrimHorizon)
                .batch_size(100)
                .maximum_retry_attempts(5)
                .function_response_types(FunctionResponseType::ReportBatchItemFailures)
                .send()
                .await
                .map_err(err("CreateEventSourceMapping"))?;
            log(format!("trigger change feed of {table}"));
        }
        wanted.insert(arn);
    }
    for q in m.message_handlers.iter().map(|h| h.queue.clone()).collect::<BTreeSet<_>>() {
        let arn = queue_arn(&t.region, &account, &n.queue(&q));
        if !existing.contains_key(&arn) {
            c.lambda
                .create_event_source_mapping()
                .function_name(&function)
                .event_source_arn(&arn)
                .batch_size(10)
                .function_response_types(FunctionResponseType::ReportBatchItemFailures)
                .send()
                .await
                .map_err(err("CreateEventSourceMapping"))?;
            log(format!("trigger queue {q}"));
        }
        wanted.insert(arn);
    }
    for (arn, uuid) in existing.iter().filter(|(a, _)| !wanted.contains(*a)) {
        c.lambda.delete_event_source_mapping().uuid(uuid).send().await.map_err(err("DeleteEventSourceMapping"))?;
        log(format!("removed trigger {arn}"));
    }

    // schedules
    apply_schedules(c, t, &n, m, &tags, &function_arn, log).await?;
    Ok(Outputs { url })
}

/// EventBridge Scheduler's answer while a new role is not assumable yet; other validation errors
/// are permanent.
fn role_not_ready(e: &aws_sdk_scheduler::operation::create_schedule::CreateScheduleError) -> bool {
    use aws_sdk_scheduler::operation::create_schedule::CreateScheduleError::ValidationException;
    matches!(e, ValidationException(v) if v.message().contains("assume the role"))
}

async fn apply_schedules(
    c: &Clients,
    t: &TargetSpec,
    n: &Names,
    m: &ManifestSpec,
    tags: &Tags,
    function_arn: &str,
    log: &(dyn Fn(String) + Sync),
) -> Result<()> {
    use aws_sdk_scheduler::types::{FlexibleTimeWindow, FlexibleTimeWindowMode, RetryPolicy, Target};
    let group = n.schedule_group();
    let want = desired_schedules(m, t);
    let have = group_schedules(c, &group).await?;
    if want.is_empty() && have.is_none() {
        return Ok(());
    }
    if have.is_none() {
        let mut req = c.scheduler.create_schedule_group().name(&group);
        for (k, v) in tags.pairs("schedules") {
            req = req.tags(build(aws_sdk_scheduler::types::Tag::builder().key(k).value(v).build())?);
        }
        req.send().await.map_err(err("CreateScheduleGroup"))?;
    }
    let have = have.unwrap_or_default();
    let policy = json!({
        "Version": "2012-10-17",
        "Statement": [{ "Effect": "Allow", "Action": "lambda:InvokeFunction", "Resource": function_arn }]
    })
    .to_string();
    let role = ensure_role(c, &n.scheduler_role(), SCHEDULER_TRUST, &policy, tags, "schedules").await?;
    for s in &want {
        let name = n.schedule(&s.name);
        let expr = to_aws_cron(&s.cron)?;
        let target = build(
            Target::builder()
                .arn(function_arn)
                .role_arn(&role)
                .input(tick_input(&s.name))
                .retry_policy(RetryPolicy::builder().maximum_retry_attempts(3).build())
                .build(),
        )?;
        let window = build(FlexibleTimeWindow::builder().mode(FlexibleTimeWindowMode::Off).build())?;
        match have.get(&name) {
            None => {
                // IAM is eventually consistent: a new role may not be assumable for a few seconds
                let mut attempt = 0;
                loop {
                    let res = c
                        .scheduler
                        .create_schedule()
                        .name(&name)
                        .group_name(&group)
                        .schedule_expression(&expr)
                        .schedule_expression_timezone("UTC")
                        .flexible_time_window(window.clone())
                        .target(target.clone())
                        .send()
                        .await;
                    match res {
                        Ok(_) => break,
                        // created by an earlier attempt whose response was lost: fine
                        Err(e) if attempt > 0 && e.as_service_error().is_some_and(|s| s.is_conflict_exception()) => break,
                        Err(e) if attempt < 20 && e.as_service_error().is_some_and(role_not_ready) => {
                            attempt += 1;
                            tokio::time::sleep(Duration::from_secs(3)).await;
                        }
                        Err(e) => return Err(err("CreateSchedule")(e)),
                    }
                }
                log(format!("schedule {name} {expr}"));
            }
            Some(e) if e != &expr => {
                c.scheduler
                    .update_schedule()
                    .name(&name)
                    .group_name(&group)
                    .schedule_expression(&expr)
                    .schedule_expression_timezone("UTC")
                    .flexible_time_window(window)
                    .target(target)
                    .send()
                    .await
                    .map_err(err("UpdateSchedule"))?;
                log(format!("schedule {name} {expr} (updated)"));
            }
            Some(_) => {}
        }
    }
    for name in have.keys().filter(|h| !want.iter().any(|s| &n.schedule(&s.name) == *h)) {
        c.scheduler.delete_schedule().group_name(&group).name(name).send().await.map_err(err("DeleteSchedule"))?;
        log(format!("removed schedule {name}"));
    }
    Ok(())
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
fn ignore_missing<T, E: aws_sdk_lambda::error::ProvideErrorMetadata + std::fmt::Debug, R>(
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

async fn delete_role(c: &Clients, name: &str, t: &TargetSpec) -> Result<bool> {
    let Some((_, tags)) = role_arn(c, name).await? else { return Ok(false) };
    check_owner("IAM role", name, &tags, t)?;
    let _ = c.iam.delete_role_policy().role_name(name).policy_name("rondine").send().await;
    ignore_missing(c.iam.delete_role().role_name(name).send().await, |e| e.is_no_such_entity_exception(), "DeleteRole")?;
    Ok(true)
}

/// Removes the function and everything around it. Tables, buckets, queues and secrets are kept
/// unless `delete_data` is set. Only resources tagged for this app, env and target are touched.
pub async fn down(c: &Clients, t: &TargetSpec, m: &ManifestSpec, delete_data: bool, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let account = identity(c, t).await?;
    if delete_data {
        let locked = data_resources(c, t, m, &account).await?.iter().any(DataResource::locked);
        check_unlocked(t, locked)?;
    }
    let n = Names::new(t);

    let group = n.schedule_group();
    if let Some(have) = group_schedules(c, &group).await? {
        for name in have.keys() {
            ignore_missing(
                c.scheduler.delete_schedule().group_name(&group).name(name).send().await,
                |e| e.is_resource_not_found_exception(),
                "DeleteSchedule",
            )?;
        }
        ignore_missing(
            c.scheduler.delete_schedule_group().name(&group).send().await,
            |e| e.is_resource_not_found_exception(),
            "DeleteScheduleGroup",
        )?;
        log(format!("schedules {group}"));
    }
    if delete_role(c, &n.scheduler_role(), t).await? {
        log(format!("role {}", n.scheduler_role()));
    }
    let function = n.function();
    if let Some(f) = function_info(c, &function).await? {
        check_owner("function", &function, &f.tags.clone().unwrap_or_default(), t)?;
        for uuid in mappings(c, &function).await?.values() {
            ignore_missing(
                c.lambda.delete_event_source_mapping().uuid(uuid).send().await,
                |e| e.is_resource_not_found_exception(),
                "DeleteEventSourceMapping",
            )?;
        }
        let _ = c.lambda.delete_function_url_config().function_name(&function).send().await;
        ignore_missing(
            c.lambda.delete_function().function_name(&function).send().await,
            |e| e.is_resource_not_found_exception(),
            "DeleteFunction",
        )?;
        log(format!("function {function}"));
    }
    if delete_role(c, &n.role(), t).await? {
        log(format!("role {}", n.role()));
    }
    if !delete_data {
        return Ok(());
    }
    if logs::delete(c, &logs::group(&n)).await? {
        log(format!("logs {} (deleted)", logs::group(&n)));
    }
    // the original tables and every restored copy
    let original = Names::new(&TargetSpec { data: None, ..t.clone() });
    let copies: Vec<(String, bool)> = restore::copy_tables(c, t).await?.into_iter().map(|(_, name, _)| (name, true)).collect();
    for (physical, copy) in m.tables.iter().map(|tb| (original.table(&tb.name), false)).chain(copies) {
        if let Ok(d) = c.ddb.describe_table().table_name(&physical).send().await {
            let arn = d.table().and_then(|t| t.table_arn()).unwrap_or_default().to_owned();
            check_owner("table", &physical, &table_tags(c, &arn).await?, t)?;
            if copy {
                // `up` only takes the protection off the tables in use
                backup::table(&c.ddb, &physical, Protection { days: None, lock: Some(false) }, false).await?;
            }
            ignore_missing(
                c.ddb.delete_table().table_name(&physical).send().await,
                |e| e.is_resource_not_found_exception(),
                "DeleteTable",
            )?;
            log(format!("table {physical} (data deleted)"));
        }
    }
    for b in &m.buckets {
        let physical = n.bucket(&b.name, &account, &t.region);
        if c.s3.head_bucket().bucket(&physical).send().await.is_err() {
            continue;
        }
        check_owner("bucket", &physical, &bucket_tags(c, &physical).await?, t)?;
        loop {
            let page = c.s3.list_objects_v2().bucket(&physical).send().await.map_err(err("ListObjectsV2"))?;
            let keys: Vec<_> = page
                .contents()
                .iter()
                .filter_map(|o| o.key())
                .map(|k| aws_sdk_s3::types::ObjectIdentifier::builder().key(k).build())
                .collect::<std::result::Result<_, _>>()
                .map_err(|e| Error::internal(e.to_string()))?;
            if keys.is_empty() {
                break;
            }
            let delete = build(aws_sdk_s3::types::Delete::builder().set_objects(Some(keys)).build())?;
            c.s3.delete_objects().bucket(&physical).delete(delete).send().await.map_err(err("DeleteObjects"))?;
        }
        backup::empty_versions(&c.s3, &physical).await?;
        c.s3.delete_bucket().bucket(&physical).send().await.map_err(err("DeleteBucket"))?;
        log(format!("bucket {physical} (data deleted)"));
    }
    for q in &m.queues {
        for name in [n.queue(&q.name), format!("{}-dlq", n.queue(&q.name))] {
            if let Some(url) = existing_queue_url(c, &name).await? {
                check_owner("queue", &name, &queue_tags(c, &url).await?, t)?;
                c.sqs.delete_queue().queue_url(url).send().await.map_err(err("DeleteQueue"))?;
                log(format!("queue {name} (messages deleted)"));
            }
        }
    }
    for s in m.secrets.iter().filter(|s| !t.secret_refs.contains_key(&s.name)) {
        let id = n.secret(&s.name);
        let d = match c.secrets.describe_secret().secret_id(&id).send().await {
            Ok(d) => d,
            Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => continue,
            Err(e) => return Err(err("DescribeSecret")(e)),
        };
        let tags = d.tags().iter().filter_map(|t| Some((t.key()?.to_owned(), t.value()?.to_owned()))).collect();
        check_owner("secret", &id, &tags, t)?;
        // at once: a secret waiting to be deleted would block the next `rondine secret set`
        ignore_missing(
            c.secrets.delete_secret().secret_id(&id).force_delete_without_recovery(true).send().await,
            |e| e.is_resource_not_found_exception(),
            "DeleteSecret",
        )?;
        log(format!("secret {id} (deleted)"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instances_must_fit_in_the_shared_limit() {
        let c = |max_instances, always_on| Compute { max_instances, always_on, ..Default::default() };
        let none = c(None, None);
        // a new account
        assert!(check_instances(&c(None, Some(1)), &none, 10, 10).unwrap_err().message().contains("always_on(1)"));
        assert!(check_instances(&c(Some(5), Some(1)), &none, 10, 10).unwrap_err().message().contains("max_instances(5)"));
        assert!(check_instances(&none, &none, 10, 10).is_ok());
        // the usual limit
        assert!(check_instances(&c(Some(20), Some(1)), &none, 1000, 1000).is_ok());
        // what the app already has counts, and taking fewer is always fine
        assert!(check_instances(&c(Some(20), None), &c(Some(15), None), 30, 15).is_ok());
        assert!(check_instances(&c(Some(21), None), &c(Some(15), None), 30, 15).is_err());
        assert!(check_instances(&c(Some(10), None), &c(Some(15), None), 20, 5).is_ok());
    }

    fn spec(env: &str) -> TargetSpec {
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
            compute: Default::default(),
        }
    }

    #[test]
    fn only_an_unready_role_is_retried() {
        use aws_sdk_scheduler::operation::create_schedule::CreateScheduleError;
        use aws_sdk_scheduler::types::error::ValidationException;
        let e = |m: &str| CreateScheduleError::ValidationException(ValidationException::builder().message(m).build().unwrap());
        assert!(role_not_ready(&e("The execution role you provide must allow AWS EventBridge Scheduler to assume the role.")));
        assert!(!role_not_ready(&e("Invalid Schedule Expression")));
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

    #[test]
    fn schedules_follow_the_leader() {
        let m = ManifestSpec {
            app: "orders".into(),
            tables: vec![],
            buckets: vec![],
            queues: vec![],
            change_handlers: vec![],
            message_handlers: vec![],
            schedules: vec![
                ScheduleSpec { name: "once".into(), cron: "0 3 * * *".into(), run: "once_globally".into() },
                ScheduleSpec { name: "everywhere".into(), cron: "0 4 * * *".into(), run: "every_region".into() },
            ],
            vars: vec![],
            secrets: vec![],
            calls: vec![],
            models: vec![],
        };
        let mut t = spec("prod");
        assert_eq!(desired_schedules(&m, &t).len(), 2);
        t.leader = false;
        let names: Vec<&str> = desired_schedules(&m, &t).iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["everywhere"]);
    }

    #[test]
    fn calls_are_limited_to_the_declared_apps() {
        use serde_json::Value;
        let mut t = spec("prod");
        let m = |calls: Value| {
            ManifestSpec::from_json(&json!({ "app": "orders", "tables": [], "buckets": [], "queues": [], "change_handlers": [], "message_handlers": [], "schedules": [], "calls": calls })).unwrap()
        };
        let n = Names::new(&t);
        assert!(!function_policy(&t, &n, &m(json!([])), "111").contains("InvokeFunction"));
        t.callees.insert("email".into(), rondine::calls::Callee { env: Some("shared".into()), target: Some("main".into()), ..Default::default() });
        t.callees.insert("rates".into(), rondine::calls::Callee { url: Some("https://rates.example.com".into()), ..Default::default() });
        let m = m(json!(["billing", "email", "rates"]));
        let policy: Value = serde_json::from_str(&function_policy(&t, &n, &m, "111")).unwrap();
        let invoke = policy["Statement"].as_array().unwrap().iter().find(|s| s["Action"][0] == "lambda:InvokeFunction").unwrap();
        let arn = |f: &str| format!("arn:aws:lambda:{}:111:function:{f}", t.region);
        assert_eq!(invoke["Resource"], json!([arn("billing-prod-aws-eu"), arn("email-shared-main")]));
        let calls: Value = serde_json::from_str(&function_env(&t, &n, &m, "111", &BTreeMap::new())[rondine::calls::CALLS_VAR]).unwrap();
        assert_eq!(calls, json!({ "billing": "lambda:billing-prod-aws-eu", "email": "lambda:email-shared-main", "rates": "https://rates.example.com" }));
    }

    #[test]
    fn only_the_chosen_models_are_allowed() {
        let mut t = spec("prod");
        let m = ManifestSpec::from_json(&json!({
            "app": "orders", "tables": [], "buckets": [], "queues": [], "change_handlers": [], "message_handlers": [], "schedules": [],
            "vars": [{ "name": "MODEL_A", "default": "bedrock:openai.gpt-oss-20b-1:0" }, { "name": "MODEL_B", "default": "anthropic:claude-opus-5-6" }],
            "models": [{ "var": "MODEL_A", "key": null }, { "var": "MODEL_B", "key": "K" }],
        }))
        .unwrap();
        let r = t.region.clone();
        assert_eq!(model_arns(&t, &m, "111"), [format!("arn:aws:bedrock:{r}::foundation-model/openai.gpt-oss-20b-1:0")]);
        t.vars.insert("MODEL_A".into(), "openai:other".into());
        assert!(!function_policy(&t, &Names::new(&t), &m, "111").contains("bedrock"));
        t.vars.insert("MODEL_B".into(), "bedrock:eu.anthropic.claude-opus-5-5".into());
        let profile = ["arn:aws:bedrock:*::foundation-model/anthropic.claude-opus-5-5".to_owned(), format!("arn:aws:bedrock:{r}:111:inference-profile/eu.anthropic.claude-opus-5-5")];
        assert_eq!(model_arns(&t, &m, "111"), profile);
    }

    #[test]
    fn vars_and_secret_references_reach_the_function() {
        use super::super::spec::{SecretSpec, VarSpec};
        let mut t = spec("prod");
        t.vars.insert("SUPPORT_EMAIL".into(), "help@acme.com".into());
        t.secret_refs.insert("STRIPE_KEY".into(), "arn:aws:secretsmanager:eu-west-1:1:secret:stripe-AbCdEf".into());
        let m = ManifestSpec {
            app: "orders".into(),
            tables: vec![super::super::TableSpec { name: "orders".into(), indexes: vec![] }],
            buckets: vec![],
            queues: vec![],
            change_handlers: vec![],
            message_handlers: vec![],
            schedules: vec![],
            vars: vec![
                VarSpec { name: "SUPPORT_EMAIL".into(), default: None },
                VarSpec { name: "FOOTER".into(), default: Some("thanks".into()) },
            ],
            secrets: vec![SecretSpec { name: "WEBHOOK_TOKEN".into() }, SecretSpec { name: "STRIPE_KEY".into() }],
            calls: vec![],
            models: vec![],
        };
        let n = Names::new(&t);
        let env = function_env(&t, &n, &m, "111", &BTreeMap::new());
        assert_eq!(env["SUPPORT_EMAIL"], "help@acme.com");
        assert_eq!(env["FOOTER"], "thanks");
        assert_eq!(env["RONDINE_SECRET_WEBHOOK_TOKEN"], "rondine/orders-prod-aws-eu/WEBHOOK_TOKEN");
        assert!(env["RONDINE_SECRET_STRIPE_KEY"].starts_with("arn:"));
        assert!(!env.values().any(|v| v.contains("help@acme.com") && v.starts_with("arn")), "no values leak into refs");
        let policy = function_policy(&t, &n, &m, "111");
        // every DynamoDB call the runtime makes; emulators don't enforce IAM, so only this catches a gap
        for action in ["GetItem", "BatchGetItem", "PutItem", "UpdateItem", "Query"] {
            assert!(policy.contains(&format!("\"dynamodb:{action}\"")), "missing {action}: {policy}");
        }
        assert!(policy.contains("secret:rondine/orders-prod-aws-eu/WEBHOOK_TOKEN-??????"), "{policy}");
    }
}

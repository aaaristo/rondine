//! The reconciler for one GCP target: read what exists, compare with what the app needs,
//! and apply idempotent steps in dependency order (re-run to finish after a failure).

use super::restore;
use super::iam::{self, has_member, grant, revoke, Member, PolicyApi};
use super::image::{self, ContainerImage};
use super::spec::{ManifestSpec, Names, ScheduleSpec, TargetSpec};
use super::{
    api_err, check_owner, delete, ensure_bucket, ensure_subscription, ensure_topic, labels_in_description, labels_of, list_all, object,
    wait_op, Labels, PushTarget, SubscriptionSpec,
};
use crate::bindings::env_key;
use crate::docs::{idx_pk, idx_sk, BODY, EXP, PK, SK};
use crate::events::{CHANGE_PATH, QUEUE_PATH, TICK_PATH};
use crate::outbox::{lease_collection, COMMIT_TS, EXPIRES, SEQ, TABLE};
use crate::rest::{enc, ApiError, Rest, TokenSource};
use base64::Engine;
use rondine::compute::Compute;
use rondine::cors::{ALLOWED_ORIGINS_VAR, PREFLIGHT_MAX_AGE_SECS};
use rondine::{Error, Result};
use reqwest::Method;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// APIs a rondine service uses.
pub const REQUIRED_APIS: &[&str] = &[
    "run.googleapis.com",
    "firestore.googleapis.com",
    "pubsub.googleapis.com",
    "storage.googleapis.com",
    "cloudscheduler.googleapis.com",
    "cloudtasks.googleapis.com",
    "secretmanager.googleapis.com",
    "eventarc.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "artifactregistry.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "logging.googleapis.com",
    "monitoring.googleapis.com",
];

/// Needed for models on Vertex AI only.
const MODELS_API: &str = "aiplatform.googleapis.com";
/// Google's own roles for models include far more, such as deleting data sets.
const MODELS_ROLE: &str = "rondineModels";
const MODELS_PERMISSION: &str = "aiplatform.endpoints.predict";

fn models_role(x: &Target<'_>) -> String {
    format!("projects/{}/roles/{MODELS_ROLE}", x.project)
}

/// Whether this environment chose a model on Vertex AI.
fn uses_vertex(t: &TargetSpec, m: &ManifestSpec) -> bool {
    m.models.iter().any(|model| {
        let default = m.vars.iter().find(|v| v.name == model.var).and_then(|v| v.default.as_ref());
        let setting = t.vars.get(&model.var).or(default);
        setting.and_then(|s| rondine::hosted::parse(s)).is_some_and(|h| h.service == "vertex")
    })
}

fn required_apis(t: &TargetSpec, m: &ManifestSpec) -> Vec<&'static str> {
    REQUIRED_APIS.iter().copied().chain(uses_vertex(t, m).then_some(MODELS_API)).collect()
}

/// API base URLs (overridable, e.g. for a recording proxy).
#[derive(Debug, Clone)]
pub struct Apis {
    pub resourcemanager: String,
    pub serviceusage: String,
    pub iam: String,
    pub firestore: String,
    pub storage: String,
    pub pubsub: String,
    pub run: String,
    pub scheduler: String,
    pub tasks: String,
    pub secretmanager: String,
    pub eventarc: String,
    pub artifactregistry: String,
    pub logging: String,
    pub monitoring: String,
}

impl Default for Apis {
    fn default() -> Self {
        let g = |s: &str| format!("https://{s}.googleapis.com");
        Apis {
            resourcemanager: g("cloudresourcemanager"),
            serviceusage: g("serviceusage"),
            iam: g("iam"),
            firestore: g("firestore"),
            storage: g("storage"),
            pubsub: g("pubsub"),
            run: g("run"),
            scheduler: g("cloudscheduler"),
            tasks: g("cloudtasks"),
            secretmanager: g("secretmanager"),
            eventarc: g("eventarc"),
            artifactregistry: g("artifactregistry"),
            logging: g("logging"),
            monitoring: g("monitoring"),
        }
    }
}

/// REST access to one project, with the deployer's credentials.
#[derive(Clone)]
pub struct Clients {
    pub rest: Rest,
    pub apis: Apis,
}

impl Clients {
    /// `auth`: [`super::gcloud_token`], [`super::adc_token`] or any other source.
    pub fn new(auth: Arc<dyn TokenSource>) -> Self {
        Clients { rest: Rest::new(auth).retrying(Duration::from_secs(2)), apis: Apis::default() }
    }
}

/// The container image to deploy.
pub struct Artifact {
    pub image: ContainerImage,
    /// SHA-256 of the executable; its first 40 hex digits are the `rondine-code` label.
    pub hash: String,
}

impl Artifact {
    /// Builds the image for a static linux/amd64 executable.
    pub fn from_binary(binary: &[u8]) -> Result<Self> {
        Ok(Artifact { image: image::build(binary)?, hash: crate::rest::sha256_hex(binary) })
    }
}

/// Label values hold at most 63 characters.
fn code_label(hash: &str) -> String {
    hash.chars().take(40).collect()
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
    /// The project id.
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
    /// The pinned image reference that was deployed.
    pub image: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct Status {
    pub account: String,
    pub deployed: bool,
    pub code: Option<String>,
    pub last_modified: Option<String>,
    pub url: Option<String>,
}

/// Whether a secret exists and holds an enabled version; never reads the value.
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

// ------------------------------------------------------------------ the target

/// Everything derived from the target and the project: names, emails, URLs.
pub(crate) struct Target<'a> {
    pub t: &'a TargetSpec,
    pub n: Names,
    pub project: String,
    pub number: String,
}

impl Target<'_> {
    /// Another app in the same project, for its names and address.
    pub(super) fn beside<'t>(&self, t: &'t TargetSpec) -> Target<'t> {
        Target { t, n: Names::new(t), project: self.project.clone(), number: self.number.clone() }
    }

    fn email(&self, account_id: &str) -> String {
        format!("{account_id}@{}.iam.gserviceaccount.com", self.project)
    }
    pub fn runtime_email(&self) -> String {
        self.email(&self.n.runtime_account())
    }
    pub fn events_email(&self) -> String {
        self.email(&self.n.events_account())
    }
    pub fn pubsub_agent(&self) -> String {
        format!("service-{}@gcp-sa-pubsub.iam.gserviceaccount.com", self.number)
    }
    /// Cloud Run's deterministic URL, known before the service exists.
    pub fn service_url(&self) -> String {
        format!("https://{}-{}.{}.run.app", self.n.service(), self.number, self.t.region)
    }
    fn location(&self) -> String {
        format!("projects/{}/locations/{}", self.project, self.t.region)
    }
    pub fn service_name(&self) -> String {
        format!("{}/services/{}", self.location(), self.n.service())
    }
    pub fn topic(&self, queue: &str) -> String {
        format!("projects/{}/topics/{}", self.project, self.n.topic(queue))
    }
    pub fn dead_letter_topic(&self, queue: &str) -> String {
        format!("projects/{}/topics/{}", self.project, self.n.dead_letter_topic(queue))
    }
    pub fn subscription(&self, queue: &str) -> String {
        format!("projects/{}/subscriptions/{}", self.project, self.n.subscription(queue))
    }
    pub fn dead_letter_subscription(&self, queue: &str) -> String {
        format!("projects/{}/subscriptions/{}", self.project, self.n.dead_letter_subscription(queue))
    }
    pub fn tasks_queue(&self) -> String {
        format!("{}/queues/{}", self.location(), self.n.tasks_queue())
    }
    pub fn job(&self, schedule: &str) -> String {
        format!("{}/jobs/{}", self.location(), self.n.job(schedule))
    }
    pub fn repository(&self) -> String {
        format!("{}/repositories/{}", self.location(), self.n.repository())
    }
    pub fn bucket(&self, logical: &str) -> String {
        self.n.bucket(logical, &self.project, &self.t.region)
    }
    pub(super) fn database(&self) -> String {
        format!("projects/{}/databases/{}", self.project, self.n.database())
    }
    /// The secret (`projects/p/secrets/s`) and version a declared secret resolves to.
    pub fn secret(&self, name: &str) -> (String, String) {
        match self.t.secret_refs.get(name) {
            Some(r) if r.starts_with("projects/") => match r.split_once("/versions/") {
                Some((secret, _)) => (secret.to_owned(), r.clone()),
                None => (r.clone(), format!("{r}/versions/latest")),
            },
            Some(id) => {
                let s = format!("projects/{}/secrets/{id}", self.project);
                (s.clone(), format!("{s}/versions/latest"))
            }
            None => {
                let s = format!("projects/{}/secrets/{}", self.project, self.n.secret(name));
                (s.clone(), format!("{s}/versions/latest"))
            }
        }
    }
}

/// Resolves the project and checks that the credentials can use it. Refuses otherwise.
pub(super) async fn identity<'a>(c: &Clients, t: &'a TargetSpec) -> Result<Target<'a>> {
    let project = t.project()?.to_owned();
    let url = format!("{}/v1/projects/{}", c.apis.resourcemanager, enc(&project));
    let p = match c.rest.get(&url).await {
        Ok(p) => p,
        Err(e) if e.status == 401 || e.status == 0 && e.code == "UNAUTHENTICATED" => {
            return Err(Error::unavailable(format!("not signed in to Google Cloud; run `rondine login`: {e}")))
        }
        Err(e) if e.status == 403 || e.status == 404 => {
            return Err(Error::invalid(format!(
                "the signed-in Google account cannot access project `{project}`, which target `{}` deploys to; refusing to continue ({e})",
                t.target
            )))
        }
        Err(e) => return Err(api_err("get project")(e)),
    };
    if p["projectId"].as_str() != Some(project.as_str()) {
        return Err(Error::invalid(format!("credentials resolved project {}, not `{project}`; refusing to continue", p["projectId"])));
    }
    if p["lifecycleState"].as_str().is_some_and(|s| s != "ACTIVE") {
        return Err(Error::invalid(format!("project `{project}` is {}; refusing to continue", p["lifecycleState"])));
    }
    let number = p["projectNumber"].as_str().ok_or_else(|| Error::internal("project has no number"))?.to_owned();
    Ok(Target { t, n: Names::new(t), project, number })
}

pub(crate) fn desired_schedules<'a>(m: &'a ManifestSpec, t: &TargetSpec) -> Vec<&'a ScheduleSpec> {
    m.schedules.iter().filter(|s| s.run == "every_region" || t.leader).collect()
}

/// The service's environment: the bindings contract plus variables. Secrets are references
/// (version resource names), never values.
pub(crate) fn service_env(x: &Target<'_>, m: &ManifestSpec) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    let mut set = |k: String, v: String| {
        env.insert(k, v);
    };
    let t = x.t;
    set("RONDINE_REGION".into(), t.target.clone());
    set("RONDINE_TARGET".into(), t.target.clone());
    set("RONDINE_GCP_PROJECT".into(), x.project.clone());
    if uses_vertex(t, m) {
        set("RONDINE_GCP_LOCATION".into(), t.region.clone());
    }
    set("RONDINE_FIRESTORE_DATABASE".into(), x.n.database());
    for tb in &m.tables {
        set(format!("RONDINE_TABLE_{}", env_key(&tb.name)), x.n.collection(&tb.name));
    }
    for b in &m.buckets {
        set(format!("RONDINE_BUCKET_{}", env_key(&b.name)), x.bucket(&b.name));
    }
    for q in &m.queues {
        set(format!("RONDINE_QUEUE_{}", env_key(&q.name)), x.topic(&q.name));
        set(format!("RONDINE_DEADLETTER_{}", env_key(&q.name)), x.dead_letter_topic(&q.name));
    }
    if !m.queues.is_empty() {
        set("RONDINE_TASKS_QUEUE".into(), x.tasks_queue());
    }
    let changes = m.change_tables();
    if !changes.is_empty() {
        set("RONDINE_OUTBOX".into(), x.n.outbox());
        set("RONDINE_CHANGE_TABLES".into(), changes.join(","));
    }
    set("RONDINE_OPERATE".into(), x.n.operate());
    for s in &m.secrets {
        set(format!("RONDINE_SECRET_{}", s.name), x.secret(&s.name).1);
    }
    set("RONDINE_SERVICE_URL".into(), x.service_url());
    set("RONDINE_SERVICE_ACCOUNT".into(), x.runtime_email());
    set("RONDINE_EVENTS_INVOKER".into(), x.events_email());
    set("RONDINE_EVENTS_AUDIENCE".into(), x.service_url());
    for v in &m.vars {
        if let Some(value) = t.vars.get(&v.name).or(v.default.as_ref()) {
            set(v.name.clone(), value.clone());
        }
    }
    for name in rondine::log::SETTINGS {
        if let Some(value) = t.vars.get(name) {
            set(name.into(), value.clone());
        }
    }
    if t.private {
        set(rondine::calls::PRIVATE_VAR.into(), "1".into());
    }
    let of = |app: &str, at: &rondine::calls::Callee| x.beside(&t.callee(app, at)).service_url();
    if let Some(v) = rondine::calls::addresses(&m.calls, &t.callees, |app, at| format!("run:{}", of(app, at))) {
        set(rondine::calls::CALLS_VAR.into(), v);
    }
    if let Some(a) = &t.assets {
        set(rondine::assets::ASSETS_VAR.into(), a.id.clone());
    }
    if !t.allowed_origins.is_empty() {
        set(ALLOWED_ORIGINS_VAR.into(), t.allowed_origins.join(" "));
    }
    env
}

/// A Firestore composite index rondine needs.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct IndexDef {
    pub collection_group: String,
    /// `(field, "ASCENDING" | "DESCENDING")`; `__name__` follows implicitly.
    pub fields: Vec<(String, &'static str)>,
}

/// Composite indexes: partition queries (`pk ==`, ordered by `sk`, both directions), each
/// declared index likewise, and the outbox's per-partition commit order.
pub fn desired_indexes(m: &ManifestSpec, n: &Names) -> Vec<IndexDef> {
    let mut out = Vec::new();
    let pair = |cg: &str, pk: String, sk: String, dir: &'static str| IndexDef {
        collection_group: cg.to_owned(),
        fields: vec![(pk, "ASCENDING"), (sk, dir)],
    };
    for tb in &m.tables {
        let cg = n.collection(&tb.name);
        for dir in ["ASCENDING", "DESCENDING"] {
            out.push(pair(&cg, PK.into(), SK.into(), dir));
            for ix in &tb.indexes {
                out.push(pair(&cg, idx_pk(&ix.name), idx_sk(&ix.name), dir));
            }
        }
    }
    if !m.change_handlers.is_empty() {
        out.push(IndexDef {
            collection_group: n.outbox(),
            fields: [TABLE, PK, COMMIT_TS, SEQ].iter().map(|f| (f.to_string(), "ASCENDING")).collect(),
        });
    }
    out
}

/// Field configs: `(collection group, field, what)`: TTL policies and indexing exemptions.
fn desired_fields(m: &ManifestSpec, n: &Names) -> Vec<(String, &'static str, FieldConfig)> {
    let mut out = Vec::new();
    for tb in &m.tables {
        let cg = n.collection(&tb.name);
        out.push((cg.clone(), EXP, FieldConfig::Ttl));
        out.push((cg, BODY, FieldConfig::NoIndex));
    }
    if !m.change_handlers.is_empty() {
        out.push((n.outbox(), EXPIRES, FieldConfig::Ttl));
        out.push((n.outbox(), BODY, FieldConfig::NoIndex));
        out.push((lease_collection(&n.outbox()), EXPIRES, FieldConfig::Ttl));
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FieldConfig {
    Ttl,
    NoIndex,
}

/// One IAM binding rondine needs.
#[derive(Debug, Clone)]
pub(crate) struct Grant {
    pub api: PolicyApi,
    pub role: String,
    pub member: Member,
    pub what: String,
}

/// Every IAM binding, each on the narrowest resource GCP allows.
pub(crate) fn desired_grants(c: &Clients, x: &Target<'_>, m: &ManifestSpec) -> Vec<Grant> {
    let a = &c.apis;
    let runtime = Member::ServiceAccount(x.runtime_email());
    let events = Member::ServiceAccount(x.events_email());
    let pubsub = Member::ServiceAccount(x.pubsub_agent());
    let mut g = Vec::new();
    let mut add = |api: PolicyApi, role: &str, member: &Member, what: String| {
        g.push(Grant { api, role: role.to_owned(), member: member.clone(), what });
    };
    let project = PolicyApi::Methods { resource_url: format!("{}/v1/projects/{}", a.resourcemanager, x.project) };
    let sa = |email: String| PolicyApi::Methods { resource_url: format!("{}/v1/projects/{}/serviceAccounts/{email}", a.iam, x.project) };

    // Firestore has no per-collection IAM; the database is the narrowest scope
    add(project.clone(), "roles/datastore.user", &runtime, "Firestore access".into());
    if uses_vertex(x.t, m) {
        // there is no IAM on single models
        add(project.clone(), &models_role(x), &runtime, "models on Vertex AI".into());
    }
    // signed URLs: signBlob for itself
    add(sa(x.runtime_email()), "roles/iam.serviceAccountTokenCreator", &runtime, "URL signing".into());
    if !m.change_handlers.is_empty() {
        add(project, "roles/eventarc.eventReceiver", &events, "Eventarc deliveries".into());
    }
    for b in &m.buckets {
        let url = format!("{}/storage/v1/b/{}", a.storage, x.bucket(&b.name));
        add(PolicyApi::Storage { bucket_url: url }, "roles/storage.objectAdmin", &runtime, format!("bucket {}", b.name));
    }
    let consumed: BTreeSet<&str> = m.consumed_queues().iter().map(|q| q.name.as_str()).collect();
    for q in &m.queues {
        let topic = PolicyApi::ReadWithGet { resource_url: format!("{}/v1/{}", a.pubsub, x.topic(&q.name)) };
        let dlq = PolicyApi::ReadWithGet { resource_url: format!("{}/v1/{}", a.pubsub, x.dead_letter_topic(&q.name)) };
        add(topic, "roles/pubsub.publisher", &runtime, format!("queue {}", q.name));
        add(dlq.clone(), "roles/pubsub.publisher", &runtime, format!("dead letters of {}", q.name));
        if consumed.contains(q.name.as_str()) {
            // Pub/Sub's own dead-lettering needs to publish there and to ack the original
            add(dlq, "roles/pubsub.publisher", &pubsub, format!("dead letters of {}", q.name));
            let sub = PolicyApi::ReadWithGet { resource_url: format!("{}/v1/{}", a.pubsub, x.subscription(&q.name)) };
            add(sub, "roles/pubsub.subscriber", &pubsub, format!("subscription {}", q.name));
        }
    }
    if !m.queues.is_empty() {
        let queue = PolicyApi::Methods { resource_url: format!("{}/v2/{}", a.tasks, x.tasks_queue()) };
        add(queue, "roles/cloudtasks.enqueuer", &runtime, "delayed messages".into());
        // tasks carry the event invoker's OIDC token
        add(sa(x.events_email()), "roles/iam.serviceAccountUser", &runtime, "delayed messages".into());
    }
    if !consumed.is_empty() {
        // push subscriptions mint the invoker's OIDC token (needed in older projects)
        add(sa(x.events_email()), "roles/iam.serviceAccountTokenCreator", &pubsub, "push authentication".into());
    }
    for s in &m.secrets {
        let api = PolicyApi::ReadWithGet { resource_url: format!("{}/v1/{}", a.secretmanager, x.secret(&s.name).0) };
        add(api, "roles/secretmanager.secretAccessor", &runtime, format!("secret {}", s.name));
    }
    let service = PolicyApi::ReadWithGet { resource_url: format!("{}/v2/{}", a.run, x.service_name()) };
    // public: the app authenticates its own users; internal deliveries are verified in-process
    if !x.t.private {
        add(service.clone(), "roles/run.invoker", &Member::AllUsers, "public endpoint".into());
    }
    for (app, at) in x.t.deployed_callees(&m.calls) {
        let api = PolicyApi::ReadWithGet { resource_url: format!("{}/v2/{}", a.run, x.beside(&at).service_name()) };
        add(api, "roles/run.invoker", &runtime, format!("calls to {app}"));
    }
    add(service, "roles/run.invoker", &events, "event deliveries".into());
    g
}

/// The settings the service was deployed with.
const COMPUTE_LABEL: &str = "rondine-compute";

/// CPUs and memory: Cloud Run wants more CPUs with more memory.
fn size(memory_mb: u32) -> (&'static str, String) {
    let cpu = match memory_mb {
        0..=4096 => "1",
        4097..=8192 => "2",
        8193..=16_384 => "4",
        16_385..=24_576 => "6",
        _ => "8",
    };
    (cpu, format!("{memory_mb}Mi"))
}

fn service_body(x: &Target<'_>, m: &ManifestSpec, image: &str, code: &str) -> Value {
    let env: Vec<Value> = service_env(x, m).into_iter().map(|(k, v)| json!({ "name": k, "value": v })).collect();
    let mut labels = Labels::of(x.t).pairs("service");
    labels.push(("rondine-code".into(), code_label(code)));
    labels.push((COMPUTE_LABEL.into(), x.t.compute.label()));
    let (cpu, memory) = size(x.t.compute.memory_mb.unwrap_or(512));
    let mut scaling = Map::new();
    if let Some(n) = x.t.compute.max_instances {
        scaling.insert("maxInstanceCount".into(), json!(n));
    }
    if let Some(n) = x.t.compute.always_on {
        scaling.insert("minInstanceCount".into(), json!(n));
    }
    json!({
        "labels": object(labels),
        "ingress": "INGRESS_TRAFFIC_ALL",
        "template": {
            "serviceAccount": x.runtime_email(),
            // streaming responses last up to the portable 14 minutes; buffered requests are
            // cut at their own deadline by the service itself
            "timeout": "900s",
            "maxInstanceRequestConcurrency": x.t.compute.requests_per_instance.unwrap_or(80),
            "scaling": scaling,
            "containers": [{
                "image": image,
                "env": env,
                "ports": [{ "containerPort": 8080 }],
                "resources": { "limits": { "cpu": cpu, "memory": memory } },
            }],
        },
    })
}

fn job_body(x: &Target<'_>, s: &ScheduleSpec) -> Value {
    json!({
        "name": x.job(&s.name),
        "description": Labels::of(x.t).description(&format!("schedule-{}", s.name)),
        "schedule": s.cron,
        "timeZone": "Etc/UTC",
        "httpTarget": {
            "uri": format!("{}{TICK_PATH}{}", x.service_url(), enc(&s.name)),
            "httpMethod": "POST",
            "oidcToken": { "serviceAccountEmail": x.events_email(), "audience": x.service_url() },
        },
        "retryConfig": { "retryCount": 3, "minBackoffDuration": "10s", "maxBackoffDuration": "300s" },
        // a scheduled run may take the portable 14 minutes (the Cloud Run timeout is 900 s)
        "attemptDeadline": "900s",
    })
}

fn trigger_body(x: &Target<'_>, location: &str) -> Value {
    json!({
        "name": format!("projects/{}/locations/{location}/triggers/{}", x.project, x.n.trigger()),
        "eventFilters": [
            { "attribute": "type", "value": "google.cloud.firestore.document.v1.created" },
            { "attribute": "database", "value": x.n.database() },
            { "attribute": "document", "value": format!("{}/{{id}}", x.n.outbox()), "operator": "match-path-pattern" },
        ],
        "destination": { "cloudRun": { "service": x.n.service(), "region": x.t.region, "path": CHANGE_PATH } },
        "serviceAccount": x.events_email(),
        // the only format Firestore events come in; the service just reads the headers
        "eventDataContentType": "application/protobuf",
        "labels": Labels::of(x.t).json("changes"),
    })
}

fn push_target(x: &Target<'_>, queue: &str) -> PushTarget {
    PushTarget {
        endpoint: format!("{}{QUEUE_PATH}{}", x.service_url(), enc(queue)),
        service_account: x.events_email(),
        audience: x.service_url(),
    }
}

/// The 5 cron fields Cloud Scheduler takes as-is (unix cron, `Etc/UTC`).
fn check_cron(expr: &str) -> Result<()> {
    if expr.split_whitespace().count() != 5 {
        return Err(Error::invalid(format!("cron `{expr}` must have 5 fields")));
    }
    Ok(())
}

// ------------------------------------------------------------------ reads

/// The resource, or `None` if it does not exist. In a new project most APIs are still disabled,
/// so nothing of theirs can exist.
pub(super) async fn get_opt(c: &Clients, url: &str, what: &str) -> Result<Option<Value>> {
    match c.rest.get_opt(url).await {
        Err(e) if e.is_api_disabled() => Ok(None),
        r => r.map_err(api_err(what)),
    }
}

async fn enabled_apis(c: &Clients, x: &Target<'_>) -> Result<BTreeSet<String>> {
    let url = format!("{}/v1/projects/{}/services?filter=state:ENABLED&pageSize=200", c.apis.serviceusage, x.number);
    let list = list_all(&c.rest, &url, "services").await.map_err(api_err("list enabled APIs"))?;
    Ok(list.iter().filter_map(|s| s["config"]["name"].as_str().map(str::to_owned)).collect())
}

async fn service_account(c: &Clients, x: &Target<'_>, email: &str) -> Result<Option<Value>> {
    get_opt(c, &format!("{}/v1/projects/{}/serviceAccounts/{email}", c.apis.iam, x.project), "get service account").await
}

pub(super) async fn database(c: &Clients, x: &Target<'_>) -> Result<Option<Value>> {
    get_opt(c, &format!("{}/v1/{}", c.apis.firestore, x.database()), "get Firestore database").await
}

fn index_fields(ix: &Value) -> Vec<(String, String)> {
    ix["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| f["fieldPath"] != "__name__")
        .map(|f| (f["fieldPath"].as_str().unwrap_or_default().to_owned(), f["order"].as_str().unwrap_or_default().to_owned()))
        .collect()
}

/// The composite indexes of one collection group. Firestore lists those of the whole database
/// whatever collection group is asked for, so the others are left out here.
async fn indexes_of(c: &Clients, x: &Target<'_>, cg: &str) -> Result<Vec<Value>> {
    let url = format!("{}/v1/{}/collectionGroups/{}/indexes", c.apis.firestore, x.database(), enc(cg));
    let list = list_all(&c.rest, &url, "indexes").await.map_err(api_err("list Firestore indexes"))?;
    let own = format!("/collectionGroups/{cg}/indexes/");
    Ok(list.into_iter().filter(|ix| ix["name"].as_str().is_some_and(|n| n.contains(&own))).collect())
}

async fn existing_indexes(c: &Clients, x: &Target<'_>, cg: &str) -> Result<Vec<Vec<(String, String)>>> {
    let list = indexes_of(c, x, cg).await?;
    Ok(list.iter().filter(|ix| ix["state"] != "NEEDS_REPAIR").map(index_fields).collect())
}

async fn field_config(c: &Clients, x: &Target<'_>, cg: &str, field: &str) -> Result<Option<Value>> {
    let url = format!("{}/v1/{}/collectionGroups/{}/fields/{field}", c.apis.firestore, x.database(), enc(cg));
    get_opt(c, &url, "get Firestore field").await
}

fn field_ok(cfg: Option<&Value>, want: FieldConfig) -> bool {
    match (cfg, want) {
        (Some(f), FieldConfig::Ttl) => f["ttlConfig"]["state"].is_string(),
        (Some(f), FieldConfig::NoIndex) => {
            // Google leaves out fields that are false or empty
            f["indexConfig"].is_object() && f["indexConfig"]["usesAncestorConfig"] != true && f["indexConfig"]["indexes"].as_array().is_none_or(Vec::is_empty)
        }
        (None, _) => false,
    }
}

async fn service_exists(c: &Clients, name: &str) -> Result<bool> {
    Ok(get_opt(c, &format!("{}/v2/{name}", c.apis.run), "get Cloud Run service").await?.is_some())
}

async fn run_service(c: &Clients, x: &Target<'_>) -> Result<Option<Value>> {
    get_opt(c, &format!("{}/v2/{}", c.apis.run, x.service_name()), "get Cloud Run service").await
}

fn env_of(service: &Value) -> BTreeMap<String, String> {
    service["template"]["containers"][0]["env"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|e| Some((e["name"].as_str()?.to_owned(), e["value"].as_str().unwrap_or_default().to_owned())))
        .collect()
}

/// Our scheduler jobs (by name prefix), name → job.
async fn our_jobs(c: &Clients, x: &Target<'_>) -> Result<BTreeMap<String, Value>> {
    let url = format!("{}/v1/{}/jobs", c.apis.scheduler, x.location());
    let list = match list_all(&c.rest, &url, "jobs").await {
        Ok(l) => l,
        Err(e) if e.status == 403 || e.status == 404 => Vec::new(), // API not enabled yet
        Err(e) => return Err(api_err("list scheduler jobs")(e)),
    };
    let prefix = format!("{}/jobs/{}-", x.location(), x.n.base);
    Ok(list.into_iter().filter_map(|j| Some((j["name"].as_str()?.to_owned(), j.clone()))).filter(|(n, _)| n.starts_with(&prefix)).collect())
}

/// Whether the trigger watches the database in use.
fn watches(trigger: &Value, x: &Target<'_>) -> bool {
    let filters = trigger["eventFilters"].as_array().cloned().unwrap_or_default();
    filters.iter().any(|f| f["attribute"] == "database" && f["value"] == x.n.database())
}

async fn trigger_location(c: &Clients, x: &Target<'_>) -> Result<String> {
    // Firestore triggers live where the database is (a region or a multi-region like nam5)
    Ok(database(c, x).await?.and_then(|d| d["locationId"].as_str().map(str::to_owned)).unwrap_or_else(|| x.t.region.clone()))
}

fn trigger_url(c: &Clients, x: &Target<'_>, location: &str) -> String {
    format!("{}/v1/projects/{}/locations/{location}/triggers/{}", c.apis.eventarc, x.project, x.n.trigger())
}

async fn secret_has_version(c: &Clients, secret: &str) -> Result<bool> {
    let url = format!("{}/v1/{secret}/versions?filter=state:ENABLED&pageSize=1", c.apis.secretmanager);
    match c.rest.get(&url).await {
        Ok(v) => Ok(v["versions"].as_array().is_some_and(|a| !a.is_empty())),
        Err(e) if e.is_not_found() => Ok(false),
        Err(e) => Err(api_err("list secret versions")(e)),
    }
}

// ------------------------------------------------------------------ plan

/// Reads the target's project and compares it with what the app needs. Read-only.
pub async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact_hash: Option<&str>) -> Result<Plan> {
    let x = identity(c, t).await?;
    let mut steps = Vec::new();
    for s in &m.schedules {
        check_cron(&s.cron)?;
    }

    let enabled = enabled_apis(c, &x).await?;
    for api in required_apis(t, m).into_iter().filter(|a| !enabled.contains(*a)) {
        steps.push(step("api", api, api, Change::Create));
    }

    for (role, email) in [("runtime", x.runtime_email()), ("events", x.events_email())] {
        match service_account(c, &x, &email).await? {
            Some(sa) => {
                check_owner("service account", &email, &labels_in_description(sa["description"].as_str().unwrap_or_default()), t)?;
                steps.push(step("service account", role, &email, Change::Keep));
            }
            None => steps.push(step("service account", role, &email, Change::Create)),
        }
    }

    if uses_vertex(t, m) {
        let change = if usable(models_role_now(c, &x).await?.as_ref()) { Change::Keep } else { Change::Create };
        steps.push(step("role", "models", &models_role(&x), change));
    }

    let db = database(c, &x).await?;
    match &db {
        Some(d) if d["type"] != "FIRESTORE_NATIVE" => {
            return Err(Error::invalid(format!("project `{}` has a Firestore database in {} mode; rondine needs Native mode", x.project, d["type"])))
        }
        Some(d) => {
            steps.push(step("database", "documents", &x.n.database(), Change::Keep));
            if !missing_protection(t, d).is_empty() {
                steps.push(step("backups", "documents", &x.n.database(), Change::Update("backups and deletion protection".into())));
            }
        }
        None => steps.push(step("database", "documents", &x.n.database(), Change::Create)),
    }
    // indexes and field configs per collection group
    let indexes = desired_indexes(m, &x.n);
    let fields = desired_fields(m, &x.n);
    let groups: BTreeSet<&str> = indexes.iter().map(|i| i.collection_group.as_str()).chain(fields.iter().map(|f| f.0.as_str())).collect();
    for cg in groups {
        if db.is_none() {
            steps.push(step("collection", cg, cg, Change::Create));
            continue;
        }
        let have = existing_indexes(c, &x, cg).await?;
        let mut missing = Vec::new();
        for ix in indexes.iter().filter(|i| i.collection_group == cg) {
            let want: Vec<(String, String)> = ix.fields.iter().map(|(f, d)| (f.clone(), d.to_string())).collect();
            if !have.contains(&want) {
                missing.push(format!("index ({})", ix.fields.iter().map(|(f, d)| format!("{f} {}", d[..3].to_lowercase())).collect::<Vec<_>>().join(", ")));
            }
        }
        for (_, field, cfg) in fields.iter().filter(|f| f.0 == cg) {
            if !field_ok(field_config(c, &x, cg, field).await?.as_ref(), *cfg) {
                missing.push(match cfg {
                    FieldConfig::Ttl => format!("TTL on {field}"),
                    FieldConfig::NoIndex => format!("no index on {field}"),
                });
            }
        }
        let change = if missing.is_empty() { Change::Keep } else { Change::Update(missing.join(", ")) };
        steps.push(step("collection", cg, cg, change));
    }

    for b in &m.buckets {
        let physical = x.bucket(&b.name);
        match get_opt(c, &format!("{}/storage/v1/b/{physical}", c.apis.storage), "get bucket").await? {
            Some(v) => {
                check_owner("bucket", &physical, &labels_of(&v), t)?;
                let change = if cors_of(&v) == wanted_cors(t) { Change::Keep } else { Change::Update("websites that may use presigned URLs".into()) };
                steps.push(step("bucket", &b.name, &physical, change));
            }
            None => steps.push(step("bucket", &b.name, &physical, Change::Create)),
        }
    }

    let consumed: BTreeSet<String> = m.consumed_queues().iter().map(|q| q.name.clone()).collect();
    for q in &m.queues {
        for (logical, topic) in [(q.name.clone(), x.topic(&q.name)), (format!("{}-dlq", q.name), x.dead_letter_topic(&q.name))] {
            match get_opt(c, &format!("{}/v1/{topic}", c.apis.pubsub), "get topic").await? {
                Some(v) => {
                    check_owner("topic", &topic, &labels_of(&v), t)?;
                    steps.push(step("topic", &logical, &topic, Change::Keep));
                }
                None => steps.push(step("topic", &logical, &topic, Change::Create)),
            }
        }
        let mut subs = vec![(format!("{}-dlq", q.name), SubscriptionSpec::dead_letters(&x.dead_letter_subscription(&q.name), &x.dead_letter_topic(&q.name)))];
        if consumed.contains(&q.name) {
            let spec = SubscriptionSpec::queue(&x.subscription(&q.name), &x.topic(&q.name), &x.dead_letter_topic(&q.name), q.max_attempts, Some(push_target(&x, &q.name)));
            subs.push((q.name.clone(), spec));
        }
        for (logical, spec) in subs {
            let change = match get_opt(c, &format!("{}/v1/{}", c.apis.pubsub, spec.name), "get subscription").await? {
                Some(v) => {
                    check_owner("subscription", &spec.name, &labels_of(&v), t)?;
                    let diff = spec.differences(&v);
                    if diff.is_empty() { Change::Keep } else { Change::Update(diff.join(", ")) }
                }
                None => Change::Create,
            };
            steps.push(step("subscription", &logical, &spec.name, change));
        }
        if q.max_attempts > 100 {
            steps.push(step("subscription", &q.name, &x.subscription(&q.name), Change::Attention("Pub/Sub dead-letters after at most 100 attempts".into())));
        }
    }
    if !m.queues.is_empty() {
        let q = x.tasks_queue();
        let change = if get_opt(c, &format!("{}/v2/{q}", c.apis.tasks), "get Cloud Tasks queue").await?.is_some() { Change::Keep } else { Change::Create };
        steps.push(step("tasks queue", "delayed messages", &q, change));
    }

    for s in &m.secrets {
        let (secret, _) = x.secret(&s.name);
        let referenced = t.secret_refs.contains_key(&s.name);
        let change = match get_opt(c, &format!("{}/v1/{secret}", c.apis.secretmanager), "get secret").await? {
            Some(v) => {
                if !referenced {
                    check_owner("secret", &secret, &labels_of(&v), t)?;
                }
                if secret_has_version(c, &secret).await? {
                    Change::Keep
                } else {
                    Change::Attention(format!("no value yet: rondine secret set {} {}", t.env, s.name))
                }
            }
            None if referenced => Change::Attention("the referenced secret does not exist".into()),
            None => Change::Create,
        };
        steps.push(step("secret", &s.name, &secret, change));
    }

    let repo = x.repository();
    let change = if get_opt(c, &format!("{}/v1/{repo}", c.apis.artifactregistry), "get repository").await?.is_some() { Change::Keep } else { Change::Create };
    steps.push(step("repository", "images", &repo, change));

    let service = run_service(c, &x).await?;
    match &service {
        None => steps.push(step("service", "app", &x.service_name(), Change::Create)),
        Some(s) => {
            check_owner("Cloud Run service", &x.service_name(), &labels_of(s), t)?;
            let deployed = labels_of(s).get("rondine-code").cloned();
            let failed = s["terminalCondition"]["state"] == "CONDITION_FAILED";
            let had = Compute::from_label(labels_of(s).get(COMPUTE_LABEL).map(String::as_str));
            let change = if failed {
                Change::Update("the last revision failed; it will be redeployed".into())
            } else if artifact_hash.is_some_and(|h| Some(code_label(h)) != deployed) {
                Change::Update(t.compute.new_code(&had))
            } else if let Some(changes) = t.compute.changes_from(&had) {
                Change::Update(changes)
            } else if env_of(s) != service_env(&x, m) {
                Change::Update("configuration".into())
            } else {
                Change::Keep
            };
            steps.push(step("service", "app", &x.service_name(), change));
        }
    }

    if !m.change_handlers.is_empty() {
        let location = trigger_location(c, &x).await?;
        let url = trigger_url(c, &x, &location);
        let change = match get_opt(c, &url, "get Eventarc trigger").await? {
            Some(v) => {
                check_owner("trigger", &x.n.trigger(), &labels_of(&v), t)?;
                if watches(&v, &x) { Change::Keep } else { Change::Update("watch the other database".into()) }
            }
            None => Change::Create,
        };
        steps.push(step("trigger", "change feed", &x.n.trigger(), change));
    }

    let have = our_jobs(c, &x).await?;
    let want = desired_schedules(m, t);
    for s in &want {
        let name = x.job(&s.name);
        let change = match have.get(&name) {
            None => Change::Create,
            Some(j) => {
                check_owner("scheduler job", &name, &labels_in_description(j["description"].as_str().unwrap_or_default()), t)?;
                if j["schedule"] != s.cron.as_str() {
                    Change::Update(format!("{} → {}", j["schedule"].as_str().unwrap_or("?"), s.cron))
                } else if j["httpTarget"]["uri"] != job_body(&x, s)["httpTarget"]["uri"] {
                    Change::Update("target".into())
                } else {
                    Change::Keep
                }
            }
        };
        steps.push(step("schedule", &s.name, &name, change));
    }
    for name in have.keys().filter(|h| !want.iter().any(|s| &x.job(&s.name) == *h)) {
        steps.push(step("schedule", "no longer declared", name, Change::Delete));
    }

    // orphans: topics that are ours by name and labels but no longer declared
    let declared: BTreeSet<String> = m.queues.iter().flat_map(|q| [x.topic(&q.name), x.dead_letter_topic(&q.name)]).collect();
    let prefix = format!("projects/{}/topics/{}-", x.project, x.n.base);
    if enabled.contains("pubsub.googleapis.com") {
        let topics = list_all(&c.rest, &format!("{}/v1/projects/{}/topics", c.apis.pubsub, x.project), "topics").await.map_err(api_err("list topics"))?;
        for tp in topics {
            let name = tp["name"].as_str().unwrap_or_default();
            if name.starts_with(&prefix) && !declared.contains(name) && check_owner("topic", name, &labels_of(&tp), t).is_ok() {
                steps.push(step("topic", "no longer declared", name, Change::Orphan));
            }
        }
    }

    // who may reach the service, and which services it may call
    let invokers = |name: String| PolicyApi::ReadWithGet { resource_url: format!("{}/v2/{name}", c.apis.run) };
    if run_service(c, &x).await?.is_some() {
        let public = has_member(&iam::read(&c.rest, &invokers(x.service_name()), "read service access").await?, "roles/run.invoker", &Member::AllUsers);
        if public == t.private {
            let to = if t.private { "remove public access" } else { "allow public access" };
            steps.push(step("access", "service", &x.n.service(), Change::Update(to.into())));
        }
    }
    let runtime = Member::ServiceAccount(x.runtime_email());
    for (app, at) in t.deployed_callees(&m.calls) {
        let other = x.beside(&at);
        let change = if !service_exists(c, &other.service_name()).await? {
            Change::Attention("not deployed; deploy that app first".into())
        } else if has_member(&iam::read(&c.rest, &invokers(other.service_name()), "read service access").await?, "roles/run.invoker", &runtime) {
            Change::Keep
        } else {
            Change::Create
        };
        steps.push(step("call", &app, &other.n.service(), change));
    }

    if let Some(change) = lock_change(t.lock_data, is_locked(repository_labels(c, &x).await?.as_ref())) {
        steps.push(step("lock", "data", &x.n.base, change));
    }
    Ok(Plan { account: x.project.clone(), steps })
}

// ------------------------------------------------------------------ apply

async fn create(c: &Clients, url: &str, body: &Value, what: &str) -> Result<Option<Value>> {
    match c.rest.post(url, body).await {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.is_conflict() => Ok(None), // exists (concurrently, or from an earlier attempt)
        Err(e) => Err(api_err(what)(e)),
    }
}

async fn ensure_service_account(c: &Clients, x: &Target<'_>, role: &str, display: &str) -> Result<String> {
    let id = if role == "runtime" { x.n.runtime_account() } else { x.n.events_account() };
    let email = x.email(&id);
    match service_account(c, x, &email).await? {
        Some(sa) => check_owner("service account", &email, &labels_in_description(sa["description"].as_str().unwrap_or_default()), x.t)?,
        None => {
            let body = json!({
                "accountId": id,
                "serviceAccount": { "displayName": display, "description": Labels::of(x.t).description(role) },
            });
            create(c, &format!("{}/v1/projects/{}/serviceAccounts", c.apis.iam, x.project), &body, "create service account").await?;
        }
    }
    Ok(email)
}

/// What is missing on the database: backups (always 7 days here) and deletion protection. Both are
/// only ever turned on, because other apps in the project share the database.
fn missing_protection(t: &TargetSpec, db: &Value) -> Vec<(&'static str, &'static str)> {
    let mut out = Vec::new();
    if t.backup_days.is_some_and(|d| d > 0) && db["pointInTimeRecoveryEnablement"] != "POINT_IN_TIME_RECOVERY_ENABLED" {
        out.push(("pointInTimeRecoveryEnablement", "POINT_IN_TIME_RECOVERY_ENABLED"));
    }
    if t.lock_data == Some(true) && db["deleteProtectionState"] != "DELETE_PROTECTION_ENABLED" {
        out.push(("deleteProtectionState", "DELETE_PROTECTION_ENABLED"));
    }
    out
}

async fn protect_database(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let db = database(c, x).await?.unwrap_or(Value::Null);
    let missing = missing_protection(x.t, &db);
    if missing.is_empty() {
        return Ok(());
    }
    let mask = missing.iter().map(|(k, _)| *k).collect::<Vec<_>>().join(",");
    let body: serde_json::Map<String, Value> = missing.iter().map(|(k, v)| ((*k).to_owned(), json!(v))).collect();
    let url = format!("{}/v1/{}?updateMask={mask}", c.apis.firestore, x.database());
    let op = c.rest.json(Method::PATCH, &url, Some(&Value::Object(body))).await.map_err(api_err("protect the Firestore database"))?;
    wait_op(&c.rest, &format!("{}/v1", c.apis.firestore), op, "protect the Firestore database").await?;
    log("backups and deletion protection".into());
    Ok(())
}

/// How many seconds a bucket keeps deleted and overwritten files, if that is too short.
fn longer_soft_delete(t: &TargetSpec, bucket: &Value) -> Option<u64> {
    let want = t.backup_days.filter(|d| *d > 0)? as u64 * 86_400;
    let have = &bucket["softDeletePolicy"]["retentionDurationSeconds"];
    let have = have.as_u64().or_else(|| have.as_str().and_then(|s| s.parse().ok())).unwrap_or(0);
    (have < want).then_some(want)
}

async fn ensure_database(c: &Clients, x: &Target<'_>) -> Result<()> {
    if database(c, x).await?.is_some() {
        return Ok(());
    }
    let url = format!("{}/v1/projects/{}/databases?databaseId=(default)", c.apis.firestore, x.project);
    let body = json!({ "type": "FIRESTORE_NATIVE", "locationId": x.t.region, "concurrencyMode": "OPTIMISTIC" });
    if let Some(op) = create(c, &url, &body, "create Firestore database").await? {
        wait_op(&c.rest, &format!("{}/v1", c.apis.firestore), op, "create Firestore database").await?;
    }
    Ok(())
}

async fn ensure_collections(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let base = format!("{}/v1", c.apis.firestore);
    let mut ops = Vec::new();
    let indexes = desired_indexes(m, &x.n);
    let groups: BTreeSet<String> = indexes.iter().map(|i| i.collection_group.clone()).collect();
    for cg in &groups {
        let have = existing_indexes(c, x, cg).await?;
        for ix in indexes.iter().filter(|i| &i.collection_group == cg) {
            let want: Vec<(String, String)> = ix.fields.iter().map(|(f, d)| (f.clone(), d.to_string())).collect();
            if have.contains(&want) {
                continue;
            }
            let fields: Vec<Value> = ix.fields.iter().map(|(f, d)| json!({ "fieldPath": f, "order": d })).collect();
            let url = format!("{base}/{}/collectionGroups/{}/indexes", x.database(), enc(cg));
            if let Some(op) = create(c, &url, &json!({ "queryScope": "COLLECTION", "fields": fields }), "create Firestore index").await? {
                ops.push(op);
            }
            log(format!("index {cg} ({})", ix.fields.iter().map(|f| f.0.as_str()).collect::<Vec<_>>().join(", ")));
        }
    }
    // each takes 5 to 10 minutes, even on an empty database, but Firestore runs them side by side
    for (cg, field, cfg) in desired_fields(m, &x.n) {
        if field_ok(field_config(c, x, &cg, field).await?.as_ref(), cfg) {
            continue;
        }
        let (mask, body) = match cfg {
            FieldConfig::Ttl => ("ttlConfig", json!({ "ttlConfig": {} })),
            FieldConfig::NoIndex => ("indexConfig", json!({ "indexConfig": { "indexes": [] } })),
        };
        let url = format!("{base}/{}/collectionGroups/{}/fields/{field}?updateMask={mask}", x.database(), enc(&cg));
        let op = c.rest.json(Method::PATCH, &url, Some(&body)).await.map_err(api_err("configure Firestore field"))?;
        match cfg {
            // only cleans up: expired documents are hidden by the app itself
            FieldConfig::Ttl => log(format!("TTL policy {cg}.{field} (active in about 10 minutes)")),
            FieldConfig::NoIndex => {
                ops.push(op);
                log(format!("index exemption {cg}.{field}"));
            }
        }
    }
    // queries fail until their indexes are built
    if !ops.is_empty() {
        log("waiting for Firestore to build the indexes (can take 10 minutes)".into());
    }
    for op in ops {
        wait_op(&c.rest, &base, op, "set up Firestore indexes").await?;
    }
    Ok(())
}

async fn ensure_tasks_queue(c: &Clients, x: &Target<'_>) -> Result<()> {
    let name = x.tasks_queue();
    if get_opt(c, &format!("{}/v2/{name}", c.apis.tasks), "get Cloud Tasks queue").await?.is_some() {
        return Ok(());
    }
    let body = json!({
        "name": name,
        "retryConfig": { "maxAttempts": 100, "maxRetryDuration": "86400s", "minBackoff": "1s", "maxBackoff": "300s" },
    });
    let made = create(c, &format!("{}/v2/{}/queues", c.apis.tasks, x.location()), &body, "create Cloud Tasks queue").await;
    made.map_err(|e| match e.message().contains("existed too recently") {
        true => Error::invalid(format!(
            "Google Cloud keeps the name of a deleted tasks queue for about 7 days, and `{}` was deleted recently. Try again later, or give the environment or the target another name",
            x.n.tasks_queue()
        )),
        false => e,
    })?;
    Ok(())
}

async fn ensure_secret(c: &Clients, x: &Target<'_>, name: &str) -> Result<()> {
    let (secret, _) = x.secret(name);
    match get_opt(c, &format!("{}/v1/{secret}", c.apis.secretmanager), "get secret").await? {
        Some(v) => check_owner("secret", &secret, &labels_of(&v), x.t),
        None => {
            let id = x.n.secret(name);
            let url = format!("{}/v1/projects/{}/secrets?secretId={}", c.apis.secretmanager, x.project, enc(&id));
            let body = json!({ "replication": { "automatic": {} }, "labels": Labels::of(x.t).json(&name.to_lowercase()) });
            create(c, &url, &body, "create secret").await?;
            Ok(())
        }
    }
}

/// The data lock is a label on the image repository, which a plain `down` leaves behind
/// (Firestore collections have no labels).
const LOCK_LABEL: &str = "rondine-data-lock";

pub(super) async fn repository_labels(c: &Clients, x: &Target<'_>) -> Result<Option<HashMap<String, String>>> {
    let url = format!("{}/v1/{}", c.apis.artifactregistry, x.repository());
    Ok(get_opt(c, &url, "get repository").await?.map(|v| labels_of(&v)))
}

fn is_locked(labels: Option<&HashMap<String, String>>) -> bool {
    labels.is_some_and(|l| l.get(LOCK_LABEL).is_some_and(|v| v == "true"))
}

/// Whether the data lock is on in the cloud, whatever the deploy crate says now.
pub async fn data_locked(c: &Clients, t: &TargetSpec, _: &ManifestSpec) -> Result<bool> {
    let x = identity(c, t).await?;
    Ok(is_locked(repository_labels(c, &x).await?.as_ref()))
}

async fn set_data_lock(c: &Clients, x: &Target<'_>, on: bool, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let mut labels = repository_labels(c, x).await?.unwrap_or_default();
    if is_locked(Some(&labels)) == on {
        return Ok(());
    }
    labels.remove(LOCK_LABEL);
    if on {
        labels.insert(LOCK_LABEL.to_owned(), "true".to_owned());
    }
    let url = format!("{}/v1/{}?updateMask=labels", c.apis.artifactregistry, x.repository());
    c.rest.json(Method::PATCH, &url, Some(&json!({ "labels": labels }))).await.map_err(api_err("set the data lock"))?;
    log(format!("data lock {}", if on { "on" } else { "off" }));
    Ok(())
}

/// Uploading static files needs no presigned URLs.
struct NoSigner;

#[async_trait::async_trait]
impl crate::sign::Signer for NoSigner {
    async fn email(&self) -> Result<String> {
        Err(Error::internal("no signer while deploying"))
    }
    async fn sign(&self, _: &[u8]) -> Result<Vec<u8>> {
        Err(Error::internal("no signer while deploying"))
    }
}

async fn ensure_repository(c: &Clients, x: &Target<'_>) -> Result<()> {
    let repo = x.repository();
    match get_opt(c, &format!("{}/v1/{repo}", c.apis.artifactregistry), "get repository").await? {
        Some(v) => check_owner("repository", &repo, &labels_of(&v), x.t),
        None => {
            let url = format!("{}/v1/{}/repositories?repositoryId={}", c.apis.artifactregistry, x.location(), x.n.repository());
            let body = json!({ "format": "DOCKER", "labels": Labels::of(x.t).json("images"), "description": "rondine service images" });
            if let Some(op) = create(c, &url, &body, "create repository").await? {
                wait_op(&c.rest, &format!("{}/v1", c.apis.artifactregistry), op, "create repository").await?;
            }
            Ok(())
        }
    }
}

/// New service accounts take a moment to become visible to IAM; retry those errors briefly.
async fn models_role_now(c: &Clients, x: &Target<'_>) -> Result<Option<Value>> {
    get_opt(c, &format!("{}/v1/{}", c.apis.iam, models_role(x)), "get role").await
}

fn usable(role: Option<&Value>) -> bool {
    role.is_some_and(|r| r["deleted"] != true)
}

/// The project's role for apps that use models. Google keeps a deleted role for some time, with its name.
async fn ensure_models_role(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let now = models_role_now(c, x).await?;
    if usable(now.as_ref()) {
        return Ok(());
    }
    if now.is_some() {
        c.rest.post(&format!("{}/v1/{}:undelete", c.apis.iam, models_role(x)), &json!({})).await.map_err(api_err("restore role"))?;
    } else {
        let body = json!({ "roleId": MODELS_ROLE, "role": {
            "title": "Rondine: use models",
            "description": "Lets apps deployed with Rondine ask models on Vertex AI",
            "includedPermissions": [MODELS_PERMISSION],
            "stage": "GA",
        } });
        create(c, &format!("{}/v1/projects/{}/roles", c.apis.iam, x.project), &body, "create role").await?;
    }
    log(format!("role {MODELS_ROLE}"));
    Ok(())
}

async fn revoke_models(c: &Clients, x: &Target<'_>) -> Result<bool> {
    let project = PolicyApi::Methods { resource_url: format!("{}/v1/projects/{}", c.apis.resourcemanager, x.project) };
    revoke(&c.rest, &project, &models_role(x), &Member::ServiceAccount(x.runtime_email()), "remove access to models").await
}

async fn grant_all(c: &Clients, grants: &[Grant], log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for g in grants {
        let mut attempt = 0;
        loop {
            match grant(&c.rest, &g.api, &g.role, &g.member, &format!("grant {} for {}", g.role, g.what)).await {
                Ok(changed) => {
                    if changed {
                        log(format!("iam {} → {} ({})", g.role, g.member.principal(), g.what));
                    }
                    break;
                }
                Err(e) if attempt < 20 && (e.message().contains("does not exist") || e.message().contains("not found")) => {
                    attempt += 1;
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

/// The bucket CORS rule that lets the allowed websites use presigned URLs; empty if there are none.
/// `responseHeader` is both what a preflight allows and what scripts may read.
fn wanted_cors(t: &TargetSpec) -> Value {
    if t.allowed_origins.is_empty() {
        return json!([]);
    }
    json!([{
        "origin": t.allowed_origins,
        "method": ["GET", "HEAD", "PUT"],
        "responseHeader": ["Content-Type", "Content-Length", "Content-Range", "Content-Disposition", "Accept-Ranges", "ETag", "Range"],
        "maxAgeSeconds": PREFLIGHT_MAX_AGE_SECS,
    }])
}

fn cors_of(bucket: &Value) -> Value {
    bucket.get("cors").cloned().unwrap_or_else(|| json!([]))
}

/// Creates or updates everything the app needs on this target. Never deletes data.
pub async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact: &Artifact, log: &(dyn Fn(String) + Sync)) -> Result<Outputs> {
    let x = identity(c, t).await?;
    for s in &m.schedules {
        check_cron(&s.cron)?;
    }
    let labels = Labels::of(t);

    // APIs
    let enabled = enabled_apis(c, &x).await?;
    let missing: Vec<&str> = required_apis(t, m).into_iter().filter(|a| !enabled.contains(*a)).collect();
    // an API can keep answering "disabled" for a few minutes after it was enabled, also when an
    // earlier `up` enabled it
    let c = &Clients { rest: c.rest.waiting_for_apis(Duration::from_secs(300), Duration::from_secs(5)), apis: c.apis.clone() };
    if !missing.is_empty() {
        let url = format!("{}/v1/projects/{}/services:batchEnable", c.apis.serviceusage, x.number);
        let op = c.rest.post(&url, &json!({ "serviceIds": missing })).await.map_err(api_err("enable APIs"))?;
        wait_op(&c.rest, &format!("{}/v1", c.apis.serviceusage), op, "enable APIs").await?;
        log(format!("enabled {}", missing.join(", ")));
    }

    // identities
    ensure_service_account(c, &x, "runtime", "rondine service").await?;
    ensure_service_account(c, &x, "events", "rondine event invoker").await?;
    log(format!("service accounts {} / {}", x.runtime_email(), x.events_email()));

    // data
    ensure_database(c, &x).await?;
    protect_database(c, &x, log).await?;
    ensure_collections(c, &x, m, log).await?;
    for b in &m.buckets {
        let physical = x.bucket(&b.name);
        if let Some(v) = get_opt(c, &format!("{}/storage/v1/b/{physical}", c.apis.storage), "get bucket").await? {
            check_owner("bucket", &physical, &labels_of(&v), t)?;
        }
        ensure_bucket(&c.rest, &c.apis.storage, &x.project, &physical, &b.name, &t.region, &labels).await?;
        let url = format!("{}/storage/v1/b/{physical}", c.apis.storage);
        let bucket = get_opt(c, &url, "get bucket").await?.unwrap_or(Value::Null);
        if let Some(seconds) = longer_soft_delete(t, &bucket) {
            let body = json!({ "softDeletePolicy": { "retentionDurationSeconds": seconds.to_string() } });
            c.rest.json(Method::PATCH, &url, Some(&body)).await.map_err(api_err("keep deleted files"))?;
        }
        let have = cors_of(&bucket);
        let want = wanted_cors(t);
        if have != want {
            c.rest.json(reqwest::Method::PATCH, &url, Some(&json!({ "cors": want }))).await.map_err(api_err("set bucket CORS"))?;
        }
        log(format!("bucket {physical}"));
    }
    if let Some(a) = &t.assets {
        let bindings = crate::bindings::Bindings {
            buckets: HashMap::from([(crate::bindings::env_key(rondine::assets::BUCKET), x.bucket(rondine::assets::BUCKET))]),
            endpoints: crate::bindings::Endpoints { storage: c.apis.storage.clone(), ..Default::default() },
            ..Default::default()
        };
        let store = crate::blobs::GcsBlobs::new(c.rest.clone(), std::sync::Arc::new(bindings), std::sync::Arc::new(NoSigner));
        let new = a.publish(&store).await?;
        log(format!("static files ({} files, {new} new)", a.index.len()));
    }
    for q in &m.queues {
        for (logical, topic) in [(format!("{}-dlq", q.name), x.dead_letter_topic(&q.name)), (q.name.clone(), x.topic(&q.name))] {
            if let Some(v) = get_opt(c, &format!("{}/v1/{topic}", c.apis.pubsub), "get topic").await? {
                check_owner("topic", &topic, &labels_of(&v), t)?;
            }
            ensure_topic(&c.rest, &c.apis.pubsub, &topic, &logical, &labels).await?;
        }
        let dl = SubscriptionSpec::dead_letters(&x.dead_letter_subscription(&q.name), &x.dead_letter_topic(&q.name));
        ensure_subscription(&c.rest, &c.apis.pubsub, &dl, &format!("{}-dlq", q.name), &labels).await?;
        log(format!("topic {} (+ dead letters)", x.topic(&q.name)));
    }
    if !m.queues.is_empty() {
        ensure_tasks_queue(c, &x).await?;
        log(format!("tasks queue {}", x.tasks_queue()));
    }
    for s in m.secrets.iter().filter(|s| !t.secret_refs.contains_key(&s.name)) {
        ensure_secret(c, &x, &s.name).await?;
    }

    // code
    ensure_repository(c, &x).await?;
    if let Some(on) = t.lock_data {
        set_data_lock(c, &x, on, log).await?;
    }
    let path = image::repository_path(&t.region, &x.project, &x.n.repository());
    let image_ref = image::push(&c.rest, &path, &artifact.image, &code_label(&artifact.hash)).await?;
    log(format!("image {image_ref}"));

    // before the app switches: if this stops halfway, the next `up` finishes it
    restore::set_in_use(c, &x, log).await?;

    // the service (before the grants and event sources that point at it)
    let body = service_body(&x, m, &image_ref, &artifact.hash);
    let run = format!("{}/v2", c.apis.run);
    match run_service(c, &x).await? {
        None => {
            let url = format!("{run}/{}/services?serviceId={}", x.location(), x.n.service());
            if let Some(op) = create(c, &url, &body, "create Cloud Run service").await? {
                wait_op(&c.rest, &run, op, "create Cloud Run service").await?;
            }
            log(format!("service {} (created)", x.n.service()));
        }
        Some(s) => {
            check_owner("Cloud Run service", &x.service_name(), &labels_of(&s), t)?;
            let op = c.rest.json(Method::PATCH, &format!("{run}/{}", x.service_name()), Some(&body)).await.map_err(api_err("update Cloud Run service"))?;
            wait_op(&c.rest, &run, op, "update Cloud Run service").await?;
            log(format!("service {} (updated)", x.n.service()));
        }
    }

    // event sources
    for q in m.consumed_queues() {
        let spec = SubscriptionSpec::queue(&x.subscription(&q.name), &x.topic(&q.name), &x.dead_letter_topic(&q.name), q.max_attempts, Some(push_target(&x, &q.name)));
        if let Some(v) = get_opt(c, &format!("{}/v1/{}", c.apis.pubsub, spec.name), "get subscription").await? {
            check_owner("subscription", &spec.name, &labels_of(&v), t)?;
        }
        ensure_subscription(&c.rest, &c.apis.pubsub, &spec, &q.name, &labels).await?;
        log(format!("push subscription {}", spec.name));
    }
    for (app, at) in t.deployed_callees(&m.calls) {
        // the permission to call it is stored on its service
        if !service_exists(c, &x.beside(&at).service_name()).await? {
            return Err(Error::invalid(format!("this app calls `{app}`, which is not deployed in env `{}`, target `{}`; deploy it first", at.env, at.target)));
        }
    }
    if t.private {
        let service = PolicyApi::ReadWithGet { resource_url: format!("{}/v2/{}", c.apis.run, x.service_name()) };
        if revoke(&c.rest, &service, "roles/run.invoker", &Member::AllUsers, "make the service private").await? {
            log("public access removed (private)".into());
        }
    }
    if uses_vertex(t, m) {
        ensure_models_role(c, &x, log).await?;
    } else if revoke_models(c, &x).await? {
        log("access to models on Vertex AI removed".into());
    }
    grant_all(c, &desired_grants(c, &x, m), log).await?;
    if !m.change_handlers.is_empty() {
        let location = trigger_location(c, &x).await?;
        let url = trigger_url(c, &x, &location);
        let mut trigger = get_opt(c, &url, "get Eventarc trigger").await?;
        if let Some(v) = &trigger {
            check_owner("trigger", &x.n.trigger(), &labels_of(v), t)?;
            // the database of a trigger can't be changed
            if !watches(v, &x) {
                // wait: while it is being deleted, a new one with its name is refused as a duplicate
                let what = "replace Eventarc trigger";
                let op = c.rest.json(Method::DELETE, &url, None).await.map_err(api_err(what))?;
                wait_op(&c.rest, &format!("{}/v1", c.apis.eventarc), op, what).await?;
                trigger = None;
            }
        }
        match trigger {
            Some(_) => {}
            None => {
                let create_url = format!("{}/v1/projects/{}/locations/{location}/triggers?triggerId={}", c.apis.eventarc, x.project, x.n.trigger());
                let started = std::time::Instant::now();
                loop {
                    let created = match create(c, &create_url, &trigger_body(&x, &location), "create Eventarc trigger").await {
                        Ok(Some(op)) => wait_op(&c.rest, &format!("{}/v1", c.apis.eventarc), op, "create Eventarc trigger").await.map(|_| ()),
                        r => r.map(|_| ()),
                    };
                    match created {
                        // Google sets this agent up on first use, which takes a few minutes
                        Err(e) if e.message().contains("Eventarc Service Agent") && started.elapsed() < Duration::from_secs(300) => {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                        r => break r?,
                    }
                }
                log(format!("trigger {} (outbox → service)", x.n.trigger()));
            }
        }
    }
    apply_schedules(c, &x, m, log).await?;
    Ok(Outputs { url: Some(x.service_url()), image: Some(image_ref) })
}

async fn apply_schedules(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let have = our_jobs(c, x).await?;
    let want = desired_schedules(m, x.t);
    let base = format!("{}/v1", c.apis.scheduler);
    for s in &want {
        let name = x.job(&s.name);
        let body = job_body(x, s);
        match have.get(&name) {
            None => {
                create(c, &format!("{base}/{}/jobs", x.location()), &body, "create scheduler job").await?;
                log(format!("schedule {name} {}", s.cron));
            }
            Some(j) => {
                check_owner("scheduler job", &name, &labels_in_description(j["description"].as_str().unwrap_or_default()), x.t)?;
                if j["schedule"] != body["schedule"] || j["httpTarget"]["uri"] != body["httpTarget"]["uri"] || j["timeZone"] != body["timeZone"] {
                    c.rest.json(Method::PATCH, &format!("{base}/{name}"), Some(&body)).await.map_err(api_err("update scheduler job"))?;
                    log(format!("schedule {name} {} (updated)", s.cron));
                }
            }
        }
    }
    for (name, j) in have.iter().filter(|(h, _)| !want.iter().any(|s| &x.job(&s.name) == *h)) {
        if check_owner("scheduler job", name, &labels_in_description(j["description"].as_str().unwrap_or_default()), x.t).is_ok() {
            delete(&c.rest, &format!("{base}/{name}"), "delete scheduler job").await?;
            log(format!("removed schedule {name}"));
        }
    }
    Ok(())
}

// ------------------------------------------------------------------ secrets

pub async fn secret_status(c: &Clients, t: &TargetSpec, name: &str) -> Result<SecretStatus> {
    let x = identity(c, t).await?;
    let (secret, _) = x.secret(name);
    Ok(if secret_has_version(c, &secret).await? { SecretStatus::Set } else { SecretStatus::Missing })
}

/// The value of a secret, for copying an encryption key to another target of the same environment.
pub async fn secret_value(c: &Clients, t: &TargetSpec, name: &str) -> Result<Option<String>> {
    use crate::secrets::{SecretManager, SecretSource};
    let x = identity(c, t).await?;
    SecretManager::new(c.rest.clone(), &c.apis.secretmanager).access(&x.secret(name).1).await
}

/// Stores a secret's value as a new version of the target's managed secret (created and
/// labeled if needed). Secrets that a target references (`secret_refs`) are managed outside
/// rondine. Returns the secret's resource name.
pub async fn secret_set(c: &Clients, t: &TargetSpec, name: &str, value: &str) -> Result<String> {
    let x = identity(c, t).await?;
    if let Some(r) = t.secret_refs.get(name) {
        return Err(Error::invalid(format!("target `{}` takes `{name}` from the existing secret `{r}`; set it there", t.target)));
    }
    ensure_secret(c, &x, name).await?;
    let (secret, _) = x.secret(name);
    let body = json!({ "payload": { "data": base64::engine::general_purpose::STANDARD.encode(value) } });
    c.rest.post(&format!("{}/v1/{secret}:addVersion", c.apis.secretmanager), &body).await.map_err(api_err("add secret version"))?;
    Ok(secret)
}

// ------------------------------------------------------------------ status / down

pub async fn status(c: &Clients, t: &TargetSpec) -> Result<Status> {
    let x = identity(c, t).await?;
    let Some(s) = run_service(c, &x).await? else {
        return Ok(Status { account: x.project.clone(), ..Default::default() });
    };
    Ok(Status {
        account: x.project.clone(),
        deployed: true,
        code: labels_of(&s).get("rondine-code").cloned(),
        last_modified: s["updateTime"].as_str().map(str::to_owned),
        url: Some(x.service_url()),
    })
}

/// Asks the deployed app to do something (see [`rondine::operate`]); the ticket is in the app's Firestore database.
pub async fn operate(c: &Clients, t: &TargetSpec, op: &rondine::operate::Operation) -> Result<Value> {
    let x = identity(c, t).await?;
    let service = run_service(c, &x).await?.ok_or_else(|| Error::invalid("nothing is deployed here; run `rondine up` first"))?;
    check_owner("Cloud Run service", &x.n.service(), &labels_of(&service), t)?;
    let env = env_of(&service);
    let (Some(db), Some(collection)) = (env.get("RONDINE_FIRESTORE_DATABASE"), env.get("RONDINE_OPERATE")) else {
        return Err(Error::unavailable("the app does not accept this command; deploy it with this version of Rondine first"));
    };
    let key = crate::rest::random_hex(32);
    let now = rondine::Timestamp::from_millis(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as i64);
    let ticket = rondine::operate::Ticket::new(crate::rest::sha256_hex(key.as_bytes()), now);
    let root = format!("projects/{}/databases/{db}/documents", x.project);
    let commit = format!("{}/v1/{root}:commit", c.apis.firestore);
    let doc = format!("{root}/{collection}/{}", ticket.hash);
    let fields = json!({ "until": { "integerValue": ticket.until.to_string() } });
    c.rest.post(&commit, &json!({ "writes": [{ "update": { "name": doc, "fields": fields } }] })).await.map_err(api_err("store ticket"))?;

    let ask = async {
        let url = format!("{}{}", x.service_url(), rondine::operate::ROUTE);
        let mut req = crate::rest::http_client().post(url).header(rondine::operate::KEY_HEADER, &key).header("content-type", "application/json").body(serde_json::to_vec(op)?);
        if t.private {
            req = req.bearer_auth(super::token::gcloud_identity_token().await?);
        }
        let failed = |e: reqwest::Error| Error::unavailable(format!("the app: {}", e.without_url()));
        let res = req.timeout(Duration::from_secs(120)).send().await.map_err(failed)?;
        let status = res.status().as_u16();
        if t.private && matches!(status, 401 | 403) {
            return Err(Error::unavailable("Cloud Run refused the request: this app is private, so you need the role `roles/run.invoker` on it"));
        }
        rondine::operate::Answer::from_http(status, &res.bytes().await.map_err(failed)?)
    };
    let answer = ask.await;
    // it expires anyway
    let _ = c.rest.post(&commit, &json!({ "writes": [{ "delete": doc }] })).await;
    answer
}

async fn delete_labeled(c: &Clients, t: &TargetSpec, url: &str, kind: &str, physical: &str, log: &(dyn Fn(String) + Sync)) -> Result<bool> {
    let Some(v) = get_opt(c, url, kind).await? else { return Ok(false) };
    check_owner(kind, physical, &labels_of(&v), t)?;
    let res = c.rest.json(Method::DELETE, url, None).await;
    match res {
        Ok(_) => {}
        Err(ApiError { status: 404, .. }) => return Ok(false),
        Err(e) => return Err(api_err(kind)(e)),
    }
    log(format!("{kind} {physical}"));
    Ok(true)
}

/// Deletes every document of a collection (for `down --delete-data`).
async fn empty_collection(c: &Clients, x: &Target<'_>, collection: &str) -> Result<usize> {
    let base = format!("{}/v1/{}/documents", c.apis.firestore, x.database());
    let mut deleted = 0;
    loop {
        let q = json!({ "structuredQuery": { "from": [{ "collectionId": collection }], "select": { "fields": [{ "fieldPath": "__name__" }] }, "limit": 400 } });
        let rows = c.rest.post(&format!("{base}:runQuery"), &q).await.map_err(api_err("list documents"))?;
        let names: Vec<String> = rows.as_array().into_iter().flatten().filter_map(|r| r["document"]["name"].as_str().map(str::to_owned)).collect();
        if names.is_empty() {
            return Ok(deleted);
        }
        let writes: Vec<Value> = names.iter().map(|n| json!({ "delete": n })).collect();
        c.rest.post(&format!("{base}:commit"), &json!({ "writes": writes })).await.map_err(api_err("delete documents"))?;
        deleted += names.len();
    }
}

/// Removes the service and everything that delivers to it. Data (collections, buckets,
/// topics with their messages, secrets, images, the tasks queue) is kept unless
/// `delete_data` is set. Only resources labeled for this app, env and target are touched;
/// re-running after a partial failure is safe.
pub async fn down(c: &Clients, t: &TargetSpec, m: &ManifestSpec, delete_data: bool, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let x = identity(c, t).await?;
    if delete_data {
        check_unlocked(t, is_locked(repository_labels(c, &x).await?.as_ref()))?;
    }

    // schedules
    let base = format!("{}/v1", c.apis.scheduler);
    for (name, j) in our_jobs(c, &x).await? {
        check_owner("scheduler job", &name, &labels_in_description(j["description"].as_str().unwrap_or_default()), t)?;
        if delete(&c.rest, &format!("{base}/{name}"), "delete scheduler job").await? {
            log(format!("schedule {name}"));
        }
    }
    // change feed trigger
    if database(c, &x).await.is_ok() {
        let location = trigger_location(c, &x).await.unwrap_or_else(|_| t.region.clone());
        let url = trigger_url(c, &x, &location);
        delete_labeled(c, t, &url, "trigger", &x.n.trigger(), log).await?;
    }
    // push subscriptions (dead-letter subscriptions hold data and stay)
    for q in &m.queues {
        let url = format!("{}/v1/{}", c.apis.pubsub, x.subscription(&q.name));
        delete_labeled(c, t, &url, "subscription", &x.subscription(&q.name), log).await?;
    }
    // the service
    let run = format!("{}/v2", c.apis.run);
    if let Some(s) = run_service(c, &x).await? {
        check_owner("Cloud Run service", &x.service_name(), &labels_of(&s), t)?;
        match c.rest.json(Method::DELETE, &format!("{run}/{}", x.service_name()), None).await {
            Ok(op) => {
                wait_op(&c.rest, &run, op, "delete Cloud Run service").await?;
                log(format!("service {}", x.n.service()));
            }
            Err(e) if e.is_not_found() => {}
            Err(e) => return Err(api_err("delete Cloud Run service")(e)),
        }
    }
    // project-level grants of our accounts and those on the apps it calls, then the accounts
    if service_account(c, &x, &x.runtime_email()).await?.is_some() {
        for (_, at) in t.deployed_callees(&m.calls) {
            let name = x.beside(&at).service_name();
            if service_exists(c, &name).await? {
                let api = PolicyApi::ReadWithGet { resource_url: format!("{}/v2/{name}", c.apis.run) };
                revoke(&c.rest, &api, "roles/run.invoker", &Member::ServiceAccount(x.runtime_email()), "remove call grant").await?;
            }
        }
    }
    let project = PolicyApi::Methods { resource_url: format!("{}/v1/projects/{}", c.apis.resourcemanager, x.project) };
    let models = models_role(&x);
    for (role, email) in [("roles/datastore.user", x.runtime_email()), (models.as_str(), x.runtime_email()), ("roles/eventarc.eventReceiver", x.events_email())] {
        if service_account(c, &x, &email).await?.is_some() {
            revoke(&c.rest, &project, role, &Member::ServiceAccount(email), "remove project grant").await?;
        }
    }
    for email in [x.runtime_email(), x.events_email()] {
        if let Some(sa) = service_account(c, &x, &email).await? {
            check_owner("service account", &email, &labels_in_description(sa["description"].as_str().unwrap_or_default()), t)?;
            if delete(&c.rest, &format!("{}/v1/projects/{}/serviceAccounts/{email}", c.apis.iam, x.project), "delete service account").await? {
                log(format!("service account {email}"));
            }
        }
    }
    if !delete_data {
        return Ok(());
    }

    restore::delete_copies(c, &x, log).await?;
    // the original tables
    let original = TargetSpec { data: None, ..t.clone() };
    let x = x.beside(&original);
    let mut collections: Vec<String> = m.tables.iter().map(|tb| x.n.collection(&tb.name)).collect();
    collections.push(x.n.operate());
    collections.push(x.n.outbox());
    collections.push(lease_collection(&x.n.outbox()));
    if database(c, &x).await?.is_some() {
        for col in &collections {
            let n = empty_collection(c, &x, col).await?;
            if n > 0 {
                log(format!("collection {col} ({n} documents deleted)"));
            }
        }
        // composite indexes of our collection groups
        for cg in &collections {
            for ix in indexes_of(c, &x, cg).await? {
                if let Some(name) = ix["name"].as_str() {
                    delete(&c.rest, &format!("{}/v1/{name}", c.apis.firestore), "delete Firestore index").await?;
                }
            }
        }
    }
    for b in &m.buckets {
        let physical = x.bucket(&b.name);
        let url = format!("{}/storage/v1/b/{physical}", c.apis.storage);
        let Some(v) = get_opt(c, &url, "get bucket").await? else { continue };
        check_owner("bucket", &physical, &labels_of(&v), t)?;
        let objects = list_all(&c.rest, &format!("{url}/o?versions=true"), "items").await.map_err(api_err("list objects"))?;
        for o in &objects {
            let mut ourl = format!("{url}/o/{}", enc(o["name"].as_str().unwrap_or_default()));
            if let Some(g) = o["generation"].as_str() {
                ourl.push_str(&format!("?generation={g}"));
            }
            delete(&c.rest, &ourl, "delete object").await?;
        }
        delete(&c.rest, &url, "delete bucket").await?;
        log(format!("bucket {physical} (data deleted)"));
    }
    for q in &m.queues {
        let dls = x.dead_letter_subscription(&q.name);
        delete_labeled(c, t, &format!("{}/v1/{dls}", c.apis.pubsub), "subscription", &dls, log).await?;
        for topic in [x.topic(&q.name), x.dead_letter_topic(&q.name)] {
            delete_labeled(c, t, &format!("{}/v1/{topic}", c.apis.pubsub), "topic", &topic, log).await?;
        }
    }
    if !m.queues.is_empty() && delete(&c.rest, &format!("{}/v2/{}", c.apis.tasks, x.tasks_queue()), "delete Cloud Tasks queue").await? {
        log(format!("tasks queue {} (its name stays reserved for about 7 days)", x.tasks_queue()));
    }
    for s in m.secrets.iter().filter(|s| !t.secret_refs.contains_key(&s.name)) {
        let (secret, _) = x.secret(&s.name);
        delete_labeled(c, t, &format!("{}/v1/{secret}", c.apis.secretmanager), "secret", &secret, log).await?;
    }
    let repo = x.repository();
    if let Some(v) = get_opt(c, &format!("{}/v1/{repo}", c.apis.artifactregistry), "get repository").await? {
        check_owner("repository", &repo, &labels_of(&v), t)?;
        if let Ok(op) = c.rest.json(Method::DELETE, &format!("{}/v1/{repo}", c.apis.artifactregistry), None).await {
            wait_op(&c.rest, &format!("{}/v1", c.apis.artifactregistry), op, "delete repository").await?;
            log(format!("repository {repo} (images deleted)"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::spec::{test_target, BucketSpec, ChangeHandlerSpec, IndexSpec, MessageHandlerSpec, QueueSpec, SecretSpec, TableSpec, VarSpec};
    use super::*;

    #[test]
    fn buckets_allow_the_listed_websites() {
        let mut t = test_target("orders", "prod", "gcp-eu");
        assert_eq!(cors_of(&json!({ "name": "b" })), wanted_cors(&t), "nothing to do without allowed websites");
        t.allowed_origins = vec!["https://app.acme.com".into()];
        assert_eq!(wanted_cors(&t)[0]["origin"], json!(["https://app.acme.com"]));
        assert_ne!(cors_of(&json!({ "name": "b" })), wanted_cors(&t));
    }

    fn manifest() -> ManifestSpec {
        ManifestSpec {
            calls: vec![],
            models: vec![],
            app: "orders".into(),
            tables: vec![
                TableSpec { name: "orders".into(), indexes: vec![IndexSpec { name: "by_status".into() }] },
                TableSpec { name: "idempotency".into(), indexes: vec![] },
            ],
            buckets: vec![BucketSpec { name: "invoices".into() }],
            queues: vec![QueueSpec { name: "render-invoice".into(), max_attempts: 3 }, QueueSpec { name: "audit".into(), max_attempts: 10 }],
            change_handlers: vec![ChangeHandlerSpec { table: "orders".into() }],
            message_handlers: vec![MessageHandlerSpec { queue: "render-invoice".into() }],
            schedules: vec![
                ScheduleSpec { name: "expire_abandoned".into(), cron: "0 3 * * *".into(), run: "once_globally".into() },
                ScheduleSpec { name: "warm".into(), cron: "*/5 * * * *".into(), run: "every_region".into() },
            ],
            vars: vec![VarSpec { name: "SUPPORT_EMAIL".into(), default: None }, VarSpec { name: "FOOTER".into(), default: Some("thanks".into()) }],
            secrets: vec![SecretSpec { name: "WEBHOOK_TOKEN".into() }, SecretSpec { name: "STRIPE_KEY".into() }],
        }
    }

    fn target(t: &TargetSpec) -> Target<'_> {
        Target { t, n: Names::new(t), project: "acme-orders".into(), number: "123456789012".into() }
    }

    /// An API that answers "disabled" `times` times and then `{"name":"r"}`.
    async fn disabled_api(times: usize) -> (Clients, String, Arc<std::sync::atomic::AtomicUsize>) {
        let details = json!([{ "@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "SERVICE_DISABLED" }]);
        failing_api(times, "403 Forbidden", json!({ "code": 403, "status": "PERMISSION_DENIED", "message": "it is disabled", "details": details })).await
    }

    /// An API that answers with `error` `times` times and then `{"name":"r"}`.
    async fn failing_api(times: usize, status: &'static str, error: Value) -> (Clients, String, Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let calls = Arc::new(AtomicUsize::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/r", listener.local_addr().unwrap());
        let count = calls.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let _ = socket.read(&mut [0u8; 8192]).await;
                let (status, body) = if count.fetch_add(1, Ordering::SeqCst) < times {
                    (status, json!({ "error": error }))
                } else {
                    ("200 OK", json!({ "name": "r" }))
                };
                let body = body.to_string();
                let res = format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = socket.write_all(res.as_bytes()).await;
            }
        });
        (Clients::new(Arc::new(crate::rest::NoAuth)), url, calls)
    }

    #[tokio::test]
    async fn a_new_project_with_disabled_apis_can_be_planned_and_deployed() {
        // reading: nothing exists there, and no waiting
        let (c, url, calls) = disabled_api(usize::MAX).await;
        assert_eq!(get_opt(&c, &url, "get").await.unwrap(), None);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(c.rest.get(&url).await.unwrap_err().is_api_disabled(), "only the provisioner's reads treat it as absent");

        // right after enabling: waits until the API answers
        let (c, url, calls) = disabled_api(3).await;
        let rest = c.rest.waiting_for_apis(Duration::from_secs(30), Duration::from_millis(1));
        assert_eq!(rest.post(&url, &json!({})).await.unwrap()["name"], "r");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 4);

        // but not forever
        let (c, url, _) = disabled_api(usize::MAX).await;
        let rest = c.rest.waiting_for_apis(Duration::from_millis(20), Duration::from_millis(1));
        assert!(rest.get(&url).await.unwrap_err().is_api_disabled());
    }

    #[tokio::test]
    async fn throttled_requests_and_interrupted_reads_are_tried_again() {
        use std::sync::atomic::Ordering::SeqCst;
        let throttled = || json!({ "code": 429, "status": "RESOURCE_EXHAUSTED", "message": "quota" });
        let down = || json!({ "code": 503, "status": "UNAVAILABLE", "message": "down" });
        let quick = |c: &Clients| c.rest.retrying(Duration::from_millis(1));

        let (c, url, calls) = failing_api(2, "429 Too Many Requests", throttled()).await;
        assert_eq!(quick(&c).post(&url, &json!({})).await.unwrap()["name"], "r");
        assert_eq!(calls.load(SeqCst), 3);

        let (c, url, calls) = failing_api(2, "503 Service Unavailable", down()).await;
        assert!(quick(&c).post(&url, &json!({})).await.is_err(), "a write that may have happened is not repeated");
        assert_eq!(calls.load(SeqCst), 1);
        assert_eq!(quick(&c).get(&url).await.unwrap()["name"], "r");

        let (c, url, _) = failing_api(2, "503 Service Unavailable", down()).await;
        assert_eq!(quick(&c).post(&format!("{url}:getIamPolicy"), &json!({})).await.unwrap()["name"], "r", "a read, although a POST");

        // nobody listens at first: the write cannot have happened, so it is repeated
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let late = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            tokio::time::sleep(Duration::from_millis(100)).await;
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await.unwrap();
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = socket.read(&mut [0u8; 8192]).await;
            let _ = socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}").await;
        });
        c.rest.retrying(Duration::from_millis(50)).post(&format!("http://127.0.0.1:{port}/r"), &json!({})).await.unwrap();
        late.await.unwrap();

        let (c, url, calls) = failing_api(usize::MAX, "429 Too Many Requests", throttled()).await;
        assert_eq!(quick(&c).get(&url).await.unwrap_err().status, 429);
        assert_eq!(calls.load(SeqCst), 6);
        assert!(Rest::new(Arc::new(crate::rest::NoAuth)).get(&url).await.is_err());
        assert_eq!(calls.load(SeqCst), 7, "a deployed app decides itself");
    }

    #[tokio::test]
    async fn indexes_of_other_collections_are_left_alone() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = Clients::new(Arc::new(crate::rest::NoAuth));
        c.apis.firestore = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let _ = socket.read(&mut [0u8; 8192]).await;
                // like Firestore: every index of the database, whatever was asked for
                let ix = |cg: &str| json!({ "name": format!("projects/p/databases/(default)/collectionGroups/{cg}/indexes/1"), "fields": [{ "fieldPath": cg, "order": "ASCENDING" }] });
                let body = json!({ "indexes": [ix("mine"), ix("mine-too"), ix("another-app")] }).to_string();
                let _ = socket.write_all(format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
            }
        });
        let t = test_target("orders", "prod", "gcp-us");
        let have = existing_indexes(&c, &target(&t), "mine").await.unwrap();
        assert_eq!(have, [[("mine".to_owned(), "ASCENDING".to_owned())]]);
        assert_eq!(indexes_of(&c, &target(&t), "mine").await.unwrap().len(), 1, "what `down` deletes");
    }

    #[test]
    fn finished_field_settings_are_recognized() {
        // as Firestore returns them
        let exempt = json!({ "indexConfig": { "ancestorField": "f" } });
        let default = json!({ "indexConfig": { "indexes": [{ "state": "READY" }], "usesAncestorConfig": true }, "ttlConfig": { "state": "ACTIVE" } });
        assert!(field_ok(Some(&exempt), FieldConfig::NoIndex) && !field_ok(Some(&exempt), FieldConfig::Ttl));
        assert!(field_ok(Some(&default), FieldConfig::Ttl) && !field_ok(Some(&default), FieldConfig::NoIndex));
        assert!(!field_ok(Some(&json!({})), FieldConfig::NoIndex));
    }

    #[tokio::test]
    async fn requests_match_the_google_apis() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = Clients::new(Arc::new(crate::rest::NoAuth));
        let base = format!("http://{}", listener.local_addr().unwrap());
        for (api, name) in [
            (&mut c.apis.tasks, "tasks"),
            (&mut c.apis.pubsub, "pubsub"),
            (&mut c.apis.secretmanager, "secretmanager"),
            (&mut c.apis.run, "run"),
            (&mut c.apis.iam, "iam"),
            (&mut c.apis.storage, "storage"),
            (&mut c.apis.resourcemanager, "resourcemanager"),
        ] {
            *api = format!("{base}/{name}");
        }
        let calls = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen = calls.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let line = String::from_utf8_lossy(&buf[..n]).lines().next().unwrap_or_default().to_owned();
                let missing = line.starts_with("GET /tasks/");
                seen.lock().unwrap().push(line);
                let status = if missing { "404 Not Found" } else { "200 OK" };
                let _ = socket.write_all(format!("HTTP/1.1 {status}\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{{}}").as_bytes()).await;
            }
        });
        let t = test_target("orders", "prod", "gcp-us");
        let x = target(&t);
        ensure_tasks_queue(&c, &x).await.unwrap();
        let created = calls.lock().unwrap().iter().find(|l| l.starts_with("POST")).cloned().unwrap();
        assert_eq!(created, format!("POST /tasks/v2/{}/queues HTTP/1.1", x.location()));

        // the method that reads a policy, per API, from Google's discovery documents
        grant_all(&c, &desired_grants(&c, &x, &manifest()), &|_| {}).await.unwrap();
        let calls = calls.lock().unwrap();
        let reads: BTreeSet<String> = calls
            .iter()
            .filter(|l| l.contains("getIamPolicy") || l.contains("/iam HTTP"))
            .map(|l| l.split('/').take(2).collect::<Vec<_>>().join("/"))
            .filter(|l| !l.starts_with("PUT"))
            .collect();
        let want = ["GET /pubsub", "GET /run", "GET /secretmanager", "GET /storage", "POST /iam", "POST /resourcemanager", "POST /tasks"];
        assert_eq!(reads.iter().map(String::as_str).collect::<Vec<_>>(), want);
    }

    #[tokio::test]
    async fn firestore_settings_start_together_and_ttl_is_not_waited_for() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = Clients::new(Arc::new(crate::rest::NoAuth));
        c.apis.firestore = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen = calls.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let line = String::from_utf8_lossy(&buf[..n]).lines().next().unwrap_or_default().to_owned();
                let body = match line.split_whitespace().next() {
                    Some("POST") => json!({ "name": "operations/index" }),
                    Some("PATCH") => json!({ "name": if line.contains("ttlConfig") { "operations/ttl" } else { "operations/exemption" } }),
                    _ if line.contains("/operations/") => json!({ "done": true, "response": {} }),
                    _ => json!({}),
                }
                .to_string();
                seen.lock().unwrap().push(line);
                let res = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = socket.write_all(res.as_bytes()).await;
            }
        });
        let t = test_target("orders", "prod", "gcp-us");
        ensure_collections(&c, &target(&t), &manifest(), &|_| {}).await.unwrap();
        let calls = calls.lock().unwrap();
        let first_wait = calls.iter().position(|l| l.contains("/operations/")).unwrap();
        let last_start = calls.iter().rposition(|l| l.starts_with("PATCH") || l.starts_with("POST")).unwrap();
        assert!(last_start < first_wait, "everything starts before the first wait: {calls:?}");
        assert_eq!(calls.iter().filter(|l| l.starts_with("PATCH")).count(), 7);
        assert_eq!(calls.iter().filter(|l| l.contains("/operations/exemption")).count(), 3);
        assert!(calls.iter().any(|l| l.contains("/operations/index")));
        assert!(!calls.iter().any(|l| l.contains("/operations/ttl")));
    }

    #[test]
    fn the_service_gets_the_bindings_contract() {
        let mut t = test_target("orders", "prod", "gcp-us");
        t.vars.insert("SUPPORT_EMAIL".into(), "help@acme.com".into());
        t.secret_refs.insert("STRIPE_KEY".into(), "projects/shared/secrets/stripe".into());
        let x = target(&t);
        let env = service_env(&x, &manifest());
        assert_eq!(env["RONDINE_REGION"], "gcp-us");
        assert_eq!(env["RONDINE_GCP_PROJECT"], "acme-orders");
        assert_eq!(env["RONDINE_TABLE_ORDERS"], "orders-prod-gcp-us-orders");
        assert!(env["RONDINE_BUCKET_INVOICES"].starts_with("orders-prod-gcp-us-invoices-"));
        assert_eq!(env["RONDINE_QUEUE_RENDER_INVOICE"], "projects/acme-orders/topics/orders-prod-gcp-us-render-invoice");
        assert_eq!(env["RONDINE_DEADLETTER_RENDER_INVOICE"], "projects/acme-orders/topics/orders-prod-gcp-us-render-invoice-dlq");
        assert_eq!(env["RONDINE_TASKS_QUEUE"], "projects/acme-orders/locations/us-central1/queues/orders-prod-gcp-us-delayed");
        assert_eq!(env["RONDINE_OUTBOX"], "orders-prod-gcp-us--outbox");
        assert_eq!(env["RONDINE_CHANGE_TABLES"], "orders");
        assert_eq!(env["RONDINE_SECRET_WEBHOOK_TOKEN"], "projects/acme-orders/secrets/orders-prod-gcp-us-WEBHOOK_TOKEN/versions/latest");
        assert_eq!(env["RONDINE_SECRET_STRIPE_KEY"], "projects/shared/secrets/stripe/versions/latest");
        assert_eq!(env["RONDINE_SERVICE_URL"], "https://orders-prod-gcp-us-123456789012.us-central1.run.app");
        assert_eq!(env["RONDINE_EVENTS_AUDIENCE"], env["RONDINE_SERVICE_URL"]);
        assert_eq!(env["RONDINE_EVENTS_INVOKER"], "orders-prod-gcp-us-ev@acme-orders.iam.gserviceaccount.com");
        assert_eq!(env["RONDINE_SERVICE_ACCOUNT"], "orders-prod-gcp-us-run@acme-orders.iam.gserviceaccount.com");
        assert_eq!(env["SUPPORT_EMAIL"], "help@acme.com");
        assert_eq!(env["FOOTER"], "thanks");
        // the environment the runtime parses is exactly what the provisioner sets
        let b = crate::Bindings::from_vars(env.clone());
        assert_eq!(b.table("orders").unwrap(), "orders-prod-gcp-us-orders");
        assert!(b.feeds_changes("orders") && !b.feeds_changes("idempotency"));
        assert_eq!(b.events_audience, [env["RONDINE_SERVICE_URL"].clone()]);
        assert_eq!(b.dead_letter("render-invoice"), Some(env["RONDINE_DEADLETTER_RENDER_INVOICE"].as_str()));

        let body = service_body(&x, &manifest(), "img@sha256:abc", &"f".repeat(64));
        assert_eq!(body["labels"]["rondine-code"].as_str().unwrap().len(), 40);
        assert_eq!(body["labels"]["rondine-env"], "prod");
        assert_eq!(body["template"]["serviceAccount"], env["RONDINE_SERVICE_ACCOUNT"]);
        assert!(!body.to_string().contains("help@acme.co") || env_of(&body)["SUPPORT_EMAIL"] == "help@acme.com");
        assert_eq!(env_of(&body), env);
        assert_eq!(body["template"]["containers"][0]["resources"]["limits"], json!({ "cpu": "1", "memory": "512Mi" }));

        t.compute = Compute { memory_mb: Some(8192), max_instances: Some(5), requests_per_instance: Some(10), always_on: Some(1) };
        let x = target(&t);
        let body = service_body(&x, &manifest(), "img@sha256:abc", "f");
        assert_eq!(body["labels"][COMPUTE_LABEL], "m8192-i5-r10-a1");
        assert_eq!(body["template"]["scaling"], json!({ "minInstanceCount": 1, "maxInstanceCount": 5 }));
        assert_eq!(body["template"]["maxInstanceRequestConcurrency"], 10);
        assert_eq!(body["template"]["containers"][0]["resources"]["limits"], json!({ "cpu": "2", "memory": "8192Mi" }));
    }

    #[test]
    fn secret_references() {
        let mut t = test_target("orders", "prod", "gcp-us");
        t.secret_refs.insert("A".into(), "shared-a".into());
        t.secret_refs.insert("B".into(), "projects/other/secrets/b/versions/3".into());
        let x = target(&t);
        assert_eq!(x.secret("A"), ("projects/acme-orders/secrets/shared-a".into(), "projects/acme-orders/secrets/shared-a/versions/latest".into()));
        assert_eq!(x.secret("B"), ("projects/other/secrets/b".into(), "projects/other/secrets/b/versions/3".into()));
        assert_eq!(x.secret("C").0, "projects/acme-orders/secrets/orders-prod-gcp-us-C");
    }

    #[test]
    fn indexes_cover_every_query() {
        let t = test_target("orders", "prod", "gcp-us");
        let n = Names::new(&t);
        let ix = desired_indexes(&manifest(), &n);
        let orders: Vec<&IndexDef> = ix.iter().filter(|i| i.collection_group == "orders-prod-gcp-us-orders").collect();
        assert_eq!(orders.len(), 4, "pk/sk and by_status, both directions");
        assert!(orders.iter().any(|i| i.fields == [("ix_by_status_pk".to_owned(), "ASCENDING"), ("ix_by_status_sk".to_owned(), "DESCENDING")]));
        assert!(orders.iter().any(|i| i.fields == [("pk".to_owned(), "ASCENDING"), ("sk".to_owned(), "ASCENDING")]));
        let outbox = ix.iter().find(|i| i.collection_group == "orders-prod-gcp-us--outbox").unwrap();
        let fields: Vec<&str> = outbox.fields.iter().map(|f| f.0.as_str()).collect();
        assert_eq!(fields, ["t", "pk", "ts", "n"]);
        let f = desired_fields(&manifest(), &n);
        assert!(f.contains(&("orders-prod-gcp-us-orders".into(), "exp", FieldConfig::Ttl)));
        assert!(f.contains(&("orders-prod-gcp-us-orders".into(), "j", FieldConfig::NoIndex)));
        assert!(f.contains(&("orders-prod-gcp-us--outbox".into(), "xp", FieldConfig::Ttl)));
        assert!(f.contains(&("orders-prod-gcp-us--outbox-leases".into(), "xp", FieldConfig::Ttl)));
        // no change handlers: no outbox
        let mut m = manifest();
        m.change_handlers.clear();
        assert!(!desired_indexes(&m, &n).iter().any(|i| i.collection_group.ends_with("--outbox")));
        assert!(field_ok(Some(&json!({"ttlConfig": {"state": "ACTIVE"}})), FieldConfig::Ttl));
        assert!(!field_ok(Some(&json!({"indexConfig": {"usesAncestorConfig": true, "indexes": [{}]}})), FieldConfig::NoIndex));
        assert!(field_ok(Some(&json!({"indexConfig": {"usesAncestorConfig": false}})), FieldConfig::NoIndex));
    }

    #[test]
    fn private_services_and_calls() {
        let mut t = test_target("orders", "prod", "gcp-us");
        t.private = true;
        let mut m = manifest();
        m.calls = vec!["billing".into()];
        let x = target(&t);
        let c = Clients::new(Arc::new(crate::rest::NoAuth));
        let invokers: Vec<(String, String)> = desired_grants(&c, &x, &m)
            .into_iter()
            .filter(|g| g.role == "roles/run.invoker")
            .map(|g| match g.api {
                PolicyApi::ReadWithGet { resource_url } => (resource_url.rsplit('/').next().unwrap().to_owned(), g.member.principal()),
                _ => panic!(),
            })
            .collect();
        let sa = |email: String| format!("serviceAccount:{email}");
        // nobody but its own event deliveries; and it may call billing, which grants nothing back
        assert_eq!(invokers, [("billing-prod-gcp-us".to_owned(), sa(x.runtime_email())), (x.n.service(), sa(x.events_email()))]);
        let calls: Value = serde_json::from_str(&service_env(&x, &m)[rondine::calls::CALLS_VAR]).unwrap();
        let url = calls["billing"].as_str().unwrap();
        assert!(url.starts_with("run:https://billing-prod-gcp-us-") && url.ends_with(".run.app"), "{url}");
    }

    #[test]
    fn grants_are_scoped_to_the_apps_resources() {
        let t = test_target("orders", "prod", "gcp-us");
        let x = target(&t);
        let c = Clients::new(Arc::new(crate::rest::NoAuth));
        let grants = desired_grants(&c, &x, &manifest());
        let runtime = Member::ServiceAccount(x.runtime_email());
        let on = |role: &str, member: &Member| -> Vec<String> {
            grants
                .iter()
                .filter(|g| g.role == role && &g.member == member)
                .map(|g| match &g.api {
                    PolicyApi::Methods { resource_url } | PolicyApi::ReadWithGet { resource_url } => resource_url.clone(),
                    PolicyApi::Storage { bucket_url } => bucket_url.clone(),
                })
                .collect()
        };
        let buckets = on("roles/storage.objectAdmin", &runtime);
        assert_eq!(buckets.len(), 1);
        assert!(buckets[0].contains("/storage/v1/b/orders-prod-gcp-us-invoices-"), "{buckets:?}");
        let topics = on("roles/pubsub.publisher", &runtime);
        assert_eq!(topics.len(), 4, "two queues and their dead-letter topics: {topics:?}");
        assert!(topics.iter().all(|u| u.contains("/topics/orders-prod-gcp-us-")));
        let secrets = on("roles/secretmanager.secretAccessor", &runtime);
        assert_eq!(secrets.len(), 2);
        assert!(secrets.iter().all(|u| u.contains("/secrets/orders-prod-gcp-us-")));
        // project-wide roles are limited to what has no narrower scope
        let project_roles: Vec<&str> =
            grants.iter().filter(|g| matches!(&g.api, PolicyApi::Methods { resource_url } if resource_url.ends_with("/projects/acme-orders"))).map(|g| g.role.as_str()).collect();
        assert_eq!(project_roles, ["roles/datastore.user", "roles/eventarc.eventReceiver"]);
        assert!(!grants.iter().any(|g| g.role.contains("owner") || g.role.contains("editor") || g.role.ends_with(".admin")));
        // the Pub/Sub service agent can dead-letter the consumed queue only
        let agent = Member::ServiceAccount(x.pubsub_agent());
        assert_eq!(on("roles/pubsub.subscriber", &agent), ["https://pubsub.googleapis.com/v1/projects/acme-orders/subscriptions/orders-prod-gcp-us-render-invoice"]);
        // public invoker, plus the event invoker
        let invokers = grants.iter().filter(|g| g.role == "roles/run.invoker").map(|g| g.member.principal()).collect::<Vec<_>>();
        assert_eq!(invokers, ["allUsers", format!("serviceAccount:{}", x.events_email()).as_str()]);
    }

    #[test]
    fn models_need_a_role_only_if_they_are_googles() {
        let mut t = test_target("orders", "prod", "gcp-us");
        let mut m = manifest();
        m.vars.push(super::super::spec::VarSpec { name: "MODEL_A".into(), default: Some("anthropic:claude-opus-5-6".into()) });
        m.models = vec![super::super::spec::ModelSpec { var: "MODEL_A".into() }];
        let c = Clients::new(Arc::new(crate::rest::NoAuth));
        let role = |t: &TargetSpec| desired_grants(&c, &target(t), &m).into_iter().find(|g| g.role.ends_with("rondineModels"));
        assert!(role(&t).is_none() && !required_apis(&t, &m).contains(&MODELS_API));
        assert!(!service_env(&target(&t), &m).contains_key("RONDINE_GCP_LOCATION"));

        t.vars.insert("MODEL_A".into(), "vertex:eu/claude-opus-5-6".into());
        let g = role(&t).unwrap();
        assert_eq!((g.role.as_str(), g.member), ("projects/acme-orders/roles/rondineModels", Member::ServiceAccount(target(&t).runtime_email())));
        assert!(required_apis(&t, &m).contains(&MODELS_API));
        let b = crate::Bindings::from_vars(service_env(&target(&t), &m));
        assert_eq!(b.location.as_deref(), Some("us-central1"));
    }

    #[tokio::test]
    async fn the_role_for_models_is_created_once() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        // what the project has → the write that follows
        for (now, write) in [
            (None, Some("POST /v1/projects/acme-orders/roles HTTP/1.1")),
            (Some(json!({ "deleted": true })), Some("POST /v1/projects/acme-orders/roles/rondineModels:undelete HTTP/1.1")),
            (Some(json!({ "name": "r" })), None),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut c = Clients::new(Arc::new(crate::rest::NoAuth));
            c.apis.iam = format!("http://{}", listener.local_addr().unwrap());
            let writes = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let seen = writes.clone();
            tokio::spawn(async move {
                while let Ok((mut socket, _)) = listener.accept().await {
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let line = String::from_utf8_lossy(&buf[..n]).lines().next().unwrap_or_default().to_owned();
                    let get = line.starts_with("GET");
                    if !get {
                        seen.lock().unwrap().push(line);
                    }
                    let (status, body) = match &now {
                        None if get => ("404 Not Found", "{}".to_owned()),
                        Some(role) if get => ("200 OK", role.to_string()),
                        _ => ("200 OK", "{}".to_owned()),
                    };
                    let _ = socket.write_all(format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
                }
            });
            let t = test_target("orders", "prod", "gcp-us");
            ensure_models_role(&c, &target(&t), &|_| {}).await.unwrap();
            assert_eq!(writes.lock().unwrap().iter().map(String::as_str).collect::<Vec<_>>(), write.into_iter().collect::<Vec<_>>());
        }
    }

    #[test]
    fn event_sources_target_the_service() {
        let mut t = test_target("orders", "prod", "gcp-us");
        let x = target(&t);
        let j = job_body(&x, &manifest().schedules[0]);
        assert_eq!(j["httpTarget"]["uri"], "https://orders-prod-gcp-us-123456789012.us-central1.run.app/_rondine/events/tick/expire_abandoned");
        assert_eq!(j["timeZone"], "Etc/UTC");
        assert_eq!(j["schedule"], "0 3 * * *");
        assert_eq!(j["httpTarget"]["oidcToken"]["serviceAccountEmail"], x.events_email());
        assert!(check_owner("scheduler job", "j", &labels_in_description(j["description"].as_str().unwrap()), &t).is_ok());
        let tr = trigger_body(&x, "nam5");
        assert_eq!(tr["name"], "projects/acme-orders/locations/nam5/triggers/orders-prod-gcp-us-changes");
        assert_eq!(tr["eventFilters"][2]["value"], "orders-prod-gcp-us--outbox/{id}");
        assert_eq!(tr["destination"]["cloudRun"]["path"], "/_rondine/events/change");
        assert_eq!(tr["eventDataContentType"], "application/protobuf");
        let p = push_target(&x, "render-invoice");
        assert_eq!(p.endpoint, "https://orders-prod-gcp-us-123456789012.us-central1.run.app/_rondine/events/queue/render-invoice");
        assert_eq!(p.audience, x.service_url());
        assert_eq!(desired_schedules(&manifest(), &t).len(), 2);
        t.leader = false;
        let m = manifest();
        let names: Vec<&str> = desired_schedules(&m, &t).iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["warm"]);
        assert!(check_cron("0 3 * *").is_err());
    }
}

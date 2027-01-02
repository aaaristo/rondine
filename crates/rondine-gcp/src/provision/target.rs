//! The reconciler for one GCP target: read what exists, compare with what the app needs,
//! and apply idempotent steps in dependency order (re-run to finish after a failure).

use super::buckets::{apply_buckets, delete_buckets, plan_buckets, publish_assets};
use super::events::{apply_trigger, delete_trigger, plan_trigger};
use super::function::{apply_service, code_label, delete_repository, delete_service, ensure_repository, plan_repository, plan_service, run_service};
use super::image::{self, ContainerImage};
use super::permissions::{allow_database, apply_permissions, delete_permissions, ensure_service_account, plan_access, plan_models_role, plan_service_accounts, uses_vertex};
use super::{jobs, logs};
use super::uploads::{apply_uploads, plan_uploads};
use super::leftovers::{self, Leftovers};
use super::queues::{apply_push_subscriptions, apply_queues, delete_push_subscriptions, delete_queues, plan_queues};
use super::restore;
use super::schedules::{apply_schedules, check_cron, delete_schedules, plan_schedules};
use super::secrets::{apply_secrets, delete_secrets, plan_secrets};
use super::spec::{Database, ManifestSpec, Names, TargetSpec};
use super::tables::{delete_tables, ensure_collections, ensure_database, plan_tables, protect_database};
use super::{api_err, check_owner, labels_of, list_all, wait_op};
use crate::rest::{enc, ApiError, Rest, TokenSource};
use reqwest::Method;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

pub use super::function::operate;
pub use super::secrets::{secret_set, secret_status, secret_value, SecretStatus};
pub(super) use super::tables::database;
pub use super::tables::{desired_indexes, IndexDef};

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
pub(super) const MODELS_API: &str = "aiplatform.googleapis.com";

pub(super) fn required_apis(t: &TargetSpec, m: &ManifestSpec) -> Vec<&'static str> {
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
    pub dns: String,
    /// For domain mappings, which only the API of the region has; `{region}` is replaced.
    pub run_region: String,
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
            dns: g("dns"),
            run_region: "https://{region}-run.googleapis.com".to_owned(),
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
    /// The executable, for the images of jobs that have a base.
    pub binary: Vec<u8>,
    /// SHA-256 of the executable; its first 40 hex digits are the `rondine-code` label.
    pub hash: String,
}

impl Artifact {
    /// Builds the image for a static linux/amd64 executable.
    pub fn from_binary(binary: &[u8]) -> Result<Self> {
        Ok(Artifact { image: image::build(binary)?, binary: binary.to_vec(), hash: crate::rest::sha256_hex(binary) })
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

    pub(super) fn email(&self, account_id: &str) -> String {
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
    pub(super) fn location(&self) -> String {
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

    plan_service_accounts(c, &x, &mut steps).await?;
    plan_models_role(c, &x, m, &mut steps).await?;
    plan_tables(c, &x, m, &mut steps).await?;
    plan_buckets(c, &x, m, &mut steps).await?;
    plan_queues(c, &x, m, &mut steps).await?;
    plan_uploads(c, &x, m, &mut steps).await?;
    plan_secrets(c, &x, m, &mut steps).await?;
    plan_repository(c, &x, &mut steps).await?;
    plan_service(c, &x, m, artifact_hash, &mut steps).await?;
    jobs::plan(c, &x, m, artifact_hash, &mut steps).await?;
    plan_trigger(c, &x, m, &mut steps).await?;
    plan_schedules(c, &x, m, &mut steps).await?;
    let left = leftovers::find(c, &x, m, false).await?;
    steps.extend(left.ours.iter().filter(|l| l.kind != "subscription").map(|l| step(l.kind, "no longer declared", &l.physical, Change::Orphan)));
    plan_access(c, &x, m, &mut steps).await?;
    logs::plan_retention(c, &x, &mut steps).await?;

    if let Some(change) = lock_change(t.lock_data, is_locked(repository_labels(c, &x).await?.as_ref())) {
        steps.push(step("lock", "data", &x.n.base, change));
    }
    Ok(Plan { account: x.project.clone(), steps })
}

// ------------------------------------------------------------------ apply

pub(super) async fn create(c: &Clients, url: &str, body: &Value, what: &str) -> Result<Option<Value>> {
    match c.rest.post(url, body).await {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.is_conflict() => Ok(None), // exists (concurrently, or from an earlier attempt)
        Err(e) => Err(api_err(what)(e)),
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

/// Creates or updates everything the app needs on this target. Never deletes data.
pub async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact: &Artifact, log: &(dyn Fn(String) + Sync)) -> Result<Outputs> {
    let x = identity(c, t).await?;
    for s in &m.schedules {
        check_cron(&s.cron)?;
    }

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
    if t.database != Database::Project {
        // first, because its label says which database the app has
        ensure_repository(c, &x).await?;
        restore::note_database(c, &x).await?;
    }
    ensure_database(c, &x, log).await?;
    protect_database(c, &x, log).await?;
    ensure_collections(c, &x, m, log).await?;
    apply_buckets(c, &x, m, log).await?;
    publish_assets(c, &x, log).await?;
    apply_queues(c, &x, m, log).await?;
    apply_uploads(c, &x, m, log).await?;
    apply_secrets(c, &x, m).await?;

    // code
    ensure_repository(c, &x).await?;
    if let Some(on) = t.lock_data {
        set_data_lock(c, &x, on, log).await?;
    }
    let path = image::repository_path(&t.region, &x.project, &x.n.repository());
    let image_ref = image::push(&c.rest, &path, &artifact.image, &code_label(&artifact.hash)).await?;
    log(format!("image {image_ref}"));

    allow_database(c, &x, log).await?;
    // before the app switches: if this stops halfway, the next `up` finishes it
    restore::set_in_use(c, &x, log).await?;

    jobs::apply(c, &x, m, &image_ref, artifact, log).await?;
    // the service (before the grants and event sources that point at it)
    apply_service(c, &x, m, &image_ref, artifact, log).await?;

    // event sources
    apply_push_subscriptions(c, &x, m, log).await?;
    apply_permissions(c, &x, m, log).await?;
    apply_trigger(c, &x, m, log).await?;
    apply_schedules(c, &x, m, log).await?;
    logs::apply_retention(c, &x, log).await?;
    // now that nothing starts them any more
    jobs::delete(c, &x, &jobs::places(m), log).await?;
    Ok(Outputs { url: Some(x.service_url()), image: Some(image_ref) })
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

pub(super) async fn delete_labeled(c: &Clients, t: &TargetSpec, url: &str, kind: &str, physical: &str, log: &(dyn Fn(String) + Sync)) -> Result<bool> {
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

/// Removes the service and everything that delivers to it. Data (collections, buckets,
/// topics with their messages, secrets, images, the tasks queue) is kept unless
/// `delete_data` is set. Only resources labeled for this app, env and target are touched;
/// re-running after a partial failure is safe.
pub async fn down(c: &Clients, t: &TargetSpec, m: &ManifestSpec, delete_data: bool, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let mut settled = t.clone();
    let x = identity(c, t).await?;
    let mut left = Leftovers::default();
    if delete_data {
        let labels = repository_labels(c, &x).await?;
        check_unlocked(t, is_locked(labels.as_ref()))?;
        // what is there decides, not what the code says now
        let own = labels.is_some_and(|l| l.get(restore::DATABASE).is_some_and(|d| d == "own"));
        settled.database = if own { Database::Own } else { Database::Project };
        left = leftovers::find(c, &x.beside(&settled), m, true).await?;
    }

    // schedules
    delete_schedules(c, &x, log).await?;
    // change feed trigger
    delete_trigger(c, &x, log).await?;
    // push subscriptions (dead-letter subscriptions hold data and stay)
    delete_push_subscriptions(c, &x, m, log).await?;
    // the service
    delete_service(c, &x, log).await?;
    jobs::delete(c, &x, &[], log).await?;
    // project-level grants of our accounts and those on the apps it calls, then the accounts
    delete_permissions(c, &x, m, log).await?;
    if !delete_data {
        return Ok(());
    }

    restore::delete_copies(c, &x, log).await?;
    // the original tables
    let original = TargetSpec { data: None, ..settled };
    let x = x.beside(&original);
    if original.database == Database::Own {
        restore::delete_own(c, &x, log).await?;
    } else {
        delete_tables(c, &x, m, log).await?;
    }
    delete_buckets(c, &x, m, &left, log).await?;
    delete_queues(c, &x, m, &left, log).await?;
    delete_secrets(c, &x, m, &left, log).await?;
    delete_repository(c, &x, log).await?;
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::spec::{test_target, BucketSpec, ChangeHandlerSpec, IndexSpec, MessageHandlerSpec, QueueSpec, SecretSpec, TableSpec, VarSpec};
    use super::super::spec::ScheduleSpec;
    use super::*;

    pub(in super::super) fn manifest() -> ManifestSpec {
        ManifestSpec {
            calls: vec![],
            models: vec![],
            jobs: vec![],
            pieces: vec![],
            app: "orders".into(),
            tables: vec![
                TableSpec { name: "orders".into(), indexes: vec![IndexSpec { name: "by_status".into() }] },
                TableSpec { name: "idempotency".into(), indexes: vec![] },
            ],
            buckets: vec![BucketSpec { name: "invoices".into() }],
            queues: vec![QueueSpec { name: "render-invoice".into(), max_attempts: 3 }, QueueSpec { name: "audit".into(), max_attempts: 10 }],
            change_handlers: vec![ChangeHandlerSpec { table: "orders".into() }],
            message_handlers: vec![MessageHandlerSpec { queue: "render-invoice".into() }],
            upload_handlers: vec![],
            schedules: vec![
                ScheduleSpec { name: "expire_abandoned".into(), cron: "0 3 * * *".into(), run: "once_globally".into() },
                ScheduleSpec { name: "warm".into(), cron: "*/5 * * * *".into(), run: "every_region".into() },
            ],
            vars: vec![VarSpec { name: "SUPPORT_EMAIL".into(), default: None }, VarSpec { name: "FOOTER".into(), default: Some("thanks".into()) }],
            secrets: vec![SecretSpec { name: "WEBHOOK_TOKEN".into() }, SecretSpec { name: "STRIPE_KEY".into() }],
        }
    }

    pub(in super::super) fn target(t: &TargetSpec) -> Target<'_> {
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
        assert_eq!(calls.load(SeqCst), 12, "a deployed app tries as often, with shorter pauses");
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
}

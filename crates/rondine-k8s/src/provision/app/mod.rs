//! One app in one environment, on a cluster that has what the apps share: `rondine preview`, `up`, `down` and the commands about
//! an app that runs.
//!
//! There is no state file. The app has a namespace, which says whose it is, and everything else has names that follow from it.

mod ask;
mod data;
mod objects;
mod rollout;
pub(super) mod ship;

pub use super::{Change, Step};
pub use objects::Names;

use super::api::{each, Api, Ref, State};
use super::cluster::{has_room, same, summary, texts, try_storage, usable};
use super::placement::{Node, Placement};
use super::{dispatcher, files, parts, patch, postgres, Durability, PostgresSpec, Result, APP, FILES_SECRET, NAMESPACE};
use rondine::jobs::JobSpec;
use rondine::log::{Query, Stored, MAX_STORED};
use rondine::metrics::{Metrics, QueueMetrics};
use rondine::Timestamp;
use rondine_fetch::image::ContainerImage;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

type Log<'a> = &'a (dyn Fn(String) + Sync);

#[derive(Debug, Clone, Deserialize)]
pub struct Named {
    pub name: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Var {
    pub name: String,
    pub default: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Schedule {
    pub name: String,
    pub cron: String,
}

/// What of the app's manifest matters here.
#[derive(Debug, Clone, Deserialize)]
pub struct ManifestSpec {
    pub app: String,
    #[serde(default)]
    pub buckets: Vec<Named>,
    #[serde(default)]
    pub queues: Vec<Named>,
    #[serde(default)]
    pub schedules: Vec<Schedule>,
    #[serde(default)]
    pub vars: Vec<Var>,
    #[serde(default)]
    pub secrets: Vec<Named>,
    #[serde(default)]
    pub calls: Vec<String>,
    #[serde(default)]
    pub jobs: Vec<JobSpec>,
}

impl ManifestSpec {
    pub fn from_json(v: &Value) -> Result<Self> {
        serde_json::from_value(rondine::app::manifest_on(v, rondine::app::Cloud::K8s)).map_err(|e| format!("unexpected manifest: {e}"))
    }
}

/// An app's target on a cluster.
#[derive(Debug, Clone, Default)]
pub struct TargetSpec {
    pub app: String,
    pub env: String,
    pub target: String,
    /// The context of the kubeconfig.
    pub context: String,
    /// Where images go, such as `ghcr.io/acme`. `None`: straight into the nodes of a cluster made with kind.
    pub registry: Option<String>,
    /// A secret in [`NAMESPACE`] with which the cluster pulls them.
    pub pull_secret: Option<String>,
    /// Whether schedules that run once globally run here.
    pub leader: bool,
    pub vars: BTreeMap<String, String>,
    pub allowed_origins: Vec<String>,
    /// `Some(true)` puts the data lock on, `Some(false)` takes it off, `None` leaves it as it is.
    pub lock_data: Option<bool>,
    pub assets: Option<Arc<rondine::assets::AssetSet>>,
    pub compute: rondine::compute::Compute,
    pub private: bool,
    pub callees: BTreeMap<String, rondine::calls::Callee>,
    pub production: bool,
    pub options: Options,
}

/// What a target sets under the names of Kubernetes and Knative.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Options {
    /// Of `web` and `work`.
    pub pods: Pods,
    /// Of `work` alone, instead of those.
    pub work: Pods,
    /// `web` or `work`, and fields of its Knative Service, or `jobs`, and fields of every Kubernetes Job.
    pub patches: Vec<(String, Value)>,
    pub postgres: AppPostgres,
    /// A storage for this app alone.
    pub storage: Option<AppStorage>,
    pub accept_data_loss: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Pods {
    pub memory_mb: Option<u32>,
    pub max_instances: Option<u32>,
    pub requests_per_instance: Option<u32>,
    pub cpu: Option<f64>,
    pub cpu_limit: Option<f64>,
    /// In seconds.
    pub scale_to_zero_after: Option<u32>,
    pub scale_down_delay: Option<u32>,
    pub node_selector: BTreeMap<String, String>,
    pub tolerations: Vec<Value>,
}

/// Where the app's documents are.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AppPostgres {
    /// In the PostgreSQL of the cluster.
    #[default]
    Shared,
    /// In one that only this app has.
    Dedicated(PostgresSpec),
    /// In a database that somebody else looks after. This secret in [`NAMESPACE`] has its `url`, and its `ca.crt` if that one isn't public.
    Existing(String),
}

impl AppPostgres {
    /// How the app's namespace remembers it.
    fn mark(&self) -> String {
        match self {
            AppPostgres::Shared => "shared".into(),
            AppPostgres::Dedicated(_) => "dedicated".into(),
            AppPostgres::Existing(secret) => format!("existing/{secret}"),
        }
    }
}

impl Pods {
    /// What is set, for people.
    fn describe(&self) -> Vec<String> {
        let mut out = Vec::new();
        out.extend(self.memory_mb.map(|n| format!("memory {n} MB")));
        out.extend(self.cpu.map(|n| format!("CPU {n}")));
        out.extend(self.cpu_limit.map(|n| format!("CPU limit {n}")));
        out.extend(self.max_instances.map(|n| format!("maximum instances {n}")));
        out.extend(self.requests_per_instance.map(|n| format!("requests per instance {n}")));
        out.extend(self.scale_to_zero_after.map(|n| format!("scale to zero after {n} s")));
        out.extend(self.scale_down_delay.map(|n| format!("scale down delay {n} s")));
        out.extend(self.node_selector.iter().map(|(k, v)| format!("nodes with {k}={v}")));
        out.extend(self.tolerations.iter().map(|t| format!("tolerates {}", t["key"].as_str().unwrap_or("everything"))));
        out
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct AppStorage {
    pub endpoint: String,
    pub region: String,
}

/// The cluster, and what `rondine cluster up` wrote down about it.
pub struct Clients {
    api: Api,
    shared: BTreeMap<String, String>,
}

impl Clients {
    pub async fn connect(context: &str) -> Result<Clients> {
        let api = Api::connect(context).await?;
        let found = api.get(&Ref::new("v1", "ConfigMap", Some(NAMESPACE), "cluster")).await?;
        let shared = found.and_then(|v| serde_json::from_value(v["data"].clone()).ok());
        let shared: BTreeMap<String, String> = shared.ok_or_else(|| format!("the cluster of context `{context}` has nothing for apps yet; run `rondine cluster up` first"))?;
        if let Some(a) = shared.get("authority") {
            // the registry and the storage may have a certificate of it
            rondine_fetch::trust(a).map_err(text)?;
        }
        Ok(Clients { api, shared })
    }

    async fn secret(&self, namespace: &str, name: &str) -> Result<Option<BTreeMap<String, String>>> {
        Ok(self.api.get(&Ref::new("v1", "Secret", Some(namespace), name)).await?.map(|v| texts(&v["data"])))
    }
}

#[derive(Debug, Clone)]
pub struct Plan {
    pub account: String,
    pub steps: Vec<Step>,
}

impl Plan {
    pub fn has_changes(&self) -> bool {
        self.steps.iter().any(|s| matches!(s.change, Change::Create | Change::Update(_) | Change::Delete))
    }
}

pub struct Outputs {
    pub url: Option<String>,
}

pub struct Status {
    pub account: String,
    pub deployed: bool,
    pub code: Option<String>,
    pub last_modified: Option<String>,
    pub url: Option<String>,
}

/// The app's program in an image.
pub struct Artifact {
    pub image: ContainerImage,
    binary: Vec<u8>,
}

impl Artifact {
    pub fn from_binary(binary: &[u8]) -> Result<Self> {
        Ok(Artifact { image: rondine_fetch::image::build(binary, "amd64").map_err(text)?, binary: binary.to_vec() })
    }

    /// The images of jobs that have a base, by that base. The base itself stays in its registry until the image is pushed.
    async fn for_jobs(&self, m: &ManifestSpec) -> Result<BTreeMap<String, ContainerImage>> {
        let mut out = BTreeMap::new();
        for base in JobSpec::bases(&m.jobs).into_iter().flatten() {
            out.insert(base.to_owned(), rondine_fetch::image::build_for_job(&self.binary, "amd64", Some(base)).await.map_err(text)?);
        }
        Ok(out)
    }
}

fn text(e: rondine::Error) -> String {
    e.message().to_owned()
}

fn step(kind: &'static str, logical: &str, physical: &str, change: Change) -> Step {
    Step { kind, logical: logical.to_owned(), physical: physical.to_owned(), change }
}

/// The app as it is in the cluster.
struct Live {
    namespace: Option<Value>,
    /// What Rondine made up for the app, such as its password.
    own: BTreeMap<String, String>,
}

impl Live {
    /// Refuses a namespace that isn't the app's.
    async fn look(c: &Clients, t: &TargetSpec) -> Result<Live> {
        let n = Names::new(t);
        let r = objects::namespace_ref(&n);
        let (namespace, own) = tokio::try_join!(c.api.get(&r), c.secret(NAMESPACE, &n.base))?;
        if let Some(ns) = &namespace {
            let whose = ns["metadata"]["annotations"][objects::OWNER].as_str().unwrap_or("something that isn't Rondine's");
            if whose != objects::owner(t) {
                return Err(format!("the namespace `{}` belongs to {whose}", n.base));
            }
            if ns["metadata"]["deletionTimestamp"].is_string() {
                return Err(format!("the namespace `{}` is being deleted; try again in a moment", n.base));
            }
        }
        Ok(Live { namespace, own: own.unwrap_or_default() })
    }

    fn annotation(&self, name: &str) -> Option<&str> {
        self.namespace.as_ref()?["metadata"]["annotations"][name].as_str()
    }

    /// Where the documents of an app are that has been deployed here. Without its secret, there are none yet.
    fn postgres(&self) -> Option<&str> {
        (!self.own.is_empty()).then(|| self.annotation(objects::POSTGRES).unwrap_or("shared"))
    }

    /// The storage of the app alone.
    fn storage(&self) -> Option<BTreeMap<String, String>> {
        data::own_storage(&self.own)
    }

    fn locked(&self) -> bool {
        self.annotation(objects::LOCK).is_some()
    }

    /// Every bucket that the app ever had here: the name in the code, and the one in the storage.
    fn buckets(&self) -> BTreeMap<String, String> {
        self.annotation(objects::BUCKETS).and_then(|b| serde_json::from_str(b).ok()).unwrap_or_default()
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

/// Everything that an app gets, from what is there and what the code says.
async fn wanted(c: &Clients, t: &TargetSpec, m: &ManifestSpec, live: &Live, images: &Images, called: &[Called]) -> Result<objects::Objects> {
    stays_where_it_is(t, live)?;
    let ca;
    let mut url = None;
    match &t.options.postgres {
        AppPostgres::Shared => {
            let found = c.secret(NAMESPACE, "postgres-ca").await?;
            ca = found.and_then(|s| s.get("ca.crt").cloned()).ok_or("the cluster has no PostgreSQL yet; run `rondine cluster up` first")?;
        }
        // none until it has been installed
        AppPostgres::Dedicated(_) => ca = c.secret(NAMESPACE, &format!("{}-ca", Names::new(t).postgres().0)).await?.and_then(|s| s.get("ca.crt").cloned()).unwrap_or_default(),
        AppPostgres::Existing(name) => {
            let found = c.secret(NAMESPACE, name).await?.ok_or_else(|| format!("there is no secret `{name}` in the namespace `{NAMESPACE}` with the address of the database. Make one with `kubectl create secret generic {name} -n {NAMESPACE} --from-literal=url=postgres://.. --from-file=ca.crt=..`"))?;
            let of = |k: &str, what: &str| found.get(k).filter(|v| !v.is_empty()).cloned().ok_or_else(|| format!("the secret `{name}` in the namespace `{NAMESPACE}` has no `{k}`, {what}"));
            url = Some(of("url", "the address of the database with its user and password")?);
            ca = of("ca.crt", "the certificate authority of the database")?;
            let mine = Names::new(t).base;
            let all = c.api.list("v1", "Namespace", None, APP).await?;
            if let Some(other) = all.iter().find(|n| n["metadata"]["name"] != mine.as_str() && n["metadata"]["annotations"][objects::POSTGRES] == t.options.postgres.mark()) {
                return Err(format!("`{}` has its documents in the database of the secret `{name}`; every app needs one of its own", other["metadata"]["annotations"][objects::OWNER].as_str().unwrap_or("another app")));
            }
        }
    }
    let files = match &t.options.storage {
        Some(s) => Some(files::key_for(&s.endpoint, &s.region, &live.storage().unwrap_or_default())?),
        None => c.secret(NAMESPACE, FILES_SECRET).await?,
    };
    if files.is_none() && !m.buckets.is_empty() {
        return Err("the app has files, but the cluster has no storage for them; add `.storage(..)` to the cluster or to the app".into());
    }
    let pull = match t.pull_secret.as_ref().or(c.shared.get("pull")) {
        Some(name) => Some(dispatcher::pull_secret(&c.api, name).await?),
        None => None,
    };
    let password = c.secret(NAMESPACE, dispatcher::NAME).await?.and_then(|mut s| s.remove("password")).ok_or("the cluster has nothing that wakes apps yet; run `rondine cluster up` again")?;
    let calls = called.iter().filter_map(|a| Some((a.base.clone(), a.key.clone()?))).collect();
    objects::wanted(&objects::Inputs { t, m, shared: &c.shared, dispatcher: &password, live_buckets: live.buckets(), locked: live.locked(), own: &live.own, ca: &ca, url: url.as_deref(), files: files.as_ref(), image: &images.app, job_images: &images.jobs, calls: &calls, pull: pull.as_ref() })
}

/// The names of the images in the cluster.
struct Images {
    app: String,
    /// By the places of the jobs.
    jobs: BTreeMap<String, String>,
}

impl Images {
    fn new(t: &TargetSpec, m: &ManifestSpec, artifact: &Artifact, based: &BTreeMap<String, ContainerImage>) -> Result<Images> {
        let app = ship::reference(t, &artifact.image.digest)?;
        let mut jobs = BTreeMap::new();
        for job in JobSpec::places(&m.jobs) {
            let image = match job.base.as_deref().and_then(|b| Some((b, based.get(b)?))) {
                Some((base, image)) => ship::reference_on(t, base, &image.digest)?,
                None => app.clone(),
            };
            jobs.insert(job.place(), image);
        }
        Ok(Images { app, jobs })
    }

    /// Those that run.
    fn live(service: Option<&Value>) -> Images {
        let image = |j: &Value| j["spec"]["template"]["spec"]["containers"][0]["image"].as_str().unwrap_or_default().to_owned();
        Images { app: service.and_then(objects::image).unwrap_or_default().to_owned(), jobs: service.map(objects::jobs_of).unwrap_or_default().iter().map(|(p, j)| (p.clone(), image(j))).collect() }
    }
}

/// An app in the cluster that this one calls.
struct Called {
    app: String,
    /// Its namespace.
    base: String,
    /// For calls from this app. None: the other one isn't there.
    key: Option<String>,
}

impl Called {
    async fn find(c: &Clients, t: &TargetSpec, m: &ManifestSpec) -> Result<Vec<Called>> {
        let own = Names::new(t).base;
        let all: Vec<(String, TargetSpec)> = m.calls.iter().map(|app| (app, t.callees.get(app).cloned().unwrap_or_default())).filter(|(_, at)| at.url.is_none()).map(|(app, at)| (app.clone(), objects::callee(t, app, &at))).collect();
        each(&all, |(app, at)| {
            let (n, own, app) = (Names::new(at), &own, app.clone());
            async move {
                let web = objects::service_ref(&n, objects::WEB);
                let (secret, web) = tokio::try_join!(c.secret(NAMESPACE, &n.base), c.api.get(&web))?;
                let key = secret.filter(|_| web.is_some()).and_then(|mut s| s.remove(crate::platform::own::KEY));
                Ok(Called { app, key: key.map(|k| crate::sign::calling(k.as_bytes(), own)), base: n.base })
            }
        })
        .await
    }

    fn missing(&self) -> String {
        format!("`{}` isn't deployed in this cluster, where it would be `{}`; deploy it first", self.app, self.base)
    }
}

/// Options can't move data.
fn stays_where_it_is(t: &TargetSpec, live: &Live) -> Result<()> {
    let wanted = t.options.postgres.mark();
    if let Some(have) = live.postgres().filter(|h| *h != wanted) {
        return Err(format!("the documents of the app are in the PostgreSQL `{have}`, and `.postgres(..)` now says `{wanted}`. Rondine doesn't move them. To begin without them, run `rondine down {} --delete-data` with the old setting first", t.env));
    }
    let (have, wanted) = (live.storage().and_then(|s| s.get("endpoint").cloned()), t.options.storage.as_ref().map(|s| s.endpoint.clone()));
    if !live.buckets().is_empty() && have != wanted {
        let name = |s: Option<String>| s.unwrap_or_else(|| "the storage of the cluster".into());
        return Err(format!("the files of the app are at {}, and `.storage(..)` now says {}. Rondine doesn't move them. To begin without them, run `rondine down {} --delete-data` with the old setting first", name(have), name(wanted), t.env));
    }
    Ok(())
}

/// Nodes and places for a PostgreSQL of the app alone.
async fn places(c: &Clients, options: &PostgresSpec) -> Result<(Vec<Node>, Placement)> {
    let nodes = usable(&c.api.list("v1", "Node", None, "").await?);
    let p = objects::placement(&c.shared, options.instances);
    has_room(&p, &nodes)?;
    Ok((nodes, p))
}

/// What can be lost with the PostgreSQL that the app uses. Nothing is known about one that somebody else looks after.
fn can_be_lost(c: &Clients, t: &TargetSpec) -> Option<&'static str> {
    let (instances, preferred) = match &t.options.postgres {
        AppPostgres::Existing(_) => return None,
        AppPostgres::Dedicated(o) => (objects::placement(&c.shared, o.instances).instances(), o.durability == Durability::Preferred),
        AppPostgres::Shared => {
            let instances = c.shared.get("instances").and_then(|n| n.parse().ok());
            (objects::placement(&c.shared, instances).instances(), c.shared.get("durability").is_some_and(|d| d == "preferred"))
        }
    };
    if instances == 1 {
        Some("PostgreSQL has one instance: if its disk is lost, so are the documents")
    } else if preferred {
        Some("PostgreSQL confirms writes that only one instance has: if that one is lost, so are they")
    } else {
        None
    }
}

fn change(state: &State) -> Change {
    match state {
        State::New => Change::Create,
        State::Same => Change::Keep,
        State::Differs(fields, other) => {
            let (code, mut rest): (Vec<String>, Vec<String>) = fields.iter().cloned().partition(|f| f.contains(".containers[0].image:"));
            if !code.is_empty() {
                rest.insert(0, "new code".into());
            }
            Change::Update(summary(&rest, other.as_deref()))
        }
    }
}

/// Without an `artifact`, with the images that run.
pub async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact: Option<&Artifact>) -> Result<Plan> {
    let n = Names::new(t);
    let live = Live::look(c, t).await?;
    let running = c.api.get(&objects::service_ref(&n, objects::WORK)).await?;
    let images = match artifact {
        Some(a) => Images::new(t, m, a, &a.for_jobs(m).await?)?,
        None => Images::live(running.as_ref()),
    };
    let called = Called::find(c, t, m).await?;
    let w = wanted(c, t, m, &live, &images, &called).await?;
    let mut steps = vec![step("namespace", &t.app, &n.base, if live.namespace.is_some() { Change::Keep } else { Change::Create })];
    if let Some(what) = can_be_lost(c, t) {
        if t.production && !t.options.accept_data_loss {
            return Err(format!("{what}. `.accept_data_loss()` on the target `{}` confirms that this is fine in production", t.target));
        }
        steps.push(step("postgres", "safety", "", Change::Attention(what.into())));
    }
    if let AppPostgres::Dedicated(options) = &t.options.postgres {
        steps.extend(own_postgres(c, t, options, &w.postgres).await?);
    }
    for (kind, logical, objects) in [("database", t.app.as_str(), &w.database), ("settings", "app", &w.settings)] {
        steps.push(step(kind, logical, &n.base, together(c, objects).await?));
    }
    steps.extend(data::plan(c, t, m, &w, &live).await?);
    let secrets = c.secret(&n.base, objects::SECRETS).await?.unwrap_or_default();
    for s in &m.secrets {
        let change = if secrets.contains_key(&s.name) { Change::Keep } else { Change::Attention(format!("no value yet: rondine secret set {} {}", t.env, s.name)) };
        steps.push(step("secret", &s.name, &format!("{}/{}", n.base, objects::SECRETS), change));
    }
    let keys: BTreeMap<String, String> = match called.is_empty() {
        true => BTreeMap::new(),
        false => c.secret(&n.base, objects::OWN).await?.and_then(|s| serde_json::from_str(s.get(crate::platform::own::CALLS)?).ok()).unwrap_or_default(),
    };
    for a in &called {
        let change = match (&a.key, keys.get(&a.base)) {
            (None, _) => Change::Attention(a.missing()),
            (Some(_), None) => Change::Create,
            (Some(key), Some(have)) if key == have => Change::Keep,
            (Some(_), Some(_)) => Change::Update("a new key".into()),
        };
        steps.push(step("call", &a.app, &a.base, change));
    }
    steps.extend(jobs(t, &running.as_ref().map(objects::jobs_of).unwrap_or_default(), &w));
    for s in &w.services {
        let r = Ref::of(s);
        let mut state = c.api.state(s).await.map_err(patch::hint)?;
        // the lines of the jobs say it
        if let (State::Differs(fields, _), Some(at)) = (&mut state, objects::jobs_at(s)) {
            fields.retain(|f| !f.starts_with(&at));
            if fields.is_empty() {
                fields.push("new settings of jobs".into());
            }
        }
        steps.push(step("service", &r.name, &r.to_string(), change(&state)));
        let mut set = objects::pods(t, r.name == objects::WORK).describe();
        set.extend(t.compute.always_on.filter(|_| r.name == objects::WEB).map(|n| format!("always on {n}")));
        if !set.is_empty() {
            steps.push(step("options", &r.name, &set.join(", "), same(&[&state])));
        }
        for (_, fields) in t.options.patches.iter().filter(|(part, _)| *part == r.name) {
            steps.push(step("patch", &r.name, &patch::paths(fields).join(", "), patch::change(&state, fields)));
        }
    }
    let change = match dispatcher::entry(&c.api, &n.base).await? {
        None => Change::Create,
        Some(e) if Some(&e) == w.entry.as_ref() => Change::Keep,
        Some(_) => Change::Update("how to reach the app".into()),
    };
    steps.push(step("waking", objects::WORK, "by the dispatcher, for changes, messages, schedules and files", change));
    steps.extend(never_sleeps(m, objects::awake(t)));
    if let Some(s) = &t.options.storage {
        steps.push(step("storage", "files", &s.endpoint, if live.storage().is_some() { Change::Keep } else { Change::Create }));
        steps.extend(try_storage(&files::key_for(&s.endpoint, &s.region, &live.storage().unwrap_or_default())?, t.production).await?);
    }
    if live.annotation(objects::UNFINISHED).is_some() {
        steps.push(step("deploy", "before this", &n.base, Change::Update("wasn't finished; this finishes it".into())));
    }
    steps.extend(address(c, t, &w).await?);
    if t.registry.is_none() {
        steps.extend(ship::note(c).await?);
    }
    if let Some(change) = lock_change(t.lock_data, live.locked()) {
        steps.push(step("lock", "data", &n.base, change));
    }
    Ok(Plan { account: c.api.address.clone(), steps })
}

/// A line for every place of jobs, and one for every patch of them.
fn jobs(t: &TargetSpec, have: &BTreeMap<String, Value>, w: &objects::Objects) -> Vec<Step> {
    let wanted = w.services.first().map(objects::jobs_of).unwrap_or_default();
    let image = |j: &Value| j["spec"]["template"]["spec"]["containers"][0]["image"].clone();
    let change = |place: &String| match (wanted.get(place), have.get(place)) {
        (None, _) => Change::Delete,
        (_, None) => Change::Create,
        (Some(a), Some(b)) if a == b => Change::Keep,
        (Some(a), Some(b)) if image(a) != image(b) => Change::Update("new code".into()),
        _ => Change::Update("new settings".into()),
    };
    let places: BTreeSet<&String> = wanted.keys().chain(have.keys()).collect();
    let mut steps: Vec<Step> = places.into_iter().map(|p| step("jobs", p, "a Kubernetes Job for each", change(p))).collect();
    let settings = |all: &BTreeMap<String, Value>| {
        let mut all = all.clone();
        all.values_mut().for_each(|j| j["spec"]["template"]["spec"]["containers"][0]["image"] = Value::Null);
        all
    };
    let patched = match settings(have) == settings(&wanted) {
        true => Change::Keep,
        false if have.is_empty() => Change::Create,
        false => Change::Update("new or changed".into()),
    };
    for (_, fields) in t.options.patches.iter().filter(|(part, _)| part == objects::JOBS) {
        steps.push(step("patch", objects::JOBS, &patch::paths(fields).join(", "), patched.clone()));
    }
    steps
}

/// What keeps an app awake that has nothing to do. `after`: how long its last pod stays, in seconds.
fn never_sleeps(m: &ManifestSpec, after: u32) -> Option<Step> {
    // Knative first looks at a whole minute without requests
    let awake = (i64::from(after) + 60) * 1000;
    let often = |cron: &str| -> bool {
        let Ok(cron) = cron.parse::<rondine::schedule::Cron>() else { return false };
        // over a day, because one may be for the day only
        let start = Timestamp::from_millis(1_800_000_000_000);
        let mut t = start;
        while t.as_millis() - start.as_millis() < 24 * 3_600_000 {
            match cron.next_after(t) {
                Some(next) if next.as_millis() - t.as_millis() <= awake => t = next,
                _ => return false,
            }
        }
        true
    };
    let all: Vec<&str> = m.schedules.iter().filter(|s| often(&s.cron)).map(|s| s.name.as_str()).collect();
    (!all.is_empty()).then(|| step("schedule", &all.join(", "), "", Change::Attention("runs so often that the app never sleeps".into())))
}

/// The lines of a PostgreSQL that only this app has.
async fn own_postgres(c: &Clients, t: &TargetSpec, options: &PostgresSpec, all: &[Value]) -> Result<Vec<Step>> {
    let name = Names::new(t).postgres().0;
    let (nodes, p) = places(c, options).await?;
    if let Some(live) = c.api.get(&postgres::named(&name)).await? {
        postgres::can_become(&live, options.disk_gb.unwrap_or(parts::DISK_GB), options.storage_class.as_deref(), p.instances())?;
    }
    let mut steps = vec![step("postgres", "dedicated", &format!("{NAMESPACE}/{name}"), together(c, all).await?)];
    let set = options.describe();
    if !set.is_empty() {
        let states = each(all, |o| c.api.state(o)).await?;
        steps.push(step("options", "postgres", &set.join(", "), same(&states.iter().collect::<Vec<_>>())));
    }
    for (i, why) in postgres::misplaced(&postgres::instances(&c.api, &postgres::named(&name)).await?, &nodes, &p) {
        steps.push(step("postgres", "instance", &i.name, Change::Update(format!("moves, {why}; this takes time"))));
    }
    Ok(steps)
}

/// One line for objects that belong together.
async fn together(c: &Clients, all: &[Value]) -> Result<Change> {
    let states = each(all, |o| c.api.state(o)).await?;
    if states.iter().all(|s| matches!(s, State::New)) {
        return Ok(Change::Create);
    }
    let changes: Vec<String> = all
        .iter()
        .zip(&states)
        .filter_map(|(o, s)| {
            let kind = o["kind"].as_str().unwrap_or_default();
            match s {
                State::Same => None,
                State::New => Some(format!("a new {kind}")),
                State::Differs(fields, _) => Some(format!("{kind}: {}", fields.first().cloned().unwrap_or_default())),
            }
        })
        .collect();
    Ok(if changes.is_empty() { Change::Keep } else { Change::Update(summary(&changes, None)) })
}

/// The public name of the app, and the ones that it had before.
async fn address(c: &Clients, t: &TargetSpec, w: &objects::Objects) -> Result<Vec<Step>> {
    let mut steps = Vec::new();
    if let Some(url) = &w.url {
        steps.push(step("address", "web", url, together(c, &w.address).await?));
    } else if !t.private {
        steps.push(step("address", "web", "", Change::Attention("only inside the cluster, which has no `.domain(..)`".into())));
    }
    steps.extend(old_addresses(c, t, w).await?.iter().filter(|r| r.kind == "DomainMapping").map(|r| step("address", "web", &r.name, Change::Delete)));
    Ok(steps)
}

async fn old_addresses(c: &Clients, t: &TargetSpec, w: &objects::Objects) -> Result<Vec<Ref>> {
    let n = Names::new(t);
    let selector = objects::selector(t);
    let (mappings, claims) = tokio::try_join!(c.api.list(objects::MAPPING, "DomainMapping", Some(&n.base), &selector), c.api.list(objects::CLAIM, "ClusterDomainClaim", None, &selector))?;
    let claims = claims.into_iter().filter(|o| o["spec"]["namespace"] == n.base.as_str());
    Ok(mappings.iter().cloned().chain(claims).map(|o| Ref::of(&o)).filter(|r| !w.address.iter().any(|a| Ref::of(a) == *r)).collect())
}

pub async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, artifact: &Artifact, log: Log<'_>) -> Result<Outputs> {
    let n = Names::new(t);
    let live = Live::look(c, t).await?;
    let based = artifact.for_jobs(m).await?;
    let images = Images::new(t, m, artifact, &based)?;
    let called = Called::find(c, t, m).await?;
    if let Some(a) = called.iter().find(|a| a.key.is_none()) {
        return Err(a.missing());
    }
    let mut w = wanted(c, t, m, &live, &images, &called).await?;
    for claim in &w.address {
        let r = Ref::of(claim);
        if let Some(other) = c.api.get(&r).await?.as_ref().and_then(|o| o["spec"]["namespace"].as_str()).filter(|o| r.kind == "ClusterDomainClaim" && *o != n.base) {
            return Err(format!("the address {} belongs to the namespace `{other}`", r.name));
        }
    }

    // first, because it can fail and changes nothing for the app that runs
    ship::ship(t, &images.app, &artifact.image, log).await?;
    for (base, image) in &based {
        ship::ship(t, &ship::reference_on(t, base, &image.digest)?, image, log).await?;
    }
    // whoever finds this later knows that there is something to finish
    let mut namespace = w.namespace.clone();
    namespace["metadata"]["annotations"][objects::UNFINISHED] = json!("1");
    c.api.apply(&namespace).await?;
    if let AppPostgres::Dedicated(options) = &t.options.postgres {
        // the password first: it says from now on where the documents are
        c.api.apply(&w.database[0]).await?;
        let (nodes, p) = places(c, options).await?;
        postgres::install(&c.api, &w.postgres.iter().collect::<Vec<_>>(), &nodes, &p, print).await?;
        log("a PostgreSQL for this app alone".into());
        // only now there is its certificate
        w = wanted(c, t, m, &Live::look(c, t).await?, &images, &called).await?;
    }
    data::database(c, &w.database, log).await?;
    data::buckets(c, t, m, &w, log).await?;
    for o in &w.settings {
        c.api.apply(o).await?;
    }
    if let Some(why) = rollout::bring_up(c, &n, &w, log).await? {
        c.api.apply(&w.namespace).await?;
        return Err(why);
    }
    if m.jobs.is_empty() {
        for o in objects::right_to_jobs(t).iter().rev() {
            c.api.delete(&Ref::of(o)).await?;
        }
    }
    dispatcher::set_entry(&c.api, &n.base, w.entry.as_ref()).await?;
    for r in old_addresses(c, t, &w).await? {
        c.api.delete(&r).await?;
    }
    for o in &w.address {
        c.api.apply(o).await?;
    }
    if let (Some(url), Some(mapping)) = (&w.url, w.address.last().map(Ref::of)) {
        c.api.wait(url, 120, print, || rollout::not_ready(&c.api, &mapping)).await?;
    }
    c.api.apply(&w.namespace).await?;
    Ok(Outputs { url: w.url })
}

/// What [`Api::wait`] says while it waits.
fn print(line: String) {
    println!("  {line}");
}

pub async fn status(c: &Clients, t: &TargetSpec) -> Result<Status> {
    let n = Names::new(t);
    Live::look(c, t).await?;
    let web = c.api.get(&objects::service_ref(&n, objects::WEB)).await?;
    let revision = match web.as_ref().and_then(|w| w["status"]["latestReadyRevisionName"].as_str()) {
        Some(r) => c.api.get(&objects::revision_ref(&n, r)).await?,
        None => None,
    };
    let mappings = c.api.list(objects::MAPPING, "DomainMapping", Some(&n.base), &objects::selector(t)).await?;
    let host = mappings.first().and_then(|o| o["metadata"]["name"].as_str());
    Ok(Status {
        account: c.api.address.clone(),
        deployed: revision.is_some(),
        code: revision.as_ref().and_then(|r| r["spec"]["containers"][0]["image"].as_str()).map(ship::code),
        last_modified: revision.as_ref().and_then(|r| r["metadata"]["creationTimestamp"].as_str()).map(str::to_owned),
        url: host.map(|h| objects::url(h, &c.shared)),
    })
}

pub async fn data_locked(c: &Clients, t: &TargetSpec) -> Result<bool> {
    Ok(Live::look(c, t).await?.locked())
}

/// Buckets that the app no longer declares, by their names in the storage.
pub async fn leftovers(c: &Clients, t: &TargetSpec, m: &ManifestSpec) -> Result<Vec<String>> {
    let buckets = Live::look(c, t).await?.buckets();
    Ok(buckets.into_iter().filter(|(logical, _)| !m.buckets.iter().any(|b| b.name == *logical)).map(|(_, physical)| physical).collect())
}

/// Takes the app away. Its namespace stays with its secrets, and so do its database and its buckets, unless `delete_data`.
pub async fn down(c: &Clients, t: &TargetSpec, delete_data: bool, log: Log<'_>) -> Result<()> {
    let n = Names::new(t);
    let live = Live::look(c, t).await?;
    if delete_data && (live.locked() || t.lock_data == Some(true)) {
        return Err(format!("the data of `{}` in env `{}` is locked; to delete it, add `.allow_data_deletion()` to the environment and run `rondine up {}` first", t.target, t.env, t.env));
    }
    dispatcher::set_entry(&c.api, &n.base, None).await?;
    let nothing = objects::Objects::default();
    for r in old_addresses(c, t, &nothing).await? {
        c.api.delete(&r).await?;
        log(format!("{} {}", r.kind, r.name));
    }
    for name in [objects::WORK, objects::WEB] {
        let r = objects::service_ref(&n, name);
        if c.api.get(&r).await?.is_some() {
            c.api.delete(&r).await?;
            log(format!("service {r}"));
        }
    }
    let jobs: Vec<Ref> = c.api.list("batch/v1", "Job", Some(&n.base), &objects::selector(t)).await?.iter().map(Ref::of).collect();
    for r in &jobs {
        c.api.delete(r).await?;
    }
    if !jobs.is_empty() {
        log(format!("{} jobs", jobs.len()));
    }
    if !delete_data {
        return Ok(());
    }
    // requests and handlers that go on may still write
    c.api.wait("the end of its pods", 960, print, || async {
        let pods = c.api.list("v1", "Pod", Some(&n.base), &objects::selector(t)).await?;
        Ok((!pods.is_empty()).then(|| format!("{} still work", pods.len())))
    })
    .await?;
    data::delete(c, &n, &live, log).await?;
    if live.namespace.is_some() {
        let r = objects::namespace_ref(&n);
        c.api.delete(&r).await?;
        c.api.wait("the end of its namespace", 300, print, || async { Ok(c.api.get(&r).await?.map(|_| "still there".to_owned())) }).await?;
        log(format!("namespace {}", n.base));
    }
    Ok(())
}

/// Stores a secret of the app. Its pods have the new value after about a minute.
pub async fn secret_set(c: &Clients, t: &TargetSpec, name: &str, value: &str) -> Result<String> {
    let n = Names::new(t);
    if Live::look(c, t).await?.namespace.is_none() {
        c.api.apply(&objects::namespace(t, &BTreeMap::new(), t.lock_data == Some(true), false)).await?;
    }
    let r = Ref::new("v1", "Secret", Some(&n.base), objects::SECRETS);
    if c.api.get(&r).await?.is_none() {
        c.api.apply(&objects::secret(t, &n.base, objects::SECRETS, &BTreeMap::new())).await?;
    }
    c.api.patch(&r, &json!({ "data": objects::encoded(&BTreeMap::from([(name.to_owned(), value.to_owned())])) })).await?;
    Ok(format!("{r}, key {name}"))
}

pub async fn secret_value(c: &Clients, t: &TargetSpec, name: &str) -> Result<Option<String>> {
    Live::look(c, t).await?;
    Ok(c.secret(&Names::new(t).base, objects::SECRETS).await?.and_then(|mut s| s.remove(name)))
}

/// Asks the deployed app to do something (see [`rondine::operate`]).
pub async fn operate(c: &Clients, t: &TargetSpec, op: &rondine::operate::Operation) -> Result<Value> {
    let n = Names::new(t);
    let live = Live::look(c, t).await?;
    let key = live.own.get(crate::platform::own::KEY).ok_or("nothing is deployed here; run `rondine up` first")?;
    let body = serde_json::to_vec(op).map_err(|e| e.to_string())?;
    let (status, answer) = ask::ask(c, &n, objects::WEB, crate::sign::Purpose::Operate, rondine::operate::ROUTE, &body, key).await?;
    rondine::operate::Answer::from_http(status, &answer).map_err(text)
}

/// The lines since `q.since` of the pods that are there, also those of jobs, at most the newest [`MAX_STORED`]. Kubernetes deletes a
/// pod's log with it.
pub async fn logs(c: &Clients, t: &TargetSpec, q: &Query) -> Result<Vec<Stored>> {
    let n = Names::new(t);
    Live::look(c, t).await?;
    let pods = c.api.list("v1", "Pod", Some(&n.base), &objects::selector(t)).await?;
    let since = format!("&timestamps=true&sinceTime={}", q.since);
    let texts = each(&pods, |p| {
        let since = &since;
        let name = p["metadata"]["name"].as_str().unwrap_or_default();
        let of = |name: &str| p["status"]["containerStatuses"].as_array().into_iter().flatten().find(|s| s["name"] == name).cloned();
        let container = if of(objects::JOB).is_some() { objects::JOB } else { "user-container" };
        let (base, started) = (&n.base, of(container).unwrap_or_default());
        async move {
            let mut out = String::new();
            if started["restartCount"].as_u64().unwrap_or(0) > 0 {
                // the one that ended says why. Kubernetes may have deleted it already
                out = c.api.log(base, name, container, &format!("{since}&previous=true")).await.unwrap_or_default();
            }
            // one that hasn't started has no log yet
            if ["running", "terminated"].iter().any(|s| started["state"][s].is_object()) {
                out += &c.api.log(base, name, container, since).await?;
            }
            Ok((name.to_owned(), out))
        }
    })
    .await?;
    let mut all: Vec<Stored> = texts.iter().flat_map(|(pod, log)| log.lines().enumerate().filter_map(move |(i, l)| stored(pod, i, l))).collect();
    if let Some(trace) = &q.trace {
        all.retain(|l| l.fields.get("trace").is_some_and(|t| t == trace.as_str()));
    }
    all.sort_by(|a, b| (a.time, &a.id).cmp(&(b.time, &b.id)));
    Ok(all.split_off(all.len().saturating_sub(MAX_STORED)))
}

/// `2027-01-05T18:00:00.123456789Z the line`
fn stored(pod: &str, n: usize, line: &str) -> Option<Stored> {
    let (time, rest) = line.split_once(' ')?;
    let raw = serde_json::from_str(rest).ok().filter(Value::is_object).unwrap_or_else(|| json!(rest));
    Some(Stored::new(Timestamp::parse_rfc3339(time)?, &format!("{pod}/{n:08}"), raw))
}

/// The queues as they are now.
pub async fn metrics(c: &Clients, t: &TargetSpec, m: &ManifestSpec, now: Timestamp) -> Result<Metrics> {
    let n = Names::new(t);
    let live = Live::look(c, t).await?;
    let mut out = Metrics { notes: vec!["how often pods ran: Kubernetes itself doesn't count it".into()], ..Default::default() };
    // `free_at` of a message that waits is when it was sent, or when it is due or is tried again
    let sql = "SELECT 'w', queue, count(*), min(free_at) FROM messages GROUP BY queue UNION ALL SELECT 'd', queue, count(*), 0 FROM dead_letters GROUP BY queue";
    let Some(cluster) = data::postgres_of(&n, &live) else {
        out.notes.push("queues: they are in a database outside of Rondine's PostgreSQL".into());
        return Ok(out);
    };
    let rows = match data::sql(c, &cluster, &n.base, sql).await {
        Ok(r) => r,
        Err(e) => {
            out.notes.push(format!("queues: {e}"));
            return Ok(out);
        }
    };
    for q in &m.queues {
        let row = |kind: &str| rows.lines().map(|l| l.split('|').collect::<Vec<_>>()).find(|r| r.len() == 4 && r[0] == kind && r[1] == q.name);
        let number = |v: Option<&&str>| v.and_then(|v| v.parse::<i64>().ok()).unwrap_or(0);
        let waiting = row("w");
        out.queues.push(QueueMetrics {
            name: q.name.clone(),
            waiting: Some(number(waiting.as_ref().and_then(|r| r.get(2))) as u64),
            oldest_secs: waiting.as_ref().map(|r| (now.as_millis() - number(r.get(3))).max(0) as u64 / 1000),
            dead: Some(number(row("d").as_ref().and_then(|r| r.get(2))) as u64),
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedules_that_let_an_app_sleep() {
        let of = |cron: &str, after: u32| {
            let s = serde_json::json!({ "app": "x", "schedules": [{ "name": "s", "cron": cron }] });
            never_sleeps(&serde_json::from_value(s).unwrap(), after).is_some()
        };
        assert!(of("* * * * *", 0) && of("*/5 * * * *", 300) && !of("*/5 * * * *", 200));
        assert!(!of("* 8-18 * * *", 300), "it sleeps at night");
        assert!(!of("0 3 * * *", 300) && !of("0 3 1 * *", 300));
    }

    #[test]
    fn a_line_of_a_pods_log() {
        let l = stored("web-1", 3, r#"2027-01-05T18:00:00.123456789Z {"level":"warn","message":"hm","trace":"t"}"#).unwrap();
        assert_eq!((l.message.as_str(), l.fields["trace"].as_str()), ("hm", Some("t")));
        assert_eq!(l.time.as_millis() % 1000, 123);
        assert_eq!(stored("web-1", 3, "2027-01-05T18:00:00Z plain text").unwrap().message, "plain text");
        assert!(stored("web-1", 3, "no time here").is_none());
    }
}

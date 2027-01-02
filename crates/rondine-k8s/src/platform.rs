//! The app's side of a cluster: documents and queues in PostgreSQL, files in S3, secrets from a volume.

use crate::jobs::{KubernetesJobs, JOBS_VAR};
use crate::sign::{sign, sign_call, Purpose, CALLER, HEADER};
use async_trait::async_trait;
use rondine::app::VarDescriptor;
use rondine::blob::BlobStore;
use rondine::email::{Email, SmtpServer, SMTP, SMTP_VAR};
use rondine::fan_out::{Outcome, PieceCall};
use rondine::fetch::{FetchRequest, FetchResponse, FetchStream};
use rondine::http::{HeaderMap, HeaderValue};
use rondine::jobs::{ContainerState, JobRunner, JobStart};
use rondine::queue::QueueStore;
use rondine::store::DocStore;
use rondine::{App, BoxFuture, Error, Platform, Result, Timestamp};
use rondine_postgres::{Db, PgDocs, PgQueue, Watched};
use rondine_s3::{S3BlobStore, Storage};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Where the Secrets of the app are in its containers: what Rondine keeps, and what `rondine secret set` stores.
pub const OWN_DIR: &str = "/var/run/rondine/own";
pub const SECRETS_DIR: &str = "/var/run/rondine/secrets";

/// The keys of the Secret with what Rondine keeps.
pub mod own {
    pub const DATABASE: &str = "database";
    pub const DATABASE_CA: &str = "database-ca";
    /// Signs requests, see [`crate::sign`].
    pub const KEY: &str = "key";
    /// The keys for calls to other apps (JSON): the namespace of the other one → its key for this one.
    pub const CALLS: &str = "calls";
    pub const FILES_ENDPOINT: &str = "files-endpoint";
    /// Where browsers reach the same storage.
    pub const FILES_LINKS: &str = "files-links";
    pub const FILES_REGION: &str = "files-region";
    pub const FILES_ACCESS_KEY: &str = "files-access-key";
    pub const FILES_SECRET_KEY: &str = "files-secret-key";
}

pub const REGION_VAR: &str = "RONDINE_REGION";
pub const TARGET_VAR: &str = "RONDINE_TARGET";
/// `web` or `work`.
pub const ROLE_VAR: &str = "RONDINE_ROLE";
/// `1` where schedules that run once globally run.
pub const LEADER_VAR: &str = "RONDINE_LEADER";
/// Logical bucket → its name in the storage (JSON).
pub const BUCKETS_VAR: &str = "RONDINE_BUCKETS";
/// The address of the app's own `web` in the cluster.
pub const SERVICE_URL_VAR: &str = "RONDINE_SERVICE_URL";

/// The namespace of the app.
pub const NAMESPACE_VAR: &str = "RONDINE_NAMESPACE";
/// How the address of another app in the cluster begins, before the name of its namespace.
pub const CALL: &str = "k8s:";

/// Where the app says that it has left work, see [`crate::dispatcher`].
pub const TELL_VAR: &str = "RONDINE_TELL";

/// How many connections to PgBouncer one process has. That one has fewer to PostgreSQL.
const CONNECTIONS: usize = 10;

/// How to reach what the app uses.
#[derive(Default)]
pub struct Settings {
    pub region: String,
    pub target: String,
    pub buckets: HashMap<String, String>,
    pub storage: Option<Storage>,
    /// Instead of the storage's address, in links.
    pub links: Option<String>,
    pub service_url: Option<String>,
    /// The address at the dispatcher for this app. Without one, nobody runs changes, messages and schedules.
    pub tell: Option<String>,
    /// Signs requests, see [`crate::sign`].
    pub key: Vec<u8>,
    /// The apps that this one calls, by their namespaces, with the keys for it.
    pub calls: HashMap<String, String>,
    /// The name of this app for the ones it calls: that of its namespace.
    pub name: String,
    /// Starts the containers of jobs.
    pub jobs: Option<Arc<dyn JobRunner>>,
    pub secrets: PathBuf,
}

impl Settings {
    /// From the variables and volumes of a container.
    pub fn from_env() -> Result<Self> {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let buckets = var(BUCKETS_VAR).map_or(Ok(HashMap::new()), |b| serde_json::from_str(&b)).map_err(|e| Error::internal(format!("{BUCKETS_VAR}: {e}")))?;
        let calls = read_own(own::CALLS)?.map_or(Ok(HashMap::new()), |c| serde_json::from_str(&c)).map_err(|e| Error::internal(format!("{OWN_DIR}/{}: {e}", own::CALLS)))?;
        let name = var(NAMESPACE_VAR).unwrap_or_default();
        let jobs = match var(JOBS_VAR) {
            Some(j) => Some(Arc::new(KubernetesJobs::new(&name, &j)?) as Arc<dyn JobRunner>),
            None => None,
        };
        let storage = match read_own(own::FILES_ENDPOINT)? {
            Some(endpoint) => {
                let need = |name: &str| read_own(name)?.ok_or_else(|| Error::internal(format!("there is no `{name}` in {OWN_DIR}")));
                Some(Storage::new(endpoint, need(own::FILES_REGION)?, need(own::FILES_ACCESS_KEY)?, need(own::FILES_SECRET_KEY)?))
            }
            None => None,
        };
        Ok(Settings {
            region: var(REGION_VAR).unwrap_or_else(|| "k8s".into()),
            target: var(TARGET_VAR).unwrap_or_else(|| "k8s".into()),
            buckets,
            storage,
            links: read_own(own::FILES_LINKS)?,
            service_url: var(SERVICE_URL_VAR),
            tell: var(TELL_VAR),
            key: read_own(own::KEY)?.unwrap_or_default().into_bytes(),
            calls,
            name,
            jobs,
            secrets: SECRETS_DIR.into(),
        })
    }
}

/// The app's database, as the volume says.
pub fn database() -> Result<Db> {
    let url = read_own(own::DATABASE)?.ok_or_else(|| Error::internal(format!("there is no `{}` in {OWN_DIR}", own::DATABASE)))?;
    let ca = read_own(own::DATABASE_CA)?.ok_or_else(|| Error::internal(format!("there is no `{}` in {OWN_DIR}", own::DATABASE_CA)))?;
    Db::with_ca(&url, CONNECTIONS, &ca)
}

fn read_own(name: &str) -> Result<Option<String>> {
    match std::fs::read_to_string(format!("{OWN_DIR}/{name}")) {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::internal(format!("cannot read {OWN_DIR}/{name}: {e}"))),
    }
}

/// The Kubernetes implementation of [`rondine::Platform`].
pub struct K8sPlatform {
    settings: Settings,
    db: Db,
    docs: Arc<PgDocs>,
    queues: Arc<PgQueue>,
    blobs: Arc<dyn BlobStore>,
    jobs: Option<Jobs>,
    var_defaults: HashMap<String, String>,
}

impl K8sPlatform {
    pub fn new(settings: Settings, db: Db) -> Self {
        // without a storage, the app has no buckets, which every use of one then says
        let storage = settings.storage.clone().unwrap_or_else(|| Storage::new("http://localhost:1", "none", "none", "none"));
        let inside = || S3BlobStore::new(storage.client(), Arc::new(settings.buckets.clone()));
        let (mut blobs, mut for_jobs) = (inside(), None);
        if let Some(links) = &settings.links {
            blobs = blobs.with_links_at(links);
            // a pod may not reach the address that browsers use
            for_jobs = Some(Arc::new(inside()) as Arc<dyn BlobStore>);
        }
        let jobs = settings.jobs.clone().map(|runner| Jobs { runner, blobs: for_jobs });
        let docs = Arc::new(PgDocs::new(db.clone(), settings.region.clone()));
        K8sPlatform { docs, queues: Arc::new(PgQueue::new(db.clone())), blobs: Arc::new(blobs), jobs, db, settings, var_defaults: HashMap::new() }
    }

    /// Defaults for variables the environment does not set.
    pub fn with_var_defaults(mut self, vars: &[VarDescriptor]) -> Self {
        self.var_defaults.extend(vars.iter().filter_map(|v| Some((v.name.to_owned(), v.default_on(Some(rondine::app::Cloud::K8s))?.to_owned()))));
        self
    }

    /// Notes when the app stores files for which it has a handler, see [`Watched`].
    pub fn watching(mut self, app: &App) -> Self {
        let watched = |blobs: &Arc<dyn BlobStore>| Arc::new(Watched::new(app, self.db.clone(), blobs.clone())) as Arc<dyn BlobStore>;
        self.blobs = watched(&self.blobs);
        if let Some(blobs) = self.jobs.as_mut().and_then(|j| j.blobs.as_mut()) {
            *blobs = watched(blobs);
        }
        self
    }

    pub fn db(&self) -> &Db {
        &self.db
    }

    pub(crate) fn key(&self) -> &[u8] {
        &self.settings.key
    }

    /// Where to say that there is work.
    pub(crate) fn tell(&self) -> Option<&str> {
        self.settings.tell.as_deref()
    }

    pub(crate) fn postgres_docs(&self) -> &PgDocs {
        &self.docs
    }
}

/// The runner of jobs, with the storage whose links they get.
#[derive(Clone)]
struct Jobs {
    runner: Arc<dyn JobRunner>,
    /// None: the app's own links work everywhere.
    blobs: Option<Arc<dyn BlobStore>>,
}

#[async_trait]
impl JobRunner for Jobs {
    async fn start(&self, start: JobStart) -> Result<String> {
        self.runner.start(start).await
    }
    async fn state(&self, handle: &str) -> Result<ContainerState> {
        self.runner.state(handle).await
    }
    async fn stop(&self, handle: &str) -> Result<()> {
        self.runner.stop(handle).await
    }
    fn blobs(&self) -> Option<Arc<dyn BlobStore>> {
        self.blobs.clone()
    }
}

impl Platform for K8sPlatform {
    fn docs(&self) -> Arc<dyn DocStore> {
        self.docs.clone()
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        self.blobs.clone()
    }
    fn queues(&self) -> Arc<dyn QueueStore> {
        self.queues.clone()
    }
    fn region(&self) -> &str {
        &self.settings.region
    }
    fn target(&self) -> &str {
        &self.settings.target
    }
    fn now(&self) -> Timestamp {
        self.db.now()
    }
    fn random_u128(&self) -> u128 {
        let mut b = [0u8; 16];
        getrandom::getrandom(&mut b).expect("OS randomness");
        u128::from_le_bytes(b)
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(d))
    }
    fn var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok().or_else(|| self.var_defaults.get(name).cloned())
    }
    /// Read anew each time: the files are in memory, and Kubernetes changes them about a minute after `rondine secret set`.
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            let plain = !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)) && !name.starts_with('.');
            if !plain {
                return Err(Error::internal(format!("`{name}` can't be the name of a secret")));
            }
            match tokio::fs::read_to_string(self.settings.secrets.join(name)).await {
                Ok(v) => Ok(v),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    Err(Error::internal(format!("secret `{name}` has no value yet; run `rondine secret set <env> {name}`")))
                }
                Err(e) => Err(Error::internal(format!("cannot read the secret `{name}`: {e}"))),
            }
        })
    }
    fn fetch(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        rondine_fetch::fetch(req)
    }
    fn fetch_stream(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchStream>> {
        rondine_fetch::fetch_stream(req)
    }
    fn jobs(&self) -> Option<Arc<dyn JobRunner>> {
        self.jobs.clone().map(|j| Arc::new(j) as Arc<dyn JobRunner>)
    }
    /// Your own mail server, if the environment names one.
    fn email_service(&self) -> Option<&'static str> {
        self.var(SMTP_VAR).is_some_and(|s| !s.is_empty()).then_some(SMTP)
    }
    fn send_by_smtp(&self, server: SmtpServer, password: String, email: Email) -> BoxFuture<'static, Result<String>> {
        let number = self.random_u128();
        Box::pin(async move { rondine_fetch::smtp::send(&server, &password, &email, number).await })
    }
    /// `k8s:<namespace>`: the Service of the other app, which wakes it. The signature says who calls.
    fn call(&self, address: &str, mut req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        let signed = || {
            let to = address.strip_prefix(CALL).ok_or_else(|| Error::internal(format!("unknown address `{address}`")))?;
            let key = self.settings.calls.get(to).ok_or_else(|| Error::internal(format!("there is no key for calls to `{to}`; run `rondine up` again")))?;
            let bad = |_| Error::internal("a signature can't be a header");
            let mut signature = HeaderValue::from_str(&sign_call(key.as_bytes(), &req.method, &req.url, &req.body, self.now())).map_err(bad)?;
            signature.set_sensitive(true);
            req.headers.insert(HEADER, signature);
            req.headers.insert(CALLER, HeaderValue::from_str(&self.settings.name).map_err(bad)?);
            req.url = format!("http://web.{to}.svc.cluster.local{}", req.url);
            Ok(req)
        };
        match signed() {
            Ok(req) => rondine_fetch::fetch(req),
            Err(e) => Box::pin(async { Err(e) }),
        }
    }
    /// A request of the app to its own address, so that Knative can start more pods.
    fn run_piece(&self, call: PieceCall) -> BoxFuture<'static, Outcome> {
        let signature = sign(&self.settings.key, Purpose::Piece, &call.body, self.now());
        let service = self.settings.service_url.clone();
        Box::pin(async move {
            let (Some(service), Ok(mut value)) = (service, HeaderValue::from_str(&signature)) else {
                return Outcome::Failed(Error::internal(format!("fan-outs need {SERVICE_URL_VAR}")));
            };
            value.set_sensitive(true);
            let mut headers = HeaderMap::new();
            headers.insert(HEADER, value);
            rondine_fetch::run_piece(&service, headers, call).await
        })
    }
}

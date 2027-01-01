use crate::bindings::Bindings;
use crate::blobs::GcsBlobs;
use crate::docs::{now, FirestoreDocs};
use crate::firestore::Firestore;
use crate::queue::PubSubQueues;
use crate::rest::{MetadataServer, Rest, StaticToken, TokenSource};
use crate::secrets::{SecretManager, SecretSource};
use crate::sign::{IamSigner, Signer};
use rondine::app::VarDescriptor;
use rondine::blob::BlobStore;
use rondine::queue::QueueStore;
use rondine::store::DocStore;
use rondine::{BoxFuture, Error, Platform, Result, Timestamp};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long a secret value is reused before it is fetched again.
const SECRET_TTL: Duration = Duration::from_secs(300);

/// The credentials-bearing pieces of the platform, replaceable for tests.
pub struct Services {
    pub auth: Arc<dyn TokenSource>,
    pub signer: Arc<dyn Signer>,
    pub secrets: Arc<dyn SecretSource>,
}

impl Services {
    /// Cloud Run: tokens from the metadata server, URL signing through IAM `signBlob`,
    /// Secret Manager. With emulators configured, the `owner` token instead.
    pub fn production(b: &Bindings) -> Self {
        let auth: Arc<dyn TokenSource> =
            if b.endpoints.emulated() { Arc::new(StaticToken("owner".into())) } else { Arc::new(MetadataServer::new()) };
        let rest = Rest::new(auth.clone());
        Services {
            signer: Arc::new(IamSigner::new(rest.clone(), &b.endpoints.iamcredentials, b.service_account.clone())),
            secrets: Arc::new(SecretManager::new(rest, &b.endpoints.secretmanager)),
            auth,
        }
    }
}

/// The header with which a service proves to itself that it is the caller. Cloud Run takes the signature out of
/// the two it checks itself.
pub(crate) const OWN_TOKEN: &str = "x-rondine-identity";

/// The GCP implementation of [`rondine::Platform`].
pub struct GcpPlatform {
    bindings: Arc<Bindings>,
    rest: Rest,
    docs: Arc<FirestoreDocs>,
    blobs: Arc<GcsBlobs>,
    queues: Arc<PubSubQueues>,
    secrets: Arc<dyn SecretSource>,
    secret_cache: Mutex<HashMap<String, (String, Instant)>>,
    var_defaults: HashMap<String, String>,
    metadata: Arc<crate::rest::MetadataServer>,
}

impl GcpPlatform {
    pub fn new(bindings: Bindings, services: Services) -> Self {
        let bindings = Arc::new(bindings);
        let rest = Rest::new(services.auth);
        let fs = Firestore::new(rest.clone(), &bindings.endpoints.firestore, bindings.documents_root());
        GcpPlatform {
            docs: Arc::new(FirestoreDocs::new(fs, bindings.clone())),
            blobs: Arc::new(GcsBlobs::new(rest.clone(), bindings.clone(), services.signer)),
            queues: Arc::new(PubSubQueues::new(rest.clone(), bindings.clone())),
            secrets: services.secrets,
            secret_cache: Mutex::new(HashMap::new()),
            var_defaults: HashMap::new(),
            metadata: Arc::new(crate::rest::MetadataServer::new()),
            rest,
            bindings,
        }
    }

    /// Defaults for variables the environment does not set (the provisioner sets every
    /// declared variable, so this matters for tests and hand-made deployments).
    pub fn with_var_defaults(mut self, vars: &[VarDescriptor]) -> Self {
        for v in vars {
            if let Some(d) = v.default_on(Some(rondine::app::Cloud::Gcp)) {
                self.var_defaults.insert(v.name.to_owned(), d.to_owned());
            }
        }
        self
    }

    pub fn bindings(&self) -> &Arc<Bindings> {
        &self.bindings
    }

    /// Whether the key of a request for [`rondine::operate`] is one the `rondine` command stored just now.
    pub(crate) async fn may_operate(&self, key: &str, now: rondine::Timestamp) -> Result<bool> {
        let Some(collection) = &self.bindings.operate else { return Ok(false) };
        let hash = crate::rest::sha256_hex(key.as_bytes());
        let fs = Firestore::new(self.rest.clone(), &self.bindings.endpoints.firestore, self.bindings.documents_root());
        let doc = fs.get(collection, &hash).await.map_err(|e| e.into_error("read ticket"))?;
        let until = doc.and_then(|d| crate::firestore::get_int(&d.fields, "until")).unwrap_or(0);
        Ok(rondine::operate::Ticket { hash: hash.clone(), until }.allows(&hash, now))
    }

    pub(crate) fn firestore_docs(&self) -> &Arc<FirestoreDocs> {
        &self.docs
    }

    pub(crate) fn rest(&self) -> &Rest {
        &self.rest
    }
}

impl Platform for GcpPlatform {
    fn jobs(&self) -> Option<Arc<dyn rondine::jobs::JobRunner>> {
        let base = self.bindings.jobs.clone()?;
        Some(Arc::new(crate::jobs::CloudRunJobs { rest: self.rest.clone(), base }))
    }
    fn fetch(&self, req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchResponse>> {
        rondine_fetch::fetch(req)
    }
    fn fetch_stream(&self, req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchStream>> {
        rondine_fetch::fetch_stream(req)
    }
    fn authorize(&self, service: &str, req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchRequest>> {
        let (rest, bindings, service) = (self.rest.clone(), self.bindings.clone(), service.to_owned());
        Box::pin(async move {
            match service.as_str() {
                "vertex" => crate::vertex::authorized(req, &bindings, rest.token().await?),
                _ => Err(Error::internal(format!("Google Cloud has no `{service}`"))),
            }
        })
    }
    /// `run:<service URL>`: a request with an identity token of this service's account.
    fn call(&self, address: &str, mut req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchResponse>> {
        let (metadata, address) = (self.metadata.clone(), address.to_owned());
        Box::pin(async move {
            let service = address.strip_prefix("run:").ok_or_else(|| Error::internal(format!("unknown address `{address}`")))?;
            let token = metadata.identity(service).await?;
            // not `authorization`, which belongs to the app
            let value = rondine::http::HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| Error::internal("malformed identity token"))?;
            req.headers.insert("x-serverless-authorization", value);
            req.url = format!("{service}{}", req.url);
            rondine_fetch::fetch(req).await
        })
    }
    /// A request of this service to its own address.
    fn run_piece(&self, call: rondine::fan_out::PieceCall) -> BoxFuture<'static, rondine::fan_out::Outcome> {
        use rondine::fan_out::Outcome;
        let (metadata, service) = (self.metadata.clone(), self.bindings.service_url.clone());
        Box::pin(async move {
            let Some(service) = service else {
                return Outcome::Failed(Error::internal("fan-outs need RONDINE_SERVICE_URL"));
            };
            let token = match metadata.identity(&service).await {
                Ok(t) => t,
                Err(e) => return Outcome::Refused(format!("no identity token: {}", e.message())),
            };
            let mut headers = rondine::http::HeaderMap::new();
            let Ok(mut value) = rondine::http::HeaderValue::from_str(&format!("Bearer {token}")) else {
                return Outcome::Failed(Error::internal("malformed identity token"));
            };
            value.set_sensitive(true);
            // one for Cloud Run, one for the app
            headers.insert("x-serverless-authorization", value.clone());
            headers.insert(OWN_TOKEN, value);
            rondine_fetch::run_piece(&service, headers, call).await
        })
    }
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
        &self.bindings.region
    }
    fn target(&self) -> &str {
        &self.bindings.target
    }
    fn now(&self) -> Timestamp {
        now()
    }
    fn random_u128(&self) -> u128 {
        let mut b = [0u8; 16];
        getrandom::getrandom(&mut b).expect("OS randomness");
        u128::from_le_bytes(b)
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(d))
    }
    fn log(&self, line: &rondine::log::Line) {
        // Cloud Logging reads the level from `severity`
        let severity = match line.level {
            rondine::log::Level::Warn => "WARNING",
            l => l.as_str(),
        };
        let mut v = serde_json::to_value(line).unwrap_or_default();
        v["severity"] = severity.to_uppercase().into();
        v["time"] = line.time.to_string().into();
        println!("{v}");
    }
    fn var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok().or_else(|| self.var_defaults.get(name).cloned())
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            if let Some((v, at)) = self.secret_cache.lock().unwrap_or_else(|p| p.into_inner()).get(name) {
                if at.elapsed() < SECRET_TTL {
                    return Ok(v.clone());
                }
            }
            let version = self
                .bindings
                .secrets
                .get(name)
                .ok_or_else(|| Error::internal(format!("secret `{name}` is not configured for this target")))?;
            let value = self.secrets.access(version).await?.ok_or_else(|| {
                Error::internal(format!("secret `{name}` has no value yet; run `rondine secret set <env> {name}`"))
            })?;
            self.secret_cache.lock().unwrap_or_else(|p| p.into_inner()).insert(name.to_owned(), (value.clone(), Instant::now()));
            Ok(value)
        })
    }
}

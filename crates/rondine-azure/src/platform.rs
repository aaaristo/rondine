use crate::auth::{Credential, DefaultCredential};
use crate::bindings::Bindings;
use crate::blobs::AzureBlobStore;
use crate::cosmos::{Cosmos, CosmosAuth};
use crate::docs::CosmosDocStore;
use crate::keyvault::{secret_url, KeyVault};
use crate::queues::{AzureQueueStore, Queues};
use crate::storage::{Storage, StorageAuth};
use crate::util::now;
use rondine::blob::BlobStore;
use rondine::queue::QueueStore;
use rondine::store::DocStore;
use rondine::{BoxFuture, Error, Platform, Result, Timestamp};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long a secret value is reused before it is fetched again.
const SECRET_TTL: Duration = Duration::from_secs(300);

/// Where secret values come from.
pub enum SecretSource {
    /// Key Vault (deployed apps).
    Vault(KeyVault),
    /// Fixed values (tests without a Key Vault emulator).
    Fixed(HashMap<String, String>),
}

/// The Azure implementation of [`rondine::Platform`].
pub struct AzurePlatform {
    bindings: Arc<Bindings>,
    docs: Arc<CosmosDocStore>,
    blobs: Arc<AzureBlobStore>,
    queue_store: Arc<AzureQueueStore>,
    queues: Arc<Queues>,
    cosmos: Arc<Cosmos>,
    secrets: SecretSource,
    vars: Option<HashMap<String, String>>,
    secret_cache: Mutex<HashMap<String, (String, Instant)>>,
}

/// The HTTP client every service client shares (rustls, no OpenSSL).
pub fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .pool_idle_timeout(Duration::from_secs(60))
        .connect_timeout(Duration::from_secs(10))
        .build()
        .expect("HTTP client")
}

impl AzurePlatform {
    /// Credentials from the platform: account keys when the bindings carry them (emulators),
    /// otherwise the managed identity.
    pub fn new(bindings: Bindings) -> Result<Self> {
        let http = http_client();
        let credential: Credential = Arc::new(DefaultCredential::runtime(http.clone()));
        let secrets = SecretSource::Vault(KeyVault::new(http.clone(), credential.clone()));
        Self::with_parts(http, bindings, credential, secrets)
    }

    /// Full control over the HTTP client, credential and secret source (tests, emulators).
    pub fn with_parts(http: reqwest::Client, bindings: Bindings, credential: Credential, secrets: SecretSource) -> Result<Self> {
        let bindings = Arc::new(bindings);
        let cosmos_auth = match &bindings.cosmos_key {
            Some(k) => CosmosAuth::key(k)?,
            None => CosmosAuth::Token(credential.clone()),
        };
        let storage_auth = match &bindings.storage_key {
            Some(k) => StorageAuth::key(k)?,
            None => StorageAuth::Token(credential.clone()),
        };
        let cosmos = Arc::new(Cosmos::new(http.clone(), &bindings.cosmos_endpoint, cosmos_auth));
        let storage = Arc::new(Storage::new(http, &bindings.storage_account, &bindings.blob_endpoint, &bindings.queue_endpoint, storage_auth));
        let queues = Arc::new(Queues::new(storage.clone()));
        Ok(AzurePlatform {
            docs: Arc::new(CosmosDocStore::new(cosmos.clone(), bindings.clone())),
            blobs: Arc::new(AzureBlobStore::new(storage, bindings.clone())),
            queue_store: Arc::new(AzureQueueStore::new(queues.clone(), bindings.clone())),
            queues,
            cosmos,
            secrets,
            vars: None,
            secret_cache: Mutex::new(HashMap::new()),
            bindings,
        })
    }

    /// Reads variables from `vars` instead of the environment (tests; the provisioner writes
    /// every declared variable, defaults included, as an app setting).
    pub fn with_vars(mut self, vars: HashMap<String, String>) -> Self {
        self.vars = Some(vars);
        self
    }

    pub fn bindings(&self) -> &Arc<Bindings> {
        &self.bindings
    }

    /// Physical queue operations (dead-lettering, the test pump).
    pub fn queue_client(&self) -> &Arc<Queues> {
        &self.queues
    }

    /// The Cosmos DB client (the test pump reads the change feed with it).
    pub fn cosmos(&self) -> &Arc<Cosmos> {
        &self.cosmos
    }
}

impl Platform for AzurePlatform {
    fn fetch(&self, req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchResponse>> {
        rondine_fetch::fetch(req)
    }
    fn docs(&self) -> Arc<dyn DocStore> {
        self.docs.clone()
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        self.blobs.clone()
    }
    fn queues(&self) -> Arc<dyn QueueStore> {
        self.queue_store.clone()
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
        u128::from_le_bytes(crate::util::random_bytes::<16>())
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(d))
    }
    fn var(&self, name: &str) -> Option<String> {
        match &self.vars {
            Some(vars) => vars.get(name).cloned(),
            // the provisioner sets every declared variable, defaults included
            None => std::env::var(name).ok(),
        }
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            if let Some((v, at)) = self.secret_cache.lock().unwrap_or_else(|p| p.into_inner()).get(name) {
                if at.elapsed() < SECRET_TTL {
                    return Ok(v.clone());
                }
            }
            let reference = self
                .bindings
                .secrets
                .get(name)
                .ok_or_else(|| Error::internal(format!("secret `{name}` is not configured for this target")))?;
            let value = match &self.secrets {
                SecretSource::Fixed(values) => values.get(reference).cloned(),
                SecretSource::Vault(kv) => kv.get(&secret_url(&self.bindings.vault_uri, reference)).await?,
            }
            .ok_or_else(|| Error::internal(format!("secret `{name}` has no value yet; run `rondine secret set <env> {name}`")))?;
            self.secret_cache.lock().unwrap_or_else(|p| p.into_inner()).insert(name.to_owned(), (value.clone(), Instant::now()));
            Ok(value)
        })
    }
}

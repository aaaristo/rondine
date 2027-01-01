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

/// The Key Vault secret with the ticket of [`rondine::operate`]. Declared secrets have no such names.
pub(crate) const OPERATE_SECRET: &str = "rondine-operate-ticket";

/// The Key Vault secret with which the app signs its calls to itself.
pub(crate) const PIECE_SECRET: &str = "rondine-piece-key";
/// The header with that signature.
const SIGNATURE: &str = "x-rondine-signature";

/// Where secret values come from.
pub enum SecretSource {
    /// Key Vault (deployed apps).
    Vault(KeyVault),
    /// Fixed values (tests without a Key Vault emulator).
    Fixed(HashMap<String, String>),
}

impl SecretSource {
    async fn read(&self, vault_uri: &str, reference: &str) -> Result<Option<String>> {
        match self {
            SecretSource::Fixed(values) => Ok(values.get(reference).cloned()),
            SecretSource::Vault(kv) => kv.get(&secret_url(vault_uri, reference)).await,
        }
    }
}

type SecretCache = Arc<Mutex<HashMap<String, (String, Instant)>>>;

/// The function key in secret `name`. `not`: the called app refused this one, so read it again.
async fn call_key(secrets: &SecretSource, cache: &SecretCache, vault_uri: &str, name: &str, not: Option<&str>) -> Result<String> {
    // no declared secret has a name like this
    let slot = format!("call:{name}");
    if let Some((v, at)) = cache.lock().unwrap_or_else(|p| p.into_inner()).get(&slot) {
        if at.elapsed() < SECRET_TTL && Some(v.as_str()) != not {
            return Ok(v.clone());
        }
    }
    let key = secrets.read(vault_uri, name).await?.ok_or_else(|| Error::internal("no key to call this app; run `rondine up` again"))?;
    cache.lock().unwrap_or_else(|p| p.into_inner()).insert(slot, (key.clone(), Instant::now()));
    Ok(key)
}

fn header(value: &str) -> Result<rondine::http::HeaderValue> {
    let mut v = rondine::http::HeaderValue::from_str(value).map_err(|_| Error::internal("malformed credential"))?;
    v.set_sensitive(true);
    Ok(v)
}

/// The Azure implementation of [`rondine::Platform`].
pub struct AzurePlatform {
    bindings: Arc<Bindings>,
    docs: Arc<CosmosDocStore>,
    blobs: Arc<AzureBlobStore>,
    queue_store: Arc<AzureQueueStore>,
    queues: Arc<Queues>,
    cosmos: Arc<Cosmos>,
    secrets: Arc<SecretSource>,
    vars: Option<HashMap<String, String>>,
    secret_cache: SecretCache,
    credential: Credential,
    http: reqwest::Client,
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
        let (bindings, client) = (Arc::new(bindings), http.clone());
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
            http: client,
            docs: Arc::new(CosmosDocStore::new(cosmos.clone(), bindings.clone())),
            blobs: Arc::new(AzureBlobStore::new(storage, bindings.clone())),
            queue_store: Arc::new(AzureQueueStore::new(queues.clone(), bindings.clone())),
            queues,
            cosmos,
            secrets: Arc::new(secrets),
            credential,
            vars: None,
            secret_cache: SecretCache::default(),
            bindings,
        })
    }

    /// Reads variables from `vars` instead of the environment (tests; the provisioner writes
    /// every declared variable, defaults included, as an app setting).
    pub fn with_vars(mut self, vars: HashMap<String, String>) -> Self {
        self.vars = Some(vars);
        self
    }

    /// Whether the key of a request for [`rondine::operate`] is one the `rondine` command stored just now.
    pub(crate) async fn may_operate(&self, key: &str, now: rondine::Timestamp) -> Result<bool> {
        let stored = self.secrets.read(&self.bindings.vault_uri, OPERATE_SECRET).await?;
        let ticket = stored.and_then(|t| serde_json::from_str::<rondine::operate::Ticket>(&t).ok());
        Ok(ticket.is_some_and(|t| t.allows(&crate::util::sha256_hex(key.as_bytes()), now)))
    }

    /// Whether a piece of a fan-out comes from this app. The body says until when its caller waits for it, so
    /// a request that someone recorded is worth nothing afterwards.
    pub(crate) async fn is_own(&self, req: &rondine::http::RawRequest) -> Result<bool> {
        let Some(signature) = req.header_str(SIGNATURE) else { return Ok(false) };
        let key = call_key(&self.secrets, &self.secret_cache, &self.bindings.vault_uri, PIECE_SECRET, None).await?;
        Ok(crate::util::hmac_matches(key.as_bytes(), &req.body, signature))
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
    fn jobs(&self) -> Option<Arc<dyn rondine::jobs::JobRunner>> {
        let base = self.bindings.jobs.clone()?;
        Some(Arc::new(crate::jobs::ContainerJobs { http: self.http.clone(), credential: self.credential.clone(), base }))
    }
    fn fetch(&self, req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchResponse>> {
        rondine_fetch::fetch(req)
    }
    fn fetch_stream(&self, req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchStream>> {
        rondine_fetch::fetch_stream(req)
    }
    /// `key:<secret>@<url>`: a request with a function key from the Key Vault.
    /// `entra:<client id>@<url>`: a request with a token of the managed identity for that app
    /// registration.
    fn call(&self, address: &str, mut req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchResponse>> {
        let (secrets, cache, credential) = (self.secrets.clone(), self.secret_cache.clone(), self.credential.clone());
        let (vault_uri, address) = (self.bindings.vault_uri.clone(), address.to_owned());
        Box::pin(async move {
            let unknown = || Error::internal(format!("unknown address `{address}`"));
            let (how, url) = address.split_once('@').ok_or_else(unknown)?;
            req.url = format!("{url}{}", req.url);
            if let Some(client_id) = how.strip_prefix("entra:") {
                if req.headers.contains_key("authorization") {
                    return Err(Error::invalid("the called app uses an app registration, which needs the `authorization` header; send yours under another name"));
                }
                let token = credential.token(&format!("{client_id}/.default")).await?.token;
                req.headers.insert("authorization", header(&format!("Bearer {token}"))?);
                return rondine_fetch::fetch(req).await;
            }
            let name = how.strip_prefix("key:").ok_or_else(unknown)?;
            let key = call_key(&secrets, &cache, &vault_uri, name, None).await?;
            req.headers.insert("x-functions-key", header(&key)?);
            let res = rondine_fetch::fetch(req.clone()).await?;
            if res.status != rondine::http::StatusCode::UNAUTHORIZED {
                return Ok(res);
            }
            // a replaced key is refused before the app runs; without a new one, the 401 is the answer
            match call_key(&secrets, &cache, &vault_uri, name, Some(&key)).await {
                Ok(new) if new != key => {
                    req.headers.insert("x-functions-key", header(&new)?);
                    rondine_fetch::fetch(req).await
                }
                _ => Ok(res),
            }
        })
    }
    fn authorize(&self, service: &str, req: rondine::fetch::FetchRequest) -> BoxFuture<'static, Result<rondine::fetch::FetchRequest>> {
        let (credential, service) = (self.credential.clone(), service.to_owned());
        Box::pin(async move {
            match service.as_str() {
                "foundry" => crate::foundry::authorized(req, &credential.token(crate::foundry::SCOPE).await?.token),
                _ => Err(Error::internal(format!("Azure has no `{service}`"))),
            }
        })
    }
    /// A signed request of this app to its own address.
    fn run_piece(&self, call: rondine::fan_out::PieceCall) -> BoxFuture<'static, rondine::fan_out::Outcome> {
        use rondine::fan_out::Outcome;
        let (secrets, cache, vault_uri) = (self.secrets.clone(), self.secret_cache.clone(), self.bindings.vault_uri.clone());
        let own = self.bindings.own_url.clone();
        Box::pin(async move {
            let Some(own) = own else {
                return Outcome::Failed(Error::internal("fan-outs need WEBSITE_HOSTNAME, which Azure sets"));
            };
            let key = match call_key(&secrets, &cache, &vault_uri, PIECE_SECRET, None).await {
                Ok(k) => k,
                // access to the vault takes some minutes to work after the first deployment
                Err(e) => return Outcome::Refused(format!("no key to sign it: {}", e.message())),
            };
            let signature = crate::util::hex(&crate::util::hmac_sha256(key.as_bytes(), &call.body));
            let headers = match header(&signature) {
                Ok(v) => [(rondine::http::HeaderName::from_static(SIGNATURE), v)].into_iter().collect(),
                Err(e) => return Outcome::Failed(e),
            };
            rondine_fetch::run_piece(&own, headers, call).await
        })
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
            let value = self.secrets.read(&self.bindings.vault_uri, reference).await?
            .ok_or_else(|| Error::internal(format!("secret `{name}` has no value yet; run `rondine secret set <env> {name}`")))?;
            self.secret_cache.lock().unwrap_or_else(|p| p.into_inner()).insert(name.to_owned(), (value.clone(), Instant::now()));
            Ok(value)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_a_fresh_ticket_operates_the_app() {
        let now = rondine::Timestamp::from_millis(1_800_000_000_000);
        let key = "ab".repeat(32);
        let ticket = rondine::operate::Ticket::new(crate::util::sha256_hex(key.as_bytes()), now);
        let platform = |stored: Option<String>| {
            let secrets = SecretSource::Fixed(stored.map(|s| (OPERATE_SECRET.to_owned(), s)).into_iter().collect());
            AzurePlatform::with_parts(http_client(), Bindings::default(), Arc::new(crate::auth::StaticToken("tok".into())), secrets).unwrap()
        };
        let p = platform(Some(serde_json::to_string(&ticket).unwrap()));
        assert!(p.may_operate(&key, now).await.unwrap());
        assert!(!p.may_operate(&"cd".repeat(32), now).await.unwrap());
        assert!(!p.may_operate(&key, now + Duration::from_secs(121)).await.unwrap());
        assert!(!platform(None).may_operate(&key, now).await.unwrap());
    }

    /// Answers 200 if the request has `want` in it, else 401; returns its address.
    async fn called_app(want: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                let mut buf = vec![0; 8192];
                let n = s.read(&mut buf).await.unwrap();
                let status = if String::from_utf8_lossy(&buf[..n]).contains(want) { "200 OK" } else { "401 Unauthorized" };
                let _ = s.write_all(format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").as_bytes()).await;
            }
        });
        at
    }

    #[tokio::test]
    async fn calls_prove_who_is_calling() {
        let secrets = SecretSource::Fixed(HashMap::from([("rondine-call-billing".to_owned(), "k-new".to_owned())]));
        let p = AzurePlatform::with_parts(http_client(), Bindings::default(), Arc::new(crate::auth::StaticToken("tok".into())), secrets).unwrap();
        let req = || rondine::fetch::FetchRequest {
            method: rondine::http::Method::GET,
            url: "/x".into(),
            headers: Default::default(),
            body: Default::default(),
            timeout: Duration::from_secs(5),
            follow_redirects: false,
            service: None,
            confidential: false,
            public_only: false,
        };
        let by_key = format!("key:rondine-call-billing@{}", called_app("x-functions-key: k-new").await);
        assert_eq!(p.call(&by_key, req()).await.unwrap().status, 200);
        // a key that was replaced since it was read
        p.secret_cache.lock().unwrap().insert("call:rondine-call-billing".into(), ("k-old".into(), Instant::now()));
        assert_eq!(p.call(&by_key, req()).await.unwrap().status, 200);
        // a refusal by the app itself stays one
        let refuses = format!("key:rondine-call-billing@{}", called_app("never").await);
        assert_eq!(p.call(&refuses, req()).await.unwrap().status, 401);

        let by_token = format!("entra:cid@{}", called_app("authorization: Bearer tok").await);
        assert_eq!(p.call(&by_token, req()).await.unwrap().status, 200);
        // a user's token for the called app has a header of its own, next to the one for this app
        let mut for_user = req();
        for_user.headers.insert(rondine::exchange::USER_TOKEN_HEADER, "user-token".parse().unwrap());
        for expected in ["authorization: Bearer tok", "rondine-user-token: user-token"] {
            let to = format!("entra:cid@{}", called_app(expected).await);
            assert_eq!(p.call(&to, for_user.clone()).await.unwrap().status, 200, "{expected}");
        }
        let mut own = req();
        own.headers.insert("authorization", "Bearer mine".parse().unwrap());
        assert!(p.call(&by_token, own).await.unwrap_err().message().contains("under another name"));
    }
}

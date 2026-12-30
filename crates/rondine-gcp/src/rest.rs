//! A thin JSON-over-HTTPS client for Google APIs: one `reqwest` client, a pluggable
//! [`TokenSource`] for OAuth bearer tokens, and Google's error format mapped to [`ApiError`].

use async_trait::async_trait;
use rondine::{Error, Result};
use reqwest::Method;
use serde_json::Value;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Where OAuth access tokens come from. Deployed services use the metadata server;
/// emulators need none; the provisioner plugs in `gcloud` or any other source.
#[async_trait]
pub trait TokenSource: Send + Sync {
    /// A bearer token, or `None` to send no `Authorization` header.
    async fn token(&self) -> Result<Option<String>>;
}

/// Sends no credentials.
pub struct NoAuth;

#[async_trait]
impl TokenSource for NoAuth {
    async fn token(&self) -> Result<Option<String>> {
        Ok(None)
    }
}

/// Always sends the same token. The Firestore emulator treats `owner` as an admin that
/// bypasses security rules; the other emulators ignore credentials.
pub struct StaticToken(pub String);

#[async_trait]
impl TokenSource for StaticToken {
    async fn token(&self) -> Result<Option<String>> {
        Ok(Some(self.0.clone()))
    }
}

/// Tokens from a closure, cached until shortly before they expire. Useful for the
/// provisioner (`gcloud auth print-access-token`, a CI token, ...).
pub struct FnToken<F> {
    fetch: F,
    cache: Mutex<Option<(String, Instant)>>,
}

impl<F> FnToken<F>
where
    F: Fn() -> rondine::BoxFuture<'static, Result<(String, Duration)>> + Send + Sync,
{
    /// `fetch` returns a token and how long it stays valid.
    pub fn new(fetch: F) -> Self {
        FnToken { fetch, cache: Mutex::new(None) }
    }
}

#[async_trait]
impl<F> TokenSource for FnToken<F>
where
    F: Fn() -> rondine::BoxFuture<'static, Result<(String, Duration)>> + Send + Sync,
{
    async fn token(&self) -> Result<Option<String>> {
        if let Some((t, until)) = self.cache.lock().unwrap_or_else(|p| p.into_inner()).clone() {
            if Instant::now() < until {
                return Ok(Some(t));
            }
        }
        let (token, valid) = (self.fetch)().await?;
        let until = Instant::now() + valid.saturating_sub(Duration::from_secs(60));
        *self.cache.lock().unwrap_or_else(|p| p.into_inner()) = Some((token.clone(), until));
        Ok(Some(token))
    }
}

/// The metadata server of Cloud Run (and every other Google compute product): tokens and
/// the email of the service's own service account.
pub struct MetadataServer {
    http: reqwest::Client,
    base: String,
    cache: Mutex<Option<(String, Instant)>>,
    /// Audience → identity token.
    identities: Mutex<std::collections::HashMap<String, (String, Instant)>>,
}

impl Default for MetadataServer {
    fn default() -> Self {
        Self::new()
    }
}

impl MetadataServer {
    pub fn new() -> Self {
        let host = std::env::var("GCE_METADATA_HOST").unwrap_or_else(|_| "metadata.google.internal".to_owned());
        MetadataServer { http: http_client(), base: format!("http://{host}/computeMetadata/v1"), cache: Mutex::new(None), identities: Default::default() }
    }

    async fn get(&self, path: &str) -> Result<String> {
        let res = self
            .http
            .get(format!("{}/{path}", self.base))
            .header("Metadata-Flavor", "Google")
            .send()
            .await
            .map_err(|e| Error::unavailable(format!("metadata server: {e}")))?;
        if !res.status().is_success() {
            return Err(Error::unavailable(format!("metadata server: {path}: HTTP {}", res.status())));
        }
        res.text().await.map_err(|e| Error::unavailable(format!("metadata server: {e}")))
    }

    /// The email of the service account the service runs as.
    pub async fn email(&self) -> Result<String> {
        self.get("instance/service-accounts/default/email").await
    }

    /// A token that proves to `audience` which service account this is. Reused for
    /// five minutes.
    pub async fn identity(&self, audience: &str) -> Result<String> {
        if let Some((t, until)) = self.identities.lock().unwrap_or_else(|p| p.into_inner()).get(audience) {
            if Instant::now() < *until {
                return Ok(t.clone());
            }
        }
        let token = self.get(&format!("instance/service-accounts/default/identity?audience={}", enc(audience))).await?.trim().to_owned();
        // the metadata server may hand out one it made earlier, so don't trust the full hour
        let until = Instant::now() + Duration::from_secs(5 * 60);
        self.identities.lock().unwrap_or_else(|p| p.into_inner()).insert(audience.to_owned(), (token.clone(), until));
        Ok(token)
    }

    pub async fn project_id(&self) -> Result<String> {
        self.get("project/project-id").await
    }
}

#[async_trait]
impl TokenSource for MetadataServer {
    async fn token(&self) -> Result<Option<String>> {
        if let Some((t, until)) = self.cache.lock().unwrap_or_else(|p| p.into_inner()).clone() {
            if Instant::now() < until {
                return Ok(Some(t));
            }
        }
        let body: Value = serde_json::from_str(&self.get("instance/service-accounts/default/token").await?)
            .map_err(|e| Error::unavailable(format!("metadata server token: {e}")))?;
        let token = body["access_token"].as_str().ok_or_else(|| Error::unavailable("metadata server returned no token"))?.to_owned();
        let secs = body["expires_in"].as_u64().unwrap_or(300);
        let until = Instant::now() + Duration::from_secs(secs.saturating_sub(60));
        *self.cache.lock().unwrap_or_else(|p| p.into_inner()) = Some((token.clone(), until));
        Ok(Some(token))
    }
}

pub(crate) fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .connect_timeout(Duration::from_secs(10))
        .build()
        .expect("TLS backend initializes")
}

/// The code of a call to an API the project has not enabled. Google answers `PERMISSION_DENIED`
/// with this as the reason in the details.
const SERVICE_DISABLED: &str = "SERVICE_DISABLED";

/// The code of a request that never reached the server.
const NOT_CONNECTED: &str = "NOT_CONNECTED";

/// An error response from a Google API (or a transport failure, with `status == 0`).
#[derive(Debug, Clone)]
pub struct ApiError {
    pub status: u16,
    /// Google's canonical code: `NOT_FOUND`, `ALREADY_EXISTS`, `FAILED_PRECONDITION`, ...
    pub code: String,
    pub message: String,
}

impl ApiError {
    pub fn is_not_found(&self) -> bool {
        self.status == 404
    }
    /// The project has not enabled this API (or only did so moments ago).
    pub fn is_api_disabled(&self) -> bool {
        self.code == SERVICE_DISABLED
    }
    pub fn is_conflict(&self) -> bool {
        self.status == 409
    }
    /// Retrying may help: transport errors, throttling and server errors.
    pub fn is_transient(&self) -> bool {
        self.status == 0 || self.status == 429 || self.status >= 500
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.status == 0 {
            write!(f, "{}", self.message)
        } else {
            write!(f, "HTTP {} {}: {}", self.status, self.code, self.message)
        }
    }
}

impl ApiError {
    /// As a rondine error, naming the API that failed.
    pub fn into_error(self, what: &str) -> Error {
        if self.is_transient() {
            Error::unavailable(format!("{what}: {self}"))
        } else {
            Error::internal(format!("{what}: {self}"))
        }
    }
}

pub type ApiResult<T> = std::result::Result<T, ApiError>;

/// A REST client with credentials.
#[derive(Clone)]
pub struct Rest {
    http: reqwest::Client,
    auth: Arc<dyn TokenSource>,
    /// How long to keep trying an API that is not enabled, and how often.
    api_wait: (Duration, Duration),
    /// The first pause before a throttled request (or an interrupted read) is tried again;
    /// each further pause is twice as long. `None`: never tried again.
    backoff: Option<Duration>,
}

impl Rest {
    pub fn new(auth: Arc<dyn TokenSource>) -> Self {
        Rest { http: http_client(), auth, api_wait: (Duration::ZERO, Duration::ZERO), backoff: None }
    }

    /// For the provisioner, which can afford to wait: JSON requests that are throttled, and reads
    /// that fail for a passing reason, are tried up to 6 times. Everyone signed in with `gcloud`
    /// shares some per-minute quotas, so with a `first` pause of 2 s this outlasts a minute.
    pub fn retrying(&self, first: Duration) -> Self {
        Rest { backoff: Some(first), ..self.clone() }
    }

    /// For right after enabling APIs, which takes up to a few minutes to have an effect: JSON
    /// requests that find an API disabled are tried again every `poll`, for at most `limit`.
    pub fn waiting_for_apis(&self, limit: Duration, poll: Duration) -> Self {
        Rest { api_wait: (limit, poll), ..self.clone() }
    }

    pub(crate) fn http(&self) -> &reqwest::Client {
        &self.http
    }

    /// The current bearer token, if the token source provides one.
    pub async fn bearer(&self) -> Result<Option<String>, ApiError> {
        self.auth
            .token()
            .await
            .map_err(|e| ApiError { status: 0, code: "UNAUTHENTICATED".into(), message: format!("no access token: {}", e.message()) })
    }

    pub(crate) async fn token(&self) -> Result<Option<String>> {
        self.auth.token().await
    }

    pub(crate) async fn authorize(&self, rb: reqwest::RequestBuilder) -> ApiResult<reqwest::RequestBuilder> {
        match self.auth.token().await {
            Ok(Some(t)) => Ok(rb.bearer_auth(t)),
            Ok(None) => Ok(rb),
            Err(e) => Err(ApiError { status: 0, code: "UNAUTHENTICATED".into(), message: format!("no access token: {}", e.message()) }),
        }
    }

    /// Sends a request and returns the raw response if it succeeded.
    pub(crate) async fn send(&self, rb: reqwest::RequestBuilder) -> ApiResult<reqwest::Response> {
        let res = self
            .authorize(rb)
            .await?
            .send()
            .await
            .map_err(|e| ApiError { status: 0, code: if e.is_connect() { NOT_CONNECTED } else { "UNAVAILABLE" }.into(), message: e.to_string() })?;
        if res.status().is_success() {
            return Ok(res);
        }
        let status = res.status().as_u16();
        let text = res.text().await.unwrap_or_default();
        Err(parse_error(status, &text))
    }

    /// A JSON request; an empty response body becomes `Value::Null`.
    pub async fn json(&self, method: Method, url: &str, body: Option<&Value>) -> ApiResult<Value> {
        let started = Instant::now();
        let (limit, poll) = self.api_wait;
        let mut retries = 0;
        // reading a policy is a POST in some APIs; writing one carries the etag that was read
        let repeatable = method == Method::GET || url.ends_with(":getIamPolicy") || url.ends_with(":setIamPolicy");
        loop {
            match self.json_once(method.clone(), url, body).await {
                Err(e)
                    if retries < 5
                        && self.backoff.is_some()
                        && (e.status == 429 || e.code == NOT_CONNECTED || repeatable && e.is_transient() && e.code != "UNAUTHENTICATED") =>
                {
                    tokio::time::sleep(self.backoff.unwrap_or_default() * 2u32.pow(retries)).await;
                    retries += 1;
                }
                Err(e) if e.is_api_disabled() && started.elapsed() < limit => tokio::time::sleep(poll).await,
                done => return done,
            }
        }
    }

    async fn json_once(&self, method: Method, url: &str, body: Option<&Value>) -> ApiResult<Value> {
        let mut rb = self.http.request(method, url);
        if let Some(b) = body {
            rb = rb.header("content-type", "application/json").body(serde_json::to_vec(b).unwrap_or_default());
        }
        let res = self.send(rb).await?;
        let bytes = res.bytes().await.map_err(|e| ApiError { status: 0, code: "UNAVAILABLE".into(), message: e.to_string() })?;
        if bytes.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&bytes).map_err(|e| ApiError { status: 0, code: "INTERNAL".into(), message: format!("response is not JSON: {e}") })
    }

    pub async fn get(&self, url: &str) -> ApiResult<Value> {
        self.json(Method::GET, url, None).await
    }

    pub async fn post(&self, url: &str, body: &Value) -> ApiResult<Value> {
        self.json(Method::POST, url, Some(body)).await
    }

    /// `GET` that maps 404 to `None`.
    pub async fn get_opt(&self, url: &str) -> ApiResult<Option<Value>> {
        match self.get(url).await {
            Ok(v) => Ok(Some(v)),
            Err(e) if e.is_not_found() => Ok(None),
            Err(e) => Err(e),
        }
    }
}

/// Google's `{"error": {"code", "status", "message"}}`, or whatever the body says.
pub(crate) fn parse_error(status: u16, text: &str) -> ApiError {
    let v: Value = serde_json::from_str(text).unwrap_or(Value::Null);
    let e = &v["error"];
    let disabled = e["details"].as_array().is_some_and(|d| d.iter().any(|d| d["reason"] == SERVICE_DISABLED));
    let code = if disabled { Some(SERVICE_DISABLED) } else { e["status"].as_str() }.map(str::to_owned).unwrap_or_else(|| {
        match status {
            400 => "INVALID_ARGUMENT",
            401 => "UNAUTHENTICATED",
            403 => "PERMISSION_DENIED",
            404 => "NOT_FOUND",
            409 => "ABORTED",
            412 => "FAILED_PRECONDITION",
            429 => "RESOURCE_EXHAUSTED",
            _ => "UNKNOWN",
        }
        .to_owned()
    });
    let message = e["message"].as_str().map(str::to_owned).unwrap_or_else(|| text.chars().take(500).collect());
    ApiError { status, code, message }
}

/// Percent-encodes everything except RFC 3986 unreserved characters.
pub fn enc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Like [`enc`] but keeps `/` (object paths in URLs).
pub fn enc_path(s: &str) -> String {
    s.split('/').map(enc).collect::<Vec<_>>().join("/")
}

/// `host:port` or a full URL → a base URL without a trailing slash.
pub(crate) fn base_url(host_or_url: &str) -> String {
    let s = host_or_url.trim_end_matches('/');
    if s.starts_with("http://") || s.starts_with("https://") {
        s.to_owned()
    } else {
        format!("http://{s}")
    }
}

pub(crate) fn random_hex(bytes: usize) -> String {
    let mut b = vec![0u8; bytes];
    getrandom::getrandom(&mut b).expect("OS randomness");
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub(crate) fn sha256_hex(data: &[u8]) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(data).iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoding() {
        assert_eq!(enc("a b/c~"), "a%20b%2Fc~");
        assert_eq!(enc_path("dir/a b.txt"), "dir/a%20b.txt");
        assert_eq!(enc("é"), "%C3%A9");
        assert_eq!(base_url("localhost:8080"), "http://localhost:8080");
        assert_eq!(base_url("http://x:1/"), "http://x:1");
    }

    #[test]
    fn errors() {
        let e = parse_error(409, r#"{"error":{"code":409,"message":"exists","status":"ALREADY_EXISTS"}}"#);
        assert_eq!(e.code, "ALREADY_EXISTS");
        assert!(e.is_conflict() && !e.is_transient());
        let e = parse_error(503, "upstream down");
        assert!(e.is_transient());
        assert_eq!(e.message, "upstream down");
        assert_eq!(e.into_error("Firestore").kind(), rondine::ErrorKind::Unavailable);
    }
}

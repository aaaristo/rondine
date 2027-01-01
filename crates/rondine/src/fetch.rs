//! Outbound HTTP that works on every target: `ctx.fetch(Method::POST, url)`.
//!
//! On Workers it is the runtime's `fetch`; elsewhere a shared HTTP client. App code should use
//! it instead of an HTTP client crate, which would tie the app to an async runtime and break
//! the Cloudflare build.
//!
//! ```ignore
//! let res = ctx.fetch(Method::POST, "https://api.example.com/charges")
//!     .bearer(&ctx.secret("PAYMENTS_TOKEN").await?)
//!     .json(&charge)
//!     .timeout(10.seconds())
//!     .await?
//!     .error_for_status()?;
//! let receipt: Receipt = res.json()?;
//! ```
//!
//! Portable rules: request bodies up to [`MAX_BODY_BYTES`], responses up to
//! [`MAX_FETCH_RESPONSE_BYTES`], a timeout of at most [`MAX_FETCH_TIMEOUT`] (default
//! [`DEFAULT_FETCH_TIMEOUT`]). Redirects are followed. A response with an error status is still
//! `Ok`; call [`FetchResponse::error_for_status`] to turn it into an error. Workers allows a
//! limited number of outbound requests per invocation (50 on the free plan).
//!
//! [`Fetch::stream`] gives the response while it arrives, for answers that are long or slow:
//!
//! ```ignore
//! let mut res = ctx.fetch(Method::GET, url).timeout(60.seconds()).stream().await?;
//! while let Some(chunk) = res.body.next().await {
//!     let chunk = chunk?;
//! }
//! ```

use crate::ctx::Platform;
use crate::error::{Error, Result};
use crate::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use crate::limits::{DEFAULT_FETCH_TIMEOUT, MAX_BODY_BYTES, MAX_FETCH_RESPONSE_BYTES, MAX_FETCH_TIMEOUT, MAX_STREAM_DURATION};
use crate::BoxFuture;
use bytes::Bytes;
use futures::future::{select, Either};
use futures::stream::{BoxStream, StreamExt};
use serde::{de::DeserializeOwned, Serialize};
use std::future::IntoFuture;
use std::sync::Arc;
use std::time::Duration;

/// An outbound request as adapters receive it.
#[derive(Debug, Clone)]
pub struct FetchRequest {
    pub method: Method,
    /// An absolute `http` or `https` URL.
    pub url: String,
    pub headers: HeaderMap,
    pub body: Bytes,
    pub timeout: Duration,
    /// `false`: a redirect is returned as it is.
    pub follow_redirects: bool,
    /// The service of the target's own cloud this goes to (see [`crate::hosted`]). Only the core sets it, so
    /// an address from a user can't lead there.
    pub service: Option<&'static str>,
    /// Nothing of its contents is logged, even while contents are.
    pub confidential: bool,
    /// The address comes from a user, so it must be on the public internet, also after its name is resolved. Redirects
    /// aren't followed then. Adapters call [`FetchRequest::check_address`] first.
    pub public_only: bool,
}

impl FetchRequest {
    /// Refuses an address that isn't allowed, as far as that can be seen without resolving its name.
    pub fn check_address(&self) -> Result<()> {
        if self.public_only { crate::public_address::check_url(&self.url) } else { Ok(()) }
    }
}

/// A response to [`Ctx::fetch`](crate::Ctx::fetch), fully buffered.
#[derive(Debug, Clone)]
pub struct FetchResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl FetchResponse {
    pub fn header_str(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
    /// The body parsed as JSON.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_slice(&self.body).map_err(|e| Error::invalid(format!("response is not the expected JSON: {e}")))
    }
    /// The body as UTF-8 text, lossily.
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
    /// `Unavailable` for 5xx and 429 (worth retrying), `Invalid` for other 4xx, `Ok(self)` otherwise.
    pub fn error_for_status(self) -> Result<Self> {
        let s = self.status;
        if s.is_success() || s.is_redirection() || s.is_informational() {
            return Ok(self);
        }
        let mut snippet = self.text();
        snippet.truncate(200);
        let msg = format!("request failed with {s}: {snippet}");
        if s.is_server_error() || s == StatusCode::TOO_MANY_REQUESTS {
            Err(Error::unavailable(msg))
        } else {
            Err(Error::invalid(msg))
        }
    }
}

/// A response whose body is still arriving. Dropping it ends the request.
pub struct FetchStream {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: BoxStream<'static, Result<Bytes>>,
}

impl FetchStream {
    pub fn header_str(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
    /// Waits for the rest of the body.
    pub async fn collect(mut self) -> Result<FetchResponse> {
        let mut body = Vec::new();
        while let Some(chunk) = self.body.next().await {
            body.extend_from_slice(&chunk?);
        }
        Ok(FetchResponse { status: self.status, headers: self.headers, body: body.into() })
    }
}

impl From<FetchResponse> for FetchStream {
    fn from(r: FetchResponse) -> Self {
        FetchStream { status: r.status, headers: r.headers, body: crate::http::Body::Full(r.body).into_stream() }
    }
}

impl std::fmt::Debug for FetchStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FetchStream").field("status", &self.status).field("headers", &self.headers).finish_non_exhaustive()
    }
}

/// `work`, unless it takes longer than `limit`.
async fn within<T>(platform: &dyn Platform, limit: Duration, work: impl std::future::Future<Output = T> + Unpin) -> Option<T> {
    match select(work, platform.sleep(limit)).await {
        Either::Left((done, _)) => Some(done),
        Either::Right(_) => None,
    }
}

/// Ends `body` with an error if it pauses for longer than `pause`, or is larger or slower than the portable limits.
fn limited(platform: Arc<dyn Platform>, body: BoxStream<'static, Result<Bytes>>, pause: Duration) -> BoxStream<'static, Result<Bytes>> {
    let ends = platform.now().as_millis() + MAX_STREAM_DURATION.as_millis() as i64;
    futures::stream::unfold(Some((body, 0)), move |state| {
        let platform = platform.clone();
        async move {
            let (mut body, mut size) = state?;
            let left = Duration::from_millis((ends - platform.now().as_millis()).max(0) as u64);
            let failed = match within(&*platform, pause.min(left), body.next()).await {
                Some(None) => return None,
                Some(Some(Ok(chunk))) => {
                    size += chunk.len();
                    if size <= MAX_FETCH_RESPONSE_BYTES {
                        return Some((Ok(chunk), Some((body, size))));
                    }
                    Error::limit_exceeded("fetch response is larger than the portable 20 MB")
                }
                Some(Some(Err(e))) => e,
                None if left <= pause => Error::unavailable("the response took longer than the portable 14 minutes"),
                None => Error::unavailable(format!("the response paused for more than {} ms", pause.as_millis())),
            };
            Some((Err(failed), None))
        }
    })
    .boxed()
}

/// A request being built by [`Ctx::fetch`](crate::Ctx::fetch); `.await` it to send.
pub struct Fetch {
    platform: Arc<dyn Platform>,
    req: FetchRequest,
    error: Option<Error>,
    service: Option<&'static str>,
}

impl Fetch {
    pub(crate) fn new(platform: Arc<dyn Platform>, method: Method, url: impl Into<String>) -> Self {
        let req = FetchRequest { method, url: url.into(), headers: HeaderMap::new(), body: Bytes::new(), timeout: DEFAULT_FETCH_TIMEOUT, follow_redirects: true, service: None, confidential: false, public_only: false };
        Fetch { platform, req, error: None, service: None }
    }

    fn fail(mut self, e: Error) -> Self {
        self.error.get_or_insert(e);
        self
    }

    pub fn header(mut self, name: &str, value: &str) -> Self {
        match (HeaderName::from_bytes(name.as_bytes()), HeaderValue::from_str(value)) {
            (Ok(n), Ok(v)) => {
                self.req.headers.append(n, v);
                self
            }
            _ => self.fail(Error::invalid(format!("invalid header `{name}`"))),
        }
    }

    /// Returns a redirect as it is.
    pub(crate) fn no_redirects(mut self) -> Self {
        self.req.follow_redirects = false;
        self
    }

    /// `authorization: Bearer <token>`.
    pub fn bearer(self, token: &str) -> Self {
        self.header("authorization", &format!("Bearer {token}"))
    }

    /// Sends it to a service of the target's own cloud, with the app's identity: the URL is only the path.
    /// See [`crate::hosted`].
    #[doc(hidden)]
    pub fn service(mut self, name: &'static str) -> Self {
        self.service = Some(name);
        self
    }

    /// Keeps the URL's path, the headers, the body and the answer out of the logs, even in an environment that logs
    /// contents for a while. A redirect isn't followed, because it would take a key in a header along.
    pub fn confidential(mut self) -> Self {
        self.req.confidential = true;
        self.req.follow_redirects = false;
        self
    }

    /// For an address that a user entered, such as a webhook: it has to start with `https://` and be on the public
    /// internet. Anything else is `Invalid`, so that nobody can reach into the cloud's own network. Redirects aren't followed.
    ///
    /// What the name leads to is checked too, except on Cloudflare, where a Worker can't see it.
    pub fn public_only(mut self) -> Self {
        self.req.public_only = true;
        self.req.follow_redirects = false;
        self
    }

    /// A JSON body with `content-type: application/json`.
    pub fn json<T: Serialize + ?Sized>(mut self, value: &T) -> Self {
        match serde_json::to_vec(value) {
            Ok(b) => {
                self.req.body = b.into();
                self.req.headers.insert("content-type", HeaderValue::from_static("application/json"));
                self
            }
            Err(e) => self.fail(Error::invalid(format!("request body does not serialize: {e}"))),
        }
    }

    /// A form body (`application/x-www-form-urlencoded`).
    pub fn form<T: Serialize + ?Sized>(mut self, value: &T) -> Self {
        match serde_urlencoded::to_string(value) {
            Ok(b) => {
                self.req.body = b.into();
                self.req.headers.insert("content-type", HeaderValue::from_static("application/x-www-form-urlencoded"));
                self
            }
            Err(e) => self.fail(Error::invalid(format!("form body does not serialize: {e}"))),
        }
    }

    pub fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.req.body = body.into();
        self
    }

    /// The request, if everything but its URL is valid.
    pub(crate) fn checked(self) -> Result<FetchRequest> {
        if let Some(e) = self.error {
            return Err(e);
        }
        let req = self.req;
        if req.timeout.is_zero() || req.timeout > MAX_FETCH_TIMEOUT {
            return Err(Error::invalid(format!("fetch timeout must be between 1 ms and {} s", MAX_FETCH_TIMEOUT.as_secs())));
        }
        if req.body.len() > MAX_BODY_BYTES {
            return Err(Error::limit_exceeded("fetch request body is larger than the portable 6 MB"));
        }
        Ok(req)
    }

    /// Sends the request and returns as soon as the answer starts. Its body arrives chunk by chunk, up to
    /// [`MAX_FETCH_RESPONSE_BYTES`] and for up to [`MAX_STREAM_DURATION`]. Here the timeout is for the wait
    /// until the answer starts, and for each pause in it.
    pub async fn stream(self) -> Result<FetchStream> {
        let platform = self.platform.clone();
        let req = self.ready().await?;
        let (pause, url) = (req.timeout, req.url.clone());
        let res = within(&*platform, pause, platform.fetch_stream(req)).await;
        let res = res.unwrap_or_else(|| Err(Error::unavailable(format!("request to {url} timed out"))))?;
        Ok(FetchStream { status: res.status, headers: res.headers, body: limited(platform, res.body, pause) })
    }

    async fn ready(self) -> Result<FetchRequest> {
        let (platform, service) = (self.platform.clone(), self.service);
        let mut req = self.checked()?;
        if let Some(service) = service {
            req.service = Some(service);
            req = platform.authorize(service, req).await?;
        }
        if !(req.url.starts_with("https://") || req.url.starts_with("http://")) {
            return Err(Error::invalid(format!("fetch needs an absolute http(s) URL, got `{}`", req.url)));
        }
        Ok(req)
    }

    /// At most [`MAX_FETCH_TIMEOUT`]. A request to the app still ends with its endpoint's own timeout.
    pub fn timeout(mut self, d: Duration) -> Self {
        self.req.timeout = d;
        self
    }
}

impl IntoFuture for Fetch {
    type Output = Result<FetchResponse>;
    type IntoFuture = BoxFuture<'static, Result<FetchResponse>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let platform = self.platform.clone();
            let res = platform.fetch(self.ready().await?).await?;
            if res.body.len() > MAX_FETCH_RESPONSE_BYTES {
                return Err(Error::limit_exceeded("fetch response is larger than the portable 20 MB"));
            }
            Ok(res)
        })
    }
}

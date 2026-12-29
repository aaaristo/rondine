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

use crate::ctx::Platform;
use crate::error::{Error, Result};
use crate::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use crate::limits::{DEFAULT_FETCH_TIMEOUT, MAX_BODY_BYTES, MAX_FETCH_RESPONSE_BYTES, MAX_FETCH_TIMEOUT};
use crate::BoxFuture;
use bytes::Bytes;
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

/// A request being built by [`Ctx::fetch`](crate::Ctx::fetch); `.await` it to send.
pub struct Fetch {
    platform: Arc<dyn Platform>,
    req: FetchRequest,
    error: Option<Error>,
}

impl Fetch {
    pub(crate) fn new(platform: Arc<dyn Platform>, method: Method, url: impl Into<String>) -> Self {
        let req = FetchRequest { method, url: url.into(), headers: HeaderMap::new(), body: Bytes::new(), timeout: DEFAULT_FETCH_TIMEOUT, follow_redirects: true };
        Fetch { platform, req, error: None }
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

    /// `authorization: Bearer <token>`.
    pub fn bearer(self, token: &str) -> Self {
        self.header("authorization", &format!("Bearer {token}"))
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
        let longest = crate::compute::deadline(&*self.platform).max(MAX_FETCH_TIMEOUT);
        if req.timeout.is_zero() || req.timeout > longest {
            return Err(Error::invalid(format!("fetch timeout must be between 1 ms and {} s", longest.as_secs())));
        }
        if req.body.len() > MAX_BODY_BYTES {
            return Err(Error::limit_exceeded("fetch request body is larger than the portable 6 MB"));
        }
        Ok(req)
    }

    /// At most [`MAX_FETCH_TIMEOUT`], or the timeout of the target if that is longer.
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
            let req = self.checked()?;
            if !(req.url.starts_with("https://") || req.url.starts_with("http://")) {
                return Err(Error::invalid(format!("fetch needs an absolute http(s) URL, got `{}`", req.url)));
            }
            let res = platform.fetch(req).await?;
            if res.body.len() > MAX_FETCH_RESPONSE_BYTES {
                return Err(Error::limit_exceeded("fetch response is larger than the portable 20 MB"));
            }
            Ok(res)
        })
    }
}

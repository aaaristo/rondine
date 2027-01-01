//! What the `rondine` command asks a deployed app to do, such as `rondine workflows retry`.
//!
//! Only someone with access to the cloud account may ask. On AWS the command invokes the function itself.
//! On the other clouds it first writes a [`Ticket`] where only the account's own people and the app can
//! read and write (Firestore, Key Vault, D1), and then sends the ticket's key with the request to
//! [`ROUTE`]. A ticket is valid for two minutes, and the app stores no key. Without one the route
//! answers like any path that doesn't exist.

use crate::app::App;
use crate::ctx::Ctx;
use crate::error::{Error, ErrorKind, Result};
use crate::http::{ApiError, IntoResponse, Method, RawRequest, RawResponse, StatusCode};
use crate::time::Timestamp;
use crate::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::future::Future;
use std::sync::Arc;

pub const ROUTE: &str = "/_rondine/operate";
/// The request header with the key of the ticket.
pub const KEY_HEADER: &str = "rondine-operate-key";
/// How long a ticket is valid.
const VALID_MS: i64 = 120_000;

/// A local target, in its data folder: the address that `rondine start` serves the app at.
pub const LOCAL_ADDRESS_FILE: &str = "address";
/// A local target, in its data folder: the folder with the [`Ticket`]s of commands, each in a file named by its hash.
/// Who can write there may operate the app.
pub const LOCAL_TICKETS_DIR: &str = "operate";

/// One request: `name` says which part of the app it is for.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Operation {
    pub name: String,
    pub input: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Answer {
    Ok(Value),
    Error { kind: String, message: String },
}

impl From<Result<Value>> for Answer {
    fn from(r: Result<Value>) -> Self {
        match r {
            Ok(v) => Answer::Ok(v),
            Err(e) => Answer::Error { kind: e.kind().name(), message: e.message().to_owned() },
        }
    }
}

impl Answer {
    pub fn into_result(self) -> Result<Value> {
        match self {
            Answer::Ok(v) => Ok(v),
            Answer::Error { kind, message } => Err(Error::new(ErrorKind::parse(&kind), message)),
        }
    }

    /// Reads what an app answered over HTTP.
    pub fn from_http(status: u16, body: &[u8]) -> Result<Value> {
        match serde_json::from_slice::<Answer>(body) {
            Ok(a) if status == 200 => a.into_result(),
            _ if status == 404 => Err(Error::unavailable("the app does not accept this command; deploy it with this version of Rondine first")),
            _ => Err(Error::unavailable(format!("the app answered with HTTP {status}"))),
        }
    }
}

/// Allows whoever knows the key to operate the app for a short time. Stored as JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ticket {
    /// SHA-256 of the key, in hexadecimal digits.
    pub hash: String,
    /// Milliseconds since 1970.
    pub until: i64,
}

impl Ticket {
    pub fn new(hash: String, now: Timestamp) -> Self {
        Ticket { hash, until: now.as_millis() + VALID_MS }
    }
    /// `hash`: of the key that came with the request.
    pub fn allows(&self, hash: &str, now: Timestamp) -> bool {
        // not longer than a new one either, whatever was stored
        let left = self.until - now.as_millis();
        self.hash.len() == 64 && self.hash == hash && left > 0 && left <= 2 * VALID_MS
    }
}

/// The key of a request to [`ROUTE`], if it can be one; only then is it worth looking for a ticket.
pub fn key(req: &RawRequest) -> Option<&str> {
    let key = req.header_str(KEY_HEADER)?;
    (req.method == Method::POST && req.path == ROUTE && key.len() == 64 && key.bytes().all(|b| b.is_ascii_hexdigit())).then_some(key)
}

/// The answer to a request without a valid ticket.
pub fn refused() -> RawResponse {
    ApiError::not_found(format!("no route for {ROUTE}")).into_response()
}

pub(crate) type Handler = Arc<dyn Fn(Ctx, Value) -> BoxFuture<'static, Result<Value>> + Send + Sync>;

impl App {
    /// Registers what `rondine` can ask the app under `name`.
    #[doc(hidden)]
    pub fn on_operation<F, Fut>(mut self, name: &'static str, f: F) -> Self
    where
        F: Fn(Ctx, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        self.operations.push((name, Arc::new(move |ctx, v| Box::pin(f(ctx, v)))));
        self
    }

    /// Does what the `rondine` command asks. Adapters call this after they checked who asks.
    pub async fn handle_operation(&self, ctx: &Ctx, op: Operation) -> Answer {
        let ctx = self.work(ctx, None).await;
        if op.name == crate::transfer::OPERATION {
            return crate::transfer::handle(self, &ctx, op.input).await.into();
        }
        match self.operations.iter().find(|(n, _)| *n == op.name) {
            Some((_, f)) => f(ctx, op.input).await.into(),
            None => Answer::from(Err(Error::not_found(format!("this app has no {}", op.name)))),
        }
    }

    /// The same for a request that came with a valid ticket.
    pub async fn handle_operation_http(&self, ctx: &Ctx, req: &RawRequest) -> RawResponse {
        match serde_json::from_slice(&req.body) {
            Ok(op) => RawResponse::json(StatusCode::OK, &self.handle_operation(ctx, op).await),
            Err(e) => ApiError::bad_request(e.to_string()).into_response(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tickets() {
        let now = Timestamp::from_millis(1_800_000_000_000);
        let hash = "a".repeat(64);
        let t = Ticket::new(hash.clone(), now);
        assert!(t.allows(&hash, now));
        assert!(!t.allows(&"b".repeat(64), now));
        assert!(!t.allows(&hash, now + std::time::Duration::from_secs(121)));
        assert!(!Ticket { until: i64::MAX, ..t.clone() }.allows(&hash, now), "no ticket is valid for long");
        assert!(!Ticket { hash: String::new(), ..t }.allows("", now));
    }

    #[test]
    fn keys() {
        let req = |method, path: &str, key: &str| {
            let mut r = RawRequest::new(method, path);
            r.headers.insert(KEY_HEADER, key.parse().unwrap());
            r
        };
        let k = "0".repeat(64);
        assert_eq!(key(&req(Method::POST, ROUTE, &k)), Some(k.as_str()));
        assert_eq!(key(&req(Method::GET, ROUTE, &k)), None);
        assert_eq!(key(&req(Method::POST, "/other", &k)), None);
        assert_eq!(key(&req(Method::POST, ROUTE, "short")), None);
    }

    #[test]
    fn answers() {
        let e = Answer::from(Err(Error::conflict("no")));
        let text = serde_json::to_vec(&e).unwrap();
        assert_eq!(Answer::from_http(200, &text).unwrap_err(), Error::conflict("no"));
        assert!(Answer::from_http(404, b"{}").unwrap_err().message().contains("deploy it"));
    }
}

//! User sign-in: handlers that know who is calling.
//!
//! ```ignore
//! #[endpoint(GET "/me/orders")]
//! async fn my_orders(ctx: Ctx, user: User) -> ApiResult<Json<Page<Order>>> {
//!     let page = ctx.table::<Order>().query(Order::partition(&user.id().to_owned())).await?;
//!     Ok(Json(page.map(Doc::into_inner)))
//! }
//! ```
//!
//! An OpenID Connect service keeps the accounts, shows the sign-in page and issues tokens; Rondine only checks the
//! token in `Authorization: Bearer ..`. The deploy crate names the service per environment:
//! `Env::new().sign_in(oidc("https://issuer").audience("shop-api"))`.
//!
//! - `User`: without a valid token the answer is 401, and the handler doesn't run.
//! - `Option<User>`: `None` without a token. An invalid or expired one is a 401 here too, so that the client notices.
//! - What a user may do is up to the app.
//!
//! [`OtherApp::on_behalf_of`](crate::calls::OtherApp::on_behalf_of) calls another app for the user: see [`crate::exchange`].
//!
//! Checked are the signature with the service's published keys, the algorithm (`RS256` or `ES256`), the issuer, the
//! audience and the time, with [`TOLERANCE`]. The reasons are in `docs/design/sign-in.md`.

use crate::ctx::Ctx;
use crate::error::{Error, Result};
use crate::exchange::{Exchange, Kept, USER_TOKEN_HEADER};
use crate::http::{header, ApiError, FromRequest, HeaderMap, IntoResponse, Method, RawRequest, RawResponse, StatusCode};
use crate::time::Timestamp;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use p256::ecdsa::signature::hazmat::PrehashVerifier;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// Environment variable with the [`Config`] as JSON.
pub const SIGN_IN_VAR: &str = "RONDINE_SIGN_IN";
/// How far the clocks of the issuer and of the app may differ.
pub const TOLERANCE: Duration = Duration::from_secs(60);
/// How long the issuer's keys are used before they are loaded again.
pub const KEYS_FRESH: Duration = Duration::from_secs(3600);
/// How long they are used if the issuer can't be reached.
pub const KEYS_KEPT: Duration = Duration::from_secs(24 * 3600);
/// Tokens with an unknown key ID cause a reload at most this often, in each instance.
pub const UNKNOWN_KEY_PAUSE: Duration = Duration::from_secs(60);
/// The pause after the keys could not be loaded.
pub const FAILED_PAUSE: Duration = Duration::from_secs(5);

/// For each of the two requests to the issuer.
const FETCH_TIMEOUT: Duration = Duration::from_secs(5);
/// A request that loads the keys and takes longer than this is gone, with its process or without.
const LOADING_AT_MOST: Duration = Duration::from_secs(15);
/// How often a request looks whether another one has loaded the keys.
const LOOK_AGAIN: Duration = Duration::from_millis(25);
const MAX_TOKEN_BYTES: usize = 16 * 1024;
const MAX_ANSWER_BYTES: usize = 512 * 1024;
const MAX_KEYS: usize = 100;

/// Which service signs users in. Made with `oidc(..)` in the deploy crate.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    /// Exactly as in the tokens' `iss`.
    pub issuer: String,
    /// What the tokens' `aud` must contain.
    pub audience: String,
    /// How to get tokens for other apps, to call them on behalf of a user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exchange: Option<Exchange>,
    /// What MCP clients ask for to get a token for this app.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,
    /// The public address of this app, if it isn't the one that requests name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
}

impl Config {
    /// Lets this app call others on behalf of a user: with `token_exchange(..)` or `entra_on_behalf_of(..)` of the deploy crate.
    pub fn exchange(mut self, exchange: Exchange) -> Self {
        self.exchange = Some(exchange);
        self
    }
    /// For an app with an `.mcp_server(..)`: what a client has to ask the service for, so that the token is for this app. Needed if
    /// the service doesn't go by the server's address, which MCP clients name too.
    pub fn scopes(mut self, scopes: &[&str]) -> Self {
        self.scopes = scopes.iter().map(|s| (*s).to_owned()).collect();
        self
    }
    /// For an app with an `.mcp_server(..)`: its public address, such as `https://desk.acme.com`, if it is behind something that
    /// changes the host of requests.
    pub fn address(mut self, address: &str) -> Self {
        self.address = Some(address.trim_end_matches('/').to_owned());
        self
    }
    /// Whether an address that the service names may be used.
    pub(crate) fn allows(&self, url: &str) -> bool {
        secure(url) || (self.is_local() && on_this_computer(url))
    }
    /// The name of this API at the service. Tokens for anything else are refused.
    pub fn audience(mut self, audience: &str) -> Self {
        self.audience = audience.to_owned();
        self
    }
    /// What is wrong with it.
    pub fn problems(&self) -> Vec<String> {
        let mut out = Vec::new();
        if !secure(&self.issuer) && !on_this_computer(&self.issuer) {
            out.push(format!("the issuer `{}` must start with https:// (or http://localhost)", self.issuer));
        }
        if self.issuer.contains(['?', '#', '@']) || self.issuer.contains(char::is_whitespace) {
            out.push(format!("the issuer `{}` must have no credentials, spaces, `?` or `#`", self.issuer));
        }
        if self.issuer.contains("/.well-known/") {
            out.push("leave `/.well-known/...` out of the issuer".to_owned());
        }
        if self.audience.trim().is_empty() {
            out.push("the audience is missing: `oidc(..).audience(\"my-api\")`. Without it, tokens for other apps would work here".to_owned());
        }
        // as RFC 6749 has them; they end up in a header
        if let Some(s) = self.scopes.iter().find(|s| s.is_empty() || !s.bytes().all(|b| matches!(b, 0x21 | 0x23..=0x5b | 0x5d..=0x7e))) {
            out.push(format!("the scope `{s}` is empty or has a character that isn't allowed"));
        }
        if let Some(a) = self.address.as_ref().filter(|a| !(secure(a) || on_this_computer(a)) || a.contains(['?', '#', '@', '"', '\\']) || a.contains(char::is_whitespace)) {
            out.push(format!("the address `{a}` must be like https://desk.acme.com"));
        }
        out.extend(self.exchange.iter().flat_map(Exchange::problems));
        out
    }
    /// Whether the issuer runs on the developer's own computer, without HTTPS.
    pub fn is_local(&self) -> bool {
        on_this_computer(&self.issuer)
    }
}

fn host_after<'a>(url: &'a str, scheme: &str) -> Option<&'a str> {
    url.strip_prefix(scheme).map(|rest| rest.split(['/', ':', '?', '#']).next().unwrap_or_default())
}
fn secure(url: &str) -> bool {
    host_after(url, "https://").is_some_and(|h| !h.is_empty())
}
fn on_this_computer(url: &str) -> bool {
    matches!(host_after(url, "http://"), Some("localhost" | "127.0.0.1"))
}

/// The user who sent a request, from a token that has been checked. Take it as an argument of an endpoint; see
/// [the module](self).
#[derive(Clone)]
pub struct User {
    id: String,
    claims: Arc<Map<String, Value>>,
    /// For calls on behalf of the user. The app can't read it.
    session: Option<Arc<Session>>,
}

/// The token that the user sent, and where tokens made from it are kept.
struct Session {
    token: String,
    sign_in: Arc<SignIn>,
}

impl PartialEq for User {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.claims == other.claims
    }
}

impl User {
    /// The user's ID at the service (the claim `sub`): it never changes, unlike an email address.
    pub fn id(&self) -> &str {
        &self.id
    }
    /// Another claim of the token, such as `user.claim::<String>("email")`. `None` if it isn't there or isn't a `T`.
    /// Which ones there are depends on the service.
    pub fn claim<T: DeserializeOwned>(&self, name: &str) -> Option<T> {
        self.claims.get(name).and_then(|v| T::deserialize(v).ok())
    }
    /// Everything the token says.
    pub fn claims(&self) -> &Map<String, Value> {
        &self.claims
    }
    /// A token of this user for another app or an MCP server.
    pub(crate) async fn token_for(&self, ctx: &Ctx, to: crate::exchange::To<'_>, again: bool) -> Result<String> {
        let s = self.session.as_ref().ok_or_else(|| Error::internal("this user didn't come with a token"))?;
        crate::exchange::token_for(&s.sign_in, ctx, &s.token, to, again).await
    }
}

/// Without personal data, as it may end up in a log.
impl fmt::Debug for User {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("User(..)")
    }
}

/// Whether an endpoint takes a [`User`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TakesUser {
    #[default]
    No,
    /// `Option<User>`
    Optional,
    /// `User`
    Required,
}

impl FromRequest for User {
    const USER: TakesUser = TakesUser::Required;
    fn from_request(req: &RawRequest, _: &Ctx) -> std::result::Result<Self, ApiError> {
        req.user().cloned().ok_or_else(|| ApiError::unauthorized(MISSING))
    }
}
impl FromRequest for Option<User> {
    const USER: TakesUser = TakesUser::Optional;
    fn from_request(req: &RawRequest, _: &Ctx) -> std::result::Result<Self, ApiError> {
        Ok(req.user().cloned())
    }
}

const MISSING: &str = "this needs a token in the `Authorization: Bearer` header";

/// Why a request gets no user.
#[derive(Debug)]
enum Refused {
    Missing,
    Expired,
    /// The reason is only for the log.
    Invalid(&'static str),
    /// The issuer's keys can't be loaded.
    Unavailable(String),
    /// The app isn't set up for it.
    Setup(String),
}

impl IntoResponse for Refused {
    fn into_response(self) -> RawResponse {
        let (status, detail, cause) = match self {
            Refused::Missing => (StatusCode::UNAUTHORIZED, MISSING, None),
            Refused::Expired => (StatusCode::UNAUTHORIZED, "the token has expired", Some("the token has expired".to_owned())),
            Refused::Invalid(why) => (StatusCode::UNAUTHORIZED, "the token is not valid", Some(why.to_owned())),
            Refused::Unavailable(why) => (StatusCode::SERVICE_UNAVAILABLE, "the sign-in service can't be reached at the moment", Some(why)),
            Refused::Setup(why) => (StatusCode::INTERNAL_SERVER_ERROR, "internal error", Some(why)),
        };
        let bearer = match &cause {
            // RFC 6750: no error code if there was no token
            None => "Bearer".to_owned(),
            Some(_) => format!("Bearer error=\"invalid_token\", error_description=\"{detail}\""),
        };
        let res = ApiError { status, detail: detail.to_owned(), cause }.into_response();
        if status == StatusCode::UNAUTHORIZED { res.with_header("www-authenticate", &bearer) } else { res }
    }
}

/// Checks tokens for one app, and remembers the issuer's keys.
#[derive(Default)]
pub(crate) struct SignIn {
    state: Mutex<State>,
    kept: Mutex<Kept>,
}

#[derive(Default)]
struct State {
    /// The setting that the rest belongs to.
    setting: String,
    keys: Vec<Key>,
    /// Where tokens are exchanged.
    token_endpoint: Option<String>,
    /// When the keys were loaded.
    loaded: Option<Timestamp>,
    /// How often they were.
    loads: u64,
    /// When that failed the last time, if it wasn't followed by a success.
    failed: Option<(Timestamp, String)>,
    /// When an unknown key ID caused a reload.
    unknown: Option<Timestamp>,
    /// Since when a request has been loading them.
    loading: Option<Timestamp>,
}

/// What a request does next to get its key.
enum Next {
    Use(Verifier),
    Refuse(Refused),
    Load,
    Wait,
}

/// Whether `since` is less than `d` ago. A clock that was set back makes nothing last longer than `d`.
fn within(now: Timestamp, since: Timestamp, d: Duration) -> bool {
    now.millis_since(since).unsigned_abs() < d.as_millis() as u64
}

impl State {
    /// `loads` is the number of loads when the request came.
    fn next(&mut self, now: Timestamp, token: &Token<'_>, loads: u64) -> Next {
        let age = |d| self.loaded.is_some_and(|at| within(now, at, d));
        let (fresh, usable) = (age(KEYS_FRESH), age(KEYS_KEPT));
        let failed = self.failed.as_ref().filter(|(at, _)| within(now, *at, FAILED_PAUSE)).map(|(_, why)| why.clone());
        let loading = self.loading.is_some_and(|since| within(now, since, LOADING_AT_MOST));
        let known = self.keys.iter().find(|k| usable && k.id == token.key_id && k.verifier.algorithm() == token.algorithm);
        if let Some(key) = known.filter(|_| fresh || loading || failed.is_some()) {
            return Next::Use(key.verifier.clone());
        }
        if loading {
            return Next::Wait;
        }
        if let (false, Some(why)) = (usable, &failed) {
            return Next::Refuse(Refused::Unavailable(why.clone()));
        }
        if fresh || failed.is_some() {
            // the key is unknown; loaded since the request came, it can't be found by loading again
            let lately = self.unknown.is_some_and(|at| within(now, at, UNKNOWN_KEY_PAUSE));
            if lately || failed.is_some() || self.loads != loads {
                return Next::Refuse(Refused::Invalid("the issuer has no such key"));
            }
            self.unknown = Some(now);
        }
        self.loading = Some(now);
        Next::Load
    }
}

/// Lets others load the keys, also if the request that did is dropped.
struct Loading<'a>(&'a SignIn);
impl Drop for Loading<'_> {
    fn drop(&mut self) {
        self.0.state().loading = None;
    }
}

impl SignIn {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub(crate) fn kept(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub(crate) fn token_endpoint(&self) -> Option<String> {
        self.state().token_endpoint.clone()
    }

    /// The user of a request to an endpoint that takes one, or the answer if it doesn't get that far.
    pub(crate) async fn check(self: &Arc<Self>, ctx: &Ctx, req: &RawRequest, takes: TakesUser) -> std::result::Result<Option<User>, Box<RawResponse>> {
        match self.user(ctx, req).await {
            Ok(user) => Ok(Some(user)),
            Err(Refused::Missing) if takes != TakesUser::Required => Ok(None),
            Err(refused) => Err(Box::new(refused.into_response())),
        }
    }

    async fn user(self: &Arc<Self>, ctx: &Ctx, req: &RawRequest) -> std::result::Result<User, Refused> {
        let text = match from_another_app(&req.headers)? {
            None => bearer(&req.headers)?,
            // the token is good or not, but nobody checked who sent it here
            Some(_) if !req.is_from_app() && ctx.var(crate::calls::PRIVATE_VAR).as_deref() != Some("1") => {
                return Err(Refused::Invalid("another app sent it, and this app isn't private, so the cloud didn't check which one"));
            }
            Some(token) => token,
        };
        let setting = ctx.var(SIGN_IN_VAR).ok_or_else(|| Refused::Setup("an endpoint takes a `User`, but the environment has no `.sign_in(..)`".to_owned()))?;
        let config: Config = serde_json::from_str(&setting).map_err(|e| Refused::Setup(format!("{SIGN_IN_VAR}: {e}")))?;
        if let Some(problem) = config.problems().first() {
            return Err(Refused::Setup(format!("{SIGN_IN_VAR}: {problem}")));
        }
        let token = Token::parse(text)?;
        // first what needs no key, so that such a token never causes a request
        let mut user = token.user(&config, ctx.now())?;
        let key = self.key(ctx, &setting, &config, &token).await?;
        if !key.accepts(token.signed.as_bytes(), &token.signature) {
            return Err(Refused::Invalid("the signature is wrong"));
        }
        user.session = Some(Arc::new(Session { token: text.to_owned(), sign_in: self.clone() }));
        Ok(user)
    }

    async fn key(&self, ctx: &Ctx, setting: &str, config: &Config, token: &Token<'_>) -> std::result::Result<Verifier, Refused> {
        let loads = {
            let mut s = self.state();
            if s.setting != setting {
                *s = State { setting: setting.to_owned(), ..Default::default() };
            }
            s.loads
        };
        loop {
            let next = self.state().next(ctx.now(), token, loads);
            match next {
                Next::Use(key) => return Ok(key),
                Next::Refuse(why) => return Err(why),
                // not a future shared by requests: on Cloudflare one can't wait for the I/O of another
                Next::Wait => ctx.sleep(LOOK_AGAIN).await,
                Next::Load => {
                    let _loading = Loading(self);
                    let done = load(ctx, config).await;
                    if let Err(e) = &done {
                        crate::warn!(ctx, "the keys for user sign-in could not be loaded", error = e.message());
                    }
                    let mut s = self.state();
                    match done {
                        Ok((keys, token_endpoint)) => {
                            s.token_endpoint = token_endpoint;
                            (s.keys, s.loaded, s.failed) = (keys, Some(ctx.now()), None);
                            s.loads += 1;
                        }
                        Err(e) => s.failed = Some((ctx.now(), e.message().to_owned())),
                    }
                }
            }
        }
    }
}

/// The token of a request. Another scheme than `Bearer` is none.
fn bearer(headers: &HeaderMap) -> std::result::Result<&str, Refused> {
    let mut all = headers.get_all(header::AUTHORIZATION).iter();
    let value = all.next().ok_or(Refused::Missing)?;
    if all.next().is_some() {
        return Err(Refused::Invalid("there are several `Authorization` headers"));
    }
    let value = value.to_str().map_err(|_| Refused::Invalid("the `Authorization` header is not text"))?.trim();
    let (scheme, token) = value.split_once(' ').unwrap_or((value, ""));
    if scheme.eq_ignore_ascii_case("bearer") { Ok(token.trim()) } else { Err(Refused::Missing) }
}

/// The token that another app sent for its user.
fn from_another_app(headers: &HeaderMap) -> std::result::Result<Option<&str>, Refused> {
    let mut all = headers.get_all(USER_TOKEN_HEADER).iter();
    let Some(value) = all.next() else { return Ok(None) };
    if all.next().is_some() {
        return Err(Refused::Invalid("there are several tokens from another app"));
    }
    value.to_str().map(Some).map_err(|_| Refused::Invalid("the token from another app is not text"))
}

/// What a JWT says, without checking it.
pub(crate) fn claims_of(token: &str) -> Option<Value> {
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(token.split('.').nth(1)?).ok()?).ok()
}

/// The environment's setting.
#[doc(hidden)]
pub fn config(ctx: &Ctx) -> Result<Config> {
    let setting = ctx.var(SIGN_IN_VAR).ok_or_else(|| Error::internal("the environment has no `.sign_in(..)`"))?;
    serde_json::from_str(&setting).map_err(|e| Error::internal(format!("{SIGN_IN_VAR}: {e}")))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Algorithm {
    Rs256,
    Es256,
}

impl Algorithm {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "RS256" => Some(Algorithm::Rs256),
            "ES256" => Some(Algorithm::Es256),
            _ => None,
        }
    }
}

/// A token that has the right form. Nothing in it can be trusted yet.
struct Token<'a> {
    algorithm: Algorithm,
    key_id: String,
    claims: Map<String, Value>,
    /// The part of the text that the signature is for.
    signed: &'a str,
    signature: Vec<u8>,
}

impl<'a> Token<'a> {
    fn parse(text: &'a str) -> std::result::Result<Self, Refused> {
        let malformed = || Refused::Invalid("it is not a signed JWT");
        let object = |part: &str| -> Option<Map<String, Value>> { serde_json::from_slice(&URL_SAFE_NO_PAD.decode(part).ok()?).ok() };
        if text.len() > MAX_TOKEN_BYTES {
            return Err(Refused::Invalid("it is too long"));
        }
        let (signed, signature) = text.rsplit_once('.').ok_or_else(malformed)?;
        let (head, claims) = signed.split_once('.').filter(|(_, c)| !c.contains('.')).ok_or_else(malformed)?;
        let head = object(head).ok_or_else(malformed)?;
        let algorithm = head.get("alg").and_then(Value::as_str).and_then(Algorithm::parse).ok_or(Refused::Invalid("its algorithm is not allowed"))?;
        if head.contains_key("crit") {
            return Err(Refused::Invalid("it has extensions that must be understood"));
        }
        if let Some(kind) = head.get("typ") {
            let kind = kind.as_str().unwrap_or_default().to_ascii_lowercase();
            if !["jwt", "at+jwt"].contains(&kind.strip_prefix("application/").unwrap_or(&kind)) {
                return Err(Refused::Invalid("it is another type of token"));
            }
        }
        let key_id = head.get("kid").and_then(Value::as_str).ok_or(Refused::Invalid("it doesn't name its key (`kid`)"))?.to_owned();
        let claims = object(claims).ok_or_else(malformed)?;
        let signature = URL_SAFE_NO_PAD.decode(signature).map_err(|_| malformed())?;
        Ok(Token { algorithm, key_id, claims, signed, signature })
    }

    /// Whom it is about, if its claims are right for this app at this time.
    fn user(&self, config: &Config, now: Timestamp) -> std::result::Result<User, Refused> {
        let claim = |name: &str| self.claims.get(name);
        if claim("iss").and_then(Value::as_str) != Some(&config.issuer) {
            return Err(Refused::Invalid("it is from another issuer"));
        }
        let ours = match claim("aud") {
            Some(Value::String(a)) => *a == config.audience,
            Some(Value::Array(all)) => all.iter().any(|a| a.as_str() == Some(&config.audience)),
            _ => false,
        };
        if !ours {
            return Err(Refused::Invalid("it is for another audience"));
        }
        // seconds, possibly with a fraction
        let now = now.as_millis() as f64 / 1000.0;
        let tolerance = TOLERANCE.as_secs_f64();
        let expires = claim("exp").and_then(Value::as_f64).ok_or(Refused::Invalid("it has no expiry"))?;
        if now >= expires + tolerance {
            return Err(Refused::Expired);
        }
        if let Some(from) = claim("nbf") {
            if from.as_f64().is_none_or(|from| now < from - tolerance) {
                return Err(Refused::Invalid("it is not valid yet"));
            }
        }
        let id = claim("sub").and_then(Value::as_str).filter(|s| !s.is_empty()).ok_or(Refused::Invalid("it names no user (`sub`)"))?;
        Ok(User { id: id.to_owned(), claims: Arc::new(self.claims.clone()), session: None })
    }
}

/// One of the issuer's keys.
#[derive(Debug)]
struct Key {
    id: String,
    verifier: Verifier,
}

#[derive(Debug, Clone)]
enum Verifier {
    Rsa(Arc<rsa::RsaPublicKey>),
    P256(p256::ecdsa::VerifyingKey),
}

impl Verifier {
    fn algorithm(&self) -> Algorithm {
        match self {
            Verifier::Rsa(_) => Algorithm::Rs256,
            Verifier::P256(_) => Algorithm::Es256,
        }
    }

    fn accepts(&self, signed: &[u8], signature: &[u8]) -> bool {
        let hash = Sha256::digest(signed);
        match self {
            Verifier::Rsa(key) => key.verify(rsa::Pkcs1v15Sign::new::<Sha256>(), &hash, signature).is_ok(),
            Verifier::P256(key) => p256::ecdsa::Signature::from_slice(signature).is_ok_and(|s| key.verify_prehash(&hash, &s).is_ok()),
        }
    }
}

impl Key {
    /// `None` for keys that aren't for signatures this app accepts: a service may publish others next to them.
    fn parse(jwk: &Value) -> Option<Key> {
        let bytes = |name: &str| URL_SAFE_NO_PAD.decode(jwk[name].as_str()?).ok();
        if jwk.get("use").is_some_and(|u| u != "sig") {
            return None;
        }
        let verifier = match jwk["kty"].as_str()? {
            "RSA" => {
                let (n, e) = (rsa::BigUint::from_bytes_be(&bytes("n")?), rsa::BigUint::from_bytes_be(&bytes("e")?));
                if !(2048..=4096).contains(&n.bits()) {
                    return None;
                }
                Verifier::Rsa(Arc::new(rsa::RsaPublicKey::new(n, e).ok()?))
            }
            "EC" if jwk["crv"] == "P-256" => {
                let (x, y) = (bytes("x")?, bytes("y")?);
                if (x.len(), y.len()) != (32, 32) {
                    return None;
                }
                // uncompressed point, as in SEC 1
                Verifier::P256(p256::ecdsa::VerifyingKey::from_sec1_bytes(&[&[4], &x[..], &y[..]].concat()).ok()?)
            }
            _ => return None,
        };
        if jwk.get("alg").is_some_and(|a| a.as_str().and_then(Algorithm::parse) != Some(verifier.algorithm())) {
            return None;
        }
        Some(Key { id: jwk["kid"].as_str()?.to_owned(), verifier })
    }
}

/// The keys, and the address where tokens are exchanged.
async fn load(ctx: &Ctx, config: &Config) -> Result<(Vec<Key>, Option<String>)> {
    let about = get(ctx, &format!("{}/.well-known/openid-configuration", config.issuer.trim_end_matches('/'))).await?;
    let issuer = about["issuer"].as_str().unwrap_or_default();
    if issuer != config.issuer {
        return Err(Error::internal(format!("the service at `{}` calls itself `{issuer}`; use exactly that in `oidc(..)`", config.issuer)));
    }
    let from = about["jwks_uri"].as_str().unwrap_or_default();
    if !config.allows(from) {
        return Err(Error::internal(format!("the address of the issuer's keys, `{from}`, does not start with https://")));
    }
    let published = get(ctx, from).await?;
    let keys: Vec<Key> = published["keys"].as_array().into_iter().flatten().take(MAX_KEYS).filter_map(Key::parse).collect();
    if keys.is_empty() {
        return Err(Error::internal(format!("`{from}` has no key for RS256 or ES256")));
    }
    Ok((keys, about["token_endpoint"].as_str().map(str::to_owned)))
}

async fn get(ctx: &Ctx, url: &str) -> Result<Value> {
    let res = ctx.fetch(Method::GET, url).header("accept", "application/json").timeout(FETCH_TIMEOUT).no_redirects().await?;
    if res.status != StatusCode::OK {
        return Err(Error::unavailable(format!("`{url}` answered {}", res.status)));
    }
    if res.body.len() > MAX_ANSWER_BYTES {
        return Err(Error::limit_exceeded(format!("the answer of `{url}` is too large")));
    }
    serde_json::from_slice(&res.body).map_err(|_| Error::invalid(format!("`{url}` did not answer with JSON")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn problems(issuer: &str, audience: &str) -> usize {
        Config { issuer: issuer.to_owned(), audience: audience.to_owned(), ..Default::default() }.problems().len()
    }

    #[test]
    fn wrong_settings_are_found() {
        for good in ["https://issuer.example.com", "https://issuer.example.com/realms/shop/", "http://localhost:8080/realms/shop", "http://127.0.0.1"] {
            assert_eq!(problems(good, "shop-api"), 0, "{good}");
        }
        for bad in [
            "",
            "issuer.example.com",
            "https://",
            "http://issuer.example.com",
            "http://localhost.example.com",
            "http://localhost@example.com",
            "https://user:pw@example.com",
            "https://example.com?x",
            "https://example.com/.well-known/openid-configuration",
        ] {
            assert_ne!(problems(bad, "shop-api"), 0, "{bad}");
        }
        assert_eq!(problems("https://issuer.example.com", " "), 1);
    }

    /// The point of P-256 whose secret is 1.
    fn ec() -> Value {
        let bytes = |hex: &str| URL_SAFE_NO_PAD.encode((0..32).map(|i| u8::from_str_radix(&hex[2 * i..][..2], 16).unwrap()).collect::<Vec<_>>());
        json!({
            "kty": "EC", "crv": "P-256", "kid": "1",
            "x": bytes("6b17d1f2e12c4247f8bce6e563a440f277037d812deb33a0f4a13945d898c296"),
            "y": bytes("4fe342e2fe1a7f9b8ee7eb4a7c0f9e162bce33576b315ececbb6406837bf51f5"),
        })
    }

    #[test]
    fn only_suitable_keys_are_used() {
        let with = |mut key: Value, name: &str, value: Value| {
            key[name] = value;
            Key::parse(&key)
        };
        assert!(Key::parse(&ec()).is_some());
        assert!(with(ec(), "use", json!("sig")).is_some_and(|k| k.verifier.algorithm() == Algorithm::Es256));
        assert!(with(ec(), "use", json!("enc")).is_none());
        assert!(with(ec(), "alg", json!("RS256")).is_none());
        assert!(with(ec(), "crv", json!("P-384")).is_none());
        assert!(with(ec(), "kid", json!(1)).is_none());
        assert!(with(ec(), "y", ec()["x"].clone()).is_none(), "a point that isn't on the curve");

        let rsa = |bytes: usize| json!({ "kty": "RSA", "kid": "1", "e": "AQAB", "n": URL_SAFE_NO_PAD.encode(vec![0xff; bytes]) });
        assert!(Key::parse(&rsa(256)).is_some());
        assert!(Key::parse(&rsa(128)).is_none(), "1024 bits are too few");
        assert!(Key::parse(&rsa(1024)).is_none(), "8192 bits take too long");
        assert!(with(rsa(256), "alg", json!("HS256")).is_none());
        assert!(Key::parse(&json!({ "kty": "oct", "kid": "1", "k": "c2VjcmV0" })).is_none());
        assert!(Key::parse(&json!(null)).is_none());
    }

    #[test]
    fn debug_shows_no_personal_data() {
        let user = User { id: "ada".into(), claims: Arc::new(Map::from_iter([("email".to_owned(), json!("ada@example.com"))])), session: None };
        assert_eq!(format!("{user:?}"), "User(..)");
        assert_eq!((user.claim::<String>("email").as_deref(), user.claim::<u32>("email")), (Some("ada@example.com"), None));
    }

    /// If the request that loads the keys is dropped, another one can.
    #[test]
    fn a_dropped_load_blocks_nobody() {
        let (all, now) = (SignIn::default(), Timestamp::from_millis(1_000_000));
        let token = Token { algorithm: Algorithm::Es256, key_id: "1".into(), claims: Map::new(), signed: "", signature: Vec::new() };
        assert!(matches!(all.state().next(now, &token, 0), Next::Load));
        let loading = Loading(&all);
        assert!(matches!(all.state().next(now, &token, 0), Next::Wait));
        drop(loading);
        assert!(matches!(all.state().next(now, &token, 0), Next::Load));
        // and if it wasn't even dropped, after a while
        assert!(matches!(all.state().next(now + LOADING_AT_MOST, &token, 0), Next::Load));
    }
}

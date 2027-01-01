//! Calls on behalf of a user: `ctx.app("billing").on_behalf_of(&user).post("/invoices")`.
//!
//! The token that the user sent is for this app, so it is never forwarded. The sign-in service exchanges it for one
//! that is for the other app, which checks it with its own `.sign_in(..)`. How to ask differs between services, and the
//! deploy crate says it: `oidc(..).audience(..).exchange(token_exchange("orders", "ORDERS_CLIENT_SECRET").app("billing", "billing-api"))`.
//!
//! Exchanged tokens are only kept in memory, and no error and no log line has one. See `docs/design/sign-in.md`.

use crate::ctx::Ctx;
use crate::error::{Error, ErrorKind, Result};
use crate::fetch::FetchResponse;
use crate::http::{Method, StatusCode};
use crate::sign_in::{claims_of, SignIn};
use crate::time::Timestamp;
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

/// The header with the token for the called app. `authorization` isn't free on every target. Only the calling app's
/// runtime sets it, and only a private app accepts it, as no other one knows which app is calling.
pub const USER_TOKEN_HEADER: &str = "rondine-user-token";
/// An exchanged token isn't used any more when it expires this soon.
pub const RENEW_BEFORE: Duration = Duration::from_secs(60);
/// How many exchanged tokens an instance keeps.
pub const MAX_KEPT: usize = 1000;

const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_ANSWER_BYTES: usize = 128 * 1024;

/// How to ask the sign-in service.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Way {
    /// OAuth 2.0 Token Exchange (RFC 8693).
    #[default]
    TokenExchange,
    /// The on-behalf-of flow of Microsoft Entra ID.
    EntraOnBehalfOf,
}

/// How this app gets tokens for the apps it calls on behalf of a user. Made in the deploy crate.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Exchange {
    pub way: Way,
    /// This app at the service.
    pub client_id: String,
    /// The name of the secret with its password there.
    pub client_secret: String,
    /// What to ask for, by the name of the called app.
    pub apps: BTreeMap<String, Target>,
    /// The same for MCP servers.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mcp: BTreeMap<String, Target>,
}

/// What the token for one app has to be for.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    /// For RFC 8693 the audience. For Entra ID the scope, such as `api://<client ID>/.default`.
    pub audience: String,
    /// More scopes, if the service needs them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,
}

impl Exchange {
    /// Lets this app call `name` on behalf of a user. `audience` is what that app's own `.sign_in(..)` has as its audience;
    /// for Entra ID, it is the scope to ask for.
    pub fn app(mut self, name: &str, audience: &str) -> Self {
        self.apps.entry(name.to_owned()).or_default().audience = audience.to_owned();
        self
    }
    /// Also asks for these scopes at `name`. Most services don't need that.
    pub fn scopes(mut self, name: &str, scopes: &[&str]) -> Self {
        self.apps.entry(name.to_owned()).or_default().scopes = scopes.iter().map(|s| (*s).to_owned()).collect();
        self
    }
    /// The same as [`Exchange::app`] for an MCP server of the crate `rondine-mcp`, by its name there. The server has to trust the
    /// same sign-in service.
    pub fn mcp(mut self, name: &str, audience: &str) -> Self {
        self.mcp.entry(name.to_owned()).or_default().audience = audience.to_owned();
        self
    }
    /// The same as [`Exchange::scopes`] for an MCP server.
    pub fn mcp_scopes(mut self, name: &str, scopes: &[&str]) -> Self {
        self.mcp.entry(name.to_owned()).or_default().scopes = scopes.iter().map(|s| (*s).to_owned()).collect();
        self
    }
    /// What is wrong with it.
    pub fn problems(&self) -> Vec<String> {
        let mut out = Vec::new();
        if self.client_id.trim().is_empty() {
            out.push("the exchange has no client ID".to_owned());
        }
        if let Err(e) = crate::names::validate_config_name("secret", &self.client_secret) {
            out.push(format!("the exchange needs the name of a secret: {e}"));
        }
        if self.apps.is_empty() && self.mcp.is_empty() {
            out.push("the exchange is for no app and no MCP server: add `.app(\"billing\", \"billing-api\")`".to_owned());
        }
        for (kind, name, t) in self.apps.iter().map(|(n, t)| ("app", n, t)).chain(self.mcp.iter().map(|(n, t)| ("MCP server", n, t))) {
            if t.audience.trim().is_empty() || t.audience.contains(char::is_whitespace) {
                out.push(format!("the exchange for the {kind} `{name}` has no valid audience"));
            }
            if t.scopes.iter().any(|s| s.is_empty() || s.contains(char::is_whitespace)) {
                out.push(format!("a scope for the {kind} `{name}` is empty or has spaces"));
            }
        }
        out
    }
}

/// Exchanged tokens, by the hash of what they were asked with.
#[derive(Default)]
pub(crate) struct Kept(HashMap<[u8; 32], (String, Timestamp)>);

impl Kept {
    fn get(&self, id: &[u8; 32], now: Timestamp) -> Option<String> {
        self.0.get(id).filter(|(_, until)| *until > now).map(|(t, _)| t.clone())
    }
    fn put(&mut self, id: [u8; 32], token: String, until: Timestamp, now: Timestamp) {
        if until <= now {
            return;
        }
        self.0.retain(|_, (_, until)| *until > now);
        if self.0.len() >= MAX_KEPT {
            if let Some(first) = self.0.iter().min_by_key(|(_, (_, until))| *until).map(|(id, _)| *id) {
                self.0.remove(&first);
            }
        }
        self.0.insert(id, (token, until));
    }
}

/// The user's token, the way and everything that is asked for. Lengths keep the parts apart.
fn id_of(token: &str, exchange: &Exchange, target: &Target) -> [u8; 32] {
    let asked = serde_json::to_string(&(exchange.way, &exchange.client_id, target)).unwrap_or_default();
    let mut all = Sha256::new();
    for part in [token, &asked] {
        all.update((part.len() as u64).to_be_bytes());
        all.update(part);
    }
    all.finalize().into()
}

/// For whom a token is.
#[derive(Clone, Copy)]
pub(crate) enum To<'a> {
    App(&'a str),
    Mcp(&'a str),
}

/// A token of this user for the MCP server `name`. With `again`, not one that was kept. Only for `rondine-mcp`.
#[doc(hidden)]
pub async fn token_for_mcp(ctx: &Ctx, user: &crate::User, name: &str, again: bool) -> Result<String> {
    user.token_for(ctx, To::Mcp(name), again).await
}

/// A token for another app or a server, for the user with `token`.
pub(crate) async fn token_for(sign_in: &SignIn, ctx: &Ctx, token: &str, to: To<'_>, again: bool) -> Result<String> {
    let (To::App(name) | To::Mcp(name)) = to;
    let config = crate::sign_in::config(ctx)?;
    let missing = || {
        let (what, method) = if matches!(to, To::App(_)) { ("app", "app") } else { ("MCP server", "mcp") };
        Error::internal(format!("the environment doesn't say how to call the {what} `{name}` on behalf of a user: add `.exchange(..)` with `.{method}(\"{name}\", ..)` to its `oidc(..)`"))
    };
    let exchange = config.exchange.as_ref().ok_or_else(missing)?;
    let targets = if matches!(to, To::App(_)) { &exchange.apps } else { &exchange.mcp };
    let target = targets.get(name).ok_or_else(missing)?;
    let now = ctx.now();
    if claims_of(token).and_then(|c| seconds(&c["exp"])).is_none_or(|exp| now >= exp) {
        return Err(Error::precondition_failed("the user's token has expired, so there is none for others; the user has to sign in again"));
    }
    let id = id_of(token, exchange, target);
    if let Some(kept) = sign_in.kept().get(&id, now).filter(|_| !again) {
        return Ok(kept);
    }
    let url = sign_in.token_endpoint().ok_or_else(|| Error::internal("the sign-in service has no `token_endpoint`, so it can't exchange tokens"))?;
    if !config.allows(&url) {
        return Err(Error::internal("the `token_endpoint` of the sign-in service does not start with https://"));
    }
    let secret = ctx.secret(&exchange.client_secret).await?;
    let scopes = target.scopes.join(" ");
    let mut form: Vec<(&str, &str)> = Vec::new();
    let mut request = ctx.fetch(Method::POST, url).header("accept", "application/json").header("content-type", "application/x-www-form-urlencoded").timeout(TIMEOUT).confidential();
    let entra_scope = format!("{} {scopes}", target.audience);
    match exchange.way {
        Way::TokenExchange => {
            const ACCESS_TOKEN: &str = "urn:ietf:params:oauth:token-type:access_token";
            form.extend([
                ("grant_type", "urn:ietf:params:oauth:grant-type:token-exchange"),
                ("subject_token", token),
                ("subject_token_type", ACCESS_TOKEN),
                ("requested_token_type", ACCESS_TOKEN),
                ("audience", &target.audience),
            ]);
            if !scopes.is_empty() {
                form.push(("scope", &scopes));
            }
            // RFC 6749, 2.3.1: both are encoded like in a form first
            let encoded = |s: &str| serde_urlencoded::to_string([("", s)]).map(|s| s[1..].to_owned()).unwrap_or_default();
            let both = format!("{}:{}", encoded(&exchange.client_id), encoded(secret.trim()));
            request = request.header("authorization", &format!("Basic {}", STANDARD.encode(both)));
        }
        Way::EntraOnBehalfOf => form.extend([
            ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
            ("requested_token_use", "on_behalf_of"),
            ("assertion", token),
            ("scope", entra_scope.trim()),
            ("client_id", &exchange.client_id),
            ("client_secret", secret.trim()),
        ]),
    }
    let body = serde_urlencoded::to_string(form).map_err(|_| Error::internal("the exchange can't be written as a form"))?;
    let res = request.body(body).await.map_err(|e| match e.kind() == ErrorKind::Unavailable {
        // its text may be about the request
        true => Error::unavailable("the sign-in service can't be reached to exchange a token"),
        false => Error::internal("the request to exchange a token failed"),
    })?;
    let (new, until) = exchanged(&res, token, &config.audience, exchange.way, target, ctx.now()).inspect_err(|e| {
        crate::warn!(ctx, "no token for a call on behalf of a user", to = name, error = e.message());
    })?;
    if let Some(until) = until {
        sign_in.kept().put(id, new.clone(), until - RENEW_BEFORE, ctx.now());
    }
    Ok(new)
}

/// A time in a token.
fn seconds(v: &Value) -> Option<Timestamp> {
    v.as_f64().map(|s| Timestamp::from_millis((s * 1000.0) as i64))
}

/// The token in the answer and when it expires, if that is known.
fn exchanged(res: &FetchResponse, sent: &str, own: &str, way: Way, target: &Target, now: Timestamp) -> Result<(String, Option<Timestamp>)> {
    let answer: Value = if res.body.len() > MAX_ANSWER_BYTES { Value::Null } else { serde_json::from_slice(&res.body).unwrap_or_default() };
    if res.status != StatusCode::OK {
        return Err(refused(way, res.status, answer["error"].as_str().unwrap_or_default()));
    }
    let wrong = |why: &str| Error::internal(format!("the sign-in service exchanged a token, but {why}"));
    let token = answer["access_token"].as_str().filter(|t| !t.is_empty()).ok_or_else(|| wrong("its answer has none"))?;
    if !answer["token_type"].as_str().is_some_and(|t| t.eq_ignore_ascii_case("bearer")) {
        return Err(wrong("the new one is not a bearer token"));
    }
    if token == sent {
        return Err(wrong("the new one is the same"));
    }
    let claims = claims_of(token);
    let is_for = |audience: &str| match claims.as_ref().map(|c| &c["aud"]) {
        Some(Value::String(a)) => a == audience,
        Some(Value::Array(all)) => all.iter().any(|a| a == audience),
        _ => false,
    };
    // Entra ID is asked for a scope, which isn't written like the audience
    if way == Way::TokenExchange && !is_for(&target.audience) {
        return Err(wrong(&format!("the new one is not for `{}`; check the client's settings there", target.audience)));
    }
    // the other app could use it here
    if own != target.audience && is_for(own) {
        return Err(wrong("the new one is for this app too; check the client's settings there"));
    }
    let lasts = answer["expires_in"].as_u64().map(|s| now + Duration::from_secs(s.min(24 * 3600)));
    let expires = claims.as_ref().and_then(|c| seconds(&c["exp"]));
    Ok((token.to_owned(), lasts.into_iter().chain(expires).min()))
}

/// Only the code: the text next to it can be about anything.
fn refused(way: Way, status: StatusCode, code: &str) -> Error {
    if status.is_server_error() || [StatusCode::TOO_MANY_REQUESTS, StatusCode::REQUEST_TIMEOUT].contains(&status) || ["temporarily_unavailable", "slow_down"].contains(&code) {
        return Error::unavailable(format!("the sign-in service can't exchange a token at the moment (HTTP {})", status.as_u16()));
    }
    let code = if !code.is_empty() && code.len() <= 40 && code.bytes().all(|b| b.is_ascii_lowercase() || b == b'_') { code } else { "no known code" };
    let what = format!("the sign-in service refuses to exchange a token (HTTP {}, {code})", status.as_u16());
    match code {
        "invalid_grant" | "invalid_token" | "interaction_required" | "login_required" | "consent_required" => Error::precondition_failed(format!("{what}; the user has to sign in again")),
        // RFC 8693 has this code for a token that is no longer valid, such as after signing out. Keycloak also uses it for a wrong setup
        "invalid_request" if way == Way::TokenExchange => {
            Error::precondition_failed(format!("{what}; the user has to sign in again, or this app's client there may not get tokens for that audience"))
        }
        _ => Error::internal(what),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kept_until_they_expire_and_not_too_many() {
        let at = |s: i64| Timestamp::from_millis(s * 1000);
        let id = |n: usize| -> [u8; 32] { Sha256::digest(n.to_be_bytes()).into() };
        let mut kept = Kept::default();
        kept.put(id(0), "a".into(), at(10), at(0));
        assert_eq!((kept.get(&id(0), at(9)).as_deref(), kept.get(&id(0), at(10)), kept.get(&id(1), at(0))), (Some("a"), None, None));
        kept.put(id(1), "b".into(), at(10), at(10));
        assert_eq!(kept.get(&id(1), at(0)), None, "already expired");
        for n in 0..MAX_KEPT + 5 {
            kept.put(id(n), "x".into(), at(100 + n as i64), at(20));
        }
        assert_eq!(kept.0.len(), MAX_KEPT);
        assert!(kept.get(&id(4), at(20)).is_none() && kept.get(&id(5), at(20)).is_some(), "the ones that expire first go");
    }

    #[test]
    fn what_makes_tokens_different() {
        let e = Exchange { client_id: "orders".into(), ..Default::default() }.app("a", "a-api").app("b", "b-api").app("c", "a-api").scopes("c", &["read"]);
        let ids = [id_of("t", &e, &e.apps["a"]), id_of("t", &e, &e.apps["b"]), id_of("t", &e, &e.apps["c"]), id_of("u", &e, &e.apps["a"])];
        assert!((0..4).all(|i| (0..i).all(|j| ids[i] != ids[j])));
    }

    #[test]
    fn codes_only_if_they_look_like_one() {
        assert!(refused(Way::TokenExchange, StatusCode::BAD_REQUEST, "invalid_client").message().contains("invalid_client"));
        assert!(!refused(Way::TokenExchange, StatusCode::BAD_REQUEST, "Token eyJhbGciOi").message().contains("eyJ"));
    }
}

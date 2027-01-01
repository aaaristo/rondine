//! Test users, for `rondine start` and tests: a small issuer inside this process.
//!
//! It is a part of this crate, which no cloud build contains. The core treats it like any other issuer, so the tokens go
//! through the same checks as real ones.

use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine as _;
use p256::ecdsa::signature::{Signer, Verifier};
use p256::ecdsa::{Signature, SigningKey};
use rondine::exchange::{Exchange, Target, Way};
use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::http::{HeaderMap, StatusCode};
use rondine::sign_in::Config;
use rondine::Timestamp;
use serde_json::{json, Map, Value};

/// Nothing listens there: [`answer`] does it instead of the network.
const ISSUER: &str = "http://localhost/_rondine/test-users";
/// Where `rondine start` hands out tokens.
pub(crate) const TOKEN_PATH: &str = "/_rondine/test-token";
const KEY_ID: &str = "test";
/// Seconds.
const LIFETIME: i64 = 3600;

/// The same for everyone, so that a token works in every local region and after a restart. It isn't secret, and only
/// apps that run locally accept it.
fn key() -> SigningKey {
    SigningKey::from_slice(&[7; 32]).expect("a valid key")
}

/// The secret with which every local app exchanges tokens, and its value.
pub(crate) const SECRET: (&str, &str) = ("TEST_USERS_EXCHANGE", "only for development");
/// Says which local app is calling, for calls on behalf of a user between two apps of `rondine start`.
pub(crate) const APP_HEADER: &str = "rondine-local-app";
/// How long that is valid, in seconds.
const CALL_LIFETIME: i64 = 60;

/// `calls` are the apps it may call on behalf of a user, with what they are named there, and `mcp` the MCP servers.
pub(crate) fn config(app: &str, calls: impl IntoIterator<Item = (String, String)>, mcp: &[&str]) -> Config {
    let apps = calls.into_iter().map(|(name, audience)| (name, Target { audience, scopes: Vec::new() })).collect::<std::collections::BTreeMap<_, _>>();
    let mcp: std::collections::BTreeMap<_, _> = mcp.iter().map(|n| ((*n).to_owned(), Target { audience: (*n).to_owned(), scopes: Vec::new() })).collect();
    let exchange = (!apps.is_empty() || !mcp.is_empty()).then(|| Exchange { way: Way::TokenExchange, client_id: app.to_owned(), client_secret: SECRET.0.to_owned(), apps, mcp });
    Config { issuer: ISSUER.to_owned(), audience: app.to_owned(), exchange, ..Default::default() }
}

/// A token for the user `id` with these claims too, which win over the usual ones.
pub(crate) fn token(app: &str, now: Timestamp, id: &str, claims: Map<String, Value>) -> String {
    let now = now.as_millis().div_euclid(1000);
    let mut all = Map::from_iter([
        ("iss".to_owned(), ISSUER.into()),
        ("aud".to_owned(), app.into()),
        ("sub".to_owned(), id.into()),
        ("iat".to_owned(), now.into()),
        ("exp".to_owned(), (now + LIFETIME).into()),
    ]);
    all.extend(claims);
    sign("JWT", all)
}

fn sign(kind: &str, claims: Map<String, Value>) -> String {
    let part = |v: Value| URL_SAFE_NO_PAD.encode(v.to_string());
    let signed = format!("{}.{}", part(json!({ "alg": "ES256", "typ": kind, "kid": KEY_ID })), part(claims.into()));
    let signature: Signature = key().sign(signed.as_bytes());
    format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
}

/// The claims of something that [`sign`] made.
fn verified(kind: &str, text: &str) -> Option<Map<String, Value>> {
    let object = |part: &str| -> Option<Map<String, Value>> { serde_json::from_slice(&URL_SAFE_NO_PAD.decode(part).ok()?).ok() };
    let (signed, signature) = text.rsplit_once('.')?;
    let (head, claims) = signed.split_once('.')?;
    let signature = Signature::from_slice(&URL_SAFE_NO_PAD.decode(signature).ok()?).ok()?;
    key().verifying_key().verify(signed.as_bytes(), &signature).ok()?;
    (object(head)?.get("typ")? == kind).then(|| object(claims)).flatten()
}

/// The value of [`APP_HEADER`] for a call of the local app `app`.
pub(crate) fn prove_app(app: &str, now: Timestamp) -> String {
    sign("rondine-app", Map::from_iter([("app".to_owned(), app.into()), ("iat".to_owned(), now.as_millis().div_euclid(1000).into())]))
}

/// Whether a local app made this value, a moment ago.
pub(crate) fn is_app(value: &str, now: Timestamp) -> bool {
    let made = verified("rondine-app", value).and_then(|c| c.get("iat")?.as_i64());
    made.is_some_and(|at| (now.as_millis().div_euclid(1000) - at).abs() <= CALL_LIFETIME)
}

/// RFC 8693, as strict as a real service: the app that asks has to be the one that the token is for.
fn exchange(req: &FetchRequest, now: Timestamp) -> Result<Value, (StatusCode, &'static str)> {
    let wrong = |code| (StatusCode::BAD_REQUEST, code);
    let form: std::collections::HashMap<String, String> = serde_urlencoded::from_bytes(&req.body).map_err(|_| wrong("invalid_request"))?;
    let field = |name: &str| form.get(name).map(String::as_str).unwrap_or_default();
    let client = || {
        let basic = req.headers.get("authorization")?.to_str().ok()?.strip_prefix("Basic ")?;
        let both = String::from_utf8(STANDARD.decode(basic).ok()?).ok()?;
        let decoded = |s: &str| serde_urlencoded::from_str::<Vec<(String, String)>>(&format!("x={s}")).ok().map(|mut v| v.remove(0).1);
        let (id, secret) = both.split_once(':')?;
        (decoded(secret)? == SECRET.1).then(|| decoded(id)).flatten()
    };
    let client = client().ok_or((StatusCode::UNAUTHORIZED, "invalid_client"))?;
    if field("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange" {
        return Err(wrong("unsupported_grant_type"));
    }
    let claims = verified("JWT", field("subject_token")).ok_or(wrong("invalid_request"))?;
    let expires = claims.get("exp").and_then(Value::as_i64).unwrap_or_default();
    let left = expires - now.as_millis().div_euclid(1000);
    if claims.get("aud").and_then(Value::as_str) != Some(&client) || left <= 0 {
        return Err(wrong("invalid_grant"));
    }
    let (audience, id) = (field("audience"), claims.get("sub").and_then(Value::as_str).unwrap_or_default());
    if audience.is_empty() || id.is_empty() {
        return Err(wrong("invalid_target"));
    }
    let mut same = claims.clone();
    same.insert("aud".to_owned(), audience.into());
    same.insert("azp".to_owned(), client.into());
    // a new one, as from a real service
    same.remove("iat");
    Ok(json!({ "access_token": token(audience, now, id, same), "issued_token_type": "urn:ietf:params:oauth:token-type:access_token", "token_type": "Bearer", "expires_in": left }))
}

/// What the issuer answers, if the address is one of its own.
pub(crate) fn answer(req: &FetchRequest, now: Timestamp) -> Option<FetchResponse> {
    let mut status = StatusCode::OK;
    let body = match req.url.strip_prefix(ISSUER)? {
        "/.well-known/openid-configuration" => json!({ "issuer": ISSUER, "jwks_uri": format!("{ISSUER}/keys"), "token_endpoint": format!("{ISSUER}/token") }),
        "/token" => exchange(req, now).unwrap_or_else(|(s, code)| {
            status = s;
            json!({ "error": code })
        }),
        "/keys" => {
            let point = key().verifying_key().to_sec1_point(false);
            let part = |b: Option<&_>| b.map(|b: &p256::FieldBytes| URL_SAFE_NO_PAD.encode(b));
            json!({ "keys": [{ "kty": "EC", "crv": "P-256", "use": "sig", "alg": "ES256", "kid": KEY_ID, "x": part(point.x()), "y": part(point.y()) }] })
        }
        _ => return None,
    };
    Some(FetchResponse { status, headers: HeaderMap::new(), body: body.to_string().into() })
}

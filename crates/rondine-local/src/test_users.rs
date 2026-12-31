//! Test users, for `rondine start` and tests: a small issuer inside this process.
//!
//! It is a part of this crate, which no cloud build contains. The core treats it like any other issuer, so the tokens go
//! through the same checks as real ones.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use p256::ecdsa::signature::Signer;
use p256::ecdsa::{Signature, SigningKey};
use rondine::fetch::FetchResponse;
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

pub(crate) fn config(app: &str) -> Config {
    Config { issuer: ISSUER.to_owned(), audience: app.to_owned() }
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
    let part = |v: Value| URL_SAFE_NO_PAD.encode(v.to_string());
    let signed = format!("{}.{}", part(json!({ "alg": "ES256", "typ": "JWT", "kid": KEY_ID })), part(all.into()));
    let signature: Signature = key().sign(signed.as_bytes());
    format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
}

/// What the issuer answers, if `url` is one of its own.
pub(crate) fn answer(url: &str) -> Option<FetchResponse> {
    let body = match url.strip_prefix(ISSUER)? {
        "/.well-known/openid-configuration" => json!({ "issuer": ISSUER, "jwks_uri": format!("{ISSUER}/keys") }),
        "/keys" => {
            let point = key().verifying_key().to_sec1_point(false);
            let part = |b: Option<&_>| b.map(|b: &p256::FieldBytes| URL_SAFE_NO_PAD.encode(b));
            json!({ "keys": [{ "kty": "EC", "crv": "P-256", "use": "sig", "alg": "ES256", "kid": KEY_ID, "x": part(point.x()), "y": part(point.y()) }] })
        }
        _ => return None,
    };
    Some(FetchResponse { status: StatusCode::OK, headers: HeaderMap::new(), body: body.to_string().into() })
}

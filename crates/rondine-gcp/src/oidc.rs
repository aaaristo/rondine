//! Verification of Google-signed OIDC tokens on internal deliveries (Pub/Sub push,
//! Eventarc, Cloud Scheduler, Cloud Tasks). The service URL is public, so without this
//! anyone could inject queue messages, ticks or changes.
//!
//! A token is accepted when it is an RS256 JWT signed by one of Google's published keys,
//! issued by `accounts.google.com`, not expired, for one of the expected audiences, and its
//! verified `email` is the event invoker service account.

use base64::Engine;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Clock skew tolerated on `exp` / `iat`.
const SKEW_SECS: i64 = 60;
/// How long Google's keys are cached (they rotate roughly daily and overlap).
const KEYS_TTL: Duration = Duration::from_secs(3600);

/// RSA public keys by key id: `(modulus, exponent)` big-endian bytes.
pub type Keys = HashMap<String, (Vec<u8>, Vec<u8>)>;

fn b64url(s: &str) -> Result<Vec<u8>, String> {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(s.trim_end_matches('=')).map_err(|_| "malformed base64".to_owned())
}

/// Parses a JWKS document (`{"keys": [{"kid", "n", "e", "kty": "RSA"}, ...]}`).
pub fn parse_jwks(v: &Value) -> Keys {
    let mut keys = Keys::new();
    for k in v["keys"].as_array().into_iter().flatten() {
        if k["kty"] != "RSA" {
            continue;
        }
        if let (Some(kid), Some(n), Some(e)) = (k["kid"].as_str(), k["n"].as_str(), k["e"].as_str()) {
            if let (Ok(n), Ok(e)) = (b64url(n), b64url(e)) {
                keys.insert(kid.to_owned(), (n, e));
            }
        }
    }
    keys
}

/// What a valid token says.
#[derive(Debug, Clone)]
pub struct Claims {
    pub email: String,
    pub audience: String,
}

/// Checks a token against known keys. `now` is in Unix seconds.
pub fn verify(token: &str, keys: &Keys, audiences: &[String], invoker: &str, now: i64) -> Result<Claims, String> {
    let mut parts = token.split('.');
    let (Some(h), Some(p), Some(s), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
        return Err("not a JWT".into());
    };
    let header: Value = serde_json::from_slice(&b64url(h)?).map_err(|_| "malformed JWT header")?;
    if header["alg"] != "RS256" {
        return Err(format!("unexpected algorithm {}", header["alg"]));
    }
    let kid = header["kid"].as_str().ok_or("JWT has no key id")?;
    let (n, e) = keys.get(kid).ok_or_else(|| format!("unknown signing key {kid}"))?;
    let sig = b64url(s)?;
    ring::signature::RsaPublicKeyComponents { n, e }
        .verify(&ring::signature::RSA_PKCS1_2048_8192_SHA256, format!("{h}.{p}").as_bytes(), &sig)
        .map_err(|_| "bad signature")?;
    let c: Value = serde_json::from_slice(&b64url(p)?).map_err(|_| "malformed JWT claims")?;
    let iss = c["iss"].as_str().unwrap_or_default();
    if iss != "https://accounts.google.com" && iss != "accounts.google.com" {
        return Err(format!("unexpected issuer `{iss}`"));
    }
    let exp = c["exp"].as_i64().ok_or("token has no expiry")?;
    if exp + SKEW_SECS < now {
        return Err("token expired".into());
    }
    if c["iat"].as_i64().is_some_and(|iat| iat > now + SKEW_SECS) {
        return Err("token issued in the future".into());
    }
    let aud = match &c["aud"] {
        Value::String(a) => vec![a.clone()],
        Value::Array(a) => a.iter().filter_map(|x| x.as_str().map(str::to_owned)).collect(),
        _ => vec![],
    };
    let audience = aud.into_iter().find(|a| audiences.iter().any(|x| x.trim_end_matches('/') == a.trim_end_matches('/')));
    let audience = audience.ok_or("token is for another audience")?;
    let email = c["email"].as_str().unwrap_or_default();
    if c["email_verified"] != true || !email.eq_ignore_ascii_case(invoker) {
        return Err(format!("token is for `{email}`, not the event invoker"));
    }
    Ok(Claims { email: email.to_owned(), audience })
}

/// Fetches and caches Google's keys and verifies `Authorization: Bearer` headers.
pub struct OidcVerifier {
    http: reqwest::Client,
    certs_url: String,
    audiences: Vec<String>,
    invoker: Option<String>,
    keys: Mutex<Option<(Keys, Instant)>>,
}

impl OidcVerifier {
    pub fn new(certs_url: &str, audiences: Vec<String>, invoker: Option<String>) -> Self {
        OidcVerifier { http: crate::rest::http_client(), certs_url: certs_url.to_owned(), audiences, invoker, keys: Mutex::new(None) }
    }

    async fn keys(&self, refresh: bool) -> Result<Keys, String> {
        if !refresh {
            if let Some((k, at)) = self.keys.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
                if at.elapsed() < KEYS_TTL {
                    return Ok(k.clone());
                }
            }
        }
        let res = self.http.get(&self.certs_url).send().await.map_err(|e| format!("cannot fetch Google's keys: {e}"))?;
        let bytes = res.bytes().await.map_err(|e| format!("cannot fetch Google's keys: {e}"))?;
        let v: Value = serde_json::from_slice(&bytes).map_err(|e| format!("Google's keys are not JSON: {e}"))?;
        let keys = parse_jwks(&v);
        *self.keys.lock().unwrap_or_else(|p| p.into_inner()) = Some((keys.clone(), Instant::now()));
        Ok(keys)
    }

    /// The configured audiences and the address the request was sent to. Cloud Run gives a
    /// service two hosts, and Eventarc puts the one we do not configure, with the path, in its
    /// tokens. A caller cannot make up a matching `Host` for a stolen token: Cloud Run routes by
    /// it, so it always names this service.
    fn accepted(&self, host: Option<&str>, path: &str) -> Vec<String> {
        let own = host.map(|h| [format!("https://{h}"), format!("https://{h}{path}")]);
        self.audiences.iter().cloned().chain(own.into_iter().flatten()).collect()
    }

    /// Verifies the `Authorization` header value of a request to `path` on `host`.
    pub async fn check(&self, authorization: Option<&str>, host: Option<&str>, path: &str) -> Result<Claims, String> {
        let invoker = self.invoker.as_deref().ok_or("no event invoker is configured (RONDINE_EVENTS_INVOKER)")?;
        if self.audiences.is_empty() {
            return Err("no event audience is configured (RONDINE_EVENTS_AUDIENCE or RONDINE_SERVICE_URL)".into());
        }
        let token = authorization.and_then(|h| h.strip_prefix("Bearer ")).ok_or("missing bearer token")?.trim();
        let audiences = self.accepted(host, path);
        let now = crate::docs::now().as_millis() / 1000;
        let keys = self.keys(false).await?;
        match verify(token, &keys, &audiences, invoker, now) {
            // keys rotate: refetch once when the key id is new
            Err(e) if e.starts_with("unknown signing key") => verify(token, &self.keys(true).await?, &audiences, invoker, now),
            other => other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_service_answers_to_both_of_its_addresses() {
        let v = OidcVerifier::new("http://certs", vec!["https://app-123.europe-west6.run.app".into()], None);
        let path = "/_rondine/events/change";
        assert_eq!(v.accepted(None, path), ["https://app-123.europe-west6.run.app"]);
        // the audience of a real Eventarc delivery
        assert!(v.accepted(Some("app-a1b2c3d4e5-oa.a.run.app"), path).contains(&format!("https://app-a1b2c3d4e5-oa.a.run.app{path}")));
        assert!(!v.accepted(Some("app-a1b2c3d4e5-oa.a.run.app"), path).contains(&format!("https://other.a.run.app{path}")));
    }
}

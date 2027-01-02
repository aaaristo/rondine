//! Proves that a request comes from the app itself or from the `rondine` command, which both can read the app's key. It is in a
//! Secret of the app's namespace. The dispatcher has another key, which follows from it and is only good for waking the app, and so
//! has every app that may call this one.

use hmac::{Hmac, Mac};
use rondine::http::{Method, RawRequest};
use rondine::Timestamp;
use sha2::{Digest, Sha256};

/// The header with the signature: until when it is valid in milliseconds, a dot, and the HMAC.
pub const HEADER: &str = "x-rondine-signature";
/// The header with the name of the app that calls another one: that of its namespace.
pub const CALLER: &str = "x-rondine-caller";
/// How long a signature is valid.
const VALID_MS: i64 = 120_000;

/// What a request asks for; a signature for one thing is none for another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Purpose {
    /// A piece of a fan-out.
    Piece,
    /// See [`rondine::operate`].
    Operate,
    /// The end of a deploy.
    Settle,
    /// The dispatcher starts a piece of work. With [`waking`]'s key, like the next one.
    Work,
    /// The app tells the dispatcher that it has left some.
    Tell,
    /// Another app calls this one. With the key from [`calling`].
    Call,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A key that follows from `key`, and from which nobody gets back to it.
fn derived(key: &[u8], what: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes keys of any length");
    mac.update(what.as_bytes());
    if key.is_empty() { String::new() } else { hex(&mac.finalize().into_bytes()) }
}

/// The key that the dispatcher shares with the app that has `key`.
pub fn waking(key: &[u8]) -> String {
    derived(key, "dispatcher")
}

/// The key with which `caller` calls the app that has `key`. `rondine up` gives it to the caller, and the called app makes it itself.
pub fn calling(key: &[u8], caller: &str) -> String {
    derived(key, &format!("caller {caller}"))
}

/// What the signature of a call is for: a call to one address is none to another.
fn call(method: &Method, path: &str, body: &[u8]) -> Vec<u8> {
    [format!("{method} {path}\n").as_bytes(), body].concat()
}

/// The value of [`HEADER`] for a call. `path` is with the query string.
pub fn sign_call(key: &[u8], method: &Method, path: &str, body: &[u8], now: Timestamp) -> String {
    sign(key, Purpose::Call, &call(method, path, body), now)
}

/// Whether the request comes from an app that may call the one with `key`.
pub fn is_call(key: &[u8], req: &RawRequest, now: Timestamp) -> bool {
    let Some(caller) = req.header_str(CALLER).filter(|_| !key.is_empty()) else { return false };
    let path = req.query.as_ref().map_or_else(|| req.path.clone(), |q| format!("{}?{q}", req.path));
    valid(calling(key, caller).as_bytes(), Purpose::Call, req.header_str(HEADER), &call(&req.method, &path, &req.body), now)
}

fn mac(key: &[u8], purpose: Purpose, until: i64, body: &[u8]) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes keys of any length");
    mac.update(format!("{purpose:?}\n{until}\n").as_bytes());
    mac.update(&Sha256::digest(body));
    mac
}

/// The value of [`HEADER`] for a request with this body.
pub fn sign(key: &[u8], purpose: Purpose, body: &[u8], now: Timestamp) -> String {
    let until = now.as_millis() + VALID_MS;
    format!("{until}.{}", hex(&mac(key, purpose, until, body).finalize().into_bytes()))
}

/// Whether the request has a signature for `purpose`.
pub fn allows(key: &[u8], purpose: Purpose, req: &RawRequest, now: Timestamp) -> bool {
    valid(key, purpose, req.header_str(HEADER), &req.body, now)
}

fn valid(key: &[u8], purpose: Purpose, signature: Option<&str>, body: &[u8], now: Timestamp) -> bool {
    let parsed = || {
        let (until, code) = signature?.split_once('.')?;
        if code.len() != 64 || !code.is_ascii() {
            return None;
        }
        let code: Option<Vec<u8>> = (0..32).map(|i| u8::from_str_radix(&code[2 * i..2 * i + 2], 16).ok()).collect();
        Some((until.parse::<i64>().ok()?, code?))
    };
    let Some((until, code)) = parsed() else { return false };
    let left = until.saturating_sub(now.as_millis());
    // clocks can differ a little
    !key.is_empty() && left > 0 && left <= 2 * VALID_MS && mac(key, purpose, until, body).verify_slice(&code).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_signature_is_for_one_body_one_purpose_and_a_short_time() {
        let now = Timestamp::from_millis(1_800_000_000_000);
        let req = |signature: &str, body: &'static str| {
            let mut r = RawRequest::new(Method::POST, "/_rondine/piece").header(HEADER, signature);
            r.body = body.into();
            r
        };
        let ok = sign(b"key", Purpose::Piece, b"a", now);
        assert!(allows(b"key", Purpose::Piece, &req(&ok, "a"), now));
        assert!(!allows(b"key", Purpose::Piece, &req(&ok, "b"), now));
        assert!(!allows(b"other", Purpose::Piece, &req(&ok, "a"), now));
        assert!(!allows(b"key", Purpose::Settle, &req(&ok, "a"), now));
        assert!(!allows(b"key", Purpose::Piece, &req(&ok, "a"), now + Duration::from_secs(121)));
        let (_, code) = ok.split_once('.').unwrap();
        for wrong in [String::new(), ".".into(), code.into(), format!("{}.{code}", i64::MAX), format!("{}.{}", now.as_millis() + 1000, "é".repeat(32))] {
            assert!(!allows(b"key", Purpose::Piece, &req(&wrong, "a"), now), "{wrong}");
        }
        // what the dispatcher has is no key of the app
        let waking = waking(b"key");
        assert!(!allows(b"key", Purpose::Piece, &req(&sign(waking.as_bytes(), Purpose::Piece, b"a", now), "a"), now));
        assert!(super::waking(b"").is_empty() && super::waking(b"other") != waking);
        // an app without a key trusts nobody
        assert!(!is_call(b"", &RawRequest::get("/").header(CALLER, "a").header(HEADER, &sign_call(super::calling(b"", "a").as_bytes(), &Method::GET, "/", b"", now)), now));
        assert!(!allows(b"", Purpose::Piece, &req(&sign(b"", Purpose::Piece, b"a", now), "a"), now));
    }

    #[test]
    fn a_call_is_from_one_app_to_one_address() {
        let now = Timestamp::from_millis(1_800_000_000_000);
        let signature = sign_call(calling(b"key", "shop").as_bytes(), &Method::GET, "/bills?of=me", b"", now);
        let req = |caller: &str, uri: &str| RawRequest::get(uri).header(CALLER, caller).header(HEADER, &signature);
        assert!(is_call(b"key", &req("shop", "/bills?of=me"), now));
        for (caller, uri) in [("shop", "/bills?of=you"), ("shop", "/bills"), ("other", "/bills?of=me")] {
            assert!(!is_call(b"key", &req(caller, uri), now), "{caller} {uri}");
        }
        assert!(!is_call(b"another app", &req("shop", "/bills?of=me"), now));
        assert!(!is_call(b"key", &RawRequest::get("/bills?of=me").header(HEADER, &signature), now));
        let mut post = req("shop", "/bills?of=me");
        post.method = Method::POST;
        assert!(!is_call(b"key", &post, now));
        // whoever may call can't wake the app or operate it
        let key = calling(b"key", "shop");
        assert!(key != waking(b"key") && !allows(b"key", Purpose::Operate, &RawRequest::get("/").header(HEADER, &sign(key.as_bytes(), Purpose::Operate, b"", now)), now));
    }
}

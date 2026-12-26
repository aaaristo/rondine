//! Internal event deliveries are only accepted with a valid Google-style OIDC token.
//! Runs without Docker or network: the JWKS is served by a local test server.

mod common;

use base64::Engine;
use rondine::http::{RawRequest, StatusCode};
use rondine::prelude::*;
use rondine_gcp::oidc::{parse_jwks, verify};
use rondine_gcp::rest::NoAuth;
use rondine_gcp::secrets::StaticSecrets;
use rondine_gcp::sign::{KeySigner, Signer};
use rondine_gcp::{Bindings, EventAuth, GcpPlatform, Service, Services};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const INVOKER: &str = "events@acme.iam.gserviceaccount.com";
const AUDIENCE: &str = "https://orders-123.us-central1.run.app";

fn b64(b: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b)
}

async fn token(claims: Value, kid: &str) -> String {
    let k = common::test_key();
    let signer = KeySigner::from_pkcs8_der("signer@x", &k.der).unwrap();
    let input = format!("{}.{}", b64(json!({"alg": "RS256", "kid": kid, "typ": "JWT"}).to_string().as_bytes()), b64(claims.to_string().as_bytes()));
    let sig = signer.sign(input.as_bytes()).await.unwrap();
    format!("{input}.{}", b64(&sig))
}

fn jwks() -> Value {
    let k = common::test_key();
    json!({ "keys": [{ "kty": "RSA", "alg": "RS256", "use": "sig", "kid": "k1", "n": b64(&k.n), "e": b64(&k.e) }] })
}

fn claims(now: i64) -> Value {
    json!({
        "iss": "https://accounts.google.com",
        "aud": AUDIENCE,
        "email": INVOKER,
        "email_verified": true,
        "iat": now,
        "exp": now + 3600,
        "sub": "1234",
    })
}

fn now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64
}

#[tokio::test]
async fn tokens_are_checked() {
    let keys = parse_jwks(&jwks());
    let aud = vec![AUDIENCE.to_owned()];
    let t = now();
    let ok = token(claims(t), "k1").await;
    assert_eq!(verify(&ok, &keys, &aud, INVOKER, t).unwrap().email, INVOKER);
    assert!(verify(&ok, &keys, &[format!("{AUDIENCE}/")], INVOKER, t).is_ok(), "trailing slash is the same audience");

    let cases: Vec<(&str, Value, &str)> = vec![
        ("audience", json!({"aud": "https://evil.example"}), "audience"),
        ("email", json!({"email": "someone@else.iam.gserviceaccount.com"}), "not the event invoker"),
        ("unverified", json!({"email_verified": false}), "not the event invoker"),
        ("expired", json!({"exp": t - 3600}), "expired"),
        ("issuer", json!({"iss": "https://evil.example"}), "issuer"),
        ("future", json!({"iat": t + 3600}), "future"),
    ];
    for (name, patch, expect) in cases {
        let mut c = claims(t);
        for (k, v) in patch.as_object().unwrap() {
            c[k] = v.clone();
        }
        let err = verify(&token(c, "k1").await, &keys, &aud, INVOKER, t).unwrap_err();
        assert!(err.contains(expect), "{name}: {err}");
    }
    assert!(verify(&token(claims(t), "k2").await, &keys, &aud, INVOKER, t).unwrap_err().contains("unknown signing key"));
    let mut tampered = ok.clone();
    tampered.insert(ok.find('.').unwrap() + 2, 'x');
    assert!(verify(&tampered, &keys, &aud, INVOKER, t).is_err());
    assert!(verify("a.b", &keys, &aud, INVOKER, t).is_err());
}

/// A V4 signed URL carries an RSA-SHA256 signature over the documented string to sign,
/// verifiable with the service account's public key.
#[tokio::test]
async fn signed_urls_verify() {
    use rondine_gcp::sign::{signed_url, v4_request};
    let k = common::test_key();
    let signer = KeySigner::from_pkcs8_der("sa@acme.iam.gserviceaccount.com", &k.der).unwrap();
    let t = rondine::Timestamp::parse_rfc3339("2026-12-25T10:00:00Z").unwrap();
    let ttl = std::time::Duration::from_secs(600);
    let url = signed_url(&signer, "https://storage.googleapis.com", "PUT", "bkt", "up/a b.bin", t, ttl).await.unwrap();
    let (unsigned, sig_hex) = url.rsplit_once("&X-Goog-Signature=").unwrap();
    let req = v4_request("https://storage.googleapis.com", "PUT", "bkt", "up/a b.bin", "sa@acme.iam.gserviceaccount.com", t, ttl);
    assert_eq!(unsigned, req.url_without_signature);
    let sig: Vec<u8> = (0..sig_hex.len()).step_by(2).map(|i| u8::from_str_radix(&sig_hex[i..i + 2], 16).unwrap()).collect();
    ring::signature::RsaPublicKeyComponents { n: &k.n, e: &k.e }
        .verify(&ring::signature::RSA_PKCS1_2048_8192_SHA256, req.string_to_sign.as_bytes(), &sig)
        .expect("signature verifies");
    assert!(url.contains("X-Goog-Expires=600") && url.contains("X-Goog-SignedHeaders=host"));
}

static TICKS: AtomicUsize = AtomicUsize::new(0);

#[rondine::schedule(cron = "0 0 * * *", run = every_region)]
async fn nightly(_ctx: Ctx, _tick: Tick) -> Result<()> {
    TICKS.fetch_add(1, Ordering::SeqCst);
    Ok(())
}

/// A one-route HTTP server that serves the JWKS.
async fn jwks_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let body = jwks().to_string();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else { return };
            let body = body.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let _ = s.read(&mut buf).await;
                let res = format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = s.write_all(res.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}/certs")
}

#[tokio::test]
async fn the_service_rejects_unauthenticated_events() {
    let mut b = Bindings { region: "gcp-us".into(), target: "gcp-us".into(), project: "acme".into(), ..Default::default() };
    b.endpoints.google_certs = jwks_server().await;
    b.events_invoker = Some(INVOKER.into());
    b.events_audience = vec![AUDIENCE.into()];
    let k = common::test_key();
    let services = Services {
        auth: Arc::new(NoAuth),
        signer: Arc::new(KeySigner::from_pkcs8_der("sa@acme.iam.gserviceaccount.com", &k.der).unwrap()),
        secrets: Arc::new(StaticSecrets::default()),
    };
    let platform = Arc::new(GcpPlatform::new(b, services));
    let app = Arc::new(App::new("ticks").schedule(nightly));
    let svc = Service::new(app, platform.clone(), Service::oidc_from_bindings(&platform));

    let tick = || RawRequest::post("/_rondine/events/tick/nightly");
    assert_eq!(svc.handle(tick()).await.status, StatusCode::UNAUTHORIZED);
    let other = token(json!({"iss": "https://accounts.google.com", "aud": AUDIENCE, "email": "x@y.z", "email_verified": true, "exp": now() + 60}), "k1").await;
    assert_eq!(svc.handle(tick().header("authorization", &format!("Bearer {other}"))).await.status, StatusCode::UNAUTHORIZED);
    assert_eq!(TICKS.load(Ordering::SeqCst), 0);

    let good = token(claims(now()), "k1").await;
    let res = svc.handle(tick().header("authorization", &format!("Bearer {good}"))).await;
    assert_eq!(res.status, StatusCode::NO_CONTENT);
    assert_eq!(TICKS.load(Ordering::SeqCst), 1);
    let res = svc.handle(RawRequest::post("/_rondine/events/tick/missing").header("authorization", &format!("Bearer {good}"))).await;
    assert_eq!(res.status, StatusCode::NOT_FOUND);
    // reserved paths never reach the app, and events must be POSTed
    assert_eq!(svc.handle(RawRequest::get("/_rondine/events/tick/nightly")).await.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(svc.handle(RawRequest::get("/_rondine/other")).await.status, StatusCode::NOT_FOUND);

    // InsecureNone skips the check (local experiments only)
    let open = Service::new(Arc::new(App::new("ticks").schedule(nightly)), platform, EventAuth::InsecureNone);
    assert_eq!(open.handle(tick()).await.status, StatusCode::NO_CONTENT);
}

//! Test-only helpers: a throwaway RSA key generated at run time (never stored), and stand-ins for Google's
//! metadata server and for Cloud Run's front end.

#![allow(dead_code)]

use base64::Engine;
use http_body_util::{BodyExt, Full};
use rondine::http::RawRequest;
use rondine_gcp::sign::{KeySigner, Signer};
use rondine_gcp::Service;
use rsa::pkcs8::EncodePrivateKey;
use rsa::traits::PublicKeyParts;
use serde_json::{json, Value};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};

pub struct TestKey {
    /// PKCS#8 DER private key.
    pub der: Vec<u8>,
    pub n: Vec<u8>,
    pub e: Vec<u8>,
}

pub fn test_key() -> &'static TestKey {
    static KEY: OnceLock<TestKey> = OnceLock::new();
    KEY.get_or_init(|| {
        let key = rsa::RsaPrivateKey::new(&mut rand::thread_rng(), 2048).expect("RSA key generation");
        TestKey {
            der: key.to_pkcs8_der().expect("PKCS#8").as_bytes().to_vec(),
            n: key.n().to_bytes_be(),
            e: key.e().to_bytes_be(),
        }
    })
}

type Request = hyper::Request<hyper::body::Incoming>;
type Response = hyper::Response<Full<bytes::Bytes>>;

/// Serves HTTP until the test ends; returns `127.0.0.1:<port>`.
pub async fn serve<F: Future<Output = Response> + Send>(answer: impl Fn(Request) -> F + Clone + Send + Sync + 'static) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let answer = answer.clone();
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req| {
                    let answer = answer.clone();
                    async move { Ok::<_, std::convert::Infallible>(answer(req).await) }
                });
                let _ = hyper::server::conn::http1::Builder::new().serve_connection(hyper_util::rt::TokioIo::new(stream), service).await;
            });
        }
    });
    address
}

pub const RUNTIME: &str = "run@acme.iam.gserviceaccount.com";

fn b64(b: &[u8]) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b)
}

/// A token as Google makes it, for a service account.
pub async fn identity(email: &str, audience: &str) -> String {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let claims = json!({ "iss": "https://accounts.google.com", "aud": audience, "email": email, "email_verified": true, "iat": now, "exp": now + 3600 });
    let input = format!("{}.{}", b64(json!({ "alg": "RS256", "kid": "k1" }).to_string().as_bytes()), b64(claims.to_string().as_bytes()));
    let sig = KeySigner::from_pkcs8_der("signer@x", &test_key().der).unwrap().sign(input.as_bytes()).await.unwrap();
    format!("{input}.{}", b64(&sig))
}

/// The metadata server of [`RUNTIME`], which also has Google's keys at `/certs`.
pub async fn metadata_server() -> String {
    serve(|req: Request| async move {
        let body = match req.uri().query().and_then(|q| q.strip_prefix("audience=")) {
            Some(audience) => identity(RUNTIME, &rondine::app::percent_decode(audience).unwrap()).await,
            None => {
                let k = test_key();
                let keys: Value = json!({ "keys": [{ "kty": "RSA", "kid": "k1", "n": b64(&k.n), "e": b64(&k.e) }] });
                keys.to_string()
            }
        };
        Response::new(Full::new(body.into()))
    })
    .await
}

/// Cloud Run in front of a service, with at most `limit` requests at once.
pub struct Front {
    pub service: OnceLock<Service>,
    limit: usize,
    running: AtomicUsize,
    pub most: AtomicUsize,
    pub refused: AtomicUsize,
}

impl Front {
    /// Returns the address of the service too.
    pub async fn start(limit: usize) -> (Arc<Front>, String) {
        let front = Arc::new(Front { service: OnceLock::new(), limit, running: Default::default(), most: Default::default(), refused: Default::default() });
        let f = front.clone();
        let address = serve(move |req| {
            let f = f.clone();
            async move { f.answer(req).await }
        })
        .await;
        (front, format!("http://{address}"))
    }

    async fn answer(&self, req: Request) -> Response {
        let reply = |status: u16, body: Vec<u8>| hyper::Response::builder().status(status).body(Full::new(body.into())).unwrap();
        let running = self.running.fetch_add(1, SeqCst) + 1;
        if running > self.limit {
            self.running.fetch_sub(1, SeqCst);
            self.refused.fetch_add(1, SeqCst);
            return reply(429, b"Rate exceeded.".to_vec());
        }
        self.most.fetch_max(running, SeqCst);
        let (parts, body) = req.into_parts();
        let mut raw = RawRequest::new(parts.method, &parts.uri.to_string());
        raw.headers = parts.headers;
        // Cloud Run takes the signature out of the token it checked
        if let Some(v) = raw.headers.get_mut("x-serverless-authorization") {
            let token = v.to_str().unwrap().rsplit_once('.').unwrap().0.to_owned();
            *v = format!("{token}.SIGNATURE_REMOVED_BY_GOOGLE").parse().unwrap();
        }
        raw.body = body.collect().await.unwrap().to_bytes();
        let res = self.service.get().expect("the service").handle(raw).await;
        self.running.fetch_sub(1, SeqCst);
        reply(res.status.as_u16(), res.body.collect().await.unwrap().to_vec())
    }
}

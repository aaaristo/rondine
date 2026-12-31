//! User sign-in: which tokens an app accepts, on every adapter alike.
//!
//! [`sign_in`] puts an issuer of its own in front of the adapter, so that it can change keys, fail and move time.
//! [`check_tokens`] sends tokens through the adapter's HTTP entrance, with keys from the issuer that [`outside`] is.

use super::{e2s, ensure, Harness, HttpTrace, Outcome, R};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use p256::ecdsa::signature::Signer;
use p256::ecdsa::{Signature, SigningKey};
use rondine::blob::BlobStore;
use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::prelude::*;
use rondine::queue::QueueStore;
use rondine::sign_in::{Config, FAILED_PAUSE, KEYS_FRESH, KEYS_KEPT, SIGN_IN_VAR, UNKNOWN_KEY_PAUSE};
use rondine::store::DocStore;
use rondine::{BoxFuture, Platform};
use serde_json::{json, Map, Value};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

const ISSUER: &str = "https://issuer.example.com";
const AUDIENCE: &str = "rn-conformance";
/// 2100-01-01, in seconds.
const FAR: i64 = 4_102_444_800;

// Signed once with `openssl`, for `rsa-user` of the issuer above until 2100. The private keys are gone.
const RSA_MODULUS: &str = "laBuCoKCHyjq84fWEzXSEbt2_JtcIAU8kbUax4P6_T3svq_RHUYJtp08KOHHfWhwT412Oo23MEqSlsaAAHdbXnPhKFcN5gihjy579_0JuPoNFOypvivIq6Vpb4ZCX8Q945g4khlFb3gexyy9eFsoTYP_ef8cGPWfkMVbtFEeJvoedn44gb1lLKBhEb-HxhfjvZcyJ7aaKgvkJCw6hCcdkRjjNoy5fbSqV-GFDyoxpkgRyDbe-oN2ANhCvv818CclSoxuWy4SytX214cB7E8Lv-rXpg9DBEn58WMx6qk88N43DAlt_EP3sTqar8bd0Alpia3_uegR7FqIgfWNQBaGJQ";
const RSA_TOKEN: &str = "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCIsImtpZCI6InJzYSJ9.eyJpc3MiOiJodHRwczovL2lzc3Vlci5leGFtcGxlLmNvbSIsImF1ZCI6InJuLWNvbmZvcm1hbmNlIiwic3ViIjoicnNhLXVzZXIiLCJleHAiOjQxMDI0NDQ4MDB9.g9QmpRY3QNxN5DbdvQainEabtQOLtoGWC4FL3pfhBWPL1uyyDSyBCoMbg0BtlzULsSJim3p2BXu2wMChu5iXmjWP0_KM4G6bRnZGsDljo847WGJWWiqd0keTlyPlkz17nSJ_1NCWGL8TTbmkV6pA5xpPZQ9SMGPNG9v9l-JNSN74bbO_3Yth3U_DY_etwwa_unVZMDEYxBq4wcuCWyB_LeQA2IukvQ2WbwyCvcbhRo4YwnnWEQefemBYyi39CB6tEK3mOhS2gkZ4lY6TMVhNmCJ-SdEOzpRK_0wPvYNWfo4dvCRGi7EsSEvXfv64h96VgnHPPDLjEaD3zzC2DRBzxg";
/// The same with another RSA key.
const RSA_FORGED: &str = "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCIsImtpZCI6InJzYSJ9.eyJpc3MiOiJodHRwczovL2lzc3Vlci5leGFtcGxlLmNvbSIsImF1ZCI6InJuLWNvbmZvcm1hbmNlIiwic3ViIjoicnNhLXVzZXIiLCJleHAiOjQxMDI0NDQ4MDB9.aFDvXS1634AIn6ddqv5P2dQXPSWMYK_QmQrTSPdBqZaDfMjYUP31tPGxoNlF6Iq638gWd6DNNDYARFCsg6Uj7EBNHedt2lUg5-JbfjkD1IMox0_PJNtYXJ2GoUNGN_peXqYl0rEUuTVQ3T_KYXKzBZuI7zdGJ17lVVW6awWyufwhroJaVNzjmd9z_b-Gw9IZ4CO-ZpSIlhoP5Z5opawUJDeNvG3HFbzdVQcOpn3UCoLbiCHHkFHblob4NxYNibuW1e5v4gpFAqDVDsM-tiaIlLy0AwlieCLhKyL80lfPNNTT6Mtv1prTKiZvGH4svPDSzLzkCvmyzJkYM7XY_LgvgQ";
/// The same with `HS256`, and the public key's PEM file as the secret.
const HMAC_FORGED: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCIsImtpZCI6InJzYSJ9.eyJpc3MiOiJodHRwczovL2lzc3Vlci5leGFtcGxlLmNvbSIsImF1ZCI6InJuLWNvbmZvcm1hbmNlIiwic3ViIjoicnNhLXVzZXIiLCJleHAiOjQxMDI0NDQ4MDB9.70xew3ApMahJBpMzHEVeqA8cCYZN8RrbnYCLGjh3f0s";

// ------------------------------------------------------------------- the app

#[endpoint(GET "/rn/user")]
pub(super) async fn rn_user(user: User) -> Json<Value> {
    Json(json!({ "id": user.id(), "email": user.claim::<String>("email") }))
}

#[endpoint(GET "/rn/visitor")]
pub(super) async fn rn_visitor(user: Option<User>) -> Json<Value> {
    Json(json!({ "id": user.as_ref().map(User::id) }))
}

/// Who signs users in.
#[endpoint(GET "/rn/issuer")]
pub(super) async fn rn_issuer(ctx: Ctx) -> Json<Value> {
    Json(ctx.var(SIGN_IN_VAR).and_then(|v| serde_json::from_str(&v).ok()).unwrap_or_default())
}

// ---------------------------------------------------------------- the issuer

/// A key pair for `ES256`, made from its number. They are only for tests.
fn key(n: u8) -> SigningKey {
    SigningKey::from_slice(&[n; 32]).expect("a valid key")
}

fn encode(v: &Value) -> String {
    URL_SAFE_NO_PAD.encode(v.to_string())
}

fn sign(head: Value, claims: &Value, with: u8) -> String {
    let signed = format!("{}.{}", encode(&head), encode(claims));
    let signature: Signature = key(with).sign(signed.as_bytes());
    format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature.to_bytes()))
}

fn head(kid: &str) -> Value {
    json!({ "alg": "ES256", "typ": "JWT", "kid": kid })
}

fn public(kid: &str, n: u8) -> Value {
    let point = key(n).verifying_key().to_sec1_point(false);
    let part = |b: Option<&p256::FieldBytes>| b.map(|b| URL_SAFE_NO_PAD.encode(b));
    json!({ "kty": "EC", "crv": "P-256", "use": "sig", "alg": "ES256", "kid": kid, "x": part(point.x()), "y": part(point.y()) })
}

/// The configuration of the issuer at `url`, which calls itself `name`.
fn about(url: &str, name: &str) -> Value {
    json!({ "issuer": name, "jwks_uri": format!("{url}/keys") })
}

/// What a harness's HTTP server at `origin` (such as `http://127.0.0.1:1234`) answers to a `GET` of `path`: an OpenID
/// Connect service below `/issuer`, and `{"greeting": "hello"}` everywhere else, for [`Harness::fetch_url`].
pub fn outside(origin: &str, path: &str) -> String {
    let answer = match path {
        "/issuer/.well-known/openid-configuration" => about(&format!("{origin}/issuer"), &format!("{origin}/issuer")),
        "/issuer/keys" => json!({ "keys": [public("1", 1)] }),
        _ => json!({ "greeting": "hello" }),
    };
    answer.to_string()
}

/// The value of [`SIGN_IN_VAR`] for a harness whose server answers with [`outside`].
pub fn sign_in_setting(origin: &str) -> String {
    setting(&format!("{origin}/issuer"))
}

fn setting(issuer: &str) -> String {
    serde_json::to_string(&Config { issuer: issuer.to_owned(), audience: AUDIENCE.to_owned() }).expect("it serializes")
}

/// The adapter's platform with this issuer instead of the network, and a clock that can be moved.
struct WithIssuer {
    inner: Arc<dyn Platform>,
    setting: Option<String>,
    state: Mutex<State>,
}

struct State {
    keys: Vec<Value>,
    /// What it calls itself.
    name: &'static str,
    down: bool,
    /// How often somebody asked for its configuration.
    asked: u32,
    ahead: Duration,
    log: String,
}

impl WithIssuer {
    fn new(h: &dyn Harness, setting: Option<String>) -> Arc<Self> {
        let rsa = json!({ "kty": "RSA", "alg": "RS256", "kid": "rsa", "n": RSA_MODULUS, "e": "AQAB" });
        // one for encryption and one of an unknown type, as services publish them too
        let others = [json!({ "kty": "RSA", "use": "enc", "kid": "1", "n": RSA_MODULUS, "e": "AQAB" }), json!({ "kty": "new", "kid": "1" })];
        let keys = others.into_iter().chain([public("1", 1), rsa]).collect();
        let state = State { keys, name: ISSUER, down: false, asked: 0, ahead: Duration::ZERO, log: String::new() };
        Arc::new(WithIssuer { inner: h.ctx().platform().clone(), setting, state: Mutex::new(state) })
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
    fn advance(&self, d: Duration) {
        self.state().ahead += d;
    }
    fn asked(&self) -> u32 {
        self.state().asked
    }
    /// Seconds.
    fn time(&self) -> i64 {
        self.now().as_millis() / 1000
    }
    /// The claims of a good token, changed by `with`; `null` removes one.
    fn claims(&self, with: Value) -> Value {
        let mut all = Map::from_iter([("iss", json!(ISSUER)), ("aud", json!(AUDIENCE)), ("sub", json!("ada")), ("exp", json!(self.time() + 600))].map(|(k, v)| (k.to_owned(), v)));
        all.extend(with.as_object().cloned().unwrap_or_default());
        all.retain(|_, v| !v.is_null());
        all.into()
    }
    /// A token that says so, signed with key `n`.
    fn token(&self, kid: &str, n: u8, with: Value) -> String {
        sign(head(kid), &self.claims(with), n)
    }
}

impl Platform for WithIssuer {
    fn var(&self, name: &str) -> Option<String> {
        if name == SIGN_IN_VAR { self.setting.clone() } else { self.inner.var(name) }
    }
    fn now(&self) -> Timestamp {
        self.inner.now() + self.state().ahead
    }
    fn fetch(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        let mut s = self.state();
        let body = match req.url.strip_prefix(ISSUER) {
            Some("/.well-known/openid-configuration") => {
                s.asked += 1;
                Some(about(ISSUER, s.name))
            }
            Some("/keys") => Some(json!({ "keys": s.keys })),
            _ => None,
        };
        let answer = match body {
            _ if s.down => Err(Error::unavailable("the issuer is down")),
            Some(body) => Ok(FetchResponse { status: StatusCode::OK, headers: HeaderMap::new(), body: body.to_string().into() }),
            None => Err(Error::internal(format!("nobody should ask for {}", req.url))),
        };
        // long enough for other requests to come in between
        let wait = self.inner.sleep(Duration::from_millis(40));
        Box::pin(async move {
            wait.await;
            answer
        })
    }
    fn log(&self, line: &rondine::log::Line) {
        self.state().log += &line.json().to_string();
    }
    fn docs(&self) -> Arc<dyn DocStore> {
        self.inner.docs()
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        self.inner.blobs()
    }
    fn queues(&self) -> Arc<dyn QueueStore> {
        self.inner.queues()
    }
    fn region(&self) -> &str {
        self.inner.region()
    }
    fn target(&self) -> &str {
        self.inner.target()
    }
    fn random_u128(&self) -> u128 {
        self.inner.random_u128()
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        self.inner.sleep(d)
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        self.inner.secret(name)
    }
}

/// A new instance of the app with that platform.
struct Instance {
    app: App,
    ctx: Ctx,
}

impl Instance {
    fn new(p: &Arc<WithIssuer>) -> Self {
        Instance { app: super::app(), ctx: Ctx::new(p.clone()) }
    }
    async fn get(&self, path: &str, authorization: &str) -> RawResponse {
        let req = if authorization.is_empty() { RawRequest::get(path) } else { RawRequest::get(path).header("authorization", authorization) };
        self.app.handle_http(&self.ctx, req).await
    }
    /// Checks the status and the user's ID.
    async fn expect(&self, what: &str, token: &str, status: u16, id: Option<&str>) -> std::result::Result<(), String> {
        for path in ["/rn/user", "/rn/visitor"] {
            let res = self.get(path, &format!("Bearer {token}")).await;
            ensure!(res.status.as_u16() == status, "{what}: {path} answered {}, not {status}", res.status);
            let body: Value = res.body_json().map_err(e2s)?;
            ensure!(body["id"].as_str() == id, "{what}: {path} answered {body}");
            if status == 401 {
                let why = res.header_str("www-authenticate").unwrap_or_default();
                ensure!(why.starts_with("Bearer error=\"invalid_token\""), "{what}: `www-authenticate` is `{why}`");
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------- the checks

pub(super) async fn sign_in(h: Arc<dyn Harness>) -> R {
    tokens(&*h).await?;
    keys(&*h).await?;
    issuer_down(&*h).await?;
    setup(&*h).await?;
    Ok(Outcome::Passed)
}

async fn tokens(h: &dyn Harness) -> std::result::Result<(), String> {
    let p = WithIssuer::new(h, Some(setting(ISSUER)));
    let app = Instance::new(&p);

    // without a token
    for other in ["", "Basic YWRhOnB3"] {
        let res = app.get("/rn/user", other).await;
        ensure!((res.status.as_u16(), res.header_str("www-authenticate")) == (401, Some("Bearer")), "`{other}` got {}", res.status);
        let res = app.get("/rn/visitor", other).await;
        ensure!(res.status == StatusCode::OK && res.body_json::<Value>().map_err(e2s)?["id"].is_null(), "a visitor with `{other}` got {}", res.status);
    }
    ensure!(p.asked() == 0, "the keys were loaded without a token");

    // many first requests load the keys once
    let good = p.token("1", 1, json!({ "email": "ada@example.com" }));
    let header = format!("Bearer {good}");
    for res in futures::future::join_all((0..10).map(|_| app.get("/rn/user", &header))).await {
        let body: Value = res.body_json().map_err(e2s)?;
        ensure!(res.status == StatusCode::OK && body == json!({ "id": "ada", "email": "ada@example.com" }), "a good token got {}: {body}", res.status);
    }
    ensure!(p.asked() == 1, "10 requests loaded the keys {} times", p.asked());

    app.expect("RS256", RSA_TOKEN, 200, Some("rsa-user")).await?;
    let now = p.time();
    for (what, with) in [
        ("one of several audiences", json!({ "aud": ["other", AUDIENCE] })),
        ("expired within the tolerance", json!({ "exp": now - 30 })),
        ("valid soon, within the tolerance", json!({ "nbf": now + 30 })),
    ] {
        app.expect(what, &p.token("1", 1, with), 200, Some("ada")).await?;
    }
    let access = sign(json!({ "alg": "ES256", "typ": "at+jwt", "kid": "1" }), &p.claims(json!({})), 1);
    app.expect("an access token by its type", &access, 200, Some("ada")).await?;

    // claims
    for (what, with) in [
        ("expired", json!({ "exp": now - 90 })),
        ("without expiry", json!({ "exp": null })),
        ("expiry as text", json!({ "exp": (now + 600).to_string() })),
        ("not valid yet", json!({ "nbf": now + 120 })),
        ("another issuer", json!({ "iss": "https://other.example.com" })),
        ("almost the issuer", json!({ "iss": format!("{ISSUER}/") })),
        ("without issuer", json!({ "iss": null })),
        ("another audience", json!({ "aud": "other" })),
        ("other audiences", json!({ "aud": ["other", format!("{AUDIENCE}-2")] })),
        ("without audience", json!({ "aud": null })),
        ("without user", json!({ "sub": null })),
        ("an empty user", json!({ "sub": "" })),
    ] {
        app.expect(what, &p.token("1", 1, with), 401, None).await?;
    }

    // signatures and algorithms
    let claims = p.claims(json!({}));
    let mallory = encode(&p.claims(json!({ "sub": "mallory" })));
    let [good_head, good_claims, good_signature] = good.split('.').collect::<Vec<_>>()[..] else { return Err("a token has three parts".into()) };
    let none = |alg: &str| encode(&json!({ "alg": alg, "typ": "JWT", "kid": "1" }));
    let [rsa_head, _, rsa_signature] = RSA_TOKEN.split('.').collect::<Vec<_>>()[..] else { return Err("a token has three parts".into()) };
    let with_head = |extra: Value| {
        let mut all = head("1");
        all.as_object_mut().expect("an object").extend(extra.as_object().cloned().unwrap_or_default());
        all
    };
    for (what, token) in [
        ("other claims with a good signature", format!("{good_head}.{mallory}.{good_signature}")),
        ("the same for RS256", format!("{rsa_head}.{mallory}.{rsa_signature}")),
        ("signed with another key", p.token("1", 9, json!({}))),
        ("signed with another RSA key", RSA_FORGED.to_owned()),
        ("a key of its own in the token", sign(with_head(json!({ "jwk": public("1", 9) })), &claims, 9)),
        ("no signature", format!("{good_head}.{good_claims}.")),
        ("half a signature", format!("{good_head}.{good_claims}.{}", &good_signature[..43])),
        ("alg none", format!("{}.{mallory}.", none("none"))),
        ("alg None", format!("{}.{mallory}.", none("None"))),
        ("alg none with a signature", format!("{}.{good_claims}.{good_signature}", none("none"))),
        ("the public key as an HMAC secret", HMAC_FORGED.to_owned()),
        ("the RSA key for ES256", sign(head("rsa"), &claims, 1)),
        ("extensions that must be understood", sign(with_head(json!({ "crit": ["x"], "x": 1 })), &claims, 1)),
        ("a logout token", sign(with_head(json!({ "typ": "logout+jwt" })), &claims, 1)),
        ("no key ID", sign(json!({ "alg": "ES256" }), &claims, 1)),
        ("two parts", format!("{good_head}.{good_claims}")),
        ("five parts", format!("{good}.a.b")),
        ("no token", "abc".to_owned()),
        ("nothing", String::new()),
        ("a very long one", "a".repeat(20_000)),
    ] {
        // the RSA key has no use for ES256, so that one asks for the keys again, below
        if what != "the RSA key for ES256" {
            app.expect(what, &token, 401, None).await?;
        }
    }
    ensure!(p.asked() == 1, "bad tokens caused {} reloads", p.asked() - 1);
    app.expect("the RSA key for ES256", &sign(head("rsa"), &claims, 1), 401, None).await?;
    app.expect("a good token after all that", &good, 200, Some("ada")).await?;

    // the reason is in the log, the tokens are not
    let log = p.state().log.clone();
    ensure!(log.contains("it is for another audience"), "the log doesn't say why a token was refused");
    for text in [&good[..], good_signature, good_claims, RSA_TOKEN, "ada@example.com"] {
        ensure!(!log.contains(text), "a token is in the log");
    }
    Ok(())
}

async fn keys(h: &dyn Harness) -> std::result::Result<(), String> {
    let p = WithIssuer::new(h, Some(setting(ISSUER)));
    let app = Instance::new(&p);
    let token = |kid: &str, n: u8| p.token(kid, n, json!({}));

    // an unknown key: loaded again at most once in a while
    app.expect("a good token", &token("1", 1), 200, Some("ada")).await?;
    for kid in ["2", "3", "4"] {
        app.expect("an unknown key", &token(kid, 2), 401, None).await?;
    }
    ensure!(p.asked() == 2, "6 requests with unknown keys caused {} reloads", p.asked() - 1);
    p.advance(UNKNOWN_KEY_PAUSE);
    app.expect("an unknown key later", &token("2", 2), 401, None).await?;
    ensure!(p.asked() == 3, "after the pause there were {} reloads", p.asked() - 1);

    // an instance that starts with an unknown key loads them once
    let new = Instance::new(&p);
    new.expect("an unknown key first", &token("2", 2), 401, None).await?;
    ensure!(p.asked() <= 5, "a new instance loaded the keys {} times", p.asked() - 3);

    // a changed key: the new one works at once, the removed one no longer
    p.advance(UNKNOWN_KEY_PAUSE);
    p.state().keys = vec![public("2", 2)];
    app.expect("the new key", &token("2", 2), 200, Some("ada")).await?;
    app.expect("the removed key", &token("1", 1), 401, None).await?;

    // changed under the same ID, which only shows when the keys are loaded again
    p.state().keys = vec![public("2", 3)];
    app.expect("the old key", &token("2", 2), 200, Some("ada")).await?;
    p.advance(KEYS_FRESH);
    app.expect("the new key with the same ID", &token("2", 3), 200, Some("ada")).await?;
    app.expect("the old key with the same ID", &token("2", 2), 401, None).await
}

async fn issuer_down(h: &dyn Harness) -> std::result::Result<(), String> {
    let p = WithIssuer::new(h, Some(setting(ISSUER)));
    let app = Instance::new(&p);
    p.state().down = true;
    app.expect("no keys yet", &p.token("1", 1, json!({})), 503, None).await?;
    app.expect("a forged token meanwhile", &format!("{}.{}.", encode(&json!({ "alg": "none" })), encode(&p.claims(json!({})))), 401, None).await?;
    ensure!(p.asked() == 1, "an issuer that is down was asked {} times", p.asked());
    p.state().down = false;
    p.advance(FAILED_PAUSE);
    app.expect("the issuer is back", &p.token("1", 1, json!({})), 200, Some("ada")).await?;
    p.state().down = true;
    p.advance(KEYS_FRESH);
    app.expect("with keys from before", &p.token("1", 1, json!({})), 200, Some("ada")).await?;
    ensure!(p.asked() == 3, "it was asked {} times", p.asked());
    p.advance(KEYS_KEPT);
    app.expect("the keys are too old", &p.token("1", 1, json!({})), 503, None).await
}

/// A wrong setup never lets anybody in.
async fn setup(h: &dyn Harness) -> std::result::Result<(), String> {
    let p = WithIssuer::new(h, Some(setting(ISSUER)));
    p.state().name = "https://other.example.com";
    Instance::new(&p).expect("the issuer has another name", &p.token("1", 1, json!({})), 503, None).await?;
    let no_audience = json!({ "issuer": ISSUER, "audience": "" }).to_string();
    for (what, setting) in [("no issuer", None), ("no audience", Some(no_audience)), ("not JSON", Some("x".into()))] {
        let p = WithIssuer::new(h, setting);
        Instance::new(&p).expect(what, &p.token("1", 1, json!({ "aud": "" })), 500, None).await?;
        ensure!(p.asked() == 0, "{what}: the issuer was asked");
    }
    Ok(())
}

/// The same from outside: the header arrives, and the keys come from a real request.
pub(super) async fn check_tokens<F, Fut>(send: &F) -> std::result::Result<(), String>
where
    F: Fn(RawRequest) -> Fut,
    Fut: Future<Output = Result<HttpTrace>>,
{
    let json_of = |t: HttpTrace| serde_json::from_slice::<Value>(&t.body()).map_err(|e| format!("not JSON: {e}"));
    let config = json_of(send(RawRequest::get("/rn/issuer")).await.map_err(e2s)?)?;
    let issuer = config["issuer"].as_str().ok_or("the harness must set `rondine::sign_in::SIGN_IN_VAR` to `sign_in_setting(..)`")?;
    let claims = |sub: &str, aud: &str| json!({ "iss": issuer, "aud": aud, "sub": sub, "exp": FAR });
    let good = sign(head("1"), &claims("ada", AUDIENCE), 1);
    let t = send(RawRequest::get("/rn/user").bearer(&good)).await.map_err(e2s)?;
    ensure!(t.status == StatusCode::OK, "a good token got {}: {}", t.status, String::from_utf8_lossy(&t.body()));
    ensure!(json_of(t)?["id"] == "ada", "a good token got another user");
    let none = format!("{}.{}.", encode(&json!({ "alg": "none", "kid": "1" })), encode(&claims("ada", AUDIENCE)));
    for (what, token) in [
        ("no token", None),
        ("a forged token", Some(sign(head("1"), &claims("ada", AUDIENCE), 9))),
        ("a foreign token", Some(sign(head("1"), &claims("ada", "other"), 1))),
        ("alg none", Some(none)),
    ] {
        let req = RawRequest::get("/rn/user");
        let t = send(token.iter().fold(req, |r, t| r.bearer(t))).await.map_err(e2s)?;
        ensure!(t.status == StatusCode::UNAUTHORIZED, "{what} got {}", t.status);
        ensure!(t.headers.contains_key("www-authenticate"), "{what}: `www-authenticate` got lost");
    }
    Ok(())
}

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
use rondine::calls::{CALLS_VAR, PRIVATE_VAR};
use rondine::exchange::{Exchange, Way, RENEW_BEFORE, USER_TOKEN_HEADER};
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

pub(super) const ISSUER: &str = "https://issuer.example.com";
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

/// Calls another app, which has this endpoint too, on behalf of the user.
#[endpoint(GET "/rn/on-behalf/{how}")]
pub(super) async fn rn_on_behalf(ctx: Ctx, user: User, Path(how): Path<String>) -> Json<Value> {
    let other = |name: &str| ctx.app(name).on_behalf_of(&user).get("/rn/user");
    let done = match how.as_str() {
        "later" => other(OTHER).send_later().await.map(|()| None),
        "by-hand" => ctx.app(OTHER).get("/rn/user").header("Rondine-User-Token", "x").await.map(Some),
        "by-hand-later" => ctx.app(OTHER).get("/rn/user").header(USER_TOKEN_HEADER, "x").send_later().await.map(|()| None),
        "mcp" | "mcp-again" => rondine::exchange::token_for_mcp(&ctx, &user, OTHER, how == "mcp-again").await.map(|_| None),
        name => other(name).await.map(Some),
    };
    Json(match done {
        Ok(res) => json!({ "status": res.map(|r| r.status.as_u16()) }),
        Err(e) => json!({ "kind": e.kind().name(), "message": e.message() }),
    })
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
    json!({ "issuer": name, "jwks_uri": format!("{url}/keys"), "token_endpoint": format!("{url}/token") })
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

pub(super) fn setting(issuer: &str) -> String {
    serde_json::to_string(&Config { issuer: issuer.to_owned(), audience: AUDIENCE.to_owned(), ..Default::default() }).expect("it serializes")
}

/// The adapter's platform with this issuer instead of the network, and a clock that can be moved.
pub(super) struct WithIssuer {
    inner: Arc<dyn Platform>,
    setting: Option<String>,
    vars: Vec<(&'static str, String)>,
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
    /// What it says to the exchange of a token, instead of a good answer.
    instead: Option<(StatusCode, Value)>,
    /// The exchanges that it was asked for, and the calls to other apps.
    exchanges: Vec<FetchRequest>,
    calls: Vec<(String, FetchRequest)>,
}

impl WithIssuer {
    pub(super) fn new(h: &dyn Harness, setting: Option<String>) -> Arc<Self> {
        Self::with_vars(h, setting, Vec::new())
    }
    fn with_vars(h: &dyn Harness, setting: Option<String>, vars: Vec<(&'static str, String)>) -> Arc<Self> {
        let rsa = json!({ "kty": "RSA", "alg": "RS256", "kid": "rsa", "n": RSA_MODULUS, "e": "AQAB" });
        // one for encryption and one of an unknown type, as services publish them too
        let others = [json!({ "kty": "RSA", "use": "enc", "kid": "1", "n": RSA_MODULUS, "e": "AQAB" }), json!({ "kty": "new", "kid": "1" })];
        let keys = others.into_iter().chain([public("1", 1), rsa]).collect();
        let state = State { keys, name: ISSUER, down: false, asked: 0, ahead: Duration::ZERO, log: String::new(), instead: None, exchanges: Vec::new(), calls: Vec::new() };
        Arc::new(WithIssuer { inner: h.ctx().platform().clone(), setting, vars, state: Mutex::new(state) })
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
    pub(super) fn time(&self) -> i64 {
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
    pub(super) fn token(&self, kid: &str, n: u8, with: Value) -> String {
        sign(head(kid), &self.claims(with), n)
    }
}

impl Platform for WithIssuer {
    fn var(&self, name: &str) -> Option<String> {
        if name == SIGN_IN_VAR {
            return self.setting.clone();
        }
        self.vars.iter().find(|(n, _)| *n == name).map(|(_, v)| v.clone()).or_else(|| self.inner.var(name))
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
        let exchanged = (req.url.strip_prefix(ISSUER) == Some("/token")).then(|| {
            s.exchanges.push(req.clone());
            s.instead.clone().unwrap_or_else(|| {
                let n = s.exchanges.len();
                let now = (self.inner.now() + s.ahead).as_millis() / 1000;
                let token = sign(head("1"), &json!({ "iss": ISSUER, "aud": OTHER_AUDIENCE, "sub": "ada", "exp": now + 300, "n": n }), 1);
                (StatusCode::OK, json!({ "access_token": token, "token_type": "Bearer", "expires_in": 300 }))
            })
        });
        let answer = match body {
            _ if s.down => Err(Error::unavailable("the issuer is down")),
            Some(body) => Ok(FetchResponse { status: StatusCode::OK, headers: HeaderMap::new(), body: body.to_string().into() }),
            None if exchanged.is_some() => {
                let (status, body) = exchanged.unwrap_or_default();
                Ok(FetchResponse { status, headers: HeaderMap::new(), body: body.to_string().into() })
            }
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
        if name == CLIENT_SECRET.0 {
            return Box::pin(async { Ok(CLIENT_SECRET.1.to_owned()) });
        }
        self.inner.secret(name)
    }
    fn call(&self, address: &str, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        self.state().calls.push((address.to_owned(), req));
        Box::pin(async { Ok(FetchResponse { status: StatusCode::OK, headers: HeaderMap::new(), body: "{}".into() }) })
    }
}

/// A new instance of the app with that platform.
pub(super) struct Instance {
    pub(super) app: App,
    pub(super) ctx: Ctx,
}

impl Instance {
    pub(super) fn new(p: &Arc<WithIssuer>) -> Self {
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

const OTHER: &str = "rn-other";
pub(super) const OTHER_AUDIENCE: &str = "rn-other-api";
/// Its characters have to be written differently in a form.
const CLIENT_SECRET: (&str, &str) = ("RN_CLIENT_SECRET", "s3cr:t +/%");

pub(super) async fn on_behalf_of(h: Arc<dyn Harness>) -> R {
    exchange(&*h).await?;
    exchange_refused(&*h).await?;
    called(&*h).await?;
    Ok(Outcome::Passed)
}

/// The setting of an app that calls [`OTHER`] on behalf of a user.
fn exchanging(way: Way) -> String {
    let exchange = Exchange { way, client_id: "rn:client".to_owned(), client_secret: CLIENT_SECRET.0.to_owned(), ..Default::default() };
    let config = Config { issuer: ISSUER.to_owned(), audience: AUDIENCE.to_owned(), ..Default::default() };
    serde_json::to_string(&config.exchange(exchange.app(OTHER, OTHER_AUDIENCE).mcp(OTHER, OTHER_AUDIENCE).mcp_scopes(OTHER, &["tools"]).app("rn-plain", "plain"))).expect("it serializes")
}

fn calling(h: &dyn Harness, way: Way) -> Arc<WithIssuer> {
    let addresses = json!({ OTHER: "cloud:other", "rn-plain": "https://plain.example.com", "rn-unset": "cloud:unset" });
    WithIssuer::with_vars(h, Some(exchanging(way)), vec![(CALLS_VAR, addresses.to_string())])
}

impl Instance {
    async fn on_behalf(&self, how: &str, token: &str) -> std::result::Result<Value, String> {
        let res = self.get(&format!("/rn/on-behalf/{how}"), &format!("Bearer {token}")).await;
        ensure!(res.status == StatusCode::OK, "`{how}` answered {}", res.status);
        res.body_json().map_err(e2s)
    }
}

fn form(req: &FetchRequest) -> Map<String, Value> {
    serde_urlencoded::from_bytes::<Vec<(String, String)>>(&req.body).unwrap_or_default().into_iter().map(|(k, v)| (k, v.into())).collect()
}

async fn exchange(h: &dyn Harness) -> std::result::Result<(), String> {
    let p = calling(h, Way::TokenExchange);
    let app = Instance::new(&p);
    let token = p.token("1", 1, json!({}));
    let sent = |p: &WithIssuer| {
        let s = p.state();
        let all = s.calls.iter().map(|(_, r)| r.headers.get(USER_TOKEN_HEADER).and_then(|v| v.to_str().ok()).unwrap_or_default().to_owned());
        (s.exchanges.len(), all.collect::<Vec<_>>())
    };

    ensure!(app.on_behalf(OTHER, &token).await? == json!({ "status": 200 }), "a call on behalf of a user failed");
    let (asked, tokens) = sent(&p);
    ensure!(asked == 1 && tokens.len() == 1 && !tokens[0].is_empty() && tokens[0] != token, "the user's own token was forwarded, or none");
    {
        let s = p.state();
        let (to, call) = &s.calls[0];
        ensure!(to == "cloud:other" && call.headers.values().all(|v| v.to_str().is_ok_and(|v| !v.contains(&token))), "the user's own token is in the call");
        ensure!(!format!("{:?}", call.headers).contains(&tokens[0]), "the token is not marked as sensitive");
        let asked = &s.exchanges[0];
        ensure!(asked.confidential && !asked.follow_redirects && asked.method == Method::POST, "the exchange may be logged or redirected");
        let basic = asked.headers.get("authorization").and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Basic ")).unwrap_or_default();
        let basic = base64::engine::general_purpose::STANDARD.decode(basic).map_err(|e| e.to_string())?;
        ensure!(basic == b"rn%3Aclient:s3cr%3At+%2B%2F%25", "the client is `{}`", String::from_utf8_lossy(&basic));
        let access = "urn:ietf:params:oauth:token-type:access_token";
        let expected = json!({ "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange", "subject_token": token, "subject_token_type": access, "requested_token_type": access, "audience": OTHER_AUDIENCE });
        ensure!(Value::from(form(asked)) == expected, "the form is {:?}", form(asked).keys().collect::<Vec<_>>());
    }

    // kept for this token of this user, until shortly before it expires
    app.on_behalf(OTHER, &token).await?;
    let (asked, tokens) = sent(&p);
    ensure!(asked == 1 && tokens[1] == tokens[0], "the exchanged token wasn't kept");
    app.on_behalf(OTHER, &p.token("1", 1, json!({ "sub": "eve" }))).await?;
    let (asked, tokens) = sent(&p);
    ensure!(asked == 2 && tokens[2] != tokens[0], "another user got the token");
    p.advance(Duration::from_secs(300) - RENEW_BEFORE + Duration::from_secs(1));
    app.on_behalf(OTHER, &token).await?;
    ensure!(sent(&p).0 == 3, "a token that is about to expire was used");

    // what never leaves the app
    for (how, kind, why) in [("later", "invalid", "send_later"), ("by-hand", "invalid", "by hand"), ("by-hand-later", "invalid", "by hand"), ("rn-plain", "internal", "by its address"), ("rn-unset", "internal", ".exchange(..)")] {
        let got = app.on_behalf(how, &token).await?;
        ensure!(got["kind"].as_str().is_some_and(|k| k.eq_ignore_ascii_case(kind)) && got["message"].as_str().is_some_and(|m| m.contains(why)), "`{how}` got {got}");
    }
    ensure!(p.state().calls.len() == 4 && p.state().exchanges.len() == 3, "a refused call was sent");
    let log = p.state().log.clone();
    for secret in [&token, &tokens[0], CLIENT_SECRET.1] {
        ensure!(!log.contains(secret), "a token or the secret is in the log");
    }

    // the same for an MCP server, with its own scopes; and a new one if the server refused the first
    for (how, asked) in [("mcp", 4), ("mcp", 4), ("mcp-again", 5), ("mcp", 5)] {
        let got = app.on_behalf(how, &token).await?;
        ensure!(got == json!({ "status": null }) && p.state().exchanges.len() == asked, "`{how}` got {got}, after {} exchanges", p.state().exchanges.len());
    }
    ensure!(form(&p.state().exchanges[3])["scope"] == "tools", "the scopes of the MCP server are missing");

    // Entra ID asks in another way
    let p = calling(h, Way::EntraOnBehalfOf);
    let token = p.token("1", 1, json!({}));
    ensure!(Instance::new(&p).on_behalf(OTHER, &token).await? == json!({ "status": 200 }), "the way of Entra ID failed");
    let asked = p.state().exchanges[0].clone();
    let expected = json!({ "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "requested_token_use": "on_behalf_of", "assertion": token, "scope": OTHER_AUDIENCE, "client_id": "rn:client", "client_secret": CLIENT_SECRET.1 });
    ensure!(Value::from(form(&asked)) == expected && !asked.headers.contains_key("authorization"), "the form for Entra ID is {:?}", form(&asked).keys().collect::<Vec<_>>());
    Ok(())
}

async fn exchange_refused(h: &dyn Harness) -> std::result::Result<(), String> {
    let p = calling(h, Way::TokenExchange);
    let app = Instance::new(&p);
    let token = p.token("1", 1, json!({}));
    let good = |aud: Value| json!({ "access_token": sign(head("1"), &json!({ "aud": aud, "sub": "ada", "exp": FAR }), 1), "token_type": "Bearer" });
    let error = |code: &str| json!({ "error": code, "error_description": "about-the-secret" });
    let (ok, bad, denied) = (StatusCode::OK, StatusCode::BAD_REQUEST, StatusCode::UNAUTHORIZED);
    for (what, status, body, kind) in [
        ("the same token", ok, json!({ "access_token": token, "token_type": "Bearer" }), "internal"),
        ("for another app", ok, good(json!("third")), "internal"),
        ("for this app too", ok, good(json!([OTHER_AUDIENCE, AUDIENCE])), "internal"),
        ("not a bearer token", ok, json!({ "access_token": good(json!(OTHER_AUDIENCE))["access_token"], "token_type": "N_A" }), "internal"),
        ("no token", ok, json!({}), "internal"),
        ("wrong client", denied, error("invalid_client"), "internal"),
        ("sign in again", bad, error("invalid_grant"), "preconditionfailed"),
        ("signed out", bad, error("invalid_request"), "preconditionfailed"),
        ("wrong audience", bad, error("invalid_target"), "internal"),
        ("agree first", bad, error("interaction_required"), "preconditionfailed"),
        ("busy", StatusCode::TOO_MANY_REQUESTS, json!({}), "unavailable"),
        ("broken", StatusCode::BAD_GATEWAY, error("invalid_grant"), "unavailable"),
        ("a code with a secret", bad, error(&format!("about-the-secret {token}")), "internal"),
    ] {
        p.state().instead = Some((status, body));
        let got = app.on_behalf(OTHER, &token).await?;
        let found = got["kind"].as_str().unwrap_or_default().replace('_', "");
        ensure!(found.eq_ignore_ascii_case(kind), "{what}: got {got}");
        ensure!(!got.to_string().contains("about-the-secret") && !got.to_string().contains(&token), "{what}: the error says too much");
    }
    ensure!(p.state().calls.is_empty(), "the other app was called without a good token");
    // the user's token ran out while the handler was working is the same as one that is refused here
    p.advance(Duration::from_secs(630));
    let asked = p.state().exchanges.len();
    let got = app.on_behalf(OTHER, &token).await?;
    ensure!(got["message"].as_str().is_some_and(|m| m.contains("has expired")) && p.state().exchanges.len() == asked, "an expired token: {got}");
    Ok(())
}

/// The called app.
async fn called(h: &dyn Harness) -> std::result::Result<(), String> {
    let private = WithIssuer::with_vars(h, Some(setting(ISSUER)), vec![(PRIVATE_VAR, "1".to_owned())]);
    let public = WithIssuer::with_vars(h, Some(setting(ISSUER)), vec![(PRIVATE_VAR, "0".to_owned())]);
    let now = private.time();
    let token = |with: Value| private.token("1", 1, with);
    for (what, p, user_token, authorization, expected) in [
        ("a good one", &private, Some(token(json!({}))), None, Some("ada")),
        ("next to the calling app's own", &private, Some(token(json!({}))), Some("its-own".to_owned()), Some("ada")),
        ("without the header", &private, None, Some(token(json!({}))), Some("ada")),
        ("for another app", &private, Some(token(json!({ "aud": OTHER_AUDIENCE }))), None, None),
        ("expired", &private, Some(token(json!({ "exp": now - 90 }))), None, None),
        ("a user without a token", &private, Some("ada".to_owned()), None, None),
        ("an empty one", &private, Some(String::new()), Some(token(json!({}))), None),
        ("forged", &private, Some(private.token("1", 9, json!({}))), None, None),
        ("to an app that anybody can call", &public, Some(token(json!({}))), None, None),
        ("the same with a good token of its own", &public, Some(token(json!({}))), Some(token(json!({}))), None),
    ] {
        let app = Instance::new(p);
        for path in ["/rn/user", "/rn/visitor"] {
            let mut req = RawRequest::get(path);
            if let Some(t) = &user_token {
                req = req.header(USER_TOKEN_HEADER, t);
            }
            if let Some(t) = &authorization {
                req = req.bearer(t);
            }
            let res = app.app.handle_http(&app.ctx, req).await;
            let body: Value = res.body_json().map_err(e2s)?;
            ensure!(res.status.as_u16() == if expected.is_some() { 200 } else { 401 } && body["id"].as_str() == expected, "{what}: {path} answered {}", res.status);
        }
        if let Some(t) = user_token.filter(|t| t.len() > 20) {
            ensure!(!p.state().log.contains(&t), "{what}: the token is in the log");
        }
    }
    ensure!(public.state().log.contains("isn't private"), "the log doesn't say why");
    Ok(())
}

/// A token of the user `ada` from the issuer that [`outside`] is.
pub(super) fn signed(issuer: &str, audience: &str) -> String {
    sign(head("1"), &json!({ "iss": issuer, "aud": audience, "sub": "ada", "exp": FAR }), 1)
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
    crate::mcp::check(send, &good, issuer).await?;
    // nobody checked which app this is. The good token next to it shows that the header arrived
    let t = send(RawRequest::get("/rn/user").bearer(&good).header(USER_TOKEN_HEADER, &good)).await.map_err(e2s)?;
    ensure!(t.status == StatusCode::UNAUTHORIZED, "a stranger with a user got {}", t.status);
    Ok(())
}

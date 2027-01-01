//! Calls on behalf of a user with a real sign-in service: Keycloak in a container.
//!
//! Runs only with `RONDINE_TEST_KEYCLOAK`, the address of an empty one whose admin is `admin` / `admin`:
//!
//! ```bash
//! docker run -d -p 8080:8080 -e KC_BOOTSTRAP_ADMIN_USERNAME=admin -e KC_BOOTSTRAP_ADMIN_PASSWORD=admin quay.io/keycloak/keycloak:26.4 start-dev
//! ```

use rondine::exchange::{Exchange, USER_TOKEN_HEADER};
use rondine::prelude::*;
use rondine::sign_in::{Config, SIGN_IN_VAR};
use rondine::ErrorKind;
use rondine_local::{LocalBuilder, LocalRuntime};
use rondine_mcp::AppMcpServer;
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Says who the user is.
#[endpoint(GET "/who", mcp)]
async fn who(user: User) -> String {
    format!("{} {}", user.id(), user.claim::<String>("azp").unwrap_or_default())
}

/// Passes the user on to the app in the path.
#[endpoint(GET "/via/{app}")]
async fn via(ctx: Ctx, user: User, Path(app): Path<String>) -> Result<String> {
    let res = ctx.app(&app).on_behalf_of(&user).get("/who").await?;
    Ok(format!("{} {} {}", user.id(), res.status.as_u16(), res.text()))
}

struct Keycloak {
    url: String,
    realm: String,
    /// Only for its requests to the network.
    client: LocalRuntime,
}

impl Keycloak {
    async fn post(&self, path: &str, auth: Option<&str>, body: (&str, String)) -> Value {
        let mut req = self.client.ctx().fetch(Method::POST, format!("{}{path}", self.url)).header("content-type", body.0).body(body.1);
        if let Some(t) = auth {
            req = req.header("authorization", &format!("Bearer {t}"));
        }
        let res = req.timeout(Duration::from_secs(60)).await.unwrap();
        assert!(res.status.is_success(), "{path}: {} {}", res.status, res.text());
        serde_json::from_slice(&res.body).unwrap_or_default()
    }

    async fn form(&self, realm: &str, what: &str, fields: &[(&str, &str)]) -> Value {
        let body = serde_urlencoded::to_string(fields).unwrap();
        self.post(&format!("/realms/{realm}/protocol/openid-connect/{what}"), None, ("application/x-www-form-urlencoded", body)).await
    }

    /// A realm of its own, so that the test can run again.
    async fn new(url: String) -> Self {
        let client = LocalRuntime::in_memory(App::new("setup")).unwrap();
        let realm = format!("t{}", client.ctx().ulid().to_string().to_lowercase());
        let k = Keycloak { url, realm, client };
        let admin = k.form("master", "token", &[("grant_type", "password"), ("client_id", "admin-cli"), ("username", "admin"), ("password", "admin")]).await;
        let to = |audience: &str| json!({ "name": format!("to-{audience}"), "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper", "config": { "included.client.audience": audience, "access.token.claim": "true" } });
        // where users sign in; its tokens are for orders
        let web = |id: &str, seconds: &str| json!({ "clientId": id, "publicClient": true, "directAccessGrantsEnabled": true, "attributes": { "access.token.lifespan": seconds }, "protocolMappers": [to("orders"), to("stranger")] });
        let app = |id: &str, exchanges: bool, mappers: Vec<Value>| json!({ "clientId": id, "secret": format!("{id}-pw: +/%"), "attributes": { "standard.token.exchange.enabled": exchanges.to_string() }, "protocolMappers": mappers });
        let users = ["ada", "eve"].map(|name| {
            let password = json!({ "type": "password", "value": "pw", "temporary": false });
            json!({ "username": name, "enabled": true, "email": format!("{name}@example.com"), "emailVerified": true, "firstName": name, "lastName": "Test", "credentials": [password] })
        });
        let realm = json!({
            "realm": k.realm, "enabled": true,
            "clients": [web("web", "300"), web("web-short", "1"), app("orders", true, vec![to("billing")]), app("billing", false, vec![]), app("payroll", false, vec![]), app("stranger", false, vec![to("billing")])],
            "users": users,
        });
        k.post("/admin/realms", admin["access_token"].as_str(), ("application/json", realm.to_string())).await;
        k
    }

    async fn sign_in(&self, client: &str, user: &str) -> Value {
        self.form(&self.realm, "token", &[("grant_type", "password"), ("client_id", client), ("username", user), ("password", "pw"), ("scope", "openid")]).await
    }

    fn config(&self, audience: &str) -> Config {
        Config { issuer: format!("{}/realms/{}", self.url, self.realm), ..Default::default() }.audience(audience)
    }

    fn orders(&self, client: &str, secret: &str, called: &[(&str, &LocalRuntime)]) -> LocalBuilder {
        let exchange = Exchange { client_id: client.into(), client_secret: "CLIENT_SECRET".into(), ..Default::default() };
        let exchange = ["billing", "payroll"].into_iter().fold(exchange, |x, name| x.app(name, name).mcp(name, name));
        let app = called.iter().fold(App::new("orders").endpoints(endpoints![via]), |a, (name, _)| a.calls(match *name { "billing" => "billing", _ => "payroll" }));
        let b = LocalRuntime::builder(app).in_memory().var(SIGN_IN_VAR, serde_json::to_string(&self.config(client).exchange(exchange)).unwrap()).secret("CLIENT_SECRET", secret);
        called.iter().fold(b, |b, (name, rt)| b.called_app(*name, (*rt).clone()))
    }
}

async fn ask(rt: &LocalRuntime, path: &str, token: &Value) -> (u16, String) {
    let res = rt.call(RawRequest::get(path).bearer(token["access_token"].as_str().unwrap())).await;
    (res.status.as_u16(), res.body_text())
}

fn now() -> Timestamp {
    Timestamp::from_millis(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64)
}

#[tokio::test]
async fn keycloak() {
    let Ok(url) = std::env::var("RONDINE_TEST_KEYCLOAK") else {
        eprintln!("skipped: RONDINE_TEST_KEYCLOAK is not set");
        return;
    };
    let k = Keycloak::new(url.trim_end_matches('/').to_owned()).await;
    let called = |name: &'static str| LocalRuntime::builder(App::new(name).endpoints(endpoints![who]).mcp_server("/mcp")).in_memory().manual_clock(now()).var(SIGN_IN_VAR, serde_json::to_string(&k.config(name)).unwrap()).build().unwrap();
    let (billing, payroll) = (called("billing"), called("payroll"));
    let both = [("billing", &billing), ("payroll", &payroll)];
    let secret = "orders-pw: +/%";
    let orders = k.orders("orders", secret, &both).manual_clock(now()).build().unwrap();

    let (ada, eve) = (k.sign_in("web", "ada").await, k.sign_in("web", "eve").await);
    let (status, text) = ask(&orders, "/via/billing", &ada).await;
    let parts: Vec<&str> = text.split(' ').collect();
    assert_eq!(status, 200, "{text}");
    assert!(parts.len() == 4 && parts[0] == parts[2] && parts[1] == "200" && parts[3] == "orders", "the same user, with a token that orders asked for: {text}");
    let (_, other) = ask(&orders, "/via/billing", &eve).await;
    assert!(other.contains(" 200 ") && !other.contains(parts[0]), "{other}");

    // the token that the user sent is not for billing
    assert_eq!(ask(&billing, "/who", &ada).await.0, 401);
    // billing accepts what Keycloak made, but not from a stranger
    let asked = [("grant_type", "urn:ietf:params:oauth:grant-type:token-exchange"), ("subject_token", ada["access_token"].as_str().unwrap()), ("subject_token_type", "urn:ietf:params:oauth:token-type:access_token"), ("audience", "billing"), ("client_id", "orders"), ("client_secret", secret)];
    let exchanged = k.form(&k.realm, "token", &asked).await;
    assert_eq!(ask(&billing, "/who", &exchanged).await.0, 200);
    let stranger = RawRequest::get("/who").header(USER_TOKEN_HEADER, exchanged["access_token"].as_str().unwrap());
    assert_eq!(billing.call(stranger).await.status.as_u16(), 401);
    assert_eq!(billing.call(RawRequest::get("/who").header(USER_TOKEN_HEADER, parts[0])).await.status.as_u16(), 401);

    let refused = |rt: LocalRuntime, path: &'static str, token: Value| async move {
        let user: User = user_of(&rt, &token).await;
        let e = rt.ctx().app(path).on_behalf_of(&user).get("/who").await.unwrap_err();
        assert!(!e.to_string().contains("eyJ") && !e.to_string().contains("-pw"), "{e}");
        (e.kind(), e.message().to_owned())
    };
    // the same for an MCP server: the crate `rondine-mcp` gets its tokens this way
    let user = user_of(&orders, &ada).await;
    let mut for_mcp = Vec::new();
    for again in [false, false, true] {
        // Keycloak's tokens count seconds
        tokio::time::sleep(Duration::from_millis(if again { 1100 } else { 0 })).await;
        for_mcp.push(rondine::exchange::token_for_mcp(orders.ctx(), &user, "billing", again).await.unwrap());
    }
    assert!(for_mcp[0] == for_mcp[1] && for_mcp[1] != for_mcp[2], "kept, and then a new one");
    assert_eq!(ask(&billing, "/who", &json!({ "access_token": for_mcp[2] })).await.0, 200);
    // and an app that is such a server accepts them, but not the one that the user sent to orders
    for (token, status) in [(for_mcp[2].as_str(), 200), (ada["access_token"].as_str().unwrap(), 401)] {
        let call = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": { "name": "who" } });
        let res = billing.call(RawRequest::post("/mcp").header("host", "billing.example.com").bearer(token).json(&call)).await;
        assert_eq!(res.status.as_u16(), status, "{}", res.body_text());
        if status == 200 {
            assert!(res.body_text().contains(&format!("{} orders", user.id())), "{}", res.body_text());
        } else {
            assert!(res.header_str("www-authenticate").unwrap().contains("https://billing.example.com/.well-known/oauth-protected-resource/mcp"));
        }
    }
    let e = rondine::exchange::token_for_mcp(orders.ctx(), &user, "payroll", false).await.unwrap_err();
    assert!(e.kind() == ErrorKind::PreconditionFailed && !e.to_string().contains("eyJ"), "{e}");

    // an app that Keycloak gives orders no tokens for
    // Keycloak has the same code for this as for a token that isn't valid any more
    let (kind, why) = refused(orders.clone(), "payroll", ada.clone()).await;
    assert!(kind == ErrorKind::PreconditionFailed && why.contains("invalid_request"), "{why}");
    // another client, which may not exchange
    let other = k.orders("stranger", "stranger-pw: +/%", &both).build().unwrap();
    let (kind, why) = refused(other, "billing", ada.clone()).await;
    assert!(kind == ErrorKind::PreconditionFailed && why.contains("invalid_request"), "{why}");
    // the wrong secret
    let (kind, why) = refused(k.orders("orders", "wrong-pw", &both).build().unwrap(), "billing", ada.clone()).await;
    assert!(kind == ErrorKind::Internal && why.contains("client"), "{why}");

    // expired: for Keycloak, as the clock of orders stands still; and for both
    let short = k.sign_in("web-short", "ada").await;
    let still = k.orders("orders", secret, &both).manual_clock(now()).build().unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (kind, why) = refused(still, "billing", short).await;
    assert_eq!(kind, ErrorKind::PreconditionFailed, "{why}");
    // after the user signed out, Keycloak makes no more
    k.form(&k.realm, "logout", &[("client_id", "web"), ("refresh_token", eve["refresh_token"].as_str().unwrap())]).await;
    let (kind, why) = refused(k.orders("orders", secret, &both).build().unwrap(), "billing", eve).await;
    assert_eq!(kind, ErrorKind::PreconditionFailed, "{why}");
    billing.advance(Duration::from_secs(400));
    assert_eq!(ask(&billing, "/who", &exchanged).await.0, 401);
    orders.advance(Duration::from_secs(400));
    assert_eq!(ask(&orders, "/via/billing", &ada).await.0, 401);
}

/// The user as a handler gets it.
async fn user_of(rt: &LocalRuntime, token: &Value) -> User {
    use rondine::app::EndpointDef;
    use rondine::http::FromRequest;
    let (to, mut from) = tokio::sync::mpsc::unbounded_channel();
    let mut take = EndpointDef::new(Method::GET, "/take", "take", move |ctx: Ctx, req: RawRequest| {
        let to = to.clone();
        Box::pin(async move {
            let _ = to.send(User::from_request(&req, &ctx));
            RawResponse::text(StatusCode::OK, "")
        })
    });
    take.user = rondine::sign_in::TakesUser::Required;
    let app = App::new("take").endpoint(take);
    let res = app.handle_http(rt.ctx(), RawRequest::get("/take").bearer(token["access_token"].as_str().unwrap())).await;
    assert_eq!(res.status.as_u16(), 200, "{}", res.body_text());
    from.recv().await.unwrap().ok().unwrap()
}

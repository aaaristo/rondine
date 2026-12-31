//! Encrypted fields: where a ciphertext is refused, new keys, what logs show, and what can't be written.
use rondine::encrypted::{key_text, KEYS_VAR};
use rondine::prelude::*;
use rondine::ErrorKind;
use rondine_local::LocalRuntime;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

#[derive(Debug, PartialEq, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "tokens", partition_key = customer)]
struct Token {
    customer: String,
    #[serde(rename = "t")]
    token: Encrypted<String>,
    other: Option<Encrypted<String>>,
}

/// The table as it is stored.
#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "tokens", partition_key = customer)]
struct Raw {
    customer: String,
    t: Value,
    other: Value,
}

type Hidden = Encrypted<String>;

/// Encrypted values that the derive can't see.
#[derive(Debug, Serialize, Deserialize, Entity)]
#[entity(table = "wrong", partition_key = id)]
struct Wrong {
    id: String,
    alias: Option<Hidden>,
    list: Vec<Encrypted<String>>,
}

fn app() -> App {
    App::new("enc").tables(tables![Token, Wrong])
}

fn token(customer: &str) -> Token {
    Token { customer: customer.into(), token: format!("secret-of-{customer}").into(), other: Some("more".into()) }
}

#[tokio::test]
async fn a_ciphertext_only_works_in_its_place() {
    let rt = LocalRuntime::in_memory(app()).unwrap();
    let (t, raw) = (rt.ctx().table::<Token>(), rt.ctx().table::<Raw>());
    for c in ["a", "b"] {
        t.insert(&token(c)).await.unwrap();
    }
    let (a, b) = (raw.get(&Raw::key(&"a".into())).await.unwrap().unwrap(), raw.get(&Raw::key(&"b".into())).await.unwrap().unwrap());
    let mut changed = b.t.clone();
    let text = changed["_rn_sealed"].as_str().unwrap().to_owned();
    let flipped = if text.starts_with('A') { "B" } else { "A" };
    changed["_rn_sealed"] = format!("{flipped}{}", &text[1..]).into();
    let mut other_key = b.t.clone();
    other_key["key"] = 2.into();
    for (what, bad) in [
        ("another document", Raw { t: a.t.clone(), ..(*b).clone() }),
        ("another field", Raw { t: b.other.clone(), ..(*b).clone() }),
        ("changed", Raw { t: changed, ..(*b).clone() }),
        ("another key", Raw { t: other_key, ..(*b).clone() }),
        ("not a key", Raw { t: json!({ "_rn_sealed": text, "key": 0 }), ..(*b).clone() }),
        ("too short", Raw { t: json!({ "_rn_sealed": "AAAA", "key": 1 }), ..(*b).clone() }),
    ] {
        raw.put(&bad).await.unwrap();
        let e = t.get(&Token::key(&"b".into())).await.map(|_| ()).expect_err(what);
        assert_eq!(e.kind(), ErrorKind::Internal, "{what}");
        assert!(!e.to_string().contains("secret-of"), "{what}: {e}");
    }
}

#[tokio::test]
async fn new_values_use_the_newest_key() {
    let dir = std::env::temp_dir().join(format!("rn-enc-{}", std::process::id()));
    let start = |keys: &str| {
        LocalRuntime::builder(app()).data_dir(&dir).secret("RONDINE_ENCRYPTION_KEY", key_text([1; 32])).secret("RONDINE_ENCRYPTION_KEY_2", key_text([2; 32])).var(KEYS_VAR, keys).build().unwrap()
    };
    start("1").ctx().table::<Token>().insert(&token("a")).await.unwrap();
    let rt = start("2");
    let (t, raw) = (rt.ctx().table::<Token>(), rt.ctx().table::<Raw>());
    let a = t.get(&Token::key(&"a".into())).await.unwrap().unwrap();
    assert_eq!(*a, token("a"));
    t.patch(&a.key()).set(field!(Token::token), &"new".into()).await.unwrap();
    let stored = raw.get(&Raw::key(&"a".into())).await.unwrap().unwrap();
    assert_eq!((&stored.t["key"], &stored.other["key"]), (&json!(2), &json!(1)));
    let both = t.get(&a.key()).await.unwrap().unwrap();
    assert_eq!((both.token.expose().as_str(), both.other.as_ref().unwrap().expose().as_str()), ("new", "more"));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn hidden_values_are_refused_and_not_stored() {
    let rt = LocalRuntime::in_memory(app()).unwrap();
    let t = rt.ctx().table::<Wrong>();
    let wrong = |alias: Option<&str>, list: Vec<Encrypted<String>>| Wrong { id: "1".into(), alias: alias.map(Into::into), list };
    for w in [wrong(Some("x"), vec![]), wrong(None, vec!["x".into()])] {
        assert_eq!(t.put(&w).await.unwrap_err().kind(), ErrorKind::Invalid);
    }
    t.put(&wrong(None, vec![])).await.unwrap();
    let key = Wrong::key(&"1".into());
    assert_eq!(t.patch(&key).set(field!(Wrong::list), &vec!["x".into()]).await.unwrap_err().kind(), ErrorKind::Invalid);
    let big = Token { token: "x".repeat(300_000).into(), other: Some("x".repeat(rondine::limits::MAX_DOC_BYTES - 301_000).into()), ..token("a") };
    assert_eq!(rt.ctx().table::<Token>().put(&big).await.unwrap_err().kind(), ErrorKind::LimitExceeded, "the ciphertext is longer");
}

#[endpoint(POST "/tokens")]
async fn save(ctx: Ctx, Json(t): Json<Token>) -> ApiResult<NoContent> {
    ctx.table::<Token>().put(&t).await?;
    ctx.table::<Token>().get(&t.key()).await?;
    Ok(NoContent)
}

#[tokio::test]
async fn logged_contents_have_no_plain_text() {
    let lines = Arc::new(Mutex::new(String::new()));
    let to = lines.clone();
    let rt = LocalRuntime::builder(app().endpoints(endpoints![save]))
        .var(rondine::log::LEVEL_VAR, "debug")
        .var(rondine::watch::PAYLOADS_VAR, "9999-12-31T00:00:00Z")
        .on_log(move |l| to.lock().unwrap().push_str(&format!("{}\n", l.json())))
        .build()
        .unwrap();
    let body = json!({ "customer": "a", "t": "hunter2", "other": "blue-fish" });
    let res = rt.call(RawRequest::new(Method::POST, "/tokens").json(&body)).await;
    assert_eq!(res.status, 204);
    let lines = lines.lock().unwrap();
    assert!(lines.contains("contents of the request") && lines.contains("table put tokens"), "contents are logged: {lines}");
    assert!(!lines.contains("hunter2") && !lines.contains("blue-fish"), "{lines}");
}

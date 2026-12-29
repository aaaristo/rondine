//! What goes in and out of the app, logged with `debug` and with contents.

use rondine::log::Line;
use rondine::prelude::*;
use rondine_local::LocalRuntime;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "people", partition_key = id)]
struct Person {
    id: String,
    iban: String,
    note: String,
}

#[derive(Message, Serialize, Deserialize)]
#[message(queue = "welcome", max_attempts = 1)]
struct Welcome {
    iban: String,
    token: String,
    note: String,
}

#[derive(Bucket)]
#[bucket(name = "letters")]
struct Letters;

#[endpoint(POST "/people")]
async fn add(ctx: Ctx, Json(p): Json<Person>) -> Result<Json<Person>> {
    let key = ctx.secret("API_KEY").await?;
    ctx.table::<Person>().put(&p).await?;
    ctx.bucket::<Letters>().put("a.txt", format!("your key is {key}")).content_type("text/plain").await?;
    ctx.send(Welcome { iban: p.iban.clone(), token: "t0k3n".into(), note: "queued".into() }).await?;
    // nothing listens there
    let _ = ctx.fetch(Method::GET, format!("http://127.0.0.1:9/{key}/x?sig=s1gn")).bearer("b34rer").await;
    Ok(Json(p))
}

#[on_message]
async fn welcome(_: Ctx, _: Welcome) -> Result<()> {
    Ok(())
}

#[on_change(Person)]
async fn changed(_: Ctx, _: Change<Person>) -> Result<()> {
    Ok(())
}

async fn lines(secret: bool, vars: &[(&str, &str)]) -> Vec<Line> {
    let lines: Arc<Mutex<Vec<Line>>> = Default::default();
    let app = App::new("people")
        .endpoints(endpoints![add])
        .tables(tables![Person])
        .bucket::<Letters>()
        .on_message(welcome)
        .on_change(changed)
        .secret("API_KEY")
        .sensitive(["IBAN"]);
    let to = lines.clone();
    let mut rt = LocalRuntime::builder(app).in_memory().on_log(move |l: &Line| to.lock().unwrap().push(l.clone()));
    if secret {
        rt = rt.secret("API_KEY", "k3y");
    }
    for (k, v) in vars {
        rt = rt.var(*k, *v);
    }
    let rt = rt.build().unwrap();
    let person = Person { id: "p1".into(), iban: "CH93".into(), note: "said hello".into() };
    let req = RawRequest::new(Method::POST, "/people?password=pa55&page=1").header("cookie", "c00kie").json(&person);
    rt.call(req).await;
    rt.drain().await.unwrap();
    let out = lines.lock().unwrap().clone();
    out
}

const CONFIDENTIAL: &[&str] = &["CH93", "t0k3n", "k3y", "s1gn", "b34rer", "pa55", "c00kie"];

fn text(lines: &[Line]) -> String {
    lines.iter().map(Line::json).collect::<Vec<_>>().join("\n")
}

#[tokio::test]
async fn debug_says_what_was_done_but_not_with_what() {
    let info = lines(true, &[]).await;
    assert_eq!(info.len(), 3, "{info:#?}");
    let debug = lines(true, &[(rondine::log::LEVEL_VAR, "debug")]).await;
    let messages: Vec<_> = debug.iter().map(|l| l.message.as_str()).collect();
    assert_eq!(messages[..5], ["table put people", "bucket put letters", "queue send welcome", "fetch GET http://127.0.0.1:9", "POST /people"]);
    assert_eq!(debug[0].fields["key"], "p1");
    assert_eq!(debug[3].fields["error"], "Unavailable");
    let trace = &debug[0].trace;
    assert!(debug.iter().all(|l| &l.trace == trace), "{debug:#?}");
    for word in CONFIDENTIAL.iter().chain(&["said hello", "queued"]) {
        assert!(!text(&debug).contains(word), "{word}: {debug:#?}");
    }
}

#[tokio::test]
async fn contents_are_logged_until_the_time_given() {
    let on = lines(true, &[(rondine::watch::PAYLOADS_VAR, "9999-12-31T00:00:00Z")]).await;
    let all = text(&on);
    for word in CONFIDENTIAL {
        assert!(!all.contains(word), "{word}: {on:#?}");
    }
    let by = |m: &str| on.iter().find(|l| l.message == m).unwrap_or_else(|| panic!("no line `{m}`: {on:#?}"));
    let hidden = serde_json::json!({ "id": "p1", "iban": "(hidden)", "note": "said hello" });
    let request = by("contents of the request");
    assert_eq!((&request.fields["body"], &request.fields["answer"]), (&hidden, &hidden));
    assert_eq!(request.fields["url"], "/people?password=(hidden)&page=1");
    assert_eq!(by("table put people").fields["document"], hidden);
    assert_eq!(by("contents of the change").fields["body"], hidden);
    assert_eq!(by("bucket put letters").fields["contents"], "your key is (hidden)");
    let queued = serde_json::json!({ "iban": "(hidden)", "token": "(hidden)", "note": "queued" });
    assert_eq!((&by("queue send welcome").fields["message_body"], &by("contents of the message").fields["body"]), (&queued, &queued));
    assert_eq!(by("fetch GET http://127.0.0.1:9").fields["url"], "http://127.0.0.1:9/(hidden)/x?sig=(hidden)");

    let past = lines(true, &[(rondine::watch::PAYLOADS_VAR, "2020-01-01T00:00:00Z")]).await;
    assert_eq!(past.len(), 3, "{past:#?}");
}

#[tokio::test]
async fn without_the_secrets_there_are_no_contents() {
    let on = lines(false, &[(rondine::watch::PAYLOADS_VAR, "9999-12-31T00:00:00Z")]).await;
    assert!(on.iter().any(|l| l.message.starts_with("contents are not logged")), "{on:#?}");
    assert!(!text(&on).contains("said hello"), "{on:#?}");
}

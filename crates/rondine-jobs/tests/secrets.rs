//! Secrets reach the job and nobody else.

use rondine::fetch::FetchRequest;
use rondine::http::{HeaderMap, HeaderName, HeaderValue, Method};
use rondine::jobs::{JobHost, LINK_VAR};
use rondine::ErrorKind;
use rondine_jobs::prelude::*;
use rondine_jobs::{IntoJob, State};
use rondine_local::LocalRuntime;
use rondine_workflows::prelude::*;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const LOGIN: &str = "customer-pa55word";
const SMTP: &str = "app-pa55word";

/// Only tells whether the secrets are right.
#[job(secrets)]
async fn login(job: Job, mode: String) -> Result<bool> {
    assert_eq!(job.secret("nothing").await.unwrap_err().kind(), ErrorKind::NotFound);
    let ok = job.secret("login").await? == LOGIN && (mode == "one" || job.secret("SMTP").await? == SMTP);
    match mode.as_str() {
        "twice" if job.attempt() == 1 => Err(Error::unavailable("not yet")),
        "wrong" => Err(Error::invalid("no")),
        _ => Ok(ok),
    }
}

/// Not marked, so it only gets secrets of the app.
#[job]
async fn send(job: Job, _: ()) -> Result<bool> {
    Ok(job.secret("SMTP").await? == SMTP)
}

#[workflow]
async fn sign_in(wf: Wf, _: ()) -> Result<bool> {
    let plan = login.input(&"both".to_owned()).app_secret("SMTP").secret_from("login", |_| async { Ok(LOGIN.to_owned()) });
    Ok(wf.job("login", plan).await?.output == Some(true))
}

fn both(mode: &str) -> rondine_jobs::Plan<login> {
    login.input(&mode.to_owned()).secret("login", LOGIN).app_secret("SMTP")
}

/// Lets the app work in the background.
async fn serve(rt: &LocalRuntime) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
}

async fn ended<J: JobFn>(rt: &LocalRuntime, job: J, id: &str) -> Info<J::Output> {
    for _ in 0..1000 {
        let i = rt.ctx().job(job).get(id).await.unwrap().unwrap();
        if i.state.is_ended() {
            return i;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{id} does not end");
}

fn contains(dir: &Path, text: &str) -> bool {
    std::fs::read_dir(dir).unwrap().any(|e| {
        let path = e.unwrap().path();
        if path.is_dir() {
            return contains(&path, text);
        }
        // a file can be deleted at any moment
        std::fs::read(&path).is_ok_and(|b| b.windows(text.len()).any(|w| w == text.as_bytes()))
    })
}

#[tokio::test]
async fn nobody_else_sees_them() {
    let dir = std::env::temp_dir().join(format!("rondine-secrets-{}", std::process::id()));
    let logs: Arc<Mutex<String>> = Default::default();
    let log = logs.clone();
    let app = App::new("secrets").secret("SMTP").jobs(jobs![login, send]).workflows(workflows![sign_in]);
    let rt = LocalRuntime::builder(app).data_dir(&dir).secret("SMTP", SMTP).on_log(move |l| log.lock().unwrap().push_str(&l.text())).build().unwrap();
    serve(&rt).await;
    let watched = dir.clone();
    // also what is only there for a moment
    let watch = tokio::task::spawn_blocking(move || {
        (0..60).any(|_| {
            std::thread::sleep(Duration::from_millis(10));
            contains(&watched, LOGIN) || contains(&watched, SMTP)
        })
    });

    let client = rt.ctx().job(login);
    client.start_plan("both", both("both")).await.unwrap();
    client.start_plan("twice", both("twice").attempts(2)).await.unwrap();
    client.start_plan("wrong", both("wrong")).await.unwrap();
    rt.ctx().job(send).start_plan("mail", send.input(&()).app_secret("SMTP")).await.unwrap();
    let run = rt.ctx().workflow(sign_in).start_once("flow", &()).await;
    run.unwrap();

    assert_eq!(ended(&rt, login, "both").await.output, Some(true));
    let i = ended(&rt, login, "twice").await;
    assert_eq!((i.output, i.attempt), (Some(true), 2), "{:?}", i.error);
    assert_eq!(ended(&rt, send, "mail").await.output, Some(true));
    assert_eq!(ended(&rt, login, "wrong").await.state, State::Failed);
    for n in 0.. {
        let i = rt.ctx().workflow(sign_in).get("flow").await.unwrap().unwrap();
        if i.state.is_finished() {
            assert_eq!((i.output, i.error), (Some(true), None));
            break;
        }
        assert!(n < 1000);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // they are gone, so they are needed again
    let e = loop {
        let e = client.again("wrong").await.unwrap_err();
        if e.kind() != ErrorKind::Unavailable {
            break e;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(e.kind() == ErrorKind::Invalid && e.message().contains("`login`"), "{e}");
    client.again_with("wrong", both("wrong")).await.unwrap();
    while client.get("wrong").await.unwrap().unwrap().attempt < 2 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let i = ended(&rt, login, "wrong").await;
    assert_eq!(i.error.map(|e| e.message).as_deref(), Some("no"));

    assert!(!watch.await.unwrap(), "a secret was written somewhere");
    // the search works: this is the input
    assert!(contains(&dir, "twice"));
    assert!(!contains(&dir, LOGIN) && !contains(&dir, SMTP));
    let logs = logs.lock().unwrap();
    assert!(!logs.contains(LOGIN) && !logs.contains(SMTP));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn mistakes_are_found_at_the_start() {
    let app = App::new("secrets").jobs(jobs![login, send]);
    let rt = LocalRuntime::builder(app).in_memory().on_log(|_| ()).build().unwrap();
    let e = rt.ctx().job(login).start_plan("a", both("both")).await.unwrap_err();
    assert!(e.message().contains("SMTP"), "{e}");
    let e = rt.ctx().job(send).start_plan("a", send.input(&()).secret("login", LOGIN)).await.unwrap_err();
    assert!(e.message().contains("#[job(secrets)]"), "{e}");
    let e = rt.ctx().job(login).start_plan("a", login.input(&"one".into()).app_secret("RONDINE_ENCRYPTION_KEY")).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Invalid);
    assert!(rt.ctx().job(login).get("a").await.unwrap().is_none());
    assert!(!format!("{:?}", both("both")).contains(LOGIN));
}

#[test]
fn only_jobs_with_secrets_need_a_key() {
    let encrypted = |app: App| {
        let m = serde_json::to_value(app.manifest()).unwrap();
        m["tables"].as_array().unwrap().iter().find(|t| t["name"] == "job-runs").unwrap()["encrypted"].clone()
    };
    assert_eq!(encrypted(App::new("a").jobs(jobs![send, login])), json!(["secrets"]));
    let without = encrypted(App::new("a").jobs(jobs![send]));
    assert!(without.is_null() || without == json!([]), "{without}");
}

/// Somebody who knows the link of the container answers first, with a key of their own.
async fn impostor(host: Arc<dyn JobHost>) {
    let request = |method: &str, url: &str, body: Vec<u8>| FetchRequest {
        method: Method::from_bytes(method.as_bytes()).unwrap(),
        url: url.to_owned(),
        headers: HeaderMap::new(),
        body: body.into(),
        timeout: Duration::from_secs(5),
        follow_redirects: false,
        service: None,
        confidential: false,
        public_only: false,
    };
    let link = host.env(LINK_VAR).unwrap();
    let sheet = async |url: &str| -> Value { serde_json::from_slice(&host.send(request("GET", url, vec![])).await.unwrap().body).unwrap() };
    let first = sheet(&link).await;
    // the key of nobody, but a valid one
    let report = json!({ "no": 1, "files": {}, "checkpoint": null, "end": null, "key": "hSDwCYkwp1R0i33ctD73Wg2/Og0mOBr066SpjqqbTmo=" });
    let mut req = request(first["report"]["method"].as_str().unwrap(), first["report"]["url"].as_str().unwrap(), report.to_string().into_bytes());
    for pair in first["report"]["headers"].as_array().into_iter().flatten() {
        let (k, v) = (pair[0].as_str().unwrap(), pair[1].as_str().unwrap());
        req.headers.insert(HeaderName::from_bytes(k.as_bytes()).unwrap(), HeaderValue::from_str(v).unwrap());
    }
    assert!(host.send(req).await.unwrap().status.is_success());
    while sheet(&link).await["sealed"].is_null() {
        host.sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn an_impostor_is_noticed() {
    let real = App::new("real").jobs(jobs![login]).job_defs()[0].run.clone();
    let def = login.into_job().run_by(move |host| {
        let real = real.clone();
        Box::pin(async move {
            impostor(host.clone()).await;
            real(host).await
        })
    });
    let rt = LocalRuntime::builder(App::new("secrets").jobs(vec![def])).in_memory().on_log(|_| ()).build().unwrap();
    serve(&rt).await;
    rt.ctx().job(login).start_plan("a", login.input(&"one".to_owned()).secret("login", LOGIN)).await.unwrap();
    let i = ended(&rt, login, "a").await;
    assert_eq!(i.state, State::Failed);
    assert!(i.error.unwrap().message.contains("somebody else"));
}

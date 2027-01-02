//! The conformance suite against local workerd (`wrangler dev --local`), with real Durable
//! Objects (SQLite), D1, R2 and Queues emulation. Skipped unless `RONDINE_TEST_CLOUDFLARE=1`;
//! it never contacts Cloudflare or uses Cloudflare credentials.
//!
//! ```sh
//! RONDINE_TEST_CLOUDFLARE=1 cargo test -p rondine-cloudflare --test conformance -- --nocapture
//! ```
//!
//! Needs Rust's `wasm32-unknown-unknown` target, cargo and Node/npm. The test installs its
//! tools project-locally (`.rondine/tools`: worker-build, wasm-bindgen, wrangler), builds
//! `tests/worker` (the suite compiled into a Worker, using the adapter's production entry
//! point), writes its `wrangler.toml` with the provisioner's own binding generator, starts
//! wrangler on a free port with an isolated `HOME` and fresh local state, and drives it over
//! HTTP. The process group is killed when the test ends, even on failure.

use rondine_cloudflare::provision::{build, script, EmailSpec, ManifestSpec, TargetSpec, Tools, VarSpec};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Wrangler {
    child: Child,
}

impl Drop for Wrangler {
    fn drop(&mut self) {
        // wrangler leads its own process group (workerd and esbuild included)
        let group = format!("-{}", self.child.id());
        let _ = Command::new("kill").args(["-TERM", "--", &group]).status();
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let _ = Command::new("kill").args(["-KILL", "--", &group]).status();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    loop {
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        if port != 8080 {
            return port;
        }
    }
}

/// A service that takes telemetry: its address, and the path of every request it got.
fn telemetry_service() -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let config = format!(r#"{{"endpoint":"http://{}"}}"#, listener.local_addr().unwrap());
    let paths: std::sync::Arc<std::sync::Mutex<Vec<String>>> = Default::default();
    let to = paths.clone();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let (mut s, to) = (s.unwrap(), to.clone());
            std::thread::spawn(move || {
                let mut r = BufReader::new(s.try_clone().unwrap());
                loop {
                    let head: Vec<String> = r.by_ref().lines().map_while(Result::ok).take_while(|l| !l.is_empty()).collect();
                    let Some(path) = head.first().and_then(|l| l.split(' ').nth(1)) else { return };
                    let length = head.iter().find_map(|l| l.to_lowercase().strip_prefix("content-length: ").map(str::to_owned)).unwrap();
                    r.read_exact(&mut vec![0; length.parse().unwrap()]).unwrap();
                    to.lock().unwrap().push(path.to_owned());
                    s.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n").unwrap();
                }
            });
        }
    });
    (config, paths)
}

/// Answers with [`rondine_conformance::outside`]; returns its origin.
fn outside_server() -> String {
    use std::io::{BufRead, BufReader, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let own = origin.clone();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let (mut s, own) = (s.unwrap(), own.clone());
            std::thread::spawn(move || {
                let head: Vec<String> = BufReader::new(s.try_clone().unwrap()).lines().map_while(Result::ok).take_while(|l| !l.is_empty()).collect();
                let Some(path) = head.first().and_then(|l| l.split(' ').nth(1)) else { return };
                let body = rondine_conformance::outside(&own, path);
                let _ = write!(s, "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
            });
        }
    });
    origin
}

fn target(telemetry: &str, outside: &str) -> TargetSpec {
    TargetSpec {
        app: "conformance".into(),
        env: "test".into(),
        target: "workerd".into(),
        account: None,
        suffix: None,
        leader: true,
        vars: [
            (rondine::otel::OTLP_VAR.to_owned(), telemetry.to_owned()),
            (rondine::sign_in::SIGN_IN_VAR.to_owned(), rondine_conformance::sign_in_setting(outside)),
        ]
        .into(),
        secret_refs: Default::default(),
        allowed_origins: vec![rondine_conformance::ALLOWED_ORIGIN.into()],
        lock_data: None,
        backup_days: None,
        assets: None,
        private: false,
        callees: Default::default(),
        public_url: None,
        domain: None,
    }
}

async fn start(worker_dir: &Path, tools: &Tools, state: &Path, port: u16, log: &Path, ready: &str) -> Wrangler {
    // one at a time until it listens: it picks more ports itself, and two that start at once can pick the same
    static STARTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _starting = STARTING.lock().await;
    use std::os::unix::process::CommandExt;
    let log = std::fs::File::create(log).unwrap();
    let mut cmd = tools.wrangler_command().expect("wrangler");
    cmd.args(["dev", "--local", "--test-scheduled", "--ip", "127.0.0.1", "--port", &port.to_string(), "--persist-to"])
        .arg(state)
        .current_dir(worker_dir)
        .stdin(Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .process_group(0);
    let wrangler = Wrangler { child: cmd.spawn().expect("start wrangler") };
    let (http, url) = (reqwest::Client::new(), format!("http://127.0.0.1:{port}{ready}"));
    wait_for("wrangler dev to listen", Duration::from_secs(120), async || http.get(&url).send().await.is_ok()).await;
    wrangler
}

async fn get_json(http: &reqwest::Client, url: &str) -> Value {
    let res = http.get(url).send().await.unwrap_or_else(|e| panic!("GET {url}: {e}"));
    let status = res.status();
    let text = res.text().await.unwrap();
    assert!(status.is_success(), "GET {url}: {status}: {text}");
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("GET {url}: not JSON ({e}): {text}"))
}

async fn wait_for(what: &str, timeout: Duration, mut check: impl AsyncFnMut() -> bool) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("timed out after {timeout:?} waiting for {what}");
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_in_local_workerd() {
    if std::env::var("RONDINE_TEST_CLOUDFLARE").as_deref() != Ok("1") {
        eprintln!("skipped: set RONDINE_TEST_CLOUDFLARE=1 to run the conformance suite in local workerd");
        return;
    }
    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let root = crate_dir.join("../..").canonicalize().unwrap();
    let worker_dir = crate_dir.join("tests/worker");
    let tools = Tools::for_project(&root);
    let scratch = root.join("target/rondine-cloudflare-test");
    std::fs::create_dir_all(&scratch).unwrap();

    // build the Worker and configure it exactly like the provisioner would
    let (wd, t) = (worker_dir.clone(), tools.clone());
    let target_dir = root.join("target/rondine-cloudflare-worker");
    tokio::task::spawn_blocking(move || build::build_worker(&wd, &target_dir, &t)).await.unwrap().expect("build the test Worker");
    // with the mailbox that the test Worker adds
    let mut manifest = serde_json::to_value(rondine_conformance::app().manifest()).unwrap();
    for (list, item) in [
        ("buckets", json!({ "name": "app-emails" })),
        ("queues", json!({ "name": "app-email-support", "max_attempts": 5 })),
        ("message_handlers", json!({ "name": "inbox", "queue": "app-email-support" })),
        ("vars", json!({ "name": "MAILBOX_SUPPORT", "default": "support@in.acme.com" })),
    ] {
        manifest[list].as_array_mut().unwrap().push(item);
    }
    manifest["mailboxes"] = json!([{ "name": "support", "var": "MAILBOX_SUPPORT" }]);
    let mut manifest = ManifestSpec::from_json(&manifest).unwrap();
    let (telemetry, exported) = telemetry_service();
    let mut target = target(&telemetry, &outside_server());
    // local workerd only keeps the emails; `EMAIL_OTHER` isn't one of the app's, so the binding doesn't allow its address
    for (var, from) in [("EMAIL_RECEIPTS", "Acme <orders@acme.com>"), ("EMAIL_OTHER", "other@acme.com")] {
        manifest.vars.push(VarSpec { name: var.into(), default: Some(from.into()) });
    }
    manifest.emails.push(EmailSpec { var: "EMAIL_RECEIPTS".into() });
    target.vars.insert("EMAIL_RECEIPTS".into(), "Acme <orders@acme.com>".into());
    let toml = script::wrangler_toml(&target, &manifest, "build/index.js", None).unwrap();
    std::fs::write(worker_dir.join("wrangler.toml"), toml).unwrap();
    std::fs::write(
        worker_dir.join(".dev.vars"),
        rondine_conformance::SECRETS.iter().map(|(name, value)| format!("{name}={value}\n")).collect::<String>() + "RONDINE_SIGNING_KEY=local-test-key\n",
    )
    .unwrap();

    let state = scratch.join("state");
    let _ = std::fs::remove_dir_all(&state);
    let port = free_port();
    let log = scratch.join("wrangler.log");
    let _wrangler = start(&worker_dir, &tools, &state, port, &log, "/__ready").await;
    let base = format!("http://127.0.0.1:{port}");
    let http = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();

    // the suite, inside the Worker
    let report = get_json(&http, &format!("{base}/__test/conformance")).await;
    eprintln!("conformance report: {report:#}");
    assert_eq!(report["failed"], serde_json::json!([]), "failed checks (wrangler log: {})", log.display());
    let skipped: Vec<(String, String)> = serde_json::from_value(report["skipped"].clone()).unwrap();
    assert_eq!(
        skipped,
        [
            ("docs_ttl".to_owned(), "adapter cannot move time".to_owned()),
            ("queue_retry".to_owned(), "adapter cannot move time".to_owned()),
            ("http_streaming".to_owned(), "the harness has no HTTP client".to_owned()),
            ("jobs".to_owned(), "no containers".to_owned()),
        ],
        "only the checks that need a controllable clock, HTTP from outside (run below), or containers may be skipped"
    );
    let passed: Vec<String> = serde_json::from_value(report["passed"].clone()).unwrap();
    for check in ["fan_out", "change_trace", "docs_patch", "docs_patch_concurrent", "docs_get_many", "blobs_range", "fetch_outbound", "docs_versions_monotonic", "sign_in", "on_behalf_of", "mcp_server"] {
        assert!(passed.iter().any(|p| p == check), "{check} did not pass inside the Worker");
    }
    assert_eq!(passed.len(), 34);

    // hostile programs in the sandbox of `rondine-sandbox`: the Worker goes on after each of them
    let mut wrong = Vec::new();
    for name in get_json(&http, &format!("{base}/__test/sandbox")).await.as_array().unwrap() {
        let name = name.as_str().unwrap();
        let end = get_json(&http, &format!("{base}/__test/sandbox?name={name}")).await;
        wrong.extend(end["wrong"].as_str().map(str::to_owned));
    }
    assert!(wrong.is_empty(), "{wrong:#?}");

    // emails go through the binding, with the shapes it expects
    let email = get_json(&http, &format!("{base}/__test/email")).await;
    assert!(email["message"].as_str().is_some_and(|m| m.contains("@acme.com")), "{email}");
    let refused = get_json(&http, &format!("{base}/__test/email?mailer=other")).await;
    assert!(refused["kind"] == "Unavailable" && !refused["error"].as_str().unwrap().contains("other@acme.com"), "{refused}");

    // emails arrive, through the bucket and the queue
    let arrive = |from: &'static str, to: &'static str, raw: String| {
        http.post(format!("{base}/cdn-cgi/handler/email")).query(&[("from", from), ("to", to)]).body(raw).send()
    };
    let received = async |tag: &str| {
        let url = format!("{base}/__test/blob?key=received/{tag}");
        wait_for("an email", Duration::from_secs(60), async || http.get(&url).send().await.unwrap().status() == 200).await;
        serde_json::from_str::<Value>(get_json(&http, &url).await["body"].as_str().unwrap()).unwrap()
    };
    assert!(arrive("ada@example.com", "Support+1@in.acme.com", email_with(b"PDF")).await.unwrap().status().is_success());
    let small = received("1").await;
    assert_eq!(
        (&small["to"], &small["from"], &small["subject"], &small["text"], &small["files"], &small["sender"], &small["automatic"]),
        (&json!("Support+1@in.acme.com"), &json!("ada@example.com"), &json!("Hilfe für Ada"), &json!("Hello"), &json!([["a.pdf", 3]]), &json!("Passed"), &json!(false))
    );
    // almost as large as an email can be
    let large = email_with(&vec![7u8; 18_000_000]);
    let size = large.len();
    assert!(size > 24_000_000 && size < 25 * 1024 * 1024);
    assert!(arrive("ada@example.com", "support+2@in.acme.com", large).await.unwrap().status().is_success());
    let large = received("2").await;
    assert_eq!((&large["files"], &large["bytes"]), (&json!([["a.pdf", 18_000_000]]), &json!(size)));
    let refused = arrive("ada@example.com", "other@in.acme.com", email_with(b"PDF")).await.unwrap();
    let why = refused.text().await.unwrap();
    assert!(why.contains("no such mailbox"), "{why}");
    let lines = std::fs::read_to_string(&log).unwrap();
    assert!(!lines.contains("Hilfe"), "{lines}");

    // the app's router answers through the core
    let res = http.get(format!("{base}/nope")).send().await.unwrap();
    assert_eq!(res.status(), 404);

    // the HTTP checks from outside, through the real fetch handler: SSE events arrive as written
    let send = |req: rondine::http::RawRequest| {
        let (http, base) = (http.clone(), base.clone());
        async move {
            let io = |e: reqwest::Error| rondine::Error::unavailable(e.to_string());
            let mut rb = http.request(req.method.clone(), format!("{base}{}", req.path)).body(req.body);
            for (k, v) in &req.headers {
                rb = rb.header(k, v);
            }
            let started = Instant::now();
            let mut res = rb.send().await.map_err(io)?;
            let (status, headers) = (res.status(), res.headers().clone());
            let mut chunks = Vec::new();
            while let Some(chunk) = res.chunk().await.map_err(io)? {
                chunks.push((started.elapsed(), chunk));
            }
            Ok(rondine_conformance::HttpTrace { status, headers, chunks })
        }
    };
    rondine_conformance::check_http(send).await.unwrap_or_else(|e| panic!("HTTP checks: {e}"));

    // telemetry leaves the Worker after the answers
    wait_for("telemetry", Duration::from_secs(10), async || ["/v1/logs", "/v1/traces", "/v1/metrics"].iter().all(|p| exported.lock().unwrap().iter().any(|e| e == p))).await;

    // presigned URLs: a header-free GET, a replayable PUT, and tampering is refused
    let p = get_json(&http, &format!("{base}/__test/presign")).await;
    let get_url = p["get"]["url"].as_str().unwrap();
    assert!(p["get"]["headers"].as_object().unwrap().is_empty());
    let res = reqwest::get(get_url).await.unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["content-type"], "text/plain");
    assert_eq!(res.text().await.unwrap(), "hello presigned");
    assert_eq!(reqwest::get(get_url.replace("hello.txt", "other.txt")).await.unwrap().status(), 403);

    // the allowed website may use presigned URLs from a browser, preflight included
    let site = rondine_conformance::ALLOWED_ORIGIN;
    let res = http
        .request(reqwest::Method::OPTIONS, p["put"]["url"].as_str().unwrap())
        .header("origin", site)
        .header("access-control-request-method", "PUT")
        .header("access-control-request-headers", "content-type")
        .send()
        .await
        .unwrap();
    assert_eq!((res.status().as_u16(), res.headers()["access-control-allow-origin"].to_str().unwrap()), (204, site));
    assert_eq!(res.headers()["access-control-allow-methods"], "GET, PUT");
    let res = http.get(get_url).header("origin", site).send().await.unwrap();
    assert_eq!((res.status().as_u16(), res.headers()["access-control-allow-origin"].to_str().unwrap()), (200, site));
    assert_eq!(res.headers()["content-type"], "text/plain");

    // presigned GETs honour a single `Range` (206 + Content-Range; 416 when unsatisfiable)
    let ranged = |range: &'static str| {
        let http = http.clone();
        async move {
            let res = http.get(get_url).header("range", range).send().await.unwrap();
            let content_range = res.headers().get("content-range").map(|v| v.to_str().unwrap().to_owned());
            (res.status().as_u16(), content_range, res.text().await.unwrap())
        }
    };
    let ok = |cr: &str, body: &str| (206, Some(cr.to_owned()), body.to_owned());
    assert_eq!(ranged("bytes=0-4").await, ok("bytes 0-4/15", "hello"));
    assert_eq!(ranged("bytes=6-").await, ok("bytes 6-14/15", "presigned"));
    assert_eq!(ranged("bytes=-9").await, ok("bytes 6-14/15", "presigned"));
    assert_eq!(ranged("bytes=-100").await, ok("bytes 0-14/15", "hello presigned"));
    assert_eq!(ranged("bytes=10-100").await, ok("bytes 10-14/15", "igned"), "a range past the end is cut short");
    let (status, cr, _) = ranged("bytes=15-").await;
    assert_eq!((status, cr.as_deref()), (416, Some("bytes */15")), "a range starting at the end");
    assert_eq!(ranged("bytes=0-1,3-4").await.0, 416, "multiple ranges are not supported");
    assert_eq!(ranged("bytes=0-4").await.0, 206, "the presigned URL stays usable");
    assert_eq!(p["put"]["method"], "PUT");
    for _ in 0..2 {
        let mut req = http.put(p["put"]["url"].as_str().unwrap()).header("content-type", "application/octet-stream").body("uploaded");
        for (k, v) in p["put"]["headers"].as_object().unwrap() {
            req = req.header(k, v.as_str().unwrap());
        }
        assert_eq!(req.send().await.unwrap().status(), 200);
    }
    let blob = get_json(&http, &format!("{base}/__test/blob?key=demo/upload.bin")).await;
    assert_eq!((blob["body"].as_str(), blob["content_type"].as_str()), (Some("uploaded"), Some("application/octet-stream")));

    // a Cron Trigger through the real `scheduled` handler (default namespace)
    let res = http.get(format!("{base}/__scheduled?cron=0+0+1+1+*")).send().await.unwrap();
    assert!(res.status().is_success(), "scheduled: {}", res.status());
    let seen = |ns: &str, kind: &str, id: &str| format!("{base}/__test/seen?ns={ns}&kind={kind}&id={id}");
    let tick = get_json(&http, &seen("", "tick", "yearly")).await;
    assert_eq!(tick["count"], 1, "the yearly schedule ran once");

    // retries with the real clock: max_attempts = 3, then the dead-letter queue
    let ns = format!("retry{}-", std::process::id());
    get_json(&http, &format!("{base}/__test/send?ns={ns}&id=flaky&fail=1")).await;
    get_json(&http, &format!("{base}/__test/send?ns={ns}&id=broken&fail=99")).await;
    wait_for("the failing message to be attempted 3 times", Duration::from_secs(180), async || {
        get_json(&http, &seen(&ns, "attempt", "broken")).await["count"] == 3
    })
    .await;
    let flaky = get_json(&http, &seen(&ns, "message", "flaky")).await;
    assert_eq!(flaky["count"], 1, "a message that failed once was delivered on retry");
    wait_for("the dead-letter hand-off", Duration::from_secs(30), async || {
        get_json(&http, &format!("{base}/__test/stats?ns={ns}")).await["dead_lettered"] == 1
    })
    .await;
    tokio::time::sleep(Duration::from_secs(25)).await; // longer than the next retry delay would be
    let broken = get_json(&http, &seen(&ns, "attempt", "broken")).await;
    assert_eq!(broken["count"], 3, "no attempt after max_attempts");
}

/// An email as it reaches a Worker, with one file.
fn email_with(file: &[u8]) -> String {
    use base64::Engine;
    let text = base64::engine::general_purpose::STANDARD.encode(file);
    let lines: Vec<&str> = (0..text.len()).step_by(76).map(|i| &text[i..text.len().min(i + 76)]).collect();
    format!(
        "Authentication-Results: mx.cloudflare.net; dkim=pass header.d=example.com; dmarc=pass header.from=example.com\r\n\
         From: Ada <ada@example.com>\r\nTo: support@in.acme.com\r\nSubject: =?utf-8?Q?Hilfe_f=C3=BCr_Ada?=\r\nMessage-ID: <1@example.com>\r\n\
         MIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\nContent-Type: text/plain\r\n\r\nHello\r\n\
         --b\r\nContent-Type: application/pdf\r\nContent-Disposition: attachment; filename=a.pdf\r\nContent-Transfer-Encoding: base64\r\n\r\n{}\r\n--b--\r\n",
        lines.join("\r\n")
    )
}

/// The Worker that gives emails to an app on another cloud, which this stands for.
#[tokio::test(flavor = "multi_thread")]
async fn emails_for_another_cloud_in_local_workerd() {
    use std::io::{BufRead, BufReader, Read, Write};
    if std::env::var("RONDINE_TEST_CLOUDFLARE").as_deref() != Ok("1") {
        eprintln!("skipped: set RONDINE_TEST_CLOUDFLARE=1 to run the conformance suite in local workerd");
        return;
    }
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    type Seen = std::sync::Arc<std::sync::Mutex<Vec<(String, Vec<u8>)>>>;
    let seen = Seen::default();
    let (to, own) = (seen.clone(), origin.clone());
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let (mut s, to, own) = (s.unwrap(), to.clone(), own.clone());
            std::thread::spawn(move || {
                let mut r = BufReader::new(s.try_clone().unwrap());
                let head: Vec<String> = r.by_ref().lines().map_while(Result::ok).take_while(|l| !l.is_empty()).collect();
                let head = head.join("\n").to_lowercase();
                // a cloud's storage refuses a body without its length
                let Some(length) = head.lines().find_map(|l| l.strip_prefix("content-length: ")) else { return };
                let mut body = vec![0; length.parse().unwrap()];
                r.read_exact(&mut body).unwrap();
                let text = String::from_utf8_lossy(&body[..body.len().min(200)]).into_owned();
                let (status, answer) = match &text {
                    t if t.contains("other@") => (200, r#"{"refuse":true}"#.to_owned()),
                    t if t.contains("gone@") => (404, String::new()),
                    t if t.contains("later@") => (503, String::new()),
                    t if t.starts_with("{\"store\"") => (200, json!({ "key": "k.eml", "upload": { "method": "PUT", "url": format!("{own}/bucket/k.eml?sig=a%2Fb"), "headers": { "x-ms-blob-type": "BlockBlob" } } }).to_string()),
                    _ => (200, "{}".to_owned()),
                };
                to.lock().unwrap().push((head, body));
                let _ = write!(s, "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}", answer.len());
            });
        }
    });
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap();
    let dir = root.join("target/rondine-cloudflare-mail");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("mail.js"), rondine_cloudflare::provision::mail::WORKER).unwrap();
    let toml = format!("name = \"mail\"\nmain = \"mail.js\"\ncompatibility_date = \"{}\"\n[vars]\nORIGIN = \"{origin}\"\nSECRET = \"right\"\n", script::COMPATIBILITY_DATE);
    std::fs::write(dir.join("wrangler.toml"), toml).unwrap();
    let port = free_port();
    let _wrangler = start(&dir, &Tools::for_project(&root), &dir.join("state"), port, &dir.join("wrangler.log"), "/ready").await;
    let base = format!("http://127.0.0.1:{port}");
    let http = reqwest::Client::new();
    let arrive = async |to: &str, raw: String| {
        let res = http.post(format!("{base}/cdn-cgi/handler/email")).query(&[("from", "ada@example.com"), ("to", to)]).body(raw).send().await.unwrap();
        (res.status().as_u16(), res.text().await.unwrap())
    };
    for raw in [email_with(b"PDF"), email_with(&vec![7u8; 18_000_000])] {
        let (status, text) = arrive("support+1@in.acme.com", raw.clone()).await;
        assert_eq!(status, 200, "{text}");
        let all = std::mem::take(&mut *seen.lock().unwrap());
        let [(ask, asked), (put, stored), (tell, told)] = &all[..] else { panic!("{} requests", all.len()) };
        assert!(ask.starts_with("post /_rondine/email ") && ask.contains("x-rondine-mail: right"), "{ask}");
        assert_eq!(serde_json::from_slice::<Value>(asked).unwrap(), json!({ "store": { "to": "support+1@in.acme.com" } }));
        // the storage doesn't get the secret
        assert!(put.starts_with("put /bucket/k.eml?sig=a%2fb ") && put.contains("x-ms-blob-type: blockblob") && !put.contains("right"), "{put}");
        assert!(stored == raw.as_bytes(), "the email arrives as it is");
        assert!(tell.contains("x-rondine-mail: right"), "{tell}");
        assert_eq!(serde_json::from_slice::<Value>(told).unwrap(), json!({ "stored": { "key": "k.eml", "to": "support+1@in.acme.com", "returns_to": "ada@example.com" } }));
    }
    let (_, text) = arrive("other@in.acme.com", email_with(b"PDF")).await;
    assert!(text.contains("no such mailbox"), "{text}");
    for to in ["later@in.acme.com", "gone@in.acme.com"] {
        let (status, _) = arrive(to, email_with(b"PDF")).await;
        assert_eq!(status, 500, "the sending server has to try again");
    }
    let lines = std::fs::read_to_string(dir.join("wrangler.log")).unwrap();
    // wrangler itself writes the address
    assert!(!lines.contains("Hilfe"), "{lines}");
}

/// The head and body of each request.
type Requests = std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>;

/// An app somewhere else: writes down its requests.
fn origin() -> (u16, Requests) {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>> = Default::default();
    let to = seen.clone();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let (mut s, to) = (s.unwrap(), to.clone());
            std::thread::spawn(move || {
                let mut r = BufReader::new(s.try_clone().unwrap());
                let head: Vec<String> = r.by_ref().lines().map_while(Result::ok).take_while(|l| !l.is_empty()).collect();
                let Some(path) = head.first().and_then(|l| l.split(' ').nth(1)).map(str::to_owned) else { return };
                let head = head.join("\n").to_lowercase();
                let length = head.lines().find_map(|l| l.strip_prefix("content-length: ")).map_or(0, |l| l.parse().unwrap());
                let mut body = vec![0; length];
                r.read_exact(&mut body).unwrap();
                to.lock().unwrap().push((head, String::from_utf8(body).unwrap()));
                let answer = |s: &mut std::net::TcpStream, head: &str, body: &str| {
                    let _ = write!(s, "HTTP/1.1 {head}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                };
                match path.as_str() {
                    "/moved" => answer(&mut s, "302 Found\r\nlocation: https://elsewhere.example/\r\nset-cookie: a=1\r\nset-cookie: b=2", ""),
                    "/kept" => answer(&mut s, "200 OK\r\ncache-control: public, max-age=60", "kept"),
                    "/broken" => answer(&mut s, "500 Internal Server Error", "broken"),
                    "/_rondine/front" => answer(&mut s, "204 No Content\r\ncache-control: no-store", ""),
                    "/stream" => {
                        let _ = write!(s, "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n");
                        for n in 0..3 {
                            let event = format!("data: {n}\n\n");
                            let _ = write!(s, "{:x}\r\n{event}\r\n", event.len());
                            let _ = s.flush();
                            std::thread::sleep(Duration::from_millis(500));
                        }
                        let _ = write!(s, "0\r\n\r\n");
                    }
                    _ => answer(&mut s, "201 Created", "hello"),
                }
            });
        }
    });
    (port, seen)
}

/// The Worker that `.behind_cloudflare()` generates.
#[tokio::test(flavor = "multi_thread")]
async fn the_front_in_local_workerd() {
    if std::env::var("RONDINE_TEST_CLOUDFLARE").as_deref() != Ok("1") {
        eprintln!("skipped: set RONDINE_TEST_CLOUDFLARE=1 to run the conformance suite in local workerd");
        return;
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap();
    let dir = root.join("target/rondine-cloudflare-front");
    std::fs::create_dir_all(&dir).unwrap();
    let (origin, seen) = origin();
    std::fs::write(dir.join("front.js"), rondine_cloudflare::provision::front::WORKER).unwrap();
    let toml = format!(
        "name = \"front\"\nmain = \"front.js\"\ncompatibility_date = \"{}\"\n[vars]\nORIGIN = \"http://127.0.0.1:{origin}\"\nDOMAIN = \"app.example.com\"\nSECRET = \"right\"\n",
        script::COMPATIBILITY_DATE
    );
    std::fs::write(dir.join("wrangler.toml"), toml).unwrap();
    let port = free_port();
    let _wrangler = start(&dir, &Tools::for_project(&root), &dir.join("state"), port, &dir.join("wrangler.log"), "/ready").await;
    let base = format!("http://127.0.0.1:{port}");
    let http = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    let last = || seen.lock().unwrap().last().cloned().unwrap();
    let cache = |r: &reqwest::Response| r.headers().get("cache-control").map(|v| v.to_str().unwrap().to_owned());

    // method, path, query, headers and body arrive; what the visitor claims about the front does not
    let res = http
        .post(format!("{base}/orders/a%2Fb?x=1&y=%20"))
        .header("x-rondine-front", "guess")
        .header("x-forwarded-host", "evil.example")
        .header("authorization", "Bearer t")
        .body("{\"n\":1}")
        .send()
        .await
        .unwrap();
    assert_eq!((res.status().as_u16(), cache(&res).as_deref()), (201, Some("no-store")));
    assert_eq!(res.text().await.unwrap(), "hello");
    let (head, body) = last();
    assert!(head.starts_with("post /orders/a%2fb?x=1&y=%20 "), "{head}");
    for line in ["x-rondine-front: right", "x-forwarded-host: app.example.com", "x-forwarded-proto: https", "authorization: bearer t"] {
        assert!(head.lines().any(|l| l == line), "{line} in {head}");
    }
    assert!(head.lines().any(|l| l == format!("host: 127.0.0.1:{origin}")) && !head.contains("guess") && !head.contains("evil"), "{head}");
    assert_eq!(body, "{\"n\":1}");

    // a redirect goes to the visitor: following it would take the secret along
    let res = http.get(format!("{base}/moved")).send().await.unwrap();
    assert_eq!((res.status().as_u16(), res.headers()["location"].to_str().unwrap()), (302, "https://elsewhere.example/"));
    assert_eq!(res.headers().get_all("set-cookie").iter().count(), 2);
    // a path that looks like another host stays a path
    let res = http.get(format!("{base}//elsewhere.example/x")).send().await.unwrap();
    assert_eq!(res.status(), 201);
    assert!(last().0.starts_with("get //elsewhere.example/x "));

    // the app decides about caches; errors pass as they are
    assert_eq!(cache(&http.get(format!("{base}/kept")).send().await.unwrap()).as_deref(), Some("public, max-age=60"));
    let res = http.get(format!("{base}/broken")).send().await.unwrap();
    assert_eq!((res.status().as_u16(), cache(&res).as_deref()), (500, Some("no-store")));

    // Rondine's own addresses are closed, but for the question whether all of this works
    let before = seen.lock().unwrap().len();
    assert_eq!(http.post(format!("{base}/_rondine/operate")).send().await.unwrap().status(), 404);
    assert_eq!(seen.lock().unwrap().len(), before);
    assert_eq!(http.get(format!("{base}/_rondine/front")).send().await.unwrap().status(), 204);

    // events arrive one by one
    let started = Instant::now();
    let mut res = http.get(format!("{base}/stream")).send().await.unwrap();
    let mut at = Vec::new();
    let mut text = String::new();
    while let Some(chunk) = res.chunk().await.unwrap() {
        at.push(started.elapsed());
        text.push_str(std::str::from_utf8(&chunk).unwrap());
    }
    assert_eq!(text, "data: 0\n\ndata: 1\n\ndata: 2\n\n");
    assert!(at.len() >= 3 && *at.last().unwrap() - at[0] > Duration::from_millis(700), "{at:?}");

    // plain HTTP goes to HTTPS
    let res = http.get(format!("{base}/a?b=1")).header("host", "app.example.com").send().await.unwrap();
    assert_eq!(res.status(), 308);
    // wrangler's proxy writes its own scheme into addresses of the host it stands for
    assert!(res.headers()["location"].to_str().unwrap().ends_with("://app.example.com/a?b=1"));
}

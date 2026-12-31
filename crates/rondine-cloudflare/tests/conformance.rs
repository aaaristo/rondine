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
use serde_json::Value;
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
        let _ = Command::new("kill").args(["-TERM", &group]).status();
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(Some(_)) = self.child.try_wait() {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let _ = Command::new("kill").args(["-KILL", &group]).status();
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
    }
}

fn start(worker_dir: &Path, tools: &Tools, state: &Path, port: u16, log: &Path) -> Wrangler {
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
    Wrangler { child: cmd.spawn().expect("start wrangler") }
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
    let mut manifest = ManifestSpec::from_manifest(&rondine_conformance::app().manifest()).unwrap();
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
    let _wrangler = start(&worker_dir, &tools, &state, port, &log);
    let base = format!("http://127.0.0.1:{port}");
    let http = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().unwrap();
    wait_for("wrangler dev to listen", Duration::from_secs(120), async || http.get(format!("{base}/__ready")).send().await.is_ok()).await;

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
    for check in ["fan_out", "change_trace", "docs_patch", "docs_patch_concurrent", "docs_get_many", "blobs_range", "fetch_outbound", "docs_versions_monotonic", "sign_in"] {
        assert!(passed.iter().any(|p| p == check), "{check} did not pass inside the Worker");
    }
    assert_eq!(passed.len(), 32);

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

    // the app's router answers through the core
    let res = http.get(format!("{base}/nope")).send().await.unwrap();
    assert_eq!(res.status(), 404);

    // the HTTP checks from outside, through the real fetch handler: SSE events arrive as written
    let send = |req: rondine::http::RawRequest| {
        let (http, base) = (http.clone(), base.clone());
        async move {
            let io = |e: reqwest::Error| rondine::Error::unavailable(e.to_string());
            let mut rb = http.request(req.method.clone(), format!("{base}{}", req.path));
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

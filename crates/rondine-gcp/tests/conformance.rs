//! The conformance suite against the GCP emulators. Skipped unless
//! `RONDINE_TEST_GCP_EMULATORS=1`; it never uses real credentials or real GCP.
//!
//! ```sh
//! docker run -d --rm --name rn-firestore -p 8090:8090 gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators \
//!     gcloud emulators firestore start --host-port=0.0.0.0:8090
//! docker run -d --rm --name rn-pubsub -p 8085:8085 gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators \
//!     gcloud beta emulators pubsub start --host-port=0.0.0.0:8085 --project=rn-test
//! docker run -d --rm --name rn-gcs -p 4443:4443 fsouza/fake-gcs-server:1.56.1 -scheme http -port 4443 \
//!     -external-url http://localhost:4443 -public-host localhost:4443
//! RONDINE_TEST_GCP_EMULATORS=1 FIRESTORE_EMULATOR_HOST=localhost:8090 PUBSUB_EMULATOR_HOST=localhost:8085 \
//!     STORAGE_EMULATOR_HOST=http://localhost:4443 cargo test -p rondine-gcp --test conformance -- --nocapture
//! ```
//!
//! Secret Manager and Cloud Tasks have no emulators: secrets come from
//! [`StaticSecrets`] (the platform reads them through the same `SecretSource` interface
//! as Secret Manager), and delayed sends are not exercised (the suite only checks that
//! delays over 15 minutes are refused, which the core does before the adapter).
//! URL signing uses a throwaway RSA key instead of IAM `signBlob`.

mod common;

use async_trait::async_trait;
use rondine::schedule::Tick;
use rondine::{App, Ctx, Entity, Result};
use rondine::http::RawRequest;
use rondine_conformance::{Harness, HttpTrace, Item, Ping, Seen};
use rondine_gcp::provision::{ensure_bucket, ensure_subscription, ensure_topic, Labels, SubscriptionSpec};
use rondine_gcp::pump::Pump;
use rondine_gcp::rest::{Rest, StaticToken};
use rondine_gcp::secrets::StaticSecrets;
use rondine_gcp::sign::KeySigner;
use rondine_gcp::{Bindings, EventAuth, GcpPlatform, Service, Services};
use std::sync::Arc;
use std::time::Duration;

const PROJECT: &str = "rn-test";

struct Gcp {
    service: Service,
    pump: Pump,
    rest: Rest,
    bindings: Arc<Bindings>,
    /// Served by [`outside_server`].
    fetch_url: String,
}

#[async_trait]
impl Harness for Gcp {
    fn cloud(&self) -> Option<rondine::app::Cloud> {
        Some(rondine::app::Cloud::Gcp)
    }
    fn ctx(&self) -> Ctx {
        self.service.ctx().clone()
    }
    async fn drain(&self) -> Result<()> {
        self.pump.drain().await
    }
    async fn tick(&self, schedule: &str) -> Result<()> {
        let ctx = self.service.ctx();
        self.service.app().handle_tick(ctx, Tick::new(schedule.to_owned(), ctx.now())).await
    }
    fn advance(&self, _: Duration) -> bool {
        false // real clock
    }
    async fn uploaded(&self, bucket: &str, key: &str, size: u64) -> Result<()> {
        let event = serde_json::json!({ "kind": "storage#object", "bucket": self.bindings.bucket(bucket)?, "name": key, "size": size.to_string() });
        self.ctx().platform().queues().send(rondine::arrivals::QUEUE, event.to_string().into(), Duration::ZERO).await
    }
    fn fetch_url(&self) -> Option<String> {
        Some(self.fetch_url.clone())
    }
    /// In process through the service's router (what the Cloud Run server calls).
    async fn http(&self, req: RawRequest) -> Option<Result<HttpTrace>> {
        let started = std::time::Instant::now();
        // as every client sends it
        let res = self.service.handle(req.header("host", "app.example.com")).await;
        Some(rondine_conformance::trace(started, res).await)
    }
}

fn random_prefix() -> String {
    let mut b = [0u8; 4];
    getrandom::getrandom(&mut b).unwrap();
    format!("rn{}-", b.iter().map(|x| format!("{x:02x}")).collect::<String>())
}

async fn harness(app: App) -> Gcp {
    let prefix = random_prefix();
    let tables: Vec<&str> = app.table_descriptors().iter().map(|t| t.name).collect();
    let buckets: Vec<&str> = app.bucket_descriptors().iter().map(|b| b.name).collect();
    let queues: Vec<&str> = app.queue_descriptors().iter().map(|q| q.name).collect();
    let mut bindings = Bindings::prefixed("emulators", PROJECT, &prefix, &tables, &buckets, &queues);
    let storage = storage_with_uploads(bindings.endpoints.storage.clone()).await;
    (bindings.endpoints.storage, bindings.endpoints.storage_public) = (storage.clone(), storage);
    let rest = Rest::new(Arc::new(StaticToken("owner".into())));
    let labels = Labels { app: app.name().to_owned(), env: "test".into(), target: "emulators".into() };

    for b in &buckets {
        ensure_bucket(&rest, &bindings.endpoints.storage, PROJECT, bindings.bucket(b).unwrap(), b, "us-central1", &labels)
            .await
            .expect("create bucket");
    }
    let mut subscriptions = Vec::new();
    for q in app.queue_descriptors() {
        let pubsub = &bindings.endpoints.pubsub;
        let topic = bindings.topic(q.name).unwrap().to_owned();
        let dlq = bindings.dead_letter(q.name).unwrap().to_owned();
        ensure_topic(&rest, pubsub, &dlq, &format!("{}-dlq", q.name), &labels).await.expect("create dead-letter topic");
        let dlq_sub = format!("projects/{PROJECT}/subscriptions/{prefix}{}-dlq", q.name);
        ensure_subscription(&rest, pubsub, &SubscriptionSpec::dead_letters(&dlq_sub, &dlq), &format!("{}-dlq", q.name), &labels)
            .await
            .expect("create dead-letter subscription");
        ensure_topic(&rest, pubsub, &topic, q.name, &labels).await.expect("create topic");
        // a pull subscription stands in for the push subscription a deployment creates
        let sub = format!("projects/{PROJECT}/subscriptions/{prefix}{}", q.name);
        let mut spec = SubscriptionSpec::queue(&sub, &topic, &dlq, q.max_attempts, None);
        spec.retry_backoff_secs = (0, 1); // redeliver nacked messages at once
        spec.ack_deadline_secs = 10;
        ensure_subscription(&rest, pubsub, &spec, q.name, &labels).await.expect("create subscription");
        subscriptions.push((q.name.to_owned(), sub));
    }

    let mut secrets = StaticSecrets::default();
    for (name, value) in rondine_conformance::SECRETS {
        let version = format!("projects/{PROJECT}/secrets/{prefix}{name}/versions/latest");
        bindings.secrets.insert(name.to_owned(), version.clone());
        secrets.0.insert(version, value.to_owned());
    }
    let services = Services {
        auth: Arc::new(StaticToken("owner".into())),
        signer: Arc::new(KeySigner::from_pkcs8_der("conformance@rn-test.iam.gserviceaccount.com", &common::test_key().der).unwrap()),
        secrets: Arc::new(secrets),
    };
    // the service calls itself for the pieces of a fan-out
    static METADATA: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();
    let metadata = METADATA
        .get_or_init(|| async {
            let (sent, address) = std::sync::mpsc::channel();
            // it outlives the runtime of this test
            std::thread::spawn(move || {
                tokio::runtime::Runtime::new().unwrap().block_on(async {
                    sent.send(common::metadata_server().await).unwrap();
                    std::future::pending::<()>().await
                })
            });
            let address: String = address.recv().unwrap();
            std::env::set_var("GCE_METADATA_HOST", &address);
            address
        })
        .await;
    let (front, address) = common::Front::start(1000).await;
    (bindings.service_url, bindings.service_account) = (Some(address), Some(common::RUNTIME.into()));
    bindings.endpoints.google_certs = format!("http://{metadata}/certs");
    let platform = Arc::new(GcpPlatform::new(bindings, services).with_var_defaults(app.var_descriptors()));
    let bindings = platform.bindings().clone();
    let service = Service::new(Arc::new(app), platform, EventAuth::InsecureNone);
    let _ = front.service.set(service.clone());
    let pump = Pump::new(service.clone(), subscriptions);
    let fetch_url = format!("{}/hello", outside_server().await);
    Gcp { service, pump, rest, bindings, fetch_url }
}

/// A tiny HTTP server on a free local port that answers with [`rondine_conformance::outside`]. It lives as long as the
/// test's runtime. Returns its origin.
async fn outside_server() -> String {
    use hyper_util::rt::TokioIo;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind the server");
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| async move {
                    let body = http_body_util::Full::new(bytes::Bytes::from(rondine_conformance::outside(&format!("http://{addr}"), req.uri().path())));
                    let res = hyper::Response::builder().header("content-type", "application/json").body(body);
                    Ok::<_, std::convert::Infallible>(res.expect("valid response"))
                });
                let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
            });
        }
    });
    format!("http://{addr}")
}

/// The storage emulator has no uploads in parts, so this answers those requests of the XML API itself, as Google
/// documents them, and passes everything else on. Returns its address.
async fn storage_with_uploads(emulator: String) -> String {
    use http_body_util::{BodyExt, Full};
    use hyper_util::rt::TokioIo;
    use std::collections::{BTreeMap, HashMap};
    type Uploads = Arc<std::sync::Mutex<HashMap<String, (String, String, BTreeMap<u32, bytes::Bytes>)>>>;

    async fn answer(req: hyper::Request<hyper::body::Incoming>, emulator: &str, uploads: Uploads) -> hyper::Response<Full<bytes::Bytes>> {
        let (head, body) = req.into_parts();
        let body = body.collect().await.expect("request body").to_bytes();
        let path = head.uri.path().to_owned();
        let query = head.uri.query().unwrap_or_default().to_owned();
        let param = |name: &str| query.split('&').find_map(|p| p.strip_prefix(name)?.strip_prefix('=')).map(str::to_owned);
        let reply = |status: u16, text: String| hyper::Response::builder().status(status).body(Full::new(text.into())).unwrap();
        let etag = |b: &[u8]| format!("&quot;{:x}-{}&quot;", b.iter().fold(7u64, |h, x| h.wrapping_mul(31).wrapping_add(u64::from(*x))), b.len());
        let http = reqwest::Client::new();
        if query == "uploads" {
            assert_eq!((head.method.as_str(), head.headers["content-length"].to_str().unwrap()), ("POST", "0"));
            let id = format!("id+/{}", random_prefix());
            let content_type = head.headers["content-type"].to_str().unwrap().to_owned();
            uploads.lock().unwrap().insert(id.clone(), (path, content_type, BTreeMap::new()));
            return reply(200, format!("<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"));
        }
        if let Some(id) = param("uploadId").map(|id| rondine::app::percent_decode(&id).unwrap()) {
            let missing = || reply(404, "<Error><Code>NoSuchUpload</Code></Error>".into());
            let finished = {
                let mut all = uploads.lock().unwrap();
                let Some(upload) = all.get_mut(&id).filter(|u| u.0 == path) else { return missing() };
                match head.method.as_str() {
                    "PUT" => {
                        let mut done = reply(200, String::new());
                        done.headers_mut().insert("etag", etag(&body).replace("&quot;", "\"").parse().unwrap());
                        upload.2.insert(param("partNumber").unwrap().parse().unwrap(), body);
                        return done;
                    }
                    "GET" => {
                        // pages of one part, to see that all are read
                        let after: u32 = param("part-number-marker").unwrap().parse().unwrap();
                        let mut rest = upload.2.range(after + 1..);
                        let part = rest.next().map(|(n, b)| format!("<NextPartNumberMarker>{n}</NextPartNumberMarker><Part><PartNumber>{n}</PartNumber><ETag>{}</ETag><Size>{}</Size></Part>", etag(b), b.len()));
                        return reply(200, format!("<ListPartsResult><IsTruncated>{}</IsTruncated>{}</ListPartsResult>", rest.next().is_some(), part.unwrap_or_default()));
                    }
                    "DELETE" => {
                        all.remove(&id);
                        return reply(204, String::new());
                    }
                    _ => {
                        let parts: String = upload.2.iter().map(|(n, b)| format!("<Part><PartNumber>{n}</PartNumber><ETag>{}</ETag></Part>", etag(b))).collect();
                        let sent = String::from_utf8_lossy(&body).replace("&quot;", "\"");
                        assert_eq!(sent, format!("<CompleteMultipartUpload>{parts}</CompleteMultipartUpload>").replace("&quot;", "\""));
                        all.remove(&id).unwrap()
                    }
                }
            };
            let (bucket, key) = path[1..].split_once('/').unwrap();
            let url = format!("{emulator}/upload/storage/v1/b/{bucket}/o?uploadType=media&name={}", key.replace('/', "%2F"));
            let file: Vec<u8> = finished.2.values().flat_map(|b| b.to_vec()).collect();
            let res = http.post(url).header("content-type", finished.1).body(file).send().await.unwrap();
            assert!(res.status().is_success(), "{}", res.status());
            return reply(200, "<CompleteMultipartUploadResult></CompleteMultipartUploadResult>".into());
        }
        let only_head = head.method == hyper::Method::HEAD;
        let mut out = http.request(head.method, format!("{emulator}{}", head.uri)).body(body);
        for (k, v) in &head.headers {
            if !["host", "content-length", "transfer-encoding"].contains(&k.as_str()) {
                out = out.header(k, v);
            }
        }
        let res = out.send().await.expect("the storage emulator");
        let mut back = hyper::Response::builder().status(res.status());
        for (k, v) in res.headers() {
            if !["content-length", "transfer-encoding", "connection"].contains(&k.as_str()) || (only_head && k == "content-length") {
                back = back.header(k, v);
            }
        }
        back.body(Full::new(res.bytes().await.expect("the emulator's answer"))).unwrap()
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind the storage server");
    let addr = listener.local_addr().unwrap();
    let uploads = Uploads::default();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let (emulator, uploads) = (emulator.clone(), uploads.clone());
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(|req| async { Ok::<_, std::convert::Infallible>(answer(req, &emulator, uploads.clone()).await) });
                let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
            });
        }
    });
    format!("http://{addr}")
}

fn enabled() -> bool {
    if std::env::var("RONDINE_TEST_GCP_EMULATORS").as_deref() == Ok("1") {
        for v in ["FIRESTORE_EMULATOR_HOST", "PUBSUB_EMULATOR_HOST", "STORAGE_EMULATOR_HOST"] {
            assert!(std::env::var(v).is_ok(), "{v} must be set to run against the emulators");
        }
        true
    } else {
        eprintln!("skipping: set RONDINE_TEST_GCP_EMULATORS=1 and the emulator variables to run against the GCP emulators");
        false
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_emulators() {
    std::env::set_var(rondine::cors::ALLOWED_ORIGINS_VAR, rondine_conformance::ALLOWED_ORIGIN);
    if !enabled() {
        return;
    }
    std::env::set_var(rondine::sign_in::SIGN_IN_VAR, rondine_conformance::sign_in_setting(&outside_server().await));
    let report = rondine_conformance::run(harness).await;
    for name in &report.passed {
        eprintln!("conformance: passed {name}");
    }
    report.assert_all_passed();
}

/// `queue_retry` is skipped by the suite (real clock), but the emulator redelivers nacked
/// messages at once, so retries and dead-lettering can be checked for real: `max_attempts`
/// is 3, below Pub/Sub's minimum of 5, so the adapter dead-letters on the third failure.
#[tokio::test(flavor = "multi_thread")]
async fn queue_retries_and_dead_letters_emulators() {
    if !enabled() {
        return;
    }
    let h = harness(rondine_conformance::app()).await;
    let ctx = h.ctx();
    ctx.send(Ping { id: "flaky".into(), fail_times: 1, padding: String::new() }).await.unwrap();
    ctx.send(Ping { id: "broken".into(), fail_times: 99, padding: String::new() }).await.unwrap();
    let seen = |kind: &'static str, id: &'static str| {
        let ctx = ctx.clone();
        async move { ctx.table::<Seen>().get(&Seen::key(&kind.to_owned(), &id.to_owned())).await.unwrap().map(|d| d.count) }
    };
    // the emulator backs off redeliveries by a second or two
    let started = std::time::Instant::now();
    while seen("attempt", "broken").await < Some(3) && started.elapsed() < Duration::from_secs(60) {
        h.drain().await.unwrap();
    }
    h.drain().await.unwrap(); // a fourth attempt would show up here
    assert_eq!(seen("message", "flaky").await, Some(1), "a message that failed once was not retried");
    assert_eq!(seen("attempt", "broken").await, Some(3), "a failing message must be attempted max_attempts (3) times");
    assert_eq!(seen("message", "broken").await, None);
    // the dead-letter topic received it
    let dlq_sub = h.bindings.dead_letter("rn-ping").unwrap().replace("/topics/", "/subscriptions/");
    let out = h
        .rest
        .post(&format!("{}/v1/{dlq_sub}:pull", h.bindings.endpoints.pubsub), &serde_json::json!({ "maxMessages": 10, "returnImmediately": true }))
        .await
        .unwrap();
    let msgs = out["receivedMessages"].as_array().cloned().unwrap_or_default();
    assert_eq!(msgs.len(), 1, "dead-letter subscription holds {msgs:?}");
}

static ORDER: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
static FAILED_ONCE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[rondine::on_change]
async fn record_order(_ctx: Ctx, change: rondine::Change<Item>) -> Result<()> {
    let label = match change {
        rondine::Change::Upsert(doc) => format!("{}:{}", doc.group, doc.note),
        rondine::Change::Delete(key) => format!("{}:deleted", key.partition_key()),
    };
    if label == "p1:v3" && !FAILED_ONCE.swap(true, std::sync::atomic::Ordering::SeqCst) {
        return Err(rondine::Error::unavailable("planned failure"));
    }
    ORDER.lock().unwrap().push(label);
    Ok(())
}

/// Changes are delivered in commit order per partition, also when a handler fails midway
/// (the failed change and everything after it are retried, nothing is skipped or reordered).
#[tokio::test(flavor = "multi_thread")]
async fn change_feed_is_ordered_per_partition_emulators() {
    if !enabled() {
        return;
    }
    let app = App::new("ordering").tables(rondine::tables![Item]).on_change(record_order);
    let h = harness(app).await;
    let t = h.ctx().table::<Item>();
    let mut a = Item::new("p1", "a", "red", 1);
    let mut b = Item::new("p2", "b", "red", 1);
    for i in 1..=6 {
        a.note = format!("v{i}");
        b.note = format!("v{i}");
        t.put(&a).await.unwrap();
        t.put(&b).await.unwrap();
    }
    t.delete(&a.key()).await.unwrap();
    let started = std::time::Instant::now();
    while ORDER.lock().unwrap().len() < 13 && started.elapsed() < Duration::from_secs(60) {
        h.drain().await.unwrap();
    }
    let seen = ORDER.lock().unwrap().clone();
    for p in ["p1", "p2"] {
        let got: Vec<&str> = seen.iter().filter(|s| s.starts_with(p)).map(|s| &s[3..]).collect();
        let mut want: Vec<String> = (1..=6).map(|i| format!("v{i}")).collect();
        if p == "p1" {
            want.push("deleted".into());
        }
        assert_eq!(got, want, "partition {p} saw {seen:?}");
    }
    assert!(FAILED_ONCE.load(std::sync::atomic::Ordering::SeqCst));
}

/// Concurrent read-modify-writes on one document all land (Firestore preconditions plus
/// `Table::update`'s retries), and inserts race correctly.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_writes_emulators() {
    if !enabled() {
        return;
    }
    let h = harness(rondine_conformance::app()).await;
    let t = h.ctx().table::<Item>();
    t.insert(&Item::new("g", "counter", "red", 0)).await.unwrap();
    let key = Item::key(&"g".into(), &"counter".into());
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let t = h.ctx().table::<Item>();
            let key = Item::key(&"g".into(), &"counter".into());
            tokio::spawn(async move { t.update(&key, |i| i.rank += 1).await.map(|_| ()) })
        })
        .collect();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    assert_eq!(t.get(&key).await.unwrap().unwrap().rank, 8);
    let racers: Vec<_> = (0..6)
        .map(|_| {
            let t = h.ctx().table::<Item>();
            tokio::spawn(async move { t.insert(&Item::new("g", "once", "red", 0)).await })
        })
        .collect();
    let mut ok = 0;
    for r in racers {
        match r.await.unwrap() {
            Ok(_) => ok += 1,
            Err(e) => assert_eq!(e.kind(), rondine::ErrorKind::Conflict, "{e}"),
        }
    }
    assert_eq!(ok, 1, "exactly one insert wins");
}

/// The presigned GET is a plain GET that downloads the blob (fake-gcs does not check the
/// signature, so this checks the URL shape, not the signature; signatures are checked in
/// tests/events_auth.rs).
#[tokio::test(flavor = "multi_thread")]
async fn presigned_get_downloads_emulators() {
    if !enabled() {
        return;
    }
    let h = harness(rondine_conformance::app()).await;
    let files = h.ctx().bucket::<rondine_conformance::Files>();
    let r = files.put("dir/hello world.txt", "hi there").content_type("text/plain").await.unwrap();
    let url = files.presign_get(&r, Duration::from_secs(60)).await.unwrap();
    assert!(url.contains("X-Goog-Signature="), "{url}");
    let body = reqwest_get(&url).await;
    assert_eq!(body, "hi there");
}

/// A presigned GET honours a `Range` header the client adds (only `host` is signed), and a
/// range of an empty blob is `Invalid`.
#[tokio::test(flavor = "multi_thread")]
async fn ranges_emulators() {
    if !enabled() {
        return;
    }
    let h = harness(rondine_conformance::app()).await;
    let files = h.ctx().bucket::<rondine_conformance::Files>();
    let r = files.put("ranges/abc.txt", "abcdefghij").await.unwrap();
    let url = files.presign_get(&r, Duration::from_secs(60)).await.unwrap();
    let (status, body) = raw_get(&url, &["Range: bytes=2-4"]).await;
    assert!(status.starts_with("HTTP/1.1 206"), "{status}");
    assert_eq!(body, "cde");
    files.put("ranges/empty", Vec::<u8>::new()).await.unwrap();
    let e = files.get_last("ranges/empty", 3).await.unwrap_err();
    assert_eq!(e.kind(), rondine::ErrorKind::Invalid, "{e}");
    let e = files.get_range("ranges/empty", 0..3).await.unwrap_err();
    assert_eq!(e.kind(), rondine::ErrorKind::Invalid, "{e}");
}

async fn reqwest_get(url: &str) -> String {
    // a bare HTTP/1.1 GET with no headers beyond Host, like a browser following a redirect
    let (status, body) = raw_get(url, &[]).await;
    assert!(status.starts_with("HTTP/1.1 200"), "{status}");
    body
}

/// A bare HTTP/1.1 GET with these extra header lines: the status line and the body.
async fn raw_get(url: &str, headers: &[&str]) -> (String, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let rest = url.strip_prefix("http://").expect("emulator URL");
    let (host, path) = rest.split_once('/').unwrap();
    let mut s = tokio::net::TcpStream::connect(host).await.unwrap();
    let extra: String = headers.iter().map(|h| format!("{h}\r\n")).collect();
    s.write_all(format!("GET /{path} HTTP/1.1\r\nHost: {host}\r\n{extra}Connection: close\r\n\r\n").as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    let status = out.lines().next().unwrap_or_default().to_owned();
    (status, out.split("\r\n\r\n").nth(1).unwrap_or_default().to_owned())
}

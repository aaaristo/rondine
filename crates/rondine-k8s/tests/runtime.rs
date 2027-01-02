//! The conformance suite on what runs in an app's pods, without Kubernetes: with PostgreSQL through PgBouncer and a storage with
//! the protocol of S3. Skipped unless all three are set:
//!
//! ```sh
//! RONDINE_TEST_POSTGRES=postgres://postgres:rondine@localhost:5432 RONDINE_TEST_PGBOUNCER=postgres://postgres:rondine@localhost:6432 \
//!     RONDINE_TEST_SEAWEEDFS=http://localhost:8333 cargo test -p rondine-k8s --all-features --test runtime -- --nocapture
//! ```

use async_trait::async_trait;
use rondine::http::{Method, RawRequest, StatusCode};
use rondine::prelude::*;
use rondine::schedule::Tick;
use rondine::{BlobRef, Platform};
use rondine_conformance::{Harness, HttpTrace};
use rondine_k8s::sign::{sign, Purpose, HEADER};
use rondine_k8s::{K8sPlatform, Service, Settings, SETTLE};
use rondine_postgres::Db;
use rondine_s3::{buckets, Storage};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

const KEY: &[u8] = b"the key of this app";

struct Servers {
    direct: String,
    bouncer: String,
    storage: Storage,
}

fn servers() -> Option<Servers> {
    let var = |name: &str| {
        let v = std::env::var(name).ok();
        if v.is_none() {
            eprintln!("skipped: set {name} to run");
        }
        v
    };
    let storage = Storage::new(var("RONDINE_TEST_SEAWEEDFS")?, "us-east-1", "rondine", "rondine-secret");
    Some(Servers { direct: var("RONDINE_TEST_POSTGRES")?, bouncer: var("RONDINE_TEST_PGBOUNCER")?, storage })
}

fn random() -> String {
    let mut b = [0u8; 6];
    getrandom::getrandom(&mut b).unwrap();
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// A database and buckets of its own.
async fn settings(s: &Servers, app: &App) -> (Settings, Db) {
    let name = format!("rn{}", random());
    Db::new(&format!("{}/postgres", s.direct), 1).unwrap().create_database(&name).await.unwrap();
    let client = s.storage.client();
    let mut names = HashMap::new();
    for b in app.bucket_descriptors() {
        let physical = format!("{name}-{}", b.name);
        buckets::create(&client, &physical).await.unwrap();
        buckets::ensure_cors(&client, &physical, &[rondine_conformance::ALLOWED_ORIGIN.to_owned()]).await.unwrap();
        names.insert(b.name.to_owned(), physical);
    }
    let secrets = std::env::temp_dir().join(&name);
    std::fs::create_dir_all(&secrets).unwrap();
    for (k, v) in rondine_conformance::SECRETS {
        std::fs::write(secrets.join(k), v).unwrap();
    }
    let settings = Settings { region: "here".into(), target: "k8s".into(), buckets: names, storage: Some(s.storage.clone()), key: KEY.into(), secrets, ..Default::default() };
    (settings, Db::new(&format!("{}/{name}", s.bouncer), 10).unwrap())
}

struct K8s {
    service: Service,
    db: Db,
    origin: String,
}

#[async_trait]
impl Harness for K8s {
    fn cloud(&self) -> Option<rondine::app::Cloud> {
        Some(rondine::app::Cloud::K8s)
    }
    fn ctx(&self) -> Ctx {
        self.service.ctx().clone()
    }
    async fn drain(&self) -> Result<()> {
        self.service.drain().await
    }
    async fn tick(&self, schedule: &str) -> Result<()> {
        let ctx = self.service.ctx();
        self.service.app().handle_tick(ctx, Tick::new(schedule.to_owned(), ctx.now())).await
    }
    fn advance(&self, d: Duration) -> bool {
        self.db.advance(d);
        true
    }
    /// Nobody tells the app: it looks itself.
    async fn uploaded(&self, _: &str, _: &str, _: u64) -> Result<()> {
        Ok(())
    }
    fn fetch_url(&self) -> Option<String> {
        Some(format!("{}/hello", self.origin))
    }
    async fn http(&self, req: RawRequest) -> Option<Result<HttpTrace>> {
        let started = Instant::now();
        // as every client sends it
        let res = self.service.handle(req.header("host", "app.example.com")).await;
        Some(rondine_conformance::trace(started, res).await)
    }
}

/// A server that answers with [`rondine_conformance::outside`]; returns its origin.
async fn outside_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let own = origin.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let own = own.clone();
            let answer = hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                let body = rondine_conformance::outside(&own, req.uri().path());
                async move { Ok::<_, std::convert::Infallible>(hyper::Response::new(http_body_util::Full::new(bytes::Bytes::from(body)))) }
            });
            tokio::spawn(hyper::server::conn::http1::Builder::new().serve_connection(hyper_util::rt::TokioIo::new(stream), answer));
        }
    });
    origin
}

async fn harness(app: App) -> K8s {
    let (mut settings, db) = settings(&servers().unwrap(), &app).await;
    // one that outlives the test that starts it: variables are the same for all
    static OUTSIDE: OnceLock<String> = OnceLock::new();
    let origin = OUTSIDE.get_or_init(|| {
        let (send, origin) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                send.send(outside_server().await).unwrap();
                std::future::pending::<()>().await
            })
        });
        let origin = origin.recv().unwrap();
        std::env::set_var(rondine::cors::ALLOWED_ORIGINS_VAR, rondine_conformance::ALLOWED_ORIGIN);
        std::env::set_var(rondine::sign_in::SIGN_IN_VAR, rondine_conformance::sign_in_setting(&origin));
        origin
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    settings.service_url = Some(format!("http://{}", listener.local_addr().unwrap()));
    let platform = K8sPlatform::new(settings, db.clone()).with_var_defaults(app.var_descriptors());
    let service = Service::new(app, platform, true);
    service.prepare().await.unwrap();
    // for the pieces of fan-outs
    tokio::spawn(service.clone().serve_until(listener, false, std::future::pending(), Duration::ZERO));
    K8s { service, db, origin: origin.clone() }
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance() {
    if servers().is_none() {
        return;
    }
    let report = rondine_conformance::run(harness).await;
    for name in &report.passed {
        eprintln!("conformance: passed {name}");
    }
    report.assert_all_passed();
    // containers for jobs come with step 11 of the design
    assert_eq!(report.skipped.iter().map(|s| s.0).collect::<Vec<_>>(), ["jobs"]);
}

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(queue = "slow")]
struct Slow;

#[derive(Bucket)]
#[bucket(name = "drop")]
struct Drop_;

static DONE: AtomicUsize = AtomicUsize::new(0);
static FILES: AtomicUsize = AtomicUsize::new(0);

#[on_message]
async fn slow(ctx: Ctx, _: Slow) -> Result<()> {
    ctx.sleep(Duration::from_secs(2)).await;
    DONE.fetch_add(1, SeqCst);
    Ok(())
}

#[on_upload(Drop_)]
async fn dropped(_: Ctx, _: BlobRef) -> Result<()> {
    FILES.fetch_add(1, SeqCst);
    Ok(())
}

/// The loop in `work`: it takes more at once when there is more, finds files, and ends what it has begun.
#[tokio::test(flavor = "multi_thread")]
async fn work_in_the_background() {
    let Some(s) = servers() else { return };
    let app = App::new("shop").queue::<Slow>().bucket::<Drop_>().on_message(slow).on_upload(dropped);
    let (settings, db) = settings(&s, &app).await;
    let service = Service::new(app, K8sPlatform::new(settings, db), true);
    service.prepare().await.unwrap();
    let ctx = service.ctx().clone();
    for _ in 0..40 {
        ctx.send(Slow).await.unwrap();
    }
    ctx.platform().blobs().put("drop", "a", "a".into(), None).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let started = Instant::now();
    let server = tokio::spawn(service.clone().serve_until(listener, true, async { drop(stopped.await) }, Duration::from_secs(30)));
    while DONE.load(SeqCst) < 40 || FILES.load(SeqCst) < 1 {
        assert!(started.elapsed() < Duration::from_secs(25), "{} messages and {} files", DONE.load(SeqCst), FILES.load(SeqCst));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // one after the other, they would take 80 seconds
    eprintln!("40 messages of 2 s took {:?}", started.elapsed());

    // it stops in the middle of one
    ctx.send(Slow).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(DONE.load(SeqCst), 40);
    stop.send(()).unwrap();
    server.await.unwrap();
    assert_eq!(DONE.load(SeqCst), 41, "what has begun goes on to its end");
    assert!(tokio::net::TcpStream::connect(address).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn only_who_has_the_key_may_ask() {
    let Some(s) = servers() else { return };
    let app = || App::new("shop").on_operation("ping", |_, v| async move { Ok(v) });
    let (settings, db) = settings(&s, &app()).await;
    let platform = K8sPlatform::new(settings, db);
    let now = platform.now();
    let service = Service::new(app(), platform, true);
    service.prepare().await.unwrap();
    let post = |path: &str, signature: Option<String>, body: &'static str| {
        let mut r = RawRequest::new(Method::POST, path);
        r.body = body.into();
        let r = match signature {
            Some(s) => r.header(HEADER, &s),
            None => r,
        };
        let service = service.clone();
        async move { service.handle(r).await.status }
    };
    let op = r#"{"name":"ping","input":1}"#;
    let all = [(rondine::fan_out::ROUTE, Purpose::Piece, StatusCode::OK), (rondine::operate::ROUTE, Purpose::Operate, StatusCode::OK), (SETTLE, Purpose::Settle, StatusCode::NO_CONTENT)];
    for (path, purpose, ok) in all {
        assert_eq!(post(path, Some(sign(KEY, purpose, op.as_bytes(), now)), op).await, ok, "{path}");
        assert_eq!(post(path, None, op).await, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(post(path, Some(sign(b"another", purpose, op.as_bytes(), now)), op).await, StatusCode::NOT_FOUND, "{path}");
        let other = if purpose == Purpose::Settle { Purpose::Piece } else { Purpose::Settle };
        assert_eq!(post(path, Some(sign(KEY, other, op.as_bytes(), now)), op).await, StatusCode::NOT_FOUND, "{path}");
    }
    assert_eq!(post("/_rondine/other", Some(sign(KEY, Purpose::Operate, b"", now)), "").await, StatusCode::NOT_FOUND);
}

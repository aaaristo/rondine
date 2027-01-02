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
use rondine_k8s::dispatcher::{Dispatcher, Entry};
use rondine_k8s::sign::{sign, waking, Purpose, HEADER};
use rondine_k8s::{K8sPlatform, Service, Settings, SETTLE};
use rondine_postgres::Db;
use rondine_s3::{buckets, Storage};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, OnceLock};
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
    let (settings, db, _) = named_settings(s, app).await;
    (settings, db)
}

/// The same, with the name of the database.
async fn named_settings(s: &Servers, app: &App) -> (Settings, Db, String) {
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
    (settings, Db::new(&format!("{}/{name}", s.bouncer), 10).unwrap(), name)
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
    let platform = K8sPlatform::new(settings, db.clone()).with_var_defaults(app.var_descriptors()).watching(&app);
    let service = Service::new(app, platform, true);
    service.prepare().await.unwrap();
    // for the pieces of fan-outs
    tokio::spawn(service.clone().serve_until(listener, std::future::pending(), Duration::ZERO));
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
struct Slow {
    name: String,
    ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "things", partition_key = id)]
struct Thing {
    id: String,
}

#[derive(Bucket)]
#[bucket(name = "drop")]
struct Drop_;

/// What the handlers of all tests have done, each test under names of its own.
static DONE: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());

fn did(what: &str) {
    *DONE.lock().unwrap().entry(what.to_owned()).or_default() += 1;
}

fn done(what: &str) -> usize {
    DONE.lock().unwrap().iter().filter(|(k, _)| k.starts_with(what)).map(|(_, n)| n).sum()
}

async fn until(what: &str, n: usize, seconds: u64) {
    let started = Instant::now();
    while done(what) < n {
        assert!(started.elapsed() < Duration::from_secs(seconds), "{what}: {} of {n}", done(what));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    eprintln!("{what}: {n} after {:?}", started.elapsed());
}

#[on_message]
async fn slow(ctx: Ctx, m: Slow) -> Result<()> {
    did(&format!("begun {}", m.name));
    ctx.sleep(Duration::from_millis(m.ms)).await;
    did(&m.name);
    Ok(())
}

#[on_change]
async fn changed(_: Ctx, c: Change<Thing>) -> Result<()> {
    if let Change::Upsert(t) = c {
        did(&t.id);
    }
    Ok(())
}

#[on_upload(Drop_)]
async fn dropped(_: Ctx, f: BlobRef) -> Result<()> {
    did(&f.key);
    Ok(())
}

#[schedule(cron = "* * * * *", run = once_globally)]
async fn minute(ctx: Ctx, _: Tick) -> Result<()> {
    did(&format!("minute of {}", ctx.platform().target()));
    Ok(())
}

fn shop() -> App {
    App::new("shop").tables(tables![Thing]).queue::<Slow>().bucket::<Drop_>().on_message(slow).on_change(changed).on_upload(dropped).schedule(minute)
}

/// A dispatcher at the same address each time.
struct Wakes {
    address: std::net::SocketAddr,
    running: Option<(Arc<Dispatcher>, tokio::task::JoinHandle<()>)>,
}

impl Wakes {
    async fn start(&mut self, every: Duration, entry: &Entry) {
        let listener = tokio::net::TcpListener::bind(self.address).await.unwrap();
        self.address = listener.local_addr().unwrap();
        let d = Arc::new(Dispatcher::new(every).unwrap());
        d.set([("shop-test-here".to_owned(), entry.clone())].into());
        self.running = Some((d.clone(), tokio::spawn(d.serve(listener, std::future::pending()))));
    }
    /// As when its process is killed.
    async fn kill(&mut self) {
        let (d, serves) = self.running.take().unwrap();
        d.set(Default::default());
        serves.abort();
        let _ = serves.await;
    }
}

/// An app that only works when somebody asks it to, a dispatcher, and the address of both.
struct Shop {
    service: Service,
    entry: Entry,
    wakes: Wakes,
    address: std::net::SocketAddr,
    /// The process of the app.
    pod: Option<(tokio::sync::oneshot::Sender<()>, tokio::task::JoinHandle<()>)>,
}

impl Shop {
    async fn new(s: &Servers, name: &str) -> Shop {
        let (mut settings, db, database) = named_settings(s, &shop()).await;
        let free = || std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let (address, at) = (free(), free());
        settings.target = name.to_owned();
        settings.tell = Some(format!("http://{at}/tell/shop-test-here"));
        let entry = Entry { database: format!("{}/{database}", s.direct), ca: None, key: waking(KEY), work: format!("http://{address}"), limit: 50 };
        let service = Service::new(shop(), K8sPlatform::new(settings, db).watching(&shop()), true);
        service.prepare().await.unwrap();
        Shop { service, entry, wakes: Wakes { address: at, running: None }, address, pod: None }
    }
    async fn wake(&mut self) {
        let listener = tokio::net::TcpListener::bind(self.address).await.unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let serve = self.service.clone().serve_until(listener, async { drop(stopped.await) }, Duration::from_secs(30));
        self.pod = Some((stop, tokio::spawn(serve)));
    }
    /// SIGTERM, and then the end.
    async fn sleep(&mut self) {
        let (stop, ends) = self.pod.take().unwrap();
        stop.send(()).unwrap();
        ends.await.unwrap();
    }
    async fn send(&self, name: String, ms: u64, delay: Duration) {
        self.service.ctx().send_delayed(Slow { name, ms }, delay).await.unwrap();
    }
}

const MINUTE: Duration = Duration::from_secs(60);

/// Everything that can happen reaches its handler, and quickly.
#[tokio::test(flavor = "multi_thread")]
async fn the_dispatcher_starts_all_work() {
    let Some(s) = servers() else { return };
    let mut shop = Shop::new(&s, "all").await;
    let ctx = shop.service.ctx().clone();
    shop.wake().await;
    shop.wakes.start(MINUTE, &shop.entry).await;
    // everything that the start left to do
    tokio::time::sleep(Duration::from_millis(500)).await;

    ctx.table::<Thing>().put(&Thing { id: "all-change".into() }).await.unwrap();
    until("all-change", 1, 2).await;
    shop.send("all-later".into(), 0, Duration::from_secs(2)).await;
    ctx.platform().blobs().put("drop", "all-file", "a".into(), None).await.unwrap();
    until("all-file", 1, 2).await;
    assert_eq!(done("all-later"), 0);
    until("all-later", 1, 3).await;
    until("minute of all", 1, 62).await;

    // one after the other, they would take 40 seconds
    for i in 0..80 {
        shop.send(format!("all-many-{i}"), 500, Duration::ZERO).await;
    }
    until("all-many", 80, 6).await;
    // and while others take long, there is room for more
    for i in 0..60 {
        shop.send(format!("all-long-{i}"), 3000, Duration::ZERO).await;
    }
    until("begun all-long", 40, 2).await;
    ctx.table::<Thing>().put(&Thing { id: "all-between".into() }).await.unwrap();
    until("all-between", 1, 2).await;
    until("all-long", 60, 9).await;
    assert_eq!((done("all-many"), done("all-long")), (80, 60), "nothing ran twice");

    // the pod stops in the middle of one
    shop.send("all-last".into(), 1500, Duration::ZERO).await;
    until("begun all-last", 1, 2).await;
    shop.sleep().await;
    assert_eq!(done("all-last"), 1, "what has begun goes on to its end");
    assert!(tokio::net::TcpStream::connect(shop.address).await.is_err());
    // and while there is no pod, and later again
    shop.send("all-again".into(), 0, Duration::ZERO).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    shop.wake().await;
    until("all-again", 1, 6).await;
}

/// The dispatcher dies while it has started work, and while there is more; afterwards there are two.
#[tokio::test(flavor = "multi_thread")]
async fn without_a_dispatcher_nothing_is_lost() {
    let Some(s) = servers() else { return };
    let mut shop = Shop::new(&s, "killed").await;
    shop.wake().await;
    shop.wakes.start(MINUTE, &shop.entry).await;
    for i in 0..60 {
        shop.send(format!("killed-{i}-"), 1000, Duration::ZERO).await;
    }
    until("begun killed", 40, 3).await;
    shop.wakes.kill().await;
    // those that have begun end, and nobody starts the others
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let first = done("killed");
    assert_eq!(first, done("begun killed"));
    assert!((40..60).contains(&first), "{first}");
    shop.send("killed-between-".into(), 0, Duration::ZERO).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(done("killed-between"), 0);

    // the app says it again until somebody hears it. Two at the same time do nothing twice
    shop.wakes.start(MINUTE, &shop.entry).await;
    let mut other = Wakes { address: "127.0.0.1:0".parse().unwrap(), running: None };
    other.start(MINUTE, &shop.entry).await;
    until("killed", 61, 10).await;
    for i in 0..100 {
        shop.send(format!("killed-two-{i}-"), 20, Duration::ZERO).await;
    }
    until("killed-two", 100, 5).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(DONE.lock().unwrap().iter().filter(|(k, _)| k.contains("killed")).all(|(_, n)| *n == 1));

    // a commit of which nobody hears, because the process dies right after it
    shop.sleep().await;
    shop.wakes.kill().await;
    other.kill().await;
    shop.wake().await;
    shop.wakes.start(Duration::from_secs(3), &shop.entry).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let silent = Db::new(&shop.entry.database, 1).unwrap();
    rondine::queue::QueueStore::send(&rondine_postgres::PgQueue::new(silent), "slow", serde_json::to_vec(&Slow { name: "killed-silent".into(), ms: 0 }).unwrap().into(), Duration::ZERO).await.unwrap();
    until("killed-silent", 1, 5).await;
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
    // the dispatcher has a key of its own, for one thing only
    let events = "/_rondine/events/message";
    let waking = waking(KEY);
    assert_eq!(post(events, Some(sign(KEY, Purpose::Work, b"", now)), "").await, StatusCode::NOT_FOUND);
    assert_eq!(post(events, Some(sign(waking.as_bytes(), Purpose::Work, b"", now)), "").await, StatusCode::SERVICE_UNAVAILABLE, "no server runs");
    assert_eq!(post("/_rondine/events/other", Some(sign(waking.as_bytes(), Purpose::Work, b"", now)), "").await, StatusCode::NOT_FOUND);
    assert_eq!(post(rondine::operate::ROUTE, Some(sign(waking.as_bytes(), Purpose::Operate, op.as_bytes(), now)), op).await, StatusCode::NOT_FOUND);
    assert_eq!(post("/_rondine/other", Some(sign(KEY, Purpose::Operate, b"", now)), "").await, StatusCode::NOT_FOUND);
}

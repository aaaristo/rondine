//! A Worker that runs the rondine conformance suite against the real Cloudflare runtime
//! adapter (Durable Objects, D1, R2, Queues) inside local workerd.
//!
//! It is the production entry point (`rondine_cloudflare::entry!`) for the conformance app,
//! plus a fetch hook with test routes:
//!
//! - `GET /__test/conformance`: runs every check, each harness in a fresh namespace, and
//!   returns the report as JSON.
//! - `GET /__test/presign`: writes a blob and returns a presigned GET and PUT.
//!
//! The outbound fetch check fetches the Worker's own `/rn/hello` (origin of the incoming
//! `/__test/conformance` request), so it never leaves the machine.
//! - `GET /__test/blob?key=..`: reads a blob back through the adapter.
//! - `GET /__test/send?ns=..&id=..&fail=..`: sends a conformance `Ping` in namespace `ns`.
//! - `GET /__test/seen?ns=..&kind=..&id=..`: what the conformance handlers recorded.
//! - `GET /__test/email?from=..`: sends an email with that setting through the binding, which local workerd only keeps.
//! - `GET /__test/stats?ns=..`: this isolate's queue delivery counters for `ns`.
//!
//! - `GET /__test/expiring`: writes a document with an index entry that expires a second later; with `?left`, says how many
//!   index rows it still has in D1.
//! - `GET /__test/sandbox`: the names of the hostile programs of `rondine-sandbox`; with `?name=..`, runs one.
//!
//! `drain` waits for real deliveries: it polls the outboxes of the partitions the harness
//! wrote to, and the isolate's queue delivery counters, until every sent message has been
//! handled once and every change has been delivered. Queue consumers run in this isolate
//! (local workerd runs one isolate per script); if they did not, drain would time out and
//! the check would fail.

use async_trait::async_trait;
use rondine::blob::{BlobStore, PresignMethod};
use rondine::entity::Meta;
use rondine::queue::QueueStore;
use rondine::schedule::Tick;
use rondine::store::{DocStore, QueryPage, QueryRequest, ReplicatedWrite, StoredDoc, WriteOp};
use rondine::{App, BoxFuture, Ctx, Error, Platform, Result, Timestamp};
use rondine_cloudflare::runtime::send::send;
use rondine_cloudflare::{delivery_stats, CloudflarePlatform, Hooked, Runtime};
use rondine_conformance::Harness;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use worker::{Env, Request, Response};

#[path = "../../../rondine-sandbox/tests/programs/mod.rs"]
mod programs;

rondine_cloudflare::entry!(rondine_conformance::app, fetch_hook = test_routes);

/// How long `drain` waits for deliveries before failing.
const DRAIN_TIMEOUT_MS: i64 = 60_000;

type Touched = Arc<Mutex<BTreeSet<(String, String)>>>;

/// Records the partitions written through the harness (to watch their outboxes).
struct TrackingDocs {
    inner: Arc<dyn DocStore>,
    touched: Touched,
}

impl TrackingDocs {
    fn touch(&self, table: &str, pk: &str) {
        self.touched.lock().unwrap().insert((table.to_owned(), pk.to_owned()));
    }
}

#[async_trait]
impl DocStore for TrackingDocs {
    async fn get(&self, table: &str, pk: &str, sk: &str) -> Result<Option<StoredDoc>> {
        self.inner.get(table, pk, sk).await
    }
    async fn write(&self, op: WriteOp) -> Result<Meta> {
        self.touch(&op.table, &op.pk);
        self.inner.write(op).await
    }
    async fn patch(&self, op: rondine::store::PatchOp) -> Result<StoredDoc> {
        self.touch(&op.table, &op.pk);
        self.inner.patch(op).await
    }
    async fn get_many(&self, table: &str, keys: &[(String, String)]) -> Result<Vec<Option<StoredDoc>>> {
        self.inner.get_many(table, keys).await
    }
    async fn batch(&self, ops: Vec<WriteOp>) -> Result<Vec<Meta>> {
        if let Some(o) = ops.first() {
            self.touch(&o.table, &o.pk);
        }
        self.inner.batch(ops).await
    }
    async fn query(&self, q: QueryRequest) -> Result<QueryPage> {
        self.inner.query(q).await
    }
    async fn apply_replicated(&self, w: ReplicatedWrite) -> Result<bool> {
        self.touch(&w.table, &w.pk);
        self.inner.apply_replicated(w).await
    }
}

/// Counts messages sent through the harness.
struct CountingQueues {
    inner: Arc<dyn QueueStore>,
    sent: Arc<AtomicU64>,
}

#[async_trait]
impl QueueStore for CountingQueues {
    async fn send(&self, queue: &str, body: rondine::http::Bytes, delay: Duration) -> Result<()> {
        self.inner.send(queue, body, delay).await?;
        self.sent.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// The adapter's platform with tracking stores.
struct TestPlatform {
    inner: Arc<CloudflarePlatform>,
    docs: Arc<TrackingDocs>,
    queues: Arc<CountingQueues>,
}

impl Platform for TestPlatform {
    fn docs(&self) -> Arc<dyn DocStore> {
        self.docs.clone()
    }
    fn fetch(&self, req: rondine::fetch::FetchRequest) -> BoxFuture<'static, Result<rondine::fetch::FetchResponse>> {
        self.inner.fetch(req)
    }
    fn fetch_stream(&self, req: rondine::fetch::FetchRequest) -> BoxFuture<'static, Result<rondine::fetch::FetchStream>> {
        self.inner.fetch_stream(req)
    }
    fn run_piece(&self, call: rondine::fan_out::PieceCall) -> BoxFuture<'static, rondine::fan_out::Outcome> {
        self.inner.run_piece(call)
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        self.inner.blobs()
    }
    fn queues(&self) -> Arc<dyn QueueStore> {
        self.queues.clone()
    }
    fn region(&self) -> &str {
        self.inner.region()
    }
    fn target(&self) -> &str {
        self.inner.target()
    }
    fn now(&self) -> Timestamp {
        self.inner.now()
    }
    fn random_u128(&self) -> u128 {
        self.inner.random_u128()
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        self.inner.sleep(d)
    }
    fn var(&self, name: &str) -> Option<String> {
        self.inner.var(name)
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        self.inner.secret(name)
    }
}

struct CfHarness {
    app: Arc<App>,
    ctx: Ctx,
    platform: Arc<CloudflarePlatform>,
    namespace: String,
    touched: Touched,
    sent: Arc<AtomicU64>,
    /// The Worker's own origin, for the outbound fetch check.
    origin: String,
}

impl CfHarness {
    fn new(app: App, base: &CloudflarePlatform, origin: &str) -> Self {
        let namespace = format!("t{:08x}-", base.random_u128() as u32);
        let platform = Arc::new(base.with_namespace(&namespace));
        let touched: Touched = Arc::default();
        let sent = Arc::new(AtomicU64::new(0));
        let test = TestPlatform {
            docs: Arc::new(TrackingDocs { inner: platform.docs(), touched: touched.clone() }),
            queues: Arc::new(CountingQueues { inner: platform.queues(), sent: sent.clone() }),
            inner: platform.clone(),
        };
        CfHarness { app: Arc::new(app), ctx: Ctx::new(Arc::new(test)), platform, namespace, touched, sent, origin: origin.to_owned() }
    }

    /// What is still undelivered: changes in the watched outboxes, and messages sent but not
    /// yet handled once.
    async fn pending(&self) -> Result<(u64, u64)> {
        let partitions: Vec<(String, String)> = self.touched.lock().unwrap().iter().cloned().collect();
        let docs = self.platform.partition_docs().clone();
        let changes = send(async move {
            let mut n = 0;
            for (table, pk) in partitions {
                n += docs.pending_changes(&table, &pk).await?;
            }
            Ok::<u64, Error>(n)
        })
        .await?;
        let settled = delivery_stats(&self.namespace).settled();
        Ok((changes, self.sent.load(Ordering::SeqCst).saturating_sub(settled)))
    }
}

#[async_trait]
impl Harness for CfHarness {
    fn cloud(&self) -> Option<rondine::app::Cloud> {
        Some(rondine::app::Cloud::Cloudflare)
    }
    fn ctx(&self) -> Ctx {
        self.ctx.clone()
    }

    async fn drain(&self) -> Result<()> {
        let start = self.platform.now();
        loop {
            let (changes, messages) = self.pending().await?;
            if changes == 0 && messages == 0 {
                return Ok(());
            }
            if self.platform.now().millis_since(start) > DRAIN_TIMEOUT_MS {
                return Err(Error::unavailable(format!(
                    "drain timed out: {changes} change(s) and {messages} message(s) still undelivered"
                )));
            }
            self.platform.sleep(Duration::from_millis(200)).await;
        }
    }

    async fn tick(&self, schedule: &str) -> Result<()> {
        self.app.handle_tick(&self.ctx, Tick::new(schedule.to_owned(), self.ctx.now())).await
    }

    fn advance(&self, _: Duration) -> bool {
        false // the Workers clock is real
    }

    async fn uploaded(&self, bucket: &str, key: &str, size: u64) -> Result<()> {
        let physical = self.platform.bindings().upload_buckets.iter().find(|(_, b)| *b == bucket).map(|(p, _)| p.clone());
        let event = serde_json::json!({ "action": "PutObject", "bucket": physical, "object": { "key": key, "size": size } });
        self.ctx().platform().queues().send(rondine::arrivals::QUEUE, event.to_string().into(), Duration::ZERO).await
    }

    fn fetch_url(&self) -> Option<String> {
        // the app's own route, through workerd's real outbound `fetch`
        Some(format!("{}/rn/hello", self.origin))
    }
}

fn json(v: &serde_json::Value) -> worker::Result<Hooked> {
    Ok(Hooked::Response(Response::from_json(v)?))
}

fn query(url: &worker::Url, name: &str) -> String {
    url.query_pairs().find(|(k, _)| k == name).map(|(_, v)| v.into_owned()).unwrap_or_default()
}

async fn test_routes(rt: &Rc<Runtime>, req: Request, env: Env) -> worker::Result<Hooked> {
    let url = req.url()?;
    if !url.path().starts_with("/__test/") {
        return Ok(Hooked::Pass(req));
    }
    let origin = url.origin().ascii_serialization();
    let base = rt.platform(env.clone()).map_err(|e| worker::Error::RustError(e.to_string()))?.with_request_origin(&origin);
    match url.path() {
        "/__test/conformance" => {
            let report = rondine_conformance::run(|app| {
                let h = CfHarness::new(app, &base, &origin);
                async move { h }
            })
            .await;
            json(&serde_json::json!({
                "passed": report.passed,
                "skipped": report.skipped,
                "failed": report.failed,
            }))
        }
        "/__test/presign" => {
            let blobs = base.blobs();
            let r = async {
                blobs.put("rn-files", "demo/hello.txt", "hello presigned".into(), Some("text/plain".into())).await?;
                let get = blobs.presign("rn-files", "demo/hello.txt", PresignMethod::Get, Duration::from_secs(300)).await?;
                let put = blobs.presign("rn-files", "demo/upload.bin", PresignMethod::Put, Duration::from_secs(300)).await?;
                Ok::<_, Error>(serde_json::json!({ "get": get, "put": put }))
            }
            .await;
            match r {
                Ok(v) => json(&v),
                Err(e) => Ok(Hooked::Response(Response::error(e.to_string(), 500)?)),
            }
        }
        "/__test/blob" => {
            let key = url.query_pairs().find(|(k, _)| k == "key").map(|(_, v)| v.into_owned()).unwrap_or_default();
            match base.blobs().get("rn-files", &key).await {
                Ok(Some(b)) => json(&serde_json::json!({
                    "body": String::from_utf8_lossy(&b.bytes),
                    "content_type": b.content_type,
                })),
                Ok(None) => Ok(Hooked::Response(Response::error("no such blob", 404)?)),
                Err(e) => Ok(Hooked::Response(Response::error(e.to_string(), 500)?)),
            }
        }
        "/__test/send" => {
            // a Ping through the real queue, in the namespace `ns`
            let ns = query(&url, "ns");
            let ping = rondine_conformance::Ping {
                id: query(&url, "id"),
                fail_times: query(&url, "fail").parse().unwrap_or(0),
                padding: String::new(),
            };
            let ctx = Ctx::new(Arc::new(base.with_namespace(&ns)));
            match ctx.send(ping).await {
                Ok(()) => json(&serde_json::json!({ "sent": true })),
                Err(e) => Ok(Hooked::Response(Response::error(e.to_string(), 500)?)),
            }
        }
        "/__test/seen" => {
            // what the conformance handlers recorded in namespace `ns`
            let ctx = Ctx::new(Arc::new(base.with_namespace(&query(&url, "ns"))));
            let key = rondine_conformance::Seen::key(&query(&url, "kind"), &query(&url, "id"));
            match ctx.table::<rondine_conformance::Seen>().get(&key).await {
                Ok(d) => json(&serde_json::json!({ "count": d.map(|d| d.count) })),
                Err(e) => Ok(Hooked::Response(Response::error(e.to_string(), 500)?)),
            }
        }
        "/__test/email" => {
            use rondine_email::prelude::*;
            let mailer = if query(&url, "mailer") == "other" { Mailer::new("other") } else { Mailer::new("receipts") };
            let email = Ctx::new(Arc::new(base)).email(mailer).to(("Ada", "ada@example.com")).cc("bob@example.com").reply_to(("Help", "help@acme.com"));
            let email = email.subject("Your receipt").text("Thank you").html("<img src=\"cid:logo\">").attach(Attachment::new("logo.png", "image/png", "PNG").inline("logo"));
            match email.send().await {
                Ok(sent) => json(&serde_json::json!({ "message": sent.message })),
                Err(e) => json(&serde_json::json!({ "kind": format!("{:?}", e.kind()), "error": e.message() })),
            }
        }
        "/__test/expiring" => {
            let index = base.bindings().index.clone().expect("a D1 binding");
            if url.query_pairs().any(|(k, _)| k == "left") {
                let rows = env.d1(&index)?.prepare("SELECT count(*) AS n FROM rn_index WHERE pk = 'expiring'").first::<i64>(Some("n")).await?;
                return json(&serde_json::json!({ "left": rows }));
            }
            let ctx = Ctx::new(Arc::new(base));
            let mut item = rondine_conformance::Item::new("expiring", "one", "red", 1);
            item.expires_at = Some(Timestamp::from_millis(ctx.now().as_millis() + 1000));
            match ctx.table::<rondine_conformance::Item>().put(&item).await {
                Ok(_) => json(&serde_json::json!({ "written": true })),
                Err(e) => Ok(Hooked::Response(Response::error(e.to_string(), 500)?)),
            }
        }
        "/__test/stats" => {
            let s = delivery_stats(&query(&url, "ns"));
            json(&serde_json::json!({ "acked": s.acked, "retried": s.retried, "dead_lettered": s.dead_lettered }))
        }
        "/__test/sandbox" => {
            let name = query(&url, "name");
            if name.is_empty() {
                return json(&programs::programs().into_iter().map(|p| p.0).collect());
            }
            let ctx = Ctx::new(Arc::new(base));
            json(&serde_json::json!({ "wrong": programs::check(&ctx, &name).await.err() }))
        }
        _ => Ok(Hooked::Response(Response::error("no such test route", 404)?)),
    }
}

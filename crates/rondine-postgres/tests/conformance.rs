//! The conformance suite on PostgreSQL, through PgBouncer; see `common` for the servers. Files stay with the local runtime.

mod common;

use async_trait::async_trait;
use rondine::arrivals::{message, QUEUE};
use rondine::http::RawRequest;
use rondine::schedule::Tick;
use rondine::{App, BlobRef, Ctx, Result};
use rondine_conformance::{Harness, HttpTrace};
use rondine_fetch::server::Stop;
use rondine_local::LocalRuntime;
use rondine_postgres::{Db, PgDocs, Worker};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Postgres {
    app: Arc<App>,
    ctx: Ctx,
    db: Db,
    docs: Arc<PgDocs>,
    worker: Worker,
    /// Of the local runtime, which has the files.
    origin: String,
}

#[async_trait]
impl Harness for Postgres {
    fn ctx(&self) -> Ctx {
        self.ctx.clone()
    }
    async fn drain(&self) -> Result<()> {
        self.worker.drain(&Stop::never()).await?;
        while self.docs.purge_expired(1000).await? > 0 {}
        Ok(())
    }
    async fn tick(&self, schedule: &str) -> Result<()> {
        self.app.handle_tick(&self.ctx, Tick::new(schedule.to_owned(), self.ctx.now())).await
    }
    fn advance(&self, d: Duration) -> bool {
        self.db.advance(d);
        true
    }
    async fn uploaded(&self, bucket: &str, key: &str, _: u64) -> Result<()> {
        let file = BlobRef { bucket: bucket.to_owned(), key: key.to_owned() };
        self.ctx.platform().queues().send(QUEUE, message(&[file]), Duration::ZERO).await
    }
    fn fetch_url(&self) -> Option<String> {
        Some(format!("{}/rn/hello", self.origin))
    }
    async fn http(&self, req: RawRequest) -> Option<Result<HttpTrace>> {
        let started = Instant::now();
        // as every client sends it
        let res = self.app.handle_http(&self.ctx, req.header("host", "app.example.com")).await;
        Some(rondine_conformance::trace(started, res).await)
    }
}

/// A server that answers with [`rondine_conformance::outside`]; returns its origin.
async fn outside_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("listen");
    let origin = format!("http://{}", listener.local_addr().expect("address"));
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

async fn harness(app: App) -> Postgres {
    let db = common::database().await.expect("checked before").open().await;
    let local = LocalRuntime::builder(rondine_conformance::app())
        .secret(rondine_conformance::SECRET_NAME, rondine_conformance::SECRET_VALUE)
        .var(rondine::cors::ALLOWED_ORIGINS_VAR, rondine_conformance::ALLOWED_ORIGIN)
        .var(rondine::sign_in::SIGN_IN_VAR, rondine_conformance::sign_in_setting(&outside_server().await))
        .build()
        .expect("valid app");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("listen");
    let origin = format!("http://{}", listener.local_addr().expect("address"));
    let server = local.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
    tokio::task::yield_now().await; // the server starts, and presigned URLs get its address

    let app = Arc::new(app);
    let (ctx, docs) = common::platform(&db, &app, local.ctx());
    let worker = Worker::new(app.clone(), ctx.clone(), db.clone(), true);
    worker.announce().await.expect("the handlers");
    Postgres { app, ctx, db, docs, worker, origin }
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance() {
    if common::database().await.is_none() {
        return;
    }
    let report = rondine_conformance::run(harness).await;
    for name in &report.passed {
        eprintln!("conformance: passed {name}");
    }
    report.assert_all_passed();
    // containers are the target's business, not the database's
    assert_eq!(report.skipped.iter().map(|s| s.0).collect::<Vec<_>>(), ["jobs"]);
}

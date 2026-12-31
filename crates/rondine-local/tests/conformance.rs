use async_trait::async_trait;
use rondine::http::RawRequest;
use rondine::{App, Ctx, Error, Result, Timestamp};
use rondine_conformance::{Harness, HttpTrace};
use rondine_local::LocalRuntime;
use http_body_util::BodyExt;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// The runtime, and the address its HTTP server listens on.
struct Local(LocalRuntime, SocketAddr);

impl Local {
    async fn new(rt: LocalRuntime) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("listen");
        let addr = listener.local_addr().expect("address");
        let server = rt.clone();
        tokio::spawn(async move { server.serve_listener(listener).await });
        tokio::task::yield_now().await; // the server starts, and presigned URLs get its address
        Local(rt, addr)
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

/// One request over a real TCP connection, recording when each body frame arrives.
async fn send(addr: SocketAddr, req: RawRequest) -> Result<HttpTrace> {
    let io = |e: &dyn std::fmt::Display| Error::unavailable(e.to_string());
    let stream = tokio::net::TcpStream::connect(addr).await.map_err(|e| io(&e))?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream)).await.map_err(|e| io(&e))?;
    tokio::spawn(conn);
    let uri = match &req.query {
        Some(q) => format!("{}?{q}", req.path),
        None => req.path.clone(),
    };
    let mut builder = hyper::Request::builder().method(req.method.clone()).uri(uri).header("host", addr.to_string());
    for (k, v) in &req.headers {
        builder = builder.header(k, v);
    }
    let request = builder.body(http_body_util::Full::new(req.body.clone())).map_err(|e| io(&e))?;
    let started = Instant::now();
    let res = sender.send_request(request).await.map_err(|e| io(&e))?;
    let (parts, mut body) = res.into_parts();
    let mut chunks = Vec::new();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.map_err(|e| io(&e))?.into_data() {
            chunks.push((started.elapsed(), data));
        }
    }
    Ok(HttpTrace { status: parts.status, headers: parts.headers, chunks })
}

#[async_trait]
impl Harness for Local {
    fn ctx(&self) -> Ctx {
        self.0.ctx().clone()
    }
    async fn drain(&self) -> Result<()> {
        self.0.drain().await.map(|_| ())
    }
    async fn tick(&self, schedule: &str) -> Result<()> {
        self.0.tick(schedule).await
    }
    fn advance(&self, d: Duration) -> bool {
        self.0.advance(d);
        true
    }
    async fn http(&self, req: RawRequest) -> Option<Result<HttpTrace>> {
        Some(send(self.1, req).await)
    }
    fn fetch_url(&self) -> Option<String> {
        Some(format!("http://{}/rn/hello", self.1))
    }
}

fn start() -> Timestamp {
    Timestamp::from_millis(1_798_156_800_000) // 2026-12-25T00:00:00Z
}

#[tokio::test]
async fn conformance_in_memory() {
    let report = rondine_conformance::run(|app: App| async move {
        Local::new(
            LocalRuntime::builder(app)
                .manual_clock(start())
                .secret(rondine_conformance::SECRET_NAME, rondine_conformance::SECRET_VALUE)
                .var(rondine::cors::ALLOWED_ORIGINS_VAR, rondine_conformance::ALLOWED_ORIGIN)
                .var(rondine::sign_in::SIGN_IN_VAR, rondine_conformance::sign_in_setting(&outside_server().await))
                .build()
                .expect("valid app"),
        )
        .await
    })
    .await;
    report.assert_all_passed();
    assert!(report.skipped.is_empty());
}

#[tokio::test]
async fn conformance_on_disk() {
    let base = std::env::temp_dir().join(format!("rondine-conformance-{}", std::process::id()));
    let counter = std::sync::atomic::AtomicUsize::new(0);
    let report = rondine_conformance::run(|app: App| {
        let dir = base.join(counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst).to_string());
        // on disk, the secret comes from a secrets file, as `rondine secret set` writes it
        std::fs::create_dir_all(&dir).expect("data dir");
        let secrets = dir.join("secrets.json");
        std::fs::write(
            &secrets,
            serde_json::json!({ rondine_conformance::SECRET_NAME: rondine_conformance::SECRET_VALUE }).to_string(),
        )
        .expect("secrets file");
        async move {
            let sign_in = rondine_conformance::sign_in_setting(&outside_server().await);
            Local::new(LocalRuntime::builder(app).data_dir(dir).secrets_file(secrets).var(rondine::cors::ALLOWED_ORIGINS_VAR, rondine_conformance::ALLOWED_ORIGIN).var(rondine::sign_in::SIGN_IN_VAR, sign_in).manual_clock(start()).build().expect("valid app"))
                .await
        }
    })
    .await;
    let _ = std::fs::remove_dir_all(&base);
    report.assert_all_passed();
}

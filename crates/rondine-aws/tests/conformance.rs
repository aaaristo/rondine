//! The conformance suite against LocalStack. Run with
//! `RONDINE_TEST_LOCALSTACK=http://localhost:4566 cargo test -p rondine-aws`.
//! Without that variable the test is skipped. It never uses real AWS credentials.

mod common;

use async_trait::async_trait;
use aws_config::{BehaviorVersion, Region};
use rondine::schedule::Tick;
use rondine::{App, Ctx, Result};
use rondine_aws::provision::{ensure_retention, retention, bucket_cors, ensure_bucket, ensure_bucket_cors, ensure_queue, ensure_table, ensure_upload_queue, ensure_upload_rules, ManifestSpec, Tags};
use rondine_aws::pump::Pump;
use rondine_aws::{AwsPlatform, Bindings};
use rondine::http::RawRequest;
use rondine_conformance::{Harness, HttpTrace};
use std::sync::Arc;
use std::time::Duration;

struct Aws {
    app: Arc<App>,
    ctx: Ctx,
    pump: Pump,
    /// Served by [`outside_server`].
    hello_url: String,
}

#[async_trait]
impl Harness for Aws {
    fn cloud(&self) -> Option<rondine::app::Cloud> {
        Some(rondine::app::Cloud::Aws)
    }
    fn ctx(&self) -> Ctx {
        self.ctx.clone()
    }
    async fn drain(&self) -> Result<()> {
        self.pump.drain().await
    }
    async fn tick(&self, schedule: &str) -> Result<()> {
        self.app.handle_tick(&self.ctx, Tick::new(schedule.to_owned(), self.ctx.now())).await
    }
    fn advance(&self, _: Duration) -> bool {
        false // real clock
    }
    fn fetch_url(&self) -> Option<String> {
        Some(self.hello_url.clone())
    }
    /// A function URL event through the Lambda entry point, answered in streaming mode.
    async fn http(&self, req: RawRequest) -> Option<Result<HttpTrace>> {
        // as every client sends it
        Some(function_url(&self.app, &self.ctx, req.header("host", "app.example.com")).await)
    }
}

async fn function_url(app: &App, ctx: &Ctx, req: RawRequest) -> Result<HttpTrace> {
    use futures::StreamExt;
    let headers: serde_json::Map<String, serde_json::Value> =
        req.headers.iter().filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.into()))).collect();
    let event = serde_json::json!({
        "requestContext": { "http": { "method": req.method.as_str() } },
        "rawPath": req.path,
        "rawQueryString": req.query.clone().unwrap_or_default(),
        "headers": headers,
        "body": String::from_utf8_lossy(&req.body),
        "isBase64Encoded": false,
    });
    let bindings = Bindings::from_env();
    let started = std::time::Instant::now();
    let out = rondine_aws::lambda::invoke(app, ctx, &bindings, None, event).await.map_err(|e| rondine::Error::internal(e.to_string()))?;
    let lambda_runtime::FunctionResponse::StreamingResponse(mut res) = out else {
        return Err(rondine::Error::internal("a function URL request must be answered in streaming mode"));
    };
    let mut chunks = Vec::new();
    while let Some(chunk) = res.stream.next().await {
        chunks.push((started.elapsed(), chunk.map_err(|e| rondine::Error::internal(e.to_string()))?));
    }
    Ok(HttpTrace { status: res.metadata_prelude.status_code, headers: res.metadata_prelude.headers, chunks })
}

/// A tiny HTTP server on a free local port that answers with [`rondine_conformance::outside`]. It lives as long as the
/// test's runtime. Returns its origin.
async fn outside_server() -> String {
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind the server");
    let addr = listener.local_addr().expect("server address");
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| async move {
                    let body = http_body_util::Full::new(bytes::Bytes::from(rondine_conformance::outside(&format!("http://{addr}"), req.uri().path())));
                    hyper::Response::builder().header("content-type", "application/json").body(body)
                });
                let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
            });
        }
    });
    format!("http://{addr}")
}

async fn sdk(endpoint: &str) -> aws_config::SdkConfig {
    aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(aws_sdk_dynamodb::config::Credentials::new("test", "test", None, None, "localstack"))
        .endpoint_url(endpoint)
        .load()
        .await
}

fn random_prefix() -> String {
    let mut b = [0u8; 4];
    getrandom::getrandom(&mut b).unwrap();
    format!("rn{}-", b.iter().map(|x| format!("{x:02x}")).collect::<String>())
}

async fn harness(endpoint: String, app: App) -> Aws {
    let sdk = sdk(&endpoint).await;
    let prefix = random_prefix();
    let tags = Tags { app: app.name().to_owned(), env: "test".into(), target: "localstack".into() };
    let ddb = aws_sdk_dynamodb::Client::new(&sdk);
    let s3 = aws_sdk_s3::Client::from_conf(aws_sdk_s3::config::Builder::from(&sdk).force_path_style(true).build());
    let sqs = aws_sdk_sqs::Client::new(&sdk);
    let spec = ManifestSpec::from_manifest(&app.manifest()).expect("manifest");
    for t in &spec.tables {
        ensure_table(&ddb, &format!("{prefix}{}", t.name), t, &tags).await.expect("create table");
    }
    for b in app.bucket_descriptors() {
        let physical = format!("{prefix}{}", b.name);
        ensure_bucket(&s3, &physical, b.name, "us-east-1", &tags).await.expect("create bucket");
        // the browser rule is set, changed only when needed, and removed again
        let site = [rondine_conformance::ALLOWED_ORIGIN.to_owned()];
        for origins in [&[][..], &site[..], &site[..], &[][..]] {
            ensure_bucket_cors(&s3, &physical, origins).await.expect("bucket CORS");
            let rules = bucket_cors(&s3, &physical).await.expect("read bucket CORS");
            assert_eq!(rules.iter().flat_map(|r| r.allowed_origins()).collect::<Vec<_>>(), origins.iter().collect::<Vec<_>>());
        }
    }
    let mut queue_urls = Vec::new();
    for q in app.queue_descriptors() {
        let url = ensure_queue(&sqs, &format!("{prefix}{}", q.name), q.name, q.max_attempts, &tags).await.expect("create queue");
        queue_urls.push((q.name, url));
    }
    // LocalStack reports new files itself; every call has the same outcome when repeated
    let (_, uploads) = queue_urls.iter().find(|(n, _)| *n == rondine::arrivals::QUEUE).expect("the queue for new files");
    let files = format!("{prefix}rn-files");
    let queue = format!("arn:aws:sqs:us-east-1:000000000000:{prefix}{}", rondine::arrivals::QUEUE);
    let handlers: Vec<_> = spec.upload_handlers.iter().collect();
    for _ in 0..2 {
        ensure_upload_queue(&sqs, uploads, &queue, std::slice::from_ref(&files), "000000000000").await.expect("queue policy");
    }
    assert!(ensure_upload_rules(&s3, &files, &handlers, &queue, true).await.expect("compare rules"));
    assert!(ensure_upload_rules(&s3, &files, &handlers, &queue, false).await.expect("set rules"));
    assert!(!ensure_upload_rules(&s3, &files, &handlers, &queue, false).await.expect("compare rules"), "set already");
    let tables: Vec<&str> = app.table_descriptors().iter().map(|t| t.name).collect();
    let buckets: Vec<&str> = app.bucket_descriptors().iter().map(|b| b.name).collect();
    let mut bindings = Bindings::prefixed("localstack", &prefix, &tables, &buckets, &queue_urls);
    for (name, value) in rondine_conformance::SECRETS {
        let secret_id = format!("{prefix}{name}");
        aws_sdk_secretsmanager::Client::new(&sdk).create_secret().name(&secret_id).secret_string(value).send().await.expect("create secret");
        bindings.secrets.insert(name.to_owned(), secret_id);
    }
    // LocalStack doesn't have the function
    let (lambda, client) = common::Lambda::start(1000).await;
    let platform = Arc::new(AwsPlatform::with_options(&sdk, bindings, true).with_var_defaults(&app).with_function(client, common::FUNCTION));
    let bindings = platform.bindings().clone();
    let ctx = Ctx::new(platform);
    let app = Arc::new(app);
    let _ = lambda.app.set((app.clone(), ctx.clone()));
    let pump = Pump::new(&sdk, app.clone(), ctx.clone(), bindings);
    pump.wait_ready().await.expect("streams ready");
    Aws { app, ctx, pump, hello_url: format!("{}/rn/hello", outside_server().await) }
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_localstack() {
    std::env::set_var(rondine::cors::ALLOWED_ORIGINS_VAR, rondine_conformance::ALLOWED_ORIGIN);
    let Ok(endpoint) = std::env::var("RONDINE_TEST_LOCALSTACK") else {
        eprintln!("skipping: set RONDINE_TEST_LOCALSTACK=http://localhost:4566 to run against LocalStack");
        return;
    };
    std::env::set_var(rondine::sign_in::SIGN_IN_VAR, rondine_conformance::sign_in_setting(&outside_server().await));
    let report = rondine_conformance::run(|app| harness(endpoint.clone(), app)).await;
    for name in &report.passed {
        eprintln!("conformance: passed {name}");
    }
    report.assert_all_passed();
}

#[tokio::test(flavor = "multi_thread")]
async fn log_retention() {
    let Ok(endpoint) = std::env::var("RONDINE_TEST_LOCALSTACK") else {
        eprintln!("skipped: set RONDINE_TEST_LOCALSTACK=http://localhost:4566 to run");
        return;
    };
    let sdk = sdk(&endpoint).await;
    let logs = aws_sdk_cloudwatchlogs::Client::new(&sdk);
    let id = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let group = format!("/aws/lambda/rn-{id}");
    // a longer name with the same start is another group
    ensure_retention(&logs, &format!("{group}-b"), 7).await.unwrap();
    assert_eq!(retention(&logs, &group).await.unwrap(), None);
    logs.create_log_group().log_group_name(&group).send().await.unwrap();
    assert_eq!(retention(&logs, &group).await.unwrap(), Some(None));
    assert!(ensure_retention(&logs, &group, 30).await.unwrap());
    assert!(!ensure_retention(&logs, &group, 30).await.unwrap());
    assert_eq!(retention(&logs, &group).await.unwrap(), Some(Some(30)));
    assert_eq!(retention(&logs, &format!("{group}-b")).await.unwrap(), Some(Some(7)));
}

#[tokio::test(flavor = "multi_thread")]
async fn unfinished_uploads_expire() {
    use rondine_aws::provision::ensure_uploads_expire;
    let Ok(endpoint) = std::env::var("RONDINE_TEST_LOCALSTACK") else {
        eprintln!("skipped: set RONDINE_TEST_LOCALSTACK=http://localhost:4566 to run");
        return;
    };
    let config = aws_sdk_s3::config::Builder::from(&sdk(&endpoint).await).force_path_style(true).build();
    let s3 = aws_sdk_s3::Client::from_conf(config);
    let bucket = format!("rn-uploads-{}", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos());
    s3.create_bucket().bucket(&bucket).send().await.unwrap();
    assert!(ensure_uploads_expire(&s3, &bucket, true).await.unwrap());
    assert!(ensure_uploads_expire(&s3, &bucket, false).await.unwrap(), "the check before changed nothing");
    assert!(!ensure_uploads_expire(&s3, &bucket, true).await.unwrap());
    let rules = s3.get_bucket_lifecycle_configuration().bucket(&bucket).send().await.unwrap();
    assert_eq!(rules.rules()[0].abort_incomplete_multipart_upload().and_then(|a| a.days_after_initiation()), Some(7));
}

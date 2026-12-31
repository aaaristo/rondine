//! A stand-in for Lambda's `Invoke`: the function runs in this process.

use aws_config::{BehaviorVersion, Region};
use http_body_util::{BodyExt, Full};
use rondine::{App, Ctx};
use rondine_aws::Bindings;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};

pub const FUNCTION: &str = "this-function";

pub struct Lambda {
    /// Set once the app is there.
    pub app: OnceLock<(Arc<App>, Ctx)>,
    /// How many functions the account may run at once.
    limit: usize,
    running: AtomicUsize,
    pub most: AtomicUsize,
    pub refused: AtomicUsize,
}

impl Lambda {
    pub async fn start(limit: usize) -> (Arc<Lambda>, aws_sdk_lambda::Client) {
        let lambda = Arc::new(Lambda { app: OnceLock::new(), limit, running: Default::default(), most: Default::default(), refused: Default::default() });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let service = lambda.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let service = service.clone();
                tokio::spawn(async move {
                    let answer = hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                        let service = service.clone();
                        async move {
                            assert_eq!(req.uri().path(), format!("/2015-03-31/functions/{FUNCTION}/invocations"));
                            let event = serde_json::from_slice(&req.into_body().collect().await?.to_bytes()).unwrap();
                            let (status, header, body) = service.invoke(event).await;
                            let res = hyper::Response::builder().status(status).header(header.0, header.1).body(Full::new(bytes::Bytes::from(body.to_string())));
                            Ok::<_, hyper::Error>(res.unwrap())
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new().serve_connection(hyper_util::rt::TokioIo::new(stream), answer).await;
                });
            }
        });
        let config = aws_sdk_lambda::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(aws_sdk_lambda::config::Credentials::new("test", "test", None, None, "test"))
            .retry_config(aws_sdk_lambda::config::retry::RetryConfig::disabled())
            .endpoint_url(address)
            .build();
        (lambda, aws_sdk_lambda::Client::from_conf(config))
    }

    async fn invoke(&self, event: Value) -> (u16, (&'static str, &'static str), Value) {
        let running = self.running.fetch_add(1, SeqCst) + 1;
        if running > self.limit {
            self.running.fetch_sub(1, SeqCst);
            self.refused.fetch_add(1, SeqCst);
            return (429, ("x-amzn-errortype", "TooManyRequestsException"), json!({ "Reason": "ConcurrentInvocationLimitExceeded", "message": "Rate Exceeded." }));
        }
        self.most.fetch_max(running, SeqCst);
        let (app, ctx) = self.app.get().expect("the app");
        let done = rondine_aws::lambda::invoke(app, ctx, &Bindings::from_env(), None, event).await;
        self.running.fetch_sub(1, SeqCst);
        match done {
            Ok(lambda_runtime::FunctionResponse::BufferedResponse(v)) => (200, ("x-test", "1"), v),
            _ => (200, ("x-amz-function-error", "Unhandled"), json!({ "errorMessage": "Task timed out after 900.00 seconds" })),
        }
    }
}

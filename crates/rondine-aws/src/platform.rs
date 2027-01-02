use crate::bindings::Bindings;
use crate::blobs::S3BlobStore;
use crate::docs::{now, DynamoDocStore};
use crate::queue::SqsQueue;
use rondine::blob::BlobStore;
use rondine::queue::QueueStore;
use rondine::store::DocStore;
use rondine::{BoxFuture, Error, Platform, Result, Timestamp};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long a secret value is reused before it is fetched again.
const SECRET_TTL: Duration = Duration::from_secs(300);

/// The AWS implementation of [`rondine::Platform`].
pub struct AwsPlatform {
    bindings: Arc<Bindings>,
    docs: Arc<DynamoDocStore>,
    blobs: Arc<S3BlobStore>,
    queues: Arc<SqsQueue>,
    secrets: aws_sdk_secretsmanager::Client,
    /// Calls to other apps; never repeats a request by itself.
    lambda: aws_sdk_lambda::Client,
    signer: Arc<crate::signer::Signer>,
    jobs: Option<Arc<crate::jobs::FargateJobs>>,
    secret_cache: Mutex<HashMap<String, (String, Instant)>>,
    var_defaults: HashMap<String, String>,
    /// This function, for the pieces of fan-outs.
    function: Option<(String, Option<&'static str>)>,
}

impl AwsPlatform {
    /// Path-style S3 addressing is used when an endpoint override is set (emulators such as
    /// LocalStack, which sets `AWS_ENDPOINT_URL` inside functions).
    pub fn new(sdk: &aws_config::SdkConfig, bindings: Bindings) -> Self {
        let path_style = std::env::var("RONDINE_AWS_ENDPOINT").is_ok() || std::env::var("AWS_ENDPOINT_URL").is_ok();
        Self::with_options(sdk, bindings, path_style)
    }

    pub fn with_options(sdk: &aws_config::SdkConfig, bindings: Bindings, s3_path_style: bool) -> Self {
        let bindings = Arc::new(bindings);
        let s3 = aws_sdk_s3::config::Builder::from(sdk).force_path_style(s3_path_style).build();
        let signer = Arc::new(crate::signer::Signer::new(sdk));
        AwsPlatform {
            jobs: crate::jobs::FargateJobs::from_env(&signer).map(Arc::new),
            docs: Arc::new(DynamoDocStore::new(aws_sdk_dynamodb::Client::new(sdk), bindings.clone())),
            blobs: Arc::new(S3BlobStore::new(aws_sdk_s3::Client::from_conf(s3), bindings.clone()).with_signer(signer.clone())),
            queues: Arc::new(SqsQueue::new(aws_sdk_sqs::Client::new(sdk), bindings.clone())),
            secrets: aws_sdk_secretsmanager::Client::new(sdk),
            lambda: aws_sdk_lambda::Client::from_conf(
                aws_sdk_lambda::config::Builder::from(sdk)
                    .retry_config(aws_sdk_lambda::config::retry::RetryConfig::disabled())
                    // an answer takes as long as the function
                    .stalled_stream_protection(aws_sdk_lambda::config::StalledStreamProtectionConfig::disabled())
                    .build(),
            ),
            signer,
            secret_cache: Mutex::new(HashMap::new()),
            var_defaults: HashMap::new(),
            function: crate::lambda::own_function(),
            bindings,
        }
    }

    /// Another function than the one this program runs in, for tests of fan-outs.
    #[doc(hidden)]
    pub fn with_function(mut self, lambda: aws_sdk_lambda::Client, name: &str) -> Self {
        (self.lambda, self.function) = (lambda, Some((name.to_owned(), None)));
        self
    }

    /// Defaults the app declared with `.var_or(..)`, used when the environment does not set a variable.
    pub fn with_var_defaults(mut self, app: &rondine::App) -> Self {
        self.var_defaults = app
            .var_descriptors()
            .iter()
            .filter_map(|v| v.default_on(Some(rondine::app::Cloud::Aws)).map(|d| (v.name.to_owned(), d.to_owned())))
            .collect();
        self
    }

    pub fn bindings(&self) -> &Arc<Bindings> {
        &self.bindings
    }
}

impl Platform for AwsPlatform {
    fn fetch(&self, req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchResponse>> {
        rondine_fetch::fetch(req)
    }
    fn fetch_stream(&self, req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchStream>> {
        rondine_fetch::fetch_stream(req)
    }
    fn authorize(&self, service: &str, req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchRequest>> {
        let (signer, service) = (self.signer.clone(), service.to_owned());
        Box::pin(async move {
            match service.as_str() {
                "bedrock" => signer.sign(req).await,
                rondine::email::SES => signer.sign_for("ses", "email", req).await,
                _ => Err(Error::internal(format!("AWS has no `{service}`"))),
            }
        })
    }
    fn call(&self, address: &str, req: rondine::fetch::FetchRequest) -> rondine::BoxFuture<'static, rondine::Result<rondine::fetch::FetchResponse>> {
        Box::pin(crate::lambda::call(self.lambda.clone(), address.to_owned(), req))
    }
    fn run_piece(&self, call: rondine::fan_out::PieceCall) -> BoxFuture<'static, rondine::fan_out::Outcome> {
        Box::pin(crate::lambda::run_piece(self.lambda.clone(), self.function.clone(), call))
    }
    fn docs(&self) -> Arc<dyn DocStore> {
        self.docs.clone()
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        self.blobs.clone()
    }
    fn queues(&self) -> Arc<dyn QueueStore> {
        self.queues.clone()
    }
    fn jobs(&self) -> Option<Arc<dyn rondine::jobs::JobRunner>> {
        self.jobs.clone().map(|j| j as _)
    }
    fn email_service(&self) -> Option<&'static str> {
        Some(rondine::email::SES)
    }
    fn region(&self) -> &str {
        &self.bindings.region
    }
    fn target(&self) -> &str {
        &self.bindings.target
    }
    fn now(&self) -> Timestamp {
        now()
    }
    fn random_u128(&self) -> u128 {
        let mut b = [0u8; 16];
        getrandom::getrandom(&mut b).expect("OS randomness");
        u128::from_le_bytes(b)
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(d))
    }
    fn var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok().or_else(|| self.var_defaults.get(name).cloned())
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            if let Some((v, at)) = self.secret_cache.lock().unwrap_or_else(|p| p.into_inner()).get(name) {
                if at.elapsed() < SECRET_TTL {
                    return Ok(v.clone());
                }
            }
            let id = self
                .bindings
                .secrets
                .get(name)
                .ok_or_else(|| Error::internal(format!("secret `{name}` is not configured for this target")))?;
            let out = self.secrets.get_secret_value().secret_id(id).send().await.map_err(|e| {
                if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) {
                    Error::internal(format!("secret `{name}` has no value yet; run `rondine secret set <env> {name}`"))
                } else {
                    Error::unavailable(format!("Secrets Manager: {e:?}"))
                }
            })?;
            let value = out.secret_string().ok_or_else(|| Error::internal(format!("secret `{name}` is not a string")))?.to_owned();
            self.secret_cache.lock().unwrap_or_else(|p| p.into_inner()).insert(name.to_owned(), (value.clone(), Instant::now()));
            Ok(value)
        })
    }
}

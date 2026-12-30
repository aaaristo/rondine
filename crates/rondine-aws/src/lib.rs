//! # rondine-aws
//!
//! Runs a rondine [`App`] on AWS:
//!
//! | rondine | AWS |
//! |---|---|
//! | endpoints | one Lambda function behind a function URL |
//! | documents | one DynamoDB table per logical table (on-demand), GSIs for indexes, TTL |
//! | change feed | DynamoDB Streams (new image) → the same Lambda |
//! | blobs | one S3 bucket per logical bucket, presigned URLs |
//! | queues | one SQS queue per logical queue, a dead-letter queue, → the same Lambda |
//! | cron | EventBridge Scheduler → the same Lambda |
//! | jobs | one ECS task on Fargate per attempt, with the same program |
//!
//! A generated wrapper is just `fn main() { rondine_aws::run(orders::app()) }`.
//! The function learns its physical resource names from environment variables set by the
//! provisioner (see [`Bindings::from_env`]); it never needs a state file.

mod arrivals;
mod attr;
mod blobs;
mod bindings;
mod docs;
pub mod lambda;
mod jobs;
mod platform;
#[cfg(feature = "provision")]
pub mod provision;
#[cfg(feature = "pump")]
pub mod pump;
mod queue;
mod signer;

pub use bindings::Bindings;
pub use platform::AwsPlatform;

use rondine::{App, Ctx};
use std::sync::Arc;

/// Lambda entry point. Configuration comes from the environment the provisioner sets.
pub fn run(app: App) {
    // the same program is also the container of a job
    if std::env::var_os(rondine::jobs::JOB_VAR).is_some() {
        return rondine_fetch::job::run(app);
    }
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("rondine-aws: cannot start the async runtime: {e}");
            std::process::exit(1);
        }
    };
    let result = rt.block_on(async move {
        if let Err(errs) = app.validate() {
            return Err(format!("app is invalid: {}", errs.join("; ")).into());
        }
        let sdk = sdk_config().await;
        let platform = Arc::new(AwsPlatform::new(&sdk, Bindings::from_env()).with_var_defaults(&app));
        let bindings = platform.bindings().clone();
        let ctx = Ctx::new(platform);
        let sqs = aws_sdk_sqs::Client::new(&sdk);
        let app = Arc::new(app);
        lambda_runtime::run(lambda_runtime::service_fn(move |event: lambda_runtime::LambdaEvent<serde_json::Value>| {
            let (app, ctx, bindings, sqs) = (app.clone(), ctx.clone(), bindings.clone(), sqs.clone());
            // when Lambda stops this function
            let ctx = ctx.until(rondine::Timestamp::from_millis(event.context.deadline as i64));
            async move { lambda::invoke(&app, &ctx, &bindings, Some(&sqs), event.payload).await }
        }))
        .await
    });
    if let Err(e) = result {
        eprintln!("rondine-aws: {e}");
        std::process::exit(1);
    }
}

/// The AWS SDK configuration from the environment. `RONDINE_AWS_ENDPOINT` points every
/// client at an emulator such as LocalStack.
pub async fn sdk_config() -> aws_config::SdkConfig {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Ok(endpoint) = std::env::var("RONDINE_AWS_ENDPOINT") {
        loader = loader.endpoint_url(endpoint);
    }
    loader.load().await
}

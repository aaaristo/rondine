//! Two apps in one project: `rondine start` runs both, and `rondine up test` deploys both, billing first, because shop
//! calls it.
//!
//! The account, project and other IDs below are placeholders.

use rondine_deploy::{aws, gcp, local, prelude::*};

fn main() {
    rondine_deploy::run(
        Project::new()
            .app(shop::app())
            // only shop can call it
            .app(billing::app().private().in_env("prod", |b| b.set_var("CURRENCY", "CHF").memory_mb(1024))),
        environments(),
    )
}

/// Accounts and regions once, for both apps.
fn environments() -> Environments {
    Environments::new()
        .env("dev", Env::new().target(local::target()))
        .env("dev-multi", Env::new().target(local::target().regions(2)))
        // LocalStack: `RONDINE_AWS_ENDPOINT=http://localhost:4566 rondine up aws-local`
        .env("aws-local", Env::new().target(aws::target("aws-local").account("000000000000").region("us-east-1")))
        .env("test", Env::new().target(aws::target("aws-test").account("222222222222").region("eu-west-1")))
        .env(
            "prod",
            Env::new().production().targets(targets![
                aws::target("aws-eu").account("111111111111").region("eu-west-1"),
                gcp::target("gcp-us").project("acme-prod").region("us-central1"),
            ]).leader(targets![aws::target("aws-eu")]),
        )
        .default_env("dev")
}

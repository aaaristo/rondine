//! Where the orders app runs. The `rondine` CLI builds and asks this binary;
//! the app crate never sees any of it.
//!
//! The account, subscription and project IDs below are placeholders.

mod extensions;

use extensions::LogRetention;
use rondine_deploy::{aws, azure, cloudflare, gcp, local, prelude::*};
use orders::model::{Customer, Invoices, Order};

const SSO: &str = "https://acme.awsapps.com/start";
const AWS_NONPROD: &str = "222222222222";
const AWS_PROD: &str = "111111111111";
const AZURE_TENANT: &str = "acme.onmicrosoft.com";
const AZURE_PROD: &str = "00000000-0000-0000-0000-000000000001";

fn main() {
    rondine_deploy::run(orders::app(), environments())
}

fn environments() -> Environments {
    // non-production environments share one AWS account, kept apart by env tags and names
    let nonprod = |name: &str| aws::target(name).account(AWS_NONPROD).region("eu-west-1").sso(SSO, "Developer");

    let aws_eu = aws::target("aws-eu")
        .account(AWS_PROD)
        .region("eu-west-1")
        .sso(SSO, "Deployer")
        // prod reads the webhook token from a secret the payments team already manages
        .secret_ref("WEBHOOK_TOKEN", "prod/payments/webhook-token");
    let azure_eu = azure::target("azure-eu")
        .tenant(AZURE_TENANT)
        .subscription(AZURE_PROD)
        .region("westeurope")
        .network(
            azure::Network::existing_subnet(
                "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/net/providers/Microsoft.Network/virtualNetworks/hub/subnets/apps",
            )
            .private_endpoints(),
        )
        .bind::<Invoices>(azure::Container::existing("corpblobs", "invoices"));
    let gcp_us = gcp::target("gcp-us").project("acme-orders-prod").region("us-central1");

    // every environment provides the configuration the app declares
    let base = |support: &str| Env::new().var("SUPPORT_EMAIL", support).secret("WEBHOOK_TOKEN");

    let envs = Environments::new()
        // a website under development may call the API from the browser
        .env("dev", base("dev@example.com").target(local::target()).allow_origins(["http://localhost:5173"]))
        .env("dev-multi", base("dev@example.com").target(local::target().regions(2)))
        // LocalStack: `RONDINE_AWS_ENDPOINT=http://localhost:4566 rondine up aws-local`
        .env("aws-local", base("dev@example.com").target(aws::target("aws-local").account("000000000000").region("us-east-1").extension(LogRetention::days(7))))
        .env("test", base("qa@example.com").target(nonprod("aws-test")))
        // the edge: Workers, Durable Objects, D1, R2 and Queues
        .env("edge", base("qa@example.com").target(cloudflare::target("cf-edge").account("0123456789abcdef0123456789abcdef")))
        .env("staging", base("qa@example.com").target(nonprod("aws-staging")))
        .env(
            "prod",
            base("help@acme.com")
                .var("INVOICE_FOOTER", "Thank you for shopping with ACME.")
                .production()
                .targets(targets![&aws_eu, &azure_eu, &gcp_us])
                .leader(targets![&aws_eu, &azure_eu])
                .replication(
                    Replication::links(vec![
                        link(&aws_eu, &azure_eu).both_ways(),
                        link(&aws_eu, &gcp_us).both_ways(),
                        link(&azure_eu, &gcp_us).both_ways(),
                    ])
                    .only::<Order>()
                    .only::<Customer>()
                    .only::<Invoices>(),
                ),
        )
        .default_env("dev");

    // your own accounts, kept out of the source:
    // `ORDERS_AWS_ACCOUNT=... ORDERS_AWS_REGION=... ORDERS_AWS_PROFILE=... rondine preview demo`
    // `ORDERS_CLOUDFLARE_ACCOUNT=... CLOUDFLARE_API_TOKEN=... rondine preview demo-edge`
    // `ORDERS_AZURE_TENANT=... ORDERS_AZURE_SUBSCRIPTION=... ORDERS_AZURE_REGION=... rondine preview demo-azure`
    // `ORDERS_GCP_PROJECT=... ORDERS_GCP_REGION=... rondine preview demo-gcp`
    let var = |name: &str| std::env::var(name).ok();
    let envs = match (var("ORDERS_AWS_ACCOUNT"), var("ORDERS_AWS_REGION"), var("ORDERS_AWS_PROFILE")) {
        (Some(account), Some(region), Some(profile)) => {
            envs.env("demo", base("demo@example.com").target(aws::target("aws").account(&account).region(&region).profile(&profile).extension(LogRetention::days(30))))
        }
        _ => envs,
    };
    let envs = match var("ORDERS_CLOUDFLARE_ACCOUNT") {
        Some(account) => envs.env("demo-edge", base("demo@example.com").target(cloudflare::target("cf-edge").account(&account))),
        None => envs,
    };
    let envs = match (var("ORDERS_AZURE_TENANT"), var("ORDERS_AZURE_SUBSCRIPTION"), var("ORDERS_AZURE_REGION")) {
        (Some(tenant), Some(subscription), Some(region)) => {
            envs.env("demo-azure", base("demo@example.com").target(azure::target("azure").tenant(&tenant).subscription(&subscription).region(&region)))
        }
        _ => envs,
    };
    match (var("ORDERS_GCP_PROJECT"), var("ORDERS_GCP_REGION")) {
        (Some(project), Some(region)) => {
            envs.env("demo-gcp", base("demo@example.com").target(gcp::target("gcp").project(&project).region(&region)))
        }
        _ => envs,
    }
}

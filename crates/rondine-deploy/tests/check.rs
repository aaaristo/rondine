use rondine::prelude::*;
use rondine_deploy::{aws, azure, check, describe, local, prelude::*};

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "orders", partition_key = id)]
struct Order {
    id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "sessions", partition_key = id, replicate = none)]
struct Session {
    id: String,
}

#[derive(Bucket)]
#[bucket(name = "invoices", replicate = true)]
struct Invoices;

#[derive(Bucket)]
#[bucket(name = "unregistered")]
struct Unregistered;

#[schedule(cron = "0 3 * * *", run = once_globally)]
async fn nightly(_ctx: Ctx, _tick: Tick) -> Result<()> {
    Ok(())
}

fn app() -> App {
    App::new("shop").tables(tables![Order, Session]).bucket::<Invoices>().schedule(nightly)
}

#[test]
fn allowed_websites_are_checked_and_described() {
    let env = |o: &str| Environments::new().env("dev", Env::new().target(local::target()).allow_origins([o]));
    assert_eq!(check(&app().manifest(), &env("http://localhost:5173")), Vec::<String>::new());
    let errs = check(&app().manifest(), &env("https://app.acme.com/"));
    assert!(errs.len() == 1 && errs[0].contains("env `dev`") && errs[0].contains("trailing"), "{errs:?}");
    let d = serde_json::to_value(describe(&app(), &env("*"))).unwrap();
    assert_eq!(d["environments"][0]["allowed_origins"], serde_json::json!(["*"]));
}

#[test]
fn a_valid_topology_has_no_problems() {
    let a = aws::target("aws-eu").account("111").region("eu-west-1");
    let z = azure::target("azure-eu")
        .subscription("sub-prod")
        .region("westeurope")
        .bind::<Invoices>(azure::Container::existing("acct", "inv"));
    let nonprod = |n: &str| aws::target(n).account("222").region("eu-west-1");
    let envs = Environments::new()
        .env("dev", Env::new().target(local::target()))
        // non-production environments may share an account
        .env("test", Env::new().target(nonprod("aws-test")))
        .env("staging", Env::new().target(nonprod("aws-staging")))
        .env(
            "prod",
            Env::new()
                .production()
                .targets(targets![&a, &z])
                .leader(targets![&a])
                .replication(Replication::links(vec![link(&a, &z).both_ways()]).only::<Order>().only::<Invoices>()),
        )
        .default_env("dev");
    assert_eq!(check(&app().manifest(), &envs), Vec::<String>::new());
    let d = describe(&app(), &envs);
    assert_eq!(d.protocol, 1);
    assert_eq!(d.environments.len(), 4);
}

#[test]
fn problems_are_reported() {
    let a = aws::target("aws-eu").account("111"); // no region
    let z = azure::target("azure-eu").region("westeurope").bind::<Unregistered>(azure::Container::existing("acct", "x")); // no subscription
    let envs = Environments::new()
        .env(
            "prod",
            Env::new()
                .targets(targets![&a, &z])
                .replication(
                    Replication::links(vec![link(&a, "nowhere")]).only::<Session>(),
                ),
        )
        .env("mixed", Env::new().target(local::target()).target(aws::target("x-aws").account("999").region("eu-west-1")))
        .env("live", Env::new().production().target(aws::target("live-aws").account("222").region("eu-west-1")))
        .env("qa", Env::new().target(aws::target("qa-aws").account("222").region("eu-west-1")))
        .default_env("dev");
    let errs = check(&app().manifest(), &envs).join("\n");
    for expected in [
        "default environment `dev` is not defined",
        "target `aws-eu` needs a region",
        "binds Bucket `unregistered`, which app() does not register",
        "needs `.leader(..)`",
        "link names `nowhere`",
        "table `sessions`, which is declared `replicate = none`",
        "mixes a local target with cloud targets",
        "target `azure-eu` must declare its Azure subscription",
        "env `live` is production but shares AWS account `222` with env `qa`",
    ] {
        assert!(errs.contains(expected), "missing problem `{expected}` in:\n{errs}");
    }
}

#[test]
fn configuration_must_match_what_the_app_declares() {
    let app = || App::new("shop").var("SUPPORT_EMAIL").var_or("FOOTER", "thanks").secret("WEBHOOK_TOKEN");
    let ok = Environments::new().env(
        "dev",
        Env::new().target(local::target()).var("SUPPORT_EMAIL", "a@b.c").secret("WEBHOOK_TOKEN"),
    );
    assert_eq!(check(&app().manifest(), &ok), Vec::<String>::new());

    let a = aws::target("aws-eu").account("1").region("eu-west-1").secret_ref("STRIPE", "arn:x");
    let bad = Environments::new().env("prod", Env::new().target(&a).var("SUPORT_EMAIL", "typo"));
    let errs = check(&app().manifest(), &bad).join("\n");
    for expected in [
        "sets variable `SUPORT_EMAIL`, which the app does not declare",
        "does not set the required variable `SUPPORT_EMAIL`",
        "does not provide the secret `WEBHOOK_TOKEN`",
        "references secret `STRIPE`, which the app does not declare",
    ] {
        assert!(errs.contains(expected), "missing problem `{expected}` in:\n{errs}");
    }
}

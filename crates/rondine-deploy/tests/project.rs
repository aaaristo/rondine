//! Several apps in one project: what each app gets, and what is refused.

use rondine::prelude::*;
use rondine_deploy::{aws, azure, cloudflare, describe_project, gcp, local, prelude::*, Answer};
use serde_json::{json, Value};

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "orders", partition_key = id, replicate = lww)]
struct Order {
    id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "cards", partition_key = id, replicate = none)]
struct Card {
    id: String,
    number: Encrypted<String>,
}

fn shop() -> App {
    App::new("shop").tables(tables![Order]).var_or("CURRENCY", "CHF").secret("SHOP_KEY").calls("billing")
}
fn billing() -> App {
    App::new("billing").tables(tables![Card]).var_or("CURRENCY", "CHF").var_or("FOOTER", "-").secret("BANK_KEY")
}

fn answer(p: Project, e: Environments) -> Value {
    serde_json::to_value(describe_project(&p, &e)).unwrap()
}
fn errors(p: Project, e: Environments) -> Vec<String> {
    answer(p, e)["errors"].as_array().unwrap().iter().map(|e| e.as_str().unwrap().to_owned()).collect()
}
/// An environment of an app as it is described.
fn env<'a>(d: &'a Value, app: usize, env: &str) -> &'a Value {
    d["apps"][app]["app"]["environments"].as_array().unwrap().iter().find(|e| e["name"] == env).unwrap()
}
fn aws_eu() -> aws::AwsTarget {
    aws::target("aws-eu").account("111111111111").region("eu-west-1")
}
fn base() -> Env {
    Env::new().secret("SHOP_KEY").secret("BANK_KEY")
}

#[test]
fn one_app_answers_as_without_a_project() {
    let envs = || Environments::new().env("test", Env::new().target(aws_eu()).var("CURRENCY", "EUR").secret("SHOP_KEY")).default_env("test");
    let alone = serde_json::to_string_pretty(&rondine_deploy::describe(&shop(), &envs())).unwrap();
    for project in [Project::from(shop()), Project::new().app(shop())] {
        assert_eq!(serde_json::to_string_pretty(&describe_project(&project, &envs())).unwrap(), alone);
    }
    assert!(alone.contains("\"protocol\": 10") && !alone.contains("shared_database"));
    // its settings work the same way
    let d = answer(Project::new().app(shop().private()), envs());
    assert_eq!((&d["protocol"], &d["environments"][0]["private"]), (&json!(10), &json!(true)));
}

#[test]
fn every_app_gets_what_it_declares() {
    let telemetry = otlp("https://otlp.example.com").header_secret("api-key", "OTLP_KEY");
    let gcp = gcp::target("gcp-us").project("acme-prod").region("us-central1");
    let envs = Environments::new()
        .env("dev", base().target(local::target()))
        .env("prod", base().targets(targets![aws_eu().var("FOOTER", "aws"), gcp]).var("CURRENCY", "EUR").encryption_keys(2).replication(Replication::full_mesh().only::<Order>()).telemetry(telemetry));
    let d = answer(Project::new().app(shop()).app(billing()), envs);
    assert_eq!((&d["protocol"], &d["errors"]), (&json!(10), &json!([])));
    assert_eq!((&d["apps"][0]["source"], &d["apps"][0]["app"]["manifest"]["app"]), (&json!("crate"), &json!("shop")));
    let (s, b) = (env(&d, 0, "prod"), env(&d, 1, "prod"));
    assert_eq!((&s["vars"], &b["vars"]), (&json!({ "CURRENCY": "EUR" }), &json!({ "CURRENCY": "EUR" })));
    assert_eq!((&s["secrets"], &b["secrets"]), (&json!(["OTLP_KEY", "SHOP_KEY"]), &json!(["BANK_KEY", "OTLP_KEY"])));
    assert_eq!((&s["encryption_keys"], &b["encryption_keys"]), (&json!(1), &json!(2)));
    assert!(s["replication"].is_object() && b["replication"].is_null());
    assert_eq!((&s["extension_vars"]["aws-eu"], &b["extension_vars"]["aws-eu"]), (&json!({}), &json!({ "FOOTER": "aws" })));
}

#[test]
fn the_narrowest_setting_wins() {
    let envs = || {
        Environments::new()
            .env("test", base().target(aws_eu().memory_mb(512).always_on(1)))
            .env("prod", base().targets(targets![aws::target("aws-p").account("222222222222").region("eu-west-1").var("CURRENCY", "GBP"), azure::target("azure-p").subscription("s").tenant("t").region("westeurope")]).var("CURRENCY", "EUR"))
    };
    let billing = billing().private().set_var("CURRENCY", "USD").memory_mb(2048).always_on(0).in_env("prod", |b| {
        b.public().memory_mb(4096).on_target("aws-p", |b| b.memory_mb(1024).set_var("CURRENCY", "SEK").domain("billing.acme.com"))
    });
    let d = answer(Project::new().app(shop()).app(billing), envs());
    assert_eq!(d["errors"], json!([]));
    let (test, prod) = (env(&d, 1, "test"), env(&d, 1, "prod"));
    assert_eq!((&test["private"], &prod["private"], &env(&d, 0, "test")["private"]), (&json!(true), &json!(false), &json!(false)));
    assert_eq!(test["targets"][0]["compute"], json!({ "memory_mb": 2048, "max_instances": null, "requests_per_instance": null, "always_on": null }));
    assert_eq!((&prod["targets"][0]["compute"]["memory_mb"], &prod["targets"][1]["compute"]["memory_mb"]), (&json!(1024), &json!(4096)));
    assert_eq!(prod["vars"]["CURRENCY"], "USD");
    assert_eq!((&prod["extension_vars"]["aws-p"]["CURRENCY"], &prod["extension_vars"]["azure-p"]), (&json!("SEK"), &json!({})));
    assert_eq!((&prod["targets"][0]["domain"], &prod["targets"][1]["domain"]), (&json!("billing.acme.com"), &json!(null)));
    // the other app keeps what the environments say
    assert_eq!((&env(&d, 0, "test")["targets"][0]["compute"]["memory_mb"], &env(&d, 0, "prod")["extension_vars"]["aws-p"]["CURRENCY"]), (&json!(512), &json!("GBP")));
}

#[test]
fn the_shared_database_is_a_choice_of_the_app() {
    let envs = || Environments::new().env("test", base().targets(targets![gcp::target("gcp-t").project("acme-test").region("us-central1"), aws_eu()]));
    let d = answer(Project::new().app(shop()).app(billing().shared_database()), envs());
    assert_eq!(d["errors"], json!([]));
    let target = |app| env(&d, app, "test")["targets"][0].clone();
    assert!(target(0).get("shared_database").is_none());
    assert_eq!(target(1)["shared_database"], true);
    let e = errors(Project::new().app(shop()).app(billing().in_env("test", |b| b.on_target("aws-eu", |b| b.shared_database()))), envs());
    assert_eq!(e, ["app `billing`: has `.shared_database()` on target `aws-eu` (aws), where it has no effect"]);
}

#[test]
fn what_no_app_uses_is_an_error() {
    let envs = Environments::new().assets("web/dist").env(
        "test",
        base()
            .target(aws_eu().domain("acme.com").var("NOBODY", "1"))
            .var("TYPO", "1")
            .secret("OTHER")
            .callee("payroll", callee("test", "aws-eu"))
            .sign_in(oidc("https://acme.eu.auth0.com/").audience("x")),
    );
    let e = errors(Project::new().app(shop()).app(billing()), envs);
    for want in ["`TYPO`, which no app declares", "secret `OTHER`, which no app", "`payroll` runs, but no app calls it", "`.sign_in(..)`, but no endpoint", "`NOBODY` on target `aws-eu`, which no app", "domain `acme.com`, which belongs to one app", "assets folder `web/dist` belongs to one app"] {
        assert_eq!(e.iter().filter(|e| e.contains(want)).count(), 1, "{want}: {e:#?}");
    }
    assert_eq!(e.len(), 7, "{e:#?}");
}

#[test]
fn a_problem_of_an_environment_is_said_once() {
    let envs = || Environments::new().env("test", base().target(aws::target("aws-eu").region("eu-west-1")));
    let e = errors(Project::new().app(shop()).app(billing()), envs());
    assert!(e.len() == 1 && e[0].starts_with("env `test`: target `aws-eu` must declare its AWS account"), "{e:?}");
    let e = errors(Project::new().app(shop()).app(App::new("mail").var("FROM").in_env("live", |m| m.private())), Environments::new().env("test", Env::new().secret("SHOP_KEY").target(aws_eu())));
    assert_eq!(e, ["app `mail`: env `test`: does not set the required variable `FROM`", "app `mail`: has settings for environment `live`, which doesn't exist"]);
}

#[test]
fn apps_must_not_get_the_same_names() {
    let envs = || {
        Environments::new()
            .env("eu-test", Env::new().target(cloudflare::target("edge").account("0123456789abcdef0123456789abcdef")))
            .env("test", Env::new().target(cloudflare::target("edge").account("0123456789abcdef0123456789abcdef")))
    };
    let e = errors(Project::new().app(App::new("shop")).app(App::new("shop-eu")), envs());
    assert!(e.len() == 1 && e[0].contains("`shop-eu-test-edge-…`"), "{e:?}");
    let e = errors(Project::new().app(App::new("shop")).app(App::new("shop")), envs());
    assert_eq!(e, ["two apps are named `shop`"]);
    let e = errors(Project::new().app(App::new("shop").on_target("edge", |s| s.domain("a.acme.com"))).app(App::new("mail").in_env("test", |s| s.domain("a.acme.com"))), envs());
    assert!(e.iter().any(|e| e.contains("has the domain `a.acme.com`, which app `shop`")), "{e:?}");
    assert!(errors(Project::new(), envs())[0].contains("no apps"));
}

#[test]
fn private_apps_dont_share_an_app_registration() {
    let envs = |t: azure::AzureTarget| Environments::new().env("test", Env::new().target(t.subscription("s").tenant("t").region("westeurope")));
    let two = || Project::new().app(App::new("shop").private()).app(App::new("mail").private());
    let e = errors(two(), envs(azure::target("az-eu").app_registration("apps")));
    assert!(e.len() == 1 && e[0].contains("each private app needs its own"), "{e:?}");
    let own = Project::new().app(App::new("shop")).app(App::new("mail").private().app_registration("mail-api"));
    assert_eq!(errors(own, envs(azure::target("az-eu"))), Vec::<String>::new());
    // only for the private one
    let d = answer(Project::new().app(App::new("shop")).app(App::new("mail").private()), envs(azure::target("az-eu").app_registration("apps")));
    assert_eq!((&d["errors"], &env(&d, 0, "test")["targets"][0]["app_registration"]), (&json!([]), &json!(null)));
}

#[test]
fn a_named_package_is_part_of_the_answer() {
    let envs = || Environments::new().env("dev", Env::new().target(local::target()));
    let Answer::Several(d) = describe_project(&Project::new().app(App::new("mail").package("acme-mail")), &envs()) else { panic!() };
    assert_eq!((d.apps.len(), d.apps[0].package.as_deref(), d.errors.len()), (1, Some("acme-mail"), 0));
}

#[endpoint(GET "/me")]
async fn me(user: User) -> ApiResult<Json<String>> {
    Ok(Json(user.id().to_owned()))
}

#[test]
fn apps_can_call_each_other_on_behalf_of_a_user() {
    let id = |audience: &str| oidc("https://id.acme.com/realms/shop").audience(audience);
    let exchange = || token_exchange("shop", "SHOP_CLIENT_SECRET").app("billing", "billing-api");
    let envs = |env: Env| Environments::new().env("prod", env.target(aws_eu()));
    let users = |app: App| app.endpoint(me);
    // each app with its own audience
    let project = || Project::new().app(users(shop()).sign_in(id("shop-api").exchange(exchange()))).app(users(billing()).private().in_env("prod", |b| b.sign_in(id("billing-api"))));
    for shared in [base(), base().sign_in(id("unused")), base().secret("SHOP_CLIENT_SECRET")] {
        let d = answer(project(), envs(shared));
        assert_eq!(d["errors"], json!([]));
        let (s, b) = (env(&d, 0, "prod"), env(&d, 1, "prod"));
        assert_eq!((&s["sign_in"]["audience"], &b["sign_in"]["audience"]), (&json!("shop-api"), &json!("billing-api")));
        assert_eq!((&s["secrets"], &b["secrets"]), (&json!(["SHOP_CLIENT_SECRET", "SHOP_KEY"]), &json!(["BANK_KEY"])), "only shop gets the password");
        assert!(b["sign_in"]["exchange"].is_null());
    }
    // one sign-in for all: only the app that calls gets the exchange
    let d = answer(Project::new().app(users(shop())).app(users(billing()).private()), envs(base().sign_in(id("acme").exchange(exchange()))));
    assert_eq!(d["errors"], json!([]));
    assert!(env(&d, 0, "prod")["sign_in"]["exchange"].is_object() && env(&d, 1, "prod")["sign_in"]["exchange"].is_null());
    assert_eq!(env(&d, 1, "prod")["secrets"], json!(["BANK_KEY"]));

    let errs = errors(Project::new().app(users(shop())).app(users(billing())), envs(base().sign_in(id("acme").exchange(exchange().app("mail", "m")))));
    assert!(errs.iter().any(|e| e.contains("`shop` calls `billing` on behalf of users")) && errs.iter().any(|e| e.contains("tokens for `mail`")), "{errs:?}");
    // what an app says itself has to fit
    let errs = errors(Project::new().app(shop()).app(billing().sign_in(id("billing-api"))), envs(base()));
    assert!(errs.len() == 1 && errs[0].contains("User"), "{errs:?}");
}

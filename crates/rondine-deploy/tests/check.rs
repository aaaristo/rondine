use rondine::prelude::*;
use rondine_deploy::{gcp, aws, azure, check, cloudflare, describe, k8s, local, prelude::*};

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

/// Provides the variable `0` with a value made from the place.
struct Provides(&'static str);
impl Extension for Provides {
    fn name(&self) -> &str {
        "provides"
    }
    fn vars(&self, place: &Place) -> Vec<(String, String)> {
        vec![(self.0.to_owned(), place.name("topic"))]
    }
    fn plan(&self, _: &ExtensionCtx) -> ExtensionResult<Vec<Step>> {
        Ok(Vec::new())
    }
    fn apply(&self, _: &ExtensionCtx) -> ExtensionResult<()> {
        Ok(())
    }
    fn down(&self, _: &ExtensionCtx, _: bool) -> ExtensionResult<()> {
        Ok(())
    }
}

#[test]
fn extensions_provide_declared_variables() {
    let app = app().var("TOPIC");
    let target = || aws::target("aws").account("1").region("eu-north-1");
    let envs = |env: Env| Environments::new().env("test", env);
    let errors = |env: Env| check(&app.manifest(), &envs(env));

    assert!(errors(Env::new().target(target()))[0].contains("does not set the required variable `TOPIC`"));
    let good = || Env::new().target(target().extension(Provides("TOPIC")));
    assert_eq!(errors(good()), Vec::<String>::new());
    let d = serde_json::to_value(describe(&app, &envs(good()))).unwrap();
    assert_eq!(d["environments"][0]["extension_vars"]["aws"]["TOPIC"], "shop-test-aws-topic");
    assert_eq!(d["environments"][0]["targets"][0]["extensions"], serde_json::json!(["provides"]));

    // every target needs the variable
    let azure = azure::target("azure").subscription("s").region("italynorth");
    assert!(errors(good().target(azure).leader(targets![target()])).iter().any(|e| e.contains("required variable `TOPIC`")));
    assert!(errors(good().var("TOPIC", "x")).iter().any(|e| e.contains("already set")));
    let undeclared = Env::new().var("TOPIC", "x").target(target().extension(Provides("OTHER")));
    assert!(errors(undeclared).iter().any(|e| e.contains("does not declare")));
    let twice = Env::new().target(target().extension(Provides("TOPIC")).extension(Provides("TOPIC")));
    assert!(errors(twice).iter().any(|e| e.contains("two extensions named")));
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
    assert_eq!(d.protocol, rondine_deploy::PROTOCOL_VERSION);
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

#[test]
fn calls_private_apps_and_assets_are_checked() {
    let azure = azure::target("azure-eu").tenant("t").subscription("s").region("westeurope");
    let app = App::new("shop").calls("billing");
    let ok = Environments::new()
        .assets("web/dist")
        .env("dev", Env::new().target(local::target()).callee("billing", callee_url("http://localhost:8701")))
        .env("prod", Env::new().private().target(aws::target("aws-eu").account("1").region("eu-west-1")).callee("billing", callee("shared", "main")));
    assert_eq!(check(&app.manifest(), &ok), Vec::<String>::new());

    let bad = Environments::new().assets("../secrets").env(
        "prod",
        Env::new().private().target(azure.clone().app_registration("bill ing")).callee("email", callee("prod", "azure-eu")).callee("billing", callee_url("http://billing.acme.com")),
    )
    .env("test", Env::new().target(azure::target("azure-us").tenant("t").subscription("s").region("westeurope").app_registration("billing")));
    let errs = check(&app.manifest(), &bad).join("\n");
    for expected in [
        "assets folder `../secrets` must be a folder inside the workspace",
        "app registration `bill ing` must be a client ID, or a name",
        "target `azure-us` has an app registration, which only a private app uses",
        "says where `email` runs, but the app does not call it",
        "the address of `billing` must start with `https://`",
    ] {
        assert!(errs.contains(expected), "missing problem `{expected}` in:\n{errs}");
    }
}

#[test]
fn an_existing_application_insights_is_named_by_its_id() {
    let on = |t: azure::AzureTarget| Environments::new().env("prod", Env::new().target(t.tenant("t").subscription("s").region("westeurope")));
    let app = App::new("shop");
    let id = "/subscriptions/s-1/resourceGroups/my_group (eu)/providers/microsoft.insights/components/shared";
    for ok in [azure::target("azure-eu").no_logs(), azure::target("azure-eu").application_insights(&id.replace(' ', "."))] {
        assert_eq!(check(&app.manifest(), &on(ok)), Vec::<String>::new());
    }
    for bad in ["shared", "InstrumentationKey=1", id, "/subscriptions//resourceGroups/g/providers/microsoft.insights/components/x", "/subscriptions/s/resourceGroups/g/providers/Microsoft.Web/sites/x"] {
        let errs = check(&app.manifest(), &on(azure::target("azure-eu").application_insights(bad))).join("\n");
        assert!(errs.contains("is not the ID of an Application Insights resource"), "{bad}: {errs}");
    }
}

#[test]
fn backups_fit_the_cloud() {
    use rondine::prelude::*;
    let app = App::new("shop");
    let gcp = || gcp::target("gcp-us").project("p").region("us-central1");
    let aws = || aws::target("aws-eu").account("1").region("eu-west-1");
    let ok = Environments::new()
        .env("prod", Env::new().production().target(gcp()))
        .env("test", Env::new().backups(35.days()).target(aws()));
    assert_eq!(check(&app.manifest(), &ok), Vec::<String>::new());
    assert_eq!(Env::new().production().wanted_backup_days(), Some(7));
    assert_eq!(Env::new().production().no_backups().wanted_backup_days(), Some(0));
    assert_eq!(Env::new().wanted_backup_days(), None);
    let bad = Environments::new().env("prod", Env::new().production().backups(35.days()).target(aws()).target(gcp()));
    let errs = check(&app.manifest(), &bad).join("\n");
    assert!(errs.contains("asks for 35 days of backups, but target `gcp-us` (gcp) offers 7 days") && !errs.contains("`aws-eu` (aws) offers"), "{errs}");
}

#[test]
fn logs_are_kept_as_long_as_the_cloud_can() {
    use rondine::prelude::*;
    let app = App::new("shop");
    let errs = |days: u64, azure: fn(azure::AzureTarget) -> azure::AzureTarget| {
        let env = Env::new()
            .target(aws::target("aws-eu").account("1").region("eu-west-1").keep_logs(std::time::Duration::from_secs(days * 86_400)))
            .target(azure(azure::target("azure-eu").tenant("t").subscription("s").region("westeurope")).keep_logs(std::time::Duration::from_secs(days * 86_400)));
        check(&app.manifest(), &Environments::new().env("prod", env)).join("\n")
    };
    assert_eq!(errs(30, |t| t), "");
    let bad = errs(31, |t| t);
    assert!(bad.contains("keeps logs for 31 days, but target `aws-eu` (aws) offers [1, 3,") && !bad.contains("azure-eu"), "{bad}");
    let gcp = Env::new().target(gcp::target("gcp-us").project("p").region("us-central1").keep_logs(std::time::Duration::from_secs(0)));
    assert!(check(&app.manifest(), &Environments::new().env("prod", gcp)).join("\n").contains("offers 1 to 3650 days"));
    assert!(errs(3, |t| t).contains("target `azure-eu` (azure) offers 4 to 730 days"));
    assert!(errs(30, |t| t.no_logs()).contains("`keep_logs` only works with"));
}

#[test]
fn payloads_are_logged_for_a_limited_time() {
    let app = App::new("shop");
    let errs = |until: &str| check(&app.manifest(), &Environments::new().env("dev", Env::new().target(local::target()).log_payloads_until(until))).join("\n");
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
    let ahead = |days: i64| rondine::Timestamp::from_millis(now + days * 86_400_000).to_string();
    assert_eq!(errs(&ahead(6)), "");
    assert_eq!(errs(&ahead(-6)), "", "an old one does nothing");
    assert!(errs(&ahead(8)).contains("at most 7 days ahead"));
    assert!(errs("tomorrow").contains("is not a time"));
}

#[test]
fn the_log_level_is_described() {
    let level = |e: Env| describe(&app(), &Environments::new().env("dev", e)).environments[0].log_level;
    assert_eq!((level(Env::new()), level(Env::new().log_level(Level::Debug))), (None, Some(Level::Debug)));
}

#[test]
fn telemetry() {
    let app = App::new("shop");
    let with = |t: rondine::otel::Config| Environments::new().env("dev", Env::new().target(local::target()).telemetry(t));
    let good = with(otlp("https://otlp.eu01.nr-data.net").header_secret("api-key", "NEW_RELIC_KEY"));
    assert_eq!(check(&app.manifest(), &good), Vec::<String>::new());
    let d = describe(&app, &good);
    let e = &d.environments[0];
    assert!(e.secrets.contains("NEW_RELIC_KEY"), "`rondine secret set` accepts it");
    assert_eq!(e.telemetry.as_ref().unwrap().environment, "dev");
    assert_eq!(check(&app.manifest(), &with(otlp("http://localhost:4318").header("x-team", "a"))), Vec::<String>::new());
    for (bad, why) in [
        (otlp("http://otlp.example.com"), "https://"),
        (otlp("https://"), "https://"),
        (otlp("https://otlp.example.com/v1/logs/"), "leave `/v1/...` out"),
        (otlp("https://user:pw@otlp.example.com"), "no credentials"),
        (otlp("https://otlp.example.com").header("a b", "1"), "not a valid header"),
        (otlp("https://otlp.example.com").header("Content-Type", "x"), "can't be changed"),
        (otlp("https://otlp.example.com").header("Api-Key", "x").header_secret("api-key", "K"), "set twice"),
        (otlp("https://otlp.example.com").header_secret("api-key", "new relic"), "secret"),
    ] {
        let errs = check(&app.manifest(), &with(bad)).join("\n");
        assert!(errs.contains(why), "{why}: {errs}");
    }
}

/// What the documentation writes must work with the deploy prelude alone.
mod documented_durations {
    use rondine_deploy::{aws, prelude::*};

    #[test]
    fn days_need_no_other_import() {
        let _ = Env::new().backups(30.days()).target(aws::target("aws").account("111111111111").region("eu-west-1").keep_logs(30.days()));
    }
}

#[test]
fn memory_and_scaling() {
    let errors = |env: Env| check(&app().manifest(), &Environments::new().env("test", env));
    let on_aws = || aws::target("aws").account("1").region("eu-north-1");
    let on_azure = || azure::target("azure").subscription("s").region("italynorth");
    let edge = || cloudflare::target("edge").account("c");
    let none: [String; 0] = [];

    let all = on_aws().memory_mb(1024).max_instances(10).always_on(2);
    assert_eq!(errors(Env::new().target(all.clone())), none);
    assert_eq!(all.compute.label(), "m1024-i10-a2");
    assert!(errors(Env::new().target(all).private())[0].contains("the app is private"));
    assert!(errors(Env::new().target(on_aws().memory_mb(64)))[0].contains("128 to 10240 MB"));
    assert!(errors(Env::new().target(on_aws().max_instances(1).always_on(2)))[0].contains("`always_on` is 2, but 1 to 1"));
    assert!(errors(Env::new().target(on_azure().memory_mb(1024)))[0].contains("only 512, 2048 or 4096 MB"));

    let both = || Env::new().target(on_aws().memory_mb(1024)).target(edge()).leader(vec![on_aws().into()]);
    assert!(errors(both())[0].contains("Cloudflare always has 128 MB"));
    assert_eq!(errors(both().memory_may_differ()), none);
}

#[test]
fn models_of_a_cloud_only_work_there() {
    use rondine::hosted::ModelInfo;
    let app = App::new("shop").var_or("MODEL_ASSISTANT", "bedrock:some.model").secret("KEY").model_info(ModelInfo { var: "MODEL_ASSISTANT", key: Some("KEY"), list: false });
    let aws = aws::target("aws-eu").account("1").region("eu-west-1");
    let gcp = gcp::target("gcp-eu").project("acme").region("europe-west1");
    let errs = |env: Env| check(&app.manifest(), &Environments::new().env("test", env));

    // no key needed
    assert_eq!(errs(Env::new().target(&aws)), Vec::<String>::new());
    let wrong = errs(Env::new().target(local::target())).join("\n");
    assert!(wrong.contains("target `local` has no `bedrock`: it is part of AWS"), "{wrong}");
    assert_eq!(errs(Env::new().targets(targets![&aws, &gcp])).iter().filter(|e| e.contains("target `gcp-eu` has no `bedrock`")).count(), 1);

    // every target can have its own
    let own = Env::new().targets(targets![&aws, &gcp.clone().var("MODEL_ASSISTANT", "anthropic:claude-opus-5-6")]);
    let missing = errs(own.clone()).join("\n");
    assert!(missing.contains("does not provide the secret `KEY`") && !missing.contains("has no `bedrock`"), "{missing}");
    assert!(!errs(own.clone().secret("KEY")).join("\n").contains("MODEL_ASSISTANT"));
    let vars = &rondine_deploy::describe(&app, &Environments::new().env("test", own.var("MODEL_ASSISTANT", "bedrock:b"))).environments[0].extension_vars;
    assert_eq!((vars["aws-eu"].len(), vars["gcp-eu"]["MODEL_ASSISTANT"].as_str()), (0, "anthropic:claude-opus-5-6"));
    assert!(errs(Env::new().target(aws.clone().var("NOPE", "x"))).join("\n").contains("sets variable `NOPE` on target `aws-eu`"));

    let other = || Env::new().target(local::target()).var("MODEL_ASSISTANT", "anthropic:claude-opus-5-6");
    assert!(errs(other()).join("\n").contains("does not provide the secret `KEY`"));
    assert_eq!(errs(other().secret("KEY")), Vec::<String>::new());
}

#[test]
fn every_cloud_target_has_somebody_to_send_emails() {
    use rondine::email::EmailInfo;
    let app = App::new("shop").var_or("EMAIL_RECEIPTS", "local").var_or("EMAIL_CLOUDFLARE_ACCOUNT", "none").secret("KEY").email_info(EmailInfo { var: "EMAIL_RECEIPTS", key: Some("KEY") });
    let aws = aws::target("aws-eu").account("1").region("eu-west-1");
    let errs = |app: &App, env: Env| check(&app.manifest(), &Environments::new().env("test", env));
    let none = Vec::<String>::new();

    // a local target keeps them: no key, whatever is set
    assert_eq!(errs(&app, Env::new().target(local::target())), none);
    assert_eq!(errs(&app, Env::new().target(local::target()).var("EMAIL_RECEIPTS", "orders@acme.com")), none);

    let missing = errs(&app, Env::new().target(&aws));
    assert!(missing.len() == 1 && missing[0].contains("target `aws-eu` has nobody to send emails"), "{missing:?}");
    let by = |s: &str| Env::new().target(&aws).var("EMAIL_RECEIPTS", s);
    assert!(errs(&app, by("ses:orders@acme.com"))[0].contains("the sender's address is not valid"));
    assert!(errs(&app, by("Acme"))[0].contains("has no `@`"));

    // the cloud's own service needs no key; Cloudflare elsewhere needs one, and an account
    let edge = cloudflare::target("edge").account("1");
    let gcp = gcp::target("gcp").project("p").region("us-central1");
    assert_eq!(errs(&app, by("Acme <orders@acme.com>")), none);
    let default = || Env::new().var("EMAIL_RECEIPTS", "Acme <orders@acme.com>");
    assert_eq!(errs(&app, default().target(edge)), none);
    let e = errs(&app, default().target(&gcp)).join("\n");
    assert!(e.contains("`EMAIL_CLOUDFLARE_ACCOUNT` is not the ID of an account") && e.contains("does not provide the secret `KEY`"), "{e}");
    assert_eq!(errs(&app, default().target(&gcp).var("EMAIL_CLOUDFLARE_ACCOUNT", "0123456789abcdef0123456789abcdef").secret("KEY")), none);

    // your own mail server, only in a cluster
    let app = App::new("shop").var_or("EMAIL_RECEIPTS", "local").var_or("EMAIL_CLOUDFLARE_ACCOUNT", "none").var_or("EMAIL_SMTP", "").secret("KEY").email_info(EmailInfo { var: "EMAIL_RECEIPTS", key: Some("KEY") });
    let cluster = k8s::target("k8s").context("prod").registry("ghcr.io/acme");
    let by = |smtp: &str| default().target(&cluster).var("EMAIL_SMTP", smtp);
    assert_eq!(errs(&app, by("smtp://mail.acme.com")), none);
    assert_eq!(errs(&app, by("smtp://shop@mail.acme.com").secret("KEY")), none);
    assert!(errs(&app, by("smtp://shop@mail.acme.com")).join("\n").contains("does not provide the secret `KEY`"));
    assert!(errs(&app, by("smtp://shop:pw@mail.acme.com").secret("KEY")).join("\n").contains("the password doesn't belong here"));
    assert_eq!(errs(&app, default().target(&aws).var("EMAIL_SMTP", "smtp://mail.acme.com")), none);
}

#[test]
fn base_images_of_jobs() {
    use rondine::jobs::{JobDef, JobDescriptor, Size};
    let job = |name, base| JobDef { info: JobDescriptor { name, size: Size::Small, base }, run: std::sync::Arc::new(|_| Box::pin(async {})) };
    let envs = Environments::new().env("dev", Env::new().target(local::target()));
    let errors = |bases: &[&'static str]| {
        let names = ["one", "two"];
        let app = bases.iter().zip(names).fold(app(), |a, (b, name)| a.job(job(name, Some(*b)))).job(job("plain", None));
        check(&app.manifest(), &envs)
    };
    let a = "me/chrome@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let b = "docker.io/me/chrome@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    assert_eq!(errors(&[a, a]), Vec::<String>::new());
    assert!(errors(&["me/chrome:1"])[0].contains("rondine jobs image me/chrome:1"));
    assert!(errors(&[a, b])[0].contains("different versions of the image docker.io/me/chrome"));
}

/// The `rondine` command reads these names.
#[test]
fn cpu_settings_of_google_cloud() {
    let settings = |t: gcp::GcpTarget| {
        let v = serde_json::to_value(Env::new().target(t)).unwrap();
        (v["targets"][0]["cpu_idle"].clone(), v["targets"][0]["startup_cpu_boost"].clone())
    };
    let t = gcp::target("gcp").project("p").region("us-central1");
    assert_eq!(settings(t.clone()), (true.into(), true.into()));
    assert_eq!(settings(t.clone().cpu_idle(false)), (false.into(), true.into()));
    assert_eq!(settings(t.startup_cpu_boost(false)), (true.into(), false.into()));
}

#[endpoint(GET "/me")]
async fn me(user: User) -> String {
    user.id().to_owned()
}

#[endpoint(GET "/hello")]
async fn hello(user: Option<User>) -> String {
    user.map(|u| u.id().to_owned()).unwrap_or_default()
}

#[test]
fn user_sign_in() {
    let errors = |app: App, env: Env| check(&app.manifest(), &Environments::new().env("test", env));
    let cloud = || Env::new().target(aws::target("aws").account("1").region("eu-north-1"));
    let here = || Env::new().target(local::target());
    let good = || oidc("https://issuer.example.com").audience("shop-api");

    for app in [|| app().endpoint(me), || app().endpoint(hello)] {
        assert_eq!(errors(app(), cloud().sign_in(good())), Vec::<String>::new());
        assert!(errors(app(), cloud())[0].contains("does not say who signs users in"));
        assert_eq!(errors(app(), here()), Vec::<String>::new(), "test users");
        assert_eq!(errors(app(), here().sign_in(oidc("http://localhost:8080").audience("shop"))), Vec::<String>::new());
    }
    let with = |c| errors(app().endpoint(me), cloud().sign_in(c));
    assert!(with(oidc("https://issuer.example.com"))[0].contains("the audience is missing"));
    assert!(with(oidc("http://issuer.example.com").audience("x"))[0].contains("must start with https://"));
    assert!(with(oidc("http://localhost:8080").audience("x"))[0].contains("only exists on this computer"));
    assert!(errors(app(), cloud().sign_in(good()))[0].contains("no endpoint takes a `User`"));

    let d = serde_json::to_value(describe(&app().endpoint(me), &Environments::new().env("test", cloud().sign_in(good())))).unwrap();
    assert_eq!(d["environments"][0]["sign_in"], serde_json::json!({ "issuer": "https://issuer.example.com", "audience": "shop-api" }));
}

#[test]
fn calls_on_behalf_of_a_user() {
    let app = |name| App::new("orders").endpoint(me).calls(name);
    let with = |x| Env::new().target(aws::target("aws").account("1").region("eu-north-1")).sign_in(oidc("https://issuer.example.com").audience("orders-api").exchange(x));
    let errors = |app: App, env: Env| check(&app.manifest(), &Environments::new().env("test", env)).join("\n");
    let good = || token_exchange("orders", "ORDERS_CLIENT_SECRET").app("billing", "billing-api");
    assert_eq!(errors(app("billing"), with(good())), "");
    assert_eq!(errors(app("billing"), with(entra_on_behalf_of("id", "ORDERS_CLIENT_SECRET").app("billing", "api://b/.default"))), "");
    for (why, app, env) in [
        ("does not call it", app("email"), with(good())),
        ("the app does not use", app("billing"), with(good().mcp("crm", "crm-api"))),
        ("is for no app", app("billing"), with(token_exchange("orders", "S"))),
        ("no client ID", app("billing"), with(token_exchange("", "S").app("billing", "b"))),
        ("name of a secret", app("billing"), with(token_exchange("orders", "the secret itself").app("billing", "b"))),
        ("no valid audience", app("billing"), with(token_exchange("orders", "S").app("billing", ""))),
        ("has spaces", app("billing"), with(good().scopes("billing", &["a b"]))),
        ("which the app declares too", app("billing").secret("ORDERS_CLIENT_SECRET"), with(good()).secret("ORDERS_CLIENT_SECRET")),
        ("can't tell who is calling", app("billing"), with(good()).callee("billing", callee_url("https://billing.example.com"))),
    ] {
        let found = errors(app, env);
        assert!(found.contains(why), "{why}: {found}");
    }
    assert_eq!(errors(App::new("orders").endpoint(me).mcp_info("crm"), with(token_exchange("orders", "S").mcp("crm", "crm-api"))), "");
    let d = serde_json::to_value(describe(&app("billing"), &Environments::new().env("test", with(good())))).unwrap();
    let env = &d["environments"][0];
    assert_eq!(env["sign_in"]["exchange"], serde_json::json!({ "way": "token_exchange", "client_id": "orders", "client_secret": "ORDERS_CLIENT_SECRET", "apps": { "billing": { "audience": "billing-api" } } }));
    assert_eq!(env["secrets"], serde_json::json!(["ORDERS_CLIENT_SECRET"]), "`rondine secret set` accepts it");
}

#[test]
fn endpoints_as_tools() {
    use rondine::app::{EndpointDef, EndpointTool, Hints, Inputs};
    use rondine::http::Method;
    let tool = EndpointTool { name: "find", title: None, description: "Finds it.", hints: Hints::default(), described: &[], inputs: Inputs::default };
    let mut endpoint = EndpointDef::new(Method::GET, "/find", "find", |_, _| Box::pin(async { RawResponse::new(StatusCode::OK) })).tool(tool);
    endpoint.user = rondine::sign_in::TakesUser::Required;
    let app = App::new("desk").endpoint(endpoint);
    let errors = |sign_in, private| {
        let env = Env::new().sign_in(sign_in).target(aws::target("aws").account("1").region("eu-north-1"));
        check(&app.manifest(), &Environments::new().env("prod", if private { env.private() } else { env }))
    };
    let id = || oidc("https://id.acme.com").audience("desk");
    assert!(errors(id().scopes(&["openid", "api://desk/access"]).address("https://desk.acme.com/"), false).is_empty());
    assert!(errors(id(), true).iter().any(|e| e.contains("`find` is a tool for MCP clients, but the app is private")));
    for (wrong, why) in [(id().scopes(&["a b"]), "the scope `a b`"), (id().scopes(&["a\"b"]), "the scope"), (id().address("http://desk.acme.com"), "the address"), (id().address("https://desk.acme.com/\""), "the address")] {
        let errs = errors(wrong, false);
        assert!(errs.len() == 1 && errs[0].contains(why), "{errs:?}");
    }
}

#[test]
fn defaults_per_cloud() {
    use rondine::app::Cloud;
    let errors = |app: App, targets: Vec<Target>| check(&app.manifest(), &Environments::new().env("prod", Env::new().targets(targets)));
    let on_aws = || aws::target("aws").account("1").region("eu-north-1");
    let on_cf = || cloudflare::target("edge").account("1");
    // no default for all: each target needs one for its cloud, or a value
    let app = || App::new("search").var("MB").var_on(Cloud::Cloudflare, "MB", "32");
    assert_eq!(errors(app(), targets![on_cf()]), Vec::<String>::new());
    assert!(errors(app(), targets![on_cf(), on_aws()])[0].contains("required variable `MB`"));
    assert_eq!(errors(app(), targets![on_cf(), on_aws().var("MB", "300")]), Vec::<String>::new());
    assert!(errors(app(), targets![local::target()])[0].contains("required variable `MB`"));
    // the manifest says it, and only for apps that have it
    let json = |app: App| serde_json::to_value(app.manifest()).unwrap()["vars"].clone();
    assert_eq!(json(app()), serde_json::json!([{ "name": "MB", "default": null, "on": { "cloudflare": "32" } }]));
    assert_eq!(json(App::new("x").var_or("A", "1")), serde_json::json!([{ "name": "A", "default": "1" }]));
    // mistakes
    let wrong = |app: App| app.validate().unwrap_err().join("\n");
    assert!(wrong(App::new("x").var_on(Cloud::Aws, "MB", "1")).contains("isn't declared before it"));
    assert!(wrong(app().var_on(Cloud::Cloudflare, "MB", "64")).contains("two defaults on cloudflare"));
}

#[test]
fn an_environment_lists_models() {
    use rondine::hosted::ModelInfo;
    let app = App::new("team").var_or("MODELS_TEAM", "").secret("KEY").model_info(ModelInfo { var: "MODELS_TEAM", key: Some("KEY"), list: true });
    let aws = aws::target("aws-eu").account("1").region("eu-west-1");
    let gcp = gcp::target("gcp-eu").project("acme").region("europe-west1");
    let errs = |env: Env| check(&app.manifest(), &Environments::new().env("test", env));
    let none = Vec::<String>::new();

    // no model needs a key
    assert_eq!(errs(Env::new().target(&aws)), none);
    assert_eq!(errs(Env::new().target(&aws).var("MODELS_TEAM", "a = bedrock:x.y, bedrock:x.z")), none);
    // one needs the app's key, another one its own, which the app doesn't know
    let mixed = Env::new().target(&aws).var("MODELS_TEAM", "a = bedrock:x.y, b = anthropic:c, d = openai:e@https://r.example/v1 (ROUTER_KEY)");
    let missing = errs(mixed.clone()).join("\n");
    assert!(missing.contains("does not provide the secret `KEY`") && missing.contains("with the secret `ROUTER_KEY`"), "{missing}");
    assert_eq!(errs(mixed.clone().secret("KEY").secret("ROUTER_KEY")), none);
    assert!(errs(mixed.secret("KEY").secret("ROUTER_KEY").secret("MORE")).join("\n").contains("provides secret `MORE`"));
    assert_eq!(errs(Env::new().target(&aws).var("MODELS_TEAM", "openai:e (ROUTER_KEY)").secret("ROUTER_KEY")), none);

    // each target can have a list of its own
    let two = Env::new().targets(targets![&aws, &gcp]).var("MODELS_TEAM", "a = bedrock:x.y");
    let wrong = errs(two).join("\n");
    assert!(wrong.contains("lists `a`, but target `gcp-eu` has no `bedrock`"), "{wrong}");
    assert_eq!(errs(Env::new().targets(targets![aws.clone().var("MODELS_TEAM", "a = bedrock:x.y"), gcp.clone().var("MODELS_TEAM", "a = vertex:z")])), none);
    assert!(errs(Env::new().target(&aws).var("MODELS_TEAM", "a = bedrock:x.*")).join("\n").contains("patterns aren't supported yet"));
}

#[test]
fn a_cluster_is_shared() {
    let app = || App::new("x").var_on(rondine::app::Cloud::K8s, "MB", "64");
    let on = || k8s::target("k8s").context("prod");
    let wrong = |e: Environments| check(&app().manifest(), &e).join("\n");
    let good = Environments::new().env("prod", Env::new().production().no_backups().target(on().memory_mb(128).requests_per_instance(5))).env("test", Env::new().target(on()));
    assert_eq!(wrong(good), "", "apps and environments may share one, also with production");
    assert!(wrong(Environments::new().env("test", Env::new().target(k8s::target("k8s")))).contains(".context("));
    assert!(wrong(Environments::new().env("prod", Env::new().production().target(on()))).contains(".no_backups()"));
    assert!(wrong(Environments::new().env("test", Env::new().target(on().memory_mb(64)))).contains("memory"));
    let all = on().cpu(0.25).cpu_limit(2.0).scale_to_zero_after(15.minutes()).scale_down_delay(30.seconds()).node_selector("disk", "ssd").toleration("for", "apps", "NoSchedule");
    let all = all.work(|w| w.memory_mb(2048).requests_per_instance(4).cpu(1.0)).patch(k8s::Part::Web, serde_json::json!({ "spec": {} })).postgres(k8s::dedicated().disk_gb(50)).storage(k8s::s3("https://s3.example.com")).accept_data_loss();
    let test = |t: k8s::K8sTarget| Environments::new().env("test", Env::new().target(t));
    assert_eq!(wrong(test(all.clone())), "");
    let t = serde_json::to_value(describe(&app(), &test(all))).unwrap()["environments"][0]["targets"][0]["options"].clone();
    assert_eq!((&t["pods"]["scale_to_zero_after"], &t["work"]["cpu"], &t["patches"][0][0], &t["postgres"]["dedicated"]["disk_gb"]), (&900.into(), &1.0.into(), &"web".into(), &50.into()), "{t}");
    for (t, why) in [
        (on().cpu(2.0).cpu_limit(1.0), "is less than"),
        (on().cpu_limit(1.0).work(|w| w.cpu(2.0)), "of `.work(..)` is less than"),
        (on().scale_to_zero_after(2.hours()), "at most an hour"),
        (on().work(|w| w.memory_mb(64)), "the memory is 64 MB"),
        (on().patch(k8s::Part::Work, 1.into()), "not an object"),
        (on().postgres(k8s::dedicated().instances(2)), "one or three"),
        (on().storage(k8s::s3("s3.example.com")), "the address of the storage"),
    ] {
        assert!(wrong(test(t)).contains(why), "{why}");
    }
    let t = describe(&app(), &Environments::new().env("test", Env::new().target(on().registry("ghcr.io/acme").pull_secret("pull"))));
    let t = &serde_json::to_value(t).unwrap()["environments"][0]["targets"][0];
    assert_eq!((&t["provider"], &t["context"], &t["registry"], &t["pull_secret"]), (&"k8s".into(), &"prod".into(), &"ghcr.io/acme".into(), &"pull".into()), "{t}");
}

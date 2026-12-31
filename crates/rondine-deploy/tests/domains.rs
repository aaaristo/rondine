//! `.domain(..)` and `.behind_cloudflare()`.

use rondine::App;
use rondine_deploy::{aws, azure, check, cloudflare, gcp, Env, Environments};

const CF: &str = "0123456789abcdef0123456789abcdef";

fn errors(envs: Environments) -> Vec<String> {
    check(&App::new("shop").manifest(), &envs)
}
fn one(env: Env) -> Vec<String> {
    errors(Environments::new().env("test", env))
}
fn on_aws() -> aws::AwsTarget {
    aws::target("aws").account("1").region("eu-west-1")
}
fn on_azure() -> azure::AzureTarget {
    azure::target("azure").subscription("s").region("westeurope")
}
fn on_gcp() -> gcp::GcpTarget {
    gcp::target("gcp").project("p").region("europe-west1")
}

#[test]
fn every_cloud_takes_a_domain() {
    let env = Env::new()
        .target(on_aws().domain("a.example.com"))
        .target(on_azure().domain("b.example.com"))
        .target(on_gcp().domain("c.example.com"))
        .target(cloudflare::target("cf").account(CF).domain("d.example.com"));
    assert_eq!(one(env), Vec::<String>::new());
    let behind = Env::new()
        .target(on_azure().domain("example.com").behind_cloudflare())
        .target(on_gcp().domain("c.example.com").behind_cloudflare().cloudflare_account(CF));
    assert_eq!(one(behind), Vec::<String>::new());
}

#[test]
fn what_cannot_work_is_refused() {
    let only = |env: Env, part: &str| {
        let e = one(env);
        assert!(e.len() == 1 && e[0].contains(part), "{part}: {e:?}");
    };
    only(Env::new().target(on_aws().domain("https://a.example.com")), "not a domain");
    only(Env::new().private().target(on_aws().domain("a.example.com")), "private");
    only(Env::new().target(on_azure().behind_cloudflare()), "no domain");
    only(Env::new().target(on_azure().domain("example.com")), "top of a zone");
    only(Env::new().target(on_gcp().domain("a.example.com").cloudflare_account(CF)), "only `.behind_cloudflare()`");
    only(Env::new().target(on_gcp().domain("a.example.com").behind_cloudflare().cloudflare_account("acme")), "32 characters");
    only(Env::new().target(on_aws().domain("a.example.com")).target(on_gcp().domain("a.example.com")), "several targets");
}

#[test]
fn a_domain_belongs_to_one_environment() {
    let envs = Environments::new()
        .env("test", Env::new().target(on_aws().domain("a.example.com")))
        .env("other", Env::new().target(on_aws().domain("a.example.com")));
    let e = errors(envs);
    assert!(e.len() == 1 && e[0].contains("env `other`") && e[0].contains("env `test`"), "{e:?}");
}

/// Open question in docs/design/custom-domains.md: a load balancer or Cloudflare?
#[test]
fn google_cloud_in_production_needs_a_decision() {
    let env = |t: gcp::GcpTarget| one(Env::new().production(true).target(t));
    assert!(env(on_gcp().domain("a.example.com"))[0].contains("doesn't recommend"));
    assert_eq!(env(on_gcp().domain("a.example.com").behind_cloudflare()), Vec::<String>::new());
    assert_eq!(env(on_gcp()), Vec::<String>::new());
}

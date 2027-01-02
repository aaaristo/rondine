//! `rondine login`: signing in with each provider's own tool.

use super::env::{Env, Provider};
use super::{s, AppCtx};
use super::target::{aws_profile, target_ctx};
use serde_json::Value;
use std::io::{BufRead, Write};

// --------------------------------------------------------------------- login

/// Writes an AWS SSO profile into `~/.aws/config` if it is missing.
fn ensure_sso_profile(profile: &str, t: &Value) -> Result<(), String> {
    let home = std::env::var("HOME").map_err(|_| "HOME is not set")?;
    let path = std::path::Path::new(&home).join(".aws").join("config");
    let existing = std::fs::read_to_string(&path).unwrap_or_default();
    if existing.contains(&format!("[profile {profile}]")) {
        return Ok(());
    }
    let account = t["account"].as_str().ok_or("the target declares no account")?;
    let region = t["region"].as_str().unwrap_or("us-east-1");
    let section = format!(
        "\n[profile {profile}]\n# managed by rondine login\nsso_start_url = {}\nsso_region = {region}\nsso_account_id = {account}\nsso_role_name = {}\nregion = {region}\n",
        t["sso"]["start_url"].as_str().unwrap_or_default(),
        t["sso"]["role"].as_str().unwrap_or_default()
    );
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(s)?;
    }
    let mut f = std::fs::OpenOptions::new().create(true).append(true).open(&path).map_err(s)?;
    f.write_all(section.as_bytes()).map_err(s)?;
    println!("  added profile `{profile}` to {}", path.display());
    Ok(())
}

fn run_tool(program: &str, args: &[&str]) -> Result<(), String> {
    let status = std::process::Command::new(program)
        .args(args)
        .status()
        .map_err(|e| format!("cannot run `{program}` (is it installed?): {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("`{program} {}` failed", args.join(" ")))
    }
}

/// The two browser sign-ins of the AWS CLI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AwsSignIn {
    /// `aws login`: console credentials.
    Login,
    /// `aws sso login`: IAM Identity Center.
    Sso,
}

/// How an AWS profile signs in, or `None` if neither the target nor the profile says.
fn aws_sign_in(sso_declared: bool, setting: impl Fn(&str) -> Option<String>) -> Option<AwsSignIn> {
    if sso_declared {
        Some(AwsSignIn::Sso)
    } else if setting("login_session").is_some() {
        Some(AwsSignIn::Login)
    } else if setting("sso_session").or_else(|| setting("sso_start_url")).is_some() {
        Some(AwsSignIn::Sso)
    } else {
        None
    }
}

/// One setting of an AWS CLI profile; `None` if it is unset or the profile does not exist.
fn aws_profile_setting(profile: &str, key: &str) -> Option<String> {
    let out = std::process::Command::new("aws").args(["configure", "get", key, "--profile", profile]).output().ok()?;
    let value = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    (out.status.success() && !value.is_empty()).then_some(value)
}

fn parse_aws_sign_in(answer: &str) -> Option<AwsSignIn> {
    match answer.trim() {
        "1" => Some(AwsSignIn::Login),
        "2" => Some(AwsSignIn::Sso),
        _ => None,
    }
}

fn ask_aws_sign_in(target: &str, profile: &str) -> Result<AwsSignIn, String> {
    use std::io::IsTerminal;
    if !std::io::stdin().is_terminal() {
        return Err(format!(
            "{target}: AWS profile `{profile}` does not say how it signs in; run `aws login --profile {profile}` or \
             `aws sso login --profile {profile}`, then retry"
        ));
    }
    println!("{target}: how do you sign in to AWS profile `{profile}`?");
    println!("  1) aws login      (AWS console sign-in)");
    println!("  2) aws sso login  (IAM Identity Center)");
    print!("Choose 1 or 2: ");
    let _ = std::io::stdout().flush();
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line).map_err(s)?;
    parse_aws_sign_in(&line).ok_or_else(|| "cancelled".to_owned())
}

/// The Cloudflare account that `t` needs a login for: its own, or the one of a Worker in front of it, also one that only receives
/// emails (`mail`).
/// The inner `None` is an account that the code doesn't name.
fn cloudflare_account(t: &Value, mail: bool) -> Option<Option<&str>> {
    if t["provider"] == "cloudflare" {
        Some(t["account"].as_str())
    } else {
        (t["behind_cloudflare"] == true || mail).then(|| t["cloudflare_account"].as_str())
    }
}

/// Signs in with `cf`, Cloudflare's CLI, unless that was done before. Where it can't run, [`login`] uses Wrangler.
fn cloudflare_login(name: &str, env: &Env<'_>, account: &str) -> Result<(), String> {
    let tools = rondine_cloudflare::provision::Tools::for_project(&env.root);
    if let Err(e) = tools.ensure_cf(|| println!("{name}: installing cf, Cloudflare's CLI, in .rondine/tools…")) {
        println!("{name}: cannot use cf, so trying Wrangler instead: {}", e.message());
        return Ok(());
    }
    if !tools.cf_signed_in(account) {
        println!("{name}: signing in with cf. In the browser, also turn on the permission to create account API tokens…");
        if !tools.users_cf(account).args(["auth", "login"]).status().map_err(s)?.success() {
            return Err(format!("{name}: `cf auth login` failed"));
        }
    }
    if !tools.cf_creates_tokens(account) {
        println!(
            "{name}: the cf login may not create account API tokens, which Rondine needs. To change that, run `{} auth login --force` and turn that permission on in the browser",
            tools.cf().display()
        );
    }
    Ok(())
}

/// Signs in everywhere the apps are deployed, once per target and account: all apps of a project use the same ones.
pub(super) async fn login_all(apps: &[AppCtx<'_>]) -> Result<(), String> {
    let mut done: Vec<(&str, Option<Option<&str>>)> = Vec::new();
    for a in apps {
        for t in &a.env.targets {
            let account = cloudflare_account(t, !super::mail::through_cloudflare(&a.manifest, &a.env, t).is_empty());
            let place = (t["name"].as_str().unwrap_or_default(), account);
            if !done.contains(&place) {
                login(&a.m.name, &a.env, t, account).await?;
                done.push(place);
            }
        }
    }
    Ok(())
}

/// Checks that the signed-in identity reaches the declared account (each provisioner's status
/// performs that identity check), signing in with the provider's own tool when it does not.
async fn login(app: &str, env: &Env<'_>, t: &Value, cloudflare: Option<Option<&str>>) -> Result<(), String> {
    let name = t["name"].as_str().unwrap_or("?").to_owned();
    let provider = Provider::of(t)?;
    let no_token = std::env::var("CLOUDFLARE_API_TOKEN").map_or(true, |t| t.is_empty());
    if let Some(account) = cloudflare.filter(|_| no_token) {
        match account {
            Some(account) => cloudflare_login(&name, env, account)?,
            None if provider == Provider::Cloudflare => return Err(format!("{name}: declare the Cloudflare account id with `.account(..)`")),
            None => println!("{name}: to sign in to Cloudflare here too, add `.cloudflare_account(\"…\")` to the target"),
        }
    }
    let refused = match target_ctx(app, env, t, None).await {
        Ok(ctx) => match ctx.status().await {
            Ok(st) => {
                println!("{name}: ✓ signed in, account {}", st.account);
                return Ok(());
            }
            Err(e) => e,
        },
        // no login that works yet
        Err(e) if provider == Provider::Cloudflare => e,
        Err(e) => return Err(e),
    };
    match provider {
        Provider::Aws => {
            let Some(profile) = aws_profile(app, t) else {
                return Err(format!(
                    "{name}: no valid AWS credentials for the declared account. Declare `.sso(start_url, role)` or `.profile(..)` on the target"
                ));
            };
            if t["sso"].is_object() {
                ensure_sso_profile(&profile, t)?;
            }
            let method = match aws_sign_in(t["sso"].is_object(), |key| aws_profile_setting(&profile, key)) {
                Some(m) => m,
                None => ask_aws_sign_in(&name, &profile)?,
            };
            println!("{name}: signing in with AWS profile `{profile}`…");
            match method {
                AwsSignIn::Login => run_tool("aws", &["login", "--profile", &profile])?,
                AwsSignIn::Sso => run_tool("aws", &["sso", "login", "--profile", &profile])?,
            }
        }
        Provider::Azure => {
            println!("{name}: signing in with the Azure CLI…");
            match t["tenant"].as_str() {
                Some(tenant) => run_tool("az", &["login", "--tenant", tenant])?,
                None => run_tool("az", &["login"])?,
            }
        }
        Provider::Gcp => {
            println!("{name}: signing in with gcloud…");
            run_tool("gcloud", &["auth", "login"])?;
        }
        Provider::Cloudflare => {
            if std::env::var("CLOUDFLARE_API_TOKEN").is_ok_and(|t| !t.is_empty()) {
                return Err(format!("{name}: CLOUDFLARE_API_TOKEN is set, but does not work here: {refused}"));
            }
            println!("{name}: signing in with Wrangler…");
            let status = rondine_cloudflare::provision::Tools::for_project(&env.root).users_wrangler().map_err(s)?.arg("login").status().map_err(s)?;
            if !status.success() {
                return Err(format!("{name}: `wrangler login` failed"));
            }
        }
    }
    let st = target_ctx(app, env, t, None)
        .await?
        .status()
        .await
        .map_err(|e| format!("{name}: still not signed in to the declared account: {e}"))?;
    println!("{name}: ✓ signed in, account {}", st.account);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_target_behind_cloudflare_needs_that_login_too() {
        let t = |v: Value| cloudflare_account(&v, v["mail"] == true).map(|a| a.map(str::to_owned));
        assert_eq!(t(serde_json::json!({ "provider": "cloudflare", "account": "a" })), Some(Some("a".into())));
        assert_eq!(t(serde_json::json!({ "provider": "gcp", "behind_cloudflare": true, "cloudflare_account": "b" })), Some(Some("b".into())));
        assert_eq!(t(serde_json::json!({ "provider": "azure", "behind_cloudflare": true })), Some(None), "the code doesn't say which");
        assert_eq!(t(serde_json::json!({ "provider": "gcp", "mail": true, "cloudflare_account": "b" })), Some(Some("b".into())));
        assert_eq!(t(serde_json::json!({ "provider": "aws", "account": "1" })), None);
    }

    #[test]
    fn aws_sign_in_follows_the_profile() {
        let with = |key: &'static str| move |k: &str| (k == key).then(|| "x".to_owned());
        assert_eq!(aws_sign_in(false, with("login_session")), Some(AwsSignIn::Login));
        assert_eq!(aws_sign_in(false, with("sso_session")), Some(AwsSignIn::Sso));
        assert_eq!(aws_sign_in(false, with("sso_start_url")), Some(AwsSignIn::Sso));
        assert_eq!(aws_sign_in(true, |_| None), Some(AwsSignIn::Sso), "declared on the target");
        assert_eq!(aws_sign_in(false, |_| None), None, "ask");
        assert_eq!(parse_aws_sign_in("1\n"), Some(AwsSignIn::Login));
        assert_eq!(parse_aws_sign_in("2"), Some(AwsSignIn::Sso));
        assert_eq!(parse_aws_sign_in(""), None);
    }
}

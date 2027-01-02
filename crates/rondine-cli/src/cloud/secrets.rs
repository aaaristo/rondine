//! Secrets and encryption keys: what an environment needs, `rondine secret`, and the keys that `up` creates.

use super::env::{strings, target_var, Env};
use super::target::{target_ctx, TargetCtx};
use super::{s, AppCtx, Command};
use crate::project::Project;
use crate::solution::list;
use rondine::app::var_default;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, Write};

// ---------------------------------------------------------------- encryption

/// The secrets with the environment's encryption keys, if the app has encrypted fields.
pub(super) fn encryption_keys(manifest: &Value, env: &Env<'_>) -> Vec<String> {
    let needed = manifest["tables"].as_array().into_iter().flatten().any(|t| t["encrypted"].as_array().is_some_and(|f| !f.is_empty()));
    let count = if needed { env.json["encryption_keys"].as_u64().unwrap_or(1) } else { 0 };
    (1..=count as u32).map(rondine::encrypted::key_name).collect()
}

/// A value for each missing key: the one another target of the environment has, or else a new one.
pub(super) async fn key_values(app: &str, env: &Env<'_>, missing: &BTreeSet<String>) -> Result<BTreeMap<String, String>, String> {
    let mut values = BTreeMap::new();
    if missing.is_empty() {
        return Ok(values);
    }
    let mut targets = Vec::new();
    for t in env.json["targets"].as_array().into_iter().flatten() {
        targets.push(target_ctx(app, env, t, None).await?);
    }
    for name in missing {
        let mut unreadable = None;
        for t in &targets {
            if t.secret_is_set(name).await? {
                match t.key_value(name).await? {
                    Some(v) => {
                        rondine::encrypted::parse_key(&v).map_err(|e| format!("{}: `{name}`: {e}", t.target()))?;
                        values.insert(name.clone(), v);
                        break;
                    }
                    None => unreadable = Some(t.target().to_owned()),
                }
            }
        }
        if values.contains_key(name) {
            continue;
        }
        if let Some(t) = unreadable {
            return Err(format!(
                "`{t}` already has the encryption key `{name}`, and Cloudflare doesn't let anyone read it again, so the other targets can't \
                 get the same one.\nTo give another target a key of its own (then never replicate tables between the two): \
                 `openssl rand -base64 32`, and store it with `rondine secret set {} {name} --target <target>`",
                env.name
            ));
        }
        let mut random = [0u8; 32];
        getrandom::getrandom(&mut random).map_err(|e| format!("no randomness for a key: {e}"))?;
        values.insert(name.clone(), rondine::encrypted::key_text(random));
    }
    Ok(values)
}

pub(super) async fn store_keys(ctx: &TargetCtx, missing: &[String], values: &BTreeMap<String, String>) -> Result<(), String> {
    for name in missing {
        let id = ctx.secret_set(name, &values[name]).await?;
        println!("  encryption key stored in {id}");
    }
    Ok(())
}

/// Reads one line from stdin, without echo when it is a terminal.
fn read_secret(prompt: &str) -> Result<String, String> {
    use std::io::IsTerminal;
    let tty = std::io::stdin().is_terminal();
    if tty {
        print!("{prompt}");
        let _ = std::io::stdout().flush();
        let _ = std::process::Command::new("stty").arg("-echo").stdin(std::process::Stdio::inherit()).status();
    }
    let mut line = String::new();
    let read = std::io::stdin().lock().read_line(&mut line);
    if tty {
        let _ = std::process::Command::new("stty").arg("echo").stdin(std::process::Stdio::inherit()).status();
        println!();
    }
    read.map_err(s)?;
    let value = line.trim_end_matches(['\n', '\r']).to_owned();
    if value.is_empty() {
        return Err("empty value".to_owned());
    }
    Ok(value)
}

fn local_secrets(p: &Project) -> BTreeMap<String, String> {
    std::fs::read_to_string(p.local_secrets()).ok().and_then(|t| serde_json::from_str(&t).ok()).unwrap_or_default()
}

/// The secrets that the app needs on this computer in the environment `name`, and that have no value. None if the environment has no local
/// target.
pub fn missing_locally(p: &Project, d: &Value, name: &str) -> Vec<String> {
    let Some(json) = d["environments"].as_array().into_iter().flatten().find(|e| e["name"] == name) else { return Vec::new() };
    let targets: Vec<&Value> = json["targets"].as_array().into_iter().flatten().filter(|t| t["provider"] == "local").collect();
    if targets.is_empty() {
        return Vec::new();
    }
    let env = Env { name: name.to_owned(), production: false, targets, leader: None, json, local: true, root: p.root.clone() };
    let set = local_secrets(p);
    let needed = with_telemetry(d["manifest"].clone(), &env);
    let names = needed["secrets"].as_array().into_iter().flatten().filter_map(|s| s["name"].as_str());
    // the keys of encrypted fields are always there on this computer
    names.filter(|n| !set.contains_key(*n) && !rondine::encrypted::is_key_name(n)).map(str::to_owned).collect()
}

/// The manifest without the keys of models and mailers that this environment doesn't use, because its cloud hosts the
/// ones it chose, or because it keeps its emails. One that it provides anyway stays.
pub(super) fn without_unneeded_keys(mut manifest: Value, env: &Env<'_>) -> Value {
    let list = |k: &str| manifest[k].as_array().cloned().unwrap_or_default();
    let (vars, provided) = (list("vars"), env.json["secrets"].as_array().cloned().unwrap_or_default());
    let mut chosen: Vec<(bool, Option<String>)> = Vec::new();
    let (models, emails) = (list("models"), list("emails"));
    for (m, email) in models.iter().map(|m| (m, false)).chain(emails.iter().map(|m| (m, true))) {
        let var = m["var"].as_str().unwrap_or_default();
        let declared = vars.iter().find(|v| v["name"] == var);
        for t in &env.targets {
            let default = declared.and_then(|v| var_default(v, t["provider"].as_str().unwrap_or_default())).unwrap_or_default();
            let setting = target_var(env, t, var).or(env.json["vars"][var].as_str()).unwrap_or(default);
            if m["list"] == true {
                chosen.push((false, m["key"].as_str().map(str::to_owned)));
                let models = rondine::hosted::list(setting).unwrap_or_default();
                chosen.extend(models.iter().filter(|x| rondine::hosted::parse(x.setting).is_none()).map(|x| (true, x.key.or(m["key"].as_str()).map(str::to_owned))));
                continue;
            }
            let keyless = if email {
                let smtp = rondine::email::SMTP_VAR;
                rondine::email::keyless(setting, t["provider"].as_str().unwrap_or_default(), target_var(env, t, smtp).or(env.json["vars"][smtp].as_str()).unwrap_or_default())
            } else {
                rondine::hosted::parse(setting).is_some()
            };
            chosen.push((!keyless, m["key"].as_str().map(str::to_owned)));
        }
    }
    let unneeded = rondine::hosted::unneeded_keys(chosen.iter().map(|(needs, k)| (*needs, k.as_deref())));
    if let Some(secrets) = manifest["secrets"].as_array_mut() {
        secrets.retain(|s| provided.contains(&s["name"]) || !s["name"].as_str().is_some_and(|n| unneeded.contains(&n)));
    }
    manifest
}

/// The secrets that the environment's lists of models name.
fn model_keys(manifest: &Value, env: &Env<'_>) -> Vec<Value> {
    let lists = manifest["models"].as_array().into_iter().flatten().filter(|m| m["list"] == true).filter_map(|m| m["var"].as_str());
    let settings = lists.flat_map(|var| env.targets.iter().filter_map(move |t| target_var(env, t, var).or(env.json["vars"][var].as_str())));
    settings.flat_map(|s| rondine::hosted::list(s).unwrap_or_default()).filter_map(|m| m.key.map(Value::from)).collect()
}

/// The manifest with exactly the secrets this environment needs, those of its telemetry, its exchange of tokens, its lists of models
/// and its encryption keys included.
pub(super) fn with_telemetry(manifest: Value, env: &Env<'_>) -> Value {
    let mut manifest = without_unneeded_keys(manifest, env);
    let models = model_keys(&manifest, env);
    for name in env.json["telemetry"]["secret_headers"].as_object().into_iter().flat_map(|h| h.values()).chain(env.json["sign_in"]["exchange"].get("client_secret")).chain(&models) {
        if let Some(have) = manifest["secrets"].as_array_mut().filter(|a| !a.iter().any(|s| s["name"] == *name)) {
            have.push(serde_json::json!({ "name": name }));
        }
    }
    let keys = encryption_keys(&manifest, env);
    if let Some(have) = manifest["secrets"].as_array_mut() {
        have.extend(keys.iter().map(|name| serde_json::json!({ "name": name })));
    }
    manifest
}

/// 32 random bytes, for a secret that `up` creates.
pub(super) fn random_secret() -> Result<String, String> {
    let mut random = [0u8; 32];
    getrandom::getrandom(&mut random).map_err(|e| format!("no randomness for a secret: {e}"))?;
    Ok(random.iter().map(|b| format!("{b:02x}")).collect())
}

fn check_secret(declared: &[String], env: &Env<'_>, name: &str) -> Result<(), String> {
    if !declared.iter().any(|d| d == name) {
        return Err(format!("the app does not declare a secret named `{name}`"));
    }
    if !rondine::encrypted::is_key_name(name) && !env.json["secrets"].as_array().is_some_and(|a| a.iter().any(|s| s == name)) {
        return Err(format!("environment `{}` does not provide `{name}`; add `.secret(\"{name}\")` to it", env.name));
    }
    Ok(())
}

/// The apps that declare a secret, all of which get its value.
fn declaring<'a, 'b>(apps: &'b [AppCtx<'a>], name: &str) -> Result<Vec<&'b AppCtx<'a>>, String> {
    if let [only] = apps {
        check_secret(&only.secrets, &only.env, name)?;
        return Ok(vec![only]);
    }
    let out: Vec<&AppCtx<'_>> = apps.iter().filter(|a| a.secrets.iter().any(|s| s == name)).collect();
    if out.is_empty() {
        return Err(format!("no app declares a secret named `{name}`"));
    }
    // each app's fields are encrypted with its own key
    if out.len() > 1 && rondine::encrypted::is_key_name(name) {
        return Err(format!("{} each have a key `{name}` of their own; choose one with `--app`", list(out.iter().map(|a| a.m.name.as_str()))));
    }
    for a in &out {
        check_secret(&a.secrets, &a.env, name)?;
    }
    println!("`{name}` is a secret of {}", list(out.iter().map(|a| a.m.name.as_str())));
    Ok(out)
}

/// The commands of a local environment.
pub(super) fn local(apps: &[AppCtx<'_>], cmd: Command) -> Result<(), String> {
    let env = &apps[0].env;
    match cmd {
        Command::SecretSet { name } => {
            let apps = declaring(apps, &name)?;
            let value = read_secret(&format!("value for {name} in `{}`: ", env.name))?;
            if rondine::encrypted::is_key_name(&name) {
                rondine::encrypted::parse_key(&value)?;
            }
            apps.iter().try_for_each(|a| store_local(&a.m.p, &name, &value))
        }
        Command::SecretList => {
            for a in apps {
                a.heading();
                let set = local_secrets(&a.m.p);
                for name in &a.secrets {
                    println!("  {name:<24} {}", if set.contains_key(name) { "set" } else { "MISSING" });
                }
            }
            Ok(())
        }
        _ => Err(format!("environment `{}` only has a local target; use `rondine start --env {}`", env.name, env.name)),
    }
}

fn store_local(p: &Project, name: &str, value: &str) -> Result<(), String> {
    let mut all = local_secrets(p);
    all.insert(name.to_owned(), value.to_owned());
    let path = p.local_secrets();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(s)?;
    }
    std::fs::write(&path, serde_json::to_string_pretty(&all).unwrap_or_default()).map_err(s)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    }
    println!("stored `{name}` in {} (gitignored)", path.display());
    Ok(())
}

pub(super) fn secret_set(rt: &tokio::runtime::Runtime, apps: &[AppCtx<'_>], name: String) -> Result<(), String> {
    let apps = declaring(apps, &name)?;
    let value = read_secret(&format!("value for {name} in `{}`: ", apps[0].env.name))?;
    let is_key = rondine::encrypted::is_key_name(&name);
    if is_key {
        rondine::encrypted::parse_key(&value)?;
    }
    rt.block_on(async {
        for a in apps.iter().filter(|_| is_key) {
            for t in &a.env.targets {
                let ctx = target_ctx(&a.m.name, &a.env, t, None).await?;
                if ctx.secret_is_set(&name).await? {
                    return Err(format!(
                        "{} already has `{name}`; another key would make every value that uses it unreadable. For a new key, add `.encryption_keys(..)` to the environment",
                        ctx.target()
                    ));
                }
            }
        }
        for a in &apps {
            for t in &a.env.targets {
                let ctx = target_ctx(&a.m.name, &a.env, t, None).await?;
                let id = ctx.secret_set(&name, &value).await?;
                println!("{}: stored `{name}` in {id}", ctx.target());
            }
        }
        Ok(())
    })
}

pub(super) fn secret_list(rt: &tokio::runtime::Runtime, app: &str, env: &Env<'_>, declared_secrets: &[String]) -> Result<(), String> {
    rt.block_on(async {
        for t in &env.targets {
            let ctx = target_ctx(app, env, t, None).await?;
            let refs = strings(&t["secret_refs"]);
            println!("{}:", ctx.target());
            for name in declared_secrets {
                let state = if ctx.secret_is_set(name).await? { "set" } else { "MISSING" };
                let source = refs.get(name).map(|r| format!(" (from {r})")).unwrap_or_default();
                println!("  {name:<24} {state}{source}");
            }
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud::plan::{missing_keys, PlanView, StepView};

    #[test]
    fn telemetry_brings_its_secret() {
        let json = serde_json::json!({ "telemetry": { "endpoint": "https://x", "secret_headers": { "api-key": "K", "other": "S" } } });
        let env = Env { name: "prod".to_owned(), production: false, targets: vec![], leader: None, json: &json, local: false, root: Default::default() };
        let m = with_telemetry(serde_json::json!({ "secrets": [{ "name": "S" }] }), &env);
        assert_eq!(m["secrets"], serde_json::json!([{ "name": "S" }, { "name": "K" }]));
        // and so does the exchange of tokens
        let json = serde_json::json!({ "sign_in": { "issuer": "https://x", "exchange": { "client_secret": "X" } } });
        let env = Env { json: &json, ..env };
        assert_eq!(with_telemetry(serde_json::json!({ "secrets": [] }), &env)["secrets"], serde_json::json!([{ "name": "X" }]));
    }

    #[test]
    fn a_model_of_the_cloud_needs_no_key() {
        let manifest = serde_json::json!({
            "vars": [{ "name": "MODEL_A", "default": "anthropic:x" }],
            "secrets": [{ "name": "KEY" }, { "name": "S" }],
            "models": [{ "var": "MODEL_A", "key": "KEY" }],
        });
        let target = serde_json::json!({ "name": "aws" });
        let secrets = |json: Value| {
            let env = Env { name: "e".into(), production: false, targets: vec![&target], leader: None, json: &json, local: false, root: Default::default() };
            with_telemetry(manifest.clone(), &env)["secrets"].as_array().unwrap().iter().map(|s| s["name"].as_str().unwrap().to_owned()).collect::<Vec<_>>()
        };
        assert_eq!(secrets(serde_json::json!({ "vars": {}, "secrets": ["KEY", "S"] })), ["KEY", "S"]);
        assert_eq!(secrets(serde_json::json!({ "vars": { "MODEL_A": "bedrock:y" }, "secrets": ["S"] })), ["S"]);
        assert_eq!(secrets(serde_json::json!({ "vars": { "MODEL_A": "bedrock:y" }, "secrets": ["KEY", "S"] })), ["KEY", "S"]);
        // the target's own value wins
        let own = |model: &str| serde_json::json!({ "vars": { "MODEL_A": "openai:z" }, "extension_vars": { "aws": { "MODEL_A": model } }, "secrets": ["S"] });
        assert_eq!((secrets(own("bedrock:y")), secrets(own("openai:y"))), (vec!["S".to_owned()], vec!["KEY".to_owned(), "S".to_owned()]));
    }

    #[test]
    fn up_creates_the_keys_that_are_missing() {
        let target = serde_json::json!({ "name": "aws" });
        let keys = |encrypted: Value, count: u64| {
            let json = serde_json::json!({ "encryption_keys": count, "secrets": [] });
            let env = Env { name: "e".into(), production: false, targets: vec![&target], leader: None, json: &json, local: false, root: Default::default() };
            let manifest = with_telemetry(serde_json::json!({ "tables": [{ "name": "a", "encrypted": [] }, { "name": "b", "encrypted": encrypted }], "secrets": [] }), &env);
            assert_eq!(manifest["secrets"].as_array().unwrap().len(), encryption_keys(&manifest, &env).len(), "the adapters get them like other secrets");
            encryption_keys(&manifest, &env)
        };
        assert!(keys(serde_json::json!([]), 1).is_empty());
        let two = keys(serde_json::json!(["token"]), 2);
        assert_eq!(two, ["RONDINE_ENCRYPTION_KEY", "RONDINE_ENCRYPTION_KEY_2"]);

        let step = |logical: &str, marker, text: &str| StepView { kind: "secret".into(), logical: logical.into(), physical: String::new(), marker, text: text.into() };
        let steps = vec![step(&two[0], " ", "no change"), step(&two[1], "!", "attention: no value yet: x"), step("OTHER", "!", "attention: no value yet: x")];
        let mut plan = PlanView { account: String::new(), steps, changes: false, records: vec![] };
        assert_eq!(missing_keys(&mut plan, &two), [two[1].clone()]);
        // Google Cloud: the secret itself doesn't exist yet either
        let mut fresh = PlanView { account: String::new(), steps: vec![step(&two[0], "+", "create"), step("OTHER", "+", "create")], changes: true, records: vec![] };
        assert_eq!(missing_keys(&mut fresh, &two), [two[0].clone()]);
        assert_eq!(plan.steps.iter().map(|s| s.marker).collect::<Vec<_>>(), [" ", "+", "!"]);
        // a referenced secret that doesn't exist is somebody else's to create
        plan.steps = vec![step(&two[0], "!", "attention: the referenced secret does not exist")];
        assert!(missing_keys(&mut plan, &two).is_empty());
    }

    #[test]
    fn a_list_of_models_brings_its_secrets() {
        let manifest = serde_json::json!({
            "secrets": [{ "name": "KEY" }], "vars": [{ "name": "MODELS_TEAM", "default": "" }], "models": [{ "var": "MODELS_TEAM", "key": "KEY", "list": true }],
        });
        let wanted = |list: &str| {
            let e = serde_json::json!({ "name": "prod", "vars": { "MODELS_TEAM": list }, "secrets": [], "targets": [{ "name": "aws", "provider": "aws" }] });
            let env = Env { name: "prod".into(), production: true, targets: e["targets"].as_array().unwrap().iter().collect(), leader: None, json: &e, local: false, root: "/".into() };
            let m = with_telemetry(manifest.clone(), &env);
            m["secrets"].as_array().unwrap().iter().map(|s| s["name"].as_str().unwrap().to_owned()).collect::<Vec<_>>()
        };
        assert!(wanted("").is_empty() && wanted("a = bedrock:x.y").is_empty());
        assert_eq!(wanted("a = bedrock:x.y, b = anthropic:c"), ["KEY"]);
        assert_eq!(wanted("b = anthropic:c, d = openai:e (ROUTER_KEY), f = openai:g (ROUTER_KEY)"), ["KEY", "ROUTER_KEY"]);
        assert_eq!(wanted("d = openai:e (ROUTER_KEY)"), ["ROUTER_KEY"]);
    }

    #[test]
    fn secrets_without_a_value_on_this_computer() {
        let root = std::env::temp_dir().join(format!("rondine-missing-{}", std::process::id()));
        std::fs::create_dir_all(root.join(".rondine")).unwrap();
        std::fs::write(root.join(".rondine/secrets.local.json"), r#"{"SET":"x"}"#).unwrap();
        let p = Project { root: root.clone(), ..crate::solution::tests::project(&["shop"]) };
        let d = |setting: &str| {
            serde_json::json!({
                "manifest": { "secrets": [{ "name": "SET" }, { "name": "MODEL_KEY" }], "vars": [{ "name": "MODEL_A", "default": setting }], "models": [{ "var": "MODEL_A", "key": "MODEL_KEY" }], "tables": [{ "encrypted": ["x"] }] },
                "environments": [{ "name": "dev", "targets": [{ "name": "local", "provider": "local" }] }, { "name": "prod", "targets": [{ "name": "aws", "provider": "aws" }] }],
            })
        };
        assert_eq!(missing_locally(&p, &d("anthropic:x"), "dev"), ["MODEL_KEY"]);
        assert!(missing_locally(&p, &d("fake:any"), "dev").is_empty());
        assert!(missing_locally(&p, &d("anthropic:x"), "prod").is_empty() && missing_locally(&p, &d("anthropic:x"), "none").is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }
}

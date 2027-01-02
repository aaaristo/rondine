use crate::project::Project;
use serde_json::Value;
use std::process::{Command, Stdio};

/// The newest protocol this CLI speaks; it also understands older ones.
const PROTOCOL: u64 = 11;

/// Builds the deploy crate and asks it to describe the app and its environments.
pub fn describe(p: &Project) -> Result<Value, String> {
    let out = Command::new("cargo")
        .args(["run", "--quiet", "-p", &p.deploy.name, "--", "__rondine", "describe"])
        .current_dir(&p.root)
        .stderr(Stdio::inherit())
        .output()
        .map_err(|e| format!("cannot run cargo: {e}"))?;
    if !out.status.success() {
        return Err(format!("building or running `{}` failed", p.deploy.name));
    }
    let d: Value = serde_json::from_slice(&out.stdout)
        .map_err(|e| format!("`{}` did not answer the describe request: {e}", p.deploy.name))?;
    match d["protocol"].as_u64() {
        Some(1..=PROTOCOL) => Ok(d),
        other => Err(format!(
            "`{}` speaks protocol {other:?} but this CLI speaks {PROTOCOL}; align the rondine-deploy and CLI versions",
            p.deploy.name
        )),
    }
}

fn count(v: &Value) -> usize {
    v.as_array().map_or(0, Vec::len)
}

/// The variables for which the app has defaults per cloud: what they are on a target, and who says so.
fn cloud_vars(manifest: &Value, env: &Value, t: &Value) -> Vec<String> {
    let provider = t["provider"].as_str().unwrap_or_default();
    let vars = manifest["vars"].as_array().into_iter().flatten().filter(|v| v["on"].is_object());
    vars.filter_map(|v| {
        let name = v["name"].as_str()?;
        let (value, from) = if let Some(x) = env["extension_vars"][t["name"].as_str().unwrap_or_default()][name].as_str() {
            (x, "set for this target".to_owned())
        } else if let Some(x) = env["vars"][name].as_str() {
            (x, "set for this environment".to_owned())
        } else if let Some(x) = v["on"][provider].as_str() {
            (x, format!("the app's default on {provider}"))
        } else {
            (v["default"].as_str()?, "the app's default".to_owned())
        };
        Some(format!("{name} = {value} ({from})"))
    })
    .collect()
}

/// `create_ticket: POST /tickets (destructive = false)`.
fn tool(e: &Value) -> String {
    let hints: Vec<String> = e["tool"]["hints"].as_object().into_iter().flatten().map(|(k, v)| if *v == true { k.clone() } else { format!("{k} = {v}") }).collect();
    let hints = if hints.is_empty() { String::new() } else { format!(" ({})", hints.join(", ")) };
    let text = |v: &Value| v.as_str().unwrap_or("?").to_owned();
    format!("{}: {} {}{hints}", text(&e["tool"]["name"]), text(&e["method"]), text(&e["path"]))
}

pub fn run(p: &Project, json: bool, app: Option<&str>) -> Result<(), String> {
    if json && app.is_none() {
        println!("{}", serde_json::to_string_pretty(&describe(p)?).unwrap_or_default());
        return Ok(());
    }
    let solution = crate::solution::read(p, app)?;
    for (i, m) in solution.chosen().enumerate() {
        if json {
            println!("{}", serde_json::to_string_pretty(&m.d).unwrap_or_default());
            return Ok(());
        }
        if i > 0 {
            println!();
        }
        one(&m.p, &m.d);
    }
    for (app, called) in solution.unknown_calls() {
        println!("\nnote: `{app}` calls `{called}`, which isn't an app of this project; if another project deploys it, that works too");
    }
    if solution.errors.is_empty() {
        println!("\nno problems found");
        Ok(())
    } else {
        println!("\nproblems:");
        for e in &solution.errors {
            println!("  - {e}");
        }
        Err(format!("{} problem(s) found", solution.errors.len()))
    }
}

fn one(p: &Project, d: &Value) {
    let m = &d["manifest"];
    println!(
        "app `{}`: {} endpoints, {} tables, {} buckets, {} queues, {} schedules",
        m["app"].as_str().unwrap_or("?"),
        count(&m["endpoints"]),
        count(&m["tables"]),
        count(&m["buckets"]),
        count(&m["queues"]),
        count(&m["schedules"])
    );
    println!("  app crate:    {} ({})", p.app.name, p.app.dir.display());
    println!("  deploy crate: {} ({})", p.deploy.name, p.deploy.dir.display());
    let calls = crate::solution::calls_of(m);
    if p.member.is_some() && !calls.is_empty() {
        println!("  calls:        {}", calls.join(", "));
    }
    let tools: Vec<String> = m["endpoints"].as_array().into_iter().flatten().filter(|e| e["tool"].is_object()).map(tool).collect();
    if !tools.is_empty() {
        println!("\ntools for MCP clients:");
        tools.iter().for_each(|t| println!("  {t}"));
    }
    println!("\nenvironments:");
    let default = d["default_env"].as_str();
    for e in d["environments"].as_array().into_iter().flatten() {
        let name = e["name"].as_str().unwrap_or("?");
        let targets: Vec<String> = e["targets"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|t| {
                let place = t["region"].as_str().map(str::to_owned).or_else(|| t["regions"].as_u64().map(|n| format!("{n} region(s)")));
                let account = ["account", "subscription", "project"].iter().find_map(|k| t[*k].as_str());
                let place = match (place, account) {
                    (Some(p), Some(a)) => Some(format!("{p}, {a}")),
                    (p, a) => p.or(a.map(str::to_owned)),
                };
                format!(
                    "{} ({}{})",
                    t["name"].as_str().unwrap_or("?"),
                    t["provider"].as_str().unwrap_or("?"),
                    place.map(|p| format!(" {p}")).unwrap_or_default()
                )
            })
            .collect();
        let marker = match (Some(name) == default, e["production"] == true) {
            (true, _) => " (default)",
            (false, true) => " (production)",
            _ => "",
        };
        println!("  {name}{marker}: {}", targets.join(", "));
        for t in e["targets"].as_array().into_iter().flatten() {
            let compute = crate::cloud::compute_of(t);
            let name = t["name"].as_str().unwrap_or("?");
            if compute != Default::default() {
                println!("    settings of {name}: {}", compute.describe().join(", "));
            }
            for n in compute.notes(t["provider"].as_str().unwrap_or_default()) {
                println!("    note on {name}: {n}");
            }
            for v in cloud_vars(m, e, t) {
                println!("    variable on {name}: {v}");
            }
            let x: Vec<&str> = t["extensions"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
            if !x.is_empty() {
                println!("    extensions of {name}: {}", x.join(", "));
            }
        }
        for s in crate::cloud::missing_locally(p, d, name) {
            println!("    note: the secret `{s}` has no value on this computer; set it with `rondine secret set {name} {s}`");
        }
        if let (Some(issuer), Some(audience)) = (e["sign_in"]["issuer"].as_str(), e["sign_in"]["audience"].as_str()) {
            println!("    sign-in: {issuer} for `{audience}`");
        }
        let targets = ["apps", "mcp"].map(|k| e["sign_in"]["exchange"][k].as_object()).into_iter().flatten().flatten();
        let apps: Vec<String> = targets.map(|(name, t)| format!("{name} (`{}`)", t["audience"].as_str().unwrap_or_default())).collect();
        if !apps.is_empty() {
            println!("    calls on behalf of users: {}", apps.join(", "));
        }
        if let Some(l) = e["leader"].as_array().filter(|l| !l.is_empty()) {
            let l: Vec<&str> = l.iter().filter_map(Value::as_str).collect();
            println!("    leader: {}", l.join(" → "));
        }
        if !e["replication"].is_null() {
            let r = &e["replication"];
            let mesh = match r["mesh"]["kind"].as_str() {
                Some("full") => "full mesh".to_owned(),
                _ => {
                    let links: Vec<String> = r["mesh"]["links"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .map(|l| {
                            let arrow = if l["both_ways"] == true { "⇄" } else { "→" };
                            format!("{} {arrow} {}", l["from"].as_str().unwrap_or("?"), l["to"].as_str().unwrap_or("?"))
                        })
                        .collect();
                    links.join(", ")
                }
            };
            let what = match r["only"].as_array() {
                Some(list) => list.iter().filter_map(|x| x["name"].as_str()).collect::<Vec<_>>().join(", "),
                None => "all replicated tables and buckets".to_owned(),
            };
            println!("    replication: {mesh} ({what})");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn says_where_a_default_per_cloud_comes_from() {
        let m = json!({ "vars": [{ "name": "MB", "default": "300", "on": { "cloudflare": "32" } }, { "name": "PLAIN", "default": "1" }] });
        let t = |provider: &str| json!({ "name": "t", "provider": provider });
        let vars = |env: Value, provider: &str| cloud_vars(&m, &env, &t(provider));
        assert_eq!(vars(json!({}), "cloudflare"), ["MB = 32 (the app's default on cloudflare)"]);
        assert_eq!(vars(json!({}), "aws"), ["MB = 300 (the app's default)"]);
        assert_eq!(vars(json!({ "vars": { "MB": "7" } }), "cloudflare"), ["MB = 7 (set for this environment)"]);
        assert_eq!(vars(json!({ "vars": { "MB": "7" }, "extension_vars": { "t": { "MB": "8" } } }), "cloudflare"), ["MB = 8 (set for this target)"]);
    }
}

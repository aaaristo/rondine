//! What a person has to do before the emails of an environment arrive. `preview` and `up` say it.

use super::env::{target_var, Env};
use rondine::email::{own_service, Setting};
use serde_json::Value;

/// The lines to print; none if the app sends no emails.
pub(super) fn to_do(manifest: &Value, env: &Env<'_>) -> Vec<String> {
    let mut steps = Vec::new();
    for m in manifest["emails"].as_array().into_iter().flatten() {
        let var = m["var"].as_str().unwrap_or_default();
        for t in &env.targets {
            // `describe` has already refused a missing or wrong one
            let setting = target_var(env, t, var).or(env.json["vars"][var].as_str()).and_then(|s| Setting::parse(s).ok());
            let of = |k: &str| t[k].as_str().unwrap_or_default();
            for step in setting.iter().flat_map(|s| s.to_do(own_service(of("provider")), of("region"))) {
                if !steps.contains(&step) {
                    steps.push(step);
                }
            }
        }
    }
    if steps.is_empty() {
        return steps;
    }
    let first = "\nemails only arrive after a person has done this once (Rondine can't see whether it is done):".to_owned();
    std::iter::once(first).chain(steps.into_iter().map(|s| format!("  ! {s}"))).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn every_step_once() {
        let manifest = json!({ "emails": [{ "var": "EMAIL_RECEIPTS" }, { "var": "EMAIL_ALERTS" }] });
        let (a, b) = (json!({ "name": "aws-eu", "provider": "aws", "region": "eu-west-1" }), json!({ "name": "edge", "provider": "cloudflare" }));
        let json = json!({
            "vars": { "EMAIL_RECEIPTS": "Acme <orders@acme.com>", "EMAIL_ALERTS": "alerts@acme.com" },
            "extension_vars": { "edge": { "EMAIL_ALERTS": "alerts@mail.acme.com" } },
        });
        let env = Env { name: "prod".into(), production: true, targets: vec![&a, &b], leader: None, json: &json, local: false, root: Default::default() };
        let lines = to_do(&manifest, &env);
        assert_eq!(lines.len(), 6, "{lines:?}");
        assert!(lines[1].contains("SES in eu-west-1, verify the domain `acme.com`") && lines[3].contains("in Cloudflare, onboard the domain `acme.com`") && lines[5].contains("`mail.acme.com`"), "{lines:?}");
        let json = json!({ "vars": { "EMAIL_RECEIPTS": "orders@acme.com" } });
        let (a, b) = (json!({ "name": "a", "provider": "aws", "region": "eu-west-1" }), json!({ "name": "b", "provider": "aws", "region": "us-east-1" }));
        let env = Env { name: "prod".into(), production: true, targets: vec![&a, &b], leader: None, json: &json, local: false, root: Default::default() };
        let lines = to_do(&manifest, &env);
        assert!(lines.len() == 5 && lines[1].contains("SES in eu-west-1, verify") && lines[4].contains("SES in us-east-1, request"), "{lines:?}");
        assert!(to_do(&json!({ "emails": [] }), &env).is_empty() && to_do(&json!({}), &env).is_empty());
    }
}

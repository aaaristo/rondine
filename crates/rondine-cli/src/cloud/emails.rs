//! What a person has to do before the emails of an environment arrive. `preview` and `up` say it.

use super::env::{target_var, Env};
use rondine::email::Setting;
use serde_json::Value;

/// The lines to print; none if the app sends no emails.
pub(super) fn to_do(manifest: &Value, env: &Env<'_>) -> Vec<String> {
    let mut steps = Vec::new();
    for m in manifest["emails"].as_array().into_iter().flatten() {
        let var = m["var"].as_str().unwrap_or_default();
        for t in &env.targets {
            // `describe` has already refused a missing or wrong one
            let setting = target_var(env, t, var).or(env.json["vars"][var].as_str()).and_then(|s| Setting::parse(s).ok());
            for step in setting.iter().flat_map(Setting::to_do) {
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
        let (a, b) = (json!({ "name": "aws-eu", "provider": "aws" }), json!({ "name": "edge", "provider": "cloudflare" }));
        let json = json!({
            "vars": { "EMAIL_RECEIPTS": "postmark:Acme <orders@acme.com>", "EMAIL_ALERTS": "postmark:alerts@acme.com" },
            "extension_vars": { "edge": { "EMAIL_ALERTS": "resend:alerts@mail.acme.com" } },
        });
        let env = Env { name: "prod".into(), production: true, targets: vec![&a, &b], leader: None, json: &json, local: false, root: Default::default() };
        let lines = to_do(&manifest, &env);
        assert_eq!(lines.len(), 4, "{lines:?}");
        assert!(lines[1].contains("in Postmark, add the domain `acme.com`") && lines[3].contains("in Resend, add the domain `mail.acme.com`"), "{lines:?}");
        assert!(to_do(&json!({ "emails": [] }), &env).is_empty() && to_do(&json!({}), &env).is_empty());
    }
}

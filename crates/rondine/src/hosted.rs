//! Models that the target's own cloud runs. They need no key: the app's own identity is enough, and
//! `rondine up` allows it to use the models an environment chose, and no others.
//!
//! `rondine-models` is what apps use. This is the part that adapters and the deploy crate share with it.

use serde::Serialize;

/// The setting's prefix → the provider of the targets that have this service.
const SERVICES: [(&str, &str); 5] = [("bedrock", "aws"), ("vertex", "gcp"), ("foundry", "azure"), ("workers-ai", "cloudflare"), (FAKE, "local")];

/// The service of a local target that answers without a model, to try an app without a key.
pub const FAKE: &str = "fake";

/// A setting such as `bedrock:openai.gpt-oss-20b-1:0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hosted<'a> {
    pub service: &'static str,
    /// `aws`, as targets call it.
    pub provider: &'static str,
    pub model: &'a str,
}

/// `None` if the setting names a provider with its own address and key.
pub fn parse(setting: &str) -> Option<Hosted<'_>> {
    let (name, model) = setting.split_once(':')?;
    SERVICES.iter().find(|(s, _)| *s == name).map(|(service, provider)| Hosted { service, provider, model })
}

/// A model the app declared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelInfo {
    /// The variable with its setting.
    pub var: &'static str,
    /// The secret with the provider's key, if nothing but models uses it.
    pub key: Option<&'static str>,
}

/// The secrets an environment doesn't need, because its cloud hosts all models that would use them, or because it
/// sends or keeps its emails itself. `uses` has each model and mailer on each target: whether it needs its key there, and the key.
pub fn unneeded_keys<'a>(uses: impl IntoIterator<Item = (bool, Option<&'a str>)>) -> Vec<&'a str> {
    let (mut hosted, mut needed) = (Vec::new(), Vec::new());
    for (needs, key) in uses {
        if let Some(key) = key {
            if needs { &mut needed } else { &mut hosted }.push(key);
        }
    }
    hosted.retain(|k| !needed.contains(k));
    hosted
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_and_keys() {
        assert_eq!(parse("bedrock:openai.gpt-oss-20b-1:0"), Some(Hosted { service: "bedrock", provider: "aws", model: "openai.gpt-oss-20b-1:0" }));
        assert_eq!(parse("vertex:eu/claude-opus-5-6"), Some(Hosted { service: "vertex", provider: "gcp", model: "eu/claude-opus-5-6" }));
        assert_eq!(parse("workers-ai:@cf/a/b"), Some(Hosted { service: "workers-ai", provider: "cloudflare", model: "@cf/a/b" }));
        assert_eq!(parse("fake:any").map(|h| h.provider), Some("local"));
        assert_eq!(parse("anthropic:claude-opus-5-6"), None);
        let models = [(false, Some("A")), (false, Some("SHARED")), (true, Some("SHARED")), (false, None)];
        assert_eq!(unneeded_keys(models), ["A"]);
    }
}

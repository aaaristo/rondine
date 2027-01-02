//! Models that the target's own cloud runs. They need no key: the app's own identity is enough, and
//! `rondine up` allows it to use the models an environment chose, and no others.
//!
//! `rondine-models` is what apps use. This is the part that adapters and the deploy crate share with it.

use crate::error::{Error, Result};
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

/// One model of a list that an environment sets: `strong = anthropic:claude-opus-5-6 (ANTHROPIC_KEY)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Listed<'a> {
    /// What the app calls it; without one, the setting.
    pub name: &'a str,
    pub setting: &'a str,
    /// The secret with the key, if it isn't the one that the app declared for its list.
    pub key: Option<&'a str>,
}

/// Reads such a list, with commas or line breaks between the models.
pub fn list(text: &str) -> Result<Vec<Listed<'_>>> {
    let mut all: Vec<Listed<'_>> = Vec::new();
    for entry in entries(text) {
        let wrong = |why: &str| Err(Error::invalid(format!("`{entry}` is not a model such as `strong = anthropic:claude-opus-5-6`: {why}")));
        let m = listed(entry);
        let word = |s: &str, also: &str| !s.is_empty() && s.len() <= 64 && s.chars().all(|c| c.is_ascii_alphanumeric() || also.contains(c));
        if m.name != m.setting && !word(m.name, "-_.") {
            return wrong("a name has up to 64 letters, digits, `-`, `_` and `.`");
        }
        let Some((provider, model)) = m.setting.split_once(':') else { return wrong("there is no provider") };
        if !["anthropic", "openai"].contains(&provider) && !SERVICES.iter().any(|(s, _)| *s == provider) {
            return wrong("this provider doesn't exist");
        }
        if model.is_empty() || model.contains(char::is_whitespace) {
            return wrong("there is no model, or it has a space");
        }
        if model.contains('*') {
            return wrong("patterns aren't supported yet; list each model");
        }
        if m.key.is_some_and(|k| !word(k, "_")) {
            return wrong("in the parentheses there has to be the name of a secret");
        }
        if all.iter().any(|o| o.name == m.name) {
            return wrong("there are two with this name");
        }
        all.push(m);
    }
    Ok(all)
}

/// The models of the clouds in a setting, which is one model or a list. Mistakes are for [`list`] to find.
pub fn chosen(setting: &str) -> impl Iterator<Item = Hosted<'_>> {
    entries(setting).filter_map(|e| parse(listed(e).setting))
}

fn entries(text: &str) -> impl Iterator<Item = &str> {
    text.split([',', '\n']).map(str::trim).filter(|e| !e.is_empty())
}

fn listed(entry: &str) -> Listed<'_> {
    let (rest, key) = match entry.strip_suffix(')').and_then(|e| e.rsplit_once('(')) {
        Some((rest, key)) => (rest.trim_end(), Some(key.trim())),
        None => (entry, None),
    };
    // an address can have a `=` too, but only after the provider
    match rest.split_once('=').filter(|(name, _)| !name.contains(':')) {
        Some((name, setting)) => Listed { name: name.trim(), setting: setting.trim(), key },
        None => Listed { name: rest, setting: rest, key },
    }
}

/// A model the app declared, or its list of models.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelInfo {
    /// The variable with its setting.
    pub var: &'static str,
    /// The secret with the provider's key, if nothing but models uses it.
    pub key: Option<&'static str>,
    /// The variable has a [`list`].
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub list: bool,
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
    fn lists() {
        let text = "strong = anthropic:claude-opus-5-6, quick=openai:a/b:free@https://x.example/v1?a=b (X_KEY)\n bedrock:eu.anthropic.claude-opus-5-5,\n";
        let all = list(text).unwrap();
        assert_eq!(all[0], Listed { name: "strong", setting: "anthropic:claude-opus-5-6", key: None });
        assert_eq!(all[1], Listed { name: "quick", setting: "openai:a/b:free@https://x.example/v1?a=b", key: Some("X_KEY") });
        assert_eq!(all[2], Listed { name: "bedrock:eu.anthropic.claude-opus-5-5", setting: "bedrock:eu.anthropic.claude-opus-5-5", key: None });
        assert_eq!((all.len(), list(" ").unwrap().len()), (3, 0));
        assert_eq!(chosen(text).map(|h| (h.service, h.model)).collect::<Vec<_>>(), [("bedrock", "eu.anthropic.claude-opus-5-5")]);
        assert_eq!(chosen("vertex:eu/claude-opus-5-6").map(|h| h.model).collect::<Vec<_>>(), ["eu/claude-opus-5-6"]);
        for (wrong, why) in [
            ("strong", "no provider"), ("a b = openai:x", "letters"), ("= openai:x", "letters"), ("a = gemini:x", "provider"), ("a = openai:", "no model"), ("a = anthropic:claude-*", "patterns"),
            ("a = openai:x, a = openai:y", "two"), ("a = openai:x (my key)", "secret"), ("a = openai:x ()", "secret"),
        ] {
            let e = list(wrong).unwrap_err();
            assert!(e.message().contains(why), "{wrong}: {e}");
        }
    }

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

//! The size and limits of the function an app runs in, as each target of the deploy crate sets them.

use crate::ctx::Platform;
use crate::limits::RESPONSE_DEADLINE;
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Carries [`Compute::timeout_secs`] to the app.
pub const TIMEOUT_VAR: &str = "RONDINE_TIMEOUT";
/// The memory of a Cloudflare Worker, which can't be changed.
pub const WORKER_MEMORY_MB: u32 = 128;
/// What a deployed function is tagged with if nothing is set.
const NOTHING: &str = "default";

/// `None` is Rondine's default for the target.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Compute {
    pub memory_mb: Option<u32>,
    pub max_instances: Option<u32>,
    pub requests_per_instance: Option<u32>,
    /// Instances that are kept ready.
    pub always_on: Option<u32>,
    /// How long a request may take until the response starts.
    pub timeout_secs: Option<u32>,
}

impl Compute {
    fn fields(&self) -> [(&'static str, Option<u32>); 5] {
        [("m", self.memory_mb), ("i", self.max_instances), ("r", self.requests_per_instance), ("a", self.always_on), ("t", self.timeout_secs)]
    }

    /// The settings as one word, which provisioners tag the function with: `m1024-i10`.
    pub fn label(&self) -> String {
        let set: Vec<String> = self.fields().iter().filter_map(|(k, v)| Some(format!("{k}{}", (*v)?))).collect();
        if set.is_empty() { NOTHING.to_owned() } else { set.join("-") }
    }

    /// Reads [`Compute::label`]; no label means nothing is set.
    pub fn from_label(label: Option<&str>) -> Self {
        let mut c = Compute::default();
        for part in label.unwrap_or(NOTHING).split('-') {
            let Some((k, v)) = part.split_at_checked(1) else { continue };
            let v = v.parse().ok();
            match k {
                "m" => c.memory_mb = v,
                "i" => c.max_instances = v,
                "r" => c.requests_per_instance = v,
                "a" => c.always_on = v,
                "t" => c.timeout_secs = v,
                _ => {}
            }
        }
        c
    }

    fn words(&self) -> [(&'static str, Option<String>); 5] {
        [
            ("memory", self.memory_mb.map(|v| format!("{v} MB"))),
            ("maximum instances", self.max_instances.map(|v| v.to_string())),
            ("requests per instance", self.requests_per_instance.map(|v| v.to_string())),
            ("always on", self.always_on.map(|v| v.to_string())),
            ("timeout", self.timeout_secs.map(|v| format!("{v} s"))),
        ]
    }

    /// What is set, for people.
    pub fn describe(&self) -> Vec<String> {
        self.words().into_iter().filter_map(|(k, v)| Some(format!("{k} {}", v?))).collect()
    }

    /// What changes from `have` to this, for people; `None` if nothing does.
    pub fn changes_from(&self, have: &Compute) -> Option<String> {
        let show = |v: Option<String>| v.unwrap_or_else(|| "default".to_owned());
        let changed: Vec<String> = have
            .words()
            .into_iter()
            .zip(self.words())
            .filter(|((_, a), (_, b))| a != b)
            .map(|((k, a), (_, b))| format!("{k}: {} → {}", show(a), show(b)))
            .collect();
        (!changed.is_empty()).then(|| changed.join(", "))
    }

    /// Why a function is updated that gets new code.
    pub fn new_code(&self, have: &Compute) -> String {
        self.changes_from(have).map_or("new code".to_owned(), |c| format!("new code, {c}"))
    }

    /// What someone should know before deploying this to `provider`.
    pub fn notes(&self, provider: &str) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(n) = self.always_on {
            out.push(format!("{n} always-on instance(s) cost money also while nobody uses the app"));
            if provider == "aws" {
                out.push("with always-on instances the app has a second address, and only requests to that one use them".to_owned());
            }
        }
        if let Some(m) = self.memory_mb.filter(|m| *m > WORKER_MEMORY_MB) {
            out.push(format!("with {m} MB of memory the app may no longer fit on Cloudflare, which always has {WORKER_MEMORY_MB} MB"));
        }
        out
    }
}

/// How long a request may take on this target until the response starts.
pub fn deadline(platform: &dyn Platform) -> Duration {
    let set = platform.var(TIMEOUT_VAR).and_then(|v| v.parse().ok()).filter(|s| *s > 0);
    set.map_or(RESPONSE_DEADLINE, Duration::from_secs)
}

/// The message of the 504 after `deadline`.
pub fn too_late(deadline: Duration) -> String {
    format!("the request took longer than {} s", deadline.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_and_changes() {
        let none = Compute::default();
        let c = Compute { memory_mb: Some(1024), always_on: Some(1), timeout_secs: Some(60), ..none.clone() };
        assert_eq!((c.label().as_str(), none.label().as_str()), ("m1024-a1-t60", "default"));
        assert_eq!(Compute::from_label(Some(&c.label())), c);
        assert_eq!(Compute::from_label(None), none);
        assert_eq!(Compute::from_label(Some("default")), none);
        assert_eq!(c.changes_from(&c), None);
        assert_eq!(none.changes_from(&Compute { always_on: None, timeout_secs: None, ..c.clone() }).unwrap(), "memory: 1024 MB → default");
        assert_eq!((none.new_code(&none).as_str(), c.new_code(&none).starts_with("new code, memory")), ("new code", true));
        assert_eq!(c.notes("gcp").len(), 2);
        assert!(none.notes("aws").is_empty());
    }
}

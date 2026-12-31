//! Base images of jobs: which digest a tag has now, and how old those of the app are.

use crate::cloud::now;
use rondine::jobs::base_name;
use rondine::{ErrorKind, Timestamp};
use rondine_fetch::image::{look_up, BaseImage, Found};
use serde_json::Value;
use std::collections::BTreeSet;
use std::time::Duration;

/// After so many days there usually are security updates.
const OLD: i64 = 30;
const PATIENCE: Duration = Duration::from_secs(15);

/// Some tools write a fixed date long ago, which says nothing.
fn days(f: &Found, now: Timestamp) -> Option<i64> {
    let made = f.created.as_deref().filter(|c| c.is_ascii()).and_then(Timestamp::parse_rfc3339)?;
    (made.as_millis() > 1_420_070_400_000).then_some((now.as_millis() - made.as_millis()) / 86_400_000)
}

pub fn show(image: &str) -> Result<(), String> {
    let rt = tokio::runtime::Runtime::new().map_err(|e| e.to_string())?;
    let found = rt.block_on(look_up(image)).map_err(|e| e.message().to_owned())?;
    println!("{}", found.pinned);
    if let Some(d) = days(&found, now()) {
        println!("  made {d} days ago");
    }
    println!("\nuse it with: #[job(base = \"{}\")]", found.pinned);
    Ok(())
}

/// The tag stays in the reference if the app wrote one: `me/chrome:stable@sha256:...`.
fn note(base: &str, days: Option<i64>) -> Option<String> {
    let days = days.filter(|d| *d > OLD)?;
    let tagged = base.split('@').next().unwrap_or_default();
    Some(format!("the base image {} is {days} days old; `rondine jobs image {tagged}` shows the newest one", base_name(base)))
}

fn bases(manifest: &Value) -> BTreeSet<&str> {
    manifest["jobs"].as_array().into_iter().flatten().filter_map(|j| j["base"].as_str()).collect()
}

/// Refuses images that don't exist or don't fit the processors of these clouds, before anything is changed.
pub async fn check(manifest: &Value, providers: impl Iterator<Item = &str>) -> Result<(), String> {
    let processors: BTreeSet<&str> = providers.map(|p| if p == "aws" { "arm64" } else { "amd64" }).collect();
    for base in bases(manifest) {
        for processor in &processors {
            match tokio::time::timeout(PATIENCE, BaseImage::find(base, processor)).await {
                Ok(Err(e)) if e.kind() == ErrorKind::Invalid => return Err(e.message().to_owned()),
                // the deployment tries again, for longer
                _ => {}
            }
        }
    }
    Ok(())
}

/// What to know about the base images of an app before it is deployed. A registry that doesn't answer is no obstacle.
pub async fn notes(manifest: &Value) -> Vec<String> {
    let ask = |base: &str| {
        let base = base.to_owned();
        async move {
            match tokio::time::timeout(PATIENCE, look_up(&base)).await {
                Ok(Ok(f)) => note(&base, days(&f, now())),
                Ok(Err(e)) => Some(format!("the base image {} could not be looked up: {}", base_name(&base), e.message())),
                Err(_) => Some(format!("the registry of the base image {} does not answer", base_name(&base))),
            }
        }
    };
    futures::future::join_all(bases(manifest).into_iter().map(ask)).await.into_iter().flatten().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_images() {
        let made = |c: &str| Found { pinned: String::new(), created: Some(c.into()) };
        let now = Timestamp::parse_rfc3339("2026-12-31T12:00:00Z").unwrap();
        assert_eq!(days(&made("2026-12-01T05:52:15.123456789Z"), now), Some(30));
        assert_eq!((days(&made("1970-01-01T00:00:00Z"), now), days(&made("nonsense"), now)), (None, None));
        assert_eq!(note("me/chrome:stable@sha256:a", Some(30)), None);
        assert_eq!(note("me/chrome:stable@sha256:a", Some(31)).unwrap(), "the base image docker.io/me/chrome is 31 days old; `rondine jobs image me/chrome:stable` shows the newest one");
    }
}

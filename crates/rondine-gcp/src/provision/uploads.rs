//! `#[on_upload]`: Cloud Storage sends a message about every new file to the app's topic for them.

use super::iam::{Member, PolicyApi};
use super::permissions::{grant_all, Grant};
use super::spec::{ManifestSpec, UploadHandlerSpec};
use super::target::{create, get_opt, step, Change, Clients, Step, Target};
use super::{api_err, delete};
use crate::rest::enc;
use rondine::arrivals::QUEUE;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::time::Duration;

fn body(h: &UploadHandlerSpec, topic: &str) -> Value {
    let mut v = json!({ "topic": format!("//pubsub.googleapis.com/{topic}"), "payload_format": "JSON_API_V1", "event_types": ["OBJECT_FINALIZE"] });
    if !h.prefix.is_empty() {
        v["object_name_prefix"] = h.prefix.clone().into();
    }
    v
}

fn same(have: &Value, want: &Value) -> bool {
    ["topic", "payload_format", "event_types", "object_name_prefix"].iter().all(|k| have[k] == want[k])
}

/// What to create in a bucket, and the ids of what to delete. Only rules that send to our topic are ours.
fn differences(have: &[Value], handlers: &[&UploadHandlerSpec], topic: &str) -> (Vec<Value>, Vec<String>) {
    let want: Vec<Value> = handlers.iter().map(|h| body(h, topic)).collect();
    let ours: Vec<&Value> = have.iter().filter(|v| v["topic"] == format!("//pubsub.googleapis.com/{topic}")).collect();
    // Google makes a second one if asked twice, and then every message comes twice
    let keep: Vec<&Value> = want.iter().filter_map(|w| ours.iter().find(|h| same(h, w)).copied()).collect();
    let missing = want.iter().filter(|w| !ours.iter().any(|h| same(h, w))).cloned().collect();
    let extra = ours.iter().filter(|o| !keep.iter().any(|k| k["id"] == o["id"])).filter_map(|o| o["id"].as_str().map(str::to_owned)).collect();
    (missing, extra)
}

async fn rules(c: &Clients, bucket: &str) -> Result<Vec<Value>> {
    let v = get_opt(c, &format!("{}/storage/v1/b/{bucket}/notificationConfigs", c.apis.storage), "list the bucket's notifications").await?;
    Ok(v.and_then(|v| v["items"].as_array().cloned()).unwrap_or_default())
}

fn handlers_of<'a>(m: &'a ManifestSpec, bucket: &str) -> Vec<&'a UploadHandlerSpec> {
    m.upload_handlers.iter().filter(|h| h.bucket == bucket).collect()
}

pub(super) async fn plan_uploads(c: &Clients, x: &Target<'_>, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<()> {
    for b in m.buckets.iter().filter(|b| b.name != rondine::assets::BUCKET) {
        let (physical, handlers) = (x.bucket(&b.name), handlers_of(m, &b.name));
        let (missing, extra) = differences(&rules(c, &physical).await?, &handlers, &x.topic(QUEUE));
        let change = match (missing.is_empty() && extra.is_empty(), handlers.is_empty()) {
            (true, true) => continue,
            (false, true) => Change::Delete,
            (true, false) => Change::Keep,
            (false, false) => Change::Update("tell the app about new files".into()),
        };
        steps.push(step("new files", &b.name, &physical, change));
    }
    Ok(())
}

/// The bucket and the topic have to exist.
pub(super) async fn apply_uploads(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let topic = x.topic(QUEUE);
    if !m.upload_handlers.is_empty() {
        // Cloud Storage has an account of its own in every project. The first request for it creates it, and
        // IAM knows it a moment later
        let url = format!("{}/storage/v1/projects/{}/serviceAccount", c.apis.storage, x.project);
        let agent = c.rest.get(&url).await.map_err(api_err("get the account of Cloud Storage"))?;
        let email = agent["email_address"].as_str().ok_or_else(|| Error::unavailable("Cloud Storage has no account in this project"))?;
        let api = PolicyApi::ReadWithGet { resource_url: format!("{}/v1/{topic}", c.apis.pubsub) };
        let member = Member::ServiceAccount(email.to_owned());
        grant_all(c, &[Grant { api, role: "roles/pubsub.publisher".into(), member, condition: None, what: "messages about new files".into() }], log).await?;
    }
    for b in m.buckets.iter().filter(|b| b.name != rondine::assets::BUCKET) {
        let physical = x.bucket(&b.name);
        let (missing, extra) = differences(&rules(c, &physical).await?, &handlers_of(m, &b.name), &topic);
        let url = format!("{}/storage/v1/b/{physical}/notificationConfigs", c.apis.storage);
        for id in &extra {
            delete(&c.rest, &format!("{url}/{}", enc(id)), "delete a notification").await?;
        }
        for want in &missing {
            // Google checks the grant, which takes a moment to work
            for attempt in 0.. {
                match create(c, &url, want, "report new files").await {
                    Ok(_) => break,
                    Err(e) if e.message().contains("ermission") && attempt < 24 => tokio::time::sleep(Duration::from_secs(5)).await,
                    Err(e) => return Err(e),
                }
            }
        }
        if !missing.is_empty() || !extra.is_empty() {
            log(format!("new files of {physical}"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_our_rules_change() {
        let h = |name: &str, prefix: &str| UploadHandlerSpec { name: name.into(), bucket: "photos".into(), prefix: prefix.into() };
        let (a, b) = (h("a", "raw/"), h("b", "in/"));
        let mut have = vec![json!({ "id": "9", "topic": "//pubsub.googleapis.com/projects/p/topics/theirs" })];
        for (id, h) in [("1", &a), ("2", &a), ("3", &h("old", ""))] {
            let mut v = body(h, "projects/p/topics/t");
            v["id"] = id.into();
            have.push(v);
        }
        let (missing, extra) = differences(&have, &[&a, &b], "projects/p/topics/t");
        assert_eq!(missing, [body(&b, "projects/p/topics/t")]);
        assert_eq!(extra, ["2", "3"], "a duplicate, and one without its handler");
        assert_eq!(differences(&have[..2], &[&a], "projects/p/topics/t"), (vec![], vec![]));
    }
}

//! `#[on_upload]`: R2 sends a message about every new file to the app's queue for them.

use super::queues::queue_id;
use super::spec::{ManifestSpec, Names, UploadHandlerSpec};
use super::target::{step, Change, Clients, Step};
use crate::arrivals::ACTIONS;
use rondine::arrivals::QUEUE;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

fn rule(h: &UploadHandlerSpec) -> Value {
    let mut v = json!({ "actions": ACTIONS, "description": format!("rondine: {}", h.name) });
    if !h.prefix.is_empty() {
        v["prefix"] = h.prefix.clone().into();
    }
    v
}

fn same(have: &Value, want: &Value) -> bool {
    let actions = |v: &Value| v["actions"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(str::to_owned)).collect::<BTreeSet<_>>());
    let text = |v: &Value, k: &str| v[k].as_str().unwrap_or_default().to_owned();
    actions(have) == actions(want) && text(have, "prefix") == text(want, "prefix") && text(have, "suffix").is_empty()
}

/// What to add to a bucket, and the ids of what to delete. All rules for our queue are ours.
fn differences(config: &Value, queue_id: &str, handlers: &[&UploadHandlerSpec]) -> (Vec<Value>, Vec<String>) {
    let queues = config["queues"].as_array().cloned().unwrap_or_default();
    // the same id has hyphens here, and none in the list of queues
    let id = |v: &str| v.replace('-', "");
    let ours: Vec<Value> = queues.iter().filter(|q| q["queueId"].as_str().is_some_and(|q| id(q) == id(queue_id))).flat_map(|q| q["rules"].as_array().cloned().unwrap_or_default()).collect();
    let want: Vec<Value> = handlers.iter().map(|h| rule(h)).collect();
    let missing = want.iter().filter(|w| !ours.iter().any(|o| same(o, w))).cloned().collect();
    let extra = ours.iter().filter(|o| !want.iter().any(|w| same(o, w))).filter_map(|o| o["ruleId"].as_str().map(str::to_owned)).collect();
    (missing, extra)
}

fn handlers_of<'a>(m: &'a ManifestSpec, bucket: &str) -> Vec<&'a UploadHandlerSpec> {
    m.upload_handlers.iter().filter(|h| h.bucket == bucket).collect()
}

fn path(account: &str, bucket: &str) -> String {
    format!("/accounts/{account}/event_notifications/r2/{bucket}/configuration")
}

/// The rules of a bucket. Without the bucket there are none, which this API answers with 400 instead of 404.
async fn rules(c: &Clients, path: &str) -> Result<Value> {
    match c.api.get(path).await {
        Err(e) if e.message().contains("(10085)") => Ok(Value::Null),
        found => Ok(found?.unwrap_or(Value::Null)),
    }
}

pub(super) async fn plan_uploads(c: &Clients, account: &str, n: &Names, m: &ManifestSpec, queues: &BTreeMap<String, Value>, steps: &mut Vec<Step>) -> Result<()> {
    let queue = queues.get(&n.queue(QUEUE)).map(queue_id).transpose()?;
    for b in m.buckets.iter().filter(|b| b.name != rondine::assets::BUCKET) {
        let (physical, handlers) = (n.bucket(&b.name), handlers_of(m, &b.name));
        let (missing, extra) = match queue {
            Some(id) => differences(&rules(c, &path(account, &physical)).await?, id, &handlers),
            // without its queue there can't be a rule
            None => (handlers.iter().map(|h| rule(h)).collect(), Vec::new()),
        };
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

/// The buckets and the queue have to exist. Without `handlers` in the manifest this removes the rules.
pub(super) async fn apply_uploads(c: &Clients, account: &str, n: &Names, m: &ManifestSpec, queues: &BTreeMap<String, Value>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let Some(queue) = queues.get(&n.queue(QUEUE)) else {
        return if m.upload_handlers.is_empty() { Ok(()) } else { Err(Error::unavailable("the queue for new files is not visible yet; run again")) };
    };
    let id = queue_id(queue)?;
    for b in m.buckets.iter().filter(|b| b.name != rondine::assets::BUCKET) {
        let physical = n.bucket(&b.name);
        let path = path(account, &physical);
        let config = rules(c, &path).await?;
        let (missing, extra) = differences(&config, id, &handlers_of(m, &b.name));
        // first: Cloudflare refuses rules that overlap
        if !extra.is_empty() {
            c.api.delete_with(&format!("{path}/queues/{id}"), &json!({ "ruleIds": extra })).await?;
        }
        if !missing.is_empty() {
            c.api.put(&format!("{path}/queues/{id}"), &json!({ "rules": missing })).await?;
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
        let config = json!({ "bucketName": "x", "queues": [
            { "queueId": "theirs", "rules": [{ "ruleId": "9", "actions": ["DeleteObject"] }] },
            { "queueId": "3ce7e602-d2d4-48ad-b563-ecc9a4d3b26b", "rules": [
                { "ruleId": "1", "prefix": "raw/", "suffix": "", "actions": ["CompleteMultipartUpload", "CopyObject", "PutObject"] },
                { "ruleId": "2", "actions": ACTIONS },
            ] },
        ] });
        let (missing, extra) = differences(&config, "3ce7e602d2d448adb563ecc9a4d3b26b", &[&a, &b]);
        assert_eq!((missing, extra), (vec![rule(&b)], vec!["2".to_owned()]));
        assert_eq!(differences(&Value::Null, "q", &[]), (vec![], vec![]));
    }
}

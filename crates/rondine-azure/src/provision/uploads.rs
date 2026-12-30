//! `#[on_upload]`: Event Grid sends a message about every new blob to the app's queue for them. The storage
//! account has one topic for its events, and every handler a subscription to it. The account takes no shared
//! keys, so the topic has an identity of its own that may only send to its queues.

use super::permissions::{assign_role, roles};
use super::resources::{ensure_owned, tags, Ids};
use super::spec::{ManifestSpec, Names, TargetSpec, UploadHandlerSpec};
use super::target::{step, Change, Clients, Step};
use rondine::arrivals::QUEUE;
use rondine::{Error, Result};
use serde_json::{json, Value};

pub(super) const TOPICS: &str = "Microsoft.EventGrid/systemTopics";
const API_EVENTS: &str = "2025-02-15";

fn topic_body(t: &TargetSpec, ids: &Ids, n: &Names) -> Value {
    json!({
        "location": t.region,
        "tags": tags(t, "new files"),
        "identity": { "type": "SystemAssigned" },
        "properties": { "source": ids.storage(n), "topicType": "Microsoft.Storage.StorageAccounts" },
    })
}

fn subscription_body(h: &UploadHandlerSpec, ids: &Ids, n: &Names) -> Value {
    json!({ "properties": {
        "deliveryWithResourceIdentity": {
            "identity": { "type": "SystemAssigned" },
            "destination": { "endpointType": "StorageQueue", "properties": {
                "resourceId": ids.storage(n),
                "queueName": n.queue(QUEUE),
                "queueMessageTimeToLiveInSeconds": -1,
            } },
        },
        "eventDeliverySchema": "EventGridSchema",
        "filter": {
            "includedEventTypes": ["Microsoft.Storage.BlobCreated"],
            "subjectBeginsWith": format!("/blobServices/default/containers/{}/blobs/{}", n.blob_container(&h.bucket), h.prefix),
            "isSubjectCaseSensitive": true,
        },
    } })
}

fn same(have: &Value, want: &Value) -> bool {
    ["/properties/filter/subjectBeginsWith", "/properties/filter/includedEventTypes", "/properties/deliveryWithResourceIdentity/destination/properties/queueName"]
        .iter()
        .all(|k| have.pointer(k) == want.pointer(k))
}

/// The subscriptions to create or change, by name, and the names of those to delete.
fn differences(have: &[Value], m: &ManifestSpec, ids: &Ids, n: &Names) -> (Vec<(String, Value)>, Vec<String>) {
    let want: Vec<(String, Value)> = m.upload_handlers.iter().map(|h| (n.upload_subscription(&h.name), subscription_body(h, ids, n))).collect();
    let extra = have.iter().filter_map(|h| h["name"].as_str()).filter(|h| !want.iter().any(|(w, _)| w == h)).map(str::to_owned).collect();
    (want.into_iter().filter(|(name, w)| !have.iter().any(|h| h["name"] == *name && same(h, w))).collect(), extra)
}

async fn subscriptions(c: &Clients, topic: &str) -> Result<Vec<Value>> {
    c.arm.list(&format!("{topic}/eventSubscriptions"), API_EVENTS).await
}

pub(super) async fn plan(c: &Clients, m: &ManifestSpec, ids: &Ids, n: &Names, have_topic: bool, steps: &mut Vec<Step>) -> Result<()> {
    let name = n.upload_topic();
    let change = match (have_topic, m.upload_handlers.is_empty()) {
        (false, true) => return Ok(()),
        (false, false) => Change::Create,
        (true, true) => Change::Delete,
        (true, false) => {
            let (missing, extra) = differences(&subscriptions(c, &ids.resource(TOPICS, &name)).await?, m, ids, n);
            if missing.is_empty() && extra.is_empty() { Change::Keep } else { Change::Update("tell the app about new files".into()) }
        }
    };
    steps.push(step("new files", "event topic", &name, change));
    Ok(())
}

/// The storage account, the containers and the queue have to exist.
pub(super) async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, ids: &Ids, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let name = n.upload_topic();
    let topic = ids.resource(TOPICS, &name);
    let have = ensure_owned(c, t, "event topic", &topic, API_EVENTS, &name).await?;
    if m.upload_handlers.is_empty() {
        if have.is_some() {
            c.arm.delete(&topic, API_EVENTS).await?;
            log(format!("event topic {name} (no longer used)"));
        }
        return Ok(());
    }
    let made = c.arm.put(&topic, API_EVENTS, &topic_body(t, ids, n)).await?;
    let principal = made["identity"]["principalId"].as_str().ok_or_else(|| Error::unavailable("the event topic has no managed identity"))?;
    assign_role(c, ids, &ids.storage(n), roles::STORAGE_QUEUE_DATA_MESSAGE_SENDER, principal, "ServicePrincipal").await?;
    let (missing, extra) = differences(&subscriptions(c, &topic).await?, m, ids, n);
    for old in &extra {
        c.arm.delete(&format!("{topic}/eventSubscriptions/{old}"), API_EVENTS).await?;
    }
    for (new, body) in &missing {
        c.arm.put(&format!("{topic}/eventSubscriptions/{new}"), API_EVENTS, body).await?;
    }
    log(format!("event topic {name}, for new files"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::target::tests::{manifest, spec};
    use super::*;

    #[test]
    fn a_subscription_per_handler() {
        let n = Names::new(&spec("prod"));
        let ids = Ids::new("sub-1", &n);
        let mut m = manifest();
        let h = |name: &str, prefix: &str| UploadHandlerSpec { name: name.into(), bucket: "invoices".into(), prefix: prefix.into() };
        m.upload_handlers = vec![h("read_scan", "in/")];
        let (missing, extra) = differences(&[], &m, &ids, &n);
        let (name, mut have) = missing[0].clone();
        assert_eq!((name.as_str(), missing.len(), extra.len()), ("rondine-read-scan", 1, 0));
        assert_eq!(have["properties"]["filter"]["subjectBeginsWith"], "/blobServices/default/containers/invoices/blobs/in/");
        have["name"] = name.into();
        assert_eq!(differences(&[have.clone()], &m, &ids, &n), (vec![], vec![]));
        m.upload_handlers = vec![h("read_scan", "scans/"), h("other", "x/")];
        let old = json!({ "name": "rondine-old" });
        let (missing, extra) = differences(&[have, old], &m, &ids, &n);
        assert_eq!((missing.len(), extra), (2, vec!["rondine-old".to_owned()]));
        assert!((3..=50).contains(&n.upload_topic().len()) && n.upload_subscription(&"x".repeat(200)).len() <= 64);
    }
}

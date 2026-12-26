//! Plays the part of the push subscriptions and the Eventarc trigger: pulls messages from
//! Pub/Sub subscriptions and finds pending outbox entries, then hands the exact requests a
//! deployed service receives (push envelopes, CloudEvent subjects) to
//! [`Service::dispatch_event`]. Used by tests against the emulators, so the code path a
//! deployed service runs is the one being tested.

use crate::events::{CHANGE_PATH, QUEUE_PATH};
use crate::outbox;
use crate::server::Service;
use rondine::http::{HeaderMap, HeaderValue};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

pub struct Pump {
    service: Service,
    /// (logical queue, subscription resource name)
    subscriptions: Vec<(String, String)>,
}

impl Pump {
    /// `subscriptions`: one pull subscription per consumed queue (the stand-in for the push
    /// subscription a deployment creates).
    pub fn new(service: Service, subscriptions: Vec<(String, String)>) -> Self {
        Pump { service, subscriptions }
    }

    /// One pull on every subscription; failed deliveries are nacked so they come back.
    pub async fn poll_queues(&self) -> Result<usize> {
        let rest = self.service.platform().rest().clone();
        let endpoint = self.service.platform().bindings().endpoints.pubsub.clone();
        let mut delivered = 0;
        for (queue, sub) in &self.subscriptions {
            let out = rest
                .post(&format!("{endpoint}/v1/{sub}:pull"), &json!({ "maxMessages": 10, "returnImmediately": true }))
                .await
                .map_err(|e| e.into_error("Pub/Sub pull"))?;
            for m in out["receivedMessages"].as_array().into_iter().flatten() {
                let envelope = json!({ "message": m["message"], "subscription": sub, "deliveryAttempt": m["deliveryAttempt"] });
                let body = serde_json::to_vec(&envelope)?;
                let res = self.service.dispatch_event(&format!("{QUEUE_PATH}{queue}"), &HeaderMap::new(), &body).await;
                let ack_id = m["ackId"].clone();
                let call = if res.status.is_success() {
                    rest.post(&format!("{endpoint}/v1/{sub}:acknowledge"), &json!({ "ackIds": [ack_id] })).await
                } else {
                    // like a failed push: redeliver (Pub/Sub would wait for its retry backoff)
                    rest.post(&format!("{endpoint}/v1/{sub}:modifyAckDeadline"), &json!({ "ackIds": [ack_id], "ackDeadlineSeconds": 0 }))
                        .await
                };
                call.map_err(|e| e.into_error("Pub/Sub ack"))?;
                delivered += 1;
            }
        }
        Ok(delivered)
    }

    /// Sends one change event per partition that has pending outbox entries.
    pub async fn poll_changes(&self) -> Result<usize> {
        let platform = self.service.platform();
        let Some(outbox) = platform.bindings().outbox.clone() else { return Ok(0) };
        let fs = &platform.firestore_docs().fs;
        let entries = outbox::pending(fs, &outbox, 200).await?;
        let mut partitions = BTreeSet::new();
        let mut delivered = 0;
        for e in entries {
            let key = (e.fields.get(outbox::TABLE).cloned().map(|v| v.to_string()), e.fields.get("pk").map(Value::to_string));
            if !partitions.insert(key) {
                continue;
            }
            let mut headers = HeaderMap::new();
            if let Ok(v) = HeaderValue::from_str(&format!("documents/{outbox}/{}", e.id())) {
                headers.insert("ce-subject", v);
            }
            headers.insert("ce-type", HeaderValue::from_static("google.cloud.firestore.document.v1.created"));
            let res = self.service.dispatch_event(CHANGE_PATH, &headers, b"{}").await;
            if !res.status.is_success() {
                eprintln!("rondine-gcp pump: change delivery returned {}", res.status);
            }
            delivered += 1;
        }
        Ok(delivered)
    }

    /// Delivers until queues and the outbox stay empty for a moment.
    pub async fn drain(&self) -> Result<()> {
        let quiet = Duration::from_millis(2000);
        let started = Instant::now();
        let mut last_activity = Instant::now();
        while started.elapsed() < Duration::from_secs(120) {
            let n = self.poll_changes().await? + self.poll_queues().await?;
            if n > 0 {
                last_activity = Instant::now();
            } else if last_activity.elapsed() >= quiet {
                return Ok(());
            } else {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        Err(Error::internal("drain did not settle within 2 minutes"))
    }
}

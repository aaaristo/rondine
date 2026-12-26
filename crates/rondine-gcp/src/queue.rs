//! Queues on Pub/Sub. A message sent now is published to the queue's topic. Pub/Sub has no
//! per-message delay, so a delayed message becomes a Cloud Tasks task that fires after the
//! delay and POSTs the message to the service's own `/_rondine/events/delayed/<queue>`,
//! which publishes it. Retries and dead-lettering are then the same for every message.

use crate::bindings::Bindings;
use crate::events::DELAYED_PATH;
use crate::rest::{enc, Rest};
use async_trait::async_trait;
use base64::Engine;
use bytes::Bytes;
use rondine::queue::QueueStore;
use rondine::{Error, Result, Timestamp};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

pub struct PubSubQueues {
    rest: Rest,
    bindings: Arc<Bindings>,
}

fn b64(b: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(b)
}

/// Publishes one message to a topic (`projects/p/topics/t`); returns the message id.
pub(crate) async fn publish(rest: &Rest, endpoint: &str, topic: &str, body: &[u8]) -> Result<String> {
    let out = rest
        .post(&format!("{endpoint}/v1/{topic}:publish"), &json!({ "messages": [{ "data": b64(body) }] }))
        .await
        .map_err(|e| e.into_error("Pub/Sub publish"))?;
    Ok(out["messageIds"][0].as_str().unwrap_or_default().to_owned())
}

/// The Cloud Tasks task that delivers a delayed message.
pub(crate) fn delayed_task(b: &Bindings, queue: &str, body: &[u8], at: Timestamp) -> Result<Value> {
    let url = b
        .service_url
        .as_deref()
        .ok_or_else(|| Error::internal("delayed messages need the service URL (RONDINE_SERVICE_URL)"))?;
    let invoker = b
        .events_invoker
        .as_deref()
        .ok_or_else(|| Error::internal("delayed messages need RONDINE_EVENTS_INVOKER"))?;
    let audience = b.events_audience.first().map(String::as_str).unwrap_or(url);
    Ok(json!({
        "task": {
            "scheduleTime": at.to_string(),
            "httpRequest": {
                "url": format!("{}{DELAYED_PATH}{}", url.trim_end_matches('/'), enc(queue)),
                "httpMethod": "POST",
                "headers": { "content-type": "application/json" },
                "body": b64(body),
                "oidcToken": { "serviceAccountEmail": invoker, "audience": audience },
            }
        }
    }))
}

impl PubSubQueues {
    pub fn new(rest: Rest, bindings: Arc<Bindings>) -> Self {
        PubSubQueues { rest, bindings }
    }
}

#[async_trait]
impl QueueStore for PubSubQueues {
    async fn send(&self, queue: &str, body: Bytes, delay: Duration) -> Result<()> {
        let topic = self.bindings.topic(queue)?;
        if delay.is_zero() {
            publish(&self.rest, &self.bindings.endpoints.pubsub, topic, &body).await?;
            return Ok(());
        }
        let tasks = self
            .bindings
            .tasks_queue
            .as_deref()
            .ok_or_else(|| Error::internal("delayed messages need a Cloud Tasks queue (RONDINE_TASKS_QUEUE)"))?;
        let task = delayed_task(&self.bindings, queue, &body, crate::docs::now() + delay)?;
        self.rest
            .post(&format!("{}/v2/{tasks}/tasks", self.bindings.endpoints.cloudtasks), &task)
            .await
            .map_err(|e| e.into_error("Cloud Tasks"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delayed_tasks_target_the_service() {
        let mut b = Bindings { service_url: Some("https://svc-1.a.run.app".into()), ..Default::default() };
        assert!(delayed_task(&b, "q", b"{}", Timestamp::from_millis(0)).is_err(), "needs an invoker");
        b.events_invoker = Some("ev@p.iam.gserviceaccount.com".into());
        let t = delayed_task(&b, "render-invoice", b"{\"a\":1}", Timestamp::from_millis(60_000)).unwrap();
        let r = &t["task"]["httpRequest"];
        assert_eq!(r["url"], "https://svc-1.a.run.app/_rondine/events/delayed/render-invoice");
        assert_eq!(r["oidcToken"]["serviceAccountEmail"], "ev@p.iam.gserviceaccount.com");
        assert_eq!(r["oidcToken"]["audience"], "https://svc-1.a.run.app");
        assert_eq!(r["body"], b64(b"{\"a\":1}"));
        assert_eq!(t["task"]["scheduleTime"], "1970-01-01T00:01:00.000Z");
    }
}

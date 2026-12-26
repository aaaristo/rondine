//! Messages in Azure Storage Queues: one queue per logical queue plus `<queue>-poison` for
//! dead letters. Message text is the raw JSON (no base64), XML-escaped in the request body; the
//! Functions queue extension is configured with `messageEncoding: none` to match.

use crate::bindings::Bindings;
use crate::storage::Storage;
use crate::util::{xml_all, xml_escape, xml_text};
use async_trait::async_trait;
use bytes::Bytes;
use rondine::queue::QueueStore;
use rondine::{Error, Result};
use reqwest::Method;
use std::sync::Arc;
use std::time::Duration;

/// Azure Storage Queues' message size limit.
pub const MAX_AZURE_MESSAGE_BYTES: usize = 64 * 1024;

/// The dead-letter queue of a physical queue (the Functions host's naming).
pub fn poison_queue(physical: &str) -> String {
    format!("{physical}-poison")
}

/// A message received from a queue.
#[derive(Debug, Clone)]
pub struct Received {
    pub id: String,
    pub pop_receipt: String,
    pub dequeue_count: u32,
    pub text: String,
    pub insertion_time: String,
}

/// Low-level queue operations on physical queue names (sending, receiving, dead-lettering).
pub struct Queues {
    storage: Arc<Storage>,
}

impl Queues {
    pub fn new(storage: Arc<Storage>) -> Self {
        Queues { storage }
    }

    pub async fn put(&self, physical: &str, text: &str, delay: Duration) -> Result<()> {
        if text.len() > MAX_AZURE_MESSAGE_BYTES {
            return Err(Error::limit_exceeded(format!(
                "message is {} bytes; Azure Storage Queues accept {MAX_AZURE_MESSAGE_BYTES}",
                text.len()
            )));
        }
        let body = format!("<QueueMessage><MessageText>{}</MessageText></QueueMessage>", xml_escape(text));
        let s = &self.storage;
        let r = s
            .send(
                Method::POST,
                &s.queue_endpoint,
                &format!("/{physical}/messages"),
                &[("visibilitytimeout", delay.as_secs().min(900).to_string()), ("messagettl", "-1".into())],
                &[("content-type", "application/xml".into())],
                Bytes::from(body),
                "Queue Storage put",
            )
            .await?;
        if r.status != 201 {
            return Err(r.error("Queue Storage put"));
        }
        Ok(())
    }

    /// Receives up to `max` messages, hiding them for `visibility`.
    pub async fn get(&self, physical: &str, max: u32, visibility: Duration) -> Result<Vec<Received>> {
        let s = &self.storage;
        let r = s
            .send(
                Method::GET,
                &s.queue_endpoint,
                &format!("/{physical}/messages"),
                &[("numofmessages", max.clamp(1, 32).to_string()), ("visibilitytimeout", visibility.as_secs().max(1).to_string())],
                &[],
                Bytes::new(),
                "Queue Storage get",
            )
            .await?;
        if r.status != 200 {
            return Err(r.error("Queue Storage get"));
        }
        let xml = r.text();
        Ok(xml_all(&xml, "QueueMessage")
            .into_iter()
            .filter_map(|m| {
                Some(Received {
                    id: xml_text(m, "MessageId")?,
                    pop_receipt: xml_text(m, "PopReceipt")?,
                    dequeue_count: xml_text(m, "DequeueCount").and_then(|n| n.parse().ok()).unwrap_or(1),
                    text: xml_text(m, "MessageText").unwrap_or_default(),
                    insertion_time: xml_text(m, "InsertionTime").unwrap_or_default(),
                })
            })
            .collect())
    }

    pub async fn delete(&self, physical: &str, id: &str, pop_receipt: &str) -> Result<()> {
        let s = &self.storage;
        let r = s
            .send(
                Method::DELETE,
                &s.queue_endpoint,
                &format!("/{physical}/messages/{id}"),
                &[("popreceipt", pop_receipt.to_owned())],
                &[],
                Bytes::new(),
                "Queue Storage delete",
            )
            .await?;
        match r.status {
            204 | 404 => Ok(()),
            _ => Err(r.error("Queue Storage delete")),
        }
    }

    /// Makes a received message visible again after `delay`.
    pub async fn release(&self, physical: &str, id: &str, pop_receipt: &str, delay: Duration) -> Result<()> {
        let s = &self.storage;
        let r = s
            .send(
                Method::PUT,
                &s.queue_endpoint,
                &format!("/{physical}/messages/{id}"),
                &[("popreceipt", pop_receipt.to_owned()), ("visibilitytimeout", delay.as_secs().to_string())],
                &[],
                Bytes::new(),
                "Queue Storage update",
            )
            .await?;
        match r.status {
            204 | 404 => Ok(()),
            _ => Err(r.error("Queue Storage update")),
        }
    }

    /// Creates a queue if missing (key auth or a token with queue contributor rights).
    pub async fn ensure(&self, physical: &str) -> Result<()> {
        let s = &self.storage;
        let r = s.send(Method::PUT, &s.queue_endpoint, &format!("/{physical}"), &[], &[], Bytes::new(), "Queue Storage create").await?;
        match r.status {
            201 | 204 | 409 => Ok(()),
            _ => Err(r.error("Queue Storage create")),
        }
    }
}

/// The [`QueueStore`] of the app: logical queue → physical queue.
pub struct AzureQueueStore {
    queues: Arc<Queues>,
    bindings: Arc<Bindings>,
}

impl AzureQueueStore {
    pub fn new(queues: Arc<Queues>, bindings: Arc<Bindings>) -> Self {
        AzureQueueStore { queues, bindings }
    }
}

#[async_trait]
impl QueueStore for AzureQueueStore {
    async fn send(&self, queue: &str, body: Bytes, delay: Duration) -> Result<()> {
        let text = std::str::from_utf8(&body).map_err(|_| Error::invalid("queue messages must be UTF-8 JSON"))?;
        self.queues.put(self.bindings.queue(queue)?, text, delay).await
    }
}

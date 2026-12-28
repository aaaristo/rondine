//! Plays the part of the Functions host's triggers: reads the Cosmos DB change feed (latest
//! version, per partition key range) and Storage Queues, and hands custom-handler invocation
//! payloads to [`crate::handler::Handler::invoke`]. Used by tests against emulators, so the code
//! path a deployed function runs is the one being tested.
//!
//! Like the real change feed trigger, it delivers the latest version of each changed document
//! per read: several writes to one document between two reads arrive as one change.

use crate::handler::{function_name, Handler, Trigger};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// How the Functions host puts a trigger's text into `Data` and `Metadata`: serialized once more
/// (`RpcScriptInvocationContextExtensions.GetHttpScriptInvocationContextValue`).
fn host_string(text: &str) -> Value {
    Value::String(Value::from(text).to_string())
}

pub struct Pump {
    handler: Arc<Handler>,
    /// (container, range) → change feed continuation (etag).
    continuations: Mutex<HashMap<(String, String), Option<String>>>,
    /// How long a received message stays hidden while it is handled.
    visibility: Duration,
}

impl Pump {
    pub fn new(handler: Arc<Handler>) -> Self {
        Pump { handler, continuations: Mutex::new(HashMap::new()), visibility: Duration::from_secs(30) }
    }

    /// One read of every range of every bound table's change feed.
    pub async fn poll_changes(&self) -> Result<usize> {
        let platform = &self.handler.platform;
        let db = platform.bindings().cosmos_database.clone();
        let tables: Vec<(String, String)> = platform
            .bindings()
            .tables
            .values()
            .filter_map(|c| platform.bindings().logical_table(c).map(|l| (l, c.clone())))
            .collect();
        let mut delivered = 0;
        for (table, container) in tables {
            for range in platform.cosmos().ranges(&db, &container).await? {
                let key = (container.clone(), range.clone());
                let mut conts = self.continuations.lock().await;
                let from = conts.get(&key).cloned().flatten();
                let (docs, next) = platform.cosmos().change_feed(&db, &container, &range, from.as_deref()).await?;
                if docs.is_empty() {
                    conts.insert(key, next);
                    continue;
                }
                let n = docs.len();
                let payload = json!({ "Data": { "documents": host_string(&Value::Array(docs).to_string()) }, "Metadata": {} });
                let out = self.handler.invoke(&function_name(&Trigger::Change(table.clone())), &payload).await;
                if out.succeeded() {
                    conts.insert(key, next);
                    delivered += n;
                } else {
                    delivered += 1; // retried from the same continuation on the next poll
                }
            }
        }
        Ok(delivered)
    }

    /// One receive on every queue the app consumes.
    pub async fn poll_queues(&self) -> Result<usize> {
        let platform = &self.handler.platform;
        let queues: Vec<(String, String)> = platform
            .bindings()
            .queues
            .values()
            .filter_map(|p| platform.bindings().logical_queue(p).map(|l| (l, p.clone())))
            .filter(|(l, _)| self.handler.app.has_consumer(l))
            .collect();
        let mut delivered = 0;
        for (queue, physical) in queues {
            let client = platform.queue_client();
            for m in client.get(&physical, 16, self.visibility).await? {
                let payload = json!({
                    "Data": { "message": host_string(&m.text) },
                    "Metadata": {
                        "DequeueCount": m.dequeue_count.to_string(),
                        "Id": host_string(&m.id),
                        "PopReceipt": host_string(&m.pop_receipt),
                        "InsertionTime": m.insertion_time,
                        "sys": { "MethodName": function_name(&Trigger::Queue(queue.clone())) },
                    },
                });
                let out = self.handler.invoke(&function_name(&Trigger::Queue(queue.clone())), &payload).await;
                if out.succeeded() {
                    client.delete(&physical, &m.id, &m.pop_receipt).await?;
                } else {
                    // like the host with visibilityTimeout 0: visible again right away
                    client.release(&physical, &m.id, &m.pop_receipt, Duration::ZERO).await?;
                }
                delivered += 1;
            }
        }
        Ok(delivered)
    }

    /// Delivers until the change feed and the queues stay empty for a moment.
    pub async fn drain(&self) -> Result<()> {
        let quiet = Duration::from_millis(1500);
        let started = Instant::now();
        let mut last_activity = Instant::now();
        while started.elapsed() < Duration::from_secs(120) {
            let n = self.poll_changes().await? + self.poll_queues().await?;
            if n > 0 {
                last_activity = Instant::now();
            } else if last_activity.elapsed() >= quiet {
                return Ok(());
            } else {
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
        }
        Err(Error::internal("drain did not settle within 2 minutes"))
    }
}

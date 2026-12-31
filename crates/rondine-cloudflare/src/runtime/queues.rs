//! Cloudflare Queues: one queue (plus a dead-letter queue) per logical queue. The script is
//! the producer (a binding per queue) and the consumer.
//!
//! Messages travel as a text envelope (see [`crate::wire::encode_message`]) that carries the
//! namespace, so the consumer runs against the same namespace as the sender. A failed
//! delivery is retried with a growing delay; Cloudflare moves a message to the dead-letter
//! queue after `max_retries = max_attempts - 1` retries, which the provisioner configures.

use super::platform::CloudflarePlatform;
use super::send::{again, send};
use super::worker_err;
use crate::bindings::Bindings;
use crate::wire::{decode_message, encode_message, retry_delay_seconds};
use async_trait::async_trait;
use bytes::Bytes;
use rondine::queue::{QueueStore, RawMessage};
use rondine::{App, Ctx, Error, Result};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use worker::{Env, MessageBatch, MessageBuilder, MessageExt, QueueContentType, QueueRetryOptionsBuilder};

pub struct CfQueues {
    env: Env,
    bindings: Arc<Bindings>,
}

impl CfQueues {
    pub fn new(env: Env, bindings: Arc<Bindings>) -> Self {
        CfQueues { env, bindings }
    }
}

#[async_trait]
impl QueueStore for CfQueues {
    async fn send(&self, queue: &str, body: Bytes, delay: Duration) -> Result<()> {
        let q = self.bindings.queue(queue)?;
        let producer = self.env.queue(&q.binding).map_err(worker_err("queue binding"))?;
        let text = encode_message(&self.bindings.namespace, &body);
        send(async move {
            again(
                |e| crate::refusals::queue(&e.to_string()),
                || {
                    let mut msg = MessageBuilder::new(text.clone()).content_type(QueueContentType::Text);
                    if !delay.is_zero() {
                        msg = msg.delay_seconds(delay.as_secs().max(1) as u32);
                    }
                    producer.send(msg.build())
                },
            )
            .await
            .map_err(worker_err("queue send"))
        })
        .await
    }
}

/// What this isolate's consumer did with deliveries, per namespace. A delivery ends as
/// acknowledged, scheduled for a retry, or (on its last attempt) handed to the dead-letter
/// queue. Tests use it to wait until every sent message was handled once.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeliveryStats {
    pub acked: u64,
    pub retried: u64,
    pub dead_lettered: u64,
}

impl DeliveryStats {
    /// Deliveries that ended in any way.
    pub fn settled(&self) -> u64 {
        self.acked + self.retried + self.dead_lettered
    }
}

thread_local! {
    static STATS: RefCell<BTreeMap<String, DeliveryStats>> = const { RefCell::new(BTreeMap::new()) };
}

/// Deliveries this isolate handled for a namespace.
pub fn delivery_stats(namespace: &str) -> DeliveryStats {
    STATS.with(|s| s.borrow().get(namespace).copied().unwrap_or_default())
}

fn count(namespace: &str, f: impl FnOnce(&mut DeliveryStats)) {
    STATS.with(|s| f(s.borrow_mut().entry(namespace.to_owned()).or_default()));
}

/// Delivers a batch of an app queue to its consumer, acknowledging or retrying each message. All at the
/// same time, as on the other clouds: a slow one must not hold up the others.
pub async fn consume(app: &App, platform: &CloudflarePlatform, batch: MessageBatch<wasm_bindgen::JsValue>, logical: &str) -> worker::Result<()> {
    let max_attempts = app.max_attempts(logical);
    let all = batch.raw_iter().map(|msg| async move {
        let attempt = msg.attempts();
        let arrivals = logical == rondine::arrivals::QUEUE;
        let decoded = match msg.body().as_string() {
            Some(t) => decode_message(&t),
            // R2 sends an object, not text
            None if arrivals => js_sys::JSON::stringify(&msg.body())
                .map(|s| (String::new(), String::from(s).into_bytes()))
                .map_err(|_| Error::invalid("queue message is not JSON")),
            None => Err(Error::invalid("queue message is not text")),
        };
        let (ns, mut body) = match decoded {
            Ok(d) => d,
            Err(e) => {
                // not ours and never will be: retrying cannot help, the DLQ keeps it
                worker::console_error!("rondine: {logical}: dropping to the dead-letter queue: {e}");
                msg.retry();
                return;
            }
        };
        if arrivals {
            body = crate::arrivals::from_r2(body.into(), platform.bindings()).to_vec();
        }
        let p = platform.with_namespace(&ns);
        let ctx = Ctx::new(Arc::new(p));
        let raw = RawMessage { queue: logical.to_owned(), id: msg.id(), body: body.into(), attempt };
        match app.handle_message(&ctx, raw).await {
            Ok(()) => {
                msg.ack();
                count(&ns, |s| s.acked += 1);
            }
            Err(e) => {
                worker::console_warn!("rondine: {logical}: attempt {attempt} of {max_attempts} failed: {e}");
                let delay = retry_delay_seconds(attempt);
                msg.retry_with_options(&QueueRetryOptionsBuilder::new().with_delay_seconds(delay).build());
                if attempt >= max_attempts {
                    count(&ns, |s| s.dead_lettered += 1);
                } else {
                    count(&ns, |s| s.retried += 1);
                }
            }
        }
    });
    futures::future::join_all(all).await;
    Ok(())
}

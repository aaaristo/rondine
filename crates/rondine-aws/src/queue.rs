use crate::bindings::Bindings;
use async_trait::async_trait;
use aws_sdk_sqs::Client;
use bytes::Bytes;
use rondine::queue::QueueStore;
use rondine::{Error, Result};
use std::sync::Arc;
use std::time::Duration;

/// Messages in SQS: one queue per logical queue, with a dead-letter queue.
pub struct SqsQueue {
    client: Client,
    bindings: Arc<Bindings>,
}

impl SqsQueue {
    pub fn new(client: Client, bindings: Arc<Bindings>) -> Self {
        SqsQueue { client, bindings }
    }
}

#[async_trait]
impl QueueStore for SqsQueue {
    async fn send(&self, queue: &str, body: Bytes, delay: Duration) -> Result<()> {
        let body = String::from_utf8(body.to_vec()).map_err(|_| Error::invalid("queue messages must be UTF-8 JSON"))?;
        self.client
            .send_message()
            .queue_url(self.bindings.queue_url(queue)?)
            .message_body(body)
            .delay_seconds(delay.as_secs().min(900) as i32)
            .send()
            .await
            .map_err(|e| Error::unavailable(format!("SQS: {e:?}")))?;
        Ok(())
    }
}

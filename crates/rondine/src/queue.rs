//! Queues, declared by their message type: `ctx.send(RenderInvoice { .. })`.

use crate::error::Result;
use async_trait::async_trait;
use bytes::Bytes;
use serde::{de::DeserializeOwned, Serialize};
use std::time::Duration;

/// A queue message type. The type declares its queue with `#[derive(Message)]`:
///
/// ```ignore
/// #[derive(Message, Serialize, Deserialize)]
/// #[message(queue = "render-invoice", max_attempts = 5)]
/// pub struct RenderInvoice { /* ... */ }
/// ```
///
/// Delivery is at least once and unordered on every target, so handlers must be idempotent.
pub trait Message: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// Logical queue name.
    const QUEUE: &'static str;
    /// Deliveries before the message moves to the dead-letter queue.
    const MAX_ATTEMPTS: u32;
    fn descriptor() -> QueueDescriptor {
        QueueDescriptor { name: Self::QUEUE, max_attempts: Self::MAX_ATTEMPTS }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueueDescriptor {
    pub name: &'static str,
    pub max_attempts: u32,
}

/// A message as adapters deliver it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawMessage {
    pub queue: String,
    pub id: String,
    pub body: Bytes,
    /// 1 on the first delivery.
    pub attempt: u32,
}

/// Contract for queue adapters (the sending side; delivery is driven by the adapter).
#[async_trait]
pub trait QueueStore: Send + Sync {
    async fn send(&self, queue: &str, body: Bytes, delay: Duration) -> Result<()>;
}

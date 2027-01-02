//! Messages wait in a table.

use crate::db::{random, Db};
use async_trait::async_trait;
use bytes::Bytes;
use rondine::queue::QueueStore;
use rondine::{Result, Ulid};
use std::time::Duration;
use tokio_postgres::types::Type;

/// Queues in PostgreSQL. [`Worker`](crate::Worker) delivers the messages.
pub struct PgQueue(Db);

/// A message that failed too often.
#[derive(Debug, Clone)]
pub struct DeadLetter {
    pub id: String,
    pub queue: String,
    pub body: Bytes,
    pub attempts: u32,
    pub error: String,
}

impl PgQueue {
    pub fn new(db: Db) -> Self {
        PgQueue(db)
    }

    /// The newest `limit`.
    pub async fn dead_letters(&self, limit: u32) -> Result<Vec<DeadLetter>> {
        let sql = format!("SELECT id, queue, body, attempts, error FROM dead_letters ORDER BY failed_at DESC, id DESC LIMIT {limit}");
        let rows = self.0.query(&sql, &[]).await?;
        Ok(rows.iter().map(|r| DeadLetter { id: r.get(0), queue: r.get(1), body: r.get::<_, Vec<u8>>(2).into(), attempts: r.get::<_, i32>(3) as u32, error: r.get(4) }).collect())
    }
}

#[async_trait]
impl QueueStore for PgQueue {
    async fn send(&self, queue: &str, body: Bytes, delay: Duration) -> Result<()> {
        let id = Ulid::from_parts(self.0.now().as_millis().max(0) as u64, random()).to_string();
        // with the same ID, sending it again after a lost connection changes nothing
        let sql = format!("INSERT INTO messages (id, queue, body, free_at) VALUES ($1, $2, $3, {} + $4) ON CONFLICT DO NOTHING", self.0.sql_now());
        let delay = delay.as_millis() as i64;
        self.0.query(&sql, &[(&id, Type::TEXT), (&queue, Type::TEXT), (&&body[..], Type::BYTEA), (&delay, Type::INT8)]).await?;
        self.0.work().notify_one();
        Ok(())
    }
}

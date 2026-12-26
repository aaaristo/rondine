use crate::clock::Clock;
use crate::db::{lock, random_bytes, sql, Db};
use async_trait::async_trait;
use bytes::Bytes;
use rondine::queue::QueueStore;
use rondine::{Result, Ulid};
use rusqlite::params;
use std::time::Duration;

/// Queue messages in a SQLite table; the runtime delivers them.
pub struct SqliteQueue {
    db: Db,
    clock: Clock,
}

impl SqliteQueue {
    pub fn new(db: Db, clock: Clock) -> Self {
        SqliteQueue { db, clock }
    }
}

#[async_trait]
impl QueueStore for SqliteQueue {
    async fn send(&self, queue: &str, body: Bytes, delay: Duration) -> Result<()> {
        let now = self.clock.now();
        let id = Ulid::from_parts(now.as_millis().max(0) as u64, u128::from_le_bytes(random_bytes::<16>())).to_string();
        lock(&self.db)
            .execute(
                "INSERT INTO messages (id, queue, body, attempts, visible_at, created_at) VALUES (?1, ?2, ?3, 0, ?4, ?5)",
                params![id, queue, body.to_vec(), (now + delay).as_millis(), now.as_millis()],
            )
            .map_err(sql)?;
        Ok(())
    }
}

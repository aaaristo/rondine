//! Change-feed delivery: the consumer of the internal changes queue.
//!
//! A wake-up names a partition. The consumer takes that partition's lease, reads its oldest
//! outbox entries, runs the change handlers in order and acknowledges each entry after its
//! handlers succeeded. A failing handler stops the partition (later changes wait), and the
//! wake-up is retried with a delay; the partition's alarm also re-sends wake-ups while
//! changes remain, so nothing depends on one queue message. Result: at least once, in order
//! per partition. All versions are delivered (none are skipped).

use super::platform::CloudflarePlatform;
use crate::wire::{retry_delay_seconds, PartitionId, PartitionRequest, PartitionResponse};
use rondine::change::RawChange;
use rondine::{App, Ctx, Error, Platform, Result};
use std::cell::Cell;
use std::sync::Arc;
use worker::{MessageBatch, MessageExt, QueueRetryOptionsBuilder};

/// Entries read per lease round, and rounds per wake-up before handing over to a new one.
const LEASE_BATCH: usize = 50;
const ROUNDS: usize = 20;

thread_local! {
    static DELIVERED: Cell<u64> = const { Cell::new(0) };
}

/// Changes this isolate delivered (monitoring and tests).
pub fn delivered_changes() -> u64 {
    DELIVERED.with(Cell::get)
}

enum Outcome {
    Done,
    Busy,
    Failed(Error),
    More,
}

async fn deliver(app: &App, platform: &CloudflarePlatform, id: &PartitionId, holder: &str) -> Result<Outcome> {
    let p = Arc::new(platform.with_namespace(&id.ns));
    let docs = p.partition_docs().clone();
    let ctx = Ctx::new(p.clone() as Arc<dyn Platform>);
    for _ in 0..ROUNDS {
        let entries = match docs.call(PartitionRequest::Lease { id: id.clone(), holder: holder.to_owned(), max: LEASE_BATCH }).await? {
            PartitionResponse::Leased { busy: true, .. } => return Ok(Outcome::Busy),
            PartitionResponse::Leased { entries, .. } => entries,
            _ => return Err(crate::wire::unexpected("lease")),
        };
        if entries.is_empty() {
            docs.call(PartitionRequest::Release { id: id.clone(), holder: holder.to_owned() }).await?;
            return Ok(Outcome::Done);
        }
        for e in entries {
            let change = RawChange { table: id.table.clone(), doc: e.doc.into() };
            if let Err(err) = app.handle_change(&ctx, change).await {
                docs.call(PartitionRequest::Release { id: id.clone(), holder: holder.to_owned() }).await?;
                return Ok(Outcome::Failed(err));
            }
            DELIVERED.with(|d| d.set(d.get() + 1));
            docs.call(PartitionRequest::Ack { id: id.clone(), holder: holder.to_owned(), upto: e.seq }).await?;
        }
    }
    docs.call(PartitionRequest::Release { id: id.clone(), holder: holder.to_owned() }).await?;
    Ok(Outcome::More)
}

/// Handles a batch of the internal changes queue.
pub async fn consume(app: &App, platform: &CloudflarePlatform, batch: MessageBatch<wasm_bindgen::JsValue>) -> worker::Result<()> {
    for msg in batch.raw_iter() {
        let Some(id) = msg.body().as_string().and_then(|t| serde_json::from_str::<PartitionId>(&t).ok()) else {
            worker::console_error!("rondine: ignoring a malformed change-feed wake-up");
            msg.ack();
            continue;
        };
        let holder = format!("{:032x}", platform.random_u128());
        let retry = |secs: u32| msg.retry_with_options(&QueueRetryOptionsBuilder::new().with_delay_seconds(secs).build());
        match deliver(app, platform, &id, &holder).await {
            Ok(Outcome::Done) => msg.ack(),
            Ok(Outcome::Busy) => retry(2),
            Ok(Outcome::More) => retry(0),
            Ok(Outcome::Failed(e)) => {
                worker::console_warn!("rondine: change handler failed for {}/{}: {e}", id.table, id.pk);
                retry(retry_delay_seconds(msg.attempts()));
            }
            Err(e) => {
                worker::console_warn!("rondine: change delivery for {}/{} failed: {e}", id.table, id.pk);
                retry(retry_delay_seconds(msg.attempts()));
            }
        }
    }
    Ok(())
}

//! Queues: delivery, retries and limits.

use super::fixtures::{seen, Ping};
use super::{e2s, ensure, kind, Harness, Outcome, R};
use rondine::prelude::*;
use rondine::ErrorKind;
use std::sync::Arc;

fn ping_msg(id: &str, fail_times: u32) -> Ping {
    Ping { id: id.into(), fail_times, padding: String::new() }
}

pub(super) async fn queue_delivery(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    ctx.send(ping_msg("p1", 0)).await.map_err(e2s)?;
    ctx.send(ping_msg("p2", 0)).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    ensure!(seen(&ctx, "message", "p1").await.map_err(e2s)?.is_some(), "message p1 was not delivered");
    ensure!(seen(&ctx, "message", "p2").await.map_err(e2s)?.is_some(), "message p2 was not delivered");
    Ok(Outcome::Passed)
}

pub(super) async fn queue_retry(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    ctx.send(ping_msg("flaky", 1)).await.map_err(e2s)?;
    ctx.send(ping_msg("broken", 99)).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    for _ in 0..6 {
        if !h.advance(61.seconds()) {
            return Ok(Outcome::Skipped("adapter cannot move time"));
        }
        h.drain().await.map_err(e2s)?;
    }
    ensure!(seen(&ctx, "message", "flaky").await.map_err(e2s)?.is_some(), "a message that failed once was not retried");
    let attempts = seen(&ctx, "attempt", "broken").await.map_err(e2s)?.unwrap_or(0);
    ensure!(attempts == 3, "a failing message was attempted {attempts} times, max_attempts is 3");
    Ok(Outcome::Passed)
}

pub(super) async fn queue_limits(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let mut big = ping_msg("big", 0);
    big.padding = "x".repeat(rondine::limits::MAX_MESSAGE_BYTES);
    kind(ctx.send(big).await, ErrorKind::LimitExceeded)?;
    kind(ctx.send_delayed(ping_msg("late", 0), 16.minutes()).await, ErrorKind::LimitExceeded)?;
    Ok(Outcome::Passed)
}

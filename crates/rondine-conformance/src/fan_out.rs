//! Fan-outs: one handler for many inputs at the same time.

use super::fixtures::{rn_piece, seen, Part, Work};
use super::{e2s, ensure, kind, Harness, Outcome, Ping, R};
use rondine::prelude::*;
use rondine::ErrorKind;
use std::sync::Arc;

pub(super) async fn fan_out(h: Arc<dyn Harness>) -> R {
    let ctx = &h.ctx();
    let id = format!("{:x}", ctx.platform().random_u128());

    // more pieces than run at once: the answers are in the order of the inputs, and the pieces in the caller's trace
    let answers = ctx.fan_out(rn_piece, (0..40).map(|n| Part { n, work: Work::Double })).concurrency(32).await;
    ensure!(answers.len() == 40, "{} answers for 40 inputs", answers.len());
    for (n, a) in answers.into_iter().enumerate() {
        let (double, trace) = a.map_err(|e| format!("piece {n}: {e}"))?;
        ensure!(double == n as u32 * 2, "answer {n} is {double}");
        ensure!(ctx.trace().id() == trace, "piece {n} ran in trace {trace}");
    }

    // each has its own result, whatever happens to the others; a piece works on the app's own data
    let work = [
        Work::Record(id.clone()),
        Work::Fail,
        Work::Nested,
        Work::Input("x".repeat(rondine::limits::MAX_PIECE_BYTES)),
        Work::Answer(rondine::limits::MAX_PIECE_BYTES),
        Work::Input("\"\u{1}".repeat(100_000)),
        Work::Double,
    ];
    let mut answers = ctx.fan_out(rn_piece, work.into_iter().enumerate().map(|(n, work)| Part { n: n as u32, work })).await.into_iter();
    let mut next = || answers.next().unwrap_or_else(|| Err(Error::internal("an answer is missing"))).map(|a| a.0);
    ensure!(next().map_err(e2s)? == 0, "the first piece");
    kind(next(), ErrorKind::Conflict)?;
    let nested = next();
    ensure!(nested.as_ref().is_err_and(|e| e.message().contains("can't start another fan-out")), "a fan-out in a piece: {nested:?}");
    kind(next(), ErrorKind::LimitExceeded)?;
    kind(next(), ErrorKind::LimitExceeded)?;
    ensure!(next().map_err(e2s)? == 200_000, "a large input arrived changed");
    ensure!(next().map_err(e2s)? == 12, "the last piece");
    ensure!(seen(ctx, "piece", &id).await.map_err(e2s)? == Some(1), "a piece ran {:?} times", seen(ctx, "piece", &id).await);

    // from the handlers of messages and schedules too
    let from_message = format!("fan-out-{id}");
    ctx.send(Ping { id: from_message.clone(), fail_times: 0, padding: String::new() }).await.map_err(e2s)?;
    h.drain().await.map_err(e2s)?;
    h.tick("yearly").await.map_err(e2s)?;
    for from in [from_message.as_str(), "yearly"] {
        let n = seen(ctx, "fan-out", from).await.map_err(e2s)?;
        ensure!(n == Some(1), "the fan-out of the handler `{from}` worked {n:?} times");
    }
    Ok(Outcome::Passed)
}

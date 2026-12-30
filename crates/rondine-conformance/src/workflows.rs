//! Durable workflows.

use super::fixtures::{rn_flow, seen};
use super::{e2s, ensure, kind, Harness, Outcome, R};
use rondine::ErrorKind;
use rondine_workflows::prelude::*;
use rondine_workflows::State;
use std::sync::Arc;
use std::time::Duration;

/// Durable workflows use only the portable API, so they are the largest user of all of it together.
pub(super) async fn workflows(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let flows = ctx.workflow(rn_flow);
    flows.start("w1", &1).await.map_err(e2s)?;
    kind(flows.start("w1", &1).await, ErrorKind::Conflict)?;
    flows.send("w1", "add", &1000).await.map_err(e2s)?;
    flows.send("w1", "add", &2000).await.map_err(e2s)?;
    flows.start("w2", &1).await.map_err(e2s)?;
    let i = ended(&h, "w1").await?;
    // 1, then twice 0+1+2+3, 10 and 200, and both events
    ensure!(i.state == State::Completed && i.output == Some(3433), "the run ended as {i:?}");
    for round in 0..2 {
        let n = seen(&ctx, "step", &format!("rn-flow/w1/{round}/flaky")).await.map_err(e2s)?;
        ensure!(n == Some(2), "the step of round {round} ran {n:?} times instead of 2");
    }
    flows.cancel("w2", "no longer needed").await.map_err(e2s)?;
    ended(&h, "w2").await?;
    h.tick(rondine_workflows::SCHEDULE).await.map_err(e2s)?;
    let ids = |l: Vec<rondine_workflows::Info<i64>>| l.into_iter().map(|i| i.id).collect::<Vec<_>>();
    let done = ids(flows.list(State::Completed, 10).await.map_err(e2s)?);
    let cancelled = ids(flows.list(State::Cancelled, 10).await.map_err(e2s)?);
    ensure!(done == ["w1"] && cancelled == ["w2"], "completed {done:?}, cancelled {cancelled:?}");
    flows.remove("w1").await.map_err(e2s)?;
    ensure!(flows.get("w1").await.map_err(e2s)?.is_none(), "a removed run is still there");
    Ok(Outcome::Passed)
}

/// Waits until a run has ended. `drain` alone may not see messages that handlers sent.
async fn ended(h: &Arc<dyn Harness>, id: &str) -> std::result::Result<rondine_workflows::Info<i64>, String> {
    let ctx = h.ctx();
    let mut last = None;
    for _ in 0..40 {
        h.drain().await.map_err(e2s)?;
        last = ctx.workflow(rn_flow).get(id).await.map_err(e2s)?;
        if last.as_ref().is_some_and(|i| i.state != State::Running) {
            break;
        }
        if !h.advance(Duration::from_secs(2)) {
            ctx.sleep(Duration::from_millis(500)).await;
        }
    }
    last.ok_or_else(|| "the run is missing".into())
}

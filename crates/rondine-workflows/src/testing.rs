//! Checks new code against runs that are under way.

use crate::engine::{Core, Fatal, Shared, Turn};
use crate::wf::Wf;
use crate::{Def, History, IntoWorkflow, Workflow};
use rondine::Ctx;

/// Whether this version of the workflow agrees with a saved history: it asks for the same steps, in an order
/// that leads to the same results. Save one with [`Client::history`](crate::Client::history) as JSON, keep
/// it with the tests, and a change that would pause running workflows fails there. Runs no steps.
pub async fn replay<W: Workflow + IntoWorkflow>(ctx: &Ctx, workflow: W, history: &History) -> Result<(), String> {
    let def: Def = workflow.into_workflow();
    let core = Core::new(history.run.clone(), String::new(), history.records.clone(), Vec::new());
    let s = Shared::new(ctx.clone(), ctx.now(), core);
    let mut f = (def.run)(Wf { shared: s.clone() }, history.run.input.clone());
    let turn = s.turn(&mut f, true).await;
    s.core().frozen = true;
    match turn {
        Turn::Stopped(Fatal::Pause(why)) => Err(why),
        Turn::Stopped(other) => Err(format!("{other:?}")),
        Turn::Done(_) if !history.run.open.is_empty() => Err("the code ended, but the run still waits for something".into()),
        _ => Ok(()),
    }
}

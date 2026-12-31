//! # rondine-workflows
//!
//! Functions that save their progress step by step, survive crashes and new versions, and can wait for
//! months without running or costing anything. They use only Rondine's tables, queues and schedules, so
//! they behave the same on every cloud and on your laptop.
//!
//! ```ignore
//! use rondine_workflows::prelude::*;
//!
//! #[workflow]
//! async fn checkout(wf: Wf, order: Order) -> Result<Receipt> {
//!     let o = order.clone();
//!     let receipt = wf.step("charge", move |s| charge(s, o.clone())).await?;
//!     if wf.event::<Shipped>("shipped").timeout(7.days()).await?.is_none() {
//!         wf.step("refund", move |s| refund(s, order.clone())).await?;
//!     }
//!     Ok(receipt)
//! }
//!
//! pub fn app() -> App {
//!     App::new("shop").endpoints(endpoints![buy]).workflows(workflows![checkout])
//! }
//!
//! // in any handler
//! ctx.workflow(checkout).start(&order.id, &order).await?;
//! ctx.workflow(checkout).send(&order.id, "shipped", &Shipped {}).await?;
//! ```
//!
//! **How it works.** When a workflow goes on, its function runs again from the start; what is already done
//! returns the saved result. So the code outside of steps must always decide the same: see [`Wf`].
//!
//! **Guarantees.** A saved step never runs again. A step whose result wasn't saved, because the process
//! stopped, does; [`StepCtx::key`] lets other services recognise that. For what must not be repeated, use
//! [`Step::at_most_once`]. Only one worker can save progress of
//! a run, even if two run by mistake.
//!
//! **Changing code.** Runs that are under way go on with the new code. If it doesn't fit what they have
//! saved, they are paused with the reason and nothing is guessed; fix it and call [`Client::resume`]. Use
//! [`Wf::since`] for changes in the middle, and [`testing::replay`] to notice problems before deploying.

mod caller;
mod client;
mod engine;
mod model;
mod operate;
pub mod testing;
mod wf;

#[doc(hidden)]
pub use caller::Caller;
#[doc(hidden)]
pub use operate::{Ask, Details, Done, Summary};

pub use client::{Client, History, Info, WorkflowCtx};
pub use model::{SavedError, State};
pub use rondine_macros::workflow;
pub use wf::{All, Child, Each, EventWait, OnceStep, Parallel, Step, StepCtx, Wf};

use model::Row;
use rondine::app::{MessageHandlerDef, ScheduleDef};
use rondine::schedule::RunPolicy;
use rondine::{App, BoxFuture, Message, Result};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

/// How long finished runs are kept.
pub const KEEP_FINISHED: Duration = Duration::from_secs(30 * 86_400);
/// The longest a step may take. With [`SLICE`] it stays below the 10 minutes that Google Cloud waits.
pub(crate) const MAX_STEP: Duration = Duration::from_secs(540);
/// No new step starts later than this in one invocation.
pub(crate) const SLICE: Duration = Duration::from_secs(45);
/// A worker that is silent for this long has lost its run.
pub(crate) const LEASE: Duration = Duration::from_secs(60);
pub(crate) const HEARTBEAT: Duration = Duration::from_secs(20);
/// Shorter waits don't end the invocation.
pub(crate) const INLINE_WAIT: Duration = Duration::from_secs(2);
/// How far the schedule, which runs every 10 minutes, looks ahead.
pub(crate) const SWEEP: Duration = Duration::from_secs(12 * 60);
/// How late a message may be before the schedule sends another one.
pub(crate) const GRACE: Duration = Duration::from_secs(5 * 60);
/// Every time a run wakes up it reads its whole history, so a long one gets slow; it warns at every multiple.
pub(crate) const LONG_HISTORY: usize = 2000;
pub(crate) const MAX_CRASHES: u32 = 5;
pub(crate) const MAX_RESULT: usize = 350 * 1024;
pub(crate) const MAX_INPUT: usize = 128 * 1024;
pub(crate) const MAX_STATUS: usize = 16 * 1024;
pub(crate) const MAX_WAITING_EVENTS: u32 = 10_000;

/// The name of the schedule that wakes runs up after long waits. In tests with a manual clock:
/// `rt.tick(rondine_workflows::SCHEDULE)`.
pub const SCHEDULE: &str = "workflow-timers";

/// What `rondine workflows` asks for.
const OPERATION: &str = "workflows";

/// A workflow function. Made by `#[workflow]`.
pub trait Workflow: Copy + Send + Sync + 'static {
    /// Part of what is saved, so it must not change.
    const NAME: &'static str;
    type Input: Serialize + DeserializeOwned + Send + Sync + 'static;
    type Output: Serialize + DeserializeOwned + Send + 'static;
    fn run(wf: Wf, input: Self::Input) -> BoxFuture<'static, Result<Self::Output>>;
}

/// A workflow as an app registers it.
#[derive(Clone)]
pub struct Def {
    pub(crate) name: &'static str,
    pub(crate) run: Arc<dyn Fn(Wf, Value) -> BoxFuture<'static, Result<Value>> + Send + Sync>,
    pub(crate) check: fn(&Value) -> Result<()>,
}

pub trait IntoWorkflow {
    fn into_workflow(self) -> Def;
}
impl<W: Workflow> IntoWorkflow for W {
    fn into_workflow(self) -> Def {
        Def {
            name: W::NAME,
            run: Arc::new(|wf, input| {
                Box::pin(async move {
                    let input = match serde_json::from_value(input) {
                        Ok(i) => i,
                        Err(e) => {
                            wf.shared.stop(engine::Fatal::Pause(format!("the saved input does not fit its type: {e}")));
                            return std::future::pending().await;
                        }
                    };
                    Ok(serde_json::to_value(W::run(wf, input).await?)?)
                })
            }),
            check: |v| serde_json::from_value::<W::Input>(v.clone()).map(drop).map_err(Into::into),
        }
    }
}

/// Lists workflows for [`AppWorkflows::workflows`]: `workflows![checkout, ship]`.
#[macro_export]
macro_rules! workflows {
    ($($workflow:expr),* $(,)?) => {
        ::std::vec![$($crate::IntoWorkflow::into_workflow($workflow)),*]
    };
}

/// Says that there may be something to do for a run.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Wake {
    pub workflow: String,
    pub id: String,
}
impl Message for Wake {
    const QUEUE: &'static str = "workflow-wake";
    const MAX_ATTEMPTS: u32 = 10;
}

/// `App::new("shop").workflows(workflows![checkout, ship])`.
pub trait AppWorkflows {
    /// Registers all workflows of the app, in one call. Adds the table `workflow-runs`, the queue
    /// `workflow-wake` and the schedule `workflow-timers`.
    fn workflows(self, workflows: Vec<Def>) -> Self;
}
impl AppWorkflows for App {
    fn workflows(self, workflows: Vec<Def>) -> Self {
        for (i, d) in workflows.iter().enumerate() {
            assert!(!workflows[..i].iter().any(|o| o.name == d.name), "two workflows are named `{}`", d.name);
        }
        let defs: Arc<Vec<Def>> = Arc::new(workflows);
        let (sweep, operate) = (defs.clone(), defs.clone());
        self.on_operation(OPERATION, move |ctx, input| operate::run(operate.clone(), ctx, input))
            .table::<Row>()
            .on_message(MessageHandlerDef::new::<Wake, _>("workflow-wake", move |ctx, m| {
                let defs = defs.clone();
                Box::pin(async move { engine::wake(&defs, &ctx, &m.workflow, &m.id).await })
            }))
            // a run stays in the region that started it, so every region looks after its own
            .schedule(ScheduleDef::new(SCHEDULE, "*/10 * * * *", RunPolicy::EveryRegion, move |ctx, tick| {
                let defs = sweep.clone();
                Box::pin(async move { engine::sweep(&defs, &ctx, tick.deadline).await })
            }))
    }
}

/// What an app with workflows needs besides `rondine::prelude`.
pub mod prelude {
    pub use crate::{workflow, workflows, AppWorkflows, StepCtx, Wf, WorkflowCtx};
    pub use rondine::prelude::*;
}

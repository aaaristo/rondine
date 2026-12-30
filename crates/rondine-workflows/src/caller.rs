//! For crates whose work a workflow can wait for, such as `rondine-jobs`.

use crate::model::*;
use rondine::{Ctx, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The place in a workflow run that waits for something outside. It is saved with that work, which answers when
/// it is done.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Caller(pub(crate) Parent);

impl Caller {
    pub fn workflow(&self) -> &str {
        &self.0.workflow
    }
    pub fn run(&self) -> &str {
        &self.0.id
    }
    /// Different for every place in every run.
    pub fn unique(&self) -> String {
        format!("{}/{}/{}/{}", self.0.workflow, self.0.id, self.0.round, self.0.key)
    }

    /// `false` when the run has ended or restarted, so nobody needs the answer any more.
    pub async fn waits(&self, ctx: &Ctx) -> Result<bool> {
        let doc = ctx.table::<Row>().get(&header(&self.0.workflow, &self.0.id)).await?;
        Ok(doc.as_deref().and_then(Row::run).is_some_and(|r| !r.state.is_finished() && r.round == self.0.round))
    }

    /// There is an answer that the workflow hasn't taken yet.
    pub async fn answered(&self, ctx: &Ctx) -> Result<bool> {
        let key = rondine::Key::from_parts(run_key(&self.0.workflow, &self.0.id), answer_part(&self.0));
        Ok(ctx.table::<Row>().get(&key).await?.is_some())
    }

    /// Gives the result to the workflow. Can be repeated, and does nothing if nobody waits.
    pub async fn answer(&self, ctx: &Ctx, out: Result<Value>) -> Result<()> {
        let out = match out {
            Ok(v) => Outcome::Ok(v),
            Err(e) => Outcome::Err((&e).into()),
        };
        crate::client::answer(ctx, &self.0, out).await
    }
}

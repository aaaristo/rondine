//! The example of the README: code decides what should happen, a person approves it, and the app does it.

use rondine::prelude::*;
use rondine_local::LocalRuntime;
use rondine_sandbox::prelude::*;
use rondine_workflows::prelude::*;
use serde_json::{json, Value};

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "issues", partition_key = id)]
struct Issue {
    id: u32,
    age_days: u32,
    open: bool,
}

#[derive(Serialize, Deserialize)]
struct Approved(bool);

#[workflow]
async fn close_old(wf: Wf, code: String) -> Result<usize> {
    let ids: Vec<u32> = wf.step("choose", move |s| choose(s, code.clone())).await?;
    wf.status(&ids)?; // what the person sees
    if !wf.event::<Approved>("approved").timeout(7.days()).await?.is_some_and(|a| a.0) {
        return Ok(0);
    }
    let n = ids.len();
    wf.step("close", move |s| close(s, ids.clone())).await?;
    Ok(n)
}

async fn choose(ctx: StepCtx, code: String) -> Result<Vec<u32>> {
    let issues = Tool::new("list_issues", "Gives all open issues, with id and age_days", json!({ "type": "object", "properties": {} }));
    let db = (*ctx).clone();
    let run = ctx.sandbox().tool(issues, move |_: Value| all(db.clone())).python(&code).await?;
    match run {
        Run::Done { value, .. } => serde_json::from_value(value).map_err(|e| Error::invalid(e.to_string())),
        Run::Failed { error, .. } => Err(Error::invalid(error)),
        _ => Err(Error::internal("unknown result")),
    }
}

async fn all(ctx: Ctx) -> Result<Vec<Issue>> {
    let mut found = Vec::new();
    for id in 1..=4 {
        found.extend(ctx.table::<Issue>().get(&Issue::key(&id)).await?.map(|d| d.into_inner()));
    }
    Ok(found)
}

async fn close(ctx: StepCtx, ids: Vec<u32>) -> Result<()> {
    for id in ids {
        ctx.table::<Issue>().update(&Issue::key(&id), |i| i.open = false).await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_person_approves_what_the_code_chose() {
    let app = App::new("tracker").sandbox().table::<Issue>().workflows(workflows![close_old]);
    let rt = LocalRuntime::in_memory(app).unwrap();
    let ctx = rt.ctx().clone();
    for (id, age_days) in [(1, 10), (2, 200), (3, 95), (4, 90)] {
        ctx.table::<Issue>().put(&Issue { id, age_days, open: true }).await.unwrap();
    }
    let open = async || all(ctx.clone()).await.unwrap().iter().filter(|i| i.open).map(|i| i.id).collect::<Vec<_>>();
    let code = "[i['id'] for i in list_issues() if i['age_days'] > 90]".to_owned();
    for (id, approved, left) in [("no", false, vec![1, 2, 3, 4]), ("yes", true, vec![1, 4])] {
        ctx.workflow(close_old).start(id, &code).await.unwrap();
        rt.drain().await.unwrap();
        assert_eq!(open().await, [1, 2, 3, 4], "nothing happens before the answer");
        ctx.workflow(close_old).send(id, "approved", &Approved(approved)).await.unwrap();
        rt.drain().await.unwrap();
        assert_eq!(open().await, left);
    }
}

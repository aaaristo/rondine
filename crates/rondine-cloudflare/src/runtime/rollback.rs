//! The Worker's part of [`crate::rollback`].

use super::platform::now;
use super::{d1, worker_err};
use crate::bindings::{Bindings, BINDINGS_VAR};
use crate::rollback::{Answer, Job, ObjectAnswer, ObjectStep, Step, registry_name, registry_of, JOB_OBJECT, KEY_BINDING, KEY_HEADER, REGISTRIES};
use crate::wire::Stmt;
use rondine::{Error, Result};
use worker::{Env, Method, ObjectNamespace, Request, RequestInit, Response, Stub};

/// The path partition objects take [`ObjectStep`]s on.
pub const OBJECT_URL: &str = "https://partition/rollback";

/// The key while a rollback runs.
pub fn key(env: &Env) -> Option<String> {
    env.secret(KEY_BINDING).ok().map(|s| s.to_string()).filter(|k| !k.is_empty())
}

fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |d, (x, y)| d | (x ^ y)) == 0
}

/// Whether the request has the key.
pub fn allowed(req: &Request, key: &str) -> bool {
    req.headers().get(KEY_HEADER).ok().flatten().is_some_and(|k| same(&k, key))
}

pub async fn serve(mut req: Request, env: &Env) -> worker::Result<Response> {
    let step: Step = serde_json::from_str(&req.text().await?)?;
    Response::from_json(&run(step, env).await.unwrap_or_else(|e| Answer::Error(e.message().to_owned())))
}

/// Enters a partition in its registry.
pub async fn register(env: &Env, id: &str) -> Result<()> {
    let bindings = Bindings::from_json(&env.var(BINDINGS_VAR).map_err(|_| Error::internal("no bindings"))?.to_string())?;
    let ns = env.durable_object(&bindings.docs).map_err(worker_err("Durable Object namespace"))?;
    let stub = ns.get_by_name(&registry_name(registry_of(id))).map_err(worker_err("Durable Object stub"))?;
    ask(&stub, &ObjectStep::Register { id: id.to_owned() }).await?.ok_or_else(restarted).map(|_| ())
}

/// One step on one object. `None`: it restarted instead of answering.
async fn ask(stub: &Stub, step: &ObjectStep) -> Result<Option<ObjectAnswer>> {
    let mut init = RequestInit::new();
    init.with_method(Method::Post).with_body(Some(serde_json::to_string(step)?.into()));
    let r = Request::new_with_init(OBJECT_URL, &init).map_err(worker_err("request"))?;
    let Ok(mut res) = stub.fetch_with_request(r).await else { return Ok(None) };
    match serde_json::from_str(&res.text().await.map_err(worker_err("partition object"))?)? {
        ObjectAnswer::Error(e) => Err(Error::unavailable(e)),
        a => Ok(Some(a)),
    }
}

fn restarted() -> Error {
    Error::unavailable("a partition object did not answer")
}

fn object(ns: &ObjectNamespace, id: &str) -> Result<Stub> {
    ns.id_from_string(id).and_then(|i| i.get_stub()).map_err(worker_err("Durable Object stub"))
}

async fn rewind(ns: &ObjectNamespace, jobs: &Stub, job: &Job, id: &str) -> Result<()> {
    let stub = object(ns, id)?;
    let current = match ask(&stub, &ObjectStep::Bookmark { job: job.clone() }).await?.ok_or_else(restarted)? {
        ObjectAnswer::Bookmark(Some(b)) => b,
        _ => return Ok(()), // done before
    };
    let step = if job.undo { ObjectStep::Kept { id: id.to_owned() } } else { ObjectStep::Keep { id: id.to_owned(), bookmark: current } };
    let ObjectAnswer::Bookmark(kept) = ask(jobs, &step).await?.ok_or_else(restarted)? else { return Err(restarted()) };
    let bookmark = if job.undo { kept } else { None };
    // `Settle` finds out whether it went back
    ask(&stub, &ObjectStep::Rewind { job: job.clone(), bookmark }).await.map(|_| ())
}

async fn run(step: Step, env: &Env) -> Result<Answer> {
    let json = env.var(BINDINGS_VAR).map_err(|_| Error::internal("no bindings"))?.to_string();
    let bindings = Bindings::from_json(&json)?;
    let ns = env.durable_object(&bindings.docs).map_err(worker_err("Durable Object namespace"))?;
    let job_id = ns.id_from_name(JOB_OBJECT).map_err(worker_err("Durable Object id"))?;
    let jobs = job_id.get_stub().map_err(worker_err("Durable Object stub"))?;
    let job_id = job_id.to_string();
    let named = |name: &str| ns.id_from_name(name).map(|i| i.to_string()).map_err(worker_err("Durable Object id"));
    // Cloudflare lists these too, but they aren't partitions
    let mut ours = vec![job_id];
    for n in 0..REGISTRIES {
        ours.push(named(&registry_name(n))?);
    }
    match step {
        Step::Known { registry, after } => {
            let stub = ns.get_by_name(&registry_name(registry)).map_err(worker_err("Durable Object stub"))?;
            match ask(&stub, &ObjectStep::Known { after }).await?.ok_or_else(restarted)? {
                ObjectAnswer::Known(ids) => Ok(Answer::Left(ids)),
                _ => Err(restarted()),
            }
        }
        Step::Begin { to } => {
            let ObjectAnswer::Job(last) = ask(&jobs, &ObjectStep::Last).await?.ok_or_else(restarted)? else { return Err(restarted()) };
            let job = Job::next(last, to, now().as_millis()).map_err(Error::invalid)?;
            ask(&jobs, &ObjectStep::Record(job.clone())).await?.ok_or_else(restarted)?;
            Ok(Answer::Job(job))
        }
        Step::Rewind { job, ids } => {
            let all = ids.iter().filter(|id| !ours.contains(id)).map(|id| rewind(&ns, &jobs, &job, id));
            futures::future::join_all(all).await.into_iter().collect::<Result<Vec<_>>>()?;
            Ok(Answer::Left(vec![]))
        }
        Step::ClearIndex => {
            let Some(binding) = &bindings.index else { return Ok(Answer::More(false)) };
            let db = env.d1(binding).map_err(worker_err("D1 binding"))?;
            let delete = Stmt { sql: "DELETE FROM rn_index WHERE rowid IN (SELECT rowid FROM rn_index LIMIT 5000)".into(), params: vec![] };
            d1::batch(&db, &[delete]).await?;
            let left = db.prepare("SELECT 1 AS n FROM rn_index LIMIT 1").first::<serde_json::Value>(None).await.map_err(worker_err("D1"))?;
            Ok(Answer::More(left.is_some()))
        }
        Step::Settle { job, ids } => {
            let one = |id: String| {
                let (ns, job) = (&ns, job.clone());
                async move {
                    match ask(&object(ns, &id)?, &ObjectStep::Settle { job }).await?.ok_or_else(restarted)? {
                        ObjectAnswer::More(true) => Ok(Some(id)),
                        _ => Ok(None),
                    }
                }
            };
            let all = ids.into_iter().filter(|id| !ours.contains(id)).map(one);
            let left = futures::future::join_all(all).await.into_iter().collect::<Result<Vec<_>>>()?;
            Ok(Answer::Left(left.into_iter().flatten().collect()))
        }
        Step::End { job } => {
            ask(&jobs, &ObjectStep::Record(Job { finished: true, ..job })).await?.ok_or_else(restarted)?;
            Ok(Answer::More(false))
        }
    }
}

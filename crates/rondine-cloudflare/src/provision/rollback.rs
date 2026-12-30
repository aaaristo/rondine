//! `rondine rollback`: drives the steps of [`crate::rollback`].

use super::spec::{Names, TargetSpec};
use super::function::{account_subdomain, public_url, script};
use super::secrets::random_hex;
use super::target::{identity, Clients};
use super::script::check_owner;
use crate::bindings::PARTITION_CLASS;
use crate::rollback::{Answer, Job, Step, KEY_BINDING, KEY_HEADER, REGISTRIES, ROUTE};
use rondine::{Error, Result, Timestamp};
use serde_json::json;
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

/// Objects per request; each one takes the Worker a few requests of its own.
const BATCH: usize = 25;
/// How long Cloudflare may take to run the paused version everywhere.
const PAUSE: Duration = Duration::from_secs(90);

struct Paused<'a> {
    c: &'a Clients,
    url: String,
    key: String,
}

impl Paused<'_> {
    /// One step, repeated while objects restart or still run the version from before the pause.
    async fn step(&self, step: &Step) -> Result<Answer> {
        let started = Instant::now();
        loop {
            let asked = self.c.api.ask_worker(&self.url, (KEY_HEADER, &self.key), step).await;
            let e = match asked {
                Ok((200, text)) => match serde_json::from_str(&text) {
                    Ok(Answer::Error(e)) if matches!(step, Step::Begin { .. }) && !e.contains("not paused yet") => return Err(Error::invalid(e)),
                    Ok(Answer::Error(e)) => Error::unavailable(e),
                    Ok(a) => return Ok(a),
                    // the app's own answer: the version before the pause
                    Err(_) => Error::unavailable("the app does not know `rollback`; deploy it with this version of Rondine first"),
                },
                Ok((404 | 405, _)) => Error::unavailable("the app does not know `rollback`; deploy it with this version of Rondine first"),
                Ok((status, _)) => Error::unavailable(format!("the app answered {status}")),
                Err(e) => e,
            };
            if started.elapsed() > PAUSE {
                return Err(e);
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    /// Waits until Cloudflare has the running version everywhere we can see: ten answers in a row that
    /// aren't the paused app's. After [`PAUSE`] it goes on anyway; the rest is a matter of moments.
    async fn wait_until_running(&self) {
        let (started, mut running) = (Instant::now(), 0);
        while running < 10 && started.elapsed() < PAUSE {
            // without the key, so only the paused app answers 503 here
            let paused = !matches!(self.c.api.ask_worker(&self.url, (KEY_HEADER, ""), &()).await, Ok((status, _)) if status != 503);
            running = if paused { 0 } else { running + 1 };
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    async fn run(&self, job: &Job, ids: &[String], log: &(dyn Fn(String) + Sync)) -> Result<()> {
        for batch in ids.chunks(BATCH) {
            self.step(&Step::Rewind { job: job.clone(), ids: batch.to_vec() }).await?;
        }
        log("partitions sent back".into());
        while let Answer::More(true) = self.step(&Step::ClearIndex).await? {}
        for batch in ids.chunks(BATCH) {
            let mut left = batch.to_vec();
            while !left.is_empty() {
                left = match self.step(&Step::Settle { job: job.clone(), ids: left }).await? {
                    Answer::Left(l) => l,
                    _ => return Err(Error::internal("unexpected answer to `settle`")),
                };
            }
        }
        log("indexes written again".into());
        self.step(&Step::End { job: job.clone() }).await.map(|_| ())
    }
}

/// Takes the tables back to `to`, or undoes the last time (`None`). The app is paused meanwhile, and
/// stays paused if this fails after the first table changed; running it again continues.
pub async fn rollback(c: &Clients, t: &TargetSpec, to: Option<Timestamp>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let account = identity(c, t).await?;
    let name = Names::new(t).script();
    let state = script(c, &account, &name).await?.ok_or_else(|| Error::invalid("nothing is deployed here"))?;
    if check_owner(t, &name, state.deployment.as_deref())?.code == "parked" {
        return Err(Error::invalid("the app is not running; run `rondine up` first"));
    }
    let base = public_url(t, &name, account_subdomain(c, &account).await?.as_deref())
        .ok_or_else(|| Error::invalid("the Worker has no address; turn on workers.dev for the account"))?;
    let namespaces = c.api.list(&format!("/accounts/{account}/workers/durable_objects/namespaces")).await?;
    let ns = namespaces.iter().find(|n| n["script"] == *name && n["class"] == PARTITION_CLASS).and_then(|n| n["id"].as_str());
    let ns = ns.ok_or_else(|| Error::invalid("the app has no tables"))?;

    let secrets = format!("/accounts/{account}/workers/scripts/{name}/secrets");
    let paused = Paused { c, url: format!("{}{ROUTE}", base.trim_end_matches('/')), key: random_hex(32) };
    // left by a rollback that stopped halfway: whatever happens now, only finishing it starts the app
    let was_paused = super::secrets::secrets(c, &account, &name).await?.contains(KEY_BINDING);
    c.api.put(&secrets, &json!({ "name": KEY_BINDING, "text": paused.key, "type": "secret_text" })).await?;
    let resume = || async { c.api.delete(&format!("{secrets}/{KEY_BINDING}")).await };
    let job = match paused.step(&Step::Begin { to: to.map(|t| t.as_millis()) }).await {
        Ok(Answer::Job(job)) => job,
        other => {
            let e = other.err().unwrap_or_else(|| Error::internal("unexpected answer to `begin`"));
            if was_paused {
                return Err(Error::new(e.kind(), format!("{}\nThe app stays paused.", e.message())));
            }
            resume().await?;
            return Err(e);
        }
    };
    log("the app is paused".into());
    let work = async {
        // after the pause: nothing new is made any more
        let objects = c.api.list_by_cursor(&format!("/accounts/{account}/workers/durable_objects/namespaces/{ns}/objects"), 1000).await?;
        let mut ids: BTreeSet<String> = objects.iter().filter_map(|o| o["id"].as_str().map(str::to_owned)).collect();
        for registry in 0..REGISTRIES {
            let mut after = String::new();
            while let Answer::Left(known) = paused.step(&Step::Known { registry, after: after.clone() }).await? {
                let Some(last) = known.last() else { break };
                after.clone_from(last);
                ids.extend(known);
            }
        }
        let ids: Vec<String> = ids.into_iter().collect();
        paused.run(&job, &ids, log).await
    };
    if let Err(e) = work.await {
        return Err(Error::unavailable(format!(
            "{}\nThe app stays paused, because its tables may be at different moments. Run the same command again to continue, \
             or use `--undo` to go back to how it was.",
            e.message()
        )));
    }
    resume().await?;
    paused.wait_until_running().await;
    log("the app runs again".into());
    Ok(())
}

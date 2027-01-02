//! Replaces the version of an app that runs, or puts it back.
//!
//! Knative sends requests to the new pods once they answer, and to the old ones before. What is left to do is the work in the
//! database: both versions look for what they have handlers for, so that nothing is lost while both run, and in the end the version
//! that stays has to say that it is the only one. Otherwise changes for a handler that only the other one had would wait for ever.

use super::objects::{revision_ref, service_ref, Names, Objects, SERVING, WEB, WORK};
use super::{ask, print, Clients, Log};
use crate::platform::own;
use crate::provision::api::{Api, Ref};
use crate::provision::Result;
use serde_json::{json, Value};
use std::cell::Cell;
use std::time::{Duration, Instant};

/// How long a version may say that it can't start. It may only wait for its database.
const PATIENCE: Duration = Duration::from_secs(20);
/// How long a new version may take to start. Images are pulled in this time.
const START: u64 = 600;

/// Why an object of Knative isn't ready.
pub(super) async fn not_ready(api: &Api, r: &Ref) -> Result<Option<String>> {
    let o = api.get(r).await?.unwrap_or_default();
    if o["status"]["observedGeneration"] != o["metadata"]["generation"] {
        return Ok(Some("Knative hasn't seen it yet".into()));
    }
    let ready = o["status"]["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == "Ready");
    Ok(match ready {
        Some(c) if c["status"] == "True" => None,
        Some(c) => Some(c["message"].as_str().or(c["reason"].as_str()).unwrap_or("not yet").to_owned()),
        None => Some("not yet".into()),
    })
}

/// What ran last, as a service that would run it again.
async fn before(c: &Clients, n: &Names, name: &str) -> Result<Option<Value>> {
    let Some(live) = c.api.get(&service_ref(n, name)).await? else { return Ok(None) };
    let Some(revision) = live["status"]["latestReadyRevisionName"].as_str() else { return Ok(None) };
    let Some(r) = c.api.get(&revision_ref(n, revision)).await? else { return Ok(None) };
    let ours = |v: &Value| -> Value { v.as_object().into_iter().flatten().filter(|(k, _)| k.starts_with("rondine/") || k.starts_with("autoscaling.knative.dev/")).map(|(k, v)| (k.clone(), v.clone())).collect::<serde_json::Map<_, _>>().into() };
    let m = &r["metadata"];
    let labels = live["metadata"]["labels"].clone();
    Ok(Some(json!({
        "apiVersion": SERVING, "kind": "Service",
        "metadata": { "name": name, "namespace": n.base, "labels": labels, "annotations": ours(&live["metadata"]["annotations"]) },
        "spec": { "template": { "metadata": { "labels": ours(&m["labels"]), "annotations": ours(&m["annotations"]) }, "spec": r["spec"] } },
    })))
}

/// Waits for the pods of the latest version of a service, and says early if they can't start.
async fn started(c: &Clients, n: &Names, name: &str) -> Result<()> {
    let r = service_ref(n, name);
    let failing: Cell<Option<Instant>> = Cell::new(None);
    let gave_up = Cell::new(false);
    let last = Cell::new(String::new());
    let done = c.api.wait(name, START, print, || async {
        let o = c.api.get(&r).await?.unwrap_or_default();
        let s = &o["status"];
        if s["observedGeneration"] != o["metadata"]["generation"] {
            return Ok(Some("Knative hasn't seen it yet".into()));
        }
        let all = || s["conditions"].as_array().into_iter().flatten();
        if all().any(|c| c["type"] == "Ready" && c["status"] == "True") && s["latestReadyRevisionName"] == s["latestCreatedRevisionName"] {
            return Ok(None);
        }
        // Knative only says it after many minutes when a program ends again and again
        let pods = newest_pods(c, n, &o).await?;
        let bad = all().find(|c| c["status"] == "False").map(reason).or_else(|| pods.iter().find_map(|p| ends(p)));
        let why = bad.clone().or_else(|| pods.iter().find_map(no_place)).or_else(|| all().find(|c| c["type"] == "Ready").map(reason)).unwrap_or_else(|| "not ready yet".into());
        if bad.is_none() {
            failing.set(None);
        } else if failing.get().unwrap_or_else(Instant::now).elapsed() > PATIENCE {
            gave_up.set(true);
            last.set(why);
            return Ok(None);
        } else if failing.get().is_none() {
            failing.set(Some(Instant::now()));
        }
        Ok(Some(why))
    })
    .await;
    let why = match done {
        Ok(()) if !gave_up.get() => return Ok(()),
        Ok(()) => last.take(),
        Err(e) => e,
    };
    let words = last_words(c, n, name).await;
    // Knative may have quoted them
    let words = if why.contains(words.trim()) { "" } else { &words };
    Err(format!("the new version of `{name}` doesn't start: {why}{words}"))
}

/// The pods of the latest version of a service.
async fn newest_pods(c: &Clients, n: &Names, service: &Value) -> Result<Vec<Value>> {
    let revision = service["status"]["latestCreatedRevisionName"].as_str().unwrap_or_default();
    c.api.list("v1", "Pod", Some(&n.base), &format!("serving.knative.dev/revision={revision}")).await
}

fn reason(condition: &Value) -> String {
    [&condition["message"], &condition["reason"]].iter().find_map(|v| v.as_str().filter(|t| !t.is_empty())).unwrap_or("not ready yet").to_owned()
}

/// Why a container of a pod can't run, if it isn't just starting.
fn ends(pod: &Value) -> Option<String> {
    pod["status"]["containerStatuses"].as_array().into_iter().flatten().find_map(|s| {
        let waits = &s["state"]["waiting"];
        let why = waits["reason"].as_str().unwrap_or_default();
        if matches!(why, "ErrImagePull" | "ImagePullBackOff" | "InvalidImageName" | "CreateContainerConfigError" | "CreateContainerError") {
            return Some(format!("{why}: {}", waits["message"].as_str().unwrap_or_default()));
        }
        let times = s["restartCount"].as_u64().unwrap_or(0);
        (times >= 2 && s["ready"] != true).then(|| format!("the program ended {times} times"))
    })
}

/// Why no node takes a pod. One may be on its way, so this alone is no failure.
fn no_place(pod: &Value) -> Option<String> {
    pod["status"]["conditions"].as_array().into_iter().flatten().find(|c| c["type"] == "PodScheduled" && c["status"] == "False").map(reason)
}

/// What a pod that doesn't start wrote.
async fn last_words(c: &Clients, n: &Names, name: &str) -> String {
    let Ok(Some(live)) = c.api.get(&service_ref(n, name)).await else { return String::new() };
    let Ok(pods) = newest_pods(c, n, &live).await else { return String::new() };
    for p in &pods {
        let pod = p["metadata"]["name"].as_str().unwrap_or_default();
        for more in ["&tailLines=5", "&tailLines=5&previous=true"] {
            if let Some(log) = c.api.log(&n.base, pod, "user-container", more).await.ok().filter(|l| !l.trim().is_empty()) {
                return format!("\n{}", log.trim_end());
            }
        }
    }
    String::new()
}

/// Ends the versions that no longer get requests, so that none of their pods can start again. Those that still work may end that.
async fn end_others(c: &Clients, n: &Names) -> Result<()> {
    for name in [WORK, WEB] {
        let Some(live) = c.api.get(&service_ref(n, name)).await? else { continue };
        for r in c.api.list(SERVING, "Revision", Some(&n.base), &format!("serving.knative.dev/service={name}")).await? {
            if r["metadata"]["name"] != live["status"]["latestReadyRevisionName"] {
                c.api.delete(&Ref::of(&r)).await?;
            }
        }
    }
    Ok(())
}

/// Lets the version that runs say that it is the only one.
async fn settle(c: &Clients, n: &Names, key: &str) -> Result<()> {
    c.api.wait("the new version to take over", 120, print, || async {
        Ok(match ask::ask(c, n, WORK, crate::sign::Purpose::Settle, crate::SETTLE, b"", key).await {
            Ok((204, _)) => None,
            Ok((status, body)) => Some(format!("`{WORK}` answered {status} {}", String::from_utf8_lossy(&body))),
            Err(e) => Some(e),
        })
    })
    .await
}

async fn run(c: &Clients, n: &Names, services: &[Value]) -> Result<()> {
    for s in services {
        c.api.apply(s).await?;
    }
    tokio::try_join!(started(c, n, WORK), started(c, n, WEB)).map(drop)
}

/// Brings up the new version. If it doesn't start, the one before goes on with all work, and the answer is why. An error means that
/// neither has taken over everything.
pub(super) async fn bring_up(c: &Clients, n: &Names, w: &Objects, log: Log<'_>) -> Result<Option<String>> {
    let key = &w.own[own::KEY];
    let old = tokio::try_join!(before(c, n, WORK), before(c, n, WEB))?;
    if let Err(why) = run(c, n, &w.services).await {
        let (Some(work), Some(web)) = old else { return Err(why) };
        log("the new version doesn't start; putting the one before back".into());
        let back = async {
            run(c, n, &[work, web]).await?;
            end_others(c, n).await?;
            settle(c, n, key).await
        };
        return match back.await {
            Ok(()) => Ok(Some(format!("{why}\nThe version before it runs again, and nothing is lost"))),
            Err(e) => Err(format!("{why}\nThe version before it couldn't be put back completely: {e}\nRun `rondine up` again with a version that works")),
        };
    }
    log("services web and work".into());
    end_others(c, n).await?;
    settle(c, n, key).await?;
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pods_that_wont_run() {
        let pod = |status: Value| ends(&json!({ "status": { "containerStatuses": [{ "ready": true, "state": { "running": {} } }, status] } }));
        assert_eq!(pod(json!({ "ready": false, "restartCount": 0, "state": { "waiting": { "reason": "ContainerCreating" } } })), None);
        assert_eq!(pod(json!({ "ready": false, "restartCount": 1, "state": { "running": {} } })), None, "one may still wait for its database");
        assert_eq!(pod(json!({ "ready": false, "restartCount": 2, "state": { "running": {} } })).unwrap(), "the program ended 2 times");
        assert_eq!(pod(json!({ "ready": true, "restartCount": 2, "state": { "running": {} } })), None);
        assert_eq!(pod(json!({ "ready": false, "state": { "waiting": { "reason": "ErrImagePull", "message": "denied" } } })).unwrap(), "ErrImagePull: denied");
        let full = json!({ "status": { "conditions": [{ "type": "PodScheduled", "status": "False", "message": "0/3 nodes are available", "reason": "Unschedulable" }] } });
        assert_eq!((no_place(&full).unwrap(), ends(&full)), ("0/3 nodes are available".into(), None));
    }
}

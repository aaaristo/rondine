//! The queues and the Worker's consumers on them.

use super::script::{consumers, queue_names, ConsumerSpec};
use super::spec::{ManifestSpec, TargetSpec};
use super::target::{step, Change, Clients, Step};
use rondine::{Error, Result};
use serde_json::Value;
use std::collections::BTreeMap;

/// Queue name → queue object (with `queue_id` and `consumers`).
pub(super) async fn queues(c: &Clients, account: &str) -> Result<BTreeMap<String, Value>> {
    Ok(c.api
        .list(&format!("/accounts/{account}/queues"))
        .await?
        .into_iter()
        .filter_map(|q| Some((q["queue_name"].as_str()?.to_owned(), q)))
        .collect())
}

pub(super) fn queue_id(q: &Value) -> Result<&str> {
    q["queue_id"].as_str().ok_or_else(|| Error::internal("queue without queue_id"))
}

/// The consumers of `script` on a queue.
fn script_consumers<'a>(q: &'a Value, script: &str) -> Vec<&'a Value> {
    q["consumers"]
        .as_array()
        .map(|cs| cs.iter().filter(|c| c["script"] == script || c["service"] == script || c["script_name"] == script).collect())
        .unwrap_or_default()
}

fn consumer_matches(have: &Value, want: &ConsumerSpec) -> bool {
    have["settings"]["max_retries"].as_u64() == Some(u64::from(want.max_retries))
        && have["settings"]["batch_size"].as_u64() == Some(u64::from(super::script::CONSUMER_BATCH_SIZE))
        && have["dead_letter_queue"].as_str().filter(|s| !s.is_empty()) == want.dead_letter_queue.as_deref()
}

pub(super) async fn delete_consumers(c: &Clients, account: &str, script: &str, queues_: &BTreeMap<String, Value>, names: &[String], log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for name in names {
        let Some(q) = queues_.get(name) else { continue };
        let qid = queue_id(q)?;
        for cons in script_consumers(q, script) {
            if let Some(cid) = cons["consumer_id"].as_str() {
                c.api.delete(&format!("/accounts/{account}/queues/{qid}/consumers/{cid}")).await?;
                log(format!("consumer of {name}"));
            }
        }
    }
    Ok(())
}

/// The consumers' part of `plan`.
pub(super) fn plan_consumers(t: &TargetSpec, m: &ManifestSpec, script_name: &str, have_queues: &BTreeMap<String, Value>, steps: &mut Vec<Step>) {
    let wanted = consumers(t, m);
    for cs in &wanted {
        let change = match have_queues.get(&cs.queue).map(|q| script_consumers(q, script_name)) {
            Some(have) if have.iter().any(|h| consumer_matches(h, cs)) => Change::Keep,
            Some(have) if !have.is_empty() => Change::Update("consumer settings".into()),
            _ => Change::Create,
        };
        steps.push(step("consumer", &cs.queue, script_name, change));
    }
    for q in queue_names(t, m) {
        if !wanted.iter().any(|w| w.queue == q) && have_queues.get(&q).is_some_and(|v| !script_consumers(v, script_name).is_empty()) {
            steps.push(step("consumer", "no longer consumed", &q, Change::Delete));
        }
    }
}

/// The consumers' part of `apply`.
pub(super) async fn ensure_consumers(c: &Clients, t: &TargetSpec, account: &str, script_name: &str, m: &ManifestSpec, have_queues: &BTreeMap<String, Value>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let wanted = consumers(t, m);
    for cs in &wanted {
        let q = have_queues.get(&cs.queue).ok_or_else(|| Error::unavailable(format!("queue {} is not visible yet; run again", cs.queue)))?;
        let qid = queue_id(q)?;
        let have = script_consumers(q, script_name);
        if have.iter().any(|h| consumer_matches(h, cs)) {
            continue;
        }
        match have.first().and_then(|h| h["consumer_id"].as_str()) {
            Some(cid) => {
                c.api.put(&format!("/accounts/{account}/queues/{qid}/consumers/{cid}"), &cs.api_body(script_name)).await?;
            }
            None => {
                c.api.post(&format!("/accounts/{account}/queues/{qid}/consumers"), &cs.api_body(script_name)).await?;
            }
        }
        log(format!("consumer of {}", cs.queue));
    }
    let unconsumed: Vec<String> = queue_names(t, m).into_iter().filter(|q| !wanted.iter().any(|w| &w.queue == q)).collect();
    delete_consumers(c, account, script_name, have_queues, &unconsumed, log).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::script::sample_manifest;
    use super::super::spec::sample_target;
    use super::*;
    use serde_json::json;

    #[test]
    fn consumers_compare() {
        let t = sample_target();
        let want = &consumers(&t, &sample_manifest())[0];
        let have = json!({
            "consumer_id": "c1",
            "script": "orders-prod-edge",
            "settings": { "batch_size": 10, "max_retries": 4, "max_wait_time_ms": 1000 },
            "dead_letter_queue": "orders-prod-edge-render-invoice-dlq"
        });
        assert!(consumer_matches(&have, want));
        let mut other = have.clone();
        other["settings"]["max_retries"] = json!(2);
        assert!(!consumer_matches(&other, want));
        let q = json!({ "queue_id": "q1", "consumers": [have, { "script": "someone-else" }] });
        assert_eq!(script_consumers(&q, "orders-prod-edge").len(), 1);
    }
}

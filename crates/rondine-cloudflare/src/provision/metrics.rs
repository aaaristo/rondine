//! Cloudflare's own analytics of the Worker, and the state of its queues, for `rondine metrics`.

use super::spec::{ManifestSpec, Names, TargetSpec};
use super::queues::{queue_id, queues};
use super::target::{identity, Clients};
use rondine::metrics::{Metrics, QueueMetrics, Window};
use rondine::{Error, Result, Timestamp};
use serde_json::{json, Value};

const QUERY: &str = "query Runs($account: string!, $script: string!, $since: Time!, $until: Time!) { \
    viewer { accounts(filter: { accountTag: $account }) { \
    workersInvocationsAdaptive(limit: 1, filter: { scriptName: $script, datetime_geq: $since, datetime_leq: $until }) { \
    sum { requests errors } } } } }";

/// Runs and errors.
fn counts(answer: &Value) -> Result<(u64, u64)> {
    if let Some(e) = answer["errors"].as_array().and_then(|e| e.first()) {
        return Err(Error::unavailable(e["message"].as_str().unwrap_or("the query failed").to_owned()));
    }
    let rows = &answer["data"]["viewer"]["accounts"][0]["workersInvocationsAdaptive"];
    let rows = rows.as_array().ok_or_else(|| Error::unavailable("the answer has no invocations"))?;
    let sum = |f: &str| rows.iter().filter_map(|r| r["sum"][f].as_u64()).sum();
    Ok((sum("requests"), sum("errors")))
}

/// Messages in a queue, and the seconds the oldest one has waited.
fn backlog(m: &Value, now: Timestamp) -> (Option<u64>, Option<u64>) {
    let count = m["backlog_count"].as_f64().map(|n| n as u64);
    let since = m["oldest_message_timestamp_ms"].as_i64().filter(|ms| *ms > 0 && count != Some(0));
    (count, since.map(|ms| (now.as_millis() - ms).max(0) as u64 / 1000))
}

pub async fn metrics(c: &Clients, t: &TargetSpec, m: &ManifestSpec, w: Window) -> Result<Metrics> {
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let mut out = Metrics { failed_means: "crashed or used too many resources", ..Default::default() };
    let variables = json!({ "account": account, "script": n.script(), "since": w.since.to_string(), "until": w.until.to_string() });
    match c.api.graphql(QUERY, &variables).await.and_then(|a| counts(&a)) {
        Ok((runs, failed)) => (out.runs, out.failed) = (Some(runs), Some(failed)),
        Err(e) => out.notes.push(format!("analytics (the API token needs `Account Analytics: Read`): {}", e.message())),
    }
    if m.queues.is_empty() {
        return Ok(out);
    }
    let have = out.take("queues", queues(c, &account).await);
    for q in &m.queues {
        let read = async |name: String| -> Result<(Option<u64>, Option<u64>)> {
            let Some(found) = have.get(&name) else { return Ok((None, None)) };
            let v = c.api.get(&format!("/accounts/{account}/queues/{}/metrics", queue_id(found)?)).await?;
            Ok(v.map_or((None, None), |v| backlog(&v, w.until)))
        };
        let (live, dead) = (read(n.queue(&q.name)).await, read(n.dead_letter_queue(&q.name)).await);
        let what = format!("queue {}", q.name);
        let ((waiting, oldest_secs), (dead, _)) = (out.take(&what, live), out.take(&what, dead));
        out.queues.push(QueueMetrics { name: q.name.clone(), waiting, oldest_secs, dead });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn answers() {
        let ok = json!({ "data": { "viewer": { "accounts": [{ "workersInvocationsAdaptive": [{ "sum": { "requests": 5, "errors": 1 } }] }] } }, "errors": null });
        assert_eq!(counts(&ok).unwrap(), (5, 1));
        let none = json!({ "data": { "viewer": { "accounts": [{ "workersInvocationsAdaptive": [] }] } } });
        assert_eq!(counts(&none).unwrap(), (0, 0));
        assert!(counts(&json!({ "data": null, "errors": [{ "message": "not authorized" }] })).unwrap_err().message().contains("not authorized"));
        let now = Timestamp::from_millis(90_000);
        assert_eq!(backlog(&json!({ "backlog_count": 2, "oldest_message_timestamp_ms": 30_000 }), now), (Some(2), Some(60)));
        assert_eq!(backlog(&json!({ "backlog_count": 0, "oldest_message_timestamp_ms": 0 }), now), (Some(0), None));
    }
}

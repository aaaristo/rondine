//! Reading the Worker's log lines back from Workers Logs, for `rondine logs`.

use super::jobs::application_id;
use super::spec::{Names, TargetSpec};
use super::target::{identity, Clients};
use rondine::log::{Query, Stored, MAX_STORED};
use rondine::{Result, Timestamp};
use serde_json::{json, Value};

/// The most events one request may ask for.
const PAGE: usize = 2000;

/// `services`: the script, and the container application of its jobs.
fn body(services: &[String], q: &Query, now: Timestamp, after: Option<&str>) -> Value {
    let filters: Vec<Value> =
        services.iter().map(|s| json!({ "key": "$metadata.service", "operation": "eq", "type": "string", "value": s })).collect();
    let mut b = json!({
        "queryId": "rondine-logs",
        "view": "events",
        "limit": PAGE,
        "timeframe": { "from": q.since.as_millis(), "to": now.as_millis() },
        "parameters": {
            "datasets": [],
            "filterCombination": "or",
            "filters": filters,
        },
    });
    if let Some(id) = &q.trace {
        b["parameters"]["needle"] = json!({ "value": id });
    }
    if let Some(id) = after {
        b["offset"] = id.into();
    }
    b
}

fn stored(e: &Value) -> Stored {
    // a line that isn't JSON may only be in the metadata
    let raw = match &e["source"] {
        Value::Null => e["$metadata"]["message"].clone(),
        Value::Object(line) => {
            let mut line = line.clone();
            line.remove("$cf"); // where the container is; Cloudflare adds it to every line
            Value::Object(line)
        }
        v => v.clone(),
    };
    Stored::new(Timestamp::from_millis(e["timestamp"].as_i64().unwrap_or_default()), e["$metadata"]["id"].as_str().unwrap_or_default(), raw)
}

/// The lines since `q.since`, oldest first, at most [`MAX_STORED`].
pub async fn logs(c: &Clients, t: &TargetSpec, q: &Query, now: Timestamp) -> Result<Vec<Stored>> {
    let account = identity(c, t).await?;
    let (n, path) = (Names::new(t), format!("/accounts/{account}/workers/observability/telemetry/query"));
    let mut services = vec![n.script()];
    match application_id(c, &account, &n).await {
        Ok(id) => services.extend(id),
        Err(e) if e.kind() == rondine::ErrorKind::Unavailable => return Err(e),
        Err(_) => {} // the sign-in lacks the permission for containers, as it may without jobs
    }
    let (mut out, mut after) = (Vec::<Stored>::new(), None);
    while out.len() < MAX_STORED {
        let page = c.api.post(&path, &body(&services, q, now, after.as_deref())).await?;
        let events = page["events"]["events"].as_array().cloned().unwrap_or_default();
        out.extend(events.iter().map(stored));
        let last = events.last().and_then(|e| e["$metadata"]["id"].as_str()).map(str::to_owned);
        if events.len() < PAGE || last.is_none() || last == after {
            break;
        }
        after = last;
    }
    out.truncate(MAX_STORED);
    out.sort_by_key(|s| s.time);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::log::Level;

    #[test]
    fn events() {
        let q = Query { since: Timestamp::from_millis(5), trace: Some("abc".into()) };
        let b = body(&["orders".into(), "id".into()], &q, Timestamp::from_millis(9), Some("e1"));
        assert_eq!((&b["timeframe"]["from"], &b["offset"], &b["parameters"]["needle"]["value"]), (&5.into(), &"e1".into(), &"abc".into()));
        assert_eq!((&b["parameters"]["filterCombination"], &b["parameters"]["filters"][1]["value"]), (&"or".into(), &"id".into()));
        // from a container, as Cloudflare answered on 2026-12-30
        let s = stored(&json!({ "timestamp": 7, "source": { "message": "m", "$cf": { "colo": "FRA" } }, "$metadata": { "id": "x" } }));
        assert!(s.message == "m" && !s.fields.contains_key("$cf"));
        let line = r#"{"level":"warn","message":"slow","ms":3}"#;
        // the documentation leaves open whether a JSON line arrives as an object, as text, or as a message
        for source in [serde_json::from_str(line).unwrap(), json!(line), json!({ "message": line })] {
            let s = stored(&json!({ "timestamp": 7, "source": source, "$metadata": { "id": "x" } }));
            assert_eq!((s.time.as_millis(), s.message.as_str(), s.level, &s.fields["ms"]), (7, "slow", Some(Level::Warn), &3.into()));
        }
    }
}

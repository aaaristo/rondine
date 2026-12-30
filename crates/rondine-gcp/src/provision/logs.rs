//! Reading the service's log lines back from Cloud Logging, for `rondine logs`.

use super::spec::TargetSpec;
use super::target::{identity, Clients};
use rondine::log::{Query, Stored, MAX_STORED};
use rondine::{Result, Timestamp};
use serde_json::{json, Value};

fn filter(service: &str, jobs: &str, region: &str, q: &Query) -> String {
    let mut f = format!(
        "((resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"{service}\") \
         OR (resource.type=\"cloud_run_job\" AND resource.labels.job_name=(\"{jobs}small\" OR \"{jobs}medium\" OR \"{jobs}large\"))) \
         AND resource.labels.location=\"{region}\" \
         AND timestamp>=\"{}\" AND NOT log_id(\"run.googleapis.com/requests\") AND NOT log_id(\"cloudaudit.googleapis.com/activity\") \
         AND NOT log_id(\"cloudaudit.googleapis.com/system_event\")",
        q.since
    );
    if let Some(id) = &q.trace {
        f.push_str(&format!(" AND jsonPayload.trace=\"{id}\""));
    }
    f
}

fn stored(e: &Value) -> Stored {
    let time = e["timestamp"].as_str().and_then(Timestamp::parse_rfc3339).unwrap_or(Timestamp::UNIX_EPOCH);
    let raw = if e["jsonPayload"].is_object() { e["jsonPayload"].clone() } else { e["textPayload"].clone() };
    Stored::new(time, e["insertId"].as_str().unwrap_or_default(), raw)
}

/// The lines since `q.since`, at most the newest [`MAX_STORED`].
pub async fn logs(c: &Clients, t: &TargetSpec, q: &Query) -> Result<Vec<Stored>> {
    let x = identity(c, t).await?;
    let mut body = json!({
        "resourceNames": [format!("projects/{}", x.project)],
        "filter": filter(&x.n.service(), &x.n.jobs(), &t.region, q),
        // recent lines are found quickly only in this order
        "orderBy": "timestamp desc",
        "pageSize": 1000,
    });
    let mut out = Vec::new();
    loop {
        let page = c.rest.post(&format!("{}/v2/entries:list", c.apis.logging), &body).await.map_err(|e| e.into_error("read logs"))?;
        out.extend(page["entries"].as_array().into_iter().flatten().map(stored));
        match page["nextPageToken"].as_str().filter(|n| !n.is_empty()) {
            Some(next) if out.len() < MAX_STORED => body["pageToken"] = next.into(),
            _ => break,
        }
    }
    out.truncate(MAX_STORED);
    out.reverse();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries() {
        let q = Query { since: Timestamp::from_millis(0), trace: Some("abc".into()) };
        let f = filter("orders-prod", "orders-prod-", "europe-west6", &q);
        assert!(f.contains("timestamp>=\"1970-01-01T00:00:00.000Z\"") && f.ends_with("jsonPayload.trace=\"abc\""), "{f}");
        let s = stored(&json!({ "insertId": "a", "timestamp": "1970-01-01T00:00:01.5Z", "jsonPayload": { "message": "paid", "level": "info" } }));
        assert_eq!((s.time.as_millis(), s.message.as_str(), s.level), (1500, "paid", Some(rondine::log::Level::Info)));
        assert_eq!(stored(&json!({ "textPayload": "panicked" })).message, "panicked");
    }
}

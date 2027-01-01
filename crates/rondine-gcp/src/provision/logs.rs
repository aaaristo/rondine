//! Reading the service's log lines back from Cloud Logging, for `rondine logs`, and how long they are kept.

use super::spec::TargetSpec;
use super::target::{identity, step, Change, Clients, Step, Target};
use super::{api_err, list_all};
use rondine::log::{Query, Stored, MAX_STORED};
use rondine::{Result, Timestamp};
use serde_json::{json, Value};

/// How long the project keeps its logs unless the target says something else.
const DAYS: u64 = 7;
/// What Google Cloud sets in a new project.
const GOOGLES: u64 = 30;

/// The period to set, if the project has another one. Without a wish of the target's, only Google's own default is
/// changed: any other period was somebody's decision, maybe another app's in the same project.
fn wanted(target: Option<u32>, have: u64) -> Option<u64> {
    match target {
        Some(days) => Some(days.into()).filter(|d| *d != have),
        None => (have == GOOGLES).then_some(DAYS),
    }
}

/// The project's log bucket, and the days to set there. The period is one for all logs of the project.
async fn change(c: &Clients, x: &Target<'_>) -> Result<Option<(String, u64, u64)>> {
    let url = format!("{}/v2/projects/{}/locations/-/buckets", c.apis.logging, x.project);
    let buckets = match list_all(&c.rest, &url, "buckets").await {
        // the API is switched on by the first `up`
        Err(e) if e.is_api_disabled() => return Ok(None),
        // whoever deploys may not have this right, and didn't ask for it
        Err(e) if e.status == 403 && x.t.log_days.is_none() => return Ok(None),
        r => r.map_err(api_err("list log buckets"))?,
    };
    let Some(b) = buckets.iter().find(|b| b["name"].as_str().is_some_and(|n| n.ends_with("/_Default"))) else { return Ok(None) };
    let have = b["retentionDays"].as_u64().unwrap_or(GOOGLES);
    Ok(wanted(x.t.log_days, have).map(|days| (b["name"].as_str().unwrap_or_default().to_owned(), have, days)))
}

pub(super) async fn plan_retention(c: &Clients, x: &Target<'_>, steps: &mut Vec<Step>) -> Result<()> {
    if let Some((name, have, days)) = change(c, x).await? {
        steps.push(step("logs", "the whole project", &name, Change::Update(format!("keep for {days} days instead of {have}"))));
    }
    Ok(())
}

pub(super) async fn apply_retention(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let Some((name, _, days)) = change(c, x).await? else { return Ok(()) };
    let url = format!("{}/v2/{name}?updateMask=retentionDays", c.apis.logging);
    match c.rest.json(reqwest::Method::PATCH, &url, Some(&json!({ "retentionDays": days }))).await {
        Ok(_) => log(format!("logs of project {}, kept for {days} days", x.project)),
        Err(e) if e.status == 403 && x.t.log_days.is_none() => log("logs are kept as long as before: no permission to change it".into()),
        Err(e) => return Err(api_err("set how long logs are kept")(e)),
    }
    Ok(())
}

fn filter(service: &str, jobs: &str, region: &str, q: &Query) -> String {
    let mut f = format!(
        "((resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"{service}\") \
         OR (resource.type=\"cloud_run_job\" AND resource.labels.job_name=~\"^{jobs}(small|medium|large|[sml][0-9a-f]{{5}})$\")) \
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
    fn a_period_that_somebody_chose_stays() {
        assert_eq!((wanted(None, 30), wanted(None, 7), wanted(None, 365)), (Some(7), None, None));
        assert_eq!((wanted(Some(30), 30), wanted(Some(30), 7), wanted(Some(90), 365)), (None, Some(30), Some(90)));
    }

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

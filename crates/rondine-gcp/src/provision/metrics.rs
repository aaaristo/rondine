//! Cloud Monitoring's own metrics of the service and its subscriptions, for `rondine metrics`.

use super::spec::{ManifestSpec, TargetSpec};
use super::target::{identity, Clients};
use crate::rest::enc;
use rondine::metrics::{Metrics, QueueMetrics, Window};
use rondine::{Result, Timestamp};
use serde_json::Value;
use std::collections::HashMap;

/// The number in a point.
fn number(v: &Value) -> Option<f64> {
    let v = &v["value"];
    v["doubleValue"].as_f64().or_else(|| v["int64Value"].as_str().and_then(|s| s.parse().ok()))
}

fn quoted(s: &str) -> String {
    Value::from(s).to_string()
}

struct Source<'a> {
    c: &'a Clients,
    project: &'a str,
}

impl Source<'_> {
    async fn series(&self, filter: &str, w: Window, more: &[(&str, String)]) -> Result<Vec<Value>> {
        let mut query = format!("filter={}&interval.startTime={}&interval.endTime={}", enc(filter), enc(&w.since.to_string()), enc(&w.until.to_string()));
        for (k, v) in more {
            query.push_str(&format!("&{k}={}", enc(v)));
        }
        let (mut out, mut token) = (Vec::new(), String::new());
        loop {
            let url = format!("{}/v3/projects/{}/timeSeries?{query}{token}", self.c.apis.monitoring, self.project);
            let page = self.c.rest.get(&url).await.map_err(|e| e.into_error("read metrics"))?;
            out.extend(page["timeSeries"].as_array().into_iter().flatten().cloned());
            match page["nextPageToken"].as_str().filter(|t| !t.is_empty()) {
                Some(t) => token = format!("&pageToken={}", enc(t)),
                None => return Ok(out),
            }
        }
    }

    /// One value for the whole window, per value of `group`.
    async fn whole(&self, filter: &str, w: Window, reducer: &str, group: Option<&str>) -> Result<Vec<Value>> {
        let seconds = ((w.until.as_millis() - w.since.as_millis()) / 1000).max(60);
        let mut more = vec![
            ("aggregation.alignmentPeriod", format!("{seconds}s")),
            ("aggregation.perSeriesAligner", "ALIGN_DELTA".to_owned()),
            ("aggregation.crossSeriesReducer", reducer.to_owned()),
        ];
        if let Some(g) = group {
            more.push(("aggregation.groupByFields", g.to_owned()));
        }
        self.series(filter, w, &more).await
    }

    /// The newest value of each subscription.
    async fn newest(&self, metric: &str, subscriptions: &[String], now: Timestamp) -> Result<HashMap<String, u64>> {
        let names: Vec<String> = subscriptions.iter().map(|s| quoted(s)).collect();
        let filter = format!("metric.type = \"pubsub.googleapis.com/subscription/{metric}\" AND resource.labels.subscription_id = one_of({})", names.join(", "));
        let w = Window { since: Timestamp::from_millis(now.as_millis() - 600_000), until: now };
        Ok(newest_of(&self.series(&filter, w, &[]).await?))
    }
}

fn newest_of(series: &[Value]) -> HashMap<String, u64> {
    let one = |s: &Value| Some((s["resource"]["labels"]["subscription_id"].as_str()?.to_owned(), number(&s["points"][0])? as u64));
    series.iter().filter_map(one).collect()
}

fn sum(series: &[Value]) -> f64 {
    series.iter().flat_map(|s| s["points"].as_array().into_iter().flatten()).filter_map(number).sum()
}

fn highest(series: &[Value]) -> Option<f64> {
    series.iter().flat_map(|s| s["points"].as_array().into_iter().flatten()).filter_map(number).reduce(f64::max)
}

pub async fn metrics(c: &Clients, t: &TargetSpec, m: &ManifestSpec, w: Window) -> Result<Metrics> {
    let x = identity(c, t).await?;
    let from = Source { c, project: &x.project };
    let of = |metric: &str| {
        format!(
            "metric.type = \"run.googleapis.com/{metric}\" AND resource.type = \"cloud_run_revision\" AND resource.labels.service_name = {} AND resource.labels.location = {}",
            quoted(&x.n.service()),
            quoted(&t.region)
        )
    };
    let (requests, latencies) = (of("request_count"), of("request_latencies"));
    let mut out = Metrics { failed_means: "answered with a 5xx status, including deliveries that will be repeated", ..Default::default() };
    let (counts, median, p95) = futures::join!(
        from.whole(&requests, w, "REDUCE_SUM", Some("metric.labels.response_code_class")),
        from.whole(&latencies, w, "REDUCE_PERCENTILE_50", None),
        from.whole(&latencies, w, "REDUCE_PERCENTILE_95", None),
    );
    match counts {
        Ok(all) => {
            let failed: Vec<Value> = all.iter().filter(|s| s["metric"]["labels"]["response_code_class"] == "5xx").cloned().collect();
            (out.runs, out.failed) = (Some(sum(&all) as u64), Some(sum(&failed) as u64));
        }
        Err(e) => out.notes.push(format!("Cloud Monitoring: {}", e.message())),
    }
    out.median_ms = highest(&out.take("response time", median));
    out.p95_ms = highest(&out.take("response time", p95));

    if !m.queues.is_empty() {
        let now = w.until;
        let live: Vec<String> = m.queues.iter().map(|q| x.n.subscription(&q.name)).collect();
        let dead: Vec<String> = m.queues.iter().map(|q| x.n.dead_letter_subscription(&q.name)).collect();
        let both = [live.clone(), dead.clone()].concat();
        let (waiting, oldest) = futures::join!(from.newest("num_undelivered_messages", &both, now), from.newest("oldest_unacked_message_age", &live, now));
        let (waiting, oldest) = (out.take("queues", waiting), out.take("queues", oldest));
        for (i, q) in m.queues.iter().enumerate() {
            let has = waiting.get(&live[i]).copied();
            out.queues.push(QueueMetrics {
                name: q.name.clone(),
                waiting: has,
                oldest_secs: oldest.get(&live[i]).copied().filter(|_| has != Some(0)),
                dead: waiting.get(&dead[i]).copied(),
            });
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn values() {
        let series = [
            json!({ "metric": { "labels": { "response_code_class": "2xx" } }, "points": [{ "value": { "int64Value": "7" } }] }),
            json!({ "points": [{ "value": { "doubleValue": 2.5 } }, { "value": { "doubleValue": 1.0 } }] }),
        ];
        assert_eq!((sum(&series), highest(&series), highest(&[])), (10.5, Some(7.0), None));
        let q = json!({ "resource": { "labels": { "subscription_id": "s" } }, "points": [{ "value": { "int64Value": "3" } }, { "value": { "int64Value": "9" } }] });
        assert_eq!(newest_of(&[q, json!({})]), HashMap::from([("s".to_owned(), 3)]));
    }
}

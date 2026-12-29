//! Azure's own numbers about the function app, and the state of its queues, for `rondine metrics`:
//! from Application Insights, or from Azure Monitor's few platform metrics where logs are turned off.

use super::logs::ask;
use super::spec::{Logs, ManifestSpec, Names, TargetSpec};
use super::target::{identity, Clients, Ids, API_STORAGE};
use rondine::metrics::{Metrics, QueueMetrics, Window};
use rondine::{Error, Result};
use serde_json::{json, Value};

const API_METRICS: &str = "2023-10-01";

/// The Functions host writes one request for every run of a function. To it, a 5xx answer is a success.
fn query(w: Window, only: Option<&str>) -> String {
    let app = only.map(|a| format!(" | where AppRoleName =~ {}", json!(a))).unwrap_or_default();
    format!(
        "AppRequests | where TimeGenerated between (datetime({}) .. datetime({})){app} | summarize Runs=sum(ItemCount), \
         Failed=sumif(ItemCount, Success == false or toint(ResultCode) >= 500), Median=percentile(DurationMs, 50), P95=percentile(DurationMs, 95), Max=max(DurationMs)",
        w.since, w.until
    )
}

fn from_insights(out: &mut Metrics, answer: &Value) -> Result<()> {
    let table = &answer["tables"][0];
    let value = |name: &str| {
        let at = table["columns"].as_array().and_then(|c| c.iter().position(|c| c["name"] == name))?;
        table["rows"][0][at].as_f64()
    };
    if !table["columns"].is_array() {
        return Err(Error::unavailable("the answer has no table"));
    }
    out.failed_means = "ended with an error or a 5xx status";
    (out.runs, out.failed) = (Some(value("Runs").unwrap_or(0.0) as u64), Some(value("Failed").unwrap_or(0.0) as u64));
    (out.median_ms, out.p95_ms, out.max_ms) = (value("Median"), value("P95"), value("Max"));
    Ok(())
}

const RUNS: [&str; 2] = ["OnDemandFunctionExecutionCount", "AlwaysReadyFunctionExecutionCount"];

fn from_monitor(out: &mut Metrics, answer: &Value) {
    let total = |name: &str| -> Option<f64> {
        let metric = answer["value"].as_array()?.iter().find(|m| m["name"]["value"] == name)?;
        let points = metric["timeseries"].as_array()?.iter().flat_map(|s| s["data"].as_array().into_iter().flatten());
        Some(points.filter_map(|p| p["total"].as_f64()).sum())
    };
    out.failed_means = "answered with a 5xx status";
    out.runs = RUNS.iter().filter_map(|n| total(n)).reduce(|a, b| a + b).map(|n| n as u64);
    out.failed = total("Http5xx").map(|n| n as u64);
}

pub async fn metrics(c: &Clients, t: &TargetSpec, m: &ManifestSpec, w: Window) -> Result<Metrics> {
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let ids = Ids::new(&account, &n);
    let mut out = Metrics::default();
    if t.logs == Logs::Off {
        let path = format!(
            "{}/providers/Microsoft.Insights/metrics?metricnames={},Http5xx&aggregation=total&interval=FULL&timespan={}/{}",
            ids.site(&n),
            RUNS.join(","),
            w.since,
            w.until
        );
        match c.arm.get(&path, API_METRICS).await {
            Ok(v) => from_monitor(&mut out, &v.unwrap_or_default()),
            Err(e) => out.notes.push(format!("Azure Monitor: {}", e.message())),
        }
        out.notes.push("durations need Application Insights, which `.no_logs()` turns off".into());
    } else {
        let read = ask(c, t, &ids, &n, |only| query(w, only)).await;
        if let Err(e) = read.and_then(|a| from_insights(&mut out, &a)) {
            out.notes.push(format!("Application Insights: {}", e.message()));
        }
    }
    for q in &m.queues {
        let read = async |name: String| -> Result<Option<u64>> {
            let found = c.arm.get(&format!("{}/queueServices/default/queues/{name}", ids.storage(&n)), API_STORAGE).await?;
            Ok(found.and_then(|v| v["properties"]["approximateMessageCount"].as_u64()))
        };
        let live = n.queue(&q.name);
        let (waiting, dead) = futures::join!(read(live.clone()), read(crate::queues::poison_queue(&live)));
        let what = format!("queue {}", q.name);
        let (waiting, dead) = (out.take(&what, waiting), out.take(&what, dead));
        out.queues.push(QueueMetrics { name: q.name.clone(), waiting, oldest_secs: None, dead });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn answers() {
        let mut m = Metrics::default();
        let columns = json!([{ "name": "Runs" }, { "name": "Failed" }, { "name": "Median" }, { "name": "P95" }, { "name": "Max" }]);
        from_insights(&mut m, &json!({ "tables": [{ "columns": columns, "rows": [[4, 1, 2.5, 9.0, 10.0]] }] })).unwrap();
        assert_eq!((m.runs, m.failed, m.median_ms, m.max_ms), (Some(4), Some(1), Some(2.5), Some(10.0)));
        from_insights(&mut m, &json!({ "tables": [{ "columns": columns, "rows": [[null, null, null, null, null]] }] })).unwrap();
        assert_eq!((m.runs, m.median_ms), (Some(0), None), "nothing ran");
        assert!(from_insights(&mut m, &json!({})).is_err());

        let mut m = Metrics::default();
        let metric = |n: &str, v: f64| json!({ "name": { "value": n }, "timeseries": [{ "data": [{ "timeStamp": "x", "total": v }] }] });
        from_monitor(&mut m, &json!({ "value": [metric(RUNS[0], 3.0), metric(RUNS[1], 2.0), metric("Http5xx", 1.0)] }));
        assert_eq!((m.runs, m.failed), (Some(5), Some(1)));
    }
}

//! CloudWatch's own metrics of the function, and the state of its queues, for `rondine metrics`.

use super::err;
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{existing_queue_url, identity, Clients};
use aws_sdk_cloudwatch::primitives::DateTime;
use aws_sdk_cloudwatch::types::{Dimension, Metric, MetricDataQuery, MetricStat};
use aws_sdk_sqs::types::QueueAttributeName;
use rondine::metrics::{Metrics, QueueMetrics, Window};
use rondine::Result;
use std::collections::HashMap;

/// `(id, metric, statistic)`
const FUNCTION: [(&str, &str, &str); 6] = [
    ("runs", "Invocations", "Sum"),
    ("failed", "Errors", "Sum"),
    ("throttled", "Throttles", "Sum"),
    ("median", "Duration", "p50"),
    ("p95", "Duration", "p95"),
    ("max", "Duration", "Maximum"),
];

/// Start, end and period in seconds: one period for the whole window, as percentiles can't be added
/// up. CloudWatch keeps older data in steps of 5 minutes (after 15 days) and an hour (after 63).
fn period(w: Window) -> (i64, i64, i32) {
    let (since, until) = (w.since.as_millis() / 1000, w.until.as_millis() / 1000);
    let step = match (until - since) / 86_400 {
        ..15 => 60,
        15..63 => 300,
        _ => 3600,
    };
    let start = since.div_euclid(step) * step;
    let end = (until + step - 1).div_euclid(step) * step;
    (start, end, (end - start).max(step) as i32)
}

/// Counts are added up. CloudWatch may still split the window; then the highest duration counts.
fn add(out: &mut HashMap<String, f64>, id: &str, values: &[f64]) {
    let sum = FUNCTION.iter().any(|(i, _, stat)| *i == id && *stat == "Sum");
    for v in values {
        out.entry(id.to_owned()).and_modify(|have| *have = if sum { *have + v } else { have.max(*v) }).or_insert(*v);
    }
}

/// The value of each metric of [`FUNCTION`] that has data.
async fn function_metrics(cw: &aws_sdk_cloudwatch::Client, function: &str, w: Window) -> Result<HashMap<String, f64>> {
    let (start, end, seconds) = period(w);
    let queries = FUNCTION.map(|(id, metric, stat)| {
        let metric = Metric::builder()
            .namespace("AWS/Lambda")
            .metric_name(metric)
            .dimensions(Dimension::builder().name("FunctionName").value(function).build())
            .build();
        MetricDataQuery::builder().id(id).metric_stat(MetricStat::builder().metric(metric).period(seconds).stat(stat).build()).build()
    });
    let mut out: HashMap<String, f64> = HashMap::new();
    let mut next = None;
    loop {
        let page = cw
            .get_metric_data()
            .set_metric_data_queries(Some(queries.to_vec()))
            .start_time(DateTime::from_secs(start))
            .end_time(DateTime::from_secs(end))
            .set_next_token(next.take())
            .send()
            .await
            .map_err(err("GetMetricData"))?;
        for r in page.metric_data_results() {
            add(&mut out, r.id().unwrap_or_default(), r.values());
        }
        next = page.next_token().map(str::to_owned);
        if next.is_none() {
            return Ok(out);
        }
    }
}

async fn waiting(c: &Clients, queue: &str) -> Result<Option<u64>> {
    let Some(url) = existing_queue_url(c, queue).await? else { return Ok(None) };
    let name = QueueAttributeName::ApproximateNumberOfMessages;
    let a = c.sqs.get_queue_attributes().queue_url(url).attribute_names(name.clone()).send().await.map_err(err("GetQueueAttributes"))?;
    Ok(a.attributes().and_then(|a| a.get(&name)).and_then(|v| v.parse().ok()))
}

/// The highest age of the last minutes; CloudWatch learns it late.
async fn oldest(c: &Clients, queue: &str, now: i64) -> Result<Option<u64>> {
    let r = c
        .cloudwatch
        .get_metric_statistics()
        .namespace("AWS/SQS")
        .metric_name("ApproximateAgeOfOldestMessage")
        .dimensions(Dimension::builder().name("QueueName").value(queue).build())
        .start_time(DateTime::from_secs(now - 600))
        .end_time(DateTime::from_secs(now))
        .period(60)
        .statistics(aws_sdk_cloudwatch::types::Statistic::Maximum)
        .send()
        .await
        .map_err(err("GetMetricStatistics"))?;
    Ok(r.datapoints().iter().max_by_key(|d| d.timestamp().map(|t| t.secs())).and_then(|d| d.maximum()).map(|v| v as u64))
}

pub async fn metrics(c: &Clients, t: &TargetSpec, m: &ManifestSpec, w: Window) -> Result<Metrics> {
    identity(c, t).await?;
    let n = Names::new(t);
    let mut out = Metrics { failed_means: "crashed, ran out of time or ended with an error", ..Default::default() };
    match function_metrics(&c.cloudwatch, &n.function(), w).await {
        Ok(v) => {
            // there is no data for what didn't happen
            let count = |id: &str| Some(v.get(id).copied().unwrap_or(0.0) as u64);
            (out.runs, out.failed, out.throttled) = (count("runs"), count("failed"), count("throttled"));
            (out.median_ms, out.p95_ms, out.max_ms) = (v.get("median").copied(), v.get("p95").copied(), v.get("max").copied());
        }
        Err(e) => out.notes.push(format!("CloudWatch: {}", e.message())),
    }
    for q in &m.queues {
        let name = n.queue(&q.name);
        let (now, dead_name) = (w.until.as_millis() / 1000, format!("{name}-dlq"));
        let (has, age, dead) = futures::join!(waiting(c, &name), oldest(c, &name, now), waiting(c, &dead_name));
        let what = format!("queue {}", q.name);
        let (waiting, oldest_secs, dead) = (out.take(&what, has), out.take(&what, age), out.take(&what, dead));
        out.queues.push(QueueMetrics { name: q.name.clone(), waiting, oldest_secs: oldest_secs.filter(|_| waiting != Some(0)), dead });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::Timestamp;

    #[test]
    fn values_of_a_split_window() {
        let mut out = HashMap::new();
        add(&mut out, "runs", &[2.0, 3.0]);
        add(&mut out, "p95", &[10.0, 40.0]);
        add(&mut out, "p95", &[20.0]);
        add(&mut out, "failed", &[]);
        assert_eq!(out, HashMap::from([("runs".to_owned(), 5.0), ("p95".to_owned(), 40.0)]));
    }

    #[test]
    fn one_period_covers_the_window() {
        let w = |since: i64, until: i64| period(Window { since: Timestamp::from_millis(since * 1000), until: Timestamp::from_millis(until * 1000) });
        assert_eq!(w(61, 3661), (60, 3720, 3660));
        let day = 86_400;
        assert_eq!(w(301, 301 + 20 * day), (300, 600 + 20 * day, (20 * day + 300) as i32));
        assert_eq!(w(1, 1 + 70 * day).2 % 3600, 0);
        assert_eq!(w(60, 60), (60, 60, 60));
    }
}

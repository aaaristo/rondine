//! `rondine metrics`: what each cloud measured, and the work of each handler from the app's logs.

use rondine::log::Stored;
use rondine::metrics::Metrics;
use std::collections::BTreeMap;

fn ms(v: Option<f64>) -> String {
    match v {
        None => "-".into(),
        Some(v) if v >= 10_000.0 => format!("{:.1} s", v / 1000.0),
        Some(v) => format!("{v:.0} ms"),
    }
}

fn count(v: Option<u64>) -> String {
    v.map_or("-".into(), |v| v.to_string())
}

fn age(secs: Option<u64>) -> String {
    match secs {
        None => "-".into(),
        Some(s @ ..120) => format!("{s} s"),
        Some(s @ ..7200) => format!("{} min", s / 60),
        Some(s @ ..172_800) => format!("{} h", s / 3600),
        Some(s) => format!("{} days", s / 86_400),
    }
}

/// Columns as wide as they need to be: the first to the left, numbers to the right.
fn table(head: &[&str], rows: &[Vec<String>]) -> Vec<String> {
    let head: Vec<String> = head.iter().map(|h| h.to_string()).collect();
    let all: Vec<&Vec<String>> = std::iter::once(&head).chain(rows).collect();
    let widths: Vec<usize> = (0..head.len()).map(|i| all.iter().map(|r| r[i].chars().count()).max().unwrap_or(0)).collect();
    let cell = |(i, c): (usize, &String)| {
        let w = widths[i];
        if i == 0 { format!("{c:<w$}") } else { format!("{c:>w$}") }
    };
    all.iter().map(|r| format!("  {}", r.iter().enumerate().map(cell).collect::<Vec<_>>().join("  "))).collect()
}

pub fn from_cloud(m: &Metrics) -> Vec<String> {
    let mut out = table(
        &["", "runs", "failed", "throttled", "median", "95%", "longest"],
        &[vec!["app".into(), count(m.runs), count(m.failed), count(m.throttled), ms(m.median_ms), ms(m.p95_ms), ms(m.max_ms)]],
    );
    if m.failed.is_some_and(|f| f > 0) {
        out.push(format!("  failed: {}", m.failed_means));
    }
    if !m.queues.is_empty() {
        let rows: Vec<Vec<String>> = m.queues.iter().map(|q| vec![q.name.clone(), count(q.waiting), age(q.oldest_secs), count(q.dead)]).collect();
        out.push(String::new());
        out.extend(table(&["queue, now", "waiting", "oldest", "given up"], &rows));
    }
    out.extend(m.notes.iter().map(|n| format!("  could not read {n}")));
    out
}

/// The value that `percent` of the sorted values don't exceed.
fn percentile(sorted: &[f64], percent: usize) -> Option<f64> {
    sorted.get((sorted.len() * percent).div_ceil(100).saturating_sub(1)).copied()
}

/// One row per endpoint, queue, change handler and schedule, from the lines Rondine writes.
pub fn from_logs(lines: &[Stored]) -> Vec<String> {
    let mut by: BTreeMap<&str, (Vec<f64>, u64)> = BTreeMap::new();
    for l in lines {
        let work = l.fields.get("kind").and_then(|k| k.as_str()).is_some_and(|k| ["http", "message", "change", "schedule"].contains(&k));
        let (true, Some(ms)) = (work, l.fields.get("ms").and_then(|v| v.as_f64())) else { continue };
        let failed = l.fields.get("ok").is_some_and(|v| v == false) || l.fields.get("status").and_then(|v| v.as_u64()).is_some_and(|s| s >= 500);
        let row = by.entry(&l.message).or_default();
        row.0.push(ms);
        row.1 += u64::from(failed);
    }
    if by.is_empty() {
        return Vec::new();
    }
    let rows: Vec<Vec<String>> = by
        .into_iter()
        .map(|(name, (mut all, failed))| {
            all.sort_by(f64::total_cmp);
            vec![name.to_owned(), all.len().to_string(), failed.to_string(), ms(percentile(&all, 50)), ms(percentile(&all, 95)), ms(all.last().copied())]
        })
        .collect();
    table(&["from the logs", "count", "failed", "median", "95%", "longest"], &rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::metrics::QueueMetrics;
    use rondine::Timestamp;
    use serde_json::json;

    #[test]
    fn tables() {
        let m = Metrics {
            runs: Some(1200),
            failed: Some(2),
            failed_means: "crashed",
            median_ms: Some(12.4),
            max_ms: Some(12_340.0),
            queues: vec![QueueMetrics { name: "mail".into(), waiting: Some(3), oldest_secs: Some(600), dead: Some(1) }],
            notes: vec!["x: no".into()],
            ..Default::default()
        };
        assert_eq!(
            from_cloud(&m),
            [
                "       runs  failed  throttled  median  95%  longest",
                "  app  1200       2          -   12 ms    -   12.3 s",
                "  failed: crashed",
                "",
                "  queue, now  waiting  oldest  given up",
                "  mail              3  10 min         1",
                "  could not read x: no",
            ]
        );
    }

    #[test]
    fn lines_are_counted_per_handler() {
        let line = |v: serde_json::Value| Stored::new(Timestamp::from_millis(0), "", v);
        let get = |ms: u64, status: u16| line(json!({ "level": "info", "message": "GET /a", "kind": "http", "ms": ms, "status": status }));
        let mut lines: Vec<Stored> = (1..=19).map(|i| get(i, 200)).collect();
        lines.extend([
            get(500, 503),
            line(json!({ "level": "error", "message": "message mail", "kind": "message", "ms": 5, "ok": false })),
            line(json!({ "level": "debug", "message": "table get x", "kind": "table", "ms": 1 })),
            line(json!({ "level": "info", "message": "mine", "kind": "http" })),
        ]);
        assert_eq!(
            from_logs(&lines),
            [
                "  from the logs  count  failed  median    95%  longest",
                "  GET /a            20       1   10 ms  19 ms   500 ms",
                "  message mail       1       1    5 ms   5 ms     5 ms",
            ]
        );
        assert!(from_logs(&[]).is_empty());
    }
}

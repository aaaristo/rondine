//! Reading the function's log lines back from CloudWatch Logs, for `rondine logs`.

use super::err;
use super::spec::{Names, TargetSpec};
use super::target::{identity, Clients};
use rondine::log::{Query, Stored, MAX_STORED};
use rondine::{Result, Timestamp};
use serde_json::Value;

/// Lambda's own lines about each invocation; Rondine writes one with more in it.
fn is_noise(line: &str) -> bool {
    ["START RequestId: ", "END RequestId: ", "REPORT RequestId: ", "INIT_START "].iter().any(|p| line.starts_with(p))
        // a run that ended badly says so here
        && !line.contains("Status: ")
}

pub(super) fn group(n: &Names) -> String {
    format!("/aws/lambda/{}", n.function())
}

/// `None`: no such log group. `Some(None)`: logs are kept forever.
pub async fn retention(logs: &aws_sdk_cloudwatchlogs::Client, group: &str) -> Result<Option<Option<u32>>> {
    let mut pages = logs.describe_log_groups().log_group_name_prefix(group).into_paginator().items().send();
    while let Some(g) = pages.next().await {
        let g = g.map_err(err("DescribeLogGroups"))?;
        if g.log_group_name() == Some(group) {
            return Ok(Some(g.retention_in_days().map(|d| d as u32)));
        }
    }
    Ok(None)
}

/// Keeps logs for `days`. Returns whether that changed anything.
pub async fn ensure_retention(logs: &aws_sdk_cloudwatchlogs::Client, group: &str, days: u32) -> Result<bool> {
    let have = retention(logs, group).await?;
    if have == Some(Some(days)) {
        return Ok(false);
    }
    if have.is_none() {
        // Lambda would create it with the first line, to be kept forever
        ensure_group(logs, group).await?;
    }
    logs.put_retention_policy().log_group_name(group).retention_in_days(days as i32).send().await.map_err(err("PutRetentionPolicy"))?;
    Ok(true)
}

pub(super) async fn ensure_group(logs: &aws_sdk_cloudwatchlogs::Client, group: &str) -> Result<()> {
    match logs.create_log_group().log_group_name(group).send().await {
        Err(e) if !e.as_service_error().is_some_and(|e| e.is_resource_already_exists_exception()) => Err(err("CreateLogGroup")(e)),
        _ => Ok(()),
    }
}

/// Returns whether there was a log group.
pub(super) async fn delete(c: &Clients, group: &str) -> Result<bool> {
    match c.logs.delete_log_group().log_group_name(group).send().await {
        Ok(_) => Ok(true),
        Err(e) if e.as_service_error().is_some_and(|e| e.is_resource_not_found_exception()) => Ok(false),
        Err(e) => Err(err("DeleteLogGroup")(e)),
    }
}

/// The lines since `q.since`, oldest first, at most [`MAX_STORED`].
pub async fn logs(c: &Clients, t: &TargetSpec, q: &Query) -> Result<Vec<Stored>> {
    identity(c, t).await?;
    let group = group(&Names::new(t));
    let (mut out, mut next) = (Vec::new(), None);
    loop {
        let page = c
            .logs
            .filter_log_events()
            .log_group_name(&group)
            .start_time(q.since.as_millis())
            .set_filter_pattern(q.trace.as_ref().map(|id| format!("{{ $.trace = \"{id}\" }}")))
            .set_next_token(next.take())
            .send()
            .await;
        let page = match page {
            Ok(p) => p,
            // the function has not run yet
            Err(e) if e.as_service_error().is_some_and(|e| e.is_resource_not_found_exception()) => return Ok(out),
            Err(e) => return Err(err("FilterLogEvents")(e)),
        };
        for e in page.events() {
            let line = e.message().unwrap_or_default();
            if !is_noise(line) {
                out.push(Stored::new(Timestamp::from_millis(e.timestamp().unwrap_or_default()), e.event_id().unwrap_or_default(), Value::from(line)));
            }
        }
        next = page.next_token().map(str::to_owned);
        if next.is_none() || out.len() >= MAX_STORED {
            out.truncate(MAX_STORED);
            return Ok(out);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::is_noise;

    #[test]
    fn lambda_lines() {
        assert!(is_noise("START RequestId: 1 Version: $LATEST\n") && is_noise("REPORT RequestId: 1\tDuration: 2 ms"));
        assert!(!is_noise("REPORT RequestId: 1\tDuration: 25000 ms\tStatus: timeout"));
        assert!(!is_noise("{\"message\":\"START RequestId: \"}") && !is_noise("thread 'main' panicked"));
    }
}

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

/// The lines since `q.since`, oldest first, at most [`MAX_STORED`].
pub async fn logs(c: &Clients, t: &TargetSpec, q: &Query) -> Result<Vec<Stored>> {
    identity(c, t).await?;
    let group = format!("/aws/lambda/{}", Names::new(t).function());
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

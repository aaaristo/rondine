//! Extensions: things this app needs that Rondine doesn't set up itself.

use rondine_deploy::prelude::*;

/// Keeps the Lambda function's logs for a number of days. Lambda creates the log group by itself,
/// keeps logs forever, and leaves them behind when the function is deleted.
pub struct LogRetention {
    days: u64,
}

impl LogRetention {
    /// CloudWatch accepts only some periods, such as 1, 7, 14, 30, 90 or 365 days.
    pub fn days(days: u64) -> Self {
        LogRetention { days }
    }

    fn group(cx: &ExtensionCtx) -> ExtensionResult<String> {
        Ok(format!("/aws/lambda/{}", cx.function()?))
    }

    /// `None`: no such log group. `Some(None)`: logs are kept forever.
    fn current(cx: &ExtensionCtx, group: &str) -> ExtensionResult<Option<Option<u64>>> {
        let found = cx.cloud(&["logs", "describe-log-groups", "--log-group-name-prefix", group])?;
        let groups = found["logGroups"].as_array().cloned().unwrap_or_default();
        Ok(groups.iter().find(|g| g["logGroupName"] == group).map(|g| g["retentionInDays"].as_u64()))
    }
}

impl Extension for LogRetention {
    fn name(&self) -> &str {
        "log-retention"
    }

    fn plan(&self, cx: &ExtensionCtx) -> ExtensionResult<Vec<Step>> {
        let group = Self::group(cx)?;
        Ok(vec![match Self::current(cx, &group)? {
            None => Step::create("logs", &group),
            Some(Some(days)) if days == self.days => Step::keep("logs", &group),
            Some(have) => {
                let have = have.map_or("forever".to_owned(), |d| format!("for {d} days"));
                Step::update("logs", &group, &format!("keep for {} days instead of {have}", self.days))
            }
        }])
    }

    fn apply(&self, cx: &ExtensionCtx) -> ExtensionResult<()> {
        let group = Self::group(cx)?;
        if Self::current(cx, &group)?.is_none() {
            cx.cloud(&["logs", "create-log-group", "--log-group-name", &group])?;
        }
        let days = self.days.to_string();
        cx.cloud(&["logs", "put-retention-policy", "--log-group-name", &group, "--retention-in-days", &days])?;
        cx.log(format!("logs {group}, kept for {days} days"));
        Ok(())
    }

    fn down(&self, cx: &ExtensionCtx, delete_data: bool) -> ExtensionResult<()> {
        let group = Self::group(cx)?;
        if delete_data && cx.cloud_opt(&["logs", "delete-log-group", "--log-group-name", &group], "ResourceNotFoundException")?.is_some() {
            cx.log(format!("logs {group}"));
        }
        Ok(())
    }
}

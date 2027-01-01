//! Extensions: things this app needs that Rondine doesn't set up itself.

use rondine_deploy::prelude::*;

/// A CloudWatch alarm that goes off when the Lambda function fails too often within 5 minutes.
/// It shows in the console; add `--alarm-actions` with an SNS topic to be told.
pub struct ErrorAlarm {
    over: u64,
}

impl ErrorAlarm {
    pub fn over(errors: u64) -> Self {
        ErrorAlarm { over: errors }
    }

    fn alarm(cx: &ExtensionCtx) -> ExtensionResult<String> {
        Ok(format!("{}-errors", cx.function()?))
    }

    /// The number of errors the alarm allows now; `None` if there is no alarm.
    fn current(cx: &ExtensionCtx, alarm: &str) -> ExtensionResult<Option<u64>> {
        let found = cx.cloud(&["cloudwatch", "describe-alarms", "--alarm-names", alarm])?;
        Ok(found["MetricAlarms"][0]["Threshold"].as_f64().map(|t| t as u64))
    }
}

impl Extension for ErrorAlarm {
    fn name(&self) -> &str {
        "error-alarm"
    }

    fn plan(&self, cx: &ExtensionCtx) -> ExtensionResult<Vec<Step>> {
        let alarm = Self::alarm(cx)?;
        Ok(vec![match Self::current(cx, &alarm)? {
            None => Step::create("alarm", &alarm),
            Some(over) if over == self.over => Step::keep("alarm", &alarm),
            Some(over) => Step::update("alarm", &alarm, &format!("over {} errors instead of {over}", self.over)),
        }])
    }

    fn apply(&self, cx: &ExtensionCtx) -> ExtensionResult<()> {
        let alarm = Self::alarm(cx)?;
        let (function, over) = (format!("Name=FunctionName,Value={}", cx.function()?), self.over.to_string());
        #[rustfmt::skip]
        cx.cloud(&[
            "cloudwatch", "put-metric-alarm", "--alarm-name", &alarm,
            "--namespace", "AWS/Lambda", "--metric-name", "Errors", "--dimensions", &function,
            "--statistic", "Sum", "--period", "300", "--evaluation-periods", "1",
            "--comparison-operator", "GreaterThanThreshold", "--threshold", &over, "--treat-missing-data", "notBreaching",
        ])?;
        cx.log(format!("alarm {alarm}, over {over} errors in 5 minutes"));
        Ok(())
    }

    fn down(&self, cx: &ExtensionCtx, _delete_data: bool) -> ExtensionResult<()> {
        let alarm = Self::alarm(cx)?;
        if Self::current(cx, &alarm)?.is_some() {
            cx.cloud(&["cloudwatch", "delete-alarms", "--alarm-names", &alarm])?;
            cx.log(format!("alarm {alarm}"));
        }
        Ok(())
    }
}

//! Backups and deletion protection of production data: point-in-time recovery and deletion
//! protection on every table, and versioning on the app's own buckets, which keeps what is
//! overwritten or deleted for as long.

use super::{build, err};
use rondine::Result;
pub(super) use rondine_s3::buckets::ensure_backups as bucket;
pub use rondine_s3::buckets::ensure_uploads_expire as uploads;

/// What to set: days of backups (0 turns them off, `None` leaves them) and deletion protection.
#[derive(Clone, Copy)]
pub(super) struct Protection {
    pub days: Option<u32>,
    pub lock: Option<bool>,
}

/// Brings a table in line; with `dry`, only says whether something would change.
pub(super) async fn table(ddb: &aws_sdk_dynamodb::Client, name: &str, want: Protection, dry: bool) -> Result<bool> {
    use aws_sdk_dynamodb::types::{PointInTimeRecoverySpecification, PointInTimeRecoveryStatus};
    let mut changed = false;
    if let Some(on) = want.lock {
        let d = ddb.describe_table().table_name(name).send().await.map_err(err("DescribeTable"))?;
        if d.table().and_then(|t| t.deletion_protection_enabled()).unwrap_or(false) != on {
            changed = true;
            if !dry {
                ddb.update_table().table_name(name).deletion_protection_enabled(on).send().await.map_err(err("UpdateTable"))?;
                super::wait_active(ddb, name).await?;
            }
        }
    }
    if let Some(days) = want.days {
        let d = ddb.describe_continuous_backups().table_name(name).send().await.map_err(err("DescribeContinuousBackups"))?;
        let have = d
            .continuous_backups_description()
            .and_then(|d| d.point_in_time_recovery_description())
            .filter(|p| p.point_in_time_recovery_status() == Some(&PointInTimeRecoveryStatus::Enabled))
            .map_or(0, |p| p.recovery_period_in_days().unwrap_or(35));
        if have != days as i32 {
            changed = true;
            if !dry {
                let spec = PointInTimeRecoverySpecification::builder()
                    .point_in_time_recovery_enabled(days > 0)
                    .set_recovery_period_in_days((days > 0).then_some(days as i32));
                // a new table takes a moment before it accepts this
                let mut attempt = 0;
                while let Err(e) = ddb.update_continuous_backups().table_name(name).point_in_time_recovery_specification(build(spec.clone().build())?).send().await {
                    attempt += 1;
                    if attempt == 20 || !e.as_service_error().is_some_and(|s| s.is_continuous_backups_unavailable_exception()) {
                        return Err(err("UpdateContinuousBackups")(e));
                    }
                    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                }
            }
        }
    }
    Ok(changed)
}

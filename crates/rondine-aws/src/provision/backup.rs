//! Backups and deletion protection of production data: point-in-time recovery and deletion
//! protection on every table, and versioning on the app's own buckets, which keeps what is
//! overwritten or deleted for as long.

use super::{build, err};
use rondine::Result;
use std::collections::BTreeSet;

/// The lifecycle rule that removes old versions of files.
const RULE: &str = "rondine-backups";

/// The lifecycle rule that deletes the parts of uploads nobody completed.
const UPLOADS_RULE: &str = "rondine-uploads";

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

/// The bucket's lifecycle rules. Someone else's have to be kept: a PUT replaces all of them.
async fn lifecycle(s3: &aws_sdk_s3::Client, name: &str) -> Result<Vec<aws_sdk_s3::types::LifecycleRule>> {
    match s3.get_bucket_lifecycle_configuration().bucket(name).send().await {
        Ok(o) => Ok(o.rules().to_vec()),
        Err(e) if e.as_service_error().is_some_and(|s| s.meta().code() == Some("NoSuchLifecycleConfiguration")) => Ok(Vec::new()),
        Err(e) => Err(err("GetBucketLifecycleConfiguration")(e)),
    }
}

async fn set_lifecycle(s3: &aws_sdk_s3::Client, name: &str, rules: Vec<aws_sdk_s3::types::LifecycleRule>) -> Result<()> {
    let config = build(aws_sdk_s3::types::BucketLifecycleConfiguration::builder().set_rules(Some(rules)).build())?;
    s3.put_bucket_lifecycle_configuration().bucket(name).lifecycle_configuration(config).send().await.map_err(err("PutBucketLifecycleConfiguration"))?;
    Ok(())
}

/// Lets S3 delete the parts of uploads that nobody completed; with `dry`, only says whether something would change.
pub async fn uploads(s3: &aws_sdk_s3::Client, name: &str, dry: bool) -> Result<bool> {
    use aws_sdk_s3::types::{AbortIncompleteMultipartUpload, ExpirationStatus, LifecycleRule, LifecycleRuleFilter};
    let mut rules = lifecycle(s3, name).await?;
    if rules.iter().any(|r| r.id() == Some(UPLOADS_RULE)) {
        return Ok(false);
    }
    if !dry {
        let days = (rondine::limits::UPLOAD_TTL.as_secs() / 86_400) as i32;
        rules.push(build(
            LifecycleRule::builder()
                .id(UPLOADS_RULE)
                .status(ExpirationStatus::Enabled)
                .filter(LifecycleRuleFilter::builder().prefix("").build())
                .abort_incomplete_multipart_upload(AbortIncompleteMultipartUpload::builder().days_after_initiation(days).build())
                .build(),
        )?);
        set_lifecycle(s3, name, rules).await?;
    }
    Ok(true)
}

/// Lets S3 delete every file of a bucket after `days`.
pub(super) async fn expire(s3: &aws_sdk_s3::Client, name: &str, days: u32) -> Result<()> {
    use aws_sdk_s3::types::{ExpirationStatus, LifecycleExpiration, LifecycleRule, LifecycleRuleFilter};
    const RULE: &str = "rondine-expire";
    let mut rules = lifecycle(s3, name).await?;
    if rules.iter().any(|r| r.id() == Some(RULE) && r.status() == &ExpirationStatus::Enabled && r.expiration().and_then(|x| x.days()) == Some(days as i32)) {
        return Ok(());
    }
    rules.retain(|r| r.id() != Some(RULE));
    rules.push(build(
        LifecycleRule::builder()
            .id(RULE)
            .status(ExpirationStatus::Enabled)
            .filter(LifecycleRuleFilter::builder().prefix("").build())
            .expiration(LifecycleExpiration::builder().days(days as i32).build())
            .build(),
    )?);
    set_lifecycle(s3, name, rules).await
}

/// Keeps old versions of a bucket's files for `days`; the same for `dry`.
pub(super) async fn bucket(s3: &aws_sdk_s3::Client, name: &str, days: u32, dry: bool) -> Result<bool> {
    use aws_sdk_s3::types::{
        BucketVersioningStatus, ExpirationStatus, LifecycleRule, LifecycleRuleFilter, NoncurrentVersionExpiration, VersioningConfiguration,
    };
    let status = s3.get_bucket_versioning().bucket(name).send().await.map_err(err("GetBucketVersioning"))?.status().cloned();
    let on = status == Some(BucketVersioningStatus::Enabled);
    let mut rules = lifecycle(s3, name).await?;
    let kept = rules.iter().find(|r| r.id() == Some(RULE)).and_then(|r| r.noncurrent_version_expiration()).and_then(|x| x.noncurrent_days());
    // with backups off, versions already kept still expire after their old period
    if (days > 0) == on && (days == 0 || kept == Some(days as i32)) {
        return Ok(false);
    }
    if dry {
        return Ok(true);
    }
    if days > 0 {
        rules.retain(|r| r.id() != Some(RULE));
        rules.push(build(
            LifecycleRule::builder()
                .id(RULE)
                .status(ExpirationStatus::Enabled)
                .filter(LifecycleRuleFilter::builder().prefix("").build())
                .noncurrent_version_expiration(NoncurrentVersionExpiration::builder().noncurrent_days(days as i32).build())
                .build(),
        )?);
        set_lifecycle(s3, name, rules).await?;
    }
    let status = if days > 0 { BucketVersioningStatus::Enabled } else { BucketVersioningStatus::Suspended };
    let config = VersioningConfiguration::builder().status(status).build();
    s3.put_bucket_versioning().bucket(name).versioning_configuration(config).send().await.map_err(err("PutBucketVersioning"))?;
    Ok(true)
}

/// Deletes every version of every file, which `DeleteBucket` requires.
pub(super) async fn empty_versions(s3: &aws_sdk_s3::Client, name: &str) -> Result<()> {
    use aws_sdk_s3::types::{Delete, ObjectIdentifier};
    let mut seen = BTreeSet::new();
    loop {
        let page = s3.list_object_versions().bucket(name).send().await.map_err(err("ListObjectVersions"))?;
        let versions = page.versions().iter().map(|v| (v.key(), v.version_id()));
        let markers = page.delete_markers().iter().map(|v| (v.key(), v.version_id()));
        let mut ids = Vec::new();
        let mut new = false;
        for (key, version) in versions.chain(markers) {
            let Some(key) = key else { continue };
            new |= seen.insert((key.to_owned(), version.map(str::to_owned)));
            ids.push(build(ObjectIdentifier::builder().key(key).set_version_id(version.map(str::to_owned)).build())?);
        }
        if ids.is_empty() {
            return Ok(());
        }
        if !new {
            return Err(rondine::Error::unavailable(format!("bucket `{name}` keeps files that cannot be deleted")));
        }
        for part in ids.chunks(1000) {
            let delete = build(Delete::builder().set_objects(Some(part.to_vec())).quiet(true).build())?;
            s3.delete_objects().bucket(name).delete(delete).send().await.map_err(err("DeleteObjects"))?;
        }
    }
}

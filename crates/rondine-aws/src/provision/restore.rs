//! Restored copies of the tables. A copy is a set of tables named `<base>--r<time>-<table>` next to
//! the original ones; the tag `rondine:in-use` marks the copy the app uses.

use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{check_owner, identity, table_tags, tags_of, Clients};
use super::{build, err};
use rondine::{Error, Result, Timestamp};
use std::collections::BTreeSet;
use std::time::Duration;

const IN_USE: &str = "rondine:in-use";

/// Every table of a restored copy of this target: (copy, table name, ARN).
pub(super) async fn copy_tables(c: &Clients, t: &TargetSpec) -> Result<Vec<(String, String, String)>> {
    let prefix = Names::new(t).copies();
    let mut out = Vec::new();
    let mut start = None;
    loop {
        let page = c.ddb.list_tables().set_exclusive_start_table_name(start).send().await.map_err(err("ListTables"))?;
        for name in page.table_names().iter().filter(|n| n.starts_with(&prefix)) {
            let Some(copy) = name[prefix.len()..].get(..11).filter(|v| rondine::restore::is_copy_name(v)) else { continue };
            let d = c.ddb.describe_table().table_name(name).send().await.map_err(err("DescribeTable"))?;
            let arn = d.table().and_then(|t| t.table_arn()).unwrap_or_default().to_owned();
            out.push((copy.to_owned(), name.clone(), arn));
        }
        match page.last_evaluated_table_name {
            Some(s) => start = Some(s),
            None => return Ok(out),
        }
    }
}

/// The copy the app uses, `None` for the original tables.
pub async fn data_in_use(c: &Clients, t: &TargetSpec) -> Result<Option<String>> {
    identity(c, t).await?;
    for (copy, _, arn) in copy_tables(c, t).await? {
        if table_tags(c, &arn).await?.contains_key(IN_USE) {
            return Ok(Some(copy));
        }
    }
    Ok(None)
}

/// Gives the tables the app is about to switch to a new, empty stream. The old one of a table that was
/// in use before still has up to a day of changes, which the change handlers would get again.
pub(super) async fn new_streams(c: &Clients, t: &TargetSpec, m: &ManifestSpec) -> Result<()> {
    use aws_sdk_dynamodb::types::{StreamSpecification, StreamViewType};
    if data_in_use(c, t).await? == t.data {
        return Ok(());
    }
    let n = Names::new(t);
    for tb in &m.tables {
        let name = n.table(&tb.name);
        let off = build(StreamSpecification::builder().stream_enabled(false).build())?;
        c.ddb.update_table().table_name(&name).stream_specification(off).send().await.map_err(err("UpdateTable"))?;
        super::wait_active(&c.ddb, &name).await?;
        let on = build(StreamSpecification::builder().stream_enabled(true).stream_view_type(StreamViewType::NewImage).build())?;
        c.ddb.update_table().table_name(&name).stream_specification(on).send().await.map_err(err("UpdateTable"))?;
        super::wait_active(&c.ddb, &name).await?;
    }
    Ok(())
}

/// Records which copy the app uses.
pub(super) async fn set_in_use(c: &Clients, t: &TargetSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let mut changed = false;
    let mut tables = copy_tables(c, t).await?;
    // marks first: if this stops halfway, the new copy is already found
    tables.sort_by_key(|(copy, _, _)| Some(copy) != t.data.as_ref());
    for (copy, name, arn) in tables {
        let (have, want) = (table_tags(c, &arn).await?.contains_key(IN_USE), t.data.as_ref() == Some(&copy));
        if have == want {
            continue;
        }
        changed = true;
        check_owner("table", &name, &table_tags(c, &arn).await?, t)?;
        if want {
            let tag = build(aws_sdk_dynamodb::types::Tag::builder().key(IN_USE).value("true").build())?;
            c.ddb.tag_resource().resource_arn(&arn).tags(tag).send().await.map_err(err("TagResource"))?;
        } else {
            c.ddb.untag_resource().resource_arn(&arn).tag_keys(IN_USE).send().await.map_err(err("UntagResource"))?;
        }
    }
    if changed {
        log(format!("tables in use: {}", t.data.as_deref().unwrap_or("original")));
    }
    Ok(())
}

/// Fails unless every table of the data `t` names exists and is complete.
pub async fn check_data(c: &Clients, t: &TargetSpec, m: &ManifestSpec) -> Result<()> {
    identity(c, t).await?;
    let n = Names::new(t);
    for tb in &m.tables {
        let name = n.table(&tb.name);
        let missing = || Error::invalid(format!("table `{name}` does not exist, or its restore has not finished"));
        match c.ddb.describe_table().table_name(&name).send().await {
            Ok(d) => {
                let desc = d.table().ok_or_else(missing)?;
                if desc.table_status() != Some(&aws_sdk_dynamodb::types::TableStatus::Active) {
                    return Err(missing());
                }
                // the tags are written last
                check_owner("table", &name, &table_tags(c, desc.table_arn().unwrap_or_default()).await?, t)?;
            }
            Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => return Err(missing()),
            Err(e) => return Err(err("DescribeTable")(e)),
        }
    }
    Ok(())
}

/// Restores the tables in use, as they were at `to`, into a new copy. Changes nothing the app uses.
/// Run again after a failure, it continues.
pub async fn restore(c: &Clients, t: &TargetSpec, m: &ManifestSpec, to: Timestamp, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    identity(c, t).await?;
    let source = Names::new(t);
    let copy = Names::new(&TargetSpec { data: Some(rondine::restore::copy_name(to)), ..t.clone() });
    let at = aws_sdk_dynamodb::primitives::DateTime::from_millis(to.as_millis());
    // all of them can be restored to that moment, or none is started
    for tb in &m.tables {
        let name = source.table(&tb.name);
        let d = c.ddb.describe_continuous_backups().table_name(&name).send().await.map_err(err("DescribeContinuousBackups"))?;
        let pitr = d.continuous_backups_description().and_then(|d| d.point_in_time_recovery_description());
        let window = pitr.and_then(|p| Some((p.earliest_restorable_date_time()?, p.latest_restorable_date_time()?)));
        let Some((from, until)) = window else {
            return Err(Error::invalid(format!("table `{name}` has no backups; they are on for production environments, or with `.backups(7.days())`")));
        };
        if at < *from || at > *until {
            let show = |d: &aws_sdk_dynamodb::primitives::DateTime| Timestamp::from_millis(d.to_millis().unwrap_or(0)).to_string();
            return Err(Error::invalid(format!("table `{name}` can be restored to a moment from {} to {} only", show(from), show(until))));
        }
    }
    let existing: BTreeSet<String> = copy_tables(c, t).await?.into_iter().map(|(_, name, _)| name).collect();
    for tb in &m.tables {
        let (from, name) = (source.table(&tb.name), copy.table(&tb.name));
        if !existing.contains(&name) {
            c.ddb
                .restore_table_to_point_in_time()
                .source_table_name(&from)
                .target_table_name(&name)
                .restore_date_time(at)
                .send()
                .await
                .map_err(err("RestoreTableToPointInTime"))?;
        }
        log(format!("restoring {from} into {name}"));
    }
    for tb in &m.tables {
        let name = copy.table(&tb.name);
        let arn = loop {
            let d = c.ddb.describe_table().table_name(&name).send().await.map_err(err("DescribeTable"))?;
            let desc = d.table().ok_or_else(|| Error::internal("DescribeTable returned no table"))?;
            if desc.table_status() == Some(&aws_sdk_dynamodb::types::TableStatus::Active) {
                break desc.table_arn().unwrap_or_default().to_owned();
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        };
        let mut req = c.ddb.tag_resource().resource_arn(arn);
        for (k, v) in tags_of(t).pairs(&tb.name) {
            req = req.tags(build(aws_sdk_dynamodb::types::Tag::builder().key(k).value(v).build())?);
        }
        req.send().await.map_err(err("TagResource"))?;
        log(format!("table {name} is ready"));
    }
    Ok(())
}

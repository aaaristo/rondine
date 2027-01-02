//! The data lock: a tag on every resource that holds data.

use super::backup::{self, Protection};
use super::leftovers::{self, Leftovers};
use super::buckets::{bucket_tags, write_bucket_tags};
use super::queues::{existing_queue_url, queue_tags};
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::tables::table_tags;
use super::target::{check_owner, identity, step, Change, Clients, Step};
use super::{build, err};
use rondine::{Error, Result};
use std::collections::HashMap;

/// The data lock (see [`data_locked`]).
const LOCK_TAG: &str = "rondine:data-lock";

/// One resource that holds data, with its tags.
struct DataResource {
    id: DataId,
    physical: String,
    tags: HashMap<String, String>,
}

enum DataId {
    /// By ARN.
    Table(String),
    Bucket,
    /// By URL.
    Queue(String),
}

impl DataResource {
    fn locked(&self) -> bool {
        self.tags.get(LOCK_TAG).is_some_and(|v| v == "true")
    }
    /// Static files come from the release, and received emails must really be gone when they expire.
    fn is_backed_up(&self, n: &Names, account: &str, t: &TargetSpec) -> bool {
        [rondine::assets::BUCKET, rondine::mailbox::BUCKET].iter().all(|b| self.physical != n.bucket(b, account, &t.region))
    }
}

/// The app's tables, buckets and queues that exist. The data lock is a tag on each of them,
/// because they are what a plain `down` leaves behind.
async fn data_resources(c: &Clients, t: &TargetSpec, m: &ManifestSpec, account: &str) -> Result<Vec<DataResource>> {
    let n = Names::new(t);
    let tables = m.tables.iter().map(|tb| n.table(&tb.name)).collect();
    let buckets = m.buckets.iter().map(|b| n.bucket(&b.name, account, &t.region)).collect();
    resources(c, tables, buckets, m.queues.iter().map(|q| n.queue(&q.name)).collect()).await
}

/// Those that are left over. Each may still have the lock from when it was declared.
async fn left_over(c: &Clients, left: &Leftovers) -> Result<Vec<DataResource>> {
    resources(c, left.of("table"), left.of("bucket"), left.of("queue")).await
}

async fn resources(c: &Clients, tables: Vec<String>, buckets: Vec<String>, queues: Vec<String>) -> Result<Vec<DataResource>> {
    let mut out = Vec::new();
    for physical in tables {
        match c.ddb.describe_table().table_name(&physical).send().await {
            Ok(d) => {
                let arn = d.table().and_then(|t| t.table_arn()).unwrap_or_default().to_owned();
                let tags = table_tags(c, &arn).await?;
                out.push(DataResource { id: DataId::Table(arn), physical, tags });
            }
            Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => {}
            Err(e) => return Err(err("DescribeTable")(e)),
        }
    }
    for physical in buckets {
        match c.s3.head_bucket().bucket(&physical).send().await {
            Ok(_) => {
                let tags = bucket_tags(c, &physical).await?;
                out.push(DataResource { id: DataId::Bucket, physical, tags });
            }
            Err(e) if e.as_service_error().is_some_and(|s| s.is_not_found()) => {}
            Err(e) => return Err(err("HeadBucket")(e)),
        }
    }
    for physical in queues {
        if let Some(url) = existing_queue_url(c, &physical).await? {
            let tags = queue_tags(c, &url).await?;
            out.push(DataResource { id: DataId::Queue(url), physical, tags });
        }
    }
    Ok(out)
}

/// Whether the lock is on for anything that `down --delete-data` would delete.
pub(super) async fn any_locked(c: &Clients, t: &TargetSpec, m: &ManifestSpec, account: &str, left: &Leftovers) -> Result<bool> {
    Ok(data_resources(c, t, m, account).await?.iter().chain(&left_over(c, left).await?).any(DataResource::locked))
}

/// Whether the data lock is on in the cloud, whatever the deploy crate says now.
pub async fn data_locked(c: &Clients, t: &TargetSpec, m: &ManifestSpec) -> Result<bool> {
    let account = identity(c, t).await?;
    let left = leftovers::find(c, t, m, &account, false).await?;
    any_locked(c, t, m, &account, &left).await
}

pub(super) async fn set_data_lock(c: &Clients, t: &TargetSpec, m: &ManifestSpec, account: &str, left: &Leftovers, on: bool, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let mut changed = false;
    for r in data_resources(c, t, m, account).await?.into_iter().chain(left_over(c, left).await?) {
        if r.locked() == on {
            continue;
        }
        check_owner("data resource", &r.physical, &r.tags, t)?;
        changed = true;
        match (&r.id, on) {
            (DataId::Table(arn), true) => {
                let tag = build(aws_sdk_dynamodb::types::Tag::builder().key(LOCK_TAG).value("true").build())?;
                c.ddb.tag_resource().resource_arn(arn).tags(tag).send().await.map_err(err("TagResource"))?;
            }
            (DataId::Table(arn), false) => {
                c.ddb.untag_resource().resource_arn(arn).tag_keys(LOCK_TAG).send().await.map_err(err("UntagResource"))?;
            }
            (DataId::Bucket, _) => {
                let mut tags = r.tags.clone();
                tags.remove(LOCK_TAG);
                if on {
                    tags.insert(LOCK_TAG.to_owned(), "true".to_owned());
                }
                write_bucket_tags(&c.s3, &r.physical, &tags).await?;
            }
            (DataId::Queue(url), true) => {
                c.sqs.tag_queue().queue_url(url).tags(LOCK_TAG, "true").send().await.map_err(err("TagQueue"))?;
            }
            (DataId::Queue(url), false) => {
                c.sqs.untag_queue().queue_url(url).tag_keys(LOCK_TAG).send().await.map_err(err("UntagQueue"))?;
            }
        }
    }
    if changed {
        log(format!("data lock {}", if on { "on" } else { "off" }));
    }
    Ok(())
}

/// The preview line of the data lock, if it matters.
fn lock_change(want: Option<bool>, have: bool) -> Option<Change> {
    match (want, have) {
        (Some(true), true) => Some(Change::Keep),
        (Some(true), false) => Some(Change::Create),
        (Some(false), true) => Some(Change::Delete),
        (None, true) => Some(Change::Attention("still on; `.allow_data_deletion()` on the environment takes it off".into())),
        (_, false) => None,
    }
}

/// Fails if the data of this target may not be deleted.
pub(super) fn check_unlocked(t: &TargetSpec, locked: bool) -> Result<()> {
    if locked || t.lock_data == Some(true) {
        return Err(Error::conflict(format!(
            "the data of `{}` in env `{}` is locked; to delete it, add `.allow_data_deletion()` to the environment and run `rondine up {}` first",
            t.target, t.env, t.env
        )));
    }
    Ok(())
}

/// The preview of the data lock, backups and deletion protection.
pub(super) async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, account: &str, left: &Leftovers, steps: &mut Vec<Step>) -> Result<()> {
    let data = data_resources(c, t, m, account).await?;
    let left = left_over(c, left).await?;
    let expected = m.tables.len() + m.buckets.len() + m.queues.len();
    let locked = match t.lock_data {
        // on only if nothing is left out, such as a table added since
        Some(true) => data.len() == expected && data.iter().all(DataResource::locked),
        _ => data.iter().chain(&left).any(DataResource::locked),
    };
    if let Some(change) = lock_change(t.lock_data, locked).filter(|_| expected + left.len() > 0) {
        steps.push(step("lock", "data", &n.base, change));
    }
    let want = Protection { days: t.backup_days, lock: t.lock_data };
    if want.days.is_some() || want.lock.is_some() {
        let mut differs = data.iter().filter(|r| !matches!(r.id, DataId::Queue(_))).count() < m.tables.len() + m.buckets.len();
        for r in &data {
            differs |= match (&r.id, want.days) {
                (DataId::Table(_), _) => backup::table(&c.ddb, &r.physical, want, true).await?,
                (DataId::Bucket, Some(days)) if r.is_backed_up(n, account, t) => backup::bucket(&c.s3, &r.physical, days, true).await?,
                _ => false,
            };
        }
        let what = match want.days {
            Some(0) => "none".to_owned(),
            Some(d) => format!("{d} days"),
            None => "deletion protection".to_owned(),
        };
        steps.push(step("backups", &what, &n.base, if differs { Change::Update("backups and deletion protection".into()) } else { Change::Keep }));
    }
    Ok(())
}

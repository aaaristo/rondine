//! `#[on_upload]`: S3 sends a message about every new file to the app's queue for them.

use super::queues::queue_arn;
use super::spec::{ManifestSpec, Names, TargetSpec, UploadHandlerSpec};
use super::target::{step, Change, Clients, Step};
use super::{build, err};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::types::{Event, FilterRule, FilterRuleName, NotificationConfiguration, NotificationConfigurationFilter, QueueConfiguration, S3KeyFilter};
use rondine::arrivals::QUEUE;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::time::Duration;

/// Our rules in a bucket's notifications start with this. There can be others.
const RULE: &str = "rondine-";
/// Our statement in the queue's policy.
const STATEMENT: &str = "RondineUploads";

fn rules(handlers: &[&UploadHandlerSpec], queue: &str) -> Result<Vec<QueueConfiguration>> {
    let rule = |h: &&UploadHandlerSpec| {
        let filter = FilterRule::builder().name(FilterRuleName::Prefix).value(&h.prefix).build();
        build(
            QueueConfiguration::builder()
                .id(format!("{RULE}{}", h.name))
                .queue_arn(queue)
                .events(Event::from("s3:ObjectCreated:*"))
                .set_filter((!h.prefix.is_empty()).then(|| {
                    NotificationConfigurationFilter::builder().key(S3KeyFilter::builder().filter_rules(filter).build()).build()
                }))
                .build(),
        )
    };
    handlers.iter().map(rule).collect()
}

/// What matters of a rule; S3 returns the rest in its own way.
fn essence(q: &QueueConfiguration) -> (String, String, Vec<String>, String) {
    let prefix = q.filter().and_then(|f| f.key()).map(|k| k.filter_rules()).unwrap_or_default();
    let prefix = prefix.iter().map(|r| format!("{}={}", r.name().map_or("", |n| n.as_str()).to_lowercase(), r.value().unwrap_or_default())).collect::<Vec<_>>();
    (q.id().unwrap_or_default().to_owned(), q.queue_arn().to_owned(), q.events().iter().map(|e| e.as_str().to_owned()).collect(), prefix.join("&"))
}

/// Makes S3 report the files that `handlers` want, and no others of ours; with `dry`, only says whether something
/// would change. The queue has to take S3's messages already.
pub async fn ensure_upload_rules(s3: &aws_sdk_s3::Client, bucket: &str, handlers: &[&UploadHandlerSpec], queue: &str, dry: bool) -> Result<bool> {
    let now = s3.get_bucket_notification_configuration().bucket(bucket).send().await.map_err(err("GetBucketNotificationConfiguration"))?;
    let want = rules(handlers, queue)?;
    let (ours, mut queues): (Vec<_>, Vec<_>) = now.queue_configurations().iter().cloned().partition(|q| q.id().is_some_and(|i| i.starts_with(RULE)));
    let sorted = |v: &[QueueConfiguration]| {
        let mut all: Vec<_> = v.iter().map(essence).collect();
        all.sort();
        all
    };
    if sorted(&ours) == sorted(&want) {
        return Ok(false);
    }
    if dry {
        return Ok(true);
    }
    queues.extend(want);
    // the call replaces everything, so what others added is sent back
    let config = NotificationConfiguration::builder()
        .set_queue_configurations(Some(queues))
        .set_topic_configurations(now.topic_configurations)
        .set_lambda_function_configurations(now.lambda_function_configurations)
        .set_event_bridge_configuration(now.event_bridge_configuration)
        .build();
    // S3 tries the queue first, and a new policy takes up to a minute to work
    for attempt in 0.. {
        match s3.put_bucket_notification_configuration().bucket(bucket).notification_configuration(config.clone()).send().await {
            Ok(_) => break,
            Err(e) if e.code() == Some("InvalidArgument") && attempt < 15 => tokio::time::sleep(Duration::from_secs(5)).await,
            Err(e) => return Err(err("PutBucketNotificationConfiguration")(e)),
        }
    }
    Ok(true)
}

/// The queue's policy with our statement: S3 may send for these buckets, and only from this account.
fn with_statement(policy: Option<&str>, queue: &str, buckets: &[String], account: &str) -> Value {
    let mut policy: Value = policy.and_then(|p| serde_json::from_str(p).ok()).unwrap_or_else(|| json!({ "Version": "2012-10-17" }));
    let mut statements = policy["Statement"].as_array().cloned().unwrap_or_default();
    statements.retain(|s| s["Sid"] != STATEMENT);
    statements.push(json!({
        "Sid": STATEMENT,
        "Effect": "Allow",
        "Principal": { "Service": "s3.amazonaws.com" },
        "Action": "sqs:SendMessage",
        "Resource": queue,
        "Condition": {
            "ArnLike": { "aws:SourceArn": buckets.iter().map(|b| format!("arn:aws:s3:*:*:{b}")).collect::<Vec<_>>() },
            "StringEquals": { "aws:SourceAccount": account },
        },
    }));
    policy["Statement"] = statements.into();
    policy
}

/// Lets S3 send messages about these buckets to the queue.
pub async fn ensure_upload_queue(sqs: &aws_sdk_sqs::Client, url: &str, queue: &str, buckets: &[String], account: &str) -> Result<()> {
    use aws_sdk_sqs::types::QueueAttributeName::Policy;
    let have = sqs.get_queue_attributes().queue_url(url).attribute_names(Policy).send().await.map_err(err("GetQueueAttributes"))?;
    let have = have.attributes.and_then(|mut a| a.remove(&Policy)).filter(|p| !p.is_empty());
    let want = with_statement(have.as_deref(), queue, buckets, account);
    if have.and_then(|p| serde_json::from_str::<Value>(&p).ok()).as_ref() != Some(&want) {
        sqs.set_queue_attributes().queue_url(url).attributes(Policy, want.to_string()).send().await.map_err(err("SetQueueAttributes"))?;
    }
    Ok(())
}

fn handlers_of<'a>(m: &'a ManifestSpec, bucket: &str) -> Vec<&'a UploadHandlerSpec> {
    m.upload_handlers.iter().filter(|h| h.bucket == bucket).collect()
}

pub(super) async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, account: &str, steps: &mut Vec<Step>) -> Result<()> {
    let queue = queue_arn(&t.region, account, &n.queue(QUEUE));
    for b in m.buckets.iter().filter(|b| b.name != rondine::assets::BUCKET) {
        let (physical, handlers) = (n.bucket(&b.name, account, &t.region), handlers_of(m, &b.name));
        let differs = match c.s3.head_bucket().bucket(&physical).send().await {
            Ok(_) => ensure_upload_rules(&c.s3, &physical, &handlers, &queue, true).await?,
            Err(_) => !handlers.is_empty(),
        };
        let change = match (differs, handlers.is_empty()) {
            (false, true) => continue,
            (true, true) => Change::Delete,
            (false, false) => Change::Keep,
            (true, false) => Change::Update("tell the app about new files".into()),
        };
        steps.push(step("new files", &b.name, &physical, change));
    }
    Ok(())
}

pub(super) async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, account: &str, queue_url: Option<&String>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let queue = queue_arn(&t.region, account, &n.queue(QUEUE));
    if !m.upload_handlers.is_empty() {
        let url = queue_url.ok_or_else(|| Error::internal("no queue for new files"))?;
        let mut buckets: Vec<String> = m.upload_handlers.iter().map(|h| n.bucket(&h.bucket, account, &t.region)).collect();
        buckets.sort();
        buckets.dedup();
        ensure_upload_queue(&c.sqs, url, &queue, &buckets, account).await?;
    }
    for b in m.buckets.iter().filter(|b| b.name != rondine::assets::BUCKET) {
        let physical = n.bucket(&b.name, account, &t.region);
        if ensure_upload_rules(&c.s3, &physical, &handlers_of(m, &b.name), &queue, false).await? {
            log(format!("new files of {physical}"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_queue_takes_messages_only_from_our_buckets() {
        let others = r#"{"Version":"2012-10-17","Statement":[{"Sid":"Theirs"},{"Sid":"RondineUploads","Effect":"Deny"}]}"#;
        let p = with_statement(Some(others), "arn:q", &["b1".into()], "123");
        assert_eq!(p["Statement"].as_array().unwrap().len(), 2);
        assert_eq!(p["Statement"][0]["Sid"], "Theirs");
        let ours = &p["Statement"][1];
        assert_eq!((&ours["Effect"], &ours["Condition"]["StringEquals"]["aws:SourceAccount"]), (&json!("Allow"), &json!("123")));
        assert_eq!(ours["Condition"]["ArnLike"]["aws:SourceArn"], json!(["arn:aws:s3:*:*:b1"]));
        assert_eq!(with_statement(Some(&p.to_string()), "arn:q", &["b1".into()], "123"), p, "stable");
    }
}

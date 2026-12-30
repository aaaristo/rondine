//! SQS queues and their dead-letter queues.

use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{check_owner, step, Change, Clients, Step};
use super::{err, Tags, QUEUE_VISIBILITY_SECS};
use rondine::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// An SQS queue plus its dead-letter queue (`<name>-dlq`), redriving after `max_attempts`.
/// Returns the queue URL.
pub async fn ensure_queue(client: &aws_sdk_sqs::Client, physical: &str, logical: &str, max_attempts: u32, tags: &Tags) -> Result<String> {
    use aws_sdk_sqs::types::QueueAttributeName;
    let dlq_name = format!("{physical}-dlq");
    let mut dlq = client.create_queue().queue_name(&dlq_name);
    for (k, v) in tags.pairs(&format!("{logical}-dlq")) {
        dlq = dlq.tags(k, v);
    }
    let dlq_url = dlq.send().await.map_err(err("CreateQueue"))?.queue_url.unwrap_or_default();
    let dlq_arn = client
        .get_queue_attributes()
        .queue_url(&dlq_url)
        .attribute_names(QueueAttributeName::QueueArn)
        .send()
        .await
        .map_err(err("GetQueueAttributes"))?
        .attributes
        .and_then(|a| a.get(&QueueAttributeName::QueueArn).cloned())
        .ok_or_else(|| Error::unavailable("dead-letter queue has no ARN"))?;
    let redrive = serde_json::json!({ "deadLetterTargetArn": dlq_arn, "maxReceiveCount": max_attempts }).to_string();
    let mut q = client
        .create_queue()
        .queue_name(physical)
        .attributes(QueueAttributeName::RedrivePolicy, redrive.clone())
        // at least the function timeout (Lambda requires it); failed messages are made visible
        // again sooner by the runtime, so retries don't wait this long
        .attributes(QueueAttributeName::VisibilityTimeout, QUEUE_VISIBILITY_SECS.to_string());
    for (k, v) in tags.pairs(logical) {
        q = q.tags(k, v);
    }
    let url = match q.send().await {
        Ok(o) => o.queue_url.unwrap_or_default(),
        // exists with different attributes: look it up and update them
        Err(_) => {
            let url = client.get_queue_url().queue_name(physical).send().await.map_err(err("GetQueueUrl"))?.queue_url.unwrap_or_default();
            client
                .set_queue_attributes()
                .queue_url(&url)
                .attributes(QueueAttributeName::RedrivePolicy, redrive)
                .attributes(QueueAttributeName::VisibilityTimeout, QUEUE_VISIBILITY_SECS.to_string())
                .send()
                .await
                .map_err(err("SetQueueAttributes"))?;
            url
        }
    };
    Ok(url)
}

pub(super) fn queue_arn(region: &str, account: &str, name: &str) -> String {
    format!("arn:aws:sqs:{region}:{account}:{name}")
}

pub(super) async fn existing_queue_url(c: &Clients, name: &str) -> Result<Option<String>> {
    match c.sqs.get_queue_url().queue_name(name).send().await {
        Ok(o) => Ok(o.queue_url),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_queue_does_not_exist()) => Ok(None),
        Err(e) => Err(err("GetQueueUrl")(e)),
    }
}

async fn queue_visibility(c: &Clients, url: &str) -> Result<i32> {
    use aws_sdk_sqs::types::QueueAttributeName;
    let out = c
        .sqs
        .get_queue_attributes()
        .queue_url(url)
        .attribute_names(QueueAttributeName::VisibilityTimeout)
        .send()
        .await
        .map_err(err("GetQueueAttributes"))?;
    Ok(out.attributes.and_then(|a| a.get(&QueueAttributeName::VisibilityTimeout).and_then(|v| v.parse().ok())).unwrap_or(0))
}

pub(super) async fn queue_tags(c: &Clients, url: &str) -> Result<HashMap<String, String>> {
    Ok(c.sqs.list_queue_tags().queue_url(url).send().await.map_err(err("ListQueueTags"))?.tags.unwrap_or_default())
}

pub(super) async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, steps: &mut Vec<Step>) -> Result<BTreeMap<String, String>> {
    let mut queue_urls = BTreeMap::new();
    for q in &m.queues {
        let physical = n.queue(&q.name);
        match existing_queue_url(c, &physical).await? {
            Some(url) => {
                check_owner("queue", &physical, &queue_tags(c, &url).await?, t)?;
                let change = if queue_visibility(c, &url).await? < QUEUE_VISIBILITY_SECS {
                    Change::Update("longer visibility timeout for the 15-minute function timeout".into())
                } else {
                    Change::Keep
                };
                queue_urls.insert(q.name.clone(), url);
                steps.push(step("queue", &q.name, &physical, change));
            }
            None => steps.push(step("queue", &q.name, &physical, Change::Create)),
        }
    }
    Ok(queue_urls)
}

pub(super) async fn plan_orphans(c: &Clients, m: &ManifestSpec, n: &Names, prefix: &str, steps: &mut Vec<Step>) -> Result<()> {
    let declared_queues: BTreeSet<String> =
        m.queues.iter().flat_map(|q| [n.queue(&q.name), format!("{}-dlq", n.queue(&q.name))]).collect();
    let listed = c.sqs.list_queues().queue_name_prefix(prefix).send().await.map_err(err("ListQueues"))?;
    for url in listed.queue_urls() {
        let name = url.rsplit('/').next().unwrap_or_default();
        if !declared_queues.contains(name) {
            steps.push(step("queue", "no longer declared", name, Change::Orphan));
        }
    }
    Ok(())
}

pub(super) async fn delete(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for q in &m.queues {
        for name in [n.queue(&q.name), format!("{}-dlq", n.queue(&q.name))] {
            if let Some(url) = existing_queue_url(c, &name).await? {
                check_owner("queue", &name, &queue_tags(c, &url).await?, t)?;
                c.sqs.delete_queue().queue_url(url).send().await.map_err(err("DeleteQueue"))?;
                log(format!("queue {name} (messages deleted)"));
            }
        }
    }
    Ok(())
}

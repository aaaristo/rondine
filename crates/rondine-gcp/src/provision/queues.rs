//! Queues: Pub/Sub topics and subscriptions, and the Cloud Tasks queue for delayed messages.

use super::spec::ManifestSpec;
use super::target::{create, delete_labeled, get_opt, step, Change, Clients, Step, Target};
use super::{api_err, check_owner, delete, ensure_subscription, ensure_topic, labels_of, list_all, Labels, PushTarget, SubscriptionSpec};
use crate::events::QUEUE_PATH;
use crate::rest::enc;
use rondine::{Error, Result};
use serde_json::json;
use std::collections::BTreeSet;

pub(super) fn push_target(x: &Target<'_>, queue: &str) -> PushTarget {
    PushTarget {
        endpoint: format!("{}{QUEUE_PATH}{}", x.service_url(), enc(queue)),
        service_account: x.events_email(),
        audience: x.service_url(),
    }
}

pub(super) async fn plan_queues(c: &Clients, x: &Target<'_>, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<()> {
    let t = x.t;
    let consumed: BTreeSet<String> = m.consumed_queues().iter().map(|q| q.name.clone()).collect();
    for q in &m.queues {
        for (logical, topic) in [(q.name.clone(), x.topic(&q.name)), (format!("{}-dlq", q.name), x.dead_letter_topic(&q.name))] {
            match get_opt(c, &format!("{}/v1/{topic}", c.apis.pubsub), "get topic").await? {
                Some(v) => {
                    check_owner("topic", &topic, &labels_of(&v), t)?;
                    steps.push(step("topic", &logical, &topic, Change::Keep));
                }
                None => steps.push(step("topic", &logical, &topic, Change::Create)),
            }
        }
        let mut subs = vec![(format!("{}-dlq", q.name), SubscriptionSpec::dead_letters(&x.dead_letter_subscription(&q.name), &x.dead_letter_topic(&q.name)))];
        if consumed.contains(&q.name) {
            let spec = SubscriptionSpec::queue(&x.subscription(&q.name), &x.topic(&q.name), &x.dead_letter_topic(&q.name), q.max_attempts, Some(push_target(x, &q.name)));
            subs.push((q.name.clone(), spec));
        }
        for (logical, spec) in subs {
            let change = match get_opt(c, &format!("{}/v1/{}", c.apis.pubsub, spec.name), "get subscription").await? {
                Some(v) => {
                    check_owner("subscription", &spec.name, &labels_of(&v), t)?;
                    let diff = spec.differences(&v);
                    if diff.is_empty() { Change::Keep } else { Change::Update(diff.join(", ")) }
                }
                None => Change::Create,
            };
            steps.push(step("subscription", &logical, &spec.name, change));
        }
        if q.max_attempts > 100 {
            steps.push(step("subscription", &q.name, &x.subscription(&q.name), Change::Attention("Pub/Sub dead-letters after at most 100 attempts".into())));
        }
    }
    if !m.queues.is_empty() {
        let q = x.tasks_queue();
        let change = if get_opt(c, &format!("{}/v2/{q}", c.apis.tasks), "get Cloud Tasks queue").await?.is_some() { Change::Keep } else { Change::Create };
        steps.push(step("tasks queue", "delayed messages", &q, change));
    }
    Ok(())
}

pub(super) async fn plan_orphan_topics(c: &Clients, x: &Target<'_>, m: &ManifestSpec, enabled: &BTreeSet<String>, steps: &mut Vec<Step>) -> Result<()> {
    let t = x.t;
    // orphans: topics that are ours by name and labels but no longer declared
    let declared: BTreeSet<String> = m.queues.iter().flat_map(|q| [x.topic(&q.name), x.dead_letter_topic(&q.name)]).collect();
    let prefix = format!("projects/{}/topics/{}-", x.project, x.n.base);
    if enabled.contains("pubsub.googleapis.com") {
        let topics = list_all(&c.rest, &format!("{}/v1/projects/{}/topics", c.apis.pubsub, x.project), "topics").await.map_err(api_err("list topics"))?;
        for tp in topics {
            let name = tp["name"].as_str().unwrap_or_default();
            if name.starts_with(&prefix) && !declared.contains(name) && check_owner("topic", name, &labels_of(&tp), t).is_ok() {
                steps.push(step("topic", "no longer declared", name, Change::Orphan));
            }
        }
    }
    Ok(())
}

pub(super) async fn ensure_tasks_queue(c: &Clients, x: &Target<'_>) -> Result<()> {
    let name = x.tasks_queue();
    if get_opt(c, &format!("{}/v2/{name}", c.apis.tasks), "get Cloud Tasks queue").await?.is_some() {
        return Ok(());
    }
    let body = json!({
        "name": name,
        "retryConfig": { "maxAttempts": 100, "maxRetryDuration": "86400s", "minBackoff": "1s", "maxBackoff": "300s" },
    });
    let made = create(c, &format!("{}/v2/{}/queues", c.apis.tasks, x.location()), &body, "create Cloud Tasks queue").await;
    made.map_err(|e| match e.message().contains("existed too recently") {
        true => Error::invalid(format!(
            "Google Cloud keeps the name of a deleted tasks queue for about 7 days, and `{}` was deleted recently. Try again later, or give the environment or the target another name",
            x.n.tasks_queue()
        )),
        false => e,
    })?;
    Ok(())
}

pub(super) async fn apply_queues(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    let labels = Labels::of(t);
    for q in &m.queues {
        for (logical, topic) in [(format!("{}-dlq", q.name), x.dead_letter_topic(&q.name)), (q.name.clone(), x.topic(&q.name))] {
            if let Some(v) = get_opt(c, &format!("{}/v1/{topic}", c.apis.pubsub), "get topic").await? {
                check_owner("topic", &topic, &labels_of(&v), t)?;
            }
            ensure_topic(&c.rest, &c.apis.pubsub, &topic, &logical, &labels).await?;
        }
        let dl = SubscriptionSpec::dead_letters(&x.dead_letter_subscription(&q.name), &x.dead_letter_topic(&q.name));
        ensure_subscription(&c.rest, &c.apis.pubsub, &dl, &format!("{}-dlq", q.name), &labels).await?;
        log(format!("topic {} (+ dead letters)", x.topic(&q.name)));
    }
    if !m.queues.is_empty() {
        ensure_tasks_queue(c, x).await?;
        log(format!("tasks queue {}", x.tasks_queue()));
    }
    Ok(())
}

pub(super) async fn apply_push_subscriptions(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    let labels = Labels::of(t);
    for q in m.consumed_queues() {
        let spec = SubscriptionSpec::queue(&x.subscription(&q.name), &x.topic(&q.name), &x.dead_letter_topic(&q.name), q.max_attempts, Some(push_target(x, &q.name)));
        if let Some(v) = get_opt(c, &format!("{}/v1/{}", c.apis.pubsub, spec.name), "get subscription").await? {
            check_owner("subscription", &spec.name, &labels_of(&v), t)?;
        }
        ensure_subscription(&c.rest, &c.apis.pubsub, &spec, &q.name, &labels).await?;
        log(format!("push subscription {}", spec.name));
    }
    Ok(())
}

pub(super) async fn delete_push_subscriptions(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    for q in &m.queues {
        let url = format!("{}/v1/{}", c.apis.pubsub, x.subscription(&q.name));
        delete_labeled(c, t, &url, "subscription", &x.subscription(&q.name), log).await?;
    }
    Ok(())
}

pub(super) async fn delete_queues(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    for q in &m.queues {
        let dls = x.dead_letter_subscription(&q.name);
        delete_labeled(c, t, &format!("{}/v1/{dls}", c.apis.pubsub), "subscription", &dls, log).await?;
        for topic in [x.topic(&q.name), x.dead_letter_topic(&q.name)] {
            delete_labeled(c, t, &format!("{}/v1/{topic}", c.apis.pubsub), "topic", &topic, log).await?;
        }
    }
    if !m.queues.is_empty() && delete(&c.rest, &format!("{}/v2/{}", c.apis.tasks, x.tasks_queue()), "delete Cloud Tasks queue").await? {
        log(format!("tasks queue {} (its name stays reserved for about 7 days)", x.tasks_queue()));
    }
    Ok(())
}

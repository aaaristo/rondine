//! Non-HTTP events arrive as authenticated POSTs on reserved paths and are routed here:
//!
//! | path | sender | body |
//! |---|---|---|
//! | `/_rondine/events/queue/<queue>` | Pub/Sub push subscription | push envelope |
//! | `/_rondine/events/delayed/<queue>` | Cloud Tasks (delayed send) | the message |
//! | `/_rondine/events/change` | Eventarc (outbox document created) | CloudEvent, `ce-subject` header |
//! | `/_rondine/events/tick/<schedule>` | Cloud Scheduler | empty, `X-CloudScheduler-ScheduleTime` |
//!
//! Success is a 2xx; anything else makes the sender retry. [`dispatch`] runs after the
//! OIDC check in [`crate::server`]; the test pump calls it directly with the same requests.

use crate::outbox::{self, Drained};
use crate::platform::GcpPlatform;
use crate::queue::publish;
use base64::Engine;
use rondine::app::percent_decode;
use rondine::http::{HeaderMap, RawResponse, StatusCode};
use rondine::queue::RawMessage;
use rondine::schedule::Tick;
use rondine::{App, Ctx, ErrorKind, Timestamp};
use serde_json::Value;

pub const EVENTS_PREFIX: &str = "/_rondine/events/";
pub const QUEUE_PATH: &str = "/_rondine/events/queue/";
pub const DELAYED_PATH: &str = "/_rondine/events/delayed/";
pub const CHANGE_PATH: &str = "/_rondine/events/change";
pub const TICK_PATH: &str = "/_rondine/events/tick/";

fn status(code: StatusCode, msg: impl Into<String>) -> RawResponse {
    RawResponse::text(code, msg)
}

fn header<'a>(h: &'a HeaderMap, name: &str) -> Option<&'a str> {
    h.get(name).and_then(|v| v.to_str().ok())
}

/// Routes one internal event. The caller has already authenticated it.
pub async fn dispatch(app: &App, ctx: &Ctx, platform: &GcpPlatform, path: &str, headers: &HeaderMap, body: &[u8]) -> RawResponse {
    let name = |prefix: &str| path.strip_prefix(prefix).and_then(percent_decode).filter(|n| !n.is_empty() && !n.contains('/'));
    if let Some(queue) = name(QUEUE_PATH) {
        queue_push(app, ctx, platform, &queue, body).await
    } else if let Some(queue) = name(DELAYED_PATH) {
        delayed(platform, &queue, body).await
    } else if path == CHANGE_PATH {
        change(app, ctx, platform, headers, body).await
    } else if let Some(schedule) = name(TICK_PATH) {
        let scheduled_at =
            header(headers, "x-cloudscheduler-scheduletime").and_then(Timestamp::parse_rfc3339).unwrap_or_else(|| ctx.now());
        match app.handle_tick(ctx, Tick::new(schedule.clone(), scheduled_at)).await {
            Ok(()) => status(StatusCode::NO_CONTENT, ""),
            Err(e) if e.kind() == ErrorKind::NotFound => status(StatusCode::NOT_FOUND, e.message()),
            Err(_) => status(StatusCode::INTERNAL_SERVER_ERROR, "schedule failed"),
        }
    } else {
        status(StatusCode::NOT_FOUND, format!("no event route {path}"))
    }
}

/// A Pub/Sub push delivery. `deliveryAttempt` is present because every subscription has a
/// dead-letter policy. Pub/Sub only accepts 5–100 attempts, so the adapter dead-letters
/// itself: when the last allowed attempt (`max_attempts`) fails, it publishes the message to
/// the dead-letter topic and acknowledges it. For `max_attempts >= 5` Pub/Sub would do the
/// same at the same attempt; doing it here keeps one behavior for every value.
async fn queue_push(app: &App, ctx: &Ctx, platform: &GcpPlatform, queue: &str, body: &[u8]) -> RawResponse {
    let Ok(envelope) = serde_json::from_slice::<Value>(body) else {
        return status(StatusCode::BAD_REQUEST, "not a Pub/Sub push envelope");
    };
    let msg = &envelope["message"];
    let id = msg["messageId"].as_str().or_else(|| msg["message_id"].as_str()).unwrap_or_default().to_owned();
    let Some(data) = msg["data"].as_str().map(|d| base64::engine::general_purpose::STANDARD.decode(d)) else {
        // an empty message cannot be a rondine message; acknowledge it so it does not loop
        eprintln!("rondine-gcp: message {id} on {queue} has no data; dropped");
        return status(StatusCode::NO_CONTENT, "");
    };
    let Ok(data) = data else { return status(StatusCode::BAD_REQUEST, "message data is not base64") };
    let attempt = envelope["deliveryAttempt"].as_u64().map_or(1, |a| a.max(1) as u32);
    let max = app.max_attempts(queue);
    // dead letters keep the message as it came
    let mut read = data.clone().into();
    if queue == rondine::arrivals::QUEUE {
        read = crate::arrivals::from_storage(read, platform.bindings());
    }
    let raw = RawMessage { queue: queue.to_owned(), id: id.clone(), body: read, attempt };
    // the app has logged a failure
    if app.handle_message(ctx, raw).await.is_ok() {
        return status(StatusCode::NO_CONTENT, "");
    }
    if attempt < max {
        return status(StatusCode::INTERNAL_SERVER_ERROR, "handler failed; retry");
    }
    let b = platform.bindings();
    match b.dead_letter(queue) {
        Some(dlq) => match publish(platform.rest(), &b.endpoints.pubsub, dlq, &data).await {
            Ok(_) => {
                eprintln!("rondine-gcp: message {id} moved to the dead-letter topic of {queue}");
                status(StatusCode::OK, "dead-lettered")
            }
            Err(e) => {
                eprintln!("rondine-gcp: cannot dead-letter message {id}: {e}");
                status(StatusCode::INTERNAL_SERVER_ERROR, "dead-lettering failed; retry")
            }
        },
        None => status(StatusCode::INTERNAL_SERVER_ERROR, "handler failed and no dead-letter topic is bound"),
    }
}

/// A delayed message whose delay is over: publish it to the queue's topic.
async fn delayed(platform: &GcpPlatform, queue: &str, body: &[u8]) -> RawResponse {
    let b = platform.bindings();
    let topic = match b.topic(queue) {
        Ok(t) => t,
        Err(e) => return status(StatusCode::NOT_FOUND, e.message()),
    };
    match publish(platform.rest(), &b.endpoints.pubsub, topic, body).await {
        Ok(_) => status(StatusCode::NO_CONTENT, ""),
        Err(e) => {
            eprintln!("rondine-gcp: cannot publish a delayed message to {queue}: {e}");
            status(StatusCode::SERVICE_UNAVAILABLE, "publish failed; retry")
        }
    }
}

/// `documents/<collection>/<id>` (CloudEvent subject of Firestore events).
fn subject_doc(subject: &str) -> Option<(&str, &str)> {
    let rest = subject.strip_prefix("documents/")?;
    let (collection, id) = rest.split_once('/')?;
    (!id.contains('/')).then_some((collection, id))
}

async fn change(app: &App, ctx: &Ctx, platform: &GcpPlatform, headers: &HeaderMap, body: &[u8]) -> RawResponse {
    let structured: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let subject = header(headers, "ce-subject").map(str::to_owned).or_else(|| structured["subject"].as_str().map(str::to_owned));
    let Some(subject) = subject else { return status(StatusCode::BAD_REQUEST, "change event without a subject") };
    let Some((collection, id)) = subject_doc(&subject) else {
        return status(StatusCode::BAD_REQUEST, format!("unexpected subject {subject}"));
    };
    let b = platform.bindings();
    if b.outbox.as_deref() != Some(collection) {
        eprintln!("rondine-gcp: ignoring a change event for collection {collection}");
        return status(StatusCode::NO_CONTENT, "");
    }
    let docs = platform.firestore_docs();
    let (table, pk) = match outbox::entry_partition(&docs.fs, collection, id).await {
        Ok(Some(p)) => p,
        Ok(None) => return status(StatusCode::NO_CONTENT, ""), // already delivered
        Err(e) => {
            eprintln!("rondine-gcp: cannot read outbox entry {id}: {e}");
            return status(StatusCode::SERVICE_UNAVAILABLE, "retry");
        }
    };
    match outbox::drain_partition(app, ctx, docs, &table, &pk).await {
        Ok(Drained::Done(_)) => status(StatusCode::NO_CONTENT, ""),
        Ok(Drained::Busy) => status(StatusCode::TOO_MANY_REQUESTS, "partition is being delivered; retry"),
        Ok(Drained::More(_)) => status(StatusCode::SERVICE_UNAVAILABLE, "more changes pending; retry"),
        Err(e) => {
            // not always the handler, whose failures are logged already: reading the changes can fail too
            eprintln!("rondine-gcp: delivering changes of {table} partition {pk} failed: {e}");
            status(StatusCode::INTERNAL_SERVER_ERROR, "change handler failed; retry")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subjects() {
        assert_eq!(subject_doc("documents/app--outbox/abc"), Some(("app--outbox", "abc")));
        assert_eq!(subject_doc("documents/a/b/c/d"), None);
        assert_eq!(subject_doc("other"), None);
    }
}

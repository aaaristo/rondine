//! The GCP provisioner: a reconciler over Google's REST APIs. It reads the target's project,
//! compares it with what the app declares, and applies idempotent steps. Deterministic names
//! plus `rondine-*` labels are the only state; nothing is stored anywhere else.
//!
//! ## Public API
//!
//! ```ignore
//! use rondine_gcp::provision::{self, Clients, ManifestSpec, TargetSpec};
//!
//! let clients = Clients::new(provision::gcloud_token());         // or adc_token(), or any TokenSource
//! let manifest = ManifestSpec::from_manifest(&app.manifest())?;
//! let plan = provision::plan(&clients, &target, &manifest, Some(&artifact.hash)).await?; // read-only
//! let out = provision::apply(&clients, &target, &manifest, &artifact, &|line| eprintln!("{line}")).await?;
//! provision::status(&clients, &target).await?;
//! provision::secret_set(&clients, &target, "STRIPE_KEY", "sk_live_...").await?;
//! provision::secret_status(&clients, &target, "STRIPE_KEY").await?;
//! provision::down(&clients, &target, &manifest, /* delete_data */ false, &log).await?;
//! ```
//!
//! The container image comes from [`image::build`] (a static `x86_64-unknown-linux-musl`
//! binary in a single-layer `scratch` image, built in memory) and is pushed by `apply`
//! ([`image::push`]) to the target's Artifact Registry repository. [`image::musl_build_command`]
//! is the Docker command that compiles a wrapper crate for linux/amd64.
//!
//! ## Ownership
//!
//! GCP label keys and values may only contain lowercase letters, digits, `_` and `-`, so the
//! AWS tags `rondine:app|env|target|resource` become the labels `rondine-app`,
//! `rondine-env`, `rondine-target`, `rondine-resource` (values lowercased, other
//! characters replaced by `_`, at most 63 characters), plus `rondine-code` on the service.
//! Resources that have no labels carry the same `key=value` pairs in their description:
//! service accounts and Cloud Scheduler jobs. Cloud Tasks queues, Firestore collections and
//! indexes have neither; they are recognized by their deterministic name only.
//! A labeled resource with our name that belongs to another app, env or target, or that has
//! no rondine labels at all, stops the reconciler.
//!
//! ## What is created
//!
//! Required APIs; two service accounts (the service's runtime identity, and the event
//! invoker whose OIDC tokens Pub/Sub, Eventarc, Cloud Scheduler and Cloud Tasks carry); the
//! Firestore `(default)` database (Native mode) with composite indexes, TTL policies and
//! index exemptions; buckets; Pub/Sub topics, push subscriptions with dead-letter topics
//! (plus a pull subscription that retains dead letters); a Cloud Tasks queue for delayed
//! messages; Cloud Scheduler jobs; Secret Manager secrets; the Artifact Registry repository;
//! the Cloud Run service (public, the app authenticates its users; internal deliveries are
//! verified by the service); an Eventarc trigger on the outbox; and IAM bindings scoped to
//! each resource. Firestore access cannot be scoped below the database, so the runtime
//! account of an app alone gets `roles/datastore.user` on the project. The apps of a project with several each
//! have a database of their own, or the shared one if they say so ([`Database`]), and a role that is limited to it.
//! The label `rondine-database` of the image repository says which.
//!
//! An app that uses models on Vertex AI also gets that API and the custom role `rondineModels`, whose only
//! permission is to ask models. Google can't limit it to single models, so it is for all of the project's.
//! Apps share the role, so `down` removes the access but leaves the role.

use crate::rest::{enc, ApiResult, Rest};
use rondine::{Error, Result};
use serde_json::{json, Map, Value};
use std::collections::HashMap;

mod buckets;
pub mod domain;
mod events;
mod function;
pub mod image;
mod iam;
mod jobs;
mod leftovers;
mod logs;
mod metrics;
mod permissions;
mod queues;
mod restore;
mod schedules;
mod secrets;
mod spec;
mod tables;
mod target;
mod uploads;
mod token;

pub use iam::Member;
pub use leftovers::{leftovers, Leftover, Leftovers};
pub use logs::logs;
pub use metrics::metrics;
pub use restore::{check_data, data_in_use, restore, settle_database};
pub use spec::{Database, IndexSpec, ManifestSpec, Names, QueueSpec, ScheduleSpec, TableSpec, TargetSpec};
pub use target::{
    apply, data_locked, desired_indexes, down, operate, plan, secret_set, secret_status, secret_value, status, Apis, Artifact, Change, Clients, IndexDef, Outputs, Plan,
    SecretStatus, Status, Step, REQUIRED_APIS,
};
pub use token::{adc_token, gcloud_token, service_account_token};

/// Ownership labels: `rondine-app`, `rondine-env`, `rondine-target`, `rondine-resource`.
#[derive(Debug, Clone)]
pub struct Labels {
    pub app: String,
    pub env: String,
    pub target: String,
}

/// A label value: lowercase letters, digits, `_` and `-`, at most 63 characters.
pub fn label_value(s: &str) -> String {
    s.chars()
        .map(|c| c.to_ascii_lowercase())
        .map(|c| if c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_' { c } else { '_' })
        .take(63)
        .collect()
}

impl Labels {
    pub fn of(t: &TargetSpec) -> Self {
        Labels { app: t.app.clone(), env: t.env.clone(), target: t.target.clone() }
    }

    pub fn pairs(&self, resource: &str) -> Vec<(String, String)> {
        vec![
            ("rondine-app".into(), label_value(&self.app)),
            ("rondine-env".into(), label_value(&self.env)),
            ("rondine-target".into(), label_value(&self.target)),
            ("rondine-resource".into(), label_value(resource)),
        ]
    }

    pub fn json(&self, resource: &str) -> Value {
        Value::Object(self.pairs(resource).into_iter().map(|(k, v)| (k, Value::String(v))).collect())
    }

    /// The labels as `key=value` lines, for resources without labels (descriptions).
    pub fn description(&self, resource: &str) -> String {
        let mut s = String::from("Managed by rondine.");
        for (k, v) in self.pairs(resource) {
            s.push_str(&format!(" {k}={v}"));
        }
        s
    }
}

/// Labels from a resource's `labels` object.
pub fn labels_of(v: &Value) -> HashMap<String, String> {
    v["labels"].as_object().map(|m| m.iter().filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned()))).collect()).unwrap_or_default()
}

/// Labels written into a description by [`Labels::description`].
pub fn labels_in_description(d: &str) -> HashMap<String, String> {
    d.split_whitespace()
        .filter_map(|w| w.split_once('='))
        .filter(|(k, _)| k.starts_with("rondine-"))
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

/// Errors if a resource with our name exists but is not ours (other app/env/target, unlabeled).
pub fn check_owner(kind: &str, physical: &str, labels: &HashMap<String, String>, t: &TargetSpec) -> Result<()> {
    let get = |k: &str| labels.get(k).map(String::as_str);
    let want = Labels::of(t).pairs("");
    let (app, env, target) = (&want[0].1, &want[1].1, &want[2].1);
    match (get("rondine-app"), get("rondine-env"), get("rondine-target")) {
        (None, _, _) => Err(Error::conflict(format!("{kind} `{physical}` exists but is not managed by rondine; refusing to touch it"))),
        (Some(a), Some(e), Some(tg)) if a == app && e == env && tg == target => Ok(()),
        (Some(a), e, tg) => Err(Error::conflict(format!(
            "{kind} `{physical}` belongs to app `{a}`, env `{}`, target `{}`; refusing to touch it",
            e.unwrap_or("?"),
            tg.unwrap_or("?")
        ))),
    }
}

pub(crate) fn api_err(what: &str) -> impl Fn(crate::rest::ApiError) -> Error + '_ {
    move |e| match e.status {
        401 => Error::unavailable(format!("{what}: not signed in to Google Cloud (run `rondine login`): {e}")),
        403 => Error::invalid(format!("{what}: permission denied: {e}")),
        _ => e.into_error(what),
    }
}

/// Waits for a long-running operation (`{"name", "done"}`) on the API at `base`
/// (`https://run.googleapis.com/v2`, ...).
pub(crate) async fn wait_op(rest: &Rest, base: &str, op: Value, what: &str) -> Result<Value> {
    let mut op = op;
    for _ in 0..600 {
        if op["done"] == true {
            if !op["error"].is_null() {
                return Err(Error::unavailable(format!("{what} failed: {}", op["error"])));
            }
            return Ok(op["response"].clone());
        }
        let Some(name) = op["name"].as_str().map(str::to_owned) else { return Ok(op) };
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        op = rest.get(&format!("{base}/{name}")).await.map_err(api_err(what))?;
    }
    Err(Error::unavailable(format!("{what} did not finish within 10 minutes")))
}

/// A Cloud Storage bucket with uniform bucket-level access and ownership labels.
/// Also works against fake-gcs-server.
pub async fn ensure_bucket(rest: &Rest, storage: &str, project: &str, physical: &str, logical: &str, location: &str, labels: &Labels) -> Result<()> {
    let url = format!("{storage}/storage/v1/b/{}", enc(physical));
    match rest.get_opt(&url).await.map_err(api_err("get bucket"))? {
        Some(_) => {
            rest.json(reqwest::Method::PATCH, &url, Some(&json!({ "labels": labels.json(logical) })))
                .await
                .map_err(api_err("label bucket"))?;
        }
        None => {
            let body = json!({
                "name": physical,
                "location": location,
                "labels": labels.json(logical),
                "iamConfiguration": { "uniformBucketLevelAccess": { "enabled": true }, "publicAccessPrevention": "enforced" },
            });
            match rest.post(&format!("{storage}/storage/v1/b?project={}", enc(project)), &body).await {
                Ok(_) => {}
                Err(e) if e.is_conflict() => {} // created concurrently or by an earlier attempt
                Err(e) => return Err(api_err("create bucket")(e)),
            }
        }
    }
    Ok(())
}

/// A Pub/Sub topic (`projects/p/topics/t`) with ownership labels. Also works against the
/// Pub/Sub emulator.
pub async fn ensure_topic(rest: &Rest, pubsub: &str, topic: &str, logical: &str, labels: &Labels) -> Result<()> {
    let url = format!("{pubsub}/v1/{topic}");
    match rest.json(reqwest::Method::PUT, &url, Some(&json!({ "labels": labels.json(logical) }))).await {
        Ok(_) => Ok(()),
        Err(e) if e.is_conflict() => Ok(()),
        Err(e) => Err(api_err("create topic")(e)),
    }
}

/// Where a push subscription delivers, and the OIDC token it carries.
#[derive(Debug, Clone, PartialEq)]
pub struct PushTarget {
    pub endpoint: String,
    pub service_account: String,
    pub audience: String,
}

/// A Pub/Sub subscription as rondine configures it.
#[derive(Debug, Clone, PartialEq)]
pub struct SubscriptionSpec {
    pub name: String,
    pub topic: String,
    /// `None`: a pull subscription.
    pub push: Option<PushTarget>,
    /// Dead-letter topic and max delivery attempts (Pub/Sub accepts 5–100).
    pub dead_letter: Option<(String, u32)>,
    pub ack_deadline_secs: u32,
    /// Redelivery backoff after a failed delivery, in seconds (min, max).
    pub retry_backoff_secs: (u32, u32),
}

impl SubscriptionSpec {
    /// The subscription of a queue. Pub/Sub's attempts are `max_attempts` clamped to 5–100;
    /// for fewer attempts the service dead-letters itself (see [`crate::events`]).
    pub fn queue(name: &str, topic: &str, dead_letter_topic: &str, max_attempts: u32, push: Option<PushTarget>) -> Self {
        SubscriptionSpec {
            name: name.to_owned(),
            topic: topic.to_owned(),
            push,
            dead_letter: Some((dead_letter_topic.to_owned(), max_attempts.clamp(5, 100))),
            // longer than any event handler may take (handlers drain the outbox for a few minutes at most)
            ack_deadline_secs: 600,
            retry_backoff_secs: (10, 600),
        }
    }

    /// A pull subscription that keeps dead letters for inspection (7 days).
    pub fn dead_letters(name: &str, topic: &str) -> Self {
        SubscriptionSpec { name: name.to_owned(), topic: topic.to_owned(), push: None, dead_letter: None, ack_deadline_secs: 60, retry_backoff_secs: (10, 600) }
    }

    /// The REST body (without labels).
    pub fn body(&self) -> Value {
        let mut b = json!({
            "topic": self.topic,
            "ackDeadlineSeconds": self.ack_deadline_secs,
            "messageRetentionDuration": "604800s",
            "expirationPolicy": {},
            "retryPolicy": {
                "minimumBackoff": format!("{}s", self.retry_backoff_secs.0),
                "maximumBackoff": format!("{}s", self.retry_backoff_secs.1),
            },
            "pushConfig": {},
        });
        if let Some(p) = &self.push {
            b["pushConfig"] = json!({
                "pushEndpoint": p.endpoint,
                "oidcToken": { "serviceAccountEmail": p.service_account, "audience": p.audience },
            });
        }
        if let Some((topic, attempts)) = &self.dead_letter {
            b["deadLetterPolicy"] = json!({ "deadLetterTopic": topic, "maxDeliveryAttempts": attempts });
        }
        b
    }

    /// Fields that differ from an existing subscription (for `updateMask`).
    pub fn differences(&self, existing: &Value) -> Vec<&'static str> {
        let want = self.body();
        let mut out = Vec::new();
        if existing["ackDeadlineSeconds"] != want["ackDeadlineSeconds"] {
            out.push("ackDeadlineSeconds");
        }
        let push = |v: &Value| (v["pushConfig"]["pushEndpoint"].clone(), v["pushConfig"]["oidcToken"]["serviceAccountEmail"].clone(), v["pushConfig"]["oidcToken"]["audience"].clone());
        if push(existing) != push(&want) {
            out.push("pushConfig");
        }
        let dl = |v: &Value| (v["deadLetterPolicy"]["deadLetterTopic"].clone(), v["deadLetterPolicy"]["maxDeliveryAttempts"].as_u64());
        if dl(existing) != dl(&want) {
            out.push("deadLetterPolicy");
        }
        out
    }
}

/// Creates a subscription, or updates push config, ack deadline and dead-letter policy of
/// an existing one. Also works against the Pub/Sub emulator.
pub async fn ensure_subscription(rest: &Rest, pubsub: &str, spec: &SubscriptionSpec, logical: &str, labels: &Labels) -> Result<()> {
    let url = format!("{pubsub}/v1/{}", spec.name);
    let existing = rest.get_opt(&url).await.map_err(api_err("get subscription"))?;
    match existing {
        None => {
            let mut body = spec.body();
            body["labels"] = labels.json(logical);
            match rest.json(reqwest::Method::PUT, &url, Some(&body)).await {
                Ok(_) => Ok(()),
                Err(e) if e.is_conflict() => Ok(()),
                Err(e) => Err(api_err("create subscription")(e)),
            }
        }
        Some(cur) => {
            if cur["topic"] != spec.topic.as_str() {
                return Err(Error::conflict(format!("subscription {} is attached to {}, not {}", spec.name, cur["topic"], spec.topic)));
            }
            let fields = spec.differences(&cur);
            if fields.is_empty() {
                return Ok(());
            }
            let body = json!({ "subscription": spec.body(), "updateMask": fields.join(",") });
            rest.json(reqwest::Method::PATCH, &url, Some(&body)).await.map_err(api_err("update subscription"))?;
            Ok(())
        }
    }
}

/// `DELETE` that treats "already gone" as success, so teardown can be re-run.
pub(crate) async fn delete(rest: &Rest, url: &str, what: &str) -> Result<bool> {
    match rest.json(reqwest::Method::DELETE, url, None).await {
        Ok(_) => Ok(true),
        Err(e) if e.is_not_found() => Ok(false),
        Err(e) => Err(api_err(what)(e)),
    }
}

/// Every page of a list call: `items_key` from each page, following `nextPageToken`.
pub(crate) async fn list_all(rest: &Rest, url: &str, items_key: &str) -> ApiResult<Vec<Value>> {
    let mut out = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let sep = if url.contains('?') { '&' } else { '?' };
        let page_url = match &token {
            Some(t) => format!("{url}{sep}pageToken={}", enc(t)),
            None => url.to_owned(),
        };
        let page = rest.get(&page_url).await?;
        out.extend(page[items_key].as_array().cloned().unwrap_or_default());
        match page["nextPageToken"].as_str().filter(|t| !t.is_empty()) {
            Some(t) => token = Some(t.to_owned()),
            None => return Ok(out),
        }
    }
}

pub(crate) fn object(pairs: Vec<(String, String)>) -> Value {
    Value::Object(pairs.into_iter().map(|(k, v)| (k, Value::String(v))).collect::<Map<_, _>>())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_are_valid_gcp_labels() {
        let l = Labels { app: "Orders".into(), env: "pr-123".into(), target: "gcp:us".into() };
        let pairs = l.pairs("render-invoice");
        for (k, v) in &pairs {
            assert!(k.len() <= 63 && k.bytes().all(|b| b.is_ascii_lowercase() || b == b'-'), "{k}");
            assert!(v.len() <= 63 && v.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_'), "{v}");
        }
        assert_eq!(pairs[0], ("rondine-app".to_owned(), "orders".to_owned()));
        assert_eq!(pairs[2].1, "gcp_us");
        assert_eq!(label_value(&"x".repeat(100)).len(), 63);
        let d = l.description("svc");
        assert_eq!(labels_in_description(&d)["rondine-resource"], "svc");
    }

    #[test]
    fn only_our_resources_are_touched() {
        let t = spec::test_target("orders", "prod", "gcp-us");
        let ours: HashMap<String, String> = Labels::of(&t).pairs("orders").into_iter().collect();
        assert!(check_owner("bucket", "x", &ours, &t).is_ok());
        let other = spec::test_target("orders", "test", "gcp-us");
        let err = check_owner("bucket", "x", &ours, &other).unwrap_err();
        assert!(err.message().contains("belongs to app `orders`, env `prod`"), "{err}");
        assert!(check_owner("bucket", "x", &HashMap::new(), &t).unwrap_err().message().contains("not managed by rondine"));
        let from_description = labels_in_description(&Labels::of(&t).description("runtime"));
        assert!(check_owner("service account", "x", &from_description, &t).is_ok());
    }

    #[test]
    fn subscription_bodies() {
        let push = PushTarget {
            endpoint: "https://svc-1.us-central1.run.app/_rondine/events/queue/render-invoice".into(),
            service_account: "ev@p.iam.gserviceaccount.com".into(),
            audience: "https://svc-1.us-central1.run.app".into(),
        };
        let s = SubscriptionSpec::queue("projects/p/subscriptions/s", "projects/p/topics/t", "projects/p/topics/t-dlq", 3, Some(push));
        let b = s.body();
        assert_eq!(b["deadLetterPolicy"]["maxDeliveryAttempts"], 5, "Pub/Sub's minimum; the service dead-letters at 3 itself");
        assert_eq!(b["pushConfig"]["oidcToken"]["audience"], "https://svc-1.us-central1.run.app");
        assert_eq!(b["expirationPolicy"], json!({}), "never expires");
        assert!(s.differences(&b).is_empty());
        let mut changed = b.clone();
        changed["deadLetterPolicy"]["maxDeliveryAttempts"] = json!(7);
        changed["pushConfig"] = json!({});
        assert_eq!(s.differences(&changed), ["pushConfig", "deadLetterPolicy"]);
        assert_eq!(SubscriptionSpec::queue("s", "t", "d", 500, None).body()["deadLetterPolicy"]["maxDeliveryAttempts"], 100);
        assert!(SubscriptionSpec::dead_letters("s", "t").body().get("deadLetterPolicy").is_none());
    }
}

//! What the Worker script declares: bindings, the Durable Object migration, queue
//! consumers and cron triggers. The same description produces the upload metadata for the
//! Cloudflare API and a `wrangler.toml` for local development and emulator tests.

use super::spec::{ManifestSpec, Names, TargetSpec};
use crate::bindings::{
    bucket_binding, queue_binding, Bindings, QueueBinding, CHANGES_BINDING, DOCS_BINDING, INDEX_BINDING, JOBS_BINDING, JOB_CLASS, PARTITION_CLASS,
    PIECES_BINDING, PIECE_CLASS,
};
use crate::cron::to_cloudflare_cron;
use rondine::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

/// The Durable Object migration that creates the partition class with SQLite storage.
pub const MIGRATION_TAG: &str = "rondine-v1";
/// The one after it, for apps with jobs: it adds the class of their containers. An app keeps it from then on.
pub const JOBS_TAG: &str = "rondine-v2-jobs";
/// For apps with pieces of fan-outs, without jobs and with them.
pub const PIECES_TAG: &str = "rondine-v2-pieces";
pub const JOBS_AND_PIECES_TAG: &str = "rondine-v3-jobs-pieces";
/// The migration `down --delete-data` applies before deleting the script: it deletes the
/// class and with it every partition's data.
pub const DELETED_TAG: &str = "rondine-deleted";
/// Plain-text binding that marks a script as rondine's: app, env, target, code and
/// configuration hashes. It plays the role tags play on other clouds.
pub const DEPLOYMENT_VAR: &str = "RONDINE_DEPLOYMENT";
/// Compatibility date of every script rondine uploads.
pub const COMPATIBILITY_DATE: &str = "2026-11-01";
/// Batch settings of every queue consumer.
pub const CONSUMER_BATCH_SIZE: u32 = 10;
pub const CONSUMER_MAX_WAIT_MS: u32 = 1000;
/// Retries of change-feed wake-ups. They carry no data (the outbox does), so they have no
/// dead-letter queue; the partition's alarm re-sends them.
pub const CHANGES_MAX_RETRIES: u32 = 10;

/// One binding of the script, in the Cloudflare API's metadata format.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ScriptBinding {
    PlainText { name: String, text: String },
    DurableObjectNamespace { name: String, class_name: String },
    D1 { name: String, database_id: String },
    R2Bucket { name: String, bucket_name: String },
    Queue { name: String, queue_name: String },
    /// Another Worker of the same account.
    Service { name: String, service: String },
    /// Workers AI.
    Ai { name: String },
    /// Email Sending, only from these addresses.
    SendEmail { name: String, allowed_sender_addresses: Vec<String> },
}

impl ScriptBinding {
    pub fn name(&self) -> &str {
        match self {
            ScriptBinding::PlainText { name, .. }
            | ScriptBinding::DurableObjectNamespace { name, .. }
            | ScriptBinding::D1 { name, .. }
            | ScriptBinding::R2Bucket { name, .. }
            | ScriptBinding::Queue { name, .. }
            | ScriptBinding::Service { name, .. }
            | ScriptBinding::Ai { name }
            | ScriptBinding::SendEmail { name, .. } => name,
        }
    }
}

/// The ownership marker stored in [`DEPLOYMENT_VAR`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Deployment {
    pub app: String,
    pub env: String,
    pub target: String,
    /// Hash of the uploaded bundle (`parked` after `down`).
    pub code: String,
    /// Hash of the other bindings, to notice configuration drift.
    #[serde(default)]
    pub config: String,
    /// The data lock: `down` refuses to delete data. Survives a plain `down`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub locked: bool,
    /// The Custom Domain, so that the next deployment can remove it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain: Option<String>,
    /// The addresses whose emails lead here, so that the next deployment can remove their rules.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mail: Vec<String>,
}

impl Deployment {
    pub fn parse(text: &str) -> Option<Self> {
        serde_json::from_str(text).ok()
    }

    /// Errors unless this marker names exactly this app, env and target.
    pub fn check(&self, t: &TargetSpec, script: &str) -> Result<()> {
        if self.app == t.app && self.env == t.env && self.target == t.target {
            Ok(())
        } else {
            Err(Error::conflict(format!(
                "Worker `{script}` belongs to app `{}`, env `{}`, target `{}`; refusing to touch it",
                self.app, self.env, self.target
            )))
        }
    }
}

/// Errors if a script with our name exists without a rondine marker, or with another's.
pub fn check_owner(t: &TargetSpec, script: &str, marker: Option<&str>) -> Result<Deployment> {
    match marker.and_then(Deployment::parse) {
        Some(d) => d.check(t, script).map(|_| d),
        None => Err(Error::conflict(format!("Worker `{script}` exists but is not managed by rondine; refusing to touch it"))),
    }
}

/// Schedules this target runs (`once_globally` ones only on the leader).
pub fn schedule_names(t: &TargetSpec, m: &ManifestSpec) -> BTreeSet<String> {
    m.schedules.iter().filter(|s| s.run == "every_region" || t.leader).map(|s| s.name.clone()).collect()
}

/// Cron Trigger expressions of this target, converted and deduplicated.
pub fn crons(t: &TargetSpec, m: &ManifestSpec) -> Result<Vec<String>> {
    let names = schedule_names(t, m);
    let mut out: Vec<String> = m
        .schedules
        .iter()
        .filter(|s| names.contains(&s.name))
        .map(|s| to_cloudflare_cron(&s.cron))
        .collect::<Result<_>>()?;
    out.sort();
    out.dedup();
    Ok(out)
}

/// The workers.dev URL of a script.
pub fn workers_dev_url(script: &str, subdomain: &str) -> String {
    format!("https://{script}.{subdomain}.workers.dev")
}

/// The `RONDINE_BINDINGS` document of a target.
pub fn runtime_bindings(t: &TargetSpec, m: &ManifestSpec, public_url: Option<String>) -> Bindings {
    let n = Names::new(t);
    let mut b = Bindings::new(&t.target, &t.target);
    if m.has_indexes() {
        b.index = Some(INDEX_BINDING.to_owned());
    }
    for bucket in &m.buckets {
        b.buckets.insert(bucket.name.clone(), bucket_binding(&bucket.name));
    }
    for h in &m.upload_handlers {
        b.upload_buckets.insert(n.bucket(&h.bucket), h.bucket.clone());
    }
    for q in &m.queues {
        b.queues.insert(q.name.clone(), QueueBinding { binding: queue_binding(&q.name), name: n.queue(&q.name) });
    }
    if !m.change_handlers.is_empty() {
        b.changes = Some(QueueBinding { binding: CHANGES_BINDING.to_owned(), name: n.changes_queue() });
        b.change_tables = Some(m.change_tables().into_iter().collect());
    }
    b.schedules = Some(schedule_names(t, m));
    b.public_url = t.public_url.clone().or(public_url);
    b
}

/// Every binding of the script except secrets (which are set separately and kept across
/// uploads) and the marker. `index_db` is the D1 database id.
fn service_binding(app: &str) -> String {
    format!("APP_{}", app.to_uppercase().replace('-', "_"))
}

pub fn config_bindings(t: &TargetSpec, m: &ManifestSpec, index_db: Option<&str>, public_url: Option<String>) -> Result<Vec<ScriptBinding>> {
    let n = Names::new(t);
    let rb = runtime_bindings(t, m, public_url);
    let mut out = vec![
        ScriptBinding::PlainText { name: crate::bindings::BINDINGS_VAR.into(), text: rb.to_json() },
        ScriptBinding::DurableObjectNamespace { name: DOCS_BINDING.into(), class_name: PARTITION_CLASS.into() },
    ];
    if !m.jobs.is_empty() {
        out.push(ScriptBinding::DurableObjectNamespace { name: JOBS_BINDING.into(), class_name: JOB_CLASS.into() });
    }
    if !m.pieces.is_empty() {
        out.push(ScriptBinding::DurableObjectNamespace { name: PIECES_BINDING.into(), class_name: PIECE_CLASS.into() });
    }
    if let Some(index) = &rb.index {
        let id = index_db.ok_or_else(|| Error::internal("the D1 index database has no id yet"))?;
        out.push(ScriptBinding::D1 { name: index.clone(), database_id: id.to_owned() });
    }
    for b in &m.buckets {
        out.push(ScriptBinding::R2Bucket { name: bucket_binding(&b.name), bucket_name: n.bucket(&b.name) });
    }
    for q in &m.queues {
        out.push(ScriptBinding::Queue { name: queue_binding(&q.name), queue_name: n.queue(&q.name) });
    }
    if let Some(c) = &rb.changes {
        out.push(ScriptBinding::Queue { name: c.binding.clone(), queue_name: c.name.clone() });
    }
    for v in &m.vars {
        if let Some(value) = t.vars.get(&v.name).or(v.default.as_ref()) {
            out.push(ScriptBinding::PlainText { name: v.name.clone(), text: value.clone() });
        }
    }
    for (app, at) in t.deployed_callees(&m.calls) {
        out.push(ScriptBinding::Service { name: service_binding(&app), service: Names::new(&at).script() });
    }
    if let Some(text) = rondine::calls::addresses(&m.calls, &t.callees, |app, _| format!("service:{}", service_binding(app))) {
        out.push(ScriptBinding::PlainText { name: rondine::calls::CALLS_VAR.into(), text });
    }
    if uses_workers_ai(t, m) {
        out.push(ScriptBinding::Ai { name: crate::bindings::AI_BINDING.into() });
    }
    let senders = m.senders(&t.vars);
    if !senders.is_empty() {
        out.push(ScriptBinding::SendEmail { name: crate::bindings::EMAIL_BINDING.into(), allowed_sender_addresses: senders });
    }
    for name in rondine::log::SETTINGS {
        if let Some(value) = t.vars.get(name) {
            out.push(ScriptBinding::PlainText { name: name.into(), text: value.clone() });
        }
    }
    if t.private {
        out.push(ScriptBinding::PlainText { name: rondine::calls::PRIVATE_VAR.into(), text: "1".into() });
    }
    if let Some(a) = &t.assets {
        out.push(ScriptBinding::PlainText { name: rondine::assets::ASSETS_VAR.into(), text: a.id.clone() });
    }
    if !t.allowed_origins.is_empty() {
        out.push(ScriptBinding::PlainText { name: rondine::cors::ALLOWED_ORIGINS_VAR.into(), text: t.allowed_origins.join(" ") });
    }
    Ok(out)
}

/// Whether this target chose a model of Workers AI.
fn uses_workers_ai(t: &TargetSpec, m: &ManifestSpec) -> bool {
    m.models.iter().any(|model| {
        let default = m.vars.iter().find(|v| v.name == model.var).and_then(|v| v.default.as_ref());
        let setting = t.vars.get(&model.var).or(default);
        setting.is_some_and(|s| rondine::hosted::chosen(s).any(|h| h.service == "workers-ai"))
    })
}

/// Hash of a binding list (configuration drift detection).
pub fn config_hash(bindings: &[ScriptBinding]) -> String {
    let digest = Sha256::digest(serde_json::to_vec(bindings).expect("bindings serialize"));
    digest.iter().take(8).map(|b| format!("{b:02x}")).collect()
}

/// The marker binding for a deployment.
pub fn marker(t: &TargetSpec, code: &str, config: &str, locked: bool) -> ScriptBinding {
    let domain = t.domain.clone().filter(|_| !["parked", "deleted"].contains(&code));
    let d = Deployment { app: t.app.clone(), env: t.env.clone(), target: t.target.clone(), code: code.to_owned(), config: config.to_owned(), locked, domain, mail: Vec::new() };
    ScriptBinding::PlainText { name: DEPLOYMENT_VAR.into(), text: serde_json::to_string(&d).expect("marker serializes") }
}

/// The marker of an app that receives emails at these addresses.
pub(super) fn marker_with_mail(t: &TargetSpec, code: &str, config: &str, locked: bool, mail: Vec<String>) -> ScriptBinding {
    let mut m = marker(t, code, config, locked);
    if let ScriptBinding::PlainText { text, .. } = &mut m {
        if let Some(mut d) = Deployment::parse(text).filter(|_| !mail.is_empty()) {
            d.mail = mail;
            *text = serde_json::to_string(&d).expect("marker serializes");
        }
    }
    m
}

/// The Durable Object classes a script has with a migration tag of Rondine's.
fn classes_of(tag: &str) -> Option<Vec<&'static str>> {
    Some(match tag {
        MIGRATION_TAG => vec![PARTITION_CLASS],
        JOBS_TAG => vec![PARTITION_CLASS, JOB_CLASS],
        PIECES_TAG => vec![PARTITION_CLASS, PIECE_CLASS],
        JOBS_AND_PIECES_TAG => vec![PARTITION_CLASS, JOB_CLASS, PIECE_CLASS],
        _ => return None,
    })
}

/// Whether the script has the class for jobs, now or from before.
pub fn had_jobs(tag: Option<&str>) -> bool {
    matches!(tag, Some(JOBS_TAG | JOBS_AND_PIECES_TAG))
}

/// The migration to send with an upload, given the script's current migration tag and whether the app has jobs
/// and pieces of fan-outs. A class that is no longer needed stays: it holds nothing and costs nothing.
pub fn migrations_for(current: Option<&str>, jobs: bool, pieces: bool) -> Result<Option<Value>> {
    let current = current.filter(|t| !t.is_empty());
    let have = match current {
        None => Vec::new(),
        Some(tag) => classes_of(tag).ok_or_else(|| {
            Error::conflict(format!("the Worker has Durable Object migration `{tag}`, which rondine did not write; refusing to continue"))
        })?,
    };
    let new_tag = match (jobs || have.contains(&JOB_CLASS), pieces || have.contains(&PIECE_CLASS)) {
        (false, false) => MIGRATION_TAG,
        (true, false) => JOBS_TAG,
        (false, true) => PIECES_TAG,
        (true, true) => JOBS_AND_PIECES_TAG,
    };
    if current == Some(new_tag) {
        return Ok(None);
    }
    let new: Vec<&str> = classes_of(new_tag).unwrap_or_default().into_iter().filter(|c| !have.contains(c)).collect();
    let mut migration = json!({ "new_tag": new_tag, "steps": [{ "new_sqlite_classes": new }] });
    if let Some(old) = current {
        migration["old_tag"] = json!(old);
    }
    Ok(Some(migration))
}

/// The migration that deletes the classes of a script with the tag `current` (and every partition's data).
/// `None` if there is nothing of Rondine's to delete.
pub fn delete_migration(current: Option<&str>) -> Option<Value> {
    let classes = classes_of(current?)?;
    Some(json!({ "old_tag": current, "new_tag": DELETED_TAG, "steps": [{ "deleted_classes": classes }] }))
}

/// Upload metadata. Secrets set with the secrets API survive uploads (`keep_bindings`).
pub fn metadata(main_module: &str, bindings: &[ScriptBinding], migrations: Option<Value>) -> Value {
    let mut m = json!({
        "main_module": main_module,
        "compatibility_date": COMPATIBILITY_DATE,
        // otherwise `ctx.fetch` can't reach another Worker on the same zone, such as `workers.dev` (error 1042), and goes
        // around the security rules of that zone
        "compatibility_flags": ["global_fetch_strictly_public"],
        "bindings": bindings,
        "keep_bindings": ["secret_text", "secret_key"],
        // Rondine writes a line per request itself, so Cloudflare's own would only cost twice
        "observability": { "enabled": true, "logs": { "enabled": true, "invocation_logs": false } },
    });
    if let Some(mig) = migrations {
        m["migrations"] = mig;
    }
    m
}

/// A queue consumer of the script.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerSpec {
    pub queue: String,
    pub max_retries: u32,
    pub dead_letter_queue: Option<String>,
}

impl ConsumerSpec {
    /// Body of the Queues API `consumers` endpoints.
    pub fn api_body(&self, script: &str) -> Value {
        let mut v = json!({
            "script_name": script,
            "type": "worker",
            "settings": {
                "batch_size": CONSUMER_BATCH_SIZE,
                "max_retries": self.max_retries,
                "max_wait_time_ms": CONSUMER_MAX_WAIT_MS,
            },
        });
        if let Some(d) = &self.dead_letter_queue {
            v["dead_letter_queue"] = json!(d);
        }
        v
    }
}

/// Consumers: every consumed app queue (`max_retries = max_attempts - 1`, with its DLQ),
/// and the change-feed queue.
pub fn consumers(t: &TargetSpec, m: &ManifestSpec) -> Vec<ConsumerSpec> {
    let n = Names::new(t);
    let mut out: Vec<ConsumerSpec> = m
        .consumed_queues()
        .into_iter()
        .map(|q| ConsumerSpec {
            queue: n.queue(&q.name),
            max_retries: q.max_attempts.saturating_sub(1).min(100),
            dead_letter_queue: Some(n.dead_letter_queue(&q.name)),
        })
        .collect();
    if !m.change_handlers.is_empty() {
        out.push(ConsumerSpec { queue: n.changes_queue(), max_retries: CHANGES_MAX_RETRIES, dead_letter_queue: None });
    }
    out
}

/// Queues the target needs: app queues, their dead-letter queues, the change-feed queue.
pub fn queue_names(t: &TargetSpec, m: &ManifestSpec) -> Vec<String> {
    let n = Names::new(t);
    let mut out = Vec::new();
    for q in &m.queues {
        out.push(n.queue(&q.name));
        out.push(n.dead_letter_queue(&q.name));
    }
    if !m.change_handlers.is_empty() {
        out.push(n.changes_queue());
    }
    out
}

/// A script that keeps the classes (and so all documents) but runs no app code.
/// `down` without `--delete-data` uploads it.
pub const PARKED_SCRIPT: &str = "// uploaded by `rondine down`: the app is stopped, its data is kept\n\
export class RondinePartition {\n\
  constructor(state, env) {}\n\
  async fetch() { return new Response(\"stopped by rondine down\", { status: 503 }); }\n\
  async alarm() {}\n\
}\n\
export class RondineJob {\n\
  constructor(state, env) {}\n\
  async fetch() { return new Response(\"stopped by rondine down\", { status: 503 }); }\n\
  async alarm() {}\n\
}\n\
export class RondinePiece {\n\
  constructor(state, env) {}\n\
  async fetch() { return new Response(\"stopped by rondine down\", { status: 503 }); }\n\
}\n\
export default { async fetch() { return new Response(\"stopped by rondine down\", { status: 503 }); } };\n";

/// A script without the partition class, uploaded with [`delete_migration`].
pub const EMPTY_SCRIPT: &str = "export default { async fetch() { return new Response(\"deleted\", { status: 410 }); } };\n";

fn toml_str(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if c.is_control() => out.push_str(&format!("\\u{:04X}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// A `wrangler.toml` with the same bindings, consumers and crons, for `wrangler dev`
/// (local workerd) and emulator tests. `main` is the built module. Secrets are not in it;
/// put them in `.dev.vars`.
pub fn wrangler_toml(t: &TargetSpec, m: &ManifestSpec, main: &str, public_url: Option<String>) -> Result<String> {
    let n = Names::new(t);
    let local_db_id = "00000000-0000-4000-8000-000000000000";
    let mut s = format!(
        "# generated by rondine-cloudflare; do not edit\nname = {}\nmain = {}\ncompatibility_date = {}\n\n",
        toml_str(&n.script()),
        toml_str(main),
        toml_str(COMPATIBILITY_DATE)
    );
    let bindings = config_bindings(t, m, Some(local_db_id), public_url)?;
    s.push_str("[vars]\n");
    for b in &bindings {
        if let ScriptBinding::PlainText { name, text } = b {
            s.push_str(&format!("{name} = {}\n", toml_str(text)));
        }
    }
    for b in &bindings {
        match b {
            ScriptBinding::PlainText { .. } => {}
            ScriptBinding::Service { name, service } => {
                s.push_str(&format!("\n[[services]]\nbinding = {}\nservice = {}\n", toml_str(name), toml_str(service)))
            }
            ScriptBinding::Ai { name } => s.push_str(&format!("\n[ai]\nbinding = {}\n", toml_str(name))),
            ScriptBinding::SendEmail { name, allowed_sender_addresses } => {
                let from: Vec<String> = allowed_sender_addresses.iter().map(|a| toml_str(a)).collect();
                s.push_str(&format!("\n[[send_email]]\nname = {}\nallowed_sender_addresses = [{}]\n", toml_str(name), from.join(", ")))
            }
            ScriptBinding::DurableObjectNamespace { name, class_name } => s.push_str(&format!(
                "\n[[durable_objects.bindings]]\nname = {}\nclass_name = {}\n\n[[migrations]]\ntag = {}\nnew_sqlite_classes = [{}]\n",
                toml_str(name),
                toml_str(class_name),
                toml_str(match class_name.as_str() {
                    JOB_CLASS => JOBS_TAG,
                    PIECE_CLASS => PIECES_TAG,
                    _ => MIGRATION_TAG,
                }),
                toml_str(class_name)
            )),
            ScriptBinding::D1 { name, database_id } => s.push_str(&format!(
                "\n[[d1_databases]]\nbinding = {}\ndatabase_name = {}\ndatabase_id = {}\n",
                toml_str(name),
                toml_str(&n.index_db()),
                toml_str(database_id)
            )),
            ScriptBinding::R2Bucket { name, bucket_name } => s.push_str(&format!(
                "\n[[r2_buckets]]\nbinding = {}\nbucket_name = {}\n",
                toml_str(name),
                toml_str(bucket_name)
            )),
            ScriptBinding::Queue { name, queue_name } => s.push_str(&format!(
                "\n[[queues.producers]]\nbinding = {}\nqueue = {}\n",
                toml_str(name),
                toml_str(queue_name)
            )),
        }
    }
    for c in consumers(t, m) {
        s.push_str(&format!(
            "\n[[queues.consumers]]\nqueue = {}\nmax_batch_size = {CONSUMER_BATCH_SIZE}\nmax_batch_timeout = {}\nmax_retries = {}\n",
            toml_str(&c.queue),
            CONSUMER_MAX_WAIT_MS.div_ceil(1000),
            c.max_retries
        ));
        if let Some(d) = &c.dead_letter_queue {
            s.push_str(&format!("dead_letter_queue = {}\n", toml_str(d)));
        }
    }
    let crons = crons(t, m)?;
    if !crons.is_empty() {
        let list: Vec<String> = crons.iter().map(|c| toml_str(c)).collect();
        s.push_str(&format!("\n[triggers]\ncrons = [{}]\n", list.join(", ")));
    }
    Ok(s)
}

#[cfg(test)]
pub(crate) fn sample_manifest() -> ManifestSpec {
    ManifestSpec::from_json(&json!({
        "app": "orders",
        "tables": [
            { "name": "orders", "indexes": [{ "name": "by_status" }] },
            { "name": "customers", "indexes": [] }
        ],
        "buckets": [{ "name": "invoices" }],
        "queues": [{ "name": "render-invoice", "max_attempts": 5 }, { "name": "unused", "max_attempts": 1 }],
        "change_handlers": [{ "table": "orders" }],
        "message_handlers": [{ "queue": "render-invoice" }],
        "schedules": [
            { "name": "nightly", "cron": "0 3 * * *", "run": "once_globally" },
            { "name": "weekdays", "cron": "*/15 9-17 * * 1-5", "run": "every_region" },
            { "name": "also_nightly", "cron": "0 3 * * *", "run": "every_region" }
        ],
        "vars": [{ "name": "GREETING", "default": "hello" }, { "name": "REQUIRED", "default": null }],
        "secrets": [{ "name": "STRIPE_KEY" }]
    }))
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::super::spec::sample_target;
    use super::*;

    #[test]
    fn calls_use_service_bindings() {
        let mut t = super::super::spec::sample_target();
        let mut m = sample_manifest();
        m.calls = vec!["pdf-maker".into(), "rates".into()];
        t.private = true;
        t.callees.insert("rates".into(), rondine::calls::Callee { url: Some("https://rates.example.com".into()), ..Default::default() });
        let b = serde_json::to_value(config_bindings(&t, &m, Some("db"), None).unwrap()).unwrap();
        let find = |name: &str| b.as_array().unwrap().iter().find(|b| b["name"] == name).cloned().unwrap_or_default();
        assert_eq!(find("APP_PDF_MAKER"), json!({ "type": "service", "name": "APP_PDF_MAKER", "service": "pdf-maker-prod-edge" }));
        assert!(find("APP_RATES").is_null());
        assert_eq!(find("RONDINE_CALLS")["text"], r#"{"pdf-maker":"service:APP_PDF_MAKER","rates":"https://rates.example.com"}"#);
        assert_eq!(find("RONDINE_PRIVATE")["text"], "1");
    }

    #[test]
    fn workers_ai_is_bound_only_if_a_model_needs_it() {
        let (mut t, mut m) = (sample_target(), sample_manifest());
        let bound = |t: &TargetSpec, m: &ManifestSpec| {
            let b = serde_json::to_value(config_bindings(t, m, Some("db"), None).unwrap()).unwrap();
            b.as_array().unwrap().contains(&json!({ "type": "ai", "name": "RONDINE_AI" }))
        };
        assert!(!bound(&t, &m));
        m.models.push(super::super::spec::ModelSpec { var: "MODEL_ASSISTANT".into() });
        m.vars.push(super::super::spec::VarSpec { name: "MODEL_ASSISTANT".into(), default: Some("anthropic:claude-opus-5-6".into()) });
        assert!(!bound(&t, &m));
        t.vars.insert("MODEL_ASSISTANT".into(), "workers-ai:@cf/a/b".into());
        assert!(bound(&t, &m));
        assert!(wrangler_toml(&t, &m, "x.js", None).unwrap().contains("[ai]\nbinding = \"RONDINE_AI\""));
    }

    #[test]
    fn the_email_binding_only_allows_the_chosen_senders() {
        let (mut t, mut m) = (sample_target(), sample_manifest());
        m.emails.push(super::super::spec::EmailSpec { var: "EMAIL_RECEIPTS".into() });
        m.vars.push(super::super::spec::VarSpec { name: "EMAIL_RECEIPTS".into(), default: Some("local".into()) });
        let toml = |t: &TargetSpec| wrangler_toml(t, &m, "x.js", None).unwrap();
        assert!(!toml(&t).contains("send_email"));
        t.vars.insert("EMAIL_RECEIPTS".into(), "Acme <orders@acme.com>".into());
        assert!(toml(&t).contains("[[send_email]]\nname = \"RONDINE_EMAIL\"\nallowed_sender_addresses = [\"orders@acme.com\"]"));
        let b = serde_json::to_value(config_bindings(&t, &m, Some("db"), None).unwrap()).unwrap();
        assert!(b.as_array().unwrap().contains(&json!({ "type": "send_email", "name": "RONDINE_EMAIL", "allowed_sender_addresses": ["orders@acme.com"] })));
    }

    #[test]
    fn the_marker_carries_the_data_lock() {
        let t = super::super::spec::sample_target();
        let read = |locked| {
            let ScriptBinding::PlainText { text, .. } = marker(&t, "parked", "", locked) else { panic!() };
            (Deployment::parse(&text).unwrap().locked, text.contains("locked"))
        };
        assert_eq!(read(true), (true, true));
        assert_eq!(read(false), (false, false));
        // markers written by older versions
        assert!(!Deployment::parse(r#"{"app":"a","env":"e","target":"t","code":"c"}"#).unwrap().locked);
    }

    #[test]
    fn bindings_and_metadata() {
        let (t, m) = (sample_target(), sample_manifest());
        let b = config_bindings(&t, &m, Some("db-uuid"), Some("https://orders-prod-edge.acme.workers.dev".into())).unwrap();
        let names: Vec<&str> = b.iter().map(ScriptBinding::name).collect();
        assert_eq!(
            names,
            [
                "RONDINE_BINDINGS",
                "RONDINE_DOCS",
                "RONDINE_INDEX",
                "RONDINE_R2_INVOICES",
                "RONDINE_Q_RENDER_INVOICE",
                "RONDINE_Q_UNUSED",
                "RONDINE_CHANGES",
                "GREETING"
            ]
        );
        assert!(b.contains(&ScriptBinding::D1 { name: "RONDINE_INDEX".into(), database_id: "db-uuid".into() }));
        assert!(b.contains(&ScriptBinding::R2Bucket { name: "RONDINE_R2_INVOICES".into(), bucket_name: "orders-prod-edge-invoices".into() }));
        let ScriptBinding::PlainText { text, .. } = &b[0] else { panic!() };
        let rb = Bindings::from_json(text).unwrap();
        assert_eq!(rb.region, "edge");
        assert_eq!(rb.queue("render-invoice").unwrap().name, "orders-prod-edge-render-invoice");
        assert!(rb.feeds_changes("orders") && !rb.feeds_changes("customers"));
        assert!(rb.runs_schedule("nightly") && rb.public_url.is_some());

        let meta = metadata("index.js", &b, migrations_for(None, false, false).unwrap());
        assert_eq!(meta["main_module"], "index.js");
        assert_eq!(meta["bindings"][1], json!({ "type": "durable_object_namespace", "name": "RONDINE_DOCS", "class_name": "RondinePartition" }));
        assert_eq!(meta["bindings"][2], json!({ "type": "d1", "name": "RONDINE_INDEX", "database_id": "db-uuid" }));
        assert_eq!(meta["bindings"][4], json!({ "type": "queue", "name": "RONDINE_Q_RENDER_INVOICE", "queue_name": "orders-prod-edge-render-invoice" }));
        assert_eq!(meta["migrations"]["steps"][0]["new_sqlite_classes"][0], "RondinePartition");
        assert_eq!(meta["keep_bindings"][0], "secret_text");
        assert_eq!(meta["compatibility_flags"], json!(["global_fetch_strictly_public"]));
        assert!(config_bindings(&t, &m, None, None).is_err(), "indexes need the D1 id");

        let who = (rondine::sign_in::SIGN_IN_VAR.to_owned(), "who".to_owned());
        let t = TargetSpec { vars: [who.clone()].into(), ..t };
        let b = config_bindings(&t, &m, Some("db-uuid"), None).unwrap();
        assert!(b.contains(&ScriptBinding::PlainText { name: who.0, text: who.1 }), "who signs users in reaches the Worker");
    }

    #[test]
    fn migrations() {
        let classes = |current, jobs| migrations_for(current, jobs, false).unwrap().map(|m| m["steps"][0]["new_sqlite_classes"].clone());
        assert_eq!(classes(None, false), Some(json!([PARTITION_CLASS])));
        assert_eq!(classes(None, true), Some(json!([PARTITION_CLASS, JOB_CLASS])));
        assert_eq!(classes(Some(MIGRATION_TAG), false), None);
        assert_eq!(classes(Some(MIGRATION_TAG), true), Some(json!([JOB_CLASS])), "an app that gets its first job");
        assert_eq!(classes(Some(JOBS_TAG), true), None);
        assert_eq!(classes(Some(JOBS_TAG), false), None, "an app without jobs again");
        assert_eq!(migrations_for(Some("v1"), false, false).unwrap_err().kind(), rondine::ErrorKind::Conflict);
        let gone = |tag| delete_migration(Some(tag)).map(|m| (m["old_tag"].clone(), m["steps"][0]["deleted_classes"].clone()));
        assert_eq!(gone(MIGRATION_TAG), Some((json!(MIGRATION_TAG), json!([PARTITION_CLASS]))));
        assert_eq!(gone(JOBS_TAG), Some((json!(JOBS_TAG), json!([PARTITION_CLASS, JOB_CLASS]))));
        assert!(delete_migration(Some(DELETED_TAG)).is_none() && delete_migration(None).is_none());
        // every way to come to a new class, from every version that is deployed somewhere
        let with_pieces = |current, jobs| migrations_for(current, jobs, true).unwrap().map(|m| (m["new_tag"].clone(), m["steps"][0]["new_sqlite_classes"].clone()));
        assert_eq!(with_pieces(None, false), Some((json!(PIECES_TAG), json!([PARTITION_CLASS, PIECE_CLASS]))));
        assert_eq!(with_pieces(None, true), Some((json!(JOBS_AND_PIECES_TAG), json!([PARTITION_CLASS, JOB_CLASS, PIECE_CLASS]))));
        assert_eq!(with_pieces(Some(MIGRATION_TAG), false), Some((json!(PIECES_TAG), json!([PIECE_CLASS]))));
        assert_eq!(with_pieces(Some(MIGRATION_TAG), true), Some((json!(JOBS_AND_PIECES_TAG), json!([JOB_CLASS, PIECE_CLASS]))));
        assert_eq!(with_pieces(Some(JOBS_TAG), false), Some((json!(JOBS_AND_PIECES_TAG), json!([PIECE_CLASS]))), "the class for jobs stays");
        assert_eq!(with_pieces(Some(PIECES_TAG), false), None);
        assert_eq!(classes(Some(PIECES_TAG), true), Some(json!([JOB_CLASS])));
        assert_eq!(classes(Some(JOBS_AND_PIECES_TAG), false), None);
        assert_eq!(gone(JOBS_AND_PIECES_TAG), Some((json!(JOBS_AND_PIECES_TAG), json!([PARTITION_CLASS, JOB_CLASS, PIECE_CLASS]))));
        assert!([JOBS_TAG, JOBS_AND_PIECES_TAG].iter().all(|t| had_jobs(Some(t))) && !had_jobs(Some(PIECES_TAG)) && !had_jobs(None));
        assert!([PARTITION_CLASS, JOB_CLASS, PIECE_CLASS].iter().all(|c| PARKED_SCRIPT.contains(&format!("export class {c} "))));
    }

    #[test]
    fn crons_consumers_and_leaders() {
        let (mut t, m) = (sample_target(), sample_manifest());
        assert_eq!(crons(&t, &m).unwrap(), ["*/15 9-17 * * MON,TUE,WED,THU,FRI", "0 3 * * *"]);
        t.leader = false;
        assert!(!schedule_names(&t, &m).contains("nightly"));
        assert_eq!(crons(&t, &m).unwrap().len(), 2, "also_nightly still needs 0 3 * * *");
        let c = consumers(&t, &m);
        assert_eq!(c.len(), 2, "unused has no consumer");
        assert_eq!(c[0].max_retries, 4);
        assert_eq!(c[0].dead_letter_queue.as_deref(), Some("orders-prod-edge-render-invoice-dlq"));
        assert_eq!(c[1].queue, "orders-prod-edge--changes");
        assert_eq!(c[0].api_body("s")["dead_letter_queue"], "orders-prod-edge-render-invoice-dlq");
        assert!(c[1].api_body("s").get("dead_letter_queue").is_none());
        assert_eq!(queue_names(&t, &m).len(), 5);
    }

    #[test]
    fn ownership() {
        let t = sample_target();
        let b = config_bindings(&t, &sample_manifest(), Some("x"), None).unwrap();
        let ScriptBinding::PlainText { text, .. } = marker(&t, "abc", &config_hash(&b), false) else { panic!() };
        let d = check_owner(&t, "orders-prod-edge", Some(&text)).unwrap();
        assert_eq!(d.code, "abc");
        let mut other = t.clone();
        other.env = "staging".into();
        assert!(check_owner(&other, "orders-prod-edge", Some(&text)).unwrap_err().message().contains("env `prod`"));
        assert_eq!(check_owner(&t, "x", None).unwrap_err().kind(), rondine::ErrorKind::Conflict);
        assert!(check_owner(&t, "x", Some("not json")).is_err());
        assert_ne!(config_hash(&b), config_hash(&b[1..]));
    }

    #[test]
    fn wrangler_config() {
        let toml = wrangler_toml(&sample_target(), &sample_manifest(), "build/index.js", None).unwrap();
        for needle in [
            "name = \"orders-prod-edge\"",
            "new_sqlite_classes = [\"RondinePartition\"]",
            "binding = \"RONDINE_INDEX\"",
            "bucket_name = \"orders-prod-edge-invoices\"",
            "queue = \"orders-prod-edge--changes\"",
            "max_retries = 4\ndead_letter_queue = \"orders-prod-edge-render-invoice-dlq\"",
            "crons = [\"*/15 9-17 * * MON,TUE,WED,THU,FRI\", \"0 3 * * *\"]",
            "GREETING = \"hello\"",
            "RONDINE_BINDINGS = \"{\\\"region\\\":\\\"edge\\\"",
        ] {
            assert!(toml.contains(needle), "missing {needle:?} in\n{toml}");
        }
        assert!(!toml.contains("REQUIRED"), "a variable without value is not bound");
    }
}

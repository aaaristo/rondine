//! Idempotent "ensure" steps the reconciler is built from. Each creates the resource if it
//! is missing and fixes what it can if it exists; it never deletes data. Every resource gets
//! the rondine ownership tags, which (with deterministic names) are the deployment state.

/// The function timeout: streaming responses and schedules run up to the portable 14 minutes.
pub const FUNCTION_TIMEOUT_SECS: i32 = 900;
/// Queue visibility timeout; Lambda requires at least the function timeout.
pub const QUEUE_VISIBILITY_SECS: i32 = 960;

use rondine::{Error, Result};

mod cron;
mod backup;
mod buckets;
pub mod domain;
pub mod email;
mod function;
mod jobs;
mod leftovers;
mod lock;
mod logs;
mod mail;
mod metrics;
mod permissions;
mod queues;
mod restore;
mod scaling;
mod schedules;
mod secrets;
mod spec;
mod tables;
mod target;
mod uploads;

pub use backup::uploads as ensure_uploads_expire;
pub use buckets::{bucket_cors, ensure_bucket, ensure_bucket_cors};
pub use cron::to_aws_cron;
pub use leftovers::{leftovers, Leftover, Leftovers};
pub use lock::data_locked;
pub use logs::{ensure_retention, logs, retention};
pub use mail::{ensure_mail_rule, receives_in, remove_mail_rule, rule_changes, MailRule};
pub use metrics::metrics;
pub use queues::ensure_queue;
pub use restore::{check_data, data_in_use, restore};
pub use secrets::{secret_set, secret_status, secret_value, SecretStatus};
pub use spec::{ManifestSpec, Names, TableSpec, TargetSpec, UploadHandlerSpec};
pub use tables::ensure_table;
pub use uploads::{ensure_upload_queue, ensure_upload_rules};
pub use target::{apply, down, operate, plan, status, Artifact, Change, Clients, Outputs, Plan, Status, Step};

use tables::wait_active;

/// Ownership tags: `rondine:app`, `rondine:env`, `rondine:target`, `rondine:resource`.
#[derive(Debug, Clone)]
pub struct Tags {
    pub app: String,
    pub env: String,
    pub target: String,
}

impl Tags {
    pub(crate) fn pairs(&self, resource: &str) -> Vec<(String, String)> {
        vec![
            ("rondine:app".into(), self.app.clone()),
            ("rondine:env".into(), self.env.clone()),
            ("rondine:target".into(), self.target.clone()),
            ("rondine:resource".into(), resource.to_owned()),
        ]
    }
}

pub(crate) fn err<E: std::fmt::Debug>(what: &str) -> impl Fn(E) -> Error + '_ {
    move |e| Error::unavailable(format!("{what}: {e:?}"))
}

pub(crate) fn build<T, E: std::fmt::Display>(r: std::result::Result<T, E>) -> Result<T> {
    r.map_err(|e| Error::internal(e.to_string()))
}

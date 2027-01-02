//! The manifest: every logical resource an app declares, as data.

use super::App;
use crate::blob::BucketDescriptor;
use crate::change::ChangeOrigin;
use crate::entity::TableDescriptor;
use crate::queue::QueueDescriptor;
use crate::schedule::RunPolicy;
use serde::Serialize;
use std::collections::BTreeMap;

/// What the generator and the CLI read: every logical resource the app declares.
#[derive(Debug, Clone, Serialize)]
pub struct Manifest {
    pub app: String,
    pub rondine_version: &'static str,
    pub endpoints: Vec<EndpointInfo>,
    pub tables: Vec<TableDescriptor>,
    pub buckets: Vec<BucketDescriptor>,
    pub queues: Vec<QueueDescriptor>,
    pub change_handlers: Vec<ChangeHandlerInfo>,
    pub message_handlers: Vec<MessageHandlerInfo>,
    pub upload_handlers: Vec<UploadHandlerInfo>,
    pub schedules: Vec<ScheduleInfo>,
    /// What it runs in a fan-out.
    pub pieces: Vec<PieceInfo>,
    pub vars: Vec<VarDescriptor>,
    pub secrets: Vec<SecretDescriptor>,
    pub jobs: Vec<crate::jobs::JobDescriptor>,
    /// Other apps this one calls.
    pub calls: Vec<&'static str>,
    pub models: Vec<crate::hosted::ModelInfo>,
    /// What it sends emails with.
    pub emails: Vec<crate::email::EmailInfo>,
    /// Where it receives emails.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub mailboxes: Vec<crate::mailbox::MailboxInfo>,
    /// The MCP servers it uses, without those that are added while it runs.
    pub mcp: Vec<&'static str>,
}

/// A configuration variable the app reads with `ctx.var(..)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VarDescriptor {
    pub name: &'static str,
    /// `None`: every environment must provide it.
    pub default: Option<&'static str>,
    /// Defaults for single clouds, which win over `default` there.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub on: BTreeMap<Cloud, &'static str>,
}

impl VarDescriptor {
    /// The default on a cloud; `None` for a local target.
    pub fn default_on(&self, cloud: Option<Cloud>) -> Option<&'static str> {
        cloud.and_then(|c| self.on.get(&c).copied()).or(self.default)
    }
}

/// A cloud, for [`App::var_on`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Cloud {
    Aws,
    Azure,
    Gcp,
    Cloudflare,
}

impl Cloud {
    pub const ALL: [Cloud; 4] = [Cloud::Aws, Cloud::Azure, Cloud::Gcp, Cloud::Cloudflare];

    /// As in a target's provider: `aws`, `azure`, `gcp` or `cloudflare`.
    pub fn name(self) -> &'static str {
        match self {
            Cloud::Aws => "aws",
            Cloud::Azure => "azure",
            Cloud::Gcp => "gcp",
            Cloud::Cloudflare => "cloudflare",
        }
    }
    /// The cloud of a target's provider; `None` for `local`.
    pub fn named(name: &str) -> Option<Cloud> {
        Self::ALL.into_iter().find(|c| c.name() == name)
    }
}

/// The default of a variable in a manifest as JSON, on a target of `provider`.
pub fn var_default<'a>(var: &'a serde_json::Value, provider: &str) -> Option<&'a str> {
    var["on"][provider].as_str().or(var["default"].as_str())
}

/// A manifest as JSON, in which the defaults of variables are those of `cloud`. For provisioners.
pub fn manifest_on(manifest: &serde_json::Value, cloud: Cloud) -> serde_json::Value {
    let mut manifest = manifest.clone();
    // `get_mut`, because an index would add what is missing
    for v in manifest.get_mut("vars").and_then(|v| v.as_array_mut()).into_iter().flatten() {
        if let Some(default) = v["on"][cloud.name()].as_str().map(str::to_owned) {
            v["default"] = default.into();
        }
    }
    manifest
}

/// A secret the app reads with `ctx.secret(..)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SecretDescriptor {
    pub name: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub struct EndpointInfo {
    pub name: &'static str,
    pub method: String,
    pub path: &'static str,
    /// Whether it takes a [`User`](crate::User).
    pub user: crate::sign_in::TakesUser,
    /// Whether others may use it as a tool.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool: Option<super::EndpointTool>,
}
#[derive(Debug, Clone, Serialize)]
pub struct ChangeHandlerInfo {
    pub name: &'static str,
    pub table: &'static str,
    pub origin: ChangeOrigin,
}
#[derive(Debug, Clone, Serialize)]
pub struct MessageHandlerInfo {
    pub name: &'static str,
    pub queue: &'static str,
}
#[derive(Debug, Clone, Serialize)]
pub struct UploadHandlerInfo {
    pub name: &'static str,
    pub bucket: &'static str,
    pub prefix: &'static str,
}
#[derive(Debug, Clone, Serialize)]
pub struct ScheduleInfo {
    pub name: &'static str,
    pub cron: String,
    pub run: RunPolicy,
}

#[derive(Debug, Clone, Serialize)]
pub struct PieceInfo {
    pub name: &'static str,
    /// Seconds.
    pub timeout: u64,
}

impl App {
    pub fn manifest(&self) -> Manifest {
        Manifest {
            app: self.name.clone(),
            rondine_version: env!("CARGO_PKG_VERSION"),
            endpoints: self
                .endpoints
                .iter()
                .map(|e| EndpointInfo { name: e.name, method: e.method.to_string(), path: e.path, user: e.user, tool: e.tool.clone() })
                .collect(),
            tables: self.tables.clone(),
            buckets: self.buckets.clone(),
            queues: self.queues.clone(),
            change_handlers: self
                .change_handlers
                .iter()
                .map(|h| ChangeHandlerInfo { name: h.name, table: h.table, origin: h.origin })
                .collect(),
            message_handlers: self
                .message_handlers
                .iter()
                .map(|h| MessageHandlerInfo { name: h.name, queue: h.queue.name })
                // the queue of new files is consumed like any other
                .chain((!self.upload_handlers.is_empty()).then_some(MessageHandlerInfo { name: "on_upload", queue: crate::arrivals::QUEUE }))
                .collect(),
            upload_handlers: self
                .upload_handlers
                .iter()
                .map(|h| UploadHandlerInfo { name: h.name, bucket: h.bucket, prefix: h.prefix })
                .collect(),
            schedules: self
                .schedules
                .iter()
                .map(|s| ScheduleInfo {
                    name: s.name,
                    cron: s.cron.as_ref().map(|c| c.expr().to_owned()).unwrap_or_default(),
                    run: s.run,
                })
                .collect(),
            pieces: self.pieces.iter().map(|p| PieceInfo { name: p.name, timeout: p.timeout.as_secs() }).collect(),
            vars: self.vars.clone(),
            secrets: self.secrets.clone(),
            jobs: self.jobs.iter().map(|j| j.info.clone()).collect(),
            calls: self.calls.clone(),
            models: self.models.clone(),
            emails: self.emails.clone(),
            mailboxes: self.mailboxes.clone(),
            mcp: self.mcp.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_manifest_gets_the_defaults_of_its_cloud() {
        let m = json!({ "vars": [{ "name": "A", "default": "1", "on": { "gcp": "2" } }, { "name": "B", "default": null }] });
        assert_eq!(manifest_on(&m, Cloud::Gcp)["vars"][0]["default"], "2");
        // nothing else changes, also in a manifest of an older version
        assert_eq!(manifest_on(&m, Cloud::Aws), m);
        assert_eq!(manifest_on(&json!({ "app": "x" }), Cloud::Aws), json!({ "app": "x" }));
        assert_eq!((var_default(&m["vars"][0], "gcp"), var_default(&m["vars"][0], "local"), var_default(&m["vars"][1], "gcp")), (Some("2"), Some("1"), None));
        // the names are those of the JSON
        assert!(Cloud::ALL.into_iter().all(|c| Cloud::named(c.name()) == Some(c) && json!(c) == c.name()));
    }
}

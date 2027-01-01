//! The manifest: every logical resource an app declares, as data.

use super::App;
use crate::blob::BucketDescriptor;
use crate::change::ChangeOrigin;
use crate::entity::TableDescriptor;
use crate::queue::QueueDescriptor;
use crate::schedule::RunPolicy;
use serde::Serialize;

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
    /// The MCP servers it uses, without those that are added while it runs.
    pub mcp: Vec<&'static str>,
}

/// A configuration variable the app reads with `ctx.var(..)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VarDescriptor {
    pub name: &'static str,
    /// `None`: every environment must provide it.
    pub default: Option<&'static str>,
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
            mcp: self.mcp.clone(),
        }
    }
}

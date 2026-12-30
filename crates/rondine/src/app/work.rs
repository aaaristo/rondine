//! What every piece of work has in common: its context, its telemetry and its line in the log.

use super::App;
use crate::ctx::Ctx;
use crate::error::Result;
use crate::http::{Body, RawResponse};
use crate::log::{Level, Line, Trace};
use crate::otel::Work;
use crate::time::Timestamp;
use crate::BoxFuture;

impl App {
    /// The context of one piece of work; it notices what the work does if telemetry or the log level
    /// asks for it.
    pub(crate) async fn work(&self, ctx: &Ctx, trace: Option<Trace>) -> Ctx {
        let otel = self.otel.config(&**ctx.platform()).map(|_| self.otel.clone());
        let mut ctx = ctx.for_work(trace, otel);
        ctx.pieces = Some(self.pieces.clone());
        let lines = ctx.logs(Level::Debug);
        if !lines && ctx.otel.is_none() {
            return ctx;
        }
        if !crate::watch::payloads(&**ctx.platform()) {
            return ctx.watched(lines, None);
        }
        match crate::watch::secrets(&**ctx.platform(), self.secrets.iter().map(|s| s.name)).await {
            Ok(secrets) => {
                // an encrypted field also comes in requests, by the same name
                let encrypted = self.tables.iter().flat_map(|t| t.encrypted);
                let fields: Vec<&'static str> = self.sensitive.iter().chain(encrypted).copied().collect();
                ctx.watched(true, Some(crate::watch::Hide::new(&fields, secrets)))
            }
            Err(e) => {
                crate::warn!(ctx, "contents are not logged: a secret could not be read, so it could not be hidden", error = e.message());
                ctx.watched(true, None)
            }
        }
    }

    /// Sends the telemetry that waits, if the environment has any (see [`crate::otel`]). Adapters call it
    /// when a piece of work is done. Never fails, and takes a few seconds at most.
    pub fn flush(&self, ctx: &Ctx) -> BoxFuture<'static, ()> {
        crate::otel::flush(self.otel.clone(), self.name.clone(), ctx.platform().clone())
    }

    /// Lets a streaming response send the telemetry with its end.
    pub fn flush_after_stream(&self, ctx: &Ctx, mut res: RawResponse) -> RawResponse {
        if self.otel.config(&**ctx.platform()).is_some() {
            res.body = match res.body {
                Body::Stream(s) => Body::Stream(s.then(self.flush(ctx))),
                full => full,
            };
        }
        res
    }

    /// Sends the telemetry before the response is complete: for targets that stop the process then.
    pub async fn flush_with(&self, ctx: &Ctx, res: RawResponse) -> RawResponse {
        if matches!(res.body, Body::Full(_)) {
            self.flush(ctx).await;
        }
        self.flush_after_stream(ctx, res)
    }
}

pub(super) fn elapsed(ctx: &Ctx, since: Timestamp) -> i64 {
    (ctx.now().as_millis() - since.as_millis()).max(0)
}

/// The line about a piece of work that isn't a request.
pub(super) fn finished(ctx: &Ctx, kind: &str, name: &str, started: Timestamp, done: &Result<()>, about: &[(&str, serde_json::Value)]) {
    if let Some(o) = &ctx.otel {
        let about = match kind {
            "message" => vec![("messaging.destination.name", name.to_owned()), ("messaging.operation.name", "process".to_owned())],
            "change" | "upload" | "piece" => vec![("rondine.handler", name.to_owned())],
            _ => vec![("rondine.schedule", name.to_owned())],
        };
        let error = done.as_ref().err().map(|e| (format!("{:?}", e.kind()), e.message().to_owned()));
        o.work(ctx, Work { name: format!("{kind} {name}"), kind, started, about, error });
    }
    let level = if done.is_ok() { Level::Info } else { Level::Error };
    if !ctx.logs(level) {
        return;
    }
    let mut line = Line::new(ctx, level, format!("{kind} {name}")).field("kind", kind).field("ok", &done.is_ok()).field("ms", &elapsed(ctx, started));
    for (k, v) in about {
        line = line.field(k, v);
    }
    if let Err(e) = done {
        line = line.field("error", e.message());
    }
    ctx.write(line);
}

//! Delivery of changes, queue messages and schedules to their handlers.

use super::work::finished;
use super::App;
use crate::change::{ChangeOrigin, RawChange};
use crate::ctx::Ctx;
use crate::error::{Error, ErrorKind, Result};
use crate::fan_out;
use crate::log::Trace;
use crate::queue::RawMessage;
use crate::schedule::Tick;
use crate::time::Timestamp;
use std::time::Duration;

impl App {
    /// Delivers a change to the matching change handlers. Writes made in other regions
    /// only reach handlers registered with `origin = any`.
    pub async fn handle_change(&self, ctx: &Ctx, change: RawChange) -> Result<()> {
        let trace = change.doc.meta.trace.as_deref().and_then(Trace::parse);
        let mut delivered = false;
        let local = change.doc.meta.origin == ctx.region();
        let mut first_err = None;
        for h in self.change_handlers.iter().filter(|h| h.table == change.table) {
            if h.origin == ChangeOrigin::Local && !local {
                continue;
            }
            // each handler is a piece of work of its own
            let ctx = &self.work(ctx, trace).await;
            if let Some(w) = ctx.watch.as_ref().filter(|_| !std::mem::replace(&mut delivered, true)) {
                w.delivered("change", &change.table, || change.doc.body.clone().unwrap_or_default());
            }
            let started = ctx.now();
            let done = (h.handler)(ctx.clone(), change.clone()).await;
            finished(ctx, "change", h.name, started, &done, &[("table", change.table.as_str().into())]);
            if let Err(e) = done {
                first_err.get_or_insert(Error::new(e.kind(), format!("{}: {}", h.name, e.message())));
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    /// Whether some handler consumes this queue.
    pub fn has_consumer(&self, queue: &str) -> bool {
        self.message_handlers.iter().any(|h| h.queue.name == queue) || (queue == crate::arrivals::QUEUE && !self.upload_handlers.is_empty())
    }

    pub fn max_attempts(&self, queue: &str) -> u32 {
        self.queues.iter().find(|q| q.name == queue).map_or(1, |q| q.max_attempts)
    }

    /// Delivers a queue message to its consumer.
    pub async fn handle_message(&self, ctx: &Ctx, mut message: RawMessage) -> Result<()> {
        if message.queue == crate::arrivals::QUEUE {
            return self.handle_uploads(ctx, message).await;
        }
        let (trace, body) = crate::log::out_of_message(message.body);
        message.body = body;
        let ctx = &self.work(ctx, trace).await;
        // who wrote to whom is nobody's business, also while contents are logged
        if let Some(w) = ctx.watch.as_ref().filter(|_| !crate::mailbox::is_queue(&message.queue)) {
            w.delivered("message", &message.queue, || serde_json::from_slice(&message.body).unwrap_or_else(|_| "(not valid JSON)".into()));
        }
        let h = self
            .message_handlers
            .iter()
            .find(|h| h.queue.name == message.queue)
            .ok_or_else(|| Error::not_found(format!("no consumer for queue `{}`", message.queue)))?;
        let (started, about) = (ctx.now(), [("message_id", message.id.as_str().into()), ("attempt", message.attempt.into())]);
        let done = (h.handler)(ctx.clone(), message).await;
        finished(ctx, "message", h.queue.name, started, &done, &about);
        done
    }

    /// Tells the handlers about new files. A cloud sends one file per message.
    async fn handle_uploads(&self, ctx: &Ctx, message: RawMessage) -> Result<()> {
        let mut first_err = None;
        for file in crate::arrivals::files(&message.body)? {
            // none: the handler was removed or its prefix changed, and this file came before that
            let Some(h) = self.upload_handlers.iter().find(|h| h.wants(&file.bucket, &file.key)) else { continue };
            let ctx = &self.work(ctx, None).await;
            let about = [("bucket", file.bucket.as_str().into()), ("key", file.key.as_str().into()), ("attempt", message.attempt.into())];
            let started = ctx.now();
            let done = (h.handler)(ctx.clone(), file).await;
            finished(ctx, "upload", h.name, started, &done, &about);
            if let Err(e) = done {
                first_err.get_or_insert(e);
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    /// Runs one piece of a fan-out: `body` is that of the [`PieceCall`](crate::fan_out::PieceCall), and so is the
    /// answer for its caller. Adapters call this only for calls that certainly come from the app itself.
    pub async fn handle_piece(&self, ctx: &Ctx, body: &[u8]) -> Vec<u8> {
        let answer: fan_out::Answer = match serde_json::from_slice(body) {
            Ok(request) => self.run_piece(ctx, request).await.into(),
            Err(e) => Err(Error::internal(format!("not a piece of a fan-out: {e}"))).into(),
        };
        serde_json::to_vec(&answer).unwrap_or_default()
    }

    async fn run_piece(&self, ctx: &Ctx, request: fan_out::Request) -> Result<String> {
        let mut ctx = self.work(ctx, request.trace()).await;
        ctx.in_piece = true;
        let ctx = &ctx;
        let started = ctx.now();
        // the app was deployed again between the two
        let def = self.pieces.iter().find(|p| p.name == request.piece);
        let def = def.ok_or_else(|| Error::unavailable(format!("this version of the app has no piece `{}`", request.piece)))?;
        let left = Duration::from_millis((request.until - started.as_millis()).max(0) as u64).min(def.timeout);
        if left.is_zero() {
            return Err(Error::new(ErrorKind::NotStarted, "the piece came after the time of its caller was up"));
        }
        ctx.ends_in(left);
        if let Some(w) = &ctx.watch {
            w.delivered("piece", def.name, || serde_json::from_str(&request.input).unwrap_or_default());
        }
        let done = def.run(ctx, request.input, left).await;
        finished(ctx, "piece", def.name, started, &done.as_ref().map(|_| ()).map_err(Clone::clone), &[]);
        done
    }

    /// Runs a schedule by name.
    pub async fn handle_tick(&self, ctx: &Ctx, mut tick: Tick) -> Result<()> {
        let ctx = &self.work(ctx, None).await;
        ctx.ends_in(crate::limits::MAX_TICK_DURATION);
        tick.deadline = Timestamp::from_millis(ctx.now().as_millis() + crate::limits::MAX_TICK_DURATION.as_millis() as i64);
        let s = self
            .schedules
            .iter()
            .find(|s| s.name == tick.name)
            .ok_or_else(|| Error::not_found(format!("no schedule named `{}`", tick.name)))?;
        let started = ctx.now();
        let done = (s.handler)(ctx.clone(), tick).await;
        finished(ctx, "schedule", s.name, started, &done, &[]);
        done
    }
}

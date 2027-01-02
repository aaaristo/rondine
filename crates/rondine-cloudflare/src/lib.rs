//! # rondine-cloudflare
//!
//! Runs a rondine [`rondine::App`] on Cloudflare:
//!
//! | rondine | Cloudflare |
//! |---|---|
//! | endpoints | one Worker (Rust compiled to WASM) |
//! | documents | Durable Objects with SQLite storage, one object per (table, partition key) |
//! | secondary indexes | one D1 database (eventually consistent, as the contract allows) |
//! | change feed | an outbox in each partition object (same transaction) → internal Queue → the Worker |
//! | blobs | one R2 bucket per logical bucket; presigned URLs served by the Worker |
//! | queues | one Cloudflare Queue (+ dead-letter queue) per logical queue, consumed by the Worker |
//! | cron | Cron Triggers (UTC) |
//! | secrets / variables | Workers secrets / plain-text variables |
//!
//! A generated wrapper is a `cdylib` crate with one line:
//!
//! ```ignore
//! rondine_cloudflare::entry!(orders::app);
//! ```
//!
//! [`entry!`] defines the script's `fetch`, `queue` and `scheduled` handlers and exports the
//! `RondinePartition` Durable Object class. The wrapper must depend on `worker` directly
//! (the `worker` macros refer to it by name). The script learns its resources from the
//! bindings the provisioner declares (see [`bindings`]); there is no state file.
//!
//! ## Sending across the `Send` boundary
//!
//! The core wants `Send` futures; JavaScript values are not `Send`. Inside the Worker every
//! JavaScript-touching future is wrapped in `worker::send::SendFuture`, which is sound
//! because `wasm32-unknown-unknown` (without `atomics`) has a single thread. See
//! `runtime::send`.
//!
//! ## Consistency
//!
//! - Strong within a partition: one Durable Object serializes every read and write of a
//!   partition, batches are SQLite transactions, conditions are checked inside them.
//! - Secondary indexes live in D1 and span partitions. The partition object writes the
//!   pending index update in the same transaction as the document and applies it to D1
//!   before the write returns; if D1 fails, its alarm retries. Index queries are ordered by
//!   `(index sort key, partition key, sort key)` with opaque cursors.
//! - TTL is exact at read time; the alarm purges expired rows and week-old tombstones.
//!
//! ## Provisioning
//!
//! With the `provision` feature (native only), [`provision`] reconciles a Cloudflare account
//! with the app (plan, apply, down, status, secrets) and builds the Worker bundle.

pub mod arrivals;
pub mod bindings;
pub mod cron;
#[cfg(any(target_arch = "wasm32", test))]
mod https;
pub mod presign;
#[cfg(any(target_arch = "wasm32", test))]
mod refusals;
pub mod rollback;
#[cfg(any(target_arch = "wasm32", test))]
mod waking;
pub mod wire;

#[cfg(target_arch = "wasm32")]
pub mod runtime;

#[cfg(all(feature = "provision", not(target_arch = "wasm32")))]
pub mod provision;

#[cfg(target_arch = "wasm32")]
pub use runtime::{
    changes::delivered_changes,
    jobs::JobObject,
    no_hook,
    partition::Partition,
    pieces::PieceObject,
    platform::CloudflarePlatform,
    queues::{delivery_stats, DeliveryStats},
    Hooked, Runtime,
};

pub use bindings::Bindings;

/// Defines a Worker for an app: `rondine_cloudflare::entry!(orders::app);`
///
/// Expands to the `fetch`, `queue` and `scheduled` event handlers and the
/// `RondinePartition`, `RondineJob` and `RondinePiece` Durable Object classes. The calling crate must be a `cdylib`
/// depending on `worker` (same version as this crate's).
///
/// `entry!(app, fetch_hook = my_hook)` runs `my_hook(&Rc<Runtime>, Request, Env)` before
/// the app on every HTTP request; it returns `Hooked::Response` to answer itself or
/// `Hooked::Pass` to continue (tests use it to add routes).
#[macro_export]
macro_rules! entry {
    ($app:path) => {
        $crate::entry!($app, fetch_hook = $crate::no_hook);
    };
    ($app:path, fetch_hook = $hook:path) => {
        // a module, so `wasm_bindgen` (which the `worker` macros expect in scope) does not
        // clash with the caller's imports; `super::*` keeps the caller's paths working
        #[doc(hidden)]
        mod __rondine_entry {
            #[allow(unused_imports)]
            use super::*;
            use ::worker::wasm_bindgen;

            #[::worker::event(fetch)]
            async fn fetch(req: ::worker::Request, env: ::worker::Env, ctx: ::worker::Context) -> ::worker::Result<::worker::Response> {
                let rt = $crate::Runtime::get($app)?;
                let done = match $hook(&rt, req, env.clone()).await? {
                    $crate::Hooked::Response(res) => Ok(res),
                    $crate::Hooked::Pass(req) => rt.clone().fetch(req, env.clone()).await,
                };
                ctx.wait_until(rt.flush(env));
                done
            }

            #[::worker::event(queue)]
            async fn queue(
                batch: ::worker::MessageBatch<::worker::wasm_bindgen::JsValue>,
                env: ::worker::Env,
                ctx: ::worker::Context,
            ) -> ::worker::Result<()> {
                let rt = $crate::Runtime::get($app)?;
                let done = rt.queue(batch, env.clone()).await;
                ctx.wait_until(rt.flush(env));
                done
            }

            #[::worker::event(scheduled)]
            async fn scheduled(event: ::worker::ScheduledEvent, env: ::worker::Env, ctx: ::worker::ScheduleContext) {
                match $crate::Runtime::get($app) {
                    Ok(rt) => {
                        rt.scheduled(event, env.clone()).await;
                        ctx.wait_until(rt.flush(env));
                    }
                    Err(e) => ::worker::console_error!("rondine: {e}"),
                }
            }

            #[::worker::event(email)]
            async fn email(message: ::worker::ForwardableEmailMessage, env: ::worker::Env, ctx: ::worker::Context) -> ::worker::Result<()> {
                let rt = $crate::Runtime::get($app)?;
                let done = rt.email(message, env.clone()).await;
                ctx.wait_until(rt.flush(env));
                done
            }

            /// The partition Durable Object (SQLite storage).
            #[::worker::durable_object(alarm)]
            pub struct RondinePartition {
                inner: $crate::Partition,
            }

            impl ::worker::DurableObject for RondinePartition {
                fn new(state: ::worker::State, env: ::worker::Env) -> Self {
                    RondinePartition { inner: $crate::Partition::new(state, env) }
                }
                async fn fetch(&self, req: ::worker::Request) -> ::worker::Result<::worker::Response> {
                    self.inner.fetch(req).await
                }
                async fn alarm(&self) -> ::worker::Result<::worker::Response> {
                    self.inner.alarm().await
                }
            }

            /// Runs pieces of fan-outs. Stores nothing.
            #[::worker::durable_object(fetch)]
            pub struct RondinePiece {
                inner: $crate::PieceObject,
            }

            impl ::worker::DurableObject for RondinePiece {
                fn new(state: ::worker::State, env: ::worker::Env) -> Self {
                    RondinePiece { inner: $crate::PieceObject::new(state, env) }
                }
                async fn fetch(&self, req: ::worker::Request) -> ::worker::Result<::worker::Response> {
                    self.inner.fetch($app, req).await
                }
            }

            /// The Durable Object of a job's container.
            #[::worker::durable_object(alarm)]
            pub struct RondineJob {
                inner: $crate::JobObject,
            }

            impl ::worker::DurableObject for RondineJob {
                fn new(state: ::worker::State, env: ::worker::Env) -> Self {
                    RondineJob { inner: $crate::JobObject::new(state, env) }
                }
                async fn fetch(&self, req: ::worker::Request) -> ::worker::Result<::worker::Response> {
                    self.inner.fetch(req).await
                }
                async fn alarm(&self) -> ::worker::Result<::worker::Response> {
                    self.inner.alarm().await
                }
            }
        }
    };
}

//! The Cloudflare provisioner: a reconciler over the Cloudflare REST API (v4). It reads the
//! target's account, compares it with what the app declares, and applies idempotent steps.
//! There is no state file.
//!
//! ## Public API
//!
//! ```ignore
//! use rondine_cloudflare::provision::{self, build, Clients, ManifestSpec, TargetSpec};
//!
//! // build: wrapper crate → worker-build → wrangler bundle (tools under .rondine/tools)
//! let tools = build::Tools::for_project(&project_root);
//! for (path, contents) in build::wrapper_crate("{ package = \"orders\", path = \"...\" }", "{ path = \"...\" }") { /* write */ }
//! let artifact = build::build(&wrapper_dir, &target_dir, &tools)?;          // sync; spawns processes
//!
//! let clients = Clients::developer(&tools, &target)?;                       // CLOUDFLARE_API_TOKEN, `cf` or Wrangler
//! let manifest = ManifestSpec::from_manifest(&app.manifest())?;
//! let plan = provision::plan(&clients, &target, &manifest, Some(&artifact.hash)).await?; // read-only
//! let out = provision::apply(&clients, &target, &manifest, &artifact, &|line| eprintln!("{line}")).await?;
//! provision::status(&clients, &target).await?;
//! provision::secret_set(&clients, &target, "STRIPE_KEY", "sk_live_...").await?;  // after the first apply
//! provision::secret_status(&clients, &target, "STRIPE_KEY").await?;
//! provision::down(&clients, &target, &manifest, /* delete_data */ false, &log).await?;
//!
//! // local development / emulators: the same bindings as a wrangler.toml
//! let toml = provision::script::wrangler_toml(&target, &manifest, "build/index.js", None)?;
//! ```
//!
//! ## Identity
//!
//! The token comes from `CLOUDFLARE_API_TOKEN`, or else from the user's login to
//! `cf` or Wrangler. Every
//! call first checks that it can read the target's declared account
//! (`TargetSpec.account`, required); otherwise nothing is read or changed.
//!
//! ## Ownership
//!
//! Cloudflare D1 databases, R2 buckets and Queues have no tags, so ownership is the
//! deterministic name prefix `{app}-{env}-{target}[-{suffix}]` (see [`Names`]); only names
//! derived from the manifest are ever created or deleted (no prefix scans). The Worker
//! script additionally carries a `RONDINE_DEPLOYMENT` plain-text binding with app, env,
//! target and the code/configuration hashes; a script with our name but without that marker,
//! or with another app/env/target in it, stops the reconciler. Caveat: names are joined with
//! `-`, so app `a-b` env `c` and app `a` env `b-c` would produce the same prefix; give apps
//! and environments distinct names within one account.
//!
//! ## What is created
//!
//! A D1 database with the index schema (when a table declares an index); one R2 bucket per
//! logical bucket; one queue plus a dead-letter queue per logical queue, and the internal
//! change-feed queue (when there are change handlers); the Worker script (ES module bundle
//! with the WASM, every binding, and the `new_sqlite_classes` migration for
//! `RondinePartition`); the presigning-key secret; queue consumers (`max_retries =
//! max_attempts - 1`, DLQ); Cron Triggers (only `every_region` schedules unless the target is
//! a leader); and the workers.dev route. For apps with jobs also a container image in Cloudflare's
//! registry and a container application for the class `RondineJob`. Declared app secrets are reported until set.

pub mod api;
mod buckets;
pub mod build;
mod cf;
pub mod dns;
pub mod domain;
pub mod front;
mod function;
mod jobs;
mod leftovers;
mod logs;
pub mod mail;
mod metrics;
mod queues;
mod rollback;
pub mod script;
mod secrets;
mod spec;
mod tables;
mod target;
#[cfg(test)]
mod testing;
mod uploads;

pub use api::{Api, Part};
pub use leftovers::{leftovers, Leftover};
pub use logs::logs;
pub use metrics::metrics;
pub use build::{Bundle, Tools};
pub use rollback::rollback;
pub use spec::{BucketSpec, EmailSpec, IndexSpec, ManifestSpec, Names, QueueSpec, ScheduleSpec, TableSpec, TargetSpec, VarSpec};
pub use secrets::{secret_set, secret_status, SecretStatus};
pub use target::{apply, data_locked, down, operate, plan, status, Artifact, Change, Clients, Outputs, Plan, Status, Step};

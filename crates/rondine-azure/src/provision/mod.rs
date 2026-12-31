//! Provisioning one Azure target, for the `rondine` CLI. Same shape as
//! `rondine_aws::provision`:
//!
//! ```ignore
//! use rondine_azure::provision::{self, Clients, ManifestSpec, TargetSpec};
//!
//! let manifest = ManifestSpec::from_manifest(&app.manifest())?;
//! let target = TargetSpec { app, env, target, region, account: Some(subscription), tenant, .. };
//! let clients = Clients::developer(target.tenant.as_deref()); // AZURE_* variables or `az login`
//!
//! // build: compile the wrapper (`rondine_azure::run(app::app())`) for x86_64-unknown-linux-gnu,
//! // then package it (host.json, one function.json per trigger, the `handler` executable)
//! let artifact = provision::package(&manifest, &target, &std::fs::read(binary)?)?;
//!
//! let plan = provision::plan(&clients, &target, &manifest, Some(&artifact.hash)).await?; // read-only
//! let out = provision::apply(&clients, &target, &manifest, &artifact, &|line| println!("{line}")).await?;
//! provision::status(&clients, &target).await?;
//! provision::secret_set(&clients, &target, "WEBHOOK_TOKEN", &value).await?;
//! provision::secret_status(&clients, &target, "WEBHOOK_TOKEN").await?;
//! provision::down(&clients, &target, &manifest, /* delete_data */ false, &log).await?;
//! ```
//!
//! - **Identity check:** every call first verifies that the credential reaches the target's
//!   declared subscription (`TargetSpec::account`, required) and, when a tenant id is declared,
//!   that the subscription belongs to it. Otherwise it refuses.
//! - **State:** none. One resource group per app + env + target (see [`Names`]), deterministic
//!   names, and `rondine:app|env|target|resource` tags. Every resource is checked with
//!   [`check_owner`] before it is changed; resources of another env, app or target, or untagged
//!   ones, stop the reconciler.
//! - **Data safety:** `apply` never deletes tables, buckets or queues; orphans are reported. `down`
//!   removes compute only, unless `delete_data`, which deletes the resource group after checking
//!   that everything in it is ours.
//! - **Permissions:** the function app's system-assigned identity gets Storage Blob Data Owner
//!   and Storage Queue Data Contributor on the target's storage account, Key Vault Secrets User
//!   on its vault, Cosmos DB Built-in Data Contributor on its database and Monitoring Metrics
//!   Publisher on its Application Insights component. The deploying identity
//!   gets Key Vault Secrets Officer on the vault (for `secret_set`). Deploying needs Owner, or
//!   Contributor plus User Access Administrator, on the subscription.
//! - **Compute:** Flex Consumption runs Linux on x86_64; [`package`] refuses other binaries.

mod access;
mod arm;
mod buckets;
mod cron;
pub mod domain;
mod function;
mod jobs;
mod lock;
mod logs;
mod metrics;
mod models;
mod package;
mod permissions;
mod providers;
mod queues;
mod resources;
mod restore;
mod secrets;
mod spec;
mod tables;
mod target;
mod uploads;

pub use access::Access;
pub use arm::{Arm, ARM_ENDPOINT};
pub use cron::to_ncrontab;
pub use logs::logs;
pub use metrics::metrics;
pub use package::{check_binary, functions, host_json, package, Artifact, HANDLER_EXECUTABLE};
pub use restore::{check_data, data_in_use, data_since, restore};
pub use spec::{Logs, ManifestSpec, Names, ScheduleSpec, TableSpec, TargetSpec, DEPLOYMENT_CONTAINER, LEASE_CONTAINER};
pub use target::{
    app_settings, apply, data_locked, assignment_name, check_manifest, check_owner, down, operate, plan, roles, secret_set, secret_status, secret_value, status, tags,
    Change, Clients, Outputs, Plan, SecretStatus, Status, Step,
};

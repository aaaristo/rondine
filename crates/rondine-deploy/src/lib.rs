//! # rondine-deploy
//!
//! Where a rondine app runs, written in Rust, in a crate separate from the app so
//! runtime binaries never contain infrastructure IDs or knowledge of other clouds.
//!
//! ```ignore
//! use rondine_deploy::{prelude::*, aws, azure, local};
//!
//! fn main() { rondine_deploy::run(orders::app(), environments()) }
//!
//! fn environments() -> Environments {
//!     let aws_eu = aws::target("aws-eu").region("eu-west-1");
//!     let azure_eu = azure::target("azure-eu").region("westeurope");
//!     Environments::new()
//!         .env("dev", Env::new().target(local::target()))
//!         .env("prod", Env::new()
//!             .targets(targets![&aws_eu, &azure_eu])
//!             .leader(targets![&aws_eu])
//!             .replication(Replication::full_mesh().only::<Order>()))
//!         .default_env("dev")
//! }
//! ```
//!
//! Several apps that run together are a [`Project`]: `run(Project::new().app(shop::app()).app(billing::app()), environments())`.
//!
//! The binary is driven by the `rondine` CLI through a hidden protocol
//! (`<binary> __rondine describe`), so you never run it directly.

mod check;
mod describe;
pub mod extension;
pub mod k8s;
mod project;
pub mod providers;
mod topology;

pub use check::check;
pub use describe::{describe, describe_project, Answer, AppDescribe, Describe, ProjectDescribe, PROTOCOL_VERSION};
pub use k8s::run_clusters;
pub use extension::{Extension, ExtensionCtx, ExtensionResult, Place, Step};
pub use project::{AppSettings, Project, ProjectApp, Settings};
pub use providers::{aws, azure, cloudflare, gcp, local};
pub use topology::{callee, callee_url, entra_on_behalf_of, link, oidc, otlp, Callee, Env, Environments, Link, Replication, ResourceRef, Target, TargetName, token_exchange};

pub mod prelude {
    pub use crate::topology::{callee, callee_url, entra_on_behalf_of, link, oidc, otlp, Env, Environments, Replication, Target, token_exchange};
    pub use crate::project::{AppSettings, Project};
    pub use crate::extension::{Extension, ExtensionCtx, ExtensionResult, Place, Step};
    pub use crate::targets;
    pub use rondine::log::Level;
    pub use rondine::DurationExt;
}

/// Turns typed targets into a list: `targets![&aws_eu, &azure_eu]`.
#[macro_export]
macro_rules! targets {
    ($($t:expr),* $(,)?) => {
        ::std::vec![$($crate::Target::from($t)),*]
    };
}

/// Entry point of a deploy binary: for one app, `run(orders::app(), environments())`, or for a [`Project`] with
/// several. Answers the CLI's protocol requests; when run by hand it prints a summary and a hint.
pub fn run(project: impl Into<Project>, envs: Environments) {
    let project = project.into();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["__rondine", "describe"] => {
            let d = describe_project(&project, &envs);
            println!("{}", serde_json::to_string_pretty(&d).expect("describe output serializes"));
        }
        ["__rondine", "extension", phase, request, response] => {
            let several = project.apps.len() > 1;
            let apps: Vec<(&str, Environments)> =
                project.apps.iter().map(|a| (a.app.name(), a.environments(&a.app.manifest(), &envs, several).0)).collect();
            if let Err(e) = extension::run(&apps, phase, request.as_ref(), response.as_ref()) {
                eprintln!("{e}");
                std::process::exit(1);
            }
        }
        _ => {
            let names: Vec<String> = project.apps.iter().map(|a| format!("`{}`", a.app.name())).collect();
            let what = if names.len() == 1 { format!("the {} app runs", names[0]) } else { format!("the apps {} run", names.join(", ")) };
            eprintln!(
                "This binary describes where {what}, for the rondine CLI.\n\
                 Use `rondine describe`, `rondine start` or `rondine up` instead.\n"
            );
            for (name, e) in &envs.envs {
                let targets: Vec<String> = e.targets.iter().map(|t| t.summary()).collect();
                eprintln!("  {name:<10} {}", targets.join(", "));
            }
            let errors = match describe_project(&project, &envs) {
                Answer::One(d) => d.errors,
                Answer::Several(d) => d.errors,
            };
            for err in &errors {
                eprintln!("  problem: {err}");
            }
            std::process::exit(2);
        }
    }
}

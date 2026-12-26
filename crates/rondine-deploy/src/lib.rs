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
//! The binary is driven by the `rondine` CLI through a hidden protocol
//! (`<binary> __rondine describe`), so you never run it directly.

mod check;
mod describe;
mod generator;
pub mod providers;
mod topology;

pub use check::check;
pub use describe::{describe, Describe, PROTOCOL_VERSION};
pub use generator::{GeneratedFile, Generator, Output};
pub use providers::{aws, azure, cloudflare, gcp, local};
pub use topology::{link, Env, Environments, Link, Replication, ResourceRef, Target, TargetName};

pub mod prelude {
    pub use crate::topology::{link, Env, Environments, Replication, Target};
    pub use crate::{targets, Generator};
}

/// Turns typed targets into a list: `targets![&aws_eu, &azure_eu]`.
#[macro_export]
macro_rules! targets {
    ($($t:expr),* $(,)?) => {
        ::std::vec![$($crate::Target::from($t)),*]
    };
}

/// Entry point of a deploy binary. Answers the CLI's protocol requests; when run by
/// hand it prints a summary and a hint.
pub fn run(app: rondine::App, envs: Environments) {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["__rondine", "describe"] => {
            let d = describe(&app, &envs);
            println!("{}", serde_json::to_string_pretty(&d).expect("describe output serializes"));
        }
        ["__rondine", "generate", env, target, out_dir] => {
            match generator::run_generator(&app, &envs, env, target, std::path::Path::new(out_dir)) {
                Ok(files) => println!("{}", serde_json::json!({ "files": files })),
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(1);
                }
            }
        }
        _ => {
            eprintln!(
                "This binary describes where the `{}` app runs, for the rondine CLI.\n\
                 Use `rondine describe`, `rondine start` or `rondine up` instead.\n",
                app.name()
            );
            let d = describe(&app, &envs);
            for e in &d.environments {
                let names: Vec<String> = e.targets.iter().map(|t| t.summary()).collect();
                eprintln!("  {:<10} {}", e.name, names.join(", "));
            }
            for err in &d.errors {
                eprintln!("  problem: {err}");
            }
            std::process::exit(2);
        }
    }
}

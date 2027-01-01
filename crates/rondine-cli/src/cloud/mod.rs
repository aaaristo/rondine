//! `rondine preview | up | status | down | login | secret` for cloud environments.
//! Each target is handled by its provider's provisioner (AWS, Azure, GCP); this module only
//! selects targets, builds once per provider, prints plans and asks for confirmation.

mod deploy;
mod email_check;
mod emails;
mod env;
mod extensions;
mod front;
mod login;
mod observe;
mod plan;
mod release;
mod restore;
mod secrets;
mod target;

use crate::describe::describe;
use crate::logs;
use crate::project::Project;
use env::select;
use secrets::with_telemetry;

pub(crate) use plan::confirm;
pub use release::build;
pub use target::compute_of;

pub enum Command {
    /// `artifact`: use this saved release instead of building.
    Preview { artifact: Option<String> },
    Up { yes: bool, artifact: Option<String>, data: Option<String> },
    Restore { to: String, yes: bool },
    /// `None` undoes the last one.
    Rollback { to: Option<String>, yes: bool },
    Status,
    Logs(logs::Options),
    Metrics { since: String },
    /// `rondine workflows` and `rondine jobs`.
    Operate(Box<dyn Asks>),
    Down { yes: bool, delete_data: bool },
    Login,
    SecretSet { name: String },
    SecretList,
}

pub struct Selection {
    pub env: Option<String>,
    pub target: Option<String>,
}

// ------------------------------------------------------------------- helpers

pub(crate) fn runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(s)
}

pub(crate) fn now() -> rondine::Timestamp {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    rondine::Timestamp::from_millis(since.as_millis() as i64)
}

fn log(line: String) {
    println!("    {line}");
}

fn s<E: std::fmt::Display>(e: E) -> String {
    e.to_string()
}

/// A question to a deployed app, and how its answer is shown.
pub trait Asks {
    fn is_list(&self) -> bool;
    /// What to ask the user before doing it.
    fn question(&self) -> Option<String>;
    fn operation(&self) -> Result<rondine::operate::Operation, String>;
    fn print(&self, answer: serde_json::Value, now: rondine::Timestamp) -> Result<Vec<String>, String>;
}

// ---------------------------------------------------------------------- run

pub fn run(p: &Project, cmd: Command, sel: Selection) -> Result<(), String> {
    let d = describe(p)?;
    let env = select(&p.root, &d, &sel)?;
    let manifest = &with_telemetry(d["manifest"].clone(), &env);
    let app = manifest["app"].as_str().unwrap_or_default().to_owned();
    let declared_secrets: Vec<String> =
        manifest["secrets"].as_array().into_iter().flatten().filter_map(|s| s["name"].as_str().map(str::to_owned)).collect();
    if let Ok(e) = std::env::var("RONDINE_AWS_ENDPOINT") {
        println!("rondine: using the AWS endpoint {e}");
    }

    // local environments: only secrets are managed here; running them is `rondine start`
    if env.local {
        return secrets::local(p, &env, &declared_secrets, cmd);
    }

    let rt = runtime()?;
    match cmd {
        Command::Preview { ref artifact } | Command::Up { ref artifact, .. } => deploy::preview_or_up(&rt, p, &d, &app, &env, &cmd, artifact),
        Command::Rollback { to, yes } => restore::rollback(&rt, &app, &env, to, yes),
        Command::Restore { to, yes } => restore::restore(&rt, manifest, &app, &env, to, yes),
        Command::Status => observe::status(&rt, &app, &env),
        Command::Operate(asked) => observe::operate(&rt, &app, &env, &*asked),
        Command::Metrics { since } => observe::metrics(&rt, manifest, &app, &env, since),
        Command::Logs(o) => observe::logs(&rt, &app, &env, o),
        Command::Down { yes, delete_data } => deploy::down(&rt, p, manifest, &app, &env, yes, delete_data),
        Command::SecretSet { name } => secrets::secret_set(&rt, &app, &env, &declared_secrets, name),
        Command::SecretList => secrets::secret_list(&rt, &app, &env, &declared_secrets),
        Command::Login => rt.block_on(async {
            for t in &env.targets {
                login::login(&app, &env, t).await?;
            }
            Ok(())
        }),
    }
}

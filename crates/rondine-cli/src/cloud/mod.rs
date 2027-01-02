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
mod rollout;
mod secrets;
mod target;

use crate::logs;
use crate::project::Project;
use crate::solution::{self, list, Member, Solution};
use env::{select, Env};
use secrets::with_telemetry;
use serde_json::Value;

pub(crate) use plan::confirm;
pub use release::build;
pub use secrets::missing_locally;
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
    /// Only this app of a project.
    pub app: Option<String>,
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
    /// The schedule that every app has whose runs these are.
    fn schedule(&self) -> &'static str;
    fn is_list(&self) -> bool;
    /// What to ask the user before doing it.
    fn question(&self) -> Option<String>;
    fn operation(&self) -> Result<rondine::operate::Operation, String>;
    fn print(&self, answer: serde_json::Value, now: rondine::Timestamp) -> Result<Vec<String>, String>;
}

/// One app of the project in the environment that the command is about.
pub(crate) struct AppCtx<'a> {
    /// Its place in the project.
    index: usize,
    m: &'a Member,
    env: Env<'a>,
    /// The manifest with everything this environment adds.
    manifest: Value,
    /// The names of its secrets.
    secrets: Vec<String>,
    /// Whether the project has several apps.
    several: bool,
}

impl AppCtx<'_> {
    /// Says whose lines follow.
    fn heading(&self) {
        if self.several {
            println!("\n== {} ==", self.m.name);
        }
    }

    fn has_tables(&self) -> bool {
        self.manifest["tables"].as_array().is_some_and(|t| !t.is_empty())
    }
}

/// Runs `f` for every app; one app's trouble doesn't hide the others.
fn for_each(apps: &[AppCtx<'_>], f: impl Fn(&AppCtx<'_>) -> Result<(), String>) -> Result<(), String> {
    if let [only] = apps {
        only.heading();
        return f(only);
    }
    let mut failed = Vec::new();
    for a in apps {
        a.heading();
        if let Err(e) = f(a) {
            println!("  {e}");
            failed.push(a.m.name.as_str());
        }
    }
    if failed.is_empty() { Ok(()) } else { Err(format!("this didn't work for {} (see above)", list(failed))) }
}

// ---------------------------------------------------------------------- run

pub fn run(p: &Project, cmd: Command, sel: Selection) -> Result<(), String> {
    let sol = solution::read(p, sel.app.as_deref())?;
    let mut apps = Vec::new();
    for index in &sol.chosen {
        let m = &sol.members[*index];
        let env = select(&p.root, &m.d, &sel)?;
        let manifest = with_telemetry(m.d["manifest"].clone(), &env);
        let secrets = manifest["secrets"].as_array().into_iter().flatten().filter_map(|s| s["name"].as_str().map(str::to_owned)).collect();
        apps.push(AppCtx { index: *index, m, env, manifest, secrets, several: sol.several });
    }
    if let Ok(e) = std::env::var("RONDINE_AWS_ENDPOINT") {
        println!("rondine: using the AWS endpoint {e}");
    }

    // local environments: only secrets are managed here; running them is `rondine start`
    if apps.iter().all(|a| a.env.local) {
        return secrets::local(&apps, cmd);
    }

    let rt = runtime()?;
    dispatch(&rt, p, &sol, &apps, cmd)
}

fn dispatch(rt: &tokio::runtime::Runtime, p: &Project, sol: &Solution, apps: &[AppCtx<'_>], cmd: Command) -> Result<(), String> {
    match cmd {
        Command::Preview { ref artifact } | Command::Up { ref artifact, .. } => deploy::preview_or_up(rt, p, sol, apps, &cmd, artifact),
        Command::Rollback { to, yes } => restore::rollback(rt, apps, to, yes),
        Command::Restore { to, yes } => restore::restore(rt, apps, to, yes),
        Command::Status => for_each(apps, |a| observe::status(rt, &a.m.name, &a.env)),
        Command::Operate(asked) => observe::operate_all(rt, apps, &*asked),
        Command::Metrics { since } => for_each(apps, |a| observe::metrics(rt, &a.manifest, &a.m.name, &a.env, since.clone())),
        Command::Logs(o) => observe::logs(rt, apps, o),
        Command::Down { yes, delete_data } => deploy::down(rt, sol, apps, yes, delete_data),
        Command::SecretSet { name } => secrets::secret_set(rt, apps, name),
        Command::SecretList => for_each(apps, |a| secrets::secret_list(rt, &a.m.name, &a.env, &a.secrets)),
        Command::Login => rt.block_on(login::login_all(apps)),
    }
}

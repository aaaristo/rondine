//! The `rondine` command.
//!
//! The CLI is the engine; the app's deploy crate is a plugin it builds and asks
//! (`<deploy binary> __rondine describe`). Nothing here links the app or any adapter.

mod assets;
mod build;
mod cloud;
mod describe;
mod extension;
mod images;
mod init;
mod jobs;
mod logs;
mod metrics;
mod project;
mod release;
mod solution;
mod start;
mod toolchain;
mod workflows;

use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser)]
#[command(name = "rondine", version, about = "Build a backend once, run it locally or on any cloud")]
struct Cli {
    /// Deploy crate to use when the workspace has more than one.
    #[arg(long, global = true)]
    deploy: Option<String>,
    /// Only this app, in a project with several (default: all of them).
    #[arg(long, global = true)]
    app: Option<String>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Create a new app: a workspace with an app crate and a deploy crate.
    Init {
        /// Directory to create.
        dir: PathBuf,
        /// App name (defaults to the directory name).
        #[arg(long)]
        name: Option<String>,
        /// Use a local rondine checkout (default: the one this CLI was built from, else crates.io).
        #[arg(long, conflicts_with = "rondine_git")]
        rondine_path: Option<PathBuf>,
        /// Use rondine from a git repository.
        #[arg(long)]
        rondine_git: Option<String>,
    },
    /// Show the app's resources, environments and targets, and any problems.
    Describe {
        /// Print the raw JSON the deploy crate returns.
        #[arg(long)]
        json: bool,
    },
    /// Run the app locally, rebuilding and restarting when files change.
    Start {
        /// Environment to use (defaults to the one declared with `.default_env(..)`).
        #[arg(long)]
        env: Option<String>,
        /// Run this many local regions that replicate with each other.
        #[arg(long)]
        regions: Option<u32>,
        /// Port of the first region.
        #[arg(long)]
        port: Option<u16>,
        /// Duplicate and delayed deliveries plus replication lag.
        #[arg(long)]
        chaos: bool,
        /// Don't watch files for changes.
        #[arg(long)]
        no_watch: bool,
        /// Delete local data before starting.
        #[arg(long)]
        fresh: bool,
        /// Log everything that goes in and out, with its contents (secrets are hidden).
        #[arg(long)]
        payloads: bool,
    },
    /// Run the workspace tests (`cargo test --workspace`).
    Test {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Build a release that `preview` and `up` can use with --artifact, without touching any cloud.
    Build {
        /// Build for this environment's providers (default: every provider any environment uses).
        env: Option<String>,
    },
    /// Show what `up` would change in an environment (reads the cloud, changes nothing).
    Preview {
        env: Option<String>,
        #[arg(long)]
        target: Option<String>,
        /// Use this saved release (id, unique id prefix, or folder) instead of building.
        #[arg(long)]
        artifact: Option<String>,
    },
    /// Deploy an environment: build, show the plan, ask, apply.
    Up {
        env: Option<String>,
        #[arg(long)]
        target: Option<String>,
        /// Apply without asking.
        #[arg(long)]
        yes: bool,
        /// Use this saved release (id, unique id prefix, or folder) instead of building.
        #[arg(long)]
        artifact: Option<String>,
    },
    /// Restore the tables, as they were at some moment, into a new copy. The app keeps using the
    /// tables it has until `repoint`.
    Restore {
        env: String,
        /// The moment in UTC, to the minute: "2026-12-28 14:00".
        #[arg(long)]
        to: String,
        #[arg(long)]
        target: Option<String>,
        #[arg(long)]
        yes: bool,
    },
    /// Make the app use a restored copy of its tables, or the original ones again. What was written
    /// since stays in the tables it used before.
    Repoint {
        env: String,
        /// The copy's name, which `restore` printed, or `original`.
        #[arg(long)]
        data: String,
        #[arg(long)]
        target: Option<String>,
        #[arg(long)]
        yes: bool,
        /// Use this saved release (id, unique id prefix, or folder) instead of building.
        #[arg(long)]
        artifact: Option<String>,
    },
    /// Cloudflare: take the live tables back to how they were at some moment, in place. The app is
    /// paused meanwhile. `--undo` takes back the last rollback.
    Rollback {
        env: String,
        /// The moment in UTC, to the minute: "2026-12-28 14:00".
        #[arg(long, required_unless_present = "undo", conflicts_with = "undo")]
        to: Option<String>,
        #[arg(long)]
        undo: bool,
        #[arg(long)]
        target: Option<String>,
        #[arg(long)]
        yes: bool,
    },
    /// Show what is deployed in an environment.
    Status {
        env: Option<String>,
        #[arg(long)]
        target: Option<String>,
    },
    /// Show how often the app ran, failures, durations and queues, as each cloud measures them.
    Metrics {
        env: Option<String>,
        #[arg(long)]
        target: Option<String>,
        /// How far to look back: 15m, 2h, 3d.
        #[arg(long, default_value = "1h")]
        since: String,
    },
    /// Show the log lines of every target of an environment, in order of time.
    Logs {
        env: Option<String>,
        #[arg(long)]
        target: Option<String>,
        /// How far to look back: 90s, 15m, 2h, 3d.
        #[arg(long, default_value = "1h")]
        since: String,
        /// The lowest level to show: debug, info, warn or error.
        #[arg(long)]
        level: Option<String>,
        /// Only this trace: the `rondine-trace-id` header of an answer.
        #[arg(long)]
        trace: Option<String>,
        /// Only the lines of this run of a long job or a workflow, by its ID.
        #[arg(long)]
        run: Option<String>,
        /// Keep showing new lines until Ctrl+C.
        #[arg(long, short)]
        follow: bool,
    },
    /// List, inspect, pause, resume, retry and cancel the runs of durable workflows in a deployed app.
    Workflows {
        #[command(subcommand)]
        cmd: workflows::Cmd,
    },
    /// List, inspect, cancel and restart the long jobs of a deployed app, delete their files, and look up base images.
    Jobs {
        #[command(subcommand)]
        cmd: jobs::Cmd,
    },
    /// Remove an environment's function and triggers; data is kept unless --delete-data.
    Down {
        env: String,
        #[arg(long)]
        target: Option<String>,
        /// Also delete tables, buckets, queues and secrets, with everything in them.
        #[arg(long)]
        delete_data: bool,
        #[arg(long)]
        yes: bool,
    },
    /// Set or list secret values (values are never printed).
    Secret {
        #[command(subcommand)]
        cmd: SecretCmd,
    },
    /// Copy an app's documents into one of its buckets, one JSON document per line. The app does the copying.
    Export {
        env: Option<String>,
        #[arg(long)]
        target: Option<String>,
        /// A bucket of the app that takes the export.
        #[arg(long)]
        bucket: String,
        /// The folder in the bucket; the same name goes on with an export that stopped.
        #[arg(long)]
        name: Option<String>,
        /// Only documents changed since then: a time such as 2027-01-01T10:00:00Z, or how far back, such as 2h.
        #[arg(long)]
        since: Option<String>,
        /// Also copy the files of the buckets into the export, to carry it somewhere by hand.
        #[arg(long)]
        with_files: bool,
        /// Only these tables, separated by commas.
        #[arg(long, value_delimiter = ',')]
        tables: Option<Vec<String>>,
        /// Only the files of these buckets, separated by commas.
        #[arg(long, value_delimiter = ',')]
        buckets: Option<Vec<String>>,
        /// Tables and buckets at the same time.
        #[arg(long, default_value_t = 4)]
        parallel: usize,
        /// Forget what an export of this name has done, and make it again.
        #[arg(long)]
        restart: bool,
    },
    /// Write an export into an app, keeping the version of each document. Run it again to go on, or to catch up.
    Import {
        env: Option<String>,
        #[arg(long)]
        target: Option<String>,
        /// The environment that has the export and the files. Without it, the export is in a bucket of `env` itself.
        #[arg(long)]
        from: Option<String>,
        /// The target of `--from`, if it has more than one.
        #[arg(long)]
        from_target: Option<String>,
        /// The bucket with the export.
        #[arg(long)]
        bucket: String,
        /// The folder in the bucket.
        #[arg(long)]
        name: String,
        /// Only these tables, separated by commas.
        #[arg(long, value_delimiter = ',')]
        tables: Option<Vec<String>>,
        /// Only the files of these buckets, separated by commas.
        #[arg(long, value_delimiter = ',')]
        buckets: Option<Vec<String>>,
        /// Documents only.
        #[arg(long)]
        no_files: bool,
        /// Also copy files that are there with the same size.
        #[arg(long)]
        all_files: bool,
        /// First store the source's encryption keys in the destination.
        #[arg(long)]
        copy_keys: bool,
        /// Tables and buckets at the same time.
        #[arg(long, default_value_t = 4)]
        parallel: usize,
        /// Don't ask.
        #[arg(long)]
        yes: bool,
    },
    /// Sign in to every account an environment deploys to, and check it is the declared one.
    Login {
        env: Option<String>,
        #[arg(long)]
        target: Option<String>,
    },
}

#[derive(Subcommand)]
enum SecretCmd {
    /// Store a secret's value in each target's secret store (read from stdin, not echoed).
    Set {
        env: String,
        name: String,
        #[arg(long)]
        target: Option<String>,
    },
    /// Show which declared secrets have a value.
    List {
        env: String,
        #[arg(long)]
        target: Option<String>,
    },
}

fn main() -> ExitCode {
    if let Some(done) = toolchain::as_compiler() {
        return done;
    }
    let cli = Cli::parse();
    let (deploy, app) = (cli.deploy, cli.app);
    let project = || project::discover(deploy.as_deref());
    let cloud_cmd = |cmd: cloud::Command, env: Option<String>, target: Option<String>| cloud::run(&project()?, cmd, cloud::Selection { app: app.clone(), env, target });
    let result = match cli.cmd {
        Cmd::Init { .. } | Cmd::Test { .. } | Cmd::Jobs { cmd: jobs::Cmd::Image { .. } } if app.is_some() => Err("this command doesn't take `--app`".to_owned()),
        Cmd::Init { dir, name, rondine_path, rondine_git } => init::init(&dir, name, rondine_path, rondine_git),
        Cmd::Describe { json } => project().and_then(|p| describe::run(&p, json, app.as_deref())),
        Cmd::Start { env, regions, port, chaos, no_watch, fresh, payloads } => {
            project().and_then(|p| start::run(&p, start::Options { app: app.clone(), env, regions, port, chaos, watch: !no_watch, fresh, payloads }))
        }
        Cmd::Test { args } => project().and_then(|p| {
            let status = std::process::Command::new("cargo")
                .arg("test")
                .arg("--workspace")
                .args(&args)
                .current_dir(&p.root)
                .status()
                .map_err(|e| format!("cannot run cargo: {e}"))?;
            if status.success() {
                Ok(())
            } else {
                Err("tests failed".to_owned())
            }
        }),
        Cmd::Build { env } => project().and_then(|p| cloud::build(&p, env, app.as_deref())),
        Cmd::Preview { env, target, artifact } => cloud_cmd(cloud::Command::Preview { artifact }, env, target),
        Cmd::Up { env, target, yes, artifact } => cloud_cmd(cloud::Command::Up { yes, artifact, data: None }, env, target),
        Cmd::Restore { env, to, target, yes } => cloud_cmd(cloud::Command::Restore { to, yes }, Some(env), target),
        Cmd::Rollback { env, to, undo: _, target, yes } => cloud_cmd(cloud::Command::Rollback { to, yes }, Some(env), target),
        Cmd::Repoint { env, data, target, yes, artifact } => cloud_cmd(cloud::Command::Up { yes, artifact, data: Some(data) }, Some(env), target),
        Cmd::Status { env, target } => cloud_cmd(cloud::Command::Status, env, target),
        Cmd::Metrics { env, target, since } => cloud_cmd(cloud::Command::Metrics { since }, env, target),
        Cmd::Logs { env, target, since, level, trace, run, follow } => {
            cloud_cmd(cloud::Command::Logs(logs::Options { since, level, trace, run, follow }), env, target)
        }
        Cmd::Workflows { cmd } => {
            let (env, target, ask) = cmd.split();
            cloud_cmd(cloud::Command::Operate(Box::new(ask)), env, target)
        }
        Cmd::Jobs { cmd: jobs::Cmd::Image { image } } => images::show(&image),
        Cmd::Jobs { cmd } => {
            let (env, target, ask) = cmd.split();
            cloud_cmd(cloud::Command::Operate(Box::new(ask)), env, target)
        }
        Cmd::Down { env, target, delete_data, yes } => cloud_cmd(cloud::Command::Down { yes, delete_data }, Some(env), target),
        Cmd::Export { env, target, bucket, name, since, with_files, tables, buckets, parallel, restart } => project().and_then(|p| {
            let o = cloud::transfer::Export { bucket, name, since, with_files, tables, buckets, parallel, restart };
            cloud::transfer::export(&p, cloud::Selection { app: app.clone(), env, target }, o)
        }),
        Cmd::Import { env, target, from, from_target, bucket, name, tables, buckets, no_files, all_files, copy_keys, parallel, yes } => project().and_then(|p| {
            let from = from.map(|env| cloud::Selection { app: app.clone(), env: Some(env), target: from_target });
            let o = cloud::transfer::Import { from, bucket, name, tables, buckets, no_files, all_files, copy_keys, parallel, yes };
            cloud::transfer::import(&p, cloud::Selection { app: app.clone(), env, target }, o)
        }),
        Cmd::Login { env, target } => cloud_cmd(cloud::Command::Login, env, target),
        Cmd::Secret { cmd: SecretCmd::Set { env, name, target } } => cloud_cmd(cloud::Command::SecretSet { name }, Some(env), target),
        Cmd::Secret { cmd: SecretCmd::List { env, target } } => cloud_cmd(cloud::Command::SecretList, Some(env), target),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

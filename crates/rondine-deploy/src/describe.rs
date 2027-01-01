use crate::extension::vars_of;
use crate::project::Project;
use crate::topology::{Env, Environments, Replication, Target};
use rondine::app::Manifest;
use serde::Serialize;
use std::collections::BTreeMap;

/// Version of the CLI ⇄ deploy binary protocol. 2 added allowed origins, extensions, static files, private apps and
/// calls between apps, which an
/// older CLI would silently leave out. 3 added the log settings and telemetry. 4 added memory and scaling. 5 added
/// base images for jobs. 6 added user sign-in and email. 7 added domains. 8 added the exchange of tokens, with a secret.
pub const PROTOCOL_VERSION: u32 = 8;

/// The version for a project with several apps, which an older CLI refuses instead of deploying only one. (8 is taken by
/// another change.)
pub const PROJECT_PROTOCOL_VERSION: u32 = 9;

/// What `<deploy binary> __rondine describe` prints for one app.
#[derive(Debug, Serialize)]
pub struct Describe {
    pub protocol: u32,
    pub deploy_version: &'static str,
    pub manifest: Manifest,
    pub default_env: Option<String>,
    /// The folder with the web app's static files.
    pub assets: Option<String>,
    pub environments: Vec<EnvDescribe>,
    /// Problems found by [`crate::check`]; the CLI refuses to deploy while there are any.
    pub errors: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct EnvDescribe {
    pub name: String,
    pub production: bool,
    pub targets: Vec<Target>,
    pub leader: Vec<String>,
    pub replication: Option<Replication>,
    pub vars: std::collections::BTreeMap<String, String>,
    pub secrets: std::collections::BTreeSet<String>,
    pub allowed_origins: std::collections::BTreeSet<String>,
    pub allow_data_deletion: bool,
    /// Days of backups to set up; `None` leaves the cloud as it is.
    pub backup_days: Option<u32>,
    pub log_level: Option<rondine::log::Level>,
    pub log_payloads_until: Option<String>,
    pub telemetry: Option<rondine::otel::Config>,
    pub sign_in: Option<rondine::sign_in::Config>,
    pub private: bool,
    pub encryption_keys: u32,
    pub callees: BTreeMap<String, rondine::calls::Callee>,
    /// Target → variables of its own: those it sets, and those its extensions provide. They win over `vars`.
    pub extension_vars: BTreeMap<String, BTreeMap<String, String>>,
}

impl EnvDescribe {
    fn new(app: &str, name: &str, e: &Env) -> Self {
        let extension_vars = e
            .targets
            .iter()
            .map(|t| {
                let provided = vars_of(app, name, e, t).into_iter().map(|(_, k, v)| (k, v));
                (t.name().to_owned(), provided.chain(t.vars().clone()).collect())
            })
            .collect();
        EnvDescribe { name: name.to_owned(), production: e.production, targets: e.targets.clone(), leader: e.leader.clone(), replication: e.replication.clone(), vars: e.vars.clone(), secrets: e.wanted_secrets(), allowed_origins: e.allowed_origins.clone(), allow_data_deletion: e.allow_data_deletion, backup_days: e.wanted_backup_days(), log_level: e.log_level, log_payloads_until: e.log_payloads_until.clone(), telemetry: e.telemetry.clone().map(|t| rondine::otel::Config { environment: name.to_owned(), ..t }), sign_in: e.sign_in.clone(), private: e.private, encryption_keys: e.encryption_keys.unwrap_or(1), callees: e.callees.clone(), extension_vars }
    }
}

/// What `<deploy binary> __rondine describe` prints for a project with several apps.
#[derive(Debug, Serialize)]
pub struct ProjectDescribe {
    pub protocol: u32,
    pub deploy_version: &'static str,
    pub apps: Vec<AppDescribe>,
    /// The problems of all apps, and those between them.
    pub errors: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct AppDescribe {
    /// Where the app comes from; only `crate` for now.
    pub source: &'static str,
    /// Its package, if the code says.
    pub package: Option<String>,
    /// The app, as if it were the only one.
    pub app: Describe,
}

/// The answer of a project.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Answer {
    /// The same as without a project.
    One(Box<Describe>),
    Several(ProjectDescribe),
}

/// Describes a project; one with a single app like that app alone.
pub fn describe_project(project: &Project, envs: &Environments) -> Answer {
    if let [only] = &project.apps[..] {
        let (envs, wrong) = only.environments(&only.app.manifest(), envs, false);
        let mut d = describe(&only.app, &envs);
        d.errors.extend(wrong.into_iter().map(|e| format!("app `{}` {e}", only.app.name())));
        if only.package.is_none() {
            return Answer::One(Box::new(d));
        }
        let errors = d.errors.clone();
        let apps = vec![AppDescribe { source: "crate", package: only.package.clone(), app: d }];
        return Answer::Several(ProjectDescribe { protocol: PROJECT_PROTOCOL_VERSION, deploy_version: env!("CARGO_PKG_VERSION"), apps, errors });
    }
    let manifests: Vec<Manifest> = project.apps.iter().map(|a| a.app.manifest()).collect();
    let (mut seen, mut apps, mut own) = (Vec::new(), Vec::new(), Vec::new());
    for (a, m) in project.apps.iter().zip(&manifests) {
        let (envs, wrong) = a.environments(m, envs, true);
        let d = describe(&a.app, &envs);
        own.push((a.app.name(), d.errors.clone()));
        own.push((a.app.name(), wrong));
        apps.push(AppDescribe { source: "crate", package: a.package.clone(), app: d });
        seen.push(envs);
    }
    let mut errors = Vec::new();
    if apps.is_empty() {
        errors.push("the project has no apps; add one with `.app(..)`".to_owned());
    }
    // what is wrong with an environment is wrong for every app, but worth saying once
    let same = |e: &String| apps.iter().all(|a| a.app.errors.contains(e));
    for (app, errs) in own {
        for e in errs {
            let line = if same(&e) { e } else { format!("app `{app}`: {}", e.strip_prefix("app: ").unwrap_or(&e)) };
            if !errors.contains(&line) {
                errors.push(line);
            }
        }
    }
    let names: Vec<&str> = project.apps.iter().map(|a| a.app.name()).collect();
    errors.extend(crate::project::unused(envs, &manifests.iter().collect::<Vec<_>>(), &seen));
    errors.extend(crate::project::clashes(&names, &seen));
    errors.extend(crate::project::refused_users(&names, &seen));
    Answer::Several(ProjectDescribe { protocol: PROJECT_PROTOCOL_VERSION, deploy_version: env!("CARGO_PKG_VERSION"), apps, errors })
}

pub fn describe(app: &rondine::App, envs: &Environments) -> Describe {
    let mut manifest = app.manifest();
    if envs.assets.is_some() {
        manifest.buckets.push(rondine::blob::BucketDescriptor { name: rondine::assets::BUCKET, replicate: false });
    }
    let mut errors: Vec<String> = match app.validate() {
        Ok(()) => Vec::new(),
        Err(errs) => errs.into_iter().map(|e| format!("app: {e}")).collect(),
    };
    errors.extend(crate::check(&manifest, envs));
    Describe {
        protocol: PROTOCOL_VERSION,
        deploy_version: env!("CARGO_PKG_VERSION"),
        manifest,
        default_env: envs.default_env.clone(),
        assets: envs.assets.clone(),
        environments: envs.envs.iter().map(|(n, e)| EnvDescribe::new(app.name(), n, e)).collect(),
        errors,
    }
}

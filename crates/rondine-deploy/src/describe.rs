use crate::extension::vars_of;
use crate::topology::{Env, Environments, Replication, Target};
use rondine::app::Manifest;
use serde::Serialize;
use std::collections::BTreeMap;

/// Version of the CLI ⇄ deploy binary protocol. 2 added allowed origins, extensions, static files, private apps and
/// calls between apps, which an
/// older CLI would silently leave out. 3 added the log settings and telemetry. 4 added memory and scaling. 5 added
/// base images for jobs. 6 added user sign-in and email. 7 added domains. 8 added the exchange of tokens, with a secret.
pub const PROTOCOL_VERSION: u32 = 8;

/// What `<deploy binary> __rondine describe` prints.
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

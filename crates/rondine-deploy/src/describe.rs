use crate::topology::{Env, Environments, Replication, Target};
use rondine::app::Manifest;
use serde::Serialize;

/// Version of the CLI ⇄ deploy binary protocol.
pub const PROTOCOL_VERSION: u32 = 1;

/// What `<deploy binary> __rondine describe` prints.
#[derive(Debug, Serialize)]
pub struct Describe {
    pub protocol: u32,
    pub deploy_version: &'static str,
    pub manifest: Manifest,
    pub default_env: Option<String>,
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
}

impl EnvDescribe {
    fn new(name: &str, e: &Env) -> Self {
        EnvDescribe { name: name.to_owned(), production: e.production, targets: e.targets.clone(), leader: e.leader.clone(), replication: e.replication.clone(), vars: e.vars.clone(), secrets: e.secrets.clone(), allowed_origins: e.allowed_origins.clone() }
    }
}

pub fn describe(app: &rondine::App, envs: &Environments) -> Describe {
    let manifest = app.manifest();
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
        environments: envs.envs.iter().map(|(n, e)| EnvDescribe::new(n, e)).collect(),
        errors,
    }
}

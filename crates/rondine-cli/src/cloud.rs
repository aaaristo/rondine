//! `rondine preview | up | status | down | login | secret` for cloud environments.
//! Each target is handled by its provider's provisioner (AWS, Azure, GCP); this module only
//! selects targets, builds once per provider, prints plans and asks for confirmation.

use rondine::assets::AssetSet;
use std::sync::Arc;
use crate::describe::describe;
use crate::logs;
use crate::metrics;
use crate::extension::{self, Phase};
use crate::project::Project;
use crate::release::{self, Files, Release};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, Write};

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
    Workflows(crate::workflows::Asked),
    Down { yes: bool, delete_data: bool },
    Login,
    SecretSet { name: String },
    SecretList,
}

pub struct Selection {
    pub env: Option<String>,
    pub target: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Provider {
    Aws,
    Azure,
    Gcp,
    Cloudflare,
}

impl Provider {
    fn name(self) -> &'static str {
        match self {
            Provider::Aws => "aws",
            Provider::Azure => "azure",
            Provider::Gcp => "gcp",
            Provider::Cloudflare => "cloudflare",
        }
    }

    fn of(t: &Value) -> Result<Self, String> {
        match t["provider"].as_str() {
            Some("aws") => Ok(Provider::Aws),
            Some("azure") => Ok(Provider::Azure),
            Some("gcp") => Ok(Provider::Gcp),
            Some("cloudflare") => Ok(Provider::Cloudflare),
            Some(other) => Err(format!(
                "target `{}` uses {other}, which has no adapter yet",
                t["name"].as_str().unwrap_or("?")
            )),
            None => Err("target without a provider".to_owned()),
        }
    }
}

struct Env<'a> {
    name: String,
    production: bool,
    targets: Vec<&'a Value>,
    leader: Option<String>,
    json: &'a Value,
    local: bool,
    /// The project's folder, for the tools in it.
    root: std::path::PathBuf,
}

impl Env<'_> {
    /// What to do with the data lock: on for production, off if the code allows it, else as it is.
    fn lock_data(&self) -> Option<bool> {
        if self.json["allow_data_deletion"] == true {
            Some(false)
        } else {
            self.production.then_some(true)
        }
    }

    fn providers(&self) -> BTreeSet<Provider> {
        self.targets.iter().filter_map(|t| Provider::of(t).ok()).collect()
    }
}

fn strings(v: &Value) -> BTreeMap<String, String> {
    v.as_object()
        .map(|m| m.iter().filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_owned()))).collect())
        .unwrap_or_default()
}

fn select<'a>(root: &std::path::Path, d: &'a Value, sel: &Selection) -> Result<Env<'a>, String> {
    let errors: Vec<&str> = d["errors"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    if !errors.is_empty() {
        return Err(format!("the topology has problems (see `rondine describe`):\n  - {}", errors.join("\n  - ")));
    }
    let name = sel
        .env
        .clone()
        .or_else(|| d["default_env"].as_str().map(str::to_owned))
        .ok_or("no environment given and no default declared")?;
    let e = d["environments"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|e| e["name"] == name.as_str())
        .ok_or_else(|| format!("no environment named `{name}`"))?;
    let all: Vec<&Value> = e["targets"].as_array().into_iter().flatten().collect();
    let local = all.iter().all(|t| t["provider"] == "local");
    let mut targets = Vec::new();
    for t in &all {
        if sel.target.as_deref().is_some_and(|only| Some(only) != t["name"].as_str()) {
            continue;
        }
        if !local {
            Provider::of(t)?;
        }
        targets.push(*t);
    }
    if targets.is_empty() {
        return Err(format!("no matching target in environment `{name}`"));
    }
    let leader = e["leader"]
        .as_array()
        .and_then(|l| l.first())
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| (all.len() == 1).then(|| all[0]["name"].as_str().unwrap_or_default().to_owned()));
    Ok(Env { name, production: e["production"] == true, targets, leader, json: e, local, root: root.to_owned() })
}

// ------------------------------------------------------------------ plan views

struct StepView {
    kind: String,
    logical: String,
    physical: String,
    marker: &'static str,
    text: String,
}

struct PlanView {
    account: String,
    steps: Vec<StepView>,
    changes: bool,
}

struct StatusView {
    account: String,
    deployed: bool,
    code: Option<String>,
    last_modified: Option<String>,
    url: Option<String>,
}

/// The provisioners share the same plan and status shapes; this turns each into the CLI's view.
macro_rules! views {
    ($view:ident, $adapter:ident) => {
        mod $view {
            use super::{PlanView, StatusView, StepView};
            use ::$adapter::provision::{Change, Plan, Status};
            pub fn plan(p: &Plan) -> PlanView {
                PlanView {
                    account: p.account.clone(),
                    changes: p.has_changes(),
                    steps: p
                        .steps
                        .iter()
                        .map(|s| StepView {
                            kind: s.kind.to_string(),
                            logical: s.logical.clone(),
                            physical: s.physical.clone(),
                            marker: match s.change {
                                Change::Create => "+",
                                Change::Update(_) => "~",
                                Change::Delete => "-",
                                Change::Keep => " ",
                                Change::Orphan => "?",
                                Change::Attention(_) => "!",
                            },
                            text: s.change.to_string(),
                        })
                        .collect(),
                }
            }
            pub fn status(s: Status) -> StatusView {
                StatusView { account: s.account, deployed: s.deployed, code: s.code, last_modified: s.last_modified, url: s.url }
            }
        }
    };
}
views!(aws_view, rondine_aws);
views!(azure_view, rondine_azure);
views!(gcp_view, rondine_gcp);
views!(cf_view, rondine_cloudflare);

/// A deploy crate built with an older version doesn't say.
pub fn compute_of(t: &Value) -> rondine::compute::Compute {
    serde_json::from_value(t["compute"].clone()).unwrap_or_default()
}

fn print_plan(target: &str, plan: &PlanView) {
    println!("\n{target} (account {}):", plan.account);
    for s in &plan.steps {
        println!("  {} {:<9} {:<28} {:<48} {}", s.marker, s.kind, s.logical, s.physical, s.text);
    }
}

// ------------------------------------------------------------- per-provider glue

/// One target, in its provider's terms, with clients.
#[allow(clippy::large_enum_variant)] // there are only a few, never many
enum TargetCtx {
    Aws(rondine_aws::provision::TargetSpec, rondine_aws::provision::Clients),
    Azure(rondine_azure::provision::TargetSpec, rondine_azure::provision::Clients),
    Gcp(rondine_gcp::provision::TargetSpec, rondine_gcp::provision::Clients),
    Cloudflare(rondine_cloudflare::provision::TargetSpec, rondine_cloudflare::provision::Clients),
}

/// The SSO profile `rondine login` manages when an AWS target declares `.sso(..)` and no `.profile(..)`.
fn aws_profile(app: &str, t: &Value) -> Option<String> {
    if let Some(p) = t["profile"].as_str() {
        return Some(p.to_owned());
    }
    t["sso"].is_object().then(|| format!("rondine-{app}-{}", t["name"].as_str().unwrap_or("target")))
}

async fn aws_sdk(app: &str, t: &Value) -> aws_config::SdkConfig {
    use aws_config::{BehaviorVersion, Region};
    let mut loader =
        aws_config::defaults(BehaviorVersion::latest()).region(Region::new(t["region"].as_str().unwrap_or("us-east-1").to_owned()));
    if let Some(profile) = aws_profile(app, t) {
        // an explicit profile wins over any credentials in the environment
        loader = loader
            .profile_name(&profile)
            .credentials_provider(aws_config::profile::ProfileFileCredentialsProvider::builder().profile_name(&profile).build());
    }
    if let Ok(endpoint) = std::env::var("RONDINE_AWS_ENDPOINT") {
        loader = loader.endpoint_url(endpoint);
    }
    loader.load().await
}

fn gcp_token() -> std::sync::Arc<dyn rondine_gcp::rest::TokenSource> {
    // CI uses a credentials file; people use their gcloud sign-in
    if std::env::var("GOOGLE_APPLICATION_CREDENTIALS").is_ok() {
        if let Ok(t) = rondine_gcp::provision::adc_token() {
            return t;
        }
    }
    rondine_gcp::provision::gcloud_token()
}

fn string_list(v: &Value) -> Vec<String> {
    v.as_array().into_iter().flatten().filter_map(Value::as_str).map(str::to_owned).collect()
}

async fn target_ctx(app: &str, env: &Env<'_>, t: &Value, assets: Option<Arc<AssetSet>>) -> Result<TargetCtx, String> {
    let name = t["name"].as_str().unwrap_or_default().to_owned();
    let leader = env.leader.as_deref() == Some(name.as_str());
    let region = t["region"].as_str().unwrap_or_default().to_owned();
    let mut vars = strings(&env.json["vars"]);
    vars.extend(strings(&env.json["extension_vars"][&name]));
    if let Some(level) = env.json["log_level"].as_str() {
        vars.insert(rondine::log::LEVEL_VAR.to_owned(), level.to_owned());
    }
    if let Some(until) = env.json["log_payloads_until"].as_str() {
        vars.insert(rondine::watch::PAYLOADS_VAR.to_owned(), until.to_owned());
    }
    if env.json["telemetry"].is_object() {
        vars.insert(rondine::otel::OTLP_VAR.to_owned(), env.json["telemetry"].to_string());
    }
    if let Some(n) = env.json["encryption_keys"].as_u64().filter(|n| *n > 1) {
        vars.insert(rondine::encrypted::KEYS_VAR.to_owned(), n.to_string());
    }
    let secret_refs = strings(&t["secret_refs"]);
    let allowed_origins: Vec<String> = string_list(&env.json["allowed_origins"]);
    let suffix = t["suffix"].as_str().map(str::to_owned);
    let lock_data = env.lock_data();
    let backup_days = env.json["backup_days"].as_u64().map(|d| d as u32);
    let log_days = t["log_days"].as_u64().map(|d| d as u32);
    let private = env.json["private"] == true;
    let compute = compute_of(t);
    let callees: BTreeMap<String, rondine::calls::Callee> = serde_json::from_value(env.json["callees"].clone()).unwrap_or_default();
    Ok(match Provider::of(t)? {
        Provider::Aws => {
            let spec = rondine_aws::provision::TargetSpec {
                app: app.to_owned(),
                env: env.name.clone(),
                target: name,
                region: if region.is_empty() { "us-east-1".to_owned() } else { region },
                account: t["account"].as_str().map(str::to_owned),
                suffix,
                leader,
                vars,
                secret_refs,
                allowed_origins,
                data: None,
                lock_data,
                log_days,
                backup_days,
                assets,
                private,
                compute: compute.clone(),
                callees,
            };
            let sdk = aws_sdk(app, t).await;
            TargetCtx::Aws(spec, rondine_aws::provision::Clients::new(&sdk, std::env::var("RONDINE_AWS_ENDPOINT").is_ok()))
        }
        Provider::Azure => {
            let tenant = t["tenant"].as_str().map(str::to_owned);
            let spec = rondine_azure::provision::TargetSpec {
                app: app.to_owned(),
                env: env.name.clone(),
                target: name,
                region,
                account: t["subscription"].as_str().map(str::to_owned),
                tenant: tenant.clone(),
                suffix,
                leader,
                vars,
                secret_refs,
                allowed_origins,
                data: None,
                data_since: None,
                lock_data,
                log_days,
                backup_days,
                assets,
                private,
                compute: compute.clone(),
                app_registration: t["app_registration"].as_str().map(str::to_owned),
                // a deploy crate built with an older version doesn't say
                logs: serde_json::from_value(t["logs"].clone()).unwrap_or_default(),
                callees,
            };
            TargetCtx::Azure(spec, rondine_azure::provision::Clients::developer(tenant.as_deref()))
        }
        Provider::Gcp => {
            let spec = rondine_gcp::provision::TargetSpec {
                app: app.to_owned(),
                env: env.name.clone(),
                target: name,
                region,
                account: t["project"].as_str().map(str::to_owned),
                suffix,
                leader,
                vars,
                secret_refs,
                allowed_origins,
                data: None,
                lock_data,
                backup_days,
                assets,
                private,
                compute: compute.clone(),
                callees,
            };
            TargetCtx::Gcp(spec, rondine_gcp::provision::Clients::new(gcp_token()))
        }
        Provider::Cloudflare => {
            let spec = rondine_cloudflare::provision::TargetSpec {
                app: app.to_owned(),
                env: env.name.clone(),
                target: name,
                account: t["account"].as_str().map(str::to_owned),
                suffix,
                leader,
                vars,
                secret_refs,
                allowed_origins,
                lock_data,
                backup_days,
                assets,
                private,
                callees,
                public_url: None,
            };
            let clients = rondine_cloudflare::provision::Clients::developer(&rondine_cloudflare::provision::Tools::for_project(&env.root), &spec).map_err(s)?;
            TargetCtx::Cloudflare(spec, clients)
        }
    })
}

/// Build outputs: one compile per provider used by the environment.
#[derive(Default)]
struct Built {
    aws: Option<rondine_aws::provision::Artifact>,
    azure_binary: Option<Vec<u8>>,
    gcp: Option<rondine_gcp::provision::Artifact>,
    cloudflare: Option<rondine_cloudflare::provision::Artifact>,
    assets: Option<Arc<AssetSet>>,
}

/// Compiles the app once for each provider and saves the result as a release.
fn build_release(p: &Project, d: &Value, providers: &BTreeSet<Provider>) -> Result<Release, String> {
    // first, because a missing folder should not cost a build
    let web = d["assets"].as_str().map(|dir| crate::assets::read(&p.root, dir)).transpose()?;
    let mut out = BTreeMap::new();
    for provider in providers {
        let name = provider.name();
        let files = match provider {
            Provider::Cloudflare => crate::build::cloudflare_bundle(p)?.modules.into_iter().map(|m| (m.name, m.bytes)).collect(),
            _ => Files::from([(PROGRAM.to_owned(), crate::build::binary(p, name)?)]),
        };
        out.insert(name.to_owned(), files);
    }
    if let Some(files) = web {
        out.insert(crate::assets::PROVIDER.to_owned(), files);
    }
    let release = Release::new(d["manifest"].clone(), out);
    let dir = release.save(&release::store(&p.root))?;
    println!("rondine: release {} saved in {}", release.id, dir.display());
    Ok(release)
}

/// The executable's file name inside a release.
const PROGRAM: &str = "app";

/// Turns a release into what the environment's provisioners upload.
fn load_built(release: &Release, dir: &std::path::Path, env: &Env<'_>) -> Result<Built, String> {
    let mut built = Built::default();
    if let Some(files) = release.providers.get(crate::assets::PROVIDER) {
        built.assets = Some(Arc::new(crate::assets::from_release(files)?));
    }
    for provider in env.providers() {
        let name = provider.name();
        let missing = || format!("release {} has no {name} build; run `rondine build {}`", release.id, env.name);
        let files = release.providers.get(name).ok_or_else(missing)?;
        let program = || files.get(PROGRAM).ok_or_else(missing);
        match provider {
            Provider::Aws => built.aws = Some(crate::build::aws_artifact(program()?)),
            Provider::Azure => {
                rondine_azure::provision::check_binary(program()?).map_err(s)?;
                built.azure_binary = Some(program()?.clone());
            }
            Provider::Gcp => built.gcp = Some(rondine_gcp::provision::Artifact::from_binary(program()?).map_err(s)?),
            Provider::Cloudflare => {
                built.cloudflare = Some(rondine_cloudflare::provision::Bundle::from_dir(&dir.join(name)).map_err(s)?)
            }
        }
    }
    Ok(built)
}

/// What the target has instead of the environment's value.
fn target_var<'a>(env: &'a Env<'_>, t: &Value, var: &str) -> Option<&'a str> {
    env.json["extension_vars"][t["name"].as_str().unwrap_or_default()][var].as_str()
}

/// A release may be older than the deploy crate, whose checks only cover the current app.
fn check_release(release: &Release, app: &str, env: &Env<'_>) -> Result<(), String> {
    let id = &release.id;
    let theirs = release.manifest["app"].as_str().unwrap_or_default();
    if theirs != app {
        return Err(format!("release {id} is for app `{theirs}`, not `{app}`"));
    }
    let list = |k: &str| release.manifest[k].as_array().cloned().unwrap_or_default();
    for v in list("vars") {
        let name = v["name"].as_str().unwrap_or_default();
        let from_targets =
            !env.targets.is_empty() && env.targets.iter().all(|t| target_var(env, t, name).is_some());
        if v["default"].is_null() && env.json["vars"][name].is_null() && !from_targets {
            return Err(format!("release {id} needs the variable `{name}`, which environment `{}` does not set", env.name));
        }
    }
    let provided = env.json["secrets"].as_array().cloned().unwrap_or_default();
    let needed = without_unneeded_keys(release.manifest.clone(), env);
    for v in needed["secrets"].as_array().into_iter().flatten() {
        if !provided.contains(&v["name"]) {
            return Err(format!("release {id} needs the secret {}, which environment `{}` does not provide", v["name"], env.name));
        }
    }
    Ok(())
}

/// `rondine build`: one release for the providers of `env`, or of every environment.
pub fn build(p: &Project, env: Option<String>) -> Result<(), String> {
    let d = describe(p)?;
    let names: Vec<String> = match env {
        Some(e) => vec![e],
        None => d["environments"].as_array().into_iter().flatten().filter_map(|e| e["name"].as_str().map(str::to_owned)).collect(),
    };
    let mut providers = BTreeSet::new();
    for name in names {
        providers.extend(select(&p.root, &d, &Selection { env: Some(name), target: None })?.providers());
    }
    if providers.is_empty() {
        return Err("nothing to build: only local targets".to_owned());
    }
    let release = build_release(p, &d, &providers)?;
    println!("deploy it with: rondine up <env> --artifact {}", release.id);
    Ok(())
}

struct Manifests {
    aws: rondine_aws::provision::ManifestSpec,
    azure: rondine_azure::provision::ManifestSpec,
    gcp: rondine_gcp::provision::ManifestSpec,
    cloudflare: rondine_cloudflare::provision::ManifestSpec,
}

impl Manifests {
    fn from_json(v: &Value) -> Result<Self, String> {
        Ok(Manifests {
            aws: rondine_aws::provision::ManifestSpec::from_json(v).map_err(s)?,
            azure: rondine_azure::provision::ManifestSpec::from_json(v).map_err(s)?,
            gcp: rondine_gcp::provision::ManifestSpec::from_json(v).map_err(s)?,
            cloudflare: rondine_cloudflare::provision::ManifestSpec::from_json(v).map_err(s)?,
        })
    }
}

fn s<E: std::fmt::Display>(e: E) -> String {
    e.to_string()
}

impl TargetCtx {
    fn target(&self) -> &str {
        match self {
            TargetCtx::Aws(t, _) => &t.target,
            TargetCtx::Azure(t, _) => &t.target,
            TargetCtx::Gcp(t, _) => &t.target,
            TargetCtx::Cloudflare(t, _) => &t.target,
        }
    }

    /// Azure packages differ per target (timer functions for `once_globally` schedules only on the leader).
    fn azure_artifact(&self, m: &Manifests, built: &Built) -> Result<Option<rondine_azure::provision::Artifact>, String> {
        match (self, &built.azure_binary) {
            (TargetCtx::Azure(t, _), Some(bin)) => Ok(Some(rondine_azure::provision::package(&m.azure, t, bin).map_err(s)?)),
            _ => Ok(None),
        }
    }

    /// Uses the copy of the tables that the cloud says is in use, or `want` (`original` or a copy).
    async fn use_data(&mut self, m: &Manifests, want: Option<&str>) -> Result<(), String> {
        let copy = match want {
            None => None,
            Some("original") => Some(None),
            Some(v) if rondine::restore::is_copy_name(v) => Some(Some(v.to_owned())),
            Some(v) => return Err(format!("`{v}` is not a copy of the tables; use a name that `rondine restore` printed, or `original`")),
        };
        macro_rules! use_data {
            ($t:expr, $c:expr, $adapter:ident, $manifest:expr) => {{
                $t.data = match copy {
                    Some(c) => c,
                    None => $adapter::provision::data_in_use($c, $t).await.map_err(s)?,
                };
                // never point an app at tables that aren't there: `up` would create empty ones
                if want.is_some() || $t.data.is_some() {
                    $adapter::provision::check_data($c, $t, $manifest).await.map_err(s)?;
                }
            }};
        }
        match self {
            TargetCtx::Aws(t, c) => use_data!(t, c, rondine_aws, &m.aws),
            TargetCtx::Azure(t, c) => {
                use_data!(t, c, rondine_azure, &m.azure);
                t.data_since = rondine_azure::provision::data_since(c, t).await.map_err(s)?;
            }
            TargetCtx::Gcp(t, c) => use_data!(t, c, rondine_gcp, &m.gcp),
            TargetCtx::Cloudflare(..) if want.is_some() => return Err(NO_COPIES.to_owned()),
            TargetCtx::Cloudflare(..) => {}
        }
        Ok(())
    }

    async fn restore(&self, m: &Manifests, to: rondine::Timestamp, log: &(dyn Fn(String) + Sync)) -> Result<(), String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::restore(c, t, &m.aws, to, log).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::restore(c, t, &m.azure, to, log).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::restore(c, t, &m.gcp, to, log).await.map_err(s),
            TargetCtx::Cloudflare(..) => Err(NO_COPIES.to_owned()),
        }
    }

    async fn plan(&self, m: &Manifests, built: &Built) -> Result<PlanView, String> {
        Ok(match self {
            TargetCtx::Aws(t, c) => {
                let hash = built.aws.as_ref().map(|a| a.hash.as_str());
                aws_view::plan(&rondine_aws::provision::plan(c, t, &m.aws, hash).await.map_err(s)?)
            }
            TargetCtx::Azure(t, c) => {
                let artifact = self.azure_artifact(m, built)?;
                let hash = artifact.as_ref().map(|a| a.hash.as_str());
                azure_view::plan(&rondine_azure::provision::plan(c, t, &m.azure, hash).await.map_err(s)?)
            }
            TargetCtx::Gcp(t, c) => {
                let hash = built.gcp.as_ref().map(|a| a.hash.as_str());
                gcp_view::plan(&rondine_gcp::provision::plan(c, t, &m.gcp, hash).await.map_err(s)?)
            }
            TargetCtx::Cloudflare(t, c) => {
                let hash = built.cloudflare.as_ref().map(|a| a.hash.as_str());
                cf_view::plan(&rondine_cloudflare::provision::plan(c, t, &m.cloudflare, hash).await.map_err(s)?)
            }
        })
    }

    async fn apply(&self, m: &Manifests, built: &Built, log: &(dyn Fn(String) + Sync)) -> Result<Option<String>, String> {
        Ok(match self {
            TargetCtx::Aws(t, c) => {
                let a = built.aws.as_ref().ok_or("no AWS build")?;
                rondine_aws::provision::apply(c, t, &m.aws, a, log).await.map_err(s)?.url
            }
            TargetCtx::Azure(t, c) => {
                let a = self.azure_artifact(m, built)?.ok_or("no Azure build")?;
                rondine_azure::provision::apply(c, t, &m.azure, &a, log).await.map_err(s)?.url
            }
            TargetCtx::Gcp(t, c) => {
                let a = built.gcp.as_ref().ok_or("no GCP build")?;
                rondine_gcp::provision::apply(c, t, &m.gcp, a, log).await.map_err(s)?.url
            }
            TargetCtx::Cloudflare(t, c) => {
                let a = built.cloudflare.as_ref().ok_or("no Cloudflare build")?;
                rondine_cloudflare::provision::apply(c, t, &m.cloudflare, a, log).await.map_err(s)?.url
            }
        })
    }

    async fn status(&self) -> Result<StatusView, String> {
        Ok(match self {
            TargetCtx::Aws(t, c) => aws_view::status(rondine_aws::provision::status(c, t).await.map_err(s)?),
            TargetCtx::Azure(t, c) => azure_view::status(rondine_azure::provision::status(c, t).await.map_err(s)?),
            TargetCtx::Gcp(t, c) => gcp_view::status(rondine_gcp::provision::status(c, t).await.map_err(s)?),
            TargetCtx::Cloudflare(t, c) => cf_view::status(rondine_cloudflare::provision::status(c, t).await.map_err(s)?),
        })
    }

    fn keeps_logs(&self) -> bool {
        !matches!(self, TargetCtx::Azure(t, _) if t.logs == rondine_azure::provision::Logs::Off)
    }

    async fn logs(&self, q: &rondine::log::Query, now: rondine::Timestamp) -> Result<Vec<rondine::log::Stored>, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::logs(c, t, q).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::logs(c, t, q).await.map_err(s),
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::logs(c, t, q, now).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::logs(c, t, q).await.map_err(s),
        }
    }

    async fn metrics(&self, m: &Manifests, w: rondine::metrics::Window) -> Result<rondine::metrics::Metrics, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::metrics(c, t, &m.aws, w).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::metrics(c, t, &m.azure, w).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::metrics(c, t, &m.gcp, w).await.map_err(s),
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::metrics(c, t, &m.cloudflare, w).await.map_err(s),
        }
    }

    /// Asks the deployed app itself (see [`rondine::operate`]).
    async fn operate(&self, op: &rondine::operate::Operation) -> Result<Value, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::operate(c, t, op).await,
            TargetCtx::Azure(t, c) => rondine_azure::provision::operate(c, t, op).await,
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::operate(c, t, op).await,
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::operate(c, t, op).await,
        }
        .map_err(|e| e.message().to_owned())
    }

    async fn down(&self, m: &Manifests, delete_data: bool, log: &(dyn Fn(String) + Sync)) -> Result<(), String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::down(c, t, &m.aws, delete_data, log).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::down(c, t, &m.azure, delete_data, log).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::down(c, t, &m.gcp, delete_data, log).await.map_err(s),
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::down(c, t, &m.cloudflare, delete_data, log).await.map_err(s),
        }
    }

    async fn data_locked(&self, m: &Manifests) -> Result<bool, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::data_locked(c, t, &m.aws).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::data_locked(c, t, &m.azure).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::data_locked(c, t, &m.gcp).await.map_err(s),
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::data_locked(c, t, &m.cloudflare).await.map_err(s),
        }
    }

    async fn secret_set(&self, name: &str, value: &str) -> Result<String, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::secret_set(c, t, name, value).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::secret_set(c, t, name, value).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::secret_set(c, t, name, value).await.map_err(s),
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::secret_set(c, t, name, value).await.map_err(s),
        }
    }

    /// The value of an encryption key, to copy it to another target; `None` where it can't be read.
    async fn key_value(&self, name: &str) -> Result<Option<String>, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::secret_value(c, t, name).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::secret_value(c, t, name).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::secret_value(c, t, name).await.map_err(s),
            TargetCtx::Cloudflare(..) => Ok(None), // Workers secrets are write-only
        }
    }

    /// Whether the secret has a value, without reading it.
    async fn secret_is_set(&self, name: &str) -> Result<bool, String> {
        use rondine_aws::provision::SecretStatus as AwsS;
        use rondine_azure::provision::SecretStatus as AzS;
        use rondine_cloudflare::provision::SecretStatus as CfS;
        use rondine_gcp::provision::SecretStatus as GcpS;
        Ok(match self {
            TargetCtx::Aws(t, c) => matches!(rondine_aws::provision::secret_status(c, t, name).await.map_err(s)?, AwsS::Set),
            TargetCtx::Azure(t, c) => matches!(rondine_azure::provision::secret_status(c, t, name).await.map_err(s)?, AzS::Set),
            TargetCtx::Gcp(t, c) => matches!(rondine_gcp::provision::secret_status(c, t, name).await.map_err(s)?, GcpS::Set),
            TargetCtx::Cloudflare(t, c) => {
                matches!(rondine_cloudflare::provision::secret_status(c, t, name).await.map_err(s)?, CfS::Set)
            }
        })
    }
}

// --------------------------------------------------------------- extensions

impl TargetCtx {
    /// The real names of the app's resources, for extensions.
    fn names(&self, m: &Manifests, account: &str) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        let mut add = |k: &str, v: String| {
            out.insert(k.to_owned(), v);
        };
        macro_rules! data {
            ($m:expr, $table:expr, $bucket:expr, $queue:expr) => {
                $m.tables.iter().for_each(|x| add(&format!("table/{}", x.name), $table(&x.name)));
                $m.buckets.iter().for_each(|x| add(&format!("bucket/{}", x.name), $bucket(&x.name)));
                $m.queues.iter().for_each(|x| add(&format!("queue/{}", x.name), $queue(&x.name)));
            };
        }
        match self {
            TargetCtx::Aws(t, _) => {
                let n = rondine_aws::provision::Names::new(t);
                data!(m.aws, |x: &str| n.table(x), |x: &str| n.bucket(x, account, &t.region), |x: &str| n.queue(x));
                add("function", n.function());
                add("identity", n.role());
            }
            TargetCtx::Azure(t, _) => {
                let n = rondine_azure::provision::Names::new(t);
                data!(m.azure, |x: &str| n.container(x), |x: &str| n.blob_container(x), |x: &str| n.queue(x));
                add("function", n.function_app());
                add("resource_group", n.resource_group());
                add("cosmos_account", n.cosmos_account());
                add("database", n.database(&t.app));
                add("storage_account", n.storage_account());
                add("key_vault", n.key_vault());
            }
            TargetCtx::Gcp(t, _) => {
                let n = rondine_gcp::provision::Names::new(t);
                let project = t.account.as_deref().unwrap_or(account);
                data!(m.gcp, |x: &str| n.collection(x), |x: &str| n.bucket(x, project, &t.region), |x: &str| n.topic(x));
                add("function", n.service());
                add("identity", format!("{}@{project}.iam.gserviceaccount.com", n.runtime_account()));
            }
            TargetCtx::Cloudflare(t, _) => {
                let n = rondine_cloudflare::provision::Names::new(t);
                // tables live inside the Worker's Durable Objects, so they have no name of their own
                m.cloudflare.buckets.iter().for_each(|x| add(&format!("bucket/{}", x.name), n.bucket(&x.name)));
                m.cloudflare.queues.iter().for_each(|x| add(&format!("queue/{}", x.name), n.queue(&x.name)));
                add("function", n.script());
            }
        }
        out
    }

    /// Runs one phase of the target's extensions, if it has any. The status request also checks
    /// that the credentials belong to the declared account, before any extension runs.
    async fn extensions(&self, p: &Project, app: &str, env: &Env<'_>, t: &Value, m: &Manifests, phase: Phase) -> Result<Vec<Value>, String> {
        if t["extensions"].as_array().is_none_or(Vec::is_empty) {
            return Ok(Vec::new());
        }
        let status = self.status().await?;
        let aws = matches!(self, TargetCtx::Aws(..));
        let request = extension::Request {
            env: &env.name,
            target: self.target(),
            names: self.names(m, &status.account),
            url: status.url,
            profile: aws_profile(app, t).filter(|_| aws),
            endpoint: std::env::var("RONDINE_AWS_ENDPOINT").ok().filter(|_| aws),
        };
        extension::run(p, phase, &request)
    }
}

/// Adds the extensions' steps to the preview. Returns whether any of them is a change.
fn add_extension_steps(plan: &mut PlanView, steps: &[Value]) -> bool {
    let mut changes = false;
    for s in steps {
        let text = |k: &str| s[k].as_str().unwrap_or_default().to_owned();
        let why = text("why");
        let (marker, line) = match s["change"].as_str().unwrap_or_default() {
            "create" => ("+", "create".to_owned()),
            "update" => ("~", format!("update ({why})")),
            "delete" => ("-", "delete".to_owned()),
            "keep" => (" ", "no change".to_owned()),
            _ => ("!", format!("attention: {why}")),
        };
        changes |= matches!(marker, "+" | "~" | "-");
        plan.steps.push(StepView { kind: text("kind"), logical: text("extension"), physical: text("name"), marker, text: line });
    }
    changes
}

// ---------------------------------------------------------------- encryption

/// The secrets with the environment's encryption keys, if the app has encrypted fields.
fn encryption_keys(manifest: &Value, env: &Env<'_>) -> Vec<String> {
    let needed = manifest["tables"].as_array().into_iter().flatten().any(|t| t["encrypted"].as_array().is_some_and(|f| !f.is_empty()));
    let count = if needed { env.json["encryption_keys"].as_u64().unwrap_or(1) } else { 0 };
    (1..=count as u32).map(rondine::encrypted::key_name).collect()
}

/// Shows in the plan that `up` creates the keys that a target doesn't have yet, and returns them.
fn missing_keys(plan: &mut PlanView, keys: &[String]) -> Vec<String> {
    let mut missing = Vec::new();
    for step in plan.steps.iter_mut().filter(|x| x.kind == "secret" && x.marker == "!" && x.text.contains("no value yet") && keys.contains(&x.logical)) {
        step.marker = "+";
        step.text = "create (encrypted fields can't be read without it)".to_owned();
        missing.push(step.logical.clone());
    }
    missing
}

/// A value for each missing key: the one another target of the environment has, or else a new one.
async fn key_values(app: &str, env: &Env<'_>, missing: &BTreeSet<String>) -> Result<BTreeMap<String, String>, String> {
    let mut values = BTreeMap::new();
    if missing.is_empty() {
        return Ok(values);
    }
    let mut targets = Vec::new();
    for t in env.json["targets"].as_array().into_iter().flatten() {
        targets.push(target_ctx(app, env, t, None).await?);
    }
    for name in missing {
        let mut unreadable = None;
        for t in &targets {
            if t.secret_is_set(name).await? {
                match t.key_value(name).await? {
                    Some(v) => {
                        rondine::encrypted::parse_key(&v).map_err(|e| format!("{}: `{name}`: {e}", t.target()))?;
                        values.insert(name.clone(), v);
                        break;
                    }
                    None => unreadable = Some(t.target().to_owned()),
                }
            }
        }
        if values.contains_key(name) {
            continue;
        }
        if let Some(t) = unreadable {
            return Err(format!(
                "`{t}` already has the encryption key `{name}`, and Cloudflare doesn't let anyone read it again, so the other targets can't \
                 get the same one.\nTo give another target a key of its own (then never replicate tables between the two): \
                 `openssl rand -base64 32`, and store it with `rondine secret set {} {name} --target <target>`",
                env.name
            ));
        }
        let mut random = [0u8; 32];
        getrandom::getrandom(&mut random).map_err(|e| format!("no randomness for a key: {e}"))?;
        values.insert(name.clone(), rondine::encrypted::key_text(random));
    }
    Ok(values)
}

async fn store_keys(ctx: &TargetCtx, missing: &[String], values: &BTreeMap<String, String>) -> Result<(), String> {
    for name in missing {
        let id = ctx.secret_set(name, &values[name]).await?;
        println!("  encryption key stored in {id}");
    }
    Ok(())
}

// ------------------------------------------------------------------- helpers

fn runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(s)
}

fn now() -> rondine::Timestamp {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    rondine::Timestamp::from_millis(since.as_millis() as i64)
}

fn confirm(question: &str, expected: &str) -> bool {
    print!("{question} ");
    let _ = std::io::stdout().flush();
    let mut line = String::new();
    let _ = std::io::stdin().lock().read_line(&mut line);
    line.trim() == expected
}

/// Reads one line from stdin, without echo when it is a terminal.
fn read_secret(prompt: &str) -> Result<String, String> {
    use std::io::IsTerminal;
    let tty = std::io::stdin().is_terminal();
    if tty {
        print!("{prompt}");
        let _ = std::io::stdout().flush();
        let _ = std::process::Command::new("stty").arg("-echo").stdin(std::process::Stdio::inherit()).status();
    }
    let mut line = String::new();
    let read = std::io::stdin().lock().read_line(&mut line);
    if tty {
        let _ = std::process::Command::new("stty").arg("echo").stdin(std::process::Stdio::inherit()).status();
        println!();
    }
    read.map_err(s)?;
    let value = line.trim_end_matches(['\n', '\r']).to_owned();
    if value.is_empty() {
        return Err("empty value".to_owned());
    }
    Ok(value)
}

fn local_secrets_path(p: &Project) -> std::path::PathBuf {
    p.root.join(".rondine").join("secrets.local.json")
}

fn local_secrets(p: &Project) -> BTreeMap<String, String> {
    std::fs::read_to_string(local_secrets_path(p)).ok().and_then(|t| serde_json::from_str(&t).ok()).unwrap_or_default()
}

/// The manifest without the keys of models that this environment doesn't use, because its cloud hosts the
/// ones it chose. One that it provides anyway stays.
fn without_unneeded_keys(mut manifest: Value, env: &Env<'_>) -> Value {
    let list = |k: &str| manifest[k].as_array().cloned().unwrap_or_default();
    let (vars, provided) = (list("vars"), env.json["secrets"].as_array().cloned().unwrap_or_default());
    let mut chosen: Vec<(String, Option<String>)> = Vec::new();
    for m in list("models") {
        let var = m["var"].as_str().unwrap_or_default();
        let default = vars.iter().find(|v| v["name"] == var).and_then(|v| v["default"].as_str()).unwrap_or_default();
        for t in &env.targets {
            let setting = target_var(env, t, var).or(env.json["vars"][var].as_str()).unwrap_or(default);
            chosen.push((setting.to_owned(), m["key"].as_str().map(str::to_owned)));
        }
    }
    let unneeded = rondine::hosted::unneeded_keys(chosen.iter().map(|(s, k)| (s.as_str(), k.as_deref())));
    if let Some(secrets) = manifest["secrets"].as_array_mut() {
        secrets.retain(|s| provided.contains(&s["name"]) || !s["name"].as_str().is_some_and(|n| unneeded.contains(&n)));
    }
    manifest
}

/// The manifest with exactly the secrets this environment needs, those of its telemetry and its encryption
/// keys included.
fn with_telemetry(manifest: Value, env: &Env<'_>) -> Value {
    let mut manifest = without_unneeded_keys(manifest, env);
    for name in env.json["telemetry"]["secret_headers"].as_object().into_iter().flat_map(|h| h.values()) {
        if let Some(have) = manifest["secrets"].as_array_mut().filter(|a| !a.iter().any(|s| s["name"] == *name)) {
            have.push(serde_json::json!({ "name": name }));
        }
    }
    let keys = encryption_keys(&manifest, env);
    if let Some(have) = manifest["secrets"].as_array_mut() {
        have.extend(keys.iter().map(|name| serde_json::json!({ "name": name })));
    }
    manifest
}

fn check_secret(declared: &[String], env: &Env<'_>, name: &str) -> Result<(), String> {
    if !declared.iter().any(|d| d == name) {
        return Err(format!("the app does not declare a secret named `{name}`"));
    }
    if !rondine::encrypted::is_key_name(name) && !env.json["secrets"].as_array().is_some_and(|a| a.iter().any(|s| s == name)) {
        return Err(format!("environment `{}` does not provide `{name}`; add `.secret(\"{name}\")` to it", env.name));
    }
    Ok(())
}

const NO_COPIES: &str = "Cloudflare can't restore tables into a copy; `rondine rollback` takes the live ones back in place";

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
    let log = |line: String| println!("    {line}");

    // local environments: only secrets are managed here; running them is `rondine start`
    if env.local {
        return match cmd {
            Command::SecretSet { name } => {
                check_secret(&declared_secrets, &env, &name)?;
                let value = read_secret(&format!("value for {name} in `{}`: ", env.name))?;
                if rondine::encrypted::is_key_name(&name) {
                    rondine::encrypted::parse_key(&value)?;
                }
                let mut all = local_secrets(p);
                all.insert(name.clone(), value);
                let path = local_secrets_path(p);
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent).map_err(s)?;
                }
                std::fs::write(&path, serde_json::to_string_pretty(&all).unwrap_or_default()).map_err(s)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
                }
                println!("stored `{name}` in {} (gitignored)", path.display());
                Ok(())
            }
            Command::SecretList => {
                let set = local_secrets(p);
                for name in &declared_secrets {
                    println!("  {name:<24} {}", if set.contains_key(name) { "set" } else { "MISSING" });
                }
                Ok(())
            }
            _ => Err(format!("environment `{}` only has a local target; use `rondine start --env {}`", env.name, env.name)),
        };
    }

    let rt = runtime()?;
    match cmd {
        Command::Preview { ref artifact } | Command::Up { ref artifact, .. } => {
            let (release, dir) = match artifact {
                Some(a) => release::load(&p.root, a)?,
                None => {
                    let r = build_release(p, &d, &env.providers())?;
                    release::load(&p.root, &r.id)?
                }
            };
            check_release(&release, &app, &env)?;
            // code and resources always come from the same release
            let manifests = Manifests::from_json(&with_telemetry(release.manifest.clone(), &env))?;
            let built = load_built(&release, &dir, &env)?;
            println!("rondine: release {}", release.id);
            let keys = encryption_keys(&release.manifest, &env);
            let data = match &cmd {
                Command::Up { data, .. } => data.clone(),
                _ => None,
            };
            rt.block_on(async {
                let mut plans = Vec::new();
                for t in &env.targets {
                    let mut ctx = target_ctx(&app, &env, t, built.assets.clone()).await?;
                    ctx.use_data(&manifests, data.as_deref()).await?;
                    let mut plan = ctx.plan(&manifests, &built).await?;
                    let steps = ctx.extensions(p, &app, &env, t, &manifests, Phase::Plan).await?;
                    let extend = add_extension_steps(&mut plan, &steps);
                    let missing = missing_keys(&mut plan, &keys);
                    let one_more = rondine::encrypted::key_name(keys.len() as u32 + 1);
                    if !keys.is_empty() && ctx.secret_is_set(&one_more).await? {
                        return Err(format!("{} has the encryption key `{one_more}`; without `.encryption_keys({})`, the app couldn't read the values that use it", ctx.target(), keys.len() + 1));
                    }
                    print_plan(ctx.target(), &plan);
                    for n in compute_of(t).notes(t["provider"].as_str().unwrap_or_default()) {
                        println!("  note: {n}");
                    }
                    plans.push((ctx, plan, *t, extend, missing));
                }
                let Command::Up { yes, .. } = cmd else {
                    println!("\napply exactly this with: rondine up {} --artifact {}", env.name, release.id);
                    return Ok(());
                };
                if !plans.iter().any(|(_, p, _, extend, missing)| p.changes || *extend || !missing.is_empty()) {
                    println!("\nenvironment `{}` is up to date", env.name);
                    return Ok(());
                }
                let missing: BTreeSet<String> = plans.iter().flat_map(|p| p.4.iter().cloned()).collect();
                let values = key_values(&app, &env, &missing).await?;
                if !missing.is_empty() {
                    // a key that only Cloudflare has can't be read again, so if something fails, it is not there first
                    plans.sort_by_key(|p| matches!(p.0, TargetCtx::Cloudflare(..)));
                }
                let (prompt, expected) = if env.production {
                    (format!("\n`{}` is a production environment. Type its name to apply:", env.name), env.name.clone())
                } else {
                    ("\nApply these changes? [y/N]".to_owned(), "y".to_owned())
                };
                if let Some(d) = &data {
                    println!("\nThe app will use the tables of `{d}`. What was written to the ones it uses now stays there.");
                }
                if !yes && !confirm(&prompt, &expected) {
                    return Err("cancelled".to_owned());
                }
                for (ctx, plan, t, extend, missing) in &plans {
                    if !plan.changes && !extend && missing.is_empty() {
                        continue;
                    }
                    println!("\napplying {}:", ctx.target());
                    // before the new version, if there is a place for them already
                    let early = !missing.is_empty() && ctx.status().await?.deployed;
                    if early {
                        store_keys(ctx, missing, &values).await?;
                    }
                    if plan.changes {
                        if let Some(url) = ctx.apply(&manifests, &built, &log).await? {
                            println!("  {} is live at {url}", ctx.target());
                        }
                    }
                    if !early {
                        store_keys(ctx, missing, &values).await?;
                    }
                    // also when only the app changed: an extension may depend on it
                    ctx.extensions(p, &app, &env, t, &manifests, Phase::Apply).await?;
                }
                Ok(())
            })
        }
        Command::Rollback { to, yes } => rt.block_on(async {
            let to = to.map(|t| rondine::restore::parse_time(&t)).transpose().map_err(s)?;
            let mut targets = Vec::new();
            for t in &env.targets {
                match target_ctx(&app, &env, t, None).await? {
                    TargetCtx::Cloudflare(t, c) => targets.push((t, c)),
                    ctx => {
                        return Err(format!("{} can't go back in place; use `rondine restore` and `rondine repoint`, or choose a target with `--target`", ctx.target()))
                    }
                }
            }
            match to {
                Some(to) => println!("This takes the live tables of `{}` back to {to}. Everything written since is lost, unless you undo it.", env.name),
                None => println!("This takes back the last rollback of `{}`. Everything written since that rollback is lost.", env.name),
            }
            println!("The app is paused meanwhile: requests get a 503, queue messages wait, and schedules are skipped. Files stay as they are.");
            if (!yes || env.production) && !confirm(&format!("Type `{}` to continue:", env.name), &env.name) {
                return Err("cancelled".to_owned());
            }
            for (t, c) in &targets {
                println!("{}:", t.target);
                rondine_cloudflare::provision::rollback(c, t, to, &log).await.map_err(s)?;
            }
            if to.is_some() {
                println!("\nto take this back: rondine rollback {} --undo", env.name);
            }
            Ok(())
        }),
        Command::Restore { to, yes } => rt.block_on(async {
            let to = rondine::restore::parse_time(&to).map_err(s)?;
            let manifests = Manifests::from_json(manifest)?;
            let name = rondine::restore::copy_name(to);
            println!("This restores the tables of `{}`, as they were at {to}, into the new copy `{name}`.", env.name);
            println!("The app keeps using the tables it has. The copy costs money until you delete it. Files aren't restored.");
            if !yes && !confirm("Continue? [y/N]", "y") {
                return Err("cancelled".to_owned());
            }
            for t in &env.targets {
                let mut ctx = target_ctx(&app, &env, t, None).await?;
                ctx.use_data(&manifests, None).await?;
                println!("{}:", ctx.target());
                ctx.restore(&manifests, to, &log).await?;
            }
            println!("\nlet the app use it with: rondine repoint {} --data {name}", env.name);
            Ok(())
        }),
        Command::Status => rt.block_on(async {
            for t in &env.targets {
                let ctx = target_ctx(&app, &env, t, None).await?;
                let st = ctx.status().await?;
                println!("{} (account {}):", ctx.target(), st.account);
                if st.deployed {
                    println!("  deployed   {}", st.last_modified.unwrap_or_default());
                    println!("  code       {}", st.code.unwrap_or_default());
                    println!("  url        {}", st.url.unwrap_or_default());
                } else {
                    println!("  not deployed");
                }
            }
            Ok(())
        }),
        Command::Workflows(asked) => rt.block_on(async {
            use crate::workflows;
            if !asked.is_list() && env.targets.len() > 1 {
                return Err(format!("`{}` has {} targets, and a run belongs to one of them; choose it with `--target`", env.name, env.targets.len()));
            }
            if let Some(question) = asked.question() {
                if !confirm(&question, "y") {
                    return Err("cancelled".to_owned());
                }
            }
            let op = asked.operation()?;
            let mut targets = Vec::new();
            for t in &env.targets {
                targets.push(target_ctx(&app, &env, t, None).await?);
            }
            let answers = futures::future::join_all(targets.iter().map(|t| t.operate(&op))).await;
            let mut failed = Vec::new();
            for (t, answer) in targets.iter().zip(answers) {
                if targets.len() > 1 {
                    println!("{}:", t.target());
                }
                match answer {
                    Ok(v) => workflows::print(&asked, v, now())?.iter().for_each(|l| println!("{l}")),
                    // one cloud's trouble doesn't hide the others
                    Err(e) if targets.len() > 1 => {
                        println!("  {e}");
                        failed.push(t.target().to_owned());
                    }
                    Err(e) => return Err(e),
                }
            }
            if failed.is_empty() { Ok(()) } else { Err(format!("cannot read the runs of {}", failed.join(", "))) }
        }),
        Command::Metrics { since } => {
            let until = now();
            let w = rondine::metrics::Window { since: until - logs::parse_since(&since)?, until };
            rt.block_on(async {
                let manifests = Manifests::from_json(manifest)?;
                let mut targets = Vec::new();
                for t in &env.targets {
                    targets.push(target_ctx(&app, &env, t, None).await?);
                }
                let read = targets.iter().map(|t| async {
                    let q = rondine::log::Query { since: w.since, trace: None };
                    let lines = async { if t.keeps_logs() { Some(t.logs(&q, until).await) } else { None } };
                    futures::join!(t.metrics(&manifests, w), lines)
                });
                let mut failed = 0;
                for (t, (cloud, lines)) in targets.iter().zip(futures::future::join_all(read).await) {
                    println!("{} (last {since}):", t.target());
                    match cloud {
                        Ok(m) => metrics::from_cloud(&m).iter().for_each(|l| println!("{}", l.trim_end())),
                        // one cloud's trouble doesn't hide the others
                        Err(e) => {
                            println!("  {e}");
                            failed += 1;
                        }
                    }
                    println!();
                    match lines {
                        Some(Ok(lines)) => {
                            let rows = metrics::from_logs(&lines);
                            rows.iter().for_each(|l| println!("{}", l.trim_end()));
                            if let (true, Some(a), Some(b)) = (lines.len() >= rondine::log::MAX_STORED, lines.first(), lines.last()) {
                                println!("  only from {} lines, {} to {}; the numbers above are complete", lines.len(), a.time, b.time);
                            }
                            if !rows.is_empty() {
                                println!();
                            }
                        }
                        Some(Err(e)) => println!("  could not read the logs: {e}\n"),
                        None => {}
                    }
                }
                if failed > 0 {
                    return Err(format!("cannot read the metrics of {failed} of {} targets", targets.len()));
                }
                Ok(())
            })
        }
        Command::Logs(o) => {
            let level = o.level.as_deref().map(logs::parse_level).transpose()?;
            let trace = o.trace.as_deref().map(logs::parse_trace).transpose()?;
            let start = now() - logs::parse_since(&o.since)?;
            rt.block_on(async {
                let mut targets = Vec::new();
                for t in &env.targets {
                    let t = target_ctx(&app, &env, t, None).await?;
                    if t.keeps_logs() {
                        targets.push(t);
                    } else {
                        eprintln!("{}: logs are turned off (`.no_logs()`)", t.target());
                    }
                }
                if targets.is_empty() {
                    return Err("no target of this environment keeps logs".to_owned());
                }
                let width = targets.iter().map(|t| t.target().len()).max().unwrap_or(0);
                let (mut printer, mut since, mut first) = (logs::Printer::default(), start, true);
                let look = async {
                    loop {
                        let (mut lines, mut failed) = (Vec::new(), 0);
                        let at = now();
                        for t in &targets {
                            match t.logs(&rondine::log::Query { since, trace: trace.clone() }, at).await {
                                Ok(found) => {
                                    if found.len() >= rondine::log::MAX_STORED {
                                        eprintln!("{}: only {} lines are shown; use a shorter --since or --trace", t.target(), found.len());
                                    }
                                    lines.extend(found.into_iter().map(|l| (t.target().to_owned(), l)));
                                }
                                // one cloud's trouble doesn't hide the lines of the others
                                Err(e) => {
                                    eprintln!("{}: {e}", t.target());
                                    failed += 1;
                                }
                            }
                        }
                        for line in printer.next(lines, level, width) {
                            println!("{line}");
                        }
                        if failed > 0 && (!o.follow || (first && failed == targets.len())) {
                            return Err(format!("cannot read the logs of {failed} of {} targets", targets.len()));
                        }
                        if !o.follow {
                            return Ok(());
                        }
                        (since, first) = (logs::next_since(start, at), false);
                        tokio::time::sleep(logs::POLL).await;
                    }
                };
                tokio::select! {
                    done = look => done,
                    // the usual end of --follow: return, so that a temporary Cloudflare token is deleted
                    _ = tokio::signal::ctrl_c(), if o.follow => Ok(()),
                }
            })
        }
        Command::Down { yes, delete_data } => rt.block_on(async {
            let manifests = Manifests::from_json(manifest)?;
            let what = if delete_data {
                "the app, its triggers, its extensions AND ALL DATA (tables, buckets, queues, secrets)"
            } else {
                "the app, its triggers and its extensions (data is kept)"
            };
            // every target is checked before anything is removed from any of them
            if delete_data {
                let mut locked = env.lock_data() == Some(true);
                for t in &env.targets {
                    locked = locked || target_ctx(&app, &env, t, None).await?.data_locked(&manifests).await?;
                }
                if locked {
                    return Err(format!(
                        "the data of environment `{0}` is locked, because it is or was production; nothing was removed.\n\
                         To delete the data anyway: add `.allow_data_deletion()` to the environment, run `rondine up {0}`, then \
                         try again. To remove only the app: `rondine down {0}`",
                        env.name
                    ));
                }
            }
            println!("This removes {what} of environment `{}`.", env.name);
            // `--yes` is not enough to delete the data of a production environment
            let must_ask = !yes || (delete_data && env.production);
            if must_ask && !confirm(&format!("Type `{}` to continue:", env.name), &env.name) {
                return Err("cancelled".to_owned());
            }
            for t in &env.targets {
                let mut ctx = target_ctx(&app, &env, t, None).await?;
                // a copy that is incomplete must not stop `down`
                let _ = ctx.use_data(&manifests, None).await;
                println!("{}:", ctx.target());
                ctx.extensions(p, &app, &env, t, &manifests, Phase::Down { delete_data }).await?;
                ctx.down(&manifests, delete_data, &log).await?;
            }
            Ok(())
        }),
        Command::SecretSet { name } => {
            check_secret(&declared_secrets, &env, &name)?;
            let value = read_secret(&format!("value for {name} in `{}`: ", env.name))?;
            let is_key = rondine::encrypted::is_key_name(&name);
            if is_key {
                rondine::encrypted::parse_key(&value)?;
            }
            rt.block_on(async {
                for t in env.targets.iter().filter(|_| is_key) {
                    let ctx = target_ctx(&app, &env, t, None).await?;
                    if ctx.secret_is_set(&name).await? {
                        return Err(format!(
                            "{} already has `{name}`; another key would make every value that uses it unreadable. For a new key, add `.encryption_keys(..)` to the environment",
                            ctx.target()
                        ));
                    }
                }
                for t in &env.targets {
                    let ctx = target_ctx(&app, &env, t, None).await?;
                    let id = ctx.secret_set(&name, &value).await?;
                    println!("{}: stored `{name}` in {id}", ctx.target());
                }
                Ok(())
            })
        }
        Command::SecretList => rt.block_on(async {
            for t in &env.targets {
                let ctx = target_ctx(&app, &env, t, None).await?;
                let refs = strings(&t["secret_refs"]);
                println!("{}:", ctx.target());
                for name in &declared_secrets {
                    let state = if ctx.secret_is_set(name).await? { "set" } else { "MISSING" };
                    let source = refs.get(name).map(|r| format!(" (from {r})")).unwrap_or_default();
                    println!("  {name:<24} {state}{source}");
                }
            }
            Ok(())
        }),
        Command::Login => rt.block_on(async {
            for t in &env.targets {
                login(&app, &env, t).await?;
            }
            Ok(())
        }),
    }
}

// --------------------------------------------------------------------- login

/// Writes an AWS SSO profile into `~/.aws/config` if it is missing.
fn ensure_sso_profile(profile: &str, t: &Value) -> Result<(), String> {
    let home = std::env::var("HOME").map_err(|_| "HOME is not set")?;
    let path = std::path::Path::new(&home).join(".aws").join("config");
    let existing = std::fs::read_to_string(&path).unwrap_or_default();
    if existing.contains(&format!("[profile {profile}]")) {
        return Ok(());
    }
    let account = t["account"].as_str().ok_or("the target declares no account")?;
    let region = t["region"].as_str().unwrap_or("us-east-1");
    let section = format!(
        "\n[profile {profile}]\n# managed by rondine login\nsso_start_url = {}\nsso_region = {region}\nsso_account_id = {account}\nsso_role_name = {}\nregion = {region}\n",
        t["sso"]["start_url"].as_str().unwrap_or_default(),
        t["sso"]["role"].as_str().unwrap_or_default()
    );
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(s)?;
    }
    let mut f = std::fs::OpenOptions::new().create(true).append(true).open(&path).map_err(s)?;
    f.write_all(section.as_bytes()).map_err(s)?;
    println!("  added profile `{profile}` to {}", path.display());
    Ok(())
}

fn run_tool(program: &str, args: &[&str]) -> Result<(), String> {
    let status = std::process::Command::new(program)
        .args(args)
        .status()
        .map_err(|e| format!("cannot run `{program}` (is it installed?): {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("`{program} {}` failed", args.join(" ")))
    }
}

/// The two browser sign-ins of the AWS CLI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AwsSignIn {
    /// `aws login`: console credentials.
    Login,
    /// `aws sso login`: IAM Identity Center.
    Sso,
}

/// How an AWS profile signs in, or `None` if neither the target nor the profile says.
fn aws_sign_in(sso_declared: bool, setting: impl Fn(&str) -> Option<String>) -> Option<AwsSignIn> {
    if sso_declared {
        Some(AwsSignIn::Sso)
    } else if setting("login_session").is_some() {
        Some(AwsSignIn::Login)
    } else if setting("sso_session").or_else(|| setting("sso_start_url")).is_some() {
        Some(AwsSignIn::Sso)
    } else {
        None
    }
}

/// One setting of an AWS CLI profile; `None` if it is unset or the profile does not exist.
fn aws_profile_setting(profile: &str, key: &str) -> Option<String> {
    let out = std::process::Command::new("aws").args(["configure", "get", key, "--profile", profile]).output().ok()?;
    let value = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    (out.status.success() && !value.is_empty()).then_some(value)
}

fn parse_aws_sign_in(answer: &str) -> Option<AwsSignIn> {
    match answer.trim() {
        "1" => Some(AwsSignIn::Login),
        "2" => Some(AwsSignIn::Sso),
        _ => None,
    }
}

fn ask_aws_sign_in(target: &str, profile: &str) -> Result<AwsSignIn, String> {
    use std::io::IsTerminal;
    if !std::io::stdin().is_terminal() {
        return Err(format!(
            "{target}: AWS profile `{profile}` does not say how it signs in; run `aws login --profile {profile}` or \
             `aws sso login --profile {profile}`, then retry"
        ));
    }
    println!("{target}: how do you sign in to AWS profile `{profile}`?");
    println!("  1) aws login      (AWS console sign-in)");
    println!("  2) aws sso login  (IAM Identity Center)");
    print!("Choose 1 or 2: ");
    let _ = std::io::stdout().flush();
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line).map_err(s)?;
    parse_aws_sign_in(&line).ok_or_else(|| "cancelled".to_owned())
}

/// Signs in with `cf`, Cloudflare's CLI, unless that was done before. Where it can't run, [`login`] uses Wrangler.
fn cloudflare_login(name: &str, env: &Env<'_>, t: &Value) -> Result<(), String> {
    let account = t["account"].as_str().ok_or_else(|| format!("{name}: declare the Cloudflare account id with `.account(..)`"))?;
    let tools = rondine_cloudflare::provision::Tools::for_project(&env.root);
    if let Err(e) = tools.ensure_cf(|| println!("{name}: installing cf, Cloudflare's CLI, in .rondine/tools…")) {
        println!("{name}: cannot use cf, so trying Wrangler instead: {}", e.message());
        return Ok(());
    }
    if !tools.cf_signed_in(account) {
        println!("{name}: signing in with cf. In the browser, also turn on the permission to create account API tokens…");
        if !tools.users_cf(account).args(["auth", "login"]).status().map_err(s)?.success() {
            return Err(format!("{name}: `cf auth login` failed"));
        }
    }
    if !tools.cf_creates_tokens(account) {
        println!(
            "{name}: the cf login may not create account API tokens, which Rondine needs. To change that, run `{} auth login --force` and turn that permission on in the browser",
            tools.cf().display()
        );
    }
    Ok(())
}

/// Checks that the signed-in identity reaches the declared account (each provisioner's status
/// performs that identity check), signing in with the provider's own tool when it does not.
async fn login(app: &str, env: &Env<'_>, t: &Value) -> Result<(), String> {
    let name = t["name"].as_str().unwrap_or("?").to_owned();
    let provider = Provider::of(t)?;
    if provider == Provider::Cloudflare && std::env::var("CLOUDFLARE_API_TOKEN").map_or(true, |t| t.is_empty()) {
        cloudflare_login(&name, env, t)?;
    }
    let refused = match target_ctx(app, env, t, None).await {
        Ok(ctx) => match ctx.status().await {
            Ok(st) => {
                println!("{name}: ✓ signed in, account {}", st.account);
                return Ok(());
            }
            Err(e) => e,
        },
        // no login that works yet
        Err(e) if provider == Provider::Cloudflare => e,
        Err(e) => return Err(e),
    };
    match provider {
        Provider::Aws => {
            let Some(profile) = aws_profile(app, t) else {
                return Err(format!(
                    "{name}: no valid AWS credentials for the declared account. Declare `.sso(start_url, role)` or `.profile(..)` on the target"
                ));
            };
            if t["sso"].is_object() {
                ensure_sso_profile(&profile, t)?;
            }
            let method = match aws_sign_in(t["sso"].is_object(), |key| aws_profile_setting(&profile, key)) {
                Some(m) => m,
                None => ask_aws_sign_in(&name, &profile)?,
            };
            println!("{name}: signing in with AWS profile `{profile}`…");
            match method {
                AwsSignIn::Login => run_tool("aws", &["login", "--profile", &profile])?,
                AwsSignIn::Sso => run_tool("aws", &["sso", "login", "--profile", &profile])?,
            }
        }
        Provider::Azure => {
            println!("{name}: signing in with the Azure CLI…");
            match t["tenant"].as_str() {
                Some(tenant) => run_tool("az", &["login", "--tenant", tenant])?,
                None => run_tool("az", &["login"])?,
            }
        }
        Provider::Gcp => {
            println!("{name}: signing in with gcloud…");
            run_tool("gcloud", &["auth", "login"])?;
        }
        Provider::Cloudflare => {
            if std::env::var("CLOUDFLARE_API_TOKEN").is_ok_and(|t| !t.is_empty()) {
                return Err(format!("{name}: CLOUDFLARE_API_TOKEN is set, but does not work here: {refused}"));
            }
            println!("{name}: signing in with Wrangler…");
            let status = rondine_cloudflare::provision::Tools::for_project(&env.root).users_wrangler().map_err(s)?.arg("login").status().map_err(s)?;
            if !status.success() {
                return Err(format!("{name}: `wrangler login` failed"));
            }
        }
    }
    let st = target_ctx(app, env, t, None)
        .await?
        .status()
        .await
        .map_err(|e| format!("{name}: still not signed in to the declared account: {e}"))?;
    println!("{name}: ✓ signed in, account {}", st.account);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telemetry_brings_its_secret() {
        let json = serde_json::json!({ "telemetry": { "endpoint": "https://x", "secret_headers": { "api-key": "K", "other": "S" } } });
        let env = Env { name: "prod".to_owned(), production: false, targets: vec![], leader: None, json: &json, local: false, root: Default::default() };
        let m = with_telemetry(serde_json::json!({ "secrets": [{ "name": "S" }] }), &env);
        assert_eq!(m["secrets"], serde_json::json!([{ "name": "S" }, { "name": "K" }]));
    }

    #[test]
    fn aws_sign_in_follows_the_profile() {
        let with = |key: &'static str| move |k: &str| (k == key).then(|| "x".to_owned());
        assert_eq!(aws_sign_in(false, with("login_session")), Some(AwsSignIn::Login));
        assert_eq!(aws_sign_in(false, with("sso_session")), Some(AwsSignIn::Sso));
        assert_eq!(aws_sign_in(false, with("sso_start_url")), Some(AwsSignIn::Sso));
        assert_eq!(aws_sign_in(true, |_| None), Some(AwsSignIn::Sso), "declared on the target");
        assert_eq!(aws_sign_in(false, |_| None), None, "ask");
        assert_eq!(parse_aws_sign_in("1\n"), Some(AwsSignIn::Login));
        assert_eq!(parse_aws_sign_in("2"), Some(AwsSignIn::Sso));
        assert_eq!(parse_aws_sign_in(""), None);
    }

    #[test]
    fn a_release_must_fit_the_environment() {
        let release = |app: &str| {
            Release::new(
                serde_json::json!({ "app": app, "vars": [{ "name": "A", "default": null }, { "name": "B", "default": "b" }], "secrets": [{ "name": "S" }] }),
                BTreeMap::new(),
            )
        };
        let check = |app: &str, json: Value| {
            let env = Env { name: "e".into(), production: false, targets: vec![], leader: None, json: &json, local: false, root: Default::default() };
            check_release(&release(app), "x", &env)
        };
        let full = serde_json::json!({ "vars": { "A": "1" }, "secrets": ["S"] });
        assert_eq!(check("x", full.clone()), Ok(()));
        assert!(check("other", full).is_err());
        assert!(check("x", serde_json::json!({ "vars": {}, "secrets": ["S"] })).unwrap_err().contains("variable `A`"));
        assert!(check("x", serde_json::json!({ "vars": { "A": "1" }, "secrets": [] })).unwrap_err().contains("secret"));
    }

    #[test]
    fn a_model_of_the_cloud_needs_no_key() {
        let manifest = serde_json::json!({
            "vars": [{ "name": "MODEL_A", "default": "anthropic:x" }],
            "secrets": [{ "name": "KEY" }, { "name": "S" }],
            "models": [{ "var": "MODEL_A", "key": "KEY" }],
        });
        let target = serde_json::json!({ "name": "aws" });
        let secrets = |json: Value| {
            let env = Env { name: "e".into(), production: false, targets: vec![&target], leader: None, json: &json, local: false, root: Default::default() };
            with_telemetry(manifest.clone(), &env)["secrets"].as_array().unwrap().iter().map(|s| s["name"].as_str().unwrap().to_owned()).collect::<Vec<_>>()
        };
        assert_eq!(secrets(serde_json::json!({ "vars": {}, "secrets": ["KEY", "S"] })), ["KEY", "S"]);
        assert_eq!(secrets(serde_json::json!({ "vars": { "MODEL_A": "bedrock:y" }, "secrets": ["S"] })), ["S"]);
        assert_eq!(secrets(serde_json::json!({ "vars": { "MODEL_A": "bedrock:y" }, "secrets": ["KEY", "S"] })), ["KEY", "S"]);
        // the target's own value wins
        let own = |model: &str| serde_json::json!({ "vars": { "MODEL_A": "openai:z" }, "extension_vars": { "aws": { "MODEL_A": model } }, "secrets": ["S"] });
        assert_eq!((secrets(own("bedrock:y")), secrets(own("openai:y"))), (vec!["S".to_owned()], vec!["KEY".to_owned(), "S".to_owned()]));
    }

    #[test]
    fn up_creates_the_keys_that_are_missing() {
        let target = serde_json::json!({ "name": "aws" });
        let keys = |encrypted: Value, count: u64| {
            let json = serde_json::json!({ "encryption_keys": count, "secrets": [] });
            let env = Env { name: "e".into(), production: false, targets: vec![&target], leader: None, json: &json, local: false, root: Default::default() };
            let manifest = with_telemetry(serde_json::json!({ "tables": [{ "name": "a", "encrypted": [] }, { "name": "b", "encrypted": encrypted }], "secrets": [] }), &env);
            assert_eq!(manifest["secrets"].as_array().unwrap().len(), encryption_keys(&manifest, &env).len(), "the adapters get them like other secrets");
            encryption_keys(&manifest, &env)
        };
        assert!(keys(serde_json::json!([]), 1).is_empty());
        let two = keys(serde_json::json!(["token"]), 2);
        assert_eq!(two, ["RONDINE_ENCRYPTION_KEY", "RONDINE_ENCRYPTION_KEY_2"]);

        let step = |logical: &str, marker, text: &str| StepView { kind: "secret".into(), logical: logical.into(), physical: String::new(), marker, text: text.into() };
        let steps = vec![step(&two[0], " ", "no change"), step(&two[1], "!", "attention: no value yet: x"), step("OTHER", "!", "attention: no value yet: x")];
        let mut plan = PlanView { account: String::new(), steps, changes: false };
        assert_eq!(missing_keys(&mut plan, &two), [two[1].clone()]);
        assert_eq!(plan.steps.iter().map(|s| s.marker).collect::<Vec<_>>(), [" ", "+", "!"]);
        // a referenced secret that doesn't exist is somebody else's to create
        plan.steps = vec![step(&two[0], "!", "attention: the referenced secret does not exist")];
        assert!(missing_keys(&mut plan, &two).is_empty());
    }
}

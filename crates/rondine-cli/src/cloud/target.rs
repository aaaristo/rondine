//! One target of an environment: its settings, its clients, and each request in terms of its provider.

use super::env::{strings, Env, Provider};
use super::plan::{aws_view, azure_view, cf_view, gcp_view, k8s_view, PlanView, StatusView};
use super::release::{Built, Manifests};
use super::s;
use crate::solution::PROJECT_CALLS;
use rondine::assets::AssetSet;
use rondine::calls::Callee;
use rondine_gcp::provision::Database;
use rondine_k8s::provision::app as k8s;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

// ------------------------------------------------------------- per-provider glue

/// One target, in its provider's terms, with clients.
#[allow(clippy::large_enum_variant)] // there are only a few, never many
pub(super) enum TargetCtx {
    Aws(rondine_aws::provision::TargetSpec, rondine_aws::provision::Clients),
    Azure(rondine_azure::provision::TargetSpec, rondine_azure::provision::Clients),
    Gcp(rondine_gcp::provision::TargetSpec, rondine_gcp::provision::Clients),
    Cloudflare(rondine_cloudflare::provision::TargetSpec, rondine_cloudflare::provision::Clients),
    K8s(k8s::TargetSpec, k8s::Clients),
}

/// A deploy crate built with an older version doesn't say.
pub fn compute_of(t: &Value) -> rondine::compute::Compute {
    serde_json::from_value(t["compute"].clone()).unwrap_or_default()
}

/// The SSO profile `rondine login` manages when an AWS target declares `.sso(..)` and no `.profile(..)`.
pub(super) fn aws_profile(app: &str, t: &Value) -> Option<String> {
    if let Some(p) = t["profile"].as_str() {
        return Some(p.to_owned());
    }
    t["sso"].is_object().then(|| format!("rondine-{app}-{}", t["name"].as_str().unwrap_or("target")))
}

async fn aws_sdk(app: &str, t: &Value) -> aws_config::SdkConfig {
    use aws_config::meta::region::ProvideRegion;
    use aws_config::{profile, provider_config::ProviderConfig, BehaviorVersion, Region};
    let region = Region::new(t["region"].as_str().unwrap_or("us-east-1").to_owned());
    let mut loader = aws_config::defaults(BehaviorVersion::latest()).region(region.clone());
    if let Some(profile) = aws_profile(app, t) {
        // `aws login` gives credentials for 15 minutes. To renew them, the provider needs the Region in which the person signed in
        let signed_in = profile::ProfileFileRegionProvider::builder().profile_name(&profile).build().region().await;
        let config = ProviderConfig::without_region().with_region(Some(signed_in.unwrap_or(region)));
        // an explicit profile wins over any credentials in the environment
        loader = loader
            .profile_name(&profile)
            .credentials_provider(profile::ProfileFileCredentialsProvider::builder().configure(&config).profile_name(&profile).build());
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

/// Where the apps are that this one calls: as the code says, or for those of the same project, beside it.
pub(super) fn callees(env: &Env<'_>, t: &Value) -> BTreeMap<String, Callee> {
    let mut out: BTreeMap<String, Callee> = serde_json::from_value(env.json["callees"].clone()).unwrap_or_default();
    for app in string_list(&env.json[PROJECT_CALLS]) {
        out.entry(app).or_insert_with(|| Callee { suffix: t["suffix"].as_str().map(str::to_owned), ..Default::default() });
    }
    out
}

/// How long AWS and Azure keep the app's logs unless the target says something else with `.keep_logs(..)`.
/// On Google Cloud the period is one for the whole project, see `rondine_gcp::provision`.
const LOG_DAYS: u32 = 7;

fn log_days(t: &Value) -> Option<u32> {
    Some(t["log_days"].as_u64().map_or(LOG_DAYS, |d| d as u32))
}

pub(super) async fn target_ctx(app: &str, env: &Env<'_>, t: &Value, assets: Option<Arc<AssetSet>>) -> Result<TargetCtx, String> {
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
    if env.json["sign_in"].is_object() {
        vars.insert(rondine::sign_in::SIGN_IN_VAR.to_owned(), env.json["sign_in"].to_string());
    }
    if let Some(n) = env.json["encryption_keys"].as_u64().filter(|n| *n > 1) {
        vars.insert(rondine::encrypted::KEYS_VAR.to_owned(), n.to_string());
    }
    let secret_refs = strings(&t["secret_refs"]);
    let allowed_origins: Vec<String> = string_list(&env.json["allowed_origins"]);
    let suffix = t["suffix"].as_str().map(str::to_owned);
    let lock_data = env.lock_data();
    let backup_days = env.json["backup_days"].as_u64().map(|d| d as u32);
    let log_days = log_days(t);
    let private = env.json["private"] == true;
    let compute = compute_of(t);
    let callees = callees(env, t);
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
                domain: Default::default(),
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
                domain: Default::default(),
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
                log_days: t["log_days"].as_u64().map(|d| d as u32),
                backup_days,
                assets,
                private,
                compute: compute.clone(),
                cpu_idle: t["cpu_idle"].as_bool().unwrap_or(true),
                startup_cpu_boost: t["startup_cpu_boost"].as_bool().unwrap_or(true),
                database: match (env.json[PROJECT_CALLS].is_array(), t["shared_database"] == true) {
                    (false, _) => Database::Project,
                    (true, true) => Database::Shared,
                    (true, false) => Database::Own,
                },
                callees,
                domain: Default::default(),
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
                domain: t["domain"].as_str().map(str::to_owned),
            };
            let clients = rondine_cloudflare::provision::Clients::developer(&rondine_cloudflare::provision::Tools::for_project(&env.root), &spec).map_err(s)?;
            TargetCtx::Cloudflare(spec, clients)
        }
        Provider::K8s => {
            let text = |k: &str| t[k].as_str().map(str::to_owned);
            let spec = k8s::TargetSpec {
                app: app.to_owned(),
                env: env.name.clone(),
                target: name,
                context: text("context").unwrap_or_default(),
                registry: text("registry"),
                pull_secret: text("pull_secret"),
                leader,
                vars,
                allowed_origins,
                lock_data,
                assets,
                compute: compute.clone(),
                private,
                callees,
                production: env.production,
                options: serde_json::from_value(t["options"].clone()).map_err(|e| format!("the options of this target: {e}"))?,
            };
            let clients = k8s::Clients::connect(&spec.context).await?;
            TargetCtx::K8s(spec, clients)
        }
    })
}

const NO_RESTORE: &str = "Rondine can't restore an app on Kubernetes yet";
const NO_COPIES: &str = "Cloudflare can't restore tables into a copy; `rondine rollback` takes the live ones back in place";

impl TargetCtx {
    pub(super) fn target(&self) -> &str {
        match self {
            TargetCtx::Aws(t, _) => &t.target,
            TargetCtx::Azure(t, _) => &t.target,
            TargetCtx::Gcp(t, _) => &t.target,
            TargetCtx::Cloudflare(t, _) => &t.target,
            TargetCtx::K8s(t, _) => &t.target,
        }
    }

    /// Says where the called apps are. Returns whether that is new.
    pub(super) fn set_callees(&mut self, now: BTreeMap<String, Callee>) -> bool {
        let have = match self {
            TargetCtx::Aws(t, _) => &mut t.callees,
            TargetCtx::Azure(t, _) => &mut t.callees,
            TargetCtx::Gcp(t, _) => &mut t.callees,
            TargetCtx::Cloudflare(t, _) => &mut t.callees,
            TargetCtx::K8s(t, _) => &mut t.callees,
        };
        let new = *have != now;
        *have = now;
        new
    }

    /// Azure packages differ per target (timer functions for `once_globally` schedules only on the leader).
    pub(super) fn azure_artifact(&self, m: &Manifests, built: &Built) -> Result<Option<rondine_azure::provision::Artifact>, String> {
        match (self, &built.azure_binary) {
            (TargetCtx::Azure(t, _), Some(bin)) => Ok(Some(rondine_azure::provision::package(&m.azure, t, bin).map_err(s)?)),
            _ => Ok(None),
        }
    }

    /// Uses the copy of the tables that the cloud says is in use, or `want` (`original` or a copy).
    pub(super) async fn use_data(&mut self, m: &Manifests, want: Option<&str>) -> Result<(), String> {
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
            TargetCtx::Gcp(t, c) => {
                rondine_gcp::provision::settle_database(c, t).await.map_err(s)?;
                use_data!(t, c, rondine_gcp, &m.gcp)
            }
            TargetCtx::Cloudflare(..) if want.is_some() => return Err(NO_COPIES.to_owned()),
            TargetCtx::K8s(..) if want.is_some() => return Err(NO_RESTORE.to_owned()),
            TargetCtx::Cloudflare(..) | TargetCtx::K8s(..) => {}
        }
        Ok(())
    }

    pub(super) async fn restore(&self, m: &Manifests, to: rondine::Timestamp, log: &(dyn Fn(String) + Sync)) -> Result<(), String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::restore(c, t, &m.aws, to, log).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::restore(c, t, &m.azure, to, log).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::restore(c, t, &m.gcp, to, log).await.map_err(s),
            TargetCtx::Cloudflare(..) => Err(NO_COPIES.to_owned()),
            TargetCtx::K8s(..) => Err(NO_RESTORE.to_owned()),
        }
    }

    pub(super) async fn plan(&self, m: &Manifests, built: &Built) -> Result<PlanView, String> {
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
                let plan = rondine_cloudflare::provision::plan(c, t, &m.cloudflare, hash).await.map_err(s)?;
                PlanView { records: plan.records.clone(), ..cf_view::plan(&plan) }
            }
            TargetCtx::K8s(t, c) => k8s_view::plan(&k8s::plan(c, t, &m.k8s, built.k8s.as_ref().map(|a| a.image.digest.as_str())).await?),
        })
    }

    pub(super) async fn apply(&self, m: &Manifests, built: &Built, log: &(dyn Fn(String) + Sync)) -> Result<Option<String>, String> {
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
            TargetCtx::K8s(t, c) => k8s::apply(c, t, &m.k8s, built.k8s.as_ref().ok_or("no Kubernetes build")?, log).await?.url,
        })
    }

    pub(super) async fn status(&self) -> Result<StatusView, String> {
        Ok(match self {
            TargetCtx::Aws(t, c) => aws_view::status(rondine_aws::provision::status(c, t).await.map_err(s)?),
            TargetCtx::Azure(t, c) => azure_view::status(rondine_azure::provision::status(c, t).await.map_err(s)?),
            TargetCtx::Gcp(t, c) => gcp_view::status(rondine_gcp::provision::status(c, t).await.map_err(s)?),
            TargetCtx::Cloudflare(t, c) => cf_view::status(rondine_cloudflare::provision::status(c, t).await.map_err(s)?),
            TargetCtx::K8s(t, c) => k8s_view::status(k8s::status(c, t).await?),
        })
    }

    pub(super) fn keeps_logs(&self) -> bool {
        !matches!(self, TargetCtx::Azure(t, _) if t.logs == rondine_azure::provision::Logs::Off)
    }

    pub(super) async fn logs(&self, q: &rondine::log::Query, now: rondine::Timestamp) -> Result<Vec<rondine::log::Stored>, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::logs(c, t, q).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::logs(c, t, q).await.map_err(s),
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::logs(c, t, q, now).await.map_err(s),
            TargetCtx::K8s(t, c) => k8s::logs(c, t, q).await,
            TargetCtx::Azure(t, c) => rondine_azure::provision::logs(c, t, q).await.map_err(s),
        }
    }

    pub(super) async fn metrics(&self, m: &Manifests, w: rondine::metrics::Window) -> Result<rondine::metrics::Metrics, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::metrics(c, t, &m.aws, w).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::metrics(c, t, &m.azure, w).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::metrics(c, t, &m.gcp, w).await.map_err(s),
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::metrics(c, t, &m.cloudflare, w).await.map_err(s),
            TargetCtx::K8s(t, c) => k8s::metrics(c, t, &m.k8s, w.until).await,
        }
    }

    /// Asks the deployed app itself (see [`rondine::operate`]).
    pub(super) async fn operate(&self, op: &rondine::operate::Operation) -> Result<Value, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::operate(c, t, op).await,
            TargetCtx::Azure(t, c) => rondine_azure::provision::operate(c, t, op).await,
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::operate(c, t, op).await,
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::operate(c, t, op).await,
            TargetCtx::K8s(t, c) => return k8s::operate(c, t, op).await,
        }
        .map_err(|e| e.message().to_owned())
    }

    pub(super) async fn down(&self, m: &Manifests, delete_data: bool, log: &(dyn Fn(String) + Sync)) -> Result<(), String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::down(c, t, &m.aws, delete_data, log).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::down(c, t, &m.azure, delete_data, log).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::down(c, t, &m.gcp, delete_data, log).await.map_err(s),
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::down(c, t, &m.cloudflare, delete_data, log).await.map_err(s),
            TargetCtx::K8s(t, c) => k8s::down(c, t, delete_data, log).await,
        }
    }

    /// Data that the app no longer declares: what `down --delete-data` deletes too, and what only looks like the app's.
    pub(super) async fn leftovers(&self, m: &Manifests) -> Result<(Vec<String>, Vec<String>), String> {
        macro_rules! names {
            ($list:expr) => {
                $list.iter().map(|l| format!("{} {}", l.kind, l.physical)).collect()
            };
        }
        Ok(match self {
            TargetCtx::Aws(t, c) => {
                let l = rondine_aws::provision::leftovers(c, t, &m.aws).await.map_err(s)?;
                (names!(l.ours), names!(l.unsure))
            }
            // the whole resource group goes
            TargetCtx::Azure(..) => Default::default(),
            TargetCtx::Gcp(t, c) => {
                let l = rondine_gcp::provision::leftovers(c, t, &m.gcp).await.map_err(s)?;
                (names!(l.ours), names!(l.unsure))
            }
            TargetCtx::Cloudflare(t, c) => (Vec::new(), names!(rondine_cloudflare::provision::leftovers(c, t, &m.cloudflare).await.map_err(s)?)),
            TargetCtx::K8s(t, c) => (k8s::leftovers(c, t, &m.k8s).await?.iter().map(|b| format!("bucket {b}")).collect(), Vec::new()),
        })
    }

    pub(super) async fn data_locked(&self, m: &Manifests) -> Result<bool, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::data_locked(c, t, &m.aws).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::data_locked(c, t, &m.azure).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::data_locked(c, t, &m.gcp).await.map_err(s),
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::data_locked(c, t, &m.cloudflare).await.map_err(s),
            TargetCtx::K8s(t, c) => k8s::data_locked(c, t).await,
        }
    }

    pub(super) async fn secret_set(&self, name: &str, value: &str) -> Result<String, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::secret_set(c, t, name, value).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::secret_set(c, t, name, value).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::secret_set(c, t, name, value).await.map_err(s),
            TargetCtx::Cloudflare(t, c) => rondine_cloudflare::provision::secret_set(c, t, name, value).await.map_err(s),
            TargetCtx::K8s(t, c) => k8s::secret_set(c, t, name, value).await,
        }
    }

    /// The value of an encryption key, to copy it to another target; `None` where it can't be read.
    pub(super) async fn key_value(&self, name: &str) -> Result<Option<String>, String> {
        match self {
            TargetCtx::Aws(t, c) => rondine_aws::provision::secret_value(c, t, name).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::secret_value(c, t, name).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::secret_value(c, t, name).await.map_err(s),
            TargetCtx::Cloudflare(..) => Ok(None), // Workers secrets are write-only
            TargetCtx::K8s(t, c) => k8s::secret_value(c, t, name).await,
        }
    }

    /// Whether the secret has a value, without reading it.
    pub(super) async fn secret_is_set(&self, name: &str) -> Result<bool, String> {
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
            TargetCtx::K8s(t, c) => k8s::secret_value(c, t, name).await?.is_some(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn logs_are_kept_for_7_days_unless_the_target_says_otherwise() {
        assert_eq!(log_days(&serde_json::json!({ "name": "aws", "log_days": null })), Some(7));
        assert_eq!(log_days(&serde_json::json!({ "name": "aws", "log_days": 365 })), Some(365));
    }

    #[tokio::test]
    async fn apps_of_a_project_are_found_beside_each_other() {
        let t = serde_json::json!({ "provider": "gcp", "name": "gcp", "project": "p", "region": "us-central1", "suffix": "b" });
        let spec = |env: Value, t: Value| async move {
            let env = Env { name: "test".into(), production: false, targets: vec![&t], leader: None, json: &env, local: false, root: Default::default() };
            match target_ctx("shop", &env, &t, None).await.unwrap() {
                TargetCtx::Gcp(spec, _) => (spec.callees, spec.database),
                _ => panic!("not Google Cloud"),
            }
        };
        let elsewhere = Callee { env: Some("prod".into()), ..Default::default() };
        let (at, database) = spec(serde_json::json!({ "callees": { "mail": { "env": "prod" } }, "project_calls": ["billing"] }), t.clone()).await;
        assert_eq!(at, BTreeMap::from([("billing".into(), Callee { suffix: Some("b".into()), ..Default::default() }), ("mail".into(), elsewhere)]));
        assert_eq!(database, Database::Own);
        let mut shared = t.clone();
        shared["shared_database"] = true.into();
        assert_eq!(spec(serde_json::json!({ "project_calls": [] }), shared).await.1, Database::Shared);
        // an app alone
        assert_eq!(spec(serde_json::json!({}), t).await, (BTreeMap::new(), Database::Project));
    }

    #[tokio::test]
    async fn cpu_settings_of_google_cloud() {
        let settings = |more: Value| async move {
            let mut t = serde_json::json!({ "provider": "gcp", "name": "gcp", "project": "p", "region": "us-central1" });
            t.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
            let json = serde_json::json!({ "targets": [t.clone()] });
            let env = Env { name: "test".into(), production: false, targets: vec![&t], leader: None, json: &json, local: false, root: Default::default() };
            match target_ctx("orders", &env, &t, None).await.unwrap() {
                TargetCtx::Gcp(spec, _) => (spec.cpu_idle, spec.startup_cpu_boost),
                _ => panic!("not Google Cloud"),
            }
        };
        // a deploy crate with an older version of Rondine doesn't have them
        assert_eq!(settings(serde_json::json!({})).await, (true, true));
        assert_eq!(settings(serde_json::json!({ "cpu_idle": false, "startup_cpu_boost": true })).await, (false, true));
        assert_eq!(settings(serde_json::json!({ "cpu_idle": true, "startup_cpu_boost": false })).await, (true, false));
    }
}

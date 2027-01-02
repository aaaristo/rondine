use crate::providers::{aws::AwsTarget, azure::AzureTarget, cloudflare::CloudflareTarget, gcp::GcpTarget, k8s::K8sTarget, local::LocalTarget};
pub use rondine::calls::Callee;
use rondine::{Resource, ResourceKind};
use serde::Serialize;

/// A logical resource named by its Rust type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ResourceRef {
    pub kind: ResourceKind,
    pub name: &'static str,
}

impl ResourceRef {
    pub fn of<R: Resource>() -> Self {
        ResourceRef { kind: R::KIND, name: R::NAME }
    }
}

/// One deployment target. Build them with `aws::target(..)`, `azure::target(..)`, ...
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "provider", rename_all = "snake_case")]
pub enum Target {
    Aws(AwsTarget),
    Azure(AzureTarget),
    Gcp(GcpTarget),
    Cloudflare(CloudflareTarget),
    K8s(K8sTarget),
    Local(LocalTarget),
}

impl Target {
    pub fn name(&self) -> &str {
        match self {
            Target::Aws(t) => &t.name,
            Target::Azure(t) => &t.name,
            Target::Gcp(t) => &t.name,
            Target::Cloudflare(t) => &t.name,
            Target::K8s(t) => &t.name,
            Target::Local(t) => &t.name,
        }
    }

    pub fn provider(&self) -> &'static str {
        match self {
            Target::Aws(_) => "aws",
            Target::Azure(_) => "azure",
            Target::Gcp(_) => "gcp",
            Target::Cloudflare(_) => "cloudflare",
            Target::K8s(_) => "k8s",
            Target::Local(_) => "local",
        }
    }

    /// Memory and scaling of the function, where the provider has such settings.
    pub fn compute(&self) -> Option<&rondine::compute::Compute> {
        match self {
            Target::Aws(t) => Some(&t.compute),
            Target::Azure(t) => Some(&t.compute),
            Target::Gcp(t) => Some(&t.compute),
            Target::K8s(t) => Some(&t.compute),
            Target::Cloudflare(_) | Target::Local(_) => None,
        }
    }

    /// The AWS account, Azure subscription, GCP project, Cloudflare account or context of the kubeconfig it deploys into.
    pub fn account(&self) -> Option<&str> {
        match self {
            Target::Aws(t) => t.account.as_deref(),
            Target::Azure(t) => t.subscription.as_deref(),
            Target::Gcp(t) => t.project.as_deref(),
            Target::Cloudflare(t) => t.account.as_deref(),
            Target::K8s(t) => t.context.as_deref(),
            Target::Local(_) => None,
        }
    }

    /// The app's own domain on this target.
    pub fn domain(&self) -> Option<&str> {
        match self {
            Target::Aws(t) => t.domain.as_deref(),
            Target::Azure(t) => t.domain.as_deref(),
            Target::Gcp(t) => t.domain.as_deref(),
            Target::Cloudflare(t) => t.domain.as_deref(),
            Target::K8s(_) | Target::Local(_) => None,
        }
    }

    /// Whether a generated Worker on Cloudflare has the domain, and the account if the target names it.
    pub fn behind_cloudflare(&self) -> (bool, Option<&str>) {
        match self {
            Target::Azure(t) => (t.behind_cloudflare, t.cloudflare_account.as_deref()),
            Target::Gcp(t) => (t.behind_cloudflare, t.cloudflare_account.as_deref()),
            _ => (false, None),
        }
    }

    pub(crate) fn bindings(&self) -> &[crate::providers::Binding] {
        match self {
            Target::Aws(t) => &t.bindings,
            Target::Azure(t) => &t.bindings,
            Target::Gcp(t) => &t.bindings,
            Target::Cloudflare(t) => &t.bindings,
            Target::K8s(_) | Target::Local(_) => &[],
        }
    }

    /// Variables with another value than the environment's.
    pub fn vars(&self) -> &std::collections::BTreeMap<String, String> {
        static EMPTY: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
        match self {
            Target::Aws(t) => &t.vars,
            Target::Azure(t) => &t.vars,
            Target::Gcp(t) => &t.vars,
            Target::Cloudflare(t) => &t.vars,
            Target::K8s(t) => &t.vars,
            Target::Local(_) => &EMPTY,
        }
    }

    /// Secrets this target takes from existing secrets in its store, by name.
    pub fn secret_refs(&self) -> &std::collections::BTreeMap<String, String> {
        static EMPTY: std::sync::OnceLock<std::collections::BTreeMap<String, String>> = std::sync::OnceLock::new();
        match self {
            Target::Aws(t) => &t.secret_refs,
            Target::Azure(t) => &t.secret_refs,
            Target::Gcp(t) => &t.secret_refs,
            _ => EMPTY.get_or_init(Default::default),
        }
    }

    pub(crate) fn vars_mut(&mut self) -> Option<&mut std::collections::BTreeMap<String, String>> {
        match self {
            Target::Aws(t) => Some(&mut t.vars),
            Target::Azure(t) => Some(&mut t.vars),
            Target::Gcp(t) => Some(&mut t.vars),
            Target::Cloudflare(t) => Some(&mut t.vars),
            Target::K8s(t) => Some(&mut t.vars),
            Target::Local(_) => None,
        }
    }
    pub(crate) fn secret_refs_mut(&mut self) -> Option<&mut std::collections::BTreeMap<String, String>> {
        match self {
            Target::Aws(t) => Some(&mut t.secret_refs),
            Target::Azure(t) => Some(&mut t.secret_refs),
            Target::Gcp(t) => Some(&mut t.secret_refs),
            Target::Cloudflare(_) | Target::K8s(_) | Target::Local(_) => None,
        }
    }
    pub(crate) fn bindings_mut(&mut self) -> Option<&mut Vec<crate::providers::Binding>> {
        match self {
            Target::Aws(t) => Some(&mut t.bindings),
            Target::Azure(t) => Some(&mut t.bindings),
            Target::Gcp(t) => Some(&mut t.bindings),
            Target::Cloudflare(t) => Some(&mut t.bindings),
            Target::K8s(_) | Target::Local(_) => None,
        }
    }
    pub(crate) fn extensions_mut(&mut self) -> Option<&mut Vec<crate::extension::ExtensionRef>> {
        match self {
            Target::Aws(t) => Some(&mut t.extensions),
            Target::Azure(t) => Some(&mut t.extensions),
            Target::Gcp(t) => Some(&mut t.extensions),
            Target::Cloudflare(t) => Some(&mut t.extensions),
            Target::K8s(_) | Target::Local(_) => None,
        }
    }
    pub(crate) fn compute_mut(&mut self) -> Option<&mut rondine::compute::Compute> {
        match self {
            Target::Aws(t) => Some(&mut t.compute),
            Target::Azure(t) => Some(&mut t.compute),
            Target::Gcp(t) => Some(&mut t.compute),
            Target::K8s(t) => Some(&mut t.compute),
            Target::Cloudflare(_) | Target::Local(_) => None,
        }
    }
    pub(crate) fn domain_mut(&mut self) -> Option<&mut Option<String>> {
        match self {
            Target::Aws(t) => Some(&mut t.domain),
            Target::Azure(t) => Some(&mut t.domain),
            Target::Gcp(t) => Some(&mut t.domain),
            Target::Cloudflare(t) => Some(&mut t.domain),
            Target::K8s(_) | Target::Local(_) => None,
        }
    }
    pub(crate) fn no_cloudflare_in_front(&mut self) {
        match self {
            Target::Azure(t) => (t.behind_cloudflare, t.cloudflare_account) = (false, None),
            Target::Gcp(t) => (t.behind_cloudflare, t.cloudflare_account) = (false, None),
            _ => {}
        }
    }

    pub(crate) fn extensions(&self) -> &[crate::extension::ExtensionRef] {
        match self {
            Target::Aws(t) => &t.extensions,
            Target::Azure(t) => &t.extensions,
            Target::Gcp(t) => &t.extensions,
            Target::Cloudflare(t) => &t.extensions,
            Target::K8s(_) | Target::Local(_) => &[],
        }
    }

    /// `aws-eu (aws eu-west-1)`.
    pub fn summary(&self) -> String {
        let place = match self {
            Target::Aws(t) => t.region.clone(),
            Target::Azure(t) => t.region.clone(),
            Target::Gcp(t) => t.region.clone(),
            Target::Cloudflare(_) => Some("global".to_owned()),
            Target::K8s(t) => t.context.clone(),
            Target::Local(t) => Some(format!("{} region(s)", t.regions)),
        };
        match place {
            Some(p) => format!("{} ({} {p})", self.name(), self.provider()),
            None => format!("{} ({})", self.name(), self.provider()),
        }
    }
}

macro_rules! target_from {
    ($($t:ident => $v:ident),*) => {$(
        impl From<$t> for Target {
            fn from(t: $t) -> Self { Target::$v(t) }
        }
        impl From<&$t> for Target {
            fn from(t: &$t) -> Self { Target::$v(t.clone()) }
        }
        impl TargetName for &$t {
            fn target_name(&self) -> String { self.name.clone() }
        }
    )*};
}
target_from!(AwsTarget => Aws, AzureTarget => Azure, GcpTarget => Gcp, CloudflareTarget => Cloudflare, K8sTarget => K8s, LocalTarget => Local);

impl From<&Target> for Target {
    fn from(t: &Target) -> Self {
        t.clone()
    }
}

/// Anything that names a target: a typed target reference or its name.
pub trait TargetName {
    fn target_name(&self) -> String;
}
impl TargetName for &str {
    fn target_name(&self) -> String {
        (*self).to_owned()
    }
}
impl TargetName for &Target {
    fn target_name(&self) -> String {
        self.name().to_owned()
    }
}

/// A called app by its environment and target (see [`Env::callee`]).
pub fn callee(env: impl Into<String>, target: impl TargetName) -> Callee {
    Callee { env: Some(env.into()), target: Some(target.target_name()), ..Default::default() }
}

/// A called app by its address. The call carries no identity, so the address must be public.
pub fn callee_url(url: impl Into<String>) -> Callee {
    Callee { url: Some(url.into()), ..Default::default() }
}

/// A replication link between two targets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Link {
    pub from: String,
    pub to: String,
    pub both_ways: bool,
}

/// `link(&aws_eu, &azure_eu).both_ways()`. Links are one way until `.both_ways()`.
pub fn link(from: impl TargetName, to: impl TargetName) -> Link {
    Link { from: from.target_name(), to: to.target_name(), both_ways: false }
}

impl Link {
    pub fn both_ways(mut self) -> Self {
        self.both_ways = true;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Mesh {
    /// Every target replicates with every other target, both ways.
    Full,
    Links { links: Vec<Link> },
}

/// Which targets replicate with which, and (optionally) which resources.
/// Merge semantics (`replicate = lww | none`) are declared on the types in the app.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Replication {
    pub mesh: Mesh,
    /// `None`: every table with `replicate = lww` and every bucket with `replicate = true`.
    pub only: Option<Vec<ResourceRef>>,
}

impl Replication {
    pub fn full_mesh() -> Self {
        Replication { mesh: Mesh::Full, only: None }
    }
    pub fn links(links: Vec<Link>) -> Self {
        Replication { mesh: Mesh::Links { links }, only: None }
    }
    /// Restricts replication to the listed tables and buckets: `.only::<Order>().only::<Invoices>()`.
    pub fn only<R: Resource>(mut self) -> Self {
        self.only.get_or_insert_with(Vec::new).push(ResourceRef::of::<R>());
        self
    }
}

/// How long production keeps backups by default: the longest that every cloud offers.
pub const DEFAULT_BACKUP_DAYS: u32 = 7;

/// One environment: its targets, leaders and replication.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Env {
    /// A production environment may not share an account, subscription or project with any
    /// other environment (Cloudflare accounts excepted).
    pub production: bool,
    pub targets: Vec<Target>,
    /// Targets where `run = once_globally` schedules fire, in failover order.
    pub leader: Vec<String>,
    pub replication: Option<Replication>,
    /// Values for the variables the app declares.
    pub vars: std::collections::BTreeMap<String, String>,
    /// Secrets this environment provides; values live in each target's secret store.
    pub secrets: std::collections::BTreeSet<String>,
    /// Websites that may call the API from a browser and use presigned URLs (CORS).
    pub allowed_origins: std::collections::BTreeSet<String>,
    /// Takes the data lock off (see [`Env::allow_data_deletion`]).
    pub allow_data_deletion: bool,
    /// Days of backups: 0 for none, `None` for the default (`DEFAULT_BACKUP_DAYS` in production).
    pub backup_days: Option<u32>,
    /// The lowest level of log lines that is written; `None` is `info`.
    pub log_level: Option<rondine::log::Level>,
    /// Until when contents are logged (see [`Env::log_payloads_until`]).
    pub log_payloads_until: Option<String>,
    /// Where telemetry goes, besides the cloud's own logs (see [`Env::telemetry`]).
    pub telemetry: Option<rondine::otel::Config>,
    /// Which service signs users in (see [`Env::sign_in`]).
    pub sign_in: Option<rondine::sign_in::Config>,
    /// Only apps that declare a call to this one can reach it (see [`Env::private`]).
    pub private: bool,
    /// See [`Env::memory_may_differ`].
    pub memory_may_differ: bool,
    /// See [`Env::encryption_keys`].
    pub encryption_keys: Option<u32>,
    /// Where the apps this one calls run.
    pub callees: std::collections::BTreeMap<String, Callee>,
}

impl Env {
    pub fn new() -> Self {
        Self::default()
    }
    /// Marks this environment as production: it gets accounts, subscriptions and projects of its own,
    /// and `rondine down --delete-data` refuses to delete its data. `rondine up` records that lock in
    /// the cloud too, so it holds even if this mark is removed later. The cloud's own deletion
    /// protection is turned on, and backups are kept for 7 days (see [`Env::backups`]).
    pub fn production(mut self) -> Self {
        self.production = true;
        self
    }
    /// Lets `rondine down --delete-data` delete this environment's data although it is, or was,
    /// production. Takes effect with the next `rondine up`. Remove it again to put the lock back.
    pub fn allow_data_deletion(mut self) -> Self {
        self.allow_data_deletion = true;
        self
    }
    /// How long to keep backups, in whole days: `.backups(35.days())`. Tables can be restored to any
    /// moment in that time, and overwritten or deleted files are kept as long, except on Cloudflare,
    /// which has no backups of files. Google Cloud offers 7 days, Azure 7 or 30, AWS 1 to 35 and
    /// Cloudflare always keeps what the account's plan includes. Longer periods cost more.
    pub fn backups(mut self, keep: std::time::Duration) -> Self {
        self.backup_days = Some((keep.as_secs() / 86_400) as u32);
        self
    }
    /// How many keys the encrypted fields have had (see `rondine::encrypted`), 1 without this. With one more,
    /// `rondine up` creates a new key, which every value written from then on uses. Values from before keep
    /// their old key until their document is written again, so the old keys stay. While the new version
    /// starts, instances of the old one can't read values that already have the new key.
    pub fn encryption_keys(mut self, count: u32) -> Self {
        self.encryption_keys = Some(count);
        self
    }
    /// Turns backups off, also in production.
    pub fn no_backups(mut self) -> Self {
        self.backup_days = Some(0);
        self
    }
    /// The days of backups to set up; `None` leaves the cloud as it is.
    pub fn wanted_backup_days(&self) -> Option<u32> {
        self.backup_days.or(self.production.then_some(DEFAULT_BACKUP_DAYS))
    }
    /// Allows a target with `.memory_mb(..)` above 128 next to a Cloudflare target, which always has
    /// 128 MB. Say so only if the app is known to fit there too.
    pub fn memory_may_differ(mut self) -> Self {
        self.memory_may_differ = true;
        self
    }
    /// Takes the app off the internet: only apps that declare a call to it, in the same account,
    /// reach its endpoints. Queues, schedules, change handlers and presigned URLs keep working.
    pub fn private(mut self) -> Self {
        self.private = true;
        self
    }
    /// Where an app that this one calls runs. Without it, that is the environment and target with
    /// the same names as the caller's. It must be in the same account, and on AWS and Google Cloud
    /// in the same region.
    ///
    /// ```ignore
    /// .callee("billing", callee("prod", "aws-eu"))
    /// .callee("billing", callee_url("http://localhost:8701")) // `rondine start`, or any HTTPS API
    /// ```
    pub fn callee(mut self, app: impl Into<String>, at: Callee) -> Self {
        self.callees.insert(app.into(), at);
        self
    }
    pub fn target(mut self, t: impl Into<Target>) -> Self {
        self.targets.push(t.into());
        self
    }
    pub fn targets(mut self, ts: Vec<Target>) -> Self {
        self.targets.extend(ts);
        self
    }
    pub fn leader(mut self, ts: Vec<Target>) -> Self {
        self.leader = ts.iter().map(|t| t.name().to_owned()).collect();
        self
    }
    pub fn replication(mut self, r: Replication) -> Self {
        self.replication = Some(r);
        self
    }
    /// Sets a variable the app declares with `.var(..)` or `.var_or(..)`. A target can have its own value:
    /// `aws::target(..).var(..)`.
    pub fn var(mut self, name: &str, value: &str) -> Self {
        self.vars.insert(name.to_owned(), value.to_owned());
        self
    }
    /// Provides a secret the app declares with `.secret(..)`. Its value is stored in each target's
    /// secret store with `rondine secret set`, or a target points at an existing one with `secret_ref`.
    pub fn secret(mut self, name: &str) -> Self {
        self.secrets.insert(name.to_owned());
        self
    }
    /// The lowest level of log lines the app writes: `.log_level(Level::Debug)`. It is `Info` otherwise.
    pub fn log_level(mut self, level: rondine::log::Level) -> Self {
        self.log_level = Some(level);
        self
    }
    /// Also sends logs, traces and metrics to a service that takes OpenTelemetry's protocol (OTLP), such
    /// as New Relic, Grafana, Datadog or your own collector. The cloud's own logs stay as they are, and
    /// contents logged with [`Env::log_payloads_until`] are never sent. See [`rondine::otel`].
    ///
    /// ```ignore
    /// .telemetry(otlp("https://otlp.eu01.nr-data.net").header_secret("api-key", "NEW_RELIC_KEY"))
    /// ```
    ///
    /// Then run `rondine secret set prod NEW_RELIC_KEY`. On AWS and Google Cloud it is sent before the
    /// answer is complete, as the function is stopped after it; that takes some milliseconds.
    pub fn telemetry(mut self, to: rondine::otel::Config) -> Self {
        self.telemetry = Some(to);
        self
    }
    /// The OpenID Connect service whose tokens endpoints with a `User` accept. It keeps the accounts and passwords;
    /// Rondine only checks the tokens. See [`rondine::sign_in`].
    ///
    /// ```ignore
    /// .sign_in(oidc("https://acme.eu.auth0.com/").audience("shop-api"))
    /// ```
    ///
    /// Endpoints without a `User` stay open to everyone. A local environment without this has test users.
    pub fn sign_in(mut self, with: rondine::sign_in::Config) -> Self {
        self.sign_in = Some(with);
        self
    }
    /// The secrets that belong to the environment and not to the app: those of [`Env::telemetry`] and of an exchange of tokens.
    pub fn own_secrets(&self) -> std::collections::BTreeSet<String> {
        let telemetry = self.telemetry.iter().flat_map(|t| t.secret_headers.values().cloned());
        let exchange = self.sign_in.iter().flat_map(|s| &s.exchange).map(|x| x.client_secret.clone());
        telemetry.chain(exchange).collect()
    }
    /// The secrets to set up: the app's and [`Env::own_secrets`].
    pub fn wanted_secrets(&self) -> std::collections::BTreeSet<String> {
        self.secrets.iter().cloned().chain(self.own_secrets()).collect()
    }
    /// To find a problem: until this time, at most 7 days ahead, logs everything that goes in and out,
    /// with its contents: `.log_payloads_until("2027-01-05T18:00:00Z")`. Secrets, credentials and the
    /// fields named with `App::sensitive` are hidden; other personal data is not, and more logs cost
    /// more. The app stops by itself at that time.
    pub fn log_payloads_until(mut self, time: &str) -> Self {
        self.log_payloads_until = Some(time.to_owned());
        self
    }
    /// Lets these websites call the API from a browser, and use presigned URLs to upload and
    /// download files: `.allow_origins(["https://app.acme.com", "http://localhost:5173"])`.
    /// `"*"` allows every website. Browsers don't send cookies along; use the `Authorization` header.
    pub fn allow_origins<S: Into<String>>(mut self, origins: impl IntoIterator<Item = S>) -> Self {
        self.allowed_origins.extend(origins.into_iter().map(Into::into));
        self
    }
}

/// A service that takes OpenTelemetry's protocol over HTTP, by the address before `/v1/logs`, for
/// [`Env::telemetry`].
pub fn otlp(endpoint: &str) -> rondine::otel::Config {
    rondine::otel::Config { endpoint: endpoint.to_owned(), ..Default::default() }
}

/// An OpenID Connect service, by its issuer: the address before `/.well-known/openid-configuration`, exactly as the
/// service writes it, for [`Env::sign_in`]. It also needs an `.audience(..)`.
pub fn oidc(issuer: &str) -> rondine::sign_in::Config {
    rondine::sign_in::Config { issuer: issuer.to_owned(), ..Default::default() }
}

/// Lets the app call others on behalf of a user, with OAuth 2.0 Token Exchange (RFC 8693), for
/// [`exchange`](rondine::sign_in::Config::exchange). `client_id` is this app at the sign-in service, and `secret` the name of the secret
/// with its password there, for `rondine secret set`:
///
/// ```ignore
/// .sign_in(oidc("https://id.acme.com/realms/shop").audience("orders-api")
///     .exchange(token_exchange("orders", "ORDERS_CLIENT_SECRET").app("billing", "billing-api")))
/// ```
///
/// `billing-api` is the audience in billing's own `.sign_in(..)`. Billing has to be [`private`](Env::private).
pub fn token_exchange(client_id: &str, secret: &str) -> rondine::exchange::Exchange {
    rondine::exchange::Exchange { way: rondine::exchange::Way::TokenExchange, client_id: client_id.to_owned(), client_secret: secret.to_owned(), ..Default::default() }
}

/// The same for Microsoft Entra ID, which has its own way. Instead of the audience, `.app(..)` takes the scope to ask for:
/// `entra_on_behalf_of("<client ID>", "ORDERS_CLIENT_SECRET").app("billing", "api://<client ID of billing>/.default")`.
///
/// `user.id()` is another one in every app there; `user.claim::<String>("oid")` is the same.
pub fn entra_on_behalf_of(client_id: &str, secret: &str) -> rondine::exchange::Exchange {
    rondine::exchange::Exchange { way: rondine::exchange::Way::EntraOnBehalfOf, ..token_exchange(client_id, secret) }
}

/// All environments of an app or a [`Project`](crate::Project), for example `dev`, `staging` and `prod`.
#[derive(Debug, Clone, Default)]
pub struct Environments {
    pub(crate) envs: Vec<(String, Env)>,
    pub(crate) default_env: Option<String>,
    pub(crate) assets: Option<String>,
}

impl Environments {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn env(mut self, name: impl Into<String>, env: Env) -> Self {
        self.envs.push((name.into(), env));
        self
    }
    /// The folder with the built web app, relative to the workspace root, such as `web/dist`. Its
    /// files are part of every release and are served at the app's own address wherever no endpoint
    /// matches: `/` is `index.html`, and so is any page the folder doesn't have, unless it has a
    /// `404.html`. Build the web app before `rondine build` or `rondine up`. Everyone can read these
    /// files; hidden ones (`.env`) are left out.
    pub fn assets(mut self, dir: impl Into<String>) -> Self {
        self.assets = Some(dir.into());
        self
    }
    /// The environment the CLI uses when none is given.
    pub fn default_env(mut self, name: impl Into<String>) -> Self {
        self.default_env = Some(name.into());
        self
    }
    pub fn get(&self, name: &str) -> Option<&Env> {
        self.envs.iter().find(|(n, _)| n == name).map(|(_, e)| e)
    }
}

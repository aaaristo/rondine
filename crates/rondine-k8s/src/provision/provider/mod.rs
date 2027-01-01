//! Providers of managed Kubernetes, where Rondine can create the cluster itself.
//!
//! What Rondine creates is found again by its name, which starts with `rondine-`. There is no state file.

mod digitalocean;
mod http;
mod infomaniak;

use super::{On, Result};
use async_trait::async_trait;
use rondine_s3::Storage;
use std::time::Duration;

/// Names at the provider start with this.
pub(super) const PREFIX: &str = "rondine-";

/// Other addresses than the provider's own, for tests.
#[derive(Debug, Clone, Default)]
pub struct Endpoints {
    pub api: Option<String>,
    /// For the object storage of all regions.
    pub s3: Option<String>,
    /// How long to wait between two looks at something that takes minutes.
    pub poll: Option<Duration>,
}

/// A machine size.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Size {
    pub name: String,
    pub memory_gb: f64,
    /// In the currency of [`Prices`], if the API says it.
    pub per_month: Option<f64>,
}

/// What can be ordered in the region.
#[derive(Debug, Clone, Default)]
pub(super) struct Offers {
    /// Empty: all nodes are in one place.
    pub zones: Vec<String>,
    /// As the provider writes them, such as `1.36` or `1.36.2-do.0`.
    pub versions: Vec<String>,
    pub sizes: Vec<Size>,
}

/// What costs the same for every cluster, per month.
#[derive(Debug, Clone, Copy)]
pub(super) struct Prices {
    pub currency: &'static str,
    /// A control plane that survives the loss of a machine.
    pub control_plane: f64,
    pub load_balancer: f64,
    pub disk_gb: f64,
    pub storage: f64,
}

/// A group of equal nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Pool {
    pub name: String,
    pub zone: Option<String>,
    pub size: String,
    pub min: u32,
    pub max: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum State {
    Ready,
    /// Being created or changed.
    Busy,
    Deleting,
    /// Won't get ready on its own; with the provider's words.
    Broken(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FoundPool {
    pub id: String,
    pub pool: Pool,
    pub state: State,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Found {
    pub id: String,
    pub name: String,
    pub state: State,
    pub version: String,
    /// The control plane survives the loss of a machine.
    pub ha: bool,
    /// Also those that somebody else added.
    pub pools: Vec<FoundPool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Wanted {
    pub name: String,
    /// One of [`Offers::versions`].
    pub version: String,
    pub ha: bool,
    pub pools: Vec<Pool>,
}

/// Something that exists only because the cluster does, and goes on costing money without it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Leftover {
    pub kind: &'static str,
    pub id: String,
    pub name: String,
}

/// Who may use a bucket: a key, or a user. It has the name of its bucket, so the bucket is found again through it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Holder {
    pub bucket: String,
    /// The public halves of its keys. None: the bucket was kept when its cluster was deleted.
    pub keys: Vec<String>,
}

/// What Rondine needs from a provider. An adapter says what is there and does one thing at a time; what to do is decided in
/// [`hosted`](super::hosted).
#[async_trait]
pub(super) trait Provider: Send + Sync {
    /// For people.
    fn title(&self) -> &'static str;
    fn default_size(&self) -> &'static str;
    /// `None`: the provider doesn't say it in a way that a program can use.
    fn prices(&self) -> Option<Prices>;
    /// What belongs to one customer only. The names of buckets are made from it.
    async fn owner(&self) -> Result<String>;

    async fn offers(&self) -> Result<Offers>;
    async fn find(&self, name: &str) -> Result<Option<Found>>;
    /// Orders a cluster. It may leave the pools out, and they are added later.
    async fn create(&self, cluster: &Wanted) -> Result<()>;
    async fn upgrade(&self, cluster: &Found, version: &str) -> Result<()>;
    /// Makes the control plane survive the loss of a machine.
    async fn make_ha(&self, cluster: &Found) -> Result<()>;
    async fn add_pool(&self, cluster: &Found, pool: &Pool) -> Result<()>;
    /// Changes the numbers of nodes.
    async fn resize_pool(&self, cluster: &Found, have: &FoundPool, pool: &Pool) -> Result<()>;
    async fn delete_pool(&self, cluster: &Found, pool: &FoundPool) -> Result<()>;
    /// A new kubeconfig, for some hours if the provider lets one choose.
    async fn kubeconfig(&self, cluster: &Found) -> Result<String>;
    /// Empty also if the provider can't say it.
    async fn leftovers(&self, cluster: &Found) -> Result<Vec<Leftover>>;
    /// Starts to delete the cluster, with these leftovers.
    async fn delete(&self, cluster: &Found, leftovers: &[Leftover]) -> Result<()>;

    /// Where backups go if nothing is said: another region than the cluster's.
    fn backups_region(&self) -> String;
    /// The address and the name of a region's storage. Errors for an unknown one.
    fn storage(&self, region: &str) -> Result<(String, String)>;
    /// What a key reaches besides its own bucket, if that is more than nothing.
    fn reach(&self) -> Option<String>;
    /// Holders whose bucket starts with `prefix`.
    async fn holders(&self, prefix: &str) -> Result<Vec<Holder>>;
    /// Creates the holder of a bucket, without a key. It comes before the bucket, so that one is never left behind unseen.
    async fn hold(&self, bucket: &str) -> Result<()>;
    /// A key that may create and delete buckets, until [`drop_admin`](Provider::drop_admin).
    async fn admin(&self, bucket: &str) -> Result<(String, String)>;
    async fn drop_admin(&self, bucket: &str) -> Result<()>;
    /// A new key for a bucket that exists, in place of all earlier ones.
    async fn new_key(&self, bucket: &str) -> Result<(String, String)>;
    /// Takes the keys away. The holder stays, so that the bucket is found again.
    async fn revoke(&self, bucket: &str) -> Result<()>;
    /// Forgets a bucket that was deleted.
    async fn forget(&self, bucket: &str) -> Result<()>;
}

pub(super) fn s3(endpoint: (String, String), key: (String, String)) -> Storage {
    Storage::new(endpoint.0, endpoint.1, key.0, key.1)
}

/// The adapter for a provider, signed in with the token from the environment.
fn unknown<T>(name: &str) -> Result<T> {
    Err(format!("this rondine doesn't know the provider `{name}`; update it, or create the cluster yourself and use `.context(..)`"))
}

pub(super) async fn connect(on: &On, endpoints: &Endpoints) -> Result<Box<dyn Provider>> {
    let (variable, title, page) = match on.provider.as_str() {
        "digitalocean" => ("DIGITALOCEAN_TOKEN", digitalocean::TITLE, "https://cloud.digitalocean.com/account/api/tokens"),
        "infomaniak" => ("INFOMANIAK_TOKEN", infomaniak::TITLE, "https://manager.infomaniak.com/v3/ng/accounts/token/list"),
        other => return unknown(other),
    };
    let token = std::env::var(variable).ok().filter(|t| !t.trim().is_empty()).ok_or_else(|| format!("to use {title}, set {variable} to an API token, which you can create at {page}"))?;
    with_token(on, token.trim(), endpoints).await
}

pub(super) async fn with_token(on: &On, token: &str, endpoints: &Endpoints) -> Result<Box<dyn Provider>> {
    Ok(match on.provider.as_str() {
        "digitalocean" => Box::new(digitalocean::DigitalOcean::new(on, token, endpoints)?),
        "infomaniak" => Box::new(infomaniak::Infomaniak::connect(on, token, endpoints).await?),
        other => return unknown(other),
    })
}

//! Clusters that Rondine creates at a provider, with the storage for their backups.
//!
//! What is there is found by its name each time. An `up` or `down` that was interrupted goes on where it stopped.

use super::api::Api;
use super::provider::{self, Endpoints, Found, FoundPool, Holder, Leftover, Offers, Pool, Prices, Provider, State, Wanted, PREFIX};
use super::{Change, Cluster, ClusterSpec, Node, On, Outcome, Placement, Plan, Result, Step, STORAGE};
use rondine_s3::buckets;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::future::Future;
use std::time::{Duration, Instant};

/// The versions of Kubernetes that the releases of Knative and CloudNativePG here support.
const KUBERNETES: std::ops::RangeInclusive<(u32, u32)> = (1, 35)..=(1, 37);
/// Providers say 15 to 20 minutes.
const CREATE: u64 = 45 * 60;
const UPGRADE: u64 = 90 * 60;
const DELETE: u64 = 30 * 60;

pub struct Hosted {
    spec: ClusterSpec,
    on: On,
    provider: Box<dyn Provider>,
    poll: Duration,
}

/// The numbers in `1.36.2-do.1`, for comparing.
fn numbers(version: &str) -> Vec<u32> {
    version.split(|c: char| !c.is_ascii_digit()).filter_map(|n| n.parse().ok()).collect()
}

fn minor(version: &str) -> (u32, u32) {
    let n = numbers(version);
    (n.first().copied().unwrap_or(0), n.get(1).copied().unwrap_or(0))
}

/// The newest of the offered versions with this minor version.
fn newest(offers: &Offers, of: (u32, u32)) -> Option<&String> {
    offers.versions.iter().filter(|v| minor(v) == of).max_by_key(|v| numbers(v))
}

fn ours(pool: &FoundPool) -> bool {
    pool.pool.name == "rondine" || pool.pool.name.starts_with(PREFIX)
}

/// The pools that the cluster should have.
fn pools(on: &On, zones: Option<&[String]>, offers: &Offers, found: Option<&Found>, title: &str, default_size: &str) -> Result<Vec<Pool>> {
    let have: Vec<&Pool> = found.into_iter().flat_map(|f| &f.pools).filter(|p| ours(p)).map(|p| &p.pool).collect();
    // a newer Rondine may have another default, and nodes can't change their size
    let size = on.machine.clone().or_else(|| have.first().map(|p| p.size.clone())).unwrap_or_else(|| default_size.to_owned());
    if let Some(p) = have.iter().find(|p| p.size != size) {
        return Err(format!("the nodes of the cluster are `{}`, and their size can't be changed to `{size}`; create a second cluster and move the apps", p.size));
    }
    if have.is_empty() && !offers.sizes.iter().any(|s| s.name == size) {
        let mut some: Vec<&provider::Size> = offers.sizes.iter().filter(|s| s.memory_gb >= 4.0).collect();
        some.sort_by(|a, b| a.memory_gb.total_cmp(&b.memory_gb));
        let some: Vec<&str> = some.iter().take(8).map(|s| s.name.as_str()).collect();
        return Err(format!("{title} has no machine `{size}` in this region; it has {}, and more", some.join(", ")));
    }
    if offers.zones.is_empty() {
        if zones.is_some() {
            return Err(format!("{title} has all nodes of a cluster in one data centre, so leave `.zones(..)` out"));
        }
        let (min, max) = on.nodes.unwrap_or((3, 6));
        return Ok(vec![Pool { name: "rondine".into(), zone: None, size, min, max }]);
    }
    let mut all = match zones {
        Some(z) => z.to_vec(),
        // the same as before, also if the provider has opened another one
        None if !have.is_empty() => have.iter().filter_map(|p| p.zone.clone()).collect(),
        None => offers.zones.iter().take(3).cloned().collect(),
    };
    all.sort();
    if let Some(z) = all.iter().find(|z| !offers.zones.contains(z)) {
        return Err(format!("{title} has no zone `{z}` in this region; it has {}", offers.zones.join(", ")));
    }
    // three nodes at least, for three instances of PostgreSQL
    let each = 3u32.div_ceil(all.len() as u32);
    let (min, max) = on.nodes.unwrap_or((each, 2 * each));
    Ok(all.into_iter().map(|z| Pool { name: format!("{PREFIX}{z}"), zone: Some(z), size: size.clone(), min, max }).collect())
}

/// What the cluster should be, from the description and from what the provider has.
fn decide(spec: &ClusterSpec, on: &On, offers: &Offers, found: Option<&Found>, title: &str, default_size: &str) -> Result<Wanted> {
    let asked = on.kubernetes.as_deref().map(minor);
    let supported = |v: (u32, u32)| KUBERNETES.contains(&v);
    let range = format!("{}.{} to {}.{}", KUBERNETES.start().0, KUBERNETES.start().1, KUBERNETES.end().0, KUBERNETES.end().1);
    if let Some(v) = asked.filter(|v| !supported(*v)) {
        return Err(format!("this rondine supports Kubernetes {range}, and not {}.{}", v.0, v.1));
    }
    let version = match (found, asked) {
        // the provider installs patches itself
        (Some(f), None) => f.version.clone(),
        (Some(f), Some(v)) if v == minor(&f.version) => f.version.clone(),
        (Some(f), Some(v)) if v < minor(&f.version) => return Err(format!("the cluster has Kubernetes {}, and can't go back to {}.{}", f.version, v.0, v.1)),
        (_, Some(v)) => newest(offers, v).cloned().ok_or_else(|| format!("{title} doesn't offer Kubernetes {}.{}; it has {}", v.0, v.1, offers.versions.join(", ")))?,
        (None, None) => {
            let best = offers.versions.iter().filter(|v| supported(minor(v))).max_by_key(|v| numbers(v));
            best.cloned().ok_or_else(|| format!("this rondine supports Kubernetes {range}, and {title} only offers {}", offers.versions.join(", ")))?
        }
    };
    if found.is_some_and(|f| f.ha) && on.single_control_plane {
        return Err(format!("the cluster has a highly available control plane, and {title} can't take that back; leave `.single_control_plane()` out"));
    }
    let pools = pools(on, spec.zones.as_deref(), offers, found, title, default_size)?;
    Ok(Wanted { name: format!("{PREFIX}{}", spec.name), version, ha: !on.single_control_plane, pools })
}

/// What a cluster with these nodes will survive.
fn placement(pools: &[Pool]) -> Result<Placement> {
    let nodes: Vec<Node> = pools.iter().flat_map(|p| (0..p.min).map(|i| Node { name: format!("{}-{i}", p.name), zone: p.zone.clone() })).collect();
    Placement::new(&nodes, None)
}

/// The costs per month, as far as they are known before.
fn costs(w: &Wanted, offers: &Offers, prices: Option<Prices>, spec: &ClusterSpec, title: &str) -> Result<String> {
    let nodes = |f: fn(&Pool) -> u32| w.pools.iter().map(f).sum::<u32>();
    let (min, max) = (nodes(|p| p.min), nodes(|p| p.max));
    let price = w.pools.first().and_then(|p| offers.sizes.iter().find(|s| s.name == p.size)).and_then(|s| s.per_month);
    let (Some(p), Some(node)) = (prices, price) else {
        return Ok(format!("Costs money from the first hour: the control plane, {min} to {max} nodes, a load balancer, disks and storage. Rondine doesn't know the prices of {title}; look them up before you go on."));
    };
    let place = placement(&w.pools)?;
    let disks = f64::from(place.instances() * super::parts::disk_gb(spec) + super::files::disks_gb(spec, &place)) * p.disk_gb;
    let control_plane = if w.ha { p.control_plane } else { 0.0 };
    let fixed = control_plane + p.load_balancer + disks + p.storage;
    let c = p.currency;
    let total = |n: u32| fixed + node * f64::from(n);
    let more = if max > min { format!(" Up to {c}{:.0} if apps need all {max} nodes.", total(max)) } else { String::new() };
    Ok(format!(
        "About {c}{:.0} a month, from the first hour: {min} nodes {c}{:.0}, control plane {c}{control_plane:.0}, load balancer {c}{:.0}, disks {c}{disks:.0}, storage {c}{:.0}.{more} Without tax, traffic and what the apps store.",
        total(min),
        node * f64::from(min),
        p.load_balancer,
        p.storage
    ))
}

fn nodes_text(p: &Pool) -> String {
    let count = if p.max > p.min { format!("{} to {}", p.min, p.max) } else { p.min.to_string() };
    format!("{count} × {}", p.size)
}

/// The bucket for the backups of a cluster: `rondine-<cluster>-<hash>-<region>`, and a number if somebody else has the name.
struct Bucket {
    prefix: String,
    region: String,
}

impl Bucket {
    fn new(cluster: &str, owner: &str, region: &str) -> Bucket {
        // the names of buckets are shared by all customers
        let hash: String = Sha256::digest(format!("{owner}|{cluster}")).iter().take(4).map(|b| format!("{b:02x}")).collect();
        Bucket { prefix: format!("{PREFIX}{cluster}-{hash}-"), region: region.to_owned() }
    }

    fn name(&self, n: u32) -> String {
        let number = if n > 1 { format!("-{n}") } else { String::new() };
        format!("{}{}{number}", self.prefix, self.region)
    }

    /// The region in a name.
    fn region_of(&self, name: &str) -> Option<String> {
        name.strip_prefix(&self.prefix).and_then(|r| r.split('-').next()).map(str::to_owned)
    }

    fn of(&self, all: Vec<Holder>, title: &str) -> Result<Option<Holder>> {
        let Some(one) = all.into_iter().next() else { return Ok(None) };
        let there = self.region_of(&one.bucket).unwrap_or_default();
        if there != self.region {
            return Err(format!("the backups of the cluster are in the region {there} of {title}, and can't move to {}; say `.backups_in(\"{there}\")`", self.region));
        }
        Ok(Some(one))
    }
}

fn step(kind: &'static str, logical: impl Into<String>, physical: impl Into<String>, change: Change) -> Step {
    Step { kind, logical: logical.into(), physical: physical.into(), change }
}

/// Everything at the provider that changes.
fn steps(w: &Wanted, found: Option<&Found>, title: &str, region: &str) -> Vec<Step> {
    let place = format!("{} at {title} {region}", w.name);
    let plane = if w.ha { "highly available control plane" } else { "single control plane" };
    let mut out = Vec::new();
    match found {
        None => out.push(step("cluster", format!("Kubernetes {}, {plane}", w.version), &place, Change::Create)),
        Some(f) => {
            let mut changes = Vec::new();
            if f.version != w.version {
                changes.push(format!("Kubernetes {} → {}, one minor version after the other", f.version, w.version));
            }
            if w.ha && !f.ha {
                changes.push("the control plane becomes highly available, which can't be taken back".to_owned());
            }
            let change = if changes.is_empty() { Change::Keep } else { Change::Update(changes.join(", ")) };
            out.push(step("cluster", format!("Kubernetes {}", f.version), &place, change));
        }
    }
    let have = |p: &Pool| found.and_then(|f| f.pools.iter().find(|x| x.pool.name == p.name));
    for p in &w.pools {
        let change = match have(p) {
            None => Change::Create,
            Some(h) if (h.pool.min, h.pool.max) != (p.min, p.max) => Change::Update(format!("{} → {}", nodes_text(&h.pool), nodes_text(p))),
            Some(_) => Change::Keep,
        };
        out.push(step("nodes", &p.name, nodes_text(p), change));
    }
    for h in found.into_iter().flat_map(|f| &f.pools).filter(|h| !w.pools.iter().any(|p| p.name == h.pool.name)) {
        let change = if ours(h) { Change::Delete } else { Change::Attention("somebody else added these nodes, and they stay".into()) };
        out.push(step("nodes", &h.pool.name, nodes_text(&h.pool), change));
    }
    out
}

/// Asks again until there is an answer, and now and then says what it waits for.
async fn wait<T, F: Future<Output = Result<std::result::Result<T, String>>>>(what: &str, seconds: u64, poll: Duration, log: fn(String), check: impl Fn() -> F) -> Result<T> {
    let (start, mut said) = (Instant::now(), 0);
    loop {
        let why = match check().await? {
            Ok(v) => return Ok(v),
            Err(why) => why,
        };
        let waited = start.elapsed().as_secs();
        if waited > seconds {
            return Err(format!("{what} after {} minutes: {why}. Run the command again to go on waiting", seconds / 60));
        }
        if waited / 60 > said {
            said = waited / 60;
            log(format!("{why}, after {said} minutes"));
        }
        tokio::time::sleep(poll).await;
    }
}

impl Hosted {
    /// `token`: instead of the one from the environment.
    pub async fn connect(spec: ClusterSpec, token: Option<&str>, endpoints: Endpoints) -> Result<Hosted> {
        let on = spec.on.clone().ok_or("the cluster has no provider")?;
        let provider = match token {
            Some(t) => provider::with_token(&on, t, &endpoints).await?,
            None => provider::connect(&on, &endpoints).await?,
        };
        Ok(Hosted { spec, on, provider, poll: endpoints.poll.unwrap_or(Duration::from_secs(10)) })
    }

    fn name(&self) -> String {
        format!("{PREFIX}{}", self.spec.name)
    }

    async fn find(&self) -> Result<Option<Found>> {
        self.provider.find(&self.name()).await
    }

    async fn decide(&self, found: Option<&Found>) -> Result<(Wanted, Offers)> {
        match found.map(|f| &f.state) {
            Some(State::Broken(why)) => return Err(format!("the cluster `{}` at {} is broken: {why}. Look at it there, or delete it with `rondine cluster down`", self.name(), self.provider.title())),
            Some(State::Deleting) => return Err(format!("the cluster `{}` at {} is being deleted; try again when it is gone", self.name(), self.provider.title())),
            _ => {}
        }
        let offers = self.provider.offers().await?;
        let wanted = decide(&self.spec, &self.on, &offers, found, self.provider.title(), self.provider.default_size())?;
        Ok((wanted, offers))
    }

    async fn bucket(&self) -> Result<(Bucket, Option<Holder>)> {
        let region = self.on.backups_in.clone().unwrap_or_else(|| self.provider.backups_region());
        self.provider.storage(&region)?;
        let bucket = Bucket::new(&self.spec.name, &self.provider.owner().await?, &region);
        let holder = bucket.of(self.provider.holders(&bucket.prefix).await?, self.provider.title())?;
        Ok((bucket, holder))
    }

    /// The cluster from the inside. Its zones are those of its nodes, so copies leave a zone before its nodes go.
    async fn inside(&self, found: &Found, wanted: Option<&Wanted>) -> Result<Cluster> {
        let yaml = self.provider.kubeconfig(found).await?;
        let api = Api::with_kubeconfig(&yaml, &self.spec.name).await?;
        let mut spec = self.spec.clone();
        let zones: Vec<String> = wanted.into_iter().flat_map(|w| &w.pools).filter_map(|p| p.zone.clone()).collect();
        spec.zones = (!zones.is_empty()).then_some(zones);
        spec.region = spec.region.or_else(|| Some(self.on.region.clone()));
        Ok(Cluster::new(spec, api))
    }

    /// What is missing in the description, before anything is ordered.
    fn complete(&self) -> Result<()> {
        self.spec.dispatcher.as_ref().map_or(Ok(()), |p| super::dispatcher::reference(&self.spec, p).map(drop))
    }

    pub async fn plan(&self) -> Result<Plan> {
        self.complete()?;
        let found = self.find().await?;
        let (w, offers) = self.decide(found.as_ref()).await?;
        let (bucket, holder) = self.bucket().await?;
        let title = self.provider.title();
        let mut steps = steps(&w, found.as_ref(), title, &self.on.region);
        let there = |p: &Pool| found.as_ref().is_some_and(|f| f.pools.iter().any(|h| h.pool.name == p.name && h.state == State::Ready));
        let complete = found.as_ref().filter(|f| f.state == State::Ready && w.pools.iter().all(there));
        let (mut plan, saved) = match complete {
            Some(f) => {
                let inside = self.inside(f, Some(&w)).await?;
                (inside.plan().await?, inside.secret(STORAGE).await?)
            }
            None => {
                // what is in it can only be compared once all nodes are there
                let change = if found.is_some() { Change::Update("looked at when the nodes are there".into()) } else { Change::Create };
                let shared = step("shared parts", "", "Knative with its gateway, PostgreSQL, dispatcher", change);
                let p = placement(&w.pools)?;
                let place = format!("{title} {}", self.on.region);
                (Plan { account: place, steps: vec![shared], survives: p.survives(self.spec.postgres.durability == super::Durability::Preferred), foreign: Vec::new(), costs: String::new() }, Default::default())
            }
        };
        let change = match &holder {
            None => Change::Create,
            Some(h) if h.keys.len() == 1 && saved.get("access-key") == h.keys.first() => Change::Keep,
            Some(_) => Change::Update("a new key for it".into()),
        };
        let name = holder.map_or_else(|| bucket.name(1), |h| h.bucket);
        steps.push(step("storage", "for backups of PostgreSQL", format!("bucket {name} in {}", bucket.region), change));
        steps.push(step("storage", "backups", "", Change::Attention("not made yet: this comes with a later version".into())));
        if let Some(r) = self.provider.reach() {
            steps.push(step("storage", "key", "", Change::Attention(format!("it reaches {r}"))));
        }
        steps.append(&mut plan.steps);
        if !w.ha {
            plan.survives += " While the single control plane is down, apps keep running, but none starts and PostgreSQL can't fail over.";
        }
        if offers.zones.is_empty() {
            plan.survives += &format!(" All nodes are in one data centre, and the backups will be in another one, {}.", bucket.region);
        }
        Ok(Plan { steps, costs: costs(&w, &offers, self.provider.prices(), &self.spec, title)?, ..plan })
    }

    /// Waits until the cluster and the pools in it that are wanted are ready.
    async fn ready(&self, pools: &[Pool], seconds: u64, log: fn(String)) -> Result<Found> {
        let name = self.name();
        wait(&format!("`{name}` isn't ready"), seconds, self.poll, log, || async {
            let Some(f) = self.find().await? else { return Ok(Err(format!("`{name}` isn't there yet"))) };
            match &f.state {
                State::Ready => {}
                State::Busy => return Ok(Err(format!("{} is still working on `{name}`", self.provider.title()))),
                State::Deleting => return Err(format!("`{name}` is being deleted")),
                State::Broken(why) => return Err(format!("{} couldn't finish `{name}`: {why}", self.provider.title())),
            }
            for p in pools {
                match f.pools.iter().find(|h| h.pool.name == p.name).map(|h| &h.state) {
                    Some(State::Ready) => {}
                    Some(State::Broken(why)) => return Err(format!("{} couldn't finish the nodes `{}`: {why}", self.provider.title(), p.name)),
                    _ => return Ok(Err(format!("the nodes `{}` aren't there yet", p.name))),
                }
            }
            Ok(Ok(f))
        })
        .await
    }

    /// Creates what is missing at the provider, and changes what differs. Nodes that are no longer wanted stay for now.
    async fn grow(&self, w: &Wanted, found: Option<Found>, log: fn(String)) -> Result<Found> {
        if found.is_none() {
            log(format!("order the cluster {} at {}", w.name, self.provider.title()));
            self.provider.create(w).await?;
        }
        let mut f = self.ready(&[], CREATE, log).await?;
        if w.ha && !f.ha {
            log("the control plane becomes highly available".into());
            self.provider.make_ha(&f).await?;
            f = self.ready(&[], UPGRADE, log).await?;
        }
        while minor(&f.version) < minor(&w.version) {
            let (major, last) = minor(&f.version);
            let offers = self.provider.offers().await?;
            let next = newest(&offers, (major, last + 1)).ok_or_else(|| format!("{} doesn't offer Kubernetes {major}.{}, which comes after {}", self.provider.title(), last + 1, f.version))?;
            log(format!("Kubernetes {} → {next}", f.version));
            self.provider.upgrade(&f, next).await?;
            // the version may change before the work begins
            tokio::time::sleep(self.poll).await;
            let now = self.ready(&[], UPGRADE, log).await?;
            if minor(&now.version) == minor(&f.version) {
                let before = f.version.clone();
                wait("the version hasn't changed", UPGRADE, self.poll, log, || async {
                    let now = self.ready(&[], UPGRADE, log).await?;
                    Ok(if minor(&now.version) > minor(&before) { Ok(()) } else { Err(format!("the cluster still has Kubernetes {before}")) })
                })
                .await?;
            }
            f = self.ready(&[], UPGRADE, log).await?;
        }
        for p in &w.pools {
            match f.pools.iter().find(|h| h.pool.name == p.name) {
                None => {
                    log(format!("order the nodes {}: {}", p.name, nodes_text(p)));
                    self.provider.add_pool(&f, p).await?;
                }
                Some(h) if (h.pool.min, h.pool.max) != (p.min, p.max) => {
                    log(format!("nodes {}: {} → {}", p.name, nodes_text(&h.pool), nodes_text(p)));
                    self.provider.resize_pool(&f, h, p).await?;
                }
                Some(_) => {}
            }
            f = self.ready(&[], CREATE, log).await?;
        }
        self.ready(&w.pools, CREATE, log).await
    }

    /// Waits until the nodes have joined the cluster, where their zones belong.
    async fn joined(&self, f: &Found, w: &Wanted, log: fn(String)) -> Result<Cluster> {
        let inside = wait("the cluster can't be reached", CREATE, self.poll, log, || async { Ok(self.inside(f, Some(w)).await) }).await?;
        wait("nodes are missing", CREATE, self.poll, log, || async {
            let nodes = match inside.ready_nodes().await {
                Ok(n) => n,
                Err(e) => return Ok(Err(e)),
            };
            let missing = w.pools.iter().find_map(|p| {
                let n = nodes.iter().filter(|n| p.zone.is_none() || n.zone == p.zone).count();
                let place = p.zone.as_ref().map(|z| format!(" with the label topology.kubernetes.io/zone={z}")).unwrap_or_default();
                (n < p.min as usize).then(|| format!("{n} of {} nodes{place} are ready", p.min))
            });
            Ok(missing.map_or(Ok(()), Err))
        })
        .await?;
        Ok(inside)
    }

    /// A key may need a moment until the storage knows it.
    async fn works(&self, bucket: &str, endpoint: (String, String), key: (String, String), log: fn(String)) -> Result<bool> {
        let client = provider::s3(endpoint, key).client();
        wait("the storage doesn't accept its new key", 120, self.poll.min(Duration::from_secs(3)), log, || async { Ok(buckets::exists(&client, bucket).await.map_err(|e| e.to_string())) }).await
    }

    async fn give_storage(&self, inside: &Cluster, log: fn(String)) -> Result<()> {
        let (bucket, holder) = self.bucket().await?;
        let endpoint = self.provider.storage(&bucket.region)?;
        let saved = inside.secret(STORAGE).await?;
        if holder.as_ref().is_some_and(|h| h.keys.len() == 1 && saved.get("access-key") == h.keys.first()) {
            return Ok(());
        }
        let name = self.make_bucket(&bucket, holder, &endpoint, log).await?;
        log(format!("a key for the bucket {name}"));
        let key = self.provider.new_key(&name).await?;
        let data = json!({ "endpoint": endpoint.0, "region": endpoint.1, "bucket": name, "access-key": key.0, "secret-key": key.1 });
        // first of all, because the secret key is never shown again
        inside.set_secret(STORAGE, &data).await?;
        if !self.works(&name, endpoint, key, log).await? {
            return Err(format!("the bucket `{name}` is gone; `rondine cluster down --delete-data` forgets it"));
        }
        Ok(())
    }

    /// The bucket, which is made if it isn't there. Its name becomes known to [`Provider::holders`] first.
    async fn make_bucket(&self, bucket: &Bucket, holder: Option<Holder>, endpoint: &(String, String), log: fn(String)) -> Result<String> {
        if let Some(h) = holder {
            // also after an `up` that was interrupted before the bucket was there
            if self.claim(&h.bucket, endpoint, log).await? {
                return Ok(h.bucket);
            }
            return Err(format!("the bucket `{}` belongs to somebody else now. Delete the key or user with this name at {}, and run the command again to get another bucket", h.bucket, self.provider.title()));
        }
        for n in 1..=5 {
            let name = bucket.name(n);
            self.provider.hold(&name).await?;
            log(format!("create the bucket {name}"));
            if self.claim(&name, endpoint, log).await? {
                return Ok(name);
            }
            self.provider.forget(&name).await?;
        }
        Err(format!("somebody else has the buckets {} to {}", bucket.name(1), bucket.name(5)))
    }

    /// Creates a bucket, with a key that is there only for this. `false`: somebody else has the name.
    async fn claim(&self, name: &str, endpoint: &(String, String), log: fn(String)) -> Result<bool> {
        let made = async {
            let key = self.provider.admin(name).await?;
            let client = provider::s3(endpoint.clone(), key).client();
            // a new key may need a moment
            wait("the storage doesn't accept its new key", 120, self.poll.min(Duration::from_secs(3)), log, || async { Ok(buckets::claim(&client, name).await.map_err(|e| e.to_string())) }).await
        }
        .await;
        // also if that failed: this key may do everything
        let dropped = self.provider.drop_admin(name).await;
        let made = made?;
        dropped.map(|()| made)
    }

    pub async fn apply(&self, foreign: bool, log: fn(String)) -> Result<Outcome> {
        self.complete()?;
        let found = self.find().await?;
        let (w, _) = self.decide(found.as_ref()).await?;
        // before anything is ordered
        self.bucket().await?;
        let f = self.grow(&w, found, log).await?;
        let inside = self.joined(&f, &w, log).await?;
        let done = inside.apply(foreign, log).await?;
        self.give_storage(&inside, log).await?;
        // nothing of PostgreSQL is on them any more
        for h in f.pools.iter().filter(|h| ours(h) && !w.pools.iter().any(|p| p.name == h.pool.name)) {
            log(format!("delete the nodes {}", h.pool.name));
            self.provider.delete_pool(&f, h).await?;
            wait("nodes are still there", DELETE, self.poll, log, || async {
                let still = self.find().await?.is_some_and(|f| f.pools.iter().any(|x| x.id == h.id));
                Ok(if still { Err(format!("the nodes {} are still being deleted", h.pool.name)) } else { Ok(()) })
            })
            .await?;
        }
        Ok(done)
    }

    /// Whether there can be anything in the cluster that has to be asked for or ended first.
    fn has_content(f: &Found) -> bool {
        !f.pools.is_empty() && !matches!(f.state, State::Broken(_) | State::Deleting)
    }

    pub async fn plan_down(&self, delete_data: bool) -> Result<Plan> {
        let found = self.find().await?;
        let title = self.provider.title();
        let mut out = Plan { account: format!("{title} {}", self.on.region), steps: Vec::new(), survives: String::new(), foreign: Vec::new(), costs: String::new() };
        if let Some(f) = &found {
            if Self::has_content(f) {
                let inside = self.inside(f, None).await?;
                out.steps = inside.plan_down(delete_data).await?.steps;
                self.unused(&inside).await?;
            }
            for l in self.provider.leftovers(f).await? {
                out.steps.push(step(l.kind, "", l.name, Change::Delete));
            }
            out.steps.extend(f.pools.iter().map(|h| step("nodes", &h.pool.name, nodes_text(&h.pool), Change::Delete)));
            out.steps.push(step("cluster", format!("Kubernetes {}", f.version), format!("{} at {title} {}", f.name, self.on.region), Change::Delete));
        }
        for h in self.all_buckets().await? {
            let change = match (delete_data, h.keys.is_empty()) {
                (true, _) => Change::Delete,
                (false, true) => Change::Attention("stays, and costs money; `--delete-data` deletes it".into()),
                (false, false) => Change::Update("stays without a key, and costs money; `--delete-data` deletes it".into()),
            };
            out.steps.push(step("storage", "backups of PostgreSQL", format!("bucket {}", h.bucket), change));
        }
        Ok(out)
    }

    /// Whatever its region.
    async fn all_buckets(&self) -> Result<Vec<Holder>> {
        let b = Bucket::new(&self.spec.name, &self.provider.owner().await?, "");
        self.provider.holders(&b.prefix).await
    }

    async fn unused(&self, inside: &Cluster) -> Result<()> {
        let others = inside.costly_of_others().await?;
        if others.is_empty() {
            return Ok(());
        }
        Err(format!("the cluster has something that Rondine didn't create, and that would be lost or go on costing money: {}. Delete it first", others.join(", ")))
    }

    pub async fn down(&self, delete_data: bool, log: fn(String)) -> Result<()> {
        let title = self.provider.title();
        if let Some(f) = self.find().await? {
            if f.state != State::Deleting {
                if Self::has_content(&f) {
                    let inside = self.inside(&f, None).await?;
                    self.unused(&inside).await?;
                    inside.release_disks().await?;
                    inside.down(delete_data, log).await?;
                    inside.costs_nothing(log).await?;
                }
                let leftovers: Vec<Leftover> = self.provider.leftovers(&f).await?;
                log(format!("delete the cluster {}", f.name));
                self.provider.delete(&f, &leftovers).await?;
            }
            wait("the cluster is still there", DELETE, self.poll, log, || async { Ok(if self.find().await?.is_some() { Err(format!("{title} is still deleting the cluster")) } else { Ok(()) }) }).await?;
        }
        for h in self.all_buckets().await? {
            // one that an interrupted `up` has left
            self.provider.drop_admin(&h.bucket).await?;
            if delete_data {
                log(format!("delete the bucket {}", h.bucket));
                let done = self.delete_bucket(&h.bucket, log).await;
                self.provider.drop_admin(&h.bucket).await?;
                done?;
                self.provider.forget(&h.bucket).await?;
            } else if !h.keys.is_empty() {
                log(format!("take away the key of the bucket {}", h.bucket));
                self.provider.revoke(&h.bucket).await?;
            }
        }
        Ok(())
    }

    async fn delete_bucket(&self, name: &str, log: fn(String)) -> Result<()> {
        let b = Bucket::new(&self.spec.name, &self.provider.owner().await?, "");
        let endpoint = self.provider.storage(&b.region_of(name).unwrap_or_default())?;
        let key = self.provider.admin(name).await?;
        let client = provider::s3(endpoint.clone(), key.clone()).client();
        if self.works(name, endpoint, key, log).await? {
            buckets::delete(&client, name).await.map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

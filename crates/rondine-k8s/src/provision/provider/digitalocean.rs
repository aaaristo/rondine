//! [DigitalOcean](https://docs.digitalocean.com/reference/api/): Kubernetes, and Spaces for files.

use super::super::{On, Result};
use super::http::Http;
use super::{Endpoints, Found, FoundPool, Holder, Leftover, Offers, Pool, Prices, Provider, Size, State, Wanted};
use async_trait::async_trait;
use serde_json::{json, Value};

pub(super) const TITLE: &str = "DigitalOcean";
const API: &str = "https://api.digitalocean.com";
const CLUSTERS: &str = "/v2/kubernetes/clusters";
/// How long a kubeconfig works, instead of 7 days: an `up` takes less than an hour.
const KUBECONFIG_SECONDS: u32 = 4 * 3600;
const PER_PAGE: usize = 200;

/// The regions with Spaces, each with the one next to it for backups.
const SPACES: [(&str, &str); 13] = [
    ("ams3", "fra1"),
    ("atl1", "nyc3"),
    ("blr1", "sgp1"),
    ("fra1", "ams3"),
    ("lon1", "ams3"),
    ("mkc1", "atl1"),
    ("nyc3", "atl1"),
    ("ric1", "nyc3"),
    ("sfo2", "nyc3"),
    ("sfo3", "nyc3"),
    ("sgp1", "blr1"),
    ("syd1", "sgp1"),
    ("tor1", "nyc3"),
];

pub(super) struct DigitalOcean {
    http: Http,
    region: String,
    s3: Option<String>,
}

fn explain(body: &Value) -> Option<String> {
    body["message"].as_str().map(str::to_owned)
}

fn text(v: &Value) -> String {
    v.as_str().unwrap_or_default().to_owned()
}

fn number(v: &Value) -> u32 {
    v.as_u64().and_then(|n| n.try_into().ok()).unwrap_or(0)
}

/// The key that is there only while buckets are created or deleted.
fn admin_name(bucket: &str) -> String {
    format!("setup-{bucket}")
}

fn pool_body(p: &Pool, count: u32) -> Value {
    json!({ "name": p.name, "size": p.size, "count": count, "auto_scale": p.max > p.min, "min_nodes": p.min, "max_nodes": p.max })
}

fn found(c: &Value) -> Found {
    let status = &c["status"];
    let state = match status["state"].as_str().unwrap_or_default() {
        // it works, and some node doesn't
        "running" | "degraded" => State::Ready,
        "provisioning" | "upgrading" => State::Busy,
        "deleting" => State::Deleting,
        other => State::Broken(format!("{other} {}", status["message"].as_str().unwrap_or_default()).trim().to_owned()),
    };
    let pools = c["node_pools"].as_array().into_iter().flatten().map(|p| {
        let (count, scales) = (number(&p["count"]), p["auto_scale"] == true);
        let (min, max) = if scales { (number(&p["min_nodes"]), number(&p["max_nodes"])) } else { (count, count) };
        // nodes may come and go while it scales; Kubernetes knows better whether there are enough
        FoundPool { id: text(&p["id"]), pool: Pool { name: text(&p["name"]), zone: None, size: text(&p["size"]), min, max }, state: State::Ready }
    });
    Found { id: text(&c["id"]), name: text(&c["name"]), state, version: text(&c["version"]), ha: c["ha"] == true, pools: pools.collect() }
}

impl DigitalOcean {
    pub(super) fn new(on: &On, token: &str, endpoints: &Endpoints) -> Result<DigitalOcean> {
        if on.project.is_some() {
            return Err("`.project(..)` is for Infomaniak; at DigitalOcean the token decides where the cluster goes".into());
        }
        let http = Http::new(endpoints.api.as_deref().unwrap_or(API), token, TITLE, explain, endpoints.poll)?;
        Ok(DigitalOcean { http, region: on.region.clone(), s3: endpoints.s3.clone() })
    }

    /// All pages of a list.
    async fn list(&self, path: &str, key: &str) -> Result<Vec<Value>> {
        let mut out = Vec::new();
        for page in 1.. {
            let sign = if path.contains('?') { '&' } else { '?' };
            let mut v = self.http.get(&format!("{path}{sign}per_page={PER_PAGE}&page={page}")).await?;
            // `null` for none
            let Value::Array(items) = v[key].take() else { break };
            out.extend(items);
            if v["links"]["pages"]["next"].is_null() {
                break;
            }
        }
        Ok(out)
    }

    async fn keys(&self, name: &str) -> Result<Vec<Value>> {
        // the API can filter by name, but doesn't say whether it finds parts of names too
        Ok(self.list("/v2/spaces/keys", "keys").await?.into_iter().filter(|k| k["name"] == name).collect())
    }

    async fn create_key(&self, name: &str, grants: Value) -> Result<(String, String)> {
        let made = self.http.post("/v2/spaces/keys", &json!({ "name": name, "grants": grants })).await?;
        let key = &made["key"];
        match (key["access_key"].as_str(), key["secret_key"].as_str()) {
            (Some(a), Some(s)) => Ok((a.to_owned(), s.to_owned())),
            _ => Err(format!("{TITLE} made a key without saying what it is")),
        }
    }

    async fn delete_keys(&self, keys: &[Value]) -> Result<()> {
        for k in keys {
            self.http.delete(&format!("/v2/spaces/keys/{}", text(&k["access_key"])), None).await?;
        }
        Ok(())
    }

    /// What a key may do can't be changed, so there is a new one. It comes first: without any, the bucket would not be found again.
    async fn replace_keys(&self, bucket: &str, grants: Value) -> Result<(String, String)> {
        let old = self.keys(bucket).await?;
        let new = self.create_key(bucket, grants).await?;
        self.delete_keys(&old).await?;
        Ok(new)
    }
}

#[async_trait]
impl Provider for DigitalOcean {
    fn title(&self) -> &'static str {
        TITLE
    }

    fn default_size(&self) -> &'static str {
        "s-2vcpu-4gb"
    }

    /// From the pages with prices, on 2027-01-01. The load balancer is the dearer of two kinds.
    fn prices(&self) -> Option<Prices> {
        Some(Prices { currency: "$", control_plane: 40.0, load_balancer: 15.0, disk_gb: 0.10, storage: 5.0 })
    }

    async fn owner(&self) -> Result<String> {
        let a = self.http.get("/v2/account").await?;
        // the same for everybody in the team
        let id = a["account"]["team"]["uuid"].as_str().or(a["account"]["uuid"].as_str());
        id.filter(|i| !i.is_empty()).map(str::to_owned).ok_or_else(|| format!("{TITLE} doesn't say whose token this is"))
    }

    async fn offers(&self) -> Result<Offers> {
        let options = self.http.get("/v2/kubernetes/options").await?;
        let slugs = |k: &str| options["options"][k].as_array().into_iter().flatten().filter_map(|v| v["slug"].as_str().map(str::to_owned)).collect::<Vec<_>>();
        let regions = slugs("regions");
        if !regions.contains(&self.region) {
            return Err(format!("{TITLE} has no Kubernetes in the region `{}`; it has: {}", self.region, regions.join(", ")));
        }
        let usable = slugs("sizes");
        let sizes = self.list("/v2/sizes", "sizes").await?;
        let here = |s: &&Value| s["available"] != false && s["regions"].as_array().is_some_and(|r| r.iter().any(|r| *r == *self.region));
        let sizes = sizes.iter().filter(here).filter(|s| usable.iter().any(|u| s["slug"] == **u));
        let size = |s: &Value| Size { name: text(&s["slug"]), memory_gb: s["memory"].as_f64().unwrap_or(0.0) / 1024.0, per_month: s["price_monthly"].as_f64() };
        Ok(Offers { zones: Vec::new(), versions: slugs("versions"), sizes: sizes.map(size).collect() })
    }

    async fn find(&self, name: &str) -> Result<Option<Found>> {
        let all = self.list(CLUSTERS, "kubernetes_clusters").await?;
        let mut same = all.iter().filter(|c| c["name"] == name && c["status"]["state"] != "deleted");
        let one = same.next();
        if same.next().is_some() {
            return Err(format!("{TITLE} has several clusters with the name `{name}`; delete the one that isn't needed in its control panel"));
        }
        if let Some(c) = one.filter(|c| c["region"] != *self.region) {
            return Err(format!("the cluster `{name}` is in the region {}, and a cluster can't move to another one", text(&c["region"])));
        }
        Ok(one.map(found))
    }

    async fn create(&self, c: &Wanted) -> Result<()> {
        let pools: Vec<Value> = c.pools.iter().map(|p| pool_body(p, p.min)).collect();
        // `ha` is said in any case, because what it means to leave it out depends on the version
        let body = json!({
            "name": c.name, "region": self.region, "version": c.version, "ha": c.ha, "node_pools": pools,
            "auto_upgrade": true, "surge_upgrade": true, "tags": ["rondine"],
        });
        self.http.post(CLUSTERS, &body).await.map(drop)
    }

    async fn upgrade(&self, c: &Found, version: &str) -> Result<()> {
        self.http.post(&format!("{CLUSTERS}/{}/upgrade", c.id), &json!({ "version": version })).await.map(drop)
    }

    async fn make_ha(&self, c: &Found) -> Result<()> {
        // the request needs the name too
        self.http.put(&format!("{CLUSTERS}/{}", c.id), &json!({ "name": c.name, "ha": true })).await.map(drop)
    }

    async fn add_pool(&self, c: &Found, p: &Pool) -> Result<()> {
        self.http.post(&format!("{CLUSTERS}/{}/node_pools", c.id), &pool_body(p, p.min)).await.map(drop)
    }

    async fn resize_pool(&self, c: &Found, have: &FoundPool, p: &Pool) -> Result<()> {
        let path = format!("{CLUSTERS}/{}/node_pools/{}", c.id, have.id);
        let now = self.http.get(&path).await?;
        let now = &now["node_pool"];
        let mut body = pool_body(p, number(&now["count"]).clamp(p.min, p.max));
        if let Some(b) = body.as_object_mut() {
            b.remove("size");
            // what somebody has added there stays
            for k in ["labels", "taints", "tags"] {
                if !now[k].is_null() {
                    b.insert(k.to_owned(), now[k].clone());
                }
            }
        }
        self.http.put(&path, &body).await.map(drop)
    }

    async fn delete_pool(&self, c: &Found, p: &FoundPool) -> Result<()> {
        self.http.delete(&format!("{CLUSTERS}/{}/node_pools/{}", c.id, p.id), None).await
    }

    async fn kubeconfig(&self, c: &Found) -> Result<String> {
        let v = self.http.get(&format!("{CLUSTERS}/{}/kubeconfig?expiry_seconds={KUBECONFIG_SECONDS}", c.id)).await?;
        v.as_str().map(str::to_owned).ok_or_else(|| format!("{TITLE} gave no kubeconfig"))
    }

    async fn leftovers(&self, c: &Found) -> Result<Vec<Leftover>> {
        let v = self.http.find(&format!("{CLUSTERS}/{}/destroy_with_associated_resources", c.id)).await?.unwrap_or_default();
        let kinds = [("load_balancers", "load balancer"), ("volumes", "disk"), ("volume_snapshots", "snapshot of a disk")];
        Ok(kinds.iter().flat_map(|(k, kind)| v[*k].as_array().into_iter().flatten().map(|r| Leftover { kind, id: text(&r["id"]), name: text(&r["name"]) })).collect())
    }

    async fn delete(&self, c: &Found, leftovers: &[Leftover]) -> Result<()> {
        let ids = |kind: &str| leftovers.iter().filter(|l| l.kind == kind).map(|l| l.id.as_str()).collect::<Vec<_>>();
        let body = json!({ "load_balancers": ids("load balancer"), "volumes": ids("disk"), "volume_snapshots": ids("snapshot of a disk") });
        self.http.delete(&format!("{CLUSTERS}/{}/destroy_with_associated_resources/selective", c.id), Some(&body)).await
    }

    fn backups_region(&self) -> String {
        // a region without Spaces, such as nyc1, has a neighbour in the same city
        let city = self.region.trim_end_matches(|c: char| c.is_ascii_digit());
        let near = SPACES.iter().find(|(r, _)| *r == self.region).or_else(|| SPACES.iter().find(|(r, _)| r.starts_with(city)));
        near.map_or("nyc3", |(_, other)| other).to_owned()
    }

    fn storage(&self, region: &str) -> Result<(String, String)> {
        if !SPACES.iter().any(|(r, _)| *r == region) {
            return Err(format!("{TITLE} has no Spaces in the region `{region}`; it has them in {}", SPACES.map(|(r, _)| r).join(", ")));
        }
        Ok((self.s3.clone().unwrap_or_else(|| format!("https://{region}.digitaloceanspaces.com")), region.to_owned()))
    }

    fn reach(&self) -> Option<String> {
        None
    }

    async fn holders(&self, prefix: &str) -> Result<Vec<Holder>> {
        let mut out: Vec<Holder> = Vec::new();
        for k in self.list("/v2/spaces/keys", "keys").await?.iter().filter(|k| k["name"].as_str().is_some_and(|n| n.starts_with(prefix))) {
            let bucket = text(&k["name"]);
            let works = k["grants"].as_array().is_some_and(|g| g.iter().any(|g| g["bucket"] == *bucket));
            let key = works.then(|| text(&k["access_key"]));
            match out.iter_mut().find(|h| h.bucket == bucket) {
                Some(h) => h.keys.extend(key),
                None => out.push(Holder { bucket, keys: key.into_iter().collect() }),
            }
        }
        Ok(out)
    }

    async fn hold(&self, bucket: &str) -> Result<()> {
        if self.keys(bucket).await?.is_empty() {
            self.create_key(bucket, json!([])).await?;
        }
        Ok(())
    }

    async fn admin(&self, bucket: &str) -> Result<(String, String)> {
        self.drop_admin(bucket).await?;
        self.create_key(&admin_name(bucket), json!([{ "bucket": "", "permission": "fullaccess" }])).await
    }

    async fn drop_admin(&self, bucket: &str) -> Result<()> {
        self.delete_keys(&self.keys(&admin_name(bucket)).await?).await
    }

    async fn new_key(&self, bucket: &str) -> Result<(String, String)> {
        self.replace_keys(bucket, json!([{ "bucket": bucket, "permission": "readwrite" }])).await
    }

    async fn revoke(&self, bucket: &str) -> Result<()> {
        self.replace_keys(bucket, json!([])).await.map(drop)
    }

    async fn forget(&self, bucket: &str) -> Result<()> {
        self.delete_keys(&self.keys(bucket).await?).await
    }
}

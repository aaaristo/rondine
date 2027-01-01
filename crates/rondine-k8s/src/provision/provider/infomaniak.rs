//! [Infomaniak](https://developer.infomaniak.com/docs/api): its managed Kubernetes, and its object storage on Ceph.

use super::super::{On, Result};
use super::http::Http;
use super::{Endpoints, Found, FoundPool, Holder, Leftover, Offers, Pool, Prices, Provider, Size, State, Wanted};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::time::Duration;

pub(super) const TITLE: &str = "Infomaniak";
const API: &str = "https://api.infomaniak.com";
/// The control plane with its own machines and a highly available database, and the one shared with other customers.
const HA: &str = "dedicated_4";
const SHARED: &str = "shared";
/// The regions of the clusters, and those of the storage in the same place.
const REGIONS: [(&str, &str); 2] = [("dc3-a", "gva1"), ("dc4-a", "gva2")];

pub(super) struct Infomaniak {
    http: Http,
    region: String,
    /// The path of the project.
    project: String,
    project_name: String,
    s3: Option<String>,
    poll: Duration,
}

/// The error, with those of single fields.
fn explain(body: &Value) -> Option<String> {
    fn one(e: &Value) -> Option<String> {
        let mut out = e["description"].as_str().or(e["code"].as_str())?.to_owned();
        if let Some(a) = e["context"]["attribute"].as_str() {
            out = format!("{a}: {out}");
        }
        let more: Vec<String> = e["errors"].as_array().into_iter().flatten().filter_map(one).collect();
        Some(if more.is_empty() { out } else { format!("{out} ({})", more.join("; ")) })
    }
    one(&body["error"])
}

fn text(v: &Value) -> String {
    v.as_str().unwrap_or_default().to_owned()
}

/// Identifiers are numbers.
fn id(v: &Value) -> String {
    v.as_u64().map(|n| n.to_string()).unwrap_or_else(|| text(v))
}

fn number(v: &Value) -> u32 {
    v.as_u64().and_then(|n| n.try_into().ok()).unwrap_or(0)
}

fn state(v: &Value, errors: &Value) -> State {
    match v["status"].as_str().unwrap_or("Unknown") {
        "Active" | "ScalingDown" | "ScalingUp" => State::Ready,
        "Creating" | "Updating" | "Unknown" => State::Busy,
        "Deleting" => State::Deleting,
        other => {
            let why: Vec<&str> = errors.as_array().into_iter().flatten().filter_map(Value::as_str).collect();
            State::Broken(format!("{other} {}", why.join("; ")).trim().to_owned())
        }
    }
}

fn pool(p: &Value) -> FoundPool {
    let min = number(&p["minimum_instances"]);
    FoundPool {
        id: id(&p["instance_pool_id"]),
        pool: Pool { name: text(&p["name"]), zone: p["availability_zone"].as_str().map(str::to_owned), size: text(&p["flavor"]), min, max: number(&p["maximum_instances"]).max(min) },
        state: state(p, &p["error_messages"]),
    }
}

/// A password that nobody needs: only the keys of the user are used.
fn password() -> Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes).map_err(|e| e.to_string())?;
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    Ok(format!("{hex}-Aa1"))
}

impl Infomaniak {
    /// Looks for the project. Its name isn't needed if the token leads to only one.
    pub(super) async fn connect(on: &On, token: &str, endpoints: &Endpoints) -> Result<Infomaniak> {
        let http = Http::new(endpoints.api.as_deref().unwrap_or(API), token, TITLE, explain, endpoints.poll)?;
        let mut found = Vec::new();
        for account in list(&http, "/1/accounts").await? {
            for cloud in list(&http, &format!("/1/public_clouds?account_id={}", id(&account["id"]))).await? {
                let path = format!("/1/public_clouds/{}/projects", id(&cloud["id"]));
                for p in list(&http, &path).await? {
                    found.push((format!("{path}/{}", id(&p["public_cloud_project_id"])), text(&p["name"]), text(&p["open_stack_name"])));
                }
            }
        }
        let all: Vec<String> = found.iter().map(|(_, name, code)| format!("{name} ({code})")).collect();
        let all = all.join(", ");
        if let Some(wanted) = &on.project {
            found.retain(|(_, name, code)| name == wanted || code == wanted);
        }
        let (project, project_name, _) = match (found.len(), &on.project) {
            (1, _) => found.remove(0),
            (0, Some(p)) => return Err(format!("your token leads to no project `{p}` at {TITLE}; it leads to: {}", if all.is_empty() { "none" } else { &all })),
            (0, None) => return Err(format!("your token leads to no Public Cloud project at {TITLE}. Create one at https://manager.infomaniak.com, and give the token the scopes `accounts` and `public_cloud`")),
            (_, Some(p)) => return Err(format!("{TITLE} has several projects `{p}`; use the code of one of them: {all}")),
            (_, None) => return Err(format!("your token leads to several projects at {TITLE}; choose one with `infomaniak(..).project(..)`: {all}")),
        };
        Ok(Infomaniak { http, region: on.region.clone(), project, project_name, s3: endpoints.s3.clone(), poll: endpoints.poll.unwrap_or(Duration::from_secs(2)) })
    }

    fn kaas(&self, c: &Found) -> String {
        format!("{}/kaas/{}", self.project, c.id)
    }

    /// The users whose description is the name of a bucket.
    async fn users(&self, wanted: impl Fn(&str) -> bool) -> Result<Vec<Value>> {
        let all = list(&self.http, &format!("{}/users", self.project)).await?;
        Ok(all.into_iter().filter(|u| u["status"] != "deleting" && u["description"].as_str().is_some_and(&wanted)).collect())
    }

    async fn credentials(&self) -> Result<Vec<Value>> {
        list(&self.http, &format!("{}/credentials", self.project)).await
    }

    /// The user for a bucket, who is made if there is none.
    async fn user(&self, bucket: &str) -> Result<Value> {
        if self.users(|d| d == bucket).await?.is_empty() {
            self.http.post(&format!("{}/users", self.project), &json!({ "description": bucket, "password": password()? })).await?;
        }
        // it is there some time after it was ordered
        for _ in 0..150 {
            if let Some(u) = self.users(|d| d == bucket).await?.into_iter().next() {
                match u["status"].as_str().unwrap_or_default() {
                    "ok" => return Ok(u),
                    "creating" | "updating" => {}
                    other => return Err(format!("the user `{bucket}` at {TITLE} is in the state `{other}`")),
                }
            }
            tokio::time::sleep(self.poll).await;
        }
        Err(format!("{TITLE} hasn't created the user `{bucket}` after 5 minutes"))
    }

    async fn delete_credentials(&self, users: &[Value], except: &str) -> Result<()> {
        for c in self.credentials().await? {
            if c["access"] != except && users.iter().any(|u| u["open_stack_name"] == c["user"]) {
                self.http.delete(&format!("{}/credentials/{}", self.project, text(&c["access"])), None).await?;
            }
        }
        Ok(())
    }
}

/// All pages of a list. Those without pages come whole, whatever is asked for.
async fn list(http: &Http, path: &str) -> Result<Vec<Value>> {
    let mut out = Vec::new();
    for page in 1u64.. {
        let sign = if path.contains('?') { '&' } else { '?' };
        let mut v = http.get(&format!("{path}{sign}page={page}&per_page=100")).await?;
        if let Value::Array(items) = v["data"].take() {
            out.extend(items);
        }
        if v["pages"].as_u64().unwrap_or(1) <= page {
            break;
        }
    }
    Ok(out)
}

#[async_trait]
impl Provider for Infomaniak {
    fn title(&self) -> &'static str {
        TITLE
    }

    fn default_size(&self) -> &'static str {
        "a2-ram4-disk50-perf1"
    }

    /// The API has them, but its documentation doesn't say in which form.
    fn prices(&self) -> Option<Prices> {
        None
    }

    async fn owner(&self) -> Result<String> {
        Ok(self.project.clone())
    }

    async fn offers(&self) -> Result<Offers> {
        let names = |v: &Value| v["data"].as_array().into_iter().flatten().filter_map(|v| v.as_str().map(str::to_owned)).collect::<Vec<_>>();
        let regions = names(&self.http.get("/1/public_clouds/kaas/regions").await?);
        if !regions.contains(&self.region) {
            return Err(format!("{TITLE} has no Kubernetes in the region `{}`; it has: {}", self.region, regions.join(", ")));
        }
        let zones = names(&self.http.get(&format!("/1/public_clouds/kaas/availability_zones?region={}", self.region)).await?);
        let versions = names(&self.http.get("/1/public_clouds/kaas/versions").await?);
        let flavors = list(&self.http, &format!("{}/kaas/flavors?region={}", self.project, self.region)).await?;
        // the example in the documentation has a string where its description says boolean
        let sizes = flavors.iter().filter(|f| f["is_available"] != false && f["is_available"] != "false");
        Ok(Offers { zones, versions, sizes: sizes.map(|f| Size { name: text(&f["name"]), memory_gb: f["ram"].as_f64().unwrap_or(0.0), per_month: None }).collect() })
    }

    async fn find(&self, name: &str) -> Result<Option<Found>> {
        let all = list(&self.http, &format!("{}/kaas", self.project)).await?;
        let mut same = all.iter().filter(|c| c["name"] == name);
        let Some(one) = same.next() else { return Ok(None) };
        if same.next().is_some() {
            return Err(format!("the project `{}` at {TITLE} has several clusters with the name `{name}`; delete the one that isn't needed in the Manager", self.project_name));
        }
        if one["region"] != *self.region {
            return Err(format!("the cluster `{name}` is in the region {}, and a cluster can't move to another one", text(&one["region"])));
        }
        let path = format!("{}/kaas/{}", self.project, id(&one["kaas_id"]));
        // the list may leave out the kind of control plane
        let Some(c) = self.http.find(&format!("{path}?with=packs")).await? else { return Ok(None) };
        let c = &c["data"];
        let pools = list(&self.http, &format!("{path}/instance_pools")).await?;
        Ok(Some(Found { id: id(&one["kaas_id"]), name: name.to_owned(), state: state(c, &Value::Null), version: text(&c["kubernetes_version"]), ha: c["pack"]["name"] != SHARED, pools: pools.iter().map(pool).collect() }))
    }

    async fn create(&self, c: &Wanted) -> Result<()> {
        let packs = self.http.get("/1/public_clouds/kaas/packs").await?;
        let name = if c.ha { HA } else { SHARED };
        let pack = packs["data"].as_array().into_iter().flatten().find(|p| p["name"] == name).ok_or_else(|| format!("{TITLE} no longer offers the control plane `{name}`"))?;
        // one cluster takes no pools along: they are added once it is there
        let body = json!({ "name": c.name, "region": self.region, "kubernetes_version": c.version, "kaas_pack_id": pack["kaas_pack_id"] });
        self.http.post(&format!("{}/kaas", self.project), &body).await.map(drop)
    }

    async fn upgrade(&self, c: &Found, version: &str) -> Result<()> {
        self.http.patch(&self.kaas(c), &json!({ "kubernetes_version": version })).await.map(drop)
    }

    async fn make_ha(&self, _: &Found) -> Result<()> {
        Err(format!("the control plane of a cluster can't be changed at {TITLE}. Keep `.single_control_plane()`, or create a second cluster and move the apps"))
    }

    async fn add_pool(&self, c: &Found, p: &Pool) -> Result<()> {
        let body = json!({ "name": p.name, "flavor": p.size, "availability_zone": p.zone, "minimum_instances": p.min, "maximum_instances": p.max });
        self.http.post(&format!("{}/instance_pools", self.kaas(c)), &body).await.map(drop)
    }

    async fn resize_pool(&self, c: &Found, have: &FoundPool, p: &Pool) -> Result<()> {
        let body = json!({ "name": p.name, "minimum_instances": p.min, "maximum_instances": p.max });
        self.http.patch(&format!("{}/instance_pools/{}", self.kaas(c), have.id), &body).await.map(drop)
    }

    async fn delete_pool(&self, c: &Found, p: &FoundPool) -> Result<()> {
        self.http.delete(&format!("{}/instance_pools/{}", self.kaas(c), p.id), None).await
    }

    async fn kubeconfig(&self, c: &Found) -> Result<String> {
        let v = self.http.get(&format!("{}/kube_config", self.kaas(c))).await?;
        v["data"].as_str().map(str::to_owned).ok_or_else(|| format!("{TITLE} gave no kubeconfig"))
    }

    /// The API has no list of them.
    async fn leftovers(&self, _: &Found) -> Result<Vec<Leftover>> {
        Ok(Vec::new())
    }

    async fn delete(&self, c: &Found, _: &[Leftover]) -> Result<()> {
        self.http.delete(&self.kaas(c), None).await
    }

    fn backups_region(&self) -> String {
        REGIONS.iter().find(|(r, _)| *r != self.region).map_or("gva1", |(_, s)| s).to_owned()
    }

    fn storage(&self, region: &str) -> Result<(String, String)> {
        if !REGIONS.iter().any(|(_, s)| *s == region) {
            return Err(format!("{TITLE} has no storage in the region `{region}`; it has it in {}", REGIONS.map(|(_, s)| s).join(", ")));
        }
        Ok((self.s3.clone().unwrap_or_else(|| format!("https://s3.{region}.infomaniak.cloud")), region.to_owned()))
    }

    fn reach(&self) -> Option<String> {
        Some(format!("every bucket of the project `{}`, because {TITLE} can't limit a key", self.project_name))
    }

    async fn holders(&self, prefix: &str) -> Result<Vec<Holder>> {
        let users = self.users(|d| d.starts_with(prefix)).await?;
        if users.is_empty() {
            return Ok(Vec::new());
        }
        let credentials = self.credentials().await?;
        let keys = |u: &Value| credentials.iter().filter(|c| c["user"] == u["open_stack_name"]).map(|c| text(&c["access"])).collect();
        Ok(users.iter().map(|u| Holder { bucket: text(&u["description"]), keys: keys(u) }).collect())
    }

    async fn hold(&self, bucket: &str) -> Result<()> {
        self.user(bucket).await.map(drop)
    }

    /// Every key of a project can do everything with its buckets.
    async fn admin(&self, bucket: &str) -> Result<(String, String)> {
        self.new_key(bucket).await
    }

    async fn drop_admin(&self, _: &str) -> Result<()> {
        Ok(())
    }

    async fn new_key(&self, bucket: &str) -> Result<(String, String)> {
        let user = self.user(bucket).await?;
        let made = self.http.post(&format!("{}/credentials", self.project), &json!({ "user_id": user["public_cloud_user_id"] })).await?;
        let (Some(access), Some(secret)) = (made["data"]["access"].as_str(), made["data"]["secret"].as_str()) else {
            return Err(format!("{TITLE} made a key without saying what it is"));
        };
        self.delete_credentials(&[user], access).await?;
        Ok((access.to_owned(), secret.to_owned()))
    }

    async fn revoke(&self, bucket: &str) -> Result<()> {
        self.delete_credentials(&self.users(|d| d == bucket).await?, "").await
    }

    async fn forget(&self, bucket: &str) -> Result<()> {
        let users = self.users(|d| d == bucket).await?;
        self.delete_credentials(&users, "").await?;
        for u in &users {
            self.http.delete(&format!("{}/users/{}", self.project, id(&u["public_cloud_user_id"])), None).await?;
        }
        Ok(())
    }
}

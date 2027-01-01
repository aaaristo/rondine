use super::{fields, Answer, Fake, State};
use hyper::Method;
use serde_json::{json, Value};
use std::collections::BTreeMap;

const VERSIONS: [&str; 5] = ["1.37.1-do.0", "1.37.0-do.2", "1.36.5-do.3", "1.35.9-do.3", "1.34.12-do.3"];
const SIZES: [(&str, u64, f64, &str); 4] = [("s-1vcpu-2gb", 2048, 12.0, "fra1"), ("s-2vcpu-4gb", 4096, 24.0, "fra1"), ("s-4vcpu-8gb", 8192, 48.0, "fra1"), ("m-big", 65536, 400.0, "nyc3")];

fn error(status: u16, id: &str, message: &str) -> Answer {
    (status, json!({ "id": id, "message": message }))
}

fn bad(why: impl std::fmt::Display) -> Answer {
    error(422, "unprocessable_entity", &why.to_string())
}

fn minor(version: &str) -> u32 {
    version.split('.').nth(1).unwrap().parse().unwrap()
}

/// As the API keeps a pool. The numbers for scaling are 0 without it.
fn pool(s: &mut State, p: &Value, size: Option<&Value>) -> Result<Value, String> {
    let scales = p["auto_scale"] == true;
    let count = p["count"].as_u64().filter(|c| *c > 0).ok_or("count must be at least 1")?;
    let (min, max) = (p["min_nodes"].as_u64().unwrap_or(0), p["max_nodes"].as_u64().unwrap_or(0));
    if scales && !(min >= 1 && min <= count && count <= max) {
        return Err("count must be between min_nodes and max_nodes".into());
    }
    let size = size.unwrap_or(&p["size"]);
    if !SIZES.iter().any(|(slug, ..)| size == slug) {
        return Err(format!("invalid size {size}"));
    }
    let (min, max) = if scales { (min, max) } else { (0, 0) };
    Ok(json!({ "id": format!("pool-{}", s.id()), "name": p["name"], "size": size, "count": count, "auto_scale": scales, "min_nodes": min, "max_nodes": max, "labels": p["labels"], "taints": p["taints"], "tags": ["k8s", "k8s-worker"] }))
}

const POOL: [&str; 9] = ["*name", "*size", "*count", "auto_scale", "min_nodes", "max_nodes", "labels", "taints", "tags"];

impl Fake {
    fn machines_of(&self, c: &Value) {
        if let Some(m) = &self.machines {
            for p in c["node_pools"].as_array().unwrap() {
                m.set(p["name"].as_str().unwrap(), None, p["count"].as_u64().unwrap());
            }
        }
    }

    pub(super) fn digitalocean(&self, method: &Method, path: &[&str], query: &BTreeMap<&str, &str>, body: &Value, allowed: bool) -> Answer {
        if !allowed {
            return error(401, "unauthorized", "Unable to authenticate you");
        }
        let gone = || error(404, "not_found", "The resource you were accessing could not be found.");
        let mut s = self.state.lock().unwrap();
        let page = |key: &str, all: &[Value]| {
            let (per, page) = (query["per_page"].parse::<usize>().unwrap(), query["page"].parse::<usize>().unwrap());
            assert!(per <= 200, "the API allows 200 per page");
            // small pages, so that somebody has to ask for the next one
            let per = per.min(3);
            let items: Vec<Value> = all.iter().skip((page - 1) * per).take(per).cloned().collect();
            let links = if page * per < all.len() { json!({ "pages": { "next": "https://api.digitalocean.com/next" } }) } else { json!({}) };
            (200, json!({ key: if all.is_empty() { Value::Null } else { json!(items) }, "links": links, "meta": { "total": all.len() } }))
        };
        match (method.as_str(), path) {
            ("GET", ["account"]) => (200, json!({ "account": { "uuid": "a-person", "team": { "uuid": "a-team", "name": "My Team" } } })),
            ("GET", ["sizes"]) => {
                let all: Vec<Value> = SIZES.iter().map(|(slug, memory, price, region)| json!({ "slug": slug, "memory": memory, "price_monthly": price, "regions": [region], "available": true })).collect();
                page("sizes", &all)
            }
            ("GET", ["kubernetes", "options"]) => {
                let sizes: Vec<Value> = SIZES.iter().map(|(slug, ..)| json!({ "name": slug, "slug": slug })).collect();
                let versions: Vec<Value> = VERSIONS.iter().map(|v| json!({ "slug": v, "kubernetes_version": v.split('-').next() })).collect();
                (200, json!({ "options": { "regions": [{ "name": "Frankfurt 1", "slug": "fra1" }, { "name": "New York 1", "slug": "nyc1" }], "versions": versions, "sizes": sizes } }))
            }
            ("GET", ["kubernetes", "clusters"]) => {
                for c in &mut s.clusters {
                    let left = c["left"].as_u64().unwrap_or(0);
                    c["left"] = json!(left.saturating_sub(1));
                    if left == 1 {
                        if c["status"]["state"] == "deleting" {
                            c["status"] = json!({ "state": "deleted" });
                        } else {
                            c["status"] = json!({ "state": "running" });
                            if let Some(v) = c["next"].as_str().map(str::to_owned) {
                                c["version"] = json!(v);
                            }
                        }
                    }
                }
                let out = page("kubernetes_clusters", &s.clusters);
                s.clusters.retain(|c| c["status"]["state"] != "deleted");
                out
            }
            ("POST", ["kubernetes", "clusters"]) => {
                if let Err(e) = fields(body, &["*name", "*region", "*version", "*node_pools", "ha", "auto_upgrade", "surge_upgrade", "tags", "vpc_uuid", "maintenance_policy"]) {
                    return bad(e);
                }
                if !VERSIONS.iter().any(|v| body["version"] == *v) {
                    return bad("invalid version slug");
                }
                let mut pools = Vec::new();
                for p in body["node_pools"].as_array().unwrap() {
                    match fields(p, &POOL).and_then(|()| pool(&mut s, p, None)) {
                        Ok(p) => pools.push(p),
                        Err(e) => return bad(e),
                    }
                }
                if pools.is_empty() {
                    return bad("a cluster needs a node pool");
                }
                let id = format!("cluster-{}", s.id());
                let ha = body["ha"].as_bool().unwrap_or(minor(body["version"].as_str().unwrap()) >= 36);
                let slow = s.slow + 1;
                let c = json!({ "id": id, "name": body["name"], "region": body["region"], "version": body["version"], "ha": ha, "node_pools": pools, "status": { "state": "provisioning", "message": "provisioning" }, "left": slow, "tags": body["tags"] });
                s.clusters.push(c.clone());
                drop(s);
                self.machines_of(&c);
                (201, json!({ "kubernetes_cluster": c }))
            }
            (_, ["kubernetes", "clusters", id, rest @ ..]) => {
                let Some(i) = s.clusters.iter().position(|c| c["id"] == *id) else { return gone() };
                match (method.as_str(), rest) {
                    ("PUT", []) => {
                        if let Err(e) = fields(body, &["*name", "ha", "tags", "auto_upgrade", "surge_upgrade", "maintenance_policy"]) {
                            return bad(e);
                        }
                        if body["ha"] == false && s.clusters[i]["ha"] == true {
                            return bad("high availability cannot be disabled");
                        }
                        s.clusters[i]["ha"] = body["ha"].clone();
                        (202, json!({ "kubernetes_cluster": s.clusters[i] }))
                    }
                    ("POST", ["upgrade"]) => {
                        let (have, next) = (s.clusters[i]["version"].as_str().unwrap().to_owned(), body["version"].as_str().unwrap_or_default());
                        if !VERSIONS.contains(&next) || minor(next) > minor(&have) + 1 || next <= have.as_str() {
                            return bad(format!("{have} can't be upgraded to {next}"));
                        }
                        let slow = s.slow + 1;
                        let c = &mut s.clusters[i];
                        (c["next"], c["left"], c["status"]) = (json!(next), json!(slow), json!({ "state": "upgrading" }));
                        (202, Value::Null)
                    }
                    ("GET", ["kubeconfig"]) => {
                        assert!(query["expiry_seconds"].parse::<u32>().is_ok());
                        if s.clusters[i]["status"]["state"] == "provisioning" {
                            return error(412, "precondition_failed", "the cluster is not ready");
                        }
                        drop(s);
                        (200, json!(self.machines.as_ref().map_or_else(|| "apiVersion: v1\nkind: Config\n".to_owned(), |m| m.kubeconfig())))
                    }
                    ("POST", ["node_pools"]) => match fields(body, &POOL).and_then(|()| pool(&mut s, body, None)) {
                        Ok(p) => {
                            s.clusters[i]["node_pools"].as_array_mut().unwrap().push(p.clone());
                            let c = s.clusters[i].clone();
                            drop(s);
                            self.machines_of(&c);
                            (201, json!({ "node_pool": p }))
                        }
                        Err(e) => bad(e),
                    },
                    (_, ["node_pools", pool_id]) => {
                        let Some(n) = s.clusters[i]["node_pools"].as_array().unwrap().iter().position(|p| p["id"] == *pool_id) else { return gone() };
                        let have = s.clusters[i]["node_pools"][n].clone();
                        match method.as_str() {
                            "GET" => (200, json!({ "node_pool": have })),
                            "PUT" => {
                                // no `size`: it can't be changed
                                let known = ["*name", "*count", "auto_scale", "min_nodes", "max_nodes", "labels", "taints", "tags"];
                                match fields(body, &known).and_then(|()| pool(&mut s, body, Some(&have["size"]))) {
                                    Ok(mut p) => {
                                        p["id"] = have["id"].clone();
                                        s.clusters[i]["node_pools"][n] = p.clone();
                                        (202, json!({ "node_pool": p }))
                                    }
                                    Err(e) => bad(e),
                                }
                            }
                            "DELETE" => {
                                s.clusters[i]["node_pools"].as_array_mut().unwrap().remove(n);
                                drop(s);
                                if let Some(m) = &self.machines {
                                    m.set(have["name"].as_str().unwrap(), None, 0);
                                }
                                (204, Value::Null)
                            }
                            _ => error(405, "method_not_allowed", ""),
                        }
                    }
                    ("GET", ["destroy_with_associated_resources"]) => {
                        let list = |all: &std::collections::BTreeSet<String>| all.iter().map(|n| json!({ "id": format!("id-{n}"), "name": n })).collect::<Vec<_>>();
                        (200, json!({ "load_balancers": list(&s.balancers), "volumes": list(&s.disks), "volume_snapshots": [] }))
                    }
                    ("DELETE", ["destroy_with_associated_resources", "selective"]) => {
                        if let Err(e) = fields(body, &["load_balancers", "volumes", "volume_snapshots"]) {
                            return bad(e);
                        }
                        let named = |k: &str, n: &String| body[k].as_array().is_some_and(|a| a.iter().any(|x| *x == format!("id-{n}")));
                        s.balancers.retain(|n| !named("load_balancers", n));
                        s.disks.retain(|n| !named("volumes", n));
                        let slow = s.slow + 1;
                        let c = &mut s.clusters[i];
                        (c["left"], c["status"]) = (json!(slow), json!({ "state": "deleting" }));
                        (204, Value::Null)
                    }
                    _ => gone(),
                }
            }
            ("GET", ["spaces", "keys"]) => {
                let all: Vec<Value> = s.keys.iter().map(|k| json!({ "name": k["name"], "access_key": k["access_key"], "grants": k["grants"] })).collect();
                page("keys", &all)
            }
            ("POST", ["spaces", "keys"]) => {
                if let Err(e) = fields(body, &["*name", "grants"]) {
                    return error(400, "bad_request", &e);
                }
                if !body["name"].as_str().unwrap().chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '.') {
                    return error(400, "bad_request", "a name has alphanumeric characters, dashes and periods");
                }
                for g in body["grants"].as_array().into_iter().flatten() {
                    let (bucket, permission) = (g["bucket"].as_str().unwrap(), g["permission"].as_str().unwrap());
                    let fine = if permission == "fullaccess" { bucket.is_empty() } else { ["read", "readwrite"].contains(&permission) && s.buckets.contains_key(bucket) };
                    if !fine {
                        return error(400, "bad_request", "invalid grant");
                    }
                }
                let access = format!("DO{}", s.id());
                let key = json!({ "name": body["name"], "access_key": access, "secret_key": format!("secret-{access}"), "grants": body["grants"] });
                s.keys.push(key.clone());
                // it takes a moment until the storage knows the key
                s.unknown.insert(access, 2);
                (201, json!({ "key": key }))
            }
            ("DELETE", ["spaces", "keys", access]) => {
                let before = s.keys.len();
                s.keys.retain(|k| k["access_key"] != *access);
                if s.keys.len() < before { (204, Value::Null) } else { gone() }
            }
            _ => gone(),
        }
    }
}

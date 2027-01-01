use super::{fields, Answer, Fake};
use hyper::Method;
use serde_json::{json, Value};
use std::collections::BTreeMap;

const VERSIONS: [&str; 4] = ["1.34", "1.35", "1.36", "1.37"];
const ZONES: [&str; 4] = ["az-1", "az-2", "az-3", "az-4"];
const FLAVORS: [(&str, u64, bool); 4] = [("a1-ram2-disk20-perf1", 2, true), ("a2-ram4-disk50-perf1", 4, true), ("a4-ram8-disk50-perf1", 8, true), ("a8-ram16-gone", 16, false)];
pub const PROJECT: &str = "25454";

fn error(status: u16, code: &str, description: &str) -> Answer {
    (status, json!({ "result": "error", "error": { "code": code, "description": description } }))
}

fn bad(why: impl std::fmt::Display) -> Answer {
    // as the provider's own client reads it
    (422, json!({ "result": "error", "error": { "code": "validation_failed", "description": "Validation failed", "errors": [{ "code": "validation", "description": why.to_string(), "context": { "attribute": "body" } }] } }))
}

fn done(status: u16, data: Value) -> Answer {
    (status, json!({ "result": "success", "data": data }))
}

fn numbers(body: &Value, have: Option<&Value>) -> Result<(u64, u64), String> {
    let n = |k: &str| body[k].as_u64().or_else(|| have.and_then(|h| h[k].as_u64()));
    let min = n("minimum_instances").ok_or("minimum_instances is missing")?;
    let max = n("maximum_instances").unwrap_or(min);
    if min < 1 || max > 1000 || max < min {
        return Err(format!("{min} to {max} instances"));
    }
    Ok((min, max))
}

fn short(name: &Value) -> Result<(), String> {
    if name.as_str().is_some_and(|n| n.len() > 40) { Err("name has more than 40 characters".into()) } else { Ok(()) }
}

impl Fake {
    pub(super) fn infomaniak(&self, method: &Method, path: &[&str], query: &BTreeMap<&str, &str>, body: &Value, allowed: bool) -> Answer {
        if !allowed {
            return error(401, "not_authorized", "Authorization required");
        }
        let gone = || error(404, "object_not_found", "Object not found");
        // the documentation has these for most lists
        let pages = |all: Vec<Value>| {
            let per = 2;
            let page: usize = query.get("page").and_then(|p| p.parse().ok()).unwrap_or(1);
            let items: Vec<Value> = all.iter().skip((page - 1) * per).take(per).cloned().collect();
            (200, json!({ "result": "success", "data": items, "total": all.len(), "page": page, "pages": all.len().div_ceil(per).max(1), "items_per_page": per }))
        };
        let mut s = self.state.lock().unwrap();
        let in_project = |p: &[&str]| p.len() > 5 && p[..5] == ["1", "public_clouds", "12345", "projects", PROJECT];
        match (method.as_str(), path) {
            ("GET", ["1", "accounts"]) => done(200, json!([{ "id": 7, "name": "Somebody" }])),
            ("GET", ["1", "public_clouds"]) if query.get("account_id") == Some(&"7") => pages(vec![json!({ "id": 12345, "customer_name": "Cloud" })]),
            ("GET", ["1", "public_clouds", "12345", "projects"]) => pages(
                [(PROJECT, "Shop", "PCP-SHOP"), ("2", "Other", "PCP-OTHER"), ("3", "Third", "PCP-THIRD")].iter().map(|(id, name, code)| json!({ "public_cloud_project_id": id.parse::<u64>().unwrap(), "name": name, "open_stack_name": code, "status": "ok" })).collect(),
            ),
            ("GET", ["1", "public_clouds", "kaas", "regions"]) => done(200, json!(["dc3-a", "dc4-a"])),
            ("GET", ["1", "public_clouds", "kaas", "versions"]) => done(200, json!(VERSIONS)),
            ("GET", ["1", "public_clouds", "kaas", "availability_zones"]) if query.get("region") == Some(&"dc4-a") => done(200, json!(ZONES)),
            ("GET", ["1", "public_clouds", "kaas", "packs"]) => done(200, json!([{ "kaas_pack_id": 1, "name": "shared", "price_per_hour": [], "limit_per_project": 1 }, { "kaas_pack_id": 2, "name": "dedicated_4", "price_per_hour": [], "limit_per_project": 4 }])),
            (_, p) if in_project(p) => match (method.as_str(), &p[5..]) {
                ("GET", ["kaas"]) => {
                    for c in &mut s.clusters {
                        let left = c["left"].as_u64().unwrap_or(0);
                        c["left"] = json!(left.saturating_sub(1));
                        if left == 1 {
                            c["status"] = json!(if c["status"] == "Deleting" { "Deleted" } else { "Active" });
                            if let Some(v) = c["next"].as_str().map(str::to_owned) {
                                c["kubernetes_version"] = json!(v);
                            }
                        }
                        for p in c["node_pools"].as_array_mut().unwrap() {
                            let left = p["left"].as_u64().unwrap_or(0);
                            p["left"] = json!(left.saturating_sub(1));
                            if left == 1 && p["status"] == "Creating" {
                                p["status"] = p["ends"].clone();
                            }
                        }
                        c["node_pools"].as_array_mut().unwrap().retain(|p| !(p["status"] == "Deleting" && p["left"] == 0));
                    }
                    s.clusters.retain(|c| c["status"] != "Deleted");
                    done(200, s.clusters.iter().map(|c| json!({ "kaas_id": c["kaas_id"], "name": c["name"], "region": c["region"], "kubernetes_version": c["kubernetes_version"], "status": c["status"] })).collect())
                }
                ("GET", ["kaas", "flavors"]) if query.get("region") == Some(&"dc4-a") => pages(FLAVORS.iter().map(|(n, ram, there)| json!({ "name": n, "cpu": 2, "ram": ram, "storage": 50, "is_available": there, "rates": [] })).collect()),
                ("POST", ["kaas"]) => {
                    if let Err(e) = fields(body, &["*kaas_pack_id", "*kubernetes_version", "*name", "*region"]).and_then(|()| short(&body["name"])) {
                        return bad(e);
                    }
                    if !VERSIONS.iter().any(|v| body["kubernetes_version"] == *v) || body["region"] != "dc4-a" || ![json!(1), json!(2)].contains(&body["kaas_pack_id"]) {
                        return bad("unknown version, region or pack");
                    }
                    let (id, slow) = (s.id(), s.slow + 1);
                    let pack = if body["kaas_pack_id"] == 1 { "shared" } else { "dedicated_4" };
                    s.clusters.push(json!({ "kaas_id": id, "name": body["name"], "region": body["region"], "kubernetes_version": body["kubernetes_version"], "pack": pack, "status": "Creating", "left": slow, "node_pools": [] }));
                    done(201, json!(id))
                }
                (m, ["kaas", id, rest @ ..]) => {
                    let Some(i) = s.clusters.iter().position(|c| c["kaas_id"].to_string() == *id) else { return gone() };
                    let active = s.clusters[i]["status"] == "Active";
                    match (m, rest) {
                        ("GET", []) => {
                            let c = &s.clusters[i];
                            let mut out = json!({ "kaas_id": c["kaas_id"], "name": c["name"], "region": c["region"], "kubernetes_version": c["kubernetes_version"], "status": c["status"] });
                            if query.get("with").is_some_and(|w| w.contains("packs")) {
                                out["pack"] = json!({ "name": c["pack"] });
                            }
                            done(200, out)
                        }
                        ("PATCH", []) => {
                            if let Err(e) = fields(body, &["kubernetes_version", "name", "rollout_after"]) {
                                return bad(e);
                            }
                            let at = |v: &Value| VERSIONS.iter().position(|x| v == x);
                            if !active || at(&body["kubernetes_version"]) != at(&s.clusters[i]["kubernetes_version"]).map(|n| n + 1) {
                                return bad("Only 1 minor version can be updated at a time");
                            }
                            let slow = s.slow + 1;
                            let c = &mut s.clusters[i];
                            (c["next"], c["left"], c["status"]) = (body["kubernetes_version"].clone(), json!(slow), json!("Updating"));
                            done(200, json!(true))
                        }
                        ("DELETE", []) => {
                            let slow = s.slow + 1;
                            let c = &mut s.clusters[i];
                            (c["left"], c["status"]) = (json!(slow), json!("Deleting"));
                            done(200, json!(true))
                        }
                        ("GET", ["kube_config"]) if active => {
                            drop(s);
                            done(200, json!(self.machines.as_ref().map_or_else(|| "apiVersion: v1\nkind: Config\n".to_owned(), |m| m.kubeconfig())))
                        }
                        ("GET", ["instance_pools"]) => pages(s.clusters[i]["node_pools"].as_array().unwrap().clone()),
                        ("POST", ["instance_pools"]) => {
                            let known = ["*name", "*flavor", "*minimum_instances", "maximum_instances", "availability_zone", "labels", "prefix", "rollout_after"];
                            let (min, max) = match fields(body, &known).and_then(|()| short(&body["name"])).and_then(|()| numbers(body, None)) {
                                Ok(n) => n,
                                Err(e) => return bad(e),
                            };
                            if !active || !ZONES.iter().any(|z| body["availability_zone"] == *z) || !FLAVORS.iter().any(|(f, _, there)| body["flavor"] == *f && *there) {
                                return bad("not active, or an unknown zone or flavor");
                            }
                            let (pool, slow) = (s.id(), s.slow + 1);
                            let (ends, why) = s.pool_ends.take().unwrap_or(("Active", ""));
                            let p = json!({ "instance_pool_id": pool, "name": body["name"], "flavor": body["flavor"], "availability_zone": body["availability_zone"], "minimum_instances": min, "maximum_instances": max, "status": "Creating", "ends": ends, "error_messages": [why], "left": slow });
                            s.clusters[i]["node_pools"].as_array_mut().unwrap().push(p.clone());
                            drop(s);
                            if let Some(m) = &self.machines {
                                m.set(p["name"].as_str().unwrap(), p["availability_zone"].as_str(), min);
                            }
                            done(201, json!(pool))
                        }
                        (m, ["instance_pools", pool]) => {
                            let Some(n) = s.clusters[i]["node_pools"].as_array().unwrap().iter().position(|p| p["instance_pool_id"].to_string() == *pool) else { return gone() };
                            let slow = s.slow + 1;
                            let p = &mut s.clusters[i]["node_pools"][n];
                            match m {
                                "PATCH" => {
                                    let (min, max) = match fields(body, &["name", "minimum_instances", "maximum_instances", "labels", "rollout_after"]).and_then(|()| numbers(body, Some(p))) {
                                        Ok(n) => n,
                                        Err(e) => return bad(e),
                                    };
                                    (p["minimum_instances"], p["maximum_instances"]) = (json!(min), json!(max));
                                }
                                "DELETE" => {
                                    (p["status"], p["left"]) = (json!("Deleting"), json!(slow));
                                    let (name, zone) = (p["name"].clone(), p["availability_zone"].clone());
                                    drop(s);
                                    if let Some(m) = &self.machines {
                                        m.set(name.as_str().unwrap(), zone.as_str(), 0);
                                    }
                                }
                                _ => return error(405, "method_not_allowed", "Method not allowed"),
                            }
                            done(200, json!(true))
                        }
                        _ => gone(),
                    }
                }
                ("GET", ["users"]) => {
                    for u in &mut s.users {
                        // a new one is listed before it can be used
                        if u["seen"] == true && u["status"] == "creating" {
                            u["status"] = json!("ok");
                        }
                        u["seen"] = json!(true);
                    }
                    pages(s.users.clone())
                }
                ("POST", ["users"]) => {
                    if let Err(e) = fields(body, &["*password", "description"]) {
                        return bad(e);
                    }
                    let id = s.id();
                    s.users.push(json!({ "public_cloud_user_id": id, "open_stack_name": format!("PCU-{id}"), "description": body["description"], "status": "creating" }));
                    (202, json!({ "result": "asynchronous", "data": id }))
                }
                ("DELETE", ["users", id]) => {
                    s.users.retain(|u| u["public_cloud_user_id"].to_string() != *id);
                    (202, json!({ "result": "asynchronous", "data": true }))
                }
                ("GET", ["credentials"]) => done(200, s.keys.iter().map(|k| json!({ "user": k["user"], "access": k["access"] })).collect()),
                ("POST", ["credentials"]) => {
                    if let Err(e) = fields(body, &["*user_id"]) {
                        return bad(e);
                    }
                    let Some(user) = s.users.iter().find(|u| u["public_cloud_user_id"] == body["user_id"] && u["status"] == "ok").map(|u| u["open_stack_name"].clone()) else { return bad("unknown user") };
                    let access = format!("ik{}", s.id());
                    let key = json!({ "user": user, "access": access, "secret": format!("secret-{access}") });
                    s.keys.push(key.clone());
                    s.unknown.insert(access, 2);
                    done(201, key)
                }
                ("DELETE", ["credentials", access]) => {
                    s.keys.retain(|k| k["access"] != *access);
                    done(200, json!(true))
                }
                _ => gone(),
            },
            _ => gone(),
        }
    }
}

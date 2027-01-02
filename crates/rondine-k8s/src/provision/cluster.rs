//! `rondine cluster preview`, `up` and `down`.

use super::api::{each, Api, Ref, State};
use super::dispatcher::NAME as DISPATCHER;
use super::parts::{self, FEATURES, FILES, KNATIVE, KOURIER, OPERATOR, POSTGRES, TIMEOUT_SECONDS};
use super::placement::{Node, Placement, Spread};
use super::mirror::{self, use_mirror, Moved};
use super::{dispatcher, files, patch, postgres, Change, ClusterSpec, Plan, Result, Step, StorageSpec, APP, FILES_SECRET, NAMESPACE, PART};
use base64::Engine;
use rondine_s3::check::{check, IfMissing};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// The oldest Kubernetes that the releases of Knative and CloudNativePG here support.
const KUBERNETES: (u32, u32) = (1, 35);
const SERVING: &str = "knative-serving";
const SERVICES: &str = "services.serving.knative.dev";
/// The parts that come after the others, because they need them.
const DATA: [&str; 3] = [POSTGRES, FILES, DISPATCHER];
const CLUSTERS: &str = "clusters.postgresql.cnpg.io";

pub struct Cluster {
    spec: ClusterSpec,
    api: Api,
}

pub struct Outcome {
    /// Where the gateway answers: an IP address or a name.
    pub address: Option<String>,
}

/// Everything that `up` needs to know before it changes anything.
struct View {
    nodes: Vec<Node>,
    placement: Placement,
    /// Each part that Rondine installs, with its objects in the order to apply them.
    parts: Vec<(&'static str, Vec<(Value, State)>)>,
    settings: (Value, State),
    /// Objects of ours that are no longer wanted.
    extra: Vec<Ref>,
    saved: BTreeMap<String, String>,
    foreign: Vec<Foreign>,
    attention: Vec<(&'static str, String, String)>,
    /// The storage in the cluster, if there should be one.
    files: Option<files::Live>,
    /// Those that the registry of the cluster doesn't have yet.
    images: Vec<Moved>,
}

/// A change to a Knative that somebody else installed.
#[derive(Debug, PartialEq)]
struct Foreign {
    object: Ref,
    patch: Value,
    text: String,
}

fn config(name: &str) -> Ref {
    Ref::new("v1", "ConfigMap", Some(SERVING), name)
}

fn crd(name: &str) -> Ref {
    Ref::new("apiextensions.k8s.io/v1", "CustomResourceDefinition", None, name)
}

fn part_of(o: &Value) -> Option<&str> {
    o["metadata"]["labels"][PART].as_str()
}

fn numbers(version: &str) -> Vec<u32> {
    version.split('.').map(|n| n.parse().unwrap_or(0)).collect()
}

/// Knative supports going up by one minor version at a time, and nobody supports going back.
fn step_from(part: &str, have: &str, next: &str) -> Result<()> {
    let (a, b) = (numbers(have), numbers(next));
    if a > b {
        return Err(format!("the cluster has {part} {have}, which is newer than the {next} of this rondine; update rondine"));
    }
    if part == KNATIVE && a[0] == b[0] && b[1] > a[1] + 1 {
        return Err(format!("the cluster has Knative {have}, and it can only be updated by one minor version at a time, not to {next}; use the versions of rondine in between, one after the other"));
    }
    Ok(())
}

/// What Rondine needs of a Knative that it didn't install, and that this one doesn't have yet.
fn foreign_changes(configs: &[Value], activator: &Value) -> Result<Vec<Foreign>> {
    let data = |name: &str| configs.iter().find(|c| c["metadata"]["name"] == name).map_or(&Value::Null, |c| &c["data"]);
    let mut wanted: Vec<(&str, String, Value)> = Vec::new();
    let seconds = |v: &Value| v.as_str().and_then(|s| s.parse::<u32>().ok());
    if seconds(&data("config-defaults")["max-revision-timeout-seconds"]).unwrap_or(600) < TIMEOUT_SECONDS {
        wanted.push(("config-defaults", "max-revision-timeout-seconds".into(), json!(TIMEOUT_SECONDS.to_string())));
    }
    for f in FEATURES {
        // `allowed` lets a service ask for it, which is all that Rondine needs
        if !matches!(data("config-features")[f].as_str(), Some("enabled" | "allowed")) {
            wanted.push(("config-features", f.to_owned(), json!("enabled")));
        }
    }
    let text = |v: &Value| v.as_str().map_or("none".to_owned(), |s| s.trim().replace('\n', " "));
    let mut out: Vec<Foreign> = wanted
        .into_iter()
        .map(|(name, key, v)| Foreign { text: format!("{name}: {key}: {} → {}", text(&data(name)[&key]), text(&v)), patch: json!({ "data": { key: v } }), object: config(name) })
        .collect();
    let grace = &activator["spec"]["template"]["spec"]["terminationGracePeriodSeconds"];
    if activator.is_object() && grace.as_u64().unwrap_or(30) < u64::from(TIMEOUT_SECONDS) {
        out.push(Foreign {
            object: Ref::new("apps/v1", "Deployment", Some(SERVING), "activator"),
            patch: json!({ "spec": { "template": { "spec": { "terminationGracePeriodSeconds": TIMEOUT_SECONDS } } } }),
            text: format!("activator: terminationGracePeriodSeconds: {grace} → {TIMEOUT_SECONDS}"),
        });
    }
    let operated = configs.iter().chain([activator]).any(|c| c["metadata"]["ownerReferences"].as_array().into_iter().flatten().any(|o| o["kind"] == "KnativeServing"));
    if operated && !out.is_empty() {
        let list: Vec<String> = out.iter().map(|f| format!("  {}", f.text)).collect();
        return Err(format!("the operator of Knative manages its settings and would take changes back. Set these in your KnativeServing:\n{}", list.join("\n")));
    }
    Ok(out)
}

/// Nodes that take ordinary pods. One that is down for a moment still counts.
pub(super) fn usable(nodes: &[Value]) -> Vec<Node> {
    let kept_free = |n: &Value| {
        let taints = n["spec"]["taints"].as_array().into_iter().flatten();
        taints.filter(|t| t["effect"] != "PreferNoSchedule").any(|t| !t["key"].as_str().is_some_and(|k| k.starts_with("node.kubernetes.io/") || k.starts_with("node.cloudprovider.kubernetes.io/")))
    };
    let text = |v: &Value| v.as_str().map(str::to_owned);
    nodes.iter().filter(|n| !kept_free(n)).filter_map(|n| Some(Node { name: text(&n["metadata"]["name"])?, zone: text(&n["metadata"]["labels"]["topology.kubernetes.io/zone"]) })).collect()
}

/// Copies never go away because nodes are missing for a while.
fn keeps_what_it_had(p: &Placement, saved: &BTreeMap<String, String>) -> Result<()> {
    let had = match saved.get("spread").map(String::as_str) {
        Some("zones") => Spread::Zones,
        Some("nodes") => Spread::Nodes,
        _ => return Ok(()),
    };
    let zones: Vec<&str> = saved.get("zones").map(|z| z.split(',').filter(|z| !z.is_empty()).collect()).unwrap_or_default();
    let lost: Vec<&str> = zones.into_iter().filter(|z| !p.zones.iter().any(|x| x == z)).collect();
    if !p.pinned && !lost.is_empty() {
        return Err(format!("zone {} had nodes and has none now. If that is for good, list the zones that stay with `.zones([..])`", lost.join(", ")));
    }
    if p.spread == Spread::None && had > p.spread {
        return Err("the cluster has three instances of PostgreSQL, and now fewer than three nodes for them. Add nodes: going back to one instance isn't supported".into());
    }
    Ok(())
}

/// The preview line of options that end up in these objects.
pub(super) fn same(states: &[&State]) -> Change {
    // no option is about what the certificate says
    let as_it_was = |s: &State| matches!(s, State::Same) || matches!(s, State::Differs(fields, _) if fields.iter().all(|f| f.contains(mirror::CERTIFICATE)));
    if states.iter().all(|s| matches!(s, State::New)) {
        Change::Create
    } else if states.iter().all(|s| as_it_was(s)) {
        Change::Keep
    } else {
        Change::Update("see above".into())
    }
}

/// Whether each instance of PostgreSQL has a place of its own.
pub(super) fn has_room(p: &Placement, nodes: &[Node]) -> Result<()> {
    let (places, what) = match p.spread {
        Spread::Zones => (p.zones.len(), "zones"),
        _ => (nodes.len(), "nodes"),
    };
    match p.instances() as usize {
        2 => Err("with two instances of PostgreSQL, neither could know whether the other is down; take one or three".into()),
        n if n > places => Err(format!("{n} instances of PostgreSQL need as many {what}, and there are {places}")),
        _ => Ok(()),
    }
}

impl Cluster {
    pub async fn connect(spec: ClusterSpec) -> Result<Cluster> {
        if let Some(a) = &spec.authority {
            rondine_fetch::trust(a).map_err(|e| e.message().to_owned())?;
        }
        let api = Api::connect(spec.context.as_deref().ok_or("the cluster has no context")?).await?;
        Ok(Cluster { spec, api })
    }

    pub(super) fn new(spec: ClusterSpec, api: Api) -> Cluster {
        Cluster { spec, api }
    }

    /// What is set instead of Rondine's defaults, for people, and the parts that it is about.
    fn options(&self) -> Vec<(&'static str, Vec<String>, &'static [&'static str])> {
        let mut postgres = self.spec.postgres.describe();
        postgres.extend(self.spec.connections_per_app.map(|n| format!("{n} connections for each app")));
        let copies = self.spec.replicas.map(|n| format!("{n} of everything but PostgreSQL and the files")).into_iter().collect();
        let asks = self.spec.dispatcher_interval.map(|s| format!("asks every app every {s} s")).into_iter().collect();
        let mut all: Vec<(&'static str, Vec<String>, &'static [&'static str])> = vec![("postgres", postgres, &[POSTGRES]), ("replicas", copies, &[KNATIVE, KOURIER, OPERATOR, POSTGRES, DISPATCHER]), ("dispatcher", asks, &[DISPATCHER])];
        all.retain(|(_, set, _)| !set.is_empty());
        all
    }

    async fn saved(&self) -> Result<BTreeMap<String, String>> {
        let found = self.api.get(&Ref::new("v1", "ConfigMap", Some(NAMESPACE), "cluster")).await?;
        let saved: BTreeMap<String, String> = found.and_then(|v| serde_json::from_value(v["data"].clone()).ok()).unwrap_or_default();
        match saved.get("name") {
            Some(n) if *n != self.spec.name => Err(format!("`{}` leads to the cluster `{n}`, not to `{}`", self.spec.context.as_deref().unwrap_or(&self.api.address), self.spec.name)),
            _ => Ok(saved),
        }
    }

    async fn look(&self) -> Result<View> {
        let (api, spec) = (&self.api, &self.spec);
        let v = api.raw("/version").await?;
        let number = |k: &str| v[k].as_str().unwrap_or_default().trim_end_matches('+').parse::<u32>().unwrap_or(0);
        if (number("major"), number("minor")) < KUBERNETES {
            return Err(format!("the cluster has Kubernetes {}.{}, and Knative {} needs {}.{} or newer", number("major"), number("minor"), parts::version(KNATIVE), KUBERNETES.0, KUBERNETES.1));
        }
        let (serving, clusters) = (crd(SERVICES), crd(CLUSTERS));
        let (saved, nodes, knative, operator) = tokio::try_join!(self.saved(), api.list("v1", "Node", None, ""), api.get(&serving), api.get(&clusters))?;
        let nodes = usable(&nodes);
        let mut placement = Placement::new(&nodes, spec.zones.as_deref())?;
        keeps_what_it_had(&placement, &saved)?;
        (placement.replicas, placement.postgres) = (spec.replicas, spec.postgres.instances);
        has_room(&placement, &nodes)?;
        let mut attention = Vec::new();
        let mut foreign = Vec::new();

        let mut gateway = parts::GATEWAY.to_owned();
        let mut ours: Vec<&'static str> = Vec::new();
        match knative.filter(|k| part_of(k).is_none()) {
            Some(k) => {
                let have = k["metadata"]["labels"]["app.kubernetes.io/version"].as_str().unwrap_or("of an unknown version").to_owned();
                let names = ["config-defaults", "config-features"];
                let configs: Vec<Value> = each(names, |n| async move { api.get(&config(n)).await }).await?.into_iter().flatten().collect();
                if configs.len() < names.len() {
                    return Err(format!("the cluster has the types of Knative, but its settings aren't in the namespace `{SERVING}`"));
                }
                let activator = api.get(&Ref::new("apps/v1", "Deployment", Some(SERVING), "activator")).await?.unwrap_or_default();
                foreign = foreign_changes(&configs, &activator)?;
                if spec.certificate.is_some() {
                    return Err("somebody else installed Knative and its gateway in this cluster, so its certificate has to be set there; leave `.certificate(..)` out".into());
                }
                let note = format!("installed by somebody else, and stays as it is, with its gateway. Tested with {}", parts::version(KNATIVE));
                attention.push((KNATIVE, have, note));
                // without a setting, Knative takes this one
                let network = api.get(&config("config-network")).await?.unwrap_or_default();
                gateway = network["data"]["ingress-class"].as_str().unwrap_or("istio.ingress.networking.knative.dev").to_owned();
                attention.extend(self.single_copies(SERVING, &placement).await?.map(|t| (KNATIVE, SERVING.to_owned(), t)));
            }
            None => ours.extend([KNATIVE, KOURIER]),
        }
        match operator.filter(|k| part_of(k).is_none()) {
            Some(k) => {
                let text = k.to_string();
                if !text.contains("failoverQuorum") || !text.contains("serverAltDNSNames") {
                    return Err(format!("the CloudNativePG in the cluster is too old; Rondine needs {} or something close to it", parts::version(OPERATOR)));
                }
                attention.push((OPERATOR, String::new(), format!("installed by somebody else, and stays as it is. Tested with {}", parts::version(OPERATOR))));
            }
            None => ours.push(OPERATOR),
        }
        let in_cluster = matches!(spec.storage, Some(StorageSpec::InCluster { .. }));
        if in_cluster {
            ours.push(FILES);
        }
        let versions: Vec<(&str, &str)> = ours.iter().map(|p| (*p, parts::version(p))).collect();
        for (part, next) in &versions {
            if let Some(have) = saved.get(*part) {
                step_from(part, have, next)?;
            }
        }
        ours.retain(|p| *p != FILES);
        ours.push(POSTGRES);
        self.check_storage(&placement, &mut attention).await?;
        if placement.spread != Spread::None && placement.copies() == 1 {
            attention.push(("replicas", "1".into(), "one copy of what wakes and reaches apps: while it is replaced, none of them answers".into()));
        }
        let mut certificate = None;
        match (&spec.domain, &spec.certificate) {
            (Some(_), Some(name)) => certificate = Some(mirror::certificate(api, name).await?),
            (Some(d), None) if !spec.local => attention.push(("domain", d.clone(), "without encryption, which `.certificate(..)` gives it".into())),
            _ => {}
        }

        let mut wanted = vec![Ref::of(&parts::namespace()), Ref::of(&parts::settings(spec, &placement, &versions))];
        // comes from the provider, and not from a manifest
        wanted.extend(spec.on.as_ref().map(|_| Ref::new("v1", "Secret", Some(NAMESPACE), super::STORAGE)));
        let (mut all, mut images) = (Vec::new(), Vec::new());
        for part in ours {
            let mut objects = parts::objects(part, spec, &placement)?;
            images.extend(use_mirror(&mut objects, spec.images_from.as_deref(), spec.pull_secret.as_deref()));
            let mut secrets = mirror::secrets(api, spec, &objects).await?;
            parts::own(&mut secrets, part);
            // after the namespaces, before the pods
            let at = objects.iter().position(|o| !matches!(o["kind"].as_str(), Some("CustomResourceDefinition" | "Namespace"))).unwrap_or(objects.len());
            objects.splice(at..at, secrets);
            certificate.iter().for_each(|c| mirror::mark(&mut objects, c));
            parts::patch_all(&mut objects, spec)?;
            wanted.extend(objects.iter().map(Ref::of));
            let states = each(&objects, |o| self.api.state(o)).await?;
            all.push((part, objects.into_iter().zip(states).collect::<Vec<_>>()));
        }
        if let Some(program) = &spec.dispatcher {
            let mut objects = dispatcher::objects(spec, program, &placement, &self.secret(dispatcher::NAME).await?)?;
            parts::own(&mut objects, DISPATCHER);
            parts::patch_all(&mut objects, spec)?;
            wanted.extend(objects.iter().map(Ref::of));
            let states = each(&objects, |o| self.api.state(o)).await?;
            all.push((DISPATCHER, objects.into_iter().zip(states).collect::<Vec<_>>()));
        }
        let secret = if spec.storage.is_some() { self.secret(FILES_SECRET).await? } else { BTreeMap::new() };
        let mut live = None;
        let described = match &spec.storage {
            None => Vec::new(),
            Some(StorageSpec::S3 { endpoint, region }) => files::outside(endpoint, region, &secret)?,
            Some(StorageSpec::InCluster { .. }) => {
                let l = files::look(api, secret, gateway).await?;
                l.check(spec, &nodes, &placement)?;
                if files::public(spec).is_none() {
                    attention.push((FILES, "links".into(), "only work inside the cluster without a `.domain(..)`".into()));
                }
                attention.push((FILES, "backups".into(), "there are none outside the cluster: whoever loses it loses the files too".into()));
                let all = files::objects(spec, &placement, &l)?;
                live = Some(l);
                all
            }
        };
        if !in_cluster {
            let left = files::buckets(api).await?;
            if !left.is_empty() {
                return Err(format!("the storage in the cluster still has the buckets {}, and the cluster is described without `.storage(in_cluster())`", left.join(", ")));
            }
        }
        if !described.is_empty() {
            let mut described = described;
            parts::own(&mut described, FILES);
            images.extend(use_mirror(&mut described, spec.images_from.as_deref(), spec.pull_secret.as_deref()));
            parts::patch_all(&mut described, spec)?;
            wanted.extend(described.iter().map(Ref::of));
            let states = each(&described, |o| self.api.state(o)).await?;
            all.push((FILES, described.into_iter().zip(states).collect::<Vec<_>>()));
        }
        images.sort_by(|a, b| a.to.cmp(&b.to));
        images.dedup();
        let there = each(&images, |i| i.is_there()).await?;
        let images = images.into_iter().zip(there).filter(|(_, there)| !there).map(|(i, _)| i).collect();
        let extra = api.installed().await?.iter().map(Ref::of).filter(|r| !wanted.iter().any(|w| w.same(r))).collect();
        let settings = parts::settings(spec, &placement, &versions);
        let state = self.api.state(&settings).await?;
        Ok(View { nodes, placement, parts: all, settings: (settings, state), extra, saved, foreign, attention, files: live, images })
    }

    /// Rondine can only promise something for what it runs itself.
    async fn single_copies(&self, namespace: &str, p: &Placement) -> Result<Option<String>> {
        if p.spread == Spread::None {
            return Ok(None);
        }
        let all = self.api.list("apps/v1", "Deployment", Some(namespace), "").await?;
        let single: Vec<&str> = all.iter().filter(|d| d["spec"]["replicas"].as_u64().unwrap_or(1) < 2).filter_map(|d| d["metadata"]["name"].as_str()).collect();
        Ok((!single.is_empty()).then(|| format!("one copy of {}: no app wakes up while it is down", single.join(", "))))
    }

    async fn check_storage(&self, p: &Placement, attention: &mut Vec<(&'static str, String, String)>) -> Result<()> {
        let classes = self.api.list("storage.k8s.io/v1", "StorageClass", None, "").await?;
        let name = |c: &Value| c["metadata"]["name"].as_str().unwrap_or_default().to_owned();
        let names: Vec<String> = classes.iter().map(name).collect();
        let live = self.api.get(&postgres::cluster()).await?;
        let wanted = self.spec.postgres.storage_class.as_deref();
        let class = match wanted {
            Some(w) => classes.iter().find(|c| name(c) == w).ok_or_else(|| format!("the cluster has no storage class `{w}`; it has: {}", names.join(", ")))?,
            None => classes
                .iter()
                .find(|c| c["metadata"]["annotations"]["storageclass.kubernetes.io/is-default-class"] == "true")
                .ok_or_else(|| format!("the cluster has no default storage class; choose one with `.postgres(|p| p.storage_class(..))`: {}", names.join(", ")))?,
        };
        if class["volumeBindingMode"] == "Immediate" && p.spread == Spread::Zones {
            attention.push((POSTGRES, name(class), "this storage class creates disks before it is known where they are needed, so they may end up in the same zone; take one with `WaitForFirstConsumer`".into()));
        }
        if let Some(live) = live {
            postgres::can_become(&live, parts::disk_gb(&self.spec), wanted, p.instances())?;
        }
        Ok(())
    }

    pub async fn plan(&self) -> Result<Plan> {
        let v = self.look().await?;
        let step = |kind, logical: &str, physical: String, change| Step { kind, logical: logical.to_owned(), physical, change };
        let mut steps = Vec::new();
        for (part, objects) in &v.parts {
            let new = objects.iter().filter(|(_, s)| matches!(s, State::New)).count();
            let differ = objects.iter().filter(|(_, s)| matches!(s, State::Differs(..))).count();
            let version = if *part == POSTGRES || *part == DISPATCHER || (*part == FILES && v.files.is_none()) { "" } else { parts::version(part) };
            let count = match &self.spec.storage {
                Some(StorageSpec::S3 { endpoint, .. }) if *part == FILES => endpoint.clone(),
                _ => format!("{} objects", objects.len()),
            };
            let old = v.saved.get(*part).filter(|o| !version.is_empty() && *o != version);
            if let Some(old) = old {
                steps.push(step(part, version, count, Change::Update(format!("{old} → {version}"))));
            } else if new == objects.len() {
                steps.push(step(part, version, count, Change::Create));
            } else if new + differ == 0 {
                steps.push(step(part, version, count, Change::Keep));
            } else {
                for (o, s) in objects {
                    let change = match s {
                        State::New => Change::Create,
                        State::Same => continue,
                        State::Differs(c, conflict) => Change::Update(summary(c, conflict.as_deref())),
                    };
                    steps.push(step(part, o["kind"].as_str().unwrap_or_default(), Ref::of(o).to_string(), change));
                }
            }
        }
        for (i, why) in postgres::misplaced(&postgres::instances(&self.api, &postgres::cluster()).await?, &v.nodes, &v.placement) {
            steps.push(step(POSTGRES, "instance", i.name, Change::Update(format!("moves, {why}; this takes time"))));
        }
        if let Some(l) = &v.files {
            for (i, why) in l.moves(&v.nodes, &v.placement) {
                steps.push(step(FILES, "copy", i.name, Change::Update(format!("moves, {why}; this takes time"))));
            }
            for (claim, have, next) in l.small(&self.spec) {
                steps.push(step(FILES, "disk", claim.to_owned(), Change::Update(format!("{have} GB → {next} GB"))));
            }
        }
        if let Some(StorageSpec::S3 { .. }) = &self.spec.storage {
            let secret = v.parts.iter().find(|(part, _)| *part == FILES).and_then(|(_, all)| all.first()).map(|(o, _)| texts(&o["data"])).unwrap_or_default();
            steps.extend(try_storage(&secret, false).await?);
        }
        for i in &v.images {
            steps.push(step("image", "copy", i.to.clone(), Change::Create));
        }
        for f in &v.foreign {
            steps.push(step(KNATIVE, "settings", f.object.to_string(), Change::Update(f.text.clone())));
        }
        for (logical, set, objects) in self.options() {
            let states: Vec<&State> = v.parts.iter().filter(|(p, _)| objects.contains(p)).flat_map(|(_, all)| all).map(|(_, s)| s).collect();
            steps.push(step("options", logical, set.join(", "), same(&states)));
        }
        for (kind, name, patch) in &self.spec.patches {
            let found = v.parts.iter().flat_map(|(_, all)| all).find(|(o, _)| o["kind"] == kind.as_str() && o["metadata"]["name"] == name.as_str());
            let (_, state) = found.ok_or_else(|| format!("`.patch(\"{kind}\", \"{name}\", ..)`: `cluster up` installs no such object here"))?;
            steps.push(step("patch", name, patch::paths(patch).join(", "), patch::change(state, patch)));
        }
        for r in &v.extra {
            steps.push(step("unused", &r.kind, r.to_string(), Change::Delete));
        }
        let change = match &v.settings.1 {
            State::New => Change::Create,
            State::Same => Change::Keep,
            State::Differs(c, conflict) => Change::Update(summary(c, conflict.as_deref())),
        };
        steps.push(step("settings", "cluster", format!("{NAMESPACE}/cluster"), change));
        for (kind, logical, what) in &v.attention {
            steps.push(step(kind, logical, String::new(), Change::Attention(what.clone())));
        }
        let zones = if v.placement.zones.is_empty() { "no zones".to_owned() } else { format!("zones {}", v.placement.zones.join(", ")) };
        Ok(Plan {
            account: self.api.address.clone(),
            steps,
            survives: format!("{} node{}, {zones}. {}", v.nodes.len(), if v.nodes.len() == 1 { "" } else { "s" }, v.placement.survives(self.spec.postgres.durability == super::Durability::Preferred)),
            foreign: v.foreign.into_iter().map(|f| f.text).collect(),
            costs: String::new(),
        })
    }

    /// Installs what is missing and changes what differs. `foreign`: also the settings of a Knative that somebody else installed.
    pub async fn apply(&self, foreign: bool, log: fn(String)) -> Result<Outcome> {
        let v = self.look().await?;
        if !v.foreign.is_empty() && !foreign {
            return Err("the settings of the Knative in the cluster have to change first".into());
        }
        let api = &self.api;
        for i in &v.images {
            log(format!("image {}", i.to));
            i.copy().await?;
        }
        api.apply(&parts::namespace()).await?;
        let objects = |crds: bool| v.parts.iter().filter(|(part, _)| !DATA.contains(part)).flat_map(|(_, all)| all).map(|(o, _)| o).filter(move |o| (o["kind"] == "CustomResourceDefinition") == crds);
        each(objects(true), |o| api.apply(o)).await?;
        each(objects(true), |o| async move {
            let r = Ref::of(o);
            api.wait(&r.name, 60, log, || async {
                let live = api.get(&r).await?.unwrap_or_default();
                let on = live["status"]["conditions"].as_array().into_iter().flatten().any(|c| c["type"] == "Established" && c["status"] == "True");
                Ok((!on).then(|| "not ready".to_owned()))
            })
            .await
        })
        .await?;
        // refused, because the webhook that has to agree doesn't run: an `up` that was interrupted can leave it like that
        let mut later = Vec::new();
        for (part, all) in v.parts.iter().filter(|(part, _)| !DATA.contains(part)) {
            log(format!("{part} {}", parts::version(part)));
            for (o, _) in all.iter().filter(|(o, _)| o["kind"] != "CustomResourceDefinition") {
                if !api.apply_now(o).await? {
                    later.push(o);
                }
            }
        }
        for f in &v.foreign {
            log(f.text.clone());
            api.patch(&f.object, &f.patch).await?;
        }
        let copies = u64::from(v.placement.copies());
        let deployments: Vec<Ref> = objects(false).filter(|o| o["kind"] == "Deployment").map(Ref::of).collect();
        each(&deployments, |r| api.rollout(r, copies, log)).await?;
        for o in later {
            api.apply(o).await?;
        }

        if let Some((_, all)) = v.parts.iter().find(|(part, _)| *part == POSTGRES) {
            log("postgres".into());
            let all: Vec<&Value> = all.iter().map(|(o, _)| o).collect();
            postgres::install(api, &all, &v.nodes, &v.placement, log).await?;
        }
        if let Some((_, all)) = v.parts.iter().find(|(part, _)| *part == FILES) {
            log("files".into());
            let all: Vec<&Value> = all.iter().map(|(o, _)| o).collect();
            match &v.files {
                Some(live) => files::apply(api, &all, &self.spec, live, &v.nodes, &v.placement, log).await?,
                None => drop(each(all, |o| api.apply(o)).await?),
            }
        }
        if let (Some(program), Some((_, all))) = (&self.spec.dispatcher, v.parts.iter().find(|(part, _)| *part == DISPATCHER)) {
            log("dispatcher".into());
            dispatcher::install(api, &self.spec, program, &all.iter().map(|(o, _)| o).collect::<Vec<_>>(), log).await?;
        }
        for r in &v.extra {
            log(format!("delete {} {r}", r.kind));
            api.delete(r).await?;
        }
        each(&v.extra, |r| self.gone(r, log)).await?;
        // last, so that it is there only if the rest is
        api.apply(&v.settings.0).await?;
        Ok(Outcome { address: self.address(log).await? })
    }

    async fn gone(&self, r: &Ref, log: fn(String)) -> Result<()> {
        self.api.wait(&format!("{} {}", r.kind, r.name), 600, log, || async { Ok(self.api.get(r).await?.map(|_| "still being deleted".to_owned())) }).await
    }

    /// Where the gateway answers, if it is ours. A provider needs some minutes to create a load balancer.
    async fn address(&self, log: fn(String)) -> Result<Option<String>> {
        let gateway = Ref::new("v1", "Service", Some("kourier-system"), "kourier");
        let Some(s) = self.api.get(&gateway).await?.filter(|s| part_of(s).is_some()) else { return Ok(None) };
        if s["spec"]["type"] != "LoadBalancer" {
            return Ok(None);
        }
        let of = |s: &Value| {
            let first = &s["status"]["loadBalancer"]["ingress"][0];
            first["ip"].as_str().or(first["hostname"].as_str()).map(str::to_owned)
        };
        let waited = self.api.wait("load balancer", 300, log, || async { Ok(self.api.get(&gateway).await?.and_then(|s| of(&s)).is_none().then(|| "the cluster has given it no address".to_owned())) }).await;
        if let Err(e) = waited {
            return Err(format!("{e}. Everything else is installed. Does the cluster offer services of type `LoadBalancer`?"));
        }
        Ok(self.api.get(&gateway).await?.and_then(|s| of(&s)))
    }

    /// What `down` would delete, or why it can't. `delete_data`: also the files of a storage in the cluster.
    pub async fn plan_down(&self, delete_data: bool) -> Result<Plan> {
        self.saved().await?;
        let all = self.api.installed().await?;
        self.unused(&all, delete_data).await?;
        let mut count: BTreeMap<&str, usize> = BTreeMap::new();
        all.iter().filter_map(part_of).for_each(|p| *count.entry(p).or_default() += 1);
        let kind = |p: &str| [KNATIVE, KOURIER, OPERATOR, POSTGRES, FILES, DISPATCHER].into_iter().find(|k| *k == p).unwrap_or("cluster");
        let steps = count.into_iter().map(|(p, n)| Step { kind: kind(p), logical: String::new(), physical: format!("{n} objects"), change: Change::Delete }).collect();
        Ok(Plan { account: self.api.address.clone(), steps, survives: String::new(), foreign: Vec::new(), costs: String::new() })
    }

    /// Refuses while anybody uses what would go.
    async fn unused(&self, all: &[Value], delete_data: bool) -> Result<()> {
        let names = |v: Vec<Value>| v.iter().map(|o| Ref::of(o).to_string()).collect::<Vec<_>>().join(", ");
        let apps = self.api.list("v1", "Namespace", None, APP).await?;
        if !apps.is_empty() {
            return Err(format!("the cluster still has apps, in the namespaces {}; take them away first with `rondine down`", names(apps)));
        }
        // with a type, Kubernetes deletes everything of that type, also what somebody else has made
        let mut used = self.others(all).await?;
        used.retain(|o| !o["metadata"]["ownerReferences"].as_array().is_some_and(|a| !a.is_empty()));
        if !used.is_empty() {
            let list: Vec<String> = used.iter().map(|o| format!("{} {}", o["kind"].as_str().unwrap_or_default(), Ref::of(o))).collect();
            return Err(format!("{} would be deleted too, and Rondine didn't create it; delete it first if nobody needs it", list.join(", ")));
        }
        // also where the types stay, because CloudNativePG was there before
        let mut data = self.api.list("postgresql.cnpg.io/v1", "Database", Some(NAMESPACE), "").await?;
        data.retain(|d| part_of(d).is_none());
        if !data.is_empty() {
            return Err(format!("PostgreSQL still has the databases {}", names(data)));
        }
        if !delete_data {
            let buckets = files::buckets(&self.api).await.map_err(|e| format!("{e}. `--delete-data` deletes it without asking"))?;
            if !buckets.is_empty() {
                return Err(format!("the storage in the cluster still has files, in the buckets {}; `--delete-data` deletes them too", buckets.join(", ")));
            }
        }
        Ok(())
    }

    /// Nodes that take pods now, with their zones.
    pub(super) async fn ready_nodes(&self) -> Result<Vec<Node>> {
        let ready = |n: &Value| n["spec"]["unschedulable"] != true && n["status"]["conditions"].as_array().into_iter().flatten().any(|c| c["type"] == "Ready" && c["status"] == "True");
        let all: Vec<Value> = self.api.list("v1", "Node", None, "").await?.into_iter().filter(ready).collect();
        Ok(usable(&all))
    }

    /// What the provider made for somebody else than Rondine: load balancers and disks.
    pub(super) async fn costly_of_others(&self) -> Result<Vec<String>> {
        let services = self.api.list("v1", "Service", None, "").await?;
        let balancers = services.iter().filter(|s| s["spec"]["type"] == "LoadBalancer" && part_of(s).is_none()).map(|s| format!("the load balancer of the service {}", Ref::of(s)));
        let disks = self.api.list("v1", "PersistentVolume", None, "").await?;
        let disks = disks.iter().filter(|v| !is_our_disk(v)).map(|v| {
            let c = &v["spec"]["claimRef"];
            format!("the disk {} of {}/{}", Ref::of(v), c["namespace"].as_str().unwrap_or("nobody"), c["name"].as_str().unwrap_or_default())
        });
        Ok(balancers.chain(disks).collect())
    }

    /// Lets the disks go with PostgreSQL, also if their storage class would keep them.
    pub(super) async fn release_disks(&self) -> Result<()> {
        for v in self.api.list("v1", "PersistentVolume", None, "").await?.iter().filter(|v| is_our_disk(v) && v["spec"]["persistentVolumeReclaimPolicy"] != "Delete") {
            self.api.patch(&Ref::of(v), &json!({ "spec": { "persistentVolumeReclaimPolicy": "Delete" } })).await?;
        }
        Ok(())
    }

    /// Waits until the provider has taken back every load balancer and disk: without the cluster, nothing would.
    pub(super) async fn costs_nothing(&self, log: fn(String)) -> Result<()> {
        self.api
            .wait("the provider to delete disks and load balancers", 900, log, || async {
                let disks = self.api.list("v1", "PersistentVolume", None, "").await?;
                let services = self.api.list("v1", "Service", None, "").await?;
                let left = disks.iter().chain(services.iter().filter(|s| s["spec"]["type"] == "LoadBalancer")).next().map(|o| format!("{} is still there", Ref::of(o)));
                Ok(left)
            })
            .await
    }

    pub(super) async fn secret(&self, name: &str) -> Result<BTreeMap<String, String>> {
        let found = self.api.get(&Ref::new("v1", "Secret", Some(NAMESPACE), name)).await?.unwrap_or_default();
        Ok(texts(&found["data"]))
    }

    pub(super) async fn set_secret(&self, name: &str, data: &Value) -> Result<()> {
        let object = json!({ "apiVersion": "v1", "kind": "Secret", "metadata": { "name": name, "namespace": NAMESPACE, "labels": { PART: "cluster" } }, "stringData": data });
        self.api.apply(&object).await
    }

    /// Objects of the types that Rondine installed, but that it didn't create.
    async fn others(&self, all: &[Value]) -> Result<Vec<Value>> {
        let found = each(all.iter().filter(|o| o["kind"] == "CustomResourceDefinition"), |c| async move {
            let (group, kind) = (c["spec"]["group"].as_str().unwrap_or_default(), c["spec"]["names"]["kind"].as_str().unwrap_or_default());
            let version = c["spec"]["versions"].as_array().into_iter().flatten().find(|v| v["storage"] == true).and_then(|v| v["name"].as_str()).unwrap_or_default();
            self.api.list(&format!("{group}/{version}"), kind, None, "").await
        });
        Ok(found.await?.into_iter().flatten().filter(|o| part_of(o).is_none()).collect())
    }

    /// Deletes what Rondine installed. Settings of a Knative that was there before stay as they are.
    pub async fn down(&self, delete_data: bool, log: fn(String)) -> Result<()> {
        self.saved().await?;
        let all = self.api.installed().await?;
        self.unused(&all, delete_data).await?;
        let stage = |o: &Value| match (part_of(o), o["kind"].as_str().unwrap_or_default()) {
            (_, "Namespace") => "namespaces",
            (_, "CustomResourceDefinition") => "types",
            // these use PostgreSQL
            (Some(DISPATCHER), _) => DISPATCHER,
            (Some(FILES), _) => FILES,
            // the operator has to be there to end PostgreSQL
            (Some(POSTGRES), _) => POSTGRES,
            // nothing may ask a webhook whose server is gone
            (_, "ValidatingWebhookConfiguration" | "MutatingWebhookConfiguration") => "webhooks",
            _ => "knative, kourier and cloudnative-pg",
        };
        for what in [DISPATCHER, FILES, POSTGRES, "webhooks", "knative, kourier and cloudnative-pg", "types", "namespaces"] {
            let now: Vec<Ref> = all.iter().filter(|o| stage(o) == what).map(Ref::of).collect();
            if now.is_empty() {
                continue;
            }
            log(format!("delete {what}"));
            if what == "webhooks" {
                // what belongs to a service that was deleted a moment ago: only a controller that still runs can end it
                self.api.wait("leftovers", 300, log, || async { Ok(self.others(&all).await?.first().map(|o| format!("{} {} is still there", o["kind"].as_str().unwrap_or_default(), Ref::of(o)))) }).await?;
            }
            if what == "namespaces" {
                // Kubernetes looks at a namespace with pods again only after half of their time to end, and the activator has 15 minutes
                each(&now, |r| {
                    self.api.wait(&r.name, 1200, log, move || async move {
                        let pods = self.api.list("v1", "Pod", Some(&r.name), "").await?.len();
                        Ok((pods > 0).then(|| format!("{pods} pods are still ending")))
                    })
                })
                .await?;
            }
            each(&now, |r| self.api.delete(r)).await?;
            each(&now, |r| self.gone(r, log)).await?;
            if what == POSTGRES {
                self.api.wait("pods of PostgreSQL", 300, log, || async { Ok((!self.api.list("v1", "Pod", Some(NAMESPACE), "cnpg.io/cluster").await?.is_empty()).then(|| "still there".to_owned())) }).await?;
            }
        }
        Ok(())
    }
}

/// The data of a secret, which is in base64.
pub(super) fn texts(data: &Value) -> BTreeMap<String, String> {
    let text = |v: &Value| v.as_str().and_then(|s| base64::engine::general_purpose::STANDARD.decode(s).ok()).and_then(|b| String::from_utf8(b).ok());
    data.as_object().into_iter().flatten().filter_map(|(k, v)| Some((k.clone(), text(v)?))).collect()
}

fn is_our_disk(volume: &Value) -> bool {
    volume["spec"]["claimRef"]["namespace"] == NAMESPACE
}

/// The first of the fields that change.
/// What a storage outside can't do that apps need. `production`: refuse also what only those need.
pub(super) async fn try_storage(secret: &BTreeMap<String, String>, production: bool) -> Result<Vec<Step>> {
    let get = |k: &str| secret.get(k).cloned().unwrap_or_default();
    let storage = rondine_s3::Storage::new(get("endpoint"), get("region"), get("access-key"), get("secret-key"));
    let found = check(&storage.client(), "rondine-check").await.map_err(|e| format!("the storage at {}: {}", storage.endpoint, e.message()))?;
    let mut out = Vec::new();
    let mut say = |logical: &str, what: String| out.push(Step { kind: FILES, logical: logical.to_owned(), physical: String::new(), change: Change::Attention(what) });
    for (need, tried) in found.needs {
        let Err(why) = tried else { continue };
        let what = need.what();
        match need.if_missing() {
            IfMissing::Refuse => return Err(format!("the storage at {} can't do {what}, which apps need: {why}", storage.endpoint)),
            IfMissing::RefuseInProduction if production => return Err(format!("the storage at {} can't do {what}, which apps in production need: {why}", storage.endpoint)),
            IfMissing::RefuseInProduction => say(what, format!("not possible, so apps in production can't use this storage: {why}")),
            IfMissing::CleanUp => say(what, format!("the storage can't, so apps will do it: {why}")),
            IfMissing::Warn => say(what, format!("not possible: {why}")),
        }
    }
    if let Some((bucket, why)) = found.left {
        say("left", format!("the bucket `{bucket}` was only for this check, and couldn't be deleted: {}", why.message()));
    }
    Ok(out)
}

pub(super) fn summary(changes: &[String], conflict: Option<&str>) -> String {
    let more = if changes.len() > 3 { format!(", and {} more", changes.len() - 3) } else { String::new() };
    // `Apply failed with 1 conflict: conflict with "kubectl-edit" using v1: .spec.replicas`
    let other = conflict.and_then(|c| c.split('"').nth(1)).map(|m| format!("; `{m}` has set it")).unwrap_or_default();
    format!("{}{more}{other}", changes.iter().take(3).cloned().collect::<Vec<_>>().join(", "))
}

impl Api {
    /// Waits until all copies run what was applied.
    pub(super) async fn rollout(&self, r: &Ref, copies: u64, log: fn(String)) -> Result<()> {
        self
            .wait(&r.name, 600, log, || async {
                let Some(d) = self.get(r).await? else { return Ok(Some("not there yet".to_owned())) };
                let (s, n) = (&d["status"], |v: &Value| v.as_u64().unwrap_or(0));
                let wanted = n(&d["spec"]["replicas"]).max(copies);
                let seen = n(&s["observedGeneration"]) >= n(&d["metadata"]["generation"]);
                if seen && [&s["replicas"], &s["updatedReplicas"], &s["availableReplicas"]].iter().all(|v| n(v) == wanted) {
                    return Ok(None);
                }
                let labels: Vec<String> = d["spec"]["selector"]["matchLabels"].as_object().into_iter().flatten().map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or_default())).collect();
                let why = self.trouble(r.namespace.as_deref().unwrap_or_default(), &labels.join(",")).await?;
                Ok(Some(format!("{} of {wanted} ready{why}", n(&s["availableReplicas"]).min(n(&s["updatedReplicas"])))))
            })
            .await
    }

    /// Why pods don't start, if Kubernetes says so.
    pub(super) async fn trouble(&self, namespace: &str, selector: &str) -> Result<String> {
        for p in self.list("v1", "Pod", Some(namespace), selector).await? {
            for c in p["status"]["containerStatuses"].as_array().into_iter().flatten() {
                let w = &c["state"]["waiting"];
                if let Some(reason) = w["reason"].as_str().filter(|r| *r != "ContainerCreating" && *r != "PodInitializing") {
                    return Ok(format!(": {reason} {}", w["message"].as_str().unwrap_or_default()));
                }
            }
            for c in p["status"]["conditions"].as_array().into_iter().flatten() {
                if c["type"] == "PodScheduled" && c["status"] == "False" {
                    return Ok(format!(": {}", c["message"].as_str().unwrap_or_default()));
                }
            }
        }
        Ok(String::new())
    }

    /// Asks every second until `check` has no more objection, and now and then says what it waits for.
    pub(super) async fn wait<F: std::future::Future<Output = Result<Option<String>>>>(&self, what: &str, seconds: u64, log: fn(String), check: impl Fn() -> F) -> Result<()> {
        let start = Instant::now();
        let mut said = 0;
        // the API server may be away for a moment, for example while its node is replaced
        let mut failed = 0;
        loop {
            let why = match check().await {
                Ok(None) => return Ok(()),
                Ok(Some(why)) => why,
                Err(e) if failed < 10 => {
                    failed += 1;
                    e
                }
                Err(e) => return Err(e),
            };
            let waited = start.elapsed().as_secs();
            if waited > seconds {
                return Err(format!("{what} isn't ready after {} minutes: {why}", seconds / 60));
            }
            if waited / 20 > said {
                said = waited / 20;
                log(format!("waiting for {what}: {why}"));
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// The time, as Kubernetes writes it.
    pub(super) async fn now(&self) -> Result<String> {
        // an object that is only tried out has the time of the server, so the clock of this computer doesn't matter
        let object = json!({ "apiVersion": "v1", "kind": "ConfigMap", "metadata": { "name": "now", "namespace": NAMESPACE } });
        let made = self.try_out(&object).await?.ok_or("the namespace is gone")?;
        made.object["metadata"]["creationTimestamp"].as_str().map(str::to_owned).ok_or_else(|| "the API server gave no time".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Map;

    fn map(name: &str, data: Value) -> Value {
        json!({ "metadata": { "name": name }, "data": data })
    }

    #[test]
    fn a_foreign_knative_changes_only_where_it_must() {
        let activator = |s: u32| json!({ "spec": { "template": { "spec": { "terminationGracePeriodSeconds": s } } } });
        let fresh = [map("config-defaults", json!({})), map("config-features", Value::Null)];
        let all = foreign_changes(&fresh, &activator(600)).unwrap();
        assert_eq!(all.len(), 5);
        assert_eq!(all[0].text, "config-defaults: max-revision-timeout-seconds: none → 900");
        let features: Map<String, Value> = FEATURES.iter().map(|f| ((*f).to_owned(), json!("allowed"))).collect();
        let fits = [map("config-defaults", json!({ "max-revision-timeout-seconds": "1800" })), map("config-features", Value::Object(features))];
        assert!(foreign_changes(&fits, &activator(1800)).unwrap().is_empty());
        let mut operated = fresh.clone();
        operated[0]["metadata"]["ownerReferences"] = json!([{ "kind": "KnativeServing" }]);
        assert!(foreign_changes(&operated, &activator(600)).unwrap_err().contains("KnativeServing"));
    }

    #[test]
    fn versions_go_up_one_by_one() {
        assert!(step_from(KNATIVE, "1.23.4", "1.24.2").is_ok());
        assert!(step_from(KNATIVE, "1.24.2", "1.24.2").is_ok());
        assert!(step_from(KNATIVE, "1.22.0", "1.24.2").unwrap_err().contains("one minor version"));
        assert!(step_from(OPERATOR, "1.28.0", "1.31.0").is_ok());
        assert!(step_from(OPERATOR, "1.32.0", "1.31.0").unwrap_err().contains("update rondine"));
    }

    #[test]
    fn nodes_kept_for_something_else_dont_count() {
        let node = |name: &str, taints: Value| json!({ "metadata": { "name": name, "labels": { "topology.kubernetes.io/zone": "a" } }, "spec": { "taints": taints } });
        let all = [
            node("plain", Value::Null),
            node("control-plane", json!([{ "key": "node-role.kubernetes.io/control-plane", "effect": "NoSchedule" }])),
            node("down", json!([{ "key": "node.kubernetes.io/unreachable", "effect": "NoExecute" }])),
            node("rather-not", json!([{ "key": "spot", "effect": "PreferNoSchedule" }])),
        ];
        assert_eq!(usable(&all).into_iter().map(|n| n.name).collect::<Vec<_>>(), ["plain", "down", "rather-not"]);
    }

    #[test]
    fn a_missing_node_takes_no_copy_away() {
        let place = |zones: &[&str], listed: bool| {
            let nodes: Vec<Node> = zones.iter().map(|z| Node { name: format!("n-{z}"), zone: Some((*z).to_owned()) }).collect();
            let z: Vec<String> = zones.iter().map(|z| (*z).to_owned()).collect();
            Placement::new(&nodes, listed.then_some(&z[..])).unwrap()
        };
        let saved = |zones: &str, spread: &str| BTreeMap::from([("zones".to_owned(), zones.to_owned()), ("spread".to_owned(), spread.to_owned())]);
        assert!(keeps_what_it_had(&place(&["a"], false), &BTreeMap::new()).is_ok());
        assert!(keeps_what_it_had(&place(&["a", "b", "c", "d"], false), &saved("a,b,c", "zones")).is_ok());
        assert!(keeps_what_it_had(&place(&["a", "b", "c"], false), &saved("a,b,d", "zones")).unwrap_err().contains("zone d had nodes"));
        assert!(keeps_what_it_had(&place(&["a", "b", "c"], true), &saved("a,b,d", "zones")).is_ok());
        assert!(keeps_what_it_had(&place(&["a"], true), &saved("a,b,c", "zones")).unwrap_err().contains("isn't supported"));
    }

    #[test]
    fn a_change_says_who_else_set_the_field() {
        let conflict = "Apply failed with 1 conflict: conflict with \"kubectl-edit\" using v1: .spec.replicas";
        assert_eq!(summary(&["a: 1 → 2".into()], Some(conflict)), "a: 1 → 2; `kubectl-edit` has set it");
        let many: Vec<String> = (0..5).map(|i| i.to_string()).collect();
        assert_eq!(summary(&many, None), "0, 1, 2, and 2 more");
    }
}

//! Changes of the shared PostgreSQL that take more than a new setting: more instances, and instances in other places.

use super::api::{Api, Ref};
use super::parts::CLUSTER;
use super::placement::{Node, Placement, Spread};
use super::{Result, NAMESPACE};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;

const API: &str = "postgresql.cnpg.io/v1";
const HEALTHY: &str = "Cluster in healthy state";

pub(super) fn cluster() -> Ref {
    Ref::new(API, "Cluster", Some(NAMESPACE), CLUSTER)
}

/// An instance, with the node that has its disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Instance {
    pub(super) name: String,
    /// The ID of its disk. A new instance can get the name of one that is gone.
    pub(super) disk: String,
    pub(super) node: Option<String>,
    pub(super) primary: bool,
}

/// The instances that have to move, and why. A disk can't go to another zone, so each of them is made anew from the others.
/// One whose node isn't known stays: it may only be down.
pub(super) fn misplaced(instances: &[Instance], nodes: &[Node], p: &Placement) -> Vec<(Instance, String)> {
    let mut taken: Vec<&str> = Vec::new();
    let mut out = Vec::new();
    let mut order: Vec<&Instance> = instances.iter().collect();
    order.sort_by_key(|i| !i.primary);
    for i in order {
        let Some(node) = nodes.iter().find(|n| Some(&n.name) == i.node.as_ref()) else { continue };
        let zone = node.zone.as_deref().unwrap_or_default();
        let place = if p.spread == Spread::Zones { zone } else { node.name.as_str() };
        if p.pinned && !p.zones.iter().any(|z| z == zone) {
            out.push((i.clone(), format!("out of zone {zone}")));
        } else if p.spread != Spread::None && taken.contains(&place) {
            out.push((i.clone(), format!("{place} has another one")));
        } else {
            taken.push(place);
        }
    }
    out
}

pub(super) async fn instances(api: &Api) -> Result<Vec<Instance>> {
    let Some(cluster) = api.get(&cluster()).await? else { return Ok(Vec::new()) };
    let primary = cluster["status"]["currentPrimary"].as_str().unwrap_or_default();
    let of = format!("cnpg.io/cluster={CLUSTER}");
    let (pods, disks) = (api.list("v1", "Pod", Some(NAMESPACE), &format!("{of},cnpg.io/podRole=instance")).await?, api.list("v1", "PersistentVolumeClaim", Some(NAMESPACE), &of).await?);
    let text = |v: &Value| v.as_str().map(str::to_owned);
    Ok(disks
        .iter()
        .filter(|d| d["metadata"]["deletionTimestamp"].is_null())
        .filter_map(|d| {
            let name = text(&d["metadata"]["labels"]["cnpg.io/instanceName"])?;
            let pod = pods.iter().find(|p| p["metadata"]["name"] == name.as_str());
            let node = pod.and_then(|p| text(&p["spec"]["nodeName"])).or_else(|| text(&d["metadata"]["annotations"]["volume.kubernetes.io/selected-node"]));
            Some(Instance { primary: name == primary, disk: text(&d["metadata"]["uid"])?, name, node })
        })
        .collect())
}

async fn healthy(api: &Api, log: fn(String)) -> Result<()> {
    let asked = AtomicU32::new(0);
    api.wait("PostgreSQL", 900, log, || async {
        let c = api.get(&cluster()).await?.unwrap_or_default();
        let (phase, ready) = (c["status"]["phase"].as_str().unwrap_or("starting"), c["status"]["readyInstances"].as_u64().unwrap_or(0));
        let wanted = c["spec"]["instances"].as_u64().unwrap_or(1);
        if let Some(primary) = c["status"]["currentPrimary"].as_str().filter(|_| ready > 0 && ready < wanted && asked.fetch_add(1, Relaxed) % 10 == 9) {
            // a new instance begins with a checkpoint, for which PostgreSQL otherwise takes more than four minutes while there are writes.
            // If this fails, it only takes longer
            let _ = api.exec(NAMESPACE, primary, "psql -U postgres -c CHECKPOINT").await;
        }
        Ok((phase != HEALTHY || ready != wanted).then(|| format!("{phase}, {ready} of {wanted} instances ready")))
    })
    .await
}

/// Applies `wanted`, and brings the instances to where they belong. Writes go on, apart from the moment in which another
/// instance takes over.
pub(super) async fn apply(api: &Api, wanted: &Value, nodes: &[Node], p: &Placement, log: fn(String)) -> Result<()> {
    let live = api.get(&cluster()).await?;
    let before = instances(api).await?;
    let moves = misplaced(&before, nodes, p);
    if let Some(live) = &live {
        // writes would wait for standbys that are still being made
        if live["spec"]["instances"].as_u64().unwrap_or(1) == 1 && wanted["spec"]["instances"] != 1 {
            log("two more instances of PostgreSQL".into());
            let mut first = wanted.clone();
            first["spec"]["postgresql"].as_object_mut().map(|o| o.remove("synchronous"));
            api.apply(&first).await?;
            healthy(api, log).await?;
        }
        // the operator would restart the primary where it is, and there it may no longer be
        if moves.iter().any(|(i, _)| i.primary) {
            let Some(next) = before.iter().find(|i| !moves.iter().any(|(m, _)| m == *i)) else {
                return Err("no instance of PostgreSQL is in a zone that stays; keep at least one of the zones".into());
            };
            healthy(api, log).await?;
            log(format!("{} takes over", next.name));
            let now = api.now().await?;
            let status = json!({ "targetPrimary": next.name, "targetPrimaryTimestamp": now, "phase": "Switchover in progress", "phaseReason": format!("Switching over to {}", next.name) });
            api.patch_status(&cluster(), &json!({ "status": status })).await?;
            api.wait(&next.name, 300, log, || async {
                let c = api.get(&cluster()).await?.unwrap_or_default();
                Ok((c["status"]["currentPrimary"] != next.name.as_str()).then(|| "isn't the primary yet".to_owned()))
            })
            .await?;
            healthy(api, log).await?;
        }
    }
    api.apply(wanted).await?;
    for (i, why) in &moves {
        // one at a time: a commit needs one of the other two
        api.wait(&format!("the instances beside {}", i.name), 900, log, || async {
            let c = api.get(&cluster()).await?.unwrap_or_default();
            let ready = c["status"]["instancesStatus"]["healthy"].as_array().cloned().unwrap_or_default();
            let others = ready.iter().filter(|r| **r != i.name.as_str()).count() as u64;
            let wanted = c["spec"]["instances"].as_u64().unwrap_or(1) - 1;
            Ok((others < wanted).then(|| format!("{others} of {wanted} ready")))
        })
        .await?;
        log(format!("a new instance for {} ({why})", i.name));
        api.delete(&Ref::new("v1", "PersistentVolumeClaim", Some(NAMESPACE), &i.name)).await?;
        api.delete(&Ref::new("v1", "Pod", Some(NAMESPACE), &i.name)).await?;
        api.wait(&i.name, 300, log, || async { Ok(instances(api).await?.iter().any(|x| x.disk == i.disk).then(|| "still there".to_owned())) }).await?;
        healthy(api, log).await?;
    }
    // the operator needs a moment to notice a change
    tokio::time::sleep(Duration::from_secs(3)).await;
    healthy(api, log).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instances_move_only_if_they_have_to() {
        let nodes: Vec<Node> = ["a", "b", "c", "d", "d"].iter().enumerate().map(|(i, z)| Node { name: format!("n{i}"), zone: Some((*z).to_owned()) }).collect();
        let at = |places: &[Option<usize>]| -> Vec<Instance> {
            places.iter().enumerate().map(|(i, n)| Instance { name: format!("p{i}"), disk: String::new(), node: n.map(|n| format!("n{n}")), primary: i == 1 }).collect()
        };
        let place = |zones: Option<&[&str]>| {
            let zones: Option<Vec<String>> = zones.map(|z| z.iter().map(|z| (*z).to_owned()).collect());
            Placement::new(&nodes, zones.as_deref()).unwrap()
        };
        let names = |i: &[Option<usize>], p: &Placement| misplaced(&at(i), &nodes, p).into_iter().map(|(i, _)| i.name).collect::<Vec<_>>();
        let all = place(None);
        assert!(names(&[Some(0), Some(1), Some(2)], &all).is_empty());
        // zone `a` is taken away
        assert_eq!(names(&[Some(0), Some(1), Some(2)], &place(Some(&["b", "c", "d"]))), ["p0"]);
        // two in one zone: the primary stays
        assert_eq!(names(&[Some(3), Some(4), Some(2)], &all), ["p0"]);
        // from three zones to the nodes of one
        assert_eq!(names(&[Some(0), Some(1), Some(3)], &place(Some(&["d", "a"]))), ["p1"]);
        // a node that is gone says nothing
        assert!(names(&[Some(9), Some(1), None], &all).is_empty());
    }
}

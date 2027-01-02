//! How many copies there are, and where. Only the nodes and `zones` decide that.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    pub name: String,
    pub zone: Option<String>,
}

/// What no two copies have in common.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Spread {
    /// There is one copy.
    None,
    Nodes,
    Zones,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placement {
    pub spread: Spread,
    /// The zones in use, in order of their names.
    pub zones: Vec<String>,
    /// Keep to these zones, because the cluster lists them.
    pub pinned: bool,
    /// Copies and instances that somebody has chosen.
    pub replicas: Option<u32>,
    pub postgres: Option<u32>,
}

const SAFE: &str = "No confirmed write is lost.";

impl Placement {
    pub fn new(nodes: &[Node], listed: Option<&[String]>) -> Result<Placement, String> {
        let count = |zone: &str| nodes.iter().filter(|n| n.zone.as_deref() == Some(zone)).count();
        if nodes.is_empty() {
            return Err("the cluster has no nodes that take pods".into());
        }
        let mut found: Vec<String> = nodes.iter().filter_map(|n| n.zone.clone()).collect();
        found.sort();
        found.dedup();
        let (mut zones, usable) = match listed {
            Some(listed) => {
                let missing: Vec<&str> = listed.iter().map(String::as_str).filter(|z| count(z) == 0).collect();
                if !missing.is_empty() {
                    let found = if found.is_empty() { "the nodes have no zones".to_owned() } else { format!("the nodes are in {}", found.join(", ")) };
                    return Err(format!("no node is in zone {}; {found}", missing.join(", ")));
                }
                (listed.to_vec(), listed.iter().map(|z| count(z)).sum())
            }
            None => (found, nodes.len()),
        };
        zones.sort();
        let spread = match (zones.len(), usable) {
            // nodes without a zone are in none of them, so they don't count
            (3.., _) => Spread::Zones,
            (_, 3..) => Spread::Nodes,
            _ => Spread::None,
        };
        Ok(Placement { spread, zones, pinned: listed.is_some(), replicas: None, postgres: None })
    }

    /// Copies of everything but PostgreSQL.
    pub fn copies(&self) -> u32 {
        self.replicas.unwrap_or(if self.spread == Spread::None { 1 } else { 2 })
    }

    /// Instances of PostgreSQL. With three, writes go on when one is lost, and none of them is lost.
    pub fn instances(&self) -> u32 {
        self.postgres.unwrap_or(self.spread_over())
    }

    /// The places that what has copies of its data is spread over.
    pub fn spread_over(&self) -> u32 {
        if self.spread == Spread::None { 1 } else { 3 }
    }

    /// The label of the nodes that differs between copies.
    pub fn topology(&self) -> &'static str {
        if self.spread == Spread::Zones { "topology.kubernetes.io/zone" } else { "kubernetes.io/hostname" }
    }

    /// `preferred`: writes are also confirmed while no other instance has them.
    pub fn survives(&self, preferred: bool) -> String {
        let two = if self.zones.len() == 2 { " Two zones count as one: if they lose contact, neither can know whether the other is down." } else { "" };
        if self.spread != Spread::None && self.instances() == 1 {
            return format!("Survives no loss of a disk of PostgreSQL, because it has one instance: the data would be gone.{two}");
        }
        let safe = if preferred { "If more is lost at the same time, so may be the last confirmed writes." } else { SAFE };
        match self.spread {
            Spread::Zones => format!("Survives the loss of one zone. {safe}"),
            Spread::Nodes => format!("Survives the loss of one node, but not of a zone. {safe}{two}"),
            Spread::None => format!("Survives nothing: there is one copy of everything, and if its disk is lost, so is the data. Three nodes or more change that.{two}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(zones: &[&str]) -> Vec<Node> {
        zones.iter().enumerate().map(|(i, z)| Node { name: format!("n{i}"), zone: (!z.is_empty()).then(|| (*z).to_owned()) }).collect()
    }

    fn place(zones: &[&str], listed: Option<&[&str]>) -> Result<Placement, String> {
        let listed: Option<Vec<String>> = listed.map(|l| l.iter().map(|z| (*z).to_owned()).collect());
        Placement::new(&nodes(zones), listed.as_deref())
    }

    #[test]
    fn each_row_of_the_table() {
        for (zones, spread, copies, instances) in [
            (&["a"][..], Spread::None, 1, 1),
            (&["a", "a"], Spread::None, 1, 1),
            (&["", ""], Spread::None, 1, 1),
            (&["a", "a", "a"], Spread::Nodes, 2, 3),
            (&["", "", ""], Spread::Nodes, 2, 3),
            (&["a", "b", "c"], Spread::Zones, 2, 3),
            (&["a", "b", "c", "d"], Spread::Zones, 2, 3),
            // two zones count as one
            (&["a", "b"], Spread::None, 1, 1),
            (&["a", "a", "b"], Spread::Nodes, 2, 3),
        ] {
            let p = place(zones, None).unwrap();
            assert_eq!((p.spread, p.copies(), p.instances()), (spread, copies, instances), "{zones:?}");
        }
    }

    #[test]
    fn listed_zones_need_nodes_and_leave_the_others_out() {
        let all = ["a", "b", "c", "c", "c", ""];
        assert_eq!(place(&all, Some(&["c", "a", "b"])).unwrap().zones, ["a", "b", "c"]);
        assert_eq!(place(&all, Some(&["c"])).unwrap().spread, Spread::Nodes);
        assert_eq!(place(&all, Some(&["a", "b"])).unwrap().spread, Spread::None);
        assert_eq!(place(&all, Some(&["a", "x", "y"])).unwrap_err(), "no node is in zone x, y; the nodes are in a, b, c");
        assert_eq!(place(&[""], Some(&["a"])).unwrap_err(), "no node is in zone a; the nodes have no zones");
        assert!(place(&[], None).is_err());
    }

    #[test]
    fn says_what_it_survives() {
        assert_eq!(place(&["a", "b", "c"], None).unwrap().survives(false), "Survives the loss of one zone. No confirmed write is lost.");
        assert!(place(&["a", "b", "b"], None).unwrap().survives(false).contains("Two zones count as one"));
        assert!(place(&["a"], None).unwrap().survives(false).starts_with("Survives nothing"));
    }
}

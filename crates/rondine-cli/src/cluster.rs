//! `rondine cluster preview | up | down`: what the apps of a Kubernetes cluster share.

use crate::cloud::{confirm, runtime};
use crate::project::{self, Place};
use crate::build;
use clap::{Args, Subcommand};
use rondine_k8s::provision::{local, Change, ClusterSpec, Plan, Program, Target};
use serde_json::Value;
use std::process::Stdio;

#[derive(Args)]
pub struct Which {
    /// The cluster, if the deploy crate has more than one.
    name: Option<String>,
    /// A test cluster on this computer, made with kind. It needs no deploy crate.
    #[arg(long, conflicts_with = "name")]
    local: bool,
}

#[derive(Subcommand)]
pub enum Cmd {
    /// Show what `up` would change, and what the cluster survives (changes nothing).
    Preview {
        #[command(flatten)]
        which: Which,
    },
    /// Create the cluster if it is described with `.on(..)`, and install or upgrade what the apps share: Knative with its gateway, PostgreSQL, the dispatcher that wakes them, and a storage for files if the cluster has none.
    Up {
        #[command(flatten)]
        which: Which,
        /// Apply without asking.
        #[arg(long)]
        yes: bool,
        /// With --yes: also change settings of a Knative that was there before, for everybody who uses it.
        #[arg(long, requires = "yes")]
        change_knative: bool,
    },
    /// Delete what `up` installed, and the cluster if `up` created it. Refuses while the cluster has apps or data.
    Down {
        #[command(flatten)]
        which: Which,
        /// Also delete files: those of a storage in the cluster, which otherwise keep it from being taken down, and the bucket for
        /// backups, which otherwise stays when Rondine deletes a cluster that it created.
        #[arg(long, conflicts_with = "local")]
        delete_data: bool,
        #[arg(long)]
        yes: bool,
    },
}

/// Builds the deploy crate of the clusters and asks it for the one that is meant.
fn described(deploy: Option<&str>, name: Option<&str>) -> Result<(ClusterSpec, Place), String> {
    let (place, package) = project::discover_clusters(deploy)?;
    let out = std::process::Command::new("cargo")
        .args(["run", "--quiet", "-p", &package, "--", "__rondine", "clusters"])
        .current_dir(&place.root)
        .stderr(Stdio::inherit())
        .output()
        .map_err(|e| format!("cannot run cargo: {e}"))?;
    if !out.status.success() {
        return Err(format!("building or running `{package}` failed"));
    }
    let d: Value = serde_json::from_slice(&out.stdout).map_err(|e| format!("`{package}` did not answer the request for its clusters: {e}"))?;
    if d["protocol"] != 1 {
        return Err(format!("`{package}` speaks protocol {} for clusters but this CLI speaks 1; align the rondine-deploy and CLI versions", d["protocol"]));
    }
    let errors: Vec<&str> = d["errors"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    if !errors.is_empty() {
        return Err(format!("`{package}` has problems:\n  {}", errors.join("\n  ")));
    }
    let clusters: Vec<ClusterSpec> = serde_json::from_value(d["clusters"].clone()).map_err(|e| format!("`{package}`: {e}"))?;
    Ok((pick(clusters, name).map_err(|e| format!("`{package}` {e}"))?, place))
}

fn pick(mut clusters: Vec<ClusterSpec>, name: Option<&str>) -> Result<ClusterSpec, String> {
    let names = clusters.iter().map(|c| c.name.clone()).collect::<Vec<_>>().join(", ");
    match name {
        Some(n) => clusters.into_iter().find(|c| c.name == n).ok_or_else(|| format!("has no cluster `{n}`; it has: {names}")),
        None if clusters.len() == 1 => Ok(clusters.remove(0)),
        None if clusters.is_empty() => Err("describes no cluster".into()),
        None => Err(format!("has several clusters; name one of them: {names}")),
    }
}

fn show(name: &str, plan: &Plan) {
    println!("\n{name} ({}):", plan.account);
    for s in &plan.steps {
        let marker = match s.change {
            Change::Create => "+",
            Change::Update(_) => "~",
            Change::Delete => "-",
            Change::Orphan => "?",
            Change::Keep => " ",
            Change::Attention(_) => "!",
        };
        let what = [s.logical.as_str(), s.physical.as_str()].into_iter().filter(|t| !t.is_empty()).collect::<Vec<_>>().join(" ");
        println!("  {marker} {:<14} {what:<52} {}", s.kind, s.change);
    }
    if !plan.survives.is_empty() {
        println!("\n  {}", plan.survives);
    }
    if !plan.costs.is_empty() {
        println!("  {}", plan.costs);
    }
}

fn log(line: String) {
    println!("    {line}");
}

/// Asks, unless `yes`.
fn go_on(yes: bool, question: &str, expected: &str) -> Result<(), String> {
    if yes || confirm(question, expected) {
        Ok(())
    } else {
        Err("nothing was changed".into())
    }
}

pub fn run(deploy: Option<&str>, cmd: Cmd) -> Result<(), String> {
    let which = match &cmd {
        Cmd::Preview { which } | Cmd::Up { which, .. } | Cmd::Down { which, .. } => which,
    };
    let (on_this_computer, name) = (which.local, which.name.clone());
    let (mut spec, place) = if on_this_computer {
        (local::spec(), project::here())
    } else {
        let (spec, place) = described(deploy, name.as_deref())?;
        (spec, Some(place))
    };
    let runtime = runtime()?;
    let missing = on_this_computer && !runtime.block_on(local::exists())?;
    if matches!(cmd, Cmd::Up { .. }) || (matches!(cmd, Cmd::Preview { .. }) && !missing) {
        spec.dispatcher = Some(Program::from_binary(&build::dispatcher(place.as_ref())?)?);
    }
    runtime.block_on(async {
        match cmd {
            Cmd::Preview { .. } if missing => {
                println!("there is no local cluster yet; `rondine cluster up --local` creates one with one node");
                Ok(())
            }
            Cmd::Preview { .. } => {
                show(&spec.name, &Target::connect(spec.clone()).await?.plan().await?);
                Ok(())
            }
            Cmd::Up { yes, change_knative, .. } => {
                let mut yes = yes;
                if missing {
                    go_on(yes, "Create a cluster on this computer, in Docker? Type yes:", "yes")?;
                    yes = true;
                    log("create the cluster".into());
                    local::create().await?;
                }
                let cluster = Target::connect(spec.clone()).await?;
                let plan = cluster.plan().await?;
                show(&spec.name, &plan);
                if !plan.foreign.is_empty() {
                    println!("\n  The Knative in this cluster was there before. These settings change for everybody who uses it:");
                    plan.foreign.iter().for_each(|f| println!("    {f}"));
                    if yes && !change_knative {
                        return Err("nothing was changed; add --change-knative if that is fine".into());
                    }
                }
                if plan.has_changes() {
                    go_on(yes, &format!("\nChange the cluster `{}` at {}? Type yes:", spec.name, plan.account), "yes")?;
                }
                // also without changes: an `up` that was interrupted may have left something that isn't ready
                let done = cluster.apply(change_knative || !plan.foreign.is_empty(), log).await?;
                println!("\n  `{}` is ready", spec.name);
                if on_this_computer {
                    println!("  apps will answer at http://<app>.{}:{}", local::DOMAIN, local::PORT);
                } else if let (Some(domain), Some(address)) = (&spec.domain, &done.address) {
                    let kind = if address.parse::<std::net::IpAddr>().is_ok_and(|a| a.is_ipv6()) {
                        "AAAA"
                    } else if address.parse::<std::net::IpAddr>().is_ok() {
                        "A"
                    } else {
                        "CNAME"
                    };
                    println!("  add this DNS record, if it isn't there yet:  {kind}  *.{domain}  {address}");
                }
                Ok(())
            }
            Cmd::Down { yes, .. } if on_this_computer => {
                if missing {
                    println!("there is no local cluster");
                    return Ok(());
                }
                go_on(yes, "Delete the cluster on this computer, with all its data? Type yes:", "yes")?;
                local::delete().await
            }
            Cmd::Down { yes, delete_data, .. } => {
                let cluster = Target::connect(spec.clone()).await?;
                let plan = cluster.plan_down(delete_data).await?;
                if !plan.has_changes() {
                    println!("There is nothing of `{}` to delete", spec.name);
                    plan.steps.iter().for_each(|s| println!("  {} {}: {}", s.kind, s.physical, s.change));
                    return Ok(());
                }
                show(&spec.name, &plan);
                go_on(yes, &format!("\nDelete all this from `{}`? Type its name:", spec.name), &spec.name)?;
                cluster.down(delete_data, log).await
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_cluster_needs_no_name() {
        let all = |names: &[&str]| names.iter().map(|n| ClusterSpec { name: (*n).into(), ..Default::default() }).collect::<Vec<_>>();
        assert_eq!(pick(all(&["a"]), None).unwrap().name, "a");
        assert_eq!(pick(all(&["a", "b"]), Some("b")).unwrap().name, "b");
        assert!(pick(all(&["a", "b"]), None).unwrap_err().contains("a, b"));
        assert!(pick(all(&["a"]), Some("x")).unwrap_err().contains("no cluster `x`"));
        assert!(pick(all(&[]), None).is_err());
    }
}

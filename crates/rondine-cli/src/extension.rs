//! Runs the extensions of a target. They are Rust code in the deploy crate, so its binary runs
//! them; this side tells it the real resource names and reads the plan back.

use crate::project::Project;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::process::Command;

/// What extensions are told about a target.
pub struct Request<'a> {
    pub env: &'a str,
    pub target: &'a str,
    pub names: BTreeMap<String, String>,
    pub url: Option<String>,
    /// AWS profile and endpoint, if the target uses them.
    pub profile: Option<String>,
    pub endpoint: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Plan,
    Apply,
    Down { delete_data: bool },
}

/// Runs one phase; returns the planned steps (empty for the other phases). What extensions print
/// goes straight to the terminal.
pub fn run(p: &Project, phase: Phase, r: &Request<'_>) -> Result<Vec<Value>, String> {
    let (name, delete_data) = match phase {
        Phase::Plan => ("plan", false),
        Phase::Apply => ("apply", false),
        Phase::Down { delete_data } => ("down", delete_data),
    };
    let dir = p.root.join(".rondine").join(format!("extension-{}", std::process::id()));
    let io = |e: std::io::Error| format!("cannot use {}: {e}", dir.display());
    std::fs::create_dir_all(&dir).map_err(io)?;
    let (request, response) = (dir.join("request.json"), dir.join("response.json"));
    let body = json!({
        "app": p.member, "env": r.env, "target": r.target, "delete_data": delete_data, "names": r.names,
        "url": r.url, "profile": r.profile, "endpoint": r.endpoint,
    });
    let result = std::fs::write(&request, body.to_string()).map_err(io).and_then(|()| {
        let status = Command::new("cargo")
            .args(["run", "--quiet", "-p", &p.deploy.name, "--", "__rondine", "extension", name])
            .args([&request, &response])
            .current_dir(&p.root)
            .status()
            .map_err(|e| format!("cannot run cargo: {e}"))?;
        if !status.success() {
            return Err(format!("the extensions of target `{}` failed (see above)", r.target));
        }
        let answer: Value = serde_json::from_slice(&std::fs::read(&response).map_err(io)?)
            .map_err(|e| format!("unexpected answer from the extensions of `{}`: {e}", r.target))?;
        Ok(answer["steps"].as_array().cloned().unwrap_or_default())
    });
    let _ = std::fs::remove_dir_all(&dir);
    result
}

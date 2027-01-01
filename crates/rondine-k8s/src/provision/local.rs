//! A test cluster on this computer, made with [kind](https://kind.sigs.k8s.io).

use super::parts::LOCAL_NODE_PORT;
use super::{ClusterSpec, Result, StorageSpec};
use std::process::Stdio;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

pub const NAME: &str = "rondine";
/// Where the apps of the cluster answer on this computer.
pub const PORT: u16 = 8080;
/// Browsers and most other programs know that every name below `localhost` is this computer.
pub const DOMAIN: &str = "localhost";

pub fn spec() -> ClusterSpec {
    ClusterSpec { name: NAME.into(), context: Some(format!("kind-{NAME}")), region: Some("local".into()), domain: Some(DOMAIN.into()), storage: Some(StorageSpec::InCluster { disk_gb: None, storage_class: None }), local: true, ..Default::default() }
}

async fn kind(args: &[&str], input: &str) -> Result<String> {
    let run = || async {
        let mut child = Command::new("kind").args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(input.as_bytes()).await?;
        }
        child.wait_with_output().await
    };
    let out = run().await.map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => "a local cluster needs `kind` and Docker: https://kind.sigs.k8s.io/docs/user/quick-start/#installation".to_owned(),
        _ => format!("cannot run kind: {e}"),
    })?;
    if !out.status.success() {
        return Err(format!("kind: {}", String::from_utf8_lossy(&out.stderr).trim()));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

pub async fn exists() -> Result<bool> {
    Ok(kind(&["get", "clusters"], "").await?.lines().any(|l| l.trim() == NAME))
}

/// Creates the cluster, with one node.
pub async fn create() -> Result<()> {
    let config = format!(
        "kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\nnodes:\n- role: control-plane\n  extraPortMappings:\n  \
         - {{ containerPort: {LOCAL_NODE_PORT}, hostPort: {PORT}, listenAddress: 127.0.0.1 }}\n"
    );
    kind(&["create", "cluster", "--name", NAME, "--config", "-", "--wait", "120s"], &config).await.map(drop)
}

pub async fn delete() -> Result<()> {
    kind(&["delete", "cluster", "--name", NAME], "").await.map(drop)
}

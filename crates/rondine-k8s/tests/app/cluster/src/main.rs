//! The cluster that the app runs in. tests/apps.rs only takes the program of the dispatcher from it.

use rondine_deploy::k8s;

fn main() {
    let context = std::env::var("NOTES_CONTEXT").unwrap_or_else(|_| "kind-rondine".into());
    rondine_deploy::run_clusters([k8s::cluster("test").context(&context).domain("apps.test").postgres(|p| p.disk_gb(1)).storage(k8s::in_cluster().disk_gb(1))])
}

//! The cluster that the app runs in. tests/apps.rs only takes the program of the dispatcher from it, unless the cluster is cut off from
//! the internet: `NOTES_REGISTRY` is then the registry that has all images, and `NOTES_AUTHORITY` the file with the authority.

use rondine_deploy::k8s;
use serde_json::json;

fn main() {
    let context = std::env::var("NOTES_CONTEXT").unwrap_or_else(|_| "kind-rondine".into());
    let cluster = k8s::cluster("test").context(&context).postgres(|p| p.disk_gb(1)).storage(k8s::in_cluster().disk_gb(1));
    let cluster = match (std::env::var("NOTES_REGISTRY"), std::env::var("NOTES_AUTHORITY")) {
        (Ok(registry), Ok(authority)) => {
            // kind gives nobody a load balancer
            let gateway = json!({ "spec": { "type": "NodePort", "ports": [
                { "name": "http2", "port": 80, "protocol": "TCP", "targetPort": 8080, "nodePort": 31080 },
                { "name": "https", "port": 443, "protocol": "TCP", "targetPort": 8443, "nodePort": 31443 },
            ] } });
            cluster
                .domain("apps.example.com")
                .authority(&std::fs::read_to_string(authority).unwrap())
                .certificate("apps-tls")
                .registry(&registry)
                .images_from(&format!("{registry}/mirror"))
                .pull_secret("pull")
                .replicas(1)
                .postgres(|p| p.disk_gb(1).instances(1))
                .patch("Service", "kourier", gateway)
        }
        _ => cluster.domain("apps.test"),
    };
    rondine_deploy::run_clusters([cluster])
}

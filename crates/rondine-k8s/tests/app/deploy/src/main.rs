use rondine_deploy::{k8s, prelude::*};
use serde_json::json;

fn main() {
    rondine_deploy::run(notes::app(), environments())
}

fn environments() -> Environments {
    let var = |name: &str| std::env::var(name).ok();
    let small = || json!({ "spec": { "template": { "spec": { "containers": [{ "resources": { "requests": { "cpu": "100m", "memory": "64Mi" }, "limits": { "memory": "64Mi" } } }] } } } });
    let mut target = k8s::target("here").context(&var("NOTES_CONTEXT").unwrap_or_else(|| "kind-rondine".into())).memory_mb(128);
    if let Some(r) = var("NOTES_REGISTRY") {
        target = target.registry(&r).pull_secret("pull");
    }
    
    target = match var("NOTES_OPTIONS").as_deref() {
        Some("all") => target
            .max_instances(7)
            .requests_per_instance(33)
            .always_on(1)
            .cpu(0.05)
            .cpu_limit(1.5)
            .scale_to_zero_after(7.minutes())
            .scale_down_delay(20.seconds())
            .node_selector("kubernetes.io/os", "linux")
            .toleration("for", "apps", "NoSchedule")
            .work(|w| w.memory_mb(160).max_instances(5).requests_per_instance(4).cpu(0.06).scale_to_zero_after(8.minutes()))
            .patch(k8s::Part::Web, json!({ "metadata": { "annotations": { "example.com/team": "shop" } }, "spec": { "template": { "spec": { "containers": [{ "env": [{ "name": "EXTRA", "value": "1" }] }] } } } }))
            .patch(k8s::Part::Work, json!({ "spec": { "template": { "spec": { "timeoutSeconds": 600 } } } })),
        // Knative looks at the last seconds instead of the last minute
        Some("sleepy") => {
            let soon = || json!({ "spec": { "template": { "metadata": { "annotations": { "autoscaling.knative.dev/window": "10s" } } } } });
            target.scale_to_zero_after(1.seconds()).patch(k8s::Part::Web, soon()).patch(k8s::Part::Work, soon())
        }
        Some("another image") => target.patch(k8s::Part::Web, json!({ "spec": { "template": { "spec": { "containers": [{ "image": "x" }] } } } })),
        Some("a feature") => target.patch(k8s::Part::Web, json!({ "spec": { "template": { "spec": { "hostNetwork": true } } } })),
        Some("dedicated") => target.postgres(k8s::dedicated().disk_gb(1).memory_mb(300).parameter("work_mem", "5MB")),
        Some("one instance") => target.postgres(k8s::dedicated().disk_gb(1).instances(1)),
        Some("one instance is fine") => target.postgres(k8s::dedicated().disk_gb(1).instances(1)).accept_data_loss(),
        Some("elsewhere") => target.postgres(k8s::existing("elsewhere")).storage(k8s::s3(&var("NOTES_STORAGE").unwrap())),
        Some("small jobs") => target.patch(k8s::Part::Jobs, small()),
        _ => target,
    };
    let env = if var("NOTES_PRODUCTION").is_some() { Env::new().production().no_backups() } else { Env::new() };
    let env = if var("NOTES_PRIVATE").is_some() { env.private() } else { env };
    let env = match var("NOTES_RECEIPTS") {
        // next to the cluster
        Some(_) => env
            .sign_in(oidc("https://sign-in.acme.test:8443/realms/acme").audience("notes"))
            .telemetry(otlp("https://models.acme.test:8443"))
            .var("MODEL_ASSISTANT", "openai:tiny@https://models.acme.test:8443/v1")
            .var("EMAIL_RECEIPTS", "Acme <orders@acme.test>")
            .var("EMAIL_SMTP", "smtp://shop@mail.acme.test:1025")
            .secret("MODEL_KEY")
            .secret("EMAIL_KEY"),
        None => env,
    };
    Environments::new().env("test", env.target(target).secret("PASSWORD")).default_env("test")
}

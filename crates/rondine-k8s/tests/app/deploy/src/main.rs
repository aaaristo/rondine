use rondine_deploy::{k8s, prelude::*};

fn main() {
    rondine_deploy::run(notes::app(), environments())
}

fn environments() -> Environments {
    let var = |name: &str| std::env::var(name).ok();
    let mut target = k8s::target("here").context(&var("NOTES_CONTEXT").unwrap_or_else(|| "kind-rondine".into())).memory_mb(128);
    if let Some(r) = var("NOTES_REGISTRY") {
        target = target.registry(&r).pull_secret("pull");
    }
    Environments::new().env("test", Env::new().target(target).secret("PASSWORD")).default_env("test")
}

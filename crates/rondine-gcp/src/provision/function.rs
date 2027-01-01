//! The Cloud Run service that runs the app, and the repository of its images.

use super::permissions::uses_vertex;
use super::restore::{database_label, DATABASE};
use super::spec::{ManifestSpec, TargetSpec};
use super::target::{create, get_opt, identity, step, Artifact, Change, Clients, Step, Target};
use super::{api_err, check_owner, labels_of, object, wait_op, Labels};
use crate::bindings::env_key;
use reqwest::Method;
use rondine::compute::Compute;
use rondine::cors::ALLOWED_ORIGINS_VAR;
use rondine::{Error, Result};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::time::Duration;

/// Label values hold at most 63 characters.
pub(super) fn code_label(hash: &str) -> String {
    hash.chars().take(40).collect()
}

/// The service's environment: the bindings contract plus variables. Secrets are references
/// (version resource names), never values.
pub(crate) fn service_env(x: &Target<'_>, m: &ManifestSpec) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    let mut set = |k: String, v: String| {
        env.insert(k, v);
    };
    let t = x.t;
    set("RONDINE_REGION".into(), t.target.clone());
    set("RONDINE_TARGET".into(), t.target.clone());
    set("RONDINE_GCP_PROJECT".into(), x.project.clone());
    if uses_vertex(t, m) {
        set("RONDINE_GCP_LOCATION".into(), t.region.clone());
    }
    set("RONDINE_FIRESTORE_DATABASE".into(), x.n.database());
    for tb in &m.tables {
        set(format!("RONDINE_TABLE_{}", env_key(&tb.name)), x.n.collection(&tb.name));
    }
    for b in &m.buckets {
        set(format!("RONDINE_BUCKET_{}", env_key(&b.name)), x.bucket(&b.name));
    }
    for q in &m.queues {
        set(format!("RONDINE_QUEUE_{}", env_key(&q.name)), x.topic(&q.name));
        set(format!("RONDINE_DEADLETTER_{}", env_key(&q.name)), x.dead_letter_topic(&q.name));
    }
    if !m.queues.is_empty() {
        set("RONDINE_TASKS_QUEUE".into(), x.tasks_queue());
    }
    let changes = m.change_tables();
    if !changes.is_empty() {
        set("RONDINE_OUTBOX".into(), x.n.outbox());
        set("RONDINE_CHANGE_TABLES".into(), changes.join(","));
    }
    set("RONDINE_OPERATE".into(), x.n.operate());
    if !m.jobs.is_empty() {
        // the same address for every target of Google Cloud, also in tests
        set(crate::jobs::JOBS_VAR.into(), format!("https://run.googleapis.com/v2/{}/jobs/{}", x.location(), x.n.jobs()));
    }
    for s in &m.secrets {
        set(format!("RONDINE_SECRET_{}", s.name), x.secret(&s.name).1);
    }
    set("RONDINE_SERVICE_URL".into(), x.service_url());
    set("RONDINE_SERVICE_ACCOUNT".into(), x.runtime_email());
    set("RONDINE_EVENTS_INVOKER".into(), x.events_email());
    set("RONDINE_EVENTS_AUDIENCE".into(), x.service_url());
    for v in &m.vars {
        if let Some(value) = t.vars.get(&v.name).or(v.default.as_ref()) {
            set(v.name.clone(), value.clone());
        }
    }
    for name in rondine::log::SETTINGS {
        if let Some(value) = t.vars.get(name) {
            set(name.into(), value.clone());
        }
    }
    if t.private {
        set(rondine::calls::PRIVATE_VAR.into(), "1".into());
    }
    let of = |app: &str, at: &rondine::calls::Callee| x.beside(&t.callee(app, at)).service_url();
    if let Some(v) = rondine::calls::addresses(&m.calls, &t.callees, |app, at| format!("run:{}", of(app, at))) {
        set(rondine::calls::CALLS_VAR.into(), v);
    }
    for (k, v) in rondine::front::vars(&t.domain) {
        set(k.into(), v);
    }
    if let Some(a) = &t.assets {
        set(rondine::assets::ASSETS_VAR.into(), a.id.clone());
    }
    if !t.allowed_origins.is_empty() {
        set(ALLOWED_ORIGINS_VAR.into(), t.allowed_origins.join(" "));
    }
    env
}

/// The settings the service was deployed with.
const COMPUTE_LABEL: &str = "rondine-compute";

/// CPUs and memory: Cloud Run wants more CPUs with more memory.
fn size(memory_mb: u32) -> (&'static str, String) {
    let cpu = match memory_mb {
        0..=4096 => "1",
        4097..=8192 => "2",
        8193..=16_384 => "4",
        16_385..=24_576 => "6",
        _ => "8",
    };
    (cpu, format!("{memory_mb}Mi"))
}

fn service_body(x: &Target<'_>, m: &ManifestSpec, image: &str, code: &str) -> Value {
    let env: Vec<Value> = service_env(x, m).into_iter().map(|(k, v)| json!({ "name": k, "value": v })).collect();
    let mut labels = Labels::of(x.t).pairs("service");
    labels.push(("rondine-code".into(), code_label(code)));
    labels.push((COMPUTE_LABEL.into(), x.t.compute.label()));
    let (cpu, memory) = size(x.t.compute.memory_mb.unwrap_or(512));
    let mut scaling = Map::new();
    if let Some(n) = x.t.compute.max_instances {
        scaling.insert("maxInstanceCount".into(), json!(n));
    }
    if let Some(n) = x.t.compute.always_on {
        scaling.insert("minInstanceCount".into(), json!(n));
    }
    json!({
        "labels": object(labels),
        "ingress": "INGRESS_TRAFFIC_ALL",
        "template": {
            "serviceAccount": x.runtime_email(),
            // streaming responses last up to the portable 14 minutes; buffered requests are
            // cut at their own deadline by the service itself
            "timeout": "900s",
            "maxInstanceRequestConcurrency": x.t.compute.requests_per_instance.unwrap_or(80),
            "scaling": scaling,
            "containers": [{
                "image": image,
                "env": env,
                "ports": [{ "containerPort": 8080 }],
                // with `limits` set, Cloud Run bills idle instances too unless `cpuIdle` says otherwise
                "resources": { "limits": { "cpu": cpu, "memory": memory }, "cpuIdle": x.t.cpu_idle, "startupCpuBoost": x.t.startup_cpu_boost },
            }],
        },
    })
}

pub(super) async fn service_exists(c: &Clients, name: &str) -> Result<bool> {
    Ok(get_opt(c, &format!("{}/v2/{name}", c.apis.run), "get Cloud Run service").await?.is_some())
}

pub(super) async fn run_service(c: &Clients, x: &Target<'_>) -> Result<Option<Value>> {
    get_opt(c, &format!("{}/v2/{}", c.apis.run, x.service_name()), "get Cloud Run service").await
}

/// What changes in the CPU settings of a deployed service. Cloud Run leaves out those that are off.
fn cpu_changes(service: &Value, t: &TargetSpec) -> Option<String> {
    let resources = &service["template"]["containers"][0]["resources"];
    let mut changes = Vec::new();
    if (resources["cpuIdle"] == true) != t.cpu_idle {
        changes.push(if t.cpu_idle { "CPU: always → only during requests" } else { "CPU: only during requests → always" });
    }
    if (resources["startupCpuBoost"] == true) != t.startup_cpu_boost {
        changes.push(if t.startup_cpu_boost { "more CPU while starting: off → on" } else { "more CPU while starting: on → off" });
    }
    (!changes.is_empty()).then(|| changes.join(", "))
}

pub(super) fn env_of(service: &Value) -> BTreeMap<String, String> {
    service["template"]["containers"][0]["env"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|e| Some((e["name"].as_str()?.to_owned(), e["value"].as_str().unwrap_or_default().to_owned())))
        .collect()
}

pub(super) async fn plan_repository(c: &Clients, x: &Target<'_>, steps: &mut Vec<Step>) -> Result<()> {
    let repo = x.repository();
    let change = if get_opt(c, &format!("{}/v1/{repo}", c.apis.artifactregistry), "get repository").await?.is_some() { Change::Keep } else { Change::Create };
    steps.push(step("repository", "images", &repo, change));
    Ok(())
}

pub(super) async fn plan_service(c: &Clients, x: &Target<'_>, m: &ManifestSpec, artifact_hash: Option<&str>, steps: &mut Vec<Step>) -> Result<()> {
    let t = x.t;
    let service = run_service(c, x).await?;
    match &service {
        None => steps.push(step("service", "app", &x.service_name(), Change::Create)),
        Some(s) => {
            check_owner("Cloud Run service", &x.service_name(), &labels_of(s), t)?;
            let deployed = labels_of(s).get("rondine-code").cloned();
            let failed = s["terminalCondition"]["state"] == "CONDITION_FAILED";
            let had = Compute::from_label(labels_of(s).get(COMPUTE_LABEL).map(String::as_str));
            let change = if failed {
                Change::Update("the last revision failed; it will be redeployed".into())
            } else if artifact_hash.is_some_and(|h| Some(code_label(h)) != deployed) {
                let cpu = cpu_changes(s, t).map(|c| format!(", {c}")).unwrap_or_default();
                Change::Update(t.compute.new_code(&had) + &cpu)
            } else if let Some(changes) = [t.compute.changes_from(&had), cpu_changes(s, t)].into_iter().flatten().reduce(|a, b| format!("{a}, {b}")) {
                Change::Update(changes)
            } else if env_of(s) != service_env(x, m) {
                Change::Update("configuration".into())
            } else {
                Change::Keep
            };
            steps.push(step("service", "app", &x.service_name(), change));
        }
    }
    Ok(())
}

pub(super) async fn ensure_repository(c: &Clients, x: &Target<'_>) -> Result<()> {
    let repo = x.repository();
    match get_opt(c, &format!("{}/v1/{repo}", c.apis.artifactregistry), "get repository").await? {
        Some(v) => check_owner("repository", &repo, &labels_of(&v), x.t),
        None => {
            let url = format!("{}/v1/{}/repositories?repositoryId={}", c.apis.artifactregistry, x.location(), x.n.repository());
            let mut labels = Labels::of(x.t).json("images");
            if let Some(database) = database_label(x.t.database) {
                labels[DATABASE] = json!(database);
            }
            let body = json!({ "format": "DOCKER", "labels": labels, "description": "rondine service images" });
            if let Some(op) = create(c, &url, &body, "create repository").await? {
                wait_op(&c.rest, &format!("{}/v1", c.apis.artifactregistry), op, "create repository").await?;
            }
            Ok(())
        }
    }
}

pub(super) async fn apply_service(c: &Clients, x: &Target<'_>, m: &ManifestSpec, image_ref: &str, artifact: &Artifact, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    let body = service_body(x, m, image_ref, &artifact.hash);
    let run = format!("{}/v2", c.apis.run);
    match run_service(c, x).await? {
        None => {
            let url = format!("{run}/{}/services?serviceId={}", x.location(), x.n.service());
            if let Some(op) = create(c, &url, &body, "create Cloud Run service").await? {
                wait_op(&c.rest, &run, op, "create Cloud Run service").await?;
            }
            log(format!("service {} (created)", x.n.service()));
        }
        Some(s) => {
            check_owner("Cloud Run service", &x.service_name(), &labels_of(&s), t)?;
            let op = c.rest.json(Method::PATCH, &format!("{run}/{}", x.service_name()), Some(&body)).await.map_err(api_err("update Cloud Run service"))?;
            wait_op(&c.rest, &run, op, "update Cloud Run service").await?;
            log(format!("service {} (updated)", x.n.service()));
        }
    }
    Ok(())
}

pub(super) async fn delete_service(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    let run = format!("{}/v2", c.apis.run);
    if let Some(s) = run_service(c, x).await? {
        check_owner("Cloud Run service", &x.service_name(), &labels_of(&s), t)?;
        match c.rest.json(Method::DELETE, &format!("{run}/{}", x.service_name()), None).await {
            Ok(op) => {
                wait_op(&c.rest, &run, op, "delete Cloud Run service").await?;
                log(format!("service {}", x.n.service()));
            }
            Err(e) if e.is_not_found() => {}
            Err(e) => return Err(api_err("delete Cloud Run service")(e)),
        }
    }
    Ok(())
}

pub(super) async fn delete_repository(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    let repo = x.repository();
    if let Some(v) = get_opt(c, &format!("{}/v1/{repo}", c.apis.artifactregistry), "get repository").await? {
        check_owner("repository", &repo, &labels_of(&v), t)?;
        if let Ok(op) = c.rest.json(Method::DELETE, &format!("{}/v1/{repo}", c.apis.artifactregistry), None).await {
            wait_op(&c.rest, &format!("{}/v1", c.apis.artifactregistry), op, "delete repository").await?;
            log(format!("repository {repo} (images deleted)"));
        }
    }
    Ok(())
}

/// Asks the deployed app to do something (see [`rondine::operate`]); the ticket is in the app's Firestore database.
pub async fn operate(c: &Clients, t: &TargetSpec, op: &rondine::operate::Operation) -> Result<Value> {
    let x = identity(c, t).await?;
    let service = run_service(c, &x).await?.ok_or_else(|| Error::invalid("nothing is deployed here; run `rondine up` first"))?;
    check_owner("Cloud Run service", &x.n.service(), &labels_of(&service), t)?;
    let env = env_of(&service);
    let (Some(db), Some(collection)) = (env.get("RONDINE_FIRESTORE_DATABASE"), env.get("RONDINE_OPERATE")) else {
        return Err(Error::unavailable("the app does not accept this command; deploy it with this version of Rondine first"));
    };
    let key = crate::rest::random_hex(32);
    let now = rondine::Timestamp::from_millis(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as i64);
    let ticket = rondine::operate::Ticket::new(crate::rest::sha256_hex(key.as_bytes()), now);
    let root = format!("projects/{}/databases/{db}/documents", x.project);
    let commit = format!("{}/v1/{root}:commit", c.apis.firestore);
    let doc = format!("{root}/{collection}/{}", ticket.hash);
    let fields = json!({ "until": { "integerValue": ticket.until.to_string() } });
    c.rest.post(&commit, &json!({ "writes": [{ "update": { "name": doc, "fields": fields } }] })).await.map_err(api_err("store ticket"))?;

    let ask = async {
        let url = format!("{}{}", x.service_url(), rondine::operate::ROUTE);
        let mut req = crate::rest::http_client().post(url).header(rondine::operate::KEY_HEADER, &key).header("content-type", "application/json").body(serde_json::to_vec(op)?);
        if t.private {
            req = req.bearer_auth(super::token::gcloud_identity_token().await?);
        }
        let failed = |e: reqwest::Error| Error::unavailable(format!("the app: {}", e.without_url()));
        let res = req.timeout(Duration::from_secs(120)).send().await.map_err(failed)?;
        let status = res.status().as_u16();
        if t.private && matches!(status, 401 | 403) {
            return Err(Error::unavailable("Cloud Run refused the request: this app is private, so you need the role `roles/run.invoker` on it"));
        }
        rondine::operate::Answer::from_http(status, &res.bytes().await.map_err(failed)?)
    };
    let answer = ask.await;
    // it expires anyway
    let _ = c.rest.post(&commit, &json!({ "writes": [{ "delete": doc }] })).await;
    answer
}

#[cfg(test)]
mod tests {
    use super::super::spec::test_target;
    use super::super::target::tests::{manifest, target};
    use super::*;

    #[test]
    fn the_service_gets_the_bindings_contract() {
        let mut t = test_target("orders", "prod", "gcp-us");
        t.vars.insert("SUPPORT_EMAIL".into(), "help@acme.com".into());
        t.vars.insert(rondine::sign_in::SIGN_IN_VAR.into(), "who".into());
        t.secret_refs.insert("STRIPE_KEY".into(), "projects/shared/secrets/stripe".into());
        let x = target(&t);
        let env = service_env(&x, &manifest());
        assert_eq!(env["RONDINE_REGION"], "gcp-us");
        assert_eq!(env["RONDINE_GCP_PROJECT"], "acme-orders");
        assert_eq!(env["RONDINE_TABLE_ORDERS"], "orders-prod-gcp-us-orders");
        assert!(env["RONDINE_BUCKET_INVOICES"].starts_with("orders-prod-gcp-us-invoices-"));
        assert_eq!(env["RONDINE_QUEUE_RENDER_INVOICE"], "projects/acme-orders/topics/orders-prod-gcp-us-render-invoice");
        assert_eq!(env["RONDINE_DEADLETTER_RENDER_INVOICE"], "projects/acme-orders/topics/orders-prod-gcp-us-render-invoice-dlq");
        assert_eq!(env["RONDINE_TASKS_QUEUE"], "projects/acme-orders/locations/us-central1/queues/orders-prod-gcp-us-delayed");
        assert_eq!(env["RONDINE_OUTBOX"], "orders-prod-gcp-us--outbox");
        assert_eq!(env["RONDINE_CHANGE_TABLES"], "orders");
        assert_eq!(env["RONDINE_SECRET_WEBHOOK_TOKEN"], "projects/acme-orders/secrets/orders-prod-gcp-us-WEBHOOK_TOKEN/versions/latest");
        assert_eq!(env["RONDINE_SECRET_STRIPE_KEY"], "projects/shared/secrets/stripe/versions/latest");
        assert_eq!(env["RONDINE_SERVICE_URL"], "https://orders-prod-gcp-us-123456789012.us-central1.run.app");
        assert_eq!(env["RONDINE_EVENTS_AUDIENCE"], env["RONDINE_SERVICE_URL"]);
        assert_eq!(env["RONDINE_EVENTS_INVOKER"], "orders-prod-gcp-us-ev@acme-orders.iam.gserviceaccount.com");
        assert_eq!(env["RONDINE_SERVICE_ACCOUNT"], "orders-prod-gcp-us-run@acme-orders.iam.gserviceaccount.com");
        assert_eq!(env["SUPPORT_EMAIL"], "help@acme.com");
        assert_eq!(env["FOOTER"], "thanks");
        assert_eq!(env[rondine::sign_in::SIGN_IN_VAR], "who");
        // the environment the runtime parses is exactly what the provisioner sets
        let b = crate::Bindings::from_vars(env.clone());
        assert_eq!(b.table("orders").unwrap(), "orders-prod-gcp-us-orders");
        assert!(b.feeds_changes("orders") && !b.feeds_changes("idempotency"));
        assert_eq!(b.events_audience, [env["RONDINE_SERVICE_URL"].clone()]);
        assert_eq!(b.dead_letter("render-invoice"), Some(env["RONDINE_DEADLETTER_RENDER_INVOICE"].as_str()));

        let body = service_body(&x, &manifest(), "img@sha256:abc", &"f".repeat(64));
        assert_eq!(body["labels"]["rondine-code"].as_str().unwrap().len(), 40);
        assert_eq!(body["labels"]["rondine-env"], "prod");
        assert_eq!(body["template"]["serviceAccount"], env["RONDINE_SERVICE_ACCOUNT"]);
        assert!(!body.to_string().contains("help@acme.co") || env_of(&body)["SUPPORT_EMAIL"] == "help@acme.com");
        assert_eq!(env_of(&body), env);
        assert_eq!(body["template"]["containers"][0]["resources"]["limits"], json!({ "cpu": "1", "memory": "512Mi" }));

        t.compute = Compute { memory_mb: Some(8192), max_instances: Some(5), requests_per_instance: Some(10), always_on: Some(1) };
        let x = target(&t);
        let body = service_body(&x, &manifest(), "img@sha256:abc", "f");
        assert_eq!(body["labels"][COMPUTE_LABEL], "m8192-i5-r10-a1");
        assert_eq!(body["template"]["scaling"], json!({ "minInstanceCount": 1, "maxInstanceCount": 5 }));
        assert_eq!(body["template"]["maxInstanceRequestConcurrency"], 10);
        assert_eq!(body["template"]["containers"][0]["resources"]["limits"], json!({ "cpu": "2", "memory": "8192Mi" }));
    }

    #[test]
    fn cpu_settings_follow_the_target() {
        let mut t = test_target("orders", "prod", "gcp-us");
        let resources = |t: &TargetSpec| service_body(&target(t), &manifest(), "img", "f")["template"]["containers"][0]["resources"].clone();
        let service = |resources: Value| json!({ "template": { "containers": [{ "resources": resources }] } });
        let standard = service(resources(&t));
        // what versions of Rondine before these settings deployed
        let old = service(json!({ "limits": { "cpu": "1", "memory": "512Mi" } }));
        assert_eq!(cpu_changes(&standard, &t), None);
        assert_eq!(cpu_changes(&old, &t).unwrap(), "CPU: always → only during requests, more CPU while starting: off → on");

        (t.cpu_idle, t.startup_cpu_boost) = (false, false);
        assert_eq!((&resources(&t)["cpuIdle"], &resources(&t)["startupCpuBoost"]), (&json!(false), &json!(false)));
        assert_eq!(cpu_changes(&old, &t), None);
        assert_eq!(cpu_changes(&service(resources(&t)), &t), None);
        assert_eq!(cpu_changes(&standard, &t).unwrap(), "CPU: only during requests → always, more CPU while starting: on → off");
    }
}

//! Service accounts, the role for models, and who may do what: every IAM binding.

use super::function::{run_service, service_exists};
use super::iam::{self, grant, has_member, revoke, Member, PolicyApi};
use super::spec::{Database, ManifestSpec, TargetSpec};
use super::target::{create, get_opt, step, Change, Clients, Step, Target};
use super::{api_err, check_owner, delete, labels_in_description, Labels};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::time::Duration;

/// Google's own roles for models include far more, such as deleting data sets.
const MODELS_ROLE: &str = "rondineModels";
const MODELS_PERMISSION: &str = "aiplatform.endpoints.predict";

fn models_role(x: &Target<'_>) -> String {
    format!("projects/{}/roles/{MODELS_ROLE}", x.project)
}

/// Whether this environment chose a model on Vertex AI.
pub(super) fn uses_vertex(t: &TargetSpec, m: &ManifestSpec) -> bool {
    m.models.iter().any(|model| {
        let default = m.vars.iter().find(|v| v.name == model.var).and_then(|v| v.default.as_ref());
        let setting = t.vars.get(&model.var).or(default);
        setting.is_some_and(|s| rondine::hosted::chosen(s).any(|h| h.service == "vertex"))
    })
}

/// One IAM binding rondine needs.
#[derive(Debug, Clone)]
pub(crate) struct Grant {
    pub api: PolicyApi,
    pub role: String,
    pub member: Member,
    /// Only where this is true.
    pub condition: Option<String>,
    pub what: String,
}

const DATA_ROLE: &str = "roles/datastore.user";

/// Limits the role for Firestore to the database in use; `None` for the whole project.
fn data_condition(x: &Target<'_>) -> Option<String> {
    (x.t.database != Database::Project).then(|| format!("resource.name == \"{}\"", x.database()))
}

fn project_policy(c: &Clients, x: &Target<'_>) -> PolicyApi {
    PolicyApi::Methods { resource_url: format!("{}/v1/projects/{}", c.apis.resourcemanager, x.project) }
}

/// Firestore has no per-collection IAM; the database is the narrowest scope.
fn data_grant(c: &Clients, x: &Target<'_>) -> Grant {
    let member = Member::ServiceAccount(x.runtime_email());
    Grant { api: project_policy(c, x), role: DATA_ROLE.to_owned(), member, condition: data_condition(x), what: "Firestore access".into() }
}

/// An app that is limited to a database gets access to it before it is switched there.
pub(super) async fn allow_database(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    if x.t.database == Database::Project {
        return Ok(());
    }
    grant_all(c, &[data_grant(c, x)], log).await
}

/// And afterwards loses what it had before: another database, or all of them.
async fn forbid_other_databases(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let Some(condition) = data_condition(x) else { return Ok(()) };
    let g = data_grant(c, x);
    if iam::revoke_elsewhere(&c.rest, &g.api, &g.role, &g.member, &condition, "limit Firestore access").await? {
        log(format!("Firestore access limited to {}", x.n.database()));
    }
    Ok(())
}

/// An app that had access to more than its database.
async fn plan_database_access(c: &Clients, x: &Target<'_>, steps: &mut Vec<Step>) -> Result<()> {
    let Some(condition) = data_condition(x) else { return Ok(()) };
    let g = data_grant(c, x);
    let mut policy = iam::read(&c.rest, &g.api, "read project access").await?;
    if iam::remove_member_elsewhere(&mut policy, &g.role, &g.member.principal(), &condition) {
        steps.push(step("access", "documents", &x.n.database(), Change::Update("only this database".into())));
    }
    Ok(())
}

/// Every IAM binding, each on the narrowest resource GCP allows.
pub(crate) fn desired_grants(c: &Clients, x: &Target<'_>, m: &ManifestSpec) -> Vec<Grant> {
    let a = &c.apis;
    let runtime = Member::ServiceAccount(x.runtime_email());
    let events = Member::ServiceAccount(x.events_email());
    let pubsub = Member::ServiceAccount(x.pubsub_agent());
    let mut g = vec![data_grant(c, x)];
    let mut add = |api: PolicyApi, role: &str, member: &Member, what: String| {
        g.push(Grant { api, role: role.to_owned(), member: member.clone(), condition: None, what });
    };
    let project = project_policy(c, x);
    let sa = |email: String| PolicyApi::Methods { resource_url: format!("{}/v1/projects/{}/serviceAccounts/{email}", a.iam, x.project) };

    if uses_vertex(x.t, m) {
        // there is no IAM on single models
        add(project.clone(), &models_role(x), &runtime, "models on Vertex AI".into());
    }
    // signed URLs: signBlob for itself
    add(sa(x.runtime_email()), "roles/iam.serviceAccountTokenCreator", &runtime, "URL signing".into());
    if !m.change_handlers.is_empty() {
        add(project, "roles/eventarc.eventReceiver", &events, "Eventarc deliveries".into());
    }
    for b in &m.buckets {
        let url = format!("{}/storage/v1/b/{}", a.storage, x.bucket(&b.name));
        add(PolicyApi::Storage { bucket_url: url }, "roles/storage.objectAdmin", &runtime, format!("bucket {}", b.name));
    }
    let consumed: BTreeSet<&str> = m.consumed_queues().iter().map(|q| q.name.as_str()).collect();
    for q in &m.queues {
        let topic = PolicyApi::ReadWithGet { resource_url: format!("{}/v1/{}", a.pubsub, x.topic(&q.name)) };
        let dlq = PolicyApi::ReadWithGet { resource_url: format!("{}/v1/{}", a.pubsub, x.dead_letter_topic(&q.name)) };
        add(topic, "roles/pubsub.publisher", &runtime, format!("queue {}", q.name));
        add(dlq.clone(), "roles/pubsub.publisher", &runtime, format!("dead letters of {}", q.name));
        if consumed.contains(q.name.as_str()) {
            // Pub/Sub's own dead-lettering needs to publish there and to ack the original
            add(dlq, "roles/pubsub.publisher", &pubsub, format!("dead letters of {}", q.name));
            let sub = PolicyApi::ReadWithGet { resource_url: format!("{}/v1/{}", a.pubsub, x.subscription(&q.name)) };
            add(sub, "roles/pubsub.subscriber", &pubsub, format!("subscription {}", q.name));
        }
    }
    if !m.queues.is_empty() {
        let queue = PolicyApi::Methods { resource_url: format!("{}/v2/{}", a.tasks, x.tasks_queue()) };
        add(queue, "roles/cloudtasks.enqueuer", &runtime, "delayed messages".into());
        // tasks carry the event invoker's OIDC token
        add(sa(x.events_email()), "roles/iam.serviceAccountUser", &runtime, "delayed messages".into());
    }
    if !consumed.is_empty() {
        // push subscriptions mint the invoker's OIDC token (needed in older projects)
        add(sa(x.events_email()), "roles/iam.serviceAccountTokenCreator", &pubsub, "push authentication".into());
    }
    for s in &m.secrets {
        let api = PolicyApi::ReadWithGet { resource_url: format!("{}/v1/{}", a.secretmanager, x.secret(&s.name).0) };
        add(api, "roles/secretmanager.secretAccessor", &runtime, format!("secret {}", s.name));
    }
    for place in super::jobs::places(m) {
        let job = PolicyApi::ReadWithGet { resource_url: super::jobs::url(c, x, &place) };
        add(job.clone(), "roles/run.jobsExecutorWithOverrides", &runtime, format!("{place} jobs"));
        add(job, "roles/run.viewer", &runtime, format!("{place} jobs"));
    }
    let service = PolicyApi::ReadWithGet { resource_url: format!("{}/v2/{}", a.run, x.service_name()) };
    // public: the app authenticates its own users; internal deliveries are verified in-process
    if !x.t.private {
        add(service.clone(), "roles/run.invoker", &Member::AllUsers, "public endpoint".into());
    }
    if x.t.private && !m.pieces.is_empty() {
        add(service.clone(), "roles/run.invoker", &runtime, "pieces of fan-outs".into());
    }
    for (app, at) in x.t.deployed_callees(&m.calls) {
        let api = PolicyApi::ReadWithGet { resource_url: format!("{}/v2/{}", a.run, x.beside(&at).service_name()) };
        add(api, "roles/run.invoker", &runtime, format!("calls to {app}"));
    }
    add(service, "roles/run.invoker", &events, "event deliveries".into());
    g
}

pub(super) async fn service_account(c: &Clients, x: &Target<'_>, email: &str) -> Result<Option<Value>> {
    get_opt(c, &format!("{}/v1/projects/{}/serviceAccounts/{email}", c.apis.iam, x.project), "get service account").await
}

pub(super) async fn plan_service_accounts(c: &Clients, x: &Target<'_>, steps: &mut Vec<Step>) -> Result<()> {
    let t = x.t;
    for (role, email) in [("runtime", x.runtime_email()), ("events", x.events_email())] {
        match service_account(c, x, &email).await? {
            Some(sa) => {
                check_owner("service account", &email, &labels_in_description(sa["description"].as_str().unwrap_or_default()), t)?;
                steps.push(step("service account", role, &email, Change::Keep));
            }
            None => steps.push(step("service account", role, &email, Change::Create)),
        }
    }
    Ok(())
}

pub(super) async fn plan_models_role(c: &Clients, x: &Target<'_>, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<()> {
    let t = x.t;
    if uses_vertex(t, m) {
        let change = if usable(models_role_now(c, x).await?.as_ref()) { Change::Keep } else { Change::Create };
        steps.push(step("role", "models", &models_role(x), change));
    }
    Ok(())
}

pub(super) async fn plan_access(c: &Clients, x: &Target<'_>, m: &ManifestSpec, steps: &mut Vec<Step>) -> Result<()> {
    let t = x.t;
    // who may reach the service, and which services it may call
    let invokers = |name: String| PolicyApi::ReadWithGet { resource_url: format!("{}/v2/{name}", c.apis.run) };
    if run_service(c, x).await?.is_some() {
        let public = has_member(&iam::read(&c.rest, &invokers(x.service_name()), "read service access").await?, "roles/run.invoker", &Member::AllUsers);
        if public == t.private {
            let to = if t.private { "remove public access" } else { "allow public access" };
            steps.push(step("access", "service", &x.n.service(), Change::Update(to.into())));
        }
        plan_database_access(c, x, steps).await?;
    }
    let runtime = Member::ServiceAccount(x.runtime_email());
    for (app, at) in t.deployed_callees(&m.calls) {
        let other = x.beside(&at);
        let change = if !service_exists(c, &other.service_name()).await? {
            Change::Attention("not deployed; deploy that app first".into())
        } else if has_member(&iam::read(&c.rest, &invokers(other.service_name()), "read service access").await?, "roles/run.invoker", &runtime) {
            Change::Keep
        } else {
            Change::Create
        };
        steps.push(step("call", &app, &other.n.service(), change));
    }
    Ok(())
}

pub(super) async fn ensure_service_account(c: &Clients, x: &Target<'_>, role: &str, display: &str) -> Result<String> {
    let id = match role {
        "runtime" => x.n.runtime_account(),
        "jobs" => x.n.jobs_account(),
        _ => x.n.events_account(),
    };
    let email = x.email(&id);
    match service_account(c, x, &email).await? {
        Some(sa) => check_owner("service account", &email, &labels_in_description(sa["description"].as_str().unwrap_or_default()), x.t)?,
        None => {
            let body = json!({
                "accountId": id,
                "serviceAccount": { "displayName": display, "description": Labels::of(x.t).description(role) },
            });
            create(c, &format!("{}/v1/projects/{}/serviceAccounts", c.apis.iam, x.project), &body, "create service account").await?;
        }
    }
    Ok(email)
}

/// New service accounts take a moment to become visible to IAM; retry those errors briefly.
async fn models_role_now(c: &Clients, x: &Target<'_>) -> Result<Option<Value>> {
    get_opt(c, &format!("{}/v1/{}", c.apis.iam, models_role(x)), "get role").await
}

fn usable(role: Option<&Value>) -> bool {
    role.is_some_and(|r| r["deleted"] != true)
}

/// The project's role for apps that use models. Google keeps a deleted role for some time, with its name.
async fn ensure_models_role(c: &Clients, x: &Target<'_>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let now = models_role_now(c, x).await?;
    if usable(now.as_ref()) {
        return Ok(());
    }
    if now.is_some() {
        c.rest.post(&format!("{}/v1/{}:undelete", c.apis.iam, models_role(x)), &json!({})).await.map_err(api_err("restore role"))?;
    } else {
        let body = json!({ "roleId": MODELS_ROLE, "role": {
            "title": "Rondine: use models",
            "description": "Lets apps deployed with Rondine ask models on Vertex AI",
            "includedPermissions": [MODELS_PERMISSION],
            "stage": "GA",
        } });
        create(c, &format!("{}/v1/projects/{}/roles", c.apis.iam, x.project), &body, "create role").await?;
    }
    log(format!("role {MODELS_ROLE}"));
    Ok(())
}

async fn revoke_models(c: &Clients, x: &Target<'_>) -> Result<bool> {
    let project = PolicyApi::Methods { resource_url: format!("{}/v1/projects/{}", c.apis.resourcemanager, x.project) };
    revoke(&c.rest, &project, &models_role(x), &Member::ServiceAccount(x.runtime_email()), "remove access to models").await
}

/// How many times, 3 seconds apart, a permission is tried on something that Google doesn't find yet. A new Pub/Sub
/// subscription was seen to take between 90 seconds and more than 2 minutes.
const NOT_YET: u32 = 100;

pub(super) async fn grant_all(c: &Clients, grants: &[Grant], log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for g in grants {
        let mut attempt = 0;
        loop {
            let what = format!("grant {} for {}", g.role, g.what);
            let granted = match &g.condition {
                Some(only) => iam::grant_if(&c.rest, &g.api, &g.role, &g.member, only, &what).await,
                None => grant(&c.rest, &g.api, &g.role, &g.member, &what).await,
            };
            match granted {
                Ok(changed) => {
                    if changed {
                        log(format!("iam {} → {} ({})", g.role, g.member.principal(), g.what));
                    }
                    break;
                }
                Err(e) if attempt < NOT_YET && (e.message().contains("does not exist") || e.message().contains("not found")) => {
                    attempt += 1;
                    if attempt == 10 {
                        log(format!("waiting until Google finds what is new ({})", g.what));
                    }
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

pub(super) async fn apply_permissions(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    for (app, at) in t.deployed_callees(&m.calls) {
        // the permission to call it is stored on its service
        if !service_exists(c, &x.beside(&at).service_name()).await? {
            return Err(Error::invalid(format!("this app calls `{app}`, which is not deployed in env `{}`, target `{}`; deploy it first", at.env, at.target)));
        }
    }
    if t.private {
        let service = PolicyApi::ReadWithGet { resource_url: format!("{}/v2/{}", c.apis.run, x.service_name()) };
        if revoke(&c.rest, &service, "roles/run.invoker", &Member::AllUsers, "make the service private").await? {
            log("public access removed (private)".into());
        }
    }
    if uses_vertex(t, m) {
        ensure_models_role(c, x, log).await?;
    } else if revoke_models(c, x).await? {
        log("access to models on Vertex AI removed".into());
    }
    grant_all(c, &desired_grants(c, x, m), log).await?;
    forbid_other_databases(c, x, log).await
}

pub(super) async fn delete_permissions(c: &Clients, x: &Target<'_>, m: &ManifestSpec, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let t = x.t;
    if service_account(c, x, &x.runtime_email()).await?.is_some() {
        for (_, at) in t.deployed_callees(&m.calls) {
            let name = x.beside(&at).service_name();
            if service_exists(c, &name).await? {
                let api = PolicyApi::ReadWithGet { resource_url: format!("{}/v2/{name}", c.apis.run) };
                revoke(&c.rest, &api, "roles/run.invoker", &Member::ServiceAccount(x.runtime_email()), "remove call grant").await?;
            }
        }
    }
    let project = PolicyApi::Methods { resource_url: format!("{}/v1/projects/{}", c.apis.resourcemanager, x.project) };
    let models = models_role(x);
    for (role, email) in [(DATA_ROLE, x.runtime_email()), (models.as_str(), x.runtime_email()), ("roles/eventarc.eventReceiver", x.events_email())] {
        if service_account(c, x, &email).await?.is_some() {
            revoke(&c.rest, &project, role, &Member::ServiceAccount(email), "remove project grant").await?;
        }
    }
    for email in [x.runtime_email(), x.events_email(), x.email(&x.n.jobs_account())] {
        if let Some(sa) = service_account(c, x, &email).await? {
            check_owner("service account", &email, &labels_in_description(sa["description"].as_str().unwrap_or_default()), t)?;
            if delete(&c.rest, &format!("{}/v1/projects/{}/serviceAccounts/{email}", c.apis.iam, x.project), "delete service account").await? {
                log(format!("service account {email}"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::function::service_env;
    use super::super::queues::ensure_tasks_queue;
    use super::super::spec::test_target;
    use super::super::target::tests::{manifest, target};
    use super::super::target::{required_apis, MODELS_API};
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn requests_match_the_google_apis() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = Clients::new(Arc::new(crate::rest::NoAuth));
        let base = format!("http://{}", listener.local_addr().unwrap());
        for (api, name) in [
            (&mut c.apis.tasks, "tasks"),
            (&mut c.apis.pubsub, "pubsub"),
            (&mut c.apis.secretmanager, "secretmanager"),
            (&mut c.apis.run, "run"),
            (&mut c.apis.iam, "iam"),
            (&mut c.apis.storage, "storage"),
            (&mut c.apis.resourcemanager, "resourcemanager"),
        ] {
            *api = format!("{base}/{name}");
        }
        let calls = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen = calls.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let line = String::from_utf8_lossy(&buf[..n]).lines().next().unwrap_or_default().to_owned();
                let missing = line.starts_with("GET /tasks/");
                seen.lock().unwrap().push(line);
                let status = if missing { "404 Not Found" } else { "200 OK" };
                let _ = socket.write_all(format!("HTTP/1.1 {status}\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{{}}").as_bytes()).await;
            }
        });
        let t = test_target("orders", "prod", "gcp-us");
        let x = target(&t);
        ensure_tasks_queue(&c, &x).await.unwrap();
        let created = calls.lock().unwrap().iter().find(|l| l.starts_with("POST")).cloned().unwrap();
        assert_eq!(created, format!("POST /tasks/v2/{}/queues HTTP/1.1", x.location()));

        // the method that reads a policy, per API, from Google's discovery documents
        grant_all(&c, &desired_grants(&c, &x, &manifest()), &|_| {}).await.unwrap();
        let calls = calls.lock().unwrap();
        let reads: BTreeSet<String> = calls
            .iter()
            .filter(|l| l.contains("getIamPolicy") || l.contains("/iam HTTP"))
            .map(|l| l.split('/').take(2).collect::<Vec<_>>().join("/"))
            .filter(|l| !l.starts_with("PUT"))
            .collect();
        let want = ["GET /pubsub", "GET /run", "GET /secretmanager", "GET /storage", "POST /iam", "POST /resourcemanager", "POST /tasks"];
        assert_eq!(reads.iter().map(String::as_str).collect::<Vec<_>>(), want);
    }

    #[test]
    fn the_role_for_data_ends_at_the_apps_database() {
        let c = Clients::new(Arc::new(crate::rest::NoAuth));
        let condition = |database: Database, data: Option<&str>| {
            let t = TargetSpec { database, data: data.map(str::to_owned), ..test_target("shop", "prod", "gcp-us") };
            let x = target(&t);
            let grants = desired_grants(&c, &x, &manifest());
            let of_data: Vec<&Grant> = grants.iter().filter(|g| g.role == DATA_ROLE).collect();
            assert_eq!(of_data.len(), 1);
            assert!(grants.iter().filter(|g| g.role != DATA_ROLE).all(|g| g.condition.is_none()));
            of_data[0].condition.clone()
        };
        assert_eq!(condition(Database::Project, None), None, "an app alone, as always");
        assert_eq!(condition(Database::Shared, None).unwrap(), "resource.name == \"projects/acme-orders/databases/(default)\"");
        assert_eq!(condition(Database::Own, None).unwrap(), "resource.name == \"projects/acme-orders/databases/shop-prod-gcp-us\"");
        let copy = rondine::restore::copy_name(rondine::Timestamp::from_millis(1_800_000_000_000));
        assert_eq!(condition(Database::Own, Some(&copy)).unwrap(), format!("resource.name == \"projects/acme-orders/databases/shop-prod-gcp-us-{copy}\""));
    }

    #[tokio::test]
    async fn an_app_that_joins_a_project_loses_the_other_databases() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let t = TargetSpec { database: Database::Shared, ..test_target("shop", "prod", "gcp-us") };
        let x = target(&t);
        let me = format!("serviceAccount:{}", x.runtime_email());
        let policy = Arc::new(std::sync::Mutex::new(json!({ "etag": "a", "version": 1, "bindings": [{ "role": DATA_ROLE, "members": [me, "serviceAccount:other"] }] })));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut c = Clients::new(Arc::new(crate::rest::NoAuth));
        c.apis.resourcemanager = format!("http://{}", listener.local_addr().unwrap());
        let now = policy.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut text = String::new();
                let body = loop {
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    text.push_str(&String::from_utf8_lossy(&buf[..n]));
                    let Some((_, body)) = text.split_once("\r\n\r\n") else { continue };
                    if let Ok(body) = serde_json::from_str::<Value>(body) {
                        break body;
                    }
                };
                if text.contains(":setIamPolicy") {
                    *now.lock().unwrap() = body["policy"].clone();
                }
                let answer = now.lock().unwrap().to_string();
                let _ = socket.write_all(format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}", answer.len()).as_bytes()).await;
            }
        });
        let planned = async || {
            let mut steps = Vec::new();
            plan_database_access(&c, &x, &mut steps).await.unwrap();
            steps.len()
        };
        assert_eq!(planned().await, 1, "preview says so");
        // before the service switches it has both, afterwards only the database
        allow_database(&c, &x, &|_| {}).await.unwrap();
        let both = policy.lock().unwrap().clone();
        assert_eq!((both["bindings"].as_array().unwrap().len(), &both["version"]), (2, &json!(3)));
        forbid_other_databases(&c, &x, &|_| {}).await.unwrap();
        let after = policy.lock().unwrap()["bindings"].clone();
        assert_eq!((&after[0]["members"], &after[1]["members"]), (&json!(["serviceAccount:other"]), &json!([me])));
        assert!(after[1]["condition"]["expression"].as_str().unwrap().ends_with("/databases/(default)\""));
        assert_eq!(planned().await, 0);
    }

    #[test]
    fn private_services_and_calls() {
        let mut t = test_target("orders", "prod", "gcp-us");
        t.private = true;
        let mut m = manifest();
        m.calls = vec!["billing".into()];
        let x = target(&t);
        let c = Clients::new(Arc::new(crate::rest::NoAuth));
        let invokers: Vec<(String, String)> = desired_grants(&c, &x, &m)
            .into_iter()
            .filter(|g| g.role == "roles/run.invoker")
            .map(|g| match g.api {
                PolicyApi::ReadWithGet { resource_url } => (resource_url.rsplit('/').next().unwrap().to_owned(), g.member.principal()),
                _ => panic!(),
            })
            .collect();
        let sa = |email: String| format!("serviceAccount:{email}");
        // nobody but its own event deliveries; and it may call billing, which grants nothing back
        assert_eq!(invokers, [("billing-prod-gcp-us".to_owned(), sa(x.runtime_email())), (x.n.service(), sa(x.events_email()))]);
        let calls: Value = serde_json::from_str(&service_env(&x, &m)[rondine::calls::CALLS_VAR]).unwrap();
        let url = calls["billing"].as_str().unwrap();
        assert!(url.starts_with("run:https://billing-prod-gcp-us-") && url.ends_with(".run.app"), "{url}");
    }

    #[test]
    fn grants_are_scoped_to_the_apps_resources() {
        let t = test_target("orders", "prod", "gcp-us");
        let x = target(&t);
        let c = Clients::new(Arc::new(crate::rest::NoAuth));
        let grants = desired_grants(&c, &x, &manifest());
        let runtime = Member::ServiceAccount(x.runtime_email());
        let on = |role: &str, member: &Member| -> Vec<String> {
            grants
                .iter()
                .filter(|g| g.role == role && &g.member == member)
                .map(|g| match &g.api {
                    PolicyApi::Methods { resource_url } | PolicyApi::ReadWithGet { resource_url } => resource_url.clone(),
                    PolicyApi::Storage { bucket_url } => bucket_url.clone(),
                })
                .collect()
        };
        let buckets = on("roles/storage.objectAdmin", &runtime);
        assert_eq!(buckets.len(), 1);
        assert!(buckets[0].contains("/storage/v1/b/orders-prod-gcp-us-invoices-"), "{buckets:?}");
        let topics = on("roles/pubsub.publisher", &runtime);
        assert_eq!(topics.len(), 4, "two queues and their dead-letter topics: {topics:?}");
        assert!(topics.iter().all(|u| u.contains("/topics/orders-prod-gcp-us-")));
        let secrets = on("roles/secretmanager.secretAccessor", &runtime);
        assert_eq!(secrets.len(), 2);
        assert!(secrets.iter().all(|u| u.contains("/secrets/orders-prod-gcp-us-")));
        // project-wide roles are limited to what has no narrower scope
        let project_roles: Vec<&str> =
            grants.iter().filter(|g| matches!(&g.api, PolicyApi::Methods { resource_url } if resource_url.ends_with("/projects/acme-orders"))).map(|g| g.role.as_str()).collect();
        assert_eq!(project_roles, ["roles/datastore.user", "roles/eventarc.eventReceiver"]);
        assert!(!grants.iter().any(|g| g.role.contains("owner") || g.role.contains("editor") || g.role.ends_with(".admin")));
        // the Pub/Sub service agent can dead-letter the consumed queue only
        let agent = Member::ServiceAccount(x.pubsub_agent());
        assert_eq!(on("roles/pubsub.subscriber", &agent), ["https://pubsub.googleapis.com/v1/projects/acme-orders/subscriptions/orders-prod-gcp-us-render-invoice"]);
        // public invoker, plus the event invoker
        let invokers = grants.iter().filter(|g| g.role == "roles/run.invoker").map(|g| g.member.principal()).collect::<Vec<_>>();
        assert_eq!(invokers, ["allUsers", format!("serviceAccount:{}", x.events_email()).as_str()]);
    }

    #[test]
    fn models_need_a_role_only_if_they_are_googles() {
        let mut t = test_target("orders", "prod", "gcp-us");
        let mut m = manifest();
        m.vars.push(super::super::spec::VarSpec { name: "MODEL_A".into(), default: Some("anthropic:claude-opus-5-6".into()) });
        m.models = vec![super::super::spec::ModelSpec { var: "MODEL_A".into() }];
        let c = Clients::new(Arc::new(crate::rest::NoAuth));
        let role = |t: &TargetSpec| desired_grants(&c, &target(t), &m).into_iter().find(|g| g.role.ends_with("rondineModels"));
        assert!(role(&t).is_none() && !required_apis(&t, &m).contains(&MODELS_API));
        assert!(!service_env(&target(&t), &m).contains_key("RONDINE_GCP_LOCATION"));

        t.vars.insert("MODEL_A".into(), "vertex:eu/claude-opus-5-6".into());
        let g = role(&t).unwrap();
        assert_eq!((g.role.as_str(), g.member), ("projects/acme-orders/roles/rondineModels", Member::ServiceAccount(target(&t).runtime_email())));
        assert!(required_apis(&t, &m).contains(&MODELS_API));
        let b = crate::Bindings::from_vars(service_env(&target(&t), &m));
        assert_eq!(b.location.as_deref(), Some("us-central1"));
    }

    #[tokio::test]
    async fn the_role_for_models_is_created_once() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        // what the project has → the write that follows
        for (now, write) in [
            (None, Some("POST /v1/projects/acme-orders/roles HTTP/1.1")),
            (Some(json!({ "deleted": true })), Some("POST /v1/projects/acme-orders/roles/rondineModels:undelete HTTP/1.1")),
            (Some(json!({ "name": "r" })), None),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut c = Clients::new(Arc::new(crate::rest::NoAuth));
            c.apis.iam = format!("http://{}", listener.local_addr().unwrap());
            let writes = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let seen = writes.clone();
            tokio::spawn(async move {
                while let Ok((mut socket, _)) = listener.accept().await {
                    let mut buf = vec![0u8; 8192];
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    let line = String::from_utf8_lossy(&buf[..n]).lines().next().unwrap_or_default().to_owned();
                    let get = line.starts_with("GET");
                    if !get {
                        seen.lock().unwrap().push(line);
                    }
                    let (status, body) = match &now {
                        None if get => ("404 Not Found", "{}".to_owned()),
                        Some(role) if get => ("200 OK", role.to_string()),
                        _ => ("200 OK", "{}".to_owned()),
                    };
                    let _ = socket.write_all(format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
                }
            });
            let t = test_target("orders", "prod", "gcp-us");
            ensure_models_role(&c, &target(&t), &|_| {}).await.unwrap();
            assert_eq!(writes.lock().unwrap().iter().map(String::as_str).collect::<Vec<_>>(), write.into_iter().collect::<Vec<_>>());
        }
    }
}

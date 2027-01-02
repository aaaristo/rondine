//! What jobs need: a registry with the app's program as a container image, a cluster, a task definition and the
//! role that ECS uses to load the image and write logs. The jobs themselves have no permissions.
//!
//! All of it costs nothing while no job runs, except for the storage of the images.

use super::permissions::{delete_role, ensure_role, role_arn};
use super::spec::{JobSpec, ManifestSpec, Names, TargetSpec};
use super::target::{check_owner, step, Artifact, Change, Clients, Step};
use super::{logs, Tags};
use crate::jobs::{call, post, Place, Refused, CONTAINER};
use rondine::http::{header, HeaderMap, HeaderValue};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::Duration;

const TASKS_TRUST: &str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ecs-tasks.amazonaws.com"},"Action":"sts:AssumeRole"}]}"#;
/// The tag with the hash of the program.
const CODE: &str = "rondine:code";
/// Of how many deployments the registry keeps the images.
const KEEP_IMAGES: usize = 10;
/// How long a program gets to end after it was asked to; the most that Fargate allows.
const STOP_SECS: u32 = 120;

type Answer = std::result::Result<Value, Refused>;

fn failed(what: &str, e: Refused) -> Error {
    match e.code.starts_with("AccessDenied") {
        true => Error::invalid(format!("{what}: {}", e.message)),
        false => Error::unavailable(format!("{what}: {}: {}", e.code, e.message)),
    }
}

async fn ecs(c: &Clients, action: &str, body: Value) -> Result<Answer> {
    call(&c.signer, "ecs", "ecs", &format!("AmazonEC2ContainerServiceV20141113.{action}"), &body).await
}

async fn ecr(c: &Clients, action: &str, body: Value) -> Result<Answer> {
    call(&c.signer, "ecr", "api.ecr", &format!("AmazonEC2ContainerRegistry_V20150921.{action}"), &body).await
}

async fn do_ecs(c: &Clients, action: &str, body: Value) -> Result<Value> {
    ecs(c, action, body).await?.map_err(|e| failed(action, e))
}

async fn do_ecr(c: &Clients, action: &str, body: Value) -> Result<Value> {
    ecr(c, action, body).await?.map_err(|e| failed(action, e))
}

/// ECS writes `key` and `value`, ECR `Key` and `Value`.
fn tags_in(v: &Value) -> HashMap<String, String> {
    let text = |t: &Value, a: &str, b: &str| t[a].as_str().or(t[b].as_str()).unwrap_or_default().to_owned();
    v.as_array().into_iter().flatten().map(|t| (text(t, "key", "Key"), text(t, "value", "Value"))).collect()
}

/// The statements that let the app start, watch and stop its own jobs.
pub(super) fn statements(region: &str, account: &str, n: &Names, m: &ManifestSpec) -> Vec<Value> {
    let (arn, name) = (|rest: String| format!("arn:aws:ecs:{region}:{account}:{rest}"), n.jobs());
    let families: Vec<String> = JobSpec::bases(&m.jobs).into_iter().map(|b| arn(format!("task-definition/{}:*", n.jobs_on(b)))).collect();
    vec![
        json!({ "Effect": "Allow", "Action": "ecs:RunTask", "Resource": families, "Condition": { "ArnEquals": { "ecs:cluster": arn(format!("cluster/{name}")) } } }),
        json!({ "Effect": "Allow", "Action": ["ecs:DescribeTasks", "ecs:StopTask"], "Resource": arn(format!("task/{name}/*")) }),
        json!({ "Effect": "Allow", "Action": "iam:PassRole", "Resource": format!("arn:aws:iam::{account}:role/{}", n.jobs_role()), "Condition": { "StringEquals": { "iam:PassedToService": "ecs-tasks.amazonaws.com" } } }),
    ]
}

fn role_policy(region: &str, account: &str, n: &Names) -> String {
    json!({ "Version": "2012-10-17", "Statement": [
        { "Effect": "Allow", "Action": "ecr:GetAuthorizationToken", "Resource": "*" },
        { "Effect": "Allow", "Action": ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"], "Resource": format!("arn:aws:ecr:{region}:{account}:repository/{}", n.jobs()) },
        { "Effect": "Allow", "Action": ["logs:CreateLogStream", "logs:PutLogEvents"], "Resource": format!("arn:aws:logs:{region}:{account}:log-group:{}:*", logs::group(n)) },
    ] })
    .to_string()
}

fn subnet_ids(xml: &str) -> Vec<String> {
    let mut ids: Vec<String> = xml.split("<subnetId>").skip(1).filter_map(|s| s.split('<').next()).map(str::to_owned).collect();
    ids.sort();
    ids
}

/// The public subnets that every account has in its default network.
async fn subnets(c: &Clients) -> Result<Vec<String>> {
    let headers = HeaderMap::from_iter([(header::CONTENT_TYPE, HeaderValue::from_static("application/x-www-form-urlencoded; charset=utf-8"))]);
    let body = "Action=DescribeSubnets&Version=2016-11-15&Filter.1.Name=default-for-az&Filter.1.Value.1=true";
    let res = post(&c.signer, "ec2", "ec2", headers, body.to_owned()).await?;
    let text = String::from_utf8_lossy(&res.body).into_owned();
    if !res.status.is_success() {
        return Err(Error::unavailable(format!("DescribeSubnets: {}: {text}", res.status)));
    }
    let ids = subnet_ids(&text);
    match ids.is_empty() {
        true => Err(Error::invalid("jobs run in the default VPC of the Region, and there is none; create it with `aws ec2 create-default-vpc`")),
        false => Ok(ids),
    }
}

/// The tags of our cluster, if there is one. With `lenient`, not being allowed to look counts as no: an app without
/// jobs must not need permissions for them.
async fn cluster(c: &Clients, name: &str, lenient: bool) -> Result<Option<HashMap<String, String>>> {
    let v = match ecs(c, "DescribeClusters", json!({ "clusters": [name], "include": ["TAGS"] })).await? {
        Ok(v) => v,
        Err(e) if lenient && ["AccessDenied", "UnrecognizedClient", "InternalFailure", "NotImplemented", "501"].iter().any(|p| e.code.starts_with(p)) => return Ok(None),
        Err(e) => return Err(failed("DescribeClusters", e)),
    };
    let found = &v["clusters"][0];
    Ok((found["status"].as_str().unwrap_or("INACTIVE") != "INACTIVE").then(|| tags_in(&found["tags"])))
}

/// The newest revision of a task definition, and the hash of its program.
async fn deployed(c: &Clients, name: &str) -> Result<Option<(String, String)>> {
    match ecs(c, "DescribeTaskDefinition", json!({ "taskDefinition": name, "include": ["TAGS"] })).await? {
        Ok(v) => Ok(v["taskDefinition"]["taskDefinitionArn"].as_str().map(str::to_owned).zip(tags_in(&v["tags"]).remove(CODE))),
        Err(e) if e.code == "ClientException" => Ok(None), // "Unable to describe task definition."
        Err(e) => Err(failed("DescribeTaskDefinition", e)),
    }
}

async fn place(c: &Clients, n: &Names) -> Result<String> {
    Ok(serde_json::to_string(&Place { cluster: n.jobs(), task: n.jobs(), subnets: subnets(c).await? })?)
}

/// Returns the setting for the function, if the app has jobs.
pub(super) async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, code: Option<&str>, steps: &mut Vec<Step>) -> Result<Option<String>> {
    let name = n.jobs();
    let found = cluster(c, &name, m.jobs.is_empty()).await?;
    if let Some(tags) = &found {
        check_owner("ECS cluster", &name, tags, t)?;
    }
    if m.jobs.is_empty() {
        if found.is_some() {
            steps.push(step("jobs", "app", &name, Change::Delete));
        }
        return Ok(None);
    }
    let names: Vec<String> = JobSpec::bases(&m.jobs).into_iter().map(|b| n.jobs_on(b)).collect();
    let have = futures::future::try_join_all(names.iter().map(|f| deployed(c, f))).await?;
    let change = match &found {
        Some(_) if have.iter().any(Option::is_some) => match have.iter().all(|h| h.as_ref().is_some_and(|(_, have)| code.is_none_or(|want| want == have))) {
            true => Change::Keep,
            false => Change::Update("new code".into()),
        },
        _ => Change::Create,
    };
    steps.push(step("jobs", "app", &name, change));
    Ok(Some(place(c, n).await?))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, account: &str, artifact: &Artifact, tags: &Tags, log: &(dyn Fn(String) + Sync)) -> Result<Option<String>> {
    if m.jobs.is_empty() {
        return Ok(None);
    }
    let (name, region) = (n.jobs(), t.region.as_str());
    let (group, place) = (logs::group(n), place(c, n).await?);
    let pairs = |upper: bool, resource: &str| -> Vec<Value> {
        let named = |(k, v)| if upper { json!({ "Key": k, "Value": v }) } else { json!({ "key": k, "value": v }) };
        tags.pairs(resource).into_iter().map(named).collect()
    };
    logs::ensure_group(&c.logs, &group).await?;
    let role = ensure_role(c, &n.jobs_role(), TASKS_TRUST, &role_policy(region, account, n), tags, "jobs").await?;

    // the first cluster of an account also gets it the role that ECS works with
    match cluster(c, &name, false).await? {
        Some(have) => check_owner("ECS cluster", &name, &have, t)?,
        None => drop(do_ecs(c, "CreateCluster", json!({ "clusterName": name, "tags": pairs(false, "jobs") })).await?),
    }

    match ecr(c, "CreateRepository", json!({ "repositoryName": name, "tags": pairs(true, "jobs") })).await? {
        Err(e) if e.code != "RepositoryAlreadyExistsException" => return Err(failed("CreateRepository", e)),
        _ => {}
    }
    let bases = JobSpec::bases(&m.jobs);
    let expire = json!({ "rules": [{ "rulePriority": 1, "selection": { "tagStatus": "any", "countType": "imageCountMoreThan", "countNumber": KEEP_IMAGES * bases.len() }, "action": { "type": "expire" } }] });
    do_ecr(c, "PutLifecyclePolicy", json!({ "repositoryName": name, "lifecyclePolicyText": expire.to_string() })).await?;

    let mut newest = Vec::new();
    for base in bases {
        let family = n.jobs_on(base);
        if let Some((arn, _)) = deployed(c, &family).await?.filter(|(_, code)| *code == artifact.hash) {
            newest.push(arn);
            continue;
        }
        let image = rondine_fetch::image::build_for_job(&artifact.binary, "arm64", base).await?;
        if let Some(b) = &image.base {
            log(format!("image {} ({} MB, copied the first time)", b.reference, b.bytes().div_ceil(1_000_000)));
        }
        let access = rondine_fetch::image::Access::new(|| async {
            let auth = do_ecr(c, "GetAuthorizationToken", json!({})).await?;
            let token = auth["authorizationData"][0]["authorizationToken"].as_str().ok_or_else(|| Error::unavailable("ECR gave no token"))?;
            Ok(format!("Basic {token}"))
        });
        let tag = crate::jobs::family(&artifact.hash[..32], base.map(rondine::jobs::base_key).as_deref());
        let path = format!("{account}.dkr.ecr.{region}.amazonaws.com/{name}");
        let image = rondine_fetch::image::push(&path, &access, &image, &tag).await?;
        let mut tags = pairs(false, "jobs");
        tags.push(json!({ "key": CODE, "value": artifact.hash }));
        let new = do_ecs(c, "RegisterTaskDefinition", json!({
            "family": family,
            "requiresCompatibilities": ["FARGATE"],
            "networkMode": "awsvpc",
            // every start brings its own size
            "cpu": "1024",
            "memory": "2048",
            "runtimePlatform": { "cpuArchitecture": "ARM64", "operatingSystemFamily": "LINUX" },
            "executionRoleArn": role,
            "containerDefinitions": [{
                "name": CONTAINER, "image": image, "essential": true, "stopTimeout": STOP_SECS,
                "logConfiguration": { "logDriver": "awslogs", "options": { "awslogs-group": group, "awslogs-region": region, "awslogs-stream-prefix": "jobs" } },
            }],
            "tags": tags,
        })).await?;
        newest.push(new["taskDefinition"]["taskDefinitionArn"].as_str().unwrap_or_default().to_owned());
    }
    retire(c, &name, &newest).await?;
    log(format!("jobs {name}"));
    Ok(Some(place))
}

/// Takes all revisions but `newest` out of use, and without any deletes them all, also those of earlier
/// deployments. Tasks that already run are not affected.
async fn retire(c: &Clients, name: &str, newest: &[String]) -> Result<()> {
    for arn in revisions(c, name, "ACTIVE").await? {
        if !newest.contains(&arn) {
            do_ecs(c, "DeregisterTaskDefinition", json!({ "taskDefinition": arn })).await?;
        }
    }
    if newest.is_empty() {
        for arn in revisions(c, name, "INACTIVE").await? {
            do_ecs(c, "DeleteTaskDefinitions", json!({ "taskDefinitions": [arn] })).await?;
        }
    }
    Ok(())
}

/// Whether a family belongs to the app: to its jobs without a base image, or to those with one.
fn is_ours(family: &str, name: &str) -> bool {
    family.strip_prefix(name).is_some_and(|rest| rest.is_empty() || rest.starts_with('_'))
}

async fn revisions(c: &Clients, name: &str, status: &str) -> Result<Vec<String>> {
    // here it is a prefix: another app's name may begin with ours
    let mut families = list(c, "ListTaskDefinitionFamilies", json!({ "familyPrefix": name, "status": "ALL" }), "families").await?;
    families.retain(|f| is_ours(f, name));
    let mut found = Vec::new();
    for family in families {
        // and here a whole name, although it is called the same
        found.extend(list(c, "ListTaskDefinitions", json!({ "familyPrefix": family, "status": status }), "taskDefinitionArns").await?);
    }
    Ok(found)
}

/// All pages of a list of texts.
async fn list(c: &Clients, action: &'static str, mut ask: Value, field: &str) -> Result<Vec<String>> {
    let mut found = Vec::new();
    loop {
        let page = do_ecs(c, action, ask.clone()).await?;
        found.extend(page[field].as_array().into_iter().flatten().filter_map(Value::as_str).map(str::to_owned));
        if page["nextToken"].is_null() {
            return Ok(found);
        }
        ask["nextToken"] = page["nextToken"].clone();
    }
}

/// Stops all jobs and waits until they have ended.
async fn stop_all(c: &Clients, name: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    for round in 0..(STOP_SECS + 60) / 3 {
        let running = do_ecs(c, "ListTasks", json!({ "cluster": name })).await?;
        let stopping = do_ecs(c, "ListTasks", json!({ "cluster": name, "desiredStatus": "STOPPED" })).await?;
        let arns = |v: &Value| v["taskArns"].as_array().cloned().unwrap_or_default();
        for task in arns(&running) {
            do_ecs(c, "StopTask", json!({ "cluster": name, "task": task, "reason": "the app is being removed" })).await?;
        }
        let mut left = arns(&running).len();
        for some in arns(&stopping).chunks(100) {
            let v = do_ecs(c, "DescribeTasks", json!({ "cluster": name, "tasks": some })).await?;
            left += v["tasks"].as_array().into_iter().flatten().filter(|t| t["lastStatus"] != "STOPPED").count();
        }
        if left == 0 {
            return Ok(());
        }
        if round == 0 {
            log(format!("waiting for {left} jobs to stop"));
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    Err(Error::unavailable("some jobs are still running; try again in a minute"))
}

/// Removes everything about jobs. The cluster is last, because it tells whether there is anything.
pub(super) async fn delete(c: &Clients, t: &TargetSpec, n: &Names, lenient: bool, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let name = n.jobs();
    let Some(tags) = cluster(c, &name, lenient).await? else { return Ok(()) };
    check_owner("ECS cluster", &name, &tags, t)?;
    stop_all(c, &name, log).await?;
    retire(c, &name, &[]).await?;
    match ecr(c, "DeleteRepository", json!({ "repositoryName": name, "force": true })).await? {
        Err(e) if e.code != "RepositoryNotFoundException" => return Err(failed("DeleteRepository", e)),
        _ => {}
    }
    if role_arn(c, &n.jobs_role()).await?.is_some() {
        delete_role(c, &n.jobs_role(), t).await?;
    }
    do_ecs(c, "DeleteCluster", json!({ "cluster": name })).await?;
    log(format!("jobs {name}"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::permissions::function_policy;
    use super::super::target::tests::spec;
    use super::*;

    #[test]
    fn subnets_from_xml() {
        let xml = "<DescribeSubnetsResponse><subnetSet><item><subnetId>subnet-b</subnetId></item><item><subnetId>subnet-a</subnetId><vpcId>v</vpcId></item></subnetSet></DescribeSubnetsResponse>";
        assert_eq!(subnet_ids(xml), ["subnet-a", "subnet-b"]);
        assert!(subnet_ids("<subnetSet/>").is_empty());
    }

    #[test]
    fn only_an_app_with_jobs_may_start_containers() {
        let t = spec("prod");
        let m = |jobs: Value| ManifestSpec::from_json(&json!({ "app": "orders", "tables": [], "buckets": [], "queues": [], "change_handlers": [], "message_handlers": [], "schedules": [], "jobs": jobs })).unwrap();
        assert!(!function_policy(&t, &Names::new(&t), &m(json!([])), "111").contains("ecs:"));
        let policy = function_policy(&t, &Names::new(&t), &m(json!([{ "name": "clean", "size": "small" }])), "111");
        assert!(policy.contains("arn:aws:ecs:eu-west-1:111:task-definition/orders-prod-aws-eu:*") && policy.contains("role/orders-prod-aws-eu-jobs"), "{policy}");
        assert!(!policy.contains("aws-eu_"));
        let with_base = function_policy(&t, &Names::new(&t), &m(json!([{ "name": "shot", "size": "small", "base": "debian@sha256:a" }])), "111");
        assert!(with_base.contains(&format!("task-definition/orders-prod-aws-eu_{}:*", rondine::jobs::base_key("debian"))) && !with_base.contains("aws-eu:*"), "{with_base}");
        let ours = |family: &str| is_ours(family, "orders-prod-aws");
        assert!(ours("orders-prod-aws") && ours("orders-prod-aws_0a1b2") && !ours("orders-prod-aws-eu") && !ours("orders-prod"));
    }

    #[test]
    fn both_ways_to_write_tags() {
        for v in [json!([{ "key": "a", "value": "1" }]), json!([{ "Key": "a", "Value": "1" }])] {
            assert_eq!(tags_in(&v)["a"], "1");
        }
    }
}

//! The Lambda function: environment, code, address and event sources.

use super::queues::queue_arn;
use super::scaling::{compute_of, ensure_compute, has_alias, ALIAS, DEFAULT_MEMORY_MB};
use super::secrets::secret_id;
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::tables::stream_arn;
use super::target::{check_owner, ignore_missing, step, Artifact, Change, Clients, Step};
use super::{err, FUNCTION_TIMEOUT_SECS};
use crate::bindings::env_key;
use aws_sdk_lambda::types::Environment;
use rondine::cors::ALLOWED_ORIGINS_VAR;
use rondine::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

pub(super) fn function_env(
    t: &TargetSpec,
    n: &Names,
    m: &ManifestSpec,
    account: &str,
    queue_urls: &BTreeMap<String, String>,
    jobs: Option<&str>,
) -> HashMap<String, String> {
    let mut env = HashMap::new();
    if let Some(place) = jobs {
        env.insert(crate::jobs::JOBS_VAR.to_owned(), place.to_owned());
    }
    env.insert("RONDINE_REGION".to_owned(), t.target.clone());
    env.insert("RONDINE_TARGET".to_owned(), t.target.clone());
    for tb in &m.tables {
        env.insert(format!("RONDINE_TABLE_{}", env_key(&tb.name)), n.table(&tb.name));
    }
    for b in &m.buckets {
        env.insert(format!("RONDINE_BUCKET_{}", env_key(&b.name)), n.bucket(&b.name, account, &t.region));
    }
    for (q, url) in queue_urls {
        env.insert(format!("RONDINE_QUEUE_{}", env_key(q)), url.clone());
    }
    for v in &m.vars {
        if let Some(value) = t.vars.get(&v.name).or(v.default.as_ref()) {
            env.insert(v.name.clone(), value.clone());
        }
    }
    for name in rondine::log::SETTINGS {
        if let Some(value) = t.vars.get(name) {
            env.insert(name.to_owned(), value.clone());
        }
    }
    if t.private {
        env.insert(rondine::calls::PRIVATE_VAR.to_owned(), "1".to_owned());
    }
    if let Some(v) = rondine::calls::addresses(&m.calls, &t.callees, |app, at| format!("lambda:{}", Names::new(&t.callee(app, at)).function())) {
        env.insert(rondine::calls::CALLS_VAR.to_owned(), v);
    }
    env.extend(rondine::front::vars(&t.domain).into_iter().map(|(k, v)| (k.to_owned(), v)));
    if let Some(a) = &t.assets {
        env.insert(rondine::assets::ASSETS_VAR.to_owned(), a.id.clone());
    }
    if !t.allowed_origins.is_empty() {
        env.insert(ALLOWED_ORIGINS_VAR.to_owned(), t.allowed_origins.join(" "));
    }
    for s in &m.secrets {
        env.insert(format!("RONDINE_SECRET_{}", s.name), secret_id(t, n, &s.name));
    }
    env
}

pub(super) async fn function_info(c: &Clients, name: &str) -> Result<Option<aws_sdk_lambda::operation::get_function::GetFunctionOutput>> {
    match c.lambda.get_function().function_name(name).send().await {
        Ok(o) => Ok(Some(o)),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(None),
        Err(e) => Err(err("GetFunction")(e)),
    }
}

pub(super) async fn function_url(c: &Clients, name: &str) -> Result<Option<String>> {
    // where always-on instances answer, if there are any
    if let Some((url, _)) = function_url_config(c, name, Some(ALIAS)).await? {
        return Ok(Some(url));
    }
    Ok(function_url_config(c, name, None).await?.map(|(url, _)| url))
}

/// The function URL and whether it streams responses (`RESPONSE_STREAM`), which every
/// rondine function URL must, so SSE and streamed bodies reach the client as they are written.
async fn function_url_config(c: &Clients, name: &str, alias: Option<&str>) -> Result<Option<(String, bool)>> {
    use aws_sdk_lambda::types::InvokeMode;
    match c.lambda.get_function_url_config().function_name(name).set_qualifier(alias.map(str::to_owned)).send().await {
        Ok(o) => Ok(Some((o.function_url().to_owned(), o.invoke_mode() == Some(&InvokeMode::ResponseStream)))),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(None),
        Err(e) => Err(err("GetFunctionUrlConfig")(e)),
    }
}

pub(super) async fn mappings(c: &Clients, function: &str) -> Result<HashMap<String, String>> {
    let mut out = HashMap::new();
    let mut marker = None;
    loop {
        let page = c
            .lambda
            .list_event_source_mappings()
            .function_name(function)
            .set_marker(marker)
            .send()
            .await
            .map_err(err("ListEventSourceMappings"))?;
        for m in page.event_source_mappings() {
            if let (Some(arn), Some(uuid)) = (m.event_source_arn(), m.uuid()) {
                out.insert(arn.to_owned(), uuid.to_owned());
            }
        }
        match page.next_marker {
            Some(m) => marker = Some(m),
            None => return Ok(out),
        }
    }
}

async fn wait_function(c: &Clients, name: &str) -> Result<()> {
    use aws_sdk_lambda::types::{LastUpdateStatus, State};
    for _ in 0..180 {
        let cfg = c.lambda.get_function_configuration().function_name(name).send().await.map_err(err("GetFunctionConfiguration"))?;
        let active = cfg.state() == Some(&State::Active);
        let updating = cfg.last_update_status() == Some(&LastUpdateStatus::InProgress);
        if cfg.state() == Some(&State::Failed) {
            return Err(Error::unavailable(format!("function {name} failed: {}", cfg.state_reason().unwrap_or_default())));
        }
        if active && !updating {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Err(Error::unavailable(format!("function {name} did not become active")))
}

/// The public HTTPS endpoint; the app does its own authentication.
async fn ensure_public_url(c: &Clients, function: &str, alias: Option<&str>, log: &(dyn Fn(String) + Sync)) -> Result<String> {
    use aws_sdk_lambda::types::{FunctionUrlAuthType, InvokeMode};
    let url = match function_url_config(c, function, alias).await? {
        Some((u, true)) => u,
        Some((u, false)) => {
            c.lambda
                .update_function_url_config()
                .function_name(function)
                .set_qualifier(alias.map(str::to_owned))
                .invoke_mode(InvokeMode::ResponseStream)
                .send()
                .await
                .map_err(err("UpdateFunctionUrlConfig"))?;
            u
        }
        None => {
            let out = c
                .lambda
                .create_function_url_config()
                .function_name(function)
                .set_qualifier(alias.map(str::to_owned))
                .auth_type(FunctionUrlAuthType::None)
                .invoke_mode(InvokeMode::ResponseStream)
                .send()
                .await
                .map_err(err("CreateFunctionUrlConfig"))?;
            out.function_url().to_owned()
        }
    };
    let url_permission = c
        .lambda
        .add_permission()
        .function_name(function)
        .set_qualifier(alias.map(str::to_owned))
        .statement_id("rondine-url")
        .action("lambda:InvokeFunctionUrl")
        .principal("*")
        .function_url_auth_type(FunctionUrlAuthType::None)
        .send()
        .await;
    if let Err(e) = url_permission {
        if !e.as_service_error().is_some_and(|s| s.is_resource_conflict_exception()) {
            return Err(err("AddPermission")(e));
        }
    }
    // required for public function URLs since 2025 (lambda:InvokeFunction via the URL only)
    let invoke_permission = c
        .lambda
        .add_permission()
        .function_name(function)
        .set_qualifier(alias.map(str::to_owned))
        .statement_id("rondine-url-invoke")
        .action("lambda:InvokeFunction")
        .principal("*")
        .invoked_via_function_url(true)
        .send()
        .await;
    if let Err(e) = invoke_permission {
        if !e.as_service_error().is_some_and(|s| s.is_resource_conflict_exception()) {
            log(format!("note: could not add the InvokeFunction permission for the URL: {e:?}"));
        }
    }
    log(format!("url {url}"));
    Ok(url)
}

/// Takes the public endpoint away: callers invoke the function itself.
async fn remove_public_url(c: &Clients, function: &str, alias: Option<&str>, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    if function_url_config(c, function, alias).await?.is_some() {
        c.lambda.delete_function_url_config().function_name(function).set_qualifier(alias.map(str::to_owned)).send().await.map_err(err("DeleteFunctionUrlConfig"))?;
        log("url removed (private)".to_owned());
    }
    for id in ["rondine-url", "rondine-url-invoke"] {
        ignore_missing(
            c.lambda.remove_permission().function_name(function).set_qualifier(alias.map(str::to_owned)).statement_id(id).send().await,
            |e| e.is_resource_not_found_exception(),
            "RemovePermission",
        )?;
    }
    Ok(())
}

/// How the deployed function differs from what the app needs.
pub(super) fn function_change(
    f: &aws_sdk_lambda::operation::get_function::GetFunctionOutput,
    t: &TargetSpec,
    env_want: &HashMap<String, String>,
    artifact_hash: Option<&str>,
    all_queues: bool,
) -> Change {
    let deployed_code = f.tags.as_ref().and_then(|t| t.get("rondine:code")).cloned();
    let env_now = f
        .configuration()
        .and_then(|c| c.environment())
        .and_then(|e| e.variables())
        .cloned()
        .unwrap_or_default();
    let failed = f.configuration().and_then(|c| c.state()) == Some(&aws_sdk_lambda::types::State::Failed);
    if failed {
        Change::Update("the function is in a failed state; it will be redeployed".into())
    } else if artifact_hash.is_some_and(|h| Some(h) != deployed_code.as_deref()) {
        Change::Update(t.compute.new_code(&compute_of(f)))
    } else if let Some(changes) = t.compute.changes_from(&compute_of(f)) {
        Change::Update(changes)
    } else if !all_queues
        || env_now != *env_want
        || f.configuration().and_then(|c| c.timeout()) != Some(FUNCTION_TIMEOUT_SECS)
    {
        Change::Update("configuration".into())
    } else {
        Change::Keep
    }
}

pub(super) async fn plan_url(c: &Clients, t: &TargetSpec, function: &str, deployed: bool, steps: &mut Vec<Step>) -> Result<()> {
    let url = if deployed { function_url_config(c, function, None).await? } else { None };
    let url_change = match &url {
        Some(_) if t.private => Change::Delete,
        None if t.private => Change::Keep,
        None => Change::Create,
        Some((_, false)) => Change::Update("switch to response streaming".into()),
        Some((_, true)) => Change::Keep,
    };
    if t.private && url.is_none() {
        steps.push(step("access", "private", "only apps that call this one", url_change));
    } else {
        steps.push(step("url", "https endpoint", url.as_ref().map_or(function, |(u, _)| u.as_str()), url_change));
    }
    Ok(())
}

pub(super) async fn plan_triggers(
    c: &Clients,
    t: &TargetSpec,
    m: &ManifestSpec,
    n: &Names,
    account: &str,
    existing: &HashMap<String, String>,
    steps: &mut Vec<Step>,
) -> Result<()> {
    let mut wanted_arns = BTreeSet::new();
    for table in m.change_handlers.iter().map(|h| h.table.clone()).collect::<BTreeSet<_>>() {
        let physical = n.table(&table);
        let arn = stream_arn(c, &physical).await?;
        let change = match &arn {
            Some(a) if existing.contains_key(a) => Change::Keep,
            _ => Change::Create,
        };
        if let Some(a) = arn {
            wanted_arns.insert(a);
        }
        steps.push(step("trigger", &format!("change feed of {table}"), &physical, change));
    }
    for q in m.message_handlers.iter().map(|h| h.queue.clone()).collect::<BTreeSet<_>>() {
        let physical = n.queue(&q);
        let arn = queue_arn(&t.region, account, &physical);
        let change = if existing.contains_key(&arn) { Change::Keep } else { Change::Create };
        wanted_arns.insert(arn);
        steps.push(step("trigger", &format!("queue {q}"), &physical, change));
    }
    for arn in existing.keys().filter(|a| !wanted_arns.contains(*a)) {
        steps.push(step("trigger", "no longer needed", arn, Change::Delete));
    }
    Ok(())
}

/// Creates or updates the function and returns its ARN.
#[allow(clippy::too_many_arguments)]
pub(super) async fn ensure_function(
    c: &Clients,
    t: &TargetSpec,
    function: &str,
    artifact: &Artifact,
    role: &str,
    env: Environment,
    fn_tags: HashMap<String, String>,
    log: &(dyn Fn(String) + Sync),
) -> Result<String> {
    use aws_sdk_lambda::primitives::Blob;
    use aws_sdk_lambda::types::{Architecture, FunctionCode, Runtime};

    if let Some(f) = function_info(c, function).await? {
        if f.configuration().and_then(|c| c.state()) == Some(&aws_sdk_lambda::types::State::Failed) {
            ignore_missing(c.lambda.delete_function().function_name(function).send().await, |e| e.is_resource_not_found_exception(), "DeleteFunction")?;
            log(format!("function {function} was in a failed state; recreating it"));
        }
    }
    match function_info(c, function).await? {
        None => {
            // IAM is eventually consistent: a new role may not be assumable for a few seconds
            let mut attempt = 0;
            loop {
                let res = c
                    .lambda
                    .create_function()
                    .function_name(function)
                    .runtime(Runtime::Providedal2023)
                    .architectures(Architecture::Arm64)
                    .handler("bootstrap")
                    .role(role)
                    .code(FunctionCode::builder().zip_file(Blob::new(artifact.zip.clone())).build())
                    .timeout(FUNCTION_TIMEOUT_SECS)
                    .memory_size(t.compute.memory_mb.unwrap_or(DEFAULT_MEMORY_MB) as i32)
                    .environment(env.clone())
                    .set_tags(Some(fn_tags.clone()))
                    .send()
                    .await;
                match res {
                    Ok(_) => break,
                    Err(e) if attempt < 20 && e.as_service_error().is_some_and(|s| s.is_invalid_parameter_value_exception()) => {
                        attempt += 1;
                        tokio::time::sleep(Duration::from_secs(3)).await;
                    }
                    Err(e) => return Err(err("CreateFunction")(e)),
                }
            }
            log(format!("function {function} (created)"));
        }
        Some(f) => {
            let deployed = f.tags.as_ref().and_then(|t| t.get("rondine:code")).cloned();
            let had = compute_of(&f);
            wait_function(c, function).await?;
            if deployed.as_deref() != Some(artifact.hash.as_str()) {
                c.lambda
                    .update_function_code()
                    .function_name(function)
                    .zip_file(Blob::new(artifact.zip.clone()))
                    .architectures(Architecture::Arm64)
                    .send()
                    .await
                    .map_err(err("UpdateFunctionCode"))?;
                wait_function(c, function).await?;
                log(format!("function {function} (new code)"));
            }
            c.lambda
                .update_function_configuration()
                .function_name(function)
                .role(role)
                .environment(env)
                .timeout(FUNCTION_TIMEOUT_SECS)
                // left alone if Rondine never set it
                .set_memory_size(t.compute.memory_mb.or(had.memory_mb.map(|_| DEFAULT_MEMORY_MB)).map(|m| m as i32))
                .send()
                .await
                .map_err(err("UpdateFunctionConfiguration"))?;
            let arn = f.configuration().and_then(|c| c.function_arn()).unwrap_or_default().to_owned();
            c.lambda.tag_resource().resource(arn).set_tags(Some(fn_tags)).send().await.map_err(err("TagResource"))?;
        }
    }
    wait_function(c, function).await?;
    let function_arn = function_info(c, function)
        .await?
        .and_then(|f| f.configuration().and_then(|c| c.function_arn()).map(str::to_owned))
        .ok_or_else(|| Error::internal("function has no ARN"))?;
    Ok(function_arn)
}

/// Makes the function reachable as asked, sets its scaling, and returns its address if it has one.
pub(super) async fn ensure_access(c: &Clients, t: &TargetSpec, function: &str, function_arn: &str, log: &(dyn Fn(String) + Sync)) -> Result<Option<String>> {
    let url = if t.private {
        if has_alias(c, function).await? {
            remove_public_url(c, function, Some(ALIAS), log).await?;
        }
        remove_public_url(c, function, None, log).await?;
        ensure_compute(c, function, t, function_arn, log).await?;
        None
    } else {
        let url = ensure_public_url(c, function, None, log).await?;
        match ensure_compute(c, function, t, function_arn, log).await? {
            // the first address keeps working
            true => Some(ensure_public_url(c, function, Some(ALIAS), log).await?),
            false => Some(url),
        }
    };
    Ok(url)
}

pub(super) async fn apply_triggers(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, account: &str, function: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    use aws_sdk_lambda::types::{EventSourcePosition, FunctionResponseType};
    let existing = mappings(c, function).await?;
    let mut wanted = BTreeSet::new();
    for table in m.change_handlers.iter().map(|h| h.table.clone()).collect::<BTreeSet<_>>() {
        let arn = stream_arn(c, &n.table(&table)).await?.ok_or_else(|| Error::internal(format!("table {table} has no stream")))?;
        if !existing.contains_key(&arn) {
            c.lambda
                .create_event_source_mapping()
                .function_name(function)
                .event_source_arn(&arn)
                .starting_position(EventSourcePosition::TrimHorizon)
                .batch_size(100)
                .maximum_retry_attempts(5)
                .function_response_types(FunctionResponseType::ReportBatchItemFailures)
                .send()
                .await
                .map_err(err("CreateEventSourceMapping"))?;
            log(format!("trigger change feed of {table}"));
        }
        wanted.insert(arn);
    }
    for q in m.message_handlers.iter().map(|h| h.queue.clone()).collect::<BTreeSet<_>>() {
        let arn = queue_arn(&t.region, account, &n.queue(&q));
        if !existing.contains_key(&arn) {
            c.lambda
                .create_event_source_mapping()
                .function_name(function)
                .event_source_arn(&arn)
                .batch_size(10)
                .function_response_types(FunctionResponseType::ReportBatchItemFailures)
                .send()
                .await
                .map_err(err("CreateEventSourceMapping"))?;
            log(format!("trigger queue {q}"));
        }
        wanted.insert(arn);
    }
    for (arn, uuid) in existing.iter().filter(|(a, _)| !wanted.contains(*a)) {
        c.lambda.delete_event_source_mapping().uuid(uuid).send().await.map_err(err("DeleteEventSourceMapping"))?;
        log(format!("removed trigger {arn}"));
    }
    Ok(())
}

pub(super) async fn delete(c: &Clients, t: &TargetSpec, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let function = n.function();
    if let Some(f) = function_info(c, &function).await? {
        check_owner("function", &function, &f.tags.clone().unwrap_or_default(), t)?;
        for uuid in mappings(c, &function).await?.values() {
            ignore_missing(
                c.lambda.delete_event_source_mapping().uuid(uuid).send().await,
                |e| e.is_resource_not_found_exception(),
                "DeleteEventSourceMapping",
            )?;
        }
        let _ = c.lambda.delete_function_url_config().function_name(&function).send().await;
        ignore_missing(
            c.lambda.delete_function().function_name(&function).send().await,
            |e| e.is_resource_not_found_exception(),
            "DeleteFunction",
        )?;
        log(format!("function {function}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::permissions::function_policy;
    use super::super::target::tests::spec;

    #[test]
    fn vars_and_secret_references_reach_the_function() {
        use super::super::spec::{SecretSpec, VarSpec};
        let mut t = spec("prod");
        t.vars.insert("SUPPORT_EMAIL".into(), "help@acme.com".into());
        t.vars.insert(rondine::sign_in::SIGN_IN_VAR.into(), "who".into());
        t.secret_refs.insert("STRIPE_KEY".into(), "arn:aws:secretsmanager:eu-west-1:1:secret:stripe-AbCdEf".into());
        let m = ManifestSpec {
            app: "orders".into(),
            tables: vec![super::super::TableSpec { name: "orders".into(), indexes: vec![] }],
            buckets: vec![],
            queues: vec![],
            change_handlers: vec![],
            message_handlers: vec![],
            upload_handlers: vec![],
            schedules: vec![],
            vars: vec![
                VarSpec { name: "SUPPORT_EMAIL".into(), default: None },
                VarSpec { name: "FOOTER".into(), default: Some("thanks".into()) },
            ],
            secrets: vec![SecretSpec { name: "WEBHOOK_TOKEN".into() }, SecretSpec { name: "STRIPE_KEY".into() }],
            calls: vec![],
            jobs: vec![],
            pieces: vec![],
            models: vec![],
            emails: vec![],
            mailboxes: vec![],
        };
        let n = Names::new(&t);
        let env = function_env(&t, &n, &m, "111", &BTreeMap::new(), None);
        assert_eq!(env["SUPPORT_EMAIL"], "help@acme.com");
        assert_eq!(env["FOOTER"], "thanks");
        assert_eq!(env[rondine::sign_in::SIGN_IN_VAR], "who");
        assert_eq!(env["RONDINE_SECRET_WEBHOOK_TOKEN"], "rondine/orders-prod-aws-eu/WEBHOOK_TOKEN");
        assert!(env["RONDINE_SECRET_STRIPE_KEY"].starts_with("arn:"));
        assert!(!env.values().any(|v| v.contains("help@acme.com") && v.starts_with("arn")), "no values leak into refs");
        let policy = function_policy(&t, &n, &m, "111");
        // every DynamoDB call the runtime makes; emulators don't enforce IAM, so only this catches a gap
        for action in ["GetItem", "BatchGetItem", "PutItem", "UpdateItem", "Query"] {
            assert!(policy.contains(&format!("\"dynamodb:{action}\"")), "missing {action}: {policy}");
        }
        assert!(policy.contains("secret:rondine/orders-prod-aws-eu/WEBHOOK_TOKEN-??????"), "{policy}");
    }
}

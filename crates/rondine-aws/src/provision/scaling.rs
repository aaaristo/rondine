//! Memory, maximum and always-on instances of the function.

use super::function::function_info;
use super::spec::TargetSpec;
use super::target::{ignore_missing, Clients};
use super::err;
use rondine::compute::Compute;
use rondine::{Error, Result};
use std::time::Duration;

/// The settings the function was deployed with.
const COMPUTE_TAG: &str = "rondine:compute";
pub(super) const DEFAULT_MEMORY_MB: u32 = 512;
/// Always-on instances only exist for a published version, which this alias names.
pub(super) const ALIAS: &str = crate::lambda::LIVE_ALIAS;

pub(super) fn compute_of(f: &aws_sdk_lambda::operation::get_function::GetFunctionOutput) -> Compute {
    Compute::from_label(f.tags.as_ref().and_then(|t| t.get(COMPUTE_TAG)).map(String::as_str))
}

pub(super) async fn has_alias(c: &Clients, function: &str) -> Result<bool> {
    match c.lambda.get_alias().function_name(function).name(ALIAS).send().await {
        Ok(_) => Ok(true),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(false),
        Err(e) => Err(err("GetAlias")(e)),
    }
}

/// Sets the scaling, after the function has its new code and configuration. Whether requests should go to
/// the alias. What Rondine never set is left alone.
/// The fewest instances AWS keeps for functions without a reservation. It is 100 in accounts with the usual
/// limit, and 10 in new ones, so below 10 AWS refuses in any case.
const UNRESERVED_MIN: i64 = 10;

fn too_few_instances(setting: &str, n: u32, why: &str) -> Error {
    Error::invalid(format!(
        "AWS does not accept `{setting}({n})`: it takes these instances from the limit all functions in the Region share, and too few would remain. \
         Ask for a higher \"Concurrent executions\" of Lambda in Service Quotas, or remove `{setting}` ({why})"
    ))
}

/// The setting that takes instances from the shared limit. Always-on ones are part of the maximum if there is one.
fn takes(compute: &Compute) -> Option<(&'static str, u32)> {
    compute.max_instances.map(|n| ("max_instances", n)).or(compute.always_on.map(|n| ("always_on", n)))
}

fn check_instances(want: &Compute, had: &Compute, limit: i64, unreserved: i64) -> Result<()> {
    let Some((setting, n)) = takes(want) else { return Ok(()) };
    let had = takes(had).map_or(0, |(_, n)| n as i64);
    if n as i64 > had && unreserved + had - (n as i64) < UNRESERVED_MIN {
        return Err(too_few_instances(setting, n, &format!("the limit is {limit}, {unreserved} of them are free, and at least {UNRESERVED_MIN} must stay free")));
    }
    Ok(())
}

/// Says before anything changes that AWS will refuse the instances.
pub(super) async fn instances_fit(c: &Clients, want: &Compute, had: &Compute) -> Result<()> {
    if takes(want).is_none() {
        return Ok(());
    }
    // without the permission to look, AWS answers when the setting is made
    let Ok(out) = c.lambda.get_account_settings().send().await else { return Ok(()) };
    let Some(l) = out.account_limit() else { return Ok(()) };
    match l.unreserved_concurrent_executions() {
        Some(free) => check_instances(want, had, l.concurrent_executions() as i64, free as i64),
        None => Ok(()),
    }
}

pub(super) async fn ensure_compute(c: &Clients, function: &str, t: &TargetSpec, arn: &str, log: &(dyn Fn(String) + Sync)) -> Result<bool> {
    let had = function_info(c, function).await?.as_ref().map(compute_of).unwrap_or_default();
    let want = &t.compute;
    let alias = has_alias(c, function).await?;

    // always-on instances can't be more than the maximum, not even for a moment
    let shrinks = want.max_instances.is_some_and(|max| had.always_on.is_some_and(|on| on > max));
    // asked for whatever the tag says: a deployment that stopped halfway may have left paid instances
    if alias && (want.always_on.is_none() || shrinks) {
        ignore_missing(
            c.lambda.delete_provisioned_concurrency_config().function_name(function).qualifier(ALIAS).send().await,
            |e| e.is_resource_not_found_exception(),
            "DeleteProvisionedConcurrencyConfig",
        )?;
    }
    if let Some(n) = want.max_instances {
        c.lambda.put_function_concurrency().function_name(function).reserved_concurrent_executions(n as i32).send().await.map_err(|e| {
            match e.as_service_error() {
                Some(s) if s.is_invalid_parameter_value_exception() => too_few_instances("max_instances", n, s.meta().message().unwrap_or_default()),
                _ => err("PutFunctionConcurrency")(e),
            }
        })?;
        log(format!("at most {n} instances"));
    } else if had.max_instances.is_some() {
        ignore_missing(
            c.lambda.delete_function_concurrency().function_name(function).send().await,
            |e| e.is_resource_not_found_exception(),
            "DeleteFunctionConcurrency",
        )?;
        log("no maximum of instances".to_owned());
    }

    // an alias someone uses must follow the code also when nothing is always on any more
    let live = alias || want.always_on.is_some();
    if live {
        let out = c.lambda.publish_version().function_name(function).send().await.map_err(err("PublishVersion"))?;
        let version = out.version().ok_or_else(|| Error::internal("PublishVersion returned no version"))?.to_owned();
        wait_version(c, function, &version).await?;
        if alias {
            c.lambda.update_alias().function_name(function).name(ALIAS).function_version(&version).send().await.map_err(err("UpdateAlias"))?;
        } else {
            c.lambda.create_alias().function_name(function).name(ALIAS).function_version(&version).send().await.map_err(err("CreateAlias"))?;
        }
        if let Some(n) = want.always_on {
            c.lambda
                .put_provisioned_concurrency_config()
                .function_name(function)
                .qualifier(ALIAS)
                .provisioned_concurrent_executions(n as i32)
                .send()
                .await
                .map_err(|e| match e.as_service_error() {
                    Some(s) if s.is_invalid_parameter_value_exception() => too_few_instances("always_on", n, s.meta().message().unwrap_or_default()),
                    _ => err("PutProvisionedConcurrencyConfig")(e),
                })?;
            log(format!("{n} instance(s) always on; AWS takes a few minutes to start them"));
        }
        delete_old_versions(c, function, &version).await;
    }
    c.lambda.tag_resource().resource(arn).tags(COMPUTE_TAG, want.label()).send().await.map_err(err("TagResource"))?;
    Ok(live)
}

async fn wait_version(c: &Clients, function: &str, version: &str) -> Result<()> {
    use aws_sdk_lambda::types::State;
    for _ in 0..180 {
        let cfg = c.lambda.get_function_configuration().function_name(function).qualifier(version).send().await.map_err(err("GetFunctionConfiguration"))?;
        match cfg.state() {
            Some(State::Pending) => tokio::time::sleep(Duration::from_secs(1)).await,
            Some(State::Failed) => return Err(Error::unavailable(format!("version {version} failed: {}", cfg.state_reason().unwrap_or_default()))),
            _ => return Ok(()),
        }
    }
    Err(Error::unavailable(format!("version {version} did not become active")))
}

/// Published versions count against the storage for code. AWS may still move instances away from the
/// previous one, so it stays until the next deployment. Failing to delete one is no reason to stop.
async fn delete_old_versions(c: &Clients, function: &str, current: &str) {
    let mut found = Vec::new();
    let mut marker = None;
    loop {
        let Ok(page) = c.lambda.list_versions_by_function().function_name(function).set_marker(marker).send().await else { return };
        found.extend(page.versions().iter().filter_map(|v| v.version()?.parse::<u64>().ok()));
        marker = page.next_marker().map(str::to_owned);
        if marker.is_none() {
            break;
        }
    }
    found.sort_unstable();
    found.retain(|v| v.to_string() != current);
    found.pop();
    for v in found {
        let _ = c.lambda.delete_function().function_name(function).qualifier(v.to_string()).send().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instances_must_fit_in_the_shared_limit() {
        let c = |max_instances, always_on| Compute { max_instances, always_on, ..Default::default() };
        let none = c(None, None);
        // a new account
        assert!(check_instances(&c(None, Some(1)), &none, 10, 10).unwrap_err().message().contains("always_on(1)"));
        assert!(check_instances(&c(Some(5), Some(1)), &none, 10, 10).unwrap_err().message().contains("max_instances(5)"));
        assert!(check_instances(&none, &none, 10, 10).is_ok());
        // the usual limit
        assert!(check_instances(&c(Some(20), Some(1)), &none, 1000, 1000).is_ok());
        // what the app already has counts, and taking fewer is always fine
        assert!(check_instances(&c(Some(20), None), &c(Some(15), None), 30, 15).is_ok());
        assert!(check_instances(&c(Some(21), None), &c(Some(15), None), 30, 15).is_err());
        assert!(check_instances(&c(Some(10), None), &c(Some(15), None), 20, 5).is_ok());
    }
}

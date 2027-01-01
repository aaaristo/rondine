//! Secrets Manager secrets: names, status, values, preview and deletion.

use super::leftovers::Leftovers;
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{check_owner, identity, ignore_missing, step, tags_of, Change, Clients, Step};
use super::err;
use rondine::{Error, Result};

/// The Secrets Manager secret a declared secret resolves to on this target.
pub(super) fn secret_id(t: &TargetSpec, n: &Names, name: &str) -> String {
    t.secret_refs.get(name).cloned().unwrap_or_else(|| n.secret(name))
}

pub(super) fn secret_arn_pattern(region: &str, account: &str, id: &str) -> String {
    if id.starts_with("arn:") {
        id.to_owned()
    } else {
        // Secrets Manager appends a random 6-character suffix to secret ARNs
        format!("arn:aws:secretsmanager:{region}:{account}:secret:{id}-??????")
    }
}

/// Whether a secret exists and holds a value; never reads the value.
pub enum SecretStatus {
    Set,
    Missing,
}

pub async fn secret_status(c: &Clients, t: &TargetSpec, name: &str) -> Result<SecretStatus> {
    let id = secret_id(t, &Names::new(t), name);
    match c.secrets.describe_secret().secret_id(&id).send().await {
        Ok(d) if d.deleted_date().is_none() && d.last_changed_date().is_some() => Ok(SecretStatus::Set),
        Ok(_) => Ok(SecretStatus::Missing),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(SecretStatus::Missing),
        Err(e) => Err(err("DescribeSecret")(e)),
    }
}

/// The value of a secret, for copying an encryption key to another target of the same environment.
pub async fn secret_value(c: &Clients, t: &TargetSpec, name: &str) -> Result<Option<String>> {
    let id = secret_id(t, &Names::new(t), name);
    match c.secrets.get_secret_value().secret_id(&id).send().await {
        Ok(v) => Ok(v.secret_string),
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => Ok(None),
        Err(e) => Err(err("GetSecretValue")(e)),
    }
}

/// Stores a secret's value in the target's managed secret (created and tagged if needed).
/// Secrets that a target references (`secret_ref`) are managed outside rondine.
pub async fn secret_set(c: &Clients, t: &TargetSpec, name: &str, value: &str) -> Result<String> {
    identity(c, t).await?;
    if let Some(r) = t.secret_refs.get(name) {
        return Err(Error::invalid(format!(
            "target `{}` takes `{name}` from the existing secret `{r}`; set it there",
            t.target
        )));
    }
    let id = Names::new(t).secret(name);
    match c.secrets.describe_secret().secret_id(&id).send().await {
        Ok(d) => {
            let tags = d.tags().iter().filter_map(|t| Some((t.key()?.to_owned(), t.value()?.to_owned()))).collect();
            check_owner("secret", &id, &tags, t)?;
            c.secrets.put_secret_value().secret_id(&id).secret_string(value).send().await.map_err(err("PutSecretValue"))?;
        }
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => {
            let mut req = c.secrets.create_secret().name(&id).secret_string(value);
            for (k, v) in tags_of(t).pairs(name) {
                req = req.tags(aws_sdk_secretsmanager::types::Tag::builder().key(k).value(v).build());
            }
            req.send().await.map_err(err("CreateSecret"))?;
        }
        Err(e) => return Err(err("DescribeSecret")(e)),
    }
    Ok(id)
}

pub(super) async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, steps: &mut Vec<Step>) -> Result<()> {
    for sec in &m.secrets {
        let id = secret_id(t, n, &sec.name);
        let change = match secret_status(c, t, &sec.name).await? {
            SecretStatus::Set => Change::Keep,
            SecretStatus::Missing if t.secret_refs.contains_key(&sec.name) => {
                Change::Attention("the referenced secret does not exist".into())
            }
            SecretStatus::Missing => Change::Attention(format!("no value yet: rondine secret set {} {}", t.env, sec.name)),
        };
        steps.push(step("secret", &sec.name, &id, change));
    }
    Ok(())
}

pub(super) async fn delete(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, left: &Leftovers, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let declared = m.secrets.iter().filter(|s| !t.secret_refs.contains_key(&s.name)).map(|s| n.secret(&s.name));
    for id in declared.chain(left.of("secret")) {
        let d = match c.secrets.describe_secret().secret_id(&id).send().await {
            Ok(d) => d,
            Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => continue,
            Err(e) => return Err(err("DescribeSecret")(e)),
        };
        let tags = d.tags().iter().filter_map(|t| Some((t.key()?.to_owned(), t.value()?.to_owned()))).collect();
        check_owner("secret", &id, &tags, t)?;
        // at once: a secret waiting to be deleted would block the next `rondine secret set`
        ignore_missing(
            c.secrets.delete_secret().secret_id(&id).force_delete_without_recovery(true).send().await,
            |e| e.is_resource_not_found_exception(),
            "DeleteSecret",
        )?;
        log(format!("secret {id} (deleted)"));
    }
    Ok(())
}

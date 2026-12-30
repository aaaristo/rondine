//! The data lock: a tag on the resource group and management locks on the accounts with data.

use super::resources::{identity, tags, Ids, API_COSMOS, API_RG, API_STORAGE};
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{step, Change, Clients, Step};
use rondine::{Error, Result};
use serde_json::{json, Value};

/// The preview line of the data lock, if it matters.
pub(super) fn lock_change(want: Option<bool>, have: bool) -> Option<Change> {
    match (want, have) {
        (Some(true), true) => Some(Change::Keep),
        (Some(true), false) => Some(Change::Create),
        (Some(false), true) => Some(Change::Delete),
        (None, true) => Some(Change::Attention("still on; `.allow_data_deletion()` on the environment takes it off".into())),
        (_, false) => None,
    }
}

/// Fails if the data of this target may not be deleted.
pub(super) fn check_unlocked(t: &TargetSpec, locked: bool) -> Result<()> {
    if locked || t.lock_data == Some(true) {
        return Err(Error::conflict(format!(
            "the data of `{}` in env `{}` is locked; to delete it, add `.allow_data_deletion()` to the environment and run `rondine up {}` first",
            t.target, t.env, t.env
        )));
    }
    Ok(())
}

const API_LOCK: &str = "2020-05-01";

/// The management lock on an account that holds data: nobody can delete the account before it is
/// taken off. It doesn't cover single documents and files.
fn lock_path(account: &str) -> String {
    format!("{account}/providers/Microsoft.Authorization/locks/rondine-data")
}

pub(super) async fn set_locks(c: &Clients, ids: &Ids, n: &Names, on: bool) -> Result<bool> {
    let mut changed = false;
    let mut accounts = vec![(ids.storage(n), API_STORAGE)];
    // with every restored copy
    for r in c.arm.list(&format!("{}/resources", ids.group()), API_RG).await? {
        if r["type"].as_str().is_some_and(|v| v.eq_ignore_ascii_case("Microsoft.DocumentDB/databaseAccounts")) {
            accounts.extend(r["id"].as_str().map(|id| (id.to_owned(), API_COSMOS)));
        }
    }
    for (account, api) in accounts {
        let path = lock_path(&account);
        if c.arm.get(&account, api).await?.is_none() || c.arm.get(&path, API_LOCK).await?.is_some() == on {
            continue;
        }
        if on {
            let body = json!({ "properties": { "level": "CanNotDelete", "notes": "Production data. Taken off by rondine when the environment allows deleting its data." } });
            c.arm.put_plain(&path, API_LOCK, &body).await?;
        } else {
            c.arm.delete(&path, API_LOCK).await?;
        }
        changed = true;
    }
    Ok(changed)
}

/// The data lock is a tag on the resource group, which a plain `down` leaves behind.
const LOCK_TAG: &str = "rondine:data-lock";

pub(super) fn is_locked(group: &Value) -> bool {
    group["tags"][LOCK_TAG] == "true"
}

/// The group's tags after `up`: a PUT replaces them all, so what others added is sent back.
pub(super) fn group_tags(t: &TargetSpec, group: Option<&Value>) -> Value {
    let mut all = group.and_then(|g| g["tags"].as_object()).cloned().unwrap_or_default();
    all.extend(tags(t, "target").as_object().cloned().unwrap_or_default());
    match t.lock_data {
        Some(true) => drop(all.insert(LOCK_TAG.into(), "true".into())),
        Some(false) => drop(all.remove(LOCK_TAG)),
        None => {}
    }
    Value::Object(all)
}

/// Whether the data lock is on in the cloud, whatever the deploy crate says now.
pub async fn data_locked(c: &Clients, t: &TargetSpec, _: &ManifestSpec) -> Result<bool> {
    let account = identity(c, t).await?;
    let ids = Ids::new(&account, &Names::new(t));
    Ok(c.arm.get(&ids.group(), API_RG).await?.is_some_and(|g| is_locked(&g)))
}

/// The preview line of the locks on the accounts.
pub(super) async fn plan(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, have_cosmos: bool, have_storage: bool, steps: &mut Vec<Step>) -> Result<()> {
    if let (Some(on), true) = (t.lock_data, have_cosmos && have_storage) {
        let have = c.arm.get(&lock_path(&ids.cosmos(n)), API_LOCK).await?.is_some() && c.arm.get(&lock_path(&ids.storage(n)), API_LOCK).await?.is_some();
        if have != on {
            steps.push(step("lock", "accounts", &ids.rg, if on { Change::Create } else { Change::Delete }));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_data_lock_stays_until_it_is_taken_off() {
        let mut t = super::super::spec::tests::target();
        t.lock_data = Some(true);
        let mut group = json!({ "tags": { "cost-center": "42" } });
        group["tags"] = group_tags(&t, Some(&group));
        assert!(is_locked(&group));
        assert_eq!(group["tags"]["cost-center"], "42", "other people's tags are kept");
        // no longer marked as production: still locked
        t.lock_data = None;
        group["tags"] = group_tags(&t, Some(&group));
        assert!(is_locked(&group) && check_unlocked(&t, is_locked(&group)).is_err());
        assert!(matches!(lock_change(t.lock_data, true), Some(Change::Attention(_))));
        // allowed in code, but not deployed yet: still locked
        t.lock_data = Some(false);
        assert!(check_unlocked(&t, is_locked(&group)).is_err());
        group["tags"] = group_tags(&t, Some(&group));
        assert!(!is_locked(&group) && check_unlocked(&t, false).is_ok());
        // never deployed with the lock, but marked as production
        t.lock_data = Some(true);
        assert!(check_unlocked(&t, false).is_err());
    }
}

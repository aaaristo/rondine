//! Buckets and queues of the app that it no longer declares.

use super::queues::queues;
use super::script::queue_names;
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{identity, Clients};
use rondine::Result;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leftover {
    /// `bucket` or `queue`.
    pub kind: &'static str,
    pub physical: String,
}

/// Buckets and queues whose names begin like this target's. They have no labels, so they may also belong to
/// another app or target with a longer name. Nothing deletes them.
pub async fn leftovers(c: &Clients, t: &TargetSpec, m: &ManifestSpec) -> Result<Vec<Leftover>> {
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let prefix = format!("{}-", n.base);
    // up to 1,000 with this prefix, which is enough for a hint
    let path = format!("/accounts/{account}/r2/buckets?per_page=1000&name_contains={prefix}");
    let found = c.api.get(&path).await?.unwrap_or_default();
    let buckets: Vec<&str> = found["buckets"].as_array().into_iter().flatten().filter_map(|b| b["name"].as_str()).collect();
    let declared: Vec<String> = m.buckets.iter().map(|b| n.bucket(&b.name)).collect();
    let mut out = undeclared("bucket", &prefix, buckets, &declared);
    let queues = queues(c, &account).await?;
    // what Rondine itself uses has a second `-`
    let declared: Vec<String> = queue_names(t, m).into_iter().chain([n.changes_queue()]).collect();
    out.extend(undeclared("queue", &prefix, queues.keys().map(String::as_str), &declared));
    Ok(out)
}

fn undeclared<'a>(kind: &'static str, prefix: &str, names: impl IntoIterator<Item = &'a str>, declared: &[String]) -> Vec<Leftover> {
    let left = names.into_iter().filter(|x| x.starts_with(prefix) && !declared.iter().any(|d| d == x));
    left.map(|x| Leftover { kind, physical: x.to_owned() }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_names_of_this_target_that_are_not_declared() {
        let names = ["orders-prod-edge-invoices", "orders-prod-edge-scans", "orders-prod-edgy-scans", "shop-orders-prod-edge-scans"];
        let left = undeclared("bucket", "orders-prod-edge-", names, &["orders-prod-edge-invoices".to_owned()]);
        assert_eq!(left, [Leftover { kind: "bucket", physical: "orders-prod-edge-scans".into() }]);
    }
}

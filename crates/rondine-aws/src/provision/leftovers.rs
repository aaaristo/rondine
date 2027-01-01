//! Data of the app that it no longer declares: a table, bucket, queue or secret that was removed from the code.

use super::buckets::bucket_tags;
use super::err;
use super::queues::queue_tags;
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::tables::table_tags;
use super::target::{check_owner, identity, Clients};
use rondine::Result;
use std::collections::{BTreeSet, HashMap};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leftover {
    /// `table`, `bucket`, `queue` or `secret`.
    pub kind: &'static str,
    pub physical: String,
}

#[derive(Debug, Clone, Default)]
pub struct Leftovers {
    /// By name and tags this app's, in this environment and target. `down --delete-data` deletes them.
    pub ours: Vec<Leftover>,
    /// Looks like the app's, but isn't certain. Nothing deletes them.
    pub unsure: Vec<Leftover>,
}

impl Leftovers {
    pub(super) fn of(&self, kind: &str) -> Vec<String> {
        self.ours.iter().filter(|l| l.kind == kind).map(|l| l.physical.clone()).collect()
    }

    /// Two targets that only differ in their suffix have the same tags, so the name has to fit too.
    fn add(&mut self, kind: &'static str, physical: &str, tags: &HashMap<String, String>, t: &TargetSpec, name_of: impl Fn(&str) -> Vec<String>) {
        if check_owner(kind, physical, tags, t).is_err() {
            return; // another app, or not Rondine's
        }
        let fits = tags.get("rondine:resource").is_some_and(|r| name_of(r).iter().any(|n| n == physical));
        let list = if fits { &mut self.ours } else { &mut self.unsure };
        list.push(Leftover { kind, physical: physical.to_owned() });
    }
}

/// What `down --delete-data` deletes beside what the app declares.
pub async fn leftovers(c: &Clients, t: &TargetSpec, m: &ManifestSpec) -> Result<Leftovers> {
    let account = identity(c, t).await?;
    find(c, t, m, &account, true).await
}

/// `strict`: an error if buckets or secrets can't be listed. Only deleting needs the right to do so, `up` doesn't.
pub(super) async fn find(c: &Clients, t: &TargetSpec, m: &ManifestSpec, account: &str, strict: bool) -> Result<Leftovers> {
    // the original tables, whatever copy is in use
    let n = Names::new(&TargetSpec { data: None, ..t.clone() });
    let mut out = Leftovers::default();
    // long names are cut at their end
    let prefix: String = format!("{}-", n.base).chars().take(40).collect();

    let declared: BTreeSet<String> = m.tables.iter().map(|tb| n.table(&tb.name)).collect();
    let mut start = None;
    loop {
        let page = c.ddb.list_tables().set_exclusive_start_table_name(start).send().await.map_err(err("ListTables"))?;
        for name in page.table_names().iter().filter(|x| x.starts_with(&prefix) && !x.starts_with(&n.copies()) && !declared.contains(*x)) {
            let d = match c.ddb.describe_table().table_name(name).send().await {
                Ok(d) => d,
                Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => continue,
                Err(e) => return Err(err("DescribeTable")(e)),
            };
            let tags = table_tags(c, d.table().and_then(|t| t.table_arn()).unwrap_or_default()).await?;
            out.add("table", name, &tags, t, |r| vec![n.table(r)]);
        }
        start = page.last_evaluated_table_name;
        if start.is_none() {
            break;
        }
    }

    let declared: BTreeSet<String> = m.queues.iter().flat_map(|q| [n.queue(&q.name), format!("{}-dlq", n.queue(&q.name))]).collect();
    let mut token = None;
    loop {
        let page = c.sqs.list_queues().queue_name_prefix(&prefix).max_results(1000).set_next_token(token).send().await.map_err(err("ListQueues"))?;
        for url in page.queue_urls() {
            let name = url.rsplit('/').next().unwrap_or_default();
            if !declared.contains(name) {
                out.add("queue", name, &queue_tags(c, url).await?, t, |r| {
                    let queue = n.queue(r.strip_suffix("-dlq").unwrap_or(r));
                    vec![n.queue(r), format!("{queue}-dlq")]
                });
            }
        }
        token = page.next_token;
        if token.is_none() {
            break;
        }
    }

    match buckets(c, t, m, &n, account, &prefix).await {
        Ok(found) => found.iter().for_each(|(name, tags)| out.add("bucket", name, tags, t, |r| vec![n.bucket(r, account, &t.region)])),
        Err(e) if strict => return Err(e),
        Err(_) => {}
    }
    match secrets(c, t, m, &n).await {
        Ok(found) => found.iter().for_each(|(name, tags)| out.add("secret", name, tags, t, |r| vec![n.secret(r)])),
        Err(e) if strict => return Err(e),
        Err(_) => {}
    }
    Ok(out)
}

type Found = Vec<(String, HashMap<String, String>)>;

async fn buckets(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, account: &str, prefix: &str) -> Result<Found> {
    let declared: BTreeSet<String> = m.buckets.iter().map(|b| n.bucket(&b.name, account, &t.region)).collect();
    let mut out = Vec::new();
    let mut token = None;
    loop {
        let req = c.s3.list_buckets().prefix(prefix).bucket_region(&t.region).max_buckets(1000);
        let page = req.set_continuation_token(token).send().await.map_err(err("ListBuckets"))?;
        for name in page.buckets().iter().filter_map(|b| b.name()).filter(|x| x.starts_with(prefix) && !declared.contains(*x)) {
            out.push((name.to_owned(), bucket_tags(c, name).await?));
        }
        token = page.continuation_token;
        if token.is_none() {
            return Ok(out);
        }
    }
}

async fn secrets(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names) -> Result<Found> {
    use aws_sdk_secretsmanager::types::{Filter, FilterNameStringType};
    let prefix = n.secret("");
    // one that the target takes from somewhere else now may still have its old one here
    let declared: BTreeSet<String> = m.secrets.iter().filter(|s| !t.secret_refs.contains_key(&s.name)).map(|s| n.secret(&s.name)).collect();
    // a secret that a target refers to by this name isn't left over
    let referenced: BTreeSet<&str> = t.secret_refs.values().map(String::as_str).collect();
    let mut out = Vec::new();
    let mut token = None;
    loop {
        let filter = Filter::builder().key(FilterNameStringType::Name).values(&prefix).build();
        let page = c.secrets.list_secrets().filters(filter).set_next_token(token).send().await.map_err(err("ListSecrets"))?;
        for s in page.secret_list() {
            let (name, arn) = (s.name().unwrap_or_default(), s.arn().unwrap_or_default());
            if !name.starts_with(&prefix) || declared.contains(name) || referenced.contains(name) || referenced.contains(arn) {
                continue;
            }
            out.push((name.to_owned(), s.tags().iter().filter_map(|t| Some((t.key()?.to_owned(), t.value()?.to_owned()))).collect()));
        }
        token = page.next_token;
        if token.is_none() {
            return Ok(out);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::target::tests::spec;
    use super::super::target::tags_of;
    use super::*;

    #[test]
    fn only_what_is_certainly_ours_is_deleted() {
        let t = spec("prod");
        let n = Names::new(&t);
        let tags = |t: &TargetSpec, r: &str| tags_of(t).pairs(r).into_iter().collect::<HashMap<_, _>>();
        let mut l = Leftovers::default();
        let mut add = |name: &str, tags: HashMap<String, String>| l.add("table", name, &tags, &t, |r| vec![n.table(r)]);
        add("orders-prod-aws-eu-notes", tags(&t, "notes"));
        // the same target with a suffix has the same tags
        let other = Names::new(&TargetSpec { suffix: Some("b".into()), ..t.clone() });
        add(&other.table("notes"), tags(&t, "notes"));
        // another app whose name begins like ours, and a table without tags
        add("orders-prod-aws-eu-x-notes", tags(&TargetSpec { target: "aws-eu-x".into(), ..t.clone() }, "notes"));
        add("orders-prod-aws-eu-old", HashMap::new());
        assert_eq!(l.of("table"), ["orders-prod-aws-eu-notes"]);
        assert_eq!(l.unsure.iter().map(|l| l.physical.as_str()).collect::<Vec<_>>(), ["orders-prod-aws-eu-b-notes"]);
    }
}

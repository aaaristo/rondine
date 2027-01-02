//! Emails that arrive: one receipt rule of SES, which stores them in the app's bucket and then tells the function.
//! See `docs/design/receiving-email.md`.
//!
//! An account has one active set of these rules in each Region, which other apps and people use too. So ours is one
//! rule in the active set; the others stay as they are. Only without an active set is there a new one. Rules have no
//! tags: ours has our name, and stores into our bucket.

use super::spec::{ManifestSpec, Names, TargetSpec};
use super::target::{step, Change, Clients, Step};
use super::{build, err};
use crate::lambda::MAIL_PREFIX;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_ses::types::{InvocationType, LambdaAction, ReceiptAction, ReceiptRule, S3Action, TlsPolicy};
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::time::Duration;

/// The set that is made if none is active.
const RULE_SET: &str = "rondine";
/// Our statement in the bucket's policy. While it's there, there can be a rule.
const STATEMENT: &str = "RondineEmails";

/// The Regions in which [SES receives emails](https://docs.aws.amazon.com/ses/latest/dg/regions.html). Only for
/// explanations: new ones work too.
const REGIONS: [&str; 22] = [
    "us-east-1", "us-east-2", "us-west-1", "us-west-2", "af-south-1", "ap-southeast-1", "ap-southeast-2", "ap-southeast-3", "ap-south-1",
    "ap-northeast-1", "ap-northeast-2", "ap-northeast-3", "ca-central-1", "eu-central-1", "eu-west-1", "eu-west-2", "eu-west-3", "eu-south-1",
    "eu-north-1", "il-central-1", "me-south-1", "sa-east-1",
];

/// Whether SES is known to receive emails there.
pub fn receives_in(region: &str) -> bool {
    REGIONS.contains(&region)
}

/// The rule that the app needs.
#[derive(Debug, Clone)]
pub struct MailRule {
    pub name: String,
    pub bucket: String,
    /// The function, or its alias.
    pub function: String,
    pub addresses: Vec<String>,
}

fn lower(addresses: &[String]) -> BTreeSet<String> {
    addresses.iter().map(|a| a.to_lowercase()).collect()
}

fn bucket_of(rule: &ReceiptRule) -> Option<&str> {
    rule.actions().iter().find_map(|a| a.s3_action()).map(|a| a.bucket_name())
}

impl MailRule {
    fn rule(&self) -> Result<ReceiptRule> {
        let store = build(S3Action::builder().bucket_name(&self.bucket).object_key_prefix(MAIL_PREFIX).build())?;
        let tell = build(LambdaAction::builder().function_arn(&self.function).invocation_type(InvocationType::Event).build())?;
        build(
            ReceiptRule::builder()
                .name(&self.name)
                .enabled(true)
                .scan_enabled(true)
                .tls_policy(TlsPolicy::Optional)
                .set_recipients(Some(self.addresses.clone()))
                .actions(ReceiptAction::builder().s3_action(store).build())
                .actions(ReceiptAction::builder().lambda_action(tell).build())
                .build(),
        )
    }
    fn is(&self, r: &ReceiptRule) -> bool {
        let tells = r.actions().iter().filter_map(|a| a.lambda_action()).any(|a| a.function_arn() == self.function);
        r.enabled() && r.scan_enabled() && tells && lower(r.recipients()) == lower(&self.addresses)
    }
}

/// The active set, and our rule in it. An error if the rule isn't ours.
async fn find(ses: &aws_sdk_ses::Client, name: &str, bucket: &str) -> Result<(Option<String>, Option<ReceiptRule>)> {
    let active = ses.describe_active_receipt_rule_set().send().await.map_err(err("DescribeActiveReceiptRuleSet"))?;
    let Some(set) = active.metadata().and_then(|m| m.name()).map(str::to_owned) else { return Ok((None, None)) };
    let rule = active.rules().iter().find(|r| r.name() == name).cloned();
    if rule.as_ref().is_some_and(|r| bucket_of(r) != Some(bucket)) {
        return Err(Error::conflict(format!("the receipt rule `{name}` in Amazon SES is not managed by rondine; refusing to touch it")));
    }
    Ok((Some(set), rule))
}

/// What `up` would do for each of these addresses. Read-only.
pub async fn rule_changes(ses: &aws_sdk_ses::Client, want: &MailRule) -> Result<Vec<(String, Change)>> {
    let (_, have) = find(ses, &want.name, &want.bucket).await?;
    let now = have.as_ref().map(|r| lower(r.recipients())).unwrap_or_default();
    let on = have.as_ref().is_some_and(|r| r.enabled());
    let mut out: Vec<_> = want.addresses.iter().map(|a| {
        (a.clone(), match now.contains(&a.to_lowercase()) {
            false => Change::Create,
            true if on => Change::Keep,
            true => Change::Update("turn the rule on".into()),
        })
    }).collect();
    let wanted = lower(&want.addresses);
    out.extend(now.into_iter().filter(|a| !wanted.contains(a)).map(|a| (a, Change::Delete)));
    Ok(out)
}

/// Makes the rule, or changes it. The bucket and the function have to let SES in already. Whether something changed.
pub async fn ensure_mail_rule(ses: &aws_sdk_ses::Client, want: &MailRule) -> Result<bool> {
    let (set, have) = find(ses, &want.name, &want.bucket).await?;
    if have.as_ref().is_some_and(|r| want.is(r)) {
        return Ok(false);
    }
    let set = match set {
        Some(set) => set,
        None => {
            match ses.create_receipt_rule_set().rule_set_name(RULE_SET).send().await {
                Err(e) if !e.as_service_error().is_some_and(|s| s.is_already_exists_exception()) => return Err(err("CreateReceiptRuleSet")(e)),
                _ => {}
            }
            // an old set can have rules that nobody wants back
            let rules = ses.describe_receipt_rule_set().rule_set_name(RULE_SET).send().await.map_err(err("DescribeReceiptRuleSet"))?;
            if rules.rules().iter().any(|r| r.name() != want.name) {
                return Err(Error::conflict(format!("no receipt rule set of Amazon SES is active, and `{RULE_SET}` has rules of others; activate the one you want")));
            }
            ses.set_active_receipt_rule_set().rule_set_name(RULE_SET).send().await.map_err(err("SetActiveReceiptRuleSet"))?;
            RULE_SET.to_owned()
        }
    };
    // from before the set was turned off
    let have = match have {
        Some(_) => true,
        None if set == RULE_SET => find(ses, &want.name, &want.bucket).await?.1.is_some(),
        None => false,
    };
    let rule = want.rule()?;
    // SES tries the bucket and the function first, and new permissions take up to a minute to work
    for attempt in 0.. {
        let done = match have {
            true => ses.update_receipt_rule().rule_set_name(&set).rule(rule.clone()).send().await.map(|_| ()).map_err(|e| (e.code().unwrap_or_default().to_owned(), err("UpdateReceiptRule")(e))),
            // at the start, so that no other rule can stop the email before
            false => ses.create_receipt_rule().rule_set_name(&set).rule(rule.clone()).send().await.map(|_| ()).map_err(|e| (e.code().unwrap_or_default().to_owned(), err("CreateReceiptRule")(e))),
        };
        match done {
            Ok(()) => break,
            Err((code, _)) if ["InvalidS3Configuration", "InvalidLambdaFunction"].contains(&code.as_str()) && attempt < 15 => tokio::time::sleep(Duration::from_secs(5)).await,
            Err((_, e)) => return Err(e),
        }
    }
    Ok(true)
}

/// Removes our rule from the active set, which stays active.
pub async fn remove_mail_rule(ses: &aws_sdk_ses::Client, name: &str, bucket: &str) -> Result<bool> {
    let (Some(set), Some(_)) = find(ses, name, bucket).await? else { return Ok(false) };
    ses.delete_receipt_rule().rule_set_name(set).rule_name(name).send().await.map_err(err("DeleteReceiptRule"))?;
    Ok(true)
}

/// A bucket's policy with our statement or without it; `None` if nothing is left.
fn with_statement(policy: Option<&str>, ours: Option<Value>) -> Option<Value> {
    let mut policy: Value = policy.and_then(|p| serde_json::from_str(p).ok()).unwrap_or_else(|| json!({ "Version": "2012-10-17" }));
    let mut statements = match &policy["Statement"] {
        Value::Array(all) => all.clone(),
        // a single one may stand alone
        one @ Value::Object(_) => vec![one.clone()],
        _ => Vec::new(),
    };
    statements.retain(|s| s["Sid"] != STATEMENT);
    statements.extend(ours);
    if statements.is_empty() {
        return None;
    }
    policy["Statement"] = statements.into();
    Some(policy)
}

/// The rule, in whatever set is active.
fn rule_arn(region: &str, account: &str, name: &str) -> String {
    format!("arn:aws:ses:{region}:{account}:receipt-rule-set/*:receipt-rule/{name}")
}

fn statement(bucket: &str, region: &str, account: &str, name: &str) -> Value {
    json!({
        "Sid": STATEMENT,
        "Effect": "Allow",
        "Principal": { "Service": "ses.amazonaws.com" },
        "Action": "s3:PutObject",
        "Resource": format!("arn:aws:s3:::{bucket}/{MAIL_PREFIX}*"),
        "Condition": { "StringEquals": { "aws:SourceAccount": account }, "ArnLike": { "aws:SourceArn": rule_arn(region, account, name) } },
    })
}

/// `None` also without the bucket: whoever deploys an app that never had a mailbox needs no permission for policies.
async fn bucket_policy(s3: &aws_sdk_s3::Client, bucket: &str) -> Result<Option<String>> {
    match s3.head_bucket().bucket(bucket).send().await {
        Ok(_) => {}
        Err(e) if e.as_service_error().is_some_and(|s| s.is_not_found()) => return Ok(None),
        Err(e) => return Err(err("HeadBucket")(e)),
    }
    match s3.get_bucket_policy().bucket(bucket).send().await {
        Ok(p) => Ok(p.policy),
        Err(e) if matches!(e.code(), Some("NoSuchBucketPolicy" | "NoSuchBucket")) => Ok(None),
        Err(e) => Err(err("GetBucketPolicy")(e)),
    }
}

fn has_statement(policy: Option<&str>) -> bool {
    policy.and_then(|p| serde_json::from_str::<Value>(p).ok()).is_some_and(|p| p["Statement"].as_array().into_iter().flatten().any(|s| s["Sid"] == STATEMENT))
}

async fn set_statement(s3: &aws_sdk_s3::Client, bucket: &str, have: Option<&str>, ours: Option<Value>) -> Result<()> {
    let want = with_statement(have, ours);
    if have.and_then(|p| serde_json::from_str::<Value>(p).ok()) == want {
        return Ok(());
    }
    match want {
        Some(p) => s3.put_bucket_policy().bucket(bucket).policy(p.to_string()).send().await.map(|_| ()).map_err(err("PutBucketPolicy")),
        None => s3.delete_bucket_policy().bucket(bucket).send().await.map(|_| ()).map_err(err("DeleteBucketPolicy")),
    }
}

/// An error of SES in a Region that may not have this.
fn explained(region: &str) -> impl Fn(Error) -> Error + '_ {
    move |e| match receives_in(region) {
        true => e,
        false => Error::new(e.kind(), format!("Amazon SES doesn't seem to receive emails in {region}: {}", e.message())),
    }
}

pub(super) async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, account: &str, steps: &mut Vec<Step>) -> Result<()> {
    let receives = m.receives(&t.vars);
    let bucket = n.bucket(rondine::mailbox::BUCKET, account, &t.region);
    if receives.is_empty() && !has_statement(bucket_policy(&c.s3, &bucket).await?.as_deref()) {
        return Ok(());
    }
    let want = MailRule { name: n.mail_rule(), bucket, function: String::new(), addresses: receives.iter().map(|(_, a)| a.clone()).collect() };
    for (address, change) in rule_changes(&c.ses, &want).await.map_err(explained(&t.region))? {
        let mailbox = receives.iter().find(|(_, a)| a.eq_ignore_ascii_case(&address)).map_or("no longer declared", |(m, _)| m);
        steps.push(step("mailbox", mailbox, &address, change));
    }
    Ok(())
}

/// The rule for the app's mailboxes, or none any more.
pub(super) async fn apply(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, account: &str, function: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let receives = m.receives(&t.vars);
    if receives.is_empty() {
        return delete(c, t, n, account, log).await;
    }
    let (name, bucket) = (n.mail_rule(), n.bucket(rondine::mailbox::BUCKET, account, &t.region));
    let have = bucket_policy(&c.s3, &bucket).await?;
    set_statement(&c.s3, &bucket, have.as_deref(), Some(statement(&bucket, &t.region, account, &name))).await?;
    let allowed = c
        .lambda
        .add_permission()
        .function_name(function)
        .statement_id("rondine-mail")
        .action("lambda:InvokeFunction")
        .principal("ses.amazonaws.com")
        .source_account(account)
        .source_arn(rule_arn(&t.region, account, &name))
        .send()
        .await;
    match allowed {
        Err(e) if !e.as_service_error().is_some_and(|s| s.is_resource_conflict_exception()) => return Err(err("AddPermission")(e)),
        _ => {}
    }
    let rule = MailRule { name, bucket, function: function.to_owned(), addresses: receives.iter().map(|(_, a)| a.clone()).collect() };
    if ensure_mail_rule(&c.ses, &rule).await.map_err(explained(&t.region))? {
        log(format!("receipt rule {} for {} mailboxes", rule.name, receives.len()));
    }
    Ok(())
}

/// Removes the rule, if there can be one.
pub(super) async fn delete(c: &Clients, t: &TargetSpec, n: &Names, account: &str, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let (name, bucket) = (n.mail_rule(), n.bucket(rondine::mailbox::BUCKET, account, &t.region));
    let have = bucket_policy(&c.s3, &bucket).await?;
    if !has_statement(have.as_deref()) {
        return Ok(());
    }
    if remove_mail_rule(&c.ses, &name, &bucket).await.map_err(explained(&t.region))? {
        log(format!("receipt rule {name} (removed)"));
    }
    set_statement(&c.s3, &bucket, have.as_deref(), None).await
}

#[cfg(test)]
#[path = "mail_tests.rs"]
mod tests;

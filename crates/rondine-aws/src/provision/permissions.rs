//! IAM roles and what they allow.

use super::queues::queue_arn;
use super::secrets::{secret_arn_pattern, secret_id};
use super::spec::{ManifestSpec, Names, TargetSpec};
use super::tables::table_arn;
use super::target::{check_owner, ignore_missing, step, Change, Clients, Step};
use super::{build, err, Tags};
use rondine::{Error, Result};
use serde_json::json;
use std::collections::HashMap;

pub(super) async fn role_arn(c: &Clients, name: &str) -> Result<Option<(String, HashMap<String, String>)>> {
    match c.iam.get_role().role_name(name).send().await {
        Ok(o) => {
            let role = o.role.ok_or_else(|| Error::internal("GetRole returned no role"))?;
            let tags = role.tags().iter().map(|t| (t.key().to_owned(), t.value().to_owned())).collect();
            Ok(Some((role.arn().to_owned(), tags)))
        }
        Err(e) if e.as_service_error().is_some_and(|s| s.is_no_such_entity_exception()) => Ok(None),
        Err(e) => Err(err("GetRole")(e)),
    }
}

pub(super) const LAMBDA_TRUST: &str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}"#;
pub(super) const SCHEDULER_TRUST: &str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"scheduler.amazonaws.com"},"Action":"sts:AssumeRole"}]}"#;

pub(super) async fn ensure_role(c: &Clients, name: &str, trust: &str, policy: &str, tags: &Tags, logical: &str) -> Result<String> {
    let arn = match role_arn(c, name).await? {
        Some((arn, _)) => arn,
        None => {
            let mut req = c.iam.create_role().role_name(name).assume_role_policy_document(trust);
            for (k, v) in tags.pairs(logical) {
                req = req.tags(build(aws_sdk_iam::types::Tag::builder().key(k).value(v).build())?);
            }
            req.send().await.map_err(err("CreateRole"))?.role.map(|r| r.arn().to_owned()).unwrap_or_default()
        }
    };
    c.iam
        .put_role_policy()
        .role_name(name)
        .policy_name("rondine")
        .policy_document(policy)
        .send()
        .await
        .map_err(err("PutRolePolicy"))?;
    Ok(arn)
}

pub(super) fn function_policy(t: &TargetSpec, n: &Names, m: &ManifestSpec, account: &str) -> String {
    let r = &t.region;
    let tables: Vec<String> = m.tables.iter().map(|tb| table_arn(r, account, &n.table(&tb.name))).collect();
    let indexes: Vec<String> = tables.iter().map(|a| format!("{a}/index/*")).collect();
    let streams: Vec<String> = tables.iter().map(|a| format!("{a}/stream/*")).collect();
    let buckets: Vec<String> = m.buckets.iter().map(|b| format!("arn:aws:s3:::{}", n.bucket(&b.name, account, r))).collect();
    let objects: Vec<String> = buckets.iter().map(|b| format!("{b}/*")).collect();
    let queues: Vec<String> = m
        .queues
        .iter()
        .flat_map(|q| {
            let name = n.queue(&q.name);
            [queue_arn(r, account, &name), queue_arn(r, account, &format!("{name}-dlq"))]
        })
        .collect();
    let mut statements = vec![json!({
        "Effect": "Allow",
        "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
        "Resource": "*"
    })];
    let mut add = |actions: &[&str], resources: Vec<String>| {
        if !resources.is_empty() {
            statements.push(json!({ "Effect": "Allow", "Action": actions, "Resource": resources }));
        }
    };
    add(
        &["dynamodb:GetItem", "dynamodb:BatchGetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:Query", "dynamodb:Scan", "dynamodb:TransactWriteItems", "dynamodb:ConditionCheckItem", "dynamodb:DescribeTable"],
        tables.iter().chain(&indexes).cloned().collect(),
    );
    add(&["dynamodb:DescribeStream", "dynamodb:GetRecords", "dynamodb:GetShardIterator", "dynamodb:ListStreams"], streams);
    add(&["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"], objects);
    add(&["s3:ListBucket"], buckets);
    add(
        &["sqs:SendMessage", "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes", "sqs:ChangeMessageVisibility"],
        queues,
    );
    add(
        &["secretsmanager:GetSecretValue"],
        m.secrets.iter().map(|s| secret_arn_pattern(r, account, &secret_id(t, n, &s.name))).collect(),
    );
    let callees = t.deployed_callees(&m.calls);
    let function = |name: String| format!("arn:aws:lambda:{r}:{account}:function:{name}");
    let mut invoked: Vec<String> = callees.iter().map(|(_, c)| function(Names::new(c).function())).collect();
    if !m.pieces.is_empty() {
        // itself, and the alias it has while instances are always on
        invoked.extend([function(n.function()), function(format!("{}:{}", n.function(), super::scaling::ALIAS))]);
    }
    add(&["lambda:InvokeFunction"], invoked);
    add(&["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"], model_arns(t, m, account));
    let senders = m.senders(&t.vars);
    if !senders.is_empty() {
        // which identity counts (the address, its domain or a parent) depends on what is verified, and in the sandbox the
        // recipient's counts too; so the sender's address is the limit
        statements.push(json!({
            "Effect": "Allow",
            "Action": ["ses:SendEmail", "ses:SendRawEmail"],
            "Resource": [format!("arn:aws:ses:{r}:{account}:identity/*"), format!("arn:aws:ses:{r}:{account}:configuration-set/*")],
            "Condition": { "StringEquals": { "ses:FromAddress": senders } }
        }));
    }
    if !m.jobs.is_empty() {
        statements.extend(super::jobs::statements(r, account, n, m));
    }
    json!({ "Version": "2012-10-17", "Statement": statements }).to_string()
}

/// The Bedrock models this environment chose.
fn model_arns(t: &TargetSpec, m: &ManifestSpec, account: &str) -> Vec<String> {
    let r = &t.region;
    let mut arns: Vec<String> = Vec::new();
    for model in &m.models {
        let default = m.vars.iter().find(|v| v.name == model.var).and_then(|v| v.default.as_ref());
        let setting = t.vars.get(&model.var).or(default).map_or("", String::as_str);
        for id in rondine::hosted::chosen(setting).filter(|h| h.service == "bedrock").map(|h| h.model) {
            match id.split_once('.') {
                // a profile sends requests to the model in one of its Regions; `global` ones also need it without a Region
                Some((area, model)) if ["eu", "us", "us-gov", "apac", "jp", "au", "ca", "global"].contains(&area) => {
                    arns.push(format!("arn:aws:bedrock:{r}:{account}:inference-profile/{id}"));
                    arns.push(format!("arn:aws:bedrock:*::foundation-model/{model}"));
                }
                _ => arns.push(format!("arn:aws:bedrock:{r}::foundation-model/{id}")),
            }
        }
    }
    arns.sort();
    arns.dedup();
    arns
}

pub(super) async fn delete_role(c: &Clients, name: &str, t: &TargetSpec) -> Result<bool> {
    let Some((_, tags)) = role_arn(c, name).await? else { return Ok(false) };
    check_owner("IAM role", name, &tags, t)?;
    let _ = c.iam.delete_role_policy().role_name(name).policy_name("rondine").send().await;
    ignore_missing(c.iam.delete_role().role_name(name).send().await, |e| e.is_no_such_entity_exception(), "DeleteRole")?;
    Ok(true)
}

pub(super) async fn plan(c: &Clients, t: &TargetSpec, n: &Names, steps: &mut Vec<Step>) -> Result<()> {
    let role = n.role();
    match role_arn(c, &role).await? {
        Some((_, tags)) => {
            check_owner("IAM role", &role, &tags, t)?;
            steps.push(step("role", "function", &role, Change::Keep));
        }
        None => steps.push(step("role", "function", &role, Change::Create)),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::function::function_env;
    use super::super::target::tests::spec;
    use std::collections::BTreeMap;

    #[test]
    fn calls_are_limited_to_the_declared_apps() {
        use serde_json::Value;
        let mut t = spec("prod");
        let m = |calls: Value| {
            ManifestSpec::from_json(&json!({ "app": "orders", "tables": [], "buckets": [], "queues": [], "change_handlers": [], "message_handlers": [], "schedules": [], "calls": calls })).unwrap()
        };
        let n = Names::new(&t);
        assert!(!function_policy(&t, &n, &m(json!([])), "111").contains("InvokeFunction"));
        t.callees.insert("email".into(), rondine::calls::Callee { env: Some("shared".into()), target: Some("main".into()), ..Default::default() });
        t.callees.insert("rates".into(), rondine::calls::Callee { url: Some("https://rates.example.com".into()), ..Default::default() });
        let m = m(json!(["billing", "email", "rates"]));
        let policy: Value = serde_json::from_str(&function_policy(&t, &n, &m, "111")).unwrap();
        let invoke = policy["Statement"].as_array().unwrap().iter().find(|s| s["Action"][0] == "lambda:InvokeFunction").unwrap();
        let arn = |f: &str| format!("arn:aws:lambda:{}:111:function:{f}", t.region);
        assert_eq!(invoke["Resource"], json!([arn("billing-prod-aws-eu"), arn("email-shared-main")]));
        let calls: Value = serde_json::from_str(&function_env(&t, &n, &m, "111", &BTreeMap::new(), None)[rondine::calls::CALLS_VAR]).unwrap();
        assert_eq!(calls, json!({ "billing": "lambda:billing-prod-aws-eu", "email": "lambda:email-shared-main", "rates": "https://rates.example.com" }));
    }

    #[test]
    fn only_an_app_with_pieces_may_invoke_itself() {
        let t = spec("prod");
        let m = ManifestSpec::from_json(&json!({ "app": "orders", "tables": [], "buckets": [], "queues": [], "change_handlers": [], "message_handlers": [], "schedules": [], "pieces": [{ "name": "part", "timeout": 25 }] })).unwrap();
        let policy: serde_json::Value = serde_json::from_str(&function_policy(&t, &Names::new(&t), &m, "111")).unwrap();
        let invoke = policy["Statement"].as_array().unwrap().iter().find(|s| s["Action"][0] == "lambda:InvokeFunction").unwrap();
        let own = format!("arn:aws:lambda:{}:111:function:orders-prod-aws-eu", t.region);
        assert_eq!(invoke["Resource"], json!([own, format!("{own}:live")]));
    }

    #[test]
    fn only_the_chosen_senders_are_allowed() {
        let mut t = spec("prod");
        let m = ManifestSpec::from_json(&json!({
            "app": "orders", "tables": [], "buckets": [], "queues": [], "change_handlers": [], "message_handlers": [], "schedules": [],
            "vars": [{ "name": "EMAIL_RECEIPTS", "default": "local" }, { "name": "EMAIL_ALERTS", "default": "local" }],
            "emails": [{ "var": "EMAIL_RECEIPTS", "key": "EMAIL_KEY" }, { "var": "EMAIL_ALERTS", "key": "EMAIL_KEY" }],
        }))
        .unwrap();
        assert!(!function_policy(&t, &Names::new(&t), &m, "111").contains("ses:"));
        t.vars.insert("EMAIL_RECEIPTS".into(), "Acme <orders@acme.com>".into());
        let policy: serde_json::Value = serde_json::from_str(&function_policy(&t, &Names::new(&t), &m, "111")).unwrap();
        let ses = policy["Statement"].as_array().unwrap().iter().find(|s| s["Action"][0] == "ses:SendEmail").unwrap();
        assert_eq!(ses["Condition"], json!({ "StringEquals": { "ses:FromAddress": ["orders@acme.com"] } }));
        assert_eq!(ses["Resource"][0], format!("arn:aws:ses:{}:111:identity/*", t.region));
    }

    #[test]
    fn only_the_chosen_models_are_allowed() {
        let mut t = spec("prod");
        let m = ManifestSpec::from_json(&json!({
            "app": "orders", "tables": [], "buckets": [], "queues": [], "change_handlers": [], "message_handlers": [], "schedules": [],
            "vars": [{ "name": "MODEL_A", "default": "bedrock:openai.gpt-oss-20b-1:0" }, { "name": "MODEL_B", "default": "anthropic:claude-opus-5-6" }],
            "models": [{ "var": "MODEL_A", "key": null }, { "var": "MODEL_B", "key": "K" }],
        }))
        .unwrap();
        let r = t.region.clone();
        assert_eq!(model_arns(&t, &m, "111"), [format!("arn:aws:bedrock:{r}::foundation-model/openai.gpt-oss-20b-1:0")]);
        t.vars.insert("MODEL_A".into(), "openai:other".into());
        assert!(!function_policy(&t, &Names::new(&t), &m, "111").contains("bedrock"));
        t.vars.insert("MODEL_B".into(), "bedrock:eu.anthropic.claude-opus-5-5".into());
        let profile = ["arn:aws:bedrock:*::foundation-model/anthropic.claude-opus-5-5".to_owned(), format!("arn:aws:bedrock:{r}:111:inference-profile/eu.anthropic.claude-opus-5-5")];
        assert_eq!(model_arns(&t, &m, "111"), profile);
        // a list of models allows each of them
        t.vars.insert("MODEL_A".into(), "a = bedrock:x.y, b = anthropic:c, bedrock:x.z".into());
        t.vars.remove("MODEL_B");
        assert_eq!(model_arns(&t, &m, "111"), ["x.y", "x.z"].map(|id| format!("arn:aws:bedrock:{r}::foundation-model/{id}")));
    }
}

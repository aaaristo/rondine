//! EventBridge Scheduler schedules.

use super::permissions::{ensure_role, SCHEDULER_TRUST};
use super::spec::{ManifestSpec, Names, ScheduleSpec, TargetSpec};
use super::target::{ignore_missing, step, Change, Clients, Step};
use super::{build, err, to_aws_cron, Tags};
use rondine::Result;
use serde_json::json;
use std::collections::HashMap;
use std::time::Duration;

fn desired_schedules<'a>(m: &'a ManifestSpec, t: &TargetSpec) -> Vec<&'a ScheduleSpec> {
    m.schedules.iter().filter(|s| s.run == "every_region" || t.leader).collect()
}

fn tick_input(name: &str) -> String {
    json!({ "rondine": "tick", "schedule": name, "scheduled_at": "<aws.scheduler.scheduled-time>" }).to_string()
}

async fn group_schedules(c: &Clients, group: &str) -> Result<Option<HashMap<String, String>>> {
    match c.scheduler.get_schedule_group().name(group).send().await {
        Ok(_) => {}
        Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => return Ok(None),
        Err(e) => return Err(err("GetScheduleGroup")(e)),
    }
    let mut out = HashMap::new();
    let mut token = None;
    loop {
        let page =
            c.scheduler.list_schedules().group_name(group).set_next_token(token).send().await.map_err(err("ListSchedules"))?;
        for s in page.schedules() {
            if let Some(name) = s.name() {
                let full = c.scheduler.get_schedule().group_name(group).name(name).send().await.map_err(err("GetSchedule"))?;
                out.insert(name.to_owned(), full.schedule_expression().unwrap_or_default().to_owned());
            }
        }
        match page.next_token {
            Some(t) => token = Some(t),
            None => return Ok(Some(out)),
        }
    }
}

/// EventBridge Scheduler's answer while a new role is not assumable yet; other validation errors
/// are permanent.
fn role_not_ready(e: &aws_sdk_scheduler::operation::create_schedule::CreateScheduleError) -> bool {
    use aws_sdk_scheduler::operation::create_schedule::CreateScheduleError::ValidationException;
    matches!(e, ValidationException(v) if v.message().contains("assume the role"))
}

pub(super) async fn apply_schedules(
    c: &Clients,
    t: &TargetSpec,
    n: &Names,
    m: &ManifestSpec,
    tags: &Tags,
    function_arn: &str,
    log: &(dyn Fn(String) + Sync),
) -> Result<()> {
    use aws_sdk_scheduler::types::{FlexibleTimeWindow, FlexibleTimeWindowMode, RetryPolicy, Target};
    let group = n.schedule_group();
    let want = desired_schedules(m, t);
    let have = group_schedules(c, &group).await?;
    if want.is_empty() && have.is_none() {
        return Ok(());
    }
    if have.is_none() {
        let mut req = c.scheduler.create_schedule_group().name(&group);
        for (k, v) in tags.pairs("schedules") {
            req = req.tags(build(aws_sdk_scheduler::types::Tag::builder().key(k).value(v).build())?);
        }
        req.send().await.map_err(err("CreateScheduleGroup"))?;
    }
    let have = have.unwrap_or_default();
    let policy = json!({
        "Version": "2012-10-17",
        "Statement": [{ "Effect": "Allow", "Action": "lambda:InvokeFunction", "Resource": function_arn }]
    })
    .to_string();
    let role = ensure_role(c, &n.scheduler_role(), SCHEDULER_TRUST, &policy, tags, "schedules").await?;
    for s in &want {
        let name = n.schedule(&s.name);
        let expr = to_aws_cron(&s.cron)?;
        let target = build(
            Target::builder()
                .arn(function_arn)
                .role_arn(&role)
                .input(tick_input(&s.name))
                .retry_policy(RetryPolicy::builder().maximum_retry_attempts(3).build())
                .build(),
        )?;
        let window = build(FlexibleTimeWindow::builder().mode(FlexibleTimeWindowMode::Off).build())?;
        match have.get(&name) {
            None => {
                // IAM is eventually consistent: a new role may not be assumable for a few seconds
                let mut attempt = 0;
                loop {
                    let res = c
                        .scheduler
                        .create_schedule()
                        .name(&name)
                        .group_name(&group)
                        .schedule_expression(&expr)
                        .schedule_expression_timezone("UTC")
                        .flexible_time_window(window.clone())
                        .target(target.clone())
                        .send()
                        .await;
                    match res {
                        Ok(_) => break,
                        // created by an earlier attempt whose response was lost: fine
                        Err(e) if attempt > 0 && e.as_service_error().is_some_and(|s| s.is_conflict_exception()) => break,
                        Err(e) if attempt < 20 && e.as_service_error().is_some_and(role_not_ready) => {
                            attempt += 1;
                            tokio::time::sleep(Duration::from_secs(3)).await;
                        }
                        Err(e) => return Err(err("CreateSchedule")(e)),
                    }
                }
                log(format!("schedule {name} {expr}"));
            }
            Some(e) if e != &expr => {
                c.scheduler
                    .update_schedule()
                    .name(&name)
                    .group_name(&group)
                    .schedule_expression(&expr)
                    .schedule_expression_timezone("UTC")
                    .flexible_time_window(window)
                    .target(target)
                    .send()
                    .await
                    .map_err(err("UpdateSchedule"))?;
                log(format!("schedule {name} {expr} (updated)"));
            }
            Some(_) => {}
        }
    }
    for name in have.keys().filter(|h| !want.iter().any(|s| &n.schedule(&s.name) == *h)) {
        c.scheduler.delete_schedule().group_name(&group).name(name).send().await.map_err(err("DeleteSchedule"))?;
        log(format!("removed schedule {name}"));
    }
    Ok(())
}

pub(super) async fn plan(c: &Clients, t: &TargetSpec, m: &ManifestSpec, n: &Names, steps: &mut Vec<Step>) -> Result<()> {
    let group = n.schedule_group();
    let have = group_schedules(c, &group).await?.unwrap_or_default();
    let want = desired_schedules(m, t);
    for s in &want {
        let expr = to_aws_cron(&s.cron)?;
        let physical = n.schedule(&s.name);
        let change = match have.get(&physical) {
            None => Change::Create,
            Some(e) if e != &expr => Change::Update(format!("{e} → {expr}")),
            Some(_) => Change::Keep,
        };
        steps.push(step("schedule", &s.name, &format!("{group}/{physical}"), change));
    }
    for name in have.keys().filter(|h| !want.iter().any(|s| &n.schedule(&s.name) == *h)) {
        steps.push(step("schedule", "no longer declared", &format!("{group}/{name}"), Change::Delete));
    }
    Ok(())
}

pub(super) async fn delete(c: &Clients, n: &Names, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    let group = n.schedule_group();
    if let Some(have) = group_schedules(c, &group).await? {
        for name in have.keys() {
            ignore_missing(
                c.scheduler.delete_schedule().group_name(&group).name(name).send().await,
                |e| e.is_resource_not_found_exception(),
                "DeleteSchedule",
            )?;
        }
        ignore_missing(
            c.scheduler.delete_schedule_group().name(&group).send().await,
            |e| e.is_resource_not_found_exception(),
            "DeleteScheduleGroup",
        )?;
        log(format!("schedules {group}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::target::tests::spec;

    #[test]
    fn only_an_unready_role_is_retried() {
        use aws_sdk_scheduler::operation::create_schedule::CreateScheduleError;
        use aws_sdk_scheduler::types::error::ValidationException;
        let e = |m: &str| CreateScheduleError::ValidationException(ValidationException::builder().message(m).build().unwrap());
        assert!(role_not_ready(&e("The execution role you provide must allow AWS EventBridge Scheduler to assume the role.")));
        assert!(!role_not_ready(&e("Invalid Schedule Expression")));
    }

    #[test]
    fn schedules_follow_the_leader() {
        let m = ManifestSpec {
            app: "orders".into(),
            tables: vec![],
            buckets: vec![],
            queues: vec![],
            change_handlers: vec![],
            message_handlers: vec![],
            upload_handlers: vec![],
            schedules: vec![
                ScheduleSpec { name: "once".into(), cron: "0 3 * * *".into(), run: "once_globally".into() },
                ScheduleSpec { name: "everywhere".into(), cron: "0 4 * * *".into(), run: "every_region".into() },
            ],
            vars: vec![],
            secrets: vec![],
            calls: vec![],
            jobs: vec![],
            pieces: vec![],
            models: vec![],
            emails: vec![],
            mailboxes: vec![],
        };
        let mut t = spec("prod");
        assert_eq!(desired_schedules(&m, &t).len(), 2);
        t.leader = false;
        let names: Vec<&str> = desired_schedules(&m, &t).iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, ["everywhere"]);
    }
}

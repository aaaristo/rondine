//! Where the app's log lines go, and reading them back for `rondine logs`: an Application Insights
//! component on its own Log Analytics workspace, or an existing component that other apps may use too.

use super::spec::{hash, Logs, Names, TargetSpec};
use super::target::{check_owner, ensure_owned, identity, tag_map, tags, Clients, Ids};
use crate::util::transport;
use rondine::log::{Query, Stored, MAX_STORED};
use rondine::{Error, Result, Timestamp};
use serde_json::{json, Value};
use std::time::Duration;

const API_WORKSPACE: &str = "2025-07-01";
const API_INSIGHTS: &str = "2020-02-02";
const QUERY_ENDPOINT: &str = "https://api.loganalytics.azure.com";
// the older name: `az login` gets no token for the endpoint's own one
const QUERY_SCOPE: &str = "https://api.loganalytics.io/.default";

fn workspace_body(t: &TargetSpec) -> Value {
    json!({
        "location": t.region,
        "tags": tags(t, "logs"),
        "properties": { "sku": { "name": "PerGB2018" }, "features": { "disableLocalAuth": true } }
    })
}

fn insights_body(t: &TargetSpec, workspace: &str) -> Value {
    json!({
        "location": t.region,
        "kind": "web",
        "tags": tags(t, "logs"),
        // only the app's identity may write, so the connection string is no secret
        "properties": { "Application_Type": "web", "WorkspaceResourceId": workspace, "DisableLocalAuth": true }
    })
}

/// The resource ID of the component the app writes to.
pub(super) fn component(t: &TargetSpec, ids: &Ids, n: &Names) -> Option<String> {
    match &t.logs {
        Logs::Managed => Some(ids.insights(n)),
        Logs::Existing(id) => Some(id.clone()),
        Logs::Off => None,
    }
}

/// The workspace that the lines are in.
pub(super) async fn workspace(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names) -> Result<Option<String>> {
    match &t.logs {
        Logs::Managed => Ok(Some(ids.workspace(n))),
        Logs::Existing(id) => Ok(c.arm.get(id, API_INSIGHTS).await?.and_then(|v| v["properties"]["WorkspaceResourceId"].as_str().map(str::to_owned))),
        Logs::Off => Ok(None),
    }
}

/// The connection string of the component, if there is one already.
pub(super) async fn existing_connection(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names) -> Result<Option<String>> {
    let Some(id) = component(t, ids, n) else { return Ok(None) };
    Ok(c.arm.get(&id, API_INSIGHTS).await?.as_ref().and_then(connection))
}

/// The value for the function app's `APPLICATIONINSIGHTS_CONNECTION_STRING`.
fn connection(component: &Value) -> Option<String> {
    component["properties"]["ConnectionString"].as_str().map(str::to_owned)
}

/// Creates both resources, or brings them up to date, unless the target uses an existing component
/// or none. Returns the connection string.
pub(super) async fn ensure(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names) -> Result<Option<String>> {
    if t.logs != Logs::Managed {
        return existing_connection(c, t, ids, n).await;
    }
    let (workspace, component) = (ids.workspace(n), ids.insights(n));
    ensure_owned(c, t, "log workspace", &workspace, API_WORKSPACE, &n.logs()).await?;
    c.arm.put(&workspace, API_WORKSPACE, &workspace_body(t)).await?;
    ensure_owned(c, t, "application insights", &component, API_INSIGHTS, &n.logs()).await?;
    let made = c.arm.put(&component, API_INSIGHTS, &insights_body(t, &workspace)).await?;
    connection(&made).map(Some).ok_or_else(|| Error::unavailable("Application Insights has no connection string"))
}

/// The table the app's lines are in.
fn table(ids: &Ids, n: &Names) -> String {
    format!("{}/tables/AppTraces", ids.workspace(n))
}

/// Whether `table` keeps lines for exactly `days`, also in long-term storage.
fn kept(table: &Value, days: u32) -> bool {
    let p = &table["properties"];
    p["retentionInDays"] == days && p["totalRetentionInDays"] == days
}

/// Whether lines are kept for `days` already.
pub(super) async fn keeps(c: &Clients, ids: &Ids, n: &Names, days: u32) -> Result<bool> {
    Ok(c.arm.get(&table(ids, n), API_WORKSPACE).await?.is_some_and(|t| kept(&t, days)))
}

pub(super) async fn keep(c: &Clients, ids: &Ids, n: &Names, days: u32) -> Result<()> {
    c.arm.patch(&table(ids, n), API_WORKSPACE, &json!({ "properties": { "retentionInDays": days, "totalRetentionInDays": days } })).await
}

/// Deletes the workspace for good: otherwise Azure keeps it, and its name, for 14 more days.
pub(super) async fn delete(c: &Clients, ids: &Ids, n: &Names) -> Result<()> {
    c.arm.delete(&format!("{}?force=true", ids.workspace(n)), API_WORKSPACE).await
}

/// What Azure adds by itself, without tags, next to an Application Insights component.
pub(super) fn added_by_azure(resource: &Value) -> bool {
    let is = |k: &str, v: &str| resource[k].as_str().unwrap_or_default().to_lowercase().starts_with(v);
    (is("type", "microsoft.alertsmanagement/smartdetectoralertrules") && is("name", "failure anomalies"))
        || (is("type", "microsoft.insights/actiongroups") && is("name", "application insights smart detection"))
}

/// How every line of [`rondine::log::Line`] starts.
const LINE_START: &str = "{\"time\":";

/// The app's own lines, the rest of what it prints (a crash), and errors of the Functions host;
/// not the host's many other messages. `only`: the function app, where others write too.
/// `jobs`: how the names of its Container Apps jobs start, whose lines are in a table of their own.
fn query(q: &Query, only: Option<&str>, jobs: &str) -> String {
    // hexadecimal digits only, see `Query::trace`; anything else must not become part of the query
    let trace = q.trace.as_ref().map(|id| format!("Message has \"{}\"", id.chars().filter(char::is_ascii_alphanumeric).collect::<String>()));
    let which = match &trace {
        Some(t) => t.clone(),
        None => format!(
            "SeverityLevel >= 3 or Message contains {} or tostring(Properties.Category) == \"Host.Function.Console\"",
            json!(LINE_START)
        ),
    };
    let app = only.map(|a| format!(" | where AppRoleName =~ {}", json!(a))).unwrap_or_default();
    format!(
        "union isfuzzy=true (AppTraces | where TimeGenerated >= datetime({since}){app} | where {which} | project TimeGenerated, Message), \
         (ContainerAppConsoleLogs | where TimeGenerated >= datetime({since}) | where JobName startswith {} | project TimeGenerated, Message = Log | where {}) \
         | top {MAX_STORED} by TimeGenerated desc",
        json!(jobs),
        trace.as_deref().unwrap_or("true"),
        since = q.since,
    )
}

/// The line in a message: as it was printed, or with something of the Functions host around it.
fn unwrap(message: &str) -> Value {
    let line = message.find(LINE_START).and_then(|at| {
        let found = serde_json::Deserializer::from_str(&message[at..]).into_iter::<Value>().next()?.ok()?;
        (found["level"].is_string() && found["message"].is_string()).then_some(found)
    });
    line.unwrap_or_else(|| message.into())
}

fn stored(answer: &Value) -> Result<Vec<Stored>> {
    let table = &answer["tables"][0];
    let column = |name: &str| {
        let all = table["columns"].as_array();
        all.and_then(|c| c.iter().position(|c| c["name"] == name)).ok_or_else(|| Error::unavailable(format!("read logs: the answer has no column `{name}`")))
    };
    let (time, message) = (column("TimeGenerated")?, column("Message")?);
    let mut out: Vec<Stored> = table["rows"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|r| {
            let (at, text) = (r[time].as_str().unwrap_or_default(), r[message].as_str().unwrap_or_default());
            // the entries have no ID of their own
            let id = format!("{at}/{}", hash(text, 16));
            Stored::new(Timestamp::parse_rfc3339(at).unwrap_or(Timestamp::UNIX_EPOCH), &id, unwrap(text))
        })
        .collect();
    out.reverse();
    Ok(out)
}

/// The lines since `q.since`, at most the newest [`MAX_STORED`].
pub async fn logs(c: &Clients, t: &TargetSpec, q: &Query) -> Result<Vec<Stored>> {
    let account = identity(c, t).await?;
    let n = Names::new(t);
    let ids = Ids::new(&account, &n);
    stored(&ask(c, t, &ids, &n, |only| query(q, only, &n.job_prefix())).await?)
}

/// The answer to a query of the workspace. `kql` gets the function app if others write there too.
pub(super) async fn ask(c: &Clients, t: &TargetSpec, ids: &Ids, n: &Names, kql: impl FnOnce(Option<&str>) -> String) -> Result<Value> {
    let none = || Error::invalid(format!("target `{}` keeps no logs yet; run `rondine up {}` first", t.target, t.env));
    let component = component(t, ids, n).ok_or_else(|| Error::invalid(format!("logs of target `{}` are turned off", t.target)))?;
    let insights = c.arm.get(&component, API_INSIGHTS).await?.ok_or_else(none)?;
    let shared = t.logs != Logs::Managed;
    if !shared {
        check_owner("application insights", &n.logs(), &tag_map(&insights), t)?;
    }
    let workspace = insights["properties"]["WorkspaceResourceId"].as_str().ok_or_else(|| {
        Error::invalid(format!("`{component}` is a classic Application Insights resource; move it to a Log Analytics workspace to read its logs"))
    })?;
    let workspace = c
        .arm
        .get(workspace, API_WORKSPACE)
        .await?
        .ok_or_else(|| Error::unavailable("the Log Analytics workspace of Application Insights does not exist, or you may not read it"))?;
    let id = workspace["properties"]["customerId"].as_str().ok_or_else(|| Error::unavailable("the log workspace has no ID"))?;
    let token = c.credential.token(QUERY_SCOPE).await?.token;
    let res = c
        .http
        .post(format!("{QUERY_ENDPOINT}/v1/workspaces/{id}/query"))
        .bearer_auth(token)
        .header("content-type", "application/json")
        .timeout(Duration::from_secs(60))
        .body(json!({ "query": kql(shared.then(|| n.function_app()).as_deref()) }).to_string())
        .send()
        .await
        .map_err(transport("Log Analytics"))?;
    let status = res.status();
    let text = res.text().await.map_err(transport("Log Analytics"))?;
    let answer: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
    // part of the lines comes with 200 and an error
    if !status.is_success() || answer["error"].is_object() {
        let e = &answer["error"];
        let hint = if status.as_u16() == 403 { " (reading needs the role Log Analytics Reader or Reader; a new role takes a few minutes)" } else { "" };
        return Err(Error::unavailable(format!(
            "read logs: HTTP {}: {}: {}{hint}",
            status.as_u16(),
            e["code"].as_str().unwrap_or("error"),
            e["message"].as_str().unwrap_or_default()
        )));
    }
    Ok(answer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::log::Level;

    #[test]
    fn retention_covers_long_term_storage() {
        let table = |now: i64, total: i64| json!({ "properties": { "retentionInDays": now, "totalRetentionInDays": total } });
        assert!(kept(&table(30, 30), 30));
        assert!(!kept(&table(90, 90), 30) && !kept(&table(30, 90), 30));
    }

    #[test]
    fn queries() {
        let mut q = Query { since: Timestamp::from_millis(0), trace: None };
        let all = query(&q, None, "orders-");
        assert!(all.contains("datetime(1970-01-01T00:00:00.000Z)") && all.contains(r#"Message contains "{\"time\":""#), "{all}");
        q.trace = Some("4bf9\" or true".into());
        assert!(query(&q, None, "orders-").matches("where Message has \"4bf9ortrue\"").count() == 2, "{}", query(&q, None, "orders-"));
        assert!(!all.contains("AppRoleName") && query(&q, Some("orders-1"), "orders-").contains(" | where AppRoleName =~ \"orders-1\" | where Message"));
    }

    #[test]
    fn lines_with_and_without_a_wrapper() {
        let line = r#"{"time":0,"level":"info","message":"paid {x}","trace":"t","order":42}"#;
        for message in [line.to_owned(), format!("[Console] {line}"), format!("{line}\n"), format!("LanguageWorkerConsoleLog{line} (end)")] {
            let s = Stored::new(Timestamp::from_millis(0), "", unwrap(&message));
            assert_eq!((s.level, s.message.as_str(), &s.fields["order"]), (Some(Level::Info), "paid {x}", &json!(42)), "{message}");
        }
        // cut off, or no line of ours
        for other in [&line[..40], "thread 'main' panicked", r#"{"time":1}"#] {
            assert_eq!(unwrap(other), json!(other));
        }
    }

    #[test]
    fn answers() {
        let row = |at: &str, m: &str| json!([m, at]);
        let columns = json!([{ "name": "Message", "type": "string" }, { "name": "TimeGenerated", "type": "datetime" }]);
        let rows = [row("2026-12-29T10:00:01.1234567Z", "b"), row("2026-12-29T10:00:01.1234567Z", "a"), row("2026-12-29T10:00:00Z", "a")];
        let got = stored(&json!({ "tables": [{ "name": "PrimaryResult", "columns": columns, "rows": rows }] })).unwrap();
        assert_eq!(got.iter().map(|s| s.message.as_str()).collect::<Vec<_>>(), ["a", "a", "b"], "oldest first");
        assert_eq!(got[2].time.as_millis() % 1000, 123);
        assert!(got[0].id != got[1].id && got[1].id != got[2].id);
        assert!(stored(&json!({})).is_err());
    }

    #[test]
    fn resources() {
        let t = super::super::spec::tests::target();
        let n = Names::new(&t);
        let ids = Ids::new("sub-1", &n);
        let body = insights_body(&t, &ids.workspace(&n));
        assert_eq!(body["properties"]["DisableLocalAuth"], true);
        assert!(body["properties"]["WorkspaceResourceId"].as_str().unwrap().ends_with("/workspaces/orders-prod-azure-eu-logs"));
        let r = |kind: &str, name: &str| json!({ "type": kind, "name": name });
        assert!(added_by_azure(&r("microsoft.alertsmanagement/smartDetectorAlertRules", "Failure Anomalies - orders-prod-azure-eu-logs")));
        assert!(added_by_azure(&r("Microsoft.Insights/actionGroups", "Application Insights Smart Detection")));
        assert!(!added_by_azure(&r("Microsoft.Insights/actionGroups", "on-call")) && !added_by_azure(&r("Microsoft.Storage/storageAccounts", "failure anomalies")));
    }
}

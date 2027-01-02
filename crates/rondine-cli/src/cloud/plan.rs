//! What `preview` and `up` print before anything changes, and the question whether to go on.

use rondine::front::{Record, RecordState};
use serde_json::Value;
use std::io::{BufRead, Write};

// ------------------------------------------------------------------ plan views

pub(super) struct StepView {
    pub(super) kind: String,
    pub(super) logical: String,
    pub(super) physical: String,
    pub(super) marker: &'static str,
    pub(super) text: String,
}

pub(super) struct PlanView {
    pub(super) account: String,
    pub(super) steps: Vec<StepView>,
    pub(super) changes: bool,
    /// The DNS records of the target's domain.
    pub(super) records: Vec<rondine::front::Record>,
}

pub(super) struct StatusView {
    pub(super) account: String,
    pub(super) deployed: bool,
    pub(super) code: Option<String>,
    pub(super) last_modified: Option<String>,
    pub(super) url: Option<String>,
}

/// The provisioners share the same plan and status shapes; this turns each into the CLI's view.
macro_rules! views {
    ($view:ident, $($provision:ident)::+) => {
        pub(super) mod $view {
            use super::{PlanView, StatusView, StepView};
            use $($provision)::+::{Change, Plan, Status, Step};
            pub fn plan(p: &Plan) -> PlanView {
                PlanView { account: p.account.clone(), changes: p.has_changes(), steps: steps(&p.steps), records: Vec::new() }
            }
            pub fn steps(steps: &[Step]) -> Vec<StepView> {
                steps
                    .iter()
                    .map(|s| StepView {
                        kind: s.kind.to_string(),
                        logical: s.logical.clone(),
                        physical: s.physical.clone(),
                        marker: match s.change {
                            Change::Create => "+",
                            Change::Update(_) => "~",
                            Change::Delete => "-",
                            Change::Keep => " ",
                            Change::Orphan => "?",
                            Change::Attention(_) => "!",
                        },
                        text: s.change.to_string(),
                    })
                    .collect()
            }
            pub fn status(s: Status) -> StatusView {
                StatusView { account: s.account, deployed: s.deployed, code: s.code, last_modified: s.last_modified, url: s.url }
            }
        }
    };
}
views!(aws_view, rondine_aws::provision);
views!(azure_view, rondine_azure::provision);
views!(gcp_view, rondine_gcp::provision);
views!(cf_view, rondine_cloudflare::provision);
views!(k8s_view, rondine_k8s::provision::app);

pub(super) fn print_plan(target: &str, plan: &PlanView) {
    println!("\n{target} (account {}):", plan.account);
    for s in &plan.steps {
        println!("  {} {:<9} {:<28} {:<48} {}", s.marker, s.kind, s.logical, s.physical, s.text);
    }
    for line in record_lines(&plan.records) {
        println!("{line}");
    }
}

/// The DNS records as a table, with who has to do what.
pub(super) fn record_lines(records: &[Record]) -> Vec<String> {
    // the others are for names below the domain
    let Some(domain) = records.iter().min_by_key(|r| r.name.len()) else { return Vec::new() };
    record_table(&format!("  dns records for {}:", domain.name), records)
}

pub(super) fn record_table(title: &str, records: &[Record]) -> Vec<String> {
    let value = |r: &Record| r.value.clone().unwrap_or_else(|| "known after `rondine up`".to_owned());
    let width = |f: &dyn Fn(&Record) -> usize| records.iter().map(f).max().unwrap_or(0);
    let (kind, name, values) = (width(&|r| r.kind.len()), width(&|r| r.name.len()), width(&|r| value(r).len()));
    let mut out = vec![title.to_owned()];
    for r in records {
        let state = match &r.state {
            RecordState::AddIt => "add it".to_owned(),
            RecordState::Added => "`rondine up` adds it".to_owned(),
            RecordState::Present => "there".to_owned(),
            RecordState::Conflict(other) => format!("the name has {other}; change it yourself"),
            RecordState::Recommended => "recommended: add it".to_owned(),
        };
        out.push(format!("    {:<kind$}  {:<name$}  {:<values$}  {:<30}  {state}", r.kind, r.name, value(r), r.why));
    }
    out
}

/// Adds the extensions' steps to the preview. Returns whether any of them is a change.
pub(super) fn add_extension_steps(plan: &mut PlanView, steps: &[Value]) -> bool {
    let mut changes = false;
    for s in steps {
        let text = |k: &str| s[k].as_str().unwrap_or_default().to_owned();
        let why = text("why");
        let (marker, line) = match s["change"].as_str().unwrap_or_default() {
            "create" => ("+", "create".to_owned()),
            "update" => ("~", format!("update ({why})")),
            "delete" => ("-", "delete".to_owned()),
            "keep" => (" ", "no change".to_owned()),
            _ => ("!", format!("attention: {why}")),
        };
        changes |= matches!(marker, "+" | "~" | "-");
        plan.steps.push(StepView { kind: text("kind"), logical: text("extension"), physical: text("name"), marker, text: line });
    }
    changes
}

/// Shows in the plan that `up` creates the keys that a target doesn't have yet, and returns them.
pub(super) fn missing_keys(plan: &mut PlanView, keys: &[String]) -> Vec<String> {
    missing_secrets(plan, keys, "encrypted fields can't be read without it")
}

/// The same for any secrets that `up` creates.
pub(super) fn missing_secrets(plan: &mut PlanView, keys: &[String], why: &str) -> Vec<String> {
    let mut missing = Vec::new();
    // Google Cloud has a place for the value that `up` creates first, so there it is "create"
    let no_value = |x: &StepView| x.marker == "+" || (x.marker == "!" && x.text.contains("no value yet"));
    for step in plan.steps.iter_mut().filter(|x| x.kind == "secret" && no_value(x) && keys.contains(&x.logical)) {
        step.marker = "+";
        step.text = format!("create ({why})");
        missing.push(step.logical.clone());
    }
    missing
}

pub(crate) fn confirm(question: &str, expected: &str) -> bool {
    print!("{question} ");
    let _ = std::io::stdout().flush();
    let mut line = String::new();
    let _ = std::io::stdin().lock().read_line(&mut line);
    line.trim() == expected
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::front::{PROVES, SENDS};

    #[test]
    fn dns_records_say_who_does_what() {
        let records = [
            Record::new("TXT", "asuid.app.example.com", Some("ABC".into()), PROVES, RecordState::AddIt),
            Record::new("CNAME", "app.example.com", None, SENDS, RecordState::Conflict("A 192.0.2.1".into())),
        ];
        assert_eq!(
            record_lines(&records),
            [
                "  dns records for app.example.com:",
                "    TXT    asuid.app.example.com  ABC                       proves that the domain is yours  add it",
                "    CNAME  app.example.com        known after `rondine up`  sends visitors to the app       the name has A 192.0.2.1; change it yourself",
            ]
        );
        assert!(record_lines(&[]).is_empty());
    }
}

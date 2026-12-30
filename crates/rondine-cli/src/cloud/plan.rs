//! What `preview` and `up` print before anything changes, and the question whether to go on.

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
    ($view:ident, $adapter:ident) => {
        pub(super) mod $view {
            use super::{PlanView, StatusView, StepView};
            use ::$adapter::provision::{Change, Plan, Status};
            pub fn plan(p: &Plan) -> PlanView {
                PlanView {
                    account: p.account.clone(),
                    changes: p.has_changes(),
                    steps: p
                        .steps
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
                        .collect(),
                }
            }
            pub fn status(s: Status) -> StatusView {
                StatusView { account: s.account, deployed: s.deployed, code: s.code, last_modified: s.last_modified, url: s.url }
            }
        }
    };
}
views!(aws_view, rondine_aws);
views!(azure_view, rondine_azure);
views!(gcp_view, rondine_gcp);
views!(cf_view, rondine_cloudflare);

pub(super) fn print_plan(target: &str, plan: &PlanView) {
    println!("\n{target} (account {}):", plan.account);
    for s in &plan.steps {
        println!("  {} {:<9} {:<28} {:<48} {}", s.marker, s.kind, s.logical, s.physical, s.text);
    }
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
    let mut missing = Vec::new();
    // Google Cloud has a place for the value that `up` creates first, so there it is "create"
    let no_value = |x: &StepView| x.marker == "+" || (x.marker == "!" && x.text.contains("no value yet"));
    for step in plan.steps.iter_mut().filter(|x| x.kind == "secret" && no_value(x) && keys.contains(&x.logical)) {
        step.marker = "+";
        step.text = "create (encrypted fields can't be read without it)".to_owned();
        missing.push(step.logical.clone());
    }
    missing
}

pub(super) fn confirm(question: &str, expected: &str) -> bool {
    print!("{question} ");
    let _ = std::io::stdout().flush();
    let mut line = String::new();
    let _ = std::io::stdin().lock().read_line(&mut line);
    line.trim() == expected
}

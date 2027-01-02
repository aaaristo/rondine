//! The apps of a project, as the deploy crate describes them: which there are, who calls whom, and in which order they
//! are deployed. A project with one app looks the same as an app without a project.

use crate::describe::describe;
use crate::project::{match_packages, same_name, Project};
use serde_json::{json, Value};

/// The calls of an environment that go to another app of the project, without an address said by hand.
pub const PROJECT_CALLS: &str = "project_calls";

/// One app of the project.
pub struct Member {
    pub name: String,
    /// Its description, as for an app alone.
    pub d: Value,
    pub p: Project,
}

pub struct Solution {
    pub members: Vec<Member>,
    /// Whether the project has several apps, whatever `--app` says.
    pub several: bool,
    /// Which apps the command is about.
    pub chosen: Vec<usize>,
    /// Problems of the topology.
    pub errors: Vec<String>,
}

/// Asks the deploy crate. `app`: only this one.
pub fn read(p: &Project, app: Option<&str>) -> Result<Solution, String> {
    from_answer(p, describe(p)?, app)
}

fn from_answer(p: &Project, d: Value, app: Option<&str>) -> Result<Solution, String> {
    let name_of = |d: &Value| d["manifest"]["app"].as_str().unwrap_or_default().to_owned();
    let errors: Vec<String> = d["errors"].as_array().into_iter().flatten().filter_map(|e| e.as_str().map(str::to_owned)).collect();
    let mut members = Vec::new();
    if let Some(apps) = d["apps"].as_array() {
        if let Some(a) = apps.iter().find(|a| a["source"] != "crate") {
            return Err(format!("app `{}` comes from {}, which this CLI doesn't know; update rondine-cli", name_of(&a["app"]), a["source"]));
        }
        let named: Vec<(String, Option<String>)> = apps.iter().map(|a| (name_of(&a["app"]), a["package"].as_str().map(str::to_owned))).collect();
        if named.is_empty() {
            return Err(errors.join("\n"));
        }
        let packages = match_packages(&named, &p.packages, &p.deploy.name)?;
        for ((a, (name, _)), package) in apps.iter().zip(named).zip(packages) {
            let mut d = a["app"].clone();
            // nothing is deployed while anything is wrong, also not a single app
            d["errors"] = json!(errors);
            let p = if apps.len() > 1 { p.of_app(&name, package) } else { Project { app: package, ..p.clone() } };
            members.push(Member { name, d, p });
        }
    } else {
        // the deploy crate may depend on more crates that use rondine, for example an app that was taken out
        let name = name_of(&d);
        let package = p.packages.iter().find(|k| same_name(&k.name, &name)).unwrap_or(&p.app).clone();
        members.push(Member { name, d, p: Project { app: package, ..p.clone() } });
    }
    let several = members.len() > 1;
    if several {
        connect(&mut members);
    }
    let chosen = match app {
        None => (0..members.len()).collect(),
        Some(name) => match members.iter().position(|m| m.name == name) {
            Some(i) => vec![i],
            None => return Err(format!("no app named `{name}`; there is {}", list(members.iter().map(|m| m.name.as_str())))),
        },
    };
    Ok(Solution { members, several, chosen, errors })
}

/// `` `shop` and `billing` ``.
pub fn list<'a>(names: impl IntoIterator<Item = &'a str>) -> String {
    let names: Vec<String> = names.into_iter().map(|n| format!("`{n}`")).collect();
    match names.split_last() {
        Some((last, rest)) if !rest.is_empty() => format!("{} and {last}", rest.join(", ")),
        _ => names.concat(),
    }
}

/// Notes in every environment which calls stay in the project, and gives all apps the same AWS sign-in.
fn connect(members: &mut [Member]) {
    let names: Vec<String> = members.iter().map(|m| m.name.clone()).collect();
    for m in members {
        let calls = calls_of(&m.d["manifest"]);
        for env in m.d["environments"].as_array_mut().into_iter().flatten() {
            let inside: Vec<&String> = calls.iter().filter(|c| names.contains(c) && env["callees"][c.as_str()].is_null()).collect();
            env[PROJECT_CALLS] = json!(inside);
            for t in env["targets"].as_array_mut().into_iter().flatten() {
                // else every app would need a sign-in of its own
                if t["sso"].is_object() && t["profile"].is_null() {
                    t["profile"] = json!(format!("rondine-{}-{}", t["account"].as_str().unwrap_or_default(), t["name"].as_str().unwrap_or_default()));
                }
            }
        }
    }
}

/// The apps that a manifest says it calls.
pub fn calls_of(manifest: &Value) -> Vec<String> {
    manifest["calls"].as_array().into_iter().flatten().filter_map(|c| c.as_str().map(str::to_owned)).collect()
}

impl Solution {
    pub fn chosen(&self) -> impl Iterator<Item = &Member> {
        self.chosen.iter().map(|i| &self.members[*i])
    }

    /// For each app, which apps of the project it calls in an environment.
    pub fn calls(&self, env: &str) -> Vec<Vec<usize>> {
        let index = |name: &Value| self.members.iter().position(|m| name == m.name.as_str());
        self.members
            .iter()
            .map(|m| {
                let e = m.d["environments"].as_array().into_iter().flatten().find(|e| e["name"] == env);
                e.and_then(|e| e[PROJECT_CALLS].as_array()).into_iter().flatten().filter_map(index).collect()
            })
            .collect()
    }

    /// Calls to apps that are neither in the project nor located with `.callee(..)`, per app.
    pub fn unknown_calls(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for m in self.members.iter().filter(|_| self.several) {
            for call in calls_of(&m.d["manifest"]) {
                let located = m.d["environments"].as_array().into_iter().flatten().any(|e| !e["callees"][&call].is_null());
                if !located && !self.members.iter().any(|m| m.name == call) {
                    out.push((m.name.clone(), call));
                }
            }
        }
        out
    }
}

/// The order of deployment: called apps first, otherwise as listed. Apps that call each other are one group.
pub fn order(calls: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let n = calls.len();
    let mut reaches = vec![vec![false; n]; n];
    for (from, reached) in reaches.iter_mut().enumerate() {
        let mut next = calls[from].clone();
        while let Some(to) = next.pop() {
            if !std::mem::replace(&mut reached[to], true) {
                next.extend(&calls[to]);
            }
        }
    }
    let mut groups: Vec<Vec<usize>> = Vec::new();
    for i in 0..n {
        match groups.iter_mut().find(|g| reaches[g[0]][i] && reaches[i][g[0]]) {
            Some(g) => g.push(i),
            None => groups.push(vec![i]),
        }
    }
    let mut out: Vec<Vec<usize>> = Vec::new();
    while !groups.is_empty() {
        let ready = |g: &Vec<usize>| g.iter().flat_map(|i| &calls[*i]).all(|c| g.contains(c) || out.iter().any(|d| d.contains(c)));
        // groups have no circles between them, so one is always ready
        let at = groups.iter().position(ready).unwrap_or(0);
        out.push(groups.remove(at));
    }
    out
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::project::{Package, Source};

    pub fn project(packages: &[&str]) -> Project {
        let packages: Vec<Package> = packages.iter().map(|n| Package { name: n.to_string(), dir: format!("/w/{n}").into(), ..Default::default() }).collect();
        Project::for_tests("/w".into(), packages, Source::Registry("1".into()))
    }

    fn app(name: &str, calls: &[&str], callees: Value) -> Value {
        json!({ "source": "crate", "package": null, "app": {
            "manifest": { "app": name, "calls": calls }, "errors": [],
            "environments": [{ "name": "test", "callees": callees, "targets": [{ "name": "aws", "account": "1", "sso": {}, "profile": null }] }],
        } })
    }

    #[test]
    fn called_apps_come_first_and_the_list_decides_the_rest() {
        let order = |calls: &[&[usize]]| order(&calls.iter().map(|c| c.to_vec()).collect::<Vec<_>>());
        assert_eq!(order(&[&[], &[], &[]]), [[0], [1], [2]], "as listed");
        assert_eq!(order(&[&[1], &[2], &[]]), [[2], [1], [0]]);
        assert_eq!(order(&[&[2], &[], &[]]), [vec![1], vec![2], vec![0]]);
        // 0 and 2 call each other; both are needed by 3, and both need 1
        assert_eq!(order(&[&[2], &[], &[0, 1], &[0]]), [vec![1], vec![0, 2], vec![3]]);
        assert_eq!(order(&[&[0, 1], &[]]), [[1], [0]], "an app that calls itself");
    }

    #[test]
    fn calls_inside_the_project_are_connected() {
        let d = json!({ "protocol": 10, "errors": [], "apps": [
            app("shop", &["billing", "mail", "payroll"], json!({ "mail": { "env": "prod" } })), app("billing", &[], json!({})), app("mail", &["shop"], json!({})),
        ] });
        let p = project(&["shop", "billing", "mail"]);
        let s = from_answer(&p, d.clone(), None).unwrap();
        // the app that the code locates elsewhere doesn't count
        assert_eq!(s.calls("test"), [vec![1], vec![], vec![0]]);
        assert_eq!(s.unknown_calls(), [("shop".to_owned(), "payroll".to_owned())]);
        assert!(s.several && s.chosen == [0, 1, 2]);
        assert_eq!(s.members[1].d["environments"][0]["targets"][0]["profile"], "rondine-1-aws");
        assert_eq!(s.members[1].p.app.name, "billing");

        let one = from_answer(&p, d.clone(), Some("mail")).unwrap();
        assert!(one.several && one.chosen == [2] && one.members.len() == 3);
        assert!(from_answer(&p, d, Some("mial")).err().unwrap().ends_with("there is `shop`, `billing` and `mail`"));
    }

    #[test]
    fn one_app_stays_as_it_is() {
        let alone = app("shop", &["billing"], json!({}))["app"].clone();
        let s = from_answer(&project(&["whatever"]), alone.clone(), Some("shop")).unwrap();
        assert!(!s.several && s.members[0].p.member.is_none() && s.members[0].p.app.name == "whatever");
        assert_eq!(s.members[0].d, alone, "nothing is added");
        assert!(s.unknown_calls().is_empty());
        let s = from_answer(&project(&["billing", "shop"]), alone, None).unwrap();
        assert_eq!(s.members[0].p.app.name, "shop", "its own crate, not the first one");
        // with a package said by hand
        let mut named = app("shop", &[], json!({}));
        named["package"] = json!("b");
        let s = from_answer(&project(&["a", "b"]), json!({ "errors": [], "apps": [named] }), None).unwrap();
        assert!(!s.several && s.members[0].p.member.is_none() && s.members[0].p.app.name == "b");
    }

    #[test]
    fn an_app_from_elsewhere_needs_a_newer_cli() {
        let mut service = app("billing", &[], json!({}));
        service["source"] = json!("registry");
        assert!(from_answer(&project(&["shop"]), json!({ "errors": [], "apps": [service] }), None).err().unwrap().contains("update rondine-cli"));
    }
}

//! Fields that somebody sets beside Rondine's own options, with `.patch(..)`.

use super::api::State;
use super::{Change, Result};
use serde_json::{Map, Value};

/// Puts `patch` over `to`: objects are merged, `null` takes a field away, and everything else is replaced. In a list whose entries have
/// a `name`, the entry with the same one is changed. A single container needs no name.
pub(super) fn merge(to: &mut Value, patch: &Value) {
    match (to, patch) {
        (to @ Value::Object(_), Value::Object(p)) => {
            let to = to.as_object_mut().expect("an object");
            for (k, v) in p {
                if v.is_null() {
                    to.remove(k);
                } else {
                    merge(to.entry(k.clone()).or_insert(Value::Null), v);
                }
            }
        }
        (Value::Array(to), Value::Array(p)) if named(to) && p.iter().all(Value::is_object) => {
            let only = to.len() == 1 && p.len() == 1;
            for v in p {
                match to.iter_mut().find(|x| x["name"] == v["name"] || (only && v["name"].is_null())) {
                    Some(x) => merge(x, v),
                    None => to.push(v.clone()),
                }
            }
        }
        (to, Value::Object(p)) => {
            // `null` in something new means nothing
            *to = Value::Object(Map::new());
            merge(to, &Value::Object(p.clone()));
        }
        (to, v) => *to = v.clone(),
    }
}

/// Also Knative's containers, which have no name until the cluster gives them one.
fn named(list: &[Value]) -> bool {
    !list.is_empty() && list.iter().all(|x| x["name"].is_string() || x["image"].is_string())
}

/// The fields that a patch sets: `spec.template.spec.timeoutSeconds`.
pub(super) fn paths(patch: &Value) -> Vec<String> {
    fn walk(at: &str, v: &Value, out: &mut Vec<String>) {
        match v {
            Value::Object(m) if !m.is_empty() => m.iter().for_each(|(k, v)| walk(&if at.is_empty() { k.clone() } else { format!("{at}.{k}") }, v, out)),
            _ => out.push(at.to_owned()),
        }
    }
    let mut out = Vec::new();
    walk("", patch, &mut out);
    out
}

/// The value at a path such as `spec/template/spec`, where keys may have dots, and `~` stands for their `/`.
fn at<'a>(v: &'a Value, path: &str) -> &'a Value {
    path.split('/').fold(v, |v, k| match v {
        Value::Array(a) => k.parse::<usize>().ok().and_then(|i| a.get(i)).unwrap_or(&Value::Null),
        v => &v[k.replace('~', "/")],
    })
}

/// What marks an object as Rondine's.
fn marks(v: &Value, path: &str) -> Vec<(String, String)> {
    at(v, path).as_object().into_iter().flatten().filter(|(k, _)| k.starts_with("rondine/")).map(|(k, v)| (k.clone(), v.to_string())).collect()
}

/// Patches `o`. What Rondine relies on can't be changed: its name, its marks, and the `own` fields.
pub(super) fn apply(what: &str, o: &mut Value, patch: &Value, own: &[&str]) -> Result<()> {
    if !patch.is_object() {
        return Err(format!("the patch of {what} isn't an object"));
    }
    let before = o.clone();
    merge(o, patch);
    for path in ["apiVersion", "kind", "metadata/name", "metadata/namespace"].iter().chain(own) {
        if at(&before, path) != at(o, path) {
            return Err(format!("the patch of {what} can't change `{}`, because Rondine relies on it", path.replace('/', ".").replace('~', "/")));
        }
    }
    for path in ["metadata/labels", "metadata/annotations", "spec/template/metadata/labels", "spec/template/metadata/annotations"] {
        if marks(&before, path) != marks(o, path) {
            return Err(format!("the patch of {what} can't change `{}` that begin with `rondine/`, because Rondine relies on them", path.replace('/', ".")));
        }
    }
    Ok(())
}

/// The preview line of a patch.
pub(super) fn change(state: &State, patch: &Value) -> Change {
    let set = paths(patch);
    match state {
        State::New => Change::Create,
        // `spec.list[0].x: 1 → 2`
        State::Differs(fields, _) if fields.iter().filter_map(|f| f.split([':', '[']).next()).any(|f| set.iter().any(|p| f.starts_with(p.as_str()) || p.starts_with(f))) => Change::Update("new or changed".into()),
        _ => Change::Keep,
    }
}

/// Knative refuses many fields of a pod until a feature is on. Says which one.
pub(super) fn hint(why: String) -> String {
    let Some((_, fields)) = why.split_once("must not set the field(s): ") else { return why };
    let last = fields.split([',', '\n', ' ']).next().unwrap_or_default().rsplit('.').next().unwrap_or_default();
    if last.is_empty() {
        return why;
    }
    format!(
        "{why}\nKnative may have a feature for it, `kubernetes.podspec-{}`. If so, the cluster can turn it on: `.patch(\"ConfigMap\", \"config-features\", json!({{ \"data\": {{ \"kubernetes.podspec-{}\": \"enabled\" }} }}))`",
        last.to_lowercase(),
        last.to_lowercase()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn patches_are_merged() {
        let mut o = json!({ "spec": { "a": 1, "b": 2, "containers": [{ "image": "x", "env": [{ "name": "A", "value": "1" }] }], "list": [1, 2] } });
        merge(&mut o, &json!({ "spec": { "a": null, "c": { "d": 3, "e": null }, "containers": [{ "workingDir": "/", "env": [{ "name": "A", "value": "2" }, { "name": "B", "value": "3" }] }], "list": [3] } }));
        assert_eq!(o, json!({ "spec": { "b": 2, "c": { "d": 3 }, "containers": [{ "image": "x", "workingDir": "/", "env": [{ "name": "A", "value": "2" }, { "name": "B", "value": "3" }] }], "list": [3] } }));
        assert_eq!(paths(&json!({ "metadata": { "annotations": { "example.com/team": "shop" } }, "spec": { "x": [1] } })), ["metadata.annotations.example.com/team", "spec.x"]);
    }

    #[test]
    fn what_rondine_owns_stays() {
        let o = json!({ "kind": "Service", "metadata": { "name": "web", "labels": { "rondine/app": "shop", "a": "1" } }, "spec": { "template": { "spec": { "containers": [{ "image": "x" }] } } } });
        let own = ["spec/template/spec/containers/0/image"];
        let try_it = |p: Value| apply("web", &mut o.clone(), &p, &own);
        assert!(try_it(json!({ "metadata": { "labels": { "a": "2", "b": "3" } } })).is_ok());
        for p in [
            json!({ "metadata": { "name": "other" } }),
            json!({ "metadata": { "labels": null } }),
            json!({ "metadata": { "labels": { "rondine/app": "other" } } }),
            json!({ "metadata": { "labels": { "rondine/new": "x" } } }),
            json!({ "spec": { "template": { "spec": { "containers": [{ "image": "y" }] } } } }),
            json!({ "spec": null }),
            json!("x"),
        ] {
            assert!(try_it(p.clone()).is_err(), "{p}");
        }
    }

    #[test]
    fn names_the_feature_that_is_off() {
        let why = hint("Service a/web: admission webhook denied the request: validation failed: must not set the field(s): spec.template.spec.hostNetwork".into());
        assert!(why.contains("`kubernetes.podspec-hostnetwork`"), "{why}");
        assert_eq!(hint("no".into()), "no");
    }
}

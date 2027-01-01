//! Access to the models an environment chose with `foundry:<resource>/<deployment>`. The deployments are the
//! user's: they have a price and a capacity, so Rondine neither creates nor deletes them.

use super::spec::{ManifestSpec, TargetSpec};
use super::target::{assignment_name, roles, Clients, API_AUTH};
use rondine::{Error, Result};
use serde_json::Value;

const API_COGNITIVE: &str = "2024-10-01";

/// `(resource, deployment)`
fn chosen<'a>(t: &'a TargetSpec, m: &'a ManifestSpec) -> Vec<(&'a str, &'a str)> {
    let setting = |var: &str| t.vars.get(var).or(m.vars.iter().find(|v| v.name == var).and_then(|v| v.default.as_ref()));
    let hosted = m.models.iter().filter_map(|model| setting(&model.var)).flat_map(|s| rondine::hosted::chosen(s));
    hosted.filter(|h| h.service == "foundry").filter_map(|h| h.model.split_once('/')).collect()
}

/// The role assignments the app needs for its models: (resource, role).
pub(super) async fn needed(c: &Clients, account: &str, t: &TargetSpec, m: &ManifestSpec) -> Result<Vec<(String, &'static str)>> {
    let chosen = chosen(t, m);
    if chosen.is_empty() {
        return Ok(Vec::new());
    }
    let resources = c.arm.list(&format!("/subscriptions/{account}/providers/Microsoft.CognitiveServices/accounts"), API_COGNITIVE).await?;
    let mut all: Vec<(String, &'static str)> = Vec::new();
    for (resource, deployment) in chosen {
        // requests go to the subdomain, which is usually the name
        let is = |v: &Value| v.as_str().is_some_and(|n| n.eq_ignore_ascii_case(resource));
        let id = resources.iter().find(|r| is(&r["properties"]["customSubDomainName"])).and_then(|r| r["id"].as_str());
        let id = id.ok_or_else(|| Error::invalid(format!("there is no Azure AI resource with the subdomain `{resource}` in this subscription; create it and deploy a model there first")))?;
        let found = c.arm.get(&format!("{id}/deployments/{deployment}"), API_COGNITIVE).await?;
        let found = found.ok_or_else(|| Error::invalid(format!("the Azure AI resource `{resource}` has no deployment `{deployment}`; deploy the model there first")))?;
        let format = found["properties"]["model"]["format"].as_str().unwrap_or_default();
        // the app has only the name to tell the two apart
        if (format == "Anthropic") != deployment.contains("claude") {
            return Err(Error::invalid(format!("deployment `{deployment}` has a model of `{format}`: only the names of Claude deployments have to contain `claude`; rename it")));
        }
        // the role for all models could also read the resource's keys
        all.push((id.to_owned(), if format == "OpenAI" { roles::OPENAI_USER } else { roles::COGNITIVE_SERVICES_USER }));
    }
    all.sort();
    all.dedup();
    let broad: Vec<String> = all.iter().filter(|(_, r)| *r == roles::COGNITIVE_SERVICES_USER).map(|(id, _)| id.clone()).collect();
    all.retain(|(id, r)| *r != roles::OPENAI_USER || !broad.contains(id));
    Ok(all)
}

/// Removes the assignments of earlier deployments that are not in `needed`.
pub(super) async fn revoke_others(c: &Clients, account: &str, principal: &str, needed: &[(String, &'static str)]) -> Result<usize> {
    let path = format!("/subscriptions/{account}/providers/Microsoft.Authorization/roleAssignments?$filter=principalId%20eq%20%27{principal}%27");
    let mut removed = 0;
    for a in c.arm.list(&path, API_AUTH).await? {
        let p = &a["properties"];
        let (Some(id), Some(scope), Some(definition)) = (a["id"].as_str(), p["scope"].as_str(), p["roleDefinitionId"].as_str()) else { continue };
        let Some(role) = [roles::OPENAI_USER, roles::COGNITIVE_SERVICES_USER].into_iter().find(|r| definition.ends_with(r)) else { continue };
        // one that somebody else made has another name
        let ours = a["name"].as_str() == Some(&assignment_name(scope, role, principal));
        if ours && !needed.iter().any(|(s, r)| s.eq_ignore_ascii_case(scope) && *r == role) {
            c.arm.delete(id, API_AUTH).await?;
            removed += 1;
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::super::spec::ModelSpec;
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    const AI: &str = "/subscriptions/s/resourceGroups/g/providers/Microsoft.CognitiveServices/accounts/Acme";

    async fn azure(assignments: Value) -> (Clients, Arc<Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let deleted = Arc::new(Mutex::new(Vec::new()));
        let seen = deleted.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let line = String::from_utf8_lossy(&buf[..n]).lines().next().unwrap_or_default().to_owned();
                let model = |format: &str| json!({ "properties": { "model": { "format": format } } });
                let body = match &line {
                    l if l.starts_with("DELETE") => {
                        seen.lock().unwrap().push(l.split(['?', ' ']).nth(1).unwrap().to_owned());
                        Some(Value::Null)
                    }
                    l if l.contains("/deployments/gpt?") || l.contains("/deployments/my-claude-gpt?") => Some(model("OpenAI")),
                    l if l.contains("/deployments/claude-opus-5-6?") => Some(model("Anthropic")),
                    l if l.contains("/deployments/") => None,
                    l if l.contains("/roleAssignments?$filter=principalId%20eq%20%27p%27&api-version=") => Some(json!({ "value": assignments })),
                    _ => Some(json!({ "value": [{ "id": AI, "name": "Acme", "properties": { "customSubDomainName": "acme" } }] })),
                };
                let (status, body) = body.map_or(("404 Not Found", "{}".to_owned()), |b| ("200 OK", b.to_string()));
                let _ = socket.write_all(format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).await;
            }
        });
        let mut c = Clients::new(crate::platform::http_client(), Arc::new(crate::auth::StaticToken("t".into())));
        c.arm = c.arm.with_endpoint(&endpoint);
        (c, deleted)
    }

    #[tokio::test]
    async fn each_model_gets_the_smallest_role() {
        let (c, _) = azure(json!([])).await;
        let needed = |settings: &'static [&'static str]| {
            let c = &c;
            async move {
                let mut t = super::super::spec::tests::target();
                let mut models = Vec::new();
                for (i, s) in settings.iter().enumerate() {
                    t.vars.insert(format!("MODEL_{i}"), s.to_string());
                    models.push(ModelSpec { var: format!("MODEL_{i}") });
                }
                let m = json!({ "app": "a", "tables": [], "buckets": [], "queues": [], "change_handlers": [], "message_handlers": [], "schedules": [] });
                super::needed(c, "s", &t, &ManifestSpec { models, ..ManifestSpec::from_json(&m).unwrap() }).await
            }
        };
        assert!(needed(&["anthropic:claude-opus-5-6"]).await.unwrap().is_empty());
        assert_eq!(needed(&["foundry:acme/gpt", "foundry:acme/gpt"]).await.unwrap(), [(AI.to_owned(), roles::OPENAI_USER)]);
        assert_eq!(needed(&["foundry:acme/gpt", "foundry:acme/claude-opus-5-6"]).await.unwrap(), [(AI.to_owned(), roles::COGNITIVE_SERVICES_USER)]);
        for (wrong, why) in [("foundry:other/gpt", "no Azure AI resource"), ("foundry:acme/none", "no deployment `none`"), ("foundry:acme/my-claude-gpt", "rename it")] {
            let e = needed(Box::leak(Box::new([wrong]))).await.unwrap_err().to_string();
            assert!(e.contains(why), "{e}");
        }
    }

    #[tokio::test]
    async fn only_our_own_old_assignments_are_removed() {
        let at = |scope: &str, role: &str, name: String| {
            json!({ "id": format!("{scope}/x/{name}"), "name": name, "properties": { "scope": scope, "roleDefinitionId": format!("/d/{role}") } })
        };
        let ours = |scope: &str, role: &str| at(scope, role, assignment_name(scope, role, "p"));
        let (c, deleted) = azure(json!([
            ours("/old", roles::OPENAI_USER),
            ours("/ai", roles::OPENAI_USER),
            ours("/ai", roles::COGNITIVE_SERVICES_USER),
            ours("/ai", roles::STORAGE_BLOB_DATA_OWNER),
            at("/by-hand", roles::OPENAI_USER, "somebody-elses".into()),
        ]))
        .await;
        assert_eq!(revoke_others(&c, "s", "p", &[("/AI".into(), roles::OPENAI_USER)]).await.unwrap(), 2);
        let name = |scope: &str, role: &str| format!("{scope}/x/{}", assignment_name(scope, role, "p"));
        assert_eq!(*deleted.lock().unwrap(), [name("/old", roles::OPENAI_USER), name("/ai", roles::COGNITIVE_SERVICES_USER)]);
    }
}

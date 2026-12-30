//! Resource providers: the Azure services a subscription has to have switched on.

use super::resources::API_RG;
use super::spec::{Logs, TargetSpec};
use super::target::Clients;
use rondine::{Error, Result};
use serde_json::Value;
use std::time::Duration;

// -------------------------------------------------------- resource providers

/// The Azure services (resource providers) a target uses, with a resource type of each that
/// every deployed target has. A new subscription has them switched off, and creating a
/// resource through the REST API does not switch them on.
const PROVIDERS: [(&str, &str); 10] = [
    ("Microsoft.Storage", "Microsoft.Storage/storageAccounts"),
    ("Microsoft.DocumentDB", "Microsoft.DocumentDB/databaseAccounts"),
    ("Microsoft.KeyVault", "Microsoft.KeyVault/vaults"),
    ("Microsoft.Web", "Microsoft.Web/serverfarms"),
    ("Microsoft.OperationalInsights", "Microsoft.OperationalInsights/workspaces"),
    ("Microsoft.Insights", "Microsoft.Insights/components"),
    ("Microsoft.EventGrid", super::uploads::TOPICS),
    ("Microsoft.App", super::jobs::ENVIRONMENTS),
    ("Microsoft.ContainerRegistry", super::jobs::REGISTRIES),
    ("Microsoft.ManagedIdentity", super::jobs::IDENTITIES),
];

/// Those of [`PROVIDERS`] that `t` uses; `uploads`: the app has `#[on_upload]`, `jobs`: it has jobs.
pub(super) fn providers(t: &TargetSpec, uploads: bool, jobs: bool) -> Vec<(&'static str, &'static str)> {
    let logs = ["Microsoft.OperationalInsights", "Microsoft.Insights"];
    let for_jobs = ["Microsoft.App", "Microsoft.ContainerRegistry", "Microsoft.ManagedIdentity"];
    let used = |p: &str| (t.logs == Logs::Managed || !logs.contains(&p)) && (uploads || p != "Microsoft.EventGrid") && (jobs || !for_jobs.contains(&p));
    PROVIDERS.into_iter().filter(|(p, _)| used(p)).collect()
}

async fn is_registered(c: &Clients, sub: &str, provider: &str) -> Result<bool> {
    let v = c.arm.get(&format!("/subscriptions/{sub}/providers/{provider}"), API_RG).await?;
    Ok(v.is_some_and(|v| v["registrationState"] == "Registered"))
}

/// The providers this subscription still has to register. One with a resource in `inventory`
/// is registered already, so a deployed target costs no extra calls (the answers are large).
pub(super) async fn unregistered(c: &Clients, sub: &str, providers: &[(&'static str, &'static str)], inventory: &[Value]) -> Result<Vec<&'static str>> {
    let in_use = |kind: &str| inventory.iter().any(|r| r["type"].as_str().is_some_and(|k| k.eq_ignore_ascii_case(kind)));
    let ask = providers.iter().filter(|(_, kind)| !in_use(kind)).map(|(provider, _)| async move {
        Ok::<_, Error>((*provider, is_registered(c, sub, provider).await?))
    });
    Ok(futures::future::try_join_all(ask).await?.into_iter().filter(|(_, ok)| !ok).map(|(p, _)| p).collect())
}

/// Registers `providers` and waits until all are ready, `poll` apart. `down` leaves them
/// registered: that is free, and other resources in the subscription may rely on it.
pub(super) async fn register(c: &Clients, sub: &str, providers: &[&'static str], poll: Duration) -> Result<()> {
    futures::future::try_join_all(providers.iter().map(|provider| async move {
        c.arm.post(&format!("/subscriptions/{sub}/providers/{provider}/register"), API_RG, None).await?;
        for _ in 0..60 {
            if is_registered(c, sub, provider).await? {
                return Ok(());
            }
            tokio::time::sleep(poll).await;
        }
        Err(Error::unavailable(format!("{provider} is still being registered in subscription {sub}; run the command again in a few minutes")))
    }))
    .await
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::BTreeSet;
    use std::sync::Arc;

    /// A fake Resource Manager: a provider is `Registered` on the second look after `register`.
    async fn fake_arm(registered: &[&str]) -> (Clients, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let registered: Vec<String> = registered.iter().map(|s| s.to_string()).collect();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let calls = log.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                let line = head.lines().next().unwrap_or_default().split('?').next().unwrap_or_default().to_owned();
                let provider = line.split("/providers/").nth(1).unwrap_or_default().trim_end_matches("/register").to_owned();
                let state = {
                    let mut calls = calls.lock().unwrap();
                    calls.push(line.clone());
                    let post = calls.iter().position(|c| *c == format!("POST /subscriptions/s/providers/{provider}/register"));
                    let looks = post.map_or(0, |p| calls[p..].iter().filter(|c| **c == format!("GET /subscriptions/s/providers/{provider}")).count());
                    if registered.contains(&provider) || looks >= 2 { "Registered" } else { "NotRegistered" }
                };
                let body = json!({ "namespace": provider, "registrationState": state }).to_string();
                // like the real one, refuses a POST that does not state its length
                let refused = line.starts_with("POST") && !head.to_ascii_lowercase().contains("content-length:");
                let status = if refused { "411 Length Required" } else { "200 OK" };
                let res = format!("HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = socket.write_all(res.as_bytes()).await;
            }
        });
        let mut c = Clients::new(reqwest::Client::new(), Arc::new(crate::auth::StaticToken("t".into())));
        c.arm = c.arm.with_endpoint(&endpoint);
        (c, log)
    }

    #[tokio::test]
    async fn a_new_subscription_gets_the_services_registered() {
        let (c, calls) = fake_arm(&["Microsoft.Storage"]).await;
        // a vault exists already, so Key Vault is not even asked about
        let inventory = [json!({ "type": "microsoft.keyvault/vaults", "name": "v" })];
        let missing = unregistered(&c, "s", &PROVIDERS[..6], &inventory).await.unwrap();
        assert_eq!(missing, ["Microsoft.DocumentDB", "Microsoft.Web", "Microsoft.OperationalInsights", "Microsoft.Insights"]);
        assert!(!calls.lock().unwrap().iter().any(|l| l.contains("KeyVault") || l.starts_with("POST")), "asking changes nothing");

        register(&c, "s", &missing, Duration::from_millis(1)).await.unwrap();
        let calls = calls.lock().unwrap();
        let posts: BTreeSet<&str> = calls.iter().filter(|l| l.starts_with("POST")).map(String::as_str).collect();
        assert_eq!(posts.len(), 4, "{posts:?}");
        for p in &missing {
            let get = format!("GET /subscriptions/s/providers/{p}");
            assert_eq!(calls.iter().filter(|l| **l == get).count(), 3, "one check, then waits until registered");
        }
    }
}

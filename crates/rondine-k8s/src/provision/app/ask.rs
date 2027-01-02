//! Requests to an app from this computer, also to one that is private or asleep: through the API server to the gateway, which
//! wakes it.

use super::{objects::Names, Clients};
use crate::provision::api::{Forward, Ref};
use crate::provision::{files, Result};
use crate::sign::{sign, Purpose, HEADER};
use rondine::Timestamp;
use serde_json::Value;
use std::time::Duration;

/// A way to the gateway for requests inside the cluster. Knative writes where that is into the Service with the app's name.
async fn gateway(c: &Clients, n: &Names, service: &str) -> Result<Forward> {
    let found = c.api.get(&Ref::new("v1", "Service", Some(&n.base), service)).await?.ok_or("nothing is deployed here; run `rondine up` first")?;
    let host = found["spec"]["externalName"].as_str().unwrap_or_default().to_owned();
    let mut parts = host.split('.');
    let (Some(name), Some(namespace)) = (parts.next(), parts.next()) else { return Err(format!("the service {}/{service} doesn't say where its gateway is", n.base)) };
    let gateway = c.api.get(&Ref::new("v1", "Service", Some(namespace), name)).await?.ok_or_else(|| format!("there is no gateway {namespace}/{name}"))?;
    let selector: Vec<String> = gateway["spec"]["selector"].as_object().into_iter().flatten().filter_map(|(k, v)| Some(format!("{k}={}", v.as_str()?))).collect();
    let pods = c.api.list("v1", "Pod", Some(namespace), &selector.join(",")).await?;
    let pod = pods.iter().find(|p| files::ready(p)).ok_or_else(|| format!("no pod of the gateway {namespace}/{name} is ready"))?;
    let to = gateway["spec"]["ports"].as_array().into_iter().flatten().find(|p| p["port"] == 80).map(|p| &p["targetPort"]).unwrap_or(&Value::Null);
    let port = match to.as_str() {
        Some(named) => {
            let ports = pod["spec"]["containers"].as_array().into_iter().flatten().flat_map(|c| c["ports"].as_array().into_iter().flatten());
            ports.clone().find(|p| p["name"] == named).and_then(|p| p["containerPort"].as_u64())
        }
        None => to.as_u64(),
    };
    c.api.forward(namespace, pod["metadata"]["name"].as_str().unwrap_or_default(), port.unwrap_or(80) as u16).await
}

/// Sends a request that only Rondine may send.
pub(super) async fn ask(c: &Clients, n: &Names, service: &str, purpose: Purpose, route: &str, body: &[u8], key: &str) -> Result<(u16, Vec<u8>)> {
    let way = gateway(c, n, service).await?;
    // the clock of this computer may be wrong
    let now = Timestamp::parse_rfc3339(&c.api.now().await?).ok_or("the API server gave a time that can't be read")?;
    let http = reqwest::Client::builder().no_proxy().timeout(Duration::from_secs(120)).build().map_err(|e| e.to_string())?;
    let failed = |e: reqwest::Error| format!("`{service}` didn't answer: {}", e.without_url());
    let res = http
        .post(format!("http://{}{route}", way.address))
        .header("host", format!("{service}.{}.svc.cluster.local", n.base))
        .header("content-type", "application/json")
        .header(HEADER, sign(key.as_bytes(), purpose, body, now))
        .body(body.to_vec())
        .send()
        .await
        .map_err(failed)?;
    Ok((res.status().as_u16(), res.bytes().await.map_err(failed)?.to_vec()))
}

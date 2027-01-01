//! What else the platform gives an app: schedules, variables, secrets and outbound HTTP.

use super::fixtures::seen;
use super::{e2s, ensure, kind, Harness, Outcome, R, SECRET_NAME, SECRET_VALUE};
use rondine::prelude::*;
use rondine::ErrorKind;
use std::sync::Arc;
use std::time::Duration;

pub(super) async fn schedule_tick(h: Arc<dyn Harness>) -> R {
    h.tick("yearly").await.map_err(e2s)?;
    ensure!(seen(&h.ctx(), "tick", "yearly").await.map_err(e2s)?.is_some(), "schedule did not run");
    ensure!(seen(&h.ctx(), "tick", "deadline-ok").await.map_err(e2s)?.is_some(), "the tick's deadline is not 14 minutes after it started");
    kind(h.tick("missing").await, ErrorKind::NotFound)?;
    Ok(Outcome::Passed)
}

pub(super) async fn config_and_secrets(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let greeting = ctx.var("RN_GREETING");
    ensure!(greeting.as_deref() == Some("hello"), "variable default not applied: {greeting:?}");
    let (cloud, expected) = (ctx.var("RN_CLOUD"), h.cloud().map_or("none", |c| c.name()));
    ensure!(cloud.as_deref() == Some(expected), "the default for the cloud isn't applied: {cloud:?} instead of {expected}");
    let token = ctx.secret(SECRET_NAME).await.map_err(e2s)?;
    ensure!(token == SECRET_VALUE, "secret has the wrong value");
    // a missing secret is a misconfiguration: an internal error (a 500 for clients), not a 404
    kind(ctx.secret("RN_NOT_DECLARED").await, ErrorKind::Internal)?;
    Ok(Outcome::Passed)
}

/// Outbound HTTP through the platform.
pub(super) async fn fetch_outbound(h: Arc<dyn Harness>) -> R {
    let Some(url) = h.fetch_url() else {
        return Ok(Outcome::Skipped("the harness has no URL to fetch"));
    };
    let ctx = h.ctx();
    let res = ctx.fetch(Method::GET, &url).header("accept", "application/json").await.map_err(e2s)?;
    ensure!(res.status == StatusCode::OK, "fetch answered {}", res.status);
    let body: serde_json::Value = res.json().map_err(e2s)?;
    ensure!(body["greeting"] == "hello", "fetch got {body}");
    let res = ctx.fetch(Method::GET, &url).stream().await.map_err(e2s)?;
    ensure!(res.status == StatusCode::OK, "streamed fetch answered {}", res.status);
    let streamed: serde_json::Value = res.collect().await.map_err(e2s)?.json().map_err(e2s)?;
    ensure!(streamed["greeting"] == "hello", "streamed fetch got {streamed}");
    // an app may stop reading at any time
    drop(ctx.fetch(Method::GET, &url).stream().await.map_err(e2s)?);
    kind(ctx.fetch(Method::GET, "ftp://example.com").await, ErrorKind::Invalid)?;
    kind(ctx.fetch(Method::GET, &url).timeout(rondine::limits::MAX_FETCH_TIMEOUT + Duration::from_secs(1)).await, ErrorKind::Invalid)?;
    // an address from a user doesn't get into the app's own network; the harness's server is there
    for private in [url.as_str(), "https://127.0.0.1/", "https://169.254.169.254/latest/meta-data/", "https://[::1]/", "https://0x7f.1/", "https://metadata.google.internal/", "https://localhost/"] {
        kind(ctx.fetch(Method::GET, private).public_only().await, ErrorKind::Invalid).map_err(|e| format!("{private}: {e}"))?;
        kind(ctx.fetch(Method::GET, private).public_only().stream().await.map(|r| r.status), ErrorKind::Invalid).map_err(|e| format!("{private}, streamed: {e}"))?;
    }
    Ok(Outcome::Passed)
}

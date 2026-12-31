//! HTTP from outside: streaming, buffered responses and CORS.

use super::{e2s, ensure, Harness, HttpTrace, Outcome, ALLOWED_ORIGIN, R, STREAM_GAP};
use rondine::prelude::*;
use std::future::Future;
use std::sync::Arc;

/// SSE events reach the client as they are written, `Last-Event-ID` resumes the stream, and a
/// buffered response still works on the same path.
pub(super) async fn http_streaming(h: Arc<dyn Harness>) -> R {
    if h.http(RawRequest::get("/rn/hello")).await.is_none() {
        return Ok(Outcome::Skipped("the harness has no HTTP client"));
    }
    let send = |req| {
        let h = h.clone();
        async move { h.http(req).await.unwrap_or_else(|| Err(Error::internal("no HTTP client"))) }
    };
    check_http(send).await?;
    Ok(Outcome::Passed)
}

/// The HTTP checks, for harnesses that reach the app only from outside (such as a test that
/// drives a local Workers runtime over HTTP): `send` makes one request and records it.
pub async fn check_http<F, Fut>(send: F) -> std::result::Result<(), String>
where
    F: Fn(RawRequest) -> Fut,
    Fut: Future<Output = Result<HttpTrace>>,
{
    let t = send(RawRequest::get("/rn/events")).await.map_err(e2s)?;
    ensure!(t.status == StatusCode::OK, "stream answered {}", t.status);
    let ct = t.headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or_default();
    ensure!(ct.starts_with("text/event-stream"), "stream content-type is `{ct}`");
    let events = sse_data(&t.body());
    ensure!(events == ["event 1", "event 2", "event 3"], "stream carried {events:?}");
    let first = t.arrival_of("event 1").ok_or("event 1 missing")?;
    let last = t.arrival_of("event 3").ok_or("event 3 missing")?;
    // two gaps of 500 ms: a buffered response would deliver everything at once
    ensure!(
        last.saturating_sub(first) >= STREAM_GAP + STREAM_GAP / 5,
        "the events arrived together ({first:?} and {last:?}): the response was buffered, not streamed"
    );

    let resumed = send(RawRequest::get("/rn/events").header("last-event-id", "2")).await.map_err(e2s)?;
    let events = sse_data(&resumed.body());
    ensure!(events == ["event 3"], "after Last-Event-ID 2 the stream carried {events:?}");

    let hello = send(RawRequest::get("/rn/hello")).await.map_err(e2s)?;
    ensure!(hello.status == StatusCode::OK, "buffered endpoint answered {}", hello.status);
    let body: serde_json::Value = serde_json::from_slice(&hello.body()).map_err(|e| format!("buffered body: {e}"))?;
    ensure!(body["greeting"] == "hello", "buffered endpoint answered {body}");

    // a CDN in front keeps nothing that the app didn't allow, and some keep `no-cache`
    let missing = send(RawRequest::get("/rn/missing")).await.map_err(e2s)?;
    for (what, t) in [("a stream", &t), ("an answer", &hello), ("an error", &missing)] {
        let caching = t.headers.get("cache-control").and_then(|v| v.to_str().ok()).unwrap_or_default();
        ensure!(caching == "no-store", "{what} has `cache-control: {caching}`");
    }

    // nobody can start a piece of a fan-out from outside
    let input = r#"{"n":1,"work":"Double"}"#;
    let piece = serde_json::json!({ "piece": "rn_piece", "trace": null, "until": i64::MAX, "input": input }).to_string();
    for path in [rondine::fan_out::ROUTE, "//_rondine/piece", "/_rondine/piece/"] {
        for (name, value) in [("x-forged", "1"), ("authorization", "Bearer a.b.c"), ("x-rondine-identity", "Bearer a.b.c"), ("x-rondine-signature", "00")] {
            let mut req = RawRequest::post(path).header("content-type", "application/json").header(name, value);
            req.body = piece.clone().into();
            let t = send(req).await.map_err(e2s)?;
            ensure!([403, 404].contains(&t.status.as_u16()), "a piece from outside got the answer {}", t.status);
        }
    }
    crate::sign_in::check_tokens(&send).await?;
    check_cors(&send).await
}

/// The allowed website may call the API from a browser: preflights are answered, and responses
/// (errors and streams too) carry the CORS headers. Other websites get none.
async fn check_cors<F, Fut>(send: &F) -> std::result::Result<(), String>
where
    F: Fn(RawRequest) -> Fut,
    Fut: Future<Output = Result<HttpTrace>>,
{
    let value = |t: &HttpTrace, name: &str| {
        let all: Vec<String> = t.headers.get_all(name).iter().map(|v| v.to_str().unwrap_or_default().to_owned()).collect();
        all.join(", ")
    };
    let preflight = |origin: &str| {
        RawRequest::new(Method::OPTIONS, "/rn/hello")
            .header("origin", origin)
            .header("access-control-request-method", "GET")
            .header("access-control-request-headers", "authorization,x-custom")
    };
    let t = send(preflight(ALLOWED_ORIGIN)).await.map_err(e2s)?;
    ensure!(t.status == StatusCode::NO_CONTENT, "the preflight answered {}", t.status);
    ensure!(value(&t, "access-control-allow-origin") == ALLOWED_ORIGIN, "the preflight allowed `{}`", value(&t, "access-control-allow-origin"));
    ensure!(value(&t, "access-control-allow-methods") == "GET", "the preflight allowed methods `{}`", value(&t, "access-control-allow-methods"));
    let headers = value(&t, "access-control-allow-headers");
    ensure!(headers.contains("authorization") && headers.contains("x-custom"), "the preflight allowed headers `{headers}`");

    for path in ["/rn/hello", "/rn/events", "/rn/missing"] {
        let t = send(RawRequest::get(path).header("origin", ALLOWED_ORIGIN)).await.map_err(e2s)?;
        // exactly once: browsers refuse a repeated header
        ensure!(value(&t, "access-control-allow-origin") == ALLOWED_ORIGIN, "{path} allowed `{}`", value(&t, "access-control-allow-origin"));
        ensure!(value(&t, "vary").to_lowercase().contains("origin"), "{path} has no `Vary: Origin`");
    }

    let other = "https://other.example.com";
    for req in [preflight(other), RawRequest::get("/rn/hello").header("origin", other)] {
        let t = send(req).await.map_err(e2s)?;
        ensure!(!t.headers.contains_key("access-control-allow-origin"), "a website that isn't allowed got CORS headers");
    }
    Ok(())
}

/// The `data:` payloads of an SSE body, in order.
fn sse_data(body: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(body)
        .split("\n\n")
        .filter_map(|event| {
            let data: Vec<&str> = event.lines().filter_map(|l| l.strip_prefix("data: ")).collect();
            (!data.is_empty()).then(|| data.join("\n"))
        })
        .collect()
}

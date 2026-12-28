//! One Lambda function receives every event the app needs and routes it:
//! function URL requests, DynamoDB stream batches, SQS batches and scheduler ticks.

use crate::attr;
use crate::bindings::Bindings;
use base64::Engine;
use bytes::Bytes;
use rondine::change::RawChange;
use rondine::http::{HeaderName, HeaderValue, Method, RawRequest};
use rondine::queue::RawMessage;
use rondine::schedule::Tick;
use rondine::{App, Ctx, Timestamp};
use serde_json::{json, Map, Value};

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// What one invocation returns: function URL requests always answer in streaming mode (the
/// URL is provisioned with `RESPONSE_STREAM`), everything else with a buffered JSON value.
pub type Response = lambda_runtime::FunctionResponse<Value, futures::stream::BoxStream<'static, Result<Bytes, Error>>>;

/// The entry point the Lambda runtime calls.
/// `sqs` makes failed queue messages visible again after [`RETRY_DELAY_SECS`] instead of the queue's
/// long visibility timeout.
pub async fn invoke(app: &App, ctx: &Ctx, bindings: &Bindings, sqs: Option<&aws_sdk_sqs::Client>, event: Value) -> Result<Response, Error> {
    if event["requestContext"]["http"]["method"].is_string() {
        return Ok(http_streaming(app, ctx, &event).await);
    }
    route(app, ctx, bindings, sqs, event).await.map(lambda_runtime::FunctionResponse::BufferedResponse)
}

/// How soon a failed queue message is attempted again.
pub const RETRY_DELAY_SECS: i32 = 30;


/// Routes one Lambda event. Stream and queue batches report per-record failures
/// (`batchItemFailures`), so only failed records are retried.
pub async fn handle(app: &App, ctx: &Ctx, bindings: &Bindings, event: Value) -> Result<Value, Error> {
    route(app, ctx, bindings, None, event).await
}

async fn route(app: &App, ctx: &Ctx, bindings: &Bindings, sqs: Option<&aws_sdk_sqs::Client>, event: Value) -> Result<Value, Error> {
    if event["requestContext"]["http"]["method"].is_string() {
        return Ok(http(app, ctx, &event).await);
    }
    if let Some(records) = event["Records"].as_array() {
        return match records.first().and_then(|r| r["eventSource"].as_str()) {
            Some("aws:dynamodb") => Ok(stream(app, ctx, bindings, records).await),
            Some("aws:sqs") => Ok(sqs_batch(app, ctx, bindings, sqs, records).await),
            None => Ok(json!({ "batchItemFailures": [] })),
            Some(other) => Err(format!("unsupported event source `{other}`").into()),
        };
    }
    if event["rondine"] == "tick" {
        let name = event["schedule"].as_str().ok_or("tick event without `schedule`")?.to_owned();
        let scheduled_at = event["scheduled_at"].as_str().and_then(Timestamp::parse_rfc3339).unwrap_or_else(|| ctx.now());
        app.handle_tick(ctx, Tick::new(name, scheduled_at)).await?;
        return Ok(json!({ "ok": true }));
    }
    Err("unrecognized event; expected a function URL request, a DynamoDB stream, an SQS batch or a tick".into())
}

fn request(event: &Value) -> RawRequest {
    let method = event["requestContext"]["http"]["method"].as_str().unwrap_or("GET");
    let path = event["rawPath"].as_str().unwrap_or("/");
    let query = event["rawQueryString"].as_str().unwrap_or("");
    let uri = if query.is_empty() { path.to_owned() } else { format!("{path}?{query}") };
    let mut req = RawRequest::new(Method::from_bytes(method.as_bytes()).unwrap_or(Method::GET), &uri);
    if let Some(headers) = event["headers"].as_object() {
        for (k, v) in headers {
            if let (Ok(n), Some(Ok(v))) = (HeaderName::from_bytes(k.as_bytes()), v.as_str().map(HeaderValue::from_str)) {
                req.headers.insert(n, v);
            }
        }
    }
    if let Some(cookies) = event["cookies"].as_array() {
        let joined: Vec<&str> = cookies.iter().filter_map(Value::as_str).collect();
        if let Ok(v) = HeaderValue::from_str(&joined.join("; ")) {
            req.headers.insert(rondine::http::header::COOKIE, v);
        }
    }
    let body = event["body"].as_str().unwrap_or("");
    req.body = if event["isBase64Encoded"] == true {
        base64::engine::general_purpose::STANDARD.decode(body).unwrap_or_default().into()
    } else {
        body.as_bytes().to_vec().into()
    };

    req
}

/// A function URL request answered in buffered mode (the JSON response shape).
async fn http(app: &App, ctx: &Ctx, event: &Value) -> Value {
    let res = app.handle_http(ctx, request(event)).await;
    let mut headers = Map::new();
    let mut cookies = Vec::new();
    for (k, v) in &res.headers {
        let Ok(v) = v.to_str() else { continue };
        if k == rondine::http::header::SET_COOKIE {
            cookies.push(Value::String(v.to_owned()));
        } else {
            headers.insert(k.as_str().to_owned(), Value::String(v.to_owned()));
        }
    }
    let bytes = match res.body.collect().await {
        Ok(b) => b,
        Err(e) => return json!({ "statusCode": 500, "body": e.to_string() }),
    };
    let (body, b64) = match std::str::from_utf8(&bytes) {
        Ok(s) => (s.to_owned(), false),
        Err(_) => (base64::engine::general_purpose::STANDARD.encode(&bytes), true),
    };
    json!({
        "statusCode": res.status.as_u16(),
        "headers": headers,
        "cookies": cookies,
        "body": body,
        "isBase64Encoded": b64,
    })
}

/// A function URL request answered in streaming mode: a metadata prelude, then each chunk
/// as the app produces it.
async fn http_streaming(app: &App, ctx: &Ctx, event: &Value) -> Response {
    use futures::StreamExt;
    // the function timeout is long enough for streams, so the portable deadline (until the
    // response starts) is enforced here, a little longer than the app's own code should take
    let deadline = rondine::limits::RESPONSE_DEADLINE + std::time::Duration::from_secs(5);
    let req = request(event);
    let cors = rondine::cors::Cors::new(ctx, &req.headers);
    let res = match tokio::time::timeout(deadline, app.handle_http(ctx, req)).await {
        Ok(res) => res,
        Err(_) => cors.apply(rondine::http::IntoResponse::into_response(rondine::http::ApiError::new(
            rondine::http::StatusCode::GATEWAY_TIMEOUT,
            "the request took longer than the portable 25 s",
        ))),
    };
    let mut headers = res.headers;
    let cookies = headers
        .get_all(rondine::http::header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok().map(str::to_owned))
        .collect();
    headers.remove(rondine::http::header::SET_COOKIE);
    let stream = res.body.into_stream().map(|r| r.map_err(|e| Box::new(e) as Error)).boxed();
    lambda_runtime::FunctionResponse::StreamingResponse(lambda_runtime::StreamResponse {
        metadata_prelude: lambda_runtime::MetadataPrelude { status_code: res.status, headers, cookies },
        stream,
    })
}

/// `arn:aws:dynamodb:eu-west-1:123:table/orders-prod-orders/stream/2026-...` → `orders-prod-orders`.
fn table_from_arn(arn: &str) -> Option<&str> {
    arn.split(":table/").nth(1)?.split('/').next()
}

async fn stream(app: &App, ctx: &Ctx, bindings: &Bindings, records: &[Value]) -> Value {
    for r in records {
        let seq = r["dynamodb"]["SequenceNumber"].clone();
        let fail = || json!({ "batchItemFailures": [{ "itemIdentifier": seq }] });
        // REMOVE events come from TTL expiry of tombstones and expired documents; deletes
        // made through rondine are tombstone writes and arrive as MODIFY.
        if r["eventName"] == "REMOVE" {
            continue;
        }
        let Some(table) = r["eventSourceARN"].as_str().and_then(table_from_arn).and_then(|t| bindings.logical_table(t)) else {
            eprintln!("rondine-aws: stream record from an unbound table: {}", r["eventSourceARN"]);
            continue;
        };
        let doc = match attr::ddb_json_to_item(&r["dynamodb"]["NewImage"]).and_then(|i| attr::doc_from_item(&i)) {
            Ok(d) => d,
            Err(e) => {
                eprintln!("rondine-aws: skipping a stream record that is not a rondine item: {e}");
                continue;
            }
        };
        if let Err(e) = app.handle_change(ctx, RawChange { table, doc }).await {
            eprintln!("rondine-aws: change handler failed: {e}");
            // retry from this record, keeping per-partition order
            return fail();
        }
    }
    json!({ "batchItemFailures": [] })
}

async fn sqs_batch(app: &App, ctx: &Ctx, bindings: &Bindings, sqs: Option<&aws_sdk_sqs::Client>, records: &[Value]) -> Value {
    let mut failures = Vec::new();
    for r in records {
        let id = r["messageId"].as_str().unwrap_or_default().to_owned();
        let physical = r["eventSourceARN"].as_str().and_then(|a| a.rsplit(':').next()).unwrap_or_default();
        let Some(queue) = bindings.logical_queue(physical) else {
            eprintln!("rondine-aws: message from an unbound queue `{physical}`");
            failures.push(json!({ "itemIdentifier": id }));
            continue;
        };
        let attempt = r["attributes"]["ApproximateReceiveCount"].as_str().and_then(|n| n.parse().ok()).unwrap_or(1);
        let body = r["body"].as_str().unwrap_or_default().as_bytes().to_vec().into();
        if let Err(e) = app.handle_message(ctx, RawMessage { queue: queue.clone(), id: id.clone(), body, attempt }).await {
            eprintln!("rondine-aws: message {id} failed (attempt {attempt}): {e}");
            failures.push(json!({ "itemIdentifier": id }));
            // the queue's visibility timeout is as long as the function timeout; retry sooner
            if let (Some(sqs), Ok(url), Some(receipt)) = (sqs, bindings.queue_url(&queue), r["receiptHandle"].as_str()) {
                let res = sqs.change_message_visibility().queue_url(url).receipt_handle(receipt).visibility_timeout(RETRY_DELAY_SECS).send().await;
                if let Err(e) = res {
                    eprintln!("rondine-aws: cannot shorten the retry delay of message {id}: {e}");
                }
            }
        }
    }
    json!({ "batchItemFailures": failures })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arns() {
        assert_eq!(
            table_from_arn("arn:aws:dynamodb:eu-west-1:123:table/orders-prod-orders/stream/2026-12-25T00:00:00.000"),
            Some("orders-prod-orders")
        );
    }
}

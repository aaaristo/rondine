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
    // only something allowed to invoke the function itself can send this
    if event["rondine"] == "call" {
        let deadline = app.deadline(&request(&event));
        let late = json!({ "statusCode": 504, "headers": {}, "body": rondine::app::too_late(deadline) });
        let res = tokio::time::timeout(deadline + std::time::Duration::from_secs(5), http(app, ctx, request(&event))).await.unwrap_or(late);
        app.flush(ctx).await;
        return Ok(lambda_runtime::FunctionResponse::BufferedResponse(res));
    }
    if event["rondine"] == "piece" {
        let answer = app.handle_piece(ctx, &serde_json::to_vec(&event["request"])?).await;
        app.flush(ctx).await;
        return Ok(lambda_runtime::FunctionResponse::BufferedResponse(serde_json::from_slice(&answer)?));
    }
    if event["rondine"] == "operate" {
        let op = serde_json::from_value(event["operation"].clone())?;
        let answer = app.handle_operation(ctx, op).await;
        app.flush(ctx).await;
        return Ok(lambda_runtime::FunctionResponse::BufferedResponse(serde_json::to_value(answer)?));
    }
    if event["requestContext"]["http"]["method"].is_string() {
        return Ok(http_streaming(app, ctx, &event).await);
    }
    let done = route(app, ctx, bindings, sqs, event).await;
    // the function is frozen once it has answered
    app.flush(ctx).await;
    done.map(lambda_runtime::FunctionResponse::BufferedResponse)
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
        let mut req = request(&event);
        return Ok(match rondine::front::refuse(ctx, &mut req).await {
            Some(no) => buffered(no).await,
            None => http(app, ctx, req).await,
        });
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
async fn http(app: &App, ctx: &Ctx, req: RawRequest) -> Value {
    buffered(app.handle_http(ctx, req).await).await
}

async fn buffered(res: rondine::http::RawResponse) -> Value {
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
    let mut req = request(event);
    if let Some(no) = rondine::front::refuse(ctx, &mut req).await {
        return streamed(app.flush_with(ctx, no).await);
    }
    // the function timeout is long enough for streams, so the deadline (until the
    // response starts) is enforced here, a little longer than the app's own code should take
    let deadline = app.deadline(&req);
    let cors = rondine::cors::Cors::new(ctx, &req.headers);
    let res = match tokio::time::timeout(deadline + std::time::Duration::from_secs(5), app.handle_http(ctx, req)).await {
        Ok(res) => res,
        Err(_) => rondine::front::no_store(cors.apply(rondine::http::IntoResponse::into_response(rondine::http::ApiError::new(
            rondine::http::StatusCode::GATEWAY_TIMEOUT,
            rondine::app::too_late(deadline),
        )))),
    };
    streamed(app.flush_with(ctx, res).await)
}

fn streamed(res: rondine::http::RawResponse) -> Response {
    use futures::StreamExt;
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

/// The event that carries a call from another app: a function URL request with a marker.
fn call_event(req: &rondine::fetch::FetchRequest) -> Value {
    let (path, query) = req.url.split_once('?').unwrap_or((&req.url, ""));
    let mut headers = Map::new();
    for name in req.headers.keys() {
        let all: Vec<&str> = req.headers.get_all(name).iter().filter_map(|v| v.to_str().ok()).collect();
        headers.insert(name.as_str().to_owned(), Value::String(all.join(", ")));
    }
    json!({
        "rondine": "call",
        "requestContext": { "http": { "method": req.method.as_str() } },
        "rawPath": path,
        "rawQueryString": query,
        "headers": headers,
        "body": base64::engine::general_purpose::STANDARD.encode(&req.body),
        "isBase64Encoded": true,
    })
}

fn call_response(v: &Value) -> rondine::Result<rondine::fetch::FetchResponse> {
    let bad = || rondine::Error::unavailable("the answer is not from a Rondine app");
    let status = v["statusCode"].as_u64().and_then(|s| rondine::http::StatusCode::from_u16(s as u16).ok()).ok_or_else(bad)?;
    let mut headers = rondine::http::HeaderMap::new();
    for (k, v) in v["headers"].as_object().into_iter().flatten() {
        if let (Ok(k), Some(Ok(v))) = (HeaderName::from_bytes(k.as_bytes()), v.as_str().map(HeaderValue::from_str)) {
            headers.insert(k, v);
        }
    }
    let body = v["body"].as_str().unwrap_or_default();
    let body = if v["isBase64Encoded"] == true {
        base64::engine::general_purpose::STANDARD.decode(body).map_err(|_| bad())?
    } else {
        body.as_bytes().to_vec()
    };
    Ok(rondine::fetch::FetchResponse { status, headers, body: body.into() })
}

/// Invokes another app's function (`lambda:<name>`) as this function's role.
pub(crate) async fn call(lambda: aws_sdk_lambda::Client, address: String, req: rondine::fetch::FetchRequest) -> rondine::Result<rondine::fetch::FetchResponse> {
    use rondine::Error;
    let name = address.strip_prefix("lambda:").ok_or_else(|| Error::internal(format!("unknown address `{address}`")))?;
    let payload = aws_sdk_lambda::primitives::Blob::new(call_event(&req).to_string());
    let sent = async {
        let mut pauses = rondine::pauses::Pauses::for_requests();
        loop {
            let done = lambda.invoke().function_name(name).payload(payload.clone()).send().await;
            // too many functions are running, so this one didn't start. A 429 of the other app itself is in its answer
            let refused = done.as_ref().is_err_and(|e| e.raw_response().is_some_and(|r| r.status().as_u16() == 429));
            let mut random = [0u8; 16];
            getrandom::getrandom(&mut random).expect("OS randomness");
            match refused.then(|| pauses.next(u128::from_le_bytes(random), None)).flatten() {
                Some(d) => tokio::time::sleep(d).await,
                None => return done,
            }
        }
    };
    let out = tokio::time::timeout(req.timeout, sent)
        .await
        .map_err(|_| Error::unavailable(format!("no answer within {} ms", req.timeout.as_millis())))?
        .map_err(|e| match e.as_service_error() {
            Some(s) if s.is_resource_not_found_exception() => Error::unavailable(format!("function {name} does not exist; deploy that app first")),
            _ => Error::unavailable(format!("Invoke {name}: {e:?}")),
        })?;
    let text = out.payload().map(|p| p.as_ref()).unwrap_or_default();
    if let Some(kind) = out.function_error() {
        return Err(Error::unavailable(format!("function {name} failed ({kind}): {}", String::from_utf8_lossy(text).chars().take(200).collect::<String>())));
    }
    call_response(&serde_json::from_slice(text).unwrap_or(Value::Null))
}

/// The function this program runs in: its name, and the alias if it runs as a published version.
pub(crate) fn own_function() -> Option<(String, Option<&'static str>)> {
    let name = std::env::var("AWS_LAMBDA_FUNCTION_NAME").ok()?;
    let published = std::env::var("AWS_LAMBDA_FUNCTION_VERSION").is_ok_and(|v| v != "$LATEST");
    Some((name, published.then_some(LIVE_ALIAS)))
}

/// The alias of functions that have instances which are always on.
pub(crate) const LIVE_ALIAS: &str = "live";

/// Runs a piece of a fan-out in another instance of `function`, which is this one.
pub(crate) async fn run_piece(lambda: aws_sdk_lambda::Client, function: Option<(String, Option<&'static str>)>, call: rondine::fan_out::PieceCall) -> rondine::fan_out::Outcome {
    use aws_sdk_lambda::error::ProvideErrorMetadata;
    use rondine::fan_out::Outcome;
    use rondine::Error;
    let failed = |m: String| Outcome::Failed(Error::unavailable(m));
    let Some((name, alias)) = function else {
        return Outcome::Failed(Error::internal("fan-outs need AWS_LAMBDA_FUNCTION_NAME, which Lambda sets"));
    };
    let request: Value = match serde_json::from_slice(&call.body) {
        Ok(v) => v,
        Err(e) => return Outcome::Failed(e.into()),
    };
    let payload = aws_sdk_lambda::primitives::Blob::new(json!({ "rondine": "piece", "request": request }).to_string());
    let out = match lambda.invoke().function_name(name).set_qualifier(alias.map(str::to_owned)).payload(payload).send().await {
        Ok(out) => out,
        Err(e) => {
            let status = e.raw_response().map(|r| r.status().as_u16());
            let code = e.code().unwrap_or_default();
            return match (status, code) {
                // Lambda refuses direct calls at once when too many functions are running
                (Some(429), _) => Outcome::Refused(format!("too many functions are running ({code})")),
                // a new permission takes a moment
                (Some(403), "AccessDeniedException") => Outcome::Refused("the function may not invoke itself yet".into()),
                (Some(_), _) => failed(format!("Invoke: {code}: {}", e.message().unwrap_or_default())),
                (None, _) => failed(format!("Invoke: {e:?}")),
            };
        }
    };
    let body = out.payload().map(|p| p.as_ref()).unwrap_or_default();
    match out.function_error() {
        Some(_) => {
            // such as a time-out, or no memory left
            let why: Value = serde_json::from_slice(body).unwrap_or_default();
            failed(format!("the function of the piece ended: {}", why["errorMessage"].as_str().unwrap_or("no reason given")))
        }
        None => Outcome::Answer(Bytes::copy_from_slice(body)),
    }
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
        if app.handle_change(ctx, RawChange { table, doc }).await.is_err() {
            // retry from this record, keeping per-partition order
            return fail();
        }
    }
    json!({ "batchItemFailures": [] })
}

/// Handles up to 10 messages at the same time, as the other clouds do: a slow one must not hold up the
/// others, or together they take longer than the function may run.
async fn sqs_batch(app: &App, ctx: &Ctx, bindings: &Bindings, sqs: Option<&aws_sdk_sqs::Client>, records: &[Value]) -> Value {
    let failed = futures::future::join_all(records.iter().map(|r| sqs_message(app, ctx, bindings, sqs, r))).await;
    json!({ "batchItemFailures": failed.into_iter().flatten().map(|id| json!({ "itemIdentifier": id })).collect::<Vec<_>>() })
}

/// The ID of the message if it failed.
async fn sqs_message(app: &App, ctx: &Ctx, bindings: &Bindings, sqs: Option<&aws_sdk_sqs::Client>, r: &Value) -> Option<String> {
    let id = r["messageId"].as_str().unwrap_or_default().to_owned();
    let physical = r["eventSourceARN"].as_str().and_then(|a| a.rsplit(':').next()).unwrap_or_default();
    let Some(queue) = bindings.logical_queue(physical) else {
        eprintln!("rondine-aws: message from an unbound queue `{physical}`");
        return Some(id);
    };
    let attempt = r["attributes"]["ApproximateReceiveCount"].as_str().and_then(|n| n.parse().ok()).unwrap_or(1);
    let mut body = r["body"].as_str().unwrap_or_default().as_bytes().to_vec().into();
    if queue == rondine::arrivals::QUEUE {
        body = crate::arrivals::from_s3(body, bindings);
    }
    if app.handle_message(ctx, RawMessage { queue: queue.clone(), id: id.clone(), body, attempt }).await.is_ok() {
        return None;
    }
    // the queue's visibility timeout is as long as the function timeout; retry sooner
    if let (Some(sqs), Ok(url), Some(receipt)) = (sqs, bindings.queue_url(&queue), r["receiptHandle"].as_str()) {
        let res = sqs.change_message_visibility().queue_url(url).receipt_handle(receipt).visibility_timeout(RETRY_DELAY_SECS).send().await;
        if let Err(e) = res {
            eprintln!("rondine-aws: cannot shorten the retry delay of message {id}: {e}");
        }
    }
    Some(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Meet(u8);
    impl serde::Serialize for Meet {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            s.serialize_u8(self.0)
        }
    }
    impl<'de> serde::Deserialize<'de> for Meet {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            u8::deserialize(d).map(Meet)
        }
    }
    impl rondine::Message for Meet {
        const QUEUE: &'static str = "meet";
        const MAX_ATTEMPTS: u32 = 3;
    }

    #[tokio::test]
    async fn messages_of_a_batch_do_not_wait_for_each_other() {
        // goes on when all three are there
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(3));
        let app = App::new("meet").on_message(rondine::app::MessageHandlerDef::new::<Meet, _>("meet", move |_, m| {
            let barrier = barrier.clone();
            Box::pin(async move {
                barrier.wait().await;
                if m.0 == 1 { Err(rondine::Error::unavailable("planned")) } else { Ok(()) }
            })
        }));
        let sdk = aws_config::SdkConfig::builder().behavior_version(aws_config::BehaviorVersion::latest()).region(aws_config::Region::new("eu-west-1")).build();
        let bindings = Bindings { queues: [("meet".to_owned(), "https://sqs/1/meet-prod".to_owned())].into(), ..Default::default() };
        let ctx = Ctx::new(std::sync::Arc::new(crate::platform::AwsPlatform::new(&sdk, bindings.clone())));
        let records: Vec<Value> = (0..3).map(|n| json!({ "messageId": format!("m{n}"), "eventSourceARN": "arn:aws:sqs:eu-west-1:1:meet-prod", "body": n.to_string() })).collect();
        let done = tokio::time::timeout(std::time::Duration::from_secs(5), sqs_batch(&app, &ctx, &bindings, None, &records)).await;
        assert_eq!(done.expect("they wait for each other"), json!({ "batchItemFailures": [{ "itemIdentifier": "m1" }] }));
    }

    #[tokio::test]
    async fn a_call_from_another_app_reaches_the_endpoint() {
        let echo = rondine::app::EndpointDef::new(Method::POST, "/echo/{id}", "echo", |_, req: RawRequest| {
            Box::pin(async move {
                assert_eq!((req.param("id"), req.query.as_deref()), (Some("7"), Some("a=1")));
                rondine::http::RawResponse::new(rondine::http::StatusCode::CREATED)
                    .with_header("x-kind", req.header_str("content-type").unwrap())
                    .with_body(req.body)
            })
        });
        let app = App::new("echo").endpoints(vec![echo]);
        let sdk = aws_config::SdkConfig::builder().behavior_version(aws_config::BehaviorVersion::latest()).region(aws_config::Region::new("eu-west-1")).build();
        let ctx = Ctx::new(std::sync::Arc::new(crate::platform::AwsPlatform::new(&sdk, Bindings::default())));
        // text and binary bodies come back unchanged
        for body in [&b"{\"a\":\"\xc3\xa9\"}"[..], &[0u8, 255, 1, 2][..]] {
            let mut headers = rondine::http::HeaderMap::new();
            headers.insert("content-type", HeaderValue::from_static("text/x"));
            let req = rondine::fetch::FetchRequest {
                method: Method::POST,
                url: "/echo/7?a=1".into(),
                headers,
                body: body.to_vec().into(),
                timeout: std::time::Duration::from_secs(1),
                follow_redirects: false,
                service: None,
                confidential: false,
                public_only: false,
            };
            let Ok(lambda_runtime::FunctionResponse::BufferedResponse(v)) = invoke(&app, &ctx, &Bindings::default(), None, call_event(&req)).await else {
                panic!("not a buffered answer")
            };
            let res = call_response(&v).unwrap();
            assert_eq!((res.status.as_u16(), res.header_str("x-kind"), &res.body[..]), (201, Some("text/x"), body));
        }
        assert!(call_response(&json!({ "ok": true })).is_err());
    }

    /// A service that takes telemetry: its address, and the path of every request it got.
    fn telemetry_service() -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use std::io::{BufRead, BufReader, Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let config = format!(r#"{{"endpoint":"http://{}"}}"#, listener.local_addr().unwrap());
        let paths: std::sync::Arc<std::sync::Mutex<Vec<String>>> = Default::default();
        let to = paths.clone();
        std::thread::spawn(move || {
            for s in listener.incoming() {
                let (mut s, to) = (s.unwrap(), to.clone());
                std::thread::spawn(move || {
                    let mut r = BufReader::new(s.try_clone().unwrap());
                    loop {
                        let head: Vec<String> = r.by_ref().lines().map_while(Result::ok).take_while(|l| !l.is_empty()).collect();
                        let Some(path) = head.first().and_then(|l| l.split(' ').nth(1)) else { return };
                        let length = head.iter().find_map(|l| l.to_lowercase().strip_prefix("content-length: ").map(str::to_owned)).unwrap();
                        r.read_exact(&mut vec![0; length.parse().unwrap()]).unwrap();
                        to.lock().unwrap().push(path.to_owned());
                        s.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n").unwrap();
                    }
                });
            }
        });
        (config, paths)
    }

    #[tokio::test]
    async fn only_an_invocation_operates_the_app() {
        let app = App::new("hello").on_operation("echo", |_, v| async move { Ok(v) });
        let sdk = aws_config::SdkConfig::builder().behavior_version(aws_config::BehaviorVersion::latest()).region(aws_config::Region::new("eu-west-1")).build();
        let ctx = Ctx::new(std::sync::Arc::new(crate::platform::AwsPlatform::new(&sdk, Bindings::default())));
        let event = json!({ "rondine": "operate", "operation": { "name": "echo", "input": 7 } });
        match invoke(&app, &ctx, &Bindings::default(), None, event.clone()).await.unwrap() {
            lambda_runtime::FunctionResponse::BufferedResponse(v) => assert_eq!(v, json!({ "ok": 7 })),
            _ => panic!("a stream"),
        }
        // what a request to the function URL carries is in its body, never at the top
        let request = json!({ "requestContext": { "http": { "method": "POST" } }, "rawPath": rondine::operate::ROUTE, "body": event.to_string() });
        assert_eq!(http(&app, &ctx, super::request(&request)).await["statusCode"], 404);
    }

    #[tokio::test]
    async fn an_app_with_a_domain_only_answers_its_front() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            for s in listener.incoming() {
                let mut s = s.unwrap();
                let _ = s.read(&mut [0; 8192]);
                let body = r#"{"SecretString":"right"}"#;
                let _ = write!(s, "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
            }
        });
        let sdk = aws_config::SdkConfig::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new("eu-west-1"))
            .credentials_provider(aws_credential_types::provider::SharedCredentialsProvider::new(aws_credential_types::Credentials::new("a", "b", None, None, "test")))
            .endpoint_url(endpoint)
            .build();
        let app = App::new("shop").var_or(rondine::front::REQUIRED_VAR, "1");
        let mut bindings = Bindings::default();
        bindings.secrets.insert(rondine::front::SECRET.into(), "s".into());
        let ctx = Ctx::new(std::sync::Arc::new(crate::platform::AwsPlatform::new(&sdk, bindings).with_var_defaults(&app)));
        let ask = |header: Option<&'static str>, call: bool| {
            let mut e = json!({ "requestContext": { "http": { "method": "GET" } }, "rawPath": "/nothing", "headers": {} });
            if let Some(h) = header {
                e["headers"][rondine::front::HEADER] = json!(h);
            }
            if call {
                e["rondine"] = json!("call");
            }
            let (app, ctx) = (&app, &ctx);
            async move {
                match invoke(app, ctx, &Bindings::default(), None, e).await.unwrap() {
                    lambda_runtime::FunctionResponse::BufferedResponse(v) => v["statusCode"].as_u64().unwrap() as u16,
                    lambda_runtime::FunctionResponse::StreamingResponse(s) => s.metadata_prelude.status_code.as_u16(),
                }
            }
        };
        assert_eq!((ask(None, false).await, ask(Some("wrong"), false).await), (403, 403));
        assert_eq!(ask(Some("right"), false).await, 404, "it reaches the app");
        let probe = json!({ "requestContext": { "http": { "method": "GET" } }, "rawPath": rondine::front::PROBE, "headers": { (rondine::front::HEADER): "right" } });
        let mut probe = super::request(&probe);
        assert_eq!(rondine::front::refuse(&ctx, &mut probe).await.unwrap().status.as_u16(), 204);
        assert_eq!(ask(None, true).await, 404, "IAM has checked another app that calls this one");
    }

    #[tokio::test]
    async fn telemetry_is_sent_before_the_answer() {
        let (config, paths) = telemetry_service();
        let hello = rondine::app::EndpointDef::new(Method::GET, "/hello", "hello", |_, _| Box::pin(async { rondine::http::RawResponse::new(rondine::http::StatusCode::OK) }));
        let app = App::new("hello").endpoints(vec![hello]).var_or(rondine::otel::OTLP_VAR, config.leak());
        let sdk = aws_config::SdkConfig::builder().behavior_version(aws_config::BehaviorVersion::latest()).region(aws_config::Region::new("eu-west-1")).build();
        let ctx = Ctx::new(std::sync::Arc::new(crate::platform::AwsPlatform::new(&sdk, Bindings::default()).with_var_defaults(&app)));
        let request = json!({ "requestContext": { "http": { "method": "GET" } }, "rawPath": "/hello" });
        let mut call = request.clone();
        call["rondine"] = "call".into();
        for event in [request, call] {
            assert!(invoke(&app, &ctx, &Bindings::default(), None, event).await.is_ok());
            let mut got = std::mem::take(&mut *paths.lock().unwrap());
            got.sort();
            assert_eq!(got, ["/v1/logs", "/v1/metrics", "/v1/traces"]);
        }
    }

    #[test]
    fn arns() {
        assert_eq!(
            table_from_arn("arn:aws:dynamodb:eu-west-1:123:table/orders-prod-orders/stream/2026-12-25T00:00:00.000"),
            Some("orders-prod-orders")
        );
    }
}

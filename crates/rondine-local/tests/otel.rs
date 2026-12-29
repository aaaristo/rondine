//! What a service that takes OpenTelemetry's protocol gets, read with the official types.

use opentelemetry_proto::tonic::collector::{
    logs::v1::ExportLogsServiceRequest, metrics::v1::ExportMetricsServiceRequest, trace::v1::ExportTraceServiceRequest,
};
use opentelemetry_proto::tonic::common::v1::{any_value::Value as Any, KeyValue};
use opentelemetry_proto::tonic::{logs::v1::LogRecord, metrics::v1::metric::Data, trace::v1::Span};
use prost::Message as _;
use rondine::log::Line;
use rondine::prelude::*;
use rondine_local::LocalRuntime;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "orders", partition_key = id)]
struct Order {
    id: String,
    note: String,
}

#[derive(Message, Serialize, Deserialize)]
#[message(queue = "invoices", max_attempts = 1)]
struct Invoice {
    id: String,
}

#[endpoint(POST "/orders/{id}")]
async fn add(ctx: Ctx, Path(id): Path<String>) -> Result<NoContent> {
    ctx.table::<Order>().put(&Order { id: id.clone(), note: "c0ntents".into() }).await?;
    ctx.send(Invoice { id: id.clone() }).await?;
    info!(ctx, "order added", order = id, cents = 1250, share = 0.5, paid = true, lines = vec![1, 2]);
    Ok(NoContent)
}

#[endpoint(GET "/numbers")]
async fn numbers(ctx: Ctx) -> RawResponse {
    let mut res = RawResponse::new(StatusCode::OK);
    res.body = Body::stream(futures::stream::once(async move {
        info!(ctx, "streaming");
        Ok::<_, Error>(Bytes::from_static(b"1"))
    }));
    res
}

#[on_message]
async fn invoice(_: Ctx, _: Invoice) -> Result<()> {
    Err(Error::unavailable("printer is off"))
}

#[on_change(Order)]
async fn index(_: Ctx, _: Change<Order>) -> Result<()> {
    Ok(())
}

#[on_change(Order)]
async fn count(_: Ctx, _: Change<Order>) -> Result<()> {
    Ok(())
}

fn app() -> App {
    App::new("shop").endpoints(endpoints![add, numbers]).tables(tables![Order]).on_message(invoice).on_change(index).on_change(count)
}

type Received = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

/// Answers every request with `status` and keeps it: head and body.
async fn service(status: u16) -> (String, Received) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let received = Received::default();
    let to = received.clone();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            let to = to.clone();
            tokio::spawn(async move {
                let mut data = Vec::new();
                loop {
                    let end = loop {
                        if let Some(i) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                            break i + 4;
                        }
                        if s.read_buf(&mut data).await.unwrap_or(0) == 0 {
                            return;
                        }
                    };
                    let head = String::from_utf8_lossy(&data[..end]).to_lowercase();
                    let length: usize = head.lines().find_map(|l| l.strip_prefix("content-length: ")).unwrap().parse().unwrap();
                    while data.len() < end + length {
                        s.read_buf(&mut data).await.unwrap();
                    }
                    to.lock().unwrap().push((head, data[end..end + length].to_vec()));
                    data.drain(..end + length);
                    s.write_all(format!("HTTP/1.1 {status} X\r\ncontent-length: 0\r\n\r\n").as_bytes()).await.unwrap();
                }
            });
        }
    });
    (url, received)
}

fn runtime(url: &str, vars: &[(&str, &str)]) -> (LocalRuntime, Arc<Mutex<Vec<Line>>>) {
    let config = rondine::otel::Config { endpoint: url.into(), environment: "test".into(), ..Default::default() }.header("x-team", "a").header_secret("api-key", "KEY");
    let lines: Arc<Mutex<Vec<Line>>> = Default::default();
    let to = lines.clone();
    let mut rt = LocalRuntime::builder(app())
        .in_memory()
        .on_log(move |l: &Line| to.lock().unwrap().push(l.clone()))
        .secret("KEY", "k3y")
        .var(rondine::otel::OTLP_VAR, serde_json::to_string(&config).unwrap());
    for (k, v) in vars {
        rt = rt.var(*k, *v);
    }
    (rt.build().unwrap(), lines)
}

fn values(all: &[KeyValue]) -> Attributes {
    all.iter()
        .map(|kv| {
            let v = match kv.value.clone().unwrap().value.unwrap() {
                Any::StringValue(s) => format!("{s:?}"),
                Any::IntValue(i) => i.to_string(),
                Any::DoubleValue(d) => format!("{d}f"),
                Any::BoolValue(b) => b.to_string(),
                v => panic!("{v:?}"),
            };
            (kv.key.clone(), v)
        })
        .collect()
}

type Attributes = BTreeMap<String, String>;

#[derive(Default)]
struct Got {
    logs: Vec<LogRecord>,
    spans: Vec<Span>,
    /// Metric → attributes and number of measurements.
    metrics: BTreeMap<String, Vec<(Attributes, u64)>>,
}

fn read(received: &Received) -> Got {
    let mut got = Got::default();
    for (head, body) in received.lock().unwrap().drain(..) {
        assert!(head.contains("api-key: k3y\r\n") && head.contains("x-team: a\r\n") && head.contains("content-type: application/x-protobuf\r\n"), "{head}");
        let resource = match head.split(' ').nth(1).unwrap() {
            "/v1/logs" => {
                let r = ExportLogsServiceRequest::decode(&body[..]).unwrap().resource_logs.remove(0);
                got.logs.extend(r.scope_logs.into_iter().flat_map(|s| s.log_records));
                r.resource
            }
            "/v1/traces" => {
                let r = ExportTraceServiceRequest::decode(&body[..]).unwrap().resource_spans.remove(0);
                got.spans.extend(r.scope_spans.into_iter().flat_map(|s| s.spans));
                r.resource
            }
            "/v1/metrics" => {
                let r = ExportMetricsServiceRequest::decode(&body[..]).unwrap().resource_metrics.remove(0);
                for m in r.scope_metrics.into_iter().flat_map(|s| s.metrics) {
                    let Some(Data::Histogram(h)) = m.data else { panic!("{:?}", m.data) };
                    assert_eq!((h.aggregation_temporality, m.unit.as_str()), (1, "s"));
                    for p in h.data_points {
                        assert_eq!((p.bucket_counts.len(), p.bucket_counts.iter().sum::<u64>()), (p.explicit_bounds.len() + 1, p.count));
                        assert!(p.start_time_unix_nano < p.time_unix_nano && p.min <= p.max && p.sum >= p.max);
                        got.metrics.entry(m.name.clone()).or_default().push((values(&p.attributes), p.count));
                    }
                }
                r.resource
            }
            path => panic!("{path}"),
        };
        let about = values(&resource.unwrap().attributes);
        assert_eq!((&*about["service.name"], &*about["deployment.environment.name"]), ("\"shop\"", "\"test\""));
    }
    got
}

#[tokio::test]
async fn everything_arrives() {
    let (url, received) = service(200).await;
    let (rt, _) = runtime(&url, &[]);
    for id in ["4711", "4712"] {
        assert_eq!(rt.call(RawRequest::new(Method::POST, &format!("/orders/{id}"))).await.status, 204);
    }
    rt.call(RawRequest::new(Method::GET, "/wp-login.php")).await;
    rt.drain().await.unwrap();
    rt.flush_telemetry().await;
    let got = read(&received);

    let body = |l: &LogRecord| match l.body.clone().unwrap().value.unwrap() {
        Any::StringValue(s) => s,
        v => panic!("{v:?}"),
    };
    let own = got.logs.iter().find(|l| body(l) == "order added").unwrap();
    assert_eq!((own.severity_number, own.severity_text.as_str()), (9, "INFO"));
    let fields = values(&own.attributes);
    let expected = [("cents", "1250"), ("lines", "\"[1,2]\""), ("order", "\"4711\""), ("paid", "true"), ("share", "0.5f")];
    assert_eq!(fields, expected.into_iter().map(|(k, v)| (k.to_owned(), v.to_owned())).collect());
    assert!(got.logs.iter().any(|l| body(l) == "POST /orders/{id}") && got.logs.iter().any(|l| body(l) == "message invoices" && l.severity_number == 17));

    // the request, below it what it did, and what it caused
    let request = got.spans.iter().find(|s| s.name == "POST /orders/{id}").unwrap();
    assert_eq!((request.kind, request.parent_span_id.len(), &request.trace_id, &request.span_id), (2, 0, &own.trace_id, &own.span_id));
    assert_eq!(values(&request.attributes)["http.response.status_code"], "204");
    let below: Vec<&Span> = got.spans.iter().filter(|s| s.parent_span_id == request.span_id).collect();
    let mut names: Vec<&str> = below.iter().map(|s| s.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["change count", "change index", "message invoices", "queue send invoices", "table put orders"]);
    assert!(below.iter().all(|s| s.trace_id == request.trace_id && s.end_time_unix_nano >= s.start_time_unix_nano));
    let failed = below.iter().find(|s| s.name == "message invoices").unwrap();
    assert_eq!((failed.kind, failed.status.clone().unwrap().code), (5, 2));
    assert!(failed.status.clone().unwrap().message.contains("printer is off"));
    let ids: std::collections::BTreeSet<_> = got.spans.iter().map(|s| &s.span_id).collect();
    assert_eq!(ids.len(), got.spans.len(), "every span has its own ID");
    assert!(!got.spans.iter().any(|s| s.name.starts_with("GET")), "unknown paths are noise");

    let http = &got.metrics["http.server.request.duration"];
    assert_eq!((http.len(), http[0].1, &*http[0].0["http.route"]), (1, 2, "\"/orders/{id}\""));
    assert_eq!(got.metrics["messaging.process.duration"][0].0["error.type"], "\"Unavailable\"");
    assert_eq!(got.metrics["rondine.change.duration"].len(), 2);

    rt.flush_telemetry().await;
    assert!(received.lock().unwrap().is_empty(), "sent once, and nothing if nothing happened");
}

#[tokio::test]
async fn contents_and_keys_stay_here() {
    let (url, received) = service(200).await;
    let (rt, lines) = runtime(&url, &[(rondine::watch::PAYLOADS_VAR, "9999-12-31T00:00:00Z")]);
    rt.call(RawRequest::new(Method::POST, "/orders/4711")).await;
    rt.drain().await.unwrap();
    rt.flush_telemetry().await;
    assert!(lines.lock().unwrap().iter().any(|l| l.json().contains("c0ntents")), "they are in the cloud's own log");
    for (head, body) in received.lock().unwrap().iter() {
        assert!(!String::from_utf8_lossy(body).contains("c0ntents"), "{head}");
        let traces = head.contains("/v1/traces");
        assert!(!traces || !String::from_utf8_lossy(body).contains("4711"), "keys are not in traces");
    }
    assert!(!read(&received).logs.is_empty());
}

#[tokio::test]
async fn a_stream_sends_with_its_end() {
    let (url, received) = service(200).await;
    let (rt, _) = runtime(&url, &[]);
    let app = app();
    let res = app.handle_http(rt.ctx(), RawRequest::new(Method::GET, "/numbers")).await;
    let res = app.flush_with(rt.ctx(), res).await;
    assert!(received.lock().unwrap().is_empty());
    assert_eq!(res.body.collect().await.unwrap(), "1");
    assert_eq!(read(&received).logs.len(), 2);
}

#[tokio::test]
async fn a_service_that_fails_is_left_alone() {
    for (url, why) in [(service(403).await.0, "HTTP 403"), ("http://127.0.0.1:9".to_owned(), "could not be reached")] {
        let (rt, lines) = runtime(&url, &[]);
        for _ in 0..3 {
            assert_eq!(rt.call(RawRequest::new(Method::POST, "/orders/1")).await.status, 204);
            rt.flush_telemetry().await;
        }
        let warned: Vec<String> = lines.lock().unwrap().iter().filter(|l| l.message.starts_with("telemetry was not sent")).map(Line::text).collect();
        assert_eq!(warned.len(), 3, "one per signal, not per request: {warned:?}");
        assert!(warned.iter().all(|w| w.contains(why) && !w.contains("k3y")), "{warned:?}");
    }
}

/// Against a real OpenTelemetry Collector, if `RONDINE_TEST_OTLP` has its address.
#[tokio::test]
async fn a_collector_accepts_it() {
    let Ok(url) = std::env::var("RONDINE_TEST_OTLP") else { return };
    let (rt, lines) = runtime(&url, &[]);
    rt.call(RawRequest::new(Method::POST, "/orders/1")).await;
    rt.drain().await.unwrap();
    rt.flush_telemetry().await;
    let warned: Vec<String> = lines.lock().unwrap().iter().filter(|l| l.message.starts_with("telemetry")).map(Line::text).collect();
    assert!(warned.is_empty(), "{warned:?}");
}

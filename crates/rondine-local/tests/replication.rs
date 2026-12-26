//! Two local regions in one test process, replicating over HTTP.

use rondine::prelude::*;
use rondine_local::{LocalRuntime, Peer};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "things", partition_key = id)]
struct Thing {
    id: String,
    value: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "scratch", partition_key = id, replicate = none)]
struct Scratch {
    id: String,
}

#[derive(Bucket)]
#[bucket(name = "files", replicate = true)]
struct Files;

#[derive(Bucket)]
#[bucket(name = "private-files")]
struct PrivateFiles;

fn app() -> App {
    App::new("repl").tables(tables![Thing, Scratch]).bucket::<Files>().bucket::<PrivateFiles>()
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

async fn eventually<F, Fut>(what: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..100 {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for: {what}");
}

#[tokio::test(flavor = "multi_thread")]
async fn two_regions_replicate_both_ways() {
    let (pa, pb) = (free_port(), free_port());
    let peer = |region: &str, port: u16| Peer { region: region.into(), url: format!("http://127.0.0.1:{port}") };
    let a = LocalRuntime::builder(app()).region("a").peers(vec![peer("b", pb)]).replication_token("t").build().unwrap();
    let b = LocalRuntime::builder(app()).region("b").peers(vec![peer("a", pa)]).replication_token("t").build().unwrap();
    for (rt, port) in [(a.clone(), pa), (b.clone(), pb)] {
        tokio::spawn(async move { rt.serve(([127, 0, 0, 1], port).into()).await });
    }

    let key = Thing::key(&"x".to_owned());
    a.ctx().table::<Thing>().put(&Thing { id: "x".into(), value: 1 }).await.unwrap();
    a.ctx().table::<Scratch>().put(&Scratch { id: "x".into() }).await.unwrap();
    a.ctx().bucket::<Files>().put("f.txt", "shared").await.unwrap();
    a.ctx().bucket::<PrivateFiles>().put("p.txt", "mine").await.unwrap();

    let tb = b.ctx().table::<Thing>();
    eventually("A's write reaches B", || {
        let (tb, key) = (tb.clone(), key.clone());
        async move { tb.get(&key).await.unwrap().is_some_and(|d| d.value == 1) }
    })
    .await;
    let doc = tb.get(&key).await.unwrap().unwrap();
    assert_eq!(doc.meta().origin, "a", "the replicated write keeps its origin");

    eventually("A's shared blob reaches B", || {
        let ctx = b.ctx().clone();
        async move { ctx.bucket::<Files>().try_get("f.txt").await.unwrap().is_some() }
    })
    .await;

    // B updates; A gets the newer version, and nothing echoes back to B
    tb.update(&key, |t| t.value = 2).await.unwrap();
    let ta = a.ctx().table::<Thing>();
    eventually("B's update reaches A", || {
        let (ta, key) = (ta.clone(), key.clone());
        async move { ta.get(&key).await.unwrap().is_some_and(|d| d.value == 2) }
    })
    .await;

    // a replicated delete
    ta.delete(&key).await.unwrap();
    eventually("A's delete reaches B", || {
        let (tb, key) = (tb.clone(), key.clone());
        async move { tb.get(&key).await.unwrap().is_none() }
    })
    .await;

    // `replicate = none` tables and non-replicated buckets stay in their region
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(b.ctx().table::<Scratch>().get(&Scratch::key(&"x".to_owned())).await.unwrap().is_none());
    assert!(b.ctx().bucket::<PrivateFiles>().try_get("p.txt").await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn replication_endpoint_requires_the_token() {
    let port = free_port();
    let rt = LocalRuntime::builder(app()).region("a").replication_token("secret").build().unwrap();
    let srv = rt.clone();
    tokio::spawn(async move { srv.serve(([127, 0, 0, 1], port).into()).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let res = rt.call(RawRequest::post("/_rondine/replicate")).await;
    // in-process calls go to the app router, which has no such route
    assert_eq!(res.status, StatusCode::NOT_FOUND);

    let body = r#"{"writes":[]}"#;
    let raw = format!(
        "POST /_rondine/replicate HTTP/1.1\r\nhost: x\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let resp = send_raw(port, &raw).await;
    assert!(resp.starts_with("HTTP/1.1 403"), "{resp}");
    let raw = raw.replace("host: x\r\n", "host: x\r\nauthorization: Bearer secret\r\n");
    let resp = send_raw(port, &raw).await;
    assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
}

async fn send_raw(port: u16, req: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn presigned_upload_is_replayed_as_is() {
    let port = free_port();
    let rt = LocalRuntime::builder(app()).region("a").build().unwrap();
    let srv = rt.clone();
    tokio::spawn(async move { srv.serve(([127, 0, 0, 1], port).into()).await });
    tokio::time::sleep(Duration::from_millis(200)).await;

    let req = rt.ctx().bucket::<Files>().presign_put("up/hello.txt", 5.minutes()).await.unwrap();
    assert_eq!(req.method, "PUT");
    // a client replays method, URL and headers without knowing the provider
    let url = req.url.strip_prefix(&format!("http://127.0.0.1:{port}")).expect("local URL");
    let mut headers = String::new();
    for (k, v) in &req.headers {
        headers += &format!("{k}: {v}\r\n");
    }
    let body = "uploaded directly";
    let raw = format!(
        "{} {url} HTTP/1.1\r\nhost: x\r\n{headers}content-type: text/plain\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        req.method,
        body.len()
    );
    let resp = send_raw(port, &raw).await;
    assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
    let blob = rt.ctx().bucket::<Files>().get("up/hello.txt").await.unwrap();
    assert_eq!(&blob.bytes[..], body.as_bytes());
    assert_eq!(blob.content_type.as_deref(), Some("text/plain"));
}

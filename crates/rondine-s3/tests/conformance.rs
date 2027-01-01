//! The conformance checks for files, and [`rondine_s3::check`], against real servers. Each is skipped without its address:
//!
//! ```sh
//! docker run -d -p 8333:8333 -e AWS_ACCESS_KEY_ID=rondine -e AWS_SECRET_ACCESS_KEY=rondine-secret \
//!   chrislusf/seaweedfs:4.60 server -s3 -dir=/data -volume.max=500 -master.volumeSizeLimitMB=64
//! docker run -d -p 9000:9000 -e RUSTFS_ACCESS_KEY=rondine -e RUSTFS_SECRET_KEY=rondine-secret rustfs/rustfs:1.1.0
//! RONDINE_TEST_SEAWEEDFS=http://localhost:8333 RONDINE_TEST_RUSTFS=http://localhost:9000 cargo test -p rondine-s3
//! ```
//!
//! The suite of `rondine-aws` does the same with LocalStack.

use rondine::arrivals::{message, QUEUE};
use rondine::blob::BlobStore;
use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::queue::{QueueStore, RawMessage};
use rondine::store::DocStore;
use rondine::upload::UploadAt;
use rondine::{App, BlobRef, BoxFuture, Ctx, ErrorKind, Platform, Result, Timestamp};
use rondine_conformance::Harness;
use rondine_local::LocalRuntime;
use rondine_s3::check::{check, Need};
use rondine_s3::{buckets, S3BlobStore, Storage};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The local platform, but with its files in S3.
struct WithS3 {
    local: Ctx,
    blobs: Arc<S3BlobStore>,
}

impl Platform for WithS3 {
    fn docs(&self) -> Arc<dyn DocStore> {
        self.local.platform().docs()
    }
    fn blobs(&self) -> Arc<dyn BlobStore> {
        self.blobs.clone()
    }
    fn queues(&self) -> Arc<dyn QueueStore> {
        self.local.platform().queues()
    }
    fn region(&self) -> &str {
        self.local.platform().region()
    }
    fn target(&self) -> &str {
        "s3"
    }
    fn now(&self) -> Timestamp {
        self.local.now()
    }
    fn random_u128(&self) -> u128 {
        self.local.platform().random_u128()
    }
    fn sleep(&self, d: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(d))
    }
    fn var(&self, name: &str) -> Option<String> {
        self.local.platform().var(name)
    }
    fn secret<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<String>> {
        self.local.platform().secret(name)
    }
    fn fetch(&self, req: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
        self.local.platform().fetch(req)
    }
}

struct Server {
    app: App,
    ctx: Ctx,
    /// New files the app hasn't heard about.
    arrived: Mutex<Vec<BlobRef>>,
    /// Holds the data of `ctx`.
    _local: LocalRuntime,
}

#[async_trait::async_trait]
impl Harness for Server {
    fn ctx(&self) -> Ctx {
        self.ctx.clone()
    }
    async fn drain(&self) -> Result<()> {
        let files = std::mem::take(&mut *self.arrived.lock().unwrap());
        for file in files {
            let message = RawMessage { queue: QUEUE.into(), id: file.key.clone(), body: message(&[file]), attempt: 1 };
            self.app.handle_message(&self.ctx, message).await?;
        }
        Ok(())
    }
    async fn tick(&self, _: &str) -> Result<()> {
        unreachable!("no check for files uses schedules")
    }
    fn advance(&self, _: Duration) -> bool {
        false
    }
    /// These servers report nothing by themselves. The target that uses them has to find new files.
    async fn uploaded(&self, bucket: &str, key: &str, _: u64) -> Result<()> {
        self.arrived.lock().unwrap().push(BlobRef { bucket: bucket.to_owned(), key: key.to_owned() });
        Ok(())
    }
    /// Only says that links can be followed.
    fn fetch_url(&self) -> Option<String> {
        Some(String::new())
    }
}

fn random(what: &str) -> String {
    let mut b = [0u8; 6];
    getrandom::getrandom(&mut b).unwrap();
    format!("rn-{what}-{}", b.iter().map(|x| format!("{x:02x}")).collect::<String>())
}

fn storage(var: &str) -> Option<Storage> {
    let Ok(endpoint) = std::env::var(var) else {
        eprintln!("skipped: set {var} to the address of the server to run");
        return None;
    };
    Some(Storage::new(endpoint, "us-east-1", "rondine", "rondine-secret"))
}

async fn conformance(storage: Storage) {
    let client = storage.client();
    let report = rondine_conformance::run_only("blobs_", |app: App| {
        let client = client.clone();
        async move {
            let mut names = HashMap::new();
            for b in app.bucket_descriptors() {
                let name = random(b.name);
                buckets::create(&client, &name).await.expect("create a bucket");
                names.insert(b.name.to_owned(), name);
            }
            let local = LocalRuntime::in_memory(rondine_conformance::app()).expect("valid app");
            let ctx = Ctx::new(Arc::new(WithS3 { local: local.ctx().clone(), blobs: Arc::new(S3BlobStore::new(client, Arc::new(names))) }));
            Server { app, ctx, arrived: Mutex::default(), _local: local }
        }
    })
    .await;
    report.assert_all_passed();
    assert!(report.passed.len() >= 5 && report.skipped.is_empty(), "{report:?}");
}

/// Everything a server can't do, or does differently than we believe, is listed in `missing`.
async fn can_do(storage: Storage, missing: &[Need]) {
    let found = check(&storage.client(), "rn-check").await.expect("a bucket to try it in");
    eprintln!("{found:#?}");
    assert!(found.left.is_none(), "{found:#?}");
    assert_eq!(found.needs.iter().filter(|(_, r)| r.is_err()).map(|(n, _)| *n).collect::<Vec<_>>(), missing, "{found:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn seaweedfs_conformance() {
    let Some(s) = storage("RONDINE_TEST_SEAWEEDFS") else { return };
    conformance(s).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn seaweedfs_can_do_everything() {
    let Some(s) = storage("RONDINE_TEST_SEAWEEDFS") else { return };
    can_do(s, &[]).await;
}

/// The one that `rondine cluster up` installs, through the gateway: `RONDINE_TEST_FILES` is its address, and
/// `RONDINE_TEST_FILES_KEY` is `<access key>:<secret key>`.
fn in_cluster() -> Option<Storage> {
    let s = storage("RONDINE_TEST_FILES")?;
    let key = std::env::var("RONDINE_TEST_FILES_KEY").expect("RONDINE_TEST_FILES_KEY");
    let (access, secret) = key.split_once(':').expect("<access key>:<secret key>");
    Some(Storage::new(s.endpoint, s.region, access, secret))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a cluster made by `rondine cluster up`"]
async fn in_cluster_conformance() {
    let Some(s) = in_cluster() else { return };
    conformance(s).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a cluster made by `rondine cluster up`"]
async fn in_cluster_can_do_everything() {
    let Some(s) = in_cluster() else { return };
    can_do(s, &[]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rustfs_conformance() {
    let Some(s) = storage("RONDINE_TEST_RUSTFS") else { return };
    conformance(s).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rustfs_can_do_everything() {
    let Some(s) = storage("RONDINE_TEST_RUSTFS") else { return };
    can_do(s, &[]).await;
}

/// A server in front of `to` that answers requests with one of `without` in their query like one that never heard of them.
async fn with_gaps(to: &str, without: &'static [&'static str]) -> String {
    use http_body_util::{BodyExt, Either, Full};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    let to = to.trim_start_matches("http://").trim_end_matches('/').to_owned();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = hyper_util::client::legacy::Client::builder(TokioExecutor::new()).set_host(false).build_http();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let (to, client) = (to.clone(), client.clone());
            let svc = hyper::service::service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
                let path = req.uri().path_and_query().unwrap().clone();
                let gap = path.query().is_some_and(|q| q.split('&').any(|p| without.contains(&p.split('=').next().unwrap())));
                // the signature covers the `Host` header, which stays
                *req.uri_mut() = format!("http://{to}{path}").parse().unwrap();
                let client = client.clone();
                let refuse = without.contains(&"refuse") && path.query().is_some_and(|q| q.starts_with("delete"));
                async move {
                    if refuse {
                        let body = "<DeleteResult><Error><Key>a</Key><Code>AccessDenied</Code><Message>no</Message></Error></DeleteResult>";
                        return Ok(hyper::Response::new(Either::Left(Full::new(bytes::Bytes::from(body)))));
                    }
                    if gap {
                        let body = "<Error><Code>NotImplemented</Code><Message>no</Message></Error>";
                        return hyper::Response::builder().status(501).body(Either::Left(Full::new(bytes::Bytes::from(body))));
                    }
                    Ok(client.request(req).await.expect("the real server").map(|b| Either::Right(b.boxed())))
                }
            });
            tokio::spawn(hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), svc));
        }
    });
    format!("http://{address}")
}

#[tokio::test(flavor = "multi_thread")]
async fn gaps_are_found() {
    let Some(mut s) = storage("RONDINE_TEST_RUSTFS") else { return };
    let real = s.endpoint.clone();
    for (without, missing) in [
        (&["cors", "lifecycle", "versioning"][..], &[Need::Cors, Need::UploadsExpire, Need::Backups][..]),
        (&["partNumber"], &[Need::Parts]),
        // not even the list of versions, which deleting a bucket looks at
        (&["versioning", "versions"], &[Need::Backups]),
        (&["X-Amz-Signature"], &[Need::Links, Need::Parts, Need::Cors]),
    ] {
        s.endpoint = with_gaps(&real, without).await;
        can_do(s.clone(), missing).await;
    }
}

/// What it found isn't lost when it can't clean up.
#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_that_is_left_is_named() {
    let Some(mut s) = storage("RONDINE_TEST_RUSTFS") else { return };
    let client = s.client();
    s.endpoint = with_gaps(&s.endpoint, &["delete"]).await;
    let found = check(&s.client(), "rn-left").await.unwrap();
    assert!(found.needs.iter().all(|(_, r)| r.is_ok()), "{found:#?}");
    let (name, _) = found.left.expect("nothing could be deleted");
    assert!(name.starts_with("rn-left-"), "{name}");
    buckets::delete(&client, &name).await.expect("it is there");
}

/// The key may create buckets, but not delete files.
#[tokio::test(flavor = "multi_thread")]
async fn files_that_cannot_be_deleted_are_an_error() {
    let Some(mut s) = storage("RONDINE_TEST_RUSTFS") else { return };
    let (client, name) = (s.client(), random("keeps"));
    buckets::create(&client, &name).await.unwrap();
    let store = S3BlobStore::new(client.clone(), Arc::new(HashMap::from([("files".to_owned(), name.clone())])));
    store.put("files", "a", "x".into(), None).await.unwrap();
    s.endpoint = with_gaps(&s.endpoint, &["refuse"]).await;
    let without_rights = s.client();
    let done = tokio::time::timeout(std::time::Duration::from_secs(20), buckets::delete(&without_rights, &name)).await;
    let e = done.expect("it goes on forever").unwrap_err();
    assert!(e.message().contains("AccessDenied"), "{e}");
    buckets::delete(&client, &name).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_check_that_cannot_start_leaves_no_bucket() {
    let Some(mut s) = storage("RONDINE_TEST_RUSTFS") else { return };
    let client = s.client();
    s.endpoint = with_gaps(&s.endpoint, &["list-type"]).await;
    check(&s.client(), "rn-unlisted").await.unwrap_err();
    let all = client.list_buckets().send().await.unwrap();
    assert!(!all.buckets().iter().any(|b| b.name().unwrap().starts_with("rn-unlisted")), "{all:?}");
}

/// Somebody else's bucket, with the name the check was given.
#[tokio::test(flavor = "multi_thread")]
async fn the_check_leaves_other_buckets_alone() {
    let Some(s) = storage("RONDINE_TEST_RUSTFS") else { return };
    let (client, name) = (s.client(), random("mine"));
    buckets::create(&client, &name).await.unwrap();
    let store = S3BlobStore::new(client.clone(), Arc::new(HashMap::from([("files".to_owned(), name.clone())])));
    store.put("files", "precious.txt", "x".into(), None).await.unwrap();
    check(&client, &name).await.unwrap();
    assert!(store.get("files", "precious.txt").await.unwrap().is_some());
    buckets::delete(&client, &name).await.unwrap();
}

async fn unfinished(storage: Storage) {
    let (client, name) = (storage.client(), random("old"));
    buckets::create(&client, &name).await.unwrap();
    let store = S3BlobStore::new(client.clone(), Arc::new(HashMap::from([("files".to_owned(), name.clone())])));
    let mut ids = Vec::new();
    for key in ["a", "b c"] {
        let id = store.create_upload("files", key, None).await.unwrap();
        store.put_part(UploadAt { bucket: "files", key, id: &id }, 1, "x".into()).await.unwrap();
        ids.push((key, id));
    }
    assert_eq!(store.abort_unfinished("files", Duration::from_secs(3600)).await.unwrap(), 0, "they have just started");
    // the server's clock has whole seconds
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(store.abort_unfinished("files", Duration::ZERO).await.unwrap(), 2);
    for (key, id) in &ids {
        let e = store.parts(UploadAt { bucket: "files", key, id }).await.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::NotFound, "{e}");
    }
    buckets::delete(&client, &name).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn seaweedfs_unfinished_uploads() {
    let Some(s) = storage("RONDINE_TEST_SEAWEEDFS") else { return };
    unfinished(s).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rustfs_unfinished_uploads() {
    let Some(s) = storage("RONDINE_TEST_RUSTFS") else { return };
    unfinished(s).await;
}

#[test]
fn keys_stay_out_of_logs() {
    assert!(!format!("{:?}", Storage::new("https://s3.example.com", "eu", "AKID", "s3cret")).contains("s3cret"));
}

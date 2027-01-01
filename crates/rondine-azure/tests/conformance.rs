//! The conformance suite against emulators. Run with `RONDINE_TEST_AZURE_EMULATORS=1`
//! and these containers (default endpoints shown; override with the variables in brackets):
//!
//! ```sh
//! docker run -d --name rn-cosmos -p 8081:8081 mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-preview
//!     # [RONDINE_TEST_COSMOS=http://localhost:8081]
//! docker run -d --name rn-azurite -p 10000:10000 -p 10001:10001 mcr.microsoft.com/azure-storage/azurite \
//!     azurite --blobHost 0.0.0.0 --queueHost 0.0.0.0 --skipApiVersionCheck --loose
//!     # [RONDINE_TEST_AZURITE_BLOB=http://127.0.0.1:10000/devstoreaccount1]
//!     # [RONDINE_TEST_AZURITE_QUEUE=http://127.0.0.1:10001/devstoreaccount1]
//! docker run -d --name rn-vault -p 8443:8443 -p 8080:8080 nagyesta/lowkey-vault:2.7.1
//!     # [RONDINE_TEST_LOWKEY=https://localhost:8443]
//!     # [RONDINE_TEST_LOWKEY_TOKEN=http://localhost:8080/metadata/identity/oauth2/token]
//!     # (if 8080 is taken, publish it elsewhere, e.g. `-p 8091:8080`, and point the variable there)
//! ```
//!
//! Key Vault has no official emulator; Lowkey Vault implements its REST API (self-signed TLS,
//! accepted by this test only) and a managed-identity token endpoint, so secrets go through the
//! same Key Vault client and token code as in production. Set `RONDINE_TEST_LOWKEY=off` to use
//! fixed in-memory secret values instead.
//!
//! Without `RONDINE_TEST_AZURE_EMULATORS` the tests are skipped. They never contact Azure.

mod common;

use async_trait::async_trait;
use rondine::blob::{ByteRange, PresignMethod};
use rondine::store::DocStore;
use rondine::schedule::Tick;
use rondine::{App, Ctx, Entity, Platform, Result};
use rondine_azure::auth::{Credential, ManagedIdentity};
use rondine_azure::cosmos::{Cosmos, CosmosAuth};
use rondine_azure::handler::Handler;
use rondine_azure::keyvault::{secret_url, KeyVault};
use rondine_azure::pump::Pump;
use rondine_azure::queues::{poison_queue, Queues};
use rondine_azure::storage::{Storage, StorageAuth};
use rondine_azure::{env_key, AzurePlatform, Bindings, SecretSource};
use rondine::http::RawRequest;
use rondine_conformance::{Harness, HttpTrace};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// The emulators' well-known development keys (public, documented by Microsoft).
const COSMOS_KEY: &str = "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==";
const AZURITE_ACCOUNT: &str = "devstoreaccount1";
const AZURITE_KEY: &str = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

/// Checks the emulators cannot pass, with the reason. The test fails if one of them passes
/// (so the list stays honest) or if any other check fails.
// The change feed contract delivers the latest version of every changed document, which is
// what Cosmos DB's change feed provides; no known gaps remain.
const KNOWN_GAPS: &[(&str, &str)] = &[];

struct Env {
    cosmos: String,
    blob: String,
    queue: String,
    vault: Option<(String, String)>,
}

impl Env {
    fn from_env() -> Option<Self> {
        std::env::var("RONDINE_TEST_AZURE_EMULATORS").ok().filter(|v| v != "0")?;
        let var = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_owned());
        let vault = match std::env::var("RONDINE_TEST_LOWKEY").as_deref() {
            Ok("off") => None,
            other => Some((
                other.map(str::to_owned).unwrap_or_else(|_| "https://localhost:8443".into()),
                var("RONDINE_TEST_LOWKEY_TOKEN", "http://localhost:8080/metadata/identity/oauth2/token"),
            )),
        };
        Some(Env {
            cosmos: var("RONDINE_TEST_COSMOS", "http://localhost:8081"),
            blob: var("RONDINE_TEST_AZURITE_BLOB", "http://127.0.0.1:10000/devstoreaccount1"),
            queue: var("RONDINE_TEST_AZURITE_QUEUE", "http://127.0.0.1:10001/devstoreaccount1"),
            vault,
        })
    }
}

struct Azure {
    handler: Arc<Handler>,
    pump: Pump,
    /// Where [`outside_server`] is.
    outside: String,
}

#[async_trait]
impl Harness for Azure {
    fn cloud(&self) -> Option<rondine::app::Cloud> {
        Some(rondine::app::Cloud::Azure)
    }
    fn ctx(&self) -> Ctx {
        self.handler.ctx.clone()
    }
    async fn drain(&self) -> Result<()> {
        self.pump.drain().await
    }
    async fn tick(&self, schedule: &str) -> Result<()> {
        let ctx = &self.handler.ctx;
        self.handler.app.handle_tick(ctx, Tick::new(schedule.to_owned(), ctx.now())).await
    }
    fn advance(&self, _: Duration) -> bool {
        false // real clock
    }
    async fn uploaded(&self, bucket: &str, key: &str, size: u64) -> Result<()> {
        let container = self.handler.platform.bindings().bucket(bucket)?.to_owned();
        let event = serde_json::json!({
            "eventType": "Microsoft.Storage.BlobCreated",
            "subject": format!("/blobServices/default/containers/{container}/blobs/{key}"),
            "data": { "api": "PutBlob", "contentLength": size },
        });
        self.ctx().platform().queues().send(rondine::arrivals::QUEUE, event.to_string().into(), Duration::ZERO).await
    }
    fn fetch_url(&self) -> Option<String> {
        Some(format!("{}/hello", self.outside))
    }
    /// In process through the handler's router (the Functions host is not emulated).
    async fn http(&self, req: RawRequest) -> Option<Result<HttpTrace>> {
        let started = std::time::Instant::now();
        let res = self.handler.route(req).await;
        Some(rondine_conformance::trace(started, res).await)
    }
}

fn random_prefix() -> String {
    let mut b = [0u8; 4];
    getrandom::getrandom(&mut b).unwrap();
    format!("rn{}", b.iter().map(|x| format!("{x:02x}")).collect::<String>())
}

fn test_http() -> reqwest::Client {
    // Lowkey Vault serves a self-signed certificate; nothing else here uses TLS
    reqwest::Client::builder().tls_danger_accept_invalid_certs(true).build().unwrap()
}

async fn platform(env: &Env, app: &App, own_url: &str, outside: &str) -> AzurePlatform {
    let http = test_http();
    let prefix = random_prefix();
    let cosmos = Cosmos::new(http.clone(), &env.cosmos, CosmosAuth::key(COSMOS_KEY).unwrap());
    cosmos.ensure_database(&prefix).await.expect("create database");
    let storage = Storage::new(http.clone(), AZURITE_ACCOUNT, &env.blob, &env.queue, StorageAuth::key(AZURITE_KEY).unwrap());
    let queues = Queues::new(Arc::new(storage));
    let storage = Storage::new(http.clone(), AZURITE_ACCOUNT, &env.blob, &env.queue, StorageAuth::key(AZURITE_KEY).unwrap());

    let mut vars: Vec<(String, String)> = vec![
        ("RONDINE_REGION".into(), "azure-test".into()),
        ("RONDINE_COSMOS_ENDPOINT".into(), env.cosmos.clone()),
        ("RONDINE_COSMOS_DATABASE".into(), prefix.clone()),
        ("RONDINE_COSMOS_KEY".into(), COSMOS_KEY.into()),
        ("RONDINE_STORAGE_ACCOUNT".into(), AZURITE_ACCOUNT.into()),
        ("RONDINE_STORAGE_BLOB_ENDPOINT".into(), env.blob.clone()),
        ("RONDINE_STORAGE_QUEUE_ENDPOINT".into(), env.queue.clone()),
        ("RONDINE_STORAGE_KEY".into(), AZURITE_KEY.into()),
    ];
    for t in app.table_descriptors() {
        let container = format!("{prefix}-{}", t.name);
        cosmos.ensure_container(&prefix, &container).await.expect("create container");
        vars.push((format!("RONDINE_TABLE_{}", env_key(t.name)), container));
    }
    for b in app.bucket_descriptors() {
        let container = format!("{prefix}-{}", b.name);
        storage.ensure_container(&container).await.expect("create blob container");
        vars.push((format!("RONDINE_BUCKET_{}", env_key(b.name)), container));
    }
    for q in app.queue_descriptors() {
        let physical = format!("{prefix}-{}", q.name);
        queues.ensure(&physical).await.expect("create queue");
        queues.ensure(&poison_queue(&physical)).await.expect("create poison queue");
        vars.push((format!("RONDINE_QUEUE_{}", env_key(q.name)), physical));
    }
    // a Key Vault name has no underscores
    vars.push(("RONDINE_OWN_URL".into(), own_url.to_owned()));
    let mut stored = rondine_conformance::SECRETS.map(|(name, value)| (format!("{prefix}-{}", name.to_lowercase().replace('_', "-")), value)).to_vec();
    for ((name, _), (secret, _)) in rondine_conformance::SECRETS.iter().zip(&stored) {
        vars.push((format!("RONDINE_SECRET_{name}"), secret.clone()));
    }
    // what `rondine up` creates for an app with pieces of fan-outs
    stored.push(("rondine-piece-key".into(), "key-of-this-test"));

    let secrets = match &env.vault {
        Some((uri, token_endpoint)) => {
            vars.push(("RONDINE_KEYVAULT_URI".into(), uri.clone()));
            let credential: Credential = Arc::new(ManagedIdentity::new(http.clone(), token_endpoint, Some("test"), None));
            let kv = KeyVault::new(http.clone(), credential.clone());
            for (secret, value) in &stored {
                kv.set(&secret_url(uri, secret), value, &[]).await.expect("set secret");
            }
            SecretSource::Vault(kv)
        }
        None => SecretSource::Fixed(stored.iter().map(|(secret, value)| (secret.clone(), (*value).to_owned())).collect::<HashMap<_, _>>()),
    };
    let credential: Credential = Arc::new(rondine_azure::auth::StaticToken("unused".into()));
    // what the provisioner writes as app settings: every declared variable, defaults included
    let app_vars = app
        .var_descriptors()
        .iter()
        .filter_map(|v| Some((v.name.to_owned(), v.default_on(Some(rondine::app::Cloud::Azure))?.to_owned())))
        .chain([
            (rondine::cors::ALLOWED_ORIGINS_VAR.to_owned(), rondine_conformance::ALLOWED_ORIGIN.to_owned()),
            (rondine::sign_in::SIGN_IN_VAR.to_owned(), rondine_conformance::sign_in_setting(outside)),
        ])
        .collect();
    AzurePlatform::with_parts(http, Bindings::from_vars(vars), credential, secrets).expect("platform").with_vars(app_vars)
}

async fn harness(env: Arc<Env>, app: App, outside: String) -> Azure {
    let (front, address) = common::Front::start(1000).await;
    let platform = Arc::new(platform(&env, &app, &address, &outside).await);
    let handler = Arc::new(Handler::new(app, platform));
    let _ = front.handler.set(handler.clone());
    let pump = Pump::new(handler.clone());
    Azure { handler, pump, outside }
}

/// A local HTTP server that answers with [`rondine_conformance::outside`]. Returns its origin.
async fn outside_server() -> String {
    use http_body_util::Full;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| async move {
                    hyper::Response::builder()
                        .header("content-type", "application/json")
                        .body(Full::new(bytes::Bytes::from(rondine_conformance::outside(&format!("http://{addr}"), req.uri().path()))))
                });
                let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
            });
        }
    });
    format!("http://{addr}")
}

#[tokio::test(flavor = "multi_thread")]
async fn conformance_emulators() {
    let Some(env) = Env::from_env() else {
        eprintln!("skipping: set RONDINE_TEST_AZURE_EMULATORS=1 to run against the Cosmos DB emulator, Azurite and Lowkey Vault");
        return;
    };
    let env = Arc::new(env);
    let outside = outside_server().await;
    let report = rondine_conformance::run(|app| harness(env.clone(), app, outside.clone())).await;
    for name in &report.passed {
        eprintln!("conformance: passed {name}");
    }
    for (name, why) in &report.skipped {
        eprintln!("conformance: skipped {name}: {why}");
    }
    let mut problems = Vec::new();
    for (name, err) in &report.failed {
        match KNOWN_GAPS.iter().find(|(gap, _)| gap == name) {
            Some((_, why)) => eprintln!("conformance: known gap {name}: {why}\n    (failure: {err})"),
            None => problems.push(format!("{name}: {err}")),
        }
    }
    for (gap, _) in KNOWN_GAPS {
        if report.passed.contains(gap) {
            problems.push(format!("{gap} is listed as a known gap but passed; remove it from KNOWN_GAPS"));
        }
    }
    assert!(problems.is_empty(), "conformance problems:\n  - {}", problems.join("\n  - "));
}

/// Adapter-specific behaviour the portable suite cannot see: presigned URLs work with plain
/// HTTP, raw queue messages reach the handler, dead letters land in the poison queue.
#[tokio::test(flavor = "multi_thread")]
async fn emulator_details() {
    let Some(env) = Env::from_env() else { return };
    let app = rondine_conformance::app();
    let (front, address) = common::Front::start(1000).await;
    let platform = Arc::new(platform(&env, &app, &address, "http://127.0.0.1:1").await);
    let http = reqwest::Client::new();

    // presigned PUT then GET, with nothing but the presigned request
    let blobs = platform.blobs();
    let put = blobs.presign("rn-files", "up/x y.txt", PresignMethod::Put, Duration::from_secs(300)).await.unwrap();
    assert_eq!(put.headers.get("x-ms-blob-type").map(String::as_str), Some("BlockBlob"));
    let mut req = http.put(&put.url).body("uploaded");
    for (k, v) in &put.headers {
        req = req.header(k, v);
    }
    let res = req.send().await.unwrap();
    assert_eq!(res.status().as_u16(), 201, "presigned PUT: {}", res.text().await.unwrap_or_default());
    let get = blobs.presign("rn-files", "up/x y.txt", PresignMethod::Get, Duration::from_secs(300)).await.unwrap();
    assert!(get.headers.is_empty());
    let res = http.get(&get.url).send().await.unwrap();
    assert_eq!(res.status().as_u16(), 200);
    assert_eq!(res.text().await.unwrap(), "uploaded");
    let res = http.get(&get.url).header("range", "bytes=2-4").send().await.unwrap();
    assert_eq!(res.status().as_u16(), 206, "a presigned GET honours Range");
    assert_eq!(res.text().await.unwrap(), "loa");
    let tampered = get.url.replace("up/x%20y.txt", "up/other.txt");
    assert_eq!(http.get(&tampered).send().await.unwrap().status().as_u16(), 403, "a SAS for one blob opened another");

    // ranges of an empty blob don't exist
    blobs.put("rn-files", "empty.bin", bytes::Bytes::new(), None).await.unwrap();
    assert_eq!(blobs.head("rn-files", "empty.bin").await.unwrap().map(|i| i.size), Some(0));
    for range in [ByteRange::From { start: 0, end: Some(10) }, ByteRange::Last(4)] {
        let err = blobs.get_range("rn-files", "empty.bin", range).await.unwrap_err();
        assert_eq!(err.kind(), rondine::ErrorKind::Invalid, "{range:?} of an empty blob");
    }
    assert!(blobs.get_range("rn-files", "missing.bin", ByteRange::Last(4)).await.unwrap().is_none());

    // a message that always fails is dead-lettered after max_attempts (3)
    let handler = Arc::new(Handler::new(app, platform.clone()));
    let _ = front.handler.set(handler.clone());
    let ctx = handler.ctx.clone();
    ctx.send(rondine_conformance::Ping { id: "dead".into(), fail_times: 99, padding: String::new() }).await.unwrap();
    let pump = Pump::new(handler.clone());
    pump.drain().await.unwrap();
    let physical = platform.bindings().queue("rn-ping").unwrap().to_owned();
    let poisoned = platform.queue_client().get(&poison_queue(&physical), 32, Duration::from_secs(5)).await.unwrap();
    assert_eq!(poisoned.len(), 1, "expected one dead letter");
    assert!(poisoned[0].text.contains("\"id\":\"dead\""), "raw JSON text, not base64: {}", poisoned[0].text);
    assert!(platform.queue_client().get(&physical, 32, Duration::from_secs(5)).await.unwrap().is_empty());

    // sort keys with characters Cosmos DB ids cannot hold
    let items = ctx.table::<rondine_conformance::Item>();
    let odd = rondine_conformance::Item::new("g", "a/b#c?d\\e%", "red", 1);
    items.insert(&odd).await.unwrap();
    assert_eq!(items.get(&odd.key()).await.unwrap().map(|d| d.into_inner()), Some(odd.clone()));
    let listed = items.query(rondine_conformance::Item::partition(&"g".to_owned())).await.unwrap();
    assert_eq!(listed.items.len(), 1);

    // the custom handler over HTTP: an invocation and a forwarded request
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    tokio::spawn(handler.clone().serve(std::net::SocketAddr::from(([127, 0, 0, 1], port))));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let base = format!("http://127.0.0.1:{port}");
    let tick = serde_json::json!({ "Data": { "timer": { "IsPastDue": false } }, "Metadata": { "sys": { "UtcNow": "2026-12-25T03:00:12.5Z" } } });
    let res = http.post(format!("{base}/rondine-tick-yearly")).json(&tick).send().await.unwrap();
    assert_eq!(res.status().as_u16(), 200);
    let body: serde_json::Value = res.json().await.unwrap();
    assert!(body["Logs"].is_array(), "custom handler response payload: {body}");
    let seen = ctx.table::<rondine_conformance::Seen>().get(&rondine_conformance::Seen::key(&"tick".to_owned(), &"yearly".to_owned())).await.unwrap();
    assert!(seen.is_some(), "the timer invocation ran the schedule");
    let res = http.post(format!("{base}/rondine-tick-missing")).json(&tick).send().await.unwrap();
    assert_eq!(res.status().as_u16(), 500, "a failed invocation is retried by the host");
    let res = http.get(format!("{base}/no/such/route")).send().await.unwrap();
    assert_eq!(res.status().as_u16(), 404, "forwarded HTTP requests reach the app router");

    // Key Vault: the provisioner's existence check never reads values
    if let Some((uri, token_endpoint)) = &env.vault {
        let credential: Credential = Arc::new(ManagedIdentity::new(test_http(), token_endpoint, Some("test"), None));
        let kv = KeyVault::new(test_http(), credential);
        let reference = &platform.bindings().secrets[rondine_conformance::SECRET_NAME];
        let tags = [("rondine:env".to_owned(), "test".to_owned())];
        kv.set(&secret_url(uri, reference), "v2", &tags).await.unwrap();
        let described = kv.describe(&secret_url(uri, reference)).await.unwrap().expect("secret exists");
        assert_eq!(described.get("rondine:env").and_then(|v| v.as_str()), Some("test"));
        assert!(kv.describe(&secret_url(uri, "does-not-exist")).await.unwrap().is_none());
    }

    // the Azure limit (64 KB) holds even where the portable limit is larger
    let big = "x".repeat(65 * 1024);
    let err = platform.queues().send("rn-ping", format!("{{\"p\":\"{big}\"}}").into(), Duration::ZERO).await.unwrap_err();
    assert_eq!(err.kind(), rondine::ErrorKind::LimitExceeded);

    // last: these raw documents don't match the change handler's type, so nothing drains after
    patch_details(platform.docs()).await;
}

fn wall_clock() -> rondine::Timestamp {
    let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis();
    rondine::Timestamp::from_millis(ms as i64)
}

/// Patch cases the portable suite doesn't reach: the read-and-replace path (null counters,
/// field names a JSON pointer can't hold, equality on objects), type rules, tombstones.
async fn patch_details(docs: Arc<dyn DocStore>) {
    use rondine::store::{Condition, FieldCondition, FieldTest, PatchOp, WriteKind, WriteOp};
    use serde_json::json;
    let table = "rn-items";
    let put = |sk: &str, body: serde_json::Value| WriteOp {
        table: table.into(),
        pk: "pd".into(),
        sk: sk.into(),
        kind: WriteKind::Put(body),
        condition: Condition::None,
        indexes: vec![],
        expires_at: None,
            trace: None,
        };
    let op = |sk: &str, conditions: Vec<(&str, FieldTest)>, set: Vec<(&str, serde_json::Value)>, add: Vec<(&str, i64)>| PatchOp {
        table: table.into(),
        pk: "pd".into(),
        sk: sk.into(),
        conditions: conditions.into_iter().map(|(f, test)| FieldCondition { field: f.into(), test }).collect(),
        set: set.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
        add: add.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            trace: None,
        };
    let body = json!({"n": null, "f": 1.5, "s": "x", "i": 7, "o": {"a": [1, 2]}, "a/b~c": 1});
    docs.write(put("d", body.clone())).await.unwrap();
    let before = docs.get(table, "pd", "d").await.unwrap().unwrap();

    // a null counter counts as 0 (Cosmos DB's incr would refuse it)
    let d = docs.patch(op("d", vec![], vec![], vec![("n", 2)])).await.unwrap();
    assert_eq!(d.body.as_ref().unwrap()["n"], 2);
    assert!(d.meta.version > before.meta.version && d.meta.etag != before.meta.etag);
    // add on a float or a string is Invalid and changes nothing
    for f in ["f", "s", "o"] {
        let err = docs.patch(op("d", vec![], vec![], vec![(f, 1)])).await.unwrap_err();
        assert_eq!(err.kind(), rondine::ErrorKind::Invalid, "add to `{f}`");
    }
    let err = docs.patch(op("d", vec![], vec![], vec![("i", i64::MAX)])).await.unwrap_err();
    assert_eq!(err.kind(), rondine::ErrorKind::Invalid, "overflow");
    // field names with `/` and `~`
    let d = docs.patch(op("d", vec![], vec![("x/y", json!(true))], vec![("a/b~c", 1)])).await.unwrap();
    assert_eq!(d.body.as_ref().unwrap()["a/b~c"], 2);
    assert_eq!(d.body.as_ref().unwrap()["x/y"], true);
    // conditions: type rules and missing fields
    let holds = |test: FieldTest, field: &'static str| {
        let docs = docs.clone();
        async move {
            match docs.patch(op("d", vec![(field, test.clone())], vec![("t", json!(1))], vec![])).await {
                Ok(_) => true,
                Err(e) if e.kind() == rondine::ErrorKind::PreconditionFailed => false,
                Err(e) => panic!("{field} {test:?}: {e}"),
            }
        }
    };
    assert!(holds(FieldTest::Ne(json!(1)), "s").await, "a string differs from a number");
    assert!(!holds(FieldTest::Ne(json!(1)), "gone").await, "comparisons with a missing field are false");
    assert!(!holds(FieldTest::Eq(json!(null)), "gone").await, "a missing field is not null");
    assert!(holds(FieldTest::Exists, "f").await);
    assert!(holds(FieldTest::Missing, "gone").await);
    assert!(!holds(FieldTest::Lt(json!(10)), "s").await, "string vs number ordering is false");
    assert!(holds(FieldTest::Gt(json!("w")), "s").await);
    assert!(holds(FieldTest::Ge(json!(1.5)), "f").await);
    assert!(holds(FieldTest::Eq(json!(7.0)), "i").await, "numbers compare by value");
    assert!(holds(FieldTest::Eq(json!({"a": [1, 2]})), "o").await, "object equality");
    assert!(!holds(FieldTest::Eq(json!({"a": [2]})), "o").await);
    assert!(holds(FieldTest::Ne(json!(false)), "s").await);
    assert!(!holds(FieldTest::Lt(json!(true)), "i").await);

    // tombstones and expired documents are not found
    docs.write(WriteOp { kind: WriteKind::Delete, ..put("d", json!({})) }).await.unwrap();
    let err = docs.patch(op("d", vec![], vec![], vec![("i", 1)])).await.unwrap_err();
    assert_eq!(err.kind(), rondine::ErrorKind::NotFound, "patch of a tombstone");
    let expiring = WriteOp { expires_at: Some(wall_clock() + Duration::from_millis(300)), ..put("e", body.clone()) };
    docs.write(expiring).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let err = docs.patch(op("e", vec![], vec![], vec![("i", 1)])).await.unwrap_err();
    assert_eq!(err.kind(), rondine::ErrorKind::NotFound, "patch of an expired document");

    // expiry and index entries carry over
    let ix = vec![rondine::entity::IndexKey { index: "by_color".into(), pk: "teal".into(), sk: "00001".into() }];
    let exp = wall_clock() + Duration::from_secs(3600);
    docs.write(WriteOp { indexes: ix, expires_at: Some(exp), ..put("k", body.clone()) }).await.unwrap();
    docs.patch(op("k", vec![], vec![], vec![("i", 1)])).await.unwrap();
    docs.patch(op("k", vec![], vec![], vec![("n", 1)])).await.unwrap(); // read-and-replace path
    let page = docs
        .query(rondine::store::QueryRequest {
            table: table.into(),
            index: Some("by_color".into()),
            pk: "teal".into(),
            sort: None,
            descending: false,
            limit: 10,
            cursor: None,
        })
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].body.as_ref().unwrap()["i"], 8);
    assert_eq!(page.items[0].body.as_ref().unwrap()["n"], 1);
}

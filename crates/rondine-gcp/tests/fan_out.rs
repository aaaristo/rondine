//! Fan-outs through Cloud Run, with stand-ins for its front end and the metadata server.

mod common;

use common::{identity, Front, RUNTIME};
use rondine::http::RawRequest;
use rondine::prelude::*;
use rondine_gcp::rest::NoAuth;
use rondine_gcp::secrets::StaticSecrets;
use rondine_gcp::sign::KeySigner;
use rondine_gcp::{Bindings, EventAuth, GcpPlatform, Service, Services};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::Arc;
use std::time::Duration;

#[piece]
async fn slow_double(ctx: Ctx, n: u32) -> Result<u32> {
    ctx.sleep(Duration::from_millis(50)).await;
    Ok(n * 2)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_runs_pieces_only_for_itself() {
    let metadata = common::metadata_server().await;
    std::env::set_var("GCE_METADATA_HOST", &metadata);
    let (front, address) = Front::start(10).await;
    let mut b = Bindings { region: "gcp-us".into(), target: "gcp-us".into(), project: "acme".into(), service_url: Some(address.clone()), service_account: Some(RUNTIME.into()), ..Default::default() };
    b.endpoints.google_certs = format!("http://{metadata}/certs");
    let services = Services {
        auth: Arc::new(NoAuth),
        signer: Arc::new(KeySigner::from_pkcs8_der(RUNTIME, &common::test_key().der).unwrap()),
        secrets: Arc::new(StaticSecrets::default()),
    };
    let service = Service::new(Arc::new(App::new("fan").piece(slow_double)), Arc::new(GcpPlatform::new(b, services)), EventAuth::InsecureNone);
    assert!(front.service.set(service.clone()).is_ok());

    let ctx = service.ctx();
    let run = || async { ctx.fan_out(slow_double, 0..32).concurrency(32).await };
    let (a, b) = tokio::join!(run(), run());
    for answers in [a, b] {
        let answers: Vec<u32> = answers.into_iter().collect::<Result<_>>().unwrap();
        assert_eq!(answers, (0..32).map(|n| n * 2).collect::<Vec<_>>());
    }
    assert!(front.most.load(SeqCst) <= 10 && front.refused.load(SeqCst) > 0);

    // whoever calls needs a token of this service's account for this service's address
    let body = serde_json::json!({ "piece": "slow_double", "trace": null, "until": i64::MAX, "input": "4" }).to_string();
    let ask = |header: &'static str, token: String, host: &'static str| {
        let mut req = RawRequest::post(rondine::fan_out::ROUTE).header(header, &format!("Bearer {token}")).header("host", host);
        req.body = body.clone().into();
        let service = service.clone();
        async move { service.handle(req).await.status.as_u16() }
    };
    let own = identity(RUNTIME, &address).await;
    assert_eq!(ask("x-rondine-identity", own.clone(), "x").await, 200);
    assert_eq!(ask("x-serverless-authorization", own.clone(), "x").await, 403, "Cloud Run doesn't tell the app that it checked this one");
    assert_eq!(ask("x-rondine-identity", format!("{own}x"), "x").await, 403);
    assert_eq!(ask("x-rondine-identity", identity("events@acme.iam.gserviceaccount.com", &address).await, "x").await, 403);
    // the token another app got when this one called it
    assert_eq!(ask("x-rondine-identity", identity(RUNTIME, "https://other.run.app").await, "other.run.app").await, 403);
}

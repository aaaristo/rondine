//! An app with a domain behind Cloudflare: only the front gets in.

#[allow(dead_code)]
mod common;

use rondine::front::{HEADER, REQUIRED_VAR, SECRET};
use rondine::http::RawRequest;
use rondine::prelude::*;
use rondine_gcp::rest::NoAuth;
use rondine_gcp::secrets::StaticSecrets;
use rondine_gcp::sign::KeySigner;
use rondine_gcp::{Bindings, EventAuth, GcpPlatform, Service, Services};
use std::sync::Arc;

#[tokio::test]
async fn only_the_front_gets_in() {
    let app = App::new("shop").var_or(REQUIRED_VAR, "1");
    let mut b = Bindings { region: "gcp-us".into(), target: "gcp-us".into(), project: "acme".into(), ..Default::default() };
    b.secrets.insert(SECRET.into(), "v".into());
    let services = Services { auth: Arc::new(NoAuth), signer: Arc::new(KeySigner::from_pkcs8_der("a@acme.iam.gserviceaccount.com", &common::test_key().der).unwrap()), secrets: Arc::new(StaticSecrets([("v".to_owned(), "right".to_owned())].into())) };
    let platform = GcpPlatform::new(b, services).with_var_defaults(app.var_descriptors());
    let service = Service::new(Arc::new(app), Arc::new(platform), EventAuth::InsecureNone);
    let ask = |req: RawRequest| async { service.handle(req).await.status.as_u16() };
    assert_eq!(ask(RawRequest::get("/nothing")).await, 403);
    assert_eq!(ask(RawRequest::get("/nothing").header(HEADER, "wrong")).await, 403);
    assert_eq!(ask(RawRequest::get("/nothing").header(HEADER, "right")).await, 404, "it reaches the app");
    assert_eq!(ask(RawRequest::get(rondine::front::PROBE).header(HEADER, "right")).await, 204);
    // Google's own deliveries prove themselves with a token
    assert_ne!(ask(RawRequest::post("/_rondine/events/nothing")).await, 403);
}

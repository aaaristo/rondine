//! An app with a domain behind Cloudflare: only the front gets in.

use rondine::front::{HEADER, REQUIRED_VAR, SECRET};
use rondine::http::RawRequest;
use rondine::prelude::*;
use rondine_azure::handler::Handler;
use rondine_azure::{AzurePlatform, Bindings, SecretSource};
use std::sync::Arc;

#[tokio::test]
async fn only_the_front_gets_in() {
    let mut bindings = Bindings::default();
    bindings.secrets.insert(SECRET.into(), "s".into());
    let secrets = SecretSource::Fixed([("s".to_owned(), "right".to_owned())].into());
    let platform = AzurePlatform::with_parts(reqwest::Client::new(), bindings, Arc::new(rondine_azure::auth::StaticToken("unused".into())), secrets).unwrap();
    let handler = Handler::new(App::new("shop"), Arc::new(platform.with_vars([(REQUIRED_VAR.to_owned(), "1".to_owned())].into())));
    let ask = |req: RawRequest| async { handler.route(req).await.status.as_u16() };
    assert_eq!(ask(RawRequest::get("/nothing")).await, 403);
    assert_eq!(ask(RawRequest::get("/nothing").header(HEADER, "wrong")).await, 403);
    assert_eq!(ask(RawRequest::get("/nothing").header(HEADER, "right")).await, 404, "it reaches the app");
    assert_eq!(ask(RawRequest::get(rondine::front::PROBE).header(HEADER, "right")).await, 204);
}

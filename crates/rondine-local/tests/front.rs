//! The secret header of an app with a domain, and what a CDN may keep.

use rondine::front::{refuse, HEADER, REQUIRED_VAR, SECRET};
use rondine::prelude::*;
use rondine_local::LocalRuntime;

#[endpoint(GET "/plain")]
async fn plain(_: Ctx) -> Result<Json<u32>> {
    Ok(Json(1))
}

fn runtime(required: Option<&str>, secret: Option<&str>) -> LocalRuntime {
    let mut b = LocalRuntime::builder(App::new("shop").endpoints(endpoints![plain])).in_memory();
    if let Some(v) = required {
        b = b.var(REQUIRED_VAR, v);
    }
    if let Some(v) = secret {
        b = b.secret(SECRET, v);
    }
    b.build().unwrap()
}

/// The status of the refusal, if it is one, and whether the header is gone.
async fn ask(rt: &LocalRuntime, header: Option<&str>) -> (Option<u16>, bool) {
    let mut req = RawRequest::get("/plain");
    if let Some(h) = header {
        req = req.header(HEADER, h);
    }
    let no = refuse(rt.ctx(), &mut req).await;
    if let Some(no) = &no {
        assert_eq!(no.header_str("cache-control"), Some("no-store"));
    }
    (no.map(|r| r.status.as_u16()), !req.headers.contains_key(HEADER))
}

#[tokio::test]
async fn only_the_front_gets_in() {
    let on = runtime(Some("1"), Some("right"));
    assert_eq!(ask(&on, Some("right")).await, (None, true));
    for wrong in [None, Some(""), Some("righ"), Some("right "), Some("Right")] {
        assert_eq!(ask(&on, wrong).await, (Some(403), true), "{wrong:?}");
    }
    // until the domain works, everyone gets in; the app never sees the header
    let off = runtime(None, None);
    assert_eq!(ask(&off, None).await, (None, true));
    assert_eq!(ask(&off, Some("anything")).await, (None, true));
}

#[tokio::test]
async fn up_can_ask_whether_all_of_the_way_works() {
    let status = |secret: Option<&'static str>, header: &'static str| async move {
        let mut req = RawRequest::get(rondine::front::PROBE).header(HEADER, header);
        refuse(runtime(None, secret).ctx(), &mut req).await.unwrap().status.as_u16()
    };
    assert_eq!(status(Some("right"), "right").await, 204);
    assert_eq!((status(Some("right"), "wrong").await, status(Some(""), "").await, status(None, "").await), (404, 404, 404));
}

#[tokio::test]
async fn an_unreadable_secret_lets_nobody_in() {
    for secret in [None, Some("")] {
        let rt = runtime(Some("1"), secret);
        for header in [None, Some(""), Some("guess")] {
            assert_eq!(ask(&rt, header).await.0, Some(503));
        }
    }
}

#[tokio::test]
async fn answers_are_not_kept_by_default() {
    let rt = runtime(None, None);
    for (path, status) in [("/plain", 200), ("/nothing", 404)] {
        let res = rt.call(RawRequest::get(path)).await;
        assert_eq!((res.status.as_u16(), res.header_str("cache-control")), (status, Some("no-store")));
    }
}

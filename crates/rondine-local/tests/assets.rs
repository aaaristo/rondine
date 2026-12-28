//! Static files of a web app, from a folder (`rondine start`) and from the bucket (deployed).

use rondine::assets::{content_type, Asset, AssetSet, ASSETS_DIR_VAR, ASSETS_VAR, BUCKET};
use rondine::http::{Method, RawRequest, RawResponse, StatusCode};
use rondine::prelude::*;
use rondine_local::LocalRuntime;

#[endpoint(GET "/api/hello")]
async fn hello(_: Ctx) -> Result<Json<&'static str>> {
    Ok(Json("api"))
}

#[endpoint(POST "/orders")]
async fn create(_: Ctx) -> Result<Json<&'static str>> {
    Ok(Json("created"))
}

fn app() -> App {
    App::new("site").endpoints(endpoints![hello, create])
}

fn set(id: &str, files: &[(&str, &str)]) -> AssetSet {
    let mut s = AssetSet { id: id.into(), index: Default::default(), files: Default::default() };
    for (path, text) in files {
        // any unique text does as a hash here
        let hash = format!("h-{text}").replace(|c: char| !c.is_ascii_alphanumeric(), "-");
        s.index.insert(path.to_string(), Asset { hash: hash.clone(), content_type: content_type(path).into() });
        s.files.insert(hash, text.to_string().into());
    }
    s
}

async fn send(rt: &LocalRuntime, req: RawRequest) -> RawResponse {
    rt.app().handle_http(rt.ctx(), req).await
}

/// What a browser sends when someone opens a page.
fn open(path: &str) -> RawRequest {
    RawRequest::get(path).header("accept", "text/html,application/xhtml+xml,*/*;q=0.8")
}

async fn check_site(rt: &LocalRuntime) {
    for (path, text, kind) in [
        ("/", "home", "text/html; charset=utf-8"),
        ("/index.html", "home", "text/html; charset=utf-8"),
        ("/assets/index-BX3k9aZ1.js", "script", "text/javascript; charset=utf-8"),
        ("/docs", "docs", "text/html; charset=utf-8"),
        ("/docs/", "docs", "text/html; charset=utf-8"),
        ("/about", "about", "text/html; charset=utf-8"),
        ("/a%20b.txt", "space", "text/plain; charset=utf-8"),
    ] {
        let res = send(rt, RawRequest::get(path)).await;
        assert_eq!((res.status, res.body_text().as_str()), (StatusCode::OK, text), "{path}");
        assert_eq!(res.header_str("content-type"), Some(kind), "{path}");
        // the second visit costs no download
        let again = send(rt, RawRequest::get(path).header("if-none-match", res.header_str("etag").unwrap())).await;
        assert_eq!((again.status, again.body_bytes().len()), (StatusCode::NOT_MODIFIED, 0), "{path}");
    }
    // endpoints come first
    assert_eq!(send(rt, open("/api/hello")).await.body_json::<String>().unwrap(), "api");
    assert_eq!(send(rt, RawRequest::post("/orders")).await.body_json::<String>().unwrap(), "created");
    // pages of a single-page app, also where only a POST endpoint exists
    for path in ["/customers/42", "/orders"] {
        let res = send(rt, open(path)).await;
        assert_eq!((res.status, res.body_text().as_str()), (StatusCode::OK, "home"), "{path}");
    }
    // but scripts, missing files and writes see the error
    assert_eq!(send(rt, RawRequest::get("/api/typo").header("accept", "*/*")).await.status, StatusCode::NOT_FOUND);
    assert_eq!(send(rt, open("/missing.js")).await.status, StatusCode::NOT_FOUND);
    assert_eq!(send(rt, RawRequest::post("/index.html")).await.status, StatusCode::NOT_FOUND);
    assert_eq!(send(rt, open("/%2e%2e/secret.txt")).await.status, StatusCode::NOT_FOUND);
    let head = send(rt, RawRequest::new(Method::HEAD, "/")).await;
    assert_eq!((head.status, head.body_bytes().len()), (StatusCode::OK, 0));
}

const SITE: [(&str, &str); 5] =
    [("index.html", "home"), ("assets/index-BX3k9aZ1.js", "script"), ("docs/index.html", "docs"), ("about.html", "about"), ("a b.txt", "space")];

#[tokio::test]
async fn a_folder_is_served() {
    let root = std::env::temp_dir().join(format!("rn-site-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let dist = root.join("dist");
    for (path, text) in SITE.iter().chain(&[(".env", "SECRET")]) {
        let at = dist.join(path);
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        std::fs::write(at, text).unwrap();
    }
    std::fs::write(root.join("secret.txt"), "SECRET").unwrap();
    let rt = LocalRuntime::builder(app()).in_memory().var(ASSETS_DIR_VAR, dist.display().to_string()).build().unwrap();
    check_site(&rt).await;
    assert_eq!(send(&rt, RawRequest::get("/.env")).await.status, StatusCode::NOT_FOUND);
    // a change shows at once, whatever the name
    std::fs::write(dist.join("assets/index-BX3k9aZ1.js"), "changed").unwrap();
    let res = send(&rt, RawRequest::get("/assets/index-BX3k9aZ1.js")).await;
    assert_eq!((res.body_text().as_str(), res.header_str("cache-control")), ("changed", Some("no-cache")));
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn deployed_files_are_served_and_old_ones_kept() {
    let v1 = LocalRuntime::builder(app()).in_memory().var(ASSETS_VAR, "v1").build().unwrap();
    let store = v1.ctx().platform().blobs();
    assert_eq!(set("v1", &SITE).publish(&*store).await.unwrap(), 5);
    assert_eq!(set("v1", &SITE).publish(&*store).await.unwrap(), 0, "nothing to do twice");
    check_site(&v1).await;
    let script = send(&v1, RawRequest::get("/assets/index-BX3k9aZ1.js")).await;
    assert_eq!(script.header_str("cache-control"), Some("public, max-age=31536000, immutable"));
    assert_eq!(send(&v1, RawRequest::get("/")).await.header_str("cache-control"), Some("no-cache"));

    // version 2 uses the same bucket
    let v2 = [("index.html", "home 2"), ("404.html", "gone"), ("assets/index-CY4m0bA2.js", "script 2")];
    assert_eq!(set("v2", &v2).publish(&*store).await.unwrap(), 3);
    assert_eq!(send(&v1, RawRequest::get("/")).await.body_text(), "home", "until the app switches");
    let rt = LocalRuntime::builder(app()).in_memory().var(ASSETS_VAR, "v2").build().unwrap();
    for key in ["index/v2.json", "kept.json", "files/h-home-2", "files/h-gone", "files/h-script", "files/h-script-2"] {
        let blob = store.get(BUCKET, key).await.unwrap().unwrap();
        rt.ctx().platform().blobs().put(BUCKET, key, blob.bytes, None).await.unwrap();
    }
    assert_eq!(send(&rt, RawRequest::get("/")).await.body_text(), "home 2");
    // a tab still open on version 1 finds its script, but not a page that is gone
    assert_eq!(send(&rt, RawRequest::get("/assets/index-BX3k9aZ1.js")).await.body_text(), "script");
    let gone = send(&rt, open("/customers/42")).await;
    assert_eq!((gone.status, gone.body_text().as_str()), (StatusCode::NOT_FOUND, "gone"));
}

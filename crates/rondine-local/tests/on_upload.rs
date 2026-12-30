//! Handlers for new files: which files, retries, dead letters, and what an app may declare.

use rondine::prelude::*;
use rondine_local::LocalRuntime;
use std::sync::Mutex;
use std::time::Duration;

#[derive(Bucket)]
#[bucket(name = "photos")]
struct Photos;

#[derive(Bucket)]
#[bucket(name = "papers")]
struct Papers;

static SEEN: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn saw(what: String) -> usize {
    let mut seen = SEEN.lock().unwrap();
    seen.push(what.clone());
    seen.iter().filter(|s| **s == what).count()
}

/// Writes into its own bucket, outside its prefix: no loop.
#[on_upload(Photos, prefix = "raw/")]
async fn shrink(ctx: Ctx, file: BlobRef) -> Result<()> {
    let tries = saw(format!("shrink {}", file.key));
    if file.key.contains("broken") || (file.key.contains("flaky") && tries < 3) {
        return Err(Error::unavailable("planned failure"));
    }
    let photo = ctx.bucket::<Photos>().get(&file).await?;
    ctx.bucket::<Photos>().put(file.key.replace("raw/", "small/"), photo.bytes.slice(..1)).await?;
    Ok(())
}

#[on_upload(Papers)]
async fn read(_ctx: Ctx, file: BlobRef) {
    saw(format!("read {}/{}", file.bucket, file.key));
}

#[on_upload(Photos)]
async fn every_photo(_ctx: Ctx, _file: BlobRef) {}

#[on_upload(Photos, prefix = "/raw")]
async fn odd_prefix(_ctx: Ctx, _file: BlobRef) {}

#[tokio::test]
async fn new_files_reach_their_handler() {
    let app = App::new("album").bucket::<Photos>().bucket::<Papers>().on_upload(shrink).on_upload(read);
    let rt = LocalRuntime::builder(app).manual_clock(rondine::Timestamp::from_millis(1_800_000_000_000)).build().unwrap();
    let (photos, papers) = (rt.ctx().bucket::<Photos>(), rt.ctx().bucket::<Papers>());
    for key in ["raw/a.jpg", "raw/flaky.jpg", "raw/broken.jpg", "other/b.jpg"] {
        photos.put(key, "photo").await.unwrap();
    }
    papers.put("x.pdf", "paper").await.unwrap();
    let count = |what: &str| SEEN.lock().unwrap().iter().filter(|s| *s == what).count();
    for _ in 0..10 {
        rt.drain().await.unwrap();
        rt.advance(Duration::from_secs(61));
    }
    assert_eq!((count("shrink raw/a.jpg"), count("read papers/x.pdf"), count("shrink other/b.jpg"), count("shrink small/a.jpg")), (1, 1, 0, 0));
    assert_eq!((count("shrink raw/flaky.jpg"), count("shrink raw/broken.jpg")), (3, rondine::arrivals::MAX_ATTEMPTS as usize));
    let small = photos.list("small/", None).await.unwrap().items;
    assert_eq!(small.iter().map(|i| i.key.as_str()).collect::<Vec<_>>(), ["small/a.jpg", "small/flaky.jpg"]);

    // a new version of a file is a new file
    photos.put("raw/a.jpg", "photo 2").await.unwrap();
    rt.drain().await.unwrap();
    assert_eq!(count("shrink raw/a.jpg"), 2);
}

#[test]
fn what_an_app_may_declare() {
    let errors = |app: App| app.validate().unwrap_err().join("\n");
    assert!(errors(App::new("album").on_upload(shrink)).contains("watches bucket `photos`, which is not registered"));
    let both = App::new("album").bucket::<Photos>().on_upload(shrink).on_upload(every_photo);
    assert!(errors(both).contains("`shrink` and `every_photo` would both get the same files"));
    assert!(errors(App::new("album").bucket::<Photos>().on_upload(odd_prefix)).contains("the prefix `/raw` must be"));

    #[derive(Message, Serialize, Deserialize)]
    #[message(queue = "app-uploads")]
    struct Taken;
    #[on_message]
    async fn taken(_ctx: Ctx, _m: Taken) {}
    assert!(errors(App::new("album").on_message(taken)).contains("reserved for new files"));
    assert!(errors(App::new("album").bucket::<Photos>().on_upload(shrink).on_message(taken)).contains("reserved for new files"));

    let m = serde_json::to_value(App::new("album").bucket::<Photos>().on_upload(shrink).manifest()).unwrap();
    assert_eq!(m["upload_handlers"], serde_json::json!([{ "name": "shrink", "bucket": "photos", "prefix": "raw/" }]));
    assert_eq!(m["message_handlers"], serde_json::json!([{ "name": "on_upload", "queue": "app-uploads" }]));
    assert_eq!(m["queues"], serde_json::json!([{ "name": "app-uploads", "max_attempts": 5 }]));
}

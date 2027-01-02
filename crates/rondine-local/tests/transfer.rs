//! `rondine export` and `rondine import` between two local apps: everything arrives with its version, a copy that
//! is interrupted at any step continues, and data that never was in Rondine comes in by the same format.
use rondine::prelude::*;
use rondine::store::{ScanRequest, StoredDoc};
use rondine::transfer::{self, Ask, ExportOptions, ImportOptions, Keeps, Manifest, Progress, Step, Target};
use rondine::ErrorKind;
use rondine_local::LocalRuntime;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "notes", partition_key = owner, sort_key = id, index(name = by_tag, partition_key = tag, sort_key = id), ttl = expires)]
struct Note {
    owner: String,
    id: String,
    tag: String,
    text: String,
    expires: Option<Timestamp>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Entity)]
#[entity(table = "logins", partition_key = customer)]
struct Login {
    customer: String,
    password: Encrypted<String>,
}

/// What handlers saw.
#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "seen", partition_key = kind, sort_key = id)]
struct Seen {
    kind: String,
    id: String,
}

#[derive(Bucket)]
#[bucket(name = "photos")]
struct Photos;

#[derive(Bucket)]
#[bucket(name = "exports")]
struct Exports;

#[on_change(Note)]
async fn note_changed(ctx: Ctx, change: Change<Note>) -> Result<()> {
    if let Change::Upsert(n) = change {
        ctx.table::<Seen>().put(&Seen { kind: "change".into(), id: format!("{}/{}", n.owner, n.id) }).await?;
    }
    Ok(())
}

#[on_upload(Photos)]
async fn photo_arrived(ctx: Ctx, file: BlobRef) -> Result<()> {
    ctx.table::<Seen>().put(&Seen { kind: "upload".into(), id: file.key }).await?;
    Ok(())
}

fn app() -> App {
    App::new("notes")
        .tables(tables![Note, Login, Seen])
        .bucket::<Photos>()
        .bucket::<Exports>()
        .on_change(note_changed)
        .on_upload(photo_arrived)
}

/// An app that is served, so that its presigned URLs work for the other one.
async fn served(region: &str) -> LocalRuntime {
    served_with(region, |b| b).await
}

async fn served_with(region: &str, change: impl FnOnce(rondine_local::LocalBuilder) -> rondine_local::LocalBuilder) -> LocalRuntime {
    let rt = change(LocalRuntime::builder(app()).region(region)).build().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = rt.clone();
    tokio::spawn(async move { server.serve_listener(listener).await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    rt
}

fn note(i: usize) -> Note {
    Note { owner: format!("owner-{:02}", i % 30), id: format!("n{i:03}"), tag: ["red", "green", "blue"][i % 3].into(), text: format!("text {i} {}", "x".repeat(i % 50)), expires: None }
}

const NOTES: usize = 300;
const BIG: usize = 12 * 1024 * 1024 + 321;

fn big() -> Vec<u8> {
    (0..BIG).map(|i| (i % 251) as u8).collect()
}

/// 300 notes of which one is deleted and one has expired, three logins, and three files of which one is large.
async fn fill(rt: &LocalRuntime) {
    let notes = rt.ctx().table::<Note>();
    for i in 0..NOTES {
        notes.put(&note(i)).await.unwrap();
    }
    notes.delete(&note(7).key()).await.unwrap();
    notes.update(&note(8).key(), |n| n.text = "changed".into()).await.unwrap();
    let mut old = note(NOTES);
    old.expires = Some(rt.now() - 1.seconds());
    notes.put(&old).await.unwrap();
    for c in ["ada", "bob", "cy"] {
        rt.ctx().table::<Login>().put(&Login { customer: c.into(), password: format!("secret of {c}").into() }).await.unwrap();
    }
    let photos = rt.ctx().bucket::<Photos>();
    photos.put("a/small.txt", "hello").content_type("text/plain; charset=utf-8").await.unwrap();
    photos.put("empty", "").await.unwrap();
    photos.put("b/big.bin", big()).content_type("application/octet-stream").await.unwrap();
    rt.drain().await.unwrap();
}

fn data_tables() -> Option<Vec<String>> {
    Some(vec!["notes".into(), "logins".into()])
}

fn export_options(name: &str, step: Step) -> ExportOptions {
    ExportOptions { bucket: "exports".into(), name: name.into(), tables: data_tables(), buckets: Some(vec!["photos".into()]), parallel: 2, step, ..Default::default() }
}

fn import_options(name: &str, step: Step) -> ImportOptions {
    ImportOptions { bucket: "exports".into(), name: name.into(), parallel: 2, step, ..Default::default() }
}

async fn all(rt: &LocalRuntime, table: &str) -> BTreeMap<(String, String), StoredDoc> {
    let docs = rt.ctx().platform().docs();
    let (mut out, mut cursor) = (BTreeMap::new(), None);
    loop {
        let page = docs.scan(ScanRequest { table: table.into(), cursor, limit: 100, max_bytes: None }).await.unwrap();
        for d in page.items {
            assert!(out.insert((d.pk.clone(), d.sk.clone()), d).is_none(), "twice in one scan");
        }
        cursor = page.cursor;
        if cursor.is_none() {
            return out;
        }
    }
}

/// The same documents in the same versions, and the same files.
async fn assert_same(src: &LocalRuntime, dst: &LocalRuntime) {
    for table in ["notes", "logins"] {
        let (a, b) = (all(src, table).await, all(dst, table).await);
        assert_eq!(a.len(), b.len(), "{table}");
        for (key, doc) in &a {
            let other = b.get(key).unwrap_or_else(|| panic!("{table} {key:?} is missing"));
            assert_eq!((&doc.body, doc.meta.version, &doc.meta.origin, doc.meta.deleted), (&other.body, other.meta.version, &other.meta.origin, other.meta.deleted), "{table} {key:?}");
        }
    }
    let (from, to) = (src.ctx().bucket::<Photos>(), dst.ctx().bucket::<Photos>());
    let files = from.list("", None).await.unwrap().items;
    assert_eq!(files.len(), to.list("", None).await.unwrap().items.len());
    for f in files {
        let (a, b) = (from.get(&f.key).await.unwrap(), to.get(&f.key).await.unwrap());
        assert!(a.bytes == b.bytes, "{} differs", f.key);
        assert_eq!(a.content_type, b.content_type, "{}", f.key);
    }
}

fn say(_: String) {}

#[tokio::test]
async fn one_local_app_to_another() {
    let (src, dst) = (served("local-a").await, served("local-b").await);
    fill(&src).await;

    let m = transfer::export(&src, &export_options("first", Step::default()), &say).await.unwrap();
    assert!(m.finished_at.is_some());
    // 299 live notes and a tombstone; the expired one is not there
    assert_eq!((m.tables["notes"].docs, m.tables["logins"].docs), (NOTES as u64, 3));
    assert_eq!(m.keys.len(), 1, "a fingerprint of the key of the encrypted fields");
    let first = src.ctx().bucket::<Exports>().get(transfer::part_key("first", "logins", &m.tables["logins"].files[0])).await.unwrap();
    let text = String::from_utf8(first.bytes.to_vec()).unwrap();
    assert!(text.contains("_rn_sealed") && !text.contains("secret of"), "an export has the ciphertext: {text}");

    let done = transfer::import(&dst, Some(&src), &import_options("first", Step::default()), &(), &say).await.unwrap();
    assert_eq!((done.applied, done.unchanged, done.files, done.files_skipped), (NOTES as u64 + 3, 0, 3, 0));
    assert_same(&src, &dst).await;

    // what the app sees: documents by key and by index, decrypted; not the deleted one
    let notes = dst.ctx().table::<Note>();
    assert_eq!(notes.get(&note(8).key()).await.unwrap().unwrap().text, "changed");
    assert!(notes.get(&note(7).key()).await.unwrap().is_none());
    let mut red = notes.query(Note::by_tag(&"red".to_owned())).stream();
    let mut count = 0;
    while let Some(n) = red.try_next().await.unwrap() {
        assert_eq!(n.tag, "red");
        count += 1;
    }
    assert_eq!(count, NOTES / 3);
    let login = dst.ctx().table::<Login>().get(&Login::key(&"bob".to_owned())).await.unwrap().unwrap();
    assert_eq!(login.password.expose(), "secret of bob");

    // change handlers don't run for imported documents; upload handlers do
    dst.drain().await.unwrap();
    let seen = dst.ctx().table::<Seen>();
    assert!(seen.query(Seen::partition(&"change".to_owned())).await.unwrap().items.is_empty());
    assert_eq!(seen.query(Seen::partition(&"upload".to_owned())).await.unwrap().items.len(), 3);

    // a second time changes nothing
    let again = transfer::import(&dst, Some(&src), &import_options("first", Step::default()), &(), &say).await.unwrap();
    assert_eq!((again.applied, again.unchanged, again.files, again.files_skipped), (0, NOTES as u64 + 3, 0, 3));

    // a document that is newer at the destination stays, and the destination's clock is past what it imported
    let mut local = note(9);
    local.text = "written here".into();
    let written = notes.put(&local).await.unwrap();
    assert!(written.version > src.ctx().table::<Note>().get(&note(9).key()).await.unwrap().unwrap().meta().version);
    transfer::import(&dst, Some(&src), &import_options("first", Step::default()), &(), &say).await.unwrap();
    assert_eq!(notes.get(&note(9).key()).await.unwrap().unwrap().text, "written here");
}

#[tokio::test]
async fn what_changed_since_and_what_was_deleted() {
    let (src, dst) = (served("local-a").await, served("local-b").await);
    fill(&src).await;
    transfer::export(&src, &export_options("first", Step::default()), &say).await.unwrap();
    transfer::import(&dst, Some(&src), &import_options("first", Step::default()), &(), &say).await.unwrap();

    let since = src.now();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let notes = src.ctx().table::<Note>();
    notes.delete(&note(20).key()).await.unwrap();
    notes.update(&note(21).key(), |n| n.tag = "black".into()).await.unwrap();
    notes.put(&note(NOTES + 5)).await.unwrap();
    src.ctx().bucket::<Photos>().put("c/new.txt", "new").await.unwrap();

    let second = ExportOptions { since: Some(since), ..export_options("second", Step::default()) };
    let m = transfer::export(&src, &second, &say).await.unwrap();
    assert_eq!((m.tables["notes"].docs, m.tables["logins"].docs), (3, 0), "only what changed, with the tombstone");
    let done = transfer::import(&dst, Some(&src), &import_options("second", Step::default()), &(), &say).await.unwrap();
    assert_eq!((done.applied, done.files, done.files_skipped), (3, 1, 3));
    assert_same(&src, &dst).await;
    let there = dst.ctx().table::<Note>();
    assert!(there.get(&note(20).key()).await.unwrap().is_none());
    assert_eq!(there.query(Note::by_tag(&"black".to_owned())).await.unwrap().items.len(), 1, "the index follows");
    assert_eq!(there.query(Note::by_tag(&note(21).tag)).sort_key(SortKey::eq(&note(21).id)).await.unwrap().items.len(), 0, "the old index entry is gone");

    // the same name with other options is refused, and `restart` makes it again
    let other = ExportOptions { since: None, ..export_options("second", Step::default()) };
    assert_eq!(transfer::export(&src, &other, &say).await.unwrap_err().kind(), ErrorKind::Conflict);
    let m = transfer::export(&src, &ExportOptions { restart: true, ..other }, &say).await.unwrap();
    assert_eq!(m.tables["notes"].docs, NOTES as u64 + 1);
}

/// Fails one ask in `every`, sometimes before the app did the step, and sometimes after, when only the answer is
/// lost. Which ones is fixed but has no period: with a period, the asks that every run begins with (what is
/// there, which files) can fall in step with the failures, and then no run gets as far as a step that writes.
struct Flaky<'a> {
    inner: &'a LocalRuntime,
    asks: AtomicUsize,
    every: usize,
}

#[async_trait::async_trait]
impl Target for Flaky<'_> {
    async fn ask(&self, ask: Ask) -> Result<Value> {
        let n = self.asks.fetch_add(1, Ordering::SeqCst) as u64 + 1;
        let mixed = (n ^ (self.every as u64) << 32).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 24;
        let (fails, before) = (mixed % self.every as u64 == 0, (mixed >> 20) % 2 == 0);
        if fails && before {
            return Err(Error::unavailable("the connection broke before the step"));
        }
        let answer = self.inner.ask(ask).await?;
        if fails {
            return Err(Error::unavailable("the connection broke after the step"));
        }
        Ok(answer)
    }
}

#[derive(Default)]
struct Kept(Mutex<Progress>);

impl Keeps for Kept {
    fn load(&self) -> Progress {
        self.0.lock().unwrap().clone()
    }
    fn save(&self, p: &Progress) {
        *self.0.lock().unwrap() = p.clone();
    }
}

#[tokio::test]
async fn an_interrupted_copy_continues() {
    let (src, dst) = (served("local-a").await, served("local-b").await);
    fill(&src).await;
    // small steps: a page of 7 documents, files of 2000 bytes, 5 lines of an import, and a piece of a large file
    let step = Step { seconds: 0, page: 7, pages: 1, part_bytes: 2000, lines: 5, ..Step::default() };

    let flaky = Flaky { inner: &src, asks: AtomicUsize::new(0), every: 5 };
    let (mut runs, mut m): (usize, Option<Manifest>) = (0, None);
    while m.is_none() {
        runs += 1;
        assert!(runs < 500, "the export never ends");
        m = transfer::export(&flaky, &export_options("shaky", step), &say).await.ok();
    }
    let m = m.unwrap();
    assert!(runs > 5, "the export was interrupted {runs} times");
    assert_eq!((m.tables["notes"].docs, m.tables["logins"].docs), (NOTES as u64, 3), "every document once, however often a step was repeated");
    assert!(m.tables["notes"].parts > 20);
    // the files of documents have each document once
    let exports = src.ctx().bucket::<Exports>();
    let mut keys = std::collections::BTreeSet::new();
    for n in &m.tables["notes"].files {
        let file = exports.get(transfer::part_key("shaky", "notes", n)).await.unwrap();
        for line in std::str::from_utf8(&file.bytes).unwrap().lines() {
            let line: transfer::Line = serde_json::from_str(line).unwrap();
            assert!(keys.insert((line.pk, line.sk)), "a document is in the export twice");
        }
    }
    assert_eq!(keys.len(), NOTES);

    let kept = Kept::default();
    let (from, to) = (Flaky { inner: &src, asks: AtomicUsize::new(0), every: 7 }, Flaky { inner: &dst, asks: AtomicUsize::new(0), every: 4 });
    let (mut runs, mut applied) = (0, 0);
    loop {
        runs += 1;
        assert!(runs < 2000, "the import never ends");
        match transfer::import(&to, Some(&from), &import_options("shaky", step), &kept, &say).await {
            Ok(done) => {
                applied += done.applied;
                break;
            }
            Err(e) => assert!(transfer::passes(&e) && runs < 300, "run {runs}: {e}; kept {:?}", kept.load()),
        }
    }
    assert!(runs > 5, "the import was interrupted {runs} times");
    assert!(applied <= NOTES as u64 + 3);
    assert_same(&src, &dst).await;
    let kept = kept.load();
    assert_eq!(kept.parts.len() as u32, m.tables["notes"].parts + m.tables["logins"].parts);
    assert_eq!(kept.files.get("photos"), Some(&None));

    // without what was kept, it starts over and changes nothing
    let over = transfer::import(&dst, Some(&src), &import_options("shaky", Step::default()), &(), &say).await.unwrap();
    assert_eq!((over.applied, over.files), (0, 0));
}

#[tokio::test]
async fn an_export_with_its_files_is_complete_by_itself() {
    let (src, dst) = (served("local-a").await, served("local-b").await);
    fill(&src).await;
    let with_files = ExportOptions { with_files: true, ..export_options("whole", Step::default()) };
    let m = transfer::export(&src, &with_files, &say).await.unwrap();
    assert_eq!((m.files["photos"].files, m.files["photos"].done), (3, true));
    // carried to the other app's bucket by hand, as `aws s3 sync` would
    let (from, to) = (src.ctx().bucket::<Exports>(), dst.ctx().bucket::<Exports>());
    for f in from.list("whole/", None).await.unwrap().items {
        let blob = from.get(&f.key).await.unwrap();
        let put = to.put(&f.key, blob.bytes);
        match blob.content_type {
            Some(t) => put.content_type(t).await.unwrap(),
            None => put.await.unwrap(),
        };
    }
    let done = transfer::import(&dst, None, &import_options("whole", Step::default()), &(), &say).await.unwrap();
    assert_eq!((done.applied, done.files), (NOTES as u64 + 3, 3));
    assert_same(&src, &dst).await;
}

#[tokio::test]
async fn data_that_never_was_in_rondine() {
    let dst = served("local-b").await;
    let exports = dst.ctx().bucket::<Exports>();
    let lines = [
        json!({ "body": { "owner": "zoe", "id": "a", "tag": "red", "text": "from elsewhere", "expires": null } }),
        json!({ "body": { "owner": "zoe", "id": "b", "tag": "blue", "text": "with a time", "expires": null }, "updated_at": "2020-01-01T00:00:00Z" }),
    ];
    let text: String = lines.iter().map(|l| format!("{l}\n")).collect();
    exports.put("legacy/tables/notes/anything.jsonl", format!("{text}\n")).await.unwrap();
    exports.put("legacy/tables/logins/users.jsonl", "{\"body\":{\"customer\":\"zoe\",\"password\":\"plain text\"}}\n").await.unwrap();
    exports.put("legacy/files/photos/z/pic.png", "png").content_type("image/png").await.unwrap();

    let kept = Kept::default();
    let done = transfer::import(&dst, None, &import_options("legacy", Step::default()), &kept, &say).await.unwrap();
    assert_eq!((done.applied, done.files), (3, 1));
    let notes = dst.ctx().table::<Note>();
    let a = notes.get(&Note::key(&"zoe".to_owned(), &"a".to_owned())).await.unwrap().unwrap();
    assert_eq!((a.text.as_str(), a.meta().origin.as_str()), ("from elsewhere", "import"));
    assert_eq!(notes.query(Note::by_tag(&"blue".to_owned())).await.unwrap().items.len(), 1, "the index entries come from the entity");
    let login = dst.ctx().table::<Login>().get(&Login::key(&"zoe".to_owned())).await.unwrap().unwrap();
    assert_eq!(login.password.expose(), "plain text");
    let stored = all(&dst, "logins").await.into_values().next().unwrap().body.unwrap();
    assert!(stored["password"]["_rn_sealed"].is_string(), "a plain value is encrypted on its way in: {stored}");
    let pic = dst.ctx().bucket::<Photos>().get("z/pic.png").await.unwrap();
    assert_eq!((&pic.bytes[..], pic.content_type.as_deref()), (&b"png"[..], Some("image/png")));

    // the same files again: the lines have the version of the first time
    let again = transfer::import(&dst, None, &import_options("legacy", Step::default()), &kept, &say).await.unwrap();
    assert_eq!(again.applied, 0);

    // a line that doesn't fit the entity stops the table, and says where
    exports.put("bad/tables/notes/1.jsonl", "{\"body\":{\"owner\":\"zoe\",\"id\":\"c\",\"tag\":\"red\",\"text\":\"fine\",\"expires\":null}}\n{\"body\":{\"owner\":\"zoe\"}}\n").await.unwrap();
    let e = transfer::import(&dst, None, &import_options("bad", Step::default()), &(), &say).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Invalid);
    assert!(e.message().contains("bad/tables/notes/1.jsonl: line 2"), "{e}");
    // keys that don't belong to the body
    exports.put("keys/tables/notes/1.jsonl", "{\"pk\":\"someone\",\"body\":{\"owner\":\"zoe\",\"id\":\"d\",\"tag\":\"red\",\"text\":\"\",\"expires\":null}}\n").await.unwrap();
    let e = transfer::import(&dst, None, &import_options("keys", Step::default()), &(), &say).await.unwrap_err();
    assert!(e.message().contains("`pk` is `someone`"), "{e}");
}

#[tokio::test]
async fn another_key_is_refused_before_anything_is_written() {
    let src = served("local-a").await;
    let dst = served_with("local-b", |b| b.secret("RONDINE_ENCRYPTION_KEY", rondine::encrypted::key_text([9; 32]))).await;
    fill(&src).await;
    transfer::export(&src, &export_options("first", Step::default()), &say).await.unwrap();
    let e = transfer::import(&dst, Some(&src), &import_options("first", Step::default()), &(), &say).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::PreconditionFailed);
    assert!(e.message().contains("--copy-keys"), "{e}");
    assert!(all(&dst, "notes").await.is_empty());

    // an export that isn't complete is refused too
    let step = Step { seconds: 0, page: 7, pages: 1, ..Step::default() };
    let begin = Ask::Begin { bucket: "exports".into(), name: "half".into(), tables: data_tables(), buckets: None, since: None, with_files: false, restart: false };
    src.ask(begin).await.unwrap();
    src.ask(Ask::ExportTable { bucket: "exports".into(), name: "half".into(), table: "notes".into(), step }).await.unwrap();
    let e = transfer::import(&src, None, &import_options("half", Step::default()), &(), &say).await.unwrap_err();
    assert!(e.message().contains("isn't complete"), "{e}");
}

#[tokio::test]
async fn only_what_the_app_has() {
    let src = served("local-a").await;
    let ask = |ask: Ask| {
        let src = src.clone();
        async move { src.ask(ask).await.unwrap_err() }
    };
    let begin = |bucket: &str, name: &str, tables: Option<Vec<String>>| Ask::Begin { bucket: bucket.into(), name: name.into(), tables, buckets: None, since: None, with_files: false, restart: false };
    assert!(ask(begin("nothing", "x", None)).await.message().contains("declare one for exports"));
    assert!(ask(begin("exports", "../x", None)).await.message().contains("can't be the name"));
    assert!(ask(begin("exports", "x", Some(vec!["other".into()]))).await.message().contains("no table `other`"));
    assert!(ask(Ask::Files { bucket: "web-assets".into(), prefix: String::new(), cursor: None, limit: 10, presign: true }).await.message().contains("no bucket"));
    // the tables of workflows and jobs are never part of it
    assert_eq!(transfer::LEFT_OUT, ["workflow-runs", "job-runs"]);
}

/// The command reaches a local app over HTTP, with a ticket in its data folder.
#[tokio::test]
async fn a_ticket_in_the_data_folder_opens_the_app() {
    use sha2::{Digest, Sha256};
    let dir = std::env::temp_dir().join(format!("rondine-transfer-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let rt = served_with("local", |b| b.data_dir(&dir)).await;
    let address = std::fs::read_to_string(dir.join(rondine::operate::LOCAL_ADDRESS_FILE)).unwrap();
    let key = "ab".repeat(32);
    let op = rondine::operate::Operation { name: transfer::OPERATION.into(), input: json!({ "ask": "check", "keys": {}, "tables": null, "buckets": null }) };
    let send = || async {
        let req = RawRequest::post(rondine::operate::ROUTE).header(rondine::operate::KEY_HEADER, &key).json(&op);
        let res = rondine_fetch_post(&address, req).await;
        (res.0, res.1)
    };
    assert_eq!(send().await.0, 404, "without a ticket the route doesn't exist");
    let hash: String = Sha256::digest(key.as_bytes()).iter().map(|b| format!("{b:02x}")).collect();
    let tickets = dir.join(rondine::operate::LOCAL_TICKETS_DIR);
    std::fs::create_dir_all(&tickets).unwrap();
    std::fs::write(tickets.join(&hash), serde_json::to_vec(&rondine::operate::Ticket::new(hash.clone(), rt.now())).unwrap()).unwrap();
    let (status, body) = send().await;
    assert_eq!(status, 200, "{body}");
    let answer: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(answer["ok"]["tables"], json!(["notes", "logins", "seen"]));
    std::fs::write(tickets.join(&hash), serde_json::to_vec(&rondine::operate::Ticket::new(hash.clone(), rt.now() - 10.minutes())).unwrap()).unwrap();
    assert_eq!(send().await.0, 404, "an old ticket is worth nothing");
    let _ = std::fs::remove_dir_all(&dir);
}

async fn rondine_fetch_post(address: &str, req: RawRequest) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let host = address.trim_start_matches("http://");
    let mut stream = tokio::net::TcpStream::connect(host).await.unwrap();
    let key = req.header_str(rondine::operate::KEY_HEADER).unwrap().to_owned();
    let head = format!(
        "POST {} HTTP/1.1\r\nhost: {host}\r\n{}: {key}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        req.path,
        rondine::operate::KEY_HEADER,
        req.body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(&req.body).await.unwrap();
    let mut text = String::new();
    stream.read_to_string(&mut text).await.unwrap();
    let status = text.split_whitespace().nth(1).unwrap().parse().unwrap();
    let body = text.split("\r\n\r\n").nth(1).unwrap_or_default().to_owned();
    (status, body)
}

/// Every document of the source's notes, once, in the files that the export's state names.
async fn assert_export_has_each_once(src: &LocalRuntime, name: &str, m: &Manifest) {
    let exports = src.ctx().bucket::<Exports>();
    let mut keys = std::collections::BTreeSet::new();
    for file in &m.tables["notes"].files {
        let file = exports.get(transfer::part_key(name, "notes", file)).await.unwrap();
        for line in std::str::from_utf8(&file.bytes).unwrap().lines() {
            let line: transfer::Line = serde_json::from_str(line).unwrap();
            assert!(keys.insert((line.pk.unwrap(), line.sk.unwrap())), "a document is in the export twice");
        }
    }
    let there: std::collections::BTreeSet<_> = all(src, "notes").await.into_keys().collect();
    assert_eq!(keys, there, "the export doesn't have what the table has");
}

/// A step is repeated while the first one still runs, as after a connection that broke: both begin at the same
/// place, with pages of another size, and the state of the first is written last. With one file name for both,
/// the file of the second and the cursor of the first would remain, and four documents would be missing.
#[tokio::test]
async fn two_steps_at_once_lose_nothing() {
    let src = served("local-a").await;
    fill(&src).await;
    let exports = src.ctx().bucket::<Exports>();
    let begin = Ask::Begin { bucket: "exports".into(), name: "twice".into(), tables: data_tables(), buckets: None, since: None, with_files: false, restart: false };
    src.ask(begin).await.unwrap();
    let one = |page: usize| Ask::ExportTable { bucket: "exports".into(), name: "twice".into(), table: "notes".into(), step: Step { seconds: 0, page, pages: 1, ..Step::default() } };
    let state = "twice/state/tables/notes.json";
    // the first step, as far as its state
    src.ask(one(11)).await.unwrap();
    let first = exports.get(state).await.unwrap().bytes;
    // the second begins where the first began
    exports.delete(state).await.unwrap();
    src.ask(one(7)).await.unwrap();
    // and the first writes its state after it
    exports.put(state, first).await.unwrap();

    let m = transfer::export(&src, &ExportOptions { buckets: None, ..export_options("twice", Step { seconds: 0, page: 13, pages: 1, ..Step::default() }) }, &say).await.unwrap();
    assert_eq!(m.tables["notes"].docs, NOTES as u64);
    assert_export_has_each_once(&src, "twice", &m).await;
}

/// The same with real steps that run at the same time, many times over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exports_that_overlap_end_whole() {
    let src = served("local-a").await;
    fill(&src).await;
    let mut complete = None;
    for round in 0..50 {
        let runs = [5usize, 7, 11].map(|page| {
            let src = src.clone();
            tokio::spawn(async move {
                let step = Step { seconds: 0, page, pages: 1, part_bytes: 1500, ..Step::default() };
                transfer::export(&src, &ExportOptions { buckets: None, ..export_options("crowd", step) }, &say).await
            })
        });
        for run in runs {
            // one that ends while another still writes isn't complete, and says so
            match run.await.unwrap() {
                Ok(m) => complete = Some(m),
                Err(e) => assert!(transfer::passes(&e), "round {round}: {e}"),
            }
        }
        if complete.is_some() {
            break;
        }
    }
    // whatever was written last is what an import reads
    let m = transfer::show(&src, "exports", "crowd").await.unwrap().unwrap();
    assert!(m.finished_at.is_some() && complete.is_some(), "the export never ended");
    assert_export_has_each_once(&src, "crowd", &m).await;
}

/// `--with-files`: a step ends inside a page of files, and inside a large file, and the next one goes on there.
#[tokio::test]
async fn files_of_an_export_go_on_inside_a_page() {
    let (src, dst) = (served("local-a").await, served("local-b").await);
    fill(&src).await;
    let begin = Ask::Begin { bucket: "exports".into(), name: "slow".into(), tables: data_tables(), buckets: Some(vec!["photos".into()]), since: None, with_files: true, restart: false };
    src.ask(begin).await.unwrap();
    let step = Ask::ExportFiles { bucket: "exports".into(), name: "slow".into(), from: "photos".into(), step: Step { seconds: 0, ..Step::default() } };
    let (mut steps, mut inside) = (0, 0);
    loop {
        let state: transfer::FilesState = serde_json::from_value(src.ask(step.clone()).await.unwrap()).unwrap();
        steps += 1;
        inside += usize::from(state.resume.as_ref().is_some_and(|r| !r.upload.is_empty()));
        assert!(steps < 50, "the files never end");
        if state.done {
            assert_eq!((state.files, state.resume), (3, None));
            break;
        }
    }
    assert!(steps >= 4 && inside >= 1, "{steps} steps, {inside} of them ended inside the large file");
    let m = transfer::export(&src, &ExportOptions { with_files: true, ..export_options("slow", Step::default()) }, &say).await.unwrap();
    assert!(m.finished_at.is_some());
    let (from, to) = (src.ctx().bucket::<Exports>(), dst.ctx().bucket::<Exports>());
    let (mut cursor, mut keys) = (None, Vec::new());
    loop {
        let page = from.list("slow/", cursor).await.unwrap();
        keys.extend(page.items.into_iter().map(|f| f.key));
        cursor = page.cursor;
        if cursor.is_none() {
            break;
        }
    }
    for key in keys {
        let blob = from.get(&key).await.unwrap();
        let put = to.put(&key, blob.bytes);
        match blob.content_type {
            Some(t) => put.content_type(t).await.unwrap(),
            None => put.await.unwrap(),
        };
    }
    transfer::import(&dst, None, &import_options("slow", Step::default()), &(), &say).await.unwrap();
    assert_same(&src, &dst).await;
}

/// Large documents: a page of a scan and a file of the export end at a number of bytes, not only of documents.
#[tokio::test]
async fn large_documents_make_small_pages_and_files() {
    let (src, dst) = (served("local-a").await, served("local-b").await);
    let notes = src.ctx().table::<Note>();
    for i in 0..40 {
        let mut n = note(i);
        n.text = "y".repeat(300_000);
        notes.put(&n).await.unwrap();
    }
    let docs = src.ctx().platform().docs();
    let (mut cursor, mut seen) = (None, 0);
    loop {
        let page = docs.scan(ScanRequest { table: "notes".into(), cursor, limit: 500, max_bytes: Some(1_000_000) }).await.unwrap();
        // the one that reaches the limit is the last of its page
        assert!((1..=4).contains(&page.items.len()), "a page of {} documents of 300 KB", page.items.len());
        seen += page.items.len();
        cursor = page.cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen, 40);
    // without a limit of bytes, all of them are one page
    assert_eq!(docs.scan(ScanRequest { table: "notes".into(), cursor: None, limit: 500, max_bytes: None }).await.unwrap().items.len(), 40);

    let m = transfer::export(&src, &ExportOptions { buckets: None, ..export_options("large", Step::default()) }, &say).await.unwrap();
    assert!(m.tables["notes"].files.len() >= 3, "{} files for 12 MB", m.tables["notes"].files.len());
    for file in &m.tables["notes"].files {
        let size = src.ctx().bucket::<Exports>().head(transfer::part_key("large", "notes", file)).await.unwrap().unwrap().size;
        assert!(size <= (4 << 20) + 400_000, "a file of {size} bytes");
    }
    transfer::import(&dst, Some(&src), &import_options("large", Step::default()), &(), &say).await.unwrap();
    assert_eq!(all(&dst, "notes").await.len(), 40);
}

#[tokio::test]
async fn a_version_in_the_future_is_refused() {
    let dst = served("local-b").await;
    let exports = dst.ctx().bucket::<Exports>();
    let ahead = dst.now().as_millis() + 3_600_000;
    let line = json!({ "body": { "owner": "zoe", "id": "a", "tag": "red", "text": "", "expires": null }, "version": format!("{ahead}-0") });
    exports.put("future/tables/notes/1.jsonl", format!("{line}\n")).await.unwrap();
    let e = transfer::import(&dst, None, &import_options("future", Step::default()), &(), &say).await.unwrap_err();
    assert!(e.kind() == ErrorKind::Invalid && e.message().contains("is in the future"), "{e}");
    assert!(all(&dst, "notes").await.is_empty());
    // and the clock stayed where it was
    let written = dst.ctx().table::<Note>().put(&note(1)).await.unwrap();
    assert!(written.version.millis < ahead);
}

/// From the review: a file is deleted from the live bucket while an export is inside a page of files. The
/// position in the page is a key, so no other file is left out.
#[tokio::test]
async fn a_deleted_file_hides_no_other() {
    let src = served("local-a").await;
    let photos = src.ctx().bucket::<Photos>();
    for key in ["a", "b", "c", "d"] {
        photos.put(key, key.as_bytes().to_vec()).await.unwrap();
    }
    let begin = Ask::Begin { bucket: "exports".into(), name: "live".into(), tables: data_tables(), buckets: Some(vec!["photos".into()]), since: None, with_files: true, restart: false };
    src.ask(begin).await.unwrap();
    let step = Ask::ExportFiles { bucket: "exports".into(), name: "live".into(), from: "photos".into(), step: Step { seconds: 0, ..Step::default() } };
    let first: transfer::FilesState = serde_json::from_value(src.ask(step.clone()).await.unwrap()).unwrap();
    assert_eq!(first.resume.as_ref().map(|r| r.key.as_str()), Some("live/files/photos/b"), "the step ended inside the page");
    photos.delete("a").await.unwrap();
    for _ in 0..20 {
        let s: transfer::FilesState = serde_json::from_value(src.ask(step.clone()).await.unwrap()).unwrap();
        if s.done {
            break;
        }
    }
    let m = transfer::export(&src, &ExportOptions { with_files: true, ..export_options("live", Step::default()) }, &say).await.unwrap();
    assert!(m.finished_at.is_some());
    let page = src.ctx().bucket::<Exports>().list("live/files/", None).await.unwrap();
    let keys: Vec<_> = page.items.iter().map(|f| f.key.clone()).collect();
    for key in ["b", "c", "d"] {
        assert!(keys.iter().any(|k| k.ends_with(&format!("/{key}"))), "`{key}` is missing in a complete export: {keys:?}");
    }
}

/// A large file is replaced, or deleted, while its upload is half done: the parts so far are not mixed with the
/// new file's, and the files after it arrive.
#[tokio::test]
async fn a_replaced_file_begins_again() {
    let src = served("local-a").await;
    let photos = src.ctx().bucket::<Photos>();
    let (old, new): (Vec<u8>, Vec<u8>) = (vec![1; BIG], vec![2; BIG]);
    for (name, replace) in [("same-size", Some(new.clone())), ("other-size", Some(vec![3; BIG + 7])), ("deleted", None)] {
        photos.put("big", old.clone()).await.unwrap();
        photos.put("z", "last").await.unwrap();
        let begin = Ask::Begin { bucket: "exports".into(), name: name.into(), tables: data_tables(), buckets: Some(vec!["photos".into()]), since: None, with_files: true, restart: false };
        src.ask(begin).await.unwrap();
        let step = Ask::ExportFiles { bucket: "exports".into(), name: name.into(), from: "photos".into(), step: Step { seconds: 0, ..Step::default() } };
        let first: transfer::FilesState = serde_json::from_value(src.ask(step.clone()).await.unwrap()).unwrap();
        assert!(first.resume.as_ref().is_some_and(|r| !r.upload.is_empty() && r.next_part == 2), "{name}: the step ended inside the file: {first:?}");
        match &replace {
            Some(bytes) => drop(photos.put("big", bytes.clone()).await.unwrap()),
            None => photos.delete("big").await.unwrap(),
        }
        for _ in 0..20 {
            let s: transfer::FilesState = serde_json::from_value(src.ask(step.clone()).await.unwrap()).unwrap();
            if s.done {
                break;
            }
        }
        let exports = src.ctx().bucket::<Exports>();
        let copied = exports.head(format!("{name}/files/photos/big")).await.unwrap();
        match replace {
            Some(bytes) => assert!(exports.get(format!("{name}/files/photos/big")).await.unwrap().bytes == bytes, "{name}: old and new parts are mixed"),
            None => assert!(copied.is_none(), "{name}: a file that is gone was exported"),
        }
        assert_eq!(&exports.get(format!("{name}/files/photos/z")).await.unwrap().bytes[..], b"last", "{name}");
    }
}

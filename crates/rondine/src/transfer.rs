//! `rondine export` and `rondine import`: copying an app's documents and files to another target.
//!
//! The app does the copying, inside its cloud. The command only sends it [`Ask`]s through [`crate::operate`]:
//! each is a short step that says where the next one goes on, so a copy that stopped continues when the command
//! runs again. [`export`] and [`import`] are the loops of the command, over any [`Target`].
//!
//! An export is a folder in one of the app's buckets:
//!
//! ```text
//! <name>/manifest.json                   what was exported, and how far it got
//! <name>/tables/<table>/000001.jsonl     one document per line ([`Line`])
//! <name>/files/<bucket>/<key>            a file as it is (`--with-files`, or put there by hand)
//! ```
//!
//! An import writes every line with [`DocStore::apply_replicated`], under the version the line has, so it can be
//! repeated and never replaces a newer document. Data from elsewhere needs only `{"body": {..}}` per line: the
//! keys and index entries come from the entity's code. See `docs/design/export-import.md`.

use crate::app::App;
use crate::blob::{BlobStore, ByteRange, PresignMethod};
use crate::ctx::Ctx;
use crate::encrypted::Seal;
use crate::entity::{Hlc, Meta, TableDescriptor};
use crate::error::{Error, ErrorKind, Result};
use crate::fetch::FetchRequest;
use crate::http::{HeaderMap, HeaderValue, Method};
use crate::limits::{MAX_DOC_BYTES, MAX_KEY_BYTES};
use crate::store::{ReplicatedWrite, ScanRequest, StoredDoc};
use crate::time::Timestamp;
use crate::upload::UploadAt;
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

/// The name of the operation in [`crate::operate::Operation`].
pub const OPERATION: &str = "transfer";
/// The version of the format, in the manifest.
pub const FORMAT: u32 = 1;
/// Tables that are never copied: a run is driven by timers and messages, which stay behind.
pub const LEFT_OUT: [&str; 2] = ["workflow-runs", "job-runs"];
/// The origin of a line that has none.
pub const IMPORT_ORIGIN: &str = "import";
/// How long the URLs are valid that a source hands out.
const URL_LIFE: Duration = Duration::from_secs(6 * 3600);

// ------------------------------------------------------------------ the format

/// One document in a `.jsonl` file. Only `body` is needed, or `pk`, `sk` and `deleted` for a deleted one.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Line {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pk: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sk: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deleted: bool,
    /// `<milliseconds>-<counter>`: the version the document had where it came from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    /// `2027-01-01T10:00:00.000Z`, or milliseconds since 1970.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<Value>,
}

impl Line {
    pub fn of(doc: &StoredDoc) -> Line {
        let deleted = doc.meta.deleted || doc.body.is_none();
        Line {
            pk: Some(doc.pk.clone()),
            sk: Some(doc.sk.clone()),
            body: if deleted { None } else { doc.body.clone() },
            deleted,
            version: Some(format!("{}-{}", doc.meta.version.millis, doc.meta.version.counter)),
            origin: Some(doc.meta.origin.clone()),
            updated_at: Some(doc.meta.updated_at.to_string().into()),
        }
    }

    fn version(&self) -> Result<Option<Hlc>> {
        let Some(text) = &self.version else { return Ok(None) };
        let parsed = text.rsplit_once('-').and_then(|(ms, c)| Some(Hlc { millis: ms.parse().ok()?, counter: c.parse().ok()? }));
        parsed.map(Some).ok_or_else(|| Error::invalid(format!("`{text}` is not a version such as `1800000000000-0`")))
    }

    fn updated_at(&self) -> Result<Option<Timestamp>> {
        match &self.updated_at {
            None => Ok(None),
            Some(Value::Number(n)) => Ok(n.as_i64().map(Timestamp::from_millis)),
            Some(Value::String(s)) => Timestamp::parse_rfc3339(s).map(Some).ok_or_else(|| Error::invalid(format!("`{s}` is not a time such as `2027-01-01T10:00:00Z`"))),
            Some(other) => Err(Error::invalid(format!("`{other}` is not a time"))),
        }
    }
}

/// How far the export of one table is.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TableState {
    /// The names of the files written so far, in `tables/<table>/`, in order. Only these belong to the export:
    /// a step that was repeated while the first one still ran leaves files that no state names.
    #[serde(default)]
    pub files: Vec<String>,
    /// How many those are.
    pub parts: u32,
    pub docs: u64,
    pub bytes: u64,
    pub done: bool,
    /// Where the scan goes on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// How far the copy of one bucket into the export is (`--with-files`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct FilesState {
    pub files: u64,
    pub bytes: u64,
    pub done: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Where the page of files after `cursor` goes on, if a step ended inside it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<Resume>,
}

/// `<name>/manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub format: u32,
    pub app: String,
    pub name: String,
    pub started_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
    /// Only documents changed at or after this moment are in it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<Timestamp>,
    pub tables: BTreeMap<String, TableState>,
    /// The app's buckets that an import copies.
    pub buckets: Vec<String>,
    /// The state of each bucket's copy below `files/`; empty without `--with-files`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub files: BTreeMap<String, FilesState>,
    /// Fingerprints of the encryption keys, by number; empty if no table has encrypted fields.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub keys: BTreeMap<String, String>,
}

impl Manifest {
    pub fn with_files(&self) -> bool {
        !self.files.is_empty()
    }
}

/// The key of a table's file with this name.
pub fn part_key(name: &str, table: &str, file: &str) -> String {
    format!("{name}/tables/{table}/{file}")
}

fn tables_prefix(name: &str, table: &str) -> String {
    format!("{name}/tables/{table}/")
}

/// Where the files of a bucket are in an export.
pub fn files_prefix(name: &str, bucket: &str) -> String {
    format!("{name}/files/{bucket}/")
}

fn manifest_key(name: &str) -> String {
    format!("{name}/manifest.json")
}

fn check_name(name: &str) -> Result<()> {
    let ok = !name.is_empty() && name.len() <= 100 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)) && !name.starts_with('.');
    if ok { Ok(()) } else { Err(Error::invalid(format!("`{name}` can't be the name of an export: use letters, digits, `-`, `_` and `.`"))) }
}

// ------------------------------------------------------------------- the steps

/// How much one step does. The defaults are for a real app; tests use small ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Step {
    /// A step ends after this time, and the answer says where the next one goes on.
    pub seconds: u64,
    /// A file of documents is closed at this size.
    pub part_bytes: usize,
    /// Documents per page of a scan.
    pub page: usize,
    /// A page of a scan ends at this many bytes, where the store has no limit of its own.
    pub page_bytes: usize,
    /// The most pages of a scan in a step.
    pub pages: usize,
    /// The most lines of an import in a step.
    pub lines: usize,
    /// Files are copied in pieces of this size, which is also the memory it takes.
    pub chunk_bytes: u64,
    /// Documents written at the same time.
    pub writes: usize,
}

impl Default for Step {
    fn default() -> Self {
        Step { seconds: 12, part_bytes: 4 << 20, page: 500, page_bytes: 4 << 20, pages: usize::MAX, lines: usize::MAX, chunk_bytes: 8 << 20, writes: 16 }
    }
}

/// Where a step reads from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    /// A URL that another app signed: `GET`, with `Range`.
    Url(String),
    /// A file in one of this app's buckets.
    Own { bucket: String, key: String },
}

/// A file to copy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileItem {
    /// Its key at the destination.
    pub key: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// What the source's listing says it is, to see that it is still the same file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    pub source: Source,
}

/// The file that the next step goes on with. It is named by its key, not by its place in a listing: the
/// bucket is live, and a file that is deleted before it would move every later one forward.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resume {
    /// The key at the destination. Files with a key before it are done.
    pub key: String,
    /// The size and the etag that the file had when its upload began. If it has others now, it was replaced, and
    /// its parts so far are of another file.
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    /// The upload in parts that is begun; empty if the file isn't begun.
    pub upload: String,
    pub next_part: u32,
}

/// What the command asks the app. Every variant is one step, and can be repeated.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "ask", rename_all = "snake_case")]
pub enum Ask {
    /// Starts an export, or finds the one with this name. Answer: [`Manifest`].
    Begin {
        bucket: String,
        name: String,
        tables: Option<Vec<String>>,
        buckets: Option<Vec<String>>,
        since: Option<Timestamp>,
        with_files: bool,
        /// Forget what an export with this name has done.
        restart: bool,
    },
    /// Writes more of a table. Answer: [`TableState`].
    ExportTable { bucket: String, name: String, table: String, #[serde(default)] step: Step },
    /// Copies more of a bucket into the export. Answer: [`FilesState`].
    ExportFiles { bucket: String, name: String, from: String, #[serde(default)] step: Step },
    /// Writes the manifest with all states, finished if everything is. Answer: [`Manifest`].
    Finish { bucket: String, name: String },
    /// Answer: the [`Manifest`], or `null` for a folder without one.
    Show { bucket: String, name: String },
    /// The files of a table in an export. Answer: [`Listing`].
    Parts { bucket: String, name: String, table: String, cursor: Option<String>, presign: bool },
    /// The files of a bucket below a prefix. Answer: [`Listing`].
    Files { bucket: String, prefix: String, cursor: Option<String>, limit: usize, presign: bool },
    /// Whether this app can take an import: the same encryption keys, and the tables and buckets. Answer: [`Checked`].
    Check { keys: BTreeMap<String, String>, tables: Option<Vec<String>>, buckets: Option<Vec<String>> },
    /// Writes the lines of one file from `from_line` on. Answer: [`PartDone`].
    ImportPart {
        table: String,
        source: Source,
        from_line: usize,
        /// The version of lines that have none, in milliseconds.
        begun: i64,
        #[serde(default)]
        step: Step,
    },
    /// Copies files into a bucket. Answer: [`FilesDone`].
    ImportFiles {
        bucket: String,
        files: Vec<FileItem>,
        /// Also copy a file that is there with the same size.
        all: bool,
        resume: Option<Resume>,
        #[serde(default)]
        step: Step,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Listed {
    pub key: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Listing {
    pub items: Vec<Listed>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checked {
    /// The tables this app can import into.
    pub tables: Vec<String>,
    pub buckets: Vec<String>,
    /// This app's clock, in milliseconds.
    pub now: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PartDone {
    /// Lines that were written.
    pub applied: u64,
    /// Lines that the table already had in this version or a newer one.
    pub unchanged: u64,
    /// `None`: the file is done.
    pub next_line: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct FilesDone {
    pub copied: u64,
    pub skipped: u64,
    pub bytes: u64,
    pub resume: Option<Resume>,
}

fn pretty<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec_pretty(value)?)
}

impl Ask {
    /// The limits of the step, if it has some: the command lowers them for a runtime that allows less.
    pub fn step_mut(&mut self) -> Option<&mut Step> {
        match self {
            Ask::ExportTable { step, .. } | Ask::ExportFiles { step, .. } | Ask::ImportPart { step, .. } | Ask::ImportFiles { step, .. } => Some(step),
            _ => None,
        }
    }
}

/// A version that is further ahead of the destination's clock than this is refused: the store's clock follows
/// what it writes, so one wrong line would move every later write into the future.
const AHEAD_MS: i64 = 10 * 60 * 1000;

/// Cuts lines into files of about `bytes`, at the end of a line.
fn files_of(lines: &[u8], bytes: usize) -> Vec<&[u8]> {
    let (mut files, mut start, mut at) = (Vec::new(), 0, 0);
    while at < lines.len() {
        at = lines[at..].iter().position(|b| *b == b'\n').map_or(lines.len(), |n| at + n + 1);
        if at - start >= bytes.max(1) || at == lines.len() {
            files.push(&lines[start..at]);
            start = at;
        }
    }
    files
}

fn answer<T: Serialize>(value: T) -> Result<Value> {
    Ok(serde_json::to_value(value)?)
}

/// Does one step. [`App::handle_operation`] calls it, after the adapter checked who asks.
pub(crate) fn handle<'a>(app: &'a App, ctx: &'a Ctx, input: Value) -> futures::future::BoxFuture<'a, Result<Value>> {
    // boxed with one lifetime: the compiler can't show that the steps are `Send` for every lifetime of their arguments
    Box::pin(step(app, ctx, input))
}

async fn step(app: &App, ctx: &Ctx, input: Value) -> Result<Value> {
    let ask: Ask = serde_json::from_value(input).map_err(|e| Error::invalid(format!("not a step of an export or import: {e}")))?;
    let w = Work { app, ctx, blobs: ctx.platform().blobs() };
    match ask {
        Ask::Begin { bucket, name, tables, buckets, since, with_files, restart } => answer(w.begin(&bucket, &name, tables, buckets, since, with_files, restart).await?),
        Ask::ExportTable { bucket, name, table, step } => answer(w.export_table(&bucket, &name, &table, step).await?),
        Ask::ExportFiles { bucket, name, from, step } => answer(w.export_files(&bucket, &name, &from, step).await?),
        Ask::Finish { bucket, name } => answer(w.finish(&bucket, &name).await?),
        Ask::Show { bucket, name } => {
            w.export_bucket(&bucket)?;
            check_name(&name)?;
            match w.manifest(&bucket, &name).await? {
                Some(m) => answer(w.with_states(&bucket, m).await?),
                None => Ok(Value::Null),
            }
        }
        Ask::Parts { bucket, name, table, cursor, presign } => {
            w.export_bucket(&bucket)?;
            check_name(&name)?;
            answer(w.parts(&bucket, &name, &table, cursor, presign).await?)
        }
        Ask::Files { bucket, prefix, cursor, limit, presign } => {
            w.bucket(&bucket)?;
            answer(w.list(&bucket, &prefix, cursor, limit.clamp(1, 1000), presign).await?)
        }
        Ask::Check { keys, tables, buckets } => answer(w.check(keys, tables, buckets).await?),
        Ask::ImportPart { table, source, from_line, begun, step } => answer(w.import_part(&table, &source, from_line, begun, step).await?),
        Ask::ImportFiles { bucket, files, all, resume, step } => {
            w.bucket(&bucket)?;
            answer(w.copy_files(&bucket, &files, all, resume, ctx.now() + Duration::from_secs(step.seconds), step).await?)
        }
    }
}

struct Work<'a> {
    app: &'a App,
    ctx: &'a Ctx,
    blobs: Arc<dyn BlobStore>,
}

impl Work<'_> {
    fn bucket(&self, name: &str) -> Result<()> {
        match self.app.bucket_descriptors().iter().any(|b| b.name == name) {
            true => Ok(()),
            false => Err(Error::invalid(format!("the app `{}` has no bucket `{name}`", self.app.name()))),
        }
    }

    /// The bucket with exports: one the app declares, like any other.
    fn export_bucket(&self, name: &str) -> Result<()> {
        self.bucket(name).map_err(|e| Error::invalid(format!("{}; declare one for exports with `#[derive(Bucket)]` and `.bucket::<..>()`, and deploy", e.message())))
    }

    fn table(&self, name: &str) -> Result<&TableDescriptor> {
        let found = self.app.table_descriptors().iter().find(|t| t.name == name);
        found.ok_or_else(|| Error::invalid(format!("the app `{}` has no table `{name}`", self.app.name())))
    }

    /// The tables an export or import is about, unless others are named.
    fn tables(&self) -> Vec<String> {
        self.app.table_descriptors().iter().map(|t| t.name.to_owned()).filter(|t| !LEFT_OUT.contains(&t.as_str())).collect()
    }

    async fn json<T: DeserializeOwned>(&self, bucket: &str, key: &str) -> Result<Option<T>> {
        // the parsing is outside of the future, which is `Send` for every lifetime only then
        fn parse<T: DeserializeOwned>(bucket: &str, key: &str, bytes: Option<Bytes>) -> Result<Option<T>> {
            let Some(bytes) = bytes else { return Ok(None) };
            serde_json::from_slice(&bytes).map(Some).map_err(|e| Error::invalid(format!("{bucket}/{key} is not what an export has there: {e}")))
        }
        parse(bucket, key, self.bytes(bucket, key).await?)
    }

    async fn bytes(&self, bucket: &str, key: &str) -> Result<Option<Bytes>> {
        Ok(self.blobs.get(bucket, key).await?.map(|b| b.bytes))
    }

    async fn put_json(&self, bucket: &str, key: &str, value: Result<Vec<u8>>) -> Result<()> {
        self.blobs.put(bucket, key, value?.into(), Some("application/json".into())).await.map(|_| ())
    }

    async fn manifest(&self, bucket: &str, name: &str) -> Result<Option<Manifest>> {
        let found: Option<Manifest> = self.json(bucket, &manifest_key(name)).await?;
        match found {
            Some(m) if m.format != FORMAT => Err(Error::invalid(format!("{bucket}/{name} has the format {}, and this version of Rondine reads {FORMAT}", m.format))),
            m => Ok(m),
        }
    }

    async fn started(&self, bucket: &str, name: &str) -> Result<Manifest> {
        self.export_bucket(bucket)?;
        check_name(name)?;
        self.manifest(bucket, name).await?.ok_or_else(|| Error::not_found(format!("no export `{name}` in the bucket `{bucket}`")))
    }

    fn table_state_key(name: &str, table: &str) -> String {
        format!("{name}/state/tables/{table}.json")
    }

    fn files_state_key(name: &str, bucket: &str) -> String {
        format!("{name}/state/files/{bucket}.json")
    }

    /// The manifest with the states that the steps keep in files of their own, so that two can run at once.
    async fn with_states(&self, bucket: &str, mut m: Manifest) -> Result<Manifest> {
        for (table, state) in m.tables.iter_mut() {
            if let Some(s) = self.json(bucket, &Self::table_state_key(&m.name, table)).await? {
                *state = s;
            }
        }
        for (from, state) in m.files.iter_mut() {
            if let Some(s) = self.json(bucket, &Self::files_state_key(&m.name, from)).await? {
                *state = s;
            }
        }
        Ok(m)
    }

    #[allow(clippy::too_many_arguments)]
    async fn begin(&self, bucket: &str, name: &str, tables: Option<Vec<String>>, buckets: Option<Vec<String>>, since: Option<Timestamp>, with_files: bool, restart: bool) -> Result<Manifest> {
        self.export_bucket(bucket)?;
        check_name(name)?;
        let tables = tables.unwrap_or_else(|| self.tables());
        for t in &tables {
            self.table(t)?;
        }
        let buckets = match buckets {
            Some(named) => named,
            None => self.app.bucket_descriptors().iter().map(|b| b.name.to_owned()).filter(|b| b != bucket).collect(),
        };
        for b in &buckets {
            self.bucket(b)?;
            if b == bucket {
                return Err(Error::invalid(format!("`{bucket}` has the export itself, so it can't be copied")));
            }
        }
        let same = |m: &Manifest| {
            m.tables.keys().eq(tables.iter().collect::<BTreeSet<_>>()) && m.buckets == buckets && m.since == since && m.with_files() == with_files
        };
        match self.manifest(bucket, name).await? {
            Some(m) if !restart && same(&m) => return self.with_states(bucket, m).await,
            Some(_) if !restart => {
                return Err(Error::conflict(format!("the export `{name}` was started with other tables, buckets or options; repeat those, or use `--restart` or another `--name`")));
            }
            Some(old) => {
                // what an import reads is counted in the states, so files that stay behind don't matter
                for table in old.tables.keys() {
                    self.blobs.delete(bucket, &Self::table_state_key(name, table)).await?;
                }
                for from in old.files.keys() {
                    self.blobs.delete(bucket, &Self::files_state_key(name, from)).await?;
                }
            }
            None => {}
        }
        let mut keys = BTreeMap::new();
        let encrypted: Vec<&'static str> = tables.iter().filter_map(|t| self.table(t).ok()).flat_map(|t| t.encrypted.iter().copied()).collect();
        if !encrypted.is_empty() {
            keys = self.fingerprints().await?;
        }
        let m = Manifest {
            format: FORMAT,
            app: self.app.name().to_owned(),
            name: name.to_owned(),
            started_at: self.ctx.now(),
            finished_at: None,
            since,
            tables: tables.into_iter().map(|t| (t, TableState::default())).collect(),
            files: if with_files { buckets.iter().map(|b| (b.clone(), FilesState::default())).collect() } else { BTreeMap::new() },
            buckets,
            keys,
        };
        self.put_json(bucket, &manifest_key(name), pretty(&m)).await?;
        Ok(m)
    }

    async fn export_table(&self, bucket: &str, name: &str, table: &str, step: Step) -> Result<TableState> {
        let m = self.started(bucket, name).await?;
        if !m.tables.contains_key(table) {
            return Err(Error::invalid(format!("the export `{name}` doesn't have the table `{table}`")));
        }
        let state_key = Self::table_state_key(name, table);
        let mut state: TableState = self.json(bucket, &state_key).await?.unwrap_or_default();
        let docs = self.ctx.platform().docs();
        let deadline = self.ctx.now() + Duration::from_secs(step.seconds);
        let mut pages = 0;
        while !state.done {
            let (mut lines, mut count, mut cursor) = (Vec::new(), 0u64, state.cursor.clone());
            let end = loop {
                let request = ScanRequest { table: table.to_owned(), cursor, limit: step.page.max(1), max_bytes: Some(step.page_bytes.max(1)) };
                let page = docs.scan(request).await?;
                pages += 1;
                for doc in page.items.iter().filter(|d| m.since.is_none_or(|since| d.meta.updated_at >= since)) {
                    serde_json::to_writer(&mut lines, &Line::of(doc))?;
                    lines.push(b'\n');
                    count += 1;
                }
                cursor = page.cursor;
                if cursor.is_none() {
                    break true;
                }
                if lines.len() >= step.part_bytes || pages >= step.pages || self.ctx.now() >= deadline {
                    break false;
                }
            };
            // The files first, then the state, which names them and says where the scan goes on. A file has a
            // name that no other step uses: if a step is repeated while the first one still runs, each writes
            // files of its own, and whichever state is written last is whole: its files and its cursor belong
            // together. With one name for both, the file of one and the cursor of the other could remain.
            for file in files_of(&lines, step.part_bytes) {
                let file_name = format!("{:06}-{}.jsonl", state.files.len() + 1, self.ctx.ulid().to_string().to_lowercase());
                self.blobs.put(bucket, &part_key(name, table, &file_name), Bytes::copy_from_slice(file), Some("application/x-ndjson".into())).await?;
                state.bytes += file.len() as u64;
                state.files.push(file_name);
            }
            state.parts = state.files.len() as u32;
            state.docs += count;
            state.cursor = cursor;
            state.done = end;
            self.put_json(bucket, &state_key, pretty(&state)).await?;
            if pages >= step.pages || self.ctx.now() >= deadline {
                break;
            }
        }
        Ok(state)
    }

    async fn export_files(&self, bucket: &str, name: &str, from: &str, step: Step) -> Result<FilesState> {
        let m = self.started(bucket, name).await?;
        if !m.files.contains_key(from) {
            return Err(Error::invalid(format!("the export `{name}` doesn't copy the files of `{from}`")));
        }
        let state_key = Self::files_state_key(name, from);
        let mut state: FilesState = self.json(bucket, &state_key).await?.unwrap_or_default();
        let deadline = self.ctx.now() + Duration::from_secs(step.seconds);
        let prefix = files_prefix(name, from);
        while !state.done {
            // the page is listed again in each step, and may have changed: the position in it is a key
            let page = self.listed(from, "", state.cursor.clone(), 20).await?;
            let files: Vec<FileItem> = page
                .items
                .iter()
                .map(|f| FileItem { key: format!("{prefix}{}", f.key), size: f.size, content_type: f.content_type.clone(), etag: Some(f.etag.clone()), source: Source::Own { bucket: from.to_owned(), key: f.key.clone() } })
                .collect();
            let resume = state.resume.take();
            let going = resume.clone().filter(|r| !r.upload.is_empty());
            let copied = match (self.copy_files(bucket, &files, true, resume, deadline, step).await, going) {
                (Ok(copied), _) => copied,
                // the upload was completed by a step whose answer was lost, or by one that ran at the same time:
                // that file begins again
                (Err(e), Some(was)) if e.kind() == ErrorKind::NotFound => {
                    state.resume = Some(Resume { upload: String::new(), next_part: 0, ..was });
                    self.put_json(bucket, &state_key, pretty(&state)).await?;
                    continue;
                }
                (Err(e), _) => return Err(e),
            };
            if copied.resume.is_some() {
                // the time is over inside the page: the next step goes on at this file, and at this part of it
                state.resume = copied.resume;
                self.put_json(bucket, &state_key, pretty(&state)).await?;
                break;
            }
            state.files += files.len() as u64;
            state.bytes += files.iter().map(|f| f.size).sum::<u64>();
            state.cursor = page.cursor;
            state.done = state.cursor.is_none();
            self.put_json(bucket, &state_key, pretty(&state)).await?;
            if self.ctx.now() >= deadline || step.pages == 1 {
                break;
            }
        }
        Ok(state)
    }

    async fn finish(&self, bucket: &str, name: &str) -> Result<Manifest> {
        let mut m = self.started(bucket, name).await?;
        m = self.with_states(bucket, m).await?;
        if m.finished_at.is_none() && m.tables.values().all(|t| t.done) && m.files.values().all(|f| f.done) {
            m.finished_at = Some(self.ctx.now());
        }
        self.put_json(bucket, &manifest_key(name), pretty(&m)).await?;
        Ok(m)
    }

    /// The files of a table that an import reads: the ones the export's state names, or, in a folder that
    /// Rondine didn't write, every `.jsonl` file.
    async fn parts(&self, bucket: &str, name: &str, table: &str, cursor: Option<String>, presign: bool) -> Result<Listing> {
        let Some(m) = self.manifest(bucket, name).await? else {
            let mut found = self.list(bucket, &tables_prefix(name, table), cursor, 20, presign).await?;
            found.items.retain(|i| i.key.ends_with(".jsonl"));
            return Ok(found);
        };
        let files = m.tables.get(table).map(|t| t.files.as_slice()).unwrap_or_default();
        let from: usize = match cursor {
            Some(c) => c.parse().map_err(|_| Error::invalid("malformed cursor"))?,
            None => 0,
        };
        let mut items = Vec::new();
        for file in files.iter().skip(from).take(20) {
            let key = part_key(name, table, file);
            let url = match presign {
                true => Some(self.blobs.presign(bucket, &key, PresignMethod::Get, URL_LIFE).await?.url),
                false => None,
            };
            items.push(Listed { key, size: 0, content_type: None, etag: None, url });
        }
        let next = from + items.len();
        Ok(Listing { items, cursor: (next < files.len()).then(|| next.to_string()) })
    }

    /// A page of a bucket's files, each with its content type. A listing of S3 doesn't name the types, so a file
    /// without one is asked for by itself; without this, files from AWS would arrive without their type.
    async fn listed(&self, bucket: &str, prefix: &str, cursor: Option<String>, limit: usize) -> Result<crate::blob::BlobList> {
        let mut page = self.blobs.list(bucket, prefix, cursor, limit).await?;
        let untyped: Vec<usize> = page.items.iter().enumerate().filter(|(_, f)| f.content_type.is_none()).map(|(i, _)| i).collect();
        let heads = futures::future::join_all(untyped.iter().map(|i| self.blobs.head(bucket, &page.items[*i].key))).await;
        for (i, head) in untyped.into_iter().zip(heads) {
            // one that is gone by now is found gone when it is copied
            if let Some(head) = head? {
                page.items[i].content_type = head.content_type;
            }
        }
        Ok(page)
    }

    async fn list(&self, bucket: &str, prefix: &str, cursor: Option<String>, limit: usize, presign: bool) -> Result<Listing> {
        let page = self.listed(bucket, prefix, cursor, limit).await?;
        let mut items = Vec::with_capacity(page.items.len());
        for f in page.items {
            let url = match presign {
                true => Some(self.blobs.presign(bucket, &f.key, PresignMethod::Get, URL_LIFE).await?.url),
                false => None,
            };
            items.push(Listed { key: f.key, size: f.size, content_type: f.content_type, etag: Some(f.etag), url });
        }
        Ok(Listing { items, cursor: page.cursor })
    }

    /// By the number of the key, as text: a number can't be the key of a map in every JSON this passes through.
    async fn fingerprints(&self) -> Result<BTreeMap<String, String>> {
        let prints = Seal::new(self.ctx.platform().clone(), &["-"]).fingerprints().await?;
        Ok(prints.into_iter().map(|(n, print)| (n.to_string(), print)).collect())
    }

    async fn check(&self, keys: BTreeMap<String, String>, tables: Option<Vec<String>>, buckets: Option<Vec<String>>) -> Result<Checked> {
        for t in tables.iter().flatten() {
            self.table(t)?;
        }
        for b in buckets.iter().flatten() {
            self.bucket(b)?;
        }
        if !keys.is_empty() {
            let own = self.fingerprints().await?;
            let other: Vec<String> = keys.iter().filter(|(n, print)| own.get(*n) != Some(*print)).map(|(n, _)| n.clone()).collect();
            if !other.is_empty() {
                return Err(Error::precondition_failed(format!(
                    "the encryption key{} {} of this target {} not the one the export was made with, so its encrypted fields could never be read here; copy the keys with `--copy-keys`",
                    if other.len() == 1 { "" } else { "s" },
                    other.join(", "),
                    if other.len() == 1 { "is" } else { "are" },
                )));
            }
        }
        let buckets = self.app.bucket_descriptors().iter().map(|b| b.name.to_owned()).collect();
        Ok(Checked { tables: self.tables(), buckets, now: self.ctx.now().as_millis() })
    }

    /// The whole of a source, which is at most a file of documents.
    async fn read(&self, source: &Source) -> Result<Bytes> {
        match source {
            Source::Url(url) => Ok(self.fetch(url, None).await?.1),
            Source::Own { bucket, key } => {
                self.bucket(bucket)?;
                let found = self.blobs.get(bucket, key).await?;
                Ok(found.ok_or_else(|| Error::not_found(format!("no file {bucket}/{key}")))?.bytes)
            }
        }
    }

    /// `GET`, with a range; the status and the body.
    async fn fetch(&self, url: &str, range: Option<(u64, u64)>) -> Result<(u16, Bytes)> {
        let mut headers = HeaderMap::new();
        if let Some((start, end)) = range {
            let value = HeaderValue::from_str(&format!("bytes={start}-{}", end - 1)).map_err(|e| Error::internal(e.to_string()))?;
            headers.insert("range", value);
        }
        let req = FetchRequest {
            method: Method::GET,
            url: url.to_owned(),
            headers,
            body: Bytes::new(),
            timeout: Duration::from_secs(100),
            follow_redirects: false,
            service: None,
            // whoever has the URL can read the file
            confidential: true,
            public_only: false,
        };
        let res = self.ctx.platform().fetch(req).await?;
        match res.status.as_u16() {
            s @ (200 | 206) => Ok((s, res.body)),
            s @ (401 | 403) => Err(Error::unavailable(format!("the source refused its own URL with HTTP {s}; it may have expired, so run the command again"))),
            404 => Err(Error::not_found("the source doesn't have the file any more")),
            s => Err(Error::unavailable(format!("the source answered with HTTP {s}"))),
        }
    }

    async fn piece(&self, source: &Source, start: u64, end: u64, size: u64) -> Result<Bytes> {
        let bytes = match source {
            Source::Url(url) => match self.fetch(url, Some((start, end))).await? {
                (206, body) => body,
                // a server that ignores the range
                (_, body) if body.len() as u64 == size => body.slice(start as usize..end as usize),
                _ => return Err(Error::unavailable("the source doesn't answer with the part of the file that was asked for")),
            },
            Source::Own { bucket, key } => {
                let found = self.blobs.get_range(bucket, key, ByteRange::From { start, end: Some(end) }).await?;
                found.ok_or_else(|| Error::not_found(format!("no file {bucket}/{key}")))?.bytes
            }
        };
        match bytes.len() as u64 == end - start {
            true => Ok(bytes),
            false => Err(Error::unavailable(format!("the source sent {} bytes of a file instead of {}; it may have changed", bytes.len(), end - start))),
        }
    }

    async fn import_part(&self, table: &str, source: &Source, from_line: usize, begun: i64, step: Step) -> Result<PartDone> {
        if LEFT_OUT.contains(&table) {
            return Err(Error::invalid(format!("`{table}` is never imported: its runs wouldn't go on here")));
        }
        let desc = self.table(table)?;
        let bytes = self.read(source).await?;
        let text = std::str::from_utf8(&bytes).map_err(|_| Error::invalid("the file is not UTF-8 text"))?;
        let seal = Seal::new(self.ctx.platform().clone(), desc.encrypted);
        let docs = self.ctx.platform().docs();
        let deadline = self.ctx.now() + Duration::from_secs(step.seconds);
        let mut done = PartDone::default();
        // collected first: an iterator with a closure in it can't be held over an `await`
        let lines: Vec<(usize, &str)> = text.lines().enumerate().skip(from_line).filter(|(_, l)| !l.trim().is_empty()).collect();
        let mut taken = 0;
        for batch in lines.chunks(step.writes.max(1)) {
            let mut writes = Vec::with_capacity(batch.len());
            for (n, line) in batch {
                let write = self.to_write(desc, &seal, line, begun).await.map_err(|e| Error::new(e.kind(), format!("line {}: {}", n + 1, e.message())))?;
                writes.push(docs.apply_replicated(write));
            }
            for applied in futures::future::join_all(writes).await {
                match applied? {
                    true => done.applied += 1,
                    false => done.unchanged += 1,
                }
            }
            taken += batch.len();
            if let Some((next, _)) = lines.get(taken) {
                if taken >= step.lines || self.ctx.now() >= deadline {
                    done.next_line = Some(*next);
                    break;
                }
            }
        }
        Ok(done)
    }

    /// A line as a write, with the keys, index entries and expiry that this app's entity gives its body.
    async fn to_write(&self, desc: &TableDescriptor, seal: &Seal, line: &str, begun: i64) -> Result<ReplicatedWrite> {
        let line: Line = serde_json::from_str(line).map_err(|e| Error::invalid(format!("not a document: {e}")))?;
        let version = line.version()?.unwrap_or(Hlc { millis: begun, counter: 0 });
        if version.millis > self.ctx.now().as_millis() + AHEAD_MS {
            return Err(Error::invalid(format!("the version `{}` is in the future", line.version.as_deref().unwrap_or_default())));
        }
        let mut meta = Meta {
            etag: format!("{}-{}", version.millis, version.counter),
            version,
            origin: line.origin.clone().unwrap_or_else(|| IMPORT_ORIGIN.to_owned()),
            updated_at: line.updated_at()?.unwrap_or(Timestamp::from_millis(version.millis)),
            deleted: false,
            trace: None,
        };
        let table = desc.name.to_owned();
        let Some(mut body) = line.body.filter(|_| !line.deleted) else {
            let (Some(pk), Some(sk)) = (line.pk, line.sk) else { return Err(Error::invalid("a deleted document needs `pk` and `sk`")) };
            meta.deleted = true;
            return Ok(ReplicatedWrite { table, pk, sk, body: None, meta, indexes: Vec::new(), expires_at: None });
        };
        if !body.is_object() {
            return Err(Error::invalid("`body` is not an object"));
        }
        // the entity reads values, so what is encrypted is opened for it, which needs this target to have the key
        let mut read = StoredDoc { pk: line.pk.clone().unwrap_or_default(), sk: line.sk.clone().unwrap_or_default(), body: Some(body.clone()), meta: meta.clone() };
        seal.open(&table, [&mut read]).await?;
        let keys = (desc.keys.0)(read.body.as_ref().unwrap_or(&Value::Null))?;
        for (name, given, own) in [("pk", &line.pk, &keys.pk), ("sk", &line.sk, &keys.sk)] {
            if given.as_ref().is_some_and(|g| g != own) {
                return Err(Error::invalid(format!("`{name}` is `{}`, and the body gives `{own}`", given.as_deref().unwrap_or_default())));
            }
        }
        if keys.pk.is_empty() || keys.pk.len() > MAX_KEY_BYTES || keys.sk.len() > MAX_KEY_BYTES {
            return Err(Error::invalid(format!("a key is empty or longer than {MAX_KEY_BYTES} bytes")));
        }
        seal.seal_stored(&table, &keys.pk, &keys.sk, &mut body).await?;
        let size = serde_json::to_vec(&body)?.len() + keys.pk.len() + keys.sk.len();
        if size > MAX_DOC_BYTES {
            return Err(Error::limit_exceeded(format!("the document is {size} bytes, the portable limit is {MAX_DOC_BYTES}")));
        }
        Ok(ReplicatedWrite { table, pk: keys.pk, sk: keys.sk, body: Some(body), meta, indexes: keys.indexes, expires_at: keys.expires_at })
    }

    /// A part of a source; `None` if the file is gone, which in a live bucket is no error.
    async fn piece_if_there(&self, source: &Source, start: u64, end: u64, size: u64) -> Result<Option<Bytes>> {
        match self.piece(source, start, end, size).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Copies files into `bucket`, small ones whole and large ones as an upload in parts, until the time is over.
    /// `files` are in the order of their keys, as a listing gives them. With `resume`, the files before its key
    /// are done, whatever the listing has there now.
    async fn copy_files(&self, bucket: &str, files: &[FileItem], all: bool, resume: Option<Resume>, deadline: Timestamp, step: Step) -> Result<FilesDone> {
        let chunk = step.chunk_bytes.max(crate::limits::MIN_PART_BYTES);
        let mut done = FilesDone::default();
        let first = resume.as_ref().map_or(0, |r| files.iter().position(|f| f.key >= r.key).unwrap_or(files.len()));
        let mut resume = resume;
        for (index, file) in files.iter().enumerate().skip(first) {
            crate::names::validate_blob_key(&file.key).map_err(Error::invalid)?;
            if let Source::Own { bucket, .. } = &file.source {
                self.bucket(bucket)?;
            }
            // An upload goes on only for the file it was begun for: the same key, and the same size and etag.
            // Otherwise the file was deleted or replaced, and the parts so far are of something else.
            let mut going = None;
            if let Some(was) = resume.take().filter(|r| !r.upload.is_empty()) {
                let same = was.key == file.key && was.size == file.size && (was.etag.is_none() || file.etag.is_none() || was.etag == file.etag);
                match same {
                    true => going = Some(was),
                    false => {
                        let _ = self.blobs.abort_upload(UploadAt { bucket, key: &was.key, id: &was.upload }).await;
                    }
                }
            }
            if going.is_none() {
                if self.ctx.now() >= deadline && index > first {
                    // nothing of it is started: the next step begins with it
                    done.resume = Some(Resume { key: file.key.clone(), size: file.size, etag: file.etag.clone(), upload: String::new(), next_part: 0 });
                    return Ok(done);
                }
                let there = if all { None } else { self.blobs.head(bucket, &file.key).await? };
                if there.is_some_and(|t| t.size == file.size) {
                    done.skipped += 1;
                    continue;
                }
            }
            if file.size <= chunk {
                let bytes = match file.size {
                    0 => Some(Bytes::new()),
                    size => self.piece_if_there(&file.source, 0, size, size).await?,
                };
                let Some(bytes) = bytes else {
                    done.skipped += 1;
                    continue;
                };
                self.blobs.put(bucket, &file.key, bytes, file.content_type.clone()).await?;
            } else {
                let (upload, mut number) = match going {
                    Some(g) => (g.upload, g.next_part),
                    None => (self.blobs.create_upload(bucket, &file.key, file.content_type.clone()).await?, 1),
                };
                let at = UploadAt { bucket, key: &file.key, id: &upload };
                let parts = file.size.div_ceil(chunk) as u32;
                let mut gone = false;
                while number <= parts {
                    let start = (number as u64 - 1) * chunk;
                    let Some(bytes) = self.piece_if_there(&file.source, start, (start + chunk).min(file.size), file.size).await? else {
                        gone = true;
                        break;
                    };
                    self.blobs.put_part(at, number, bytes).await?;
                    number += 1;
                    if number <= parts && self.ctx.now() >= deadline {
                        done.resume = Some(Resume { key: file.key.clone(), size: file.size, etag: file.etag.clone(), upload, next_part: number });
                        return Ok(done);
                    }
                }
                if gone {
                    let _ = self.blobs.abort_upload(at).await;
                    done.skipped += 1;
                    continue;
                }
                let mut stored = self.blobs.parts(at).await?;
                stored.sort_by_key(|p| p.number);
                self.blobs.complete_upload(at, &stored).await?;
            }
            done.copied += 1;
            done.bytes += file.size;
        }
        Ok(done)
    }
}

// --------------------------------------------------------- the command's loops

/// An app that takes [`Ask`]s: a deployed one, through [`crate::operate`].
#[async_trait]
pub trait Target: Send + Sync {
    async fn ask(&self, ask: Ask) -> Result<Value>;
}

async fn ask<T: DeserializeOwned>(target: &dyn Target, ask: Ask) -> Result<T> {
    fn parse<T: DeserializeOwned>(answer: Value) -> Result<T> {
        serde_json::from_value(answer).map_err(|e| Error::unavailable(format!("the app answered something else than this version of Rondine expects: {e}")))
    }
    parse(target.ask(ask).await?)
}

#[derive(Debug, Clone, Default)]
pub struct ExportOptions {
    pub bucket: String,
    pub name: String,
    pub tables: Option<Vec<String>>,
    pub buckets: Option<Vec<String>>,
    pub since: Option<Timestamp>,
    pub with_files: bool,
    pub restart: bool,
    /// Tables and buckets at the same time.
    pub parallel: usize,
    pub step: Step,
}

/// Runs an export to its end, or goes on with the one of this name. `say` gets a line for each step.
pub async fn export(target: &dyn Target, o: &ExportOptions, say: &(dyn Fn(String) + Sync)) -> Result<Manifest> {
    let (bucket, name) = (o.bucket.clone(), o.name.clone());
    let begin = Ask::Begin { bucket: bucket.clone(), name: name.clone(), tables: o.tables.clone(), buckets: o.buckets.clone(), since: o.since, with_files: o.with_files, restart: o.restart };
    let m: Manifest = ask(target, begin).await?;
    if m.finished_at.is_some() {
        say(format!("the export `{name}` is complete already; `--restart` makes it again"));
        return Ok(m);
    }
    let tables = m.tables.iter().filter(|(_, s)| !s.done).map(|(table, _)| {
        let (bucket, name, table) = (bucket.clone(), name.clone(), table.clone());
        Box::pin(async move {
            loop {
                let s: TableState = ask(target, Ask::ExportTable { bucket: bucket.clone(), name: name.clone(), table: table.clone(), step: o.step }).await?;
                say(format!("{table}: {} documents in {} files{}", s.docs, s.parts, if s.done { ", done" } else { "" }));
                if s.done {
                    return Ok::<_, Error>(());
                }
            }
        }) as futures::future::BoxFuture<'_, Result<()>>
    });
    let files = m.files.iter().filter(|(_, s)| !s.done).map(|(from, _)| {
        let (bucket, name, from) = (bucket.clone(), name.clone(), from.clone());
        Box::pin(async move {
            loop {
                let s: FilesState = ask(target, Ask::ExportFiles { bucket: bucket.clone(), name: name.clone(), from: from.clone(), step: o.step }).await?;
                say(format!("{from}: {} files, {} bytes{}", s.files, s.bytes, if s.done { ", done" } else { "" }));
                if s.done {
                    return Ok::<_, Error>(());
                }
            }
        }) as futures::future::BoxFuture<'_, Result<()>>
    });
    let jobs: Vec<_> = tables.chain(files).collect();
    let mut running = futures::stream::iter(jobs).buffer_unordered(o.parallel.max(1));
    while let Some(done) = running.next().await {
        done?;
    }
    let m: Manifest = ask(target, Ask::Finish { bucket, name: name.clone() }).await?;
    match m.finished_at {
        Some(_) => Ok(m),
        // a step that was repeated while the first one still ran has written its state last
        None => Err(Error::unavailable(format!("the export `{name}` isn't complete: a step was still running in the app when its repeat ended; run the command again"))),
    }
}

/// Lets so many steps run at the same time.
struct Gate {
    free: futures::lock::Mutex<futures::channel::mpsc::UnboundedReceiver<()>>,
    back: futures::channel::mpsc::UnboundedSender<()>,
}

struct Pass<'a>(&'a Gate);

impl Gate {
    fn new(at_once: usize) -> Gate {
        let (back, free) = futures::channel::mpsc::unbounded();
        for _ in 0..at_once.max(1) {
            let _ = back.unbounded_send(());
        }
        Gate { free: futures::lock::Mutex::new(free), back }
    }

    async fn pass(&self) -> Pass<'_> {
        self.free.lock().await.next().await;
        Pass(self)
    }
}

impl Drop for Pass<'_> {
    fn drop(&mut self) {
        let _ = self.0.back.unbounded_send(());
    }
}

/// What an import has done, kept where the command runs. Without it an import starts over, which only takes longer.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Progress {
    /// The version of lines without one, in milliseconds: the destination's time when the import began.
    pub begun: Option<i64>,
    /// When the export was started that this is about. Another one with the same name starts the import over.
    pub export: Option<i64>,
    /// The keys of the files of documents that are done.
    pub parts: BTreeSet<String>,
    /// Per bucket: the cursor after the last page of files that is done; `None` inside: the bucket is done.
    pub files: BTreeMap<String, Option<String>>,
    /// Per file of documents that is begun: the line it goes on at.
    #[serde(default)]
    pub lines: BTreeMap<String, usize>,
    /// Per bucket: where the page of files goes on that is begun.
    #[serde(default)]
    pub resume: BTreeMap<String, Resume>,
}

/// Where [`Progress`] is kept.
pub trait Keeps: Send + Sync {
    fn load(&self) -> Progress;
    fn save(&self, progress: &Progress);
}

/// Keeps nothing.
impl Keeps for () {
    fn load(&self) -> Progress {
        Progress::default()
    }
    fn save(&self, _: &Progress) {}
}

#[derive(Debug, Clone, Default)]
pub struct ImportOptions {
    /// The bucket with the export: the source's with a source, else the destination's own.
    pub bucket: String,
    pub name: String,
    pub tables: Option<Vec<String>>,
    pub buckets: Option<Vec<String>>,
    pub no_files: bool,
    /// Also copy files that are there with the same size.
    pub all_files: bool,
    pub parallel: usize,
    pub step: Step,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Summary {
    pub applied: u64,
    pub unchanged: u64,
    pub files: u64,
    pub files_skipped: u64,
    pub bytes: u64,
}

/// What is in an export, before anything is written: its manifest if it has one.
pub async fn show(target: &dyn Target, bucket: &str, name: &str) -> Result<Option<Manifest>> {
    ask(target, Ask::Show { bucket: bucket.to_owned(), name: name.to_owned() }).await
}

/// Imports an export into `dest`. With a `source`, the export is in the source's bucket and the files come from
/// the source's buckets, all by URLs that the source signs. Without one, everything is in `dest`'s own bucket.
pub async fn import(dest: &dyn Target, source: Option<&dyn Target>, o: &ImportOptions, keeps: &dyn Keeps, say: &(dyn Fn(String) + Sync)) -> Result<Summary> {
    let has = source.unwrap_or(dest);
    let manifest = show(has, &o.bucket, &o.name).await?;
    if let Some(m) = &manifest {
        if m.finished_at.is_none() {
            return Err(Error::precondition_failed(format!("the export `{}` isn't complete; run `rondine export` again first", o.name)));
        }
    }
    let known = |all: Option<Vec<String>>, chosen: &Option<Vec<String>>| chosen.clone().or(all);
    let tables = known(manifest.as_ref().map(|m| m.tables.keys().cloned().collect()), &o.tables);
    let buckets = if o.no_files { Some(Vec::new()) } else { known(manifest.as_ref().filter(|_| source.is_some()).map(|m| m.buckets.clone()), &o.buckets) };
    let keys = manifest.as_ref().map(|m| m.keys.clone()).unwrap_or_default();
    let checked: Checked = ask(dest, Ask::Check { keys, tables: tables.clone(), buckets: buckets.clone() }).await?;
    let tables = tables.unwrap_or(checked.tables);
    // without a source the export is in one of the destination's buckets, which is not data
    let buckets = buckets.unwrap_or_else(|| checked.buckets.into_iter().filter(|b| *b != o.bucket).collect());

    let mut progress = keeps.load();
    let export = manifest.as_ref().map(|m| m.started_at.as_millis());
    if progress.export != export {
        progress = Progress { export, ..Progress::default() };
    }
    let begun = *progress.begun.get_or_insert(checked.now);
    let state = std::sync::Mutex::new((progress, Summary::default()));
    let update = |f: &mut dyn FnMut(&mut Progress, &mut Summary)| {
        let mut s = state.lock().unwrap_or_else(|p| p.into_inner());
        let (progress, summary) = &mut *s;
        f(progress, summary);
        keeps.save(progress);
    };
    update(&mut |_, _| {});

    let (state, update) = (&state, &update);
    // the tables and buckets all begin, and the gate counts the steps that write
    let at_once = o.parallel.max(1);
    let gate = &Gate::new(at_once);
    let table_jobs = tables.iter().map(|table| {
        Box::pin(async move {
            let mut cursor = None;
            loop {
                let list = Ask::Parts { bucket: o.bucket.clone(), name: o.name.clone(), table: table.clone(), cursor, presign: source.is_some() };
                let page: Listing = ask(has, list).await?;
                // The files of a table at the same time, as many as the gate lets through. One after the other,
                // a table's documents arrive in the order of their partitions, and stores with one writer per
                // partition, as Cloudflare's, get all writes of a while at the same place.
                let parts = page.items.into_iter().map(|part| {
                    Box::pin(async move {
                        if state.lock().unwrap_or_else(|p| p.into_inner()).0.parts.contains(&part.key) {
                            return Ok(());
                        }
                        let _pass = gate.pass().await;
                        let from = match (&part.url, source) {
                            (Some(url), Some(_)) => Source::Url(url.clone()),
                            _ => Source::Own { bucket: o.bucket.clone(), key: part.key.clone() },
                        };
                        let mut from_line = state.lock().unwrap_or_else(|p| p.into_inner()).0.lines.get(&part.key).copied().unwrap_or(0);
                        loop {
                            let step = Ask::ImportPart { table: table.clone(), source: from.clone(), from_line, begun, step: o.step };
                            let done: PartDone = ask(dest, step).await.map_err(|e| Error::new(e.kind(), format!("{}: {}", part.key, e.message())))?;
                            update(&mut |p, s| {
                                s.applied += done.applied;
                                s.unchanged += done.unchanged;
                                match done.next_line {
                                    Some(next) => p.lines.insert(part.key.clone(), next),
                                    None => {
                                        p.parts.insert(part.key.clone());
                                        p.lines.remove(&part.key)
                                    }
                                };
                            });
                            match done.next_line {
                                Some(next) => from_line = next,
                                None => break,
                            }
                        }
                        say(format!("{table}: {} done", part.key.rsplit('/').next().unwrap_or_default()));
                        Ok::<_, Error>(())
                    }) as futures::future::BoxFuture<'_, Result<()>>
                });
                let mut parts = futures::stream::iter(parts).buffer_unordered(at_once);
                while let Some(done) = parts.next().await {
                    done?;
                }
                drop(parts);
                cursor = page.cursor;
                if cursor.is_none() {
                    return Ok::<_, Error>(());
                }
            }
        }) as futures::future::BoxFuture<'_, Result<()>>
    });
    let file_jobs = buckets.iter().map(|bucket| {
        Box::pin(async move {
            let kept = state.lock().unwrap_or_else(|p| p.into_inner()).0.files.get(bucket).cloned();
            let mut cursor = match kept {
                Some(None) => return Ok(()),
                Some(cursor) => cursor,
                None => None,
            };
            // from the source's bucket of the same name, or from the export's folder for it
            let (from, prefix) = match source {
                Some(_) => (bucket.clone(), String::new()),
                None => (o.bucket.clone(), files_prefix(&o.name, bucket)),
            };
            loop {
                let list = Ask::Files { bucket: from.clone(), prefix: prefix.clone(), cursor, limit: 50, presign: source.is_some() };
                let page: Listing = ask(has, list).await?;
                let files: Vec<FileItem> = page
                    .items
                    .into_iter()
                    .map(|f| FileItem {
                        key: f.key[prefix.len()..].to_owned(),
                        size: f.size,
                        content_type: f.content_type,
                        etag: f.etag,
                        source: match f.url {
                            Some(url) => Source::Url(url),
                            None => Source::Own { bucket: from.clone(), key: f.key },
                        },
                    })
                    .collect();
                // where this page was cut off, if it was: a key, because the source's bucket may have changed
                let mut resume = state.lock().unwrap_or_else(|p| p.into_inner()).0.resume.get(bucket).cloned();
                let _pass = gate.pass().await;
                loop {
                    let going = resume.clone().filter(|r| !r.upload.is_empty());
                    let step = Ask::ImportFiles { bucket: bucket.clone(), files: files.clone(), all: o.all_files, resume, step: o.step };
                    let done: FilesDone = match ask(dest, step).await {
                        Ok(done) => done,
                        // The upload is gone: it was completed by a step whose answer was lost, or it is too old.
                        // That file begins again, and if it arrived it is skipped by its size.
                        Err(e) if going.is_some() && e.kind() == ErrorKind::NotFound => {
                            let again = going.map(|was| Resume { upload: String::new(), next_part: 0, ..was });
                            update(&mut |p, _| {
                                p.resume.extend(again.clone().map(|r| (bucket.clone(), r)));
                            });
                            resume = again;
                            continue;
                        }
                        Err(e) => return Err(e),
                    };
                    update(&mut |p, s| {
                        s.files += done.copied;
                        s.files_skipped += done.skipped;
                        s.bytes += done.bytes;
                        match &done.resume {
                            Some(r) => p.resume.insert(bucket.clone(), r.clone()),
                            None => p.resume.remove(bucket),
                        };
                    });
                    resume = done.resume;
                    if resume.is_none() {
                        break;
                    }
                }
                cursor = page.cursor;
                update(&mut |p, _| {
                    p.files.insert(bucket.clone(), cursor.clone());
                });
                say(format!("{bucket}: {} files{}", files.len(), if cursor.is_none() { ", done" } else { "" }));
                if cursor.is_none() {
                    return Ok::<_, Error>(());
                }
            }
        }) as futures::future::BoxFuture<'_, Result<()>>
    });
    let jobs: Vec<_> = table_jobs.chain(file_jobs).collect();
    let mut running = futures::stream::iter(jobs).buffer_unordered(usize::MAX);
    while let Some(done) = running.next().await {
        done?;
    }
    drop(running);
    let summary = state.lock().unwrap_or_else(|p| p.into_inner()).1;
    Ok(summary)
}

/// Whether an error may pass if the step is repeated.
pub fn passes(e: &Error) -> bool {
    e.kind() == ErrorKind::Unavailable
}

//! The job's side: what runs in the container.

use crate::messages::JobMessage;
use crate::model::*;
use crate::secrets::Keys;
use crate::{JobFn, MAX_DATA};
use bytes::Bytes;
use futures::future::{select, Either};
use futures::lock::Mutex;
use futures::FutureExt;
use rondine::blob::PresignedRequest;
use rondine::fetch::{FetchRequest, FetchResponse};
use rondine::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use rondine::jobs::{JobHost, LINK_VAR, MARK_VAR};
use rondine::limits::{MAX_PARTS, MAX_PART_BYTES, MIN_PART_BYTES};
use rondine::log::{Level, Line};
use rondine::{Error, ErrorKind, Result, Timestamp};
use serde::{de::DeserializeOwned, Serialize};
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

const MIB: u64 = 1024 * 1024;
/// How much of a file is read at once.
const CHUNK: u64 = 8 * MIB;
/// How often a container gets new links without asking.
const REFRESH: Duration = Duration::from_secs(600);
/// A report without an answer is sent again after this time.
const RESEND: Duration = Duration::from_secs(20);

/// How often a container looks for messages, and how often in the first minute after one.
const LOOK: Duration = Duration::from_millis(500);
const LOOK_BUSY: Duration = Duration::from_millis(200);
const BUSY: Duration = Duration::from_secs(60);

/// A running job, as its function sees it: its files, checkpoints and requests to other services. It has no
/// access to tables, queues or buckets; the app does that before and after the job.
#[derive(Clone)]
pub struct Job {
    shared: Arc<Shared>,
}

struct Shared {
    host: Arc<dyn JobHost>,
    name: &'static str,
    start: Start,
    /// If the run has secrets.
    keys: Option<Keys>,
    talk: Mutex<Talk>,
    letters: Mutex<Letters>,
}

#[derive(Default)]
struct Letters {
    /// The last message that the job got.
    last: u64,
    outbox: Outbox,
}

struct Talk {
    sheet: Sheet,
    report: Report,
    /// The app doesn't know this container any more.
    lost: bool,
}

fn lost() -> Error {
    Error::conflict("this run no longer belongs to this container")
}

fn request(method: Method, url: &str) -> FetchRequest {
    FetchRequest { method, url: url.to_owned(), headers: HeaderMap::new(), body: Bytes::new(), timeout: Duration::from_secs(600), follow_redirects: false, service: None, confidential: false, public_only: false }
}

fn signed(r: &PresignedRequest, body: Bytes) -> Result<FetchRequest> {
    let method = Method::from_bytes(r.method.as_bytes()).map_err(|_| Error::internal("a link with an unknown method"))?;
    let mut req = request(method, &r.url);
    for (k, v) in &r.headers {
        let (Ok(k), Ok(v)) = (HeaderName::from_bytes(k.as_bytes()), HeaderValue::from_str(v)) else {
            return Err(Error::internal("a link with an invalid header"));
        };
        req.headers.insert(k, v);
    }
    req.body = body;
    Ok(req)
}

/// A job can write an upload that an app handed over: `handed.writer(&job)`.
impl rondine::hand_over::Sends for Job {
    fn send(&self, req: FetchRequest) -> rondine::BoxFuture<'_, Result<FetchResponse>> {
        Box::pin(self.fetch(req))
    }
    fn wait(&self, d: Duration) -> rondine::BoxFuture<'_, ()> {
        Box::pin(self.sleep(d))
    }
}

/// Sends a request to storage, again if that may help. Gives up after about a minute.
async fn send(host: &dyn JobHost, req: FetchRequest) -> Result<FetchResponse> {
    let mark = host.env(MARK_VAR);
    let mut wait = Duration::from_millis(250);
    loop {
        let failed = match host.send(req.clone()).await {
            Ok(r) if mark.as_ref().is_some_and(|m| !r.headers.contains_key(m.as_str())) => {
                Error::unavailable(format!("the app cannot be reached: status {}", r.status))
            }
            Ok(r) if r.status.is_server_error() || r.status == StatusCode::TOO_MANY_REQUESTS || r.status == StatusCode::REQUEST_TIMEOUT => {
                Error::unavailable(format!("storage answered {}", r.status))
            }
            Ok(r) => return Ok(r),
            Err(e) if e.kind() == ErrorKind::Unavailable => e,
            Err(e) => return Err(e),
        };
        if wait > Duration::from_secs(32) {
            return Err(failed);
        }
        host.sleep(wait).await;
        wait *= 2;
    }
}

/// `None` if the file is gone, or the link has expired.
async fn load<T: DeserializeOwned>(host: &dyn JobHost, url: &str) -> Result<Option<T>> {
    let res = send(host, request(Method::GET, url)).await?;
    match res.status {
        StatusCode::NOT_FOUND | StatusCode::FORBIDDEN | StatusCode::GONE => Ok(None),
        s if s.is_success() => Ok(Some(serde_json::from_slice(&res.body)?)),
        s => Err(Error::internal(format!("storage answered {s}"))),
    }
}

impl Shared {
    async fn refresh(&self, talk: &mut Talk) -> Result<()> {
        if talk.lost {
            return Err(lost());
        }
        match load::<Sheet>(&*self.host, &talk.sheet.next).await? {
            Some(s) => {
                // an older one can arrive late
                if s.answered >= talk.sheet.answered {
                    talk.sheet = s;
                }
                Ok(())
            }
            None => {
                talk.lost = true;
                Err(lost())
            }
        }
    }

    async fn put_report(&self, talk: &Talk) -> Result<()> {
        let body = serde_json::to_vec(&talk.report)?;
        let res = send(&*self.host, signed(&talk.sheet.report, body.into())?).await?;
        if !res.status.is_success() {
            return Err(Error::unavailable(format!("the report was refused with {}", res.status)));
        }
        Ok(())
    }

    /// Tells the app what is new and waits until it has taken it over.
    async fn sync(&self, talk: &mut Talk) -> Result<()> {
        talk.report.no += 1;
        loop {
            // its link may have expired
            if self.put_report(talk).await.is_err() {
                self.refresh(talk).await?;
                self.put_report(talk).await?;
            }
            let (mut waited, mut wait) = (Duration::ZERO, Duration::from_millis(50));
            while waited < RESEND {
                self.host.sleep(wait).await;
                waited += wait;
                wait = (wait * 2).min(Duration::from_secs(3));
                self.refresh(talk).await?;
                if talk.sheet.answered >= talk.report.no {
                    return Ok(());
                }
            }
        }
    }

    async fn put_outbox(&self, letters: &Letters) -> Result<()> {
        let body = Bytes::from(serde_json::to_vec(&letters.outbox)?);
        for again in [true, false] {
            let link = self.talk.lock().await.sheet.outbox.clone().ok_or_else(|| Error::unavailable("the app gave no link for answers"))?;
            let res = send(&*self.host, signed(&link, body.clone())?).await?;
            if res.status.is_success() {
                break;
            }
            if !again {
                return Err(Error::unavailable(format!("the answer was refused with {}", res.status)));
            }
            // the link may have expired
            self.refresh(&mut *self.talk.lock().await).await?;
        }
        Ok(())
    }

    /// The first answer to a message counts. `false`: it already had one.
    async fn answer(&self, letters: &mut Letters, no: u64, answer: End) -> Result<bool> {
        if no != letters.last || letters.outbox.answers.contains_key(&no) {
            return Ok(false);
        }
        letters.outbox.answers.insert(no, answer);
        let sent = self.put_outbox(letters).await;
        if sent.is_err() {
            // so that it can be tried again
            letters.outbox.answers.remove(&no);
        }
        sent.map(|()| true)
    }

    /// Keeps the links fresh, and returns when the app doesn't want this container any more.
    async fn keep(&self) {
        loop {
            self.host.sleep(REFRESH).await;
            let mut talk = self.talk.lock().await;
            let _ = self.refresh(&mut talk).await; // the next time may work
            if talk.lost {
                return;
            }
        }
    }
}

impl Job {
    /// The ID the app gave this run.
    pub fn id(&self) -> &str {
        &self.shared.start.id
    }
    /// From 1.
    pub fn attempt(&self) -> u32 {
        self.shared.start.attempt
    }
    pub fn now(&self) -> Timestamp {
        self.shared.host.now()
    }
    /// Waits, for example between two questions to another service.
    pub async fn sleep(&self, d: Duration) {
        self.shared.host.sleep(d).await
    }

    /// Writes a line to the logs of the app.
    pub fn log(&self, level: Level, message: impl std::fmt::Display) {
        let fields = [("job", self.shared.name.into()), ("run", self.id().into())].map(|(k, v): (&str, serde_json::Value)| (k.to_owned(), v));
        self.shared.host.log(&Line { time: self.now(), level, message: message.to_string(), trace: String::new(), fields: fields.into_iter().collect() });
    }

    /// Is ready when the run is cancelled, its time is up or the cloud stops the container. There are only a few
    /// seconds left then: save a checkpoint and return.
    pub async fn stopping(&self) {
        self.shared.host.stopping().await
    }

    /// Sends a request to another service. Answers have up to 95 MiB.
    pub async fn fetch(&self, req: FetchRequest) -> Result<FetchResponse> {
        self.shared.host.send(req).await
    }

    /// A secret that the app gave this run with [`Plan::secret`](crate::Plan::secret) or
    /// [`Plan::app_secret`](crate::Plan::app_secret). `NotFound` if there is none with this name. Don't log it, and don't
    /// write it into a checkpoint, a result or a file.
    pub async fn secret(&self, name: &str) -> Result<String> {
        let mut talk = self.shared.talk.lock().await;
        let keys = self.shared.keys.as_ref().filter(|_| talk.sheet.secrets.iter().any(|n| n == name));
        let keys = keys.ok_or_else(|| Error::not_found(format!("the app gave this run no secret `{name}`")))?;
        for step in 0..3 {
            if let Some(s) = &talk.sheet.sealed {
                if s.key != keys.public() {
                    return Err(Error::internal("the app encrypted the secrets for somebody else, who may have answered in the place of this container"));
                }
                if let Some(e) = s.errors.get(name) {
                    return Err(e.into());
                }
                if let Some(v) = s.values.get(name) {
                    return keys.open(&format!("{}/{}", self.shared.name, self.id()), name, v);
                }
            }
            match step {
                // the answer to the first report may be there
                0 => self.shared.refresh(&mut talk).await?,
                _ => self.shared.sync(&mut talk).await?,
            }
        }
        Err(Error::internal(format!("the app did not send the secret `{name}`")))
    }

    /// The next message that the app sends with [`Client::ask`](crate::Client::ask). `None` if there was none for the time
    /// `idle`, or when the job should stop: tidy up and return then, because the container costs money while it waits.
    ///
    /// ```ignore
    /// while let Some(m) = job.next_message::<Command>(5.minutes()).await? {
    ///     let view = browser.run(m.message()).await;
    ///     m.reply(view).await?;
    /// }
    /// ```
    ///
    /// Messages come one after the other, each at most once. One that gets no reply before the next call is answered with
    /// an error. A message of another type is refused without ending the job. The next attempt of a run gets no messages of
    /// the one before.
    pub async fn next_message<M: JobMessage>(&self, idle: Duration) -> Result<Option<Received<M>>> {
        let mut letters = self.shared.letters.lock().await;
        let last = letters.last;
        if last > 0 {
            self.shared.answer(&mut letters, last, End::Err(SavedError::from(&Error::internal("the job did not answer this message")))).await?;
        }
        let mut stopping = self.shared.host.stopping();
        let mut waited = Duration::ZERO;
        loop {
            let link = self.shared.talk.lock().await.sheet.inbox.clone().ok_or_else(|| Error::unavailable("the app gave no link for messages"))?;
            // no file means no message; a link that has expired is replaced in the background long before
            let inbox = match select(pin!(load::<Inbox>(&*self.shared.host, &link)), &mut stopping).await {
                Either::Left((inbox, _)) => inbox?.unwrap_or_default(),
                Either::Right(_) => return Ok(None),
            };
            letters.outbox.answers.retain(|no, _| *no > inbox.saved);
            if let Some((no, value)) = inbox.messages.into_iter().find(|(no, _)| *no > letters.last) {
                letters.last = no;
                match serde_json::from_value(value) {
                    Ok(message) => return Ok(Some(Received { shared: self.shared.clone(), no, message })),
                    Err(e) => {
                        let e = Error::invalid(format!("the job does not understand this message: {e}"));
                        self.shared.answer(&mut letters, no, End::Err(SavedError::from(&e))).await?;
                        waited = Duration::ZERO;
                        continue;
                    }
                }
            }
            if waited >= idle {
                return Ok(None);
            }
            let pause = if letters.last > 0 && waited < BUSY { LOOK_BUSY } else { LOOK }.min(idle - waited);
            if let Either::Right(_) = select(self.shared.host.sleep(pause), &mut stopping).await {
                return Ok(None);
            }
            waited += pause;
        }
    }

    /// The last checkpoint of this run, also of an earlier attempt.
    pub fn checkpoint<T: DeserializeOwned>(&self) -> Result<Option<T>> {
        Ok(self.shared.start.checkpoint.clone().map(serde_json::from_value).transpose()?)
    }

    /// Saves where the job is, as JSON of up to 350 KB. The next attempt gets the last one. A checkpoint doesn't
    /// keep files that aren't finished, so a job that wants to go on in the middle writes several files.
    pub async fn save_checkpoint<T: Serialize + ?Sized>(&self, value: &T) -> Result<()> {
        let value = data("checkpoint", value)?;
        let mut talk = self.shared.talk.lock().await;
        let number = talk.report.checkpoint.as_ref().map_or(0, |(n, _)| *n) + 1;
        talk.report.checkpoint = Some((number, value));
        self.shared.sync(&mut talk).await
    }

    /// Opens an input file, or one that this run has finished. `NotFound` if there is none.
    pub async fn open(&self, name: &str) -> Result<JobFile> {
        if !self.shared.talk.lock().await.sheet.files.contains_key(name) {
            return Err(Error::not_found(format!("this run has no file `{name}`")));
        }
        let mut file = JobFile { shared: self.shared.clone(), name: name.to_owned(), size: 0, etag: String::new(), at: 0, buffer: Bytes::new() };
        file.buffer = file.range(0, CHUNK).await?;
        Ok(file)
    }

    /// Writes an output file piece by piece. It appears with [`JobWriter::finish`], in the place that the app
    /// chose with `file_out`, or else in the bucket `jobs`. Replaces a file of an earlier attempt.
    pub async fn create(&self, name: &str) -> Result<JobWriter> {
        check_name("file name", name, 100)?;
        let mut talk = self.shared.talk.lock().await;
        if talk.report.files.contains_key(name) {
            return Err(Error::conflict(format!("`{name}` was already created in this attempt")));
        }
        talk.report.files.insert(name.to_owned(), Progress { part_size: 16 * MIB, sent: 0, size: None });
        Ok(JobWriter { shared: self.shared.clone(), name: name.to_owned(), part_size: 16 * MIB, buffer: Vec::new(), sent: 0, size: 0, failed: false })
    }
}

/// A message that waits for its reply. See [`Job::next_message`].
#[must_use = "whoever sent the message waits for a reply"]
pub struct Received<M> {
    shared: Arc<Shared>,
    no: u64,
    message: M,
}

impl<M: JobMessage> Received<M> {
    pub fn message(&self) -> &M {
        &self.message
    }

    /// Answers with a result or an error, such as "there is no such button"; the job goes on in both cases. An answer of more
    /// than 350 KB reaches the app as an error: write a file and answer with its name. `Conflict` if the message
    /// already has an answer.
    pub async fn reply(&self, answer: Result<M::Reply>) -> Result<()> {
        let answer = match answer.and_then(|v| data("answer", &v)) {
            Ok(v) => End::Ok(v),
            Err(e) => End::Err(SavedError::from(&e)),
        };
        let mut letters = self.shared.letters.lock().await;
        if !self.shared.answer(&mut letters, self.no, answer).await? {
            return Err(Error::conflict("this message already has an answer"));
        }
        Ok(())
    }
}

/// A file to read, from the start to the end with [`JobFile::chunk`] or [`JobFile::line`], or anywhere with
/// [`JobFile::read_at`]. See [`Job::open`].
pub struct JobFile {
    shared: Arc<Shared>,
    name: String,
    size: u64,
    etag: String,
    /// Where `buffer` starts.
    at: u64,
    buffer: Bytes,
}

impl JobFile {
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Up to `len` bytes from `start`; fewer only at the end of the file.
    pub async fn read_at(&mut self, start: u64, len: u64) -> Result<Bytes> {
        let end = start.saturating_add(len).min(self.size);
        let mut out = Vec::new();
        let mut at = start;
        while at < end {
            let piece = self.range(at, (end - at).min(CHUNK)).await?;
            at += piece.len() as u64;
            if piece.len() as u64 == end - start {
                return Ok(piece);
            }
            out.extend_from_slice(&piece);
        }
        Ok(out.into())
    }

    async fn range(&mut self, start: u64, len: u64) -> Result<Bytes> {
        for again in [true, false] {
            let url = self.shared.talk.lock().await.sheet.files.get(&self.name).cloned();
            let url = url.ok_or_else(|| Error::not_found(format!("this run has no file `{}`", self.name)))?;
            let mut req = request(Method::GET, &url);
            let range = HeaderValue::from_str(&format!("bytes={start}-{}", start + len - 1)).map_err(|e| Error::internal(e.to_string()))?;
            req.headers.insert("range", range);
            let res = send(&*self.shared.host, req).await?;
            match res.status {
                StatusCode::PARTIAL_CONTENT => {
                    let total = res.header_str("content-range").and_then(|r| r.rsplit('/').next()?.parse().ok());
                    self.size = total.ok_or_else(|| Error::internal("storage did not tell the size of the file"))?;
                    let etag = res.header_str("etag").unwrap_or_default().to_owned();
                    if !self.etag.is_empty() && etag != self.etag {
                        return Err(Error::conflict(format!("`{}` was changed while it was read", self.name)));
                    }
                    self.etag = etag;
                    if res.body.is_empty() || res.body.len() as u64 > len {
                        return Err(Error::internal("storage sent another part of the file than asked for"));
                    }
                    return Ok(res.body);
                }
                // an empty file has no range
                StatusCode::RANGE_NOT_SATISFIABLE if start == 0 => return Ok(Bytes::new()),
                StatusCode::NOT_FOUND => return Err(Error::not_found(format!("the file `{}` does not exist", self.name))),
                StatusCode::FORBIDDEN if again => {
                    let mut talk = self.shared.talk.lock().await;
                    self.shared.refresh(&mut talk).await?;
                }
                s => return Err(Error::internal(format!("reading `{}`: storage answered {s}", self.name))),
            }
        }
        Err(Error::internal("no more tries"))
    }

    async fn more(&mut self) -> Result<Option<Bytes>> {
        let next = self.at + self.buffer.len() as u64;
        if next >= self.size { Ok(None) } else { self.range(next, CHUNK).await.map(Some) }
    }

    /// The next piece of the file, or `None` at the end.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>> {
        if self.buffer.is_empty() {
            match self.more().await? {
                Some(b) => self.buffer = b,
                None => return Ok(None),
            }
        }
        self.at += self.buffer.len() as u64;
        Ok(Some(std::mem::take(&mut self.buffer)))
    }

    /// The next line without its line break, or `None` at the end. `Invalid` if it isn't UTF-8.
    pub async fn line(&mut self) -> Result<Option<String>> {
        let mut line = Vec::new();
        loop {
            let found = self.buffer.iter().position(|b| *b == b'\n');
            let taken = self.buffer.split_to(found.map_or(self.buffer.len(), |i| i + 1));
            self.at += taken.len() as u64;
            line.extend_from_slice(&taken);
            if found.is_some() {
                break;
            }
            match self.more().await? {
                Some(b) => self.buffer = b,
                None if line.is_empty() => return Ok(None),
                None => break,
            }
        }
        if line.last() == Some(&b'\n') {
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
        }
        String::from_utf8(line).map(Some).map_err(|_| Error::invalid(format!("`{}` has a line that is not UTF-8", self.name)))
    }

    /// The rest of the file, in memory.
    pub async fn read_all(&mut self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        while let Some(b) = self.chunk().await? {
            out.extend_from_slice(&b);
        }
        Ok(out)
    }
}

/// A file to write. See [`Job::create`].
pub struct JobWriter {
    shared: Arc<Shared>,
    name: String,
    part_size: u64,
    buffer: Vec<u8>,
    sent: u32,
    size: u64,
    failed: bool,
}

impl JobWriter {
    /// How much is kept in memory and sent at once: 16 MiB by default, 5 to 95 MiB. A file has at most 10,000
    /// parts, so 16 MiB is enough for 156 GiB. Only before the first `write`.
    pub fn part_size(mut self, bytes: u64) -> Self {
        self.part_size = bytes;
        self
    }

    /// Adds to the file. After an error it can't be finished any more.
    pub async fn write(&mut self, bytes: impl AsRef<[u8]>) -> Result<()> {
        if !(MIN_PART_BYTES..=MAX_PART_BYTES).contains(&self.part_size) {
            return Err(Error::invalid(format!("a part has {} to {} MiB", MIN_PART_BYTES / MIB, MAX_PART_BYTES / MIB)));
        }
        let mut rest = bytes.as_ref();
        while !rest.is_empty() {
            // a full part waits for the next byte, so that the last one is never empty
            if self.buffer.len() as u64 == self.part_size {
                self.send().await?;
            }
            let (now, later) = rest.split_at(rest.len().min(self.part_size as usize - self.buffer.len()));
            self.buffer.extend_from_slice(now);
            rest = later;
        }
        Ok(())
    }

    async fn send(&mut self) -> Result<()> {
        if self.failed {
            return Err(Error::invalid(format!("writing `{}` failed before", self.name)));
        }
        self.failed = true;
        let number = self.sent + 1;
        if number > MAX_PARTS {
            return Err(Error::limit_exceeded(format!("`{}` has more than {MAX_PARTS} parts; choose a larger part_size", self.name)));
        }
        let body = Bytes::from(std::mem::take(&mut self.buffer));
        for again in [true, false] {
            let link = self.link(number).await?;
            let res = send(&*self.shared.host, signed(&link, body.clone())?).await?;
            if res.status.is_success() {
                break;
            }
            if !again || res.status != StatusCode::FORBIDDEN {
                return Err(Error::internal(format!("writing `{}`: storage answered {}", self.name, res.status)));
            }
            let mut talk = self.shared.talk.lock().await;
            self.shared.refresh(&mut talk).await?;
        }
        self.size += body.len() as u64;
        self.sent = number;
        let mut talk = self.shared.talk.lock().await;
        if let Some(p) = talk.report.files.get_mut(&self.name) {
            p.sent = number;
        }
        // asks for more links before the last one is used
        let left = talk.sheet.uploads.get(&self.name).map_or(0, |l| (l.from + l.parts.len() as u32).saturating_sub(number + 1));
        if left == crate::PARTS_AHEAD / 4 {
            talk.report.no += 1;
            let _ = self.shared.put_report(&talk).await; // it asks again when it needs them
        }
        self.failed = false;
        Ok(())
    }

    async fn link(&self, number: u32) -> Result<PresignedRequest> {
        let mut talk = self.shared.talk.lock().await;
        if let Some(p) = talk.report.files.get_mut(&self.name) {
            p.part_size = self.part_size;
        }
        for step in 0..3 {
            if let Some(e) = talk.sheet.broken.get(&self.name) {
                return Err(e.into());
            }
            let found = talk.sheet.uploads.get(&self.name).and_then(|l| l.parts.get(number.checked_sub(l.from)? as usize).cloned());
            match (found, step) {
                (Some(l), _) => return Ok(l),
                // what was asked for earlier may be there
                (None, 0) if number > 1 => self.shared.refresh(&mut talk).await?,
                _ => self.shared.sync(&mut talk).await?,
            }
        }
        Err(Error::internal(format!("no link for part {number} of `{}`", self.name)))
    }

    /// Writes what is left. When this returns, the file exists and stays, even if the job is interrupted later.
    pub async fn finish(mut self) -> Result<()> {
        if !self.buffer.is_empty() {
            self.send().await?;
        }
        if self.failed {
            return Err(Error::invalid(format!("writing `{}` failed before", self.name)));
        }
        let mut talk = self.shared.talk.lock().await;
        if let Some(p) = talk.report.files.get_mut(&self.name) {
            p.size = Some(self.size);
        }
        self.shared.sync(&mut talk).await?;
        if let Some(e) = talk.sheet.broken.get(&self.name) {
            return Err(e.into());
        }
        if !talk.sheet.done.contains(&self.name) {
            return Err(Error::internal(format!("`{}` was not finished", self.name)));
        }
        Ok(())
    }
}

/// Input, checkpoints and results are small.
pub(crate) fn data<T: Serialize + ?Sized>(what: &str, value: &T) -> Result<serde_json::Value> {
    let value = serde_json::to_value(value)?;
    let size = serde_json::to_vec(&value)?.len();
    if size > MAX_DATA {
        return Err(Error::limit_exceeded(format!("the {what} has {size} bytes, more than {MAX_DATA}; put it into a file")));
    }
    Ok(value)
}

fn panic_text(p: Box<dyn std::any::Any + Send>) -> String {
    p.downcast_ref::<&str>().map(|s| (*s).to_owned()).or_else(|| p.downcast_ref::<String>().cloned()).unwrap_or_else(|| "no message".to_owned())
}

/// What a container does.
pub(crate) async fn main<J: JobFn>(host: Arc<dyn JobHost>) {
    let begin = async {
        let link = host.env(LINK_VAR).ok_or_else(|| Error::internal(format!("{LINK_VAR} is not set")))?;
        // gone: another container has taken over
        let Some(sheet) = load::<Sheet>(&*host, &link).await? else { return Ok(None) };
        let Some(start) = load::<Start>(&*host, &sheet.start).await? else { return Ok(None) };
        Ok::<_, Error>(Some((sheet, start)))
    };
    let (sheet, start) = match begin.await {
        Ok(Some(b)) => b,
        other => {
            let (level, message) = match other {
                Err(e) => (Level::Error, format!("the job could not begin: {e}")),
                _ => (Level::Info, "the app no longer waits for this container; it stops".to_owned()),
            };
            return host.log(&Line { time: host.now(), level, message, trace: String::new(), fields: Default::default() });
        }
    };
    let input = start.input.clone();
    let keys = (!sheet.secrets.is_empty()).then(|| Keys::new(host.random()));
    let report = Report { key: keys.as_ref().map(Keys::public), ..Report::default() };
    let talk = Mutex::new(Talk { sheet, report, lost: false });
    let shared = Arc::new(Shared { host: host.clone(), name: J::NAME, start, keys, talk, letters: Mutex::default() });
    let job = Job { shared: shared.clone() };
    if shared.keys.is_some() {
        // at once, because the app accepts only the first key. If this fails, the next report has it too
        let mut talk = shared.talk.lock().await;
        talk.report.no += 1;
        let _ = shared.put_report(&talk).await;
    }

    let work = async {
        let input = serde_json::from_value(input).map_err(|e| Error::invalid(format!("the input does not fit its type: {e}")))?;
        data("result", &J::run(job.clone(), input).await?)
    };
    let work = AssertUnwindSafe(work).catch_unwind().map(|r| r.unwrap_or_else(|p| Err(Error::internal(format!("panic: {}", panic_text(p))))));
    let end = match select(pin!(work), pin!(shared.keep())).await {
        Either::Left((end, _)) => end,
        Either::Right(_) => return job.log(Level::Warn, "the app no longer waits for this container; it stops"),
    };

    let mut talk = shared.talk.lock().await;
    if talk.lost {
        return;
    }
    talk.report.no += 1;
    talk.report.end = Some(match end {
        Ok(v) => End::Ok(v),
        Err(e) => End::Err(SavedError::from(&e)),
    });
    // hours of work depend on this one request
    for _ in 0..30 {
        if shared.put_report(&talk).await.is_ok() {
            return;
        }
        host.sleep(Duration::from_secs(60)).await;
        if shared.refresh(&mut talk).await.is_err() && talk.lost {
            return;
        }
    }
    job.log(Level::Error, "the end of the job could not be reported");
}

#[cfg(test)]
mod tests {
    use super::*;
    use rondine::BoxFuture;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    /// A network that says "not found" twice before it knows the app. The app doesn't have the file either.
    struct NewApp {
        mark: Option<&'static str>,
        asked: AtomicUsize,
    }

    impl JobHost for NewApp {
        fn random(&self) -> [u8; 32] {
            [0; 32]
        }
        fn env(&self, name: &str) -> Option<String> {
            (name == MARK_VAR).then(|| self.mark.map(str::to_owned)).flatten()
        }
        fn send(&self, _: FetchRequest) -> BoxFuture<'static, Result<FetchResponse>> {
            let mut headers = HeaderMap::new();
            if self.asked.fetch_add(1, SeqCst) >= 2 {
                headers.insert("x-ours", HeaderValue::from_static("1"));
            }
            Box::pin(async { Ok(FetchResponse { status: StatusCode::NOT_FOUND, headers, body: Bytes::new() }) })
        }
        fn sleep(&self, _: Duration) -> BoxFuture<'static, ()> {
            Box::pin(async {})
        }
        fn now(&self) -> rondine::Timestamp {
            rondine::Timestamp::from_millis(0)
        }
        fn stopping(&self) -> BoxFuture<'static, ()> {
            Box::pin(std::future::pending())
        }
        fn log(&self, _: &Line) {}
    }

    #[tokio::test]
    async fn only_the_storage_itself_says_that_a_file_is_gone() {
        for (mark, requests) in [(Some("x-ours"), 3), (None, 1)] {
            let host = NewApp { mark, asked: AtomicUsize::new(0) };
            assert!(load::<Sheet>(&host, "https://app/file").await.unwrap().is_none());
            assert_eq!(host.asked.load(SeqCst), requests);
        }
        let never = NewApp { mark: Some("x-other"), asked: AtomicUsize::new(0) };
        assert_eq!(load::<Sheet>(&never, "https://app/file").await.err().unwrap().kind(), ErrorKind::Unavailable);
    }
}

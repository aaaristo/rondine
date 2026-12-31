//! Runs one of the app's own handlers for many inputs at the same time, and waits for all answers.
//!
//! ```
//! use rondine::prelude::*;
//!
//! #[derive(Serialize, Deserialize)]
//! struct Group {
//!     number: u32,
//!     words: Vec<String>,
//! }
//!
//! #[piece(timeout = 10)]
//! async fn search_group(ctx: Ctx, group: Group) -> Result<Vec<String>> {
//!     # let _ = ctx;
//!     Ok(group.words)
//! }
//!
//! #[endpoint(GET "/search")]
//! async fn search(ctx: Ctx) -> ApiResult<Json<Vec<String>>> {
//!     let groups = (0..64).map(|number| Group { number, words: vec!["swallow".into()] });
//!     let mut found = Vec::new();
//!     for answer in ctx.fan_out(search_group, groups).concurrency(32).await {
//!         found.extend(answer?);
//!     }
//!     Ok(Json(found))
//! }
//!
//! let app = App::new("search").piece(search_group).endpoint(search);
//! ```
//!
//! **Answers** come in the order of the inputs, each with its own `Result`. A piece that fails doesn't stop the
//! others, and is not repeated.
//!
//! **How many at once.** [`FanOut::concurrency`] is for this one fan-out: ten requests that each run 32 pieces run
//! 320 of them. The others wait, and one starts as soon as another one ends. Without it, up to
//! [`DEFAULT_CONCURRENCY`] run at once.
//!
//! **When the cloud is busy** it can refuse to start a piece. It then waits and is tried again, with growing pauses
//! of partly random length, until the caller's time is up. That is safe, because a refused piece never ran. A piece
//! that didn't start at all ends with [`ErrorKind::NotStarted`]; the app can start it again without doing
//! anything twice.
//!
//! **Time.** A piece may take as long as its `timeout`, 25 seconds unless `#[piece(timeout = 60)]` says otherwise, but
//! never longer than the handler that waits for it. A second before the caller's own time is up, the fan-out ends:
//! finished pieces keep their answers, waiting ones get `NotStarted`, and running ones `Unavailable`; those stop
//! at their next `.await` too, but what they did so far stays done.
//!
//! **Limits.** At most [`MAX_PIECES`] inputs. An input and an answer have at most
//! [`MAX_PIECE_BYTES`] each, as JSON; put anything larger in a bucket. All answers
//! are in the caller's memory together.
//!
//! **Memory.** A piece can't rely on what an earlier one left in memory, but may use it as a cache. How much each
//! piece has of its own depends on the target; the README says what each one guarantees.
//!
//! A piece can't start a fan-out itself, so nothing can loop, and nobody can start a piece from outside the app.

use crate::ctx::Ctx;
use crate::error::{Error, ErrorKind, Result};
use crate::limits::{DEFAULT_CONCURRENCY, MAX_CONCURRENCY, MAX_PIECES, MAX_PIECE_BYTES, MAX_RESPONSE_DEADLINE};
use crate::log::Trace;
use crate::time::Timestamp;
use crate::BoxFuture;
use bytes::Bytes;
use futures::future::{join_all, select, Either};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::future::IntoFuture;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// Where adapters that call the app over HTTP send pieces. An answer 200 is one of
/// [`App::handle_piece`](crate::App::handle_piece); 403 means the app could not make sure that it called itself.
#[doc(hidden)]
pub const ROUTE: &str = "/_rondine/piece";

/// The first pause after the cloud refused a piece, and the longest one.
const FIRST_PAUSE: Duration = Duration::from_millis(100);
const LONGEST_PAUSE: Duration = Duration::from_secs(2);
/// How long a piece may take to start, on top of its own time.
const START: Duration = Duration::from_secs(15);

/// A handler that runs for one input of a fan-out. Made by `#[piece]`.
pub trait Piece: Send + 'static {
    const NAME: &'static str;
    /// Seconds.
    const TIMEOUT: u64;
    type Input: Serialize + DeserializeOwned + Send + 'static;
    type Output: Serialize + DeserializeOwned + Send + 'static;
    fn run(ctx: Ctx, input: Self::Input) -> BoxFuture<'static, Result<Self::Output>>;
}

type Handler = Arc<dyn Fn(Ctx, String) -> BoxFuture<'static, Result<String>> + Send + Sync>;

/// A piece as an app registers it.
#[derive(Clone)]
pub struct PieceDef {
    pub name: &'static str,
    pub timeout: Duration,
    handler: Handler,
}

impl PieceDef {
    pub fn of<P: Piece>() -> Self {
        let handler: Handler = Arc::new(|ctx, input| {
            Box::pin(async move {
                let input = serde_json::from_str(&input).map_err(|e| Error::invalid(format!("the input does not match the type: {e}")))?;
                let answer = serde_json::to_string(&P::run(ctx, input).await?)?;
                fits("answer", &answer)?;
                Ok(answer)
            })
        });
        PieceDef { name: P::NAME, timeout: Duration::from_secs(P::TIMEOUT), handler }
    }

    pub(crate) fn check(&self) -> std::result::Result<(), String> {
        if self.timeout.is_zero() || self.timeout > MAX_RESPONSE_DEADLINE {
            return Err(format!("piece `{}`: the timeout must be 1 to {} seconds", self.name, MAX_RESPONSE_DEADLINE.as_secs()));
        }
        Ok(())
    }

    /// Runs it, for `left` at most.
    pub(crate) async fn run(&self, ctx: &Ctx, input: String, left: Duration) -> Result<String> {
        match select((self.handler)(ctx.clone(), input), Box::pin(ctx.sleep(left))).await {
            Either::Left((done, _)) => done,
            Either::Right(_) if left < self.timeout => Err(Error::unavailable("stopped, because the time of its caller was up")),
            Either::Right(_) => Err(Error::unavailable(format!("took longer than {} s", self.timeout.as_secs()))),
        }
    }
}

fn fits(what: &str, json: &str) -> Result<()> {
    if json.len() > MAX_PIECE_BYTES {
        return Err(Error::limit_exceeded(format!("the {what} is {} bytes, the portable limit is {MAX_PIECE_BYTES}; put it in a bucket", json.len())));
    }
    Ok(())
}

/// What an adapter brings to another run of the app: `body` goes to
/// [`App::handle_piece`](crate::App::handle_piece) there.
#[derive(Debug, Clone)]
pub struct PieceCall {
    pub name: &'static str,
    /// JSON.
    pub body: Bytes,
}

/// How that went.
#[derive(Debug, Clone)]
pub enum Outcome {
    /// What `handle_piece` returned.
    Answer(Bytes),
    /// The cloud is busy, and the piece has certainly not started: it is tried again.
    Refused(String),
    /// It is not tried again, because it may have started.
    Failed(Error),
}

/// The body of a [`PieceCall`]. Input and answer are text in it, so they arrive exactly as they were.
#[derive(Serialize, Deserialize)]
pub(crate) struct Request {
    pub piece: String,
    pub trace: Option<String>,
    /// When the caller stops waiting, in milliseconds since 1970.
    pub until: i64,
    pub input: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Answer {
    Ok(String),
    Error { kind: String, message: String },
}

impl From<Result<String>> for Answer {
    fn from(r: Result<String>) -> Self {
        match r {
            Ok(v) => Answer::Ok(v),
            Err(e) => Answer::Error { kind: e.kind().name(), message: e.message().to_owned() },
        }
    }
}

fn read<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    match serde_json::from_slice(body) {
        Ok(Answer::Ok(json)) => serde_json::from_str(&json).map_err(|e| Error::internal(format!("the answer does not match the type: {e}"))),
        Ok(Answer::Error { kind, message }) => Err(Error::new(ErrorKind::parse(&kind), message)),
        Err(_) => Err(Error::unavailable("the piece ended without an answer")),
    }
}

/// Where one piece is.
enum State<T> {
    /// It has not started; why, if the cloud refused it.
    Waiting(Option<String>),
    Running,
    Done(Result<T>),
}

impl<T> State<T> {
    /// When the time is up.
    fn end(self) -> Result<T> {
        match self {
            State::Done(r) => r,
            State::Running => Err(Error::unavailable("the piece did not end before the time of its caller was up")),
            State::Waiting(None) => Err(Error::new(ErrorKind::NotStarted, "the piece did not start before the time of its caller was up")),
            State::Waiting(Some(why)) => {
                Err(Error::new(ErrorKind::NotStarted, format!("the piece did not start before the time of its caller was up, because the cloud refused it: {why}")))
            }
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Many runs of a [`Piece`]; `.await` it. See [`crate::fan_out`].
#[must_use = "a fan-out does nothing until it is awaited"]
pub struct FanOut<P: Piece> {
    ctx: Ctx,
    inputs: Vec<P::Input>,
    concurrency: usize,
}

impl<P: Piece> FanOut<P> {
    pub(crate) fn new(ctx: &Ctx, inputs: Vec<P::Input>) -> Self {
        FanOut { ctx: ctx.clone(), inputs, concurrency: DEFAULT_CONCURRENCY }
    }

    /// How many run at once, 1 to [`MAX_CONCURRENCY`]: in this fan-out, not in the whole app.
    pub fn concurrency(mut self, n: usize) -> Self {
        self.concurrency = n;
        self
    }

    fn check(&self) -> Result<()> {
        if self.ctx.in_piece {
            return Err(Error::invalid(format!("`{}` can't run here: a piece of a fan-out can't start another fan-out", P::NAME)));
        }
        if self.ctx.pieces.as_ref().is_some_and(|known| !known.iter().any(|p| p.name == P::NAME)) {
            return Err(Error::invalid(format!("register the piece with App::piece({})", P::NAME)));
        }
        if !(1..=MAX_CONCURRENCY).contains(&self.concurrency) {
            return Err(Error::invalid(format!("the concurrency of a fan-out is 1 to {MAX_CONCURRENCY}, not {}", self.concurrency)));
        }
        if self.inputs.len() > MAX_PIECES {
            return Err(Error::limit_exceeded(format!("a fan-out has {} inputs, the portable limit is {MAX_PIECES}", self.inputs.len())));
        }
        Ok(())
    }

    async fn run(self) -> Vec<Result<P::Output>> {
        let count = self.inputs.len();
        if let Err(e) = self.check() {
            return (0..count).map(|_| Err(e.clone())).collect();
        }
        let left = self.ctx.time_left();
        // the caller needs a moment to do something with the answers
        let left = left.saturating_sub((left / 10).min(Duration::from_secs(1)));
        let until = self.ctx.now() + left;
        let states: Mutex<Vec<State<P::Output>>> = Mutex::new((0..count).map(|_| State::Waiting(None)).collect());
        {
            let ctx = &self.ctx;
            let (states, inputs) = (&states, &Mutex::new(self.inputs.into_iter().enumerate()));
            let set = |i: usize, s| lock(states)[i] = s;
            let slots = (0..self.concurrency.min(count)).map(|_| async move {
                // the pieces of other slots may have ended because the time is up: then nothing new starts
                while ctx.now() < until {
                    let Some((i, input)) = lock(inputs).next() else { return };
                    let done = match pack::<P>(ctx, input, until) {
                        Ok(call) => start::<P>(ctx, call, until, |s| set(i, s)).await,
                        Err(e) => Err(e),
                    };
                    set(i, State::Done(done));
                }
            });
            // what is still under way when the time is up is dropped here
            select(Box::pin(join_all(slots)), Box::pin(ctx.sleep(left))).await;
        }
        states.into_inner().unwrap_or_else(|p| p.into_inner()).into_iter().map(State::end).collect()
    }
}

impl<P: Piece> IntoFuture for FanOut<P> {
    type Output = Vec<Result<P::Output>>;
    type IntoFuture = BoxFuture<'static, Self::Output>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.run())
    }
}

fn pack<P: Piece>(ctx: &Ctx, input: P::Input, until: Timestamp) -> Result<PieceCall> {
    let input = serde_json::to_string(&input)?;
    fits("input", &input)?;
    let request = Request { piece: P::NAME.to_owned(), trace: Some(ctx.trace().traceparent()), until: until.as_millis(), input };
    Ok(PieceCall { name: P::NAME, body: serde_json::to_vec(&request)?.into() })
}

/// Starts one piece, again and again while the cloud refuses it, and waits for its answer.
async fn start<P: Piece>(ctx: &Ctx, call: PieceCall, until: Timestamp, set: impl Fn(State<P::Output>)) -> Result<P::Output> {
    let longest = Duration::from_secs(P::TIMEOUT) + START;
    let mut pause = FIRST_PAUSE;
    loop {
        set(State::Running);
        let outcome = match select(ctx.platform().run_piece(call.clone()), Box::pin(ctx.sleep(longest))).await {
            Either::Left((outcome, _)) => outcome,
            Either::Right(_) => Outcome::Failed(Error::unavailable("the piece did not answer in time")),
        };
        match outcome {
            Outcome::Answer(body) => return read(&body),
            Outcome::Failed(e) => return Err(e),
            Outcome::Refused(why) => {
                set(State::Waiting(Some(why.clone())));
                ctx.sleep(jitter(pause, ctx.platform().random_u128())).await;
                pause = (pause * 2).min(LONGEST_PAUSE);
                if ctx.now() >= until {
                    return State::Waiting(Some(why)).end();
                }
            }
        }
    }
}

/// Between half of `pause` and all of it, so that pieces refused together don't come back together.
fn jitter(pause: Duration, random: u128) -> Duration {
    let half = pause / 2;
    half + Duration::from_micros((random % (half.as_micros() + 1)) as u64)
}

impl Request {
    pub(crate) fn trace(&self) -> Option<Trace> {
        self.trace.as_deref().and_then(Trace::parse)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pauses_vary() {
        let p = Duration::from_millis(100);
        assert_eq!(jitter(p, 0), p / 2);
        assert_eq!(jitter(p, 50_000), p);
        assert!((0..1000u128).all(|r| (p / 2..=p).contains(&jitter(p, r * 7919))));
    }

    #[test]
    fn answers_keep_their_kind_of_error() {
        for kind in ErrorKind::ALL {
            let body = serde_json::to_vec(&Answer::from(Err(Error::new(kind, "no")))).unwrap();
            assert_eq!(read::<u32>(&body).unwrap_err(), Error::new(kind, "no"));
        }
        assert_eq!(read::<u32>(b"{\"ok\":\"7\"}").unwrap(), 7);
        assert_eq!(read::<u32>(b"").unwrap_err().kind(), ErrorKind::Unavailable);
    }
}

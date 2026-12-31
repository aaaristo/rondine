//! The pieces of fan-outs. Each runs in a Durable Object, because the calls of a Worker to itself all stay in one
//! isolate, with one thread and one set of connections.
//!
//! The objects store nothing. Their names come from a fixed set, so that they stay warm between fan-outs, and every
//! continent has its own set: an object stays for good where it was first used.

use super::send::send;
use super::Runtime;
use crate::bindings::PIECES_BINDING;
use rondine::fan_out::{Outcome, PieceCall};
use rondine::{App, BoxFuture, Ctx, Error};
use std::cell::RefCell;
use std::sync::Arc;
use worker::{Env, Method, Request, RequestInit, Response, State};

/// How many objects a continent has. Measured with fan-outs of 32 pieces on a real account: with 32 objects, ten
/// fan-outs at once took up to twice as long; with 128 and more, many pieces met an object that wasn't warm yet.
const OBJECTS: usize = 64;
/// Says in which namespace the caller works (see [`crate::Bindings::namespace`]).
const NAMESPACE: &str = "x-rondine-namespace";
const ORIGIN: &str = "x-rondine-origin";

/// The objects this isolate uses at the moment.
struct InUse {
    /// Where it starts to look: at one half or the other, so that isolates don't all use the same ones, and a
    /// fan-out in another isolate still finds warm ones.
    first: usize,
    pieces: Vec<u16>,
}

impl InUse {
    /// The first object without a piece of this isolate; the one with the fewest if there is none.
    fn take(&mut self) -> usize {
        let n = self.pieces.len();
        let at = (0..n).map(|i| (self.first + i) % n).min_by_key(|i| self.pieces[*i]).unwrap_or(0);
        self.pieces[at] += 1;
        at
    }
}

thread_local! {
    static IN_USE: RefCell<Option<InUse>> = const { RefCell::new(None) };
}

/// An object in use; given back when dropped.
struct Taken(usize);

impl Taken {
    fn new(random: u128) -> Self {
        IN_USE.with(|u| {
            let mut u = u.borrow_mut();
            Taken(u.get_or_insert_with(|| InUse { first: (random % 2) as usize * (OBJECTS / 2), pieces: vec![0; OBJECTS] }).take())
        })
    }
    /// It has too much to do, perhaps for other isolates: look elsewhere from now on.
    fn avoid(&self) {
        IN_USE.with(|u| {
            if let Some(u) = u.borrow_mut().as_mut() {
                u.first = (self.0 + 1) % OBJECTS;
            }
        });
    }
}

impl Drop for Taken {
    fn drop(&mut self) {
        IN_USE.with(|u| {
            if let Some(u) = u.borrow_mut().as_mut() {
                u.pieces[self.0] = u.pieces[self.0].saturating_sub(1);
            }
        });
    }
}

/// Runs `call` in an object of its own. `near`: the continent of the caller, if known.
pub(super) fn run(env: &Env, namespace: &str, origin: Option<String>, near: &str, random: u128, call: PieceCall) -> BoxFuture<'static, Outcome> {
    let (env, namespace, near) = (env.clone(), namespace.to_owned(), near.to_owned());
    Box::pin(send(async move {
        let taken = Taken::new(random);
        let request = || {
            let headers = worker::Headers::new();
            headers.set(NAMESPACE, &namespace)?;
            if let Some(origin) = &origin {
                headers.set(ORIGIN, origin)?;
            }
            let mut init = RequestInit::new();
            init.with_method(Method::Post).with_headers(headers).with_body(Some(js_sys::Uint8Array::from(&call.body[..]).into()));
            let stub = env.durable_object(PIECES_BINDING)?.get_by_name(&format!("{near}{}", taken.0))?;
            Ok::<_, worker::Error>((stub, Request::new_with_init("https://piece/", &init)?))
        };
        let (stub, request) = match request() {
            Ok(r) => r,
            Err(e) => return Outcome::Failed(Error::internal(format!("the script can't start pieces; run `rondine up` ({e})"))),
        };
        let mut res = match stub.fetch_with_request(request).await {
            Ok(res) => res,
            Err(e) if is_overloaded(&e) => {
                taken.avoid();
                return Outcome::Refused(e.to_string());
            }
            Err(e) => return Outcome::Failed(Error::unavailable(format!("the object of the piece: {e}"))),
        };
        match (res.status_code(), res.bytes().await) {
            (200, Ok(body)) => Outcome::Answer(body.into()),
            (status, Ok(_)) => Outcome::Failed(Error::unavailable(format!("the object of the piece answered {status}"))),
            (_, Err(e)) => Outcome::Failed(Error::unavailable(format!("the object of the piece: {e}"))),
        }
    }))
}

/// Cloudflare didn't give the object the request, because too many wait for it already.
fn is_overloaded(e: &worker::Error) -> bool {
    let flag = js_sys::Reflect::get(&e.to_js_value(), &"overloaded".into()).ok().and_then(|v| v.as_bool());
    flag == Some(true) || e.to_string().contains("Durable Object is overloaded")
}

/// The Durable Object that runs pieces, several at the same time if need be.
pub struct PieceObject {
    state: State,
    env: Env,
}

impl PieceObject {
    pub fn new(state: State, env: Env) -> Self {
        PieceObject { state, env }
    }

    /// Only the script itself has the binding with which this can be called.
    pub async fn fetch(&self, app: fn() -> App, mut req: Request) -> worker::Result<Response> {
        let rt = Runtime::get(app)?;
        let header = |name: &str| req.headers().get(name).ok().flatten();
        let (namespace, origin) = (header(NAMESPACE).unwrap_or_default(), header(ORIGIN));
        let mut platform = rt.platform(self.env.clone()).map_err(|e| worker::Error::RustError(e.to_string()))?;
        if let Some(origin) = origin {
            platform = platform.with_request_origin(&origin);
        }
        if !namespace.is_empty() {
            platform = platform.with_namespace(&namespace);
        }
        let body = req.bytes().await?;
        let answer = rt.app().handle_piece(&Ctx::new(Arc::new(platform)), &body).await;
        self.state.wait_until(rt.flush(self.env.clone()));
        Response::from_bytes(answer)
    }
}

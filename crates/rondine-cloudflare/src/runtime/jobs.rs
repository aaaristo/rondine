//! Jobs in Cloudflare Containers. Every container belongs to a Durable Object of its own, named by the token of
//! the start, which starts, watches and stops it.
//!
//! The object keeps in its storage: `started` and `stop` (when), `killed` (it was ended by force) and `end`
//! (when, with the exit code). An alarm every minute keeps it awake while its container runs: Cloudflare stops
//! the container of an object that sleeps.

use super::platform::now;
use super::send::send;
use super::worker_err;
use crate::bindings::JOBS_BINDING;
use async_trait::async_trait;
use crate::presign::MARK;
use rondine::jobs::{ContainerState, JobRunner, JobStart, Size, MARK_VAR};
use rondine::{Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::rc::Rc;
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;
use worker::{Env, Request, Response, State};

const MINUTE: i64 = 60_000;
/// How long a container has to end after it was asked to. Cloudflare has no limit of its own.
const GRACE: i64 = 30_000;
/// How long the container may outlive its object, for example while a new version of the app starts.
const ORPHAN: i64 = 10 * MINUTE;
/// How long the object remembers how the container ended.
const REMEMBER: i64 = 7 * 24 * 60 * MINUTE;
const SIGTERM: i32 = 15;

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Ask {
    Start {
        job: String,
        size: Size,
        #[serde(default)]
        base: Option<String>,
        env: BTreeMap<String, String>,
    },
    State,
    Stop,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Answer {
    Done,
    State(ContainerState),
    /// The container can't start; `later` if it may another time.
    Refused { later: bool, why: String },
}

#[derive(Debug, Serialize, Deserialize)]
struct End {
    at: i64,
    code: Option<i32>,
}

fn get(o: &JsValue, name: &str) -> JsValue {
    js_sys::Reflect::get(o, &name.into()).unwrap_or(JsValue::UNDEFINED)
}

fn set(o: &js_sys::Object, name: &str, v: impl Into<JsValue>) {
    // fails only for objects that don't take properties
    let _ = js_sys::Reflect::set(o, &name.into(), &v.into());
}

fn call(o: &JsValue, method: &str, args: &[JsValue]) -> std::result::Result<JsValue, JsValue> {
    let f: js_sys::Function = get(o, method).dyn_into()?;
    f.apply(o, &args.iter().collect::<js_sys::Array>())
}

fn text(e: &JsValue) -> String {
    get(e, "message").as_string().unwrap_or_else(|| format!("{e:?}"))
}

/// `{ image, instance, enableInternet, env, labels }`. The `worker` crate doesn't know the first two yet.
fn options(image: JsValue, job: &str, size: Size, env: &BTreeMap<String, String>) -> JsValue {
    let instance = js_sys::Object::new();
    set(&instance, "vcpu", size.cpus());
    set(&instance, "memoryMib", size.memory_mb());
    set(&instance, "diskMb", size.cpus() * 4000);
    let vars = js_sys::Object::new();
    env.iter().for_each(|(k, v)| set(&vars, k, v.as_str()));
    let labels = js_sys::Object::new();
    // at most 64 bytes, and only for people who look at Cloudflare's dashboard
    set(&labels, "job", job.chars().take(64).filter(char::is_ascii).collect::<String>());
    let o = js_sys::Object::new();
    set(&o, "image", image);
    set(&o, "instance", instance);
    set(&o, "enableInternet", true);
    set(&o, "env", vars);
    set(&o, "labels", labels);
    o.into()
}

/// The Durable Object of one container.
pub struct JobObject {
    state: State,
    /// Whether this instance of the object waits for the container's end.
    watching: Rc<Cell<bool>>,
}

impl JobObject {
    pub fn new(state: State, _: Env) -> Self {
        let o = JobObject { state, watching: Rc::default() };
        if let Some(c) = o.running() {
            o.watch(&c);
        }
        o
    }

    fn container(&self) -> Option<JsValue> {
        self.state.container().map(|c| AsRef::<JsValue>::as_ref(&c).clone())
    }

    fn running(&self) -> Option<JsValue> {
        self.container().filter(|c| get(c, "running").is_truthy())
    }

    /// Notes when and how the container ends, unless this instance does so already.
    fn watch(&self, container: &JsValue) {
        if self.watching.replace(true) {
            return;
        }
        // neither lasts longer than this instance of the object
        if let Ok(p) = call(container, "setInactivityTimeout", &[JsValue::from_f64(ORPHAN as f64)]) {
            self.state.wait_until(async move {
                if let Err(e) = JsFuture::from(js_sys::Promise::resolve(&p)).await {
                    worker::console_warn!("rondine: the container has no inactivity timeout: {}", text(&e));
                }
            });
        }
        let ended = match call(container, "monitor", &[]) {
            Ok(p) => js_sys::Promise::resolve(&p),
            Err(e) => {
                worker::console_warn!("rondine: cannot watch the container: {}", text(&e));
                self.watching.set(false);
                return;
            }
        };
        let (storage, watching) = (self.state.storage(), self.watching.clone());
        self.state.wait_until(async move {
            let code = match JsFuture::from(ended).await {
                Ok(_) => Some(0),
                Err(e) => {
                    let code = get(&e, "exitCode").as_f64().map(|c| c as i32);
                    if code.is_none() {
                        worker::console_warn!("rondine: the container of a job ended: {}", text(&e));
                    }
                    code
                }
            };
            // one that was killed "ends well" too
            let killed = storage.get::<bool>("killed").await.ok().flatten().unwrap_or(false);
            let end = End { at: now().as_millis(), code: code.filter(|_| !killed) };
            if let Err(e) = storage.put("end", &end).await {
                worker::console_warn!("rondine: the end of a container was not saved: {e}");
            }
            watching.set(false);
        });
    }

    async fn start(&self, job: &str, size: Size, base: Option<&str>, env: &BTreeMap<String, String>) -> worker::Result<Answer> {
        let storage = self.state.storage();
        if storage.get::<i64>("started").await?.is_some() {
            return Ok(Answer::Done);
        }
        let Some(c) = self.container() else {
            return Ok(Answer::Refused { later: true, why: "no container belongs to this app yet; run `rondine up`".into() });
        };
        let image = get(&get(&c, "images"), &crate::bindings::job_image(base));
        if image.is_undefined() {
            return Ok(Answer::Refused { later: true, why: "this app has no container image for the job yet; run `rondine up`".into() });
        }
        let at = now().as_millis();
        storage.put("started", at).await?;
        storage.set_alarm(MINUTE).await?;
        if let Err(e) = call(&c, "start", &[options(image, job, size, env)]) {
            storage.delete_alarm().await?;
            storage.delete("started").await?;
            let wrong = e.is_instance_of::<js_sys::TypeError>() || e.is_instance_of::<js_sys::RangeError>();
            return Ok(Answer::Refused { later: !wrong, why: text(&e) });
        }
        self.watch(&c);
        Ok(Answer::Done)
    }

    async fn look(&self) -> worker::Result<ContainerState> {
        let storage = self.state.storage();
        if let Some(end) = storage.get::<End>("end").await? {
            return Ok(ContainerState::Exited(end.code));
        }
        if storage.get::<i64>("started").await?.is_none() {
            return Ok(ContainerState::Gone);
        }
        if let Some(c) = self.running() {
            self.watch(&c);
            return Ok(ContainerState::Running);
        }
        if self.watching.get() {
            return Ok(ContainerState::Running); // it ended just now, and the code is on its way
        }
        // it ended while the object wasn't there
        storage.put("end", &End { at: now().as_millis(), code: None }).await?;
        Ok(ContainerState::Exited(None))
    }

    /// Asks the container to stop. Ends it by force if it was asked long enough ago.
    async fn stop(&self) -> worker::Result<()> {
        let storage = self.state.storage();
        let (true, Some(c)) = (self.look().await? == ContainerState::Running, self.running()) else { return Ok(()) };
        let at = now().as_millis();
        match storage.get::<i64>("stop").await? {
            None => {
                storage.put("stop", at).await?;
                storage.set_alarm(GRACE).await?;
                if let Err(e) = call(&c, "signal", &[SIGTERM.into()]) {
                    worker::console_warn!("rondine: cannot ask a container to stop: {}", text(&e));
                }
            }
            Some(asked) if at - asked >= GRACE => {
                storage.put("killed", true).await?;
                JsFuture::from(js_sys::Promise::resolve(&call(&c, "destroy", &[])?)).await?;
            }
            Some(_) => {}
        }
        Ok(())
    }

    pub async fn fetch(&self, mut req: Request) -> worker::Result<Response> {
        let answer = match req.json::<Ask>().await? {
            Ask::Start { job, size, base, env } => self.start(&job, size, base.as_deref(), &env).await?,
            Ask::State => Answer::State(self.look().await?),
            Ask::Stop => {
                self.stop().await?;
                Answer::Done
            }
        };
        Response::from_json(&answer)
    }

    pub async fn alarm(&self) -> worker::Result<Response> {
        let storage = self.state.storage();
        match self.look().await? {
            ContainerState::Gone => {}
            ContainerState::Exited(_) => {
                let at = storage.get::<End>("end").await?.map_or(0, |e| e.at);
                let left = at + REMEMBER - now().as_millis();
                if left > 0 {
                    storage.set_alarm(left).await?;
                } else {
                    storage.delete_all().await?;
                }
            }
            _ => {
                // first, so that a failure below doesn't end the chain
                storage.set_alarm(MINUTE).await?;
                if storage.get::<i64>("stop").await?.is_some() {
                    self.stop().await?;
                }
            }
        }
        Response::empty()
    }
}

/// The app's side: asks the object of a container.
pub(super) struct Containers {
    env: Env,
}

impl Containers {
    /// `None` for an app without jobs.
    pub(super) fn new(env: &Env) -> Option<Self> {
        env.durable_object(JOBS_BINDING).ok().map(|_| Containers { env: env.clone() })
    }

    async fn ask(&self, handle: &str, ask: Ask) -> Result<Answer> {
        let body = serde_json::to_string(&ask).map_err(|e| Error::internal(e.to_string()))?;
        send(async move {
            let ns = self.env.durable_object(JOBS_BINDING).map_err(worker_err("Durable Object namespace"))?;
            let stub = ns.get_by_name(handle).map_err(worker_err("Durable Object stub"))?;
            let mut init = worker::RequestInit::new();
            init.with_method(worker::Method::Post).with_body(Some(body.into()));
            let req = Request::new_with_init("https://job/", &init).map_err(worker_err("container object"))?;
            let mut res = stub.fetch_with_request(req).await.map_err(worker_err("container object"))?;
            if res.status_code() != 200 {
                return Err(Error::unavailable(format!("container object: status {}", res.status_code())));
            }
            res.json().await.map_err(worker_err("container object"))
        })
        .await
    }
}

#[async_trait]
impl JobRunner for Containers {
    async fn start(&self, mut start: JobStart) -> Result<String> {
        // for some seconds, parts of Cloudflare answer "not found" for a new Worker
        start.env.insert(MARK_VAR.to_owned(), MARK.to_owned());
        match self.ask(&start.token, Ask::Start { job: start.job, size: start.size, base: start.base, env: start.env }).await? {
            Answer::Refused { later, why } => {
                let kind = if later { ErrorKind::Unavailable } else { ErrorKind::Invalid };
                Err(Error::new(kind, format!("start a container: {why}")))
            }
            _ => Ok(start.token),
        }
    }

    async fn state(&self, handle: &str) -> Result<ContainerState> {
        match self.ask(handle, Ask::State).await? {
            Answer::State(s) => Ok(s),
            other => Err(Error::internal(format!("unexpected answer of a container object: {other:?}"))),
        }
    }

    async fn stop(&self, handle: &str) -> Result<()> {
        self.ask(handle, Ask::Stop).await.map(|_| ())
    }
}

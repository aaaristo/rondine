//! Where a program runs outside WebAssembly: in a process of its own, which is this program started again. In
//! tests, in a thread.

use std::io::{BufReader, BufWriter, Read, Write};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU8, Ordering::Relaxed};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

use futures::channel::mpsc as answers;
use futures::StreamExt;
use rondine::{Error, Result};

use crate::engine::{Command, Engine, Event};

/// Set in the environment of the second process, and nothing else is.
const WORKER: &str = "RONDINE_SANDBOX_WORKER";
/// Room for 1,000 nested calls, with a lot to spare.
const STACK: usize = 16 << 20;
/// The largest message between the two processes.
const MAX_MESSAGE: usize = 256 << 20;

const UNREGISTERED: u8 = 0;
const PROCESS: u8 = 1;
const THREAD: u8 = 2;
static MODE: AtomicU8 = AtomicU8::new(UNREGISTERED);

/// Called while the app is built. In the second process this doesn't return.
pub(crate) fn register() {
    if std::env::var_os(WORKER).is_some() {
        let done = thread::Builder::new().stack_size(STACK).spawn(|| serve(std::io::stdin(), std::io::stdout())).map(thread::JoinHandle::join);
        std::process::exit(i32::from(!matches!(done, Ok(Ok(())))));
    }
    // a deployed app is built at the start of its program. In a test, it is the test's program that would be started again.
    let mode = if thread::current().name() == Some("main") { PROCESS } else { THREAD };
    let _ = MODE.compare_exchange(UNREGISTERED, mode, Relaxed, Relaxed);
}

/// Whether the program has the memory of its process for itself.
pub(crate) fn own_process() -> bool {
    MODE.load(Relaxed) == PROCESS
}

fn send(to: &mut impl Write, message: &impl serde::Serialize) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(message)?;
    to.write_all(&(bytes.len() as u32).to_le_bytes())?;
    to.write_all(&bytes)?;
    to.flush()
}

fn receive<T: serde::de::DeserializeOwned>(from: &mut impl Read) -> std::io::Result<T> {
    let mut len = [0; 4];
    from.read_exact(&mut len)?;
    let len = u32::from_le_bytes(len) as usize;
    if len > MAX_MESSAGE {
        return Err(std::io::Error::other("message too large"));
    }
    let mut bytes = vec![0; len];
    from.read_exact(&mut bytes)?;
    Ok(serde_json::from_slice(&bytes)?)
}

/// Runs one program: a command in, an event out, until the other side goes away.
fn serve(from: impl Read, to: impl Write) {
    let (mut from, mut to) = (BufReader::new(from), BufWriter::new(to));
    let mut engine = None;
    while let Ok(command) = receive::<Command>(&mut from) {
        let event = match command {
            Command::Start(start) => {
                let (e, event) = Engine::start(*start);
                engine = Some(e);
                event
            }
            Command::Answer(a) => match engine.as_mut() {
                Some(e) => e.answer(a),
                None => return,
            },
        };
        if send(&mut to, &event).is_err() {
            return;
        }
    }
}

/// The app's side. Dropping it ends the program.
pub(crate) struct Program {
    commands: mpsc::Sender<Command>,
    events: answers::UnboundedReceiver<Event>,
    child: Option<Arc<Mutex<Child>>>,
}

impl Program {
    pub fn new() -> Result<Self> {
        let failed = |e: std::io::Error| Error::internal(format!("the sandbox didn't start: {e}"));
        let (from, to, child): (Box<dyn Read + Send>, Box<dyn Write + Send>, _) = match MODE.load(Relaxed) {
            PROCESS => {
                let mut child = std::process::Command::new(std::env::current_exe().map_err(failed)?)
                    .env_clear()
                    .env(WORKER, "1")
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .spawn()
                    .map_err(failed)?;
                let (to, from) = (child.stdin.take().expect("piped"), child.stdout.take().expect("piped"));
                (Box::new(from), Box::new(to), Some(Arc::new(Mutex::new(child))))
            }
            THREAD => {
                let (theirs, to) = std::io::pipe().map_err(failed)?;
                let (from, back) = std::io::pipe().map_err(failed)?;
                thread::Builder::new().stack_size(STACK).spawn(|| serve(theirs, back)).map_err(failed)?;
                (Box::new(from), Box::new(to), None)
            }
            _ => return Err(Error::internal("add .sandbox() to the app, in app()")),
        };
        let (commands, todo) = mpsc::channel::<Command>();
        let (tell, events) = answers::unbounded();
        let (mut from, mut to) = (BufReader::new(from), BufWriter::new(to));
        thread::Builder::new()
            .spawn(move || {
                for command in todo {
                    // when the program is gone, `tell` is dropped, and the app sees that
                    let Ok(event) = send(&mut to, &command).and_then(|()| receive(&mut from)) else { return };
                    if tell.unbounded_send(event).is_err() {
                        return;
                    }
                }
            })
            .map_err(failed)?;
        Ok(Program { commands, events, child })
    }

    /// The next event. `None` if the program crashed.
    pub async fn step(&mut self, command: Command) -> Option<Event> {
        self.commands.send(command).ok()?;
        self.events.next().await
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        if let Some(child) = &self.child {
            let mut child = child.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let _ = child.kill();
            // it has ended, so this doesn't take long; without it, the process would stay in the system's table
            let _ = child.wait();
        }
    }
}

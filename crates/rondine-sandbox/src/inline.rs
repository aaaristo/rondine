//! In WebAssembly there are no processes: the program runs in the app's own memory, with a step counter as its clock.

use std::cell::Cell;
use std::rc::Rc;

use js_sys::Reflect;
use rondine::Result;
use wasm_bindgen::prelude::*;

use crate::engine::{Command, Engine, Event};

/// Checks that count as one second. A Worker's clock stands still while code computes, so time can't end a loop.
const STEPS_PER_SECOND: f64 = 200_000.0;

pub(crate) fn register() {}

pub(crate) fn own_process() -> bool {
    // between two events nothing else runs, so what is allocated is the program's
    true
}

pub(crate) struct Program(Local<Option<Engine>>);

/// A Worker has one thread.
struct Local<T>(T);
// SAFETY: WebAssembly without threads; nothing can be sent anywhere.
#[cfg(not(target_feature = "atomics"))]
unsafe impl<T> Send for Local<T> {}
#[cfg(not(target_feature = "atomics"))]
unsafe impl<T> Sync for Local<T> {}

impl Program {
    pub fn new() -> Result<Self> {
        Ok(Program(Local(None)))
    }

    pub async fn step(&mut self, command: Command) -> Option<Event> {
        with_steps(|| match command {
            Command::Start(start) => {
                let (e, event) = Engine::start(*start);
                self.0 .0 = Some(e);
                Some(event)
            }
            Command::Answer(a) => self.0 .0.as_mut().map(|e| e.answer(a)),
        })
    }
}

thread_local! {
    static STEPS: Rc<Cell<f64>> = Rc::new(Cell::new(0.0));
}

/// Monty asks `performance.now()` for the time at every check. While `f` runs, a counter answers.
fn with_steps<T>(f: impl FnOnce() -> T) -> T {
    let performance = Reflect::get(&js_sys::global(), &"performance".into()).unwrap_or(JsValue::UNDEFINED);
    let now = JsValue::from("now");
    let steps = STEPS.with(Rc::clone);
    let clock = Closure::<dyn FnMut() -> f64>::new(move || {
        steps.set(steps.get() + 1.0);
        steps.get() * 1000.0 / STEPS_PER_SECOND
    });
    /// Puts the real clock back, also after a panic.
    struct Restore<'a>(&'a JsValue, &'a JsValue);
    impl Drop for Restore<'_> {
        fn drop(&mut self) {
            // the real one is on the prototype
            let _ = Reflect::delete_property(self.0.unchecked_ref::<js_sys::Object>(), self.1);
        }
    }
    let _ = Reflect::set(&performance, &now, clock.as_ref());
    let _restore = Restore(&performance, &now);
    f()
}

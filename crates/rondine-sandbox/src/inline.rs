//! In WebAssembly there are no processes: the program runs in the app's own memory, with a step counter as its clock.

use std::cell::Cell;
use std::rc::Rc;

use js_sys::Reflect;
use rondine::Result;
use wasm_bindgen::prelude::*;

use crate::engine::{Command, Engine, Event};
use crate::memory::large_numbers;

/// Checks that count as one second. A Worker's clock stands still while code computes, so time can't end a loop.
const STEPS_PER_SECOND: f64 = 200_000.0;

pub(crate) fn register() {}

pub(crate) fn own_process() -> bool {
    // between two events nothing else runs, so what is allocated is the program's
    true
}

pub(crate) struct Program {
    engine: Local<Option<Engine>>,
    /// Steps for large numbers so far, and how many there can be.
    work: u32,
    allowed: u32,
}

/// A Worker has one thread.
struct Local<T>(T);
// SAFETY: WebAssembly without threads; nothing can be sent anywhere.
#[cfg(not(target_feature = "atomics"))]
unsafe impl<T> Send for Local<T> {}
#[cfg(not(target_feature = "atomics"))]
unsafe impl<T> Sync for Local<T> {}

impl Program {
    pub fn new() -> Result<Self> {
        Ok(Program { engine: Local(None), work: 0, allowed: 0 })
    }

    pub async fn step(&mut self, command: Command) -> Option<Event> {
        if let Command::Start(start) = &command {
            self.allowed = (start.time_ms as f64 / 1000.0 * STEPS_PER_SECOND) as u32;
        }
        let engine = &mut self.engine.0;
        let (event, work) = with_steps(self.work, self.allowed, || match command {
            Command::Start(start) => {
                let (e, event) = Engine::start(*start);
                *engine = Some(e);
                Some(event)
            }
            Command::Answer(a) => engine.as_mut().map(|e| e.answer(a)),
        });
        self.work = work;
        event
    }
}

thread_local! {
    static STEPS: Rc<Cell<f64>> = Rc::new(Cell::new(0.0));
}

/// Monty asks `performance.now()` for the time at every check. While `f` runs, a counter answers. Also gives back the steps for large
/// numbers so far.
fn with_steps<T>(work: u32, allowed: u32, f: impl FnOnce() -> T) -> (T, u32) {
    let performance = Reflect::get(&js_sys::global(), &"performance".into()).unwrap_or(JsValue::UNDEFINED);
    let now = JsValue::from("now");
    let steps = STEPS.with(Rc::clone);
    let clock = Closure::<dyn FnMut() -> f64>::new(move || {
        steps.set(steps.get() + 1.0);
        // the counter never goes back while the program runs, and neither does the work
        (steps.get() + f64::from(large_numbers::work() - work)) * 1000.0 / STEPS_PER_SECOND
    });
    /// Puts the real clock back, also after a panic.
    struct Restore<'a>(&'a JsValue, &'a JsValue);
    impl Drop for Restore<'_> {
        fn drop(&mut self) {
            // the real one is on the prototype
            let _ = Reflect::delete_property(self.0.unchecked_ref::<js_sys::Object>(), self.1);
            large_numbers::stop();
        }
    }
    let _ = Reflect::set(&performance, &now, clock.as_ref());
    let _restore = Restore(&performance, &now);
    large_numbers::start(work, allowed);
    let result = f();
    (result, large_numbers::stop())
}

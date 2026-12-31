//! # rondine-sandbox
//!
//! Runs Python code that a language model wrote. The code can calculate, filter and call the tools that the app hands it.
//! It can't reach anything else: no internet, files, secrets or data of the app.
//!
//! ```ignore
//! use rondine_sandbox::prelude::*;
//!
//! pub fn app() -> App {
//!     App::new("shop").sandbox().endpoints(endpoints![ask])
//! }
//!
//! // in any handler
//! let search = Tool::new("search_issues", "Finds issues", json!({
//!     "type": "object",
//!     "properties": { "query": { "type": "string" } },
//!     "required": ["query"],
//! }));
//! let run = ctx
//!     .sandbox()
//!     .input("limit", 90)
//!     .tool(search, |s: Search| async move { github.search(s).await })
//!     .python(&code)
//!     .await?;
//! match run {
//!     Run::Done { value, output } => ..,
//!     Run::Failed { error, output } => ..,   // give it to the model, which can correct its code
//!     _ => ..,
//! }
//! ```
//!
//! The interpreter is [Monty](https://github.com/pydantic/monty), which has a subset of Python. [`Sandbox::describe`]
//! gives a text for the model that says what is missing.
//!
//! **Where it runs.** In a process of its own, without the app's environment variables: the app's program starts itself
//! again for every run. That is why [`AppSandbox::sandbox`] has to be in `app()`. On Cloudflare there are no processes, so it runs in the
//! app's Worker. There the computing time is counted in steps, and there is a limit for calculations with
//! numbers of many thousand digits, which also ends a program that sorts more than 100,000 to 300,000 values with a `key`. In tests it runs in a thread, without the limit for memory.
//!
//! **Security.** The interpreter is the only wall. What the code gives back, prints, or passes to a tool is untrusted: it can
//! contain a script, or instructions for a model. A tool is also a way out, so don't combine private data with tools that reach
//! strangers.
//!
//! **Time and random numbers.** The clock shows when the run began and stands still, and `sleep` returns at once.

mod engine;
mod memory;
mod run;
#[cfg_attr(target_arch = "wasm32", path = "inline.rs")]
mod worker;

pub use rondine::Tool;
pub use run::{Run, Sandbox};

use rondine::{App, Ctx};

pub mod prelude {
    pub use crate::{AppSandbox, Run, Sandbox, SandboxCtx, Tool};
}

/// `App::new("shop").sandbox()`.
pub trait AppSandbox {
    /// Lets the app run code in a sandbox. It has to be called in `app()`, because the sandbox is the app's own program,
    /// started a second time: there, this call runs the code and ends the process.
    fn sandbox(self) -> Self;
}

impl AppSandbox for App {
    fn sandbox(self) -> Self {
        worker::register();
        self
    }
}

/// `ctx.sandbox()`.
pub trait SandboxCtx {
    fn sandbox(&self) -> Sandbox;
}

impl SandboxCtx for Ctx {
    fn sandbox(&self) -> Sandbox {
        Sandbox::new(self.clone())
    }
}

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::future::{select, BoxFuture, Either};
use rondine::{Ctx, Error, ErrorKind, Result, Tool};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{Map, Value};

use crate::engine::{check_depth, Command, Event, Signature, Start};
use crate::worker;

/// How a program ended.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Run {
    /// `value` is the value of the last line, `output` what the code printed.
    Done { value: Value, output: String },
    /// A Python error, in words that the model can use to correct its code. A limit that the program reached is one, too.
    Failed { error: String, output: String },
}

type Handler = Arc<dyn Fn(Value) -> BoxFuture<'static, Result<Value, String>> + Send + Sync>;

/// A program being prepared by [`SandboxCtx::sandbox`](crate::SandboxCtx::sandbox).
#[derive(Clone)]
pub struct Sandbox {
    ctx: Ctx,
    inputs: Vec<(String, Result<Value, String>)>,
    tools: Vec<(Tool, Handler)>,
    time: Duration,
    memory: usize,
    calls: usize,
    output: usize,
}

/// How long the app waits for the process beyond the program's own time, before it ends it.
const GRACE: Duration = Duration::from_secs(2);

impl Sandbox {
    pub(crate) fn new(ctx: Ctx) -> Self {
        Sandbox { ctx, inputs: Vec::new(), tools: Vec::new(), time: Duration::from_secs(5), memory: 32 << 20, calls: 100, output: 100_000 }
    }

    /// A variable that the code can use.
    pub fn input(mut self, name: impl Into<String>, value: impl Serialize) -> Self {
        self.inputs.push((name.into(), serde_json::to_value(value).map_err(|e| e.to_string())));
        self
    }

    /// A function that the code can call. The app runs it, and the code gets the result.
    ///
    /// If the input doesn't fit `I`, the code gets a Python error, and `f` isn't called. If `f` fails, the code gets a Python error
    /// as well: with the message if the error is the caller's fault, such as `NotFound`, otherwise without details, which are in the log.
    ///
    /// Without names, Python passes the inputs in the order of `required` in the tool's schema, then the others by their names.
    pub fn tool<I, O, F, Fut>(mut self, tool: Tool, f: F) -> Self
    where
        I: DeserializeOwned,
        O: Serialize,
        F: Fn(I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        let (name, ctx) = (tool.name.clone(), self.ctx.clone());
        let handler = move |input: Value| -> BoxFuture<'static, Result<Value, String>> {
            let work = serde_json::from_value::<I>(input).map(&f);
            let (name, ctx) = (name.clone(), ctx.clone());
            Box::pin(async move {
                let work = work.map_err(|e| format!("{name}(): {e}"))?;
                match work.await {
                    Ok(o) => serde_json::to_value(o).map_err(|e| format!("{name}(): {e}")),
                    Err(e) if matches!(e.kind(), ErrorKind::Internal | ErrorKind::Unavailable | ErrorKind::NotStarted) => {
                        rondine::warn!(ctx, "a sandbox tool failed", tool = name, error = e.to_string());
                        Err(format!("{name}() failed"))
                    }
                    Err(e) => Err(format!("{name}(): {}", e.message())),
                }
            })
        };
        self.tools.push((tool, Arc::new(handler)));
        self
    }

    /// The computing time of the whole program, without the time that tools take. 5 seconds if not set.
    pub fn time(mut self, time: Duration) -> Self {
        self.time = time;
        self
    }

    /// Bytes that the program's data can take. 32 MB if not set.
    pub fn memory(mut self, bytes: usize) -> Self {
        self.memory = bytes;
        self
    }

    /// How often the program can call tools. 100 if not set.
    pub fn calls(mut self, calls: usize) -> Self {
        self.calls = calls;
        self
    }

    /// About how many bytes of printed text to keep; the middle is left out. 100,000 if not set.
    pub fn output(mut self, bytes: usize) -> Self {
        self.output = bytes;
        self
    }

    /// A text for the model: the tools as Python functions, the inputs, the limits and what Python doesn't have here.
    pub fn describe(&self) -> String {
        let mut s = String::from(
            "Runs Python 3 code. The value of the last line is the result, and print() works too. There is no internet, there are no files and no packages.\n\
             Of the standard library, use only: base64, bisect, collections, copy, csv, dataclasses, datetime, decimal, difflib, functools, hashlib, heapq, \
             io, itertools, json, math, operator, random, re, statistics, string, textwrap, typing, unicodedata.\n\
             Not available: enum, abc, contextlib, string.Template, dataclasses.asdict, and classes that inherit from Exception.\n",
        );
        s.push_str(&format!("Limits: {} s of computing time, {} MB of memory, {} calls of functions.\n", self.time.as_secs_f64(), self.memory >> 20, self.calls));
        if !self.inputs.is_empty() {
            let names: Vec<&str> = self.inputs.iter().map(|(n, _)| n.as_str()).collect();
            s.push_str(&format!("These variables exist: {}\n", names.join(", ")));
        }
        if !self.tools.is_empty() {
            s.push_str("These functions exist, without an import. Call them in a normal line, a loop or a list comprehension, not inside a generator \
                 expression or the `key` of `sorted`:\n");
        }
        for (tool, _) in &self.tools {
            let list: Vec<String> = inputs(tool)
                .into_iter()
                .map(|n| {
                    let kind = python_type(&tool.input["properties"][n.as_str()]);
                    if required(tool).any(|r| r == n) { format!("{n}: {kind}") } else { format!("{n}: {kind} = ...") }
                })
                .collect();
            s.push_str(&format!("\ndef {}({}):\n    {}\n", tool.name, list.join(", "), tool.description.replace('\n', "\n    ")));
            for n in inputs(tool) {
                if let Some(d) = tool.input["properties"][n.as_str()]["description"].as_str() {
                    s.push_str(&format!("    {n}: {}\n", d.replace('\n', " ")));
                }
            }
        }
        s
    }

    /// Runs the code to its end. `Err` means that the sandbox or its settings failed, not the code.
    pub async fn python(self, code: &str) -> Result<Run> {
        let mut names = std::collections::HashSet::new();
        for name in self.inputs.iter().map(|(n, _)| n).chain(self.tools.iter().map(|(t, _)| &t.name)) {
            if !is_name(name) {
                return Err(Error::invalid(format!("`{name}` can't be a name in Python")));
            }
            if !names.insert(name.clone()) {
                return Err(Error::invalid(format!("two inputs or tools of the sandbox are named `{name}`")));
            }
        }
        let mut values = Vec::new();
        for (name, value) in self.inputs {
            let value = value.and_then(|v| check_depth(&v).map(|()| v)).map_err(|e| Error::invalid(format!("input `{name}`: {e}")))?;
            values.push((name, value));
        }
        let start = Start {
            code: code.to_owned(),
            inputs: values,
            tools: self.tools.iter().map(|(t, _)| Signature { name: t.name.clone(), inputs: inputs(t) }).collect(),
            time_ms: self.time.as_millis() as u64,
            memory: worker::own_process().then_some(self.memory),
            depth: if cfg!(target_arch = "wasm32") { 200 } else { 1000 },
            output: self.output,
            now_ms: self.ctx.now().as_millis(),
            seed: self.ctx.platform().random_u128() as u64,
        };
        let mut program = worker::Program::new()?;
        let mut command = Command::Start(Box::new(start));
        let mut calls = 0;
        loop {
            // the program ends itself after its time, except in one long calculation
            let step = select(Box::pin(program.step(command)), Box::pin(self.ctx.sleep(self.time + GRACE)));
            let event = match step.await {
                Either::Left((event, _)) => event,
                Either::Right(_) => return Ok(failed("TimeoutError: the program took too long")),
            };
            command = match event {
                None => return Ok(failed("the program crashed. Try it with less data or less nesting")),
                Some(Event::Done { value, output }) => return Ok(Run::Done { value, output }),
                Some(Event::Failed { error, output }) => return Ok(Run::Failed { error, output }),
                Some(Event::Call { name, input }) => {
                    calls += 1;
                    if calls > self.calls {
                        return Ok(failed(&format!("the program called functions more than {} times", self.calls)));
                    }
                    let Some((_, f)) = self.tools.iter().find(|(t, _)| t.name == name) else {
                        return Err(Error::internal(format!("the sandbox called `{name}`, which isn't a tool")));
                    };
                    Command::Answer(f(Value::Object(input)).await.and_then(|v| check_depth(&v).map(|()| v)))
                }
            };
        }
    }
}

fn failed(error: &str) -> Run {
    Run::Failed { error: error.to_owned(), output: String::new() }
}

fn required(tool: &Tool) -> impl Iterator<Item = &str> {
    tool.input["required"].as_array().into_iter().flatten().filter_map(Value::as_str)
}

/// The names of a tool's inputs: the required ones in their order, then the others.
fn inputs(tool: &Tool) -> Vec<String> {
    let mut names: Vec<String> = required(tool).map(str::to_owned).collect();
    let none = Map::new();
    for name in tool.input["properties"].as_object().unwrap_or(&none).keys() {
        if !names.contains(name) {
            names.push(name.clone());
        }
    }
    names
}

fn python_type(schema: &Value) -> &'static str {
    match schema["type"].as_str() {
        Some("string") => "str",
        Some("integer") => "int",
        Some("number") => "float",
        Some("boolean") => "bool",
        Some("array") => "list",
        Some("object") => "dict",
        _ => "object",
    }
}

fn is_name(s: &str) -> bool {
    const KEYWORDS: [&str; 35] = [
        "False", "None", "True", "and", "as", "assert", "async", "await", "break", "class", "continue", "def", "del", "elif", "else", "except",
        "finally", "for", "from", "global", "if", "import", "in", "is", "lambda", "nonlocal", "not", "or", "pass", "raise", "return", "try", "while",
        "with", "yield",
    ];
    !KEYWORDS.contains(&s) && s.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

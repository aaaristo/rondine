//! One run of a program in Monty: from the start, or from a tool's answer, to the next call or the end.

use std::collections::VecDeque;
use std::time::Duration;

use monty::{MontyRepl, ReplFunctionCall, ReplProgress, ReplStartError};
use monty_types::{
    CompileOptions, DateTimeSource, ExcType, ExtFunctionResult, MontyException, MontyObject, NameLookupResult, ObjectRef, OsPolicy, PrintWriter,
    ProcessTime, RandomSeed, RandomStart, ResourceLimits, ResourceTracker, SandboxTimeZone, SleepMode,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::memory;

/// What the engine needs to know of a tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Signature {
    pub name: String,
    /// The names of its inputs, in the order in which Python can pass them without a name.
    pub inputs: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Start {
    pub code: String,
    pub inputs: Vec<(String, Value)>,
    pub tools: Vec<Signature>,
    pub time_ms: u64,
    /// Bytes. None where the memory of the process is not only the program's.
    pub memory: Option<usize>,
    pub depth: usize,
    pub output: usize,
    /// What the clock shows, in milliseconds since 1970. It stands still.
    pub now_ms: i64,
    pub seed: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Command {
    Start(Box<Start>),
    /// What a tool gave back, or why it failed.
    Answer(Result<Value, String>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Event {
    Call { name: String, input: Map<String, Value> },
    Done { value: Value, output: String },
    Failed { error: String, output: String },
}

/// The program between two events.
pub(crate) struct Engine {
    paused: Option<ReplFunctionCall>,
    tools: Vec<Signature>,
    output: Output,
    used: usize,
}

impl Engine {
    pub fn start(start: Start) -> (Self, Event) {
        let mut e = Engine { paused: None, tools: start.tools, output: Output::new(start.output), used: 0 };
        memory::measure_from(0);
        let limits = ResourceLimits {
            max_feed_duration: Some(Duration::from_millis(start.time_ms)),
            max_memory: start.memory,
            max_recursion_depth: start.depth,
            ..Default::default()
        };
        let policy = OsPolicy {
            datetime: DateTimeSource::Fixed { unix_seconds: start.now_ms.div_euclid(1000), microsecond: (start.now_ms.rem_euclid(1000) * 1000) as u32 },
            timezone: SandboxTimeZone::utc(),
            sleep: SleepMode::Zero,
            process_time: ProcessTime::Zero,
            random_start: RandomStart::Seed(RandomSeed::Str(start.seed.to_string())),
        };
        let repl = MontyRepl::new("main.py", ResourceTracker::new(limits), CompileOptions::default()).with_os_policy(policy);
        let mut values: Vec<(String, MontyObject)> = start.inputs.iter().map(|(k, v)| (k.clone(), to_python(v))).collect();
        values.extend(e.tools.iter().map(|t| (t.name.clone(), MontyObject::function(t.name.clone(), None))));
        let next = repl.feed_start(&start.code, values, PrintWriter::Callback(&mut e.output));
        let event = e.go_on(next);
        (e, event)
    }

    /// Goes on after [`Event::Call`].
    pub fn answer(&mut self, answer: Result<Value, String>) -> Event {
        let Some(call) = self.paused.take() else {
            return Event::Failed { error: "the program isn't waiting for an answer".into(), output: String::new() };
        };
        memory::measure_from(self.used);
        let next = call.resume(python_answer(answer), PrintWriter::Callback(&mut self.output));
        self.go_on(next)
    }

    fn go_on(&mut self, mut next: Result<ReplProgress, Box<ReplStartError>>) -> Event {
        loop {
            next = match next {
                Err(e) => {
                    let error = match e.error.exc_type() {
                        ExcType::MemoryError if memory::large_numbers::full() => {
                            "MemoryError: the program calculates with numbers that are too large, or sorts too many values at once".into()
                        }
                        _ => e.error.to_string(),
                    };
                    return Event::Failed { error, output: self.output.take() };
                }
                Ok(ReplProgress::Complete { value, .. }) => {
                    let output = self.output.take();
                    return match to_json(value.as_ref(), DEPTH) {
                        Some(value) => Event::Done { value, output },
                        None => Event::Failed { error: format!("ValueError: the result {TOO_DEEP}"), output },
                    };
                }
                Ok(ReplProgress::FunctionCall(call)) => match self.input(&call) {
                    Ok(input) => {
                        let name = call.function_name.clone();
                        self.paused = Some(call);
                        self.used = memory::live().saturating_sub(monty_types::BASELINE_MEMORY.load(std::sync::atomic::Ordering::Relaxed));
                        return Event::Call { name, input };
                    }
                    Err(e) => call.resume(ExtFunctionResult::Error(MontyException::new(ExcType::TypeError, Some(e))), PrintWriter::Callback(&mut self.output)),
                },
                // files, environment variables, unknown modules: the usual Python errors
                Ok(ReplProgress::OsCall(call)) => {
                    let refused = call.function_call.no_handler_result();
                    call.resume(refused, PrintWriter::Callback(&mut self.output))
                }
                Ok(ReplProgress::NameLookup(name)) => name.resume(NameLookupResult::Undefined, PrintWriter::Callback(&mut self.output)),
                // no tool gives back a future
                Ok(ReplProgress::ResolveFutures(_)) => {
                    return Event::Failed { error: "RuntimeError: the program waits for something that never happens".into(), output: self.output.take() }
                }
            }
        }
    }

    /// The arguments of a call under the names in the tool's schema.
    fn input(&self, call: &ReplFunctionCall) -> Result<Map<String, Value>, String> {
        let name = &call.function_name;
        let tool = self.tools.iter().find(|t| t.name == *name).ok_or_else(|| format!("{name}() is not a tool"))?;
        let mut input = Map::new();
        if call.args.args().len() > tool.inputs.len() {
            return Err(format!("{name}() takes {} positional arguments but {} were given", tool.inputs.len(), call.args.args().len()));
        }
        for (key, value) in tool.inputs.iter().zip(call.args.args()) {
            input.insert(key.clone(), to_json(value, DEPTH).ok_or_else(|| format!("argument '{key}' {TOO_DEEP}"))?);
        }
        for (key, value) in call.args.kwargs() {
            let key = key.as_str().unwrap_or_default();
            if !tool.inputs.iter().any(|i| i == key) {
                return Err(format!("{name}() got an unexpected keyword argument '{key}'"));
            }
            let value = to_json(value, DEPTH).ok_or_else(|| format!("argument '{key}' {TOO_DEEP}"))?;
            if input.insert(key.to_owned(), value).is_some() {
                return Err(format!("{name}() got multiple values for argument '{key}'"));
            }
        }
        Ok(input)
    }
}

fn python_answer(answer: Result<Value, String>) -> ExtFunctionResult {
    match answer {
        Ok(v) => ExtFunctionResult::Return(to_python(&v)),
        Err(e) => ExtFunctionResult::Error(MontyException::new(ExcType::RuntimeError, Some(e))),
    }
}

/// What the program printed: the beginning and the end, if it is too much.
struct Output {
    start: String,
    end: VecDeque<char>,
    left_out: usize,
    half: usize,
    /// How much more the program can print before it ends. Without this, a program that only prints works for minutes
    /// within its limit of steps.
    room: usize,
}

impl Output {
    fn new(max: usize) -> Self {
        Output { start: String::new(), end: VecDeque::new(), left_out: 0, half: max / 2, room: max.saturating_mul(10).max(1 << 20) }
    }
    fn push(&mut self, c: char) {
        if self.end.is_empty() && self.start.len() + c.len_utf8() <= self.half {
            self.start.push(c);
            return;
        }
        self.end.push_back(c);
        // counted in characters: at most four bytes each
        if self.end.len() > self.half {
            self.end.pop_front();
            self.left_out += 1;
        }
    }
    fn take(&mut self) -> String {
        let mut text = std::mem::take(&mut self.start);
        if self.left_out > 0 {
            text.push_str(&format!("\n[... {} characters left out ...]\n", self.left_out));
        }
        text.extend(self.end.drain(..));
        self.left_out = 0;
        text
    }
}

impl monty_types::PrintWriterCallback for Output {
    fn stdout_write(&mut self, text: std::borrow::Cow<'_, str>) -> Result<(), MontyException> {
        self.room = self.room.checked_sub(text.len()).ok_or_else(|| {
            MontyException::new(ExcType::MemoryError, Some("the program printed too much".into()))
        })?;
        text.chars().for_each(|c| self.push(c));
        Ok(())
    }
    fn stdout_push(&mut self, end: char) -> Result<(), MontyException> {
        self.stdout_write(end.encode_utf8(&mut [0; 4]).to_owned().into())
    }
}

/// Levels of lists and dictionaries in a value that goes in or out. `serde_json` reads 128, and the messages between the processes
/// have some of their own.
pub(crate) const DEPTH: usize = 100;
const TOO_DEEP: &str = "has more than 100 levels of lists and dictionaries";

/// The same for a value that goes in.
pub(crate) fn check_depth(v: &Value) -> Result<(), String> {
    fn fits(v: &Value, depth: usize) -> bool {
        match v {
            Value::Array(a) => depth > 0 && a.iter().all(|v| fits(v, depth - 1)),
            Value::Object(o) => depth > 0 && o.values().all(|v| fits(v, depth - 1)),
            _ => true,
        }
    }
    if fits(v, DEPTH) { Ok(()) } else { Err(format!("the value {TOO_DEEP}")) }
}

pub(crate) fn to_python(v: &Value) -> MontyObject {
    match v {
        Value::Null => MontyObject::none(),
        Value::Bool(b) => MontyObject::bool(*b),
        Value::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => MontyObject::int(i),
            (None, Some(u)) => MontyObject::bigint(u.into()),
            _ => MontyObject::float(n.as_f64().unwrap_or(f64::NAN)),
        },
        Value::String(s) => MontyObject::string(s.as_str()),
        Value::Array(a) => MontyObject::list(a.iter().map(to_python)),
        Value::Object(o) => MontyObject::dict(o.iter().map(|(k, v)| (MontyObject::string(k.as_str()), to_python(v)))),
    }
}

/// Lists, tuples and sets become arrays; what JSON doesn't have, such as a date or a huge number, becomes the text that
/// Python prints. `None` if the value has more than `depth` levels.
pub(crate) fn to_json(v: ObjectRef<'_>, depth: usize) -> Option<Value> {
    if let Some(b) = v.as_bool() {
        return Some(b.into());
    }
    if let Some(i) = v.as_int() {
        return Some(i.into());
    }
    if let Some(s) = v.as_str() {
        return Some(s.into());
    }
    if v.type_name() == "int" {
        // larger than JSON's numbers can surely be: as text, so that no digit is lost
        let text = v.to_string();
        return Some(text.parse::<u64>().map_or_else(|_| text.into(), Value::from));
    }
    if let Some(f) = v.as_float() {
        // JSON has no NaN and no infinity
        return Some(serde_json::Number::from_f64(f).map_or(Value::Null, Value::Number));
    }
    if let Some(pairs) = v.pairs() {
        let key = |k: ObjectRef<'_>| k.as_str().map_or_else(|| k.to_string(), str::to_owned);
        let depth = depth.checked_sub(1)?;
        return pairs.into_iter().map(|(k, v)| Some((key(k), to_json(v, depth)?))).collect::<Option<_>>().map(Value::Object);
    }
    if let Some(items) = v.items() {
        let depth = depth.checked_sub(1)?;
        return items.into_iter().map(|v| to_json(v, depth)).collect::<Option<_>>().map(Value::Array);
    }
    Some(match v.type_name() {
        "NoneType" => Value::Null,
        _ => v.to_string().into(),
    })
}

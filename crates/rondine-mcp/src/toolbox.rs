use crate::{search, Client, McpTool, DIRECT_TOOLS};
use rondine::{Error, Result};
use rondine_models::{Ask, Tool, ToolCall};
use serde_json::{json, Value};

const FIND: &str = "find_tools";
const CALL: &str = "call_tool";
/// The most tools that a search returns.
const FOUND: usize = 8;
/// With larger definitions, the model gets a search too, and a search returns no more than this.
const DIRECT_BYTES: usize = 100 * 1024;
/// Providers allow no more for the name of a tool.
const MAX_NAME: usize = 64;

/// The tools of one or more MCP servers, for a language model. From [`McpCtx::toolbox`](crate::McpCtx::toolbox).
///
/// ```ignore
/// let tools = ctx.toolbox([GITHUB, LINEAR]).await?.keep(|_, tool| tool.read_only);
/// let ask = tools.offer(ctx.model(ASSISTANT).user(&question));
/// let (answer, turns) = ask.run(10, |call| tools.run(call)).await?;
/// ```
///
/// The model sees each tool as `github__get_issue`. With more than [`DIRECT_TOOLS`] tools, or very large ones, it
/// sees `find_tools` and `call_tool` instead.
#[derive(Debug, Clone)]
pub struct Toolbox {
    clients: Vec<Client>,
    entries: Vec<Entry>,
    direct: usize,
}

#[derive(Debug, Clone)]
struct Entry {
    client: usize,
    /// What the model calls it.
    name: String,
    tool: McpTool,
}

/// What a model wants to do, from [`Toolbox::wanted`].
#[derive(Debug, Clone, PartialEq)]
pub struct Wanted<'a> {
    /// The name of the server.
    pub server: &'a str,
    pub tool: &'a McpTool,
    pub input: Value,
}

impl Toolbox {
    pub(crate) async fn new(clients: Vec<Client>) -> Result<Self> {
        for (i, c) in clients.iter().enumerate() {
            if clients[..i].iter().any(|o| o.name() == c.name() && *o.link.server != *c.link.server) {
                return Err(Error::invalid(format!("two MCP servers of a toolbox are named `{}`", c.name())));
            }
        }
        let lists = futures::future::try_join_all(clients.iter().map(Client::list)).await?;
        let mut entries: Vec<Entry> = Vec::new();
        for (client, list) in lists.iter().enumerate() {
            for tool in &list.tools {
                let name = model_name(clients[client].name(), &tool.name);
                // the same server twice
                if !entries.iter().any(|e| e.name == name) {
                    entries.push(Entry { client, name, tool: tool.clone() });
                }
            }
        }
        Ok(Toolbox { clients, entries, direct: DIRECT_TOOLS })
    }

    /// Leaves out the tools for which `f` is false. It gets the name of the server and the tool. The model can't
    /// find or call the others.
    pub fn keep(mut self, f: impl Fn(&str, &McpTool) -> bool) -> Self {
        let clients = &self.clients;
        self.entries.retain(|e| f(clients[e.client].name(), &e.tool));
        self
    }

    /// Up to `n` tools are given to the model directly; 0 always gives it a search.
    pub fn direct_up_to(mut self, n: usize) -> Self {
        self.direct = n;
        self
    }

    fn searches(&self) -> bool {
        self.entries.len() > self.direct || self.entries.iter().map(|e| crate::list::size(&e.tool)).sum::<usize>() > DIRECT_BYTES
    }

    /// Lets the model use the tools. Tools of the app itself can be added as well; [`Toolbox::has`] tells their
    /// calls apart.
    pub fn offer(&self, ask: Ask) -> Ask {
        self.definitions().into_iter().fold(ask, Ask::tool)
    }

    /// What [`Toolbox::offer`] adds.
    pub fn definitions(&self) -> Vec<Tool> {
        if self.entries.is_empty() {
            return Vec::new();
        }
        if !self.searches() {
            return self.entries.iter().map(|e| Tool::new(&e.name, about(&e.tool), e.tool.input.clone())).collect();
        }
        let count = |i: usize| self.entries.iter().filter(|e| e.client == i).count();
        let servers: Vec<String> = self.clients.iter().enumerate().filter(|(i, _)| count(*i) > 0).map(|(i, c)| format!("{} ({})", c.name(), count(i))).collect();
        vec![
            Tool::new(
                FIND,
                format!(
                    "Finds tools by words in their names and descriptions, and returns the best matches with the schemas of their input. Use it before `{CALL}`, and try other words if nothing fits. Tools by service: {}.",
                    servers.join(", ")
                ),
                json!({ "type": "object", "properties": { "query": { "type": "string", "description": "What the tool should do, in a few words, such as `create issue`" } }, "required": ["query"], "additionalProperties": false }),
            ),
            Tool::new(
                CALL,
                format!("Runs a tool that `{FIND}` returned."),
                json!({
                    "type": "object",
                    "properties": {
                        "name": { "type": "string", "description": "The tool's name, exactly as it was returned" },
                        "input": { "type": "object", "description": "The tool's input, as its schema describes it" },
                    },
                    "required": ["name", "input"],
                    "additionalProperties": false,
                }),
            ),
        ]
    }

    /// Whether the model means one of these tools, and not one of the app.
    pub fn has(&self, call: &ToolCall) -> bool {
        if self.searches() { [FIND, CALL].contains(&call.name.as_str()) } else { self.entry(&call.name).is_ok() }
    }

    fn entry(&self, name: &str) -> Result<&Entry> {
        self.entries.iter().find(|e| e.name == name).ok_or_else(|| Error::not_found("there is no tool with this name"))
    }

    /// The tool that a call would run, also behind `call_tool`: to ask a person before it happens, for example.
    /// `None` for a search.
    pub fn wanted(&self, call: &ToolCall) -> Result<Option<Wanted<'_>>> {
        let (name, input) = match (self.searches(), call.name.as_str()) {
            (true, FIND) => return Ok(None),
            (true, CALL) => (call.input["name"].as_str().unwrap_or_default(), &call.input["input"]),
            (true, _) => return Err(Error::not_found(format!("there is no tool with this name; use `{CALL}`"))),
            (false, name) => (name, &call.input),
        };
        let e = self.entry(name)?;
        // some models write the inner object as text
        let input = match input {
            Value::String(s) => serde_json::from_str(s).unwrap_or(Value::Null),
            Value::Null => json!({}),
            v => v.clone(),
        };
        if !input.is_object() {
            return Err(Error::invalid("the input of the tool has to be an object"));
        }
        Ok(Some(Wanted { server: self.clients[e.client].name(), tool: &e.tool, input }))
    }

    /// Runs what the model wants, for [`Ask::run`]. An error is for the model too: `Invalid` if the tool says that
    /// it failed, and `Conflict` if the server has changed the tool since this toolbox was made: what
    /// [`Toolbox::keep`] or a person accepted was the old one.
    pub async fn run(&self, call: ToolCall) -> Result<String> {
        let Some(w) = self.wanted(&call)? else {
            return Ok(self.find(call.input["query"].as_str().unwrap_or_default()));
        };
        let client = self.clients.iter().find(|c| c.name() == w.server).ok_or_else(|| Error::internal("a tool without its server"))?;
        let answer = client.call_exactly(w.tool, w.input).await?;
        if answer.failed { Err(answer.error()) } else { Ok(answer.text()) }
    }

    fn find(&self, query: &str) -> String {
        let all = self.entries.iter().map(|e| (self.clients[e.client].name(), &e.tool));
        let (mut found, mut size) = (Vec::new(), 0);
        for e in search::find(query, all, FOUND).into_iter().map(|i| &self.entries[i]) {
            size += crate::list::size(&e.tool);
            if size > DIRECT_BYTES {
                break;
            }
            found.push(json!({ "name": e.name, "description": about(&e.tool), "input_schema": e.tool.input }));
        }
        if found.is_empty() { "No tool matches. Try other words.".to_owned() } else { Value::from(found).to_string() }
    }
}

fn about(t: &McpTool) -> &str {
    match (&t.title, t.description.as_str()) {
        (Some(title), "") => title,
        (None, "") => &t.name,
        (_, d) => d,
    }
}

/// `github__get_issue`. Providers only allow `[a-zA-Z0-9_-]`; a name that has to change gets a hash of the original
/// one, so that it stays the same in every conversation and different from others.
fn model_name(server: &str, tool: &str) -> String {
    let ok = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    let name = format!("{server}__{tool}");
    if name.len() <= MAX_NAME && name.chars().all(ok) {
        return name;
    }
    // FNV-1a
    let hash = tool.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3));
    let start: String = name.chars().map(|c| if ok(c) { c } else { '_' }).take(MAX_NAME - 9).collect();
    format!("{start}_{:08x}", (hash >> 32) as u32 ^ hash as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_for_the_model() {
        assert_eq!(model_name("github", "get_issue"), "github__get_issue");
        let (dot, dash) = (model_name("a", "x.y"), model_name("a", "x y"));
        assert!(dot.starts_with("a__x_y_") && dash.starts_with("a__x_y_") && dot != dash);
        let long = model_name("github", &"é".repeat(128));
        assert_eq!(long.len(), MAX_NAME);
        assert_ne!(long, model_name("github", &"é".repeat(127)));
    }
}

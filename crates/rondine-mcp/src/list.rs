//! The list of tools: what is taken from a server, and how it is kept.

use crate::wire::Era;
use crate::server::Spec;
use crate::{clean, header, MAX_DESCRIPTION_BYTES, MAX_LIST_BYTES, MAX_SCHEMA_BYTES, MAX_TOOLS};
use futures::TryStreamExt;
use sha2::{Digest, Sha256};
use rondine::{Ctx, Entity, Result, Timestamp, Ulid};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A tool of an MCP server. Everything in it comes from the server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpTool {
    pub name: String,
    /// The name for people.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub description: String,
    /// The JSON Schema of its input: an object.
    pub input: Value,
    /// The server says that the tool changes nothing. Only believe it if you trust the server.
    #[serde(default)]
    pub read_only: bool,
}

impl McpTool {
    /// A tool as the server describes it, or why it is left out.
    fn read(v: &mut Value) -> std::result::Result<Self, String> {
        let text = |v: &Value, max| v.as_str().map(|t| clean::short(t, max)).filter(|t| !t.trim().is_empty());
        let name = v["name"].as_str().unwrap_or_default().to_owned();
        if name.is_empty() || name.chars().count() > 128 || name.chars().any(char::is_control) {
            return Err("its name is empty, too long or has control characters".into());
        }
        let mut input = v["inputSchema"].take();
        if input["type"] != "object" {
            return Err("its input is not an object".into());
        }
        clean::schema(&mut input, MAX_DESCRIPTION_BYTES);
        if input.to_string().len() > MAX_SCHEMA_BYTES {
            return Err(format!("its input schema is larger than {} KB", MAX_SCHEMA_BYTES / 1024));
        }
        header::params(&input)?;
        let title = text(&v["title"], 200).or_else(|| text(&v["annotations"]["title"], 200));
        let description = text(&v["description"], MAX_DESCRIPTION_BYTES).unwrap_or_default();
        Ok(McpTool { name, title, description, input, read_only: v["annotations"]["readOnlyHint"] == true })
    }
}

/// The tools of all pages, within the limits.
#[derive(Default)]
pub(crate) struct Collected {
    pub tools: Vec<McpTool>,
    bytes: usize,
    pub full: bool,
}

impl Collected {
    pub fn add(&mut self, ctx: &Ctx, server: &Spec, page: &mut Value) {
        for v in page["tools"].as_array_mut().into_iter().flatten() {
            match McpTool::read(v) {
                Ok(t) if self.tools.iter().any(|o| o.name == t.name) => {}
                Ok(t) => {
                    self.bytes += size(&t);
                    if self.tools.len() == MAX_TOOLS || self.bytes > MAX_LIST_BYTES {
                        self.full = true;
                        rondine::warn!(ctx, "an MCP server has too many tools; the rest is left out", server = server.name, used = self.tools.len());
                        return;
                    }
                    self.tools.push(t);
                }
                Err(why) => {
                    let name = clean::short(v["name"].as_str().unwrap_or_default(), 128);
                    rondine::warn!(ctx, "a tool of an MCP server is left out", server = server.name, tool = name, reason = clean::short(&why, 300));
                }
            }
        }
    }
}

pub(crate) fn size(t: &McpTool) -> usize {
    t.name.len() + t.description.len() + t.title.as_ref().map_or(0, String::len) + t.input.to_string().len() + 100
}

/// What is known about a server.
#[derive(Debug, Clone)]
pub(crate) struct List {
    pub tools: Vec<McpTool>,
    pub era: Era,
    /// From the table, so it may be out of date.
    pub kept: bool,
}

/// How much of a list goes into one document.
const PART_BYTES: usize = 200 * 1024;

/// A part of a server's list, in the table `mcp-tools`.
#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(table = "mcp-tools", partition_key = server, sort_key = part, ttl = expires)]
pub struct Saved {
    server: String,
    part: u32,
    /// Parts of another list don't fit to this one.
    list: Ulid,
    parts: u32,
    /// A hash of the address it came from: an environment may change it, and some have a key in them.
    url: String,
    era: Era,
    tools: Vec<McpTool>,
    expires: Timestamp,
}

fn hash(url: &str) -> String {
    Sha256::digest(url).iter().map(|b| format!("{b:02x}")).collect()
}

pub(crate) async fn load(ctx: &Ctx, server: &Spec, url: &str) -> Result<Option<List>> {
    if let Some(own) = load_from(ctx, server.partition(false), url).await? {
        return Ok(Some(own));
    }
    if server.user.is_some() { load_from(ctx, server.partition(true), url).await } else { Ok(None) }
}

async fn load_from(ctx: &Ctx, partition: String, url: &str) -> Result<Option<List>> {
    let rows: Vec<Saved> = ctx.table::<Saved>().query(Saved::partition(&partition)).stream().map_ok(|d| d.into_inner()).try_collect().await?;
    let Some(first) = rows.first().filter(|f| f.part == 0 && f.url == hash(url) && f.expires > ctx.now()) else { return Ok(None) };
    let (list, parts, era) = (first.list, first.parts, first.era);
    // a shorter list leaves parts of the last one behind
    let rows: Vec<Saved> = rows.into_iter().filter(|r| r.list == list).collect();
    if rows.len() != parts as usize {
        return Ok(None);
    }
    Ok(Some(List { tools: rows.into_iter().flat_map(|r| r.tools).collect(), era, kept: true }))
}

pub(crate) async fn save(ctx: &Ctx, server: &Spec, shared: bool, url: &str, list: &List, expires: Timestamp) -> Result<()> {
    let (mut parts, mut bytes) = (vec![Vec::new()], 0);
    for t in &list.tools {
        bytes += size(t);
        if bytes > PART_BYTES {
            parts.push(Vec::new());
            bytes = size(t);
        }
        parts.last_mut().expect("there is always one").push(t.clone());
    }
    let (id, count) = (ctx.ulid(), parts.len() as u32);
    for (part, tools) in parts.into_iter().enumerate() {
        let row = Saved { server: server.partition(shared), part: part as u32, list: id, parts: count, url: hash(url), era: list.era, tools, expires };
        ctx.table::<Saved>().put(&row).await?;
    }
    Ok(())
}

/// The next handler asks the server again.
pub(crate) async fn forget(ctx: &Ctx, server: &Spec) -> Result<()> {
    for shared in [false, true] {
        ctx.table::<Saved>().delete(&Saved::key(&server.partition(shared), &0)).await?;
        if server.user.is_none() {
            break;
        }
    }
    Ok(())
}

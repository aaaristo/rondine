//! # rondine-mcp
//!
//! Connects a Rondine app to [MCP](https://modelcontextprotocol.io) servers over HTTP: the app, or a language
//! model that works for it, can use their tools.
//!
//! ```ignore
//! use rondine_mcp::prelude::*;
//!
//! const GITHUB: McpServer = McpServer::new("github", "https://api.githubcopilot.com/mcp/").key("GITHUB_TOKEN");
//!
//! pub fn app() -> App {
//!     App::new("helper").models([ASSISTANT]).mcp([GITHUB]).endpoints(endpoints![ask])
//! }
//!
//! // one tool, called by the app
//! let answer = ctx.mcp(GITHUB).call("get_issue", json!({ "number": 7 })).await?;
//! answer.text();
//!
//! // all tools, called by a model
//! let tools = ctx.toolbox([GITHUB]).await?;
//! let ask = tools.offer(ctx.model(ASSISTANT).user(&question));
//! let (answer, turns) = ask.run(10, |call| tools.run(call)).await?;
//! ```
//!
//! **Address and key.** [`McpServer::new`] has the default address. An environment replaces it with the variable
//! `MCP_<NAME>`, here `.var("MCP_GITHUB", "https://..")`, and has its own value of the secret. The key belongs in
//! the secret, never in the address, which is not confidential.
//!
//! **Servers added while the app runs.** If customers bring their own, the address and the key are data: see
//! [`AddedServer`].
//!
//! **On behalf of a user.** `ctx.mcp(CRM).on_behalf_of(&user).call(..)` works if the server trusts the same sign-in service as
//! the app: see [`Client::on_behalf_of`].
//!
//! **The app as a server.** With the feature `server`, endpoints can be tools for MCP clients: `#[endpoint(POST "/tickets", mcp)]`, and
//! `.mcp_server("/mcp")` on the app. Only those endpoints, and each has to take a `User`. The name, the description and the hints can be
//! set in `mcp(..)`; the schema of the input comes from `#[derive(JsonSchema)]`, which needs the crate `schemars` in the app.
//!
//! **The list of tools** is kept in the table `mcp-tools`, for as long as the server allows: see
//! [`McpServer::keep_tools`].
//!
//! **Many tools.** With more than [`DIRECT_TOOLS`], a [`Toolbox`] gives the model a search instead of all of them.
//!
//! **What a server sends is untrusted.** Its size is limited, and invisible characters are removed, but descriptions
//! and answers can still contain instructions for the model. Give a model only the tools it needs, with
//! [`Toolbox::keep`], and ask a person before something that can't be undone: [`Toolbox::wanted`] says what a call
//! is about to do.
//!
//! **A call is never repeated** if the server may have received it. It ends with `Unavailable` then, and only the
//! app knows whether it is safe to try again.
//!
//! **Versions.** The client speaks version 2026-07-28 of the protocol, and 2025-03-26 to 2025-11-25 with older
//! servers. The transport with two addresses from 2024 (HTTP+SSE) is not supported.

mod answer;
mod clean;
mod client;
mod header;
#[cfg(feature = "server")]
#[doc(hidden)]
pub mod inputs;
mod list;
mod search;
#[cfg(feature = "server")]
mod serve;
mod server;
pub mod testing;
mod toolbox;
mod wire;

pub use answer::{Content, ToolAnswer};
pub use client::Client;
pub use list::McpTool;
#[cfg(feature = "server")]
pub use schemars;
#[cfg(feature = "server")]
pub use serve::{AppMcpServer, McpEndpoint};
pub use server::{AddedServer, Server};
pub use toolbox::{Toolbox, Wanted};

use rondine::{App, Ctx, Error, Result};
use std::future::Future;
use std::time::Duration;

pub mod prelude {
    pub use crate::{AddedServer, AppMcp, McpCtx, McpServer, McpTool, Server, ToolAnswer, Toolbox};
    #[cfg(feature = "server")]
    pub use crate::{AppMcpServer, McpEndpoint};
    #[cfg(feature = "server")]
    pub use schemars::JsonSchema;
}

/// The largest response of a server.
pub const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
/// The largest input of a tool, as JSON.
pub const MAX_INPUT_BYTES: usize = 1024 * 1024;
/// Tools of one server; further ones are left out.
pub const MAX_TOOLS: usize = 1000;
/// All tools of one server, as JSON; further ones are left out.
pub const MAX_LIST_BYTES: usize = 2 * 1024 * 1024;
/// The input schema of one tool; a tool with a larger one is left out.
pub const MAX_SCHEMA_BYTES: usize = 32 * 1024;
/// A tool's description; the rest is cut off.
pub const MAX_DESCRIPTION_BYTES: usize = 2 * 1024;
/// The text of an answer for a model; the middle of a longer one is left out.
pub const MAX_TEXT_BYTES: usize = 100 * 1024;
/// How long a list of tools is kept at most.
pub const MAX_KEEP: Duration = Duration::from_secs(3600);
/// How long a list of tools is kept if the server doesn't say it.
pub const DEFAULT_KEEP: Duration = Duration::from_secs(300);
/// With more tools than this, a [`Toolbox`] offers a search.
pub const DIRECT_TOOLS: usize = 30;

/// An MCP server the app uses. Make it a constant, and register it with [`AppMcp::mcp`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct McpServer {
    pub(crate) name: &'static str,
    pub(crate) url: &'static str,
    /// The header, `None` for `authorization: Bearer`, and the secret.
    pub(crate) key: Option<(Option<&'static str>, &'static str)>,
    pub(crate) timeout: Duration,
    pub(crate) keep: Option<Duration>,
}

impl McpServer {
    /// `name` is up to 24 characters of `[a-z0-9-]`; a model sees it in front of the names of the tools. `url` is
    /// the default address: HTTPS, or HTTP on the same computer.
    pub const fn new(name: &'static str, url: &'static str) -> Self {
        McpServer { name, url, key: None, timeout: Duration::from_secs(60), keep: None }
    }

    /// The secret with the app's key, sent as `authorization: Bearer <key>`.
    pub const fn key(mut self, secret: &'static str) -> Self {
        self.key = Some((None, secret));
        self
    }

    /// The same for a server that wants the key in another header, such as `x-api-key`.
    pub const fn key_header(mut self, header: &'static str, secret: &'static str) -> Self {
        self.key = Some((Some(header), secret));
        self
    }

    /// The longest time for one request, until its answer is complete. 60 seconds if not set, and at most
    /// [`MAX_FETCH_TIMEOUT`](rondine::limits::MAX_FETCH_TIMEOUT).
    pub const fn timeout(mut self, d: Duration) -> Self {
        self.timeout = d;
        self
    }

    /// Keeps the list of tools for this long, whatever the server says; at most [`MAX_KEEP`]. Useful for a server
    /// that allows no keeping at all, because then every handler has to ask for the list.
    pub const fn keep_tools(mut self, d: Duration) -> Self {
        self.keep = Some(d);
        self
    }

    /// The variable an environment sets to use another address: `MCP_GITHUB`.
    pub fn var(&self) -> String {
        format!("MCP_{}", self.name.replace('-', "_").to_ascii_uppercase())
    }

    fn check(&self) -> Result<()> {
        server::check_parts(self.name, self.key.and_then(|(h, _)| h), self.timeout)?;
        check_url(self.url)
    }
}

/// Keys only travel encrypted, or not at all. The error doesn't repeat the address.
pub(crate) fn check_url(url: &str) -> Result<()> {
    let wrong = |why: &str| Err(Error::invalid(format!("the address {why}")));
    let Some((scheme, rest)) = url.split_once("://") else { return wrong("must start with https://") };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if url.contains(|c: char| c.is_whitespace() || c.is_control() || c == '\\' || c == '#') {
        return wrong("contains a character that isn't allowed");
    }
    if authority.contains('@') {
        return wrong("can't contain credentials: use a secret");
    }
    let host = if authority.starts_with('[') { authority.split_inclusive(']').next() } else { authority.split(':').next() }.unwrap_or_default();
    match scheme {
        _ if host.is_empty() => wrong("has no host"),
        "https" => Ok(()),
        "http" if ["localhost", "127.0.0.1", "[::1]"].contains(&host) => Ok(()),
        _ => wrong("must start with https://; http:// only works for a server on the same computer"),
    }
}

/// `App::new("helper").mcp([GITHUB])`.
pub trait AppMcp {
    /// Registers all MCP servers of the app, in one call. Declares a variable for each one and their secrets, and
    /// adds the table `mcp-tools`. An app that only has servers of [`AddedServer`] passes `[]`.
    ///
    /// # Panics
    /// If a server is not valid, or two have the same name.
    fn mcp(self, servers: impl IntoIterator<Item = McpServer>) -> Self;
}

impl AppMcp for App {
    fn mcp(mut self, servers: impl IntoIterator<Item = McpServer>) -> Self {
        for s in servers {
            if let Err(e) = s.check() {
                panic!("MCP server `{}`: {}", s.name, e.message());
            }
            self = self.mcp_info(s.name);
            let var = s.var();
            assert!(!self.var_descriptors().iter().any(|v| v.name == var), "two MCP servers are named `{}`", s.name);
            // an app is built once per process
            self = self.var_or(Box::leak(var.into_boxed_str()), s.url);
            if let Some((_, key)) = s.key.filter(|(_, k)| !self.secret_descriptors().iter().any(|d| d.name == *k)) {
                self = self.secret(key);
            }
        }
        self.table::<list::Saved>()
    }
}

/// `ctx.mcp(GITHUB)` and `ctx.toolbox([GITHUB])`. Both take constants and [`AddedServer`]s.
pub trait McpCtx {
    /// The tools of one server, for the app itself. Nothing is sent yet.
    fn mcp(&self, server: impl Into<Server>) -> Client;
    /// The tools of these servers, for a language model. Fails if one of them can't be reached, or if two different
    /// ones have the same name.
    fn toolbox<S: Into<Server>>(&self, servers: impl IntoIterator<Item = S>) -> impl Future<Output = Result<Toolbox>> + Send;
}

impl McpCtx for Ctx {
    fn mcp(&self, server: impl Into<Server>) -> Client {
        Client::new(self.clone(), server.into())
    }
    fn toolbox<S: Into<Server>>(&self, servers: impl IntoIterator<Item = S>) -> impl Future<Output = Result<Toolbox>> + Send {
        let clients: Vec<Client> = servers.into_iter().map(|s| self.mcp(s)).collect();
        Toolbox::new(clients)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses() {
        for ok in ["https://a.example/mcp", "https://a.example:8443/mcp?x=1", "http://localhost:3000/mcp", "http://127.0.0.1/", "http://[::1]:80/mcp"] {
            check_url(ok).unwrap();
        }
        for wrong in ["http://a.example/mcp", "http://localhost.evil.example/", "http://localhost@evil.example/", "https://k@a.example/", "ftp://a", "a.example", "https://", "https:///x", "https://a b", "https://a/#x"] {
            assert!(check_url(wrong).is_err(), "{wrong}");
        }
    }
}

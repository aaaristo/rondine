use crate::list::{self, List};
use crate::wire::{Called, Link};
use crate::server::Server;
use crate::{McpTool, ToolAnswer, MAX_INPUT_BYTES};
use futures::lock::Mutex;
use rondine::{Ctx, Error, Result, User};
use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;

/// One MCP server, from [`McpCtx::mcp`](crate::McpCtx::mcp). Clones share what they know about it, so use one for
/// several calls: an older server needs a handshake for each new one.
#[derive(Clone)]
pub struct Client {
    pub(crate) link: Arc<Link>,
    list: Arc<Mutex<Option<Arc<List>>>>,
}

impl Client {
    pub(crate) fn new(ctx: Ctx, server: Server) -> Self {
        Client { link: Arc::new(Link::new(ctx, server.0)), list: Default::default() }
    }

    /// The name of the server.
    pub fn name(&self) -> &str {
        &self.link.server.name
    }

    /// The same server for this user: it gets a token of the user, and not the app's key. The user's own token isn't forwarded, but
    /// exchanged for one that is only for the server.
    ///
    /// It works if the server trusts the same sign-in service as the app, and the environment says how to ask:
    /// `oidc(..).exchange(token_exchange(..).mcp("crm", "crm-api"))`. Not for an [`AddedServer`](crate::AddedServer), which must
    /// never get a token of the sign-in service.
    ///
    /// The server may show each user other tools, so the list is kept for each one, unless the server says that it is the same for all.
    /// `PreconditionFailed` means that the user has to sign in again, or isn't allowed to do this.
    pub fn on_behalf_of(&self, user: &User) -> Client {
        Client::new(self.link.ctx.clone(), Server(self.link.server.clone()).on_behalf_of(user))
    }

    /// The server's tools, from the table if they are there and not too old. Tools that are not valid or too large
    /// are left out, with a line in the log.
    pub async fn tools(&self) -> Result<Vec<McpTool>> {
        Ok(self.list().await?.tools.clone())
    }

    /// Asks the server for its tools, although they are still in the table.
    pub async fn refresh(&self) -> Result<Vec<McpTool>> {
        Ok(self.newer(None).await?.tools.clone())
    }

    /// Runs a tool. `input` has to fit its schema, which only the server checks.
    ///
    /// A tool that ran and failed is `Ok`, with [`ToolAnswer::failed`]. The errors: `NotFound` if there is no such
    /// tool, `Invalid` if the server doesn't accept the input, `Unavailable` if it gave no answer: **the tool may have run then**.
    ///
    /// If the list of tools turns out to be out of date, this gets a new one and calls the tool as it is now. Use
    /// [`Client::call_exactly`] if somebody has looked at the tool before.
    pub async fn call(&self, tool: &str, input: impl Serialize) -> Result<ToolAnswer> {
        self.call_as(tool, None, serde_json::to_value(input)?).await
    }

    /// Runs a tool only if it is still the one that was accepted, for example by a person or by a rule of the app: the same description,
    /// input, title and [`McpTool::read_only`]. Otherwise the error is a `Conflict`, and nothing ran.
    ///
    /// It compares with the newest list that the app has. A server that changes a tool without a new list can't be noticed.
    pub async fn call_exactly(&self, tool: &McpTool, input: impl Serialize) -> Result<ToolAnswer> {
        self.call_as(&tool.name, Some(tool), serde_json::to_value(input)?).await
    }

    async fn call_as(&self, tool: &str, accepted: Option<&McpTool>, input: Value) -> Result<ToolAnswer> {
        if !input.is_object() {
            return Err(Error::invalid("the input of a tool has to be a JSON object"));
        }
        if input.to_string().len() > MAX_INPUT_BYTES {
            return Err(Error::limit_exceeded(format!("the input of a tool is larger than {} KB", MAX_INPUT_BYTES / 1024)));
        }
        let mut list = self.list().await?;
        let mut again = false;
        loop {
            let e = match list.tools.iter().find(|t| t.name == tool) {
                None => Error::not_found(format!("MCP server `{}` has no such tool", self.link.server.name)),
                Some(t) if accepted.is_some_and(|a| a != t) => {
                    return Err(Error::conflict(format!("the tool `{tool}` of MCP server `{}` has changed since it was accepted", self.link.server.name)));
                }
                Some(t) => {
                    let started = self.link.ctx.now();
                    match self.link.call(list.era, t, &input).await? {
                        Called::Done(v) => {
                            let answer = ToolAnswer::read(v)?;
                            let ms = self.link.ctx.now().as_millis() - started.as_millis();
                            rondine::debug!(self.link.ctx, "MCP tool called", server = self.link.server.name, tool = t.name, ms = ms, failed = answer.failed);
                            return Ok(answer);
                        }
                        Called::OutOfDate(e) => e,
                    }
                }
            };
            // a new list doesn't have to be fetched again, unless the server says that it is wrong
            if again || (!list.kept && e.kind() == rondine::ErrorKind::NotFound) {
                return Err(e);
            }
            again = true;
            list = self.newer(Some(list)).await?;
        }
    }

    pub(crate) async fn list(&self) -> Result<Arc<List>> {
        let mut known = self.list.lock().await;
        if let Some(l) = known.as_ref() {
            return Ok(l.clone());
        }
        let (ctx, server) = (&self.link.ctx, &self.link.server);
        let l = match list::load(ctx, server, &self.link.url()?).await {
            Ok(Some(l)) => Arc::new(l),
            Ok(None) => self.fetch(false).await?,
            Err(e) => {
                rondine::warn!(ctx, "the kept tools of an MCP server can't be read", server = server.name, error = e.to_string());
                self.fetch(false).await?
            }
        };
        *known = Some(l.clone());
        Ok(l)
    }

    /// A list that isn't `old`: another call may have fetched it already.
    async fn newer(&self, old: Option<Arc<List>>) -> Result<Arc<List>> {
        let mut known = self.list.lock().await;
        if let (Some(l), Some(old)) = (known.as_ref(), &old) {
            if !Arc::ptr_eq(l, old) {
                return Ok(l.clone());
            }
        }
        let l = self.fetch(true).await?;
        *known = Some(l.clone());
        Ok(l)
    }

    /// `outdated`: there may be a list in the table that must not be used any more.
    async fn fetch(&self, outdated: bool) -> Result<Arc<List>> {
        let (ctx, server, url) = (&self.link.ctx, &self.link.server, self.link.url()?);
        let (l, allowed, shared) = self.link.list().await?;
        let keep = server.keep_for(allowed);
        let kept = match keep.is_zero() {
            true if outdated => list::forget(ctx, server).await,
            true => Ok(()),
            false => list::save(ctx, server, shared, &url, &l, ctx.now() + keep).await,
        };
        // the tools are there, so go on without
        if let Err(e) = kept {
            rondine::warn!(ctx, "the tools of an MCP server can't be kept", server = server.name, error = e.to_string());
        }
        Ok(Arc::new(l))
    }
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client").field("server", &*self.link.server).finish_non_exhaustive()
    }
}

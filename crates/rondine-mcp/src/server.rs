//! Servers: constants of the app, and those that were added while it runs.

use crate::{check_url, McpServer, MAX_KEEP};
use rondine::encrypted::Encrypted;
use rondine::http::HeaderName;
use rondine::limits::MAX_FETCH_TIMEOUT;
use rondine::{public_address, Ctx, Error, ErrorKind, Result, User};
use sha2::{Digest, Sha256};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// An MCP server whose address and key are data, such as one that a customer entered.
///
/// ```ignore
/// #[derive(Entity, Serialize, Deserialize)]
/// #[entity(table = "connections", partition_key = customer, sort_key = name)]
/// struct Connection { customer: String, name: String, url: String, key: Encrypted<String> }
///
/// let crm = AddedServer::new(&c.customer, &c.name, &c.url).key(&c.key);
/// ctx.mcp(&crm).call("find_contact", json!({ "name": "Ada" })).await?;
/// ```
///
/// The app needs the table for the lists of tools: [`AppMcp::mcp`](crate::AppMcp::mcp), with `[]` if it has no constants.
///
/// **The address comes from a user,** so it has to start with `https://` and be on the public internet. Redirects aren't
/// followed. What its name leads to is checked too, except on Cloudflare, where a Worker can't see it.
///
/// If the address or the key is wrong, the error is `Invalid`: whoever entered them can correct them.
#[derive(Clone)]
pub struct AddedServer(Spec);

impl AddedServer {
    /// `owner` says whose server it is, such as the customer's ID: lists of tools are kept for each one, and never
    /// shown to another. `name` is up to 24 characters of `[a-z0-9-]`; a model sees it in front of the names of
    /// the tools.
    pub fn new(owner: impl Into<String>, name: impl Into<String>, url: impl Into<String>) -> Self {
        let (owner, url) = (owner.into(), url.into());
        AddedServer(Spec { name: name.into(), at: At::Added { owner, url }, key: None, timeout: Duration::from_secs(60), keep: None, user: None })
    }

    /// The key, sent as `authorization: Bearer <key>`. Keep it in an encrypted field.
    pub fn key(mut self, key: &Encrypted<String>) -> Self {
        self.0.key = Some((None, Key::Value(key.clone())));
        self
    }

    /// The same for a server that wants the key in another header, such as `x-api-key`.
    pub fn key_header(mut self, header: impl Into<String>, key: &Encrypted<String>) -> Self {
        self.0.key = Some((Some(header.into()), Key::Value(key.clone())));
        self
    }

    /// See [`McpServer::timeout`].
    pub fn timeout(mut self, d: Duration) -> Self {
        self.0.timeout = d;
        self
    }

    /// See [`McpServer::keep_tools`].
    pub fn keep_tools(mut self, d: Duration) -> Self {
        self.0.keep = Some(d);
        self
    }

    /// What is wrong with it, without sending anything: to tell whoever enters it. Every use checks it again.
    pub fn check(&self) -> Result<()> {
        self.0.check(false)
    }

    /// The same where the app runs now: with `local::target().allow_local_servers()`, `rondine start` also accepts a server on your
    /// own computer, such as `http://localhost:9000/mcp`. In a cloud there is no difference.
    pub fn check_on(&self, ctx: &Ctx) -> Result<()> {
        self.0.check(self.0.is_here(ctx))
    }
}

/// The server as [`McpCtx::mcp`](crate::McpCtx::mcp) takes it: made from an [`McpServer`] or an [`AddedServer`]. Only needed by
/// name to put both into one toolbox: `ctx.toolbox([Server::from(GITHUB), Server::from(&crm)])`.
#[derive(Clone)]
pub struct Server(pub(crate) Arc<Spec>);

impl Server {
    /// For a toolbox on behalf of a user: `ctx.toolbox([Server::from(CRM).on_behalf_of(&user)])`. See
    /// [`Client::on_behalf_of`](crate::Client::on_behalf_of).
    pub fn on_behalf_of(self, user: &User) -> Self {
        Server(Arc::new(Spec { user: Some(user.clone()), ..(*self.0).clone() }))
    }
}

impl From<McpServer> for Server {
    fn from(s: McpServer) -> Self {
        Server(Arc::new(Spec {
            name: s.name.to_owned(),
            at: At::Declared { var: s.var() },
            key: s.key.map(|(header, secret)| (header.map(str::to_owned), Key::Secret(secret))),
            timeout: s.timeout,
            keep: s.keep,
            user: None,
        }))
    }
}
impl From<AddedServer> for Server {
    fn from(s: AddedServer) -> Self {
        Server(Arc::new(s.0))
    }
}
impl From<&AddedServer> for Server {
    fn from(s: &AddedServer) -> Self {
        s.clone().into()
    }
}

#[derive(Clone, PartialEq)]
pub(crate) enum At {
    Declared { var: String },
    Added { owner: String, url: String },
}

#[derive(Clone, PartialEq)]
pub(crate) enum Key {
    Secret(&'static str),
    Value(Encrypted<String>),
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Key::Secret(name) => write!(f, "the key in the secret `{name}`"),
            Key::Value(_) => f.write_str("the key"),
        }
    }
}

#[derive(Clone, PartialEq)]
pub(crate) struct Spec {
    pub name: String,
    pub at: At,
    /// The header, `None` for `authorization: Bearer`.
    pub key: Option<(Option<String>, Key)>,
    pub timeout: Duration,
    pub keep: Option<Duration>,
    /// Whose token it gets, instead of the key.
    pub user: Option<User>,
}

impl Spec {
    /// Whether the address comes from a user.
    pub fn is_added(&self) -> bool {
        matches!(self.at, At::Added { .. })
    }

    /// Whether a user added a server on this computer, and that is allowed.
    pub fn is_here(&self, ctx: &Ctx) -> bool {
        matches!(&self.at, At::Added { url, .. } if ctx.platform().allows_localhost() && public_address::is_localhost(url))
    }

    /// The kind of an error in its settings. With a constant the app is wrong, and its users don't get to see it.
    pub fn fault(&self) -> ErrorKind {
        if self.is_added() { ErrorKind::Invalid } else { ErrorKind::Internal }
    }

    pub fn url(&self, ctx: &Ctx) -> Result<String> {
        match &self.at {
            At::Declared { var } => {
                let url = ctx.var(var).ok_or_else(|| Error::internal(format!("MCP server `{}` is not registered: add it to `App::mcp`", self.name)))?;
                check_url(&url).map_err(|e| Error::internal(format!("{var}: {}", e.message())))?;
                Ok(url)
            }
            At::Added { url, .. } => {
                self.check(self.is_here(ctx))?;
                Ok(url.clone())
            }
        }
    }

    /// Where its list of tools is kept: what follows the name says for whom, and no name has `/` or `:`. `shared` is the list
    /// of which the server says that all users see the same.
    pub fn partition(&self, shared: bool) -> String {
        match (&self.at, &self.user) {
            (At::Added { owner, .. }, _) => format!("{}/{owner}", self.name),
            (_, None) => self.name.clone(),
            (_, Some(_)) if shared => format!("{}:all", self.name),
            (_, Some(user)) => {
                let id = Sha256::digest(user.id());
                format!("{}:{}", self.name, id.iter().map(|b| format!("{b:02x}")).collect::<String>())
            }
        }
    }

    /// The key, or a token of the user; with `again`, one that is newly exchanged.
    pub async fn key(&self, ctx: &Ctx, again: bool) -> Result<Option<String>> {
        if let Some(user) = &self.user {
            if self.is_added() {
                return Err(Error::internal(format!("MCP server `{}` was added while the app runs, so it gets no tokens of users", self.name)));
            }
            let token = rondine::exchange::token_for_mcp(ctx, user, &self.name, again).await;
            return token.map(Some).map_err(|e| Error::new(e.kind(), format!("MCP server `{}` on behalf of a user: {}", self.name, e.message())));
        }
        Ok(match &self.key {
            Some((_, Key::Secret(name))) => Some(ctx.secret(name).await?.trim().to_owned()),
            Some((_, Key::Value(key))) => Some(key.expose().trim().to_owned()),
            None => None,
        })
    }

    /// Where the key or token goes: a header, or `None` for `authorization: Bearer`.
    pub fn header(&self) -> Option<&str> {
        self.key.as_ref().filter(|_| self.user.is_none()).and_then(|(h, _)| h.as_deref())
    }

    pub fn check(&self, here: bool) -> Result<()> {
        check_parts(&self.name, self.key.as_ref().and_then(|(h, _)| h.as_deref()), self.timeout)?;
        if let At::Added { owner, url } = &self.at {
            if owner.is_empty() || owner.len() > 256 {
                return Err(Error::invalid("the owner of an MCP server must have 1 to 256 characters"));
            }
            if !here {
                public_address::check_url(url)?;
            }
        }
        Ok(())
    }

    /// How long its list of tools is kept, if the server allows `allowed`.
    pub fn keep_for(&self, allowed: Option<Duration>) -> Duration {
        self.keep.or(allowed).unwrap_or(crate::DEFAULT_KEEP).min(MAX_KEEP)
    }
}

/// Without the address, which may have a key in it although it shouldn't.
impl fmt::Debug for Spec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Server").field("name", &self.name).field("added", &self.is_added()).finish_non_exhaustive()
    }
}
impl fmt::Debug for AddedServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
impl fmt::Debug for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

pub(crate) fn check_parts(name: &str, header: Option<&str>, timeout: Duration) -> Result<()> {
    let ok = name.len() <= 24 && name.starts_with(|c: char| c.is_ascii_lowercase()) && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !ok {
        return Err(Error::invalid("the name must be up to 24 characters of [a-z0-9-] and start with a letter"));
    }
    if let Some(header) = header {
        let h = HeaderName::from_bytes(header.as_bytes()).map_err(|_| Error::invalid("the key's header is not a valid one"))?;
        if h.as_str().starts_with("mcp-") || ["accept", "content-type", "host", "content-length", "connection", "transfer-encoding"].contains(&h.as_str()) {
            return Err(Error::invalid(format!("the key can't be in the header `{h}`")));
        }
    }
    if timeout.is_zero() || timeout > MAX_FETCH_TIMEOUT {
        return Err(Error::invalid(format!("the timeout must be between 1 ms and {} s", MAX_FETCH_TIMEOUT.as_secs())));
    }
    Ok(())
}

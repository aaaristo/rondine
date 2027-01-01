//! Endpoints of the app as tools for MCP clients: one address, without sessions, in the new version of the protocol and the
//! older ones.

use crate::header::decode;
use crate::{inputs, wire};
use base64::prelude::{Engine, BASE64_STANDARD};
use rondine::app::{AppHandler, EndpointDef, EndpointTool};
use rondine::cors::Cors;
use rondine::front;
use rondine::http::{header, Method, RawRequest, RawResponse, StatusCode};
use rondine::{App, BoxFuture, Ctx};
use serde_json::{json, Map, Value};
use std::sync::Arc;

const WELL_KNOWN: &str = "/.well-known/oauth-protected-resource";
/// How long clients may keep the list of tools. It only changes with a deployment.
const KEEP_MS: u64 = 300_000;

/// The client of this crate reads 4 MB, with what is around the result.
const MAX_RESULT: usize = crate::MAX_RESPONSE_BYTES - 64 * 1024;

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;

const VERSION_KEY: &str = "io.modelcontextprotocol/protocolVersion";

/// The MCP server that an app is, for [`AppMcpServer::mcp_server`]. A path alone is enough: `"/mcp"`.
#[derive(Debug, Clone)]
pub struct McpEndpoint {
    path: &'static str,
    title: Option<&'static str>,
    instructions: Option<&'static str>,
    version: &'static str,
}

impl McpEndpoint {
    pub const fn new(path: &'static str) -> Self {
        McpEndpoint { path, title: None, instructions: None, version: "1" }
    }
    /// The server's name for people. Its technical name is that of the app.
    pub const fn title(mut self, title: &'static str) -> Self {
        self.title = Some(title);
        self
    }
    /// What a model should know about all the tools together: which one to use first, for example.
    pub const fn instructions(mut self, text: &'static str) -> Self {
        self.instructions = Some(text);
        self
    }
    /// The app's version, such as `env!("CARGO_PKG_VERSION")`. Clients only show it.
    pub const fn version(mut self, version: &'static str) -> Self {
        self.version = version;
        self
    }
}

impl From<&'static str> for McpEndpoint {
    fn from(path: &'static str) -> Self {
        McpEndpoint::new(path)
    }
}

/// `App::new("desk").endpoints(..).mcp_server("/mcp")`.
pub trait AppMcpServer {
    /// Offers the endpoints with `#[endpoint(.., mcp)]`, and no others, as tools for MCP clients at this path. Every request needs
    /// a user's token for this app, so the environment needs `.sign_in(..)`. Also adds the document below `/.well-known/` that
    /// tells clients where to sign in.
    fn mcp_server(self, server: impl Into<McpEndpoint>) -> Self;
}

impl AppMcpServer for App {
    fn mcp_server(self, server: impl Into<McpEndpoint>) -> Self {
        let server: Arc<Serve> = Arc::new(Serve(server.into()));
        let path = server.0.path;
        // an app is built once per process
        let about: &'static str = Box::leak(format!("{WELL_KNOWN}{path}").into_boxed_str());
        let described = server.0.clone();
        let metadata = EndpointDef::new(Method::GET, about, "mcp_metadata", move |ctx: Ctx, req: RawRequest| {
            let server = described.clone();
            Box::pin(async move { metadata(&ctx, &req, &server) })
        });
        // without them, the files of a web app would answer
        let nothing = |method| EndpointDef::new(method, path, "mcp_none", |_, _| Box::pin(async { RawResponse::new(StatusCode::METHOD_NOT_ALLOWED).with_header("allow", "POST") }));
        self.endpoint(EndpointDef::of_app(Method::POST, path, "mcp", server)).endpoint(nothing(Method::GET)).endpoint(nothing(Method::DELETE)).endpoint(metadata)
    }
}

/// The app's public address, as far as it is known.
fn address(ctx: &Ctx, req: &RawRequest) -> Option<String> {
    if let Some(a) = rondine::sign_in::config(ctx).ok().and_then(|c| c.address) {
        return Some(a);
    }
    let deployed = front::Deployed::from_vars(|name| ctx.var(name));
    if let Some(s) = deployed.setup.filter(|_| deployed.required) {
        return Some(format!("https://{}", s.domain));
    }
    // it goes into a header and a document, only for the one who sent it
    let valid = |c: char| c.is_ascii_alphanumeric() || "-._:[]".contains(c);
    let host = req.header_str("host").filter(|h| !h.is_empty() && h.len() <= 255 && h.chars().all(valid))?;
    let name = if host.starts_with('[') { host.split_inclusive(']').next() } else { host.split(':').next() };
    let scheme = if matches!(name, Some("localhost" | "127.0.0.1" | "[::1]")) { "http" } else { "https" };
    Some(format!("{scheme}://{host}"))
}

/// RFC 9728.
fn metadata(ctx: &Ctx, req: &RawRequest, server: &McpEndpoint) -> RawResponse {
    let (config, address) = match (rondine::sign_in::config(ctx), address(ctx, req)) {
        (Ok(c), Some(a)) => (c, a),
        (Err(e), _) => return rondine::http::IntoResponse::into_response(rondine::http::ApiError::from(e)),
        (_, None) => return RawResponse::text(StatusCode::BAD_REQUEST, "the request names no host"),
    };
    let mut m = json!({ "resource": format!("{address}{}", server.path), "authorization_servers": [config.issuer], "bearer_methods_supported": ["header"] });
    if !config.scopes.is_empty() {
        m["scopes_supported"] = config.scopes.into();
    }
    if let Some(title) = server.title {
        m["resource_name"] = title.into();
    }
    RawResponse::json(StatusCode::OK, &m)
}

struct Serve(McpEndpoint);

/// An error of the protocol: the HTTP status, the code and the message.
struct Wrong(StatusCode, i64, String, Value);

fn wrong<T>(status: StatusCode, code: i64, message: impl Into<String>) -> Result<T, Wrong> {
    Err(Wrong(status, code, message.into(), Value::Null))
}

fn bad<T>(code: i64, message: impl Into<String>) -> Result<T, Wrong> {
    wrong(StatusCode::BAD_REQUEST, code, message)
}

impl AppHandler for Serve {
    fn problems(&self, app: &App) -> Vec<String> {
        let mut errs: Vec<String> = app.tools().filter_map(|(_, t)| inputs::schema(t).err().map(|e| format!("tool `{}`: {e}", t.name))).collect();
        if app.tools().next().is_none() {
            errs.push("`.mcp_server(..)` has no tools: add `mcp` to an endpoint, as in `#[endpoint(GET \"/tickets\", mcp)]`".to_owned());
        }
        if self.0.path.contains('{') || self.0.path.len() < 2 || self.0.path.ends_with('/') {
            errs.push(format!("the path of an MCP server must be like `/mcp`, not `{}`", self.0.path));
        }
        errs
    }

    fn handle<'a>(&'a self, app: &'a App, ctx: &'a Ctx, req: RawRequest) -> BoxFuture<'a, RawResponse> {
        Box::pin(self.answer(app, ctx, req))
    }
}

impl Serve {
    async fn answer(&self, app: &App, ctx: &Ctx, req: RawRequest) -> RawResponse {
        // before anything else: a website can make a browser send requests to an app on the same computer
        if req.headers.contains_key(header::ORIGIN) && !Cors::new(ctx, &req.headers).allowed() {
            return failed(Value::Null, Wrong(StatusCode::FORBIDDEN, INVALID_REQUEST, "this website may not use the server".to_owned(), Value::Null));
        }
        if let Err(refused) = app.signed_in(ctx, &req).await {
            return self.where_to_sign_in(ctx, &req, *refused);
        }
        let message = match serde_json::from_slice::<Value>(&req.body) {
            Ok(m) => m,
            Err(_) => return failed(Value::Null, Wrong(StatusCode::BAD_REQUEST, PARSE_ERROR, "the body is not valid JSON".to_owned(), Value::Null)),
        };
        let id = message.get("id").filter(|id| id.is_string() || id.is_number()).cloned();
        let method = message["method"].as_str().filter(|_| message["jsonrpc"] == "2.0");
        let Some(method) = method else {
            let why = if message.is_array() { "several messages in one request are not supported" } else { "this is not a request of JSON-RPC 2.0" };
            return failed(Value::Null, Wrong(StatusCode::BAD_REQUEST, INVALID_REQUEST, why.to_owned(), Value::Null));
        };
        let Some(id) = id else {
            if message.get("id").is_some() {
                return failed(Value::Null, Wrong(StatusCode::BAD_REQUEST, INVALID_REQUEST, "the ID must be text or a number".to_owned(), Value::Null));
            }
            // a notification. Nothing has to be remembered about a client
            return RawResponse::new(StatusCode::ACCEPTED);
        };
        let params = &message["params"];
        let done = match modern(&req, method, params) {
            Ok(modern) => self.run(app, ctx, &req, method, params, modern).await.map(|(result, cause)| (if modern { self.sign(app, result) } else { result }, cause)),
            Err(e) => Err(e),
        };
        match done {
            Ok((result, cause)) => {
                let mut res = RawResponse::json(StatusCode::OK, &json!({ "jsonrpc": "2.0", "id": id, "result": result }));
                // the log says what broke, and the client doesn't see it
                res.cause = cause;
                res
            }
            Err(e) => failed(id, e),
        }
    }

    /// Adds to a 401 where the client finds out how to get a token.
    fn where_to_sign_in(&self, ctx: &Ctx, req: &RawRequest, mut res: RawResponse) -> RawResponse {
        if res.status != StatusCode::UNAUTHORIZED {
            return res;
        }
        let Some(address) = address(ctx, req) else { return res };
        let said = res.header_str("www-authenticate").unwrap_or("Bearer").to_owned();
        let mut more = vec![format!("resource_metadata=\"{address}{WELL_KNOWN}{}\"", self.0.path)];
        if let Some(scopes) = rondine::sign_in::config(ctx).ok().map(|c| c.scopes).filter(|s| !s.is_empty()) {
            more.push(format!("scope=\"{}\"", scopes.join(" ")));
        }
        let between = if said == "Bearer" { " " } else { ", " };
        res.headers.remove("www-authenticate");
        res.with_header("www-authenticate", &format!("{said}{between}{}", more.join(", ")))
    }

    fn info(&self, app: &App) -> Value {
        let mut info = json!({ "name": app.name(), "version": self.0.version });
        if let Some(t) = self.0.title {
            info["title"] = t.into();
        }
        info
    }

    /// What every result of the new version has.
    fn sign(&self, app: &App, mut result: Value) -> Value {
        result["resultType"] = "complete".into();
        result["_meta"] = json!({ "io.modelcontextprotocol/serverInfo": self.info(app) });
        result
    }

    /// The result, and what broke if the app did.
    async fn run(&self, app: &App, ctx: &Ctx, req: &RawRequest, method: &str, params: &Value, modern: bool) -> Result<(Value, Option<String>), Wrong> {
        let about = |mut v: Value| {
            if let Some(text) = self.0.instructions {
                v["instructions"] = text.into();
            }
            v
        };
        let result = match method {
            "server/discover" if modern => about(json!({
                "supportedVersions": versions(), "capabilities": { "tools": {} }, "ttlMs": KEEP_MS, "cacheScope": "public",
            })),
            "initialize" if !modern => {
                let asked = params["protocolVersion"].as_str().unwrap_or_default();
                let version = OLDER.into_iter().find(|v| *v == asked).unwrap_or(OLDER[0]);
                about(json!({ "protocolVersion": version, "capabilities": { "tools": {} }, "serverInfo": self.info(app) }))
            }
            "ping" if !modern => json!({}),
            "tools/list" => {
                let mut list = json!({ "tools": app.tools().map(|(_, t)| describe(t)).collect::<Result<Vec<_>, _>>()? });
                if modern {
                    list["ttlMs"] = KEEP_MS.into();
                    list["cacheScope"] = "public".into();
                }
                list
            }
            "tools/call" => return self.call(app, ctx, req, params).await,
            _ => return wrong(if modern { StatusCode::NOT_FOUND } else { StatusCode::OK }, METHOD_NOT_FOUND, "this server doesn't have that method"),
        };
        Ok((result, None))
    }

    async fn call(&self, app: &App, ctx: &Ctx, req: &RawRequest, params: &Value) -> Result<(Value, Option<String>), Wrong> {
        let name = params["name"].as_str().unwrap_or_default();
        let Some((endpoint, tool)) = app.tools().find(|(_, t)| t.name == name) else {
            return wrong(StatusCode::OK, wire::INVALID_PARAMS, format!("unknown tool `{}`", crate::clean::short(name, 128)));
        };
        let input = match &params["arguments"] {
            Value::Null => Map::new(),
            Value::Object(o) => o.clone(),
            _ => return wrong(StatusCode::OK, wire::INVALID_PARAMS, "`arguments` must be an object"),
        };
        // a mistake of the model is an answer, which it can read
        let r = match inputs::split(tool, input) {
            Ok(r) => r,
            Err(why) => return Ok((json!({ "content": [text(why)], "isError": true }), None)),
        };
        let res = app.call_tool(ctx, endpoint, req, r.path, r.query, r.body).await;
        let (result, cause) = answer_of(res);
        // JSON writes some characters as six, and an object is in it twice
        if result.to_string().len() > MAX_RESULT {
            return Ok((json!({ "content": [text("the answer is too large".to_owned())], "isError": true }), None));
        }
        Ok((result, cause))
    }
}

/// What the model gets of an endpoint's answer.
fn answer_of(res: RawResponse) -> (Value, Option<String>) {
    let kind = res.header_str("content-type").unwrap_or_default().split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
    let body = res.body_bytes();
    let json = (kind.ends_with("/json") || kind.ends_with("+json")).then(|| serde_json::from_slice::<Value>(body).ok()).flatten();
    if !res.status.is_success() {
        let status = res.status.as_u16();
        let why = json.as_ref().and_then(|j| j["detail"].as_str().map(str::to_owned)).or_else(|| std::str::from_utf8(body).ok().map(str::to_owned));
        let why = why.filter(|w| !w.trim().is_empty()).map_or_else(|| format!("HTTP {status}"), |w| format!("HTTP {status}: {w}"));
        let cause = (status >= 500).then(|| res.cause.clone().unwrap_or_else(|| why.clone()));
        return (json!({ "content": [text(why)], "isError": true }), cause);
    }
    let part = match (std::str::from_utf8(body), kind.split('/').next()) {
        (_, Some(media @ ("image" | "audio"))) => json!({ "type": media, "data": BASE64_STANDARD.encode(body), "mimeType": kind }),
        (Ok(""), _) => text("done".to_owned()),
        (Ok(t), _) => text(t.to_owned()),
        (Err(_), _) => return (json!({ "content": [text(format!("the answer is a file of {} bytes, which can't be shown", body.len()))], "isError": true }), None),
    };
    let mut result = json!({ "content": [part], "isError": false });
    // older versions only allow objects
    if let Some(object) = json.filter(Value::is_object) {
        result["structuredContent"] = object;
    }
    (result, None)
}

fn text(t: String) -> Value {
    json!({ "type": "text", "text": t })
}

fn describe(t: &EndpointTool) -> Result<Value, Wrong> {
    // the app was checked when it started
    let schema = inputs::schema(t).map_err(|e| Wrong(StatusCode::INTERNAL_SERVER_ERROR, -32603, format!("tool `{}`: {e}", t.name), Value::Null))?;
    let mut tool = json!({ "name": t.name, "description": t.description, "inputSchema": schema });
    let h = t.hints;
    let hints = [("readOnlyHint", h.read_only), ("destructiveHint", h.destructive), ("idempotentHint", h.idempotent), ("openWorldHint", h.open_world)];
    let mut said: Map<String, Value> = hints.into_iter().filter_map(|(k, v)| v.map(|v| (k.to_owned(), v.into()))).collect();
    if let Some(title) = t.title {
        tool["title"] = title.into();
        // where versions before 2025-06-18 look for it
        said.insert("title".to_owned(), title.into());
    }
    if !said.is_empty() {
        tool["annotations"] = said.into();
    }
    Ok(tool)
}

/// The older versions that work without a session over one address.
const OLDER: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];

fn versions() -> Vec<&'static str> {
    [&[wire::MODERN][..], &OLDER[..]].concat()
}

/// Whether a request is one of the new version, which says so in every request. Checks what that version wants.
fn modern(req: &RawRequest, method: &str, params: &Value) -> Result<bool, Wrong> {
    let said = req.header_str("mcp-protocol-version");
    let meta = params["_meta"].get(VERSION_KEY);
    let unsupported = |v: &str| {
        let data = json!({ "supported": versions(), "requested": crate::clean::short(v, 40) });
        Err(Wrong(StatusCode::BAD_REQUEST, wire::UNSUPPORTED_VERSION, "unsupported protocol version".to_owned(), data))
    };
    let Some(meta) = meta else {
        return match said {
            None => Ok(false),
            Some(v) if OLDER.contains(&v) => Ok(false),
            Some(v) if v == wire::MODERN => bad(wire::INVALID_PARAMS, format!("`_meta` has no `{VERSION_KEY}`")),
            Some(v) => unsupported(v),
        };
    };
    let Some(version) = meta.as_str() else { return bad(wire::INVALID_PARAMS, format!("`{VERSION_KEY}` must be text")) };
    let differs = |name: &str| bad(wire::HEADER_MISMATCH, format!("the header `{name}` is missing, or differs from the body"));
    if said != Some(version) {
        return differs("MCP-Protocol-Version");
    }
    if version != wire::MODERN {
        return unsupported(version);
    }
    if !params["_meta"]["io.modelcontextprotocol/clientCapabilities"].is_object() {
        return bad(wire::INVALID_PARAMS, "`_meta` has no `io.modelcontextprotocol/clientCapabilities`");
    }
    if req.header_str("mcp-method") != Some(method) {
        return differs("Mcp-Method");
    }
    if method == "tools/call" && req.header_str("mcp-name").and_then(decode).as_deref() != Some(params["name"].as_str().unwrap_or_default()) {
        return differs("Mcp-Name");
    }
    Ok(true)
}

fn failed(id: Value, Wrong(status, code, message, data): Wrong) -> RawResponse {
    let mut error = json!({ "code": code, "message": message });
    if !data.is_null() {
        error["data"] = data;
    }
    RawResponse::json(status, &json!({ "jsonrpc": "2.0", "id": id, "error": error }))
}

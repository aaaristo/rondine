# Design: MCP

**Status:** the first version is built, in `crates/rondine-mcp`, 2026-12-31. [Servers added while the app
runs](#servers-added-while-the-app-runs) and calls [on behalf of a user](#on-behalf-of-a-user) came on 2027-01-01, as did [the app as
a server](#the-app-as-a-server). Only designed: [access per user](#access-per-user) with OAuth.

## Summary

The new crate `rondine-mcp` connects an app to [MCP](https://modelcontextprotocol.io) servers, so that the app, or a language
model that works for it, can use their tools. It works only over HTTP: an app that runs in functions can't
start a server as a program. An app can also [be a server](#the-app-as-a-server) itself.

```rust
const GITHUB: McpServer = McpServer::new("github", "https://api.githubcopilot.com/mcp/").key("GITHUB_TOKEN");

App::new("helper").models([ASSISTANT]).mcp([GITHUB])

// one tool, called by the app
let answer = ctx.mcp(GITHUB).call("get_issue", json!({ "number": 7 })).await?;

// all tools, called by a model
let tools = ctx.toolbox([GITHUB, LINEAR]).await?;
let ask = tools.offer(ctx.model(ASSISTANT).user(&question));
let (answer, turns) = ask.run(10, |call| tools.run(call)).await?;
```

An environment can use another address, with the variable `MCP_GITHUB`, and has its own value of the secret.

## Protocol versions

The current specification is [2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28/changelog). It changed the
basics: there is no handshake and no session any more, and every request says which version it speaks. Most servers in use
are older, so the client speaks both.

| Server | What the client does |
|---|---|
| 2026-07-28 | Sends the request at once, with the version in `_meta` and the headers `Mcp-Method`, `Mcp-Name` and `Mcp-Param-*` |
| 2025-11-25, 2025-06-18, 2025-03-26 | `initialize`, then requests with the session's ID. A session that the server forgot is replaced once |
| 2024-11-05 | Works if the server answers on one address. The old transport with two addresses (HTTP+SSE) is **not** supported: it has been deprecated since March 2025 |

**How it finds out:** the first request, `tools/list`, is a new one. If the server refuses it without one of the new error codes, or
its answer lacks `resultType`, which the new version requires, the client starts again with `initialize`. The specification
describes this way. What it found is saved with the list of tools, and checked again when that is fetched again.

Not supported, because an app in functions has little use for it: notifications about changes, resources, prompts, and continuing
an interrupted stream. A tool that asks its user something in the middle (`input_required`) gives an error.
Data that a tool returns isn't checked against its `outputSchema`; `answer.json::<T>()` checks it against the app's own type.

## Why not `rmcp`

[`rmcp`](https://crates.io/crates/rmcp) is the official Rust SDK. Its HTTP transport accepts any client, so `ctx.fetch` would
fit. We tried version 3.17.1 with a transport of our own, compiled for `wasm32-unknown-unknown` and run in V8 (Node.js 22), the
engine of Cloudflare Workers:

| | Result |
|---|---|
| Compiles | Yes |
| Called from a plain future, as a Worker does it | Panics: `there is no reactor running, must be called from the context of a Tokio 1.x runtime` |
| Inside a Tokio runtime of its own | Panics after `initialize`: `time not implemented on this platform` |

It starts background tasks with `tokio::spawn` and uses Tokio's clock, and no feature turns that off. So the crate has a small
client of its own. It needs four kinds of requests: `tools/list`, `tools/call`, `initialize` and one notification.
We ran it in `workerd`, the local version of Cloudflare's runtime, against a new and an older server.

## The list of tools

It is kept in a table of the app, `mcp-tools`, because functions often start with empty memory. The server says how long the list
is valid (`ttlMs`), and Rondine keeps it for an hour at most. Older servers don't say it: then it is 5 minutes. A server that
says 0 is asked by every handler, unless the app decides otherwise with `McpServer::keep_tools`. The list is fetched again before
its time if a tool is missing in it, or if the server says that the headers don't fit.

A call needs the list too: the new version wants some inputs repeated as headers, and the tool's schema says which ones. It also
means that a name a model made up never reaches the server.

The table holds no key and no session. Some services have a key in their address, so it only has a hash of that.

## Many tools

A model gets worse, slower and more expensive with hundreds of tools. Up to 30 tools are offered directly, as
`github__get_issue`. If there are more, or their definitions are larger than 100 KB, the model gets two tools instead:

- `find_tools(query)` returns the 8 best matches with their schemas;
- `call_tool(name, input)` calls one of them.

The search counts words of the query in the name, the description and the names of the inputs. Rare words count more, and a word
also matches its longer or shorter form (`issue`, `issues`). It needs no model and no index. If that turns out to be too weak,
embeddings from `rondine-models` can replace it without a change for apps.

## Security

**All that a server sends is untrusted**, also from a server you chose: it may pass on text of strangers.

| | |
|---|---|
| Size | 4 MB for one response, 1000 tools and 2 MB for a list, 2 KB for a description, 32 KB for a tool's schema, 100 KB of an answer's text |
| Time | 60 s for one request, the reading of the answer included; `McpServer::timeout` changes it |
| Hidden text | Control characters, and invisible ones that can hide instructions, are removed from descriptions and from text for a model |
| Hints such as `readOnlyHint` | Are visible to the app, but Rondine decides nothing with them |
| References in a schema | Are never fetched |

**Text can still contain instructions for the model.** No filter finds them all. So:

- `toolbox.keep(|server, tool| ..)` limits a model to the tools it needs. It holds for calls too, not only for what the model sees;
- `toolbox.wanted(&call)` says which tool a call is for, also behind `call_tool`, so that the app can ask a person first;
- an app shouldn't combine private data, text of strangers and tools that can send something out.

**Keys** are secrets of the app.

- They only go to the server's own address: over HTTPS, except to the same computer, and redirects are refused. Otherwise a
  redirect could take a key in a header such as `x-api-key` to somebody else.
- They are in no error and no log line. If a server repeats the key in its answer, it is replaced by `(hidden)`.
- A refused key is an `Internal` error: the app's users see nothing of it.

**Calls are never repeated** if the server may have received them: only the app knows whether that is safe. Fetching the list is.

## Servers added while the app runs

A `McpServer` is a constant. An app whose customers bring their own servers has the address and the key as data:

```rust
#[derive(Entity, Serialize, Deserialize)]
#[entity(table = "connections", partition_key = customer, sort_key = name)]
struct Connection { customer: String, name: String, url: String, key: Encrypted<String> }

App::new("helper").mcp([])                       // no constants, but the table for the lists of tools

let crm = AddedServer::new(&c.customer, &c.name, &c.url).key(&c.key);
ctx.mcp(&crm).call("find_contact", json!({ "name": "Ada" })).await?;
let tools = ctx.toolbox([Server::from(GITHUB), Server::from(&crm)]).await?;
```

- **The key** is an `&Encrypted<String>`, so that it isn't stored in the clear by mistake. Everything about [keys](#security) holds
  here too.
- **The first argument says whose server it is.** The list of tools is kept per owner, name and address, so that two customers with
  a `crm` never see each other's tools. In a toolbox, every server needs its own name.
- **Errors are `Invalid`** if the address or the key is wrong, because the one who entered them can correct them. For a constant they
  are `Internal`.

### Addresses from users

Such an address could lead into the cloud's own network: to a database, or to the service that hands out the app's credentials. So:

| Rule | Where it is checked |
|---|---|
| Only `https://`, no credentials in the address | In the core, before anything is sent |
| No redirects | In the core |
| The host is a name with a dot or a plain IP address. Other spellings of addresses (`0x7f.1`, `2130706433`, `127.1`), and names that only exist in a private network (`localhost`, `*.local`, `*.internal`) are refused | In the core |
| No private, link-local, loopback or otherwise special IP address, also inside IPv6 (`::ffff:10.0.0.1`, `64:ff9b::a00:1`) | In the core for an address, in the HTTP client for a name |

**After the name is resolved.** The HTTP client gets a resolver of ours, which refuses a name if *one* of its addresses isn't public.
The client connects to exactly the addresses that were checked. A check before the request would not be enough: the name could have
another address a moment later (DNS rebinding). These requests also ignore the settings for a proxy, which would resolve the name
itself.

| Target | After the name is resolved |
|---|---|
| Local, AWS, Azure, Google Cloud | Checked |
| **Cloudflare** | **Rondine can't check it.** A Worker doesn't see the addresses of a name, and can't choose one. It doesn't run in a network of yours, and Cloudflare itself decides what `fetch` reaches. The checks without the name's address work there too. We haven't tried what Cloudflare does with a name that has a private address |
| `wrangler dev` on your computer | Not checked, and it can reach your own network |

What stays open everywhere: a public address can pass requests on into some private network. That is then the decision of whoever runs it.

The same protection is there for other addresses from users, such as webhooks: `ctx.fetch(Method::POST, url).public_only()`.

## On behalf of a user

`ctx.mcp(CRM).on_behalf_of(&user).call(..)` works as it does [between apps](sign-in.md#on-behalf-of-a-user): the app exchanges the
user's token for one with the server as its audience, and sends that one instead of a key.

```rust
// the app
ctx.mcp(CRM).on_behalf_of(&user).call("find_contact", json!({ "name": "Ada" })).await?;
let tools = ctx.toolbox([Server::from(CRM).on_behalf_of(&user), GITHUB.into()]).await?;

// the deploy crate
Env::new().sign_in(oidc(ISSUER).audience("helper").exchange(token_exchange("helper", "CLIENT_SECRET").mcp("crm", "crm-api")))
```

- **It only works if the server trusts the same sign-in service.** For any other server, see [access per user](#access-per-user).
- **The deploy crate says which audience the server has,** next to those of the called apps: `.mcp(name, audience)`, and
  `.mcp_scopes(name, ..)` if it needs other scopes. App code never names a provider.
- **Only for constants.** A server that [a user added](#servers-added-while-the-app-runs) must never get a token of the sign-in
  service. That is an `Internal` error, before anything is sent.
- **The key isn't sent** for these calls. A server that wants both isn't supported.
- **The list of tools is kept per user,** under a hash of the user's ID, unless the server says `cacheScope: "public"`.
- **A 401 gives one new exchange,** and then an error. The server didn't run the call, so that is safe. A 403 is
  `PreconditionFailed` and is never repeated: this user may not do that.
- **The token is in no log, no error and no table.** If the server repeats it in an answer, it is replaced by `(hidden)`, like a key.
- **Test users** work: on your computer the server's name is its audience. A server that runs somewhere else doesn't accept such tokens.

## The app as a server

An app offers endpoints of its own as tools. This needs the feature `server` of `rondine-mcp`.

```rust
#[derive(Deserialize, JsonSchema)]
struct NewTicket {
    /// One line that says what is wrong.
    title: String,
}

/// Creates a ticket for the signed-in user.
#[endpoint(POST "/tickets", mcp(destructive = false))]
async fn create_ticket(ctx: Ctx, user: User, Json(t): Json<NewTicket>) -> ApiResult<Json<Ticket>> { .. }

App::new("desk").endpoints(endpoints![create_ticket, delete_ticket]).mcp_server("/mcp")
```

**Opt-in for each endpoint.** Only an endpoint with `mcp` is a tool. `delete_ticket` isn't one, and there is no switch for all.
`rondine describe` lists the tools with their hints.

### What the model reads

All of it can be set for each endpoint. The defaults come from the code:

| In `mcp(..)` | Meaning | Default |
|---|---|---|
| `name = ".."` | The tool's name: up to 128 of `A-Z a-z 0-9 _ - .` | The function's name |
| `title = ".."` | The name for people | None |
| `description = ".."` | What it does and when to use it | The function's doc comment. Without one, `description` is required |
| `inputs(id = "..", ..)` | Descriptions of single inputs | The doc comments of the fields. Parameters of the path have none |
| `read_only = true` | Changes nothing | `true` for `GET` |
| `destructive = false` | Only adds something | Not sent. Clients then assume `true` |
| `idempotent = true` | A second call changes nothing more | `true` for `PUT` and `DELETE`, otherwise not sent. Clients then assume `false` |
| `open_world = false` | Touches nothing outside the app | Not sent. Clients then assume `true` |

`#[endpoint(.., mcp)]` takes all defaults. A value can be any constant expression, so a long description can be in a file:
`description = include_str!("create_ticket.md")`.

Hints that aren't known aren't sent, because the specification's defaults are the careful ones. Hints are only hints: clients use them to
decide whether to ask a person, and they protect nothing. `read_only = true` together with `destructive = true` is an error.

The server has a description too: `.mcp_server(McpEndpoint::new("/mcp").title("Acme Desk").instructions(".."))`.

### The inputs

A tool has one object as its input. It is made of the parameters of the path, the fields of `Query<T>`, and the fields of `Json<T>` or
`Request<T>`. The schema of a `T` comes from [`schemars`](https://crates.io/crates/schemars), with `#[derive(JsonSchema)]`.

**Why `schemars`:** it understands the attributes of `serde`, so the schema fits to what the endpoint accepts. A derive of our own would
have to follow every one of them. It is an optional dependency, only there with the feature `server`, and compiles for Workers.

These are errors when the app is built: an input that isn't a struct, two inputs with the same name, `inputs(..)` for one that doesn't
exist, two tools with the same name, a tool without `.mcp_server(..)`, and `.mcp_server(..)` without a tool.

### A call

- **It runs the endpoint itself,** with the same checks, limits and error messages as over HTTP, and within its time limit.
- **It isn't routed by its path.** The value `export` for `/tickets/{id}` would otherwise reach `/tickets/export`, which may be no tool.
- An input that the schema doesn't know is refused, so that a model notices its mistake. Inside of an input the endpoint decides, as over
  HTTP: with `#[serde(deny_unknown_fields)]` on that struct, unknown fields are refused, and the schema says so.
- A JSON answer is sent as text and as `structuredContent`, an image or audio as such, other text as text. An error status becomes an answer
  with `isError`, so that the model can correct itself. The reason of a 500 is only in the log. At most 1 MB,
  and 4 MB as JSON.
- An answer that arrives in pieces is collected first. Tools don't report progress.

### Sign-in

- **Every tool takes a `User`.** One that doesn't is an error when the app is built: a tool open to everyone is hardly ever meant.
- **Every request needs a token,** also for the list of tools. It is checked as for any endpoint: signature, issuer, time, and this app as
  its audience. A token for another app is refused.
- **A 401 says where to sign in:** `WWW-Authenticate` has `resource_metadata` with the address of
  `/.well-known/oauth-protected-resource/mcp` (RFC 9728). This document names the issuer of `.sign_in(..)`, and the MCP endpoint as `resource`.
- **Another Rondine app** can use the server with [`on_behalf_of`](#on-behalf-of-a-user).

Two settings of `oidc(..)` are only for this, and both are optional:

| | |
|---|---|
| `.scopes(&["api://desk/access"])` | What a client has to ask for to get a token with the right audience. MCP clients send the server's address as `resource`, but not every service goes by it |
| `.address("https://desk.acme.com")` | The app's public address. Otherwise it is the target's `.domain(..)`, or the host that the request names. Needed behind a proxy that changes the host |

Some front ends of clouds rename `WWW-Authenticate`. Clients then look at the well-known address by themselves, as the specification says.

The host in a request can be forged, but the answer only goes to the one who sent it, and isn't cached (`no-store`).

**Entra ID** compares the `resource` that MCP clients send with its own list, and answers `AADSTS9010010` if the server's address isn't one of
the "Application ID URIs" of the registration. With the address there, next to `api://<client ID>`, clients get a token with the usual
audience, and the app needs no other setting. Clients can't register themselves there, so they need the client ID of a registration. Its
metadata doesn't mention PKCE, for which the specification tells clients to stop. Claude Code goes on: on 2027-01-01 it signed in to an app
on Google Cloud and on AWS and called its tools there.

**How clients register** at the sign-in service is its job: in advance, with a Client ID Metadata Document, or dynamically. Rondine doesn't
do it, and isn't an authorization server.

### The protocol

| Version | |
|---|---|
| 2026-07-28 | Complete for tools: `server/discover`, `tools/list`, `tools/call`. Headers that don't fit to the body are refused |
| 2025-11-25, 2025-06-18, 2025-03-26 | Without sessions, which these versions allow. Several messages in one request aren't supported |
| 2024-11-05 (HTTP+SSE) | Not supported |

- A request with an `Origin` that the environment doesn't allow (`.allow_origins(..)`) gets a 403, as the specification requires. That
  protects an app on your computer from websites that you visit.
- `GET` and `DELETE` get a 405: there is nothing to listen to and no session to end.
- The list is the same for all users, and says so (`cacheScope: "public"`, 5 minutes). Someone who may not use a tool gets its 403.

### Not built

- Tools without a user, tools that only some users see, `outputSchema`, resources, prompts, questions to the user in the middle of a call.
- A limit for how often a user may call a tool. The specification asks servers for one; like any endpoint, the app has to do it.
- A private app as a server: no client could reach it, so that is an error in the deploy crate.
- Other descriptions per environment or while the app runs: they are part of the code, and change with a deployment.

## Access per user

Not built. Many servers only make sense with the user's own account. Then the app is an OAuth 2.1 client.

```rust
const LINEAR: McpServer = McpServer::new("linear", "https://mcp.linear.app/mcp").sign_in();

let url = ctx.mcp(LINEAR).user(&user_id).connect("/connected").await?;   // send the browser there
ctx.mcp(LINEAR).user(&user_id).call("list_issues", input).await?;         // NotConnected until then
```

`App::mcp` would add two endpoints: the callback, and the document that describes the app as an OAuth client.

**1. Find the authorization server.** Ask the MCP server without a token. The 401 names its metadata (RFC 9728) in
`WWW-Authenticate`; without that, try the two well-known addresses. Then read the authorization server's metadata (RFC 8414 or
OpenID Connect). Its `issuer` has to be exactly the one that was asked for.

**2. Say who the app is.** In this order: a client ID that the developer registered, a Client ID Metadata Document at the app's own
address, dynamic registration. The last one is deprecated, but many servers still need it. Registered clients are stored per
`issuer` and never used with another one.

**3. Send the user there,** with PKCE (`S256`), `state` and `resource` (the MCP server's address, RFC 8707). Without
`code_challenge_methods_supported` in the metadata, the client has to stop.

**4. The callback** checks `state`, that the same user is signed in to the app, and `iss` (RFC 9207), exchanges the code with the
verifier, and deletes the attempt, so that it works once.

**5. Renew** a token shortly before its end. Authorization servers may give a new refresh token each time and end all access if an
old one is used twice. So only one handler may renew: it takes a short lease with a conditional write, and the others wait for
the result.

### What is stored

One table, `mcp-access`, not replicated:

| Row | Key | Contents |
|---|---|---|
| Attempt | a hash of `state` | user, server, `issuer`, **the verifier**, where to go afterwards. Expires after 10 minutes |
| Access | server and user | `issuer`, scopes, end of validity, **the access token**, **the refresh token** |
| Client | server and `issuer` | client ID, **the client secret** |

What is **bold** is `Encrypted<String>`: tables, backups and logs only have ciphertext, bound to its row. The user is always part
of the key, and so of every query. The list of tools gets the user in its key too, because servers may show each user other tools,
unless the server says `cacheScope: "public"`.

### Rules

- The app says who the user is. Rondine can check that with [sign-in](sign-in.md).
- Metadata comes from outside: only HTTPS, no redirects, small answers, and no private addresses.
- `insufficient_scope` (403) becomes an error that the app can answer with `connect` again, for the old and the new scopes together.
- `disconnect` deletes the row, and revokes the tokens if the server offers it.

## Open questions

1. Should `Tool` move from `rondine-models` to the core? Now `rondine-mcp` depends on `rondine-models`, also in an app that calls
   tools without a model. [Sandboxes](sandboxes.md) have the same question.
2. Is a fake server for the tests of apps worth it, as `rondine_models::testing` is for models? Now an app writes one with
   `fetch_handler`.

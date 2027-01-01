# Design: MCP

**Status:** the first version is built, in `crates/rondine-mcp`, 2026-12-31. [Servers added while the app
runs](#servers-added-while-the-app-runs) and calls [on behalf of a user](#on-behalf-of-a-user) came on 2027-01-01. These are only
designed: [the app as a server](#the-app-as-a-server) and [access per user](#access-per-user) with OAuth.

## Summary

The new crate `rondine-mcp` connects an app to [MCP](https://modelcontextprotocol.io) servers, so that the app, or a language
model that works for it, can use their tools. It is only a client, and only over HTTP: an app that runs in functions can't
start a server as a program.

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

Not built. An app offers endpoints of its own as tools:

```rust
/// Creates a ticket.
#[endpoint(POST "/tickets", mcp = "create_ticket")]
async fn create_ticket(ctx: Ctx, user: User, Json(t): Json<NewTicket>) -> ApiResult<Json<Ticket>> { .. }

App::new("desk").endpoints(endpoints![create_ticket, delete_ticket]).mcp_server("/mcp")
```

- **Opt-in for each endpoint.** `delete_ticket` isn't a tool, and there is no switch for all. `rondine describe` lists the tools.
- **Every tool takes a `User`.** One that doesn't is an error when the app is built: a tool open to everyone is hardly ever meant.
  A call goes through the endpoint itself, with the same checks.
- **Sign-in** is the one of the app. `/.well-known/oauth-protected-resource/mcp` (RFC 9728) names the issuer, and a 401 points there
  with `resource_metadata`. The tokens need this server as their audience, as `.sign_in(..)` checks anyway.
- **Versions:** 2026-07-28, and the older ones without a session.
- A request with an `Origin` that the environment doesn't allow is refused, as the specification requires.

To decide: where a tool's input schema comes from. The core has no library for JSON Schema; `schemars` in `rondine-mcp` would be one
more derive on each input.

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

---
title: MCP
description: "Use the tools of MCP servers, and make your app one."
---

Add the crate `rondine-mcp` to use the tools of [MCP](https://modelcontextprotocol.io) servers, from your code or by a
language model:

```rust
use rondine_mcp::prelude::*;

const GITHUB: McpServer = McpServer::new("github", "https://api.githubcopilot.com/mcp/").key("GITHUB_TOKEN");

App::new("helper").models([ASSISTANT]).mcp([GITHUB])

// one tool, called by your code
let answer = ctx.mcp(GITHUB).call("get_issue", json!({ "number": 7 })).await?;

// the tools of one or more servers, called by a model
let tools = ctx.toolbox([GITHUB]).await?.keep(|_server, tool| tool.name.starts_with("get_"));
let ask = tools.offer(ctx.model(ASSISTANT).user(&question));
let (answer, turns) = ask.run(10, |call| tools.run(call)).await?;
```

- It is a client for servers with an HTTP address, in the current version of MCP and the older ones. The app signs in with its own
  key, or [for a user](/connect/mcp/#mcp-for-a-user) if the server trusts the same sign-in service. Access for each user of other servers is
  [designed](https://github.com/aaaristo/rondine/blob/main/docs/design/mcp.md#access-per-user), but not built.
- The list of tools is kept in a table, for as long as the server allows. `ctx.mcp(GITHUB).refresh()` asks again.
- If your customers bring their own servers, the address and the key are data:
  `ctx.mcp(AddedServer::new(&c.customer, &c.name, &c.url).key(&c.key))`, with the key in an
  [encrypted field](/build/tables/#encrypted-fields). Such an address must use HTTPS and be on the public internet, also after its name
  is resolved. On Cloudflare that last check isn't possible.
  These requests go out directly, also if the system has a proxy, because a proxy would resolve the name itself.
  To try a server on your own computer with `rondine start`, allow it for that environment with `local::target().allow_local_servers()`, and check what
  somebody enters with `server.check_on(&ctx)`.
- With more than 30 tools, the model gets two instead: `find_tools`, a search by words, and `call_tool`.
- An environment can have another address: `Env::new().var("MCP_GITHUB", "https://..").secret("GITHUB_TOKEN")`.
- What a server sends is untrusted. Rondine limits its size and removes hidden characters, but text can still contain
  instructions for the model. Give a model only the tools it needs with `keep`, and ask a person before a tool changes
  something: `tools.wanted(&call)` says which one a call is for.
- A call is never repeated on its own, because only you know whether that is safe.
- In tests, play the server with `rondine_mcp::testing`:
  `.fetch_handler_at("https://desk.example/mcp", server([tool("get_ticket", |input| Ok(json!({ "id": input["id"] })))]))`. An `Err` is a
  tool that ran and failed. It works next to a fake [model](/connect/models/).

## MCP for a user

If a server trusts the same sign-in service as your app, it can know for which user you call it:

```rust
ctx.mcp(CRM).on_behalf_of(&user).call("find_contact", json!({ "name": "Ada" })).await?;
let tools = ctx.toolbox([Server::from(CRM).on_behalf_of(&user)]).await?;
```

It works as it does [between apps](/build/calling-apps/#on-behalf-of-a-user). Say in the deploy crate which audience the server has:
`.exchange(token_exchange("helper", "HELPER_CLIENT_SECRET").mcp("crm", "crm-api"))`. The server then gets a token that is only for it,
instead of your key. Each user has a list of tools of their own. A server that a customer added never gets such a token.

## Your app as an MCP server

With the feature `server` of `rondine-mcp`, and the crate `schemars`, endpoints of your app can be tools for MCP clients:

```rust
#[derive(Deserialize, JsonSchema)]
struct NewTicket {
    /// One line that says what is wrong.
    title: String,
}

/// Creates a ticket for the signed-in user.
#[endpoint(POST "/tickets", mcp(title = "Create a ticket", destructive = false))]
async fn create_ticket(ctx: Ctx, user: User, Json(t): Json<NewTicket>) -> ApiResult<Json<Ticket>> { .. }

App::new("desk").endpoints(endpoints![create_ticket, delete_ticket]).mcp_server("/mcp")
```

- Only endpoints with `mcp` are tools, and each has to take a [`User`](/connect/sign-in/). `rondine describe` lists them.
- The description is the doc comment, and the hints follow from the method: a `GET` is read-only. Set what doesn't fit:
  `mcp(name = "..", title = "..", description = "..", inputs(id = ".."), read_only = .., destructive = .., idempotent = .., open_world = ..)`.
  A long description can be in a file: `description = include_str!("create_ticket.md")`.
- `.mcp_server(McpEndpoint::new("/mcp").title("..").instructions(".."))` describes the whole server.
- Every request needs a token for this app. A client without one learns where to sign in. If your sign-in service wants a scope for
  that, add it: `.sign_in(oidc("https://..").audience("desk").scopes(&["api://desk/access"]))`.
- With Entra ID, add the address of the server, such as `https://desk.acme.com/mcp`, as another "Application ID URI" of the app
  registration. Otherwise it refuses MCP clients with `AADSTS9010010`. Clients can't register themselves there: give them the client ID of
  a registration.

The [design](https://github.com/aaaristo/rondine/blob/main/docs/design/mcp.md#the-app-as-a-server) has the details.

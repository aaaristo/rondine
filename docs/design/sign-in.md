# Design: user sign-in

**Status:** 2026-12-31, built together with this document. [On behalf of a user](#on-behalf-of-a-user) came on 2027-01-01 and was tested
the same day with Entra ID and real accounts on AWS, Azure, Google Cloud and Cloudflare: sign-in, calls to a private app, and to an MCP
server of another app. RFC 8693 was only tested with Keycloak on a local computer.

## Summary

Handlers know who is calling. Rondine checks the token that comes with a request; an OpenID Connect service (Auth0, Entra ID,
Keycloak, ...) keeps the accounts and passwords, shows the sign-in page and issues the tokens.

```rust
// app crate
#[endpoint(GET "/me/orders")]
async fn my_orders(ctx: Ctx, user: User) -> ApiResult<Json<Vec<Order>>> { .. user.id() .. }

// deploy crate
Env::new().sign_in(oidc("https://issuer").audience("shop-api"))
```

**What a user may do is up to the app.** Not in this version: roles, sign-in pages, own accounts, cookies.

## For the app

| Argument | No token | Invalid token | Valid token |
|---|---|---|---|
| `User` | 401 | 401 | the user |
| `Option<User>` | `None` | 401 | `Some(user)` |

An invalid token is a 401 for `Option<User>` too. Otherwise a user whose token has expired would silently see the page for
strangers, and the client would never learn that it needs a new one.

`user.id()` is the `sub` claim, `user.claim::<T>("email")` reads any other one. IDs are only unique within one issuer. An app
that changes its issuer has other users.

A token comes as `Authorization: Bearer <token>`. Another scheme, such as `Basic`, counts as no token.
A 401 has a `WWW-Authenticate: Bearer` header. The client only learns whether the token is missing, expired or invalid; the
exact reason is in the log. Tokens and claims are not logged.

`#[endpoint]` notes on the endpoint whether it takes a user, so that `App` can check the token (which may need a request to
the issuer) before the handler and its other arguments. `rondine describe` refuses a cloud environment without `.sign_in(..)`
if an endpoint takes a user.

## What is checked

In this order, so that a token that can't be valid never causes a request to the issuer:

1. **Form:** three parts, at most 16 KB, and no `crit` header. `typ` is absent, `JWT` or `at+jwt`: other kinds of tokens with the
   same keys, such as logout tokens, are not for signing in.
2. **Algorithm:** `RS256` or `ES256`, nothing else. The key has to be of that algorithm's type, so a public key can't
   be used as an HMAC secret. Keys or addresses inside a token are ignored.
3. **Claims:** `iss` is exactly the configured issuer, `aud` contains the audience, `exp` is in the future, `nbf` (if there) isn't,
   and `sub` isn't empty. The clock tolerance is 60 seconds.
4. **Signature,** with the issuer's key that the token names (`kid`). RSA keys have 2048 to 4096 bits.

Nothing reaches the handler before all four have passed.

## Keys

The addresses come from `<issuer>/.well-known/openid-configuration`. Its `issuer` must be the configured one, and its `jwks_uri`
must use HTTPS. Redirects are not followed. `http://` is only possible for `localhost`, and only in a local environment.

Each instance of the app keeps the keys in memory:

| | |
|---|---|
| Normally | They are loaded with the first token, and again after 1 hour. A key that the issuer removed stops working then |
| Unknown `kid` | They are loaded again, but at most once a minute. In between, the answer is 401 |
| The issuer can't be reached | The old keys work for up to 24 hours. Without any, the answer is 503. The next try is after 5 seconds |
| Many requests at once | One loads the keys, the others wait for it |

The waiting is done with `ctx.sleep`, not with a shared future: on Cloudflare one request can't wait for the I/O of another.

## Setting

`.sign_in(..)` reaches every target as the variable `RONDINE_SIGN_IN`, with the issuer and the audience as JSON. Neither is
secret. `rondine-deploy` speaks protocol 6, so an older CLI refuses it instead of leaving the setting out.

Both are required. Without a check of the audience, a token that the same issuer made for another app would work here.

## On behalf of a user

One Rondine app calls another for the user it is working for:

```rust
// orders
#[endpoint(POST "/orders")]
async fn order(ctx: Ctx, user: User, ..) -> .. {
    ctx.app("billing").on_behalf_of(&user).post("/invoices").json(&order).await?;
}

// billing: nothing new
#[endpoint(POST "/invoices")]
async fn invoice(ctx: Ctx, user: User, ..) -> .. { .. user.id() .. }
```

**Billing checks two things,** and both have to be right:

1. **Which app calls:** the cloud's identity, as for every call between apps. Only a `private()` app has that check. An app that is open
   to the internet can't tell who sent a request, so it refuses a user from another app.
2. **For which user:** a token with billing as its audience. Billing's own `.sign_in(..)` checks it like any other.

### The exchange

Orders never forwards the token it got. That one is for orders, and whoever gets it could do everything there in the user's name.
Instead, orders asks the sign-in service for another one. There are two ways, and the deploy crate chooses:

```rust
oidc(issuer).audience("orders-api")
    .exchange(token_exchange("orders", "ORDERS_CLIENT_SECRET").app("billing", "billing-api"))          // RFC 8693

oidc("https://login.microsoftonline.com/<tenant>/v2.0").audience("<client ID of orders>")
    .exchange(entra_on_behalf_of("<client ID of orders>", "ORDERS_CLIENT_SECRET").app("billing", "api://<billing>/.default"))
```

| | RFC 8693 (Keycloak and others) | Entra ID |
|---|---|---|
| `grant_type` | `urn:ietf:params:oauth:grant-type:token-exchange` | `urn:ietf:params:oauth:grant-type:jwt-bearer` |
| The user's token | `subject_token` | `assertion`, with `requested_token_use=on_behalf_of` |
| For whom | `audience`, and `scope` if `.scopes(..)` are set | `scope` |
| Who asks | the client's ID and secret, with HTTP Basic | the same as form fields |

The address comes from the issuer's metadata (`token_endpoint`), under the same rules as the one of its keys. The secret belongs to the
environment, so the app doesn't declare it.

An answer is only used if it is a bearer token, and not the one that was sent. For a service that leaves out the audience it was asked
for, the audience inside is checked too: billing would refuse the token, and the error says why.

**With Entra ID, `sub` is different in every app.** `user.id()` in billing isn't the one in orders. Both can use
`user.claim::<String>("oid")`, which is the same in the whole tenant.

### The header

The token goes into `rondine-user-token`, on every target. `authorization` isn't free everywhere: on Azure with an app registration,
it has the token of the calling app, which App Service checks. Billing takes the header only if it is private. Otherwise the answer is
401, and the log says why. With the header, `authorization` isn't looked at for the user. Payload logs hide it.

### Keeping tokens

Only in memory, per instance, and until a minute before they expire. The key is the user's token (as a hash), the audience and the scopes,
so a token is never used for another user or target, nor for the same user after a new sign-in. At most 1000 are kept.
No error and no log line has a token. From an error of the sign-in service, only its code is used, not its text.

| What happened | The caller gets |
|---|---|
| The sign-in service refuses (`invalid_grant`, `interaction_required`, `invalid_request`), or the user's token has expired | `PreconditionFailed`: the user has to sign in again, or agree |
| It can't be reached, or answers 5xx or 429 | `Unavailable` |
| Wrong client, secret or audience; no exchange set up | `Internal` |

RFC 8693 uses `invalid_request` for a token that is no longer valid, for example because the user signed out. Keycloak sends the same code
if the client may not exchange tokens, or not for that app. So the message names both, and the refusal is in the log.

### `send_later`

Refused with an error for now. The call would wait in a queue, with a token that is stored there and can expire before it is used.

### Locally

- In tests, `called_app(..)` is the check of the app, and the small issuer of the [test users](#test-users) answers the exchange in the
  same way as a real one. `rt.call(..)` is a stranger: a user in the header is refused.
- Between two apps with `rondine start`, the calling one proves with a signature that it runs locally. The key is public, like that of
  the test users, and only a local app accepts it.

### Without the user

Workflows, queues and schedules run when the user is gone. Not built; the options:

| Option | For | Against |
|---|---|---|
| **A refresh token per user,** in an encrypted field (`offline_access`) | Standard, and the user can take it back. The issuer stays in control | The user has to agree once, in the browser. A table of lasting access, which needs care: one renewal at a time, deletion |
| Keep the exchanged token, encrypted | Simple | Only lasts as long as the token, often 5 to 60 minutes. Too short for a workflow |
| The app calls in its own name, and gives the user's ID as data | No token at all. Works for any time | Billing has to trust orders with every user. Must look different from a `User` in the handler |
| The issuer makes a token without the user's (impersonation) | Nothing to store | Orders could be anybody at any time. Few services offer it, and for good reasons seldom turn it on |
| Ask the user again when it is needed | The strongest | The workflow waits for a person |

We would take the first one for work that the user started, and the third, as a type of its own such as `Claimed<UserId>`, for apps
that trust each other anyway.

## Test users

They exist only in `rondine-local`, which no cloud build contains. It is a small issuer of its own: a fixed key, and the
answers to the two requests for its keys. The core treats it like any other one, so there is no switch that could
be on by mistake, and tests run the real checks.

- In tests: `rt.test_token("ada")`, or `rt.test_token_with("ada", json!({ "email": "ada@example.com" }))`.
- With `rondine start`: `curl -X POST localhost:8700/_rondine/test-token -d '{"sub":"ada"}'`.

They are there if the local environment has no `.sign_in(..)`. With one, it uses the real service. A cloud environment
refuses any issuer that isn't `https://`.

The key is public, so anybody can make such tokens. That is harmless, as only a local app accepts them.

## Code

The core gets `rsa`, `p256` and `sha2`, which compile to WebAssembly. `ring` needs a C compiler for that. `rsa` has an open
[advisory](https://rustsec.org/advisories/RUSTSEC-2023-0071) about private keys; the core only has public ones.

## Limits

- **A token works until it expires.** Rondine doesn't ask the issuer whether it was withdrawn. Use short lifetimes.
- **Opaque tokens don't work,** only signed ones (JWT). Some services issue those only if an audience is requested.
- **A token without `aud` is refused.** Some services leave it out of access tokens.
- **Every token has to name its key** (`kid`).
- **One issuer per environment.**
- **With an app registration on Azure,** calls between apps carry Azure's own token in the `Authorization` header. An endpoint that takes
  a `User` answers them with 401, unless they are [on behalf of a user](#on-behalf-of-a-user).

## Tests

`rondine-conformance` checks on every adapter: valid tokens of both algorithms; forged, expired and foreign ones (another issuer,
another audience); `"alg": "none"`; a public key used as an HMAC secret; an unknown key and how often it causes a
reload; a changed key; an issuer that is down. One token also goes through the adapter's own HTTP entrance, with keys
from a real HTTP request.

# Design: user sign-in

**Status:** 2026-12-31, built together with this document. Tested with the emulators only, not with a real OpenID Connect
service or on a real cloud account.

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

**What a user may do is up to the app.** Not in this version: roles, sign-in pages, own accounts, cookies, passing the user
on to other apps.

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
- **Not together with an app registration on Azure.** Calls between apps then carry Azure's own token in the `Authorization` header,
  so an endpoint that takes a `User` answers them with 401. Access by function key, the default, has no such conflict.

## Tests

`rondine-conformance` checks on every adapter: valid tokens of both algorithms; forged, expired and foreign ones (another issuer,
another audience); `"alg": "none"`; a public key used as an HMAC secret; an unknown key and how often it causes a
reload; a changed key; an issuer that is down. One token also goes through the adapter's own HTTP entrance, with keys
from a real HTTP request.

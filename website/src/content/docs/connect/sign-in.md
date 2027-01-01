---
title: Sign-in
description: "Handlers know who is calling, with any OpenID Connect service."
---

An endpoint that takes a `User` knows who is calling:

```rust
#[endpoint(GET "/my/notes")]
async fn my_notes(ctx: Ctx, user: User) -> ApiResult<Json<Page<Note>>> {
    let page = ctx.table::<Note>().query(Note::partition(&user.id().to_owned())).await?;
    Ok(Json(page.map(Doc::into_inner)))
}
```

An OpenID Connect service (Auth0, Entra ID, Keycloak, ...) keeps the accounts and passwords, shows the sign-in page
and issues tokens. Rondine only checks them, the same way on every cloud. The deploy crate names the service for each environment:

```rust
Env::new().sign_in(oidc("https://issuer").audience("shop-api"))
```

- Clients send the token as `Authorization: Bearer <token>`. Without a valid one the answer is 401.
- With `Option<User>`, a request without a token gets `None`. An invalid or expired token is still a 401.
- `user.id()` never changes for a user; `user.claim::<String>("email")` reads what else the token says.
- **What a user may do is up to your app.** Endpoints without a `User` are open to everyone.
- Tokens must be JWTs signed with RS256 or ES256, for exactly this issuer and audience.
- A token works until it expires, even if the user signs out before, so let the service issue short-lived ones.

Without `.sign_in(..)`, a local environment has test users, and `rondine start` hands out their tokens:

```sh
TOKEN=$(curl -X POST localhost:8700/_rondine/test-token -d '{"sub":"ada","email":"ada@example.com"}')
curl localhost:8700/my/notes -H "Authorization: Bearer $TOKEN"
```

The answer is the token and nothing else, as plain text.

In tests, use `RawRequest::get("/my/notes").bearer(&rt.test_token("ada"))`. Test users don't exist in the cloud. The
details are in [`sign-in.md`](https://github.com/aaaristo/rondine/blob/main/docs/design/sign-in.md).

## What is tested

Sign-in was tested with Keycloak. Calls [on behalf of a user](/build/calling-apps/#on-behalf-of-a-user) were tested
on real accounts on all four clouds with Entra ID. There are no roles, sign-in pages, accounts, passwords or session
cookies in Rondine: the OpenID Connect service has the accounts and the pages.

---
title: Calling other apps
description: "One app calls another, also on behalf of a user."
---

One Rondine app can call the endpoints of another. The caller declares it by name:

```rust
App::new("orders").calls("billing")

// wait for the answer
let invoice: Invoice = ctx.app("billing").post("/invoices").json(&order).await?.error_for_status()?.json()?;

// or send it and go on; Rondine retries until billing answers with a success status
ctx.app("billing").post("/invoices").json(&order).send_later().await?;
```

The cloud checks who is calling, so your apps need no shared secret, and the called app can be off the
internet: `Env::new().private()`. By default `billing` is looked up in the environment and target
with the caller's names; the deploy crate can say otherwise:

```rust
Env::new().callee("billing", callee("prod", "aws-main"))            // same account and region
Env::new().callee("billing", callee_url("http://localhost:8701"))   // for `rondine start`
```

- A call sent later can arrive more than once. Its `rondine-call-id` header is the same each time.
  After 5 failed attempts it goes to the dead-letter queue. It can have up to 64 KB.
- An answer to a waiting call can have up to 6 MB, or about 4.5 MB on AWS if it isn't text. Put
  larger files in a bucket and return a presigned link.
- Deploy the called app first. On Azure, Google Cloud and Cloudflare `rondine up` insists on it. In
  [one project](/build/several-apps/) this happens by itself.

**On Azure** a private app asks for a function key. Every caller gets its own, which `rondine up`
creates and keeps in the caller's Key Vault. To replace one, delete it on the called function app
and run `rondine up` for the caller. To use Entra ID identities instead of keys, protect the called
app with an app registration:

```rust
Env::new().private().target(azure::target("azure-eu").app_registration("billing"))
```

`rondine up` looks for a registration with the Application ID URI `api://<tenant ID>/billing` and
creates it if there is none. If you may not create one, an administrator can do it once, with its
enterprise application; or pass the client ID of an existing one. Deploy the callers again after
switching. Such an app accepts about 13 callers, and calls to it can't carry an `authorization`
header of their own.

In tests, `LocalRuntime::builder(orders).called_app("billing", billing_runtime)` connects two apps.

## On behalf of a user

If an endpoint of billing takes a `User`, orders can call it for the user it is working for:

```rust
#[endpoint(POST "/orders")]
async fn order(ctx: Ctx, user: User, Json(order): Json<NewOrder>) -> ApiResult<Created<Invoice>> {
    let res = ctx.app("billing").on_behalf_of(&user).post("/invoices").json(&order).await?;
    Ok(Created(res.error_for_status()?.json()?))
}
```

Billing checks which app calls, and its own `.sign_in(..)` checks for which user. So billing has to be `.private()`. Orders never forwards
the user's token: the sign-in service exchanges it for one that is only for billing. Say how in the deploy crate of orders:

```rust
// OAuth 2.0 Token Exchange (RFC 8693): Keycloak and others
oidc("https://id.acme.com/realms/shop").audience("orders-api")
    .exchange(token_exchange("orders-api", "ORDERS_CLIENT_SECRET").app("billing", "billing-api"))

// Microsoft Entra ID has its own way, and wants a scope instead of the audience
oidc("https://login.microsoftonline.com/<tenant>/v2.0").audience("<client ID of orders>")
    .exchange(entra_on_behalf_of("<client ID of orders>", "ORDERS_CLIENT_SECRET").app("billing", "api://<client ID of billing>/.default"))
```

- Set the client's password with `rondine secret set prod ORDERS_CLIENT_SECRET`. On Azure and Cloudflare this needs the first `rondine up`.
- Keycloak needs version 26.2, "Standard token exchange" turned on for the client of orders, and an audience mapper for billing there.
- With Entra ID, `user.id()` is different in every app. Use `user.claim::<String>("oid")` to recognise a user in both.
- `PreconditionFailed` means that the user has to sign in again.
- It doesn't work with `.send_later()` yet, because the token could expire in the queue.
- Test users work too, in tests and between apps with `rondine start`.

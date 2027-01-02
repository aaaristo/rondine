---
title: Email
description: "Send email from the cloud the app runs in."
---

Add the crate `rondine-email` to send email:

```rust
use rondine_email::prelude::*;

const RECEIPTS: Mailer = Mailer::new("receipts");

App::new("shop").mailers([RECEIPTS])

// in any handler
ctx.email(RECEIPTS)
    .to((&customer.name, &customer.email))
    .subject("Your receipt")
    .text("Thank you for your order.")
    .html("<p>Thank you for your order.</p>")
    .attach(Attachment::new("receipt.pdf", "application/pdf", pdf))
    .send()
    .await?;
```

**Locally nothing is ever sent.** `rondine start` shows the emails at <http://127.0.0.1:8700/_rondine/emails>, and tests read
them with `rt.emails()?`.

Every other environment sets the sender's address, and its cloud decides who sends, without a change to the app:

```rust
Env::new().var("EMAIL_RECEIPTS", "Acme <orders@acme.com>")
```

| Target | Who sends | What it needs |
|---|---|---|
| AWS | Amazon SES | Nothing: the app has its own identity |
| Cloudflare | Cloudflare Email Sending | Nothing: the app has its own binding |
| Azure, Google Cloud, servers, Kubernetes | Cloudflare Email Sending | `.var("EMAIL_CLOUDFLARE_ACCOUNT", "<account id>")` and `.secret("EMAIL_KEY")`, an API token with Email Sending Edit |
| Kubernetes, with a mail server of your own | It, by SMTP | `.var("EMAIL_SMTP", "smtp://shop@mail.acme.com:587")` and `.secret("EMAIL_KEY")`, the password. `smtps://` for port 465 |

Cloudflare's service is a beta, and needs its Workers Paid plan and a domain that uses its DNS.

`rondine preview` looks up the DNS records of the sender's domain, and the sandbox of Amazon SES, and says what a person still has to do. It
never changes them. The
[design](https://github.com/aaaristo/rondine/blob/main/docs/design/email.md) compares the providers.

**Against sending twice:** neither provider takes an ID that would protect against it, and a handler can run more than once. If an email
must not arrive twice, send it in a [workflow step](/build/workflows/) with `.at_most_once()`.

- An email has at most 50 recipients and 5 MB, its files as Base64. Send a link to larger files.
- `.cc(..)`, `.bcc(..)` and `.reply_to(..)` take an address, or a name and an address; only one `.reply_to(..)`. One text is one address, so what a user
  types in can't add a recipient or a header. Escape it yourself in the HTML.
- `Attachment::new("logo.png", "image/png", bytes).inline("logo")` is an image for `<img src="cid:logo">` in the HTML.
- `ErrorKind::Unavailable` means that the email may have been sent or not. Rondine has already repeated the request
  if the provider said that it sent nothing.
- Logs never have a key, an address or contents of an email, even while `.log_payloads_until(..)` is on.
- `Ok` means that the provider took the email, not that it arrived. Bounces are on the provider's page.

Receiving emails, templates and newsletters are not part of it.

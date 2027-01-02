---
title: Email
description: "Send and receive email with the cloud the app runs in."
---

Add the crate `rondine-email` to send email, and to [receive](#receiving) it:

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
| Azure, Google Cloud, servers | Cloudflare Email Sending | `.var("EMAIL_CLOUDFLARE_ACCOUNT", "<account id>")` and `.secret("EMAIL_KEY")`, an API token with Email Sending Edit |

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

## Receiving

An app receives emails with their attachments in a handler. What happens with them is up to the app:

```rust
const SUPPORT: Mailbox = Mailbox::new("support");

#[on_email(SUPPORT)]
async fn ticket(ctx: Ctx, mail: Received) -> Result<()> {
    for file in mail.attachments() {
        ctx.bucket::<Files>().put(format!("{}/{}", mail.id(), file.index()), file.bytes()?).await?;
    }
    let from = mail.from().map_or("", |a| a.email());
    ctx.table::<Ticket>().put(&Ticket { id: mail.id().into(), from: from.into(), text: mail.text().into() }).await?;
    Ok(())
}

App::new("desk").on_email(ticket)
```

Locally, give it an email with `rt.receive(&email, checks)` in tests, or to `rondine start`:

```sh
curl -T mail.eml "localhost:8700/_rondine/emails?to=support@localhost"
```

Every other environment says at which address, or `"none"` if it receives none:

```rust
Env::new().var("MAILBOX_SUPPORT", "support@in.acme.com")
```

| Target | Who receives | What a person does once |
|---|---|---|
| AWS | Amazon SES, in [most Regions](https://docs.aws.amazon.com/general/latest/gr/ses.html) | Verify the domain in SES, and add its MX record |
| Cloudflare | Cloudflare Email Routing | Turn on Email Routing for the domain, and subaddressing for addresses with a `+` |
| Azure, Google Cloud | Cloudflare Email Routing, with a small Worker that `rondine up` creates | The same, and `.cloudflare_account("<account id>")` on the target |

`rondine preview` checks the MX records and the domain, and never changes them. `rondine up` only adds and removes its own rules. An API token of
your own for Cloudflare needs the permission "Email Routing Rules Write" for it.

- **Use a domain of its own,** such as `in.acme.com`. The MX records of `acme.com` would take every address from the company's own mailboxes.
- **Anybody can write anything into an email,** also as the sender. `mail.sender_checked()` says whether it really comes from the domain in
  `from()`. Treat names and contents of files as untrusted.
- An answer to `support+123@in.acme.com` reaches the same mailbox, and `mail.tag()` is `123`.
- Before the app answers by itself, check `mail.is_automatic()`: two programs could write to each other forever.
- The handler can run more than once for an email. `mail.id()` is the same each time.
- An email has at most 25 MiB, its files as Base64, which is about 18 MiB of files. After 5 attempts it goes to the dead-letter queue.
- Rondine deletes the stored emails after 14 days. Keep what the app needs yourself.
- Only one target of an environment can receive for a mailbox. With several, name it with `.var(..)` on that target, and give the others `"none"`.
- An app on Azure or Google Cloud with `.private()` can't receive emails.

Receiving works in tests and in Cloudflare's local simulator, but hasn't been tried with real accounts yet. The
[design](https://github.com/aaaristo/rondine/blob/main/docs/design/receiving-email.md) has the details.

Templates and newsletters are not part of it.

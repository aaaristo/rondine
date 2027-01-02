# Design: receiving email

**Status:** 2027-01-02. Built for all targets, and tested with fakes of the providers' APIs and Cloudflare's local simulator. **No real email has arrived
on a cloud yet** (step 4). The facts about the providers come from the linked pages, read on that day. "To check" marks what they don't say. [Sending](email.md) is built, and this adds to the same crate, `rondine-email`.

## Summary

```rust
const SUPPORT: Mailbox = Mailbox::new("support");

#[on_email(SUPPORT)]
async fn ticket(ctx: Ctx, mail: Received) -> Result<()> {
    let id = ctx.ulid();
    for file in mail.attachments() {
        ctx.bucket::<Files>().put(format!("{id}/{}", file.index()), file.bytes()?).await?;
    }
    ctx.table::<Ticket>().insert(&Ticket { id, from: mail.from().map_or("", |a| a.email()).into(), text: mail.text().into() }).await
}
```

The app says what it receives emails for. The deploy crate says at which address:

```rust
Env::new().var("MAILBOX_SUPPORT", "support@in.acme.com")
```

- **What happens with an email is up to the app.** Rondine delivers it with all its attachments, and says what the provider found out about the sender.
- **Amazon SES** receives on AWS, **Cloudflare Email Routing** everywhere else, as for sending. The app's code names neither.
- **The email goes to a private bucket first.** The handler runs from a queue, with the retries and the dead-letter queue of `#[on_message]`.
- **Locally,** tests and `rondine start` deliver an email without any provider.

## The way of an email

| Target | Until the email is stored | If that fails |
|---|---|---|
| AWS | A [receipt rule](https://docs.aws.amazon.com/ses/latest/dg/receiving-email-concepts.html) of SES writes it to the bucket, then starts the app's function with [the recipients and the results of the checks](https://docs.aws.amazon.com/ses/latest/dg/receiving-email-action-lambda-event.html), which puts a message into the queue | To check: what SES does if the bucket refuses, and how often Lambda repeats |
| Cloudflare | Email Routing calls [`email()`](https://developers.cloudflare.com/email-service/api/route-emails/email-handler/) of the app's Worker, which streams it to the bucket and sends the message | The Worker throws. Cloudflare then answers the sender with a temporary error, and the sender tries again |
| Azure, Google Cloud | The same `email()` in a small generated Worker, like [the front's](custom-domains.md). It asks the app for a presigned link, with a secret header, streams the email straight to the app's bucket, and tells the app | As on Cloudflare |

From the queue on, everything is the same on every target. Only the reference to the stored email is in the message, as an email is far larger than
the 64 KiB of a message.

**Why not hand the email to the app in a request:** the app takes 6 MiB, and an email can have 25 MiB.

## What the handler gets

| | |
|---|---|
| `from()` (none if there isn't exactly one), `reply_to()`, `subject()`, `date()`, `message_id()`, `in_reply_to()`, `header(name)` | What the email says. **Anybody can write anything there** |
| `to()` | The address that this delivery is for, from the SMTP envelope. Also right for a blind copy |
| `tag()` | `123` of `support+123@in.acme.com`, to find the ticket that an answer belongs to |
| `text()`, `html()` | In Unicode. If there is only HTML, `text()` is empty: turning it into text is up to the app |
| `attachments()` | Each with its name, type, `bytes()`, and its `content_id()` if the HTML shows it |
| `sender_checked()` | `Passed`, `Failed` or `Unknown`: the DMARC result, the only one that is about the address in `from()` |
| `spam()`, `virus()` | `Clean`, `Found` or `Unknown`. Only SES [looks for these](https://docs.aws.amazon.com/ses/latest/dg/receiving-email-concepts.html), so it is `Unknown` elsewhere |
| `is_automatic()` | An out-of-office answer, a bounce or a mailing list. An app that answers these can start an endless exchange |
| `problem()` | What couldn't be read, if the email is broken |
| `raw()` | The email as it came, for what the rest doesn't cover |

## Limits

| | Portable | Why |
|---|---|---|
| Size of the whole email, attachments as Base64 | 25 MiB, so about 18 MiB of files | [Cloudflare](https://developers.cloudflare.com/email-service/platform/limits/) refuses more. SES takes [40 MB](https://docs.aws.amazon.com/ses/latest/dg/receiving-email-concepts.html); what is larger than the limit is logged and dropped there |
| Parts of an email, and parts inside parts | 200, and 10 deep | So that a made-up email can't stop the handler |
| Mailboxes per app | 50 | Cloudflare has [200 rules per domain](https://developers.cloudflare.com/email-service/platform/limits/), which apps share |

A Worker has 128 MB of memory. An email of 24 MB with one file of 18 MB passes in Cloudflare's local simulator, which may not enforce that limit.

## Decisions

**One exact address per mailbox.** Everything after a `+` belongs to it too: SES [does that by itself](https://docs.aws.amazon.com/ses/latest/dg/receiving-email-receipt-rules-console-walkthrough.html),
at Cloudflare a person [switches it on](https://developers.cloudflare.com/email-service/configuration/email-routing-addresses/) for the domain. There is no "every address
of a domain", because Cloudflare has that [only for the main domain](https://developers.cloudflare.com/email-service/configuration/subdomains/), not for a subdomain.

**A subdomain is the recommendation,** such as `in.acme.com`. The MX records decide where all email of a domain goes, so receiving at `acme.com` would
take the email from the company's own mailboxes. `preview` looks up the MX records, and says so if they lead elsewhere. It never changes them.

**One target receives.** An MX record leads to one provider, so the deploy check refuses a mailbox that several targets of an environment
have. With several targets, the one that receives is named with `Target::var`, and the others get `"none"`. That value also says that an
environment receives nothing on purpose. There is no default, so nobody forgets it.

**An email can arrive twice,** and the handler can run more than once, like every other. Cloudflare calls the Worker
[once per recipient, and again after a retry](https://developers.cloudflare.com/email-service/api/route-emails/email-handler/). `mail.id()` is the same for the same email at the same mailbox, so an app can
use it as a key. It is made from the contents and the recipient, because a sender can repeat or leave out a `Message-ID`.

**Stored emails are personal data.** The bucket is private, belongs to Rondine, and deletes each email after 14 days, which is as long as a dead-letter queue
needs it. It has no backups of its own, but the storage can keep deleted files for a while: on Azure as long as the app's other files, on Google Cloud for
its default of 7 days. What the app wants to keep, it stores itself. Logs never have addresses, subjects or contents.

**Nothing is filtered silently.** An email that fails its checks still reaches the handler, because what to do about it is up to the app. An email that can't be
parsed arrives too, with only `raw()`, `to()` and what could be read.

**The parser** has to be pure Rust, work in WebAssembly, and never panic. It is
[`mailparse`](https://crates.io/crates/mailparse) 0.20, which needs Rust 1.85. The newest [`mail-parser`](https://crates.io/crates/mail-parser) needs 1.98, and Rondine promises
1.94.1. `mailparse` has no limit for the number of parts, so Rondine splits the parts itself, and uses it for headers, encodings and character sets.

## The clouds

### AWS

- **SES [receives in most regions, but not in all](https://docs.aws.amazon.com/general/latest/gr/ses.html).** `preview` knows the list.
- **Only one set of receipt rules is [active](https://docs.aws.amazon.com/ses/latest/dg/receiving-email-concepts.html) per account and region,** and other apps can use it. Rondine adds its own rule to the active
  set, and never changes or removes another one. Only if no set is active, it creates and activates one. `down` removes only its own rule.
- A rule of somebody else can stop the ones after it, so ours comes first. It stops none.
- A person verifies the domain, as for sending, and adds the MX record `10 inbound-smtp.<region>.amazonaws.com`. `preview` shows both.
- SES may write only to this bucket, and only for this rule: the bucket's policy has the [account and the rule](https://docs.aws.amazon.com/ses/latest/dg/receiving-email-permissions.html) as conditions.

| Who | Permission | For |
|---|---|---|
| Whoever runs `up` | `ses:DescribeActiveReceiptRuleSet`, `ses:CreateReceiptRule`, `ses:UpdateReceiptRule`, `ses:DeleteReceiptRule`; `ses:CreateReceiptRuleSet` and `ses:SetActiveReceiptRuleSet` if none is active | The rule |
| The app | Reading the bucket | The handler |

### Cloudflare, also for Azure and Google Cloud

- A person switches on Email Routing for the domain or [subdomain](https://developers.cloudflare.com/email-service/configuration/subdomains/), for which Cloudflare adds the MX records. The domain has to use
  Cloudflare's DNS. `preview` sees in the public DNS whether it is done.
- Rondine creates one routing rule per mailbox, which leads to the Worker. A rule that leads elsewhere stays, and `up` stops.
- The Worker remembers the addresses, and an app on another cloud the Worker's account, so that `up` and `down` find the rules of a mailbox that
  the code no longer has.
- For Azure and Google Cloud, the Worker refuses an email for good only if the app itself says that it has no such mailbox. Any other answer, also a
  404, is a temporary error. A `.private()` app can't be reached by the Worker, so the deploy check refuses it.
- **Whoever runs `up` needs one more permission,** [Email Routing Rules Write](https://developers.cloudflare.com/api/resources/email_routing/subresources/rules/methods/create/), only for apps with mailboxes. A login with `cf` gets
  it in a token of its own.
- Cloudflare's own `Authentication-Results` is the [first one, from `mx.cloudflare.net`](https://developers.cloudflare.com/email-service/api/route-emails/email-handler/). Any other can come from the sender, and is ignored.
- Receiving costs nothing but the Worker's requests. One more company sees the emails of an app on Azure or Google Cloud.

## Locally

- `rt.receive(&email, checks)` in tests delivers an email to its handler, with attachments and the results of the checks that the test chooses. `rt.receive_raw(to, bytes, checks)` takes a real one.
- `curl -T mail.eml "localhost:8700/_rondine/emails?to=support@localhost"` does the same with `rondine start`. It is never there on a cloud.

## Not in this version

- **Answering in the same conversation,** which needs `In-Reply-To` for sent emails. It is small, and the likely next step.
- **Mailboxes that people read,** with IMAP or a web page.
- **Refusing an email while the sender waits.** Only Cloudflare can do this well.
- **Receiving without an outside service,** for servers and Kubernetes. It belongs to [these targets](server-and-kubernetes.md).

## Steps

1. The crate, the macro, the parser and the local target. Apps can be written and tested from then on.
2. Cloudflare, then AWS, each with `preview` checks and a fake of its API.
3. The generated Worker for Azure and Google Cloud.
4. **Open:** a real email with attachments to each of the four clouds, before it is called ready.

## To test on a real account

- [ ] Cloudflare: the limit of a Worker's memory with an email of 25 MiB, and that the rule works for a subdomain.
- [ ] AWS: what SES does if the bucket refuses, and how often Lambda repeats an event that the app couldn't take.
- [ ] Azure and Google Cloud: that the presigned upload from the Worker works, and the first emails after `up` while the secret is new.
- [ ] That each bucket deletes the emails after 14 days.

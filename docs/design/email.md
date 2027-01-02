# Design: email

**Status:** 2026-12-31. All of it is built, in `rondine-email` and the adapters, except where it says so. On 2027-01-01 an
app on each cloud sent an email that arrived: on AWS through SES, on Azure and Google Cloud through Cloudflare's API, and on
Cloudflare through the binding. The automatic tests use fake servers,
made from the documentation. "To check" marks what the documentation doesn't say.

## Summary

```rust
const RECEIPTS: Mailer = Mailer::new("receipts");

ctx.email(RECEIPTS).to((name, address)).subject("Your receipt").text(text).html(html).attach(pdf).send().await?;
```

The app says what it sends emails for. The deploy crate says from which address:

```rust
Env::new().var("EMAIL_RECEIPTS", "Acme <orders@acme.com>")
```

- **Amazon SES** sends on AWS, and **Cloudflare** on Cloudflare. Both know the app by its own identity, without a key.
- **Cloudflare is also the default for clouds without a service of their own:** Azure, Google Cloud and servers. There it needs a
  Cloudflare API token.
- **Postmark and Resend** are only compared here, as examples of providers with a key. They aren't built.
- **Azure's service isn't built.** Microsoft [switches it off on 2028-09-30](https://learn.microsoft.com/en-us/azure/communication-services/acs-retirement-and-breaking-changes-guide),
  and new customers can't start with it since 2026-10-23.
- **On Kubernetes, your own mail server** can send instead, by SMTP.
- **Google Cloud has no service for this.**

## The providers

### Signing in, and what a person sets up

| | The app signs in with | Before it delivers to everyone |
|---|---|---|
| Amazon SES | Its own identity: a signed request with the [permission](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonsimpleemailservicev2.html) `ses:SendEmail` | Verify the domain with [three CNAME records](https://docs.aws.amazon.com/ses/latest/dg/creating-identities.html), and [ask AWS to leave the sandbox](https://docs.aws.amazon.com/ses/latest/dg/request-production-access.html). Both [once per region](https://docs.aws.amazon.com/ses/latest/dg/regions.html) |
| Azure Communication Services | Its [managed identity](https://learn.microsoft.com/en-us/azure/communication-services/concepts/authentication), or a key | An email resource [connected](https://learn.microsoft.com/en-us/azure/communication-services/quickstarts/email/connect-email-communication-resource) to a communication resource, and [a domain](https://learn.microsoft.com/en-us/azure/communication-services/concepts/email/email-domain-and-sender-authentication) with SPF and DKIM records. A ready-made `azurecomm.net` domain works with very low limits |
| Cloudflare Email Sending (beta) | A [binding](https://developers.cloudflare.com/email-service/api/send-emails/workers-api/) of the Worker. Outside Workers, an [API token](https://developers.cloudflare.com/email-service/api/send-emails/rest-api/) | [Onboard the domain](https://developers.cloudflare.com/email-service/configuration/domains/), for which Cloudflare writes the DNS records, and have the [Workers Paid plan](https://developers.cloudflare.com/email-service/platform/limits/). The free plan only sends to addresses that were verified in the account |
| Postmark | A [server token](https://postmarkapp.com/developer/api/overview) in `X-Postmark-Server-Token` | Add the domain with its DNS records, and [request approval](https://postmarkapp.com/support/article/1084-how-does-the-account-approval-process-work) of the account. Until then it only delivers to your own domains |
| Resend | An [API key](https://resend.com/docs/dashboard/api-keys/introduction) as a bearer token. It can be limited to sending | [Add and verify the domain](https://resend.com/docs/dashboard/domains/introduction). Until then it [only delivers to your own address](https://resend.com/docs/api-reference/errors) |

### Limits and attachments

| | Recipients | Size with files as Base64 | How many emails | Attachments |
|---|---|---|---|---|
| Amazon SES | [50](https://docs.aws.amazon.com/ses/latest/dg/quotas.html) | 40 MB | In the sandbox 200 a day and 1 a second, only to verified addresses. Then what AWS allows | [In the request](https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_Attachment.html), also inline. [Refused by extension](https://docs.aws.amazon.com/ses/latest/dg/attachments.html), such as `.exe` |
| Azure Communication Services | [50](https://learn.microsoft.com/en-us/azure/communication-services/concepts/service-limits) | 10 MB | With an own domain 30 a minute and 100 an hour per subscription at first, more on request | [In the request](https://learn.microsoft.com/en-us/rest/api/communication/email/email/send), also inline. A [list of accepted types](https://learn.microsoft.com/en-us/azure/communication-services/concepts/email/email-attachment-allowed-mime-types) |
| Cloudflare Email Sending | [50](https://developers.cloudflare.com/email-service/platform/limits/) | 25 MiB | A daily quota per account that grows with its reputation | [32 per email](https://developers.cloudflare.com/email-service/api/send-emails/workers-api/), also inline |
| Postmark | [50](https://postmarkapp.com/developer/api/email-api) | [10 MB](https://postmarkapp.com/support/article/1056-what-are-the-attachment-and-email-size-limits), and 5 MB for each text | By plan. Too many requests get a 429 | [Refused by extension](https://postmarkapp.com/developer/user-guide/send-email-with-api/send-a-single-email), such as `exe`. Also inline |
| Resend | [50 in `to`](https://resend.com/docs/api-reference/emails/send-email) | [40 MB](https://resend.com/docs/dashboard/emails/attachments) | [10 requests a second](https://resend.com/docs/api-reference/rate-limit) per team; [free: 100 a day, 3,000 a month](https://resend.com/docs/knowledge-base/account-quotas-and-limits) | [Refused by extension](https://resend.com/docs/knowledge-base/what-attachment-types-are-not-supported). Also inline |

### Sending twice

| | An ID against it |
|---|---|
| Amazon SES | None: [`SendEmail`](https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_SendEmail.html) has no such field |
| Azure Communication Services | The [`Operation-Id`](https://learn.microsoft.com/en-us/rest/api/communication/email/email/send) names the operation. The page doesn't say that a second request with the same one is ignored |
| Cloudflare Email Sending | None in its [API](https://developers.cloudflare.com/email-service/api/send-emails/workers-api/) |
| Postmark | [None](https://postmarkapp.com/support/article/what-is-an-idempotency-key), it says so itself |
| Resend | [`Idempotency-Key`](https://resend.com/docs/dashboard/emails/idempotency-keys), 1 to 256 characters, kept for 24 hours. The same key with other contents is an error |

### Regions

| | |
|---|---|
| Amazon SES | [35 regions](https://docs.aws.amazon.com/general/latest/gr/ses.html), two of them GovCloud. Domain, sandbox and quota are separate in each |
| Azure Communication Services | The resource is global. Data stays in [one of 16 geographies](https://learn.microsoft.com/en-us/azure/communication-services/concepts/privacy), but can be processed elsewhere |
| Cloudflare Email Sending | Its documentation names no regions and no choice of one. To check for apps that must stay in the EU |
| Postmark | [Only the USA](https://postmarkapp.com/eu-privacy): near Chicago, and AWS. No plans for the EU |
| Resend | Sends from [Virginia, Ireland, São Paulo or Tokyo](https://resend.com/docs/dashboard/domains/regions), chosen per domain. The account's data, with the metadata and logs of emails, is always in the USA |

**For an app that must keep its data in the EU,** only SES says so today, on AWS.

### Google Cloud

It has no service for sending an app's emails:

- For virtual machines it [recommends other companies](https://docs.cloud.google.com/compute/docs/tutorials/sending-mail), such as SendGrid,
  Mailgun and Mailjet, and blocks port 25.
- App Engine has an old [Mail API](https://docs.cloud.google.com/appengine/docs/standard/services/mail). It is only for App Engine, and
  Rondine uses Cloud Run.
- Application Integration has a [task that sends an email](https://docs.cloud.google.com/application-integration/docs/configure-send-email-task).
  It is a step in its own workflows, for notifications, and not an API for apps.

These three pages were only read in search results, because the build machine couldn't open them. The other facts here come from the
linked pages themselves, read on 2026-12-31.

## Decisions

**The setting is one variable per mailer,** `EMAIL_<NAME>`, with the sender's address: `Acme <orders@acme.com>`. The target decides who
sends, and the app's code never names a provider:

| Target | Who sends | Signed in with |
|---|---|---|
| AWS | Amazon SES | The app's identity |
| Cloudflare | Cloudflare, by the binding | The app's binding |
| Azure, Google Cloud, servers and Kubernetes | Cloudflare, by its [REST API](https://developers.cloudflare.com/email-service/api/send-emails/rest-api/) | An API token, in the secret `EMAIL_KEY` |
| Kubernetes, with `EMAIL_SMTP` | Your own mail server, by SMTP | A name in that variable, and the password in `EMAIL_KEY` |

**Your own mail server** is for clusters that [can't or may not use a service outside](server-and-kubernetes.md#without-outside-services):
`.var("EMAIL_SMTP", "smtp://shop@mail.acme.com:587")`, or `smtps://` if the server expects TLS from the first byte, as on port 465. The name before the last `@` is for signing in.
Without one there is no sign-in, and no key. Nothing is ever sent without encryption: a server without `STARTTLS` is an error. The adapter
sends it, not `ctx.fetch`, which only speaks HTTP. Everything in this page holds for it too: nothing is repeated once the server has the whole email
and hasn't answered, and its words aren't passed on. `preview` doesn't look up DNS records for it, since a server of one's own
may deliver only inside.

There is nothing else to choose, and the crate has no SDK of anybody. Postmark and Resend were built first and removed again: with
Cloudflare for every cloud without its own service, they were two more companies without a need. The price is that an app outside AWS
whose domain can't use Cloudflare's DNS can't send with this crate.

If nothing is set, the value is `local`, and the deploy check refuses a cloud target: an app must not start to send as somebody
that nobody chose. The check also refuses a wrong address, a missing key and a missing Cloudflare account, before anything is deployed.
It asks for a key only where one is needed, so the same app needs none on AWS and Cloudflare.

**A local target never sends,** whatever the setting is. The emails go to a table of the local database, the newest 1,000 are kept,
and `/_rondine/emails` shows them. The HTML is shown in a sandbox without scripts. Tests read them with `rt.emails()?`.

**The portable limits** are 50 recipients and 5 MiB for texts and files together, files as Base64. The smallest limit of a provider is
10 MB. The rest is a reserve for headers, and for a Worker's memory, which holds the files several times while it sends them.

**One text is one address.** Names are given separately. Addresses, names, subjects and file names with a line break or another
control character are refused, in the one check that every email passes on its way to a provider or to the local page. A
name can't leave its quotes.

**Never in a log:** the key, addresses and contents. Requests to a provider are marked as confidential, so that `log_payloads_until`
leaves them out too, and follow no redirect, which would take the key along. What a provider answers in words is never passed on, because it can repeat an address.

**Repeating.** Neither SES nor Cloudflare takes an ID against sending twice, so the API has none: one that nobody honours would only look safe.
`send()` tries three times at most, and only repeats when the provider said that it sent nothing, such as for too many requests. No
answer, or another error of the server, ends as `Unavailable`, which says that the email may have been sent.

**An app that must not send twice** sends in a workflow step with `.at_most_once()`. That step never runs twice, so in rare
cases the email isn't sent at all, and the workflow is told.

**`preview` and `up` look up what a person still has to do,** and print only what is missing or wrong, with the record to add. They only
read, and nothing that they find stops them. See [what `preview` checks](#what-preview-checks).

**No check in the conformance suite:** the core has no email service that every adapter must offer. Everything goes through `ctx.fetch`, which
the suite covers; for SES the adapter signs the request, and for the binding it hands the request over. The test in local workerd
sends one email through a real binding, which only keeps it there.

## What `preview` checks

Each sending domain once, whatever number of targets and mailers use it; Amazon SES once per account and region. Everything runs at the same
time and ends after 5 seconds. Only SES is asked for one thing after the other, as it takes
[one request per second](https://docs.aws.amazon.com/ses/latest/dg/quotas.html); a 429 is repeated within that time.

| | Records | Missing or wrong |
|---|---|---|
| [Cloudflare](https://developers.cloudflare.com/email-service/configuration/domains/), on every cloud that it sends for | On `cf-bounce.<domain>` three MX records, `route1` to `route3.mx.cloudflare.net`, and one SPF record with `include:_spf.mx.cloudflare.net`. On `cf-bounce._domainkey.<domain>` a DKIM key | A warning. Only Cloudflare knows the key, so any key is fine, and `preview` says where [Cloudflare shows it](https://developers.cloudflare.com/email-service/reference/troubleshooting/) |
| Amazon SES | The CNAME records `<token>._domainkey.<domain>`, which lead to `<token>.<zone>`. [`GetEmailIdentity`](https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_DkimAttributes.html) says the tokens and the zone, which [depends on the region](https://docs.aws.amazon.com/general/latest/gr/ses.html). With [an own key](https://docs.aws.amazon.com/ses/latest/dg/send-email-authentication-dkim-bring-your-own.html), one TXT record instead | A warning. Also if the region is in the sandbox, or AWS paused sending |
| Amazon SES with a [custom MAIL FROM domain](https://docs.aws.amazon.com/ses/latest/dg/mail-from.html) | On that domain exactly one MX record, `10 feedback-smtp.<region>.amazonses.com`, and SPF with `include:amazonses.com` | A warning. Without a custom domain, neither matters |
| DMARC, for both | `_dmarc.<domain>`, then the same for each domain above it, whose policy also covers its subdomains | Only recommended, with `p=none`: a stricter policy can stop emails that other services send for the domain |

- **The name servers of the zone are asked,** found from the root servers down. The computer's resolver can remember for 30 minutes that a
  name doesn't exist. A long answer is read over TCP.
- **"Could not check" is a result of its own.** Without an answer, or without one of the two SES permissions, `preview` says why, and prints the
  general advice. Only an answer that is marked as coming from the zone's own server counts: some networks answer every
  question themselves, and say that nothing exists.
- **The content counts, not that there is an answer,** because a wildcard record answers for every name. Two SPF records on one name are an
  error, and so are two DMARC records.
- **Answers come from strangers:** they have at most 16 KiB, and only printable ASCII characters get out of the DNS client.
- **SES identities:** the domain, then its parents, up to the first verified one: [its settings count](https://docs.aws.amazon.com/ses/latest/dg/creating-identities.html).
  Only if none is verified, the closest one shows what to add. If one can't be read, the rest would be a guess, so that is "could not check". A
  verified address has its own settings. If only the address is verified, the domain doesn't sign, and `preview` says so.
- **To check:** what `GetEmailIdentity` says about DKIM signatures for an address that only inherits them. If it says "off" while the
  domain signs, `preview` says that it can't tell.
- **SES stops looking** for DKIM and MAIL FROM records after 72 hours. `preview` then says to start again, also if the DNS is right by now.
- **A name that doesn't exist** below a zone can be a new part of a domain, or one that nobody registered, as in `acme.co.za`. DNS
  doesn't show which, so `preview` mentions both.
- **Cloudflare adds `p=reject`** when it onboards a domain without a DMARC record. If that record is missing too, `preview` says to add
  one with `p=none` first, if other services send as the domain.
- **Not visible:** the Workers Paid plan and the API token's permission. `preview` still prints these two as a reminder.

## The clouds' own services

### Amazon SES

`POST /v2/email/outbound-emails` in the app's region, signed like the other requests of the adapter.

| Who | Permission | For |
|---|---|---|
| The app | [`ses:SendEmail` and `ses:SendRawEmail`](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonsimpleemailservicev2.html) on the identities and configuration sets of the account in this region, with the [condition](https://docs.aws.amazon.com/ses/latest/dg/control-user-access.html) `ses:FromAddress` equal to the sender's address | Sending, only as this sender |
| Whoever runs `preview` | [`ses:GetAccount`](https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_GetAccount.html) and [`ses:GetEmailIdentity`](https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_GetEmailIdentity.html) | Seeing whether the region is out of the sandbox and the domain is verified |

- The condition is the limit, not the identity: whether the address, its domain or a parent domain counts depends on
  [what is verified](https://docs.aws.amazon.com/ses/latest/dg/creating-identities.html). The role gets this only if the environment uses SES.
- Names with other characters than ASCII are [encoded](https://docs.aws.amazon.com/ses/latest/APIReference/API_SendEmail.html), as SES asks for.
- Rondine doesn't create the domain's identity: its DNS records are a person's work, and it must outlive an environment.
- There is no ID. Only a 429 is repeated.

### Cloudflare Email Sending

A `send_email` binding of the Worker, with `send()`.

| Who | Permission | For |
|---|---|---|
| The app | The binding, with [`allowed_sender_addresses`](https://developers.cloudflare.com/email-service/configuration/send-bindings/) set to the sender's address | Sending, only as this sender |
| Whoever runs `up` | [None more than today](https://developers.cloudflare.com/email-service/configuration/send-bindings/): a token that deploys Workers is enough | Creating the binding |
| Whoever runs `preview` | None: the public DNS shows the records | Seeing whether the domain is onboarded, as a deployment doesn't check it |

- It is a beta, and for transactional emails [only](https://developers.cloudflare.com/email-service/reference/faq/).
- There is no ID: only `E_RATE_LIMIT_EXCEEDED` and `E_EMAIL_SENDING_NOT_READY` are repeated.
- The type of the binding in a Worker's upload is `send_email`, as in [Wrangler](https://github.com/cloudflare/workers-sdk/blob/main/packages/deploy-helpers/src/deploy/helpers/create-worker-upload-form.ts).
- What the binding throws reaches the app only as its code, because its words can repeat an address.

### Cloudflare on the other clouds

`POST /accounts/<account>/email/sending/send` with `ctx.fetch`.

| Who | Permission | For |
|---|---|---|
| The app | An API token with [Email Sending Edit](https://developers.cloudflare.com/fundamentals/api/reference/permissions/), limited to the one account. To check whether it can be limited to one domain or sender | Sending. The token can send as every domain of the account that is set up |

- **The sender's domain [must use Cloudflare's DNS](https://developers.cloudflare.com/email-service/get-started/send-emails/).** That is
  the largest limit of this default.
- It needs a Cloudflare account with the Workers Paid plan, also for an app that runs nothing on Cloudflare. `preview` says both.
- The variable `EMAIL_CLOUDFLARE_ACCOUNT` names the account. It is part of the address, so only 32 hexadecimal digits are allowed.
- There is no ID. Only a 429 and `10206`, "no email was sent", are repeated.
- One more company sees the emails.

### Azure Communication Services: not built

Microsoft [ends it on 2028-09-30](https://learn.microsoft.com/en-us/azure/communication-services/acs-retirement-and-breaking-changes-guide). Until then it only gets security and critical
fixes, and customers without an older resource can't start. Microsoft's own replacements need Microsoft 365, and one of them only sends inside
the organisation. For completeness, it would need this:

| Who | Permission | For |
|---|---|---|
| The app | The role [Communication and Email Service Owner](https://learn.microsoft.com/en-us/azure/communication-services/quickstarts/email/send-email-smtp/smtp-authentication) on the communication resource. It allows far more than sending. A smaller own role has `Microsoft.Communication/CommunicationServices/Read`, `CommunicationServices/Write` and `EmailServices/write` | Sending. The page describes SMTP; to check for the HTTP API |
| Whoever runs `preview` | [`Microsoft.Communication/EmailServices/Domains/read`](https://learn.microsoft.com/en-us/azure/role-based-access-control/permissions/integration) | Seeing whether the domain is verified |

**Not in this version:** receiving emails, templates and newsletters.

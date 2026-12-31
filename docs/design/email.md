# Design: email

**Status:** 2026-12-31. The API, the local page, the test support, Postmark and Resend are built, in `rondine-email`. The clouds'
own services are a proposal, and nothing of them is built. "To check" marks what the documentation doesn't say.

## Summary

```rust
const RECEIPTS: Mailer = Mailer::new("receipts").key("EMAIL_KEY");

ctx.email(RECEIPTS).to((name, address)).subject("Your receipt").text(text).html(html).attach(pdf).id("receipt-17").send().await?;
```

The app says what it sends emails for. The deploy crate says who sends them, and from which address:

```rust
Env::new().var("EMAIL_RECEIPTS", "postmark:Acme <orders@acme.com>").secret("EMAIL_KEY")
```

- **Postmark and Resend** work on every cloud, with a key.
- **Amazon SES and Cloudflare** should come next, without a key on their own cloud.
- **Cloudflare is also the default for clouds without a service of their own:** Azure, Google Cloud and servers. There it needs a
  Cloudflare API token.
- **Azure's service shouldn't be built.** Microsoft [switches it off on 2028-09-30](https://learn.microsoft.com/en-us/azure/communication-services/acs-retirement-and-breaking-changes-guide),
  and new customers can't start with it since 2026-10-23.
- **Google Cloud has no service for this.** Apps there and on Azure use Cloudflare, or another provider with a key.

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

**Neither provider with a key stores its data in the EU.** An app that needs that has only SES today, on AWS.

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

**The setting is one variable per mailer,** `EMAIL_<NAME>`, with the provider and the sender's address. Its default is `local`. The
deploy check refuses `local` on a cloud, an unknown provider and a missing key, before anything is deployed.

**A local target never sends,** whatever the setting is. The emails go to a table of the local database, the newest 1,000 are kept,
and `/_rondine/emails` shows them. The HTML is shown in a sandbox without scripts. Tests read them with `rt.emails()?`.

**The portable limits** are 50 recipients and 5 MiB for texts and files together, files as Base64. The smallest limit of a provider is
10 MB. The rest is a reserve for headers, and for a Worker's memory, which holds the files several times while it sends them.

**One text is one address.** Names are given separately. Addresses, names, subjects and file names with a line break or another
control character are refused, in the one check that every email passes on its way to a provider or to the local page. A
name can't leave its quotes.

**Never in a log:** the key, addresses and contents. Requests to a provider are marked as confidential, so that `log_payloads_until`
leaves them out too, and follow no redirect, which would take the key along. What a provider answers in words is never passed on, because it can repeat an address.

**Repeating.** `send()` tries three times at most, and only repeats what can't send an email twice:

| | Resend | Postmark |
|---|---|---|
| Too many requests, or down for maintenance | Again | Again |
| No answer, or another error of the server | Again, with the same ID | Not again: `Unavailable` says that it may have been sent |

Without an ID of the app, Rondine makes one, but it only covers these attempts. **An app that must not send twice** gives an
ID with `.id(..)`. Where the provider has none, it sends in a workflow step with `.at_most_once()`. That step never runs twice, so in rare
cases the email isn't sent at all, and the workflow is told.

**`preview` and `up` say what a person has to do.** They can't see whether it is done, because the key stays in the cloud's
secret store.

**No check in the conformance suite:** the core has no email service that every adapter must offer. Providers with a key only use `ctx.fetch`,
which the suite already covers.

## Next: the clouds' own services

The setting would be `cloud:Acme <orders@acme.com>`. The app's code doesn't change. Who sends depends on the target:

| Target | Who sends | Signed in with |
|---|---|---|
| AWS | Amazon SES | The app's identity |
| Cloudflare | Cloudflare, by the binding | The app's binding |
| Azure, Google Cloud, servers and Kubernetes | Cloudflare, by its [REST API](https://developers.cloudflare.com/email-service/api/send-emails/rest-api/) | An API token, in the secret of `.key(..)` |

`cloud:` is still written down for each environment. If nothing is set, the deploy check refuses a cloud target as it does now: an app must not
start to send through a company that nobody chose.

It needs a method in `Platform`, because a Cloudflare binding can't be reached with `ctx.fetch`. Then it also gets checks in
the conformance suite, against a fake server.

### Amazon SES

`POST /v2/email/outbound-emails` in the app's region, signed like the other requests of the adapter.

| Who | Permission | For |
|---|---|---|
| The app | [`ses:SendEmail`](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonsimpleemailservicev2.html) on `arn:aws:ses:<region>:<account>:identity/<domain>`, with the [condition](https://docs.aws.amazon.com/ses/latest/dg/control-user-access.html) `ses:FromAddress` equal to the sender's address | Sending, only as this sender |
| Whoever runs `preview` | [`ses:GetAccount`](https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_GetAccount.html) and [`ses:GetEmailIdentity`](https://docs.aws.amazon.com/ses/latest/APIReference-V2/API_GetEmailIdentity.html) | Seeing whether the region is out of the sandbox and the domain is verified |

- `preview` can say exactly what is missing here, per region, instead of a general list.
- Rondine doesn't create the domain's identity: its DNS records are a person's work, and it must outlive an environment.
- To check: whether attachments and a configuration set need another permission, such as `ses:SendRawEmail`.
- There is no ID, so it behaves like Postmark: only a 429 is repeated.

### Cloudflare Email Sending

A `send_email` binding of the Worker, with `send()`.

| Who | Permission | For |
|---|---|---|
| The app | The binding, with [`allowed_sender_addresses`](https://developers.cloudflare.com/email-service/configuration/send-bindings/) set to the sender's address | Sending, only as this sender |
| Whoever runs `up` | [None more than today](https://developers.cloudflare.com/email-service/configuration/send-bindings/): a token that deploys Workers is enough | Creating the binding |
| Whoever runs `preview` | [Email Sending Read](https://developers.cloudflare.com/fundamentals/api/reference/permissions/) | Seeing whether the domain is onboarded, as a deployment doesn't check it |

- It is a beta, and for transactional emails [only](https://developers.cloudflare.com/email-service/reference/faq/).
- There is no ID: only `E_RATE_LIMIT_EXCEEDED` is repeated.
- To check: which API call answers whether a domain is ready, and the binding's name in the upload of a Worker.

### Cloudflare on the other clouds

`POST /accounts/<account>/email/sending/send` with `ctx.fetch`, built like Postmark and Resend. It could therefore come before the
other two.

| Who | Permission | For |
|---|---|---|
| The app | An API token with [Email Sending Edit](https://developers.cloudflare.com/fundamentals/api/reference/permissions/), limited to the one account. To check whether it can be limited to one domain or sender | Sending. The token can send as every domain of the account that is set up |

- **The sender's domain [must use Cloudflare's DNS](https://developers.cloudflare.com/email-service/get-started/send-emails/).** An app whose domain
  can't move there uses Postmark or Resend.
- It needs a Cloudflare account with the Workers Paid plan, also for an app that runs nothing on Cloudflare. `preview` says both.
- Besides the token, the environment has to name the Cloudflare account. The setting for that is open.
- The deploy check asks for the token on these targets only. On AWS and Cloudflare the same mailer needs none.
- There is no ID, so it behaves like Postmark. Only a 429 and `10206`, "no email was sent", are repeated.
- One more company sees the emails.

### Azure Communication Services: better not

Microsoft [ends it on 2028-09-30](https://learn.microsoft.com/en-us/azure/communication-services/acs-retirement-and-breaking-changes-guide). Until then it only gets security and critical
fixes, and customers without an older resource can't start. Microsoft's own replacements need Microsoft 365, and one of them only sends inside
the organisation. For completeness, it would need this:

| Who | Permission | For |
|---|---|---|
| The app | The role [Communication and Email Service Owner](https://learn.microsoft.com/en-us/azure/communication-services/quickstarts/email/send-email-smtp/smtp-authentication) on the communication resource. It allows far more than sending. A smaller own role has `Microsoft.Communication/CommunicationServices/Read`, `CommunicationServices/Write` and `EmailServices/write` | Sending. The page describes SMTP; to check for the HTTP API |
| Whoever runs `preview` | [`Microsoft.Communication/EmailServices/Domains/read`](https://learn.microsoft.com/en-us/azure/role-based-access-control/permissions/integration) | Seeing whether the domain is verified |

**Not in this version:** receiving emails, templates and newsletters.

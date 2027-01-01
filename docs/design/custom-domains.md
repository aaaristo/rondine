# Design: custom domains

**Status:** 2026-12-31. The parts under [What is built](#what-is-built) exist and are tested against fake APIs and
local runtimes. Azure, Google Cloud and Cloudflare ran on real accounts on 2027-01-01. AWS has not: [what is open](#to-test-on-a-real-account) is below.

## Summary

A target gets its own domain with one line:

```rust
aws::target("aws").account("…").region("eu-west-1").domain("app.example.com")
azure::target("azure").subscription("…").region("westeurope").domain("app.example.com").behind_cloudflare()
```

- **`.domain(..)`** uses what the cloud itself offers: CloudFront on AWS, a hostname and managed certificate on Azure, a
  domain mapping on Google Cloud, a Custom Domain on Cloudflare.
- **`.behind_cloudflare()`** is opt-in, for Azure and Google Cloud. Rondine generates a small Worker that has the domain
  and forwards to the app.
- **Where a CDN is in front** (AWS, `.behind_cloudflare()`), it adds a secret header, and the app refuses requests
  without it.
- **The CDN follows `cache-control`.** API answers are never cached unless the app says so.
- **`rondine preview` prints the DNS records.** Rondine changes DNS only in a zone of the same account.

One question stays open: [Google Cloud in production](#open-google-cloud-in-production).

Not included: buying domains, WAF rules, and one domain across several clouds.

## What each cloud gets

| Target | In front of the app | CDN | Secret header | Fixed cost per month |
|---|---|---|---|---|
| AWS | CloudFront, ACM certificate | Yes | Yes | None |
| Azure | Nothing: the hostname is on the function app | No | No | None |
| Azure, `.behind_cloudflare()` | Generated Worker on a Custom Domain | Yes | Yes | $0 or $5 |
| Google Cloud | Cloud Run domain mapping (preview, not for production) | No | No | None |
| Google Cloud, `.behind_cloudflare()` | Generated Worker on a Custom Domain | Yes | Yes | $0 or $5 |
| Cloudflare | Nothing: the app's Worker has the Custom Domain | Yes, Workers Cache | Not needed | None |

Without a CDN, `cache-control` still works in browsers.

### AWS

1. An ACM certificate in `us-east-1`, [where CloudFront needs it](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/cnames-and-https-requirements.html),
   validated by DNS.
2. A CloudFront distribution whose origin is the function URL.
3. DNS records, in Route 53 if the zone is in the same account.

| Setting | Value | Why |
|---|---|---|
| Origin request policy | [`AllViewerExceptHostHeader`](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/using-managed-origin-request-policies.html) | A function URL only accepts its own `Host` |
| Origin headers | The secret, and `x-forwarded-host` with the domain | CloudFront [overwrites](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/add-origin-custom-headers.html) what a client sends |
| Cache policy | Own, shared by all Rondine apps of the account | See below |
| Error caching | 0 seconds for every status | Otherwise CloudFront [caches errors for 10 seconds](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/custom-error-pages-expiration.html), most of them even with `no-store` |
| Response timeout | [120 seconds](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/cloudfront-limits.html), the most without a quota increase | It limits the wait for the first byte and between two packets |
| Response completion timeout | Not set | [CloudFront then sets no maximum](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/DownloadDistValuesOrigin.html) |

**A limit that is new for the app:** an endpoint with a `timeout` above 120 seconds can't use all of it on AWS with a
domain. `preview` says so.

**The cache policy** has a default of 0 seconds, so nothing is cached without a header. Its key is the path, the query,
`Authorization` and `Origin`. The managed policy `UseOriginCacheControlHeaders-QueryStrings` is close, but leaves out
`Authorization`: an app that sends `max-age` on an answer for one signed-in user would then give it to everyone. An
account can have [20 own policies](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/cloudfront-limits.html),
so all apps share one.

**Why not Origin Access Control instead of a header?** It needs IAM authentication on the function URL, and then
[clients must send a hash of the body](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/private-content-restricting-access-to-lambda.html)
with every POST and PUT. Browsers don't.

### Azure

The function app gets the hostname, and App Service issues a free certificate.
[Flex Consumption supports managed certificates](https://learn.microsoft.com/en-us/azure/azure-functions/flex-consumption-plan)
as "site-scoped" ones. Four limits follow from [that page](https://learn.microsoft.com/en-us/azure/azure-functions/flex-consumption-how-to#configure-site-scoped-certificates)
and [the one on certificates](https://learn.microsoft.com/en-us/azure/app-service/configure-ssl-certificate):

- An app created before the feature existed can't use it. It needs a new function app, or `.behind_cloudflare()`.
- The CNAME must point directly to the function app. A proxied Cloudflare record blocks the certificate.
- At most three certificates per app.
- For the top of a zone (`example.com`), Azure needs an A record, and it isn't clear that Flex allows it. Rondine only
  sets up subdomains.

The order is: DNS records, hostname, certificate, then the hostname again with the certificate.

Azure documents no example of a *managed* certificate made through its API on Flex, only through the portal. This is the
least certain part of the design.

### Google Cloud

A [Cloud Run domain mapping](https://docs.cloud.google.com/run/docs/mapping-custom-domains). It costs nothing extra, but
Google calls it a preview, "not production-ready", because of latency. It exists in
[some regions only](https://docs.cloud.google.com/run/docs/mapping-custom-domains), and the domain must first be verified
in a browser with `gcloud domains verify example.com`.

For production, see [the open question](#open-google-cloud-in-production). Until it is decided, a production environment
on Google Cloud with `.domain(..)` but without `.behind_cloudflare()` is an error.

### Cloudflare

The app's Worker gets a [Custom Domain](https://developers.cloudflare.com/workers/configuration/routing/custom-domains/).
Cloudflare makes the DNS record and the certificate. The zone must be active and in the same account.

[Workers Cache](https://developers.cloudflare.com/workers/cache/) is turned on, which puts a cache in front of the Worker.

## `.behind_cloudflare()`

```mermaid
flowchart LR
  V[Visitor] -->|app.example.com| C[Workers Cache]
  C -->|not cached| W[Generated Worker]
  W -->|secret header| A[run.app or azurewebsites.net]
  X[Anyone else] -->|no header: 403| A
```

The Worker:

- sends method, path, query, headers and body to the app's own address, and streams both ways;
- replaces the secret header and `x-forwarded-host`, whatever the client sent;
- doesn't follow redirects. Following one could [send the secret to another website](https://developers.cloudflare.com/workers/runtime-apis/fetch/);
- calls the app without a second cache, so that Workers Cache is the only one;
- adds `cache-control: no-store` to an answer without that header, for apps built with an older Rondine;
- answers 404 for `/_rondine/…`, which only the clouds themselves and the `rondine` command use. One address passes:
  `/_rondine/front`, where the app says whether the secret header is right;
- sends visitors from HTTP to HTTPS.

**Which account?** The one that has the zone. Rondine finds it with the Cloudflare login. A login with `cf` creates its
token for one account and so must know it: `.cloudflare_account("…")`. That also makes Rondine refuse any other account.

**Why a Worker, and not only a proxied DNS record?** Both clouds choose the app by the `Host` header, and
[changing it](https://developers.cloudflare.com/rules/origin-rules/) needs Cloudflare's Enterprise plan.

## The secret header

- **Name and value:** `x-rondine-front`, with 32 random bytes.
- **Where it is kept:** `rondine up` creates it once per target, as the secret `RONDINE_FRONT_SECRET` in the target's own
  secret store. CloudFront or the Worker gets a copy. `preview` and logs never show it. Someone who may read the
  distribution's settings in the AWS account can see it.
- **The check:** in the core, the same on every cloud, in constant time. The app never sees the header.
- **Without it:** 403. If the app can't read its own secret, it answers 503: it never lets requests in because of an error.
- **When it starts:** only once the domain works. `up` asks the app through the domain whether the secret is right, and
  then deploys it again with the check on. Until then, for example while a certificate waits for a DNS record, the app
  stays reachable at the cloud's address.
- **When it ends:** if the domain is changed or removed, `up` first turns the check off, then removes the old front. After
  an error in between, the next `up` goes on from there.

These don't need the header, because the cloud or a token already proves who they are: queues, schedules, changes and
uploads, the pieces of a fan-out, and `rondine` commands. On AWS and Cloudflare, calls from other Rondine apps don't
either.

**Limit:** on Azure and Google Cloud, calls from other Rondine apps go to the cloud's address and are refused. The caller
uses the domain instead: `.callee("billing", callee_url("https://billing.example.com"))`. The called app is public anyway.

**Changing the secret** needs a time in which the app accepts both the old and the new one. That isn't designed yet.

## Caching

The rule is one line in the core: **an answer without `cache-control` gets `cache-control: no-store`.** It holds on every
target, with or without a domain.

It is needed because the CDNs disagree about answers without the header. CloudFront's policy above doesn't cache them.
[Workers Cache keeps them for two hours](https://developers.cloudflare.com/workers/cache/configuration/).

| Answer | Header | What the CDN does |
|---|---|---|
| Static file with a hash in its name | `public, max-age=31536000, immutable` | Keeps it |
| Other static file | `no-cache` | Asks the app each time; the app can answer 304 |
| API answer | `no-store` | Nothing |
| API answer, app sets a header | What the app says | Follows it |
| Stream of events | `no-store`; it was `no-cache` | Nothing |

What an app must know when it sets a header itself:

- Cookies are not part of the key. An answer that depends on a cookie needs `private`.
- `Vary` is followed on Cloudflare. On AWS only `Authorization`, `Origin` and `Accept-Encoding` make a difference.
- A new version of the app doesn't empty the cache. Use short times, or names with a hash.

## Streams of 14 minutes

Rondine ends a stream after 14 minutes and sends a sign of life every 15 seconds, so what matters is the limit on
*silence*, not the total:

| In front | Limit on silence | Limit in total |
|---|---|---|
| CloudFront | [120 s](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/cloudfront-limits.html), as set here | [None](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/DownloadDistValuesOrigin.html) |
| Worker | [125 s](https://developers.cloudflare.com/fundamentals/reference/connection-limits/), maybe not for Workers | [None while the client is connected](https://developers.cloudflare.com/workers/platform/limits/) |
| Azure | [230 s](https://learn.microsoft.com/en-us/azure/azure-functions/functions-scale) | None found |
| Google Cloud, mapping | None found | [Cloud Run's timeout](https://docs.cloud.google.com/run/docs/configuring/request-timeout), which Rondine sets to 15 minutes |
| Google Cloud, load balancer | None found | [60 minutes](https://docs.cloud.google.com/load-balancing/docs/negs/serverless-neg-concepts) |

- Raw streams (`Body::stream`) get no sign of life from Rondine. One that is silent for two minutes can be cut.
- An update of the platform can cut a stream too: Azure gives running requests
  [10 minutes](https://learn.microsoft.com/en-us/azure/azure-functions/functions-scale), Cloudflare
  [20](https://developers.cloudflare.com/workers/platform/limits/). Clients must reconnect, as today.

## DNS

`rondine preview` prints what is needed, and `up` prints it again:

```
  dns records for app.example.com:
    CNAME  _3f2a….app.example.com    _9c1b….acm-validations.aws    proves that the domain is yours    add it
    CNAME  app.example.com           d111abc.cloudfront.net        sends visitors to the app          add it
```

A value that doesn't exist yet is shown as "known after `rondine up`".

Rules:

1. **Only in the same account.** Route 53 in the target's AWS account, Azure DNS in its subscription, Cloud DNS in its
   project. With Cloudflare, the zone is always in the same account, or it doesn't work at all.
2. **Never overwrite.** If the name already has another record, Rondine changes nothing and says so.
3. **`down` removes only a record that still points to this app.**
4. **Otherwise, print.** `up` does what it can, prints the records and ends. After adding them, run `up` again.

Changing a domain removes the old one first, so the app is only reachable at the cloud's address for some minutes.

So a domain with DNS elsewhere takes two or three runs of `up`. Waiting inside `up` is no option: DNS can take hours, and
[ACM up to 72](https://docs.aws.amazon.com/acm/latest/userguide/dns-validation.html).

There is no state file, as before: names, tags and labels say what is Rondine's. The app itself carries its domain as
the variable `RONDINE_DOMAIN`, so when `.domain(..)` is removed or changed, the next `up` removes the old setup.

## Prices

In US dollars, on 2026-12-31. This environment couldn't open the price pages of AWS and Azure, so the values marked * come
from search results of the official pages. Check them before relying on them.

| Part | Price |
|---|---|
| CloudFront | [1 TB and 10 million requests a month free*, then from $0.085 per GB*](https://aws.amazon.com/cloudfront/pricing/) |
| ACM certificate | [Free*](https://aws.amazon.com/certificate-manager/pricing/) |
| Route 53 zone | [$0.50 a month*](https://aws.amazon.com/route53/pricing/) |
| Azure managed certificate | [Free](https://learn.microsoft.com/en-us/azure/app-service/configure-ssl-certificate) |
| Azure traffic out | [100 GB a month free*, then from $0.087 per GB*](https://azure.microsoft.com/en-us/pricing/details/bandwidth/) |
| Google load balancer | [$0.025 an hour, about $18 a month, plus $0.008 per GB each way](https://cloud.google.com/load-balancing/pricing) |
| Google Cloud CDN | [From $0.08 per GB, plus $0.0075 per 10,000 requests](https://cloud.google.com/cdn/pricing) |
| Google traffic out | [From $0.12 per GB](https://cloud.google.com/vpc/network-pricing) |
| Cloudflare Workers | [Free up to 100,000 requests a day. Then $5 a month with 10 million requests, $0.30 per further million](https://developers.cloudflare.com/workers/platform/pricing/) |

- An answer from Workers Cache still counts as a request. Traffic out of Cloudflare is free.
- With `.behind_cloudflare()`, the traffic from Azure or Google to Cloudflare costs the cloud's normal price.
- On Cloudflare's Free plan, the app stops answering after 100,000 requests in a day.
- CloudFront also has [flat-rate plans](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/flat-rate-pricing-plan.html).
  They require a WAF, and own cache policies only from the Business plan, so Rondine uses pay-as-you-go.
- Azure Front Door was not chosen: [from $35 a month](https://learn.microsoft.com/en-us/azure/frontdoor/understanding-pricing).

## Open: Google Cloud in production

**Must one choose between a load balancer and Cloudflare?** Not decided. What is known:

| | Load balancer | `.behind_cloudflare()` | Domain mapping |
|---|---|---|---|
| Ready for production | Yes | Yes | [No, says Google](https://docs.cloud.google.com/run/docs/mapping-custom-domains) |
| Fixed cost | [About $18 a month](https://cloud.google.com/load-balancing/pricing) | $0 or $5 a month | None |
| Second provider | No | Yes | No |
| CDN | [Cloud CDN](https://cloud.google.com/cdn/pricing), optional | Included | No |
| Closes the direct address | [In the platform](https://docs.cloud.google.com/run/docs/securing/ingress) | By the secret header | No |
| Work in Rondine | Seven or more kinds of resources | Built | Built |

Firebase Hosting is no third way: it ends requests [after 60 seconds](https://firebase.google.com/docs/hosting/cloud-run).

Questions to answer first:

- Should Rondine offer the load balancer at all, for example as `.load_balancer()`?
- If so, may production have no default, so that one must choose? Or is one of the two the default?
- Or should the mapping be allowed in production, with a warning?

Until then the code refuses the combination, because an error is easier to take back than a default.

## What is built

| Part | Tested by |
|---|---|
| `.domain`, `.behind_cloudflare`, `.cloudflare_account`, and their checks | Unit tests of the deploy crate |
| The check of the secret header | Tests with the request handling of AWS, Azure and Google Cloud |
| `no-store` | The conformance suite, which every adapter runs |
| CloudFront, ACM and Route 53 | Fake AWS APIs |
| Azure hostname, certificate and Azure DNS | A fake Azure API |
| Domain mapping and Cloud DNS | A fake Google API |
| Custom Domain, and the generated Worker's setup | A fake Cloudflare API |
| The generated Worker itself | Local `workerd` |
| The order of `up`, also after an error at any step; DNS records in `preview` | Unit tests of the CLI |

A fake API only shows that Rondine sends what this document says. It doesn't show that the cloud accepts it.

The commands themselves (`preview`, `up`, `down`) have not run from start to end with a domain, not even against fakes.

Not built: the load balancer on Google Cloud, changing the secret, the top of a zone on Azure, and several domains per
target.

## To test on a real account

**AWS**

- [x] A stream of 14 minutes through CloudFront: all events arrived.
- [x] Which `Host` the function URL gets with these two policies: its own. The domain is in `x-forwarded-host`, which a
  visitor can't change.
- [x] `Authorization` arrives on GET requests.
- [x] Errors 500 to 504 are not cached.
- [x] An endpoint that takes more than 30 and less than 120 seconds: 40 and 100 seconds worked.
- [x] `up` with DNS elsewhere, from start to end. The certificate was issued 45 seconds after its DNS record was there.
- [ ] `up` with a zone in Route 53.
- [x] Updating a distribution: CloudFront wants all settings back, also those that a new one may leave out.
- [x] `down`: turning off and deleting a distribution took a few minutes, and nothing was left. This works with `aws login`.
- [x] Credentials from `aws login` can't request a certificate: ACM answers "Caller is not authorized to perform action in KMS",
  in every Region and also for an administrator. [Others saw it too](https://github.com/hashicorp/terraform-provider-aws/issues/52055).
  With a role that was assumed from the same sign-in it works.
- [ ] Which permissions the deploying role needs.

**Azure**

- [x] A managed certificate through the API on Flex Consumption: works. The whole `up` took 6½ minutes.
- [ ] Whether `siteScopedCertificatesEnabled` works for a new app, and what happens to an existing one.
- [x] What Azure answers when the DNS records are missing: it refuses the hostname. `up` prints the records and says to run it again.
- [ ] The renewal of the certificate.
- [ ] The top of a zone.
- [x] A stream of 14 minutes, directly and through the Worker.
- [x] Behind the Worker the app doesn't see its domain or the visitor's address: Azure replaces `x-forwarded-host` with its
  own name and `x-forwarded-for` with one address.

**Google Cloud**

- [x] A domain mapping for a service that was created with version 2 of the API: Google accepts it.
- [x] A stream of 14 minutes, through a mapping and through the Worker.
- [x] How long the certificate of a mapping takes: 56 minutes. Google's check of the domain failed at first and is repeated
  about every 15 minutes.
- [x] Without a CDN in front, an `x-forwarded-host` that the visitor made up reaches the app. Rondine doesn't use it.
- [x] `up` and `down` behind the Worker: 4 minutes and 35 seconds.
- [ ] What the API answers for a domain that isn't verified.
- [ ] Whether a service account can be a verified owner, for CI.

**Cloudflare**

- [ ] The Custom Domain API with the body that Rondine sends, and its answer when the name already has a DNS record.
- [ ] Whether `Workers Scripts Write` and `Zone Read` are enough, also for the temporary token of a `cf` login.
- [x] Workers Cache with `no-store`, `no-cache`, `max-age` and a 304 from the app: as the app says. An answer to a request
  with `Authorization` is only kept if it says `public`, `s-maxage` or `must-revalidate`, which is
  [the rule of HTTP](https://developers.cloudflare.com/workers/cache/configuration/). On AWS `Authorization` is part of the key.
- [x] A stream of 14 minutes, also during a new deploy, which doesn't interrupt it. In a stream that was quiet for more than
  15 seconds, events came up to 15 seconds late; that is fixed.
- [ ] A raw stream, without keep-alive comments, with a silence of more than 125 seconds.
- [ ] CPU time of a long stream on the Free plan, which allows 10 ms.
- [x] How long the certificate takes: two to four minutes.
- [x] How long an answer may take to start: about 100 seconds, not the documented 125. At 100 seconds some answers arrived and
  others became Cloudflare's error 524; 97 seconds worked. It is the same behind the Worker, for an app on Cloudflare
  itself, and at `workers.dev`.
- [x] Errors: a 502 or 504 from the app behind the Worker is replaced by a page of Cloudflare. 500 and 503 arrive.

**All**

- [x] What the app sees as the visitor's address in `x-forwarded-for`: on Cloudflare, also behind the Worker, an address that
  the visitor made up comes first and the real one after it. Don't trust the first entry. On AWS the app then gets **only**
  the made-up address, and not the real one.
- [x] Removing `.domain(..)` on Azure, and changing it on Cloudflare: the old name stops, the new one took 3 minutes.
- [ ] The same on Google Cloud and AWS.
- [ ] How long it takes until the domain works. `up` asks for 5 minutes, then says to run it again.

## Sources that couldn't be opened

The network of the environment where this was written blocks `docs.cloud.google.com`, `firebase.google.com`,
`aws.amazon.com` and `azure.microsoft.com`. What this document says about those pages comes from search results that quote
them. Google's price pages on `cloud.google.com`, and all pages of `docs.aws.amazon.com`, `learn.microsoft.com` and
`developers.cloudflare.com`, were read directly.

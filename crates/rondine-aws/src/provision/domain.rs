//! The app's own domain: a certificate (ACM), CloudFront in front of the function URL, and the DNS records in
//! Route 53 if the zone is in this account. See `docs/design/custom-domains.md`.

use super::function::{function_info, function_url};
use super::spec::{fit, Names, TargetSpec};
use super::target::{check_owner, identity, step, tags_of, Change, Clients, Step};
use super::{build, err};
use aws_sdk_acm::types::{CertificateStatus, ValidationMethod};
use aws_sdk_cloudfront::error::ProvideErrorMetadata;
use aws_sdk_cloudfront::types as cf;
use aws_sdk_route53::types as r53;
use rondine::front::{bare, zone_of, zones, Deployed, Progress, Record, RecordState, HEADER, PROVES, SENDS};
use rondine::{Error, Result};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// The cache policy that every Rondine app of an account shares: an account can only have 20.
const CACHE_POLICY: &str = "rondine-front";
/// Amazon's `AllViewerExceptHostHeader`: a function URL only accepts its own host.
const ORIGIN_REQUEST_POLICY: &str = "b689b0a8-53d0-40ab-baf2-68738e2966ac";
/// The hosted zone of every CloudFront distribution, for alias records.
const CLOUDFRONT_ZONE: &str = "Z2FDTNDATAQYW2";
/// The longest CloudFront waits for the first byte and between two packets, in seconds.
pub const PAUSE_SECS: i32 = 120;
/// A distribution with the current settings has their hash in this tag.
const SETTINGS_TAG: &str = "rondine:front";
/// Every error that CloudFront would otherwise keep for 10 seconds.
const ERRORS: [i32; 11] = [400, 403, 404, 405, 414, 416, 500, 501, 502, 503, 504];

/// How long to wait for AWS, and how often to look.
#[derive(Debug, Clone, Copy)]
pub struct Waits {
    pub poll: Duration,
    pub certificate: Duration,
    pub front: Duration,
}

impl Default for Waits {
    fn default() -> Self {
        Waits { poll: Duration::from_secs(10), certificate: Duration::from_secs(10 * 60), front: Duration::from_secs(20 * 60) }
    }
}

/// The preview of a domain.
#[derive(Debug, Clone, Default)]
pub struct DomainPlan {
    pub steps: Vec<Step>,
    pub records: Vec<Record>,
}

struct Certificate {
    arn: String,
    status: Option<CertificateStatus>,
    /// The CNAME that proves the domain is ours.
    proof: Option<(String, String)>,
}

impl Certificate {
    fn issued(&self) -> bool {
        self.status == Some(CertificateStatus::Issued)
    }
    /// It will never be issued.
    fn dead(&self) -> bool {
        use CertificateStatus::*;
        matches!(self.status, Some(Expired | Failed | Inactive | Revoked | ValidationTimedOut))
    }
}

struct Distribution {
    id: String,
    arn: String,
    host: String,
    deployed: bool,
    settings: Option<String>,
}

/// What a distribution is recognized by, together with its tags.
fn comment(n: &Names) -> String {
    format!("rondine {}", fit(&n.base, 100))
}

/// What the deployed function says about its domain.
pub async fn deployed(c: &Clients, t: &TargetSpec) -> Result<Deployed> {
    identity(c, t).await?;
    let f = function_info(c, &Names::new(t).function()).await?;
    let vars = f.as_ref().and_then(|f| f.configuration()?.environment()?.variables()).cloned().unwrap_or_default();
    Ok(Deployed::from_vars(|k| vars.get(k).cloned()))
}

// ------------------------------------------------------------------ reading

/// The public zone for `domain` in this account. Without the permission to look, there is none to change.
async fn zone(c: &Clients, domain: &str) -> Result<Option<(String, String)>> {
    let mut have = Vec::new();
    for name in zones(domain) {
        let found = match c.route53.list_hosted_zones_by_name().dns_name(name).max_items(10).send().await {
            Ok(o) => o,
            Err(e) if e.code().is_some_and(|c| c.starts_with("AccessDenied")) => return Ok(None),
            Err(e) => return Err(err("ListHostedZonesByName")(e)),
        };
        let public = found.hosted_zones().iter().filter(|z| !z.config().is_some_and(|c| c.private_zone()));
        have.extend(public.map(|z| (z.name().to_owned(), z.id().trim_start_matches("/hostedzone/").to_owned())));
    }
    Ok(zone_of(domain, have))
}

async fn records_at(c: &Clients, zone: &str, name: &str) -> Result<Vec<r53::ResourceRecordSet>> {
    let out = c.route53.list_resource_record_sets().hosted_zone_id(zone).start_record_name(name).max_items(20).send().await;
    let out = out.map_err(err("ListResourceRecordSets"))?;
    Ok(out.resource_record_sets().iter().filter(|r| bare(r.name()) == bare(name)).cloned().collect())
}

fn values(r: &r53::ResourceRecordSet) -> Vec<String> {
    match r.alias_target() {
        Some(a) => vec![bare(a.dns_name())],
        None => r.resource_records().iter().map(|r| bare(r.value())).collect(),
    }
}

/// The state of one name in the zone, if it is to have `value`.
fn state(have: &[r53::ResourceRecordSet], value: Option<&str>) -> RecordState {
    let addresses = have.iter().filter(|r| matches!(r.r#type(), r53::RrType::A | r53::RrType::Aaaa | r53::RrType::Cname));
    let mut found = None;
    for r in addresses {
        if value.is_none_or(|v| values(r) != [bare(v)]) {
            return RecordState::Conflict(format!("{} {}", r.r#type().as_str(), values(r).join(", ")));
        }
        found = Some(RecordState::Present);
    }
    found.unwrap_or(RecordState::Added)
}

async fn certificate(c: &Clients, t: &TargetSpec, domain: &str) -> Result<Option<Certificate>> {
    let mut pages = c.acm.list_certificates().into_paginator().items().send();
    let mut best: Option<Certificate> = None;
    while let Some(s) = pages.next().await {
        let s = s.map_err(err("ListCertificates"))?;
        let (Some(arn), Some(true)) = (s.certificate_arn(), s.domain_name().map(|d| d == domain)) else { continue };
        let tags = c.acm.list_tags_for_certificate().certificate_arn(arn).send().await.map_err(err("ListTagsForCertificate"))?;
        let tags: HashMap<String, String> = tags.tags().iter().map(|t| (t.key().to_owned(), t.value().unwrap_or_default().to_owned())).collect();
        // others may have certificates for the same name; they are none of our business
        if check_owner("certificate", arn, &tags, t).is_err() {
            continue;
        }
        let found = describe(c, arn).await?;
        if best.as_ref().is_none_or(|b| b.dead() || (found.issued() && !b.issued())) {
            best = Some(found);
        }
    }
    Ok(best)
}

async fn describe(c: &Clients, arn: &str) -> Result<Certificate> {
    let d = c.acm.describe_certificate().certificate_arn(arn).send().await.map_err(err("DescribeCertificate"))?;
    let d = d.certificate().ok_or_else(|| Error::unavailable("ACM: no certificate in the answer"))?;
    let proof = d.domain_validation_options().iter().find_map(|v| v.resource_record());
    Ok(Certificate { arn: arn.to_owned(), status: d.status().cloned(), proof: proof.map(|r| (bare(r.name()), bare(r.value()))) })
}

async fn distribution(c: &Clients, t: &TargetSpec, n: &Names) -> Result<Option<Distribution>> {
    let mut marker = None;
    loop {
        let out = c.cloudfront.list_distributions().set_marker(marker).send().await.map_err(err("ListDistributions"))?;
        let Some(list) = out.distribution_list() else { return Ok(None) };
        if let Some(d) = list.items().iter().find(|d| d.comment() == comment(n)) {
            let tags = c.cloudfront.list_tags_for_resource().resource(d.arn()).send().await.map_err(err("ListTagsForResource"))?;
            let tags: HashMap<String, String> =
                tags.tags().into_iter().flat_map(|t| t.items()).map(|t| (t.key().to_owned(), t.value().unwrap_or_default().to_owned())).collect();
            check_owner("CloudFront distribution", d.id(), &tags, t)?;
            return Ok(Some(Distribution {
                id: d.id().to_owned(),
                arn: d.arn().to_owned(),
                host: d.domain_name().to_owned(),
                deployed: d.status() == "Deployed",
                settings: tags.get(SETTINGS_TAG).cloned(),
            }));
        }
        marker = list.next_marker().map(str::to_owned);
        if !list.is_truncated() || marker.is_none() {
            return Ok(None);
        }
    }
}

/// The host of the function URL.
async fn origin(c: &Clients, n: &Names) -> Result<Option<String>> {
    Ok(function_url(c, &n.function()).await?.map(|u| u.trim_start_matches("https://").trim_end_matches('/').to_owned()))
}

/// CloudFront needs an update when one of these changes. The version is for changes in this file. The secret is not
/// part of it, because nothing can tell from outside that it changed.
fn settings_hash(domain: &str, origin: &str, certificate: &str) -> String {
    let digest = Sha256::digest(format!("1 {domain} {origin} {certificate}"));
    digest.iter().take(8).map(|b| format!("{b:02x}")).collect()
}

/// Every record the domain needs, with what is there now.
async fn records(c: &Clients, domain: &str, zone: Option<&str>, cert: Option<&Certificate>, dist: Option<&Distribution>) -> Result<Vec<Record>> {
    let mut out = Vec::new();
    let proof = cert.and_then(|c| c.proof.as_ref());
    // once it is issued, the record is still needed for the renewal
    let proven = match (zone, proof) {
        (Some(z), Some((name, value))) => state(&records_at(c, z, name).await?, Some(value)),
        (Some(_), None) => RecordState::Added,
        (None, _) if cert.is_some_and(Certificate::issued) => RecordState::Present,
        (None, _) => RecordState::AddIt,
    };
    let unknown = format!("_….{domain}");
    out.push(Record::new("CNAME", proof.map_or(&unknown, |p| &p.0), proof.map(|p| p.1.clone()), PROVES, proven));
    let host = dist.map(|d| d.host.clone());
    // at the top of a zone there can't be a CNAME; other DNS providers have an ALIAS or flattened CNAME for that
    let (kind, points) = match zone {
        Some(z) => ("A, AAAA", state(&records_at(c, z, domain).await?, host.as_deref())),
        None => (if domain.split('.').count() == 2 { "ALIAS" } else { "CNAME" }, RecordState::AddIt),
    };
    out.push(Record::new(kind, domain, host, SENDS, points));
    Ok(out)
}

/// Read-only: what `apply` would do for `domain`.
pub async fn plan(c: &Clients, t: &TargetSpec, domain: &str) -> Result<DomainPlan> {
    identity(c, t).await?;
    let n = Names::new(t);
    let zone = zone(c, domain).await?;
    let cert = certificate(c, t, domain).await?;
    let dist = distribution(c, t, &n).await?;
    let mut steps = Vec::new();
    let (physical, change) = match &cert {
        None => (domain, Change::Create),
        Some(c) if c.issued() => (c.arn.as_str(), Change::Keep),
        Some(c) if c.dead() => (c.arn.as_str(), Change::Update("it was not confirmed in time; a new one".into())),
        Some(c) if zone.is_some() => (c.arn.as_str(), Change::Update("confirm the domain".into())),
        Some(c) => (c.arn.as_str(), Change::Attention("waits for the DNS record below".into())),
    };
    let waits = matches!(change, Change::Attention(_));
    steps.push(step("domain", "certificate", physical, change));
    let change = match (&dist, &cert, origin(c, &n).await?) {
        (None, ..) if waits => Change::Attention("comes after the certificate".into()),
        (None, ..) => Change::Create,
        (Some(d), Some(cert), Some(origin)) if d.settings.as_deref() == Some(settings_hash(domain, &origin, &cert.arn).as_str()) => Change::Keep,
        (Some(_), ..) => Change::Update("configuration".into()),
    };
    steps.push(step("domain", "cloudfront", dist.as_ref().map_or(domain, |d| &d.id), change));
    let records = records(c, domain, zone.as_ref().map(|z| z.1.as_str()), cert.as_ref(), dist.as_ref()).await?;
    if let Some((name, _)) = &zone {
        for r in &records {
            steps.push(step("dns", &format!("{} in {name}", r.kind), &r.name, change_of(&r.state)));
        }
    }
    Ok(DomainPlan { steps, records })
}

fn change_of(s: &RecordState) -> Change {
    match s {
        RecordState::Added => Change::Create,
        RecordState::Present => Change::Keep,
        RecordState::Conflict(other) => Change::Attention(format!("has {other}, which Rondine doesn't change")),
        RecordState::AddIt | RecordState::Recommended => Change::Attention("add it yourself".into()),
    }
}

// ------------------------------------------------------------------- apply

async fn change_record(c: &Clients, zone: &str, action: r53::ChangeAction, set: r53::ResourceRecordSet) -> Result<()> {
    let change = build(r53::Change::builder().action(action).resource_record_set(set).build())?;
    let batch = build(r53::ChangeBatch::builder().comment("rondine").changes(change).build())?;
    c.route53.change_resource_record_sets().hosted_zone_id(zone).change_batch(batch).send().await.map_err(err("ChangeResourceRecordSets"))?;
    Ok(())
}

fn cname(name: &str, value: &str) -> Result<r53::ResourceRecordSet> {
    let r = build(r53::ResourceRecord::builder().value(value).build())?;
    build(r53::ResourceRecordSet::builder().name(name).r#type(r53::RrType::Cname).ttl(300).resource_records(r).build())
}

fn alias(name: &str, kind: r53::RrType, host: &str) -> Result<r53::ResourceRecordSet> {
    let target = build(r53::AliasTarget::builder().hosted_zone_id(CLOUDFRONT_ZONE).dns_name(host).evaluate_target_health(false).build())?;
    build(r53::ResourceRecordSet::builder().name(name).r#type(kind).alias_target(target).build())
}

/// ACM encrypts a certificate's private key with a KMS key that it creates in `us-east-1`. Where the account may not use
/// KMS there, its answer doesn't say what is missing. Seen in an AWS project with the limits that AWS sets itself.
fn no_key(domain: &str, code: Option<&str>, message: Option<&str>) -> Option<Error> {
    (code == Some("AccessDeniedException") && message?.contains("KMS")).then(|| {
        Error::invalid(format!(
            "AWS refuses the certificate for {domain}: this sign-in may not use KMS for it. Credentials from `aws login` can't, even as \
             administrator: sign in with a role that you assume instead. If you already do, \
             the role lacks the permission, or a policy of the organization forbids it"
        ))
    })
}

async fn ensure_certificate(c: &Clients, t: &TargetSpec, domain: &str, waits: Waits, log: &(dyn Fn(String) + Sync)) -> Result<Certificate> {
    let mut have = certificate(c, t, domain).await?;
    if let Some(dead) = have.take_if(|c| c.dead()) {
        delete_certificate(c, &dead.arn, waits).await?;
    }
    let mut cert = match have {
        Some(c) => c,
        None => {
            let mut req = c.acm.request_certificate().domain_name(domain).validation_method(ValidationMethod::Dns);
            for (k, v) in tags_of(t).pairs("domain") {
                req = req.tags(build(aws_sdk_acm::types::Tag::builder().key(k).value(v).build())?);
            }
            let out = req.send().await.map_err(|e| {
                use aws_sdk_acm::error::ProvideErrorMetadata as _;
                no_key(domain, e.code(), e.message()).unwrap_or_else(|| err("RequestCertificate")(e))
            })?;
            log(format!("certificate for {domain} (requested)"));
            describe(c, out.certificate_arn().unwrap_or_default()).await?
        }
    };
    // the record appears a few seconds after the request
    let started = Instant::now();
    while cert.proof.is_none() && !cert.issued() && started.elapsed() < waits.poll * 12 {
        tokio::time::sleep(waits.poll / 2).await;
        cert = describe(c, &cert.arn).await?;
    }
    Ok(cert)
}

async fn ensure_cache_policy(c: &Clients) -> Result<String> {
    if let Some(id) = cache_policy(c).await? {
        return Ok(id);
    }
    use cf::{CachePolicyCookieBehavior as Cookies, CachePolicyHeaderBehavior as Heads, CachePolicyQueryStringBehavior as Queries};
    let headers = build(cf::Headers::builder().quantity(2).items("Authorization").items("Origin").build())?;
    let key = cf::ParametersInCacheKeyAndForwardedToOrigin::builder()
        .enable_accept_encoding_gzip(true)
        .enable_accept_encoding_brotli(true)
        .headers_config(build(cf::CachePolicyHeadersConfig::builder().header_behavior(Heads::Whitelist).headers(headers).build())?)
        .cookies_config(build(cf::CachePolicyCookiesConfig::builder().cookie_behavior(Cookies::None).build())?)
        .query_strings_config(build(cf::CachePolicyQueryStringsConfig::builder().query_string_behavior(Queries::All).build())?);
    // only what the app allows is kept, and for as long as it says
    let config = cf::CachePolicyConfig::builder()
        .name(CACHE_POLICY)
        .comment("follows cache-control; shared by every app of rondine")
        .min_ttl(0)
        .default_ttl(0)
        .max_ttl(31_536_000)
        .parameters_in_cache_key_and_forwarded_to_origin(build(key.build())?);
    let out = c.cloudfront.create_cache_policy().cache_policy_config(build(config.build())?).send().await.map_err(err("CreateCachePolicy"))?;
    out.cache_policy().map(|p| p.id().to_owned()).ok_or_else(|| Error::unavailable("CloudFront: no cache policy in the answer"))
}

async fn cache_policy(c: &Clients) -> Result<Option<String>> {
    let out = c.cloudfront.list_cache_policies().r#type(cf::CachePolicyType::Custom).max_items(100).send().await.map_err(err("ListCachePolicies"))?;
    let mine = out.cache_policy_list().into_iter().flat_map(|l| l.items()).filter_map(|s| s.cache_policy());
    Ok(mine.filter(|p| p.cache_policy_config().is_some_and(|c| c.name() == CACHE_POLICY)).map(|p| p.id().to_owned()).next())
}

struct Front<'a> {
    domain: &'a str,
    origin: &'a str,
    secret: &'a str,
    certificate: &'a str,
    policy: &'a str,
    comment: &'a str,
}

fn distribution_config(f: &Front<'_>, reference: &str, enabled: bool) -> Result<cf::DistributionConfig> {
    let header = |name: &str, value: &str| build(cf::OriginCustomHeader::builder().header_name(name).header_value(value).build());
    let headers = [header(HEADER, f.secret)?, header("x-forwarded-host", f.domain)?];
    let tls = build(cf::OriginSslProtocols::builder().quantity(1).items(cf::SslProtocol::TlSv12).build())?;
    let origin = cf::CustomOriginConfig::builder()
        .http_port(80)
        .https_port(443)
        .origin_protocol_policy(cf::OriginProtocolPolicy::HttpsOnly)
        .origin_ssl_protocols(tls)
        .origin_read_timeout(PAUSE_SECS)
        .origin_keepalive_timeout(5);
    // no response completion timeout: a stream may last as long as the app allows
    let origin = cf::Origin::builder()
        .id("app")
        .domain_name(f.origin)
        .custom_headers(build(cf::CustomHeaders::builder().quantity(headers.len() as i32).set_items(Some(headers.to_vec())).build())?)
        .custom_origin_config(build(origin.build())?);
    use cf::Method::*;
    let all = vec![Get, Head, Options, Put, Patch, Post, Delete];
    let methods = cf::AllowedMethods::builder()
        .quantity(all.len() as i32)
        .set_items(Some(all))
        .cached_methods(build(cf::CachedMethods::builder().quantity(2).items(Get).items(Head).build())?);
    let behavior = cf::DefaultCacheBehavior::builder()
        .target_origin_id("app")
        .viewer_protocol_policy(cf::ViewerProtocolPolicy::RedirectToHttps)
        .allowed_methods(build(methods.build())?)
        .compress(true)
        .cache_policy_id(f.policy)
        .origin_request_policy_id(ORIGIN_REQUEST_POLICY);
    let errors = ERRORS.iter().map(|code| build(cf::CustomErrorResponse::builder().error_code(*code).error_caching_min_ttl(0).build())).collect::<Result<Vec<_>>>()?;
    let certificate = cf::ViewerCertificate::builder()
        .acm_certificate_arn(f.certificate)
        .ssl_support_method(cf::SslSupportMethod::SniOnly)
        .minimum_protocol_version(cf::MinimumProtocolVersion::TlSv122021);
    let config = cf::DistributionConfig::builder()
        .caller_reference(reference)
        .comment(f.comment)
        .aliases(build(cf::Aliases::builder().quantity(1).items(f.domain).build())?)
        .origins(build(cf::Origins::builder().quantity(1).items(build(origin.build())?).build())?)
        .default_cache_behavior(build(behavior.build())?)
        .custom_error_responses(build(cf::CustomErrorResponses::builder().quantity(errors.len() as i32).set_items(Some(errors)).build())?)
        .viewer_certificate(certificate.build())
        .http_version(cf::HttpVersion::Http2and3)
        .is_ipv6_enabled(true)
        .enabled(enabled);
    build(config.build())
}

/// The settings in `new` on top of `now`. CloudFront fills in what a new distribution leaves out, but refuses an
/// update without it.
fn updated(now: &cf::DistributionConfig, new: cf::DistributionConfig) -> cf::DistributionConfig {
    let mut all = now.clone();
    let old_origin = now.origins().and_then(|o| o.items().first().cloned());
    all.origins = new.origins.map(|mut origins| {
        if let (Some(old), Some(new)) = (old_origin, origins.items.first_mut()) {
            let ours = std::mem::replace(new, old);
            (new.id, new.domain_name) = (ours.id, ours.domain_name);
            (new.custom_headers, new.custom_origin_config) = (ours.custom_headers, ours.custom_origin_config);
        }
        origins
    });
    all.default_cache_behavior = match (now.default_cache_behavior.clone(), new.default_cache_behavior) {
        (Some(mut b), Some(ours)) => {
            (b.target_origin_id, b.viewer_protocol_policy) = (ours.target_origin_id, ours.viewer_protocol_policy);
            (b.allowed_methods, b.compress) = (ours.allowed_methods, ours.compress);
            (b.cache_policy_id, b.origin_request_policy_id) = (ours.cache_policy_id, ours.origin_request_policy_id);
            Some(b)
        }
        (_, ours) => ours,
    };
    all.custom_error_responses = new.custom_error_responses.map(|mut errors| {
        for e in errors.items.iter_mut().flatten() {
            (e.response_page_path, e.response_code) = (Some(String::new()), Some(String::new()));
        }
        errors
    });
    (all.aliases, all.viewer_certificate) = (new.aliases, new.viewer_certificate);
    (all.comment, all.enabled) = (new.comment, new.enabled);
    (all.http_version, all.is_ipv6_enabled) = (new.http_version, new.is_ipv6_enabled);
    all
}

fn front_tags(t: &TargetSpec, settings: &str) -> Result<cf::Tags> {
    let mut pairs = tags_of(t).pairs("domain");
    pairs.push((SETTINGS_TAG.to_owned(), settings.to_owned()));
    let tags = pairs.into_iter().map(|(k, v)| build(cf::Tag::builder().key(k).value(v).build())).collect::<Result<Vec<_>>>()?;
    Ok(cf::Tags::builder().set_items(Some(tags)).build())
}

async fn ensure_distribution(c: &Clients, t: &TargetSpec, n: &Names, f: &Front<'_>, log: &(dyn Fn(String) + Sync)) -> Result<Distribution> {
    let settings = settings_hash(f.domain, f.origin, f.certificate);
    let Some(have) = distribution(c, t, n).await? else {
        let reference = format!("{}-{}", f.comment, std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis());
        let with = cf::DistributionConfigWithTags::builder().distribution_config(distribution_config(f, &reference, true)?).tags(front_tags(t, &settings)?);
        let out = c.cloudfront.create_distribution_with_tags().distribution_config_with_tags(with.build()).send().await;
        let out = out.map_err(|e| match e.code() {
            Some("CNAMEAlreadyExists") => Error::conflict(format!("another CloudFront distribution already has `{}`; take it away there first", f.domain)),
            // never print the request: it has the secret
            _ => Error::unavailable(format!("CreateDistribution: {}", e.message().unwrap_or("failed"))),
        })?;
        let d = out.distribution().ok_or_else(|| Error::unavailable("CloudFront: no distribution in the answer"))?;
        log(format!("cloudfront {} (created)", d.id()));
        return Ok(Distribution { id: d.id().to_owned(), arn: d.arn().to_owned(), host: d.domain_name().to_owned(), deployed: false, settings: Some(settings) });
    };
    // always, because the secret may be another one
    let now = c.cloudfront.get_distribution_config().id(&have.id).send().await.map_err(|e| Error::unavailable(format!("GetDistributionConfig: {}", e.message().unwrap_or("failed"))))?;
    let current = now.distribution_config().ok_or_else(|| Error::unavailable("CloudFront: no settings in the answer"))?;
    let config = updated(current, distribution_config(f, current.caller_reference(), true)?);
    let sent = c.cloudfront.update_distribution().id(&have.id).set_if_match(now.e_tag().map(str::to_owned)).distribution_config(config).send().await;
    sent.map_err(|e| Error::unavailable(format!("UpdateDistribution: {}", e.message().unwrap_or("failed"))))?;
    c.cloudfront.tag_resource().resource(&have.arn).tags(front_tags(t, &settings)?).send().await.map_err(err("TagResource"))?;
    log(format!("cloudfront {} (updated)", have.id));
    Ok(Distribution { deployed: false, settings: Some(settings), ..have })
}

async fn wait_deployed(c: &Clients, id: &str, waits: Waits) -> Result<()> {
    let started = Instant::now();
    loop {
        let out = c.cloudfront.get_distribution().id(id).send().await.map_err(|e| Error::unavailable(format!("GetDistribution: {}", e.message().unwrap_or("failed"))))?;
        if out.distribution().is_some_and(|d| d.status() == "Deployed") {
            return Ok(());
        }
        if started.elapsed() > waits.front {
            return Err(Error::unavailable(format!("CloudFront distribution {id} is still not ready; run the command again in a few minutes")));
        }
        tokio::time::sleep(waits.poll).await;
    }
}

/// Does as much as possible for `domain`. If a DNS record is missing that Rondine can't add, it ends there, and
/// the next call goes on. The app must be deployed; `secret` is the one it knows.
pub async fn apply(c: &Clients, t: &TargetSpec, domain: &str, secret: &str, waits: Waits, log: &(dyn Fn(String) + Sync)) -> Result<Progress> {
    identity(c, t).await?;
    let n = Names::new(t);
    let origin = origin(c, &n).await?.ok_or_else(|| Error::invalid("the app has no function URL yet"))?;
    let zone = zone(c, domain).await?.map(|z| z.1);
    let mut cert = ensure_certificate(c, t, domain, waits, log).await?;
    if let (Some(z), Some((name, value))) = (&zone, &cert.proof) {
        if state(&records_at(c, z, name).await?, Some(value)) == RecordState::Added {
            change_record(c, z, r53::ChangeAction::Create, cname(name, value)?).await?;
            log(format!("dns CNAME {name}"));
        }
        let started = Instant::now();
        if !cert.issued() {
            log("waiting for the certificate (usually a few minutes)".to_owned());
        }
        while !cert.issued() && !cert.dead() && started.elapsed() < waits.certificate {
            tokio::time::sleep(waits.poll).await;
            cert = describe(c, &cert.arn).await?;
        }
    }
    let found = distribution(c, t, &n).await?;
    if !cert.issued() {
        return Ok(Progress { ready: false, records: records(c, domain, zone.as_deref(), Some(&cert), found.as_ref()).await? });
    }
    let policy = ensure_cache_policy(c).await?;
    let front = Front { domain, origin: &origin, secret, certificate: &cert.arn, policy: &policy, comment: &comment(&n) };
    let settings = settings_hash(domain, &origin, &cert.arn);
    let dist = match found {
        // nothing changed since the app began to require the secret, so it is the right one
        Some(d) if t.domain.required && d.settings.as_deref() == Some(settings.as_str()) => d,
        _ => ensure_distribution(c, t, &n, &front, log).await?,
    };
    if let Some(z) = &zone {
        if state(&records_at(c, z, domain).await?, Some(&dist.host)) == RecordState::Added {
            for kind in [r53::RrType::A, r53::RrType::Aaaa] {
                change_record(c, z, r53::ChangeAction::Create, alias(domain, kind, &dist.host)?).await?;
            }
            log(format!("dns A, AAAA {domain}"));
        }
    }
    if !dist.deployed {
        log("waiting for CloudFront (usually a few minutes)".to_owned());
        wait_deployed(c, &dist.id, waits).await?;
    }
    Ok(Progress { ready: true, records: records(c, domain, zone.as_deref(), Some(&cert), Some(&dist)).await? })
}

// ------------------------------------------------------------------ remove

async fn delete_certificate(c: &Clients, arn: &str, waits: Waits) -> Result<()> {
    // CloudFront lets go of it a moment after the distribution is gone
    for attempt in 0.. {
        match c.acm.delete_certificate().certificate_arn(arn).send().await {
            Ok(_) => return Ok(()),
            Err(e) if e.as_service_error().is_some_and(|s| s.is_resource_not_found_exception()) => return Ok(()),
            Err(e) if attempt < 12 && e.as_service_error().is_some_and(|s| s.is_resource_in_use_exception()) => tokio::time::sleep(waits.poll).await,
            Err(e) => return Err(err("DeleteCertificate")(e)),
        }
    }
    Ok(())
}

/// Removes everything that `apply` made for `domain`, also when only a part of it is there. DNS records go first,
/// and only those that still point here.
pub async fn remove(c: &Clients, t: &TargetSpec, domain: &str, waits: Waits, log: &(dyn Fn(String) + Sync)) -> Result<()> {
    identity(c, t).await?;
    let n = Names::new(t);
    let zone = zone(c, domain).await?.map(|z| z.1);
    let dist = distribution(c, t, &n).await?;
    if let Some(d) = &dist {
        if let Some(z) = &zone {
            for r in records_at(c, z, domain).await?.into_iter().filter(|r| r.alias_target().is_some_and(|a| bare(a.dns_name()) == bare(&d.host))) {
                log(format!("dns {} {domain}", r.r#type().as_str()));
                change_record(c, z, r53::ChangeAction::Delete, r).await?;
            }
        }
        let failed = |what: &str, why: Option<&str>| Error::unavailable(format!("{what}: {}", why.unwrap_or("failed")));
        let now = c.cloudfront.get_distribution_config().id(&d.id).send().await.map_err(|e| failed("GetDistributionConfig", e.message()))?;
        let mut tag = now.e_tag().map(str::to_owned);
        if let Some(mut config) = now.distribution_config().filter(|c| c.enabled()).cloned() {
            config.enabled = false;
            let out = c.cloudfront.update_distribution().id(&d.id).set_if_match(tag).distribution_config(config).send().await;
            tag = out.map_err(|e| failed("UpdateDistribution", e.message()))?.e_tag().map(str::to_owned);
        }
        log("waiting for CloudFront to turn off the distribution (usually a few minutes)".to_owned());
        wait_deployed(c, &d.id, waits).await?;
        c.cloudfront.delete_distribution().id(&d.id).set_if_match(tag).send().await.map_err(|e| failed("DeleteDistribution", e.message()))?;
        log(format!("cloudfront {}", d.id));
        delete_cache_policy(c).await;
    }
    if let Some(cert) = certificate(c, t, domain).await? {
        if let (Some(z), Some((name, value))) = (&zone, &cert.proof) {
            for r in records_at(c, z, name).await?.into_iter().filter(|r| values(r) == [bare(value)]) {
                change_record(c, z, r53::ChangeAction::Delete, r).await?;
                log(format!("dns CNAME {name}"));
            }
        }
        delete_certificate(c, &cert.arn, waits).await?;
        log(format!("certificate {}", cert.arn));
    }
    Ok(())
}

/// Only works once no app of the account uses it any more, and that is fine.
async fn delete_cache_policy(c: &Clients) {
    let Ok(Some(id)) = cache_policy(c).await else { return };
    if let Ok(p) = c.cloudfront.get_cache_policy().id(&id).send().await {
        let _ = c.cloudfront.delete_cache_policy().id(&id).set_if_match(p.e_tag().map(str::to_owned)).send().await;
    }
}

#[cfg(test)]
mod tests {
    use super::super::target::tests::spec;
    use super::*;

    #[test]
    fn a_refusal_over_kms_is_explained() {
        let e = no_key("app.example.com", Some("AccessDeniedException"), Some("Caller is not authorized to perform action in KMS."));
        assert!(e.unwrap().message().contains("`aws login`"));
        assert!(no_key("app.example.com", Some("AccessDeniedException"), Some("no identity-based policy allows acm:RequestCertificate")).is_none());
        assert!(no_key("app.example.com", None, None).is_none());
    }
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    const DOMAIN: &str = "app.example.com";
    const SECRET: &str = "the-secret-value";

    /// Just enough of STS, Lambda, ACM, CloudFront and Route 53.
    #[derive(Default)]
    struct Account {
        /// The zones in Route 53, with their records: (type, name) to value.
        zones: Vec<&'static str>,
        records: BTreeMap<(String, String), String>,
        certificate: bool,
        /// Outside Route 53: whether somebody added the record.
        confirmed: bool,
        distribution: Option<String>,
        dist_tags: String,
        policy: bool,
        /// Every request that changes something.
        changes: Vec<String>,
    }

    fn between<'a>(s: &'a str, from: &str, to: &str) -> &'a str {
        s.split_once(from).and_then(|(_, r)| r.split_once(to)).map_or("", |(v, _)| v)
    }

    impl Account {
        fn tags(&self) -> String {
            ["app:orders", "env:test", "target:aws-eu"]
                .iter()
                .map(|t| t.split_once(':').unwrap())
                .map(|(k, v)| format!("<Tag><Key>rondine:{k}</Key><Value>{v}</Value></Tag>"))
                .collect()
        }

        /// Status, ETag and body.
        fn answer(&mut self, method: &str, path: &str, target: &str, body: &str) -> (u16, String) {
            let (path, query) = path.split_once('?').unwrap_or((path, ""));
            let json = |v: serde_json::Value| (200, v.to_string());
            if body.contains("Action=GetCallerIdentity") {
                return (200, "<GetCallerIdentityResponse><GetCallerIdentityResult><Account>1</Account></GetCallerIdentityResult></GetCallerIdentityResponse>".into());
            }
            if path.starts_with("/2021-10-31/functions/") {
                if query.contains("Qualifier") {
                    return (404, r#"{"__type":"ResourceNotFoundException"}"#.into());
                }
                return json(serde_json::json!({ "FunctionUrl": "https://abc.lambda-url.eu-west-1.on.aws/", "FunctionArn": "a", "AuthType": "NONE", "CreationTime": "x", "InvokeMode": "RESPONSE_STREAM" }));
            }
            if let Some(op) = target.strip_prefix("CertificateManager.") {
                let issued = self.confirmed || self.records.contains_key(&("CNAME".into(), format!("_x.{DOMAIN}")));
                return json(match op {
                    "RequestCertificate" => {
                        assert!(body.contains("rondine:app") && body.contains(DOMAIN) && body.contains("DNS"), "{body}");
                        self.certificate = true;
                        self.changes.push("RequestCertificate".into());
                        serde_json::json!({ "CertificateArn": "arn:cert" })
                    }
                    "DeleteCertificate" => {
                        self.certificate = false;
                        self.changes.push("DeleteCertificate".into());
                        serde_json::json!({})
                    }
                    "ListCertificates" if self.certificate => {
                        serde_json::json!({ "CertificateSummaryList": [{ "CertificateArn": "arn:theirs", "DomainName": DOMAIN }, { "CertificateArn": "arn:cert", "DomainName": DOMAIN }] })
                    }
                    "ListCertificates" => serde_json::json!({ "CertificateSummaryList": [{ "CertificateArn": "arn:theirs", "DomainName": DOMAIN }] }),
                    "ListTagsForCertificate" if body.contains("arn:cert") => {
                        serde_json::json!({ "Tags": [{ "Key": "rondine:app", "Value": "orders" }, { "Key": "rondine:env", "Value": "test" }, { "Key": "rondine:target", "Value": "aws-eu" }] })
                    }
                    "ListTagsForCertificate" => serde_json::json!({ "Tags": [] }),
                    "DescribeCertificate" => serde_json::json!({ "Certificate": {
                        "Status": if issued { "ISSUED" } else { "PENDING_VALIDATION" },
                        "DomainValidationOptions": [{ "DomainName": DOMAIN, "ResourceRecord": { "Name": format!("_x.{DOMAIN}."), "Type": "CNAME", "Value": "_y.acm-validations.aws." } }]
                    } }),
                    other => panic!("ACM: {other}"),
                });
            }
            if let Some(rest) = path.strip_prefix("/2013-04-01/") {
                if rest.starts_with("hostedzonesbyname") {
                    let zones: String = self.zones.iter().map(|z| format!("<HostedZone><Id>/hostedzone/Z1</Id><Name>{z}.</Name><CallerReference>r</CallerReference><Config><PrivateZone>false</PrivateZone></Config></HostedZone>")).collect();
                    return (200, format!("<ListHostedZonesByNameResponse><HostedZones>{zones}</HostedZones><IsTruncated>false</IsTruncated><MaxItems>10</MaxItems></ListHostedZonesByNameResponse>"));
                }
                if method == "GET" {
                    let sets: String = self
                        .records
                        .iter()
                        .map(|((kind, name), value)| match kind.as_str() {
                            "A" | "AAAA" if value.contains("cloudfront") => format!("<ResourceRecordSet><Name>{name}.</Name><Type>{kind}</Type><AliasTarget><HostedZoneId>{CLOUDFRONT_ZONE}</HostedZoneId><DNSName>{value}.</DNSName><EvaluateTargetHealth>false</EvaluateTargetHealth></AliasTarget></ResourceRecordSet>"),
                            _ => format!("<ResourceRecordSet><Name>{name}.</Name><Type>{kind}</Type><TTL>300</TTL><ResourceRecords><ResourceRecord><Value>{value}</Value></ResourceRecord></ResourceRecords></ResourceRecordSet>"),
                        })
                        .collect();
                    return (200, format!("<ListResourceRecordSetsResponse><ResourceRecordSets>{sets}</ResourceRecordSets><IsTruncated>false</IsTruncated><MaxItems>20</MaxItems></ListResourceRecordSetsResponse>"));
                }
                let (action, name, kind) = (between(body, "<Action>", "<"), bare(between(body, "<Name>", "<")), between(body, "<Type>", "<"));
                let value = [between(body, "<DNSName>", "<"), between(body, "<Value>", "<")].concat();
                self.changes.push(format!("dns {action} {kind} {name}"));
                match action {
                    "CREATE" => assert!(self.records.insert((kind.into(), name), bare(&value)).is_none(), "Route 53 refuses to create what exists"),
                    "DELETE" => assert_eq!(self.records.remove(&(kind.into(), name)).as_deref(), Some(bare(&value).as_str())),
                    other => panic!("{other}"),
                }
                return (200, "<ChangeResourceRecordSetsResponse><ChangeInfo><Id>c</Id><Status>PENDING</Status><SubmittedAt>2026-01-01T00:00:00Z</SubmittedAt></ChangeInfo></ChangeResourceRecordSetsResponse>".into());
            }
            let rest = path.strip_prefix("/2020-05-31/").unwrap_or_else(|| panic!("{method} {path} {target} {body}"));
            let whole = |config: &str| format!("<Distribution><Id>E1</Id><ARN>arn:dist</ARN><Status>Deployed</Status><LastModifiedTime>2026-01-01T00:00:00Z</LastModifiedTime><InProgressInvalidationBatches>0</InProgressInvalidationBatches><DomainName>d1.cloudfront.net</DomainName>{config}</Distribution>");
            match (method, rest) {
                ("GET", "distribution") => {
                    let one = self.distribution.as_ref().map(|c| {
                        let same = between(&c.replacen("<DistributionConfig xmlns=\"http://cloudfront.amazonaws.com/doc/2020-05-31/\">", "<DistributionConfig>", 1), "<DistributionConfig>", "</DistributionConfig>").to_owned();
                        format!("<Items><DistributionSummary><Id>E1</Id><ARN>arn:dist</ARN><Status>Deployed</Status><LastModifiedTime>2026-01-01T00:00:00Z</LastModifiedTime><DomainName>d1.cloudfront.net</DomainName><Staging>false</Staging><PriceClass>PriceClass_All</PriceClass><CacheBehaviors><Quantity>0</Quantity></CacheBehaviors><Restrictions><GeoRestriction><RestrictionType>none</RestrictionType><Quantity>0</Quantity></GeoRestriction></Restrictions><WebACLId></WebACLId>{same}</DistributionSummary></Items>")
                    });
                    (200, format!("<DistributionList><Marker></Marker><MaxItems>100</MaxItems><IsTruncated>false</IsTruncated><Quantity>1</Quantity>{}</DistributionList>", one.unwrap_or_default()))
                }
                ("POST", "distribution") => {
                    self.changes.push("CreateDistribution".into());
                    self.dist_tags = between(body, "<Tags", "</Tags>").trim_start_matches(|c| c != '>').trim_start_matches('>').into();
                    let config = format!("<DistributionConfig>{}</DistributionConfig>", between(body, "<DistributionConfig>", "</DistributionConfig>"));
                    self.distribution = Some(with_defaults(&config));
                    (201, whole(&config))
                }
                ("GET", "distribution/E1/config") => (200, self.distribution.clone().unwrap()),
                ("GET", "distribution/E1") => (200, whole(self.distribution.as_ref().unwrap())),
                ("PUT", "distribution/E1/config") => {
                    for name in DEFAULTS.iter().flat_map(|d| d.1.split('<')).filter(|n| !n.starts_with('/')).filter_map(|n| n.split_once('>')).map(|n| n.0) {
                        if !body.contains(&format!("<{name}>")) && !body.contains(&format!("<{name}/>")) {
                            return (400, format!("<ErrorResponse><Error><Code>IllegalUpdate</Code><Message>{name} is missing for the resource</Message></Error></ErrorResponse>"));
                        }
                    }
                    self.changes.push(format!("UpdateDistribution enabled={}", body.contains("<Enabled>true</Enabled>")));
                    self.distribution = Some(body[body.find("<DistributionConfig").unwrap()..].to_owned());
                    (200, whole(self.distribution.as_ref().unwrap()))
                }
                ("DELETE", "distribution/E1") => {
                    assert!(self.distribution.take().unwrap().contains("<Enabled>false</Enabled>"), "AWS only deletes what is off");
                    self.changes.push("DeleteDistribution".into());
                    (204, String::new())
                }
                ("GET", "tagging") => (200, format!("<Tags>{}{}</Tags>", self.dist_tags, if self.dist_tags.is_empty() { self.tags() } else { String::new() })),
                ("POST", "tagging") => {
                    self.dist_tags = between(body, "<Tags", "</Tags>").split_once('>').unwrap().1.into();
                    (204, String::new())
                }
                ("GET", "cache-policy") => {
                    let one = "<Items><CachePolicySummary><Type>custom</Type><CachePolicy><Id>P1</Id><LastModifiedTime>2026-01-01T00:00:00Z</LastModifiedTime><CachePolicyConfig><Name>rondine-front</Name><MinTTL>0</MinTTL></CachePolicyConfig></CachePolicy></CachePolicySummary></Items>";
                    (200, format!("<CachePolicyList><MaxItems>100</MaxItems><Quantity>1</Quantity>{}</CachePolicyList>", if self.policy { one } else { "" }))
                }
                ("POST", "cache-policy") => {
                    assert!(body.contains("<DefaultTTL>0</DefaultTTL>") && body.contains("Authorization"), "{body}");
                    self.policy = true;
                    self.changes.push("CreateCachePolicy".into());
                    (201, "<CachePolicy><Id>P1</Id><LastModifiedTime>2026-01-01T00:00:00Z</LastModifiedTime><CachePolicyConfig><Name>rondine-front</Name><MinTTL>0</MinTTL></CachePolicyConfig></CachePolicy>".into())
                }
                // another app still uses it
                (_, "cache-policy/P1") => (409, "<ErrorResponse><Error><Code>CachePolicyInUse</Code></Error></ErrorResponse>".into()),
                other => panic!("{other:?}"),
            }
        }
    }

    /// What CloudFront adds to a new distribution, and wants back with every update.
    const DEFAULTS: [(&str, &str); 4] = [
        ("</DistributionConfig>", "<DefaultRootObject></DefaultRootObject><CacheBehaviors><Quantity>0</Quantity></CacheBehaviors><Logging><Enabled>false</Enabled><IncludeCookies>false</IncludeCookies><Bucket></Bucket><Prefix></Prefix></Logging><PriceClass>PriceClass_All</PriceClass><Restrictions><GeoRestriction><RestrictionType>none</RestrictionType><Quantity>0</Quantity></GeoRestriction></Restrictions><WebACLId></WebACLId>"),
        ("</CustomHeaders>", "<OriginPath></OriginPath><ConnectionAttempts>3</ConnectionAttempts><ConnectionTimeout>10</ConnectionTimeout>"),
        ("</DefaultCacheBehavior>", "<SmoothStreaming>false</SmoothStreaming><LambdaFunctionAssociations><Quantity>0</Quantity></LambdaFunctionAssociations><FieldLevelEncryptionId></FieldLevelEncryptionId>"),
        ("</CustomErrorResponse>", "<ResponsePagePath></ResponsePagePath><ResponseCode></ResponseCode>"),
    ];

    fn with_defaults(config: &str) -> String {
        DEFAULTS.iter().fold(config.to_owned(), |c, (end, more)| match *end {
            "</CustomHeaders>" => c.replace(end, &format!("{end}{more}")),
            _ => c.replace(end, &format!("{more}{end}")),
        })
    }

    async fn aws(account: Account) -> (Clients, Arc<Mutex<Account>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let state = Arc::new(Mutex::new(account));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let shared = state.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut got = Vec::new();
                let mut buf = [0u8; 16384];
                let (head, body) = loop {
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    got.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&got).into_owned();
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let length = head.to_ascii_lowercase().lines().find_map(|l| l.strip_prefix("content-length:")?.trim().parse().ok()).unwrap_or(0usize);
                        if body.len() >= length {
                            break (head.to_owned(), body.to_owned());
                        }
                    }
                    if n == 0 {
                        break (text, String::new());
                    }
                };
                let mut first = head.lines().next().unwrap_or_default().split(' ');
                let (method, path) = (first.next().unwrap_or_default(), first.next().unwrap_or_default());
                let target = head.lines().find_map(|l| l.to_ascii_lowercase().starts_with("x-amz-target:").then(|| l[13..].trim().to_owned())).unwrap_or_default();
                let (status, body) = shared.lock().unwrap().answer(method, path, &target, &body);
                let res = format!("HTTP/1.1 {status} X\r\nEtag: tag\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                let _ = socket.write_all(res.as_bytes()).await;
            }
        });
        let sdk = aws_config::SdkConfig::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new("eu-west-1"))
            .credentials_provider(aws_credential_types::provider::SharedCredentialsProvider::new(aws_credential_types::Credentials::for_tests()))
            .endpoint_url(endpoint)
            .build();
        (Clients::new(&sdk, true), state)
    }

    const FAST: Waits = Waits { poll: Duration::from_millis(1), certificate: Duration::from_millis(200), front: Duration::from_millis(200) };

    #[tokio::test]
    async fn a_zone_in_the_account_needs_nobody() {
        let (c, state) = aws(Account { zones: vec!["example.com"], ..Default::default() }).await;
        let mut t = spec("test");
        let before = plan(&c, &t, DOMAIN).await.unwrap();
        assert_eq!(before.steps.iter().map(|s| s.change.clone()).collect::<Vec<_>>(), vec![Change::Create; 4]);
        assert!(state.lock().unwrap().changes.is_empty(), "a preview changes nothing");

        let done = apply(&c, &t, DOMAIN, SECRET, FAST, &|_| ()).await.unwrap();
        assert!(done.ready && done.records.iter().all(|r| r.state == RecordState::Present), "{done:?}");
        assert_eq!(
            state.lock().unwrap().changes,
            ["RequestCertificate", "dns CREATE CNAME _x.app.example.com", "CreateCachePolicy", "CreateDistribution", "dns CREATE A app.example.com", "dns CREATE AAAA app.example.com"]
        );
        let config = state.lock().unwrap().distribution.clone().unwrap();
        for part in [
            "<HeaderName>x-rondine-front</HeaderName><HeaderValue>the-secret-value</HeaderValue>",
            "<HeaderName>x-forwarded-host</HeaderName><HeaderValue>app.example.com</HeaderValue>",
            "<DomainName>abc.lambda-url.eu-west-1.on.aws</DomainName>",
            "<OriginReadTimeout>120</OriginReadTimeout>",
            "<ErrorCode>500</ErrorCode><ErrorCachingMinTTL>0</ErrorCachingMinTTL>",
            ORIGIN_REQUEST_POLICY,
        ] {
            assert!(config.contains(part), "{part}: {config}");
        }

        // until the app requires the secret, a deployment sends the settings again, with a new one
        state.lock().unwrap().changes.clear();
        assert!(apply(&c, &t, DOMAIN, "another-secret", FAST, &|_| ()).await.unwrap().ready);
        assert_eq!(state.lock().unwrap().changes, ["UpdateDistribution enabled=true"]);
        let config = state.lock().unwrap().distribution.clone().unwrap();
        assert!(config.contains("another-secret") && !config.contains(SECRET), "{config}");

        // the second time there is nothing left to do
        t.domain.required = true;
        state.lock().unwrap().changes.clear();
        assert!(plan(&c, &t, DOMAIN).await.unwrap().steps.iter().all(|s| s.change == Change::Keep));
        assert!(apply(&c, &t, DOMAIN, SECRET, FAST, &|_| ()).await.unwrap().ready);
        assert!(state.lock().unwrap().changes.is_empty());

        remove(&c, &t, DOMAIN, FAST, &|_| ()).await.unwrap();
        let gone = state.lock().unwrap();
        assert!(gone.records.is_empty() && gone.distribution.is_none() && !gone.certificate && gone.policy);
        assert_eq!(gone.changes[..2], ["dns DELETE A app.example.com", "dns DELETE AAAA app.example.com"], "DNS first");
    }

    #[tokio::test]
    async fn with_dns_elsewhere_it_says_what_to_add() {
        let (c, state) = aws(Account::default()).await;
        let t = spec("test");
        let first = apply(&c, &t, DOMAIN, SECRET, FAST, &|_| ()).await.unwrap();
        assert!(!first.ready);
        assert_eq!(state.lock().unwrap().changes, ["RequestCertificate"], "no CloudFront without a certificate");
        let shown = |r: &Record| (r.kind.clone(), r.name.clone(), r.value.clone(), r.state.clone());
        assert_eq!(shown(&first.records[0]), ("CNAME".into(), "_x.app.example.com".into(), Some("_y.acm-validations.aws".into()), RecordState::AddIt));
        assert_eq!(shown(&first.records[1]), ("CNAME".into(), DOMAIN.into(), None, RecordState::AddIt));
        assert!(!plan(&c, &t, DOMAIN).await.unwrap().steps.iter().any(|s| s.change == Change::Create), "`up` can't do anything now");

        state.lock().unwrap().confirmed = true;
        let second = apply(&c, &t, DOMAIN, SECRET, FAST, &|_| ()).await.unwrap();
        assert!(second.ready);
        assert_eq!(shown(&second.records[1]), ("CNAME".into(), DOMAIN.into(), Some("d1.cloudfront.net".into()), RecordState::AddIt));
        assert!(!state.lock().unwrap().changes.iter().any(|c| c.starts_with("dns")));
    }

    #[tokio::test]
    async fn records_of_others_stay() {
        let theirs = BTreeMap::from([(("A".to_owned(), DOMAIN.to_owned()), "192.0.2.1".to_owned())]);
        let (c, state) = aws(Account { zones: vec!["example.com"], records: theirs, ..Default::default() }).await;
        let t = spec("test");
        let done = apply(&c, &t, DOMAIN, SECRET, FAST, &|_| ()).await.unwrap();
        assert_eq!(done.records[1].state, RecordState::Conflict("A 192.0.2.1".into()));
        remove(&c, &t, DOMAIN, FAST, &|_| ()).await.unwrap();
        assert_eq!(state.lock().unwrap().records.len(), 1);
    }

    #[tokio::test]
    async fn a_distribution_of_another_environment_is_refused() {
        let (c, state) = aws(Account { confirmed: true, ..Default::default() }).await;
        let t = spec("test");
        apply(&c, &t, DOMAIN, SECRET, FAST, &|_| ()).await.unwrap();
        state.lock().unwrap().dist_tags = "<Items><Tag><Key>rondine:app</Key><Value>orders</Value></Tag><Tag><Key>rondine:env</Key><Value>prod</Value></Tag><Tag><Key>rondine:target</Key><Value>aws-eu</Value></Tag></Items>".into();
        assert!(remove(&c, &t, DOMAIN, FAST, &|_| ()).await.unwrap_err().message().contains("refusing"));
        assert!(state.lock().unwrap().distribution.is_some());
    }
}

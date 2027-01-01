//! Looks up whether a domain is ready to send: its DNS records, and what Amazon SES says about it. Something that
//! couldn't be looked up is never reported as missing or as fine.

use super::emails::{Sending, Ses};
use futures::future::{join, join3, join_all};
use rondine::email::{to_do, Sender, ToDo};
use rondine::front::{zones, Record, RecordState};
use rondine_aws::provision::email::{account, identity, Identity};
use rondine_cloudflare::provision::dns::{Data, Dns, Kind};

/// The servers and the SPF record that [Cloudflare](https://developers.cloudflare.com/email-service/configuration/domains/)
/// gives every domain.
const CLOUDFLARE_MX: [&str; 3] = ["route1.mx.cloudflare.net", "route2.mx.cloudflare.net", "route3.mx.cloudflare.net"];
const CLOUDFLARE_SPF: &str = "_spf.mx.cloudflare.net";
/// With the SPF record and the DKIM key.
const CLOUDFLARE_RECORDS: usize = CLOUDFLARE_MX.len() + 2;
const SES_SPF: &str = "amazonses.com";
/// It only asks for reports, and changes nothing for other services that send as the domain.
const FIRST_DMARC: &str = "v=DMARC1; p=none;";

const BOUNCES: &str = "takes returned emails";
const SPF: &str = "says who may send";
const DKIM: &str = "proves who sent an email";
const DMARC: &str = "what to do with forged emails";

/// What nobody could tell.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Unknown {
    pub(super) what: String,
    pub(super) why: String,
    /// The general advice instead.
    pub(super) steps: Vec<String>,
}

/// What is missing or wrong for a domain.
#[derive(Debug, Default)]
pub(super) struct Findings {
    pub(super) steps: Vec<String>,
    pub(super) records: Vec<Record>,
    pub(super) unknown: Vec<Unknown>,
}

impl Findings {
    fn add(&mut self, other: Findings) {
        self.steps.extend(other.steps);
        for r in other.records {
            if !self.records.contains(&r) {
                self.records.push(r);
            }
        }
        for u in other.unknown {
            // one reason is enough, such as no network
            if !self.unknown.contains(&u) {
                self.unknown.push(u);
            }
        }
    }
}

fn general(by: Sender, domain: &str, region: &str, which: ToDo) -> Vec<String> {
    to_do(by, domain, region).into_iter().filter(|(k, _)| *k == which).map(|(_, step)| step).collect()
}

/// Checks everything about one domain at the same time.
pub(super) async fn check_domain(domain: &str, s: &Sending<'_>, dns: &Dns) -> Findings {
    // also finds the name servers once, for all the others
    let zone = dns.zone(domain).await;
    let mut all = Findings::default();
    let nobody_has_it = zone.as_ref().is_ok_and(|z| !z.contains('.'));
    if nobody_has_it {
        all.steps.push(format!("the domain `{domain}` doesn't exist in the public DNS: check its name, or register it"));
    }
    let by_cloudflare = async {
        match (&zone, s.cloudflare && !nobody_has_it) {
            (Ok(_), true) => cloudflare(domain, dns).await,
            (Err(why), true) => cloudflare_unknown(domain, why),
            _ => Findings::default(),
        }
    };
    let policy = async {
        match &zone {
            Ok(_) if nobody_has_it => Findings::default(),
            Ok(_) => dmarc(domain, dns).await,
            Err(why) => dmarc_unknown(domain, why),
        }
    };
    let (by_ses, by_cloudflare, policy) = join3(join_all(s.ses.iter().map(|ses| check_ses(domain, ses, dns))), by_cloudflare, policy).await;
    let onboarding = by_cloudflare.records.len() == CLOUDFLARE_RECORDS;
    for f in by_ses {
        all.add(f);
    }
    all.add(by_cloudflare);
    if onboarding && policy.records.iter().any(|r| r.state == RecordState::Recommended) {
        all.steps.push(format!("before that, add the DMARC record below if other services send emails from {domain} too: without one, Cloudflare adds `p=reject`, and theirs can be refused"));
    }
    all.add(policy);
    all
}

// ------------------------------------------------------------- the records

/// The part of a text from DNS that is worth printing. It has no control characters already.
fn short(text: &str) -> String {
    match text.char_indices().nth(80) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

fn texts(found: &[Data]) -> Vec<&str> {
    found.iter().filter_map(|d| if let Data::Txt(t) = d { Some(t.as_str()) } else { None }).collect()
}

/// The value of `name=value` in a text like `v=DKIM1; p=...`.
fn tag<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    text.split(';').filter_map(|t| t.split_once('=')).find(|(k, _)| k.trim().eq_ignore_ascii_case(name)).map(|(_, v)| v.trim())
}

/// Nothing if exactly one SPF record allows `host`. Other texts at the name don't matter, such as a wildcard's.
fn spf(name: &str, found: &[Data], host: &str) -> Option<Record> {
    let is_spf = |t: &&str| t.split(' ').next().is_some_and(|v| v.eq_ignore_ascii_case("v=spf1"));
    let have: Vec<&str> = texts(found).into_iter().filter(is_spf).collect();
    let allows = |t: &str| {
        // nothing after `all` counts
        let mut terms = t.split_whitespace().map(|t| t.trim_start_matches('+').to_ascii_lowercase()).take_while(|t| t.trim_start_matches(['-', '~', '?']) != "all");
        terms.any(|t| t.strip_prefix("include:").is_some_and(|h| h.trim_end_matches('.') == host))
    };
    let state = match have[..] {
        [] => RecordState::AddIt,
        [one] if allows(one) => return None,
        [one] => RecordState::Conflict(format!("TXT {}", short(one))),
        _ => RecordState::Conflict(format!("{} SPF records, and only one may be there", have.len())),
    };
    Some(Record::new("TXT", name, Some(format!("v=spf1 include:{host} ~all")), SPF, state))
}

/// Nothing if there is a public key. Nobody but the provider knows which one is right; `shown` says where it shows it.
fn dkim_key(name: &str, found: &[Data], shown: &str) -> Option<Record> {
    let keys: Vec<&str> = texts(found).into_iter().filter(|t| tag(t, "v").is_none_or(|v| v == "DKIM1")).filter_map(|t| tag(t, "p")).collect();
    let state = match keys[..] {
        [] => RecordState::AddIt,
        [one] if !one.is_empty() => return None,
        [_] => RecordState::Conflict("a key that was withdrawn".to_owned()),
        _ => RecordState::Conflict(format!("{} keys, and only one may be there", keys.len())),
    };
    Some(Record::new("TXT", name, Some(shown.to_owned()), DKIM, state))
}

fn servers(found: &[Data]) -> Vec<(u16, &str)> {
    found.iter().filter_map(|d| if let Data::Mx(n, host) = d { Some((*n, host.as_str())) } else { None }).collect()
}

fn other_mx(have: &[(u16, &str)]) -> RecordState {
    match have.first() {
        None => RecordState::AddIt,
        Some((n, host)) => RecordState::Conflict(format!("MX {n} {}", short(host))),
    }
}

// -------------------------------------------------------------- Cloudflare

fn cloudflare_unknown(domain: &str, why: &str) -> Findings {
    let what = format!("Cloudflare's DNS records of {domain}");
    Findings { unknown: vec![Unknown { what, why: why.to_owned(), steps: general(Sender::Cloudflare, domain, "", ToDo::Domain) }], ..Default::default() }
}

async fn cloudflare(domain: &str, dns: &Dns) -> Findings {
    let (bounce, key) = (format!("cf-bounce.{domain}"), format!("cf-bounce._domainkey.{domain}"));
    let (mx, txt, dkim) = join3(dns.records(&bounce, Kind::Mx), dns.records(&bounce, Kind::Txt), dns.records(&key, Kind::Txt)).await;
    let (mut records, mut why) = (Vec::new(), None);
    match &mx {
        Ok(found) => {
            let have = servers(found);
            let ours = |host: &str| have.iter().any(|(_, h)| *h == host);
            let others = if CLOUDFLARE_MX.iter().any(|h| ours(h)) { RecordState::AddIt } else { other_mx(&have) };
            records.extend(CLOUDFLARE_MX.iter().filter(|h| !ours(h)).map(|h| Record::new("MX", &bounce, Some((*h).to_owned()), BOUNCES, others.clone())));
        }
        Err(e) => why = Some(e),
    }
    match &txt {
        Ok(found) => records.extend(spf(&bounce, found, CLOUDFLARE_SPF)),
        Err(e) => why = Some(e),
    }
    match &dkim {
        Ok(found) => records.extend(dkim_key(&key, found, "(under Email Sending > Settings)")),
        Err(e) => why = Some(e),
    }
    let mut f = why.map_or_else(Findings::default, |why| cloudflare_unknown(domain, why));
    if records.len() == CLOUDFLARE_RECORDS {
        f.steps.push(format!("{}. It then adds the records below itself", general(Sender::Cloudflare, domain, "", ToDo::Domain).concat()));
    } else if !records.is_empty() {
        f.steps.push(format!("in Cloudflare, the records below are missing or wrong, so emails can be refused. Email Sending > Settings shows them for `{domain}`"));
        f.unknown.iter_mut().for_each(|u| u.steps.clear());
    }
    Findings { records, ..f }
}

// -------------------------------------------------------------- Amazon SES

/// Part of a DNS name, as SES should say it.
fn is_name(text: &str) -> bool {
    !text.is_empty() && text.len() <= 253 && text.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

async fn check_ses(domain: &str, ses: &Ses<'_>, dns: &Dns) -> Findings {
    let (region, c) = (ses.region.as_str(), ses.clients);
    let names = zones(domain);
    let domains = join_all(names.iter().map(|n| identity(c, n)));
    let addresses = join_all(ses.addresses.iter().map(|a| identity(c, a)));
    let (domains, addresses, account) = join3(domains, addresses, account(c)).await;
    let general = |which| general(Sender::Ses, domain, region, which);
    let mut f = Findings::default();
    let what = |what: &str| format!("{what} in Amazon SES in {region}");

    let failed = domains.iter().find_map(|d| d.as_ref().err());
    let known: Vec<(&str, &Identity)> = names.iter().zip(&domains).filter_map(|(n, d)| Some((*n, d.as_ref().ok()?.as_ref()?))).collect();
    let verified: Vec<&Identity> = addresses.iter().filter_map(|a| a.as_ref().ok()?.as_ref()).filter(|a| a.verified).collect();
    match known.first() {
        // the closest one has the settings that count
        Some((name, id)) => {
            let can_send = known.iter().any(|(_, id)| id.verified);
            f.add(dkim_of(name, id, can_send, region, dns).await);
        }
        None => match failed {
            Some(why) => f.unknown.push(Unknown { what: what(&format!("the domain {domain}")), why: why.clone(), steps: general(ToDo::Domain) }),
            None if verified.len() == ses.addresses.len() => {
                f.steps.push(format!("in Amazon SES in {region}, add the domain `{domain}` or its parent too: only the sender's address is verified, so its emails have no DKIM signature of the domain, and can be refused"));
            }
            None => f.steps.push(format!("in Amazon SES in {region}, add the domain `{domain}` or its parent as an identity. It then shows three CNAME records, and `rondine preview` checks them")),
        },
    }
    match account {
        Ok(a) => {
            if !a.production {
                f.steps.extend(general(ToDo::Sandbox));
            }
            if !a.sending {
                f.steps.push(format!("in Amazon SES in {region}, sending is switched off for this account: see its Account dashboard"));
            }
        }
        Err(why) => f.unknown.push(Unknown { what: what("the sandbox"), why, steps: general(ToDo::Sandbox) }),
    }
    // the settings of an address win over those of its domain
    let mut senders: Vec<&str> = verified.iter().filter_map(|a| a.mail_from.as_deref()).collect();
    if verified.len() < ses.addresses.len() {
        senders.extend(known.first().and_then(|(_, id)| id.mail_from.as_deref()));
    }
    senders.sort_unstable();
    senders.dedup();
    for more in join_all(senders.into_iter().filter(|n| is_name(n)).map(|n| mail_from(n, region, dns))).await {
        f.add(more);
    }
    f
}

/// The DKIM records of an identity, which are also what verifies it.
async fn dkim_of(name: &str, id: &Identity, can_send: bool, region: &str, dns: &Dns) -> Findings {
    let mut f = Findings::default();
    let tokens: Vec<&str> = id.tokens.iter().map(String::as_str).filter(|t| is_name(t)).collect();
    if tokens.is_empty() {
        f.steps.push(format!("in Amazon SES in {region}, set up DKIM for `{name}`: it shows the DNS records to create"));
        return f;
    }
    let zone = id.zone.as_deref().filter(|z| is_name(z)).map(|z| z.trim_end_matches('.').to_ascii_lowercase());
    let kind = if id.own_key { Kind::Txt } else { Kind::Cname };
    let found = join_all(tokens.iter().map(|t| async move {
        let at = format!("{t}._domainkey.{name}").to_ascii_lowercase();
        (dns.records(&at, kind).await, *t, at)
    }))
    .await;
    let mut why = None;
    for (found, token, at) in &found {
        match found {
            Err(e) => why = Some(e.clone()),
            Ok(found) if id.own_key => f.records.extend(dkim_key(at, found, "(the public part of your own key)")),
            Ok(found) => f.records.extend(dkim_alias(at, found, &token.to_ascii_lowercase(), zone.as_deref())),
        }
    }
    let verify = || format!("in Amazon SES in {region}, the domain `{name}` is not verified");
    match (f.records.is_empty(), why) {
        (_, Some(why)) => {
            let seen = id.dkim == "SUCCESS";
            let why = if seen { format!("{why}. Amazon SES says that it found them") } else { why };
            let steps = if seen && can_send { Vec::new() } else { general(Sender::Ses, name, region, ToDo::Domain) };
            f.unknown.push(Unknown { what: format!("the DKIM records of {name} for Amazon SES in {region}"), why, steps });
        }
        (false, None) if !can_send => f.steps.push(format!("{} until the DKIM records below are right", verify())),
        (false, None) => f.steps.push(format!("the DKIM records of `{name}` for Amazon SES in {region} are not right, so emails can be refused")),
        (true, None) if !can_send && id.dkim == "FAILED" => f.steps.push(format!("{}. Its DNS records are right now, but SES no longer looks: start the verification again", verify())),
        (true, None) if !can_send => f.steps.push(format!("{} yet. Its DNS records are right; SES can take up to 72 hours to see them", verify())),
        (true, None) => {}
    }
    if !id.signing {
        f.steps.push(format!("in Amazon SES in {region}, switch on DKIM signatures for `{name}`"));
    }
    f
}

/// Nothing if the alias leads to the key that SES has for this token.
fn dkim_alias(at: &str, found: &[Data], token: &str, zone: Option<&str>) -> Option<Record> {
    let to = found.iter().find_map(|d| if let Data::Cname(to) = d { Some(to.as_str()) } else { None });
    let right = to.and_then(|to| to.strip_prefix(token)?.strip_prefix('.')).is_some_and(|rest| match zone {
        Some(zone) => rest == zone,
        // an older SES doesn't say it
        None => rest.starts_with("dkim.") && rest.ends_with("amazonses.com"),
    });
    if right {
        return None;
    }
    let value = zone.map_or("(Amazon SES shows it)".to_owned(), |zone| format!("{token}.{zone}"));
    let state = to.map_or(RecordState::AddIt, |to| RecordState::Conflict(format!("CNAME {}", short(to))));
    Some(Record::new("CNAME", at, Some(value), DKIM, state))
}

/// SES only needs these two with a custom MAIL FROM domain.
async fn mail_from(name: &str, region: &str, dns: &Dns) -> Findings {
    let (mx, txt) = join(dns.records(name, Kind::Mx), dns.records(name, Kind::Txt)).await;
    let mut f = Findings::default();
    let want = format!("feedback-smtp.{region}.amazonses.com");
    for e in [mx.as_ref().err(), txt.as_ref().err()].into_iter().flatten().take(1) {
        f.unknown.push(Unknown { what: format!("the DNS records of the MAIL FROM domain {name}"), why: e.clone(), steps: Vec::new() });
    }
    if let Ok(found) = &mx {
        let state = match servers(found)[..] {
            [(_, host)] if host == want => None,
            // SES refuses the domain if there is another one
            [_, _, ..] => Some(RecordState::Conflict("several MX records, and only this one may be there".to_owned())),
            ref other => Some(other_mx(other)),
        };
        f.records.extend(state.map(|s| Record::new("MX", name, Some(format!("10 {want}")), BOUNCES, s)));
    }
    if let Ok(found) = &txt {
        f.records.extend(spf(name, found, SES_SPF));
    }
    f
}

// ------------------------------------------------------------------- DMARC

fn dmarc_unknown(domain: &str, why: &str) -> Findings {
    Findings { unknown: vec![Unknown { what: format!("the DMARC record of {domain}"), why: why.to_owned(), steps: Vec::new() }], ..Default::default() }
}

/// The policy of the domain, or of a domain above it, which covers it too.
async fn dmarc(domain: &str, dns: &Dns) -> Findings {
    let at = |name: &str| format!("_dmarc.{name}");
    let all = join_all(zones(domain).into_iter().map(|n| async move { dns.records(&at(n), Kind::Txt).await })).await;
    let record = |state| Findings { records: vec![Record::new("TXT", &at(domain), Some(FIRST_DMARC.to_owned()), DMARC, state)], ..Default::default() };
    for (i, found) in all.iter().enumerate() {
        let found = match found {
            Ok(found) => found,
            Err(why) => return dmarc_unknown(domain, why),
        };
        let have: Vec<&str> = texts(found).into_iter().filter(|t| t.split(';').next().is_some_and(|v| v.split_whitespace().collect::<String>() == "v=DMARC1")).collect();
        let valid = |t: &str| match tag(t, "p") {
            Some(p) => ["none", "quarantine", "reject"].iter().any(|x| p.eq_ignore_ascii_case(x)),
            None => tag(t, "rua").is_some(),
        };
        match have[..] {
            [one] if valid(one) => return Findings::default(),
            [one] if i == 0 => return record(RecordState::Conflict(format!("TXT {}", short(one)))),
            [_, _, ..] if i == 0 => return record(RecordState::Conflict(format!("{} DMARC records, so nobody uses them", have.len()))),
            // receivers ignore a broken one above
            _ => {}
        }
    }
    record(RecordState::Recommended)
}

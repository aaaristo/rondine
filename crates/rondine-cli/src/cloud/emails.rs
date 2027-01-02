//! What a person still has to do before the emails of an environment arrive. `preview` and `up` look it up and say it;
//! they never change a DNS record, Amazon SES or a setting of Cloudflare.

use super::email_check::{check_account, check_domain, check_receiving, Findings, Unknown};
use super::env::{target_var, Env};
use super::plan::record_table;
use futures::future::{join3, join_all};
use rondine::email::{own_service, to_do, Sender, Setting, ToDo};
use rondine_aws::provision::email::Reader;
use rondine_aws::provision::Clients;
use rondine_cloudflare::provision::dns::Dns;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::time::Instant;

/// How long all checks together can take.
const LIMIT: Duration = Duration::from_secs(5);
/// Of that, how long Amazon SES can take. It says which DNS records to look up.
const SES_LIMIT: Duration = Duration::from_secs(4);

/// An AWS account and Region.
pub(super) type Place = (String, String);
/// One for each place, for all domains together.
pub(super) type Readers<'a> = BTreeMap<Place, Reader<'a>>;

/// Amazon SES in one account and Region.
pub(super) struct Ses<'a> {
    pub(super) at: Place,
    pub(super) clients: &'a Clients,
    /// The senders' addresses, because SES can know these as well as their domain.
    pub(super) addresses: BTreeSet<String>,
}

/// Who sends emails from one domain.
#[derive(Default)]
pub(super) struct Sending<'a> {
    pub(super) ses: Vec<Ses<'a>>,
    pub(super) cloudflare: bool,
    /// Some targets send by Cloudflare's API, with a token.
    pub(super) token: bool,
}

/// Who receives the emails to one domain.
#[derive(Default)]
pub(super) struct Receiving<'a> {
    pub(super) ses: Vec<(Place, &'a Clients)>,
    pub(super) cloudflare: bool,
}

/// A target, as far as its emails need it.
pub(super) struct Target<'a> {
    pub(super) t: &'a Value,
    pub(super) account: &'a str,
    /// The clients and the Region, on AWS.
    pub(super) aws: Option<(&'a Clients, &'a str)>,
}

/// An app that may send or receive emails.
pub(super) struct App<'a> {
    pub(super) manifest: &'a Value,
    pub(super) env: &'a Env<'a>,
    pub(super) targets: Vec<Target<'a>>,
}

/// Each sender's domain once, whatever number of apps, targets and mailers use it.
fn sendings<'a>(apps: &[App<'a>]) -> BTreeMap<String, Sending<'a>> {
    let mut all: BTreeMap<String, Sending<'a>> = BTreeMap::new();
    let mailers = apps.iter().flat_map(|a| a.manifest["emails"].as_array().into_iter().flatten().map(move |m| (a, m)));
    for (App { env, targets, .. }, m) in mailers {
        let var = m["var"].as_str().unwrap_or_default();
        for Target { t, account, aws } in targets {
            // `describe` has already refused a missing or wrong one
            let setting = target_var(env, t, var).or(env.json["vars"][var].as_str()).and_then(|s| Setting::parse(s).ok());
            let Some(from) = setting.and_then(|s| s.from) else { continue };
            let sending = all.entry(from.domain().to_ascii_lowercase()).or_default();
            match (Sender::of(own_service(t["provider"].as_str().unwrap_or_default())), aws) {
                (Sender::Ses, Some((clients, region))) => {
                    let place = ((*account).to_owned(), (*region).to_owned());
                    let at = sending.ses.iter().position(|s| s.at == place).unwrap_or_else(|| {
                        sending.ses.push(Ses { at: place, clients, addresses: BTreeSet::new() });
                        sending.ses.len() - 1
                    });
                    sending.ses[at].addresses.insert(from.email().to_owned());
                }
                (by, _) => {
                    sending.cloudflare = true;
                    sending.token |= by.needs_key();
                }
            }
        }
    }
    all
}

/// Each domain with a mailbox once.
fn receivings<'a>(apps: &[App<'a>]) -> BTreeMap<String, Receiving<'a>> {
    let mut all: BTreeMap<String, Receiving<'a>> = BTreeMap::new();
    for App { manifest, env, targets } in apps {
        for Target { t, account, aws } in targets {
            for (_, address) in super::mail::receives(manifest, env, t) {
                let domain = address.rsplit_once('@').map_or("", |(_, d)| d).to_ascii_lowercase();
                let to = all.entry(domain).or_default();
                match aws {
                    Some((clients, region)) => {
                        let place = ((*account).to_owned(), (*region).to_owned());
                        if !to.ses.iter().any(|(at, _)| *at == place) {
                            to.ses.push((place, *clients));
                        }
                    }
                    None => to.cloudflare = true,
                }
            }
        }
    }
    all
}

/// The lines to print; none if no app has to do with emails.
pub(super) async fn lines(apps: &[App<'_>]) -> Vec<String> {
    report(&sendings(apps), &receivings(apps), &Dns::new(LIMIT)).await
}

async fn report(all: &BTreeMap<String, Sending<'_>>, to: &BTreeMap<String, Receiving<'_>>, dns: &Dns) -> Vec<String> {
    let until = Instant::now() + SES_LIMIT;
    // both ask the same one, because SES takes few requests
    let places = all.values().flat_map(|s| &s.ses).map(|s| (&s.at, s.clients)).chain(to.values().flat_map(|r| &r.ses).map(|(at, clients)| (at, *clients)));
    let readers: Readers<'_> = places.map(|(at, clients)| (at.clone(), Reader::new(clients, until))).collect();
    // receiving works in the sandbox too
    let senders: BTreeSet<&Place> = all.values().flat_map(|s| &s.ses).map(|s| &s.at).collect();
    let accounts = join_all(senders.iter().filter_map(|at| Some(check_account(&at.1, readers.get(*at)?))));
    let arriving = join_all(to.iter().map(|(domain, r)| check_receiving(domain, r, &readers, dns)));
    let domains = join_all(all.iter().map(|(domain, s)| check_domain(domain, s, &readers, dns)));
    let (accounts, found, arriving) = join3(accounts, domains, arriving).await;
    let mut out = Vec::new();
    for ((account, region), f) in senders.into_iter().zip(accounts) {
        out.extend(block(&format!("Amazon SES in {region} (account {account})"), f));
    }
    for ((domain, _), f) in all.iter().zip(found) {
        out.extend(block(&format!("emails from {domain}"), f));
    }
    for (domain, f) in to.keys().zip(arriving) {
        out.extend(block(&format!("emails to {domain}"), f));
    }
    // neither DNS nor a permission that `preview` has today shows these
    let unseen = |token: bool| to_do(if token { Sender::CloudflareApi } else { Sender::Cloudflare }, "", "").into_iter().filter(|(k, _)| matches!(k, ToDo::Plan | ToDo::Token));
    if all.values().any(|s| s.cloudflare) {
        out.push("\nemails also need this once (Rondine can't see whether it is done):".to_owned());
        out.extend(unseen(all.values().any(|s| s.token)).map(|(_, step)| format!("  ! {step}")));
    }
    out
}

/// What is missing for `about`; nothing if all is fine.
fn block(about: &str, f: Findings) -> Vec<String> {
    let mut out = Vec::new();
    for step in f.steps {
        out.push(format!("  ! {step}"));
    }
    if !f.records.is_empty() {
        out.extend(record_table(&format!("  dns records for {about}:"), &f.records));
    }
    for Unknown { what, why, steps } in f.unknown {
        out.push(format!("  ? could not check {what}: {why}"));
        out.extend(steps.into_iter().map(|s| format!("    a person does this once: {s}")));
    }
    if !out.is_empty() {
        out.insert(0, format!("\n{about}:"));
    }
    out
}

#[cfg(test)]
#[path = "emails_tests.rs"]
mod tests;

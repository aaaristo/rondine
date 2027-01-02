//! What a person still has to do before the emails of an environment arrive. `preview` and `up` look it up and say it;
//! they never change a DNS record, Amazon SES or a setting of Cloudflare.

use super::email_check::{check_account, check_domain, Findings, Unknown};
use super::env::{target_var, Env};
use super::plan::record_table;
use futures::future::{join, join_all};
use rondine::email::{service_of, to_do, Sender, Setting, ToDo, SMTP_VAR};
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
type Place = (String, String);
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

/// A target, as far as its emails need it.
pub(super) struct Target<'a> {
    pub(super) t: &'a Value,
    pub(super) account: &'a str,
    /// The clients and the Region, on AWS.
    pub(super) aws: Option<(&'a Clients, &'a str)>,
}

/// An app that may send emails.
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
            let smtp = target_var(env, t, SMTP_VAR).or(env.json["vars"][SMTP_VAR].as_str()).unwrap_or_default();
            let by = Sender::of(service_of(t["provider"].as_str().unwrap_or_default(), smtp));
            if by == Sender::Smtp {
                // who may send from where is up to that server, and its domain may be in no public DNS
                continue;
            }
            let sending = all.entry(from.domain().to_ascii_lowercase()).or_default();
            match (by, aws) {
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

/// The lines to print; none if no app sends emails.
pub(super) async fn lines(apps: &[App<'_>]) -> Vec<String> {
    report(&sendings(apps), &Dns::new(LIMIT)).await
}

async fn report(all: &BTreeMap<String, Sending<'_>>, dns: &Dns) -> Vec<String> {
    let until = Instant::now() + SES_LIMIT;
    let readers: Readers<'_> = all.values().flat_map(|s| &s.ses).map(|s| (s.at.clone(), Reader::new(s.clients, until))).collect();
    let accounts = join_all(readers.iter().map(|((_, region), ses)| check_account(region, ses)));
    let domains = join_all(all.iter().map(|(domain, s)| check_domain(domain, s, &readers, dns)));
    let (accounts, found) = join(accounts, domains).await;
    let mut out = Vec::new();
    for ((account, region), f) in readers.keys().zip(accounts) {
        out.extend(block(&format!("Amazon SES in {region} (account {account})"), f));
    }
    for ((domain, _), f) in all.iter().zip(found) {
        out.extend(block(&format!("emails from {domain}"), f));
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

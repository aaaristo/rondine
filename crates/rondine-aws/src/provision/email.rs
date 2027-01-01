//! What Amazon SES knows about a sender, for whoever runs `rondine preview`. It only reads: a sending domain must
//! outlive an environment. See `docs/design/email.md`.

use super::target::Clients;
use rondine::fetch::FetchRequest;
use rondine::http::{HeaderMap, Method};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt::Write;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::{sleep, timeout_at, Instant};

/// SES takes [one request per second](https://docs.aws.amazon.com/ses/latest/dg/quotas.html) in each Region, except for sending.
const PAUSE: Duration = Duration::from_secs(1);

/// The account in one Region.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Account {
    /// It has left the sandbox.
    pub production: bool,
    /// AWS hasn't paused it.
    pub sending: bool,
}

/// A domain or an address that somebody added to SES.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Identity {
    /// Emails can be sent from it.
    pub verified: bool,
    /// Emails are signed with DKIM.
    pub signing: bool,
    /// How far SES got with the DKIM records, such as `PENDING`, `SUCCESS` or `FAILED`.
    pub dkim: String,
    /// The key is the owner's own, in a TXT record, and not one of SES behind CNAME records.
    pub own_key: bool,
    /// The first part of the name of each DKIM record.
    pub tokens: Vec<String>,
    /// Where the CNAME records lead, after the token. It depends on the Region.
    pub zone: Option<String>,
    /// The custom MAIL FROM domain.
    pub mail_from: Option<String>,
    /// How far SES got with its MX record, as in `dkim`.
    pub mail_from_status: String,
}

/// Everything but these becomes `%XX`, as signatures need it.
fn escaped(name: &str) -> String {
    name.bytes().fold(String::new(), |mut out, b| {
        match b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            true => out.push(b as char),
            false => {
                let _ = write!(out, "%{b:02X}");
            }
        }
        out
    })
}

enum Failed {
    /// Too many requests: the same one can work later.
    Busy,
    Why(String),
}

impl From<String> for Failed {
    fn from(why: String) -> Self {
        Failed::Why(why)
    }
}

/// `None` for something that SES doesn't have. The error is short, and never repeats an address.
async fn read(c: &Clients, action: &str, path: &str) -> Result<Option<Value>, Failed> {
    let req = FetchRequest { method: Method::GET, url: path.to_owned(), headers: HeaderMap::new(), body: Default::default(), timeout: Duration::from_secs(10), follow_redirects: false, service: None, confidential: true, public_only: false };
    let req = c.signer.sign_for("ses", "email", req).await.map_err(|_| format!("there are no AWS credentials for `{action}`"))?;
    let res = rondine_fetch::fetch(req).await.map_err(|_| format!("no answer to `{action}` from Amazon SES"))?;
    let body: Value = serde_json::from_slice(&res.body).unwrap_or_default();
    if res.status.is_success() {
        return match body.is_object() {
            true => Ok(Some(body)),
            false => Err(format!("the answer to `{action}` makes no sense").into()),
        };
    }
    let header = res.headers.get("x-amzn-errortype").and_then(|h| h.to_str().ok());
    let code = header.or(body["__type"].as_str()).or(body["code"].as_str()).unwrap_or_default();
    // `a.namespace#NotFoundException:http://..`
    let code = code.split(':').next().and_then(|c| c.rsplit('#').next()).unwrap_or_default();
    let code: String = code.chars().filter(char::is_ascii_alphanumeric).take(60).collect();
    match (res.status.as_u16(), code.as_str()) {
        (404, "NotFoundException") => Ok(None),
        (429, _) | (_, "TooManyRequestsException" | "Throttling" | "ThrottlingException") => Err(Failed::Busy),
        (403, "" | "AccessDenied" | "AccessDeniedException") => Err(format!("this sign-in lacks the permission `{action}`").into()),
        (status, code) => Err(format!("`{action}` failed with {status} {code}").trim_end().to_owned().into()),
    }
}

/// Asks SES in one account and Region for everything once, and for one thing after the other.
pub struct Reader<'a> {
    clients: &'a Clients,
    until: Instant,
    known: Mutex<Known>,
}

#[derive(Default)]
struct Known {
    account: Option<Result<Account, String>>,
    identities: HashMap<String, Result<Option<Identity>, String>>,
}

impl<'a> Reader<'a> {
    /// At `until`, whatever isn't known yet becomes an error.
    pub fn new(clients: &'a Clients, until: Instant) -> Self {
        Reader { clients, until, known: Mutex::default() }
    }

    async fn read(&self, action: &str, path: &str) -> Result<Option<Value>, String> {
        loop {
            match timeout_at(self.until, read(self.clients, action, path)).await {
                Err(_) => return Err("Amazon SES took too long to answer".to_owned()),
                Ok(Ok(found)) => return Ok(found),
                Ok(Err(Failed::Why(why))) => return Err(why),
                Ok(Err(Failed::Busy)) if Instant::now() + PAUSE < self.until => sleep(PAUSE).await,
                Ok(Err(Failed::Busy)) => return Err("Amazon SES only takes one request per second, and had too many; try again".to_owned()),
            }
        }
    }

    /// Whether the Region can send to everybody.
    pub async fn account(&self) -> Result<Account, String> {
        let mut known = self.known.lock().await;
        if let Some(account) = &known.account {
            return account.clone();
        }
        let account = self.read("ses:GetAccount", "/v2/email/account").await.and_then(|a| {
            let a = a.unwrap_or_default();
            match (a["ProductionAccessEnabled"].as_bool(), a["SendingEnabled"].as_bool()) {
                (Some(production), Some(sending)) => Ok(Account { production, sending }),
                _ => Err("the answer to `ses:GetAccount` makes no sense".to_owned()),
            }
        });
        known.account = Some(account.clone());
        account
    }

    /// The identity with this name, a domain or an address.
    pub async fn identity(&self, name: &str) -> Result<Option<Identity>, String> {
        // kept for the whole request, so that there is only one at a time
        let mut known = self.known.lock().await;
        if let Some(found) = known.identities.get(name) {
            return found.clone();
        }
        let found = self.read("ses:GetEmailIdentity", &format!("/v2/email/identities/{}", escaped(name))).await.map(|v| v.as_ref().map(parsed));
        known.identities.insert(name.to_owned(), found.clone());
        found
    }
}

fn parsed(v: &Value) -> Identity {
    let text = |v: &Value| v.as_str().filter(|s| !s.is_empty()).map(str::to_owned);
    let (dkim, mail_from) = (&v["DkimAttributes"], &v["MailFromAttributes"]);
    Identity {
        verified: v["VerifiedForSendingStatus"] == true,
        signing: dkim["SigningEnabled"] == true,
        dkim: text(&dkim["Status"]).unwrap_or_default(),
        own_key: dkim["SigningAttributesOrigin"] == "EXTERNAL",
        tokens: dkim["Tokens"].as_array().into_iter().flatten().filter_map(text).collect(),
        zone: text(&dkim["SigningHostedZone"]),
        mail_from: text(&mail_from["MailFromDomain"]),
        mail_from_status: text(&mail_from["MailFromDomainStatus"]).unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_fits_into_a_path() {
        assert_eq!(escaped("o'neil+a@mail.acme.com"), "o%27neil%2Ba%40mail.acme.com");
    }
}

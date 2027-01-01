//! What Amazon SES knows about a sender, for whoever runs `rondine preview`. It only reads: a sending domain must
//! outlive an environment. See `docs/design/email.md`.

use super::target::Clients;
use rondine::fetch::FetchRequest;
use rondine::http::{HeaderMap, Method};
use serde_json::Value;
use std::fmt::Write;
use std::time::Duration;

/// How long one request can take.
const PATIENCE: Duration = Duration::from_secs(4);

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

/// `None` for something that SES doesn't have. The error is short, and never repeats an address.
async fn read(c: &Clients, action: &str, path: String) -> Result<Option<Value>, String> {
    let req = FetchRequest { method: Method::GET, url: path, headers: HeaderMap::new(), body: Default::default(), timeout: PATIENCE, follow_redirects: false, service: None, confidential: true, public_only: false };
    let req = c.signer.sign_for("ses", "email", req).await.map_err(|_| format!("there are no AWS credentials for `{action}`"))?;
    let res = rondine_fetch::fetch(req).await.map_err(|_| format!("no answer to `{action}` from Amazon SES"))?;
    let body: Value = serde_json::from_slice(&res.body).unwrap_or_default();
    if res.status.is_success() {
        return match body.is_object() {
            true => Ok(Some(body)),
            false => Err(format!("the answer to `{action}` makes no sense")),
        };
    }
    let header = res.headers.get("x-amzn-errortype").and_then(|h| h.to_str().ok());
    let code = header.or(body["__type"].as_str()).or(body["code"].as_str()).unwrap_or_default();
    // `a.namespace#NotFoundException:http://..`
    let code = code.split(':').next().and_then(|c| c.rsplit('#').next()).unwrap_or_default();
    let code: String = code.chars().filter(char::is_ascii_alphanumeric).take(60).collect();
    match (res.status.as_u16(), code.as_str()) {
        (404, "NotFoundException") => Ok(None),
        (403, "" | "AccessDenied" | "AccessDeniedException") => Err(format!("this sign-in lacks the permission `{action}`")),
        (status, code) => Err(format!("`{action}` failed with {status} {code}").trim_end().to_owned()),
    }
}

/// Whether the Region can send to everybody.
pub async fn account(c: &Clients) -> Result<Account, String> {
    let a = read(c, "ses:GetAccount", "/v2/email/account".to_owned()).await?.unwrap_or_default();
    match (a["ProductionAccessEnabled"].as_bool(), a["SendingEnabled"].as_bool()) {
        (Some(production), Some(sending)) => Ok(Account { production, sending }),
        _ => Err("the answer to `ses:GetAccount` makes no sense".to_owned()),
    }
}

/// The identity with this name, a domain or an address.
pub async fn identity(c: &Clients, name: &str) -> Result<Option<Identity>, String> {
    let found = read(c, "ses:GetEmailIdentity", format!("/v2/email/identities/{}", escaped(name))).await?;
    Ok(found.map(|v| {
        let text = |v: &Value| v.as_str().filter(|s| !s.is_empty()).map(str::to_owned);
        let dkim = &v["DkimAttributes"];
        Identity {
            verified: v["VerifiedForSendingStatus"] == true,
            signing: dkim["SigningEnabled"] == true,
            dkim: text(&dkim["Status"]).unwrap_or_default(),
            own_key: dkim["SigningAttributesOrigin"] == "EXTERNAL",
            tokens: dkim["Tokens"].as_array().into_iter().flatten().filter_map(text).collect(),
            zone: text(&dkim["SigningHostedZone"]),
            mail_from: text(&v["MailFromAttributes"]["MailFromDomain"]),
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_fits_into_a_path() {
        assert_eq!(escaped("o'neil+a@mail.acme.com"), "o%27neil%2Ba%40mail.acme.com");
    }
}

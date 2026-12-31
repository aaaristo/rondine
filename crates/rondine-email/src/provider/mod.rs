//! One email, sent in the way its provider expects.

mod cloudflare;
mod ses;

use crate::Mailer;
use rondine::email::{is_account, Email, Sender, ACCOUNT_VAR};
use rondine::fetch::{Fetch, FetchResponse};
use rondine::http::Method;
use rondine::{Ctx, Error, ErrorKind, Result};
use serde_json::Value;
use std::time::Duration;

/// How often a request is sent, if the provider says that it didn't send the email.
const ATTEMPTS: u32 = 3;
/// A provider that wants a longer pause gets no second request.
const MAX_WAIT: Duration = Duration::from_secs(20);
const TIMEOUT: Duration = Duration::from_secs(20);

/// What an answer means.
enum Answer {
    /// With the provider's ID.
    Sent(String),
    /// Asking again can help, and it certainly wasn't sent.
    Busy(Error),
    /// Asking again can't help, or could send it twice: none of them knows an ID against that.
    Failed(Error),
}

trait Api {
    const NAME: &'static str;
    /// The target's own service: it gets only a path, and knows the app by its identity instead of a key.
    const SERVICE: Option<&'static str> = None;
    fn request(req: Fetch, key: &str, email: &Email) -> Fetch;
    /// `account` is Cloudflare's.
    fn url(account: &str) -> String;
    fn answer(res: &FetchResponse) -> Answer;
}

pub(crate) async fn send(ctx: &Ctx, mailer: Mailer, by: Sender, email: &Email) -> Result<String> {
    match by {
        Sender::Ses => send_by::<ses::Ses>(ctx, mailer, "", email).await,
        Sender::Cloudflare => send_by::<cloudflare::Binding>(ctx, mailer, "", email).await,
        Sender::CloudflareApi => {
            let account = ctx.var(ACCOUNT_VAR).filter(|a| is_account(a));
            let account = account.ok_or_else(|| Error::internal(format!("`{ACCOUNT_VAR}` is not the ID of a Cloudflare account, which sends the emails on this target")))?;
            send_by::<cloudflare::Rest>(ctx, mailer, &account, email).await
        }
    }
}

async fn send_by<A: Api>(ctx: &Ctx, mailer: Mailer, account: &str, email: &Email) -> Result<String> {
    let key = if A::SERVICE.is_some() { String::new() } else { ctx.secret(mailer.key).await? };
    let mut attempt = 1;
    loop {
        let mut req = ctx.fetch(Method::POST, A::url(account)).confidential().timeout(TIMEOUT).header("user-agent", concat!("rondine-email/", env!("CARGO_PKG_VERSION")));
        if let Some(service) = A::SERVICE {
            req = req.service(service);
        }
        let res = A::request(req, key.trim(), email).await.map_err(|e| match e.kind() {
            ErrorKind::Unavailable => Error::unavailable(format!("{} did not answer{MAYBE}", A::NAME)),
            _ => e,
        })?;
        let e = match A::answer(&res) {
            Answer::Sent(message) => return Ok(message),
            Answer::Failed(e) => return Err(e),
            Answer::Busy(e) => e,
        };
        let wait = res.header_str("retry-after").and_then(|v| v.parse().ok()).map(Duration::from_secs);
        let wait = wait.unwrap_or(Duration::from_millis(500 * (1 << attempt) + (ctx.platform().random_u128() % 500) as u64));
        if attempt == ATTEMPTS || wait > MAX_WAIT {
            return Err(e);
        }
        rondine::warn!(ctx, "sending the email again", mailer = mailer.name, attempt = attempt, wait_ms = wait.as_millis() as u64, error = e.to_string());
        attempt += 1;
        ctx.platform().sleep(wait).await;
    }
}

const MAYBE: &str = ", so the email may have been sent or not";

/// The provider's answer. What it writes in words is never passed on, because it can repeat an address.
fn json(res: &FetchResponse) -> Value {
    serde_json::from_slice(&res.body).unwrap_or_default()
}

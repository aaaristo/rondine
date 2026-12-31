//! One email, sent in the way its provider expects.

mod postmark;
mod resend;

use crate::Mailer;
use rondine::email::{Address, Email, Provider};
use rondine::fetch::{Fetch, FetchResponse};
use rondine::http::Method;
use rondine::{Ctx, Error, ErrorKind, Result};
use serde_json::Value;
use std::time::Duration;

/// How often a request is sent, where a repeat can't send the email twice.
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
    /// Asking again can help, but it may have been sent.
    Unclear(Error),
    Refused(Error),
}

trait Api {
    const NAME: &'static str;
    /// Whether a repeated request with the same ID has no effect.
    const KNOWS_IDS: bool;
    fn request(req: Fetch, key: &str, id: &str, email: &Email) -> Fetch;
    fn url() -> &'static str;
    fn answer(res: &FetchResponse) -> Answer;
}

pub(crate) async fn send(ctx: &Ctx, mailer: Mailer, by: Provider, email: &Email) -> Result<String> {
    match by {
        Provider::Postmark => send_by::<postmark::Postmark>(ctx, mailer, email).await,
        Provider::Resend => send_by::<resend::Resend>(ctx, mailer, email).await,
        Provider::Local => Err(Error::internal("a local target keeps its emails")),
    }
}

async fn send_by<A: Api>(ctx: &Ctx, mailer: Mailer, email: &Email) -> Result<String> {
    let secret = mailer.key.ok_or_else(|| Error::internal(format!("{} needs a key: add `.key(\"EMAIL_KEY\")` to the mailer `{}`", A::NAME, mailer.name)))?;
    let key = ctx.secret(secret).await?;
    // without an ID of the app, at least the attempts here have the same one
    let id = format!("{}/{}", mailer.name, email.id.clone().unwrap_or_else(|| ctx.ulid().to_string()));
    let mut attempt = 1;
    loop {
        let req = ctx.fetch(Method::POST, A::url()).confidential().timeout(TIMEOUT).header("user-agent", concat!("rondine-email/", env!("CARGO_PKG_VERSION")));
        let (e, again, wait) = match A::request(req, key.trim(), &id, email).await {
            Err(e) if e.kind() == ErrorKind::Unavailable => (Error::unavailable(format!("{} did not answer{MAYBE}", A::NAME)), A::KNOWS_IDS, None),
            Err(e) => return Err(e),
            Ok(res) => {
                let wait = res.header_str("retry-after").and_then(|v| v.parse().ok()).map(Duration::from_secs);
                match A::answer(&res) {
                    Answer::Sent(message) => return Ok(message),
                    Answer::Refused(e) => return Err(e),
                    Answer::Busy(e) => (e, true, wait),
                    Answer::Unclear(e) => (e, A::KNOWS_IDS, wait),
                }
            }
        };
        let wait = wait.unwrap_or(Duration::from_millis(500 * (1 << attempt) + (ctx.platform().random_u128() % 500) as u64));
        if !again || attempt == ATTEMPTS || wait > MAX_WAIT {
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

fn list(all: &[Address]) -> Vec<String> {
    all.iter().map(Address::to_string).collect()
}

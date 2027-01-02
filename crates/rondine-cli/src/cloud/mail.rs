//! The mailboxes of an app on Azure or Google Cloud, which can't receive emails themselves: a generated Worker at
//! Cloudflare gives them to the app. (On AWS and Cloudflare the adapters do all of it.)
//!
//! The app remembers the Worker's account in a variable, so that it is found again when the code no longer names it.

use super::env::{target_var, Env};
use super::front::{cloudflare, origin, secret};
use super::plan::{cf_view, StepView};
use super::target::TargetCtx;
use super::{log, s};
use rondine::mailbox::{addresses, MailboxInfo, SECRET};
use rondine_cloudflare::provision::mail::{account_of, Relay};
use rondine_cloudflare::provision::Clients;
use serde_json::Value;

/// The app's mailboxes that have an address on this target, with it.
pub(super) fn receives(manifest: &Value, env: &Env<'_>, t: &Value) -> Vec<(String, String)> {
    let mailboxes: Vec<MailboxInfo> = serde_json::from_value(manifest["mailboxes"].clone()).unwrap_or_default();
    addresses(&mailboxes, |var| target_var(env, t, var).or(env.json["vars"][var].as_str()).map(str::to_owned))
}

/// Those that need the generated Worker.
pub(super) fn through_cloudflare(manifest: &Value, env: &Env<'_>, t: &Value) -> Vec<(String, String)> {
    match t["provider"].as_str() {
        Some("azure" | "gcp") => receives(manifest, env, t),
        _ => Vec::new(),
    }
}

fn relay(ctx: &TargetCtx, account: &str, mailboxes: Vec<(String, String)>) -> Result<Relay, String> {
    let (app, env, target, suffix) = match ctx {
        TargetCtx::Azure(t, _) => (&t.app, &t.env, &t.target, &t.suffix),
        TargetCtx::Gcp(t, _) => (&t.app, &t.env, &t.target, &t.suffix),
        _ => return Err("this target receives emails itself".to_owned()),
    };
    Ok(Relay { app: app.clone(), env: env.clone(), target: target.clone(), suffix: suffix.clone(), account: account.to_owned(), mailboxes })
}

/// Removes the Worker and its rules.
pub(super) async fn remove(ctx: &TargetCtx, root: &std::path::Path, account: &str) -> Result<(), String> {
    relay(ctx, account, Vec::new())?.remove(&cloudflare(root, Some(account))?, &log).await.map_err(s)
}

/// What the code wants.
#[derive(Default)]
pub(super) enum Mail {
    #[default]
    Nothing,
    Through(Box<(Clients, Relay)>),
    /// Something that a person has to change first.
    Not(String),
}

impl Mail {
    pub(super) async fn read(ctx: &TargetCtx, manifest: &Value, env: &Env<'_>, t: &Value) -> Result<Self, String> {
        let mailboxes = through_cloudflare(manifest, env, t);
        if mailboxes.is_empty() {
            return Ok(Mail::Nothing);
        }
        let only = t["cloudflare_account"].as_str();
        let clients = cloudflare(&env.root, only)?;
        Ok(match account_of(&clients, only, &mailboxes).await {
            Ok(account) => Mail::Through(Box::new((clients, relay(ctx, &account, mailboxes)?))),
            Err(e) if e.kind() == rondine::ErrorKind::Invalid => Mail::Not(e.message().to_owned()),
            Err(e) => return Err(s(e)),
        })
    }

    /// Where the Worker is, or will be.
    pub(super) fn account(&self) -> Option<String> {
        if let Mail::Through(w) = self { Some(w.1.account.clone()) } else { None }
    }

    /// The steps for the preview. `deployed` is the account of the Worker that is there.
    pub(super) async fn plan(&self, ctx: &TargetCtx, deployed: Option<&str>) -> Result<Vec<StepView>, String> {
        let step = |logical: &str, physical: &str, marker, text: &str| StepView { kind: "mail".into(), logical: logical.into(), physical: physical.into(), marker, text: text.into() };
        let mut steps = Vec::new();
        if let Some(old) = deployed.filter(|old| self.account().as_deref() != Some(*old)) {
            steps.push(step("no longer declared", &relay(ctx, old, Vec::new())?.script(), "-", "delete"));
        }
        match self {
            Mail::Nothing => {}
            Mail::Through(w) => steps.extend(cf_view::steps(&w.1.plan(&w.0, origin(ctx).await.ok().as_deref()).await.map_err(s)?)),
            Mail::Not(why) => steps.push(step("mailboxes", "", "!", why)),
        }
        Ok(steps)
    }

    /// Errors that must stop `up` before it changes anything.
    pub(super) fn check(&self) -> Result<(), String> {
        match self {
            Mail::Not(why) => Err(format!("{why}; nothing was changed")),
            _ => Ok(()),
        }
    }

    /// Leads the emails to the app, which is deployed already.
    pub(super) async fn apply(&self, ctx: &TargetCtx) -> Result<(), String> {
        let Mail::Through(w) = self else { return Ok(()) };
        let (clients, relay) = &**w;
        relay.apply(clients, &origin(ctx).await?, &secret(ctx, SECRET, "mailboxes").await?, &log).await.map_err(s)
    }
}

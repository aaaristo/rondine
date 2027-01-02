//! The domain of a target on AWS, Azure or Google Cloud, with what is in front of the app. (On Cloudflare the
//! adapter does all of it, because the app's own Worker has the domain.)
//!
//! The app requires the secret header only while the way through the front works, so the order matters:
//! see [`bring_up`]. `docs/design/custom-domains.md` has the whole picture.

use super::env::Env;
use super::mail::{self, Mail};
use super::plan::{aws_view, azure_view, cf_view, gcp_view, record_lines, PlanView, StepView};
use super::release::{Built, Manifests};
use super::secrets::random_secret;
use super::target::TargetCtx;
use super::{log, s};
use rondine::front::{Deployed, Progress, Record, Setup, PROBE, SECRET};
use rondine_cloudflare::provision::{front as worker, Clients as Cloudflare, Tools};
use serde_json::{json, Value};
use std::time::Duration;

/// How often to ask a cloud that is still working.
const POLL: Duration = Duration::from_secs(10);
/// How often to ask a new domain. Cloudflare took two to four minutes for a certificate.
const TRIES: u32 = 30;
/// How long an answer may take to start on Cloudflare, also behind a generated Worker. Cloudflare documents 125 seconds, but ended a
/// request with its error 524 after 100.
const WORKER_PAUSE_SECS: u64 = 100;

/// Whether something in front of this target adds the secret header.
fn has_header(t: &Value) -> bool {
    t["domain"].is_string() && (t["provider"] == "aws" || t["behind_cloudflare"] == true)
}

/// The manifest with the secrets of what is in front of the app, for a target that needs them.
pub(super) fn with_secrets(mut manifest: Value, env: &Env<'_>, t: &Value) -> Value {
    let mail = !mail::through_cloudflare(&manifest, env, t).is_empty();
    if let Some(have) = manifest["secrets"].as_array_mut() {
        have.extend(has_header(t).then(|| json!({ "name": SECRET })));
        have.extend(mail.then(|| json!({ "name": rondine::mailbox::SECRET })));
    }
    manifest
}

/// Whether `up` has to go on with a step. One that waits, for DNS or a certificate, counts too: `up` looks again and says
/// whether the domain works now.
fn unfinished(s: &StepView) -> bool {
    matches!(s.marker, "+" | "~" | "-" | "!")
}

/// What the domain means for the app.
pub(super) fn notes(manifest: &Value, t: &Value) -> Vec<String> {
    let on_cloudflare = t["provider"] == "cloudflare";
    if !on_cloudflare && !t["domain"].is_string() {
        return Vec::new();
    }
    let place = if on_cloudflare { "on Cloudflare" } else { &format!("at {}", t["domain"].as_str().unwrap_or_default()) };
    let mut out = Vec::new();
    if on_cloudflare || has_header(t) {
        let most = if t["provider"] == "aws" { rondine_aws::provision::domain::PAUSE_SECS as u64 } else { WORKER_PAUSE_SECS };
        let slow = manifest["endpoints"].as_array().into_iter().flatten().filter(|e| e["timeout"].as_u64().is_some_and(|s| s > most));
        out.extend(slow.map(|e| {
            format!("{} {} may take {} s, but {place} its answer must start within {most} s", e["method"].as_str().unwrap_or_default(), e["path"].as_str().unwrap_or_default(), e["timeout"])
        }));
    }
    if t["provider"] == "gcp" && !has_header(t) {
        out.push("Google calls domain mappings a preview that isn't ready for production, and has them in some regions only".to_owned());
    }
    out
}

/// The domain of one target: what the code wants and what the deployed app has.
pub(super) struct Domain {
    header: bool,
    want: Option<Setup>,
    deployed: Deployed,
    /// The generated Worker the code wants.
    worker: Option<(Cloudflare, worker::Front)>,
    root: std::path::PathBuf,
    /// Something in front of the app isn't as it should be.
    unfinished: bool,
    /// The domain of an app on Cloudflare, where its own Worker has it.
    own: Option<String>,
    /// How it receives emails.
    mail: Mail,
}

/// The settings of the app while `d` is in place.
fn set(ctx: &mut TargetCtx, d: &Deployed) {
    match ctx {
        TargetCtx::Aws(t, _) => t.domain = d.clone(),
        TargetCtx::Azure(t, _) => t.domain = d.clone(),
        TargetCtx::Gcp(t, _) => t.domain = d.clone(),
        TargetCtx::Cloudflare(..) => {}
    }
}

pub(super) async fn deployed(ctx: &TargetCtx) -> Result<Deployed, String> {
    match ctx {
        TargetCtx::Aws(t, c) => rondine_aws::provision::domain::deployed(c, t).await.map_err(s),
        TargetCtx::Azure(t, c) => rondine_azure::provision::domain::deployed(c, t).await.map_err(s),
        TargetCtx::Gcp(t, c) => rondine_gcp::provision::domain::deployed(c, t).await.map_err(s),
        TargetCtx::Cloudflare(..) => Ok(Deployed::default()),
    }
}

/// The app's address without the domain.
pub(super) async fn origin(ctx: &TargetCtx) -> Result<String, String> {
    match ctx {
        TargetCtx::Azure(t, c) => rondine_azure::provision::domain::origin(c, t).await.map_err(s),
        TargetCtx::Gcp(t, c) => rondine_gcp::provision::domain::origin(c, t).await.map_err(s),
        _ => Err("this target can't be behind Cloudflare".to_owned()),
    }
}

fn worker_of(ctx: &TargetCtx, domain: &str, account: Option<String>) -> Option<worker::Front> {
    let (app, env, target, suffix) = match ctx {
        TargetCtx::Azure(t, _) => (&t.app, &t.env, &t.target, &t.suffix),
        TargetCtx::Gcp(t, _) => (&t.app, &t.env, &t.target, &t.suffix),
        _ => return None,
    };
    Some(worker::Front { app: app.clone(), env: env.clone(), target: target.clone(), suffix: suffix.clone(), domain: domain.to_owned(), account })
}

pub(super) fn cloudflare(root: &std::path::Path, account: Option<&str>) -> Result<Cloudflare, String> {
    let api = rondine_cloudflare::provision::Api::developer_for(&Tools::for_project(root), account).map_err(s)?;
    Ok(Cloudflare::new(api))
}

/// Removes a setup: DNS first, then what is in front.
async fn remove(ctx: &TargetCtx, root: &std::path::Path, old: &Setup) -> Result<(), String> {
    if let Some(account) = &old.cloudflare {
        let front = worker_of(ctx, &old.domain, Some(account.clone())).ok_or("this target can't be behind Cloudflare")?;
        return worker::remove(&cloudflare(root, Some(account))?, &front, &log).await.map_err(s);
    }
    match ctx {
        TargetCtx::Aws(t, c) => rondine_aws::provision::domain::remove(c, t, &old.domain, Default::default(), &log).await.map_err(s),
        TargetCtx::Azure(t, c) => rondine_azure::provision::domain::remove(c, t, &old.domain, &log).await.map_err(s),
        TargetCtx::Gcp(t, c) => rondine_gcp::provision::domain::remove(c, t, &old.domain, &log).await.map_err(s),
        TargetCtx::Cloudflare(..) => Ok(()),
    }
}

/// For `down`: removes what the deployed app says it has.
pub(super) async fn take_down(ctx: &TargetCtx, env: &Env<'_>) -> Result<(), String> {
    let have = deployed(ctx).await?;
    if let Some(account) = &have.mail {
        mail::remove(ctx, &env.root, account).await?;
    }
    match have.setup {
        Some(old) => remove(ctx, &env.root, &old).await,
        None => Ok(()),
    }
}

impl Domain {
    /// Reads what is there, and tells the target's settings.
    pub(super) async fn read(ctx: &mut TargetCtx, manifest: &Value, env: &Env<'_>, t: &Value) -> Result<Self, String> {
        let mail = Mail::read(ctx, manifest, env, t).await?;
        let mut d = Domain { mail, header: has_header(t), want: None, deployed: deployed(ctx).await?, worker: None, root: env.root.clone(), unfinished: false, own: None };
        if matches!(ctx, TargetCtx::Cloudflare(..)) {
            d.own = t["domain"].as_str().map(str::to_owned);
        }
        let domain = t["domain"].as_str().filter(|_| d.own.is_none());
        if let Some(domain) = domain {
            let mut account = None;
            if t["behind_cloudflare"] == true {
                account = t["cloudflare_account"].as_str().map(str::to_owned);
                let c = cloudflare(&env.root, account.as_deref())?;
                if account.is_none() {
                    // unknown only if there is no zone; then `up` stops before it changes anything
                    account = rondine_cloudflare::provision::domain::find_zone(&c, None, domain).await.map_err(s)?.map(|z| z.account);
                }
                d.worker = worker_of(ctx, domain, account.clone()).map(|f| (c, f));
                account = Some(account.unwrap_or_default());
            }
            d.want = Some(Setup { domain: domain.to_owned(), cloudflare: account });
        }
        set(ctx, &d.settled());
        Ok(d)
    }

    /// The app's settings at the end, as far as is known now.
    fn settled(&self) -> Deployed {
        Deployed {
            setup: self.want.clone(),
            required: self.header && self.deployed.required && self.deployed.setup == self.want,
            mail: self.mail.account(),
        }
    }

    /// Adds the steps and DNS records to the preview.
    pub(super) async fn plan(&mut self, ctx: &TargetCtx, plan: &mut PlanView) -> Result<(), String> {
        let mut steps = Vec::new();
        if let Some(old) = self.deployed.setup.as_ref().filter(|old| self.want.as_ref() != Some(old)) {
            steps.push(StepView { kind: "domain".into(), logical: "no longer declared".into(), physical: old.domain.clone(), marker: "-", text: "delete".into() });
        }
        if let Some(want) = &self.want {
            let (more, records): (Vec<StepView>, Vec<Record>) = match (&self.worker, ctx) {
                (Some((c, f)), _) => {
                    let p = worker::plan(c, f, origin(ctx).await.ok().as_deref()).await.map_err(s)?;
                    (cf_view::steps(&p.steps), p.records)
                }
                (None, TargetCtx::Aws(t, c)) => {
                    let p = rondine_aws::provision::domain::plan(c, t, &want.domain).await.map_err(s)?;
                    (aws_view::steps(&p.steps), p.records)
                }
                (None, TargetCtx::Azure(t, c)) => {
                    let p = rondine_azure::provision::domain::plan(c, t, &want.domain).await.map_err(s)?;
                    (azure_view::steps(&p.steps), p.records)
                }
                (None, TargetCtx::Gcp(t, c)) => {
                    let p = rondine_gcp::provision::domain::plan(c, t, &want.domain).await.map_err(s)?;
                    (gcp_view::steps(&p.steps), p.records)
                }
                (None, TargetCtx::Cloudflare(..)) => Default::default(),
            };
            steps.extend(more);
            plan.records = records;
            if self.header {
                let (marker, text) = if self.settled().required { (" ", "no change") } else { ("~", "on, once the domain works") };
                steps.push(StepView { kind: "front".into(), logical: "secret header".into(), physical: want.domain.clone(), marker, text: text.into() });
            }
        }
        steps.extend(self.mail.plan(ctx, self.deployed.mail.as_deref()).await?);
        self.unfinished = steps.iter().any(unfinished);
        plan.steps.extend(steps);
        Ok(())
    }

    /// Whether `up` has something to do here.
    pub(super) fn has_work(&self) -> bool {
        self.unfinished
    }

    /// Errors that must stop `up` before it changes anything.
    pub(super) fn check(&self) -> Result<(), String> {
        self.mail.check()?;
        match &self.worker {
            Some((_, f)) if f.account.is_none() => Err(format!("no active zone for {} in this Cloudflare sign-in; nothing was changed", f.domain)),
            _ => Ok(()),
        }
    }
}

/// What [`bring_up`] does to the clouds.
trait Clouds {
    /// Deploys the app with these settings.
    async fn deploy(&mut self, d: &Deployed) -> Result<(), String>;
    async fn remove(&mut self, old: &Setup) -> Result<(), String>;
    async fn set_up(&mut self) -> Result<Progress, String>;
    /// Whether a request to the domain reaches the app with the right secret.
    async fn works(&mut self) -> bool;
}

/// How `up` left a domain.
#[derive(Debug, PartialEq, Eq)]
enum End {
    Done,
    /// The records that somebody has to add, or that the clouds don't see yet.
    Waiting(Vec<Record>),
}

/// Changes the domain so that visitors are never locked out: the app stops requiring the header before the old front
/// goes, and requires it only once the new front has proven itself. The app says at any time which setup exists, so
/// after an error the next `up` knows where to go on.
async fn bring_up(clouds: &mut impl Clouds, d: &Domain, app_changes: bool) -> Result<End, String> {
    if let Some(old) = d.deployed.setup.as_ref().filter(|old| d.want.as_ref() != Some(old)) {
        if d.deployed.required {
            clouds.deploy(&Deployed { setup: Some(old.clone()), required: false, mail: d.settled().mail }).await?;
        }
        clouds.remove(old).await?;
    }
    let settled = d.settled();
    if app_changes || d.deployed != settled {
        clouds.deploy(&settled).await?;
    }
    if d.want.is_none() {
        return Ok(End::Done);
    }
    let progress = clouds.set_up().await?;
    if !progress.ready {
        return Ok(End::Waiting(progress.records));
    }
    if d.header && !settled.required {
        if !clouds.works().await {
            return Ok(End::Waiting(progress.records));
        }
        clouds.deploy(&Deployed { required: true, ..settled }).await?;
    }
    Ok(End::Done)
}

/// The secret of a header, created the first time.
pub(super) async fn secret(ctx: &TargetCtx, name: &str, of: &str) -> Result<String, String> {
    if ctx.secret_is_set(name).await? {
        if let Some(v) = ctx.key_value(name).await?.filter(|v| !v.is_empty()) {
            return Ok(v);
        }
    }
    let value = random_secret()?;
    let id = ctx.secret_set(name, &value).await?;
    println!("  secret of the {of} stored in {id}");
    Ok(value)
}

struct Real<'a> {
    ctx: &'a mut TargetCtx,
    manifests: &'a Manifests,
    built: &'a Built,
    domain: &'a Domain,
}

impl Real<'_> {
    async fn secret(&self) -> Result<String, String> {
        secret(self.ctx, SECRET, "front").await
    }
}

impl Clouds for Real<'_> {
    async fn deploy(&mut self, d: &Deployed) -> Result<(), String> {
        set(self.ctx, d);
        if let Some(url) = self.ctx.apply(self.manifests, self.built, &log).await? {
            if let Some(own) = self.domain.own.as_deref().filter(|own| url.contains(*own)) {
                if !answers(own).await {
                    println!("  {own} doesn't answer here yet. Cloudflare may still be making its certificate, or your network may remember for up to 30 minutes that the name didn't exist. Neither needs a second `rondine up`.");
                    return Ok(());
                }
            }
            println!("  {} is live at {url}", self.ctx.target());
        }
        Ok(())
    }

    async fn remove(&mut self, old: &Setup) -> Result<(), String> {
        remove(self.ctx, &self.domain.root, old).await
    }

    async fn set_up(&mut self) -> Result<Progress, String> {
        let Some(want) = &self.domain.want else { return Ok(Progress::default()) };
        if let Some((c, f)) = &self.domain.worker {
            return worker::apply(c, f, &origin(self.ctx).await?, &self.secret().await?, &log).await.map_err(s);
        }
        match &*self.ctx {
            TargetCtx::Aws(t, c) => rondine_aws::provision::domain::apply(c, t, &want.domain, &self.secret().await?, Default::default(), &log).await.map_err(s),
            TargetCtx::Azure(t, c) => rondine_azure::provision::domain::apply(c, t, &want.domain, POLL, &log).await.map_err(s),
            TargetCtx::Gcp(t, c) => rondine_gcp::provision::domain::apply(c, t, &want.domain, POLL, &log).await.map_err(s),
            TargetCtx::Cloudflare(..) => Ok(Progress::default()),
        }
    }

    async fn works(&mut self) -> bool {
        let Some(want) = &self.domain.want else { return false };
        log(format!("waiting until {} reaches the app (up to 5 minutes)", want.domain));
        for _ in 0..TRIES {
            if probe(&format!("https://{}", want.domain)).await {
                return true;
            }
            tokio::time::sleep(POLL).await;
        }
        false
    }
}

/// Waits until `domain` answers at all, which needs its certificate.
async fn answers(domain: &str) -> bool {
    for n in 0..TRIES {
        if ask(&format!("https://{domain}")).await.is_some() {
            return true;
        }
        if n == 0 {
            log(format!("waiting until {domain} answers (up to 5 minutes)"));
        }
        tokio::time::sleep(POLL).await;
    }
    false
}

/// Asks the app through its front whether the secret is right.
async fn probe(base: &str) -> bool {
    ask(base).await == Some(204)
}

/// The status of the answer to [`PROBE`].
async fn ask(base: &str) -> Option<u16> {
    let req = rondine::fetch::FetchRequest {
        method: rondine::http::Method::GET,
        url: format!("{base}{PROBE}"),
        headers: Default::default(),
        body: Default::default(),
        timeout: Duration::from_secs(10),
        follow_redirects: false,
        service: None,
        confidential: false,
        public_only: false,
    };
    rondine_fetch::fetch(req).await.ok().map(|r| r.status.as_u16())
}

/// Brings the app and its domain up.
pub(super) async fn apply(ctx: &mut TargetCtx, manifests: &Manifests, built: &Built, domain: &Domain, app_changes: bool, env: &str) -> Result<(), String> {
    domain.check()?;
    // while the app still says where it is
    if let Some(old) = domain.deployed.mail.as_ref().filter(|old| domain.mail.account().as_ref() != Some(old)) {
        mail::remove(ctx, &domain.root, old).await?;
    }
    let end = bring_up(&mut Real { ctx: &mut *ctx, manifests, built, domain }, domain, app_changes).await?;
    // the app knows its mailboxes now
    domain.mail.apply(ctx).await?;
    let Some(want) = &domain.want else { return Ok(()) };
    match end {
        End::Done => println!("  {} is live at https://{}", ctx.target(), want.domain),
        End::Waiting(records) => {
            for line in record_lines(&records) {
                println!("{line}");
            }
            println!("  {} doesn't work yet: DNS or the certificate isn't ready. Once the records are there, run `rondine up {env}` again.", want.domain);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup(domain: &str) -> Setup {
        Setup { domain: domain.into(), cloudflare: None }
    }

    /// Writes down what happens, and checks at every step that nobody is locked out.
    struct Recorded {
        app: Deployed,
        front: Option<Setup>,
        ready: bool,
        works: bool,
        did: Vec<String>,
        fail_at: Option<usize>,
    }

    impl Recorded {
        fn step(&mut self, what: String) -> Result<(), String> {
            if self.fail_at == Some(self.did.len()) {
                return Err("stopped".into());
            }
            self.did.push(what);
            Ok(())
        }
        fn check(&self) {
            assert!(!self.app.required || (self.front.is_some() && self.front == self.app.setup), "locked out: {:?}", self.did);
            // else a front would be forgotten
            assert!(self.front.is_none() || self.front == self.app.setup, "forgotten: {:?}", self.did);
        }
    }

    impl Clouds for Recorded {
        async fn deploy(&mut self, d: &Deployed) -> Result<(), String> {
            self.step(format!("app {}{}", d.setup.as_ref().map_or("-", |s| &s.domain), if d.required { " closed" } else { "" }))?;
            self.app = d.clone();
            self.check();
            Ok(())
        }
        async fn remove(&mut self, old: &Setup) -> Result<(), String> {
            self.step(format!("remove {}", old.domain))?;
            self.front = None;
            self.check();
            Ok(())
        }
        async fn set_up(&mut self) -> Result<Progress, String> {
            self.step("front".into())?;
            self.front = self.app.setup.clone();
            self.check();
            Ok(Progress { ready: self.ready, records: vec![] })
        }
        async fn works(&mut self) -> bool {
            self.works
        }
    }

    fn domain(want: Option<&str>, header: bool, deployed: &Deployed) -> Domain {
        Domain { header, want: want.map(setup), deployed: deployed.clone(), worker: None, root: Default::default(), unfinished: true, own: None, mail: Mail::default() }
    }

    async fn run(want: Option<&str>, header: bool, app: Deployed, works: (bool, bool), app_changes: bool) -> (Vec<String>, End, Deployed) {
        let d = domain(want, header, &app);
        let mut r = Recorded { front: app.setup.clone(), app, ready: works.0, works: works.1, did: vec![], fail_at: None };
        let end = bring_up(&mut r, &d, app_changes).await.unwrap();
        (r.did, end, r.app)
    }

    #[tokio::test]
    async fn the_header_is_required_once_the_domain_works() {
        let (did, end, app) = run(Some("a.com"), true, Deployed::default(), (true, true), true).await;
        assert_eq!((did.join(", ").as_str(), end), ("app a.com, front, app a.com closed", End::Done));

        // the next version changes nothing about it
        let (did, end, _) = run(Some("a.com"), true, app, (true, true), true).await;
        assert_eq!((did.join(", ").as_str(), end), ("app a.com closed, front", End::Done));

        // DNS elsewhere: the certificate waits, then the domain does
        let (did, end, app) = run(Some("a.com"), true, Deployed::default(), (false, false), true).await;
        assert_eq!((did.join(", ").as_str(), end), ("app a.com, front", End::Waiting(vec![])));
        let (did, end, app) = run(Some("a.com"), true, app, (true, false), false).await;
        assert_eq!((did.join(", ").as_str(), end), ("front", End::Waiting(vec![])));
        let (did, end, _) = run(Some("a.com"), true, app, (true, true), false).await;
        assert_eq!((did.join(", ").as_str(), end), ("front, app a.com closed", End::Done));
    }

    #[tokio::test]
    async fn a_domain_without_a_front_never_closes_the_app() {
        let (did, end, _) = run(Some("a.com"), false, Deployed::default(), (true, false), true).await;
        assert_eq!((did.join(", ").as_str(), end), ("app a.com, front", End::Done));
    }

    #[tokio::test]
    async fn another_domain_or_none() {
        let closed = || Deployed { setup: Some(setup("a.com")), required: true, mail: None };
        let (did, _, _) = run(Some("b.com"), true, closed(), (true, true), true).await;
        assert_eq!(did.join(", "), "app a.com, remove a.com, app b.com, front, app b.com closed");
        let (did, end, app) = run(None, false, closed(), (true, true), false).await;
        assert_eq!((did.join(", ").as_str(), end), ("app a.com, remove a.com, app -", End::Done));
        assert_eq!(app, Deployed::default());
        let (did, _, _) = run(None, false, Deployed::default(), (true, true), true).await;
        assert_eq!(did.join(", "), "app -");
    }

    #[tokio::test]
    async fn after_an_error_the_next_up_goes_on() {
        for fail_at in 0..5 {
            let app = Deployed { setup: Some(setup("a.com")), required: true, mail: None };
            let mut r = Recorded { front: app.setup.clone(), app, ready: true, works: true, did: vec![], fail_at: Some(fail_at) };
            let d = domain(Some("b.com"), true, &r.app);
            assert!(bring_up(&mut r, &d, true).await.is_err());
            r.fail_at = None;
            let d = domain(Some("b.com"), true, &r.app);
            assert_eq!(bring_up(&mut r, &d, true).await.unwrap(), End::Done);
            assert_eq!((r.front, r.app), (Some(setup("b.com")), Deployed { setup: Some(setup("b.com")), required: true, mail: None }), "failed at {fail_at}");
        }
    }

    #[test]
    fn only_targets_with_a_front_have_the_secret() {
        let (none, some) = (json!({ "vars": {} }), json!({ "vars": { "MAILBOX_SUPPORT": "support@in.acme.com" } }));
        let count = |vars: &Value, t: Value| {
            let env = Env { name: "prod".into(), production: false, targets: vec![], leader: None, json: vars, local: false, root: Default::default() };
            let manifest = json!({ "secrets": [], "mailboxes": [{ "name": "support", "var": "MAILBOX_SUPPORT" }] });
            with_secrets(manifest, &env, &t)["secrets"].as_array().unwrap().len()
        };
        let secrets = |t: Value| count(&none, t);
        assert_eq!(count(&some, json!({ "name": "g", "provider": "gcp" })), 1, "for its emails");
        assert_eq!(count(&some, json!({ "name": "a", "provider": "azure", "domain": "a.com", "behind_cloudflare": true })), 2);
        assert_eq!(count(&some, json!({ "name": "a", "provider": "aws" })), 0);
        assert_eq!(secrets(json!({ "provider": "aws", "domain": "a.com" })), 1);
        assert_eq!(secrets(json!({ "provider": "aws", "domain": null })), 0);
        assert_eq!(secrets(json!({ "provider": "gcp", "domain": "a.com" })), 0);
        assert_eq!(secrets(json!({ "provider": "gcp", "domain": "a.com", "behind_cloudflare": true })), 1);
        assert_eq!(secrets(json!({ "provider": "cloudflare", "domain": "a.com" })), 0);
    }

    #[test]
    fn a_domain_that_waits_is_not_up_to_date() {
        let marked = |marker| unfinished(&StepView { kind: "domain".into(), logical: "mapping".into(), physical: "a.com".into(), marker, text: String::new() });
        assert!(marked("!") && marked("+") && !marked(" "));
    }

    #[test]
    fn slow_endpoints_are_mentioned() {
        let manifest = json!({ "endpoints": [{ "method": "GET", "path": "/fast", "timeout": 30 }, { "method": "POST", "path": "/slow", "timeout": 600 }] });
        let aws = notes(&manifest, &json!({ "provider": "aws", "domain": "a.com" }));
        assert_eq!(aws, ["POST /slow may take 600 s, but at a.com its answer must start within 120 s"]);
        let worker = notes(&manifest, &json!({ "provider": "azure", "domain": "a.com", "behind_cloudflare": true }));
        assert_eq!(worker, ["POST /slow may take 600 s, but at a.com its answer must start within 100 s"]);
        assert_eq!(notes(&manifest, &json!({ "provider": "cloudflare" })), ["POST /slow may take 600 s, but on Cloudflare its answer must start within 100 s"]);
        assert!(notes(&manifest, &json!({ "provider": "azure", "domain": "a.com" })).is_empty());
        assert!(notes(&manifest, &json!({ "provider": "aws" })).is_empty());
        assert_eq!(notes(&manifest, &json!({ "provider": "gcp", "domain": "a.com" })).len(), 1);
    }

    #[tokio::test]
    async fn the_probe_needs_the_apps_answer() {
        use std::io::{Read, Write};
        for (answer, works) in [("204 No Content", true), ("200 OK", false), ("403 Forbidden", false)] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            std::thread::spawn(move || {
                let (mut s, _) = listener.accept().unwrap();
                let mut buf = [0; 4096];
                let n = s.read(&mut buf).unwrap();
                assert!(String::from_utf8_lossy(&buf[..n]).starts_with("GET /_rondine/front "));
                let _ = write!(s, "HTTP/1.1 {answer}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
            });
            assert_eq!(probe(&base).await, works, "{answer}");
        }
    }
}

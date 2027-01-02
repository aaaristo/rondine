//! `rondine preview`, `up`, `repoint` and `down`.

use super::emails;
use super::env::Env;
use super::front::{self, Domain};
use super::plan::{add_extension_steps, confirm, missing_keys, missing_secrets, print_plan, PlanView};
use super::release::{build_releases, check_release, load_built, Built, Manifests};
use super::rollout::{self, State};
use super::secrets::{encryption_keys, key_values, store_keys, with_telemetry};
use super::target::{callees, compute_of, target_ctx, TargetCtx};
use super::{log, AppCtx, Command};
use crate::extension::Phase;
use crate::project::Project;
use crate::release::{self, Release};
use crate::solution::{list, order, Solution};
use rondine::calls::Callee;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// A target with its part of the preview.
struct Planned<'a> {
    ctx: TargetCtx,
    account: String,
    manifests: Manifests,
    domain: Domain,
    /// Something of the app changes.
    changes: bool,
    t: &'a Value,
    extend: bool,
    /// The encryption keys to create.
    missing: Vec<String>,
}

impl Planned<'_> {
    fn has_work(&self) -> bool {
        self.changes || self.extend || !self.missing.is_empty() || self.domain.has_work()
    }

    fn for_emails(&self) -> emails::Target<'_> {
        let aws = if let TargetCtx::Aws(spec, clients) = &self.ctx { Some((clients, spec.region.as_str())) } else { None };
        emails::Target { t: self.t, account: &self.account, aws }
    }
}

/// One app with its release and the plans for its targets.
struct Rolling<'a> {
    app: &'a AppCtx<'a>,
    release: Release,
    /// The release's manifest, with everything this environment adds.
    manifest: Value,
    built: Built,
    keys: Vec<String>,
    plans: Vec<Planned<'a>>,
    /// The encryption keys that targets of this app miss.
    values: BTreeMap<String, String>,
}

/// Gets the release that `--artifact` names, or builds one. Returns its id and each app's part, in the order of `apps`.
fn releases(p: &Project, apps: &[&AppCtx<'_>], artifact: &Option<String>) -> Result<(String, Vec<(Release, std::path::PathBuf)>), String> {
    let id = match artifact {
        Some(a) => a.clone(),
        None => {
            let wanted: Vec<_> = apps.iter().map(|a| (a.m, a.env.providers())).collect();
            build_releases(p, &wanted)?.0
        }
    };
    let mut saved = release::load(&p.root, &id)?;
    let mut out = Vec::new();
    for a in apps {
        // a release of one app says itself which one it is for
        let only = if a.several { None } else { (saved.apps.len() == 1).then(|| saved.apps.pop_first()).flatten().map(|(_, r)| r) };
        let found = only.or_else(|| saved.apps.remove(&a.m.name));
        out.push(found.ok_or_else(|| {
            format!("release {} has no app `{}`, only {}; use `--app`, or build a new one", saved.id, a.m.name, list(saved.apps.keys().map(String::as_str)))
        })?);
    }
    Ok((saved.id, out))
}

/// `preview`, and `up` or `repoint`, which go on after the plan.
pub(super) fn preview_or_up(rt: &tokio::runtime::Runtime, p: &Project, sol: &Solution, all: &[AppCtx<'_>], cmd: &Command, artifact: &Option<String>) -> Result<(), String> {
    let data = match cmd {
        Command::Up { data, .. } => data.clone(),
        _ => None,
    };
    // in the order of `up`; only apps with tables can use others
    let env_name = all[0].env.name.clone();
    let calls = sol.calls(&env_name);
    let several = all[0].several;
    let mut apps: Vec<&AppCtx<'_>> =
        order(&calls).into_iter().flatten().filter_map(|i| all.iter().find(|a| a.index == i)).filter(|a| data.is_none() || !several || a.has_tables()).collect();
    if apps.is_empty() {
        return Err("no app has tables".to_owned());
    }
    let (id, found) = releases(p, &apps, artifact)?;
    let mut rolling = Vec::new();
    for (app, (release, dir)) in apps.drain(..).zip(found) {
        check_release(&release, &app.m.name, &app.env)?;
        // code and resources always come from the same release
        let manifest = with_telemetry(release.manifest.clone(), &app.env);
        let built = load_built(&release, &dir, &app.env)?;
        let keys = encryption_keys(&release.manifest, &app.env);
        rolling.push(Rolling { app, release, manifest, built, keys, plans: Vec::new(), values: BTreeMap::new() });
    }
    println!("rondine: release {id}");
    rt.block_on(async {
        for r in &rolling {
            crate::images::check(&r.release.manifest, r.app.env.targets.iter().filter_map(|t| t["provider"].as_str())).await?;
            for n in crate::images::notes(&r.release.manifest).await {
                println!("  note: {n}");
            }
        }
        let planned: BTreeSet<usize> = rolling.iter().map(|r| r.app.index).collect();
        let mut absent = Vec::new();
        for r in &mut rolling {
            r.app.heading();
            for t in &r.app.env.targets {
                let gone = not_deployed(sol, r.app, t, &planned).await?;
                absent.extend(gone.iter().map(|called| (r.app.m.name.clone(), called.clone(), t["name"].as_str().unwrap_or_default().to_owned())));
                let one = plan_one(sol, r, t, data.as_deref(), &planned).await?;
                r.plans.push(one);
            }
        }
        let senders: Vec<_> = rolling.iter().map(|r| emails::App { manifest: &r.release.manifest, env: &r.app.env, targets: r.plans.iter().map(Planned::for_emails).collect() }).collect();
        for line in emails::lines(&senders).await {
            println!("{line}");
        }
        let name_of = |r: &Rolling<'_>| r.app.m.name.clone();
        // what to type to go on with this release
        let only = if rolling.len() == 1 && several { format!(" --app {}", name_of(&rolling[0])) } else { String::new() };
        let absent_text = absent.iter().map(|(app, called, target)| format!("`{app}` calls `{called}`, which isn't deployed on {target}")).collect::<Vec<_>>();
        let Command::Up { yes, .. } = cmd else {
            for line in &absent_text {
                println!("\nnote: {line}; `rondine up {env_name}` without `--app` deploys both");
            }
            println!("\napply exactly this with: rondine up {env_name}{only} --artifact {id}");
            return Ok(());
        };
        if !absent.is_empty() {
            return Err(format!("{}; nothing was changed. `rondine up {env_name}` without `--app` deploys both", absent_text.join("\n")));
        }
        if !rolling.iter().flat_map(|r| &r.plans).any(Planned::has_work) {
            println!("\nenvironment `{env_name}` is up to date");
            return Ok(());
        }
        for r in &mut rolling {
            let missing: BTreeSet<String> = r.plans.iter().flat_map(|p| p.missing.iter().cloned()).collect();
            r.values = key_values(&r.app.m.name, &r.app.env, &missing).await?;
        }
        let env = &rolling[0].app.env;
        let (prompt, expected) = if env.production {
            (format!("\n`{env_name}` is a production environment. Type its name to apply:"), env_name.clone())
        } else {
            ("\nApply these changes? [y/N]".to_owned(), "y".to_owned())
        };
        if let Some(d) = &data {
            let who = if several { format!("The tables of {} change: each app", list(rolling.iter().map(|r| r.app.m.name.as_str()))) } else { "The app".to_owned() };
            println!("\n{who} will use the tables of `{d}`. What was written to the ones it uses now stays there.");
        }
        if !yes && !confirm(&prompt, &expected) {
            return Err("cancelled".to_owned());
        }
        for p in rolling.iter().flat_map(|r| &r.plans) {
            p.domain.check()?;
        }
        let names: Vec<&str> = sol.members.iter().map(|m| m.name.as_str()).collect();
        let mut targets: Vec<usize> = (0..rolling[0].plans.len()).collect();
        if rolling.iter().any(|r| !r.values.is_empty()) {
            // a key that only Cloudflare has can't be read again, so if something fails, it is not there first
            targets.sort_by_key(|i| matches!(rolling[0].plans[*i].ctx, TargetCtx::Cloudflare(..)));
        }
        let target_names: Vec<String> = targets.iter().map(|i| rolling[0].plans[*i].ctx.target().to_owned()).collect();
        let in_order: Vec<usize> = rolling.iter().map(|r| r.app.index).collect();
        let mut real = Real { sol, rolling, several };
        let states = rollout::bring_up(&mut real, &in_order, &calls, &targets).await;
        let error = states.iter().flatten().find_map(|s| match s {
            State::Failed(e) => Some(e.clone()),
            _ => None,
        });
        let Some(error) = error else { return Ok(()) };
        if several {
            let go_on = match &data {
                Some(d) => format!("rondine repoint {env_name} --data {d}{only} --artifact {id}"),
                None => format!("rondine up {env_name}{only} --artifact {id}"),
            };
            let target_names: Vec<&str> = target_names.iter().map(String::as_str).collect();
            for line in rollout::report(&states, &in_order, &names, &target_names, &env_name, &go_on) {
                println!("{line}");
            }
        }
        Err(error)
    })
}

/// The apps of the project that `app` calls, that this command doesn't deploy, and that aren't on `t`.
async fn not_deployed(sol: &Solution, app: &AppCtx<'_>, t: &Value, planned: &BTreeSet<usize>) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    for i in sol.calls(&app.env.name)[app.index].iter().filter(|i| !planned.contains(i)) {
        if !beside(sol, *i, &app.env, t).await?.status().await?.deployed {
            out.push(sol.members[*i].name.clone());
        }
    }
    Ok(out)
}

/// Another app of the project, in the same environment and on the same target.
async fn beside(sol: &Solution, other: usize, env: &Env<'_>, t: &Value) -> Result<TargetCtx, String> {
    let m = &sol.members[other];
    let selection = super::Selection { app: None, env: Some(env.name.clone()), target: t["name"].as_str().map(str::to_owned) };
    let env = super::env::select(&m.p.root, &m.d, &selection)?;
    target_ctx(&m.name, &env, env.targets[0], None).await
}

/// Where the apps are that `app` calls. An app behind a CDN refuses whoever doesn't come through it, so it is called at
/// its domain then. (On AWS and Cloudflare, calls don't go over the internet.)
async fn called(sol: &Solution, app: &AppCtx<'_>, t: &Value) -> Result<BTreeMap<String, Callee>, String> {
    let mut out = callees(&app.env, t);
    if !matches!(t["provider"].as_str(), Some("azure" | "gcp")) {
        return Ok(out);
    }
    for i in &sol.calls(&app.env.name)[app.index] {
        let front = front::deployed(&beside(sol, *i, &app.env, t).await?).await?;
        if let (true, Some(setup)) = (front.required, front.setup) {
            out.insert(sol.members[*i].name.clone(), Callee { url: Some(format!("https://{}", setup.domain)), ..Default::default() });
        }
    }
    Ok(out)
}

/// Plans one app on one target, and prints it.
async fn plan_one<'a>(sol: &Solution, r: &Rolling<'a>, t: &'a Value, data: Option<&str>, planned: &BTreeSet<usize>) -> Result<Planned<'a>, String> {
    let (app, env) = (&r.app.m.name, &r.app.env);
    let manifests = Manifests::from_json(&front::with_secrets(r.manifest.clone(), env, t))?;
    let mut ctx = target_ctx(app, env, t, r.built.assets.clone()).await?;
    if r.app.several {
        ctx.set_callees(called(sol, r.app, t).await?);
    }
    ctx.use_data(&manifests, data).await?;
    let mut domain = Domain::read(&mut ctx, &r.manifest, env, t).await?;
    let mut plan = ctx.plan(&manifests, &r.built).await?;
    let steps = ctx.extensions(&r.app.m.p, app, env, t, &manifests, Phase::Plan).await?;
    let extend = add_extension_steps(&mut plan, &steps);
    let missing = missing_keys(&mut plan, &r.keys);
    missing_secrets(&mut plan, &[rondine::front::SECRET.to_owned()], "proves that a request came through the front");
    missing_secrets(&mut plan, &[rondine::mailbox::SECRET.to_owned()], "proves that an email came through Cloudflare");
    domain.plan(&ctx, &mut plan).await?;
    let one_more = rondine::encrypted::key_name(r.keys.len() as u32 + 1);
    if !r.keys.is_empty() && ctx.secret_is_set(&one_more).await? {
        return Err(format!("{} has the encryption key `{one_more}`; without `.encryption_keys({})`, the app couldn't read the values that use it", ctx.target(), r.keys.len() + 1));
    }
    let inside: Vec<&str> = sol.calls(&env.name)[r.app.index].iter().filter(|i| planned.contains(i)).map(|i| sol.members[*i].name.as_str()).collect();
    calls_to_come(&mut plan, &inside);
    print_plan(ctx.target(), &plan);
    for n in compute_of(t).notes(t["provider"].as_str().unwrap_or_default()) {
        println!("  note: {n}");
    }
    for n in front::notes(&r.release.manifest, t) {
        println!("  note: {n}");
    }
    Ok(Planned { ctx, account: plan.account, manifests, domain, changes: plan.changes, t, extend, missing })
}

/// An app that the same `up` deploys isn't missing. Its callers have to be deployed after it, also when nothing of their
/// own changes, because most clouds store the right to call an app on that app.
fn calls_to_come(plan: &mut PlanView, apps: &[&str]) {
    for s in plan.steps.iter_mut().filter(|s| s.kind == "call" && s.marker == "!" && apps.contains(&s.logical.as_str())) {
        s.marker = "+";
        s.text = format!("once `{}` is deployed", s.logical);
        plan.changes = true;
    }
}

/// The real clouds of [`rollout::bring_up`].
struct Real<'a> {
    sol: &'a Solution,
    rolling: Vec<Rolling<'a>>,
    several: bool,
}

impl<'a> Real<'a> {
    fn of(&mut self, app: usize) -> Result<&mut Rolling<'a>, String> {
        self.rolling.iter_mut().find(|r| r.app.index == app).ok_or_else(|| "an app without a plan".to_owned())
    }
}

impl rollout::Cloud for Real<'_> {
    async fn has_work(&mut self, app: usize, target: usize) -> Result<bool, String> {
        let (sol, several) = (self.sol, self.several);
        let r = self.of(app)?;
        let planned = &mut r.plans[target];
        if several {
            // an app it calls may have got its domain just now
            let now = called(sol, r.app, planned.t).await?;
            planned.changes |= planned.ctx.set_callees(now);
        }
        Ok(planned.has_work())
    }

    async fn is_deployed(&mut self, app: usize, target: usize) -> Result<bool, String> {
        Ok(self.of(app)?.plans[target].ctx.status().await?.deployed)
    }

    async fn apply(&mut self, app: usize, target: usize, without: &[usize], again: bool) -> Result<(), String> {
        let (several, left_out) = (self.several, without.iter().map(|i| self.sol.members[*i].name.as_str()).collect::<Vec<_>>());
        let r = self.of(app)?;
        let (env, name) = (&r.app.env, &r.app.m.name);
        let Planned { ctx, manifests, domain, changes, t, missing, .. } = &mut r.plans[target];
        println!("\napplying {}{}:", if several { format!("{name} on ") } else { String::new() }, ctx.target());
        if again {
            println!("  now with its calls to apps that were just deployed");
            *domain = Domain::read(ctx, &r.manifest, env, t).await?;
            return front::apply(ctx, manifests, &r.built, domain, true, &env.name).await;
        }
        // before the new version, if there is a place for them already
        let early = !missing.is_empty() && ctx.status().await?.deployed;
        if early {
            store_keys(ctx, missing, &r.values).await?;
        }
        if !left_out.is_empty() {
            println!("  without its calls to {}, until that is deployed", list(left_out.iter().copied()));
            let mut first = r.manifest.clone();
            if let Some(calls) = first["calls"].as_array_mut() {
                calls.retain(|c| !left_out.iter().any(|l| c == l));
            }
            let first = Manifests::from_json(&front::with_secrets(first, env, t))?;
            front::apply(ctx, &first, &r.built, domain, true, &env.name).await?;
        } else if *changes || domain.has_work() {
            front::apply(ctx, manifests, &r.built, domain, *changes, &env.name).await?;
        }
        if !early {
            store_keys(ctx, missing, &r.values).await?;
        }
        // also when only the app changed: an extension may depend on it
        ctx.extensions(&r.app.m.p, name, env, t, manifests, Phase::Apply).await?;
        Ok(())
    }
}

pub(super) fn down(rt: &tokio::runtime::Runtime, sol: &Solution, all: &[AppCtx<'_>], yes: bool, delete_data: bool) -> Result<(), String> {
    let env = &all[0].env;
    let several = all[0].several;
    // whoever calls an app goes before it
    let calls = sol.calls(&env.name);
    let apps: Vec<&AppCtx<'_>> = order(&calls).into_iter().flatten().rev().filter_map(|i| all.iter().find(|a| a.index == i)).collect();
    rt.block_on(async {
        let manifests = |a: &AppCtx<'_>, t: &Value| Manifests::from_json(&front::with_secrets(a.manifest.clone(), &a.env, t));
        let what = if delete_data {
            "its triggers, its extensions AND ALL DATA (tables, buckets, queues, secrets)"
        } else {
            "its triggers and its extensions (data is kept)"
        };
        let (mut ours, mut unsure) = (Vec::new(), Vec::new());
        // every target is checked before anything is removed from any of them
        if delete_data {
            let mut locked = env.lock_data() == Some(true);
            for a in &apps {
                for t in &a.env.targets {
                    locked = locked || target_ctx(&a.m.name, &a.env, t, None).await?.data_locked(&manifests(a, t)?).await?;
                }
            }
            if locked {
                return Err(format!(
                    "the data of environment `{0}` is locked, because it is or was production; nothing was removed.\n\
                     To delete the data anyway: add `.allow_data_deletion()` to the environment, run `rondine up {0}`, then \
                     try again. To remove only the app: `rondine down {0}`",
                    env.name
                ));
            }
            for a in &apps {
                for t in &a.env.targets {
                    let ctx = target_ctx(&a.m.name, &a.env, t, None).await?;
                    let (mine, other) = ctx.leftovers(&manifests(a, t)?).await?;
                    ours.extend(mine.iter().map(|l| format!("{}: {l}", ctx.target())));
                    unsure.extend(other.iter().map(|l| format!("{}: {l}", ctx.target())));
                }
            }
        }
        for line in still_called(sol, &calls, &apps).await? {
            println!("{line}");
        }
        if several {
            println!("This removes {} from environment `{}`, one after the other: each app, {what}.", list(apps.iter().map(|a| a.m.name.as_str())), env.name);
        } else {
            println!("This removes the app, {what} of environment `{}`.", env.name);
        }
        print!("{}", left_over(&ours, &unsure));
        // `--yes` is not enough to delete the data of a production environment
        let must_ask = !yes || (delete_data && env.production);
        if must_ask && !confirm(&format!("Type `{}` to continue:", env.name), &env.name) {
            return Err("cancelled".to_owned());
        }
        for (i, a) in apps.iter().enumerate() {
            a.heading();
            let removed = take_down(a, &manifests, delete_data).await;
            if let (Err(_), true) = (&removed, several) {
                println!("\nstopped at `{}`; {} of {} apps are removed. Fix the problem and run the same command again.", a.m.name, i, apps.len());
            }
            removed?;
        }
        Ok(())
    })
}

async fn take_down(a: &AppCtx<'_>, manifests: &impl Fn(&AppCtx<'_>, &Value) -> Result<Manifests, String>, delete_data: bool) -> Result<(), String> {
    let (app, env) = (&a.m.name, &a.env);
    for t in &env.targets {
        let mut ctx = target_ctx(app, env, t, None).await?;
        let manifests = manifests(a, t)?;
        // a copy that is incomplete must not stop `down`
        let _ = ctx.use_data(&manifests, None).await;
        println!("{}:", ctx.target());
        ctx.extensions(&a.m.p, app, env, t, &manifests, Phase::Down { delete_data }).await?;
        front::take_down(&ctx, env).await?;
        ctx.down(&manifests, delete_data, &log).await?;
    }
    Ok(())
}

/// What `down --delete-data` says about data that the app no longer declares.
fn left_over(ours: &[String], unsure: &[String]) -> String {
    let mut out = String::new();
    for (list, about) in [
        (ours, "Also deleted, although the code no longer declares it:"),
        (unsure, "NOT deleted. The names look like this app's, but it isn't certain. If you don't need it, delete it yourself:"),
    ] {
        if !list.is_empty() {
            out += &format!("{about}\n  {}\n", list.join("\n  "));
        }
    }
    out
}

/// For `down --app`: the deployed apps that stay and call one that goes.
async fn still_called(sol: &Solution, calls: &[Vec<usize>], going: &[&AppCtx<'_>]) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    for a in going {
        let staying = (0..calls.len()).filter(|i| calls[*i].contains(&a.index) && !going.iter().any(|g| g.index == *i));
        for caller in staying {
            for t in &a.env.targets {
                if beside(sol, caller, &a.env, t).await?.status().await?.deployed {
                    out.push(format!("`{}` still calls `{}` on {}; those calls will fail.", sol.members[caller].name, a.m.name, t["name"].as_str().unwrap_or_default()));
                }
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud::plan::StepView;

    #[test]
    fn data_that_is_no_longer_declared_is_named() {
        assert_eq!(left_over(&[], &[]), "");
        let said = left_over(&["aws: table orders-prod-aws-old".into()], &["edge: bucket orders-prod-edge-old".into()]);
        assert!(said.starts_with("Also deleted") && said.contains("\n  aws: table orders-prod-aws-old\nNOT deleted"), "{said}");
    }

    #[test]
    fn an_app_that_comes_first_is_not_missing() {
        let step = |kind: &str, logical: &str| StepView { kind: kind.into(), logical: logical.into(), physical: String::new(), marker: "!", text: "not deployed".into() };
        let mut plan = PlanView { account: String::new(), steps: vec![step("call", "billing"), step("call", "payroll"), step("secret", "billing")], changes: false, records: vec![] };
        calls_to_come(&mut plan, &["mail"]);
        assert!(!plan.changes);
        calls_to_come(&mut plan, &["billing"]);
        assert!(plan.changes, "the caller is deployed again");
        assert_eq!(plan.steps.iter().map(|s| s.marker).collect::<Vec<_>>(), ["+", "!", "!"]);
        assert_eq!(plan.steps[0].text, "once `billing` is deployed");
    }
}

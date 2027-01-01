//! `rondine preview`, `up`, `repoint` and `down`.

use super::emails::{self, Target};
use super::env::Env;
use super::front::{self, Domain};
use super::plan::{add_extension_steps, confirm, missing_keys, missing_secrets, print_plan};
use super::release::{build_release, check_release, load_built, Manifests};
use super::secrets::{encryption_keys, key_values, store_keys, with_telemetry};
use super::target::{compute_of, target_ctx, TargetCtx};
use super::{log, Command};
use crate::extension::Phase;
use crate::project::Project;
use crate::release;
use serde_json::Value;
use std::collections::BTreeSet;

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
}

/// `preview`, and `up` or `repoint`, which go on after the plan.
pub(super) fn preview_or_up(rt: &tokio::runtime::Runtime, p: &Project, d: &Value, app: &str, env: &Env<'_>, cmd: &Command, artifact: &Option<String>) -> Result<(), String> {
    let (release, dir) = match artifact {
        Some(a) => release::load(&p.root, a)?,
        None => {
            let r = build_release(p, d, &env.providers())?;
            release::load(&p.root, &r.id)?
        }
    };
    check_release(&release, app, env)?;
    // code and resources always come from the same release
    let manifest = with_telemetry(release.manifest.clone(), env);
    let built = load_built(&release, &dir, env)?;
    println!("rondine: release {}", release.id);
    let keys = encryption_keys(&release.manifest, env);
    let data = match cmd {
        Command::Up { data, .. } => data.clone(),
        _ => None,
    };
    rt.block_on(async {
        crate::images::check(&release.manifest, env.targets.iter().filter_map(|t| t["provider"].as_str())).await?;
        for n in crate::images::notes(&release.manifest).await {
            println!("  note: {n}");
        }
        let mut plans = Vec::new();
        for t in &env.targets {
            let manifests = Manifests::from_json(&front::with_secret(manifest.clone(), t))?;
            let mut ctx = target_ctx(app, env, t, built.assets.clone()).await?;
            ctx.use_data(&manifests, data.as_deref()).await?;
            let mut domain = Domain::read(&mut ctx, env, t).await?;
            let mut plan = ctx.plan(&manifests, &built).await?;
            let steps = ctx.extensions(p, app, env, t, &manifests, Phase::Plan).await?;
            let extend = add_extension_steps(&mut plan, &steps);
            let missing = missing_keys(&mut plan, &keys);
            missing_secrets(&mut plan, &[rondine::front::SECRET.to_owned()], "proves that a request came through the front");
            domain.plan(&ctx, &mut plan).await?;
            let one_more = rondine::encrypted::key_name(keys.len() as u32 + 1);
            if !keys.is_empty() && ctx.secret_is_set(&one_more).await? {
                return Err(format!("{} has the encryption key `{one_more}`; without `.encryption_keys({})`, the app couldn't read the values that use it", ctx.target(), keys.len() + 1));
            }
            print_plan(ctx.target(), &plan);
            for n in compute_of(t).notes(t["provider"].as_str().unwrap_or_default()) {
                println!("  note: {n}");
            }
            for n in front::notes(&release.manifest, t) {
                println!("  note: {n}");
            }
            plans.push(Planned { ctx, account: plan.account, manifests, domain, changes: plan.changes, t, extend, missing });
        }
        let targets = plans.iter().map(|p| {
            let aws = if let TargetCtx::Aws(spec, clients) = &p.ctx { Some((clients, spec.region.as_str())) } else { None };
            Target { t: p.t, account: &p.account, aws }
        });
        let targets: Vec<_> = targets.collect();
        for line in emails::lines(&release.manifest, env, &targets).await {
            println!("{line}");
        }
        let Command::Up { yes, .. } = cmd else {
            println!("\napply exactly this with: rondine up {} --artifact {}", env.name, release.id);
            return Ok(());
        };
        if !plans.iter().any(Planned::has_work) {
            println!("\nenvironment `{}` is up to date", env.name);
            return Ok(());
        }
        let missing: BTreeSet<String> = plans.iter().flat_map(|p| p.missing.iter().cloned()).collect();
        let values = key_values(app, env, &missing).await?;
        if !missing.is_empty() {
            // a key that only Cloudflare has can't be read again, so if something fails, it is not there first
            plans.sort_by_key(|p| matches!(p.ctx, TargetCtx::Cloudflare(..)));
        }
        let (prompt, expected) = if env.production {
            (format!("\n`{}` is a production environment. Type its name to apply:", env.name), env.name.clone())
        } else {
            ("\nApply these changes? [y/N]".to_owned(), "y".to_owned())
        };
        if let Some(d) = &data {
            println!("\nThe app will use the tables of `{d}`. What was written to the ones it uses now stays there.");
        }
        if !yes && !confirm(&prompt, &expected) {
            return Err("cancelled".to_owned());
        }
        for p in &plans {
            p.domain.check()?;
        }
        for planned in &mut plans {
            if !planned.has_work() {
                continue;
            }
            let Planned { ctx, manifests, domain, changes, t, missing, .. } = planned;
            println!("\napplying {}:", ctx.target());
            // before the new version, if there is a place for them already
            let early = !missing.is_empty() && ctx.status().await?.deployed;
            if early {
                store_keys(ctx, missing, &values).await?;
            }
            if *changes || domain.has_work() {
                front::apply(ctx, manifests, &built, domain, *changes, &env.name).await?;
            }
            if !early {
                store_keys(ctx, missing, &values).await?;
            }
            // also when only the app changed: an extension may depend on it
            ctx.extensions(p, app, env, t, manifests, Phase::Apply).await?;
        }
        Ok(())
    })
}

pub(super) fn down(rt: &tokio::runtime::Runtime, p: &Project, manifest: &Value, app: &str, env: &Env<'_>, yes: bool, delete_data: bool) -> Result<(), String> {
    rt.block_on(async {
        let manifests = |t: &Value| Manifests::from_json(&front::with_secret(manifest.clone(), t));
        let what = if delete_data {
            "the app, its triggers, its extensions AND ALL DATA (tables, buckets, queues, secrets)"
        } else {
            "the app, its triggers and its extensions (data is kept)"
        };
        // every target is checked before anything is removed from any of them
        if delete_data {
            let mut locked = env.lock_data() == Some(true);
            for t in &env.targets {
                locked = locked || target_ctx(app, env, t, None).await?.data_locked(&manifests(t)?).await?;
            }
            if locked {
                return Err(format!(
                    "the data of environment `{0}` is locked, because it is or was production; nothing was removed.\n\
                     To delete the data anyway: add `.allow_data_deletion()` to the environment, run `rondine up {0}`, then \
                     try again. To remove only the app: `rondine down {0}`",
                    env.name
                ));
            }
        }
        println!("This removes {what} of environment `{}`.", env.name);
        // `--yes` is not enough to delete the data of a production environment
        let must_ask = !yes || (delete_data && env.production);
        if must_ask && !confirm(&format!("Type `{}` to continue:", env.name), &env.name) {
            return Err("cancelled".to_owned());
        }
        for t in &env.targets {
            let mut ctx = target_ctx(app, env, t, None).await?;
            let manifests = manifests(t)?;
            // a copy that is incomplete must not stop `down`
            let _ = ctx.use_data(&manifests, None).await;
            println!("{}:", ctx.target());
            ctx.extensions(p, app, env, t, &manifests, Phase::Down { delete_data }).await?;
            front::take_down(&ctx, env).await?;
            ctx.down(&manifests, delete_data, &log).await?;
        }
        Ok(())
    })
}

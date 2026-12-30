//! `rondine restore` and `rollback`: tables as they were at an earlier time.

use super::env::Env;
use super::plan::confirm;
use super::release::Manifests;
use super::target::{target_ctx, TargetCtx};
use super::{log, s};
use serde_json::Value;

pub(super) fn rollback(rt: &tokio::runtime::Runtime, app: &str, env: &Env<'_>, to: Option<String>, yes: bool) -> Result<(), String> {
    rt.block_on(async {
        let to = to.map(|t| rondine::restore::parse_time(&t)).transpose().map_err(s)?;
        let mut targets = Vec::new();
        for t in &env.targets {
            match target_ctx(app, env, t, None).await? {
                TargetCtx::Cloudflare(t, c) => targets.push((t, c)),
                ctx => {
                    return Err(format!("{} can't go back in place; use `rondine restore` and `rondine repoint`, or choose a target with `--target`", ctx.target()))
                }
            }
        }
        match to {
            Some(to) => println!("This takes the live tables of `{}` back to {to}. Everything written since is lost, unless you undo it.", env.name),
            None => println!("This takes back the last rollback of `{}`. Everything written since that rollback is lost.", env.name),
        }
        println!("The app is paused meanwhile: requests get a 503, queue messages wait, and schedules are skipped. Files stay as they are.");
        if (!yes || env.production) && !confirm(&format!("Type `{}` to continue:", env.name), &env.name) {
            return Err("cancelled".to_owned());
        }
        for (t, c) in &targets {
            println!("{}:", t.target);
            rondine_cloudflare::provision::rollback(c, t, to, &log).await.map_err(s)?;
        }
        if to.is_some() {
            println!("\nto take this back: rondine rollback {} --undo", env.name);
        }
        Ok(())
    })
}

pub(super) fn restore(rt: &tokio::runtime::Runtime, manifest: &Value, app: &str, env: &Env<'_>, to: String, yes: bool) -> Result<(), String> {
    rt.block_on(async {
        let to = rondine::restore::parse_time(&to).map_err(s)?;
        let manifests = Manifests::from_json(manifest)?;
        let name = rondine::restore::copy_name(to);
        println!("This restores the tables of `{}`, as they were at {to}, into the new copy `{name}`.", env.name);
        println!("The app keeps using the tables it has. The copy costs money until you delete it. Files aren't restored.");
        if !yes && !confirm("Continue? [y/N]", "y") {
            return Err("cancelled".to_owned());
        }
        for t in &env.targets {
            let mut ctx = target_ctx(app, env, t, None).await?;
            ctx.use_data(&manifests, None).await?;
            println!("{}:", ctx.target());
            ctx.restore(&manifests, to, &log).await?;
        }
        println!("\nlet the app use it with: rondine repoint {} --data {name}", env.name);
        Ok(())
    })
}

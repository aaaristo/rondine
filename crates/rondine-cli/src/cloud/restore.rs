//! `rondine restore` and `rollback`: tables as they were at an earlier time.

use super::plan::confirm;
use super::release::Manifests;
use super::target::{target_ctx, TargetCtx};
use super::{log, s, AppCtx};
use crate::solution::list;

/// The apps that have tables. In a project with several, says which these are.
fn with_tables<'a, 'b>(apps: &'b [AppCtx<'a>]) -> Result<Vec<&'b AppCtx<'a>>, String> {
    let out: Vec<&AppCtx<'_>> = apps.iter().filter(|a| a.has_tables() || !a.several).collect();
    if out.is_empty() {
        return Err("no app has tables".to_owned());
    }
    if out[0].several {
        println!("Apps with tables: {}", list(out.iter().map(|a| a.m.name.as_str())));
    }
    Ok(out)
}

pub(super) fn rollback(rt: &tokio::runtime::Runtime, apps: &[AppCtx<'_>], to: Option<String>, yes: bool) -> Result<(), String> {
    let apps = with_tables(apps)?;
    let env = &apps[0].env;
    rt.block_on(async {
        let to = to.map(|t| rondine::restore::parse_time(&t)).transpose().map_err(s)?;
        let mut targets = Vec::new();
        for a in &apps {
            for t in &a.env.targets {
                match target_ctx(&a.m.name, &a.env, t, None).await? {
                    TargetCtx::Cloudflare(t, c) => targets.push((*a, t, c)),
                    ctx => {
                        return Err(format!("{} can't go back in place; use `rondine restore` and `rondine repoint`, or choose a target with `--target`", ctx.target()))
                    }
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
        for (a, t, c) in &targets {
            println!("{}{}:", if a.several { format!("{} on ", a.m.name) } else { String::new() }, t.target);
            rondine_cloudflare::provision::rollback(c, t, to, &log).await.map_err(s)?;
        }
        if to.is_some() {
            println!("\nto take this back: rondine rollback {} --undo", env.name);
        }
        Ok(())
    })
}

pub(super) fn restore(rt: &tokio::runtime::Runtime, apps: &[AppCtx<'_>], to: String, yes: bool) -> Result<(), String> {
    let apps = with_tables(apps)?;
    let env = &apps[0].env;
    rt.block_on(async {
        let to = rondine::restore::parse_time(&to).map_err(s)?;
        let name = rondine::restore::copy_name(to);
        println!("This restores the tables of `{}`, as they were at {to}, into the new copy `{name}`.", env.name);
        println!("The app keeps using the tables it has. The copy costs money until you delete it. Files aren't restored.");
        if !yes && !confirm("Continue? [y/N]", "y") {
            return Err("cancelled".to_owned());
        }
        for a in &apps {
            a.heading();
            let manifests = Manifests::from_json(&a.manifest)?;
            for t in &a.env.targets {
                let mut ctx = target_ctx(&a.m.name, &a.env, t, None).await?;
                ctx.use_data(&manifests, None).await?;
                println!("{}:", ctx.target());
                ctx.restore(&manifests, to, &log).await?;
            }
        }
        let who = if apps.len() > 1 { "the apps use them" } else { "the app use it" };
        println!("\nlet {who} with: rondine repoint {} --data {name}", env.name);
        Ok(())
    })
}

//! What a deployed app does: `rondine status`, `logs`, `metrics` and `workflows`.

use super::env::Env;
use super::now;
use super::plan::confirm;
use super::release::Manifests;
use super::target::target_ctx;
use crate::logs;
use crate::metrics;
use serde_json::Value;

pub(super) fn status(rt: &tokio::runtime::Runtime, app: &str, env: &Env<'_>) -> Result<(), String> {
    rt.block_on(async {
        for t in &env.targets {
            let ctx = target_ctx(app, env, t, None).await?;
            let st = ctx.status().await?;
            println!("{} (account {}):", ctx.target(), st.account);
            if st.deployed {
                println!("  deployed   {}", st.last_modified.unwrap_or_default());
                println!("  code       {}", st.code.unwrap_or_default());
                println!("  url        {}", st.url.unwrap_or_default());
                let front = super::front::deployed(&ctx).await?;
                if let Some(setup) = front.setup {
                    let open = if front.required { "; the url above refuses everyone else" } else { "" };
                    println!("  domain     https://{}{open}", setup.domain);
                }
            } else {
                println!("  not deployed");
            }
        }
        Ok(())
    })
}

pub(super) fn operate(rt: &tokio::runtime::Runtime, app: &str, env: &Env<'_>, asked: &dyn super::Asks) -> Result<(), String> {
    rt.block_on(async {
        if !asked.is_list() && env.targets.len() > 1 {
            return Err(format!("`{}` has {} targets, and a run belongs to one of them; choose it with `--target`", env.name, env.targets.len()));
        }
        if let Some(question) = asked.question() {
            if !confirm(&question, "y") {
                return Err("cancelled".to_owned());
            }
        }
        let op = asked.operation()?;
        let mut targets = Vec::new();
        for t in &env.targets {
            targets.push(target_ctx(app, env, t, None).await?);
        }
        let answers = futures::future::join_all(targets.iter().map(|t| t.operate(&op))).await;
        let mut failed = Vec::new();
        for (t, answer) in targets.iter().zip(answers) {
            if targets.len() > 1 {
                println!("{}:", t.target());
            }
            match answer {
                Ok(v) => asked.print(v, now())?.iter().for_each(|l| println!("{l}")),
                // one cloud's trouble doesn't hide the others
                Err(e) if targets.len() > 1 => {
                    println!("  {e}");
                    failed.push(t.target().to_owned());
                }
                Err(e) => return Err(e),
            }
        }
        if failed.is_empty() { Ok(()) } else { Err(format!("cannot read the runs of {}", failed.join(", "))) }
    })
}

pub(super) fn metrics(rt: &tokio::runtime::Runtime, manifest: &Value, app: &str, env: &Env<'_>, since: String) -> Result<(), String> {
    let until = now();
    let w = rondine::metrics::Window { since: until - logs::parse_since(&since)?, until };
    rt.block_on(async {
        let manifests = Manifests::from_json(manifest)?;
        let mut targets = Vec::new();
        for t in &env.targets {
            targets.push(target_ctx(app, env, t, None).await?);
        }
        let read = targets.iter().map(|t| async {
            let q = rondine::log::Query { since: w.since, trace: None };
            let lines = async { if t.keeps_logs() { Some(t.logs(&q, until).await) } else { None } };
            futures::join!(t.metrics(&manifests, w), lines)
        });
        let mut failed = 0;
        for (t, (cloud, lines)) in targets.iter().zip(futures::future::join_all(read).await) {
            println!("{} (last {since}):", t.target());
            match cloud {
                Ok(m) => metrics::from_cloud(&m).iter().for_each(|l| println!("{}", l.trim_end())),
                // one cloud's trouble doesn't hide the others
                Err(e) => {
                    println!("  {e}");
                    failed += 1;
                }
            }
            println!();
            match lines {
                Some(Ok(lines)) => {
                    let rows = metrics::from_logs(&lines);
                    rows.iter().for_each(|l| println!("{}", l.trim_end()));
                    if let (true, Some(a), Some(b)) = (lines.len() >= rondine::log::MAX_STORED, lines.first(), lines.last()) {
                        println!("  only from {} lines, {} to {}; the numbers above are complete", lines.len(), a.time, b.time);
                    }
                    if !rows.is_empty() {
                        println!();
                    }
                }
                Some(Err(e)) => println!("  could not read the logs: {e}\n"),
                None => {}
            }
        }
        if failed > 0 {
            return Err(format!("cannot read the metrics of {failed} of {} targets", targets.len()));
        }
        Ok(())
    })
}

pub(super) fn logs(rt: &tokio::runtime::Runtime, app: &str, env: &Env<'_>, o: logs::Options) -> Result<(), String> {
    let level = o.level.as_deref().map(logs::parse_level).transpose()?;
    let trace = o.trace.as_deref().map(logs::parse_trace).transpose()?;
    let start = now() - logs::parse_since(&o.since)?;
    rt.block_on(async {
        let mut targets = Vec::new();
        for t in &env.targets {
            let t = target_ctx(app, env, t, None).await?;
            if t.keeps_logs() {
                targets.push(t);
            } else {
                eprintln!("{}: logs are turned off (`.no_logs()`)", t.target());
            }
        }
        if targets.is_empty() {
            return Err("no target of this environment keeps logs".to_owned());
        }
        let width = targets.iter().map(|t| t.target().len()).max().unwrap_or(0);
        let (mut printer, mut since, mut first) = (logs::Printer::default(), start, true);
        let look = async {
            loop {
                let (mut lines, mut failed) = (Vec::new(), 0);
                let at = now();
                for t in &targets {
                    match t.logs(&rondine::log::Query { since, trace: trace.clone() }, at).await {
                        Ok(found) => {
                            if found.len() >= rondine::log::MAX_STORED {
                                eprintln!("{}: only {} lines are shown; use a shorter --since or --trace", t.target(), found.len());
                            }
                            lines.extend(found.into_iter().map(|l| (t.target().to_owned(), l)));
                        }
                        // one cloud's trouble doesn't hide the lines of the others
                        Err(e) => {
                            eprintln!("{}: {e}", t.target());
                            failed += 1;
                        }
                    }
                }
                for line in printer.next(lines, logs::Wanted { level, run: o.run.as_deref() }, width) {
                    println!("{line}");
                }
                if failed > 0 && (!o.follow || (first && failed == targets.len())) {
                    return Err(format!("cannot read the logs of {failed} of {} targets", targets.len()));
                }
                if !o.follow {
                    return Ok(());
                }
                (since, first) = (logs::next_since(start, at), false);
                tokio::time::sleep(logs::POLL).await;
            }
        };
        tokio::select! {
            done = look => done,
            // the usual end of --follow: return, so that a temporary Cloudflare token is deleted
            _ = tokio::signal::ctrl_c(), if o.follow => Ok(()),
        }
    })
}

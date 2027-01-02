//! `rondine export` and `rondine import`: the loops of [`rondine::transfer`] against deployed apps, and against local
//! ones that `rondine start` runs. The apps do the copying; this sends the steps and keeps how far an import is.

use super::env::{select, Env};
use super::plan::confirm;
use super::target::{target_ctx, TargetCtx};
use super::{now, runtime, s, Selection};
use crate::solution::{self, Member};
use crate::project::Project;
use rondine::transfer::{self, Ask, ExportOptions, ImportOptions, Keeps, Progress, Step};
use rondine::{Error, ErrorKind};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub struct Export {
    pub bucket: String,
    pub name: Option<String>,
    pub since: Option<String>,
    pub with_files: bool,
    pub tables: Option<Vec<String>>,
    pub buckets: Option<Vec<String>>,
    pub parallel: usize,
    pub restart: bool,
}

pub struct Import {
    /// The environment and target that have the export and the files; `None`: the destination's own bucket.
    pub from: Option<Selection>,
    pub bucket: String,
    pub name: String,
    pub tables: Option<Vec<String>>,
    pub buckets: Option<Vec<String>>,
    pub no_files: bool,
    pub all_files: bool,
    pub copy_keys: bool,
    pub parallel: usize,
    pub yes: bool,
}

/// Pages of a scan per step on Cloudflare: a page asks up to 24 Durable Objects, and a registry.
const CLOUDFLARE_PAGES: usize = 30;
/// Lines of an import per step on Cloudflare.
const CLOUDFLARE_LINES: usize = 200;

/// One app: a deployed target, or a region of a local environment.
enum Endpoint {
    Cloud(Box<TargetCtx>),
    /// The data folder of a local region.
    Local(PathBuf),
}

struct App {
    /// `<environment>/<target>`, for messages and the file with the progress.
    label: String,
    endpoint: Endpoint,
}

#[async_trait::async_trait]
impl transfer::Target for App {
    /// Sends one step, and again if the way to the app failed: every step can be repeated.
    async fn ask(&self, mut ask: Ask) -> rondine::Result<Value> {
        // A Worker may make 1000 requests to other services per invocation, and each document it reads or writes
        // is at least one: to its partition's Durable Object, and to D1 for index entries.
        if let (Endpoint::Cloud(ctx), Some(step)) = (&self.endpoint, ask.step_mut()) {
            if matches!(**ctx, TargetCtx::Cloudflare(..)) {
                step.pages = step.pages.min(CLOUDFLARE_PAGES);
                step.lines = step.lines.min(CLOUDFLARE_LINES);
            }
        }
        let input = serde_json::to_value(&ask).map_err(|e| Error::internal(e.to_string()))?;
        let op = rondine::operate::Operation { name: transfer::OPERATION.to_owned(), input };
        let mut wait = Duration::from_secs(1);
        for attempt in 1.. {
            let answer = match &self.endpoint {
                Endpoint::Cloud(ctx) => ctx.operate_kept(&op).await,
                Endpoint::Local(dir) => ask_local(dir, &op).await,
            };
            match answer {
                Err(e) if transfer::passes(&e) && attempt < 6 => {
                    eprintln!("    {}: {}; again in {}s", self.label, e.message(), wait.as_secs());
                    tokio::time::sleep(wait).await;
                    wait *= 2;
                }
                Err(e) => return Err(Error::new(e.kind(), format!("{}: {}", self.label, e.message()))),
                Ok(v) => return Ok(v),
            }
        }
        unreachable!()
    }
}

/// A local app takes commands from whoever can write into its data folder: the ticket is a file there.
async fn ask_local(dir: &Path, op: &rondine::operate::Operation) -> rondine::Result<Value> {
    use sha2::{Digest, Sha256};
    let not_running = || Error::invalid(format!("no app is running on the data in {}; start it with `rondine start`", dir.display()));
    let address = std::fs::read_to_string(dir.join(rondine::operate::LOCAL_ADDRESS_FILE)).map_err(|_| not_running())?;
    let mut random = [0u8; 32];
    getrandom::getrandom(&mut random).map_err(|e| Error::internal(format!("no randomness for a ticket: {e}")))?;
    let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let (key, tickets) = (hex(&random), dir.join(rondine::operate::LOCAL_TICKETS_DIR));
    let hash = hex(&Sha256::digest(key.as_bytes()));
    let ticket = rondine::operate::Ticket::new(hash.clone(), now());
    std::fs::create_dir_all(&tickets).and_then(|()| std::fs::write(tickets.join(&hash), serde_json::to_vec(&ticket).unwrap_or_default())).map_err(|e| Error::internal(format!("{}: {e}", tickets.display())))?;
    let mut headers = rondine::http::HeaderMap::new();
    headers.insert(rondine::operate::KEY_HEADER, key.parse().map_err(|_| Error::internal("malformed ticket"))?);
    headers.insert("content-type", rondine::http::HeaderValue::from_static("application/json"));
    let req = rondine::fetch::FetchRequest {
        method: rondine::http::Method::POST,
        url: format!("{}{}", address.trim(), rondine::operate::ROUTE),
        headers,
        body: serde_json::to_vec(op).map_err(|e| Error::internal(e.to_string()))?.into(),
        timeout: Duration::from_secs(120),
        follow_redirects: false,
        service: None,
        confidential: true,
        public_only: false,
    };
    let answer = rondine_fetch::fetch(req).await;
    let _ = std::fs::remove_file(tickets.join(&hash));
    match answer {
        Ok(res) => rondine::operate::Answer::from_http(res.status.as_u16(), &res.body),
        // the address is of an app that has stopped
        Err(e) if e.kind() == ErrorKind::Unavailable => Err(not_running()),
        Err(e) => Err(e),
    }
}

/// The one app of the selection.
async fn app_of(p: &Project, app: &str, env: &Env<'_>, sel: &Selection) -> Result<App, String> {
    if env.local {
        // a local environment is one target with regions that replicate to each other: any of them has the data
        let local = p.folder("local");
        let region = match &sel.target {
            Some(region) => region.clone(),
            None => ["local", "local-a"].into_iter().find(|r| local.join(r).is_dir()).unwrap_or("local").to_owned(),
        };
        if !local.join(&region).is_dir() {
            return Err(format!("`{}` has no region `{region}` with data; `rondine start` names its regions when it starts", env.name));
        }
        return Ok(App { label: format!("{}/{region}", env.name), endpoint: Endpoint::Local(local.join(&region)) });
    }
    let cloud: Vec<&&Value> = env.targets.iter().filter(|t| t["provider"] != "local").collect();
    match cloud.as_slice() {
        [t] => {
            let ctx = target_ctx(app, env, t, None).await?;
            Ok(App { label: format!("{}/{}", env.name, ctx.target()), endpoint: Endpoint::Cloud(Box::new(ctx)) })
        }
        _ => Err(format!(
            "`{}` has {} targets; choose the one to copy with `--target`. Tables that replicate arrive at the others by themselves, and for the rest run the command once per target",
            env.name,
            cloud.len()
        )),
    }
}

/// The environment of a selection. In a local one `--target` names a region, such as `local-b`.
fn env_of<'a>(root: &Path, d: &'a Value, sel: &Selection) -> Result<Env<'a>, String> {
    match select(root, d, sel) {
        Ok(env) => Ok(env),
        Err(e) => match select(root, d, &Selection { app: sel.app.clone(), env: sel.env.clone(), target: None }) {
            Ok(env) if env.local => Ok(env),
            _ => Err(e),
        },
    }
}

/// The one app that is copied.
fn one_app(sol: &solution::Solution) -> Result<&Member, String> {
    match &sol.chosen[..] {
        [one] => Ok(&sol.members[*one]),
        _ => Err("this project has several apps, and an export or import is of one; choose it with `--app`".to_owned()),
    }
}

fn say(line: String) {
    println!("    {line}");
}

/// The time of `--since`, and whether it was given as a distance from now.
fn parse_since(since: Option<&str>) -> Result<Option<(rondine::Timestamp, bool)>, String> {
    let Some(text) = since else { return Ok(None) };
    match rondine::Timestamp::parse_rfc3339(text) {
        Some(at) => Ok(Some((at, false))),
        None => {
            let back = crate::logs::parse_since(text).map_err(|_| format!("`--since {text}`: give a time such as 2027-01-01T10:00:00Z, or how far back, such as 2h or 3d"))?;
            Ok(Some((now() - back, true)))
        }
    }
}

/// A name for an export that has none: the day and the time.
fn default_name() -> String {
    let text = now().to_string();
    format!("export-{}", text[..19].replace(':', "").replace('T', "-"))
}

pub fn export(p: &Project, sel: Selection, o: Export) -> Result<(), String> {
    let sol = solution::read(p, sel.app.as_deref())?;
    let m = one_app(&sol)?;
    let (p, app, d) = (&m.p, m.name.clone(), &m.d);
    let env = env_of(&p.root, d, &sel)?;
    let since = parse_since(o.since.as_deref())?;
    let name = o.name.unwrap_or_else(default_name);
    runtime()?.block_on(async {
        let source = app_of(p, &app, &env, &sel).await?;
        println!("rondine: exporting {} into the bucket `{}` as `{name}`", source.label, o.bucket);
        // `--since 2h` is another time on every run: an export that goes on keeps the time of its first run
        let since = match since {
            Some((_, true)) if !o.restart => match transfer::show(&source, &o.bucket, &name).await.map_err(|e| e.message().to_owned())? {
                Some(m) if m.since.is_some() => {
                    println!("  going on with the export that was started at {}: changes since {}", m.started_at, m.since.map(|s| s.to_string()).unwrap_or_default());
                    m.since
                }
                _ => since.map(|(at, _)| at),
            },
            other => other.map(|(at, _)| at),
        };
        let options = ExportOptions {
            bucket: o.bucket.clone(),
            name: name.clone(),
            tables: o.tables,
            buckets: o.buckets,
            since,
            with_files: o.with_files,
            restart: o.restart,
            parallel: o.parallel,
            step: Step::default(),
        };
        let m = transfer::export(&source, &options, &say).await.map_err(|e| format!("{}\nRun the same command with `--name {name}` to go on where it stopped.", e.message()))?;
        let docs: u64 = m.tables.values().map(|t| t.docs).sum();
        println!("  {docs} documents of {} tables are in `{}/{name}/`", m.tables.len(), o.bucket);
        match m.with_files() {
            true => println!("  {} files are in `{}/{name}/files/`", m.files.values().map(|f| f.files).sum::<u64>(), o.bucket),
            false if !m.buckets.is_empty() => println!("  the files of {} stay where they are: `rondine import --from {}` copies them from there", m.buckets.join(", "), env.name),
            false => {}
        }
        println!("  import it with: rondine import <env> --from {} --bucket {} --name {name}", env.name, o.bucket);
        Ok(())
    })
}

/// How far an import is, in `.rondine/transfers/`.
struct InFile(PathBuf);

impl Keeps for InFile {
    fn load(&self) -> Progress {
        std::fs::read(&self.0).ok().and_then(|t| serde_json::from_slice(&t).ok()).unwrap_or_default()
    }
    fn save(&self, progress: &Progress) {
        let write = || {
            std::fs::create_dir_all(self.0.parent().unwrap_or(Path::new(".")))?;
            let tmp = self.0.with_extension("tmp");
            std::fs::write(&tmp, serde_json::to_vec(progress).unwrap_or_default())?;
            std::fs::rename(tmp, &self.0)
        };
        if let Err(e) = write() {
            eprintln!("warning: cannot write {}: {e}; an interrupted import would start over", self.0.display());
        }
    }
}

pub fn import(p: &Project, sel: Selection, o: Import) -> Result<(), String> {
    let sol = solution::read(p, sel.app.as_deref())?;
    let m = one_app(&sol)?;
    let (p, app, d) = (&m.p, m.name.clone(), &m.d);
    let env = env_of(&p.root, d, &sel)?;
    let from_env = match &o.from {
        Some(from) => Some(env_of(&p.root, d, from)?),
        None => None,
    };
    runtime()?.block_on(async {
        let dest = app_of(p, &app, &env, &sel).await?;
        let source = match (&o.from, &from_env) {
            (Some(from), Some(from_env)) => Some(app_of(p, &app, from_env, from).await?),
            _ => None,
        };
        if source.as_ref().is_some_and(|s| s.label == dest.label) {
            return Err(format!("{} is both the source and the destination", dest.label));
        }
        let has = source.as_ref().unwrap_or(&dest);
        let manifest = transfer::show(has, &o.bucket, &o.name).await.map_err(|e| e.message().to_owned())?;
        let what = match &manifest {
            Some(m) => format!("{} documents of {} tables, exported from `{}` at {}", m.tables.values().map(|t| t.docs).sum::<u64>(), m.tables.len(), m.app, m.started_at),
            None => "files that Rondine didn't write".to_owned(),
        };
        println!("rondine: importing `{}/{}` of {} into {}: {what}", o.bucket, o.name, has.label, dest.label);
        if env.production && !o.yes && !confirm(&format!("`{}` is a production environment. Documents that are older there are replaced. Type its name to go on:", env.name), &env.name) {
            return Err("cancelled".to_owned());
        }
        if o.copy_keys {
            let numbers: Vec<u32> = manifest.iter().flat_map(|m| m.keys.keys()).filter_map(|n| n.parse().ok()).collect();
            match (&source, &from_env) {
                (Some(source), Some(from_env)) if !numbers.is_empty() => copy_keys(p, source, from_env, &dest, &env, &numbers, o.yes).await?,
                (Some(_), _) => println!("  the export has no encrypted fields, so there are no keys to copy"),
                _ => return Err("`--copy-keys` needs `--from`: the keys are read from the source".to_owned()),
            }
        }
        let keeps = InFile(p.folder("transfers").join(format!("{}-{}.json", dest.label.replace('/', "-"), o.name)));
        let (bucket, name) = (o.bucket.clone(), o.name.clone());
        let options = ImportOptions { bucket: o.bucket, name: o.name, tables: o.tables, buckets: o.buckets, no_files: o.no_files, all_files: o.all_files, parallel: o.parallel, step: Step::default() };
        let source = source.as_ref().map(|s| s as &dyn transfer::Target);
        let done = transfer::import(&dest, source, &options, &keeps, &say).await.map_err(|e| format!("{}\nRun the same command again to go on where it stopped.", e.message()))?;
        // it is complete: a later run looks at everything again, which finds what is new at the source
        let _ = std::fs::remove_file(&keeps.0);
        if manifest.is_none() && done.applied + done.unchanged + done.files + done.files_skipped == 0 {
            return Err(format!("there is nothing to import in `{bucket}/{name}/` of {}: documents go to `{name}/tables/<table>/*.jsonl`, files to `{name}/files/<bucket>/`", has.label));
        }
        println!("  documents: {} written, {} were there in this version or a newer one", done.applied, done.unchanged);
        println!("  files: {} copied ({} bytes), {} were there with the same size", done.files, done.bytes, done.files_skipped);
        println!("  not copied: messages in queues, runs of workflows and jobs, schedules; see docs/design/export-import.md");
        Ok(())
    })
}

/// Gives the destination the encryption keys of the source, so that it can read the encrypted fields it imports.
async fn copy_keys(p: &Project, source: &App, from_env: &Env<'_>, dest: &App, env: &Env<'_>, numbers: &[u32], yes: bool) -> Result<(), String> {
    let names: Vec<String> = numbers.iter().map(|n| rondine::encrypted::key_name(*n)).collect();
    let question = format!(
        "This stores the encryption key{} {} of {} in {}, in place of any it has. What is encrypted there with another key can't be read afterwards. Go on? [y/N]",
        if names.len() == 1 { "" } else { "s" },
        names.join(", "),
        source.label,
        dest.label
    );
    if !yes && !confirm(&question, "y") {
        return Err("cancelled".to_owned());
    }
    let declared = env.json["encryption_keys"].as_u64().unwrap_or(1);
    if !env.local && numbers.iter().any(|n| u64::from(*n) > declared) {
        return Err(format!("the export uses {} encryption keys and `{}` declares {declared}; declare as many as `{}` has, and deploy", numbers.len(), env.name, from_env.name));
    }
    let local_path = p.local_secrets();
    let local_secrets = || -> std::collections::BTreeMap<String, String> { std::fs::read_to_string(&local_path).ok().and_then(|t| serde_json::from_str(&t).ok()).unwrap_or_default() };
    for name in &names {
        let value = match &source.endpoint {
            Endpoint::Cloud(ctx) => ctx.key_value(name).await?.ok_or_else(|| format!("{} doesn't let anyone read `{name}` again (Cloudflare never does); store the same value at the destination with `rondine secret set`", source.label))?,
            Endpoint::Local(_) => local_secrets().get(name).cloned().ok_or_else(|| format!("the local environment has no `{name}` of its own: it uses a key that is only for development, which is not copied"))?,
        };
        rondine::encrypted::parse_key(&value).map_err(|e| format!("{}: `{name}`: {e}", source.label))?;
        match &dest.endpoint {
            Endpoint::Cloud(ctx) => {
                ctx.secret_set(name, &value).await?;
            }
            Endpoint::Local(_) => {
                let mut all = local_secrets();
                all.insert(name.clone(), value);
                std::fs::write(&local_path, serde_json::to_string_pretty(&all).map_err(s)?).map_err(s)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(&local_path, std::fs::Permissions::from_mode(0o600));
                }
            }
        }
        println!("  `{name}` is stored in {}", dest.label);
    }
    if matches!(dest.endpoint, Endpoint::Local(_)) {
        return Err("the keys are stored; restart `rondine start` so that the app reads them, and run the command again without `--copy-keys`".to_owned());
    }
    Ok(())
}

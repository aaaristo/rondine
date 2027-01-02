use crate::extension::vars_of;
use crate::topology::{Env, Environments, Mesh, Target};
use rondine::app::{Cloud, Manifest};
use rondine::entity::Replicate;
use rondine::names::validate_resource_name;
use rondine::schedule::RunPolicy;
use rondine::sign_in::TakesUser;
use rondine::ResourceKind;
use std::collections::HashSet;

/// The periods CloudWatch Logs accepts.
const AWS_LOG_DAYS: [u32; 22] = [1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653];

/// What a cloud doesn't offer.
fn compute_problems(provider: &str, c: &rondine::compute::Compute) -> Vec<String> {
    let mut out = Vec::new();
    let mut within = |what: &str, v: Option<u32>, min: u32, max: u32, unit: &str| {
        if let Some(v) = v.filter(|v| !(min..=max).contains(v)) {
            out.push(format!("{what} is {v}{unit}, but {min} to {max}{unit} are possible"));
        }
    };
    within("`max_instances`", c.max_instances, 1, 1000, "");
    within("`requests_per_instance`", c.requests_per_instance, 1, 1000, "");
    within("`always_on`", c.always_on, 1, c.max_instances.unwrap_or(1000), "");
    match provider {
        "aws" => within("the memory", c.memory_mb, 128, 10_240, " MB"),
        "gcp" => within("the memory", c.memory_mb, 512, 32_768, " MB"),
        "k8s" => within("the memory", c.memory_mb, 128, 1_048_576, " MB"),
        "azure" => {
            if let Some(m) = c.memory_mb.filter(|m| ![512, 2048, 4096].contains(m)) {
                out.push(format!("the memory is {m} MB, but only 512, 2048 or 4096 MB are possible"));
            }
        }
        _ => {}
    }
    out
}

fn k8s_problems(t: &crate::k8s::K8sTarget) -> Vec<String> {
    use crate::providers::k8s::AppPostgres;
    let (o, mut out) = (&t.options, Vec::new());
    for (of, p) in [("", &o.pods), (" of `.work(..)`", &o.work)] {
        let size = rondine::compute::Compute { memory_mb: p.memory_mb, max_instances: p.max_instances, requests_per_instance: p.requests_per_instance, always_on: None };
        out.extend(compute_problems("k8s", &size).into_iter().map(|e| format!("{e}{of}")));
        for (what, cpus) in [("cpu", p.cpu), ("cpu_limit", p.cpu_limit)] {
            if cpus.is_some_and(|c| !(0.01..=1000.0).contains(&c)) {
                out.push(format!("`.{what}(..)`{of} is 0.01 to 1000"));
            }
        }
        let (cpu, limit) = (p.cpu.or(o.pods.cpu).unwrap_or(0.1), p.cpu_limit.or(o.pods.cpu_limit));
        if limit.is_some_and(|l| l < cpu) {
            out.push(format!("`.cpu_limit(..)`{of} is less than the {cpu} CPUs that a pod is sure to get"));
        }
        for (what, seconds) in [("scale_to_zero_after", p.scale_to_zero_after), ("scale_down_delay", p.scale_down_delay)] {
            if seconds.is_some_and(|s| s > 3600) {
                out.push(format!("`.{what}(..)`{of} is at most an hour"));
            }
        }
    }
    if o.patches.iter().any(|(_, p)| !p.is_object()) {
        out.push("a `.patch(..)` is not an object of fields".into());
    }
    if let AppPostgres::Dedicated(p) = &o.postgres {
        out.extend(crate::k8s::postgres_problems(p));
    }
    if o.storage.as_ref().is_some_and(|s| !s.is_address()) {
        out.push("`s3(..)` is the address of the storage without a bucket, such as `https://s3.example.com`".into());
    }
    out
}

/// Checks a topology against the app before anything is deployed.
pub fn check(manifest: &Manifest, envs: &Environments) -> Vec<String> {
    let mut errs = Vec::new();
    if envs.envs.is_empty() {
        errs.push("no environments are defined".to_owned());
    }
    if let Some(d) = &envs.default_env {
        if envs.get(d).is_none() {
            errs.push(format!("default environment `{d}` is not defined"));
        }
    }
    if let Some(dir) = &envs.assets {
        use std::path::{Component, Path};
        let inside = Path::new(dir).components().all(|c| matches!(c, Component::Normal(_)));
        if dir.is_empty() || !inside {
            errs.push(format!("assets folder `{dir}` must be a folder inside the workspace, such as `web/dist`"));
        }
    }
    let mut env_names = HashSet::new();
    for (name, env) in &envs.envs {
        let p = |m: String| format!("env `{name}`: {m}");
        if let Err(e) = validate_resource_name("environment", name) {
            errs.push(e);
        }
        if !env_names.insert(name.as_str()) {
            errs.push(format!("environment `{name}` is defined twice"));
        }
        if env.targets.is_empty() {
            errs.push(p("has no targets".to_owned()));
        }
        let mut names = HashSet::new();
        let mut locals = 0;
        for t in &env.targets {
            if let Err(e) = validate_resource_name("target", t.name()) {
                errs.push(p(e));
            }
            if !names.insert(t.name()) {
                errs.push(p(format!("target `{}` appears twice", t.name())));
            }
            if matches!(t, Target::Local(_)) {
                locals += 1;
            }
            let account_hint = match t {
                Target::Aws(_) => Some("its AWS account with `.account(..)`"),
                Target::Azure(_) => Some("its Azure subscription with `.subscription(..)`"),
                Target::Gcp(_) => Some("its GCP project with `.project(..)`"),
                Target::Cloudflare(_) => Some("its Cloudflare account id with `.account(..)`"),
                Target::K8s(_) => Some("its cluster with `.context(..)`, a context of your kubeconfig"),
                _ => None,
            };
            if let (Some(hint), None) = (account_hint, t.account()) {
                errs.push(p(format!("target `{}` must declare {hint}", t.name())));
            }
            if let Some(needs_region) = match t {
                Target::Aws(t) => Some(t.region.is_none()),
                Target::Azure(t) => Some(t.region.is_none()),
                Target::Gcp(t) => Some(t.region.is_none()),
                _ => None,
            } {
                if needs_region {
                    errs.push(p(format!("target `{}` needs a region", t.name())));
                }
            }
            for b in t.bindings() {
                let known = match b.resource.kind {
                    ResourceKind::Table => manifest.tables.iter().any(|x| x.name == b.resource.name),
                    ResourceKind::Bucket => manifest.buckets.iter().any(|x| x.name == b.resource.name),
                    ResourceKind::Queue => manifest.queues.iter().any(|x| x.name == b.resource.name),
                };
                if !known {
                    errs.push(p(format!(
                        "target `{}` binds {:?} `{}`, which app() does not register",
                        t.name(),
                        b.resource.kind,
                        b.resource.name
                    )));
                }
            }
        }
        if locals > 1 {
            errs.push(p("has more than one local target".to_owned()));
        }
        if locals > 0 && env.targets.len() > locals {
            errs.push(p("mixes a local target with cloud targets; use separate environments".to_owned()));
        }
        if let Some(n) = env.encryption_keys {
            if !(1..=rondine::encrypted::MAX_KEYS).contains(&n) {
                errs.push(p(format!("has {n} encryption keys; 1 to {} are allowed", rondine::encrypted::MAX_KEYS)));
            } else if manifest.tables.iter().all(|t| t.encrypted.is_empty()) {
                errs.push(p("has `.encryption_keys(..)`, but the app has no encrypted field".to_owned()));
            }
        }
        // configuration: everything declared is provided, nothing undeclared is set
        for var in env.vars.keys() {
            if !manifest.vars.iter().any(|v| v.name == var) {
                errs.push(p(format!("sets variable `{var}`, which the app does not declare")));
            }
        }
        let mut from_targets = Vec::new();
        for t in &env.targets {
            let mut ext_names = HashSet::new();
            for e in t.extensions() {
                if let Err(e) = validate_resource_name("extension", e.name()) {
                    errs.push(p(e));
                }
                if !ext_names.insert(e.name()) {
                    errs.push(p(format!("target `{}` has two extensions named `{}`", t.name(), e.name())));
                }
            }
            for var in t.vars().keys().filter(|var| !manifest.vars.iter().any(|v| v.name == **var)) {
                errs.push(p(format!("sets variable `{var}` on target `{}`, which the app does not declare", t.name())));
            }
            let mut provided: HashSet<String> = t.vars().keys().cloned().collect();
            for (ext, var, _) in vars_of(&manifest.app, name, env, t) {
                let who = format!("extension `{ext}` of target `{}` provides `{var}`", t.name());
                if !manifest.vars.iter().any(|v| v.name == var) {
                    errs.push(p(format!("{who}, which the app does not declare with `.var(..)`")));
                }
                if env.vars.contains_key(&var) || provided.contains(&var) {
                    errs.push(p(format!("{who}, which is already set")));
                }
                provided.insert(var);
            }
            let cloud = Cloud::named(t.provider());
            provided.extend(manifest.vars.iter().filter(|v| v.default_on(cloud).is_some()).map(|v| v.name.to_owned()));
            from_targets.push(provided);
        }
        for v in manifest.vars.iter().filter(|v| v.default.is_none()) {
            let targets_do = !from_targets.is_empty() && from_targets.iter().all(|p| p.contains(v.name));
            if !env.vars.contains_key(v.name) && !targets_do {
                errs.push(p(format!("does not set the required variable `{}`", v.name)));
            }
        }
        let mut own = env.own_secrets();
        own.extend(model_keys(manifest, name, env));
        for s in &own {
            if manifest.secrets.iter().any(|x| x.name == s) && env.sign_in.iter().flat_map(|c| &c.exchange).any(|x| x.client_secret == *s) {
                errs.push(p(format!("exchanges tokens with the secret `{s}`, which the app declares too; it belongs to the environment only")));
            }
        }
        for name in env.sign_in.iter().flat_map(|c| &c.exchange).flat_map(|x| x.mcp.keys()) {
            if !manifest.mcp.contains(&name.as_str()) {
                errs.push(p(format!("exchanges tokens for the MCP server `{name}`, which the app does not use (add it to `App::mcp`)")));
            }
        }
        for name in env.sign_in.iter().flat_map(|c| &c.exchange).flat_map(|x| x.apps.keys()) {
            if !manifest.calls.contains(&name.as_str()) {
                errs.push(p(format!("exchanges tokens for `{name}`, but the app does not call it (add `.calls(\"{name}\")`)")));
            }
            if env.callees.get(name).and_then(|c| c.url.as_ref()).is_some_and(|u| u.starts_with("https://")) {
                errs.push(p(format!("exchanges tokens for `{name}`, which is called by its address. It can't tell who is calling then, so it accepts no users from other apps")));
            }
        }
        if let Some(t) = &env.telemetry {
            errs.extend(t.problems().into_iter().map(|e| p(format!("sends telemetry, but {e}"))));
        }
        if let Some(e) = manifest.endpoints.iter().find(|e| e.tool.is_some()).filter(|_| env.private) {
            errs.push(p(format!("the endpoint `{}` is a tool for MCP clients, but the app is private, so none could reach it", e.name)));
        }
        let takes_user = manifest.endpoints.iter().find(|e| e.user != TakesUser::No);
        let in_a_cloud = env.targets.iter().any(|t| !matches!(t, Target::Local(_)));
        match (&env.sign_in, takes_user) {
            (Some(c), user) => {
                errs.extend(c.problems().into_iter().map(|e| p(format!("signs users in, but {e}"))));
                if c.is_local() && in_a_cloud {
                    errs.push(p(format!("signs users in with `{}`, which only exists on this computer", c.issuer)));
                }
                if user.is_none() {
                    errs.push(p("has `.sign_in(..)`, but no endpoint takes a `User`, so all of them are open to everyone".to_owned()));
                }
            }
            (None, Some(e)) if in_a_cloud => {
                errs.push(p(format!("does not say who signs users in, but endpoint `{}` takes a `User` (add `.sign_in(oidc(..).audience(..))`)", e.name)));
            }
            _ => {}
        }
        for s in &env.secrets {
            if !manifest.secrets.iter().any(|x| x.name == s) && !own.contains(s) {
                errs.push(p(format!("provides secret `{s}`, which the app does not declare")));
            }
        }
        // the setting of each model and mailer on each target
        let mut chosen = Vec::new();
        let setting_of = |t: &Target, var: &str| {
            let default = manifest.vars.iter().find(|v| v.name == var).and_then(|v| v.default_on(Cloud::named(t.provider()))).unwrap_or_default();
            let from_extension = vars_of(&manifest.app, name, env, t).into_iter().find(|(_, x, _)| x == var).map(|(_, _, v)| v);
            t.vars().get(var).or(env.vars.get(var)).cloned().or(from_extension).unwrap_or_else(|| default.to_owned())
        };
        for m in &manifest.models {
            for t in &env.targets {
                let setting = setting_of(t, m.var);
                if m.list {
                    let models = rondine::hosted::list(&setting).unwrap_or_else(|e| {
                        errs.push(p(format!("`{}` on target `{}`: {}", m.var, t.name(), e.message())));
                        Vec::new()
                    });
                    // without a model that uses it, the key isn't needed
                    chosen.push((false, m.key.map(str::to_owned)));
                    for x in models {
                        match rondine::hosted::parse(x.setting) {
                            Some(h) if h.provider != t.provider() => errs.push(p(format!(
                                "`{}` lists `{}`, but target `{}` has no `{}`: it is part of {}. Give this target a list of its own with `.var(\"{}\", ..)`",
                                m.var,
                                x.name,
                                t.name(),
                                h.service,
                                h.provider.to_uppercase(),
                                m.var
                            ))),
                            Some(_) => {}
                            None => {
                                let key = x.key.or(m.key);
                                if let Some(k) = x.key.filter(|k| !env.secrets.contains(*k)) {
                                    errs.push(p(format!("lists the model `{}` with the secret `{k}`, but does not provide it (add `.secret(\"{k}\")`)", x.name)));
                                }
                                chosen.push((true, key.map(str::to_owned)));
                            }
                        }
                    }
                    continue;
                }
                if let Some(h) = rondine::hosted::parse(&setting).filter(|h| h.provider != t.provider()) {
                    errs.push(p(format!(
                        "`{}` is `{setting}`, but target `{}` has no `{}`: it is part of {}. Choose another model with `.var(\"{}\", ..)`, on the environment or on this target",
                        m.var,
                        t.name(),
                        h.service,
                        h.provider.to_uppercase(),
                        m.var
                    )));
                }
                chosen.push((rondine::hosted::parse(&setting).is_none(), m.key.map(str::to_owned)));
            }
        }
        for m in &manifest.emails {
            for t in &env.targets {
                use rondine::email::{is_account, keyless, service_of, Sender, Setting, SmtpServer, ACCOUNT_VAR, SMTP_VAR};
                let (setting, smtp) = (setting_of(t, m.var), setting_of(t, SMTP_VAR));
                let by = Sender::of(service_of(t.provider(), &smtp));
                match Setting::parse(&setting) {
                    Err(e) => errs.push(p(format!("`{}` on target `{}`: {e}", m.var, t.name()))),
                    // it keeps them, whoever would send them
                    Ok(_) if matches!(t, Target::Local(_)) => {}
                    Ok(s) if s.from.is_none() => errs.push(p(format!(
                        "target `{}` has nobody to send emails. Say the sender's address, such as `.var(\"{}\", \"Acme <orders@acme.com>\")`",
                        t.name(),
                        m.var
                    ))),
                    Ok(_) if by == Sender::Smtp => {
                        let e = SmtpServer::parse(&smtp).err().map(|e| p(format!("`{SMTP_VAR}` on target `{}`: {e}", t.name())));
                        errs.extend(e.filter(|e| !errs.contains(e)));
                    }
                    Ok(_) if by == Sender::CloudflareApi && !is_account(&setting_of(t, ACCOUNT_VAR)) => {
                        let e = p(format!(
                            "target `{}` sends its emails with Cloudflare, but `{ACCOUNT_VAR}` is not the ID of an account (32 characters, on the account's page). Add `.var(\"{ACCOUNT_VAR}\", ..)`",
                            t.name()
                        ));
                        if !errs.contains(&e) {
                            errs.push(e);
                        }
                    }
                    Ok(_) => {}
                }
                chosen.push((!keyless(&setting, t.provider(), &smtp), m.key.map(str::to_owned)));
            }
        }
        let unneeded = rondine::hosted::unneeded_keys(chosen.iter().map(|(needs, k)| (*needs, k.as_deref())));
        for s in manifest.secrets.iter().filter(|s| !unneeded.contains(&s.name)) {
            if !env.secrets.contains(s.name) {
                errs.push(p(format!("does not provide the secret `{}` (add `.secret(\"{}\")`)", s.name, s.name)));
            }
        }
        if let Some(until) = &env.log_payloads_until {
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64);
            match rondine::Timestamp::parse_rfc3339(until) {
                None => errs.push(p(format!("logs payloads until `{until}`, which is not a time such as `2027-01-05T18:00:00Z`"))),
                Some(t) if t.as_millis() - now > 7 * 86_400_000 => errs.push(p(format!("logs payloads until {until}; at most 7 days ahead are allowed"))),
                Some(_) => {}
            }
        }
        if let Some(days) = env.wanted_backup_days().filter(|d| *d > 0) {
            for t in &env.targets {
                let (ok, offers) = match t.provider() {
                    "aws" => ((1..=35).contains(&days), "1 to 35 days"),
                    "azure" => (days == 7 || days == 30, "7 or 30 days"),
                    "gcp" => (days == 7, "7 days"),
                    "cloudflare" => (days <= 30, "up to 30 days"),
                    "k8s" => (false, "none yet; `.no_backups()` confirms that"),
                    _ => (true, ""),
                };
                if !ok {
                    errs.push(p(format!("asks for {days} days of backups, but target `{}` ({}) offers {offers}", t.name(), t.provider())));
                }
            }
        }
        for t in &env.targets {
            let Some(compute) = t.compute() else { continue };
            for e in compute_problems(t.provider(), compute) {
                errs.push(p(format!("target `{}` ({}): {e}", t.name(), t.provider())));
            }
            if let crate::Target::K8s(k) = t {
                for e in k8s_problems(k) {
                    errs.push(p(format!("target `{}` (k8s): {e}", k.name)));
                }
            }
            if t.provider() == "aws" && env.private && compute.always_on.is_some() {
                errs.push(p(format!("target `{}`: `always_on` has no use here, because on AWS it only serves requests from the internet and the app is private", t.name())));
            }
            let too_big = compute.memory_mb.filter(|m| *m > rondine::compute::WORKER_MEMORY_MB);
            if let (Some(m), false, true) = (too_big, env.memory_may_differ, env.targets.iter().any(|t| t.provider() == "cloudflare")) {
                errs.push(p(format!(
                    "target `{}` has {m} MB of memory, but Cloudflare always has {} MB; if the app fits there too, add `.memory_may_differ()`",
                    t.name(),
                    rondine::compute::WORKER_MEMORY_MB
                )));
            }
        }
        for t in &env.targets {
            let (days, ok, offers) = match t {
                crate::Target::Aws(a) => (a.log_days, a.log_days.is_none_or(|d| AWS_LOG_DAYS.contains(&d)), format!("{AWS_LOG_DAYS:?} days")),
                crate::Target::Azure(a) => (a.log_days, a.log_days.is_none_or(|d| (4..=730).contains(&d)), "4 to 730 days".to_owned()),
                crate::Target::Gcp(a) => (a.log_days, a.log_days.is_none_or(|d| (1..=3650).contains(&d)), "1 to 3650 days".to_owned()),
                _ => continue,
            };
            if let (Some(days), false) = (days, ok) {
                errs.push(p(format!("keeps logs for {days} days, but target `{}` ({}) offers {offers}", t.name(), t.provider())));
            }
        }
        for t in &env.targets {
            let crate::Target::Azure(a) = t else { continue };
            if a.log_days.is_some() && a.logs != crate::azure::Logs::Managed {
                errs.push(p(format!("target `{}`: `keep_logs` only works with the Application Insights resource Rondine creates", a.name)));
            }
            if let crate::azure::Logs::Existing(id) = &a.logs {
                let parts: Vec<String> = id.split('/').map(str::to_lowercase).collect();
                let shape = matches!(&parts[..], [e, s, _, g, _, p, k, c, _] if [e, s, g, p, k, c] == ["", "subscriptions", "resourcegroups", "providers", "microsoft.insights", "components"]);
                let plain = |c: char| c.is_alphanumeric() || "-_.()/".contains(c);
                if !shape || !id.chars().all(plain) || parts[1..].iter().any(String::is_empty) {
                    errs.push(p(format!(
                        "target `{}`: `{id}` is not the ID of an Application Insights resource; it looks like \
                         `/subscriptions/<id>/resourceGroups/<group>/providers/Microsoft.Insights/components/<name>`",
                        a.name
                    )));
                }
            }
            let Some(name) = &a.app_registration else { continue };
            if !env.private {
                errs.push(p(format!("target `{}` has an app registration, which only a private app uses (add `.private()`)", a.name)));
            }
            if name.is_empty() || name.len() > 100 || !name.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c)) {
                errs.push(p(format!("app registration `{name}` must be a client ID, or a name of letters, digits, `-`, `_` and `.`")));
            }
        }
        for (app, at) in &env.callees {
            if !manifest.calls.contains(&app.as_str()) {
                errs.push(p(format!("says where `{app}` runs, but the app does not call it (add `.calls(\"{app}\")`)")));
            }
            if at.url.as_ref().is_some_and(|u| !u.starts_with("https://") && !u.starts_with("http://localhost") && !u.starts_with("http://127.0.0.1")) {
                errs.push(p(format!("the address of `{app}` must start with `https://` (or be on this computer)")));
            }
        }
        for o in &env.allowed_origins {
            if let Err(e) = rondine::cors::validate_origin(o) {
                errs.push(p(e));
            }
        }
        for t in &env.targets {
            for name in t.secret_refs().keys() {
                if !manifest.secrets.iter().any(|x| x.name == name) && !own.contains(name) {
                    errs.push(p(format!("target `{}` references secret `{name}`, which the app does not declare", t.name())));
                }
            }
        }
        for l in &env.leader {
            if !names.contains(l.as_str()) {
                errs.push(p(format!("leader `{l}` is not one of its targets")));
            }
        }
        let cloud_targets = env.targets.iter().filter(|t| !matches!(t, Target::Local(_))).count();
        let once_globally = manifest.schedules.iter().any(|s| s.run == RunPolicy::OnceGlobally);
        if cloud_targets > 1 && once_globally && env.leader.is_empty() {
            errs.push(p("has several targets and `run = once_globally` schedules, so it needs `.leader(..)`".to_owned()));
        }
        if let Some(r) = &env.replication {
            if let Mesh::Links { links } = &r.mesh {
                for l in links {
                    for end in [&l.from, &l.to] {
                        if !names.contains(end.as_str()) {
                            errs.push(p(format!("replication link names `{end}`, which is not one of its targets")));
                        }
                    }
                    if l.from == l.to {
                        errs.push(p(format!("replication link from `{}` to itself", l.from)));
                    }
                }
            }
            if env.targets.len() < 2 {
                errs.push(p("configures replication but has fewer than two targets".to_owned()));
            }
            for res in r.only.iter().flatten() {
                match res.kind {
                    ResourceKind::Table => match manifest.tables.iter().find(|t| t.name == res.name) {
                        None => errs.push(p(format!("replicates table `{}`, which app() does not register", res.name))),
                        Some(t) if t.replicate == Replicate::None => errs.push(p(format!(
                            "replicates table `{}`, which is declared `replicate = none`",
                            res.name
                        ))),
                        _ => {}
                    },
                    ResourceKind::Bucket => match manifest.buckets.iter().find(|b| b.name == res.name) {
                        None => errs.push(p(format!("replicates bucket `{}`, which app() does not register", res.name))),
                        Some(b) if !b.replicate => errs.push(p(format!(
                            "replicates bucket `{}`, which is not declared `replicate = true`",
                            res.name
                        ))),
                        _ => {}
                    },
                    ResourceKind::Queue => errs.push(p(format!("queues are not replicated (`{}`)", res.name))),
                }
            }
        }
    }
    errs.extend(check_base_images(manifest));
    errs.extend(check_isolation(envs));
    errs.extend(check_domains(envs));
    errs
}

/// Domains, and what is in front of the app.
fn check_domains(envs: &Environments) -> Vec<String> {
    let mut errs = Vec::new();
    let mut seen: std::collections::BTreeMap<&str, String> = Default::default();
    for (name, env) in &envs.envs {
        for t in &env.targets {
            let who = format!("env `{name}`, target `{}`", t.name());
            let (behind, account) = t.behind_cloudflare();
            if account.is_some() && !behind {
                errs.push(format!("{who} has `.cloudflare_account(..)`, which only `.behind_cloudflare()` uses"));
            }
            if account.is_some_and(|a| a.len() != 32 || !a.bytes().all(|b| b.is_ascii_hexdigit())) {
                errs.push(format!("{who}: a Cloudflare account ID has 32 characters, 0 to 9 and a to f"));
            }
            let Some(domain) = t.domain() else {
                if behind {
                    errs.push(format!("{who} has `.behind_cloudflare()`, but no domain; add `.domain(\"app.example.com\")`"));
                }
                continue;
            };
            if let Err(e) = rondine::front::check_domain(domain) {
                errs.push(format!("{who}: {e}"));
                continue;
            }
            if env.private {
                errs.push(format!("{who} has a domain, but the app is private, so nobody could open it"));
            }
            if let Some(other) = seen.insert(domain, who.clone()) {
                errs.push(format!("{who} has the domain `{domain}`, which {other} has too; one domain can't have several targets"));
            }
            match t {
                Target::Gcp(_) if env.production && !behind => errs.push(format!(
                    "{who} is production, but Google doesn't recommend its domain mappings for that; add `.behind_cloudflare()`, or \
                     put a load balancer in front yourself and leave out `.domain(..)`"
                )),
                Target::Azure(_) if !behind && domain.split('.').count() == 2 => errs.push(format!(
                    "{who}: `{domain}` is the top of a zone, which Rondine can't set up on Azure yet; use a subdomain or `.behind_cloudflare()`"
                )),
                _ => {}
            }
        }
    }
    errs
}

/// The clouds copy base images by digest, and jobs with the same image share its place.
fn check_base_images(manifest: &Manifest) -> Vec<String> {
    use rondine::jobs::{base_key, base_name};
    let mut errs = Vec::new();
    let mut seen: std::collections::BTreeMap<String, (&str, &str)> = Default::default();
    for (job, base) in manifest.jobs.iter().filter_map(|j| Some((j.name, j.base?))) {
        let digest = base.split_once("@sha256:").map(|(_, d)| d);
        if !digest.is_some_and(|d| d.len() == 64 && d.bytes().all(|b| b.is_ascii_hexdigit())) {
            errs.push(format!("job `{job}`: the base image `{base}` needs its digest; `rondine jobs image {base}` shows it"));
            continue;
        }
        let (other, first) = *seen.entry(base_key(base)).or_insert((job, base));
        if base_name(first) == base_name(base) && first != base {
            errs.push(format!("jobs `{other}` and `{job}` name different versions of the image {}; use the same one", base_name(base)));
        } else if base_name(first) != base_name(base) {
            errs.push(format!("jobs `{other}` and `{job}`: the names of the images {} and {} can't be told apart; copy one of them to another name", base_name(first), base_name(base)));
        }
    }
    errs
}

/// Production environments get their own accounts, subscriptions and projects.
/// Non-production environments may share one; Cloudflare accounts and Kubernetes clusters may always be shared.
fn check_isolation(envs: &Environments) -> Vec<String> {
    let mut errs = Vec::new();
    let users = |provider: &str, account: &str| -> Vec<&str> {
        envs.envs
            .iter()
            .filter(|(_, e)| e.targets.iter().any(|t| t.provider() == provider && t.account() == Some(account)))
            .map(|(n, _)| n.as_str())
            .collect()
    };
    for (name, env) in envs.envs.iter().filter(|(_, e)| e.production) {
        let mut reported = HashSet::new();
        for t in &env.targets {
            let (provider, Some(account)) = (t.provider(), t.account()) else { continue };
            // apps and environments share a cluster, each with a namespace and a database of its own
            if matches!(provider, "cloudflare" | "k8s") || !reported.insert((provider, account)) {
                continue;
            }
            let others: Vec<&str> = users(provider, account).into_iter().filter(|n| n != name).collect();
            if !others.is_empty() {
                let what = match provider {
                    "aws" => "AWS account",
                    "azure" => "Azure subscription",
                    _ => "GCP project",
                };
                errs.push(format!(
                    "env `{name}` is production but shares {what} `{account}` with {}; production needs its own",
                    others.iter().map(|o| format!("env `{o}`")).collect::<Vec<_>>().join(", ")
                ));
            }
        }
    }
    errs
}

/// The secrets that only the environment's lists of models name.
fn model_keys(manifest: &Manifest, name: &str, env: &Env) -> Vec<String> {
    let mut keys = Vec::new();
    for m in manifest.models.iter().filter(|m| m.list) {
        for t in &env.targets {
            let setting = t.vars().get(m.var).or(env.vars.get(m.var)).cloned();
            let setting = setting.or_else(|| vars_of(&manifest.app, name, env, t).into_iter().find(|(_, x, _)| x == m.var).map(|(_, _, v)| v)).unwrap_or_default();
            keys.extend(rondine::hosted::list(&setting).unwrap_or_default().iter().filter_map(|x| x.key.map(str::to_owned)));
        }
    }
    keys
}

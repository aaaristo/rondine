//! Several apps in one project: what each app has of its own, and the environments as each of them sees them.

use crate::extension::{Extension, ExtensionRef};
use crate::topology::{Callee, Env, Environments, Target};
use rondine::app::Manifest;
use rondine::entity::Replicate;
use rondine::sign_in::TakesUser;
use rondine::{App, ResourceKind};
use std::collections::BTreeMap;

/// The apps that run together in every environment. `rondine start` runs all of them, and `rondine up` deploys all of
/// them, called apps first.
///
/// ```ignore
/// fn main() {
///     rondine_deploy::run(
///         Project::new()
///             .app(shop::app())                 // App::new("shop").calls("billing")
///             .app(billing::app().private()),
///         environments(),                       // accounts and regions once, for all apps
///     )
/// }
/// ```
///
/// Each app keeps its own function, tables, secrets and rights. An app can differ from the environments with the
/// methods of [`AppSettings`].
#[derive(Default)]
pub struct Project {
    pub(crate) apps: Vec<ProjectApp>,
}

impl Project {
    pub fn new() -> Self {
        Self::default()
    }
    /// Adds an app: `.app(billing::app())`, or with settings of its own, `.app(billing::app().private())`.
    pub fn app(mut self, app: impl Into<ProjectApp>) -> Self {
        self.apps.push(app.into());
        self
    }
}

impl From<App> for Project {
    fn from(app: App) -> Self {
        Project::new().app(app)
    }
}

/// An app of a [`Project`], with its settings.
pub struct ProjectApp {
    pub(crate) app: App,
    pub(crate) package: Option<String>,
    assets: Option<String>,
    everywhere: Settings,
    envs: Vec<(String, Settings)>,
}

impl From<App> for ProjectApp {
    fn from(app: App) -> Self {
        ProjectApp { app, package: None, assets: None, everywhere: Settings::default(), envs: Vec::new() }
    }
}

/// What one app has instead of, or besides, the settings of the environments: in all of them, in one environment, or on
/// one target.
#[derive(Default)]
pub struct Settings {
    private: Option<bool>,
    sign_in: Option<rondine::sign_in::Config>,
    vars: BTreeMap<String, String>,
    memory_mb: Option<u32>,
    max_instances: Option<u32>,
    requests_per_instance: Option<u32>,
    always_on: Option<u32>,
    domain: Option<String>,
    app_registration: Option<String>,
    shared_database: bool,
    callees: BTreeMap<String, Callee>,
    extensions: Vec<ExtensionRef>,
    targets: Vec<(String, Settings)>,
}

macro_rules! settings {
    ($($(#[$doc:meta])* fn $name:ident($($arg:ident: $ty:ty),*) |$s:ident| $body:block)*) => {
        impl Settings {
            $($(#[$doc])* pub fn $name(mut self, $($arg: $ty),*) -> Self {
                let $s = &mut self;
                $body
                self
            })*
        }
        impl ProjectApp {
            $($(#[$doc])* pub fn $name(mut self, $($arg: $ty),*) -> Self {
                let $s = &mut self.everywhere;
                $body
                self
            })*
        }
        /// Settings of one app in a [`Project`]. They win over what `environments()` says, and the narrowest wins:
        /// [`in_env`](AppSettings::in_env) over the whole app, and [`on_target`](AppSettings::on_target) over what
        /// it is called on.
        pub trait AppSettings: Into<ProjectApp> {
            /// Settings for one environment: `.in_env("prod", |b| b.memory_mb(2048))`.
            fn in_env(self, env: &str, settings: impl FnOnce(Settings) -> Settings) -> ProjectApp {
                let app: ProjectApp = self.into();
                app.in_env(env, settings)
            }
            /// The package the app is in, if it can't be told from the app's name.
            fn package(self, name: &str) -> ProjectApp {
                let app: ProjectApp = self.into();
                app.package(name)
            }
            /// The folder with this app's built web app (see [`Environments::assets`]).
            fn assets(self, dir: &str) -> ProjectApp {
                let app: ProjectApp = self.into();
                app.assets(dir)
            }
            $($(#[$doc])* fn $name(self, $($arg: $ty),*) -> ProjectApp {
                let app: ProjectApp = self.into();
                app.$name($($arg),*)
            })*
        }
    };
}

settings! {
    /// Takes the app off the internet: only apps that declare a call to it reach it (see [`Env::private`]).
    fn private() |s| { s.private = Some(true); }
    /// Keeps the app on the internet where the environment is private.
    fn public() |s| { s.private = Some(false); }
    /// The app's own sign-in, instead of the environment's (see [`Env::sign_in`]). An app that calls others on behalf of a user needs
    /// it, with its own audience and `.exchange(..)`.
    fn sign_in(with: rondine::sign_in::Config) |s| { s.sign_in = Some(with); }
    /// The value of a variable the app declares with `.var(..)` or `.var_or(..)`.
    fn set_var(name: &str, value: &str) |s| { s.vars.insert(name.to_owned(), value.to_owned()); }
    /// The memory of each instance, on targets that have this setting.
    fn memory_mb(mb: u32) |s| { s.memory_mb = Some(mb); }
    /// At most this many instances, on targets that have this setting.
    fn max_instances(n: u32) |s| { s.max_instances = Some(n); }
    /// How many requests an instance works on at once, on Azure and Google Cloud.
    fn requests_per_instance(n: u32) |s| { s.requests_per_instance = Some(n); }
    /// Keeps this many instances ready; 0 for none where the environment's targets have some.
    fn always_on(n: u32) |s| { s.always_on = Some(n); }
    /// The app's own domain. Usually on one target, because a domain can't have several.
    fn domain(domain: &str) |s| { s.domain = Some(domain.to_owned()); }
    /// The app registration of a private app on Azure (see [`azure::AzureTarget::app_registration`](crate::azure::AzureTarget::app_registration)).
    fn app_registration(name: &str) |s| { s.app_registration = Some(name.to_owned()); }
    /// Google Cloud: keeps the app's tables in the project's shared Firestore database, the only one with a free
    /// quota, instead of a database of its own. All apps in that database can read and change each other's
    /// tables. It counts when the app is deployed for the first time; data never moves afterwards.
    fn shared_database() |s| { s.shared_database = true; }
    /// Where an app that this one calls runs, instead of in this project (see [`Env::callee`]).
    fn callee(app: &str, at: Callee) |s| { s.callees.insert(app.to_owned(), at); }
    /// Sets up something Rondine doesn't know about, for this app only (see [`crate::extension`]).
    fn extension(e: impl Extension + 'static) |s| { s.extensions.push(ExtensionRef::new(e)); }
    /// Settings for one target: `.on_target("aws-eu", |b| b.domain("billing.acme.com"))`.
    fn on_target(target: &str, settings: impl FnOnce(Settings) -> Settings) |s| {
        s.targets.push((target.to_owned(), settings(Settings::default())));
    }
}

impl AppSettings for App {}

impl ProjectApp {
    /// Settings for one environment: `.in_env("prod", |b| b.memory_mb(2048))`.
    pub fn in_env(mut self, env: &str, settings: impl FnOnce(Settings) -> Settings) -> Self {
        self.envs.push((env.to_owned(), settings(Settings::default())));
        self
    }
    /// The package the app is in, if it can't be told from the app's name.
    pub fn package(mut self, name: &str) -> Self {
        self.package = Some(name.to_owned());
        self
    }
    /// The folder with this app's built web app (see [`Environments::assets`]).
    pub fn assets(mut self, dir: &str) -> Self {
        self.assets = Some(dir.to_owned());
        self
    }

    /// The environments as this app sees them, and what is wrong with its settings. With `several` apps, it gets only
    /// what it declares or uses.
    pub(crate) fn environments(&self, manifest: &Manifest, shared: &Environments, several: bool) -> (Environments, Vec<String>) {
        let mut errs = Vec::new();
        let mut envs = shared.clone();
        if self.assets.is_some() || several {
            envs.assets = self.assets.clone();
        }
        for (name, _) in self.envs.iter().filter(|(name, _)| shared.get(name).is_none()) {
            errs.push(format!("has settings for environment `{name}`, which doesn't exist"));
        }
        for (name, _) in &self.everywhere.targets {
            if !shared.envs.iter().any(|(_, e)| e.targets.iter().any(|t| t.name() == name)) {
                errs.push(format!("has settings for target `{name}`, which no environment has"));
            }
        }
        for (name, env) in &mut envs.envs {
            let own = self.envs.iter().filter(|(n, _)| n == name).map(|(_, s)| s);
            if several {
                // first, because it says which secrets are needed
                if let Some(s) = own.clone().rev().chain([&self.everywhere]).find_map(|s| s.sign_in.clone()) {
                    env.sign_in = Some(s);
                }
                keep_used(manifest, env);
            }
            for s in std::iter::once(&self.everywhere).chain(own) {
                s.apply(env);
            }
            for (_, s) in self.envs.iter().filter(|(n, _)| n == name) {
                for (target, _) in s.targets.iter().filter(|(target, _)| !env.targets.iter().any(|t| t.name() == target)) {
                    errs.push(format!("has settings for target `{target}`, which environment `{name}` doesn't have"));
                }
            }
            let of_targets = self.everywhere.targets.iter().chain(self.envs.iter().filter(|(n, _)| n == name).flat_map(|(_, s)| &s.targets));
            for (target, s) in of_targets {
                if let Some(t) = env.targets.iter().find(|t| t.name() == target) {
                    errs.extend(s.without_effect(t).into_iter().map(|what| format!("has {what} on target `{target}` ({}), where it has no effect", t.provider())));
                }
            }
            if several {
                // what only some of the apps can use
                let private = env.private;
                for t in &mut env.targets {
                    if t.domain().is_none() {
                        t.no_cloudflare_in_front();
                    }
                    if let (Target::Azure(t), false) = (t, private) {
                        t.app_registration = None;
                    }
                }
            }
        }
        errs.dedup();
        (envs, errs)
    }
}

impl Settings {
    fn apply(&self, env: &mut Env) {
        env.private = self.private.unwrap_or(env.private);
        if self.sign_in.is_some() {
            env.sign_in = self.sign_in.clone();
        }
        for (k, v) in &self.vars {
            env.vars.insert(k.clone(), v.clone());
            // the app's own value also wins over the one that the environment has for a target
            env.targets.iter_mut().filter_map(Target::vars_mut).for_each(|vars| {
                vars.remove(k);
            });
        }
        env.callees.extend(self.callees.clone());
        env.targets.iter_mut().for_each(|t| self.apply_to(t));
        for (name, s) in &self.targets {
            let Some(t) = env.targets.iter_mut().find(|t| t.name() == name) else { continue };
            match t.vars_mut() {
                Some(vars) => vars.extend(s.vars.clone()),
                // the only target of its environment
                None => env.vars.extend(s.vars.clone()),
            }
            s.apply_to(t);
        }
    }

    /// Everything but the variables.
    fn apply_to(&self, t: &mut Target) {
        let concurrency = matches!(t, Target::Azure(_) | Target::Gcp(_) | Target::K8s(_));
        if let Some(c) = t.compute_mut() {
            c.memory_mb = self.memory_mb.or(c.memory_mb);
            c.max_instances = self.max_instances.or(c.max_instances);
            if concurrency {
                c.requests_per_instance = self.requests_per_instance.or(c.requests_per_instance);
            }
            if let Some(n) = self.always_on {
                c.always_on = (n > 0).then_some(n);
            }
        }
        if let (Some(have), Some(domain)) = (t.domain_mut(), &self.domain) {
            *have = Some(domain.clone());
        }
        if let Some(have) = t.extensions_mut() {
            have.extend(self.extensions.iter().cloned());
        }
        match t {
            Target::Azure(t) if self.app_registration.is_some() => t.app_registration = self.app_registration.clone(),
            Target::Gcp(t) => t.shared_database |= self.shared_database,
            _ => {}
        }
    }

    /// What `t` has no such setting for.
    fn without_effect(&self, t: &Target) -> Vec<&'static str> {
        let local = matches!(t, Target::Local(_));
        let on_k8s = matches!(t, Target::K8s(_));
        let no_size = t.compute().is_none();
        [
            (self.private.is_some(), "`.private()` or `.public()` (use it on an environment)"),
            (self.sign_in.is_some(), "`.sign_in(..)` (use it on an environment)"),
            (!self.callees.is_empty(), "`.callee(..)` (use it on an environment)"),
            (!self.targets.is_empty(), "another `.on_target(..)`"),
            (no_size && self.memory_mb.is_some(), "`.memory_mb(..)`"),
            (no_size && self.max_instances.is_some(), "`.max_instances(..)`"),
            (no_size && self.always_on.is_some(), "`.always_on(..)`"),
            (!matches!(t, Target::Azure(_) | Target::Gcp(_) | Target::K8s(_)) && self.requests_per_instance.is_some(), "`.requests_per_instance(..)`"),
            (!matches!(t, Target::Azure(_)) && self.app_registration.is_some(), "`.app_registration(..)`"),
            (!matches!(t, Target::Gcp(_)) && self.shared_database, "`.shared_database()`"),
            ((local || on_k8s) && self.domain.is_some(), "`.domain(..)`"),
            ((local || on_k8s) && !self.extensions.is_empty(), "`.extension(..)`"),
        ]
        .into_iter()
        .filter_map(|(wrong, what)| wrong.then_some(what))
        .collect()
    }
}

fn has_encrypted(m: &Manifest) -> bool {
    m.tables.iter().any(|t| !t.encrypted.is_empty())
}
fn takes_user(m: &Manifest) -> bool {
    m.endpoints.iter().any(|e| e.user != TakesUser::No)
}
fn replicates(m: &Manifest) -> bool {
    m.tables.iter().any(|t| t.replicate != Replicate::None) || m.buckets.iter().any(|b| b.replicate)
}
fn registers(m: &Manifest, r: &crate::ResourceRef) -> bool {
    match r.kind {
        ResourceKind::Table => m.tables.iter().any(|x| x.name == r.name),
        ResourceKind::Bucket => m.buckets.iter().any(|x| x.name == r.name),
        ResourceKind::Queue => m.queues.iter().any(|x| x.name == r.name),
    }
}
fn has_var(m: &Manifest, name: &str) -> bool {
    m.vars.iter().any(|v| v.name == name)
}
fn has_secret(m: &Manifest, name: &str) -> bool {
    m.secrets.iter().any(|s| s.name == name)
}

/// Leaves out what is meant for other apps of the project. [`unused`] says what no app uses.
fn keep_used(m: &Manifest, env: &mut Env) {
    env.vars.retain(|k, _| has_var(m, k));
    env.callees.retain(|app, _| m.calls.contains(&app.as_str()));
    if !takes_user(m) {
        env.sign_in = None;
    }
    if let Some(s) = &mut env.sign_in {
        // the password for it is only for the apps that use it
        s.exchange = s.exchange.take().and_then(|mut x| {
            x.apps.retain(|app, _| m.calls.contains(&app.as_str()));
            x.mcp.retain(|server, _| m.mcp.contains(&server.as_str()));
            (!x.apps.is_empty() || !x.mcp.is_empty()).then_some(x)
        });
    }
    let own = env.own_secrets();
    let wanted = |name: &String| has_secret(m, name) || own.contains(name);
    env.secrets.retain(|s| wanted(s));
    if !has_encrypted(m) {
        env.encryption_keys = None;
    }
    if let Some(r) = &mut env.replication {
        if let Some(only) = &mut r.only {
            only.retain(|r| registers(m, r));
        }
        if r.only.as_ref().map_or(!replicates(m), Vec::is_empty) {
            env.replication = None;
        }
    }
    for t in &mut env.targets {
        if let Some(vars) = t.vars_mut() {
            vars.retain(|k, _| has_var(m, k));
        }
        if let Some(refs) = t.secret_refs_mut() {
            refs.retain(|k, _| wanted(k));
        }
        if let Some(bindings) = t.bindings_mut() {
            bindings.retain(|b| registers(m, &b.resource));
        }
        if let Some(domain) = t.domain_mut() {
            *domain = None;
        }
    }
}

/// What the environments say for all apps, but no app uses, or only one app could have. `seen` has the environments as
/// each app sees them.
pub(crate) fn unused(shared: &Environments, manifests: &[&Manifest], seen: &[Environments]) -> Vec<String> {
    let mut errs = Vec::new();
    let any = |f: &dyn Fn(&Manifest) -> bool| manifests.iter().any(|m| f(m));
    if let Some(dir) = &shared.assets {
        errs.push(format!("the assets folder `{dir}` belongs to one app; say `.assets(\"{dir}\")` on that app"));
    }
    for (name, env) in &shared.envs {
        let mut p = |m: String| errs.push(format!("env `{name}`: {m}"));
        let as_seen = || seen.iter().filter_map(|e| e.get(name));
        // those of the environment, and of the sign-in of single apps
        let own: std::collections::BTreeSet<String> = as_seen().flat_map(Env::own_secrets).chain(env.own_secrets()).collect();
        for x in env.sign_in.iter().flat_map(|s| &s.exchange) {
            for app in x.apps.keys().filter(|app| !any(&|m| takes_user(m) && m.calls.contains(&app.as_str()))) {
                p(format!("exchanges tokens for `{app}`, but no app with a `User` calls it"));
            }
            for server in x.mcp.keys().filter(|s| !any(&|m| takes_user(m) && m.mcp.contains(&s.as_str()))) {
                p(format!("exchanges tokens for the MCP server `{server}`, but no app with a `User` uses it"));
            }
        }
        for var in env.vars.keys().filter(|v| !any(&|m| has_var(m, v))) {
            p(format!("sets variable `{var}`, which no app declares"));
        }
        for s in env.secrets.iter().filter(|s| !any(&|m| has_secret(m, s)) && !own.contains(*s)) {
            p(format!("provides secret `{s}`, which no app declares"));
        }
        for app in env.callees.keys().filter(|app| !any(&|m| m.calls.contains(&app.as_str()))) {
            p(format!("says where `{app}` runs, but no app calls it (add `.calls(\"{app}\")`)"));
        }
        if env.sign_in.is_some() && !any(&takes_user) {
            p("has `.sign_in(..)`, but no endpoint takes a `User`, so all of them are open to everyone".to_owned());
        }
        if env.encryption_keys.is_some() && !any(&has_encrypted) {
            p("has `.encryption_keys(..)`, but no app has an encrypted field".to_owned());
        }
        for r in env.replication.iter().flat_map(|r| r.only.iter().flatten()).filter(|r| !any(&|m| registers(m, r))) {
            p(format!("replicates {:?} `{}`, which no app registers", r.kind, r.name));
        }
        if env.replication.as_ref().is_some_and(|r| r.only.is_none()) && !any(&replicates) {
            p("configures replication, but no app has anything to replicate".to_owned());
        }
        for t in &env.targets {
            for var in t.vars().keys().filter(|v| !any(&|m| has_var(m, v))) {
                p(format!("sets variable `{var}` on target `{}`, which no app declares", t.name()));
            }
            for s in t.secret_refs().keys().filter(|s| !any(&|m| has_secret(m, s)) && !own.contains(*s)) {
                p(format!("target `{}` references secret `{s}`, which no app declares", t.name()));
            }
            for b in t.bindings().iter().filter(|b| !any(&|m| registers(m, &b.resource))) {
                p(format!("target `{}` binds {:?} `{}`, which no app registers", t.name(), b.resource.kind, b.resource.name));
            }
            if let Some(d) = t.domain() {
                p(format!("target `{}` has the domain `{d}`, which belongs to one app; say `.on_target(\"{}\", |x| x.domain(\"{d}\"))` on that app", t.name(), t.name()));
            } else if t.behind_cloudflare().0 && !as_seen().any(|e| e.targets.iter().any(|x| x.name() == t.name() && x.domain().is_some())) {
                p(format!("target `{}` has `.behind_cloudflare()`, but no app has a domain there", t.name()));
            }
            if let Target::Azure(a) = t {
                if let Some(r) = a.app_registration.as_ref().filter(|_| !as_seen().any(|e| e.private)) {
                    p(format!("target `{}` has the app registration `{r}`, which only a private app uses", a.name));
                }
            }
        }
    }
    errs
}

/// Calls on behalf of a user to an app of the project that would refuse them.
pub(crate) fn refused_users(names: &[&str], seen: &[Environments]) -> Vec<String> {
    let mut errs = Vec::new();
    for (app, envs) in names.iter().zip(seen) {
        for (name, env) in envs.envs.iter().filter(|(_, e)| e.targets.iter().any(|t| !matches!(t, Target::Local(_)))) {
            for called in env.sign_in.iter().flat_map(|s| &s.exchange).flat_map(|x| x.apps.keys()).filter(|c| !env.callees.contains_key(*c)) {
                let other = names.iter().position(|n| n == called).and_then(|i| seen[i].get(name));
                if other.is_some_and(|e| !e.private) {
                    errs.push(format!("env `{name}`: `{app}` calls `{called}` on behalf of users, which only a private app accepts; say `.private()` on `{called}`"));
                }
            }
        }
    }
    errs
}

/// Two apps with the same name, or whose resources would get the same names.
pub(crate) fn clashes(names: &[&str], seen: &[Environments]) -> Vec<String> {
    let mut errs = Vec::new();
    let mut bases: BTreeMap<String, (usize, String)> = BTreeMap::new();
    let mut domains: BTreeMap<&str, (usize, String)> = BTreeMap::new();
    let mut registrations: BTreeMap<(&str, &str), (usize, String)> = BTreeMap::new();
    for (i, (app, envs)) in names.iter().zip(seen).enumerate() {
        if names[..i].contains(app) {
            errs.push(format!("two apps are named `{app}`"));
            continue;
        }
        for (env_name, env) in &envs.envs {
            for t in env.targets.iter().filter(|t| !matches!(t, Target::Local(_))) {
                let who = format!("app `{app}` in env `{env_name}`, target `{}`", t.name());
                let base = crate::extension::base_name(app, env_name, t);
                let first = bases.entry(format!("{} {base}", t.provider())).or_insert_with(|| (i, who.clone()));
                if first.0 != i {
                    errs.push(format!("{who} and {} would have the same resource names, `{base}-…`; rename one of them", first.1));
                }
                if let Some(d) = t.domain() {
                    let first = domains.entry(d).or_insert_with(|| (i, who.clone()));
                    if first.0 != i {
                        errs.push(format!("{who} has the domain `{d}`, which {} has too", first.1));
                    }
                }
                if let Target::Azure(a) = t {
                    if let Some(r) = &a.app_registration {
                        let first = registrations.entry((a.tenant.as_deref().unwrap_or_default(), r)).or_insert_with(|| (i, who.clone()));
                        // whoever may call one app of a registration may call them all
                        if first.0 != i {
                            errs.push(format!("{who} has the app registration `{r}`, which {} has too; each private app needs its own, with `.app_registration(..)` on the app", first.1));
                        }
                    }
                }
            }
        }
    }
    errs
}

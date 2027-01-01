//! Extensions: set up something Rondine doesn't know about, as part of `rondine preview`, `up`
//! and `down`.
//!
//! An extension is attached to a target: `aws::target("aws").extension(LogRetention::days(30))`.
//! `up` deploys the app first and then applies the target's extensions in order, so tables,
//! buckets and the function exist by then. `down` removes extensions first, in reverse order.
//! Extensions run on the machine that runs `rondine`, inside the deploy crate, never in the app.

use crate::topology::{Env, Environments, Target};
use rondine::{Bucket, Entity, Message};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;
use std::ops::Deref;
use std::path::Path;
use std::sync::Arc;

/// What went wrong, for the person running `rondine`. Any message or error converts with `?`.
pub type ExtensionResult<T> = Result<T, Box<dyn std::error::Error>>;

/// Something an app needs that Rondine doesn't set up itself.
pub trait Extension: Send + Sync {
    /// Shown in `rondine preview`; unique per target. Lowercase letters, digits and `-`.
    fn name(&self) -> &str;

    /// Values for variables the app declares with `.var(..)`, such as the name of a resource this
    /// extension creates. They must be known before anything exists, so build them from `place`.
    fn vars(&self, _place: &Place) -> Vec<(String, String)> {
        Vec::new()
    }

    /// What [`Extension::apply`] would do now. Must not change anything. On the first deployment
    /// this runs before the app exists. `up` applies the extension only if a step is a change.
    fn plan(&self, cx: &ExtensionCtx) -> ExtensionResult<Vec<Step>>;

    /// Creates or updates what the extension manages. Can run again after a failure, so it must
    /// accept what already exists.
    fn apply(&self, cx: &ExtensionCtx) -> ExtensionResult<()>;

    /// Removes what the extension manages; what is already gone is fine. Unless `delete_data` is
    /// set, keep everything that holds data.
    fn down(&self, cx: &ExtensionCtx, delete_data: bool) -> ExtensionResult<()>;
}

/// One line of the preview.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Step {
    change: &'static str,
    kind: String,
    name: String,
    why: String,
}

impl Step {
    fn new(change: &'static str, kind: &str, name: &str, why: &str) -> Self {
        Step { change, kind: kind.to_owned(), name: name.to_owned(), why: why.to_owned() }
    }
    pub fn create(kind: &str, name: &str) -> Self {
        Self::new("create", kind, name, "")
    }
    /// `why` says what is different, such as `keep for 30 days instead of forever`.
    pub fn update(kind: &str, name: &str, why: &str) -> Self {
        Self::new("update", kind, name, why)
    }
    pub fn delete(kind: &str, name: &str) -> Self {
        Self::new("delete", kind, name, "")
    }
    /// Exists and is as it should be.
    pub fn keep(kind: &str, name: &str) -> Self {
        Self::new("keep", kind, name, "")
    }
    /// Nothing to apply, but a person has to do something.
    pub fn attention(kind: &str, name: &str, what: &str) -> Self {
        Self::new("attention", kind, name, what)
    }
}

/// Where an extension is being used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Place {
    pub app: String,
    pub env: String,
    pub target: String,
    /// `aws`, `azure`, `gcp` or `cloudflare`.
    pub provider: &'static str,
    /// `global` on Cloudflare.
    pub region: String,
    /// The AWS account, Azure subscription, GCP project or Cloudflare account.
    pub account: String,
    pub production: bool,
    base: String,
}

/// What the names of an app's resources on a target start with.
pub(crate) fn base_name(app: &str, env_name: &str, t: &Target) -> String {
    let base = format!("{app}-{env_name}-{}", t.name());
    match serde_json::to_value(t).unwrap_or_default()["suffix"].as_str() {
        Some(s) => format!("{base}-{s}"),
        None => base,
    }
}

impl Place {
    fn new(app: &str, env_name: &str, env: &Env, t: &Target) -> Self {
        let json = serde_json::to_value(t).unwrap_or_default();
        let base = base_name(app, env_name, t);
        Place {
            app: app.to_owned(),
            env: env_name.to_owned(),
            target: t.name().to_owned(),
            provider: t.provider(),
            region: json["region"].as_str().unwrap_or("global").to_owned(),
            account: t.account().unwrap_or_default().to_owned(),
            production: env.production,
            base,
        }
    }

    /// A name for a resource of this extension that no other environment uses:
    /// `<app>-<env>-<target>-<part>`. Check it against the resource's length limit.
    pub fn name(&self, part: &str) -> String {
        format!("{}-{part}", self.base)
    }
}

/// What an extension works with: the [`Place`], the real names of the app's resources, and the
/// provider's command-line tool.
#[derive(Debug, Clone)]
pub struct ExtensionCtx {
    place: Place,
    request: Request,
}

/// What the CLI passes in, as a file.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub(crate) struct Request {
    /// The app of a project with several.
    app: Option<String>,
    env: String,
    target: String,
    delete_data: bool,
    /// `function`, `identity`, `table/orders`, `bucket/invoices`, ... → name in the cloud.
    names: BTreeMap<String, String>,
    url: Option<String>,
    profile: Option<String>,
    endpoint: Option<String>,
}

impl Deref for ExtensionCtx {
    type Target = Place;
    fn deref(&self) -> &Place {
        &self.place
    }
}

impl ExtensionCtx {
    /// The app's public address; `None` until it is deployed.
    pub fn url(&self) -> Option<&str> {
        self.request.url.as_deref()
    }
    /// What runs the app: the Lambda function, function app, Cloud Run service or Worker.
    pub fn function(&self) -> ExtensionResult<&str> {
        self.resource("function")
    }
    /// Who the app runs as, to give it more permissions: the IAM role's name on AWS, the service
    /// account's email on Google Cloud. Not available on Azure and Cloudflare.
    pub fn identity(&self) -> ExtensionResult<&str> {
        self.resource("identity")
    }
    /// The DynamoDB table, Cosmos DB container or Firestore collection of an entity. Not available
    /// on Cloudflare, where tables live inside the Worker.
    pub fn table<T: Entity>(&self) -> ExtensionResult<&str> {
        self.resource(&format!("table/{}", T::TABLE))
    }
    /// The S3, Cloud Storage or R2 bucket, or Azure blob container, of a bucket.
    pub fn bucket<B: Bucket>(&self) -> ExtensionResult<&str> {
        self.resource(&format!("bucket/{}", B::NAME))
    }
    /// The SQS, Azure Storage or Cloudflare queue, or Pub/Sub topic, of a message type.
    pub fn queue<M: Message>(&self) -> ExtensionResult<&str> {
        self.resource(&format!("queue/{}", M::QUEUE))
    }
    /// Another resource of the app by key. Azure has `resource_group`, `cosmos_account`,
    /// `database`, `storage_account` and `key_vault`.
    pub fn resource(&self, key: &str) -> ExtensionResult<&str> {
        self.request
            .names
            .get(key)
            .map(String::as_str)
            .ok_or_else(|| format!("{} target `{}` has no resource `{key}`", self.place.provider, self.place.target).into())
    }

    /// Prints a progress line, like Rondine's own steps.
    pub fn log(&self, line: impl fmt::Display) {
        println!("    {line}");
    }

    /// Runs the provider's command-line tool for this target and returns its JSON output:
    /// `cx.cloud(&["logs", "describe-log-groups"])` runs `aws logs describe-log-groups` with the
    /// target's profile and region, `az` with its subscription, or `gcloud` with its project.
    /// Cloudflare has no such tool; use an HTTP client with an API token.
    pub fn cloud(&self, args: &[&str]) -> ExtensionResult<Value> {
        self.run_tool(args)?.map_err(Into::into)
    }

    /// Like [`ExtensionCtx::cloud`], but `None` if the tool fails with an error that contains
    /// `missing`, such as `ResourceNotFoundException`.
    pub fn cloud_opt(&self, args: &[&str], missing: &str) -> ExtensionResult<Option<Value>> {
        match self.run_tool(args)? {
            Ok(v) => Ok(Some(v)),
            Err(e) if e.contains(missing) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// The tool and the arguments that point it at this target.
    fn tool(&self) -> Result<(&'static str, Vec<String>), String> {
        let (place, mut args) = (&self.place, Vec::new());
        let mut add = |flag: &str, value: &str| args.extend([flag.to_owned(), value.to_owned()]);
        let program = match place.provider {
            "aws" => {
                add("--region", &place.region);
                add("--output", "json");
                if let Some(p) = &self.request.profile {
                    add("--profile", p);
                }
                if let Some(e) = &self.request.endpoint {
                    add("--endpoint-url", e);
                }
                "aws"
            }
            "azure" => {
                add("--subscription", &place.account);
                add("--output", "json");
                "az"
            }
            "gcp" => {
                add("--project", &place.account);
                add("--format", "json");
                args.push("--quiet".to_owned());
                "gcloud"
            }
            other => return Err(format!("{other} has no command-line tool that extensions can use")),
        };
        Ok((program, args))
    }

    /// Outer error: the tool can't run. Inner error: it ran and failed.
    fn run_tool(&self, args: &[&str]) -> Result<Result<Value, String>, String> {
        let (program, target_args) = self.tool()?;
        let out = std::process::Command::new(program)
            .args(args)
            .args(target_args)
            .env("AWS_PAGER", "")
            .stdin(std::process::Stdio::null())
            .output()
            .map_err(|e| format!("cannot run `{program}` (is it installed?): {e}"))?;
        // the arguments may hold sensitive values, so only the command is named
        let what = args.iter().take_while(|a| !a.starts_with('-')).take(3).copied().collect::<Vec<_>>().join(" ");
        if !out.status.success() {
            return Ok(Err(format!("`{program} {what}` failed: {}", String::from_utf8_lossy(&out.stderr).trim())));
        }
        if out.stdout.iter().all(u8::is_ascii_whitespace) {
            return Ok(Ok(Value::Null));
        }
        serde_json::from_slice(&out.stdout).map(Ok).map_err(|e| format!("`{program} {what}` did not answer in JSON: {e}"))
    }
}

/// An extension attached to a target; serialized as its name.
#[derive(Clone)]
pub struct ExtensionRef(Arc<dyn Extension>);

impl ExtensionRef {
    pub(crate) fn new(e: impl Extension + 'static) -> Self {
        ExtensionRef(Arc::new(e))
    }
    pub fn name(&self) -> &str {
        self.0.name()
    }
}

impl fmt::Debug for ExtensionRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Extension({})", self.name())
    }
}

impl Serialize for ExtensionRef {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.name())
    }
}

/// The variables that the extensions of `t` provide: (extension, variable, value).
pub(crate) fn vars_of(app: &str, env_name: &str, env: &Env, t: &Target) -> Vec<(String, String, String)> {
    let place = Place::new(app, env_name, env, t);
    t.extensions()
        .iter()
        .flat_map(|e| e.0.vars(&place).into_iter().map(|(k, v)| (e.name().to_owned(), k, v)))
        .collect()
}

/// Answers `__rondine extension <phase> <request file> <response file>`. The answer goes to a
/// file because extensions may print.
///
/// `apps`: every app with its environments.
pub(crate) fn run(apps: &[(&str, Environments)], phase: &str, request: &Path, response: &Path) -> Result<(), String> {
    let text = std::fs::read(request).map_err(|e| format!("cannot read {}: {e}", request.display()))?;
    let request: Request = serde_json::from_slice(&text).map_err(|e| format!("unexpected extension request: {e}"))?;
    let (app, envs) = match (&request.app, apps) {
        (Some(name), _) => apps.iter().find(|(a, _)| a == name).ok_or_else(|| format!("no app named `{name}`"))?,
        (None, [one]) => one,
        (None, _) => return Err("the extension request doesn't say for which app; align the rondine-deploy and CLI versions".to_owned()),
    };
    let steps = run_phase(app, envs, phase, request)?;
    let text = serde_json::json!({ "steps": steps }).to_string();
    std::fs::write(response, text).map_err(|e| format!("cannot write {}: {e}", response.display()))
}

#[derive(Debug, Serialize)]
struct PlannedStep {
    extension: String,
    #[serde(flatten)]
    step: Step,
}

fn run_phase(app: &str, envs: &Environments, phase: &str, request: Request) -> Result<Vec<PlannedStep>, String> {
    let env = envs.get(&request.env).ok_or_else(|| format!("no environment named `{}`", request.env))?;
    let t = env
        .targets
        .iter()
        .find(|t| t.name() == request.target)
        .ok_or_else(|| format!("environment `{}` has no target named `{}`", request.env, request.target))?;
    let delete_data = request.delete_data;
    let cx = ExtensionCtx { place: Place::new(app, &request.env, env, t), request };
    let mut out = Vec::new();
    let failed = |e: &ExtensionRef, err: Box<dyn std::error::Error>| format!("extension `{}`: {err}", e.name());
    match phase {
        "plan" => {
            for e in t.extensions() {
                for step in e.0.plan(&cx).map_err(|err| failed(e, err))? {
                    out.push(PlannedStep { extension: e.name().to_owned(), step });
                }
            }
        }
        "apply" => {
            for e in t.extensions() {
                e.0.apply(&cx).map_err(|err| failed(e, err))?;
            }
        }
        "down" => {
            for e in t.extensions().iter().rev() {
                e.0.down(&cx, delete_data).map_err(|err| failed(e, err))?;
            }
        }
        other => return Err(format!("unknown extension phase `{other}`; align the rondine-deploy and CLI versions")),
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{aws, azure, cloudflare, gcp};
    use std::sync::Mutex;

    struct Fake(&'static str, Arc<Mutex<Vec<String>>>);
    impl Extension for Fake {
        fn name(&self) -> &str {
            self.0
        }
        fn vars(&self, place: &Place) -> Vec<(String, String)> {
            vec![("TOPIC".into(), place.name("topic"))]
        }
        fn plan(&self, cx: &ExtensionCtx) -> ExtensionResult<Vec<Step>> {
            Ok(vec![Step::create("topic", &cx.name("topic")), Step::keep("function", cx.function()?)])
        }
        fn apply(&self, cx: &ExtensionCtx) -> ExtensionResult<()> {
            if cx.url().is_none() {
                return Err("no address yet".into());
            }
            self.1.lock().unwrap().push(format!("apply {}", self.0));
            Ok(())
        }
        fn down(&self, _: &ExtensionCtx, delete_data: bool) -> ExtensionResult<()> {
            self.1.lock().unwrap().push(format!("down {} {delete_data}", self.0));
            Ok(())
        }
    }

    fn envs(calls: &Arc<Mutex<Vec<String>>>) -> Environments {
        let t = aws::target("aws").account("1").region("eu-north-1").suffix("b");
        let t = t.extension(Fake("one", calls.clone())).extension(Fake("two", calls.clone()));
        Environments::new().env("test", Env::new().target(t))
    }

    fn request(url: Option<&str>) -> Request {
        Request {
            env: "test".into(),
            target: "aws".into(),
            delete_data: true,
            names: [("function".to_owned(), "fn-1".to_owned())].into(),
            url: url.map(str::to_owned),
            ..Default::default()
        }
    }

    #[test]
    fn phases_run_in_order_and_down_in_reverse() {
        let calls = Arc::default();
        let envs = envs(&calls);
        let steps = serde_json::to_value(run_phase("shop", &envs, "plan", request(None)).unwrap()).unwrap();
        assert_eq!(steps.as_array().unwrap().len(), 4);
        assert_eq!(steps[0], serde_json::json!({ "extension": "one", "change": "create", "kind": "topic", "name": "shop-test-aws-b-topic", "why": "" }));
        assert_eq!(steps[1]["name"], "fn-1");
        run_phase("shop", &envs, "apply", request(Some("https://x"))).unwrap();
        run_phase("shop", &envs, "down", request(None)).unwrap();
        assert_eq!(*calls.lock().unwrap(), ["apply one", "apply two", "down two true", "down one true"]);
        assert_eq!(run_phase("shop", &envs, "apply", request(None)).unwrap_err(), "extension `one`: no address yet");
    }

    #[test]
    fn the_tool_is_pointed_at_the_target() {
        let tool = |t: Target, r: Request| {
            let env = Env::new().target(t.clone());
            ExtensionCtx { place: Place::new("shop", "test", &env, &t), request: r }.tool()
        };
        let r = || Request { profile: Some("p".into()), ..Default::default() };
        let (program, args) = tool(aws::target("a").account("1").region("eu-north-1").into(), r()).unwrap();
        assert_eq!((program, args.join(" ").as_str()), ("aws", "--region eu-north-1 --output json --profile p"));
        let (program, args) = tool(azure::target("a").subscription("s").region("italynorth").into(), r()).unwrap();
        assert_eq!((program, args.join(" ").as_str()), ("az", "--subscription s --output json"));
        let (program, args) = tool(gcp::target("a").project("p1").region("europe-west6").into(), r()).unwrap();
        assert_eq!((program, args.join(" ").as_str()), ("gcloud", "--project p1 --format json --quiet"));
        assert!(tool(cloudflare::target("a").account("1").into(), r()).unwrap_err().contains("cloudflare"));
    }
}

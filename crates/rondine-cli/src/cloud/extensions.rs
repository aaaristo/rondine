//! The extensions of a target.

use super::env::Env;
use super::release::Manifests;
use super::target::{aws_profile, TargetCtx};
use crate::extension::{self, Phase};
use crate::project::Project;
use serde_json::Value;
use std::collections::BTreeMap;

// --------------------------------------------------------------- extensions

impl TargetCtx {
    /// The real names of the app's resources, for extensions.
    pub(super) fn names(&self, m: &Manifests, account: &str) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        let mut add = |k: &str, v: String| {
            out.insert(k.to_owned(), v);
        };
        macro_rules! data {
            ($m:expr, $table:expr, $bucket:expr, $queue:expr) => {
                $m.tables.iter().for_each(|x| add(&format!("table/{}", x.name), $table(&x.name)));
                $m.buckets.iter().for_each(|x| add(&format!("bucket/{}", x.name), $bucket(&x.name)));
                $m.queues.iter().for_each(|x| add(&format!("queue/{}", x.name), $queue(&x.name)));
            };
        }
        match self {
            TargetCtx::Aws(t, _) => {
                let n = rondine_aws::provision::Names::new(t);
                data!(m.aws, |x: &str| n.table(x), |x: &str| n.bucket(x, account, &t.region), |x: &str| n.queue(x));
                add("function", n.function());
                add("identity", n.role());
            }
            TargetCtx::Azure(t, _) => {
                let n = rondine_azure::provision::Names::new(t);
                data!(m.azure, |x: &str| n.container(x), |x: &str| n.blob_container(x), |x: &str| n.queue(x));
                add("function", n.function_app());
                add("resource_group", n.resource_group());
                add("cosmos_account", n.cosmos_account());
                add("database", n.database(&t.app));
                add("storage_account", n.storage_account());
                add("key_vault", n.key_vault());
            }
            TargetCtx::Gcp(t, _) => {
                let n = rondine_gcp::provision::Names::new(t);
                let project = t.account.as_deref().unwrap_or(account);
                data!(m.gcp, |x: &str| n.collection(x), |x: &str| n.bucket(x, project, &t.region), |x: &str| n.topic(x));
                add("function", n.service());
                add("identity", format!("{}@{project}.iam.gserviceaccount.com", n.runtime_account()));
            }
            TargetCtx::Cloudflare(t, _) => {
                let n = rondine_cloudflare::provision::Names::new(t);
                // tables live inside the Worker's Durable Objects, so they have no name of their own
                m.cloudflare.buckets.iter().for_each(|x| add(&format!("bucket/{}", x.name), n.bucket(&x.name)));
                m.cloudflare.queues.iter().for_each(|x| add(&format!("queue/{}", x.name), n.queue(&x.name)));
                add("function", n.script());
            }
            // it has no extensions yet
            TargetCtx::K8s(..) => {}
        }
        out
    }

    /// Runs one phase of the target's extensions, if it has any. The status request also checks
    /// that the credentials belong to the declared account, before any extension runs.
    pub(super) async fn extensions(&self, p: &Project, app: &str, env: &Env<'_>, t: &Value, m: &Manifests, phase: Phase) -> Result<Vec<Value>, String> {
        if t["extensions"].as_array().is_none_or(Vec::is_empty) {
            return Ok(Vec::new());
        }
        let status = self.status().await?;
        let aws = matches!(self, TargetCtx::Aws(..));
        let request = extension::Request {
            env: &env.name,
            target: self.target(),
            names: self.names(m, &status.account),
            url: status.url,
            profile: aws_profile(app, t).filter(|_| aws),
            endpoint: std::env::var("RONDINE_AWS_ENDPOINT").ok().filter(|_| aws),
        };
        extension::run(p, phase, &request)
    }
}

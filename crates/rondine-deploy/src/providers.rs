//! Typed target builders, one module per provider. Provider-specific options live
//! only on that provider's target, so `azure::Network` cannot end up on an AWS target.

use crate::extension::ExtensionRef;
use crate::topology::ResourceRef;
use rondine::compute::Compute;
use serde::Serialize;
use serde_json::{json, Value};

/// "Use this existing resource for that logical one."
#[derive(Debug, Clone, Serialize)]
pub struct Binding {
    pub resource: ResourceRef,
    pub existing: Value,
}

fn days(d: std::time::Duration) -> u32 {
    (d.as_secs() / 86_400) as u32
}

macro_rules! common_target_methods {
    () => {
        /// Sets a variable for this target only, instead of the value that the environment has for all of
        /// them. Useful for a model that only this cloud has.
        pub fn var(mut self, name: &str, value: &str) -> Self {
            self.vars.insert(name.to_owned(), value.to_owned());
            self
        }
        /// Sets up something Rondine doesn't know about, with `preview`, `up` and `down`
        /// (see [`crate::extension`]). Extensions are applied in the order they are added.
        pub fn extension(mut self, e: impl crate::Extension + 'static) -> Self {
            self.extensions.push(ExtensionRef::new(e));
            self
        }
        /// The app's own domain on this target, such as `app.example.com`. `rondine preview` prints the DNS
        /// records it needs. Rondine adds them itself only if the zone is in the target's own account.
        pub fn domain(mut self, domain: &str) -> Self {
            self.domain = Some(domain.to_owned());
            self
        }
    };
}

macro_rules! behind_cloudflare_methods {
    () => {
        /// Puts Cloudflare in front of the app: a small generated Worker has the [`domain`](Self::domain),
        /// follows `cache-control`, and forwards the rest. The app refuses requests that don't come
        /// from it. The zone must be active in a Cloudflare account you can sign in to.
        pub fn behind_cloudflare(mut self) -> Self {
            self.behind_cloudflare = true;
            self
        }
        /// The Cloudflare account for [`behind_cloudflare`](Self::behind_cloudflare); any other is refused.
        /// A login with `cf` needs it. Otherwise it is optional, because the zone says which account it is.
        pub fn cloudflare_account(mut self, id: &str) -> Self {
            self.cloudflare_account = Some(id.to_owned());
            self
        }
    };
}

macro_rules! scale_methods {
    ($memory:literal, $max:literal, $on:literal) => {
        #[doc = $memory]
        pub fn memory_mb(mut self, mb: u32) -> Self {
            self.compute.memory_mb = Some(mb);
            self
        }
        #[doc = $max]
        pub fn max_instances(mut self, n: u32) -> Self {
            self.compute.max_instances = Some(n);
            self
        }
        /// Keeps this many instances ready, so requests don't wait for one to start. They cost money
        /// also while nobody uses the app. None otherwise.
        #[doc = $on]
        pub fn always_on(mut self, n: u32) -> Self {
            self.compute.always_on = (n > 0).then_some(n);
            self
        }
    };
}

macro_rules! concurrency_method {
    ($doc:literal) => {
        #[doc = $doc]
        pub fn requests_per_instance(mut self, n: u32) -> Self {
            self.compute.requests_per_instance = Some(n);
            self
        }
    };
}

pub mod aws {
    use super::*;
    use rondine::{Bucket, Entity, Resource};

    #[derive(Debug, Clone, Serialize)]
    pub struct AwsTarget {
        pub name: String,
        pub region: Option<String>,
        pub account: Option<String>,
        /// Named profile from `~/.aws/config` to deploy with.
        pub profile: Option<String>,
        /// IAM Identity Center sign-in used by `rondine login`.
        pub sso: Option<AwsSso>,
        pub suffix: Option<String>,
        pub role_arn: Option<String>,
        pub vpc: Option<Vpc>,
        pub bindings: Vec<Binding>,
        /// Secret name → existing Secrets Manager secret (name or ARN).
        pub secret_refs: std::collections::BTreeMap<String, String>,
        /// Days to keep logs; `None` leaves the cloud as it is.
        pub log_days: Option<u32>,
        /// Memory and scaling of the function.
        pub compute: Compute,
        /// Variables that differ from the environment's.
        pub vars: std::collections::BTreeMap<String, String>,
        pub extensions: Vec<ExtensionRef>,
        /// The app's own domain.
        pub domain: Option<String>,
    }

    pub fn target(name: &str) -> AwsTarget {
        AwsTarget {
            name: name.to_owned(),
            region: None,
            account: None,
            profile: None,
            sso: None,
            suffix: None,
            role_arn: None,
            vpc: None,
            bindings: Vec::new(),
            secret_refs: Default::default(),
            log_days: None,
            compute: Compute::default(),
            vars: Default::default(),
            extensions: Vec::new(),
            domain: None,
        }
    }

    impl AwsTarget {
        /// Takes a secret from an existing Secrets Manager secret (name or ARN) instead of the
        /// one rondine manages. The function gets read access to exactly that secret.
        pub fn secret_ref(mut self, name: &str, secret: &str) -> Self {
            self.secret_refs.insert(name.to_owned(), secret.to_owned());
            self
        }
        pub fn region(mut self, region: &str) -> Self {
            self.region = Some(region.to_owned());
            self
        }
        /// The AWS account this target deploys into (required).
        pub fn account(mut self, account_id: &str) -> Self {
            self.account = Some(account_id.to_owned());
            self
        }
        /// Deploy with this named profile from `~/.aws/config`.
        pub fn profile(mut self, profile: &str) -> Self {
            self.profile = Some(profile.to_owned());
            self
        }
        /// Sign in through IAM Identity Center: the portal start URL and the role to assume.
        pub fn sso(mut self, start_url: &str, role: &str) -> Self {
            self.sso = Some(AwsSso { start_url: start_url.to_owned(), role: role.to_owned() });
            self
        }
        /// Appended to generated resource names, e.g. `stg`.
        pub fn suffix(mut self, suffix: &str) -> Self {
            self.suffix = Some(suffix.to_owned());
            self
        }
        /// Runs functions as this existing IAM role instead of a generated one.
        pub fn role_arn(mut self, arn: &str) -> Self {
            self.role_arn = Some(arn.to_owned());
            self
        }
        pub fn vpc(mut self, vpc: Vpc) -> Self {
            self.vpc = Some(vpc);
            self
        }
        /// Uses an existing S3 bucket for bucket `B`.
        pub fn bind<B: Bucket + Resource>(mut self, b: S3Bucket) -> Self {
            self.bindings.push(Binding { resource: ResourceRef::of::<B>(), existing: json!({ "bucket": b.0 }) });
            self
        }
        /// Uses an existing DynamoDB table for entity `T`.
        pub fn bind_table<T: Entity + Resource>(mut self, t: DynamoTable) -> Self {
            self.bindings.push(Binding { resource: ResourceRef::of::<T>(), existing: json!({ "table": t.0 }) });
            self
        }
        /// How long CloudWatch keeps the app's logs: `.keep_logs(30.days())`; 7 days otherwise.
        /// AWS offers only some periods, such as 1, 7, 14, 30, 90 or 365 days. A shorter period deletes older logs.
        pub fn keep_logs(mut self, keep: std::time::Duration) -> Self {
            self.log_days = Some(days(keep));
            self
        }
        scale_methods!(
            "The memory of each instance, 128 to 10240 MB; more memory also means more CPU. 512 otherwise.",
            "At most this many instances, each with one request at a time. AWS reserves them for this app, taking them from what the project's other functions can use.",
            "On AWS the app then has a second address, which `up` prints, and only requests to that one use them."
        );
        common_target_methods!();
    }

    #[derive(Debug, Clone, Serialize)]
    pub struct AwsSso {
        pub start_url: String,
        pub role: String,
    }

    pub struct S3Bucket(String);
    impl S3Bucket {
        pub fn existing(name: &str) -> Self {
            S3Bucket(name.to_owned())
        }
    }

    pub struct DynamoTable(String);
    impl DynamoTable {
        pub fn existing(name: &str) -> Self {
            DynamoTable(name.to_owned())
        }
    }

    #[derive(Debug, Clone, Serialize)]
    pub struct Vpc {
        pub id: String,
        pub subnets: Vec<String>,
        pub security_groups: Vec<String>,
    }
    impl Vpc {
        pub fn existing(id: &str) -> Self {
            Vpc { id: id.to_owned(), subnets: Vec::new(), security_groups: Vec::new() }
        }
        pub fn subnets(mut self, ids: &[&str]) -> Self {
            self.subnets = ids.iter().map(|s| s.to_string()).collect();
            self
        }
        pub fn security_groups(mut self, ids: &[&str]) -> Self {
            self.security_groups = ids.iter().map(|s| s.to_string()).collect();
            self
        }
    }
}

pub mod azure {
    use super::*;
    use rondine::{Bucket, Entity, Resource};

    #[derive(Debug, Clone, Serialize)]
    pub struct AzureTarget {
        pub name: String,
        pub region: Option<String>,
        pub tenant: Option<String>,
        pub subscription: Option<String>,
        pub resource_group: Option<String>,
        pub network: Option<Network>,
        pub identity: Option<String>,
        pub bindings: Vec<Binding>,
        /// The app registration that protects a private app (a name or a client ID); function keys if not set.
        pub app_registration: Option<String>,
        pub logs: Logs,
        /// Days to keep logs; `None` leaves the cloud as it is.
        pub log_days: Option<u32>,
        /// Secret name → existing Key Vault secret (name in the target's vault, or a secret URI).
        pub secret_refs: std::collections::BTreeMap<String, String>,
        /// Memory and scaling of the function.
        pub compute: Compute,
        /// Variables that differ from the environment's.
        pub vars: std::collections::BTreeMap<String, String>,
        pub extensions: Vec<ExtensionRef>,
        /// The app's own domain.
        pub domain: Option<String>,
        /// A generated Worker on Cloudflare has the domain and forwards to the app.
        pub behind_cloudflare: bool,
        pub cloudflare_account: Option<String>,
    }

    /// Where log lines go.
    #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Logs {
        /// An Application Insights resource Rondine creates.
        #[default]
        Managed,
        /// An existing Application Insights resource, by its resource ID.
        Existing(String),
        Off,
    }

    pub fn target(name: &str) -> AzureTarget {
        AzureTarget {
            name: name.to_owned(),
            region: None,
            tenant: None,
            subscription: None,
            resource_group: None,
            app_registration: None,
            logs: Logs::Managed,
            log_days: None,
            network: None,
            identity: None,
            bindings: Vec::new(),
            secret_refs: Default::default(),
            compute: Compute::default(),
            vars: Default::default(),
            extensions: Vec::new(),
            domain: None,
            behind_cloudflare: false,
            cloudflare_account: None,
        }
    }

    impl AzureTarget {
        /// Takes a secret from an existing Key Vault secret instead of the one rondine manages.
        pub fn secret_ref(mut self, name: &str, secret: &str) -> Self {
            self.secret_refs.insert(name.to_owned(), secret.to_owned());
            self
        }
        pub fn region(mut self, region: &str) -> Self {
            self.region = Some(region.to_owned());
            self
        }
        /// The Entra ID tenant to sign in to (domain or ID).
        pub fn tenant(mut self, tenant: &str) -> Self {
            self.tenant = Some(tenant.to_owned());
            self
        }
        /// The Azure subscription this target deploys into (required).
        pub fn subscription(mut self, id: &str) -> Self {
            self.subscription = Some(id.to_owned());
            self
        }
        pub fn resource_group(mut self, name: &str) -> Self {
            self.resource_group = Some(name.to_owned());
            self
        }
        /// Protects a private app (`Env::private`) with an Entra ID app registration instead of
        /// function keys: its callers send tokens of their managed identities. `name` is looked up
        /// in the tenant (Application ID URI `api://<tenant ID>/<name>`) and created if it doesn't
        /// exist and you may create it; otherwise an administrator can create it beforehand. A
        /// client ID is used as it is, without looking it up.
        pub fn app_registration(mut self, name: &str) -> Self {
            self.app_registration = Some(name.to_owned());
            self
        }
        /// Sends log lines to an existing Application Insights resource instead of one that Rondine
        /// creates. `resource_id` is its full ID, `/subscriptions/../components/<name>`; it may be in
        /// another subscription. The app gets the right to write to it, so whoever deploys must be
        /// allowed to assign roles there.
        pub fn application_insights(mut self, resource_id: &str) -> Self {
            self.logs = Logs::Existing(resource_id.trim_end_matches('/').to_owned());
            self
        }
        /// Keeps no logs: no Application Insights, and `rondine logs` has nothing to show.
        pub fn no_logs(mut self) -> Self {
            self.logs = Logs::Off;
            self
        }
        /// How long the Application Insights resource that Rondine creates keeps logs, 4 to 730 days:
        /// `.keep_logs(30.days())`; 7 days otherwise. A shorter period deletes older logs.
        pub fn keep_logs(mut self, keep: std::time::Duration) -> Self {
            self.log_days = Some(days(keep));
            self
        }
        pub fn network(mut self, n: Network) -> Self {
            self.network = Some(n);
            self
        }
        pub fn identity(mut self, i: Identity) -> Self {
            self.identity = Some(i.0);
            self
        }
        /// Uses an existing storage account container for bucket `B`.
        pub fn bind<B: Bucket + Resource>(mut self, c: Container) -> Self {
            self.bindings.push(Binding {
                resource: ResourceRef::of::<B>(),
                existing: json!({ "account": c.account, "container": c.container }),
            });
            self
        }
        /// Uses an existing Cosmos DB container for entity `T`.
        pub fn bind_table<T: Entity + Resource>(mut self, c: CosmosContainer) -> Self {
            self.bindings.push(Binding {
                resource: ResourceRef::of::<T>(),
                existing: json!({ "account": c.account, "database": c.database, "container": c.container }),
            });
            self
        }
        scale_methods!(
            "The memory of each instance: 512, 2048 or 4096 MB; more memory also means more CPU. 2048 otherwise.",
            "At most this many instances, 1 to 1000. 100 otherwise.",
            "On Azure they only serve requests, not queues or schedules."
        );
        concurrency_method!("How many requests an instance works on at once, 1 to 1000. Azure decides otherwise, by the memory.");
        behind_cloudflare_methods!();
        common_target_methods!();
    }

    pub struct Container {
        account: String,
        container: String,
    }
    impl Container {
        pub fn existing(account: &str, container: &str) -> Self {
            Container { account: account.to_owned(), container: container.to_owned() }
        }
    }

    pub struct CosmosContainer {
        account: String,
        database: String,
        container: String,
    }
    impl CosmosContainer {
        pub fn existing(account: &str, database: &str, container: &str) -> Self {
            CosmosContainer { account: account.to_owned(), database: database.to_owned(), container: container.to_owned() }
        }
    }

    pub struct Identity(String);
    impl Identity {
        /// A user-assigned managed identity, by resource ID.
        pub fn existing(resource_id: &str) -> Self {
            Identity(resource_id.to_owned())
        }
    }

    #[derive(Debug, Clone, Serialize)]
    pub struct Network {
        pub subnet_id: String,
        pub private_endpoints: bool,
    }
    impl Network {
        pub fn existing_subnet(subnet_id: &str) -> Self {
            Network { subnet_id: subnet_id.to_owned(), private_endpoints: false }
        }
        /// Reach storage and databases through private endpoints only.
        pub fn private_endpoints(mut self) -> Self {
            self.private_endpoints = true;
            self
        }
    }
}

pub mod gcp {
    use super::*;
    use rondine::{Bucket, Resource};

    #[derive(Debug, Clone, Serialize)]
    pub struct GcpTarget {
        pub name: String,
        pub region: Option<String>,
        pub project: Option<String>,
        pub service_account: Option<String>,
        pub bindings: Vec<Binding>,
        /// Secret name → existing Secret Manager secret (`name`, `projects/p/secrets/s[/versions/v]`).
        pub secret_refs: std::collections::BTreeMap<String, String>,
        /// Memory and scaling of the function.
        pub compute: Compute,
        /// Cloud Run's `cpuIdle`.
        pub cpu_idle: bool,
        /// Cloud Run's `startupCpuBoost`.
        pub startup_cpu_boost: bool,
        /// Variables that differ from the environment's.
        pub vars: std::collections::BTreeMap<String, String>,
        pub extensions: Vec<ExtensionRef>,
        /// The app's own domain.
        pub domain: Option<String>,
        /// A generated Worker on Cloudflare has the domain and forwards to the app.
        pub behind_cloudflare: bool,
        pub cloudflare_account: Option<String>,
        pub log_days: Option<u32>,
        /// See [`AppSettings::shared_database`](crate::AppSettings::shared_database).
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        pub shared_database: bool,
    }

    pub fn target(name: &str) -> GcpTarget {
        GcpTarget {
            name: name.to_owned(),
            region: None,
            project: None,
            service_account: None,
            bindings: Vec::new(),
            secret_refs: Default::default(),
            compute: Compute::default(),
            cpu_idle: true,
            startup_cpu_boost: true,
            vars: Default::default(),
            extensions: Vec::new(),
            domain: None,
            behind_cloudflare: false,
            cloudflare_account: None,
            log_days: None,
            shared_database: false,
        }
    }

    impl GcpTarget {
        /// Takes a secret from an existing Secret Manager secret instead of the one rondine manages.
        pub fn secret_ref(mut self, name: &str, secret: &str) -> Self {
            self.secret_refs.insert(name.to_owned(), secret.to_owned());
            self
        }
        pub fn region(mut self, region: &str) -> Self {
            self.region = Some(region.to_owned());
            self
        }
        /// The GCP project this target deploys into (required).
        pub fn project(mut self, project: &str) -> Self {
            self.project = Some(project.to_owned());
            self
        }
        pub fn service_account(mut self, email: &str) -> Self {
            self.service_account = Some(email.to_owned());
            self
        }
        /// How long the project keeps its logs, 1 to 3650 days: `.keep_logs(30.days())`; 7 days otherwise.
        /// Google Cloud has one period for **all logs of the project**, also those of other programs.
        /// A shorter period deletes older logs. Without this, a period other than Google's own 30 days stays.
        pub fn keep_logs(mut self, keep: std::time::Duration) -> Self {
            self.log_days = Some(days(keep));
            self
        }
        /// Uses an existing GCS bucket for bucket `B`.
        pub fn bind<B: Bucket + Resource>(mut self, b: GcsBucket) -> Self {
            self.bindings.push(Binding { resource: ResourceRef::of::<B>(), existing: json!({ "bucket": b.0 }) });
            self
        }
        scale_methods!(
            "The memory of each instance, 512 to 32768 MB; above 4096 MB it also gets more CPUs. 512 otherwise.",
            "At most this many instances. Google Cloud's own limit applies otherwise, usually 100.",
            "On Google Cloud they serve everything the app does."
        );
        concurrency_method!("How many requests an instance works on at once, 1 to 1000. 80 otherwise.");
        /// Whether instances get CPU only while they work on requests, which Google Cloud calls request-based
        /// billing. That is the default. With `false` an instance is billed for as long as it runs, at a lower rate and
        /// without a fee per request, which can be cheaper for an app that is always busy.
        pub fn cpu_idle(mut self, only_during_requests: bool) -> Self {
            self.cpu_idle = only_during_requests;
            self
        }
        /// Whether instances get more CPU while they start, for shorter cold starts. They do by default, and Google
        /// Cloud bills it for that time.
        pub fn startup_cpu_boost(mut self, boost: bool) -> Self {
            self.startup_cpu_boost = boost;
            self
        }
        behind_cloudflare_methods!();
        common_target_methods!();
    }

    pub struct GcsBucket(String);
    impl GcsBucket {
        pub fn existing(name: &str) -> Self {
            GcsBucket(name.to_owned())
        }
    }
}

pub mod cloudflare {
    use super::*;
    use rondine::{Bucket, Resource};

    #[derive(Debug, Clone, Serialize)]
    pub struct CloudflareTarget {
        pub name: String,
        pub account: Option<String>,
        pub bindings: Vec<Binding>,
        /// Variables that differ from the environment's.
        pub vars: std::collections::BTreeMap<String, String>,
        pub extensions: Vec<ExtensionRef>,
        /// The app's own domain.
        pub domain: Option<String>,
    }

    pub fn target(name: &str) -> CloudflareTarget {
        CloudflareTarget { name: name.to_owned(), account: None, bindings: Vec::new(), vars: Default::default(), extensions: Vec::new(), domain: None }
    }

    impl CloudflareTarget {
        pub fn account(mut self, account_id: &str) -> Self {
            self.account = Some(account_id.to_owned());
            self
        }
        /// Uses an existing R2 bucket for bucket `B`.
        pub fn bind<B: Bucket + Resource>(mut self, b: R2Bucket) -> Self {
            self.bindings.push(Binding { resource: ResourceRef::of::<B>(), existing: json!({ "bucket": b.0 }) });
            self
        }
        common_target_methods!();
    }

    pub struct R2Bucket(String);
    impl R2Bucket {
        pub fn existing(name: &str) -> Self {
            R2Bucket(name.to_owned())
        }
    }
}

pub mod k8s {
    use super::*;
    use crate::k8s::{Part, Postgres, S3};
    use std::collections::BTreeMap;
    use std::time::Duration;

    /// Where the documents of an app are.
    #[derive(Debug, Clone, Default, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum AppPostgres {
        #[default]
        Shared,
        Dedicated(Postgres),
        Existing(String),
    }

    /// Settings of pods under the names of Kubernetes and Knative. `None` and empty are Rondine's defaults.
    #[derive(Debug, Clone, Default, Serialize)]
    pub struct Pods {
        pub memory_mb: Option<u32>,
        pub max_instances: Option<u32>,
        pub requests_per_instance: Option<u32>,
        pub cpu: Option<f64>,
        pub cpu_limit: Option<f64>,
        /// In seconds.
        pub scale_to_zero_after: Option<u64>,
        pub scale_down_delay: Option<u64>,
        pub node_selector: BTreeMap<String, String>,
        pub tolerations: Vec<Value>,
    }

    /// What only Kubernetes has.
    #[derive(Debug, Clone, Default, Serialize)]
    pub struct Options {
        pub pods: Pods,
        pub work: Pods,
        pub patches: Vec<(Part, Value)>,
        pub postgres: AppPostgres,
        pub storage: Option<S3>,
        pub accept_data_loss: bool,
    }

    macro_rules! pod_methods {
        ($($pods:tt).+) => {
            /// The CPUs that each pod is sure to get, and that it takes from the room of its node. 0.1 otherwise.
            pub fn cpu(mut self, cpus: f64) -> Self {
                self.$($pods).+.cpu = Some(cpus);
                self
            }
            /// The most CPUs that a pod gets. Without this, it may use what is free on its node, also to start faster.
            pub fn cpu_limit(mut self, cpus: f64) -> Self {
                self.$($pods).+.cpu_limit = Some(cpus);
                self
            }
            /// How long the last pod stays when there is nothing to do, up to an hour. 5 minutes otherwise.
            pub fn scale_to_zero_after(mut self, time: Duration) -> Self {
                self.$($pods).+.scale_to_zero_after = Some(time.as_secs());
                self
            }
            /// How long the pods of a peak stay after it, up to an hour. Not at all otherwise.
            pub fn scale_down_delay(mut self, time: Duration) -> Self {
                self.$($pods).+.scale_down_delay = Some(time.as_secs());
                self
            }
            /// Only nodes with this label run the pods. With several, a node needs all of them.
            pub fn node_selector(mut self, label: &str, value: &str) -> Self {
                self.$($pods).+.node_selector.insert(label.to_owned(), value.to_owned());
                self
            }
            /// Also nodes with the taint `key=value` and this effect, such as `NoSchedule`, may run the pods.
            pub fn toleration(mut self, key: &str, value: &str, effect: &str) -> Self {
                self.$($pods).+.tolerations.push(json!({ "key": key, "operator": "Equal", "value": value, "effect": effect }));
                self
            }
        };
    }

    /// The pods that work on queues, changes, schedules and files. What isn't set here is as for the pods that answer requests.
    #[derive(Debug, Clone, Default)]
    pub struct Work(Pods);

    impl Work {
        /// The memory of each pod.
        pub fn memory_mb(mut self, mb: u32) -> Self {
            self.0.memory_mb = Some(mb);
            self
        }
        /// At most this many pods.
        pub fn max_instances(mut self, n: u32) -> Self {
            self.0.max_instances = Some(n);
            self
        }
        /// How many handlers a pod runs at once. 10 otherwise, whatever the other pods have.
        pub fn requests_per_instance(mut self, n: u32) -> Self {
            self.0.requests_per_instance = Some(n);
            self
        }
        pod_methods!(0);
    }

    /// An app on a Kubernetes cluster, see [`crate::k8s::target`].
    #[derive(Debug, Clone, Serialize)]
    pub struct K8sTarget {
        pub name: String,
        pub context: Option<String>,
        pub registry: Option<String>,
        pub pull_secret: Option<String>,
        /// Memory and scaling of the pods.
        pub compute: Compute,
        pub options: Options,
        /// Variables that differ from the environment's.
        pub vars: std::collections::BTreeMap<String, String>,
    }

    impl K8sTarget {
        pub(crate) fn new(name: &str) -> K8sTarget {
            K8sTarget { name: name.to_owned(), context: None, registry: None, pull_secret: None, compute: Compute::default(), options: Options::default(), vars: Default::default() }
        }
        /// The cluster, by its context in your kubeconfig (required). `kubectl config get-contexts` lists them.
        pub fn context(mut self, context: &str) -> Self {
            self.context = Some(context.to_owned());
            self
        }
        /// Where the images of the app go, such as `ghcr.io/acme`. `rondine up` pushes them as whom you signed in with `docker login`,
        /// and the cluster has to be able to pull them. Only a cluster on this computer, made with kind, needs none.
        pub fn registry(mut self, registry: &str) -> Self {
            self.registry = Some(registry.to_owned());
            self
        }
        /// The secret with which the cluster pulls the images, if they aren't public: one of the type `kubernetes.io/dockerconfigjson`
        /// in the namespace `rondine-system`. `rondine up` copies it to the app. Your own sign-in never goes to the cluster.
        pub fn pull_secret(mut self, name: &str) -> Self {
            self.pull_secret = Some(name.to_owned());
            self
        }
        scale_methods!(
            "The memory of each pod, which Kubernetes keeps free for it, from 128 MB. 512 otherwise.",
            "At most this many pods. 100 otherwise.",
            "Without it, an app that gets no requests has no pods for them, and the next request waits until one has started."
        );
        concurrency_method!("How many requests a pod works on at once, 1 to 1000. 80 otherwise.");
        pod_methods!(options.pods);
        /// Changes the pods that work on queues, changes, schedules and files: `.work(|w| w.memory_mb(2048).max_instances(5))`.
        pub fn work(mut self, change: impl FnOnce(Work) -> Work) -> Self {
            self.options.work = change(Work(self.options.work)).0;
            self
        }
        /// Keeps the documents in a PostgreSQL that only this app has, with [`dedicated`](crate::k8s::dedicated), or in one that somebody
        /// else looks after, with [`existing`](crate::k8s::existing). Choose before the first `rondine up`: the data can't move later.
        pub fn postgres(mut self, postgres: impl Into<AppPostgres>) -> Self {
            self.options.postgres = postgres.into();
            self
        }
        /// Keeps the files of this app in a storage of their own, instead of the cluster's. `rondine up` takes the key from
        /// `RONDINE_STORAGE_ACCESS_KEY` and `RONDINE_STORAGE_SECRET_KEY`, and the cluster keeps it. Files that are there can't move.
        pub fn storage(mut self, storage: S3) -> Self {
            self.options.storage = Some(storage);
            self
        }
        /// Sets any other field of a Knative Service or a Kubernetes Job of the app, for what Rondine has no option for:
        /// `.patch(k8s::Part::Web, json!({ "metadata": { "annotations": { "example.com/team": "shop" } } }))`. It wins over Rondine's own
        /// value, and `null` takes a field away. Names, labels and the image that Rondine relies on can't be changed.
        pub fn patch(mut self, part: Part, fields: Value) -> Self {
            self.options.patches.push((part, fields));
            self
        }
        /// Confirms that production may run with one instance of PostgreSQL, or with [`Durability::Preferred`](crate::k8s::Durability).
        pub fn accept_data_loss(mut self) -> Self {
            self.options.accept_data_loss = true;
            self
        }
        /// Sets a variable for this target only. It wins over the environment's value.
        pub fn var(mut self, name: &str, value: &str) -> Self {
            self.vars.insert(name.to_owned(), value.to_owned());
            self
        }
    }
}

pub mod local {
    use super::*;

    /// The local runtime started by `rondine start`.
    #[derive(Debug, Clone, Serialize)]
    pub struct LocalTarget {
        pub name: String,
        /// How many local regions to run, replicating with each other.
        pub regions: u32,
        /// Port of the first region; the others use the next ports.
        pub port: u16,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        pub local_servers: bool,
    }

    pub fn target() -> LocalTarget {
        LocalTarget { name: "local".to_owned(), regions: 1, port: 8700, local_servers: false }
    }

    impl LocalTarget {
        pub fn regions(mut self, n: u32) -> Self {
            self.regions = n.max(1);
            self
        }
        pub fn port(mut self, port: u16) -> Self {
            self.port = port;
            self
        }
        /// Lets users of the app add MCP servers that run on this computer, such as `http://localhost:9000/mcp`, to try them while
        /// you develop. Everywhere else an added server has to be on the public internet.
        pub fn allow_local_servers(mut self) -> Self {
            self.local_servers = true;
            self
        }
        pub fn name(mut self, name: &str) -> Self {
            self.name = name.to_owned();
            self
        }
    }
}

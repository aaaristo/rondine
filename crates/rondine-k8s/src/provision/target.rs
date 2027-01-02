//! A cluster as the commands see it: one that was there before, or one that Rondine creates at a provider.

use super::{Cluster, ClusterSpec, Endpoints, Hosted, Outcome, Plan, Result};

pub enum Target {
    /// Somebody else created the cluster.
    Given(Box<Cluster>),
    Hosted(Box<Hosted>),
}

impl Target {
    pub async fn connect(spec: ClusterSpec) -> Result<Target> {
        Ok(match &spec.on {
            Some(_) => Target::Hosted(Box::new(Hosted::connect(spec, None, Endpoints::default()).await?)),
            None => Target::Given(Box::new(Cluster::connect(spec).await?)),
        })
    }

    pub async fn plan(&self) -> Result<Plan> {
        match self {
            Target::Given(c) => c.plan().await,
            Target::Hosted(h) => h.plan().await,
        }
    }

    /// `foreign`: also the settings of a Knative that somebody else installed.
    pub async fn apply(&self, foreign: bool, log: fn(String)) -> Result<Outcome> {
        match self {
            Target::Given(c) => c.apply(foreign, log).await,
            Target::Hosted(h) => h.apply(foreign, log).await,
        }
    }

    /// `delete_data`: also the storage, which otherwise stays when the cluster goes.
    pub async fn plan_down(&self, delete_data: bool) -> Result<Plan> {
        match self {
            Target::Given(c) => c.plan_down(delete_data).await,
            Target::Hosted(h) => h.plan_down(delete_data).await,
        }
    }

    pub async fn down(&self, delete_data: bool, log: fn(String)) -> Result<()> {
        match self {
            Target::Given(c) => c.down(delete_data, log).await,
            Target::Hosted(h) => h.down(delete_data, log).await,
        }
    }
}

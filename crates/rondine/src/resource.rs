//! A logical resource declared in code, so topology code can name it by type
//! (`Replication::full_mesh().only::<Order>()`).

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceKind {
    Table,
    Bucket,
    Queue,
}

/// Implemented by `#[derive(Entity)]`, `#[derive(Bucket)]` and `#[derive(Message)]`.
pub trait Resource {
    const KIND: ResourceKind;
    const NAME: &'static str;
}

//! # rondine
//!
//! Portable building blocks for backends that run unchanged on AWS, Azure, GCP,
//! Cloudflare and locally: HTTP functions, JSON documents, blobs, queues and cron.
//!
//! This crate is the only dependency of application code. It contains types,
//! traits and macros, but no provider SDK, no web framework and no async runtime.
//! Adapters (`rondine-local`, `rondine-aws`, ...) implement [`Platform`]
//! and drive an [`App`].
//!
//! Every limit in [`limits`] is the strictest across all targets and is enforced
//! by the core on every target, so portability problems show up locally.

pub mod app;
pub mod arrivals;
pub mod assets;
pub mod blob;
pub mod calls;
pub mod change;
pub mod compute;
pub mod cors;
pub mod ctx;
pub mod email;
pub mod encrypted;
pub mod entity;
pub mod error;
pub mod exchange;
pub mod fan_out;
pub mod fetch;
pub mod front;
pub mod hand_over;
pub mod hosted;
pub mod http;
pub mod id;
pub mod jobs;
pub mod key;
pub mod limits;
pub mod log;
pub mod metrics;
pub mod names;
pub mod operate;
pub mod otel;
pub mod patch;
#[doc(hidden)]
pub mod pauses;
pub mod public_address;
pub mod queue;
pub mod resource;
pub mod restore;
pub mod schedule;
pub mod sign_in;
pub mod store;
pub mod stream;
pub mod table;
pub mod time;
pub mod tool;
pub mod upload;
pub mod watch;

pub use app::App;
pub use blob::{Blob, BlobRange, BlobRef, Bucket, PresignedRequest};
pub use hand_over::HandedUpload;
pub use upload::UploadRef;
pub use change::Change;
pub use ctx::{Ctx, Platform};
pub use encrypted::Encrypted;
pub use entity::{Doc, Entity, Meta};
pub use error::{Error, ErrorKind, OptionExt, Result};
pub use id::Ulid;
pub use key::{Key, KeyPart, Partition, SortKey};
pub use queue::Message;
pub use resource::{Resource, ResourceKind};
pub use schedule::Tick;
pub use sign_in::User;
pub use table::{Page, PageParams};
pub use time::{DurationExt, Timestamp};
pub use tool::Tool;

pub use rondine_macros::{endpoint, on_change, on_message, on_upload, piece, schedule, Bucket, Entity, KeyPart, Message};

/// A boxed, `Send` future. Handlers and adapters exchange these.
pub type BoxFuture<'a, T> = futures::future::BoxFuture<'a, T>;

/// Everything application code usually needs.
pub mod prelude {
    pub use crate::app::App;
    pub use crate::blob::{Blob, BlobInfo, BlobRange, BlobRef, PresignedRequest};
    pub use crate::hand_over::HandedUpload;
    pub use crate::upload::UploadRef;
    pub use crate::fetch::{FetchResponse, FetchStream};
    pub use crate::change::Change;
    pub use crate::ctx::Ctx;
    pub use crate::encrypted::Encrypted;
    pub use crate::entity::{Doc, Meta};
    // trait + derive macro of the same name, re-exported together from the crate root
    pub use crate::{Bucket, Entity, KeyPart, Message};
    pub use crate::error::{Error, OptionExt, Result};
    pub use crate::http::{
        ApiError, ApiResult, Bytes, Created, HeaderMap, IntoResponse, Json, Method, NoContent, Path,
        Query, RawRequest, RawResponse, Redirect, Request, StatusCode, Body, Event, LastEventId, Sse,
    };
    pub use crate::id::Ulid;
    pub use crate::key::{Key, Partition, SortKey};
    pub use crate::schedule::Tick;
    pub use crate::sign_in::User;
    pub use crate::table::{Page, PageParams};
    pub use crate::time::{DurationExt, Timestamp};
    pub use crate::{debug, error, info, warn};
    pub use crate::{endpoint, endpoints, field, on_change, on_message, on_upload, piece, schedule, tables};
    pub use futures::{Stream, StreamExt, TryStreamExt};
    pub use serde::{Deserialize, Serialize};
}

/// Lists endpoints for [`App::endpoints`]: `endpoints![create_order, get_order]`.
#[macro_export]
macro_rules! endpoints {
    ($($endpoint:expr),* $(,)?) => {
        ::std::vec![$($crate::app::IntoEndpoint::into_endpoint($endpoint)),*]
    };
}

/// A typed handle to a field of an entity, for [`table::Table::patch`]: `field!(Order::status)`
/// (or `field!(model::Order, status)` with a path). In an enum entity, `field!(Bank::Account.balance)`.
/// Fails to compile if the field doesn't exist.
#[macro_export]
macro_rules! field {
    ($ty:ident :: $field:ident) => {
        <$ty>::__rn_fields().$field
    };
    ($ty:ident :: $kind:ident . $field:ident) => {
        <$ty>::__rn_fields().$kind.$field
    };
    ($ty:ty, $field:ident) => {
        <$ty>::__rn_fields().$field
    };
    ($ty:ty, $kind:ident . $field:ident) => {
        <$ty>::__rn_fields().$kind.$field
    };
}

/// Lists entity types for [`App::tables`]: `tables![Customer, Order]`.
#[macro_export]
macro_rules! tables {
    ($($entity:ty),* $(,)?) => {
        ::std::vec![$(<$entity as $crate::entity::Entity>::descriptor()),*]
    };
}

#[doc(hidden)]
pub mod __private {
    pub use futures;
    pub use serde_json;
}

//! Macros for rondine. Use them through the `rondine` crate, which re-exports them.

use proc_macro::TokenStream;
use syn::{parse_macro_input, DeriveInput};

mod derives;
mod handlers;
mod util;

fn emit(r: syn::Result<proc_macro2::TokenStream>) -> TokenStream {
    r.unwrap_or_else(syn::Error::into_compile_error).into()
}

/// Declares a table on a struct. See `rondine::Entity`.
#[proc_macro_derive(Entity, attributes(entity))]
pub fn derive_entity(input: TokenStream) -> TokenStream {
    emit(derives::entity(parse_macro_input!(input as DeriveInput)))
}

/// Makes a newtype or a unit enum usable as a key part and a path parameter.
#[proc_macro_derive(KeyPart)]
pub fn derive_key_part(input: TokenStream) -> TokenStream {
    emit(derives::key_part(parse_macro_input!(input as DeriveInput)))
}

/// Declares a bucket: `#[bucket(name = "invoices", replicate = true)]`.
#[proc_macro_derive(Bucket, attributes(bucket))]
pub fn derive_bucket(input: TokenStream) -> TokenStream {
    emit(derives::bucket(parse_macro_input!(input as DeriveInput)))
}

/// Declares a queue on its message type: `#[message(queue = "render-invoice", max_attempts = 5)]`.
#[proc_macro_derive(Message, attributes(message))]
pub fn derive_message(input: TokenStream) -> TokenStream {
    emit(derives::message(parse_macro_input!(input as DeriveInput)))
}

/// Turns an async function into an HTTP endpoint: `#[endpoint(POST "/customers/{id}/orders")]`. Its
/// response must start within 25 seconds, or `#[endpoint(POST "/reports", timeout = 120)]`, at most 225.
///
/// With `mcp`, it is also a tool for MCP clients (crate `rondine-mcp`, feature `server`). What a model reads about it, and the hints for
/// the client, come from the doc comment and the method, and can be set:
/// `#[endpoint(POST "/tickets", mcp(name = "create_ticket", title = "..", description = "..", destructive = false))]`.
#[proc_macro_attribute]
pub fn endpoint(attr: TokenStream, item: TokenStream) -> TokenStream {
    emit(handlers::endpoint(attr.into(), item.into()))
}

/// Turns an async function into a change feed handler: `#[on_change(Order)]`,
/// optionally `origin = any` to also see writes replicated from other regions.
#[proc_macro_attribute]
pub fn on_change(attr: TokenStream, item: TokenStream) -> TokenStream {
    emit(handlers::on_change(attr.into(), item.into()))
}

/// Turns an async function into the consumer of the queue its message type declares.
#[proc_macro_attribute]
pub fn on_message(attr: TokenStream, item: TokenStream) -> TokenStream {
    emit(handlers::on_message(attr.into(), item.into()))
}

/// Turns an async function into a handler for new files in a bucket: `#[on_upload(Photos)]`,
/// optionally only for some of them: `#[on_upload(Photos, prefix = "raw/")]`.
#[proc_macro_attribute]
pub fn on_upload(attr: TokenStream, item: TokenStream) -> TokenStream {
    emit(handlers::on_upload(attr.into(), item.into()))
}

/// Turns an async function into a handler that `ctx.fan_out(..)` runs for many inputs at the same time. It may take
/// 25 seconds, or `#[piece(timeout = 60)]`, at most 225. See `rondine::fan_out`.
#[proc_macro_attribute]
pub fn piece(attr: TokenStream, item: TokenStream) -> TokenStream {
    emit(handlers::piece(attr.into(), item.into()))
}

/// Turns an async function into a cron job: `#[schedule(cron = "0 3 * * *", run = once_globally)]`.
#[proc_macro_attribute]
pub fn schedule(attr: TokenStream, item: TokenStream) -> TokenStream {
    emit(handlers::schedule(attr.into(), item.into()))
}

/// Turns an async function into a durable workflow (crate `rondine-workflows`): `#[workflow]`. Its saved
/// name is the function's, with `-` for `_`; `#[workflow(name = "checkout")]` keeps it when you rename the
/// function.
#[proc_macro_attribute]
pub fn workflow(attr: TokenStream, item: TokenStream) -> TokenStream {
    emit(handlers::workflow(attr.into(), item.into()))
}

/// Turns an async function into a handler for the emails of a mailbox (crate `rondine-email`): `#[on_email(SUPPORT)]`.
#[proc_macro_attribute]
pub fn on_email(attr: TokenStream, item: TokenStream) -> TokenStream {
    emit(handlers::on_email(attr.into(), item.into()))
}

/// A job; see the crate `rondine-jobs`.
#[proc_macro_attribute]
pub fn job(attr: TokenStream, item: TokenStream) -> TokenStream {
    emit(handlers::job(attr.into(), item.into()))
}

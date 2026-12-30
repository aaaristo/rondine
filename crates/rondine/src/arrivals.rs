//! New files in a bucket: `#[on_upload(Photos)]`.
//!
//! Every cloud can put a message into a queue when a file is complete, however it got there: from the app,
//! through a presigned link, in parts, or with the cloud's own tools. Rondine points these at a queue of the app
//! ([`QUEUE`]), so new files get the retries and the dead-letter queue that messages have. An adapter turns
//! the message of its cloud into [`message`] before it hands it to [`App::handle_message`](crate::App::handle_message).

use crate::blob::BlobRef;
use crate::error::{Error, Result};
use crate::queue::QueueDescriptor;
use bytes::Bytes;

/// The queue Rondine adds for `#[on_upload]`. Apps can't declare one with this name.
pub const QUEUE: &str = "app-uploads";
/// How often a file is tried before its message moves to the dead-letter queue.
pub const MAX_ATTEMPTS: u32 = 5;

pub(crate) const DESCRIPTOR: QueueDescriptor = QueueDescriptor { name: QUEUE, max_attempts: MAX_ATTEMPTS };

/// The message about new files. `bucket` is the logical name.
pub fn message(files: &[BlobRef]) -> Bytes {
    serde_json::to_vec(files).unwrap_or_default().into()
}

pub(crate) fn files(body: &[u8]) -> Result<Vec<BlobRef>> {
    serde_json::from_slice(body).map_err(|e| Error::invalid(format!("{QUEUE}: not a message about new files: {e}")))
}

/// A prefix that every cloud takes as it is, or why it isn't one.
pub(crate) fn check_prefix(prefix: &str) -> std::result::Result<(), String> {
    let plain = prefix.bytes().all(|b| b.is_ascii_alphanumeric() || b"-._/".contains(&b));
    if !plain || prefix.len() > 256 || prefix.starts_with('/') || prefix.contains("//") {
        return Err(format!("the prefix `{prefix}` must be at most 256 of `a-z A-Z 0-9 - . _ /`, without `/` at the start or `//`"));
    }
    Ok(())
}

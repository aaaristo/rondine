//! Blobs: basics and byte ranges.

use super::fixtures::{Files, OtherFiles};
use super::{e2s, ensure, kind, Harness, Outcome, R};
use rondine::prelude::*;
use rondine::ErrorKind;
use std::sync::Arc;

pub(super) async fn blobs_basic(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let files = ctx.bucket::<Files>();
    let r = files.put("dir/a.txt", "hello").content_type("text/plain").await.map_err(e2s)?;
    ensure!(r.bucket == "rn-files" && r.key == "dir/a.txt", "unexpected ref {r:?}");
    files.put("dir/b.txt", "world").await.map_err(e2s)?;
    files.put("other/c.txt", "!").await.map_err(e2s)?;
    let blob = files.get(&r).await.map_err(e2s)?;
    ensure!(&blob.bytes[..] == b"hello", "read back {:?}", blob.bytes);
    ensure!(blob.content_type.as_deref() == Some("text/plain"), "content type was {:?}", blob.content_type);
    let listed: Vec<String> = files.list("dir/", None).await.map_err(e2s)?.items.into_iter().map(|i| i.key).collect();
    ensure!(listed == ["dir/a.txt", "dir/b.txt"], "list(dir/) gave {listed:?}");
    let url = files.presign_get(&r, 5.minutes()).await.map_err(e2s)?;
    ensure!(url.starts_with("http"), "presigned URL was {url:?}");
    let upload = files.presign_put("dir/upload.bin", 5.minutes()).await.map_err(e2s)?;
    ensure!(upload.method == "PUT" && upload.url.starts_with("http"), "presigned upload was {upload:?}");
    ensure!(upload.expires_at > ctx.now(), "presigned upload already expired: {upload:?}");
    files.delete(&r).await.map_err(e2s)?;
    kind(files.get(&r).await, ErrorKind::NotFound)?;
    kind(files.put("/abs", "x").await, ErrorKind::Invalid)?;
    kind(files.put("a/../b", "x").await, ErrorKind::Invalid)?;
    let foreign = ctx.bucket::<OtherFiles>().put("x.txt", "x").await.map_err(e2s)?;
    kind(files.get(&foreign).await, ErrorKind::Invalid)?;
    Ok(Outcome::Passed)
}

/// `head`, byte ranges and suffix ranges.
pub(super) async fn blobs_range(h: Arc<dyn Harness>) -> R {
    let b = h.ctx().bucket::<Files>();
    let data: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
    b.put("range/data.bin", data.clone()).content_type("application/octet-stream").await.map_err(e2s)?;

    let info = b.head("range/data.bin").await.map_err(e2s)?.ok_or("head found nothing")?;
    ensure!(info.size == 1000, "head size {}", info.size);
    ensure!(info.content_type.as_deref() == Some("application/octet-stream"), "head content type {:?}", info.content_type);
    ensure!(b.head("range/missing.bin").await.map_err(e2s)?.is_none(), "head of a missing blob");

    let check = |r: rondine::BlobRange, start: usize, end: usize| -> std::result::Result<(), String> {
        ensure!(r.start == start as u64 && r.total_size == 1000, "range at {} of {}, want {start} of 1000", r.start, r.total_size);
        ensure!(r.bytes[..] == data[start..end], "range {start}..{end} has the wrong bytes ({} bytes)", r.bytes.len());
        Ok(())
    };
    check(b.get_range("range/data.bin", 0..10).await.map_err(e2s)?, 0, 10)?;
    check(b.get_range("range/data.bin", 500..600).await.map_err(e2s)?, 500, 600)?;
    check(b.get_range("range/data.bin", 990..2000).await.map_err(e2s)?, 990, 1000)?;
    check(b.get_range("range/data.bin", 900..).await.map_err(e2s)?, 900, 1000)?;
    check(b.get_last("range/data.bin", 10).await.map_err(e2s)?, 990, 1000)?;
    check(b.get_last("range/data.bin", 5000).await.map_err(e2s)?, 0, 1000)?;
    kind(b.get_range("range/data.bin", 1000..).await, ErrorKind::Invalid)?;
    kind(b.get_range("range/missing.bin", 0..10).await, ErrorKind::NotFound)?;
    Ok(Outcome::Passed)
}

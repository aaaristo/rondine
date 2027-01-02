//! Blobs: basics, byte ranges and uploads in parts.

use super::fixtures::{seen, Files, OtherFiles};
use super::{e2s, ensure, kind, Harness, Outcome, R};
use rondine::prelude::*;
use rondine::ErrorKind;
use std::sync::Arc;
use std::time::Duration;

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

/// An upload that somebody else finishes with links, twice, and one that is given up.
pub(super) async fn blobs_hand_over(h: Arc<dyn Harness>) -> R {
    const PART: usize = rondine::limits::MIN_PART_BYTES as usize;
    const KEY: &str = "handed/a file.bin";
    if h.fetch_url().is_none() {
        return Ok(Outcome::Skipped("the harness has no address"));
    }
    let ctx = h.ctx();
    let files = ctx.bucket::<Files>();
    let data: Vec<u8> = (0..PART + 1000).map(|i| (i % 251) as u8).collect();
    let start = |key: &str| files.upload(key).content_type("video/quicktime").part_size(PART as u64);
    let handed = start(KEY).hand_over(3 * PART as u64, 5.minutes()).await.map_err(e2s)?;
    let handed: rondine::HandedUpload = serde_json::from_value(serde_json::to_value(&handed).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;

    // started, and never finished
    let mut out = handed.writer(&ctx).map_err(e2s)?;
    out.write(vec![7u8; PART + 1]).await.map_err(e2s)?;
    drop(out);
    ensure!(files.head(KEY).await.map_err(e2s)?.is_none(), "the file is there before it was finished");

    for again in [false, true] {
        let mut out = handed.writer(&ctx).map_err(e2s)?;
        for piece in data.chunks(1_000_003) {
            out.write(piece).await.map_err(e2s)?;
        }
        out.finish().await.map_err(|e| format!("finish (again: {again}): {e}"))?;
        let info = files.head(KEY).await.map_err(e2s)?.ok_or("no file after finish")?;
        ensure!(info.size == data.len() as u64 && info.content_type.as_deref() == Some("video/quicktime"), "the file is {info:?}");
    }
    let middle = files.get_range(KEY, PART as u64 - 10..PART as u64 + 10).await.map_err(e2s)?;
    ensure!(middle.bytes[..] == data[PART - 10..PART + 10], "the parts don't fit together");
    kind(start(KEY).hand_over(1, 5.minutes()).await, ErrorKind::Conflict)?;
    let mut out = handed.writer(&ctx).map_err(e2s)?;
    kind(out.write(vec![0u8; 3 * PART + 1]).await, ErrorKind::LimitExceeded)?;

    // given up
    let handed = start("handed/never.bin").hand_over(10, 5.minutes()).await.map_err(e2s)?;
    handed.abort(&ctx).await.map_err(e2s)?;
    handed.abort(&ctx).await.map_err(e2s)?;
    if h.cloud() != Some(rondine::app::Cloud::Azure) {
        let mut out = handed.writer(&ctx).map_err(e2s)?;
        out.write("too late").await.map_err(e2s)?;
        kind(out.finish().await, ErrorKind::NotFound)?;
        ensure!(files.head("handed/never.bin").await.map_err(e2s)?.is_none(), "an upload that was given up made a file");
    }
    Ok(Outcome::Passed)
}

/// A file uploaded in parts: in any order, one of them twice, and after an interruption.
pub(super) async fn blobs_upload(h: Arc<dyn Harness>) -> R {
    const PART: usize = rondine::limits::MIN_PART_BYTES as usize;
    const KEY: &str = "up/a movie.mov";
    let ctx = h.ctx();
    let files = ctx.bucket::<Files>();
    let data: Vec<u8> = (0..PART + 1000).map(|i| (i % 251) as u8).collect();
    let upload = files.upload(KEY).content_type("video/quicktime").size(data.len() as u64).part_size(PART as u64).start().await.map_err(e2s)?;
    ensure!(upload.part_count() == Some(2), "{:?} parts", upload.part_count());
    ensure!(upload.parts().await.map_err(e2s)?.is_empty(), "parts before anything was uploaded");
    upload.put_part(2, data[PART..].to_vec()).await.map_err(e2s)?;

    // another request, which only has what was stored
    let stored: rondine::UploadRef = serde_json::from_value(serde_json::to_value(upload.reference()).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
    let upload = files.resume_upload(&stored).map_err(e2s)?;
    kind(ctx.bucket::<OtherFiles>().resume_upload(&stored).map(|_| ()), ErrorKind::Invalid)?;
    kind(upload.complete().await, ErrorKind::Invalid)?;
    ensure!(files.head(KEY).await.map_err(e2s)?.is_none(), "the file is there although a part is missing");
    kind(upload.put_part(1, "too short").await, ErrorKind::Invalid)?;
    kind(upload.put_part(3, "x").await, ErrorKind::Invalid)?;

    // the wrong bytes first, then the right ones, with a link if the harness's storage has an address
    upload.put_part(1, vec![7u8; PART]).await.map_err(e2s)?;
    let first = data[..PART].to_vec();
    let link = upload.presign_part(1, 5.minutes()).await.map_err(e2s)?;
    ensure!(link.method == "PUT" && link.url.starts_with("http") && link.expires_at > ctx.now(), "presigned part was {link:?}");
    if h.fetch_url().is_some() {
        let mut req = ctx.fetch(Method::PUT, &link.url).timeout(Duration::from_secs(20)).body(first);
        for (k, v) in &link.headers {
            req = req.header(k, v);
        }
        let res = req.await.map_err(e2s)?;
        ensure!(res.status.is_success(), "the link answered {}: {}", res.status, String::from_utf8_lossy(&res.body));
    } else {
        upload.put_part(1, first).await.map_err(e2s)?;
    }
    let parts: Vec<(u32, u64)> = upload.parts().await.map_err(e2s)?.iter().map(|p| (p.number, p.size)).collect();
    ensure!(parts == [(1, PART as u64), (2, 1000)], "parts {parts:?}");

    let file = upload.complete().await.map_err(e2s)?;
    let info = files.head(&file).await.map_err(e2s)?.ok_or("no file after complete")?;
    ensure!(info.size == data.len() as u64 && info.content_type.as_deref() == Some("video/quicktime"), "the file is {info:?}");
    let middle = files.get_range(&file, PART as u64 - 10..PART as u64 + 10).await.map_err(e2s)?;
    ensure!(middle.bytes[..] == data[PART - 10..PART + 10], "the parts don't fit together");
    kind(upload.parts().await, ErrorKind::NotFound)?;
    kind(upload.complete().await, ErrorKind::NotFound)?;

    // given up: the file from before stays
    let upload = files.upload(KEY).start().await.map_err(e2s)?;
    upload.put_part(1, "never").await.map_err(e2s)?;
    upload.abort().await.map_err(e2s)?;
    upload.abort().await.map_err(e2s)?;
    kind(upload.put_part(2, "too late").await, ErrorKind::NotFound)?;
    kind(upload.complete().await, ErrorKind::NotFound)?;
    ensure!(files.head(KEY).await.map_err(e2s)?.map(|i| i.size) == Some(data.len() as u64), "an aborted upload changed the file");
    Ok(Outcome::Passed)
}

/// Files written piece by piece, smaller and larger than one part.
pub(super) async fn blobs_writer(h: Arc<dyn Harness>) -> R {
    const PART: usize = rondine::limits::MIN_PART_BYTES as usize;
    let files = h.ctx().bucket::<Files>();
    for (key, pieces) in [("out/empty", 0), ("out/small", 3), ("out/one-part", 80), ("out/large", 81)] {
        let mut out = files.writer(key).content_type("text/plain").part_size(PART as u64);
        for n in 0..pieces {
            out.write(vec![n as u8; PART / 80]).await.map_err(e2s)?;
        }
        ensure!(files.head(key).await.map_err(e2s)?.is_none(), "{key} is there before it is finished");
        let file = out.finish().await.map_err(e2s)?;
        let info = files.head(&file).await.map_err(e2s)?.ok_or("no file after finish")?;
        ensure!(info.size == (pieces * (PART / 80)) as u64 && info.content_type.as_deref() == Some("text/plain"), "{key} is {info:?}");
        if pieces > 0 {
            let last = files.get_last(&file, 1).await.map_err(e2s)?;
            ensure!(last.bytes[..] == [pieces as u8 - 1], "{key} ends with {:?}", last.bytes);
        }
    }
    let mut out = files.writer("out/never").part_size(PART as u64);
    out.write(vec![0u8; PART + 1]).await.map_err(e2s)?;
    out.abort().await.map_err(e2s)?;
    ensure!(files.head("out/never").await.map_err(e2s)?.is_none(), "an aborted file is there");
    Ok(Outcome::Passed)
}

/// The app hears about every new file with its prefix, however it was written, by its key as it is.
pub(super) async fn blobs_on_upload(h: Arc<dyn Harness>) -> R {
    let ctx = h.ctx();
    let files = ctx.bucket::<Files>();
    let odd = "arrivals/a b+c%20ü.txt";
    files.put(odd, "abc").await.map_err(e2s)?;
    h.uploaded("rn-files", odd, 3).await.map_err(e2s)?;
    files.put("elsewhere/x.txt", "x").await.map_err(e2s)?;
    let parts = files.upload("arrivals/parts.bin").start().await.map_err(e2s)?;
    parts.put_part(1, "1234").await.map_err(e2s)?;
    parts.complete().await.map_err(e2s)?;
    h.uploaded("rn-files", "arrivals/parts.bin", 4).await.map_err(e2s)?;
    let want = [format!("rn-files/{odd}:3"), "rn-files/arrivals/parts.bin:4".to_owned()];
    // the cloud's own message can take a moment to get into the queue
    for _ in 0..50 {
        h.drain().await.map_err(e2s)?;
        let mut missing = 0;
        for w in &want {
            missing += usize::from(seen(&ctx, "arrived", w).await.map_err(e2s)?.is_none());
        }
        if missing == 0 {
            let other = seen(&ctx, "arrived", "rn-files/elsewhere/x.txt:1").await.map_err(e2s)?;
            ensure!(other.is_none(), "a file without the prefix was reported");
            return Ok(Outcome::Passed);
        }
        ctx.sleep(Duration::from_millis(200)).await;
    }
    Err("the app didn't hear about its new files".into())
}

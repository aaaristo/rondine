---
title: Files
description: "Buckets, presigned links, large files in parts, and handlers for new files."
---

A bucket holds files. Derive `Bucket` on a type and register it with `.bucket::<T>()`.

```rust
#[derive(Bucket)]
#[bucket(name = "reports", replicate = true)]
pub struct Reports;
```

## Calls

`put(key, bytes)`, `get`, `try_get`, `head`, `get_range`, `get_last`, `list`, `delete`,
`presign_get(key, 5.minutes())` (a URL) and `presign_put(key, ..)` (method, URL and headers: send all of them to the
client). Use presigned requests for anything that may exceed 6 MB. Presigned GETs honour `Range`. A website on another
address can use them if it is an [allowed origin](/connect/websites/#websites-on-another-address-cors). The bucket name
`web-assets` is reserved.

## Large files

A phone that uploads a long video can lose its connection. Uploaded in parts, it goes on where it
stopped, and a part that failed is repeated alone:

```rust
// POST /videos: start, and remember whose upload it is
let upload = ctx.bucket::<Videos>().upload("holiday.mov").size(bytes).start().await?;
uploads.insert(&Pending { id, user, upload: upload.reference().clone() }).await?;

// GET /videos/{id}/parts/{n}: a link for one part, straight to the bucket
let upload = ctx.bucket::<Videos>().resume_upload(&pending.upload)?;
let link = upload.presign_part(n, 1.hours()).await?;

// GET /videos/{id}: the parts the bucket has, not the ones the client believes it sent
let arrived = upload.parts().await?;

// POST /videos/{id}/complete: now the file exists
let video: BlobRef = upload.complete().await?;
```

The client cuts the file into pieces of `upload.part_size()` bytes and sends each one with its link, in any
order and several at the same time. `complete` fails if a part is missing or has the wrong size, so
nobody ever reads half a file. Uploads that nobody completes are deleted after 7 days.

A handler that writes a large file itself needs the memory of one part only:

```rust
let mut out = ctx.bucket::<Exports>().writer("orders.jsonl");
out.write(&line).await?;                // as often as needed
let file: BlobRef = out.finish().await?;
```

### Let somebody else finish an upload

Another app, or any program that has no access to your bucket, can write a large file into it with links only:

```rust
// the app that owns the bucket: one file of up to 2 GiB, within 6 hours
let place = ctx.bucket::<Uploads>().upload(format!("scanned/{id}")).hand_over(2 << 30, 6.hours()).await?;
ctx.app("scanner").post("/files").json(&NewFile { id, deliver_to: place }).await?;

// the other app, in a job
let mut out = new_file.deliver_to.writer(&job)?;
out.write(&piece).await?;               // as often as needed
out.finish().await?;                    // now the file exists, and the owner's `#[on_upload]` runs
```

- `hand_over` returns a `HandedUpload`: up to 100 links, as JSON up to about 250 KB. That fits into a request, a document
  (use an [encrypted field](/build/tables/#encrypted-fields)) or the input of a job, but not into a queue message. Whoever has it can use it.
- Trying again is harmless: send the same file with a new writer. If it was finished before, `finish` succeeds.
- The key must be new: `hand_over` fails with `Conflict` if there is a file already.
- The file has at most 9500 MiB. In a handler, `writer(&ctx)` needs an upload with `.part_size(5 << 20)`, so at most 500 MiB.
- `place.abort(&job)` gives up. On Azure, whoever has the links can still write or replace this one file until they expire.
- The writer checks the size, the storage doesn't. Hand an upload only to somebody who may decide what is in the file.
- If the links come from a caller you don't trust, use `writer(&job)?.public_only()`.

## When a file arrives

A handler can run for every new file in a bucket, however it got there: written by the app, through a
presigned link, in parts, or with the cloud's own tools:

```rust
#[on_upload(Photos, prefix = "raw/")]
async fn shrink(ctx: Ctx, file: BlobRef) -> Result<()> {
    let photo = ctx.bucket::<Photos>().get(&file).await?;
    ctx.bucket::<Photos>().put(file.key.replace("raw/", "small/"), smaller(photo.bytes)?).await?;
    Ok(())
}

App::new("album").bucket::<Photos>().on_upload(shrink)
```

`rondine up` makes the bucket report its new files to a queue of the app, so they are handled like messages:
at least once and in any order. A file whose handler fails is tried 5 times, and then its message goes to the
dead-letter queue. A few things to know:

- A file uploaded in parts arrives once, when it is complete.
- A handler that writes into the prefix it watches starts itself again, for ever. Write somewhere else.
- By the time the handler runs, the file may have been replaced or deleted. It gets what is there now.
- Files that were there before the handler was deployed don't count as new.
- Two handlers can't watch the same files: their prefixes in a bucket must not overlap.

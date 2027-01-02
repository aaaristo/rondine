# Design: export and import

**Status:** 2027-01-01. Built as described here, and tested locally and against the emulators; the last section
says what wasn't tested. "To check" marks what I have read in the code or the documentation but not tried.

## Summary

```sh
rondine export prod --bucket exports                     # the tables of `prod`, as files in its bucket `exports`
rondine import prod-gcp --from prod --bucket exports     # documents and files, from cloud to cloud
rondine import prod --bucket exports --name legacy       # data that someone put into the bucket by hand
```

- **The app does the copying, not the command.** The command sends small requests to the deployed app through
  `rondine::operate`, as `rondine workflows` does, and the app reads and writes inside its cloud. For another cloud,
  the source app signs URLs and the destination app fetches them, so the bytes go from cloud to cloud and never
  through the computer with the command.
- **Every request is one short step** of about 12 seconds, and says where the next one goes on. The command repeats
  until nothing is left. Stopped at any point, the same command continues.
- **An import keeps versions.** Every document is written with `apply_replicated`, with the version it had. So an
  import can be repeated, two imports can overlap, and a document that is newer at the destination stays.
- **No snapshot.** An export of a running app is not one moment in time. To switch over, stop writing, then export
  and import once more.

Both apps need this version of Rondine, and the source app needs a bucket for the export, declared like any other.

## 1. Reading a whole table

`DocStore` gets one method. Today it has only `get` and `query`, both for one partition.

```rust
pub struct ScanRequest { pub table: String, pub cursor: Option<String>, pub limit: usize, pub max_bytes: Option<usize> }
pub struct ScanPage { pub items: Vec<StoredDoc>, pub cursor: Option<String> }

async fn scan(&self, req: ScanRequest) -> Result<ScanPage>;
```

The contract, checked by `docs_scan` in `rondine-conformance`:

- With the cursor of each page given to the next call, until a page has none, every document that was in the table
  from the first call to the last is returned. One that was written or deleted meanwhile is there in its old
  version, in its new one, or not at all. Each item is one whole version of one document.
- Nothing is returned twice in one pass over a table that doesn't change.
- Deleted documents are returned as tombstones (`body: None`, `meta.deleted`) for as long as the store has them,
  which is `TOMBSTONE_TTL`, 7 days. Expired documents are never returned.
- `meta.version`, `origin` and `updated_at` are those of the stored version.
- A page has at most `limit` items, and can have fewer, or none, and still have a cursor.
- With `max_bytes`, a page also ends once its documents have about that many bytes, after at least one document.
  500 documents of 400 KB are 200 MB, more than a Worker's memory. DynamoDB (1 MB) and Cosmos DB (4 MB) limit a
  page themselves and ignore it. Firestore can't end a query at bytes, so it is asked for 50 documents at a time.
- A cursor is valid in another process and a week later, and says nothing about the order.

The test writes 250 documents in 40 partitions, deletes some, lets one expire, scans with pages of 7 and of 1000,
and checks the set, the versions and the tombstones. Then it stops in the middle, writes and deletes, and checks
that everything untouched still arrives.

| Adapter | How | The cursor |
|---|---|---|
| Local | `SELECT .. WHERE (pk, sk) > (?, ?) ORDER BY pk, sk` | the last key |
| AWS | DynamoDB `Scan`, not consistent, which costs half | `LastEvaluatedKey` |
| Azure | Cosmos DB query over all partitions, one partition key range after the other | range and continuation. To check: that a continuation survives a week and a split |
| Google Cloud | Firestore `runQuery` ordered by document name | the last name |
| Cloudflare | The 16 registries of `rollback.rs` list the partition objects. Each is asked for its rows after a sort key | registry, object, sort key |

It is not in `Table<T>`. An app still can't scan: "every query needs a partition key" stays true for handlers.

## 2. Import writes with versions kept

For each line the destination app:

1. opens the encrypted fields and reads the body as the table's entity. `TableDescriptor` gets a function for that,
   which the derive writes: body in; partition key, sort key, index entries and expiry out. So the index entries are
   those of the destination's code, not of the source's.
2. calls `apply_replicated` with the line's `version` and `origin`. A line without a version gets the time the
   import began, and the origin `import`.

What follows from `apply_replicated` as it is today:

- A line is applied only if its `(version, origin)` is higher than what is stored. The same export imported twice
  changes nothing the second time. A document written at the destination later than the line wins.
- A tombstone deletes, under the same rule.
- The destination's clock moves past every version it has seen, so its own writes afterwards are newer.
- **Change handlers don't run** for imported documents, because their origin is not the destination's region. This
  is wanted: no emails go out a second time. Handlers with `origin = any` do run.
- **Upload handlers do run** for imported files. No cloud lets the app write a file without its event.

A line whose body doesn't fit the entity stops the import of that table, with the file and the line number.

## 3. The format

An export is a folder in a bucket:

```
<name>/manifest.json                    format 1, app, tables with their state, buckets, fingerprints of the keys
<name>/tables/<table>/000001-<id>.jsonl one document per line, about 4 MB per file; the manifest names them
<name>/files/<bucket>/<key>             a file, as it is; only with `export --with-files`, or put there by hand
<name>/state/                           how far each table and bucket is, while the export runs; an import ignores it
```

A line:

```json
{"pk":"ada","sk":"01JH..","body":{"user_id":"ada","id":"01JH..","title":"ship it"},"version":"1800000000000-0","origin":"aws-eu","updated_at":"2027-01-01T10:00:00.000Z"}
{"pk":"ada","sk":"01JG..","deleted":true,"version":"1800000000123-0","origin":"aws-eu","updated_at":"2027-01-01T10:00:00.123Z"}
```

**Data that never was in Rondine** needs only `{"body":{..}}` per line, in files of any name that ends in `.jsonl`
below `tables/<table>/`, and files below `files/<bucket>/`. No manifest. The keys come from the body. If `pk` and
`sk` are there, they must be the ones the body gives. The content type of a file is the one the bucket has for it.

**Files have no format of their own: a bucket is the format.** With `--from`, the destination copies from the
source's buckets directly, and no second copy is made. Without `--from`, it copies from `<name>/files/`.
`export --with-files` fills that folder, for an export that is complete by itself.

Not in the format: compression. To check whether it is worth it for the traffic between clouds.

## 4. An app that runs during the export

Promised: every document that didn't change during the export is in it once, and every line is one whole version.
Not promised: one moment in time, or that two documents fit each other.

To switch over:

1. Deploy the destination, without users. Copy the encryption key (section 6).
2. `export`, then `import --from`, while the source works. This is the long part.
3. Stop the writes at the source. Rondine has no switch for this: take the clients away, or deploy a version that
   refuses writes. The function must stay, because it does the export.
4. `export --since "<time of step 2>"`, then `import` again. Only documents changed since then are written to the
   export, deletes among them. The table is still read completely, but little is moved.
5. Send the clients to the destination.

Step 4 has to happen within 7 days of step 2, or deletes are lost with their tombstones. Don't write at both sides
between 2 and 5: the higher version wins, whichever side it is from. A file that was deleted at the source after
step 2 stays at the destination, and one that changed without changing its size is only copied with `--all-files`.

## 5. What isn't moved

- **Messages:** what is in queues and dead-letter queues, delayed messages, calls sent later, emails not yet sent.
- **Running workflows and jobs:** the tables `workflow-runs` and `job-runs` are left out, and the working files of
  jobs. A run is driven by timers and messages that stay behind, so a copied run would never go on. Let them finish
  first, or start them again at the destination.
- **Schedules:** they are code, so the destination has them once it is deployed, and both sides fire while both exist.
- Uploads in parts that aren't complete, and presigned URLs that were handed out.
- Secrets and variables, logs, metrics, backups, the website's files.
- The users: they are in the sign-in service.

`--tables` and `--buckets` choose less. The export's own bucket is never copied.

## 6. Encrypted fields and their key

The export has the ciphertext, never the value. A value is bound to its table, key and field, which an import keeps,
so it can be read at the destination if the destination has **the same keys under the same numbers**.

- The manifest has a fingerprint of each key: the first 8 bytes of SHA-256 over a fixed text and the key.
- `import` compares them before anything else, and stops if one differs or is missing.
- `import --copy-keys` copies the keys first: the command reads them at the source and stores them at the
  destination, as `rondine up` already does between the targets of one environment. It asks, because it replaces
  the key that `up` made there, and values written there before become unreadable. It doesn't look whether the
  destination has such values. Not possible from Cloudflare, whose secrets can't be read. A local destination has
  to be restarted to read the keys.
- A plain value in an encrypted field, as in data from elsewhere, is encrypted with the destination's key.

## 7. Limits

- **Size:** documents up to 400 KB as everywhere. Files up to the 950 GB of uploads in parts, copied in ranges of
  8 MB, so the app needs 8 MB of memory for it.
- **Memory:** a page of a scan ends at 4 MB, and so does a file of the export, so that another cloud can fetch it
  (a fetch answers with at most 20 MB).
- **Cloudflare:** a Worker may make 1000 requests to other services per invocation. The command limits a step
  there to 30 pages of an export and 200 lines of an import. Not measured on a real account.
- **Azure:** the vault has one secret for the ticket of a command, so the steps of one run share a ticket for a
  minute at a time. If another command on the same app replaces it, the app refuses the run's key once, and the
  run stores a new ticket for the repeat.
- **Versions:** a line whose `version` is more than ten minutes ahead of the destination's clock is refused,
  because the store's clock follows what it writes.
- **`--since 2h`:** the time is the one of the first run; a run that goes on keeps it.
- **Content types:** a listing of S3 doesn't name them, so a file without one in the listing is asked for by
  itself: one more request per file from AWS.
- **At once:** `--parallel 4` is the number of steps that write at the same time, over all tables and buckets.
  The files of one table are imported side by side, so that the writes of a moment go to several partitions.
- **Time:** one step is about 12 seconds, inside the 25 seconds of a request. `--parallel 4` runs so many tables and
  files at once. Within one table there is one reader; DynamoDB's parallel scan isn't used. How long a table of
  10 GB takes isn't measured.
- **Cost:** the export reads every document once and stores it a second time until the folder is deleted, which the
  command doesn't do. The import writes every document once, with its index entries and its change record. Between
  clouds the source's cloud bills the traffic out. A table with a fixed capacity can be throttled for the app too;
  use `--parallel 1`.
- **After a failure:** the export's state is in `<name>/state/`, one file per table. It names the files written so
  far and says where the scan goes on. A file is written before the state, under a name that no other step uses.
  So if the command repeats a step while the first one still runs in the app, each writes files of its own, and
  whichever state is written last is whole: its files and its cursor belong together. Files that no state names
  stay in the folder and are never read. If a state is written after the export seemed complete, the command
  says that it isn't, and the next run completes it. `--with-files` and the import keep their position among the files as
  the key of the next file, with its size and etag, and the upload and part of a large one. Not as a place in a
  listing: the bucket is live, and a file that is deleted would move the later ones forward. A file that was
  replaced or deleted meanwhile begins again or is left out; its parts so far are thrown away. The manifest gets the states at the end, and
  an import refuses an export that isn't complete. The import remembers finished parts, and where a part or a large
  file was cut off, in `.rondine/transfers/` on the computer with the command, and deletes the file when it is
  complete. Without that file it starts over, which is slower and changes nothing. The command repeats a step five
  times if the app can't be reached. An upload in parts that was cut off and never continued stays at the
  destination until its cloud removes it, 7 days at most.

## 8. Rights

The person with the command needs what `rondine workflows` needs, and nothing on tables or buckets:

| | To send a step | For `--copy-keys` |
|---|---|---|
| AWS | `lambda:InvokeFunction` | `secretsmanager:GetSecretValue`, `PutSecretValue` |
| Azure | Key Vault Secrets Officer on the app's vault, for the ticket | the same role |
| Google Cloud | write to Firestore, for the ticket; `roles/run.invoker` if the app is private | Secret Manager: read at the source, add a version at the destination |
| Cloudflare | a token that can query D1, for the ticket | write Workers secrets; reading isn't possible |
| Local | the project's folder. `rondine start` has to run | the same |

The app needs more than today only on AWS: `dynamodb:Scan` on its tables, which `rondine up` adds to its role.
Cosmos DB, Firestore and Durable Objects allow it with the rights the app has. To check: the roles on Azure and
Google Cloud, on real accounts.

The destination app must reach the source's storage over the internet. An Azure storage account behind private
endpoints refuses that.

## What gets built, and tested how

- `scan` in all five adapters, with `docs_scan` against each emulator.
- `rondine::transfer`: the steps, in the core, with no cloud in it. Local gets `operate` over HTTP with a ticket in a
  file, which it doesn't have today.
- `rondine export` and `rondine import`, with `--from`, `--since`, `--with-files`, `--tables`, `--buckets`,
  `--parallel`, `--all-files`, `--copy-keys`, and also `--restart` (export), `--no-files`, `--from-target` and
  `--yes` (import). In a local environment `--target` names a region, such as `local-b`.
- Tests with two local apps: all of it from one to the other; a stop after every step, then continuing; data from
  elsewhere; encrypted fields with the same key and with another one.
- Not tested, because there are no accounts: every real cloud, the rights above, `--copy-keys` outside local, and
  anything between two different clouds.

---
title: Tables
description: "JSON documents with typed keys, indexes, patches, atomic batches and encrypted fields."
---

A table holds JSON documents. Derive `Entity` on a struct and register it with `.tables(tables![..])`.

```rust
// Newtypes and unit enums can be key parts and path parameters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, KeyPart)]
#[serde(transparent)]
pub struct UserId(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, KeyPart)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Open,
    Done,
}

#[derive(Debug, Clone, Serialize, Deserialize, Entity)]
#[entity(
    table = "tasks",
    partition_key = user_id,
    sort_key = id,
    index(name = by_status, partition_key = status, sort_key = created_at),
    replicate = lww,
)]
pub struct Task {
    pub user_id: UserId,
    pub id: Ulid,
    pub title: String,
    pub status: Status,
    pub created_at: Timestamp,
    #[serde(default)]
    pub views: i64,
    pub report: Option<BlobRef>,
}
```

The derive generates `T::key(&pk, &sk)`, `T::partition(&pk)` and one function per index, such as `T::by_status(&v)`.
The attributes are `table`, `partition_key`, `sort_key` (optional), `index(name, partition_key, sort_key)`
(repeatable), `ttl = field` and `replicate = lww | none`. Key parts can be `String`, `Ulid`, `Timestamp`, `bool`,
`u32`, `u64`, `i32`, `i64`, and types that derive `KeyPart`.

A new field on a stored entity needs `#[serde(default)]` or `Option`, or old documents won't load.

## Calls

| Table call | Notes |
|---|---|
| `get(&key)` | `Option<Doc<T>>`; `.or_not_found()?` turns `None` into a 404 |
| `get_many(&keys)` | up to 100 keys, results in the same order |
| `insert(&v)` / `put(&v)` | `insert` fails with `Conflict` if it exists; `put` overwrites |
| `update(&key, closure)` | read-modify-write with retries; the closure may return `()` or `Result<()>` |
| `replace(&doc)` | writes only if the document hasn't changed since you read it |
| `patch(&key)` | `.when(..)`, `.set(field, &v)`, `.add(field, n)`, `.or_insert(&v)`; up to 8 changes |
| `delete(&key)` | |
| `query(partition or index)` | `.sort_key(..)`, `.desc()`, `.limit(n)`, `.cursor(c)`, `.page(p)`; `.await` for one page, `.stream()` for all |
| `batch(T::partition(&pk))` | `.insert`, `.put`, `.replace`, `.patch(&key, \|p\| p.add(..))`, `.delete`, `.delete_unchanged(&doc)`, then `.commit()`; atomic, one partition, up to 100 documents and 2 MB in all (a patch counts with its whole document) |

Sort key conditions: `SortKey::{eq, lt, le, gt, ge, between, begins_with}`.

`table.get_many(&keys)` reads up to 100 documents in one call, in order.

## What tables don't do

There are no filters, scans, joins, aggregates or full-text search. Every query needs a partition key, on the table or
on an index. Add an index for each access pattern, and keep counts with `patch().add()`. An index with few distinct
partition values, such as a status, concentrates traffic: fine for moderate volume. There are no transactions across
partitions or tables: use a [batch](#several-changes-at-once) within one partition, or change handlers and queues with
idempotent steps.

## Updating fields without a read

`patch` changes fields on the server, atomically, with optional conditions. Counters never
lose an update, however many writers there are.

```rust
let doc = ctx.table::<Account>()
    .patch(&Account::key(&id))
    .when(field!(Account::status).eq(&Status::Active))   // else PreconditionFailed
    .add(field!(Account::credits), -5)
    .set(field!(Account::last_charge_at), &ctx.now())
    .await?;                                             // the new version
```

`.or_insert(&value)` creates the document first if it's missing. Fields that are part of a key,
an index or the TTL can't be patched (use `update` for those).

## Several changes at once

A batch changes up to 100 documents of one partition, 2 MB in all. All of its operations happen, or none.
An enum puts several kinds of documents in one table, so one batch can change them together:

```rust
#[derive(Entity, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[entity(table = "bank", partition_key = bank, sort_key = id)]
pub enum Bank {
    Account { bank: BankId, id: AccountId, balance: i64 },
    Transfer { bank: BankId, id: TransferId, from: AccountId, to: AccountId, amount: i64 },
}

ctx.table::<Bank>().batch(Bank::partition(&bank))
    .patch(&Bank::account_key(&bank, &from), |p| {
        p.when(field!(Bank::Account.balance).ge(&50)).add(field!(Bank::Account.balance), -50)
    })
    .patch(&Bank::account_key(&bank, &to), |p| p.add(field!(Bank::Account.balance), 50))
    .insert(&transfer)
    .commit()
    .await?;                    // PreconditionFailed, and nothing changed, below 50
```

A batch also has `put`, `replace`, `delete`, and `delete_unchanged(&doc)`, which fails if someone
changed the document since it was read. Each document can be in a batch once. To list one kind,
query the partition with `.sort_key(Bank::account_keys())`. The sort key in the table starts with
the kind's serialized name, so renaming a kind changes its keys.

## Encrypted fields

For values that only the app may read, such as a customer's access token:

```rust
#[derive(Entity, Serialize, Deserialize)]
#[entity(table = "connections", partition_key = customer)]
pub struct Connection {
    pub customer: CustomerId,
    pub token: Encrypted<String>,       // any type; Option<Encrypted<..>> works too
}

let c = Connection { customer, token: token.into() };
ctx.table::<Connection>().put(&c).await?;
let c = ctx.table::<Connection>().get(&key).await?.or_not_found()?;
call_them(c.token.expose()).await?;
```

Tables, backups and logs only have the ciphertext, and a copy of it works nowhere else. An encrypted
field can't be part of a key or an index, a condition can't compare it, and it can't be part of a
response: that is an error instead of a leak. An existing field can become encrypted: what is stored
already stays readable, and is encrypted the next time its document is written.

`rondine up` creates the key in the cloud's secret store, and gives the same one to all targets of an
environment. **Without the key the values are lost, also those in backups.** `rondine down` keeps it, and
`down --delete-data` deletes it with the data, which `.production()` locks. For a new key, add
`.encryption_keys(2)` to the environment: values written from then on use it, and the old one stays
for those from before. `rondine start` uses a fixed key that is not secret.

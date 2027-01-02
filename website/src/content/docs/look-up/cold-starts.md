---
title: Cold starts
description: "How much longer the first request takes on each cloud, measured with two small apps."
---

When nobody has used an app for a while, the cloud stops it. The next request has to wait until a new instance has
started: a cold start. All requests after it are answered at once, until the app is idle again or needs more instances.

## What we measured

The extra time of a cold start, compared with the usual time of the same request:

| | Small app, median | Small app, 95% | Typical app, median | Typical app, 95% |
|---|---|---|---|---|
| Cloudflare | **0.01 s** | 0.78 s | **0.20 s** | 0.46 s |
| Google Cloud | **0.33 s** | 0.40 s | **0.48 s** | 1.00 s |
| AWS | **0.33 s** | 0.53 s | **0.64 s** | 0.85 s |
| Azure | **1.25 s** | 1.62 s | **1.67 s** | 2.24 s |

"95%" means that 95% of the cold starts were at least this fast. Each number comes from 24 cold starts; on Cloudflare
from 19 of the small app and 28 of the typical one.

- The **small app** has one endpoint that returns a number.
- The **typical app** checks who is signed in, then reads and writes one document. Its first request also gets the keys
  of the sign-in service and opens the connections to the database.

A usual request took 0.10 to 0.19 s, with the way from our computer to the cloud and back. Only the typical app on
Cloudflare took longer, 0.67 s, because this test writes to a new partition each time. On Cloudflare that is a new
Durable Object, which has to be created first.

## How

- On 1 and 2 January 2027, with Rondine 0.0.17, from one computer in Europe.
- AWS in `eu-north-1`, 512 MB. Azure in `italynorth`, 2048 MB. Google Cloud in `europe-west1`, 512 MB. Cloudflare has
  128 MB and no region to choose. All of these are the defaults.
- Each app was deployed twice to each cloud, with 20 to 25 minutes without requests between the rounds.
- Each round sent one request and then five more, each with a new connection. The time runs from the end of the TLS
  handshake to the first byte of the answer. The extra time is the first one minus the median of the five.
- The apps count their answers, so we know which requests really met a new instance. Others are left out: on Cloudflare
  the small app was often still running after 25 minutes, so there are only 19 cold starts of it.
- During one of the rounds our own connection was slow. It is included. Without it, the 95% values would be 0.36 s for
  Cloudflare's small app and 0.61 s for Google Cloud's typical app; the others stay the same.

These are a few hours on one day, and not a promise. Your app, its size and the region change the numbers.

## Without cold starts

`always_on` keeps instances running on AWS, Azure and Google Cloud. They cost money all the time, also while nobody
uses the app:

```rust
aws::target("aws").always_on(1)
```

See [memory and scaling](/run/environments/#memory-and-scaling).

## Measure it yourself

[`cold-starts.py`](https://github.com/aaaristo/rondine/blob/main/docs/measurements/cold-starts.py) needs Python and
`curl`. It works with any app whose `GET /` answers with the number of requests that its instance has answered before.
This is the whole small app:

```rust
use rondine::prelude::*;
use std::sync::atomic::{AtomicU32, Ordering};

static ANSWERS: AtomicU32 = AtomicU32::new(0);

#[endpoint(GET "/")]
async fn hello() -> Json<u32> {
    Json(ANSWERS.fetch_add(1, Ordering::Relaxed))
}

pub fn app() -> App {
    App::new("coldmin").endpoints(endpoints![hello])
}
```

Deploy it, and give the script the number of rounds, the minutes between them, and the address that `rondine up` prints:

```sh
python3 cold-starts.py 12 20 aws=https://... azure:1=https://...
```

`azure:1` is there because Azure sends a request of its own to `/` while it starts an instance, so yours is the second.
Afterwards, `rondine down <environment> --delete-data` removes the app.

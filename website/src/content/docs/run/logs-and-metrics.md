---
title: Logs and metrics
description: "Log lines, trace IDs, metrics and OpenTelemetry export."
---

```rust
info!(ctx, "order paid", order = id, cents = total);
```

`debug!`, `info!`, `warn!` and `error!` write one line with any fields you add. Rondine adds a line for
every request, message, change and scheduled run, with its result and duration. It never logs bodies,
headers or secrets. Failed requests answer with a general message; the reason is in the log.

## Trace IDs

Every line has a trace ID that stays the same from a request to the messages it sends, the handlers of
the tables it changes and the private apps it calls, so `rondine logs prod --trace <id>` shows the
whole story. Answers carry it in the `rondine-trace-id` header.

`Env::new().log_level(Level::Debug)` changes the lowest level written; it is `Info` otherwise. `Debug`
adds a line for every table, bucket and queue operation and every request sent, without contents.

## Contents of requests

To find a problem you can also log the contents of everything that goes in and out:

```rust
Env::new().log_payloads_until("2027-01-05T18:00:00Z") // at most 7 days ahead; stops by itself
```

Locally that is `rondine start --payloads`. Values of the app's secrets, and headers, fields and URL
parameters such as `authorization`, `password` or `token`, are hidden. Name your own with
`App::new("shop").sensitive(["iban", "birth_date"])`: all other personal data ends up in the logs.
Keys of documents and files are always shown. Each body is cut at 8 KB.

## Where lines are kept

On Azure the lines go to an Application Insights resource that `rondine up` creates; you pay for the
amount of logs. `azure::target("azure-eu").application_insights("/subscriptions/../components/shared")`
sends them to one you already have, and `.no_logs()` keeps none.

| | Logs are kept | Change it with |
|---|---|---|
| AWS | 7 days | `aws::target("aws").keep_logs(30.days())` |
| Azure | 7 days | `azure::target("azure-eu").keep_logs(30.days())` |
| Google Cloud | 7 days, all logs of the project | `gcp::target("gcp").keep_logs(30.days())` |
| Cloudflare | up to 7 days | |

`rondine down` leaves the logs on AWS and Azure; `--delete-data` deletes them too.

## Metrics

`rondine metrics prod --since 2h` shows what each cloud measures by itself, with nothing to set up: how
often the app ran, failures, durations, and what waits in the queues or was given up. Clouds only see the
app as a whole, so the numbers per endpoint and handler below come from the log lines.

## OpenTelemetry

To use New Relic, Grafana, Datadog or your own collector, send logs, traces and metrics there too, with
OpenTelemetry's protocol:

```rust
Env::new().telemetry(otlp("https://otlp.eu01.nr-data.net").header_secret("api-key", "NEW_RELIC_KEY"))
```

Store the key with `rondine secret set prod NEW_RELIC_KEY`. Traces show each request with the table, bucket
and queue operations, messages and changes it caused; metrics are durations per endpoint, queue, handler and
schedule. Contents logged with `log_payloads_until` are never sent, but the fields you log are. The cloud's own
logs stay as they are. On AWS and Google Cloud the data is sent before the answer is complete, because the app
is stopped after it, so every request waits for it: normally some milliseconds, and up to 3 seconds if the
service doesn't answer. After a failure Rondine leaves the service alone for a minute; what can't be sent is lost.

## From the terminal

```sh
rondine logs prod --since 2h --level error
rondine logs prod --trace <id>
rondine metrics prod --since 2h
```

Both commands only read.

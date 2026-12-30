//! The deployment package of a Flex Consumption custom handler app:
//!
//! ```text
//! host.json                          custom handler, HTTP forwarding, queue settings
//! handler                            the compiled app (Linux x86_64, executable)
//! rondine-http/function.json       every HTTP request (route `{*path}`)
//! rondine-piece/function.json      the pieces of fan-outs, if the app has any
//! rondine-change-<table>/…         Cosmos DB change feed trigger per watched table
//! rondine-queue-<queue>/…          queue trigger per consumed queue
//! rondine-tick-<schedule>/…        timer trigger per schedule that runs on this target
//! ```
//!
//! Flex Consumption runs Linux on x86_64, so the handler must be built for
//! `x86_64-unknown-linux-gnu` (or `-musl`). Physical names inside the package are
//! target-independent (containers and queues use logical names, the database is the app name,
//! connections are app settings), so one package can be promoted between environments; only the
//! set of timer functions depends on whether the target is a leader.

use super::cron::to_ncrontab;
use super::spec::{ManifestSpec, Names, TargetSpec, LEASE_CONTAINER};
use crate::handler::{function_name, Trigger, HTTP_FUNCTION, PIECE_FUNCTION};
use crate::util::sha256_hex;
use rondine::{Error, Result};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::io::Write;

/// The executable's file name in the package.
pub const HANDLER_EXECUTABLE: &str = "handler";
/// App setting prefix of the Cosmos DB trigger connection (`<prefix>__accountEndpoint`).
pub const COSMOS_CONNECTION: &str = "RONDINE_COSMOS";
/// App setting prefix of the queue trigger connection (`<prefix>__queueServiceUri`).
pub const STORAGE_CONNECTION: &str = "RONDINE_STORAGE";
/// How long an invocation may run: a streaming response lasts up to the portable 14 minutes
/// (`MAX_STREAM_DURATION`); buffered responses are still cut at the portable 25 s by the handler.
pub const FUNCTION_TIMEOUT: &str = "00:15:00";
/// How long a failed queue message stays invisible before its next attempt.
pub const QUEUE_RETRY_DELAY: &str = "00:00:30";

/// The deployment zip and a hash of everything in it (stored as the `rondine:code` tag).
pub struct Artifact {
    pub zip: Vec<u8>,
    /// The program itself, which also is the container of a job.
    pub binary: Vec<u8>,
    pub hash: String,
}

/// `host.json`. `maxDequeueCount` is app-wide, so it is the largest `max_attempts`; the handler
/// enforces each queue's own limit (see [`crate::handler`]).
pub fn host_json(m: &ManifestSpec) -> Value {
    let max_dequeue = m.queues.iter().map(|q| q.max_attempts).max().unwrap_or(5).max(1);
    json!({
        "version": "2.0",
        "functionTimeout": FUNCTION_TIMEOUT,
        "extensionBundle": { "id": "Microsoft.Azure.Functions.ExtensionBundle", "version": "[4.*, 5.0.0)" },
        "customHandler": {
            "description": { "defaultExecutablePath": HANDLER_EXECUTABLE, "workingDirectory": "", "arguments": [] },
            // The host reverse-proxies HTTP requests and streams responses back (SSE, chunked
            // bodies). Microsoft's docs name the setting in two ways, so both are set; forwarding
            // stays as the fallback for hosts that know neither.
            "enableProxyingHttpRequest": true,
            "http": { "enableProxying": true },
            "enableForwardingHttpRequest": true
        },
        "extensions": {
            "http": { "routePrefix": "" },
            "queues": {
                "messageEncoding": "none",
                "maxDequeueCount": max_dequeue,
                "visibilityTimeout": QUEUE_RETRY_DELAY,
                "batchSize": 16
            }
        },
        "logging": {
            "logLevel": { "default": "Information" },
            // by default only some of the lines are kept when there are many
            "applicationInsights": { "samplingSettings": { "isEnabled": false } }
        }
    })
}

/// Every function: its name (folder) and `function.json`.
pub fn functions(m: &ManifestSpec, t: &TargetSpec) -> Result<Vec<(String, Value)>> {
    let n = Names::new(t);
    // with an app registration, App Service checks the caller before the request gets here
    let auth = if t.private && t.app_registration.is_none() { "function" } else { "anonymous" };
    let mut out = vec![(
        HTTP_FUNCTION.to_owned(),
        json!({ "bindings": [
            { "type": "httpTrigger", "direction": "in", "name": "req", "authLevel": auth,
              "methods": ["get", "post", "put", "patch", "delete", "head", "options"], "route": "{*path}" },
            { "type": "http", "direction": "out", "name": "res" }
        ]}),
    )];
    if !m.pieces.is_empty() {
        out.push((
            PIECE_FUNCTION.to_owned(),
            json!({ "bindings": [
                { "type": "httpTrigger", "direction": "in", "name": "req", "authLevel": "anonymous",
                  "methods": ["post"], "route": rondine::fan_out::ROUTE.trim_start_matches('/') },
                { "type": "http", "direction": "out", "name": "res" }
            ]}),
        ));
    }
    for table in m.change_handlers.iter().map(|h| h.table.clone()).collect::<BTreeSet<_>>() {
        let mut def = json!({
                "bindings": [{
                    "type": "cosmosDBTrigger", "direction": "in", "name": "documents",
                    "connection": COSMOS_CONNECTION,
                    "databaseName": n.database(&m.app),
                    "containerName": n.container(&table),
                    "leaseContainerName": LEASE_CONTAINER,
                    "leaseContainerPrefix": format!("{table}-"),
                    "createLeaseContainerIfNotExists": false,
                    "startFromBeginning": true,
                    "maxItemsPerInvocation": 100
                }],
                // a failed batch is retried (at least once, in order) before the lease moves on
                "retry": { "strategy": "exponentialBackoff", "maxRetryCount": 5,
                           "minimumInterval": "00:00:02", "maximumInterval": "00:01:00" }
            });
        // a restored copy: not everything in it again, and not the progress restored with it
        if let (Some(copy), Some(since)) = (&t.data, &t.data_since) {
            let b = &mut def["bindings"][0];
            b["leaseContainerPrefix"] = json!(format!("{copy}-{table}-"));
            b["startFromBeginning"] = json!(false);
            b["startFromTime"] = json!(since);
        }
        out.push((function_name(&Trigger::Change(table.clone())), def));
    }
    for queue in m.message_handlers.iter().map(|h| h.queue.clone()).collect::<BTreeSet<_>>() {
        out.push((
            function_name(&Trigger::Queue(queue.clone())),
            json!({ "bindings": [{
                "type": "queueTrigger", "direction": "in", "name": "message",
                "queueName": n.queue(&queue), "connection": STORAGE_CONNECTION
            }]}),
        ));
    }
    for s in m.schedules_for(t) {
        out.push((
            function_name(&Trigger::Tick(s.name.clone())),
            json!({ "bindings": [{
                "type": "timerTrigger", "direction": "in", "name": "timer",
                "schedule": to_ncrontab(&s.cron)?, "runOnStartup": false, "useMonitor": true
            }]}),
        ));
    }
    Ok(out)
}

/// The zip method number.
const DEFLATE: u16 = 8;

/// A minimal ZIP writer (compressed entries, fixed timestamps so the same input gives the same bytes).
struct Zip {
    out: Vec<u8>,
    central: Vec<u8>,
    count: u16,
}

impl Zip {
    fn new() -> Self {
        Zip { out: Vec::new(), central: Vec::new(), count: 0 }
    }

    fn add(&mut self, name: &str, data: &[u8], mode: u32) -> Result<()> {
        let size = u32::try_from(data.len()).map_err(|_| Error::invalid(format!("{name} is larger than 4 GB")))?;
        let crc = crc32fast::hash(data);
        let mut packed = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
        let packed = packed.write_all(data).and_then(|()| packed.finish()).map_err(|e| Error::internal(format!("compressing {name}: {e}")))?;
        let packed_size = u32::try_from(packed.len()).map_err(|_| Error::invalid(format!("{name} is larger than 4 GB")))?;
        let offset = u32::try_from(self.out.len()).map_err(|_| Error::invalid("package is larger than 4 GB"))?;
        let (time, date) = (0u16, (1 << 5) | 1u16); // 1980-01-01 00:00
        let name_len = name.len() as u16;
        let mut local = Vec::new();
        local.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
        local.extend_from_slice(&20u16.to_le_bytes()); // version needed
        local.extend_from_slice(&0u16.to_le_bytes()); // flags
        local.extend_from_slice(&DEFLATE.to_le_bytes());
        local.extend_from_slice(&time.to_le_bytes());
        local.extend_from_slice(&date.to_le_bytes());
        local.extend_from_slice(&crc.to_le_bytes());
        local.extend_from_slice(&packed_size.to_le_bytes());
        local.extend_from_slice(&size.to_le_bytes());
        local.extend_from_slice(&name_len.to_le_bytes());
        local.extend_from_slice(&0u16.to_le_bytes());
        local.extend_from_slice(name.as_bytes());
        self.out.extend_from_slice(&local);
        self.out.extend_from_slice(&packed);

        let c = &mut self.central;
        c.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
        c.extend_from_slice(&((3u16 << 8) | 20).to_le_bytes()); // made by: Unix
        c.extend_from_slice(&20u16.to_le_bytes());
        c.extend_from_slice(&0u16.to_le_bytes());
        c.extend_from_slice(&DEFLATE.to_le_bytes());
        c.extend_from_slice(&time.to_le_bytes());
        c.extend_from_slice(&date.to_le_bytes());
        c.extend_from_slice(&crc.to_le_bytes());
        c.extend_from_slice(&packed_size.to_le_bytes());
        c.extend_from_slice(&size.to_le_bytes());
        c.extend_from_slice(&name_len.to_le_bytes());
        c.extend_from_slice(&0u16.to_le_bytes()); // extra
        c.extend_from_slice(&0u16.to_le_bytes()); // comment
        c.extend_from_slice(&0u16.to_le_bytes()); // disk
        c.extend_from_slice(&0u16.to_le_bytes()); // internal attributes
        c.extend_from_slice(&((0o100000 | mode) << 16).to_le_bytes()); // regular file + permissions
        c.extend_from_slice(&offset.to_le_bytes());
        c.extend_from_slice(name.as_bytes());
        self.count += 1;
        Ok(())
    }

    fn finish(mut self) -> Vec<u8> {
        let offset = self.out.len() as u32;
        let size = self.central.len() as u32;
        self.out.extend_from_slice(&self.central);
        self.out.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
        self.out.extend_from_slice(&0u16.to_le_bytes());
        self.out.extend_from_slice(&0u16.to_le_bytes());
        self.out.extend_from_slice(&self.count.to_le_bytes());
        self.out.extend_from_slice(&self.count.to_le_bytes());
        self.out.extend_from_slice(&size.to_le_bytes());
        self.out.extend_from_slice(&offset.to_le_bytes());
        self.out.extend_from_slice(&0u16.to_le_bytes());
        self.out
    }
}

/// Checks that `binary` is a Linux x86_64 ELF executable (what Flex Consumption runs).
pub fn check_binary(binary: &[u8]) -> Result<()> {
    let elf = binary.len() > 20 && &binary[..4] == b"\x7fELF";
    let x86_64 = elf && binary[4] == 2 && u16::from_le_bytes([binary[18], binary[19]]) == 0x3e;
    if !x86_64 {
        return Err(Error::invalid(
            "the handler must be a Linux x86_64 executable (build for x86_64-unknown-linux-gnu or -musl); Flex Consumption runs Linux on x86_64",
        ));
    }
    Ok(())
}

/// Builds the deployment zip for `t` from the compiled handler binary.
pub fn package(m: &ManifestSpec, t: &TargetSpec, binary: &[u8]) -> Result<Artifact> {
    check_binary(binary)?;
    let mut zip = Zip::new();
    let mut hashed = Vec::new();
    let host = serde_json::to_vec_pretty(&host_json(m))?;
    zip.add("host.json", &host, 0o644)?;
    hashed.extend_from_slice(&host);
    for (name, def) in functions(m, t)? {
        let bytes = serde_json::to_vec_pretty(&def)?;
        zip.add(&format!("{name}/function.json"), &bytes, 0o644)?;
        hashed.extend_from_slice(name.as_bytes());
        hashed.extend_from_slice(&bytes);
    }
    zip.add(HANDLER_EXECUTABLE, binary, 0o755)?;
    hashed.extend_from_slice(binary);
    Ok(Artifact { zip: zip.finish(), binary: binary.to_vec(), hash: sha256_hex(&hashed)[..16].to_owned() })
}

#[cfg(test)]
mod tests {
    use super::super::spec::{ChangeHandlerSpec, MessageHandlerSpec, QueueSpec, ScheduleSpec};
    use super::*;

    pub(crate) fn manifest() -> ManifestSpec {
        ManifestSpec {
            calls: vec![],
            models: vec![],
            jobs: vec![],
            pieces: vec![],
            app: "orders".into(),
            tables: vec![],
            buckets: vec![],
            queues: vec![QueueSpec { name: "render-invoice".into(), max_attempts: 5 }, QueueSpec { name: "mail".into(), max_attempts: 8 }],
            change_handlers: vec![ChangeHandlerSpec { table: "orders".into() }, ChangeHandlerSpec { table: "orders".into() }],
            message_handlers: vec![MessageHandlerSpec { queue: "render-invoice".into() }],
            upload_handlers: vec![],
            schedules: vec![
                ScheduleSpec { name: "expire".into(), cron: "0 3 * * *".into(), run: "once_globally".into() },
                ScheduleSpec { name: "sweep".into(), cron: "*/5 * * * *".into(), run: "every_region".into() },
            ],
            vars: vec![],
            secrets: vec![],
        }
    }

    fn fake_elf() -> Vec<u8> {
        let mut b = vec![0u8; 64];
        b[..4].copy_from_slice(b"\x7fELF");
        b[4] = 2;
        b[18] = 0x3e;
        b
    }

    #[test]
    fn host_and_functions() {
        let m = manifest();
        let mut t = super::super::spec::tests::target();
        let host = host_json(&m);
        assert_eq!(host["extensions"]["queues"]["maxDequeueCount"], 8, "the largest max_attempts");
        assert_eq!(host["extensions"]["queues"]["messageEncoding"], "none");
        assert_eq!(host["logging"]["applicationInsights"]["samplingSettings"]["isEnabled"], false, "every line is kept");
        assert_eq!(host["customHandler"]["enableForwardingHttpRequest"], true);
        assert_eq!(host["customHandler"]["enableProxyingHttpRequest"], true, "streaming responses");
        let names = |t: &TargetSpec| functions(&m, t).unwrap().into_iter().map(|(n, _)| n).collect::<Vec<_>>();
        assert_eq!(
            names(&t),
            ["rondine-http", "rondine-change-orders", "rondine-queue-render-invoice", "rondine-tick-expire", "rondine-tick-sweep"]
        );
        t.leader = false;
        assert!(!names(&t).contains(&"rondine-tick-expire".to_owned()), "once_globally only on the leader");
        let fns = functions(&m, &super::super::spec::tests::target()).unwrap();
        let change = &fns[1].1["bindings"][0];
        assert_eq!(change["databaseName"], "orders");
        assert_eq!(change["leaseContainerName"], LEASE_CONTAINER);
        assert_eq!(fns[3].1["bindings"][0]["schedule"], "0 0 3 * * *");
    }

    #[test]
    fn zip_is_deterministic_and_executable() {
        let m = manifest();
        let t = super::super::spec::tests::target();
        assert!(package(&m, &t, b"#!/bin/sh").is_err(), "not a Linux x86_64 binary");
        let a = package(&m, &t, &fake_elf()).unwrap();
        let b = package(&m, &t, &fake_elf()).unwrap();
        assert_eq!(a.zip, b.zip);
        assert_eq!(a.hash, b.hash);
        assert_eq!(&a.zip[..4], b"PK\x03\x04");
        // the handler entry carries mode 0755
        let needle = b"handler";
        let central = a.zip.windows(4).rposition(|w| w == b"PK\x01\x02").unwrap();
        let attrs = u32::from_le_bytes(a.zip[central + 38..central + 42].try_into().unwrap());
        assert_eq!(&a.zip[central + 46..central + 46 + needle.len()], needle);
        assert_eq!((attrs >> 16) & 0o777, 0o755);
        // unpacks to the same program, and is smaller
        let mut big = fake_elf();
        big.resize(100_000, 7);
        let zip = package(&m, &t, &big).unwrap().zip;
        assert!(zip.len() < 20_000, "{} bytes", zip.len());
        let entry = zip.windows(needle.len()).position(|w| w == needle).unwrap() + needle.len();
        let mut back = Vec::new();
        std::io::Read::read_to_end(&mut flate2::read::DeflateDecoder::new(&zip[entry..]), &mut back).unwrap();
        assert!(back == big);
    }
}

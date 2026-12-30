//! Event Grid's messages about new blobs, for `#[on_upload]`.

use crate::bindings::Bindings;
use base64::Engine;
use bytes::Bytes;
use rondine::BlobRef;
use serde_json::Value;

/// The core's message for one of Event Grid's, or `body` as it is if it isn't from there.
pub(crate) fn from_event_grid(body: &Bytes, bindings: &Bindings) -> Bytes {
    let parse = |b: &[u8]| serde_json::from_slice::<Value>(b).ok();
    // Microsoft doesn't say whether a storage queue gets these in base64, so both are fine
    let decoded = || base64::engine::general_purpose::STANDARD.decode(body.trim_ascii()).ok().and_then(|b| parse(&b));
    let events = match parse(body).filter(|v| !v.is_string()).or_else(decoded) {
        Some(Value::Array(events)) => events,
        Some(event @ Value::Object(_)) => vec![event],
        _ => return body.clone(),
    };
    if !events.iter().any(|e| e["eventType"].is_string()) {
        return body.clone();
    }
    let files: Vec<BlobRef> = events.iter().filter_map(|e| file(e, bindings)).collect();
    rondine::arrivals::message(&files)
}

fn file(event: &Value, bindings: &Bindings) -> Option<BlobRef> {
    if event["eventType"] != "Microsoft.Storage.BlobCreated" {
        return None;
    }
    // `/blobServices/default/containers/photos/blobs/raw/x.jpg`
    let (container, key) = event["subject"].as_str()?.strip_prefix("/blobServices/default/containers/")?.split_once("/blobs/")?;
    let Some(bucket) = bindings.logical_bucket(container) else {
        eprintln!("rondine-azure: a new blob in an unbound container: {container}");
        return None;
    };
    Some(BlobRef { bucket, key: key.to_owned() })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_of_event_grid() {
        let b = Bindings::from_vars([("RONDINE_BUCKET_RAW_PHOTOS".to_owned(), "raw-photos".to_owned())]);
        let read = |v: &str| String::from_utf8(from_event_grid(&v.to_owned().into(), &b).to_vec()).unwrap();
        let event = |kind: &str, container: &str| format!(r#"{{"subject":"/blobServices/default/containers/{container}/blobs/in/blobs/a b.jpg","eventType":"Microsoft.Storage.{kind}","data":{{"api":"PutBlockList"}}}}"#);
        let want = r#"[{"bucket":"raw-photos","key":"in/blobs/a b.jpg"}]"#;
        let created = event("BlobCreated", "raw-photos");
        assert_eq!(read(&created), want);
        assert_eq!(read(&format!("[{created}]")), want);
        assert_eq!(read(&base64::engine::general_purpose::STANDARD.encode(&created)), want);
        assert_eq!(read(&event("BlobDeleted", "raw-photos")), "[]");
        assert_eq!(read(&event("BlobCreated", "other")), "[]");
        assert_eq!(read(want), want, "the core's own message stays as it is");
    }
}

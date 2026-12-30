//! Cloud Storage's messages about new files, for `#[on_upload]`.

use crate::bindings::Bindings;
use bytes::Bytes;
use rondine::BlobRef;
use serde_json::Value;

/// The core's message for one of Cloud Storage's (which describes the object), or `body` as it is if it isn't
/// from there.
pub(crate) fn from_storage(body: Bytes, bindings: &Bindings) -> Bytes {
    let Ok(v) = serde_json::from_slice::<Value>(&body) else { return body };
    let (Some(physical), Some(key), true) = (v["bucket"].as_str(), v["name"].as_str(), v["kind"] == "storage#object") else { return body };
    match bindings.logical_bucket(physical) {
        Some(bucket) => rondine::arrivals::message(&[BlobRef { bucket, key: key.to_owned() }]),
        None => {
            eprintln!("rondine-gcp: a new file in an unbound bucket: {physical}");
            rondine::arrivals::message(&[])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_of_cloud_storage() {
        let mut b = Bindings::default();
        b.buckets.insert("RAW_PHOTOS".into(), "app-prod-raw-photos".into());
        let read = |v: &str| String::from_utf8(from_storage(v.to_owned().into(), &b).to_vec()).unwrap();
        let object = |bucket: &str| format!(r#"{{"kind":"storage#object","bucket":"{bucket}","name":"in/a b.jpg","size":"3"}}"#);
        let want = r#"[{"bucket":"raw-photos","key":"in/a b.jpg"}]"#;
        assert_eq!(read(&object("app-prod-raw-photos")), want);
        assert_eq!(read(&object("other")), "[]");
        assert_eq!(read(want), want);
    }
}

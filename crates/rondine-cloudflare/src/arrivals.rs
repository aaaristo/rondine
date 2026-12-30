//! R2's messages about new files, for `#[on_upload]`.

use crate::bindings::Bindings;
use rondine::http::Bytes;
use rondine::BlobRef;
use serde_json::Value;

/// The R2 actions that make a file.
pub const ACTIONS: [&str; 3] = ["PutObject", "CopyObject", "CompleteMultipartUpload"];

/// The core's message for one of R2's, or `body` as it is if it isn't from R2.
pub fn from_r2(body: Bytes, bindings: &Bindings) -> Bytes {
    let Ok(v) = serde_json::from_slice::<Value>(&body) else { return body };
    let (Some(action), Some(physical), Some(key)) = (v["action"].as_str(), v["bucket"].as_str(), v["object"]["key"].as_str()) else { return body };
    let file = bindings.upload_buckets.get(physical).filter(|_| ACTIONS.contains(&action)).map(|b| BlobRef { bucket: b.clone(), key: key.to_owned() });
    rondine::arrivals::message(file.as_slice())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_of_r2() {
        let mut b = Bindings::new("edge", "edge");
        b.upload_buckets.insert("app-prod-photos".into(), "photos".into());
        let read = |v: &str| String::from_utf8(from_r2(v.to_owned().into(), &b).to_vec()).unwrap();
        let event = |action: &str, bucket: &str| format!(r#"{{"account":"a","action":"{action}","bucket":"{bucket}","object":{{"key":"in/a b.jpg","size":3,"eTag":"x"}},"eventTime":"2026-01-01T00:00:00Z"}}"#);
        let want = r#"[{"bucket":"photos","key":"in/a b.jpg"}]"#;
        for action in ACTIONS {
            assert_eq!(read(&event(action, "app-prod-photos")), want);
        }
        assert_eq!(read(&event("DeleteObject", "app-prod-photos")), "[]");
        assert_eq!(read(&event("PutObject", "other")), "[]");
        assert_eq!(read(want), want);
    }
}

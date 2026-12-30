//! S3's messages about new files, for `#[on_upload]`.

use crate::bindings::Bindings;
use bytes::Bytes;
use rondine::BlobRef;
use serde_json::Value;

/// The core's message for one of S3's, or `body` as it is if it isn't from S3.
pub(crate) fn from_s3(body: Bytes, bindings: &Bindings) -> Bytes {
    let Ok(v) = serde_json::from_slice::<Value>(&body) else { return body };
    // S3 sends this once when the rule is made
    if v["Event"] == "s3:TestEvent" {
        return rondine::arrivals::message(&[]);
    }
    let Some(records) = v["Records"].as_array() else { return body };
    let files: Vec<BlobRef> = records.iter().filter_map(|r| file(r, bindings)).collect();
    rondine::arrivals::message(&files)
}

fn file(record: &Value, bindings: &Bindings) -> Option<BlobRef> {
    let physical = record["s3"]["bucket"]["name"].as_str()?;
    // encoded like a form: a space is `+`
    let key = rondine::app::percent_decode(&record["s3"]["object"]["key"].as_str()?.replace('+', " "))?;
    let Some(bucket) = bindings.logical_bucket(physical) else {
        eprintln!("rondine-aws: a new file in an unbound bucket: {physical}");
        return None;
    };
    Some(BlobRef { bucket, key })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_of_s3() {
        let mut b = Bindings::default();
        b.buckets.insert("RAW_PHOTOS".into(), "app-prod-raw-photos-1".into());
        let read = |v: &str| String::from_utf8(from_s3(v.to_owned().into(), &b).to_vec()).unwrap();
        let of = |bucket: &str, key: &str| read(&format!(r#"{{"Records":[{{"eventName":"ObjectCreated:Put","s3":{{"bucket":{{"name":"{bucket}"}},"object":{{"key":"{key}","size":3}}}}}}]}}"#));
        assert_eq!(of("app-prod-raw-photos-1", "in/a+b%2B%C3%BC.jpg"), r#"[{"bucket":"raw-photos","key":"in/a b+ü.jpg"}]"#);
        assert_eq!(of("someone-else", "x"), "[]");
        assert_eq!(read(r#"{"Service":"Amazon S3","Event":"s3:TestEvent","Bucket":"app-prod-raw-photos-1"}"#), "[]");
        let ours = r#"[{"bucket":"raw-photos","key":"x"}]"#;
        assert_eq!(read(ours), ours);
    }
}

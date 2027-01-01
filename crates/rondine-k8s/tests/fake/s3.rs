use super::Fake;
use hyper::{HeaderMap, Method};

fn error(status: u16, code: &str) -> (u16, String) {
    (status, format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>"))
}

enum May {
    Everything,
    /// Read and write files, but not create or delete buckets.
    Use(Vec<String>),
}

impl Fake {
    /// As much as making, emptying and deleting buckets needs. Signatures aren't checked, only whose key it is.
    pub(super) fn s3(&self, method: &Method, path: &str, query: &str, headers: &HeaderMap, body: &[u8]) -> (u16, String) {
        let mut s = self.state.lock().unwrap();
        let auth = headers.get("authorization").and_then(|h| h.to_str().ok()).unwrap_or_default();
        let access = auth.split_once("Credential=").and_then(|(_, r)| r.split('/').next()).unwrap_or_default();
        let Some(key) = s.keys.iter().find(|k| k["access_key"] == access || k["access"] == access).cloned() else { return error(403, "InvalidAccessKeyId") };
        if let Some(n) = s.unknown.get_mut(access).filter(|n| **n > 0) {
            *n -= 1;
            return error(403, "InvalidAccessKeyId");
        }
        let may = match key["grants"].as_array() {
            // Infomaniak: every key of the project may do everything
            None => May::Everything,
            Some(g) if g.iter().any(|g| g["permission"] == "fullaccess") => May::Everything,
            Some(g) => May::Use(g.iter().map(|g| g["bucket"].as_str().unwrap().to_owned()).collect()),
        };
        let (bucket, file) = path.trim_start_matches('/').split_once('/').unwrap_or((path.trim_start_matches('/'), ""));
        let whole = file.is_empty();
        let changes_bucket = whole && (*method == Method::PUT || *method == Method::DELETE);
        if let May::Use(all) = &may {
            if changes_bucket || !all.iter().any(|b| b == bucket) {
                return error(403, "AccessDenied");
            }
        }
        if *method == Method::PUT && whole {
            if s.taken.contains(bucket) {
                return error(409, "BucketAlreadyExists");
            }
            if s.buckets.contains_key(bucket) {
                return error(409, "BucketAlreadyOwnedByYou");
            }
            s.buckets.insert(bucket.to_owned(), Default::default());
            return (200, String::new());
        }
        let Some(files) = s.buckets.get_mut(bucket) else { return error(404, "NoSuchBucket") };
        match (method.as_str(), whole) {
            ("GET", true) => {
                let tag = if query.contains("versions") { ("ListVersionsResult", "Version") } else { ("ListBucketResult", "Contents") };
                // both lists are of the same files: there are no old versions here
                let list: String = files.keys().map(|k| format!("<{}><Key>{k}</Key><Size>1</Size></{}>", tag.1, tag.1)).collect();
                (200, format!("<{}><IsTruncated>false</IsTruncated>{list}</{}>", tag.0, tag.0))
            }
            ("POST", true) if query.contains("delete") => {
                let text = String::from_utf8_lossy(body);
                let keys: Vec<&str> = text.split("<Key>").skip(1).filter_map(|p| p.split("</Key>").next()).collect();
                files.retain(|k, _| !keys.contains(&k.as_str()));
                (200, "<DeleteResult></DeleteResult>".into())
            }
            ("DELETE", true) => {
                if !files.is_empty() {
                    return error(409, "BucketNotEmpty");
                }
                s.buckets.remove(bucket);
                (204, String::new())
            }
            _ => error(501, "NotImplemented"),
        }
    }
}

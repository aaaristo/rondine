//! Rules for logical names and keys that every target accepts.

use crate::limits::MAX_BLOB_KEY_BYTES;

/// Logical resource names (tables, buckets, queues, apps): lowercase `[a-z0-9-]`,
/// 3–40 characters, starting with a letter, no `--`, not ending with `-`.
/// This leaves room for generated prefixes and suffixes under Azure and S3 limits.
pub fn validate_resource_name(kind: &str, name: &str) -> Result<(), String> {
    let ok_chars = name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    let starts_with_letter = name.bytes().next().is_some_and(|b| b.is_ascii_lowercase());
    if !(3..=40).contains(&name.len())
        || !ok_chars
        || !starts_with_letter
        || name.ends_with('-')
        || name.contains("--")
    {
        return Err(format!(
            "{kind} name `{name}` must be 3-40 characters of [a-z0-9-], start with a letter, \
             and not contain `--` or end with `-`"
        ));
    }
    Ok(())
}

/// Blob keys: 1–1024 bytes of UTF-8, no leading `/`, no empty, `.` or `..` segments,
/// no backslashes and no control characters.
pub fn validate_blob_key(key: &str) -> Result<(), String> {
    if key.is_empty() || key.len() > MAX_BLOB_KEY_BYTES {
        return Err(format!("blob key must be 1-{MAX_BLOB_KEY_BYTES} bytes"));
    }
    if key.chars().any(|c| c.is_control() || c == '\\') {
        return Err(format!("blob key `{key}` contains a control character or backslash"));
    }
    if key.split('/').any(|seg| seg.is_empty() || seg == "." || seg == "..") {
        return Err(format!(
            "blob key `{key}` must not start or end with `/`, contain `//`, or use `.`/`..` segments"
        ));
    }
    Ok(())
}

/// Configuration variable and secret names: `[A-Z][A-Z0-9_]*`, at most 64 characters, and
/// not starting with a prefix that platforms reserve (`AWS_`, `AZURE_`, `GOOGLE_`, `CF_`,
/// `RONDINE_`, `LAMBDA_`, `FUNCTIONS_`, `K_`, `X_`, and Azure App Service's `WEBSITE_`,
/// `SCM_`, `APPSETTING_`, `AZUREWEBJOBS`).
pub fn validate_config_name(kind: &str, name: &str) -> Result<(), String> {
    let ok = !name.is_empty()
        && name.len() <= 64
        && name.bytes().next().is_some_and(|b| b.is_ascii_uppercase())
        && name.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
    if !ok {
        return Err(format!("{kind} name `{name}` must be [A-Z][A-Z0-9_]*, at most 64 characters"));
    }
    const RESERVED: [&str; 13] = [
        "AWS_", "AZURE_", "GOOGLE_", "CF_", "RONDINE_", "LAMBDA_", "FUNCTIONS_", "K_", "X_", "WEBSITE_", "SCM_", "APPSETTING_",
        "AZUREWEBJOBS",
    ];
    if let Some(p) = RESERVED.iter().find(|p| name.starts_with(*p)) {
        return Err(format!("{kind} name `{name}` uses the reserved prefix `{p}`"));
    }
    Ok(())
}

/// Partition and sort key values: no control characters, at most
/// [`crate::limits::MAX_KEY_BYTES`] bytes.
pub fn validate_key_value(what: &str, value: &str) -> Result<(), String> {
    if value.len() > crate::limits::MAX_KEY_BYTES {
        return Err(format!("{what} is longer than {} bytes", crate::limits::MAX_KEY_BYTES));
    }
    if value.chars().any(char::is_control) {
        return Err(format!("{what} contains a control character"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_names() {
        assert!(validate_resource_name("bucket", "invoices").is_ok());
        assert!(validate_resource_name("queue", "render-invoice").is_ok());
        assert!(validate_resource_name("bucket", "In").is_err());
        assert!(validate_resource_name("bucket", "a--b").is_err());
        assert!(validate_resource_name("bucket", "1abc").is_err());
        assert!(validate_resource_name("bucket", "abc-").is_err());
    }

    #[test]
    fn blob_keys() {
        assert!(validate_blob_key("2026/12/inv-42.pdf").is_ok());
        assert!(validate_blob_key("/abs").is_err());
        assert!(validate_blob_key("a//b").is_err());
        assert!(validate_blob_key("a/../b").is_err());
        assert!(validate_blob_key("").is_err());
    }
}

//! Small helpers shared by the REST clients: clocks, encodings, signatures and XML.

use base64::Engine;
use rondine::{Error, Timestamp};
use hmac::{Hmac, Mac};
use sha2::Sha256;

pub fn now() -> Timestamp {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    Timestamp::from_millis(ms)
}

/// What a service asks for with `retry-after` (seconds) or `x-ms-retry-after-ms`.
pub fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<std::time::Duration> {
    let number = |name: &str| headers.get(name)?.to_str().ok()?.trim().parse::<f64>().ok().filter(|n| (0.0..1e6).contains(n));
    number("x-ms-retry-after-ms").map(|ms| ms / 1000.0).or_else(|| number("retry-after")).map(std::time::Duration::from_secs_f64)
}

/// Waits before the next attempt; `false` if there is none.
pub async fn pause(pauses: &mut rondine::pauses::Pauses, asked: Option<std::time::Duration>) -> bool {
    match pauses.next(u128::from_le_bytes(random_bytes()), asked) {
        Some(d) => {
            tokio::time::sleep(d).await;
            true
        }
        None => false,
    }
}

pub fn random_bytes<const N: usize>() -> [u8; N] {
    let mut b = [0u8; N];
    getrandom::getrandom(&mut b).expect("OS randomness");
    b
}

/// `(year, month, day, hour, minute, second, weekday)` of a timestamp, weekday 0 = Sunday.
pub fn civil(t: Timestamp) -> (i64, u32, u32, u32, u32, u32, u32) {
    let ms = t.as_millis();
    let days = ms.div_euclid(86_400_000);
    let secs = ms.rem_euclid(86_400_000) / 1000;
    // Howard Hinnant's civil_from_days
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + i64::from(m <= 2);
    let weekday = (days + 4).rem_euclid(7) as u32;
    (y, m, d, (secs / 3600) as u32, (secs % 3600 / 60) as u32, (secs % 60) as u32, weekday)
}

/// `Fri, 25 Dec 2026 18:45:59 GMT` (the `x-ms-date` format).
pub fn rfc1123(t: Timestamp) -> String {
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let (y, mo, d, h, mi, s, wd) = civil(t);
    format!("{}, {d:02} {} {y:04} {h:02}:{mi:02}:{s:02} GMT", DAYS[wd as usize], MONTHS[mo as usize - 1])
}

/// `2026-12-25T18:45:59Z` (SAS times: whole seconds).
pub fn iso_seconds(t: Timestamp) -> String {
    let (y, mo, d, h, mi, s, _) = civil(t);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")
}

pub fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

pub fn unb64(s: &str) -> Option<Vec<u8>> {
    base64::engine::general_purpose::STANDARD.decode(s.trim()).ok()
}

pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes any key length");
    mac.update(msg);
    mac.finalize().into_bytes().to_vec()
}

/// Whether `tag` (hex) is the [`hmac_sha256`] of `msg`, in constant time.
pub fn hmac_matches(key: &[u8], msg: &[u8], tag: &str) -> bool {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes any key length");
    mac.update(msg);
    unhex(tag).is_some_and(|tag| mac.verify_slice(&tag).is_ok())
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len()).step_by(2).map(|i| s.get(i..i + 2).and_then(|h| u8::from_str_radix(h, 16).ok())).collect()
}

pub fn sha256_hex(s: &[u8]) -> String {
    use sha2::Digest;
    hex(&Sha256::digest(s))
}

/// Percent-encodes everything except RFC 3986 unreserved characters (and `/` if `keep_slash`).
pub fn pct(s: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => out.push(b as char),
            b'/' if keep_slash => out.push('/'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

pub fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(c),
        }
    }
    out
}

pub fn xml_unescape(s: &str) -> String {
    if !s.contains('&') {
        return s.to_owned();
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        rest = &rest[i..];
        let Some(end) = rest.find(';') else { break };
        let entity = &rest[1..end];
        let decoded = match entity {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            _ if entity.starts_with("#x") => u32::from_str_radix(&entity[2..], 16).ok().and_then(char::from_u32),
            _ if entity.starts_with('#') => entity[1..].parse().ok().and_then(char::from_u32),
            _ => None,
        };
        match decoded {
            Some(c) => {
                out.push(c);
                rest = &rest[end + 1..];
            }
            None => {
                out.push('&');
                rest = &rest[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// Every `<tag>…</tag>` element body in `xml` (not nested in a same-named element), raw.
pub fn xml_all<'a>(xml: &'a str, tag: &str) -> Vec<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(i) = rest.find(&open) {
        let after = &rest[i + open.len()..];
        let Some(j) = after.find(&close) else { break };
        out.push(&after[..j]);
        rest = &after[j + close.len()..];
    }
    out
}

/// The text of the first `<tag>…</tag>`, unescaped. `<tag />` counts as empty.
pub fn xml_text(xml: &str, tag: &str) -> Option<String> {
    xml_all(xml, tag).first().map(|s| xml_unescape(s))
}

/// reqwest names the reason (a timeout, a closed connection) only in the causes.
fn with_causes(e: &dyn std::error::Error) -> String {
    let mut out = e.to_string();
    let mut next = e.source();
    while let Some(cause) = next {
        out.push_str(&format!(": {cause}"));
        next = cause.source();
    }
    out
}

/// Maps a transport error to `Unavailable` (retrying may help).
pub fn transport(what: &str) -> impl Fn(reqwest::Error) -> Error + '_ {
    // Azure's addresses can be long and signed
    move |e: reqwest::Error| Error::unavailable(format!("{what}: {}", with_causes(&e.without_url())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates() {
        let t = Timestamp::parse_rfc3339("2026-12-25T18:45:59Z").unwrap();
        assert_eq!(rfc1123(t), "Fri, 25 Dec 2026 18:45:59 GMT");
        assert_eq!(iso_seconds(t), "2026-12-25T18:45:59Z");
        assert_eq!(rfc1123(Timestamp::UNIX_EPOCH), "Thu, 01 Jan 1970 00:00:00 GMT");
    }

    #[test]
    fn encodings() {
        assert_eq!(pct("a b/c?", false), "a%20b%2Fc%3F");
        assert_eq!(pct("a b/c", true), "a%20b/c");
        assert_eq!(xml_unescape("&lt;a&gt; &amp; &#x41;&#66; &bogus"), "<a> & AB &bogus");
        assert_eq!(xml_escape("<a & 'b'>"), "&lt;a &amp; &apos;b&apos;&gt;");
        let x = "<R><B><N>a</N></B><B><N>b&amp;c</N></B><M/></R>";
        let names: Vec<String> = xml_all(x, "B").iter().filter_map(|b| xml_text(b, "N")).collect();
        assert_eq!(names, ["a", "b&c"]);
        assert_eq!(unhex(&hex(b"xyz")).unwrap(), b"xyz");
    }
}

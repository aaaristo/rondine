//! Names of restored copies of an app's tables. Used by `rondine restore` and the adapters.

use crate::{Error, Result, Timestamp};

/// The name of the copy restored to `to`: `r2612281400` for 2026-12-28 14:00 UTC.
pub fn copy_name(to: Timestamp) -> String {
    let (y, mo, d, h, mi, _) = crate::schedule::civil(to);
    format!("r{:02}{mo:02}{d:02}{h:02}{mi:02}", y.rem_euclid(100))
}

/// Whether `name` is one of [`copy_name`].
pub fn is_copy_name(name: &str) -> bool {
    name.len() == 11 && name.starts_with('r') && name[1..].bytes().all(|b| b.is_ascii_digit())
}

/// A moment to restore to: `2026-12-28 14:00`, with `T` instead of the space, seconds, and `Z` if you
/// like. Always UTC, and cut to the minute, the finest every cloud offers.
pub fn parse_time(text: &str) -> Result<Timestamp> {
    let bad = || Error::invalid(format!("`{text}` is not a time such as `2026-12-28 14:00` (UTC)"));
    let t = text.trim().trim_end_matches('Z').replacen(' ', "T", 1);
    let full = match t.len() {
        16 => format!("{t}:00Z"),
        19 => format!("{t}Z"),
        _ => return Err(bad()),
    };
    let at = Timestamp::parse_rfc3339(&full).ok_or_else(bad)?;
    // a month 13 would silently become the next January
    if !at.to_string().starts_with(&full[..19]) {
        return Err(bad());
    }
    Ok(Timestamp::from_millis(at.as_millis().div_euclid(60_000) * 60_000))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_and_names() {
        for text in ["2026-12-28 14:00", "2026-12-28T14:00", "2026-12-28 14:00:59", "2026-12-28T14:00:30Z"] {
            let t = parse_time(text).unwrap();
            assert_eq!(t.to_string(), "2026-12-28T14:00:00.000Z", "{text}");
            assert_eq!(copy_name(t), "r2612281400");
        }
        for bad in ["yesterday", "2026-12-28", "2026-13-28 14:00", ""] {
            assert!(parse_time(bad).is_err(), "{bad}");
        }
        assert!(is_copy_name("r2612281400") && !is_copy_name("original") && !is_copy_name("r26122814x0"));
    }
}

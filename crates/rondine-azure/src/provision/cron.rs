//! Portable 5-field cron → NCRONTAB (the timer trigger's 6 fields, seconds first, UTC).

use rondine::{Error, Result};

fn weekday_seven_is_sunday(field: &str) -> String {
    field
        .split(',')
        .map(|part| {
            let (range, step) = match part.split_once('/') {
                Some((r, s)) => (r, Some(s)),
                None => (part, None),
            };
            let range = match range.split_once('-') {
                Some(("0", "7")) => "*".to_owned(),
                Some((a, "7")) => format!("{a}-6,0"),
                _ if range == "7" => "0".to_owned(),
                _ => range.to_owned(),
            };
            match step {
                Some(s) => format!("{range}/{s}"),
                None => range,
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// `0 3 * * *` → `0 0 3 * * *`. Like AWS, an expression that restricts both day-of-month and
/// day-of-week is refused: cron reads it as "either", which NCRONTAB does not promise.
pub fn to_ncrontab(expr: &str) -> Result<String> {
    let f: Vec<&str> = expr.split_whitespace().collect();
    if f.len() != 5 {
        return Err(Error::invalid(format!("cron `{expr}` must have 5 fields")));
    }
    if f[2] != "*" && f[4] != "*" {
        return Err(Error::invalid(format!("cron `{expr}` restricts both day fields; Azure timer triggers cannot express that")));
    }
    if f[4].contains('/') && f[4].contains('7') {
        return Err(Error::invalid(format!("cron `{expr}`: use 0 for Sunday in stepped day-of-week fields")));
    }
    Ok(format!("0 {} {} {} {} {}", f[0], f[1], f[2], f[3], weekday_seven_is_sunday(f[4])))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts() {
        assert_eq!(to_ncrontab("0 3 * * *").unwrap(), "0 0 3 * * *");
        assert_eq!(to_ncrontab("*/15 9-17 * * 1-5").unwrap(), "0 */15 9-17 * * 1-5");
        assert_eq!(to_ncrontab("0 0 1 1 *").unwrap(), "0 0 0 1 1 *");
        assert_eq!(to_ncrontab("0 12 * * 7").unwrap(), "0 0 12 * * 0");
        assert_eq!(to_ncrontab("0 12 * * 5-7").unwrap(), "0 0 12 * * 5-6,0");
        assert_eq!(to_ncrontab("0 12 * * 0,6").unwrap(), "0 0 12 * * 0,6");
        assert_eq!(to_ncrontab("0 12 * * 0-7").unwrap(), "0 0 12 * * *");
        assert!(to_ncrontab("0 0 1 * 1").is_err());
        assert!(to_ncrontab("0 0 * *").is_err());
    }
}

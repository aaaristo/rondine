//! Portable 5-field cron → Cloudflare Cron Trigger expression.
//!
//! Cron Triggers are UTC and 5-field like the portable form, but number weekdays 1-7 with
//! 1 = Sunday (the portable form uses 0-6 with 0 = Sunday, 7 also Sunday). Weekdays are
//! therefore written as names (`SUN`..`SAT`), which mean the same thing everywhere. The
//! runtime matches a trigger back to its schedules by this converted expression.

use rondine::schedule::Cron;
use rondine::{Error, Result};

const NAMES: [&str; 7] = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

fn weekday_set(field: &str) -> Result<[bool; 7]> {
    let bad = || Error::invalid(format!("bad weekday field `{field}`"));
    let num = |s: &str| -> Result<u32> { s.parse::<u32>().ok().filter(|n| *n <= 7).ok_or_else(bad) };
    let mut set = [false; 7];
    for part in field.split(',') {
        let (range, step) = match part.split_once('/') {
            Some((r, s)) => (r, s.parse::<u32>().ok().filter(|s| *s > 0).ok_or_else(bad)?),
            None => (part, 1),
        };
        let (lo, hi) = if range == "*" {
            (0, 6)
        } else if let Some((a, b)) = range.split_once('-') {
            (num(a)?, num(b)?)
        } else {
            let n = num(range)?;
            (n, if part.contains('/') { 7 } else { n })
        };
        if lo > hi {
            return Err(bad());
        }
        let mut d = lo;
        while d <= hi {
            set[(d % 7) as usize] = true;
            d += step;
        }
    }
    Ok(set)
}

/// `0 3 * * *` → `0 3 * * *`, `*/15 9-17 * * 1-5` → `*/15 9-17 * * MON,TUE,WED,THU,FRI`.
pub fn to_cloudflare_cron(expr: &str) -> Result<String> {
    expr.parse::<Cron>().map_err(Error::invalid)?;
    let f: Vec<&str> = expr.split_whitespace().collect();
    let dow = if f[4] == "*" {
        "*".to_owned()
    } else {
        let set = weekday_set(f[4])?;
        if set.iter().all(|d| *d) {
            "*".to_owned()
        } else {
            NAMES.iter().zip(set).filter(|(_, on)| *on).map(|(n, _)| *n).collect::<Vec<_>>().join(",")
        }
    };
    Ok(format!("{} {} {} {} {dow}", f[0], f[1], f[2], f[3]))
}

/// Normalizes whitespace and case, to compare a trigger's cron with a converted one.
pub fn same_cron(a: &str, b: &str) -> bool {
    let norm = |s: &str| s.split_whitespace().map(str::to_ascii_uppercase).collect::<Vec<_>>();
    norm(a) == norm(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts() {
        assert_eq!(to_cloudflare_cron("0 3 * * *").unwrap(), "0 3 * * *");
        assert_eq!(to_cloudflare_cron("0 0 1 1 *").unwrap(), "0 0 1 1 *");
        assert_eq!(to_cloudflare_cron("*/15 9-17 * * 1-5").unwrap(), "*/15 9-17 * * MON,TUE,WED,THU,FRI");
        assert_eq!(to_cloudflare_cron("0 12 * * 0,6").unwrap(), "0 12 * * SUN,SAT");
        assert_eq!(to_cloudflare_cron("0 12 * * 7").unwrap(), "0 12 * * SUN");
        assert_eq!(to_cloudflare_cron("0 12 * * 5-7").unwrap(), "0 12 * * SUN,FRI,SAT");
        assert_eq!(to_cloudflare_cron("0 12 * * */2").unwrap(), "0 12 * * SUN,TUE,THU,SAT");
        assert_eq!(to_cloudflare_cron("0 12 * * 0-6").unwrap(), "0 12 * * *");
        assert!(to_cloudflare_cron("0 0 1 * 1").is_err(), "both day fields");
        assert!(to_cloudflare_cron("0 0 * *").is_err());
        assert!(same_cron("0  3 * * mon", "0 3 * * MON"));
    }
}

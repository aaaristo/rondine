//! Cron schedules: 5-field expressions in UTC, at least once.

use crate::time::Timestamp;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Passed to `#[schedule]` handlers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tick {
    pub name: String,
    /// When this run was due (not when it started).
    pub scheduled_at: Timestamp,
    /// When this run must be finished: [`MAX_TICK_DURATION`](crate::limits::MAX_TICK_DURATION)
    /// after it started, on every target. Long jobs should stop before it and continue on the
    /// next run, keeping their progress in a table.
    pub deadline: Timestamp,
}

impl Tick {
    /// A run of schedule `name` that was due at `scheduled_at`. The core sets the deadline when
    /// it dispatches the run.
    pub fn new(name: impl Into<String>, scheduled_at: Timestamp) -> Self {
        Tick { name: name.into(), scheduled_at, deadline: scheduled_at }
    }

    /// Time left until [`Tick::deadline`] (zero once it has passed).
    pub fn time_left(&self, now: Timestamp) -> std::time::Duration {
        std::time::Duration::from_millis((self.deadline.as_millis() - now.as_millis()).max(0) as u64)
    }
}

/// Where a schedule runs when the app is deployed to several regions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunPolicy {
    /// On the leader target only (with failover to the next leader).
    OnceGlobally,
    /// In every region.
    EveryRegion,
}

/// A parsed 5-field cron expression: minute hour day-of-month month day-of-week.
/// Supports `*`, numbers, ranges `a-b`, steps `*/n` and `a-b/n`, and lists `a,b`.
/// Day of week is 0-6 with 0 = Sunday (7 is accepted as Sunday). UTC only, because
/// Cloudflare Cron Triggers are UTC-only.
#[derive(Clone, PartialEq, Eq)]
pub struct Cron {
    expr: String,
    minutes: u64,
    hours: u32,
    days: u32,
    months: u16,
    weekdays: u8,
    days_any: bool,
    weekdays_any: bool,
}

impl fmt::Debug for Cron {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Cron({:?})", self.expr)
    }
}

impl fmt::Display for Cron {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.expr)
    }
}

fn parse_field(field: &str, min: u32, max: u32, name: &str) -> Result<u64, String> {
    let mut mask = 0u64;
    for part in field.split(',') {
        let (range, step) = match part.split_once('/') {
            Some((r, s)) => (r, s.parse::<u32>().map_err(|_| format!("bad step in {name}: `{part}`"))?),
            None => (part, 1),
        };
        if step == 0 {
            return Err(format!("step must be positive in {name}: `{part}`"));
        }
        let (lo, hi) = if range == "*" {
            (min, max)
        } else if let Some((a, b)) = range.split_once('-') {
            let a = a.parse::<u32>().map_err(|_| format!("bad {name}: `{part}`"))?;
            let b = b.parse::<u32>().map_err(|_| format!("bad {name}: `{part}`"))?;
            (a, b)
        } else {
            let v = range.parse::<u32>().map_err(|_| format!("bad {name}: `{part}`"))?;
            (v, if part.contains('/') { max } else { v })
        };
        if lo < min || hi > max || lo > hi {
            return Err(format!("{name} `{part}` is outside {min}-{max}"));
        }
        let mut v = lo;
        while v <= hi {
            mask |= 1u64 << v;
            v += step;
        }
    }
    Ok(mask)
}

impl FromStr for Cron {
    type Err = String;
    fn from_str(expr: &str) -> Result<Self, String> {
        let fields: Vec<&str> = expr.split_whitespace().collect();
        if fields.len() != 5 {
            return Err(format!("cron `{expr}` must have 5 fields: minute hour day month weekday"));
        }
        if fields[2] != "*" && fields[4] != "*" {
            return Err(format!(
                "cron `{expr}` restricts both day of month and day of week; that is not portable \
                 (AWS EventBridge cannot express it). Restrict one and keep the other `*`"
            ));
        }
        let mut weekdays = parse_field(fields[4], 0, 7, "weekday")?;
        if weekdays & (1 << 7) != 0 {
            weekdays = (weekdays | 1) & 0x7f;
        }
        Ok(Cron {
            expr: expr.to_owned(),
            minutes: parse_field(fields[0], 0, 59, "minute")?,
            hours: parse_field(fields[1], 0, 23, "hour")? as u32,
            days: parse_field(fields[2], 1, 31, "day")? as u32,
            months: parse_field(fields[3], 1, 12, "month")? as u16,
            weekdays: weekdays as u8,
            days_any: fields[2] == "*",
            weekdays_any: fields[4] == "*",
        })
    }
}

/// UTC calendar fields of a timestamp: (year, month, day, hour, minute, second).
pub(crate) fn civil(t: Timestamp) -> (i64, u32, u32, u32, u32, u32) {
    let ms = t.as_millis();
    let days = ms.div_euclid(86_400_000);
    let secs = ms.rem_euclid(86_400_000) / 1000;
    // Howard Hinnant's civil_from_days
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d, (secs / 3600) as u32, (secs % 3600 / 60) as u32, (secs % 60) as u32)
}

fn weekday(t: Timestamp) -> u32 {
    // 1970-01-01 was a Thursday (4)
    (t.as_millis().div_euclid(86_400_000) + 4).rem_euclid(7) as u32
}

impl Cron {
    pub fn expr(&self) -> &str {
        &self.expr
    }

    fn day_matches(&self, t: Timestamp) -> bool {
        let (_, _, d, _, _, _) = civil(t);
        let dom = self.days & (1 << d) != 0;
        let dow = self.weekdays & (1 << weekday(t)) != 0;
        match (self.days_any, self.weekdays_any) {
            (true, true) => true,
            (false, true) => dom,
            (true, false) => dow,
            // standard cron: if both are restricted, either may match
            (false, false) => dom || dow,
        }
    }

    /// Whether the cron fires in the minute containing `t`.
    pub fn matches(&self, t: Timestamp) -> bool {
        let (_, mo, _, h, mi, _) = civil(t);
        self.months & (1 << mo) != 0
            && self.day_matches(t)
            && self.hours & (1 << h) != 0
            && self.minutes & (1 << mi) != 0
    }

    /// The first firing time strictly after `t`, searching up to 5 years ahead.
    pub fn next_after(&self, t: Timestamp) -> Option<Timestamp> {
        const MIN: i64 = 60_000;
        const HOUR: i64 = 3_600_000;
        const DAY: i64 = 86_400_000;
        let mut ms = (t.as_millis().div_euclid(MIN) + 1) * MIN;
        let limit = t.as_millis() + 5 * 366 * DAY;
        while ms <= limit {
            let cur = Timestamp::from_millis(ms);
            let (_, mo, _, h, mi, _) = civil(cur);
            if self.months & (1 << mo) == 0 || !self.day_matches(cur) {
                ms = (ms.div_euclid(DAY) + 1) * DAY;
            } else if self.hours & (1 << h) == 0 {
                ms = (ms.div_euclid(HOUR) + 1) * HOUR;
            } else if self.minutes & (1 << mi) == 0 {
                ms += MIN;
            } else {
                return Some(cur);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(y: i64, mo: u32, d: u32, h: u32, mi: u32) -> Timestamp {
        // inverse of civil(), good enough for tests
        let mut t = Timestamp::from_millis(0);
        let target = (y, mo, d, h, mi);
        let day = 86_400_000i64;
        let mut lo = 0i64;
        let mut hi = 200 * 365 * day / day;
        while lo < hi {
            let mid = (lo + hi) / 2;
            let (cy, rn, cd, _, _, _) = civil(Timestamp::from_millis(mid * day));
            if (cy, rn, cd) < (target.0, target.1, target.2) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        t = Timestamp::from_millis(lo * day + (h as i64 * 60 + mi as i64) * 60_000).max(t);
        t
    }

    #[test]
    fn parses_and_matches() {
        let c: Cron = "0 3 * * *".parse().unwrap();
        assert!(c.matches(ts(2026, 12, 24, 3, 0)));
        assert!(!c.matches(ts(2026, 12, 24, 3, 1)));
        assert_eq!(c.next_after(ts(2026, 12, 24, 3, 0)), Some(ts(2026, 12, 25, 3, 0)));
        let c: Cron = "*/15 9-17 * * 1-5".parse().unwrap();
        // 2026-12-24 is a Thursday
        assert_eq!(c.next_after(ts(2026, 12, 24, 17, 50)), Some(ts(2026, 12, 25, 9, 0)));
        assert_eq!(c.next_after(ts(2026, 12, 25, 17, 46)), Some(ts(2026, 12, 28, 9, 0)));
        assert!("0 3 * *".parse::<Cron>().is_err());
        assert!("0 3 1 * 1".parse::<Cron>().is_err(), "both day fields restricted is not portable");
        assert!("61 3 * * *".parse::<Cron>().is_err());
    }
}

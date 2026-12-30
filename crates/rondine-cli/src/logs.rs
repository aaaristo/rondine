//! `rondine logs`: the lines of every target of an environment, as one list.

use rondine::log::{Level, Stored};
use rondine::Timestamp;
use std::collections::HashSet;
use std::time::Duration;

pub struct Options {
    pub since: String,
    pub level: Option<String>,
    pub trace: Option<String>,
    pub run: Option<String>,
    pub follow: bool,
}

/// Time between two looks while following. Google Cloud allows 60 reads per minute and person.
pub const POLL: Duration = Duration::from_secs(4);
/// How far back each look goes: clouds show lines late, and not in order.
pub const LATE: Duration = Duration::from_secs(120);

/// `90s`, `15m`, `2h` or `3d`.
pub fn parse_since(s: &str) -> Result<Duration, String> {
    let wrong = || format!("`{s}` is not a length of time; use for example 90s, 15m, 2h or 3d");
    let unit = s.chars().last().ok_or_else(wrong)?;
    let seconds = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3600,
        'd' => 86_400,
        _ => return Err(wrong()),
    };
    let n: u64 = s[..s.len() - 1].parse().map_err(|_| wrong())?;
    n.checked_mul(seconds).filter(|s| (1..=3650 * 86_400).contains(s)).map(Duration::from_secs).ok_or_else(wrong)
}

pub fn parse_level(s: &str) -> Result<Level, String> {
    Level::parse(s).ok_or_else(|| format!("`{s}` is not a level; use debug, info, warn or error"))
}

/// A trace ID, or a whole `traceparent` header.
pub fn parse_trace(s: &str) -> Result<String, String> {
    if let Some(t) = rondine::log::Trace::parse(s) {
        return Ok(t.id());
    }
    let ok = s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit());
    ok.then(|| s.to_ascii_lowercase()).ok_or_else(|| format!("`{s}` is not a trace ID (32 hexadecimal digits)"))
}

/// Which lines to show.
#[derive(Default, Clone, Copy)]
pub struct Wanted<'a> {
    /// The lowest one.
    pub level: Option<Level>,
    pub run: Option<&'a str>,
}

/// Lines without a level come from the cloud or from a crash, so a level doesn't hide them.
fn wanted(line: &Stored, w: Wanted<'_>) -> bool {
    w.level.is_none_or(|want| line.level.is_none_or(|l| l >= want)) && w.run.is_none_or(|run| line.fields.get("run").is_some_and(|r| r == run))
}

fn format(target: &str, width: usize, line: &Stored) -> String {
    let time = line.time.to_string().replace('T', " ");
    format!("{}  {target:<width$}  {}", time.trim_end_matches('Z'), line.text())
}

/// Remembers what was printed, so that lines read twice show once.
#[derive(Default)]
pub struct Printer {
    seen: HashSet<(String, String)>,
}

impl Printer {
    /// The new lines of all targets, in order of time.
    pub fn next(&mut self, mut lines: Vec<(String, Stored)>, want: Wanted<'_>, width: usize) -> Vec<String> {
        lines.sort_by_key(|(_, l)| l.time);
        lines
            .into_iter()
            .filter(|(target, l)| wanted(l, want) && (l.id.is_empty() || self.seen.insert((target.clone(), l.id.clone()))))
            .map(|(target, l)| format(&target, width, &l))
            .collect()
    }
}

/// Where the next look starts.
pub fn next_since(start: Timestamp, now: Timestamp) -> Timestamp {
    start.max(now - LATE)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn line(ms: i64, id: &str, level: &str) -> Stored {
        Stored::new(Timestamp::from_millis(ms), id, json!({ "level": level, "message": id, "trace": "t" }))
    }

    #[test]
    fn options() {
        assert_eq!(parse_since("2h").unwrap().as_secs(), 7200);
        for bad in ["", "h", "2", "0m", "-1h", "2w", "1é", "99999999999999999999d", "9999999999999999d"] {
            assert!(parse_since(bad).is_err(), "{bad}");
        }
        let id = "4bf92f3577b34da6a3ce929d0e0e4736";
        assert_eq!(parse_trace(&id.to_uppercase()).unwrap(), id);
        assert_eq!(parse_trace(&format!("00-{id}-00f067aa0ba902b7-01")).unwrap(), id);
        assert!(parse_trace("\" OR true").is_err());
    }

    #[test]
    fn targets_are_merged_and_repeats_left_out() {
        let mut p = Printer::default();
        let all = || vec![("aws".to_owned(), line(2000, "b", "error")), ("gcp-eu".to_owned(), line(1000, "a", "info")), ("gcp-eu".to_owned(), line(3000, "b", "info"))];
        assert_eq!(
            p.next(all(), Wanted::default(), 6),
            ["1970-01-01 00:00:01.000  gcp-eu  INFO  a trace=t", "1970-01-01 00:00:02.000  aws     ERROR b trace=t", "1970-01-01 00:00:03.000  gcp-eu  INFO  b trace=t"]
        );
        assert!(p.next(all(), Wanted::default(), 6).is_empty());
        let crash = Stored::new(Timestamp::from_millis(0), "c", json!("panicked"));
        let errors = Wanted { level: Some(Level::Error), run: None };
        assert_eq!(Printer::default().next([all(), vec![("aws".into(), crash)]].concat(), errors, 3).len(), 2);
        let of_run = Stored::new(Timestamp::from_millis(0), "d", json!({ "level": "info", "message": "m", "run": "a-1" }));
        let run = |id| Printer::default().next([all(), vec![("aws".into(), of_run.clone())]].concat(), Wanted { level: None, run: Some(id) }, 3).len();
        assert_eq!((run("a-1"), run("a-2")), (1, 0));
    }
}

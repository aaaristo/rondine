//! Portable 5-field cron → EventBridge Scheduler `cron(...)` (6 fields, `?` for one day
//! field, Sunday = 1).

use rondine::{Error, Result};

fn shift_weekday(field: &str) -> Result<String> {
    let num = |s: &str| -> Result<String> {
        let n: u32 = s.parse().map_err(|_| Error::invalid(format!("bad weekday `{s}`")))?;
        Ok(((n % 7) + 1).to_string())
    };
    let mut parts = Vec::new();
    for part in field.split(',') {
        let (range, step) = match part.split_once('/') {
            Some((r, s)) => (r, Some(s)),
            None => (part, None),
        };
        let range = if range == "*" {
            "*".to_owned()
        } else if let Some((a, b)) = range.split_once('-') {
            format!("{}-{}", num(a)?, num(b)?)
        } else {
            num(range)?
        };
        parts.push(match step {
            Some(s) => format!("{range}/{s}"),
            None => range,
        });
    }
    Ok(parts.join(","))
}

/// `0 3 * * *` → `cron(0 3 * * ? *)`, `*/15 9-17 * * 1-5` → `cron(*/15 9-17 ? * 2-6 *)`.
pub fn to_aws_cron(expr: &str) -> Result<String> {
    let f: Vec<&str> = expr.split_whitespace().collect();
    if f.len() != 5 {
        return Err(Error::invalid(format!("cron `{expr}` must have 5 fields")));
    }
    let (dom, dow) = match (f[2], f[4]) {
        (d, "*") => (d.to_owned(), "?".to_owned()),
        ("*", w) => ("?".to_owned(), shift_weekday(w)?),
        _ => return Err(Error::invalid(format!("cron `{expr}` restricts both day fields; AWS cannot express that"))),
    };
    Ok(format!("cron({} {} {dom} {} {dow} *)", f[0], f[1], f[3]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts() {
        assert_eq!(to_aws_cron("0 3 * * *").unwrap(), "cron(0 3 * * ? *)");
        assert_eq!(to_aws_cron("*/15 9-17 * * 1-5").unwrap(), "cron(*/15 9-17 ? * 2-6 *)");
        assert_eq!(to_aws_cron("0 0 1 1 *").unwrap(), "cron(0 0 1 1 ? *)");
        assert_eq!(to_aws_cron("0 12 * * 0,6").unwrap(), "cron(0 12 ? * 1,7 *)");
        assert!(to_aws_cron("0 0 1 * 1").is_err());
    }
}

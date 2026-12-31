//! Which errors of Cloudflare's services are worth another attempt, by their text: the Workers runtime gives no codes.

/// R2 is busy, was asked too often, or failed inside. Storing the same object again changes nothing.
/// See <https://developers.cloudflare.com/r2/api/error-codes/>.
pub fn r2(error: &str) -> bool {
    ["(10001)", "(10043)", "(10058)"].iter().any(|code| error.contains(code))
}

/// The queue gets more messages than it takes, and didn't take this one.
pub fn queue(error: &str) -> bool {
    error.contains("Too Many Requests")
}

/// D1 has too much to do. It repeats reads by itself after other passing errors.
pub fn d1(error: &str) -> bool {
    error.contains("D1 DB is overloaded")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_passing_errors() {
        assert!(r2("Error: put: Reduce your concurrent request rate for the same object. (10058)"));
        assert!(r2("Error: get: We encountered an internal error. Please try again. (10001)"));
        assert!(!r2("Error: get: The specified key does not exist. (10007)"));
        assert!(!r2("Error: put: Your metadata headers exceed the maximum allowed metadata size. (10012)"));
        assert!(queue("Error: Queue send failed: Too Many Requests") && !queue("Error: Queue send failed: Payload Too Large"));
        assert!(d1("Error: D1_ERROR: D1 DB is overloaded. Requests queued for too long."));
        assert!(!d1("Error: D1_ERROR: no such table: idx: SQLITE_ERROR"));
    }
}

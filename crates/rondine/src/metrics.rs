//! What each cloud measures by itself, in one shape, for `rondine metrics`.

use crate::time::Timestamp;

/// One app on one target, since some time. `None`: the cloud doesn't say, or could not be asked.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Metrics {
    /// How often the app ran: requests, and deliveries of messages, changes and schedules.
    pub runs: Option<u64>,
    /// Runs the cloud counts as failed; [`Metrics::failed_means`] says which.
    pub failed: Option<u64>,
    pub failed_means: &'static str,
    /// Runs refused because too many were going on.
    pub throttled: Option<u64>,
    pub median_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub max_ms: Option<f64>,
    pub queues: Vec<QueueMetrics>,
    /// What could not be read, and why.
    pub notes: Vec<String>,
}

/// A queue as it is now.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueueMetrics {
    pub name: String,
    pub waiting: Option<u64>,
    /// Age of the oldest waiting message.
    pub oldest_secs: Option<u64>,
    /// Messages given up after the last attempt.
    pub dead: Option<u64>,
}

/// The time to look at.
#[derive(Debug, Clone, Copy)]
pub struct Window {
    pub since: Timestamp,
    pub until: Timestamp,
}

impl Metrics {
    /// The value, or a note about why there is none.
    pub fn take<T: Default>(&mut self, what: &str, read: crate::Result<T>) -> T {
        read.unwrap_or_else(|e| {
            self.notes.push(format!("{what}: {}", e.message()));
            T::default()
        })
    }
}

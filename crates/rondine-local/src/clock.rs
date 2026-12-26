use rondine::Timestamp;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Where the local runtime gets the time from. Tests use a manual clock to make
/// TTLs, retries and schedules deterministic.
#[derive(Clone, Debug)]
pub enum Clock {
    System,
    Manual(Arc<AtomicI64>),
}

impl Clock {
    pub fn manual(start: Timestamp) -> Self {
        Clock::Manual(Arc::new(AtomicI64::new(start.as_millis())))
    }

    pub fn now(&self) -> Timestamp {
        match self {
            Clock::System => {
                let ms = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0);
                Timestamp::from_millis(ms)
            }
            Clock::Manual(t) => Timestamp::from_millis(t.load(Ordering::SeqCst)),
        }
    }

    /// Moves a manual clock forward. Panics on the system clock.
    pub fn advance(&self, d: Duration) {
        match self {
            Clock::System => panic!("cannot advance the system clock; build the runtime with a manual clock"),
            Clock::Manual(t) => {
                t.fetch_add(d.as_millis() as i64, Ordering::SeqCst);
            }
        }
    }
}

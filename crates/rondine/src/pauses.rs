//! How long an adapter waits before it asks a busy cloud service again. Not part of the API for apps.

use std::time::Duration;

/// Longer than this no request waits: the service has to tell the app instead.
const LONGEST_ASKED: Duration = Duration::from_secs(5);

/// The pauses between attempts: each about twice as long as the one before, and partly random, so that requests
/// refused together don't come back together.
#[derive(Debug, Clone)]
pub struct Pauses {
    next: Duration,
    longest: Duration,
    left: u32,
}

impl Pauses {
    pub const fn new(first: Duration, longest: Duration, attempts: u32) -> Self {
        Pauses { next: first, longest, left: attempts.saturating_sub(1) }
    }

    /// For a request of an app: 6 attempts within about 3 seconds.
    pub const fn for_requests() -> Self {
        Pauses::new(Duration::from_millis(100), Duration::from_secs(2), 6)
    }

    /// The next pause, or `None` if it is time to give up. `asked`: what the service itself wants.
    pub fn next(&mut self, random: u128, asked: Option<Duration>) -> Option<Duration> {
        self.left = self.left.checked_sub(1)?;
        let pause = jitter(self.next, random);
        self.next = (self.next * 2).min(self.longest);
        match asked {
            Some(asked) if asked > LONGEST_ASKED => None,
            Some(asked) => Some(asked.max(pause)),
            None => Some(pause),
        }
    }
}

/// Between half of `pause` and all of it.
pub fn jitter(pause: Duration, random: u128) -> Duration {
    let half = pause / 2;
    half + Duration::from_micros((random % (half.as_micros() + 1)) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pauses_grow_vary_and_end() {
        let all = |random: u128| {
            let mut p = Pauses::for_requests();
            std::iter::from_fn(|| p.next(random, None)).map(|d| d.as_millis()).collect::<Vec<_>>()
        };
        assert_eq!(all(0), [50, 100, 200, 400, 800]);
        assert!(all(u128::MAX / 3).iter().zip([100, 200, 400, 800, 1600]).all(|(p, most)| *p <= most && *p >= most / 2));
        assert_ne!(all(0), all(12_345));
    }

    #[test]
    fn a_service_can_ask_for_longer_pauses() {
        let mut p = Pauses::for_requests();
        assert_eq!(p.next(0, Some(Duration::from_secs(3))), Some(Duration::from_secs(3)));
        assert_eq!(p.next(0, Some(Duration::ZERO)), Some(Duration::from_millis(100)), "but not for none");
        assert_eq!(p.next(0, Some(Duration::from_secs(60))), None);
    }
}

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The scheduler sleeps at most a minute between rounds and beats for every job it hands out.
pub const SCHEDULER_STALL: Duration = Duration::from_secs(180);

const SKEW_SAMPLES: usize = 25;
const MIN_SKEW_SAMPLES: usize = 5;
pub const SKEW_WARNING_SECS: i64 = 120;

/// What `/healthz` reports beyond store access.
pub struct Health {
    heartbeat: Mutex<Instant>,
    /// Our clock minus the `created_at` of fresh requests on the inbox, in seconds.
    skews: Mutex<VecDeque<i64>>,
}

impl Default for Health {
    fn default() -> Self {
        Self { heartbeat: Mutex::new(Instant::now()), skews: Mutex::default() }
    }
}

impl Health {
    pub fn beat(&self) {
        *self.heartbeat.lock().unwrap() = Instant::now();
    }

    pub fn since_heartbeat(&self) -> Duration {
        self.heartbeat.lock().unwrap().elapsed()
    }

    pub fn record_skew(&self, secs: i64) {
        let mut skews = self.skews.lock().unwrap();
        if skews.len() == SKEW_SAMPLES {
            skews.pop_front();
        }
        skews.push_back(secs);
    }

    /// Clients sign a request right before sending it, so a large median says our clock is off.
    /// Anyone can send requests with odd timestamps: this is a hint, not a failure.
    pub fn clock_skew(&self) -> Option<(i64, usize)> {
        let mut skews: Vec<i64> = self.skews.lock().unwrap().iter().copied().collect();
        if skews.len() < MIN_SKEW_SAMPLES {
            return None;
        }
        skews.sort_unstable();
        Some((skews[skews.len() / 2], skews.len()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_the_median_skew_once_there_are_enough_samples() {
        let health = Health::default();
        for skew in [1, 2, 900, 3] {
            health.record_skew(skew);
        }
        assert_eq!(health.clock_skew(), None);
        health.record_skew(-1);
        assert_eq!(health.clock_skew(), Some((2, 5)));
    }
}

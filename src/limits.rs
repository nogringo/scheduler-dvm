use std::collections::HashMap;
use std::sync::Mutex;

use nostr::prelude::PublicKey;

/// Above this many tracked requesters, idle ones are forgotten. A full bucket is the same as a new one.
const MAX_TRACKED: usize = 10_000;

/// 7000 `error` events sent for rejected requests, per requester and in total.
const ERRORS_PER_REQUESTER: u32 = 10;
const ERRORS_IN_TOTAL: u32 = 300;

#[derive(Debug, Clone, Copy)]
struct Bucket {
    tokens: f64,
    at_ms: u64,
}

impl Bucket {
    fn full(per_minute: u32, now_ms: u64) -> Self {
        Self { tokens: per_minute as f64, at_ms: now_ms }
    }

    fn refill(&mut self, per_minute: u32, now_ms: u64) {
        let elapsed = now_ms.saturating_sub(self.at_ms) as f64;
        self.tokens = (self.tokens + elapsed * per_minute as f64 / 60_000.0).min(per_minute as f64);
        self.at_ms = now_ms.max(self.at_ms);
    }

    fn take(&mut self, per_minute: u32, now_ms: u64) -> bool {
        self.refill(per_minute, now_ms);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    fn is_full(&self, per_minute: u32, now_ms: u64) -> bool {
        let mut b = *self;
        b.refill(per_minute, now_ms);
        b.tokens >= per_minute as f64
    }
}

/// Token buckets keyed by requester: `per_minute` on average, in bursts up to `per_minute`.
#[derive(Default)]
pub struct RateLimiter {
    buckets: Mutex<HashMap<PublicKey, Bucket>>,
}

impl RateLimiter {
    /// 0 means no limit.
    pub fn allow(&self, key: &PublicKey, per_minute: u32, now_ms: u64) -> bool {
        if per_minute == 0 {
            return true;
        }
        let mut buckets = self.buckets.lock().unwrap();
        if buckets.len() >= MAX_TRACKED {
            buckets.retain(|_, b| !b.is_full(per_minute, now_ms));
        }
        buckets.entry(*key).or_insert_with(|| Bucket::full(per_minute, now_ms)).take(per_minute, now_ms)
    }
}

/// Limits what the DVM does for requests it refuses, so they cannot make it spam relays.
pub struct ErrorFeedbackLimiter {
    per_requester: RateLimiter,
    total: Mutex<Bucket>,
}

impl Default for ErrorFeedbackLimiter {
    fn default() -> Self {
        Self { per_requester: RateLimiter::default(), total: Mutex::new(Bucket::full(ERRORS_IN_TOTAL, 0)) }
    }
}

impl ErrorFeedbackLimiter {
    pub fn allow(&self, requester: &PublicKey, now_ms: u64) -> bool {
        self.per_requester.allow(requester, ERRORS_PER_REQUESTER, now_ms)
            && self.total.lock().unwrap().take(ERRORS_IN_TOTAL, now_ms)
    }
}

#[cfg(test)]
mod tests {
    use nostr::prelude::Keys;

    use super::*;

    #[test]
    fn allows_bursts_then_refills_over_time() {
        let limiter = RateLimiter::default();
        let key = Keys::generate().public_key();
        let other = Keys::generate().public_key();
        assert!((0..3).all(|_| limiter.allow(&key, 3, 1_000)));
        assert!(!limiter.allow(&key, 3, 1_000));
        assert!(limiter.allow(&other, 3, 1_000), "buckets are per requester");
        assert!(!limiter.allow(&key, 3, 20_000), "one token every 20 s");
        assert!(limiter.allow(&key, 3, 21_000));
        assert!((0..100).all(|_| limiter.allow(&key, 0, 21_000)), "0 disables the limit");
    }

    #[test]
    fn caps_error_feedback_per_requester() {
        let limiter = ErrorFeedbackLimiter::default();
        let key = Keys::generate().public_key();
        let sent = (0..20).filter(|_| limiter.allow(&key, 5_000)).count();
        assert_eq!(sent, ERRORS_PER_REQUESTER as usize);
    }
}

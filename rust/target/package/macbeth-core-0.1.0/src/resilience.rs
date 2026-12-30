//! Retry backoff and a token-bucket rate limiter, with the same rules as the .NET SDK.
//! Time and randomness are passed in, so the behaviour is deterministic in tests.

use std::time::Duration;

/// Exponential backoff with full jitter. `jitter` is a value in [0, 1) supplied by the caller.
pub fn backoff_delay(retry: u32, base: Duration, max: Duration, jitter: f64) -> Duration {
    let exp = 2f64.powi(retry.saturating_sub(1) as i32);
    let cap = (base.as_millis() as f64 * exp).min(max.as_millis() as f64);
    Duration::from_millis((cap * jitter.clamp(0.0, 0.999_999)) as u64)
}

/// Runs `op` up to `max_attempts` times. Retries only errors for which `is_transient` returns true.
/// `sleep` is called between attempts (inject a no-op in tests).
pub fn retry<T, E, F, S, J>(
    max_attempts: u32,
    base: Duration,
    max: Duration,
    mut jitter: J,
    mut is_transient: impl FnMut(&E) -> bool,
    mut sleep: S,
    mut op: F,
) -> Result<T, E>
where
    F: FnMut(u32) -> Result<T, E>,
    S: FnMut(Duration),
    J: FnMut() -> f64,
{
    let attempts = max_attempts.max(1);
    let mut attempt = 1;
    loop {
        match op(attempt) {
            Ok(v) => return Ok(v),
            Err(e) if attempt < attempts && is_transient(&e) => {
                sleep(backoff_delay(attempt, base, max, jitter()));
                attempt += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Token bucket: up to `burst` operations at once, refilled at `per_second`.
#[derive(Debug)]
pub struct RateLimiter {
    per_second: f64,
    capacity: f64,
    tokens: f64,
    last_ms: u64,
}

impl RateLimiter {
    pub fn new(per_second: f64, burst: u32, now_ms: u64) -> Option<Self> {
        if per_second <= 0.0 || burst == 0 {
            return None;
        }
        Some(Self { per_second, capacity: burst as f64, tokens: burst as f64, last_ms: now_ms })
    }

    fn refill(&mut self, now_ms: u64) {
        if now_ms > self.last_ms {
            let elapsed = (now_ms - self.last_ms) as f64 / 1000.0;
            self.tokens = (self.tokens + elapsed * self.per_second).min(self.capacity);
            self.last_ms = now_ms;
        }
    }

    /// Takes one token if available.
    pub fn try_acquire(&mut self, now_ms: u64) -> bool {
        self.refill(now_ms);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }

    /// How long until the next token is available (zero if one is available now).
    pub fn wait_time(&mut self, now_ms: u64) -> Duration {
        self.refill(now_ms);
        if self.tokens >= 1.0 {
            Duration::ZERO
        } else {
            Duration::from_millis((((1.0 - self.tokens) / self.per_second) * 1000.0).ceil() as u64)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    #[test]
    fn backoff_grows_and_is_capped() {
        let base = Duration::from_millis(100);
        let max = Duration::from_millis(500);
        assert_eq!(backoff_delay(1, base, max, 0.5), Duration::from_millis(50));
        assert_eq!(backoff_delay(2, base, max, 0.5), Duration::from_millis(100));
        assert_eq!(backoff_delay(3, base, max, 0.5), Duration::from_millis(200));
        assert!(backoff_delay(20, base, max, 0.999) <= max);
    }

    #[test]
    fn retry_stops_on_success_and_on_permanent_errors() {
        let slept = RefCell::new(Vec::new());
        let r: Result<u32, &str> = retry(
            5,
            Duration::from_millis(10),
            Duration::from_millis(100),
            || 0.5,
            |e| *e == "transient",
            |d| slept.borrow_mut().push(d),
            |attempt| if attempt < 3 { Err("transient") } else { Ok(attempt) },
        );
        assert_eq!(r, Ok(3));
        assert_eq!(slept.borrow().len(), 2);

        let mut calls = 0;
        let r: Result<(), &str> = retry(5, Duration::ZERO, Duration::ZERO, || 0.0, |_| false, |_| {}, |_| {
            calls += 1;
            Err("permanent")
        });
        assert_eq!(r, Err("permanent"));
        assert_eq!(calls, 1);
    }

    #[test]
    fn rate_limiter_allows_burst_then_refills() {
        let mut l = RateLimiter::new(10.0, 3, 0).unwrap();
        assert!(l.try_acquire(0) && l.try_acquire(0) && l.try_acquire(0));
        assert!(!l.try_acquire(0));
        assert_eq!(l.wait_time(0), Duration::from_millis(100));
        assert!(l.try_acquire(100));
        assert!(!l.try_acquire(100));
        assert!(l.try_acquire(100 + 10_000));
    }

    #[test]
    fn invalid_rate_limiter_is_rejected() {
        assert!(RateLimiter::new(0.0, 1, 0).is_none());
        assert!(RateLimiter::new(1.0, 0, 0).is_none());
    }
}

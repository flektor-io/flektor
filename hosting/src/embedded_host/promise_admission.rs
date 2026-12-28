use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

const PROMISE_CALLBACK_RATE_WINDOW: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(super) struct PromiseCallbackRateLimiter {
    window: Mutex<RateWindow>,
}

#[derive(Default)]
struct RateWindow {
    started_at: Option<Instant>,
    requests: u64,
}

impl PromiseCallbackRateLimiter {
    pub(super) fn try_acquire(&self, limit_per_minute: u64) -> bool {
        let now = Instant::now();
        let mut window = self.lock_window();
        if window.started_at.is_none_or(|started_at| {
            now.saturating_duration_since(started_at) >= PROMISE_CALLBACK_RATE_WINDOW
        }) {
            window.started_at = Some(now);
            window.requests = 0;
        }
        if window.requests >= limit_per_minute {
            return false;
        }
        window.requests += 1;
        true
    }

    fn lock_window(&self) -> MutexGuard<'_, RateWindow> {
        self.window.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::PromiseCallbackRateLimiter;

    #[test]
    fn callback_limit_is_enforced_per_host_bearer() {
        // Arrange
        let limiter = PromiseCallbackRateLimiter::default();

        // Act
        let requests = [
            limiter.try_acquire(2),
            limiter.try_acquire(2),
            limiter.try_acquire(2),
        ];

        // Assert
        assert_eq!(requests, [true, true, false]);
    }
}

use std::time::Duration;

use rand::{Rng, RngExt};

use crate::domain::context::DurableRng;

use super::normalize_policy;
use crate::execute::retry::Policy;

pub(crate) fn durable_jitter(ceiling: Duration, rng: &mut DurableRng) -> Duration {
    let nanos = ceiling.as_nanos().min(u64::MAX as u128) as u64;
    if nanos == 0 {
        Duration::ZERO
    } else {
        Duration::from_nanos(rng.range_u64(0, nanos.saturating_add(1)))
    }
}

pub fn backoff_ceiling(policy: &Policy, attempt: i32) -> Duration {
    let policy = normalize_policy(policy.clone());
    if attempt < 1 || policy.initial_backoff.is_zero() {
        return Duration::ZERO;
    }
    let value = policy.initial_backoff.as_secs_f64() * policy.backoff_multiplier.powi(attempt - 1);
    Duration::from_secs_f64(value.min(policy.max_backoff.as_secs_f64()))
}

pub fn backoff(policy: &Policy, attempt: i32, rng: &mut impl Rng) -> Duration {
    let ceiling = backoff_ceiling(policy, attempt);
    let nanos = ceiling.as_nanos() as u64;
    if nanos == 0 {
        return Duration::ZERO;
    }
    Duration::from_nanos(rng.random_range(0..=nanos))
}

#[cfg(test)]
mod tests {
    use crate::domain::node::OnMaxAttempts;
    use rand::rngs::StdRng as RngsStdRng;

    use rand::SeedableRng;

    use super::Policy;
    use crate::execute::retry::backoff::{Duration, backoff};

    #[test]
    fn backoff_is_bounded_by_the_policy_ceiling() {
        let policy = Policy {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(15),
            backoff_multiplier: 2.0,
            retry_on: Default::default(),
            retry_on_configured: false,
            on_max_attempts: OnMaxAttempts::Pause,
            max_next_delay: None,
            allow_terminate: false,
            expiration: None,
            non_retryable: Vec::new(),
            retry_if: None,
        };
        let mut rng = RngsStdRng::seed_from_u64(7);
        assert!(backoff(&policy, 2, &mut rng) <= Duration::from_millis(15));
    }
}

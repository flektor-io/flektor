//! Bounded process-local retention for terminal stateless executions.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::PoisonError;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use crate::protocol_impl::embedded_host::ResultSessionKey;

struct RetainedExecution {
    // Shares the full key with `by_key` without duplicating its string storage.
    key: Arc<ResultSessionKey>,
    generation: u64,
    expires_at: Instant,
    cancellation: CancellationToken,
}

pub(super) struct RetentionLease {
    pub(super) generation: u64,
    pub(super) expires_at: Instant,
    pub(super) cancellation: CancellationToken,
}

pub(super) struct TerminalRetention {
    executions: Mutex<RetainedExecutions>,
    next_generation: AtomicU64,
}

#[derive(Default)]
struct RetainedExecutions {
    by_generation: BTreeMap<u64, RetainedExecution>,
    by_key: BTreeMap<Arc<ResultSessionKey>, u64>,
    by_expiry: BTreeSet<(Instant, u64)>,
}

impl RetainedExecutions {
    fn remove(&mut self, generation: u64) -> Option<RetainedExecution> {
        let execution = self.by_generation.remove(&generation)?;
        self.by_key.remove(&execution.key);
        self.by_expiry
            .remove(&(execution.expires_at, execution.generation));
        Some(execution)
    }
}

impl TerminalRetention {
    pub(super) fn new() -> Self {
        Self {
            executions: Mutex::new(RetainedExecutions::default()),
            next_generation: AtomicU64::new(1),
        }
    }

    pub(super) fn retain(
        &self,
        key: ResultSessionKey,
        now: Instant,
        duration: Duration,
        capacity: usize,
    ) -> (RetentionLease, Vec<ResultSessionKey>) {
        let mut executions = self
            .executions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut evicted = Vec::new();
        let mut expired = executions
            .by_expiry
            .iter()
            .take_while(|(expires_at, _)| *expires_at <= now)
            .map(|(_, generation)| *generation)
            .collect::<Vec<_>>();
        expired.sort_unstable();
        for generation in expired {
            if let Some(execution) = executions.remove(generation) {
                execution.cancellation.cancel();
                evicted.push(execution.key.as_ref().clone());
            }
        }
        if let Some(generation) = executions.by_key.get(&key).copied()
            && let Some(execution) = executions.remove(generation)
        {
            execution.cancellation.cancel();
        }
        while executions.by_generation.len() >= capacity.max(1) {
            let Some(generation) = executions
                .by_generation
                .first_key_value()
                .map(|(key, _)| *key)
            else {
                break;
            };
            if let Some(execution) = executions.remove(generation) {
                execution.cancellation.cancel();
                evicted.push(execution.key.as_ref().clone());
            }
        }

        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let expires_at = now.checked_add(duration).unwrap_or(now);
        let cancellation = CancellationToken::new();
        let key = Arc::new(key);
        let execution = RetainedExecution {
            key: Arc::clone(&key),
            generation,
            expires_at,
            cancellation: cancellation.clone(),
        };
        executions.by_key.insert(key, generation);
        executions.by_expiry.insert((expires_at, generation));
        executions.by_generation.insert(generation, execution);
        (
            RetentionLease {
                generation,
                expires_at,
                cancellation,
            },
            evicted,
        )
    }

    pub(super) fn expire(&self, key: &ResultSessionKey, generation: u64, now: Instant) -> bool {
        let mut executions = self
            .executions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some((current_generation, execution)) =
            executions.by_key.get(key).and_then(|current_generation| {
                executions
                    .by_generation
                    .get(current_generation)
                    .map(|execution| (*current_generation, execution))
            })
        else {
            return false;
        };
        if current_generation != generation || execution.expires_at > now {
            return false;
        }
        executions.remove(generation);
        true
    }

    #[cfg(feature = "memory-diagnostics")]
    pub(super) fn len(&self) -> usize {
        self.executions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .by_generation
            .len()
    }
}

#[cfg(test)]
mod tests {
    use super::TerminalRetention;
    use std::time::{Duration, Instant};

    fn key(id: &str) -> (String, String, String, String, String) {
        (
            "test-org".into(),
            "local".into(),
            "development".into(),
            id.into(),
            "run-0".into(),
        )
    }

    #[test]
    fn retained_execution_expires_at_the_configured_window() {
        let retention = TerminalRetention::new();
        let now = Instant::now();
        let (lease, evicted) = retention.retain(key("first"), now, Duration::from_secs(300), 4);

        assert!(evicted.is_empty());
        assert!(!retention.expire(&key("first"), lease.generation, now));
        assert!(retention.expire(
            &key("first"),
            lease.generation,
            now + Duration::from_secs(300)
        ));
    }

    #[test]
    fn capacity_evicts_the_oldest_retained_execution() {
        let retention = TerminalRetention::new();
        let now = Instant::now();
        let (first, _) = retention.retain(key("first"), now, Duration::from_secs(300), 2);
        let (_, _) = retention.retain(
            key("second"),
            now + Duration::from_secs(1),
            Duration::from_secs(300),
            2,
        );
        let (third, evicted) = retention.retain(
            key("third"),
            now + Duration::from_secs(2),
            Duration::from_secs(300),
            2,
        );

        assert_eq!(evicted, vec![key("first")]);
        assert!(first.cancellation.is_cancelled());
        assert!(!retention.expire(
            &key("first"),
            first.generation,
            now + Duration::from_secs(300)
        ));
        assert!(!third.cancellation.is_cancelled());
    }

    #[test]
    fn renewal_cancels_the_previous_generation_without_expiring_the_new_one() {
        let retention = TerminalRetention::new();
        let now = Instant::now();
        let (first, _) = retention.retain(key("renewed"), now, Duration::from_secs(30), 4);
        let (second, evicted) = retention.retain(
            key("renewed"),
            now + Duration::from_secs(1),
            Duration::from_secs(30),
            4,
        );

        assert!(first.cancellation.is_cancelled());
        assert!(!second.cancellation.is_cancelled());
        assert!(evicted.is_empty());
        assert!(!retention.expire(
            &key("renewed"),
            first.generation,
            now + Duration::from_secs(30)
        ));
        assert!(retention.expire(
            &key("renewed"),
            second.generation,
            now + Duration::from_secs(31)
        ));
    }

    #[test]
    fn expiry_evictions_keep_admission_order_when_deadlines_differ() {
        let retention = TerminalRetention::new();
        let now = Instant::now();
        retention.retain(key("first"), now, Duration::from_secs(10), 4);
        retention.retain(key("second"), now, Duration::from_secs(2), 4);
        retention.retain(key("third"), now, Duration::from_secs(5), 4);

        let (_, evicted) = retention.retain(
            key("fourth"),
            now + Duration::from_secs(10),
            Duration::from_secs(30),
            4,
        );

        assert_eq!(evicted, vec![key("first"), key("second"), key("third")]);
    }

    #[test]
    fn expired_same_key_is_evicted_before_a_new_generation_is_retained() {
        let retention = TerminalRetention::new();
        let now = Instant::now();
        let (first, _) = retention.retain(key("expired"), now, Duration::from_secs(1), 4);

        let (second, evicted) = retention.retain(
            key("expired"),
            now + Duration::from_secs(1),
            Duration::from_secs(30),
            4,
        );

        assert_eq!(evicted, vec![key("expired")]);
        assert!(first.cancellation.is_cancelled());
        assert!(!second.cancellation.is_cancelled());
    }
}

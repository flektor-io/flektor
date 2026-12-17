//! Bounded process-local retention for terminal stateless executions.

use std::collections::VecDeque;
use std::sync::PoisonError;
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use crate::protocol_impl::embedded_host::ResultSessionKey;

struct RetainedExecution {
    key: ResultSessionKey,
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
    executions: Mutex<VecDeque<RetainedExecution>>,
    next_generation: AtomicU64,
}

impl TerminalRetention {
    pub(super) fn new() -> Self {
        Self {
            executions: Mutex::new(VecDeque::new()),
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
        executions.retain(|execution| {
            if execution.expires_at <= now {
                execution.cancellation.cancel();
                evicted.push(execution.key.clone());
                false
            } else if execution.key == key {
                execution.cancellation.cancel();
                false
            } else {
                true
            }
        });
        while executions.len() >= capacity.max(1) {
            if let Some(execution) = executions.pop_front() {
                execution.cancellation.cancel();
                evicted.push(execution.key);
            }
        }

        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let expires_at = now.checked_add(duration).unwrap_or(now);
        let cancellation = CancellationToken::new();
        executions.push_back(RetainedExecution {
            key,
            generation,
            expires_at,
            cancellation: cancellation.clone(),
        });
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
        let Some(index) = executions.iter().position(|execution| {
            execution.key == *key
                && execution.generation == generation
                && execution.expires_at <= now
        }) else {
            return false;
        };
        executions.remove(index);
        true
    }

    #[cfg(feature = "memory-diagnostics")]
    pub(super) fn len(&self) -> usize {
        self.executions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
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
}

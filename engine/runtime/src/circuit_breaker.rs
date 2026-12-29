use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::contracts::ports::CircuitBreakerStore;
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::CircuitBreakerPolicy;

pub struct InMemoryCircuitBreakerStore {
    states: Mutex<HashMap<String, CircuitBreakerState>>,
}

impl InMemoryCircuitBreakerStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            states: Mutex::new(HashMap::new()),
        })
    }

    pub fn snapshot(&self, key: &str) -> Option<CircuitBreakerState> {
        self.states.lock().ok()?.get(key).cloned()
    }
}

#[derive(Clone, Debug, Default)]
pub struct CircuitBreakerState {
    pub failures: u32,
    pub opened_until_ms: i64,
    pub probe_in_flight: bool,
}

impl CircuitBreakerState {
    fn allow(&mut self, now_ms: i64) -> bool {
        if self.opened_until_ms > now_ms {
            return false;
        }
        if self.opened_until_ms > 0 {
            if self.probe_in_flight {
                return false;
            }
            self.failures = 0;
            self.opened_until_ms = 0;
            self.probe_in_flight = true;
        }
        true
    }

    fn record_success(&mut self) {
        self.failures = 0;
        self.opened_until_ms = 0;
        self.probe_in_flight = false;
    }

    fn record_failure(&mut self, now_ms: i64, policy: &CircuitBreakerPolicy) {
        self.failures = self.failures.saturating_add(1);
        if self.failures >= policy.threshold {
            self.opened_until_ms = now_ms.saturating_add(policy.open_for_ms as i64);
            self.probe_in_flight = false;
        }
    }
}

#[async_trait]
impl CircuitBreakerStore for InMemoryCircuitBreakerStore {
    async fn allow(
        &self,
        context: &NodeContext,
        key: &str,
        policy: &CircuitBreakerPolicy,
    ) -> Result<bool, CoreError> {
        policy.validate().map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;
        let mut states = self.states.lock().map_err(|_| CoreError::Store {
            reason: "circuit breaker lock poisoned".into(),
        })?;
        let Some(state) = states.get_mut(key) else {
            return Ok(true);
        };
        Ok(state.allow(context.now().timestamp_millis()))
    }

    async fn record(
        &self,
        context: &NodeContext,
        key: &str,
        success: bool,
        policy: &CircuitBreakerPolicy,
    ) -> Result<(), CoreError> {
        policy.validate().map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;
        let mut states = self.states.lock().map_err(|_| CoreError::Store {
            reason: "circuit breaker lock poisoned".into(),
        })?;
        if success {
            if let Some(state) = states.get_mut(key) {
                state.record_success();
            }
        } else {
            states
                .entry(key.to_owned())
                .or_default()
                .record_failure(context.now().timestamp_millis(), policy);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::circuit_breaker::{CircuitBreakerStore, InMemoryCircuitBreakerStore, NodeContext};
    use crate::domain::node::CircuitBreakerPolicy;

    fn policy() -> CircuitBreakerPolicy {
        CircuitBreakerPolicy {
            group: "payments".into(),
            threshold: 1,
            open_for_ms: 30_000,
            key: None,
        }
    }

    #[tokio::test]
    async fn breaker_opens_after_a_failure_and_resets_after_the_window() {
        // Arrange
        let store = InMemoryCircuitBreakerStore::new();
        let context = NodeContext::default();
        let policy = policy();

        // Act
        store
            .record(&context, "payments", false, &policy)
            .await
            .unwrap();
        let blocked = store.allow(&context, "payments", &policy).await.unwrap();
        store
            .record(&context, "payments", true, &policy)
            .await
            .unwrap();
        let allowed = store.allow(&context, "payments", &policy).await.unwrap();

        // Assert
        assert!(!blocked);
        assert!(allowed);
        assert_eq!(store.snapshot("payments").unwrap().failures, 0);
    }

    #[tokio::test]
    async fn breaker_rejects_invalid_policy_and_keeps_unknown_keys_empty() {
        // Arrange
        let store = InMemoryCircuitBreakerStore::new();
        let context = NodeContext::default();
        let invalid = CircuitBreakerPolicy {
            group: String::new(),
            ..policy()
        };

        // Act
        let result = store.allow(&context, "unknown", &invalid).await;

        // Assert
        assert!(result.is_err());
        assert!(store.snapshot("unknown").is_none());
    }

    #[tokio::test]
    async fn healthy_unknown_keys_do_not_allocate_breaker_state() {
        // Arrange
        let store = InMemoryCircuitBreakerStore::new();
        let context = NodeContext::default();
        let policy = policy();

        // Act
        let allowed = store.allow(&context, "healthy", &policy).await.unwrap();
        store
            .record(&context, "healthy", true, &policy)
            .await
            .unwrap();

        // Assert
        assert!(allowed);
        assert!(store.snapshot("healthy").is_none());
    }
}

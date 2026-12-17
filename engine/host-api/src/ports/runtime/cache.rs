//! Cache and circuit-breaker ports with their durable policy records.

use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::CircuitBreakerPolicy;
use crate::domain::workflow::{
    WorkflowCircuitBreakerAdmission, WorkflowCircuitBreakerMode, WorkflowCircuitBreakerPolicy,
    WorkflowCircuitBreakerSnapshot, WorkflowCircuitBreakerState, WorkflowCircuitBreakerTransition,
};
use async_trait::async_trait;
use chrono::Duration as ChronoDuration;
use std::future::Future;
use std::pin::Pin;

type CacheControlFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait CacheControlPort: Send + Sync {
    fn generation<'a>(
        &'a self,
        _context: &'a NodeContext,
        _generation_key: &'a str,
    ) -> CacheControlFut<'a, Result<i64, CoreError>> {
        Box::pin(async { Ok(0) })
    }

    fn is_disabled<'a>(
        &'a self,
        _context: &'a NodeContext,
        _node: &'a str,
    ) -> CacheControlFut<'a, Result<bool, CoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn is_soft_miss<'a>(
        &'a self,
        _context: &'a NodeContext,
        _key: &'a str,
    ) -> CacheControlFut<'a, Result<bool, CoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn add_member<'a>(
        &'a self,
        _context: &'a NodeContext,
        _index: &'a str,
        _key: &'a str,
    ) -> CacheControlFut<'a, Result<(), CoreError>> {
        Box::pin(async { Ok(()) })
    }
}

#[async_trait]
pub trait CacheProvider: Send + Sync {
    async fn get(&self, context: &NodeContext, key: &str) -> Result<Option<Vec<u8>>, CoreError>;

    async fn set(
        &self,
        context: &NodeContext,
        key: &str,
        value: Vec<u8>,
        ttl: ChronoDuration,
    ) -> Result<(), CoreError>;

    async fn delete(&self, context: &NodeContext, key: &str) -> Result<bool, CoreError>;

    async fn exists(&self, context: &NodeContext, key: &str) -> Result<bool, CoreError>;
}

#[async_trait]
pub trait CircuitBreakerStore: Send + Sync {
    async fn allow(
        &self,
        context: &NodeContext,
        key: &str,
        policy: &CircuitBreakerPolicy,
    ) -> Result<bool, CoreError>;

    /// Admits one invocation using its stable, non-sensitive decision fingerprint.
    ///
    /// Distributed providers should persist the first decision before returning it so replay
    /// does not depend on the current state of their coordination backend. Local providers may
    /// use the default implementation, which preserves their existing behavior.
    async fn allow_for_invocation(
        &self,
        context: &NodeContext,
        key: &str,
        policy: &CircuitBreakerPolicy,
        _fingerprint: &str,
    ) -> Result<bool, CoreError> {
        self.allow(context, key, policy).await
    }

    async fn record(
        &self,
        context: &NodeContext,
        key: &str,
        success: bool,
        policy: &CircuitBreakerPolicy,
    ) -> Result<(), CoreError>;
}

/// Durable idempotency boundary for circuit-breaker decisions that affect replay.
#[async_trait]
pub trait CircuitBreakerDecisionStore: Send + Sync {
    /// Returns the existing decision, or atomically records `proposed` when no decision exists.
    /// `None` for `proposed` performs a read-only lookup.
    async fn resolve_admission(
        &self,
        context: &NodeContext,
        fingerprint: &str,
        proposed: Option<bool>,
    ) -> Result<Option<bool>, CoreError>;
}

/// Shared per-workflow-version circuit-breaker store.
#[async_trait]
pub trait WorkflowCircuitBreakerStore: Send + Sync {
    /// Admits an execution and selects its immutable counter mode.
    async fn admit(
        &self,
        context: &NodeContext,
        key: &str,
        policy: &WorkflowCircuitBreakerPolicy,
    ) -> Result<WorkflowCircuitBreakerAdmission, CoreError>;

    /// Records one terminal execution outcome under the mode chosen at admission.
    async fn record(
        &self,
        context: &NodeContext,
        key: &str,
        mode: WorkflowCircuitBreakerMode,
        failed: bool,
        policy: &WorkflowCircuitBreakerPolicy,
    ) -> Result<Option<WorkflowCircuitBreakerTransition>, CoreError>;

    /// Reads current state and counters, expiring counters outside their windows.
    async fn snapshot(
        &self,
        context: &NodeContext,
        key: &str,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError>;

    /// Sets the breaker state for manual operator control.
    async fn set_state(
        &self,
        context: &NodeContext,
        key: &str,
        state: WorkflowCircuitBreakerState,
        open_until_ms: Option<i64>,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError>;

    /// Clears either or both rolling counters.
    async fn reset_counters(
        &self,
        context: &NodeContext,
        key: &str,
        failures: bool,
        successes: bool,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError>;
}

pub(super) mod duration_millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(duration.as_millis() as u64)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        let millis = u64::deserialize(deserializer)?;
        Ok(Duration::from_millis(millis))
    }
}

pub(super) mod duration_millis_option {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::time::Duration;

    pub fn serialize<S>(value: &Option<Duration>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        value
            .map(|duration| duration.as_millis() as u64)
            .serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = Option::<u64>::deserialize(deserializer)?;
        Ok(value.map(Duration::from_millis))
    }
}

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use flektor_contracts::domain::{
    context::NodeContext, error::CoreError, node::CircuitBreakerPolicy,
};
use flektor_contracts::ports::{CircuitBreakerDecisionStore, CircuitBreakerStore};
use flektor_contracts::telemetry::{
    DistributedControlOperation, DistributedControlOutcome, Metrics,
};
use redis::Script;

use crate::coordination_redis::{RedisControlError, RedisControlPlane};

const CIRCUIT_STATE_TTL_MS: u64 = 3_153_600_000_000;
const MAX_SAFE_LUA_INTEGER: u64 = 9_007_199_254_740_991;

const ALLOW_SOURCE: &str = r#"
local now_ms = tonumber(ARGV[1])
local probe_lease_ms = tonumber(ARGV[2])
local raw = redis.call('GET', KEYS[1])
if not raw then return 1 end
local state = cjson.decode(raw)
local opened_until = tonumber(state.opened_until_ms or 0)
if opened_until > now_ms then return 0 end
if opened_until > 0 then
  if tonumber(state.probe_until_ms or 0) > now_ms then return 0 end
  state.failures = 0
  state.opened_until_ms = 0
  state.probe_in_flight = true
  state.probe_until_ms = now_ms + probe_lease_ms
  redis.call('SET', KEYS[1], cjson.encode(state), 'PX', tonumber(ARGV[3]))
elseif state.probe_in_flight == true then
  if tonumber(state.probe_until_ms or 0) > now_ms then return 0 end
  state.probe_until_ms = now_ms + probe_lease_ms
  redis.call('SET', KEYS[1], cjson.encode(state), 'PX', tonumber(ARGV[3]))
end
return 1
"#;

const RECORD_SOURCE: &str = r#"
if ARGV[1] == 'success' then
  redis.call('DEL', KEYS[1])
  return 1
end
local now_ms = tonumber(ARGV[2])
local threshold = tonumber(ARGV[3])
local open_for_ms = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])
local raw = redis.call('GET', KEYS[1])
local state
if raw then
  state = cjson.decode(raw)
else
  state = { failures = 0, opened_until_ms = 0, probe_in_flight = false, probe_until_ms = 0, failure_window_until_ms = 0 }
end
if state.probe_in_flight == true then
  state.failures = threshold
  state.opened_until_ms = now_ms + open_for_ms
  state.probe_in_flight = false
  state.probe_until_ms = 0
  state.failure_window_until_ms = state.opened_until_ms
else
  if tonumber(state.failure_window_until_ms or 0) <= now_ms then state.failures = 0 end
  state.failures = tonumber(state.failures) + 1
  state.failure_window_until_ms = now_ms + open_for_ms
  if state.failures >= threshold then
    state.opened_until_ms = now_ms + open_for_ms
    state.probe_in_flight = false
    state.probe_until_ms = 0
  end
end
redis.call('SET', KEYS[1], cjson.encode(state), 'PX', ttl_ms)
return 1
"#;

static ALLOW_SCRIPT: LazyLock<Script> = LazyLock::new(|| Script::new(ALLOW_SOURCE));
static RECORD_SCRIPT: LazyLock<Script> = LazyLock::new(|| Script::new(RECORD_SOURCE));

pub(crate) fn scripts() -> [&'static Script; 2] {
    [&ALLOW_SCRIPT, &RECORD_SCRIPT]
}

pub struct RedisCircuitBreakerStore {
    plane: Arc<RedisControlPlane>,
    decisions: Option<Arc<dyn CircuitBreakerDecisionStore>>,
}

impl RedisCircuitBreakerStore {
    #[must_use]
    pub fn new(plane: Arc<RedisControlPlane>) -> Self {
        Self {
            plane,
            decisions: None,
        }
    }

    /// Attaches the PostgreSQL-backed decision store required for deterministic replay.
    #[must_use]
    pub fn with_decision_store(mut self, decisions: Arc<dyn CircuitBreakerDecisionStore>) -> Self {
        self.decisions = Some(decisions);
        self
    }

    fn key(&self, context: &NodeContext, key: &str) -> Result<String, CoreError> {
        let scope = serde_json::to_string(&context.execution.scope).map_err(|_| {
            CoreError::InvalidCommand {
                reason: "Redis circuit-breaker scope is invalid".into(),
            }
        })?;
        Ok(self.plane.key("circuit_breaker", &scope, key))
    }

    fn limits(policy: &CircuitBreakerPolicy) -> Result<(u64, u64), CoreError> {
        policy.validate().map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;
        let open_for = policy.open_for_ms;
        let ttl = CIRCUIT_STATE_TTL_MS.max(open_for.saturating_mul(2));
        if open_for > MAX_SAFE_LUA_INTEGER || ttl > MAX_SAFE_LUA_INTEGER {
            return Err(CoreError::InvalidCommand {
                reason: "circuit-breaker timeout is outside the Redis script range".into(),
            });
        }
        Ok((open_for, ttl))
    }

    fn core_error(_error: RedisControlError) -> CoreError {
        CoreError::Store {
            reason: "Redis circuit breaker is unavailable".into(),
        }
    }

    fn metric(outcome: DistributedControlOutcome) {
        Metrics::distributed_control_operation(
            DistributedControlOperation::CircuitBreaker,
            outcome,
        );
    }
}

#[async_trait]
impl CircuitBreakerStore for RedisCircuitBreakerStore {
    async fn allow(
        &self,
        context: &NodeContext,
        key: &str,
        policy: &CircuitBreakerPolicy,
    ) -> Result<bool, CoreError> {
        let (open_for_ms, ttl_ms) = match Self::limits(policy) {
            Ok(limits) => limits,
            Err(error) => {
                Self::metric(DistributedControlOutcome::Error);
                return Err(error);
            }
        };
        let now_ms = context.now().timestamp_millis();
        if now_ms < 0 || now_ms as u64 > MAX_SAFE_LUA_INTEGER {
            Self::metric(DistributedControlOutcome::Error);
            return Err(CoreError::InvalidCommand {
                reason: "circuit-breaker clock is outside the Redis script range".into(),
            });
        }
        let probe_lease_ms = open_for_ms.clamp(1, 30_000);
        let args = [
            now_ms.to_string(),
            probe_lease_ms.to_string(),
            ttl_ms.to_string(),
        ];
        let redis_key = match self.key(context, key) {
            Ok(key) => key,
            Err(error) => {
                Self::metric(DistributedControlOutcome::Error);
                return Err(error);
            }
        };
        let allowed: i64 = match self.plane.invoke(&ALLOW_SCRIPT, &[redis_key], &args).await {
            Ok(allowed) => allowed,
            Err(error) => {
                Self::metric(DistributedControlOutcome::Error);
                return Err(Self::core_error(error));
            }
        };
        Self::metric(if allowed != 0 {
            DistributedControlOutcome::Granted
        } else {
            DistributedControlOutcome::Rejected
        });
        Ok(allowed != 0)
    }

    async fn allow_for_invocation(
        &self,
        context: &NodeContext,
        key: &str,
        policy: &CircuitBreakerPolicy,
        fingerprint: &str,
    ) -> Result<bool, CoreError> {
        let Some(decisions) = self.decisions.as_ref() else {
            Self::metric(DistributedControlOutcome::Error);
            return Err(CoreError::DurableAuthorityRequired);
        };
        let existing = match decisions
            .resolve_admission(context, fingerprint, None)
            .await
        {
            Ok(existing) => existing,
            Err(error) => {
                Self::metric(DistributedControlOutcome::Error);
                return Err(error);
            }
        };
        if let Some(allowed) = existing {
            Self::metric(DistributedControlOutcome::Replay);
            return Ok(allowed);
        }
        let proposed = self.allow(context, key, policy).await?;
        match decisions
            .resolve_admission(context, fingerprint, Some(proposed))
            .await
        {
            Ok(Some(allowed)) => Ok(allowed),
            Ok(None) => {
                Self::metric(DistributedControlOutcome::Error);
                Err(CoreError::DurableAuthorityRequired)
            }
            Err(error) => {
                Self::metric(DistributedControlOutcome::Error);
                Err(error)
            }
        }
    }

    async fn record(
        &self,
        context: &NodeContext,
        key: &str,
        success: bool,
        policy: &CircuitBreakerPolicy,
    ) -> Result<(), CoreError> {
        let (open_for_ms, ttl_ms) = match Self::limits(policy) {
            Ok(limits) => limits,
            Err(error) => {
                Self::metric(DistributedControlOutcome::Error);
                return Err(error);
            }
        };
        let now_ms = context.now().timestamp_millis();
        if now_ms < 0 || now_ms as u64 > MAX_SAFE_LUA_INTEGER {
            Self::metric(DistributedControlOutcome::Error);
            return Err(CoreError::InvalidCommand {
                reason: "circuit-breaker clock is outside the Redis script range".into(),
            });
        }
        let args = [
            if success { "success" } else { "failure" }.to_owned(),
            now_ms.to_string(),
            policy.threshold.to_string(),
            open_for_ms.to_string(),
            ttl_ms.to_string(),
        ];
        let redis_key = match self.key(context, key) {
            Ok(key) => key,
            Err(error) => {
                Self::metric(DistributedControlOutcome::Error);
                return Err(error);
            }
        };
        match self
            .plane
            .invoke::<i64>(&RECORD_SCRIPT, &[redis_key], &args)
            .await
        {
            Ok(_) => {
                Self::metric(DistributedControlOutcome::Success);
                Ok(())
            }
            Err(error) => {
                Self::metric(DistributedControlOutcome::Error);
                Err(Self::core_error(error))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CIRCUIT_STATE_TTL_MS, RedisCircuitBreakerStore};
    use flektor_contracts::domain::node::CircuitBreakerPolicy;

    fn policy(open_for_ms: u64) -> CircuitBreakerPolicy {
        CircuitBreakerPolicy {
            group: "payments".into(),
            threshold: 3,
            open_for_ms,
            key: None,
        }
    }

    #[test]
    fn redis_breaker_limits_keep_failures_longer_than_the_open_window() {
        // Arrange
        let configured = policy(30_000);

        // Act
        let limits = RedisCircuitBreakerStore::limits(&configured).expect("valid limits");

        // Assert
        assert_eq!(limits.0, 30_000);
        assert_eq!(limits.1, CIRCUIT_STATE_TTL_MS);
    }

    #[test]
    fn redis_breaker_rejects_policies_outside_the_exact_lua_integer_range() {
        // Arrange
        let configured = policy(u64::MAX);

        // Act
        let result = RedisCircuitBreakerStore::limits(&configured);

        // Assert
        assert!(result.is_err());
    }
}

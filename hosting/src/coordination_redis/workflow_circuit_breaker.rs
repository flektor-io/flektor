use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use flektor_contracts::domain::{
    context::NodeContext,
    error::{CoreError, ErrorPhase, StructuredError},
    workflow::{
        WorkflowCircuitBreakerAdmission, WorkflowCircuitBreakerMode, WorkflowCircuitBreakerPolicy,
        WorkflowCircuitBreakerSnapshot, WorkflowCircuitBreakerState,
        WorkflowCircuitBreakerTransition,
    },
};
use flektor_contracts::ports::WorkflowCircuitBreakerStore;
use flektor_contracts::telemetry::Metrics;
use redis::Script;
use serde::Deserialize;

use crate::coordination_redis::{RedisControlError, RedisControlPlane};

const MAX_SAFE_LUA_INTEGER: u64 = 9_007_199_254_740_991;

static ADMIT_SCRIPT: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("scripts/workflow_circuit_admit.lua")));
static RECORD_SCRIPT: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("scripts/workflow_circuit_record.lua")));
static SNAPSHOT_SCRIPT: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("scripts/workflow_circuit_snapshot.lua")));
static SET_STATE_SCRIPT: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("scripts/workflow_circuit_set_state.lua")));
static RESET_COUNTERS_SCRIPT: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("scripts/workflow_circuit_reset_counters.lua")));

pub(crate) fn scripts() -> [&'static Script; 5] {
    [
        &ADMIT_SCRIPT,
        &RECORD_SCRIPT,
        &SNAPSHOT_SCRIPT,
        &SET_STATE_SCRIPT,
        &RESET_COUNTERS_SCRIPT,
    ]
}

/// Stateless Redis implementation shared by every Host using the same control plane.
pub struct RedisWorkflowCircuitBreaker {
    plane: Arc<RedisControlPlane>,
}

impl RedisWorkflowCircuitBreaker {
    /// Creates a workflow circuit-breaker store over an initialized Redis control plane.
    #[must_use]
    pub fn new(plane: Arc<RedisControlPlane>) -> Self {
        Self { plane }
    }

    fn keys(&self, context: &NodeContext, key: &str) -> Result<[String; 3], CoreError> {
        let scope = serde_json::to_string(&context.execution.scope).map_err(|_| {
            CoreError::InvalidCommand {
                reason: "workflow circuit breaker scope is invalid".into(),
            }
        })?;
        let scope_hash = RedisControlPlane::digest(scope.as_bytes());
        let key_hash = RedisControlPlane::digest(key.as_bytes());
        let slot_hash = RedisControlPlane::digest(format!("{scope_hash}:{key_hash}").as_bytes());
        let base =
            self.plane
                .key_with_scope_digest("workflow_circuit_breaker", &slot_hash, &key_hash);
        Ok([
            format!("{base}:state"),
            format!("{base}:failures"),
            format!("{base}:successes"),
        ])
    }

    fn policy_args(policy: &WorkflowCircuitBreakerPolicy) -> Result<[String; 5], CoreError> {
        policy.validate().map_err(|_| CoreError::InvalidCommand {
            reason: "workflow circuit breaker policy is invalid".into(),
        })?;
        Ok([
            policy.failure.threshold.to_string(),
            policy.failure.counter_window_ms.to_string(),
            policy.failure.open_for_ms.to_string(),
            policy.recovery.threshold.to_string(),
            policy.recovery.counter_window_ms.to_string(),
        ])
    }

    fn state_name(state: WorkflowCircuitBreakerState) -> &'static str {
        state.as_str()
    }

    fn mode_name(mode: WorkflowCircuitBreakerMode) -> &'static str {
        match mode {
            WorkflowCircuitBreakerMode::CountFailures => "countFailures",
            WorkflowCircuitBreakerMode::CountSuccesses => "countSuccesses",
            WorkflowCircuitBreakerMode::None => "none",
        }
    }

    fn parse_state(value: &str) -> Result<WorkflowCircuitBreakerState, CoreError> {
        match value {
            "closed" => Ok(WorkflowCircuitBreakerState::Closed),
            "recovering" => Ok(WorkflowCircuitBreakerState::Recovering),
            "open" => Ok(WorkflowCircuitBreakerState::Open),
            _ => Err(Self::store_error()),
        }
    }

    fn parse_mode(value: &str) -> Result<WorkflowCircuitBreakerMode, CoreError> {
        match value {
            "countFailures" => Ok(WorkflowCircuitBreakerMode::CountFailures),
            "countSuccesses" => Ok(WorkflowCircuitBreakerMode::CountSuccesses),
            "none" => Ok(WorkflowCircuitBreakerMode::None),
            _ => Err(Self::store_error()),
        }
    }

    fn admission(raw: RawAdmission) -> Result<WorkflowCircuitBreakerAdmission, CoreError> {
        if let (Some(from), Some(to)) = (raw.transition_from, raw.transition_to) {
            let from = Self::parse_state(&from)?;
            let to = Self::parse_state(&to)?;
            Metrics::workflow_circuit_transition(from.as_str(), to.as_str());
        }
        Ok(WorkflowCircuitBreakerAdmission {
            admitted: raw.admitted,
            mode: Self::parse_mode(&raw.mode)?,
            state: Self::parse_state(&raw.state)?,
            open_until_ms: raw.open_until_ms,
        })
    }

    fn transition(
        raw: RawTransition,
    ) -> Result<Option<WorkflowCircuitBreakerTransition>, CoreError> {
        match (raw.transition_from, raw.transition_to) {
            (None, None) => Ok(None),
            (Some(from), Some(to)) => {
                let transition = WorkflowCircuitBreakerTransition {
                    from: Self::parse_state(&from)?,
                    to: Self::parse_state(&to)?,
                };
                Metrics::workflow_circuit_transition(
                    transition.from.as_str(),
                    transition.to.as_str(),
                );
                Ok(Some(transition))
            }
            _ => Err(Self::store_error()),
        }
    }

    fn snapshot(raw: &RawSnapshot) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        let state = Self::parse_state(&raw.state)?;
        let failures = u32::try_from(raw.failures).map_err(|_| Self::store_error())?;
        let successes = u32::try_from(raw.successes).map_err(|_| Self::store_error())?;
        Ok(WorkflowCircuitBreakerSnapshot {
            state,
            open_until_ms: raw.open_until_ms,
            failures,
            successes,
        })
    }

    fn store_error() -> CoreError {
        let mut error = StructuredError::new(
            "FLEKTOR.WORKFLOW.CIRCUIT_STORE",
            "workflow circuit breaker store is unavailable",
        );
        error.phase = Some(ErrorPhase::Persistence);
        error.retryable = Some(true);
        error.terminal = Some(false);
        CoreError::Structured(Box::new(error))
    }

    fn map_error(_error: RedisControlError) -> CoreError {
        Self::store_error()
    }

    fn validate_deadline(open_until_ms: Option<i64>) -> Result<(), CoreError> {
        if open_until_ms.is_some_and(|deadline| deadline.unsigned_abs() > MAX_SAFE_LUA_INTEGER) {
            return Err(CoreError::InvalidCommand {
                reason: "workflow circuit breaker deadline exceeds Redis precision bounds".into(),
            });
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawAdmission {
    admitted: bool,
    mode: String,
    state: String,
    open_until_ms: Option<i64>,
    transition_from: Option<String>,
    transition_to: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawTransition {
    transition_from: Option<String>,
    transition_to: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawSnapshot {
    state: String,
    open_until_ms: Option<i64>,
    failures: u64,
    successes: u64,
}

#[async_trait]
impl WorkflowCircuitBreakerStore for RedisWorkflowCircuitBreaker {
    async fn admit(
        &self,
        context: &NodeContext,
        key: &str,
        policy: &WorkflowCircuitBreakerPolicy,
    ) -> Result<WorkflowCircuitBreakerAdmission, CoreError> {
        let _ = Self::policy_args(policy)?;
        let keys = self.keys(context, key)?;
        let raw: String = self
            .plane
            .invoke(&ADMIT_SCRIPT, &keys, &[])
            .await
            .map_err(Self::map_error)?;
        let raw = serde_json::from_str(&raw).map_err(|_| Self::store_error())?;
        Self::admission(raw)
    }

    async fn record(
        &self,
        context: &NodeContext,
        key: &str,
        mode: WorkflowCircuitBreakerMode,
        failed: bool,
        policy: &WorkflowCircuitBreakerPolicy,
    ) -> Result<Option<WorkflowCircuitBreakerTransition>, CoreError> {
        let policy_args = Self::policy_args(policy)?;
        if mode == WorkflowCircuitBreakerMode::None {
            return Ok(None);
        }
        let keys = self.keys(context, key)?;
        let args = vec![
            Self::mode_name(mode).to_owned(),
            failed.to_string(),
            policy_args[0].clone(),
            policy_args[1].clone(),
            policy_args[2].clone(),
            policy_args[3].clone(),
            policy_args[4].clone(),
        ];
        let raw: String = self
            .plane
            .invoke(&RECORD_SCRIPT, &keys, &args)
            .await
            .map_err(Self::map_error)?;
        let raw = serde_json::from_str(&raw).map_err(|_| Self::store_error())?;
        Self::transition(raw)
    }

    async fn snapshot(
        &self,
        context: &NodeContext,
        key: &str,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        let keys = self.keys(context, key)?;
        let raw: String = self
            .plane
            .invoke(&SNAPSHOT_SCRIPT, &keys, &[])
            .await
            .map_err(Self::map_error)?;
        let raw: RawSnapshot = serde_json::from_str(&raw).map_err(|_| Self::store_error())?;
        Self::snapshot(&raw)
    }

    async fn set_state(
        &self,
        context: &NodeContext,
        key: &str,
        state: WorkflowCircuitBreakerState,
        open_until_ms: Option<i64>,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        Self::validate_deadline(open_until_ms)?;
        let keys = self.keys(context, key)?;
        let args = vec![
            Self::state_name(state).to_owned(),
            open_until_ms.map_or_else(String::new, |deadline| deadline.to_string()),
        ];
        let raw: String = self
            .plane
            .invoke(&SET_STATE_SCRIPT, &keys, &args)
            .await
            .map_err(Self::map_error)?;
        let raw: RawSetState = serde_json::from_str(&raw).map_err(|_| Self::store_error())?;
        let snapshot = Self::snapshot(&RawSnapshot {
            state: raw.state,
            open_until_ms: raw.open_until_ms,
            failures: raw.failures,
            successes: raw.successes,
        })?;
        let _ = Self::transition(RawTransition {
            transition_from: raw.transition_from,
            transition_to: raw.transition_to,
        })?;
        Ok(snapshot)
    }

    async fn reset_counters(
        &self,
        context: &NodeContext,
        key: &str,
        failures: bool,
        successes: bool,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        let keys = self.keys(context, key)?;
        let args = vec![failures.to_string(), successes.to_string()];
        let raw: String = self
            .plane
            .invoke(&RESET_COUNTERS_SCRIPT, &keys, &args)
            .await
            .map_err(Self::map_error)?;
        let raw: RawSnapshot = serde_json::from_str(&raw).map_err(|_| Self::store_error())?;
        Self::snapshot(&raw)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawSetState {
    state: String,
    open_until_ms: Option<i64>,
    failures: u64,
    successes: u64,
    transition_from: Option<String>,
    transition_to: Option<String>,
}

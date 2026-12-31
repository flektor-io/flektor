use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext},
    error::CoreError,
};
use flektor_contracts::ports::{
    FlowControlAdmission, FlowControlAdmissionRequest, FlowControlDirective, FlowControlLease,
    FlowControlSingletonMode, FlowControlStorePort, ReleaseFlowControl,
};
use flektor_contracts::telemetry::{
    DistributedControlOperation, DistributedControlOutcome, Metrics,
};
use redis::Script;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::coordination_redis::{RedisControlError, RedisControlPlane};

const ACTIVE_FLOW_CONTROL_TTL_MS: u64 = 3_153_600_000_000;
const RELEASE_MARKER_TTL_MS: u64 = 31_536_000_000;
const MAX_SAFE_LUA_INTEGER: u64 = 9_007_199_254_740_991;
const RELEASE_SCAN_BATCH: usize = 128;

const ADMIT_SOURCE: &str = r#"
local request = cjson.decode(ARGV[1])
local ttl_ms = tonumber(ARGV[2])
local raw = redis.call('GET', KEYS[1])
local record
if raw then
  record = cjson.decode(raw)
else
  record = { leases = {}, confirmed = {}, window = cjson.null, debounce = cjson.null }
end
local function count(values)
  local total = 0
  for _ in pairs(values) do total = total + 1 end
  return total
end
local decision
local lease_id = request.lease_id
if request.kind == 'concurrency' then
  local existing = record.leases[lease_id]
  if existing then
    decision = { kind = 'granted', previous = cjson.null, payload = cjson.null }
  elseif count(record.leases) >= request.limit then
    decision = { kind = 'rejected', reason = 'concurrency limit reached', retry_at_ms = cjson.null }
  else
    record.leases[lease_id] = { execution = request.execution, canonical = request.execution_canonical }
    decision = { kind = 'granted', previous = cjson.null, payload = cjson.null }
  end
elseif request.kind == 'singleton' then
  local existing = record.leases[lease_id]
  if existing then
    decision = { kind = 'granted', previous = cjson.null, payload = cjson.null }
  else
    local previous = cjson.null
    for old_id, lease in pairs(record.leases) do
      previous = lease.execution
      if request.mode == 'cancel' then
        record.leases[old_id] = nil
        record.confirmed[old_id] = nil
      end
      break
    end
    if previous ~= cjson.null and request.mode == 'skip' then
      decision = { kind = 'skipped' }
    else
      record.leases[lease_id] = { execution = request.execution, canonical = request.execution_canonical }
      decision = { kind = 'granted', previous = previous, payload = cjson.null }
    end
  end
elseif request.kind == 'rate_limit' or request.kind == 'throttle' then
  local period = tonumber(request.period_ms)
  local now_ms = tonumber(request.now_ms)
  local start_ms = math.floor(now_ms / period) * period
  local window = record.window
  if window == cjson.null or tonumber(window.start_ms) ~= start_ms then
    window = { start_ms = start_ms, count = 0, grants = {} }
    record.window = window
  end
  if window.grants[lease_id] then
    decision = { kind = 'granted', previous = cjson.null, payload = cjson.null }
  else
    local capacity = tonumber(request.limit)
    if request.kind == 'throttle' then capacity = capacity + tonumber(request.burst) end
    if tonumber(window.count) >= capacity then
      decision = {
        kind = 'rejected',
        reason = request.kind == 'throttle' and 'throttle window exhausted' or 'rate-limit window exhausted',
        retry_at_ms = start_ms + period
      }
    else
      window.count = tonumber(window.count) + 1
      window.grants[lease_id] = now_ms
      decision = { kind = 'granted', previous = cjson.null, payload = cjson.null }
    end
  end
elseif request.kind == 'debounce' then
  local now_ms = tonumber(request.now_ms)
  local period_ms = tonumber(request.period_ms)
  local timeout_ms = tonumber(request.timeout_ms)
  local pending = record.debounce
  local first_at = now_ms
  local token = request.token
  if pending ~= cjson.null then
    first_at = tonumber(pending.first_at_ms)
    token = pending.token
  end
  local due_at = math.min(now_ms + math.min(period_ms, timeout_ms), first_at + timeout_ms)
  record.debounce = {
    token = token,
    first_at_ms = first_at,
    due_at_ms = due_at,
    execution = request.execution,
    payload = request.payload,
    scope_key = request.scope_key,
    idempotency_key = request.idempotency_key or cjson.null
  }
  decision = {
    kind = 'deferred',
    token = token,
    due_at_ms = due_at,
    payload = request.payload,
    execution = request.execution
  }
else
  return redis.error_reply('unsupported flow control kind')
end
redis.call('SET', KEYS[1], cjson.encode(record), 'PX', ttl_ms)
return cjson.encode(decision)
"#;

const RELEASE_SOURCE: &str = r#"
local raw = redis.call('GET', KEYS[1])
if not raw then return 0 end
local record = cjson.decode(raw)
local lease = cjson.decode(ARGV[1])
local release_kind = ARGV[2]
if release_kind == 'execution' then
  for id, active in pairs(record.leases) do
    if active.canonical == lease then
      record.leases[id] = nil
      record.confirmed[id] = nil
    end
  end
elseif release_kind == 'confirm' then
  if record.leases[lease] then record.confirmed[lease] = true end
elseif release_kind == 'release' then
  local execution = cjson.decode(ARGV[3])
  local previous = ARGV[4]
  local confirmed = record.confirmed[lease] == true
  record.leases[lease] = nil
  record.confirmed[lease] = nil
  if not confirmed and previous ~= '' then
    local restored = cjson.decode(previous)
    local restored_id = ARGV[5]
    record.leases[restored_id] = { execution = restored, canonical = execution }
  end
else
  return redis.error_reply('unsupported flow control mutation')
end
if next(record.leases) == nil and record.window == cjson.null and record.debounce == cjson.null then
  redis.call('DEL', KEYS[1])
else
  redis.call('SET', KEYS[1], cjson.encode(record), 'PX', tonumber(ARGV[6]))
end
return 1
"#;

const FLUSH_SOURCE: &str = r#"
local raw = redis.call('GET', KEYS[1])
if not raw then return '' end
local record = cjson.decode(raw)
local pending = record.debounce
if pending == cjson.null or pending.token ~= ARGV[1] then return '' end
local now_ms = tonumber(ARGV[2])
if tonumber(pending.due_at_ms) > now_ms then
  return cjson.encode({
    kind = 'deferred', token = pending.token, due_at_ms = pending.due_at_ms,
    payload = pending.payload, execution = pending.execution
  })
end
record.debounce = cjson.null
local execution = pending.execution
local scope_key = pending.scope_key
local idempotency_key = pending.idempotency_key
if next(record.leases) == nil and record.window == cjson.null then
  redis.call('DEL', KEYS[1])
else
  redis.call('SET', KEYS[1], cjson.encode(record), 'PX', tonumber(ARGV[3]))
end
return cjson.encode({
  kind = 'granted',
  execution = execution,
  scope_key = scope_key,
  idempotency_key = idempotency_key,
  release_on_terminal = false,
  payload = pending.payload
})
"#;

static ADMIT_SCRIPT: LazyLock<Script> = LazyLock::new(|| Script::new(ADMIT_SOURCE));
static RELEASE_SCRIPT: LazyLock<Script> = LazyLock::new(|| Script::new(RELEASE_SOURCE));
static FLUSH_SCRIPT: LazyLock<Script> = LazyLock::new(|| Script::new(FLUSH_SOURCE));

pub(crate) fn scripts() -> [&'static Script; 3] {
    [&ADMIT_SCRIPT, &RELEASE_SCRIPT, &FLUSH_SCRIPT]
}

pub struct RedisFlowControlStore {
    plane: Arc<RedisControlPlane>,
}

impl RedisFlowControlStore {
    #[must_use]
    pub fn new(plane: Arc<RedisControlPlane>) -> Self {
        Self { plane }
    }

    fn scope_key(request: &FlowControlAdmissionRequest) -> String {
        format!(
            "{}\0{}\0{}\0{}\0{}",
            request.namespace,
            request.environment,
            request.workflow_id,
            request.directive.kind(),
            request.key.as_deref().unwrap_or_default()
        )
    }

    fn lease_id(scope_key: &str, execution: &ExecutionRef) -> String {
        hex::encode(Sha256::digest(
            format!("{scope_key}\0{}", execution.canonical()).as_bytes(),
        ))
    }

    fn request_lease_id(scope_key: &str, request: &FlowControlAdmissionRequest) -> String {
        if matches!(
            &request.directive,
            FlowControlDirective::Concurrency { scope, .. } if scope == "external_invocation"
        ) && let Some(invocation_id) = request.idempotency_key.as_deref()
        {
            return hex::encode(Sha256::digest(
                format!(
                    "{scope_key}\0{}\0external_invocation\0{invocation_id}",
                    request.execution.canonical()
                )
                .as_bytes(),
            ));
        }
        Self::lease_id(scope_key, &request.execution)
    }

    fn key_for_scope(&self, scope_key: &str) -> String {
        self.plane.key("flow_control", scope_key, "state")
    }

    async fn release_execution_inner(
        &self,
        execution: &ExecutionRef,
        release_id: Option<&str>,
    ) -> Result<(), CoreError> {
        let marker = release_id.map(|release_id| {
            self.plane
                .key("flow_control_release", release_id, "complete")
        });
        if let Some(marker) = marker.as_ref() {
            let mut command = redis::cmd("GET");
            command.arg(marker);
            let complete: Option<String> = self
                .plane
                .command(&mut command)
                .await
                .map_err(Self::core_error)?;
            if complete.is_some() {
                return Ok(());
            }
        }
        let pattern = self.plane.family_pattern("flow_control");
        let canonical =
            serde_json::to_string(&execution.canonical()).map_err(|_| Self::store_error())?;
        let args = vec![
            canonical,
            "execution".into(),
            String::new(),
            String::new(),
            String::new(),
            ACTIVE_FLOW_CONTROL_TTL_MS.to_string(),
        ];
        let mut cursor = 0_u64;
        loop {
            let mut command = redis::cmd("SCAN");
            command
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(RELEASE_SCAN_BATCH);
            let (next, keys): (u64, Vec<String>) = self
                .plane
                .command(&mut command)
                .await
                .map_err(Self::core_error)?;
            if !keys.is_empty() {
                let calls = keys
                    .into_iter()
                    .map(|key| (key, args.clone()))
                    .collect::<Vec<_>>();
                let _: Vec<i64> = self
                    .plane
                    .invoke_many(&RELEASE_SCRIPT, &calls)
                    .await
                    .map_err(Self::core_error)?;
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }
        if let (Some(marker), Some(release_id)) = (marker, release_id) {
            let mut command = redis::cmd("SET");
            command
                .arg(marker)
                .arg(release_id)
                .arg("PX")
                .arg(RELEASE_MARKER_TTL_MS);
            let _: String = self
                .plane
                .command(&mut command)
                .await
                .map_err(Self::core_error)?;
        }
        Ok(())
    }

    fn ttl_ms(request: &FlowControlAdmissionRequest) -> Result<u64, CoreError> {
        let ttl = match &request.directive {
            FlowControlDirective::Concurrency { .. } | FlowControlDirective::Singleton { .. } => {
                ACTIVE_FLOW_CONTROL_TTL_MS
            }
            FlowControlDirective::Throttle { period_ms, .. }
            | FlowControlDirective::RateLimit { period_ms, .. } => period_ms.saturating_mul(2),
            FlowControlDirective::Debounce {
                period_ms,
                timeout_ms,
            } => period_ms.saturating_add(*timeout_ms),
        };
        if ttl == 0 || ttl > MAX_SAFE_LUA_INTEGER {
            return Err(CoreError::InvalidCommand {
                reason: "flow-control TTL is outside the Redis script range".into(),
            });
        }
        Ok(ttl.max(1))
    }

    fn validate_lua_range(request: &FlowControlAdmissionRequest) -> Result<(), CoreError> {
        let period_ms = match request.directive {
            FlowControlDirective::Throttle { period_ms, .. }
            | FlowControlDirective::RateLimit { period_ms, .. }
            | FlowControlDirective::Debounce { period_ms, .. } => Some(period_ms),
            _ => None,
        };
        let timeout_ms = match request.directive {
            FlowControlDirective::Debounce { timeout_ms, .. } => Some(timeout_ms),
            _ => None,
        };
        if period_ms.is_some_and(|value| value > MAX_SAFE_LUA_INTEGER)
            || timeout_ms.is_some_and(|value| value > MAX_SAFE_LUA_INTEGER)
        {
            return Err(CoreError::InvalidCommand {
                reason: "flow-control period is outside the Redis script range".into(),
            });
        }
        Ok(())
    }

    async fn apply_release(
        &self,
        key: String,
        canonical: &str,
        operation: &str,
    ) -> Result<(), CoreError> {
        let args = [
            serde_json::to_string(canonical).map_err(|_| Self::store_error())?,
            operation.to_owned(),
            String::new(),
            String::new(),
            String::new(),
            ACTIVE_FLOW_CONTROL_TTL_MS.to_string(),
        ];
        let _: i64 = self
            .plane
            .invoke(&RELEASE_SCRIPT, &[key], &args)
            .await
            .map_err(Self::core_error)?;
        Ok(())
    }

    fn store_error() -> CoreError {
        CoreError::Store {
            reason: "Redis flow-control record is invalid".into(),
        }
    }

    fn core_error(error: RedisControlError) -> CoreError {
        match error {
            RedisControlError::Configuration
            | RedisControlError::SecretResolution
            | RedisControlError::Unavailable
            | RedisControlError::UnsupportedVersion
            | RedisControlError::ScriptLoad
            | RedisControlError::InvalidResponse => CoreError::Store {
                reason: "Redis distributed flow control is unavailable".into(),
            },
        }
    }

    fn decision(
        decision: Decision,
        lease: FlowControlLease,
    ) -> Result<FlowControlAdmission, CoreError> {
        match decision {
            Decision::Granted { previous, payload } => Ok(FlowControlAdmission::Granted {
                lease,
                replaced: previous,
                payload,
            }),
            Decision::Rejected {
                reason,
                retry_at_ms,
            } => Ok(FlowControlAdmission::Rejected {
                reason,
                retry_at: Self::date_time(retry_at_ms)?,
            }),
            Decision::Skipped => Ok(FlowControlAdmission::Skipped),
            Decision::Deferred {
                token,
                due_at_ms,
                payload,
                execution,
            } => Ok(FlowControlAdmission::Deferred {
                token,
                due_at: DateTime::<Utc>::from_timestamp_millis(due_at_ms)
                    .ok_or_else(Self::store_error)?,
                payload,
                execution,
            }),
        }
    }

    fn date_time(value: Option<i64>) -> Result<Option<DateTime<Utc>>, CoreError> {
        value
            .map(|millis| {
                DateTime::<Utc>::from_timestamp_millis(millis).ok_or_else(Self::store_error)
            })
            .transpose()
    }
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Decision {
    Granted {
        previous: Option<ExecutionRef>,
        payload: Option<Value>,
    },
    Rejected {
        reason: String,
        retry_at_ms: Option<i64>,
    },
    Skipped,
    Deferred {
        token: String,
        due_at_ms: i64,
        payload: Value,
        execution: Option<ExecutionRef>,
    },
}

#[derive(Deserialize)]
struct FlushDecision {
    kind: String,
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    due_at_ms: Option<i64>,
    #[serde(default)]
    payload: Option<Value>,
    #[serde(default)]
    execution: Option<ExecutionRef>,
    #[serde(default)]
    scope_key: Option<String>,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    release_on_terminal: Option<bool>,
}

#[async_trait]
impl FlowControlStorePort for RedisFlowControlStore {
    async fn admit(
        &self,
        context: &NodeContext,
        request: FlowControlAdmissionRequest,
    ) -> Result<FlowControlAdmission, CoreError> {
        if context.cancellation.is_cancelled() {
            Metrics::distributed_control_operation(
                DistributedControlOperation::FlowControl,
                DistributedControlOutcome::Cancelled,
            );
            return Err(CoreError::Store {
                reason: "Redis distributed flow-control admission was cancelled".into(),
            });
        }
        request.validate()?;
        Self::validate_lua_range(&request)?;
        let scope_key = Self::scope_key(&request);
        let lease_id = Self::request_lease_id(&scope_key, &request);
        let directive_value =
            serde_json::to_value(&request.directive).map_err(|_| Self::store_error())?;
        let mut directive_fields = directive_value
            .as_object()
            .cloned()
            .ok_or_else(Self::store_error)?;
        let kind = directive_fields
            .remove("kind")
            .and_then(|value| value.as_str().map(str::to_owned))
            .ok_or_else(Self::store_error)?;
        let mut request_value = serde_json::json!({
            "kind": kind,
            "scope_key": scope_key,
            "lease_id": lease_id,
            "execution": request.execution,
            "execution_canonical": request.execution.canonical(),
            "now_ms": request.now.timestamp_millis(),
            "key": request.key,
            "payload": request.payload,
            "idempotency_key": request.idempotency_key,
            "token": hex::encode(Sha256::digest(scope_key.as_bytes())),
        });
        let object = request_value
            .as_object_mut()
            .ok_or_else(Self::store_error)?;
        object.extend(directive_fields);
        if let FlowControlDirective::Singleton { mode } = &request.directive {
            object.insert(
                "mode".into(),
                serde_json::Value::String(
                    match mode {
                        FlowControlSingletonMode::Skip => "skip",
                        FlowControlSingletonMode::Cancel => "cancel",
                    }
                    .into(),
                ),
            );
        }
        let args = [
            serde_json::to_string(&request_value).map_err(|_| Self::store_error())?,
            Self::ttl_ms(&request)?.to_string(),
        ];
        let state_keys = [self.key_for_scope(&scope_key)];
        let decision_json: String = tokio::select! {
            biased;
            _ = context.cancellation.cancelled() => {
                Metrics::distributed_control_operation(
                    DistributedControlOperation::FlowControl,
                    DistributedControlOutcome::Cancelled,
                );
                return Err(CoreError::Store { reason: "Redis distributed flow-control admission was cancelled".into(), });
            }
            result = self
                .plane
                .invoke(&ADMIT_SCRIPT, &state_keys, &args) =>
                match result {
                    Ok(decision) => decision,
                    Err(error) => {
                        Metrics::distributed_control_operation(
                            DistributedControlOperation::FlowControl,
                            DistributedControlOutcome::Error,
                        );
                        return Err(Self::core_error(error));
                    }
                },
        };
        let decision: Decision = match serde_json::from_str(&decision_json) {
            Ok(decision) => decision,
            Err(_) => {
                Metrics::distributed_control_operation(
                    DistributedControlOperation::FlowControl,
                    DistributedControlOutcome::Error,
                );
                return Err(Self::store_error());
            }
        };
        let outcome = match &decision {
            Decision::Granted { .. } => DistributedControlOutcome::Granted,
            Decision::Rejected { .. } | Decision::Skipped => DistributedControlOutcome::Rejected,
            Decision::Deferred { .. } => DistributedControlOutcome::Deferred,
        };
        Metrics::distributed_control_operation(DistributedControlOperation::FlowControl, outcome);
        let previous = match &decision {
            Decision::Granted { previous, .. } => previous.clone(),
            _ => None,
        };
        let lease = FlowControlLease {
            lease_id,
            execution: request.execution.clone(),
            scope_key,
            release_on_terminal: matches!(
                &request.directive,
                FlowControlDirective::Concurrency { .. } | FlowControlDirective::Singleton { .. }
            ),
            previous,
            idempotency_key: request.idempotency_key,
        };
        Self::decision(decision, lease)
    }

    async fn release(
        &self,
        _context: &NodeContext,
        lease: FlowControlLease,
    ) -> Result<(), CoreError> {
        if !lease.release_on_terminal {
            return Ok(());
        }
        let key = self.key_for_scope(&lease.scope_key);
        let lease_id = lease.lease_id.clone();
        let previous = lease
            .previous
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| Self::store_error())?
            .unwrap_or_default();
        let restored_id = lease
            .previous
            .as_ref()
            .map_or_else(String::new, |execution| {
                Self::lease_id(&lease.scope_key, execution)
            });
        let args = [
            serde_json::to_string(&lease_id).map_err(|_| Self::store_error())?,
            "release".into(),
            serde_json::to_string(&lease.execution.canonical()).map_err(|_| Self::store_error())?,
            previous,
            restored_id,
            ACTIVE_FLOW_CONTROL_TTL_MS.to_string(),
        ];
        let _: i64 = self
            .plane
            .invoke(&RELEASE_SCRIPT, &[key], &args)
            .await
            .map_err(Self::core_error)?;
        Ok(())
    }

    async fn confirm(
        &self,
        _context: &NodeContext,
        lease: FlowControlLease,
    ) -> Result<(), CoreError> {
        let key = self.key_for_scope(&lease.scope_key);
        let lease_id = lease.lease_id.clone();
        self.apply_release(key, &lease_id, "confirm").await
    }

    async fn release_execution(
        &self,
        _context: &NodeContext,
        execution: ExecutionRef,
    ) -> Result<(), CoreError> {
        self.release_execution_inner(&execution, None).await
    }

    async fn release_execution_once(
        &self,
        _context: &NodeContext,
        release: &ReleaseFlowControl,
    ) -> Result<(), CoreError> {
        self.release_execution_inner(&release.execution, Some(&release.release_id()))
            .await
    }

    async fn flush_debounce(
        &self,
        _context: &NodeContext,
        token: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<FlowControlAdmission>, CoreError> {
        if token.len() != 64 || !token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(CoreError::InvalidCommand {
                reason: "flow-control debounce token is invalid".into(),
            });
        }
        let state_key = self.plane.key_with_scope_digest(
            "flow_control",
            token,
            &RedisControlPlane::digest(b"state"),
        );
        let args = [
            token.to_owned(),
            now.timestamp_millis().to_string(),
            ACTIVE_FLOW_CONTROL_TTL_MS.to_string(),
        ];
        let value: String = self
            .plane
            .invoke(&FLUSH_SCRIPT, &[state_key], &args)
            .await
            .map_err(Self::core_error)?;
        if value.is_empty() {
            return Ok(None);
        }
        let decision: FlushDecision =
            serde_json::from_str(&value).map_err(|_| Self::store_error())?;
        if decision.kind == "deferred" {
            return Ok(Some(FlowControlAdmission::Deferred {
                token: decision.token.ok_or_else(Self::store_error)?,
                due_at: DateTime::<Utc>::from_timestamp_millis(
                    decision.due_at_ms.ok_or_else(Self::store_error)?,
                )
                .ok_or_else(Self::store_error)?,
                payload: decision.payload.ok_or_else(Self::store_error)?,
                execution: decision.execution,
            }));
        }
        if decision.kind != "granted" {
            return Err(Self::store_error());
        }
        let execution = decision.execution.ok_or_else(Self::store_error)?;
        let scope_key = decision.scope_key.ok_or_else(Self::store_error)?;
        let lease_id = Self::lease_id(&scope_key, &execution);
        let lease = FlowControlLease {
            lease_id,
            execution,
            scope_key,
            release_on_terminal: decision.release_on_terminal.unwrap_or(false),
            previous: None,
            idempotency_key: decision.idempotency_key,
        };
        Ok(Some(FlowControlAdmission::Granted {
            lease,
            replaced: None,
            payload: decision.payload,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::RedisFlowControlStore;
    use chrono::Utc;
    use flektor_contracts::domain::context::ExecutionRef;
    use flektor_contracts::ports::{FlowControlAdmissionRequest, FlowControlDirective};

    #[test]
    fn external_invocation_lease_ids_are_stable_and_independent() {
        // Arrange
        let execution = ExecutionRef::new("execution", "run").expect("execution");
        let request = |invocation_id: &str| FlowControlAdmissionRequest {
            namespace: "tenant".into(),
            environment: "production".into(),
            workflow_id: "orders".into(),
            directive: FlowControlDirective::Concurrency {
                limit: 2,
                scope: "external_invocation".into(),
            },
            key: Some("python:resource".into()),
            execution: execution.clone(),
            now: Utc::now(),
            payload: None,
            idempotency_key: Some(invocation_id.into()),
        };
        let first = request("invocation-1");
        let first_retry = request("invocation-1");
        let second = request("invocation-2");
        let scope_key = RedisFlowControlStore::scope_key(&first);

        // Act
        let first_id = RedisFlowControlStore::request_lease_id(&scope_key, &first);
        let retry_id = RedisFlowControlStore::request_lease_id(&scope_key, &first_retry);
        let second_id = RedisFlowControlStore::request_lease_id(&scope_key, &second);

        // Assert
        assert_eq!(first_id, retry_id);
        assert_ne!(first_id, second_id);
        assert!(!first_id.contains("invocation-1"));

        let mut ordinary = first;
        ordinary.directive = FlowControlDirective::Concurrency {
            limit: 2,
            scope: "workflow".into(),
        };
        let mut ordinary_retry = ordinary.clone();
        ordinary_retry.idempotency_key = Some("different-idempotency-key".into());
        let ordinary_scope = RedisFlowControlStore::scope_key(&ordinary);

        assert_eq!(
            RedisFlowControlStore::request_lease_id(&ordinary_scope, &ordinary),
            RedisFlowControlStore::request_lease_id(&ordinary_scope, &ordinary_retry)
        );
    }
}

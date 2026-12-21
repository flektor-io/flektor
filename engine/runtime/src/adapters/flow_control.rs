mod tenant;

use crate::contracts::ports::{
    FlowControlAdmission, FlowControlAdmissionRequest, FlowControlDirective, FlowControlLease,
    FlowControlSingletonMode, FlowControlStorePort, StateStorePort, TenantQuotaExceeded,
    TenantQuotaLimits, TenantQuotaSnapshot, TenantUsageSnapshot, TenantUsageWindow,
};
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::state::{
    NamespaceStateScope, StateKey, StateMutation, StateOperation, StateScope,
};
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Arc;
use std::time::Duration as StdDuration;

const STATE_NAMESPACE: &str = "flektor.flow_control";
const TENANT_QUOTA_ENVIRONMENT: &str = "__tenant_quotas";
const TENANT_USAGE_MAX_BUCKETS: i64 = 744;
const MAX_CAS_ATTEMPTS: usize = 16;
const TENANT_CAS_IMMEDIATE_RETRIES: usize = 8;
const TENANT_CAS_BACKOFF_BASE_MICROS: u64 = 500;
const TENANT_CAS_BACKOFF_MAX_MICROS: u64 = 5_000;

/// Decorrelated, jittered delay between conflicting tenant record updates.
///
/// Every start and terminal transition of an organization updates one tenant record. Brief
/// conflicts retry immediately because a delay on the start path adds latency to every contended
/// start; only conflicts that persist past the immediate retries wait, so retries stop colliding
/// before the attempt bound is exhausted.
struct TenantCasBackoff {
    previous_micros: u64,
    random: RandomState,
}

impl TenantCasBackoff {
    fn new() -> Self {
        Self {
            previous_micros: TENANT_CAS_BACKOFF_BASE_MICROS,
            random: RandomState::new(),
        }
    }

    fn next_delay(&mut self, attempt: usize) -> StdDuration {
        let upper = self.previous_micros.saturating_mul(3).clamp(
            TENANT_CAS_BACKOFF_BASE_MICROS,
            TENANT_CAS_BACKOFF_MAX_MICROS,
        );
        let span = upper - TENANT_CAS_BACKOFF_BASE_MICROS;
        let offset = self.random.hash_one(attempt) % span.saturating_add(1);
        self.previous_micros = TENANT_CAS_BACKOFF_BASE_MICROS + offset;
        StdDuration::from_micros(self.previous_micros)
    }
}

#[derive(Clone)]
pub struct StateBackedFlowControlStore {
    state: Arc<dyn StateStorePort>,
}

impl StateBackedFlowControlStore {
    pub fn new(state: Arc<dyn StateStorePort>) -> Self {
        Self { state }
    }

    fn state_scope(request: &FlowControlAdmissionRequest) -> StateScope {
        StateScope::Namespace(NamespaceStateScope {
            namespace: request.namespace.clone(),
            environment: request.environment.clone(),
            name: STATE_NAMESPACE.into(),
        })
    }

    fn state_key(request: &FlowControlAdmissionRequest) -> Result<StateKey, CoreError> {
        let digest = digest_hex(Sha256::digest(Self::scope_key(request).as_bytes()).as_ref());
        StateKey::extension(STATE_NAMESPACE, digest)
    }

    fn tenant_state_scope(organization: &str) -> StateScope {
        StateScope::Namespace(NamespaceStateScope {
            namespace: organization.into(),
            environment: TENANT_QUOTA_ENVIRONMENT.into(),
            name: STATE_NAMESPACE.into(),
        })
    }

    fn tenant_state_key(organization: &str) -> Result<StateKey, CoreError> {
        StateKey::extension(
            STATE_NAMESPACE,
            digest_hex(Sha256::digest(organization.as_bytes()).as_ref()),
        )
    }

    fn lease_id(scope_key: &str, execution: &ExecutionRef) -> String {
        digest_hex(
            Sha256::digest(format!("{scope_key}\0{}", execution.canonical()).as_bytes()).as_ref(),
        )
    }

    fn request_lease_id(scope_key: &str, request: &FlowControlAdmissionRequest) -> String {
        if matches!(
            &request.directive,
            FlowControlDirective::Concurrency { scope, .. } if scope == "external_invocation"
        ) && let Some(invocation_id) = request.idempotency_key.as_deref()
        {
            return digest_hex(
                Sha256::digest(
                    format!(
                        "{scope_key}\0{}\0external_invocation\0{invocation_id}",
                        request.execution.canonical()
                    )
                    .as_bytes(),
                )
                .as_ref(),
            );
        }
        Self::lease_id(scope_key, &request.execution)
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

    async fn update<F>(
        &self,
        context: &NodeContext,
        request: &FlowControlAdmissionRequest,
        mut update: F,
    ) -> Result<FlowControlAdmission, CoreError>
    where
        F: FnMut(&mut FlowControlRecord) -> Result<FlowControlAdmission, CoreError>,
    {
        request.validate()?;
        let scope = Self::state_scope(request);
        let key = Self::state_key(request)?;
        for _ in 0..MAX_CAS_ATTEMPTS {
            let current = self.state.get(context, &scope, &key).await?;
            let mut record = current
                .as_ref()
                .map(|entry| FlowControlRecord::deserialize(&entry.value))
                .transpose()
                .map_err(|_error| CoreError::Store {
                    reason: format!("invalid flow-control record: {error}", error = "<redacted>"),
                })?
                .unwrap_or_default();
            let admission = update(&mut record)?;
            let value = serde_json::to_value(&record).map_err(|_error| CoreError::Store {
                reason: format!("flow-control record: {error}", error = "<redacted>"),
            })?;
            let mutation = StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value,
                    expected_revision: Some(current.as_ref().map_or(0, |entry| entry.revision)),
                }],
                fencing_token: None,
            };
            match self.state.apply_touched(context, mutation).await {
                Ok(_) => return Ok(admission),
                Err(error) if is_conflict(&error) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(CoreError::ExecutionConflict)
    }

    fn grant(
        scope_key: &str,
        execution: &ExecutionRef,
        release_on_terminal: bool,
        previous: Option<ExecutionRef>,
        payload: Option<Value>,
        idempotency_key: Option<String>,
    ) -> FlowControlAdmission {
        Self::grant_with_lease_id(
            Self::lease_id(scope_key, execution),
            scope_key,
            execution,
            release_on_terminal,
            previous,
            payload,
            idempotency_key,
        )
    }

    fn grant_with_lease_id(
        lease_id: String,
        scope_key: &str,
        execution: &ExecutionRef,
        release_on_terminal: bool,
        previous: Option<ExecutionRef>,
        payload: Option<Value>,
        idempotency_key: Option<String>,
    ) -> FlowControlAdmission {
        FlowControlAdmission::Granted {
            lease: FlowControlLease {
                lease_id,
                execution: execution.clone(),
                scope_key: scope_key.into(),
                release_on_terminal,
                previous: previous.clone(),
                idempotency_key,
            },
            replaced: previous,
            payload,
        }
    }

    async fn mutate_lease<F>(
        &self,
        context: &NodeContext,
        lease: &FlowControlLease,
        mut update: F,
    ) -> Result<(), CoreError>
    where
        F: FnMut(&mut FlowControlRecord),
    {
        let scope = StateScope::Namespace(NamespaceStateScope {
            namespace: context.execution.namespace.clone(),
            environment: context.execution.environment.clone(),
            name: STATE_NAMESPACE.into(),
        });
        let key = StateKey::extension(
            STATE_NAMESPACE,
            digest_hex(sha256(&lease.scope_key).as_ref()),
        )?;
        for _ in 0..MAX_CAS_ATTEMPTS {
            let current = self.state.get(context, &scope, &key).await?;
            let Some(current) = current else {
                return Ok(());
            };
            let mut record: FlowControlRecord = FlowControlRecord::deserialize(&current.value)
                .map_err(|_error| CoreError::Store {
                    reason: format!("invalid flow-control record: {error}", error = "<redacted>"),
                })?;
            update(&mut record);
            let mutation = StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value: serde_json::to_value(record).map_err(|error| CoreError::Store {
                        reason: error.to_string(),
                    })?,
                    expected_revision: Some(current.revision),
                }],
                fencing_token: None,
            };
            match self.state.apply_touched(context, mutation).await {
                Ok(_) => return Ok(()),
                Err(error) if is_conflict(&error) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(CoreError::ExecutionConflict)
    }
}

#[async_trait]
impl FlowControlStorePort for StateBackedFlowControlStore {
    async fn admit(
        &self,
        context: &NodeContext,
        request: FlowControlAdmissionRequest,
    ) -> Result<FlowControlAdmission, CoreError> {
        let scope_key = Self::scope_key(&request);
        self.update(context, &request, |record| {
            let lease_id = Self::lease_id(&scope_key, &request.execution);
            match &request.directive {
                FlowControlDirective::Concurrency { limit, .. } => {
                    let lease_id = Self::request_lease_id(&scope_key, &request);
                    if let Some(existing) = record.leases.get(&lease_id) {
                        return Ok(Self::grant_with_lease_id(
                            lease_id.clone(),
                            &scope_key,
                            existing,
                            true,
                            None,
                            None,
                            request.idempotency_key.clone(),
                        ));
                    }
                    if record.leases.len() >= *limit as usize {
                        return Ok(FlowControlAdmission::Rejected {
                            reason: "concurrency limit reached".into(),
                            retry_at: None,
                        });
                    }
                    record
                        .leases
                        .insert(lease_id.clone(), request.execution.clone());
                    Ok(Self::grant_with_lease_id(
                        lease_id.clone(),
                        &scope_key,
                        &request.execution,
                        true,
                        None,
                        None,
                        request.idempotency_key.clone(),
                    ))
                }
                FlowControlDirective::Throttle {
                    limit,
                    period_ms,
                    burst,
                } => {
                    let window = record.window.get_or_insert_with(Default::default);
                    let period = duration_ms(*period_ms)?;
                    let start = window_start(request.now, *period_ms)?;
                    if window.start != start {
                        *window = WindowRecord {
                            start,
                            count: 0,
                            grants: BTreeMap::new(),
                        };
                    }
                    if window.grants.contains_key(&lease_id) {
                        return Ok(Self::grant(
                            &scope_key,
                            &request.execution,
                            false,
                            None,
                            None,
                            request.idempotency_key.clone(),
                        ));
                    }
                    let capacity = (*limit as u64).saturating_add(*burst as u64);
                    if window.count >= capacity {
                        return Ok(FlowControlAdmission::Rejected {
                            reason: "throttle window exhausted".into(),
                            retry_at: Some(start + period),
                        });
                    }
                    window.count += 1;
                    window.grants.insert(lease_id, request.now);
                    Ok(Self::grant(
                        &scope_key,
                        &request.execution,
                        false,
                        None,
                        None,
                        request.idempotency_key.clone(),
                    ))
                }
                FlowControlDirective::RateLimit { limit, period_ms } => {
                    let window = record.window.get_or_insert_with(Default::default);
                    let period = duration_ms(*period_ms)?;
                    let start = window_start(request.now, *period_ms)?;
                    if window.start != start {
                        *window = WindowRecord {
                            start,
                            count: 0,
                            grants: BTreeMap::new(),
                        };
                    }
                    if window.grants.contains_key(&lease_id) {
                        return Ok(Self::grant(
                            &scope_key,
                            &request.execution,
                            false,
                            None,
                            None,
                            request.idempotency_key.clone(),
                        ));
                    }
                    if window.count >= *limit as u64 {
                        return Ok(FlowControlAdmission::Rejected {
                            reason: "rate-limit window exhausted".into(),
                            retry_at: Some(start + period),
                        });
                    }
                    window.count += 1;
                    window.grants.insert(lease_id, request.now);
                    Ok(Self::grant(
                        &scope_key,
                        &request.execution,
                        false,
                        None,
                        None,
                        request.idempotency_key.clone(),
                    ))
                }
                FlowControlDirective::Singleton { mode } => {
                    if let Some(existing) = record.leases.get(&lease_id) {
                        return Ok(Self::grant(
                            &scope_key,
                            existing,
                            true,
                            None,
                            None,
                            request.idempotency_key.clone(),
                        ));
                    }
                    let previous = record.leases.values().next().cloned();
                    if previous.is_some() && matches!(mode, FlowControlSingletonMode::Skip) {
                        return Ok(FlowControlAdmission::Skipped);
                    }
                    if let Some(previous) = &previous {
                        record.leases.retain(|_, value| value != previous);
                    }
                    record.leases.insert(lease_id, request.execution.clone());
                    Ok(Self::grant(
                        &scope_key,
                        &request.execution,
                        true,
                        previous,
                        None,
                        request.idempotency_key.clone(),
                    ))
                }
                FlowControlDirective::Debounce {
                    period_ms,
                    timeout_ms,
                } => {
                    let payload =
                        request
                            .payload
                            .clone()
                            .ok_or_else(|| CoreError::InvalidCommand {
                                reason: "flow-control debounce payload is missing".into(),
                            })?;
                    let due_at = request
                        .now
                        .checked_add_signed(duration_ms((*period_ms).min(*timeout_ms))?)
                        .ok_or_else(|| CoreError::InvalidCommand {
                            reason: "debounce timestamp overflow".into(),
                        })?;
                    let token = record
                        .debounce
                        .as_ref()
                        .map(|pending| pending.token.clone())
                        .unwrap_or_else(|| {
                            digest_hex(Sha256::digest(scope_key.as_bytes()).as_ref())
                        });
                    let first_at = record
                        .debounce
                        .as_ref()
                        .map_or(request.now, |pending| pending.first_at);
                    let timeout_at = first_at
                        .checked_add_signed(duration_ms(*timeout_ms)?)
                        .ok_or_else(|| CoreError::InvalidCommand {
                            reason: "debounce timestamp overflow".into(),
                        })?;
                    record.debounce = Some(DebounceRecord {
                        token: token.clone(),
                        first_at,
                        due_at: due_at.min(timeout_at),
                        execution: request.execution.clone(),
                        payload: payload.clone(),
                        scope_key: scope_key.clone(),
                        idempotency_key: request.idempotency_key.clone(),
                    });
                    Ok(FlowControlAdmission::Deferred {
                        token,
                        due_at: due_at.min(timeout_at),
                        payload,
                        execution: Some(request.execution.clone()),
                    })
                }
            }
        })
        .await
    }

    async fn release(
        &self,
        context: &NodeContext,
        lease: FlowControlLease,
    ) -> Result<(), CoreError> {
        if !lease.release_on_terminal {
            return Ok(());
        }
        self.mutate_lease(context, &lease, |record| {
            let id = lease.lease_id.clone();
            record.leases.remove(&id);
            let confirmed = record.confirmed.remove(&id);
            if !confirmed && let Some(previous) = &lease.previous {
                let previous_id = Self::lease_id(&lease.scope_key, previous);
                record.leases.insert(previous_id, previous.clone());
            }
        })
        .await
    }

    async fn confirm(
        &self,
        context: &NodeContext,
        lease: FlowControlLease,
    ) -> Result<(), CoreError> {
        self.mutate_lease(context, &lease, |record| {
            let id = lease.lease_id.clone();
            if record.leases.contains_key(&id) {
                record.confirmed.insert(id);
            }
        })
        .await
    }

    async fn release_execution(
        &self,
        context: &NodeContext,
        execution: ExecutionRef,
    ) -> Result<(), CoreError> {
        let scope = StateScope::Namespace(NamespaceStateScope {
            namespace: context.execution.namespace.clone(),
            environment: context.execution.environment.clone(),
            name: STATE_NAMESPACE.into(),
        });
        let mut cursor = None;
        loop {
            let page = self
                .state
                .list_keys(context, &scope, cursor.as_ref(), 128)
                .await?;
            let entries = self.state.get_many(context, &scope, &page.keys).await?;
            for key in &page.keys {
                let Some(current) = entries.get(key) else {
                    continue;
                };
                let mut record: FlowControlRecord = FlowControlRecord::deserialize(&current.value)
                    .map_err(|_error| CoreError::Store {
                        reason: format!(
                            "invalid flow-control record: {error}",
                            error = "<redacted>"
                        ),
                    })?;
                let before = record.leases.len();
                record.leases.retain(|_, value| value != &execution);
                record.confirmed.retain(|id| record.leases.contains_key(id));
                if record.leases.len() == before {
                    continue;
                }
                let mutation = StateMutation {
                    scope: scope.clone(),
                    operations: vec![StateOperation::Set {
                        key: key.clone(),
                        value: serde_json::to_value(record).map_err(|error| CoreError::Store {
                            reason: error.to_string(),
                        })?,
                        expected_revision: Some(current.revision),
                    }],
                    fencing_token: None,
                };
                if let Err(error) = self.state.apply_touched(context, mutation).await
                    && !is_conflict(&error)
                {
                    return Err(error);
                }
            }
            let Some(next) = page.next else {
                return Ok(());
            };
            cursor = Some(next);
        }
    }

    async fn admit_tenant_execution(
        &self,
        context: &NodeContext,
        organization: &str,
        execution: &ExecutionRef,
        defaults: &TenantQuotaLimits,
        now: DateTime<Utc>,
    ) -> Result<Option<TenantQuotaExceeded>, CoreError> {
        self.admit_tenant_execution_state(context, organization, execution, defaults, now)
            .await
    }

    async fn release_tenant_execution(
        &self,
        context: &NodeContext,
        organization: &str,
        execution: &ExecutionRef,
        succeeded: bool,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        self.release_tenant_execution_state(context, organization, execution, succeeded, now)
            .await
    }

    async fn abort_tenant_execution(
        &self,
        context: &NodeContext,
        organization: &str,
        execution: &ExecutionRef,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        self.abort_tenant_execution_state(context, organization, execution, now)
            .await
    }

    async fn admit_tenant_activation(
        &self,
        context: &NodeContext,
        organization: &str,
        execution: &ExecutionRef,
        activation_id: &str,
        defaults: &TenantQuotaLimits,
        now: DateTime<Utc>,
    ) -> Result<Option<TenantQuotaExceeded>, CoreError> {
        validate_activation_id(activation_id)?;
        self.admit_tenant_activation_state(
            context,
            organization,
            execution,
            activation_id,
            defaults,
            now,
        )
        .await
    }

    async fn release_tenant_activation(
        &self,
        context: &NodeContext,
        organization: &str,
        execution: &ExecutionRef,
        activation_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        validate_activation_id(activation_id)?;
        self.release_tenant_activation_state(context, organization, execution, activation_id, now)
            .await
    }

    async fn configure_tenant_quota(
        &self,
        context: &NodeContext,
        organization: &str,
        expected_revision: u64,
        limits: &TenantQuotaLimits,
    ) -> Result<u64, CoreError> {
        self.configure_tenant_quota_state(context, organization, expected_revision, limits)
            .await
    }

    async fn load_tenant_quota(
        &self,
        context: &NodeContext,
        organization: &str,
        defaults: &TenantQuotaLimits,
    ) -> Result<TenantQuotaSnapshot, CoreError> {
        let (revision, limits) = self
            .load_tenant_quota_limits(context, organization, defaults)
            .await?;
        Ok(TenantQuotaSnapshot { revision, limits })
    }

    async fn remove_tenant_quota_and_usage(
        &self,
        context: &NodeContext,
        organization: &str,
    ) -> Result<(), CoreError> {
        self.remove_tenant_state(context, organization).await
    }

    async fn get_tenant_usage(
        &self,
        context: &NodeContext,
        organization: &str,
        window: TenantUsageWindow,
        defaults: &TenantQuotaLimits,
        now: DateTime<Utc>,
    ) -> Result<TenantUsageSnapshot, CoreError> {
        self.tenant_usage_snapshot(context, organization, window, defaults, now)
            .await
    }

    async fn flush_debounce(
        &self,
        context: &NodeContext,
        token: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<FlowControlAdmission>, CoreError> {
        let scope = StateScope::Namespace(NamespaceStateScope {
            namespace: context.execution.namespace.clone(),
            environment: context.execution.environment.clone(),
            name: STATE_NAMESPACE.into(),
        });
        let mut cursor = None;
        loop {
            let page = self
                .state
                .list_keys(context, &scope, cursor.as_ref(), 128)
                .await?;
            let entries = self.state.get_many(context, &scope, &page.keys).await?;
            for key in &page.keys {
                let Some(current) = entries.get(key) else {
                    continue;
                };
                let mut record: FlowControlRecord = FlowControlRecord::deserialize(&current.value)
                    .map_err(|_error| CoreError::Store {
                        reason: format!(
                            "invalid flow-control record: {error}",
                            error = "<redacted>"
                        ),
                    })?;
                let Some(pending) = record.debounce.clone() else {
                    continue;
                };
                if pending.token != token {
                    continue;
                }
                if pending.due_at > now {
                    return Ok(Some(FlowControlAdmission::Deferred {
                        token: pending.token,
                        due_at: pending.due_at,
                        payload: pending.payload,
                        execution: Some(pending.execution),
                    }));
                }
                record.debounce = None;
                let lease = FlowControlLease {
                    lease_id: Self::lease_id(&pending.scope_key, &pending.execution),
                    execution: pending.execution,
                    scope_key: pending.scope_key,
                    release_on_terminal: false,
                    previous: None,
                    idempotency_key: pending.idempotency_key,
                };
                let admission = FlowControlAdmission::Granted {
                    lease,
                    replaced: None,
                    payload: Some(pending.payload),
                };
                let mutation = StateMutation {
                    scope: scope.clone(),
                    operations: vec![StateOperation::Set {
                        key: key.clone(),
                        value: serde_json::to_value(record).map_err(|error| CoreError::Store {
                            reason: error.to_string(),
                        })?,
                        expected_revision: Some(current.revision),
                    }],
                    fencing_token: None,
                };
                match self.state.apply_touched(context, mutation).await {
                    Ok(_) => return Ok(Some(admission)),
                    Err(error) if is_conflict(&error) => continue,
                    Err(error) => return Err(error),
                }
            }
            let Some(next) = page.next else {
                return Ok(None);
            };
            cursor = Some(next);
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct FlowControlRecord {
    #[serde(default)]
    leases: BTreeMap<String, ExecutionRef>,
    #[serde(default)]
    confirmed: CollectionsBTreeSet<String>,
    #[serde(default)]
    window: Option<WindowRecord>,
    #[serde(default)]
    debounce: Option<DebounceRecord>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct WindowRecord {
    #[serde(default)]
    start: DateTime<Utc>,
    #[serde(default)]
    count: u64,
    #[serde(default)]
    grants: BTreeMap<String, DateTime<Utc>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct DebounceRecord {
    token: String,
    first_at: DateTime<Utc>,
    due_at: DateTime<Utc>,
    execution: ExecutionRef,
    payload: Value,
    scope_key: String,
    idempotency_key: Option<String>,
}

fn is_conflict(error: &CoreError) -> bool {
    matches!(
        error,
        CoreError::ExecutionConflict | CoreError::StateConflict { .. }
    )
}

fn validate_organization(organization: &str) -> Result<(), CoreError> {
    if organization.trim().is_empty()
        || organization.len() > 256
        || organization.chars().any(char::is_control)
    {
        return Err(CoreError::InvalidCommand {
            reason: "tenant quota organization is invalid".into(),
        });
    }
    Ok(())
}

fn validate_activation_id(activation_id: &str) -> Result<(), CoreError> {
    if activation_id.trim().is_empty()
        || activation_id.len() > 256
        || activation_id.chars().any(char::is_control)
    {
        return Err(CoreError::InvalidCommand {
            reason: "tenant activation identity is invalid".into(),
        });
    }
    Ok(())
}

fn duration_ms(value: u64) -> Result<Duration, CoreError> {
    let value = i64::try_from(value).map_err(|_| CoreError::InvalidCommand {
        reason: "flow-control period is too large".into(),
    })?;
    Duration::try_milliseconds(value).ok_or_else(|| CoreError::InvalidCommand {
        reason: "flow-control period is too large".into(),
    })
}

fn window_start(now: DateTime<Utc>, period_ms: u64) -> Result<DateTime<Utc>, CoreError> {
    let period = i64::try_from(period_ms).map_err(|_| CoreError::InvalidCommand {
        reason: "flow-control period is too large".into(),
    })?;
    let millis = now.timestamp_millis().div_euclid(period) * period;
    DateTime::<Utc>::from_timestamp_millis(millis).ok_or_else(|| CoreError::InvalidCommand {
        reason: "flow-control window timestamp is invalid".into(),
    })
}

fn sha256(value: &str) -> [u8; 32] {
    Sha256::digest(value.as_bytes()).into()
}

fn digest_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use crate::adapters::flow_control::tenant::{
        TenantActivationRecord, TenantQuotaRecord, legacy_tenant_activation_key,
        tenant_activation_key,
    };
    use crate::adapters::flow_control::{StateBackedFlowControlStore, TenantCasBackoff};
    use crate::contracts::ports::{
        FlowControlAdmission, FlowControlAdmissionRequest, FlowControlDirective, FlowControlLease,
        FlowControlSingletonMode, FlowControlStorePort, StateStorePort,
    };
    use crate::domain::context::{ExecutionContext, ExecutionRef, NodeContext};
    use crate::domain::error::CoreError;
    use crate::domain::runtime::{TenantQuotaLimits, TenantUsageWindow};
    use crate::domain::state::{
        HydratedState, StateCommit, StateEntry, StateHydration, StateKey, StateKeyPage,
        StateLookup, StateMutation, StateOperation, StateScope,
    };
    use async_trait::async_trait;
    use chrono::{DateTime, Duration, TimeZone, Utc};
    use serde_json::{Value, json};
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::Duration as StdDuration;
    use tokio::sync::Barrier;
    use tokio::time::Instant;

    #[derive(Default)]
    struct SharedState {
        entries: Mutex<BTreeMap<(StateScope, StateKey), StateEntry>>,
        get_calls: AtomicUsize,
        get_many_calls: AtomicUsize,
        list_keys_calls: AtomicUsize,
        forced_conflicts: AtomicUsize,
    }

    impl SharedState {
        fn reset_scan_counts(&self) {
            self.get_calls.store(0, Ordering::Relaxed);
            self.get_many_calls.store(0, Ordering::Relaxed);
            self.list_keys_calls.store(0, Ordering::Relaxed);
        }
    }

    fn execution(index: usize) -> ExecutionRef {
        ExecutionRef::new(format!("execution-{index}"), "run").expect("execution")
    }

    #[test]
    fn tenant_activation_state_keys_are_postgres_safe_and_unambiguous() {
        let first = ExecutionRef::new("execution:a", "run").expect("first execution");
        let second = ExecutionRef::new("execution", "a:run").expect("second execution");

        let first_key = tenant_activation_key(&first, "node:1");
        let second_key = tenant_activation_key(&second, "node:1");

        assert!(!first_key.contains('\0'));
        assert_ne!(first_key, second_key);
        assert!(
            serde_json::to_value(BTreeMap::from([(first_key, 1)]))
                .expect("activation key serializes for PostgreSQL JSONB")
                .is_object()
        );
    }

    fn context(execution: &ExecutionRef) -> NodeContext {
        let mut metadata = ExecutionContext {
            namespace: "tenant".into(),
            environment: "production".into(),
            workflow_id: "orders".into(),
            ..Default::default()
        };
        metadata.execution = execution.clone();
        NodeContext::new().with_execution(execution, "invocation", &metadata)
    }

    fn request(
        execution: ExecutionRef,
        directive: FlowControlDirective,
        key: Option<&str>,
        now: DateTime<Utc>,
        payload: Option<Value>,
        idempotency_key: Option<&str>,
    ) -> FlowControlAdmissionRequest {
        FlowControlAdmissionRequest {
            namespace: "tenant".into(),
            environment: "production".into(),
            workflow_id: "orders".into(),
            directive,
            key: key.map(str::to_owned),
            execution,
            now,
            payload,
            idempotency_key: idempotency_key.map(str::to_owned),
        }
    }

    #[async_trait]
    impl StateStorePort for SharedState {
        async fn load_state(
            &self,
            _context: &NodeContext,
            scope: &StateScope,
            hydration: StateHydration,
        ) -> Result<HydratedState, CoreError> {
            let entries = self.entries.lock().expect("state lock");
            let selected = entries
                .iter()
                .filter(|((entry_scope, _), _)| entry_scope == scope)
                .map(|((_, key), value)| (key.clone(), value.clone()))
                .collect::<BTreeMap<_, _>>();
            let known_keys = selected.keys().cloned().collect::<BTreeSet<_>>();
            let values = if matches!(hydration, StateHydration::KeysOnly) {
                BTreeMap::new()
            } else {
                selected
            };
            let revision = values
                .values()
                .map(|entry| entry.revision)
                .max()
                .unwrap_or_default();
            HydratedState::from_parts(values, known_keys, false, false, revision)
        }

        async fn fetch(
            &self,
            _context: &NodeContext,
            scope: &StateScope,
            key: &StateKey,
            revision: i64,
        ) -> Result<StateLookup, CoreError> {
            Ok(self
                .entries
                .lock()
                .expect("state lock")
                .get(&(scope.clone(), key.clone()))
                .filter(|entry| entry.revision == revision)
                .cloned())
        }

        async fn get(
            &self,
            _context: &NodeContext,
            scope: &StateScope,
            key: &StateKey,
        ) -> Result<StateLookup, CoreError> {
            self.get_calls.fetch_add(1, Ordering::Relaxed);
            Ok(self
                .entries
                .lock()
                .expect("state lock")
                .get(&(scope.clone(), key.clone()))
                .cloned())
        }

        async fn get_many(
            &self,
            _context: &NodeContext,
            scope: &StateScope,
            keys: &[StateKey],
        ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
            self.get_many_calls.fetch_add(1, Ordering::Relaxed);
            let entries = self.entries.lock().expect("state lock");
            let mut result = BTreeMap::new();
            for key in keys {
                if let Some(entry) = entries.get(&(scope.clone(), key.clone())) {
                    result.insert(key.clone(), entry.clone());
                }
            }
            Ok(result)
        }

        async fn list_keys(
            &self,
            _context: &NodeContext,
            scope: &StateScope,
            after: Option<&StateKey>,
            limit: usize,
        ) -> Result<StateKeyPage, CoreError> {
            self.list_keys_calls.fetch_add(1, Ordering::Relaxed);
            let keys = self
                .entries
                .lock()
                .expect("state lock")
                .keys()
                .filter(|(entry_scope, key)| {
                    entry_scope == scope && after.is_none_or(|value| key > value)
                })
                .map(|(_, key)| key.clone())
                .take(limit)
                .collect::<Vec<_>>();
            Ok(StateKeyPage {
                next: (keys.len() == limit)
                    .then(|| keys.last().cloned())
                    .flatten(),
                keys,
            })
        }

        async fn apply(
            &self,
            _context: &NodeContext,
            mutation: StateMutation,
        ) -> Result<StateCommit, CoreError> {
            mutation.validate()?;
            if self
                .forced_conflicts
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok()
            {
                return Err(CoreError::ExecutionConflict);
            }
            let mut entries = self.entries.lock().expect("state lock");
            for operation in mutation.operations {
                match operation {
                    StateOperation::Set {
                        key,
                        value,
                        expected_revision,
                    } => {
                        let current_revision = entries
                            .get(&(mutation.scope.clone(), key.clone()))
                            .map_or(0, |entry| entry.revision);
                        if expected_revision.is_some_and(|expected| expected != current_revision) {
                            return Err(CoreError::ExecutionConflict);
                        }
                        entries.insert(
                            (mutation.scope.clone(), key),
                            StateEntry {
                                value,
                                revision: current_revision + 1,
                                updated_at: Utc::now(),
                            },
                        );
                    }
                    StateOperation::Clear {
                        key,
                        expected_revision,
                    } => {
                        let current_revision = entries
                            .get(&(mutation.scope.clone(), key.clone()))
                            .map_or(0, |entry| entry.revision);
                        if expected_revision.is_some_and(|expected| expected != current_revision) {
                            return Err(CoreError::ExecutionConflict);
                        }
                        entries.remove(&(mutation.scope.clone(), key));
                    }
                    StateOperation::Patch { .. } | StateOperation::ClearAll { .. } => {
                        return Err(CoreError::InvalidCommand {
                            reason: "test state store only supports set and clear".into(),
                        });
                    }
                }
            }
            let committed = entries
                .iter()
                .filter(|((scope, _), _)| scope == &mutation.scope)
                .map(|((_, key), entry)| (key.clone(), entry.clone()))
                .collect::<BTreeMap<_, _>>();
            Ok(StateCommit {
                scope: mutation.scope,
                revision: committed
                    .values()
                    .map(|entry| entry.revision)
                    .max()
                    .unwrap_or_default(),
                entries: committed,
            })
        }
    }

    #[test]
    fn tenant_cas_backoff_delays_stay_within_bounds() {
        // Arrange
        let mut backoff = TenantCasBackoff::new();

        // Act
        let delays = (0..64)
            .map(|attempt| backoff.next_delay(attempt))
            .collect::<Vec<_>>();

        // Assert
        assert!(delays.iter().all(|delay| {
            *delay >= StdDuration::from_micros(500) && *delay <= StdDuration::from_millis(5)
        }));
    }

    #[tokio::test(start_paused = true)]
    async fn tenant_record_updates_back_off_between_conflicts_until_they_commit() {
        // Arrange
        let state = Arc::new(SharedState::default());
        state.forced_conflicts.store(15, Ordering::Relaxed);
        let store = StateBackedFlowControlStore::new(state.clone());
        let execution = execution(80);
        let now = DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp");
        let started = Instant::now();

        // Act
        let admission = store
            .admit_tenant_execution(
                &context(&execution),
                "org-a",
                &execution,
                &TenantQuotaLimits::default(),
                now,
            )
            .await;

        // Assert
        assert!(matches!(admission, Ok(None)));
        assert_eq!(state.forced_conflicts.load(Ordering::Relaxed), 0);
        assert!(started.elapsed() >= StdDuration::from_millis(4));
        assert!(started.elapsed() <= StdDuration::from_millis(40));
    }

    #[tokio::test(start_paused = true)]
    async fn brief_tenant_record_conflicts_retry_without_delay() {
        // Arrange
        let state = Arc::new(SharedState::default());
        state.forced_conflicts.store(7, Ordering::Relaxed);
        let store = StateBackedFlowControlStore::new(state.clone());
        let execution = execution(82);
        let now = DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp");
        let started = Instant::now();

        // Act
        let admission = store
            .admit_tenant_execution(
                &context(&execution),
                "org-a",
                &execution,
                &TenantQuotaLimits::default(),
                now,
            )
            .await;

        // Assert
        assert!(matches!(admission, Ok(None)));
        assert_eq!(started.elapsed(), StdDuration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn tenant_record_updates_report_a_conflict_after_the_attempt_bound() {
        // Arrange
        let state = Arc::new(SharedState::default());
        state.forced_conflicts.store(16, Ordering::Relaxed);
        let store = StateBackedFlowControlStore::new(state);
        let execution = execution(81);
        let now = DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp");

        // Act
        let admission = store
            .admit_tenant_execution(
                &context(&execution),
                "org-a",
                &execution,
                &TenantQuotaLimits::default(),
                now,
            )
            .await;

        // Assert
        assert!(matches!(admission, Err(CoreError::ExecutionConflict)));
    }

    #[tokio::test]
    async fn concurrent_workers_never_exceed_the_shared_concurrency_limit() {
        let state = Arc::new(SharedState::default());
        let first = StateBackedFlowControlStore::new(state.clone());
        let second = StateBackedFlowControlStore::new(state);
        let barrier = Arc::new(Barrier::new(20));
        let now = DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp");
        let mut tasks = Vec::new();

        for index in 0..20 {
            let barrier = barrier.clone();
            let store = if index % 2 == 0 {
                first.clone()
            } else {
                second.clone()
            };
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                store
                    .admit(
                        &context(&execution(index)),
                        request(
                            execution(index),
                            FlowControlDirective::Concurrency {
                                limit: 10,
                                scope: "trigger:orders".into(),
                            },
                            Some("customer-1"),
                            now,
                            None,
                            None,
                        ),
                    )
                    .await
                    .expect("admission")
            }));
        }

        let mut granted = 0;
        for task in tasks {
            if matches!(
                task.await.expect("worker"),
                FlowControlAdmission::Granted { .. }
            ) {
                granted += 1;
            }
        }

        assert_eq!(granted, 10);
    }

    #[tokio::test]
    async fn tenant_execution_quotas_are_revisioned_and_isolated_by_organization() {
        let state = Arc::new(SharedState::default());
        let store = StateBackedFlowControlStore::new(state);
        let context = context(&execution(70));
        let defaults = TenantQuotaLimits::default();
        let limits = TenantQuotaLimits {
            max_concurrent_executions: Some(1),
            ..TenantQuotaLimits::default()
        };
        let now = DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp");

        let revision = store
            .configure_tenant_quota(&context, "org-a", 0, &limits)
            .await
            .expect("configure quota");
        let loaded = store
            .load_tenant_quota(&context, "org-a", &defaults)
            .await
            .expect("load configured quota");
        let other_organization = store
            .load_tenant_quota(&context, "org-b", &defaults)
            .await
            .expect("load other organization defaults");
        let first = execution(71);
        let second = execution(72);
        let other = execution(73);

        assert_eq!(revision, 1);
        assert_eq!(loaded.revision, 1);
        assert_eq!(loaded.limits, limits);
        assert_eq!(other_organization.limits, defaults);
        assert!(
            store
                .admit_tenant_execution(&context, "org-a", &first, &defaults, now)
                .await
                .expect("first tenant execution")
                .is_none()
        );
        assert_eq!(
            store
                .admit_tenant_execution(&context, "org-a", &second, &defaults, now)
                .await
                .expect("quota denial")
                .expect("concurrency limit")
                .quota
                .name(),
            "maxConcurrentExecutions"
        );
        assert!(
            store
                .admit_tenant_execution(&context, "org-b", &other, &defaults, now)
                .await
                .expect("other organization admission")
                .is_none()
        );
    }

    #[tokio::test]
    async fn tenant_start_rate_and_activation_quotas_enforce_window_and_leases() {
        let state = Arc::new(SharedState::default());
        let store = StateBackedFlowControlStore::new(state);
        let context = context(&execution(80));
        let defaults = TenantQuotaLimits::default();
        let limits = TenantQuotaLimits {
            max_starts_per_minute: Some(1),
            max_concurrent_activations: Some(1),
            ..TenantQuotaLimits::default()
        };
        let first_time = DateTime::<Utc>::from_timestamp_millis(59_000).expect("first minute");
        let next_minute = DateTime::<Utc>::from_timestamp_millis(61_000).expect("next minute");
        let first = execution(81);
        let second = execution(82);
        let activation = store
            .configure_tenant_quota(&context, "org-a", 0, &limits)
            .await
            .expect("configure quota");
        assert_eq!(activation, 1);
        assert!(
            store
                .admit_tenant_execution(&context, "org-a", &first, &defaults, first_time)
                .await
                .expect("first start")
                .is_none()
        );
        assert_eq!(
            store
                .admit_tenant_execution(&context, "org-a", &second, &defaults, first_time)
                .await
                .expect("start rate denial")
                .expect("start rate quota")
                .quota
                .name(),
            "maxStartsPerMinute"
        );
        assert!(
            store
                .admit_tenant_activation(&context, "org-a", &first, "node-1", &defaults, first_time)
                .await
                .expect("first activation")
                .is_none()
        );
        assert_eq!(
            store
                .admit_tenant_activation(
                    &context, "org-a", &second, "node-2", &defaults, first_time
                )
                .await
                .expect("activation denial")
                .expect("activation quota")
                .quota
                .name(),
            "maxConcurrentActivations"
        );
        store
            .release_tenant_activation(&context, "org-a", &first, "node-1", first_time)
            .await
            .expect("release activation");
        assert!(
            store
                .admit_tenant_activation(
                    &context, "org-a", &second, "node-2", &defaults, first_time
                )
                .await
                .expect("activation after release")
                .is_none()
        );

        store
            .abort_tenant_execution(&context, "org-a", &first, next_minute)
            .await
            .expect("abort previous-window reservation");
        assert!(
            store
                .admit_tenant_execution(&context, "org-a", &second, &defaults, next_minute)
                .await
                .expect("first start in next minute")
                .is_none()
        );
        let third = execution(83);
        assert_eq!(
            store
                .admit_tenant_execution(
                    &context,
                    "org-a",
                    &third,
                    &defaults,
                    next_minute + Duration::seconds(1),
                )
                .await
                .expect("new-minute rate denial")
                .expect("new-minute quota")
                .quota
                .name(),
            "maxStartsPerMinute"
        );
    }

    #[tokio::test]
    async fn tenant_activation_release_recognizes_legacy_persisted_keys_after_migration() {
        let state = Arc::new(SharedState::default());
        let store = StateBackedFlowControlStore::new(state.clone());
        let execution = execution(84);
        let context = context(&execution);
        let started_at = DateTime::<Utc>::from_timestamp(1_700_000_000, 0).expect("start time");
        let finished_at = started_at + Duration::seconds(1);
        let activation_id = "node-legacy";
        let organization = "org-a";
        let scope = StateBackedFlowControlStore::tenant_state_scope(organization);
        let key =
            StateBackedFlowControlStore::tenant_state_key(organization).expect("tenant state key");
        let legacy_key = legacy_tenant_activation_key(&execution, activation_id);
        let record = TenantQuotaRecord {
            activations: BTreeMap::from([(
                legacy_key,
                TenantActivationRecord {
                    execution: execution.clone(),
                    started_at,
                },
            )]),
            ..TenantQuotaRecord::default()
        };
        state
            .apply(
                &context,
                StateMutation {
                    scope: scope.clone(),
                    operations: vec![StateOperation::Set {
                        key: key.clone(),
                        value: serde_json::to_value(record).expect("tenant quota JSON"),
                        expected_revision: Some(0),
                    }],
                    fencing_token: None,
                },
            )
            .await
            .expect("seed legacy activation record");

        assert!(
            store
                .admit_tenant_activation(
                    &context,
                    organization,
                    &execution,
                    activation_id,
                    &TenantQuotaLimits::default(),
                    started_at,
                )
                .await
                .expect("existing activation remains idempotent")
                .is_none()
        );
        store
            .release_tenant_activation(
                &context,
                organization,
                &execution,
                activation_id,
                finished_at,
            )
            .await
            .expect("release legacy activation");

        let legacy_entry = state
            .get(&context, &scope, &key)
            .await
            .expect("load the single-entry tenant record");
        let usage = store
            .get_tenant_usage(
                &context,
                organization,
                TenantUsageWindow::Hour,
                &TenantQuotaLimits::default(),
                finished_at + Duration::hours(1),
            )
            .await
            .expect("usage after the legacy activation is released");
        assert!(legacy_entry.is_none());
        assert_eq!(usage.activation_seconds, 1.0);
        assert_eq!(usage.quotas.max_concurrent_activations, None);
    }

    #[tokio::test]
    async fn tenant_usage_sums_window_activity_and_current_quota_consumption() {
        let state = Arc::new(SharedState::default());
        let store = StateBackedFlowControlStore::new(state);
        let context = context(&execution(90));
        let limits = TenantQuotaLimits {
            max_concurrent_executions: Some(5),
            max_starts_per_minute: Some(10),
            max_concurrent_activations: Some(3),
        };
        let defaults = TenantQuotaLimits::default();
        let at = |hour, minute, second| {
            Utc.with_ymd_and_hms(2026, 11, 23, hour, minute, second)
                .single()
                .expect("fixture time")
        };
        store
            .configure_tenant_quota(&context, "org-a", 0, &limits)
            .await
            .expect("configure quota");

        let completed = execution(91);
        let running = execution(92);
        let failed = execution(93);
        let long_running = execution(94);
        assert!(
            store
                .admit_tenant_execution(&context, "org-a", &completed, &defaults, at(12, 10, 0))
                .await
                .expect("start completed execution")
                .is_none()
        );
        assert!(
            store
                .admit_tenant_execution(&context, "org-a", &long_running, &defaults, at(12, 40, 0),)
                .await
                .expect("start long-running execution")
                .is_none()
        );
        store
            .admit_tenant_activation(
                &context,
                "org-a",
                &long_running,
                "node-2",
                &defaults,
                at(12, 50, 0),
            )
            .await
            .expect("admit long-running activation");
        store
            .admit_tenant_activation(
                &context,
                "org-a",
                &completed,
                "node-1",
                &defaults,
                at(12, 45, 0),
            )
            .await
            .expect("admit activation");
        store
            .release_tenant_activation(&context, "org-a", &completed, "node-1", at(13, 15, 0))
            .await
            .expect("release activation");
        store
            .release_tenant_execution(&context, "org-a", &completed, true, at(13, 16, 0))
            .await
            .expect("complete execution");
        for (reference, started_at) in [(&running, at(13, 20, 10)), (&failed, at(13, 20, 30))] {
            assert!(
                store
                    .admit_tenant_execution(&context, "org-a", reference, &defaults, started_at,)
                    .await
                    .expect("start execution")
                    .is_none()
            );
        }
        let current_quota_usage = store
            .get_tenant_usage(
                &context,
                "org-a",
                TenantUsageWindow::Hour,
                &defaults,
                at(13, 20, 50),
            )
            .await
            .expect("current quota snapshot");
        assert_eq!(
            current_quota_usage
                .quotas
                .max_starts_per_minute
                .map(|value| value.used),
            Some(2)
        );
        assert_eq!(current_quota_usage.activation_seconds, 1_500.0);
        assert_eq!(
            current_quota_usage
                .quotas
                .max_concurrent_executions
                .map(|value| value.used),
            Some(3)
        );
        assert_eq!(
            current_quota_usage
                .quotas
                .max_concurrent_activations
                .map(|value| value.used),
            Some(1)
        );
        store
            .release_tenant_execution(&context, "org-a", &failed, false, at(13, 40, 0))
            .await
            .expect("fail execution");

        let usage = store
            .get_tenant_usage(
                &context,
                "org-a",
                TenantUsageWindow::Day,
                &defaults,
                at(14, 20, 0),
            )
            .await
            .expect("usage snapshot");

        assert_eq!(usage.executions_started, 4);
        assert_eq!(usage.executions_running, 2);
        assert_eq!(usage.executions_succeeded, 1);
        assert_eq!(usage.executions_failed, 1);
        assert_eq!(usage.activations, 2);
        assert_eq!(usage.activation_seconds, 6_000.0);
        assert_eq!(
            usage
                .quotas
                .max_concurrent_executions
                .map(|value| value.used),
            Some(2)
        );
        assert_eq!(
            usage.quotas.max_starts_per_minute.map(|value| value.used),
            Some(0)
        );
        assert_eq!(
            usage
                .quotas
                .max_concurrent_activations
                .map(|value| value.used),
            Some(1)
        );
    }

    #[tokio::test]
    async fn tenant_offboarding_clears_quota_and_usage_only_after_active_work_drains() {
        let state = Arc::new(SharedState::default());
        let store = StateBackedFlowControlStore::new(state);
        let context = context(&execution(95));
        let organization = "org-offboard";
        let defaults = TenantQuotaLimits::default();
        let limits = TenantQuotaLimits {
            max_concurrent_executions: Some(2),
            max_starts_per_minute: Some(10),
            max_concurrent_activations: Some(3),
        };
        let now = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).expect("timestamp");
        let running = execution(96);
        store
            .configure_tenant_quota(&context, organization, 0, &limits)
            .await
            .expect("configure tenant quota");
        store
            .admit_tenant_execution(&context, organization, &running, &defaults, now)
            .await
            .expect("admit tenant execution");
        store
            .admit_tenant_activation(&context, organization, &running, "node-1", &defaults, now)
            .await
            .expect("admit tenant activation");

        assert!(
            store
                .remove_tenant_quota_and_usage(&context, organization)
                .await
                .is_err()
        );

        store
            .release_tenant_execution(&context, organization, &running, true, now)
            .await
            .expect("release tenant execution and activation");
        store
            .remove_tenant_quota_and_usage(&context, organization)
            .await
            .expect("remove tenant quota and usage");
        store
            .remove_tenant_quota_and_usage(&context, organization)
            .await
            .expect("repeat removal safely");

        let quota = store
            .load_tenant_quota(&context, organization, &defaults)
            .await
            .expect("load default quota after removal");
        let usage = store
            .get_tenant_usage(
                &context,
                organization,
                TenantUsageWindow::Hour,
                &defaults,
                now,
            )
            .await
            .expect("read usage after removal");
        assert_eq!(quota.revision, 0);
        assert_eq!(quota.limits, defaults);
        assert_eq!(usage.executions_started, 0);
        assert_eq!(usage.executions_running, 0);
        assert_eq!(usage.executions_succeeded, 0);
        assert_eq!(usage.activations, 0);
    }

    #[tokio::test]
    async fn external_invocation_leases_survive_restart_and_release_independently() {
        // Arrange
        let state = Arc::new(SharedState::default());
        let execution = execution(30);
        let context = context(&execution);
        let first_request = request(
            execution.clone(),
            FlowControlDirective::Concurrency {
                limit: 2,
                scope: "external_invocation".into(),
            },
            Some("python:resource"),
            DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
            None,
            Some("invocation-1"),
        );
        let second_request = request(
            execution.clone(),
            FlowControlDirective::Concurrency {
                limit: 2,
                scope: "external_invocation".into(),
            },
            Some("python:resource"),
            DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
            None,
            Some("invocation-2"),
        );
        let first_store = StateBackedFlowControlStore::new(state.clone());
        let first_lease = granted_lease(
            first_store
                .admit(&context, first_request.clone())
                .await
                .expect("first invocation admission"),
        );
        let second_lease = granted_lease(
            first_store
                .admit(&context, second_request)
                .await
                .expect("second invocation admission"),
        );
        let first_lease_id = first_lease.lease_id.clone();
        let second_lease_id = second_lease.lease_id.clone();
        drop(first_store);

        // Act
        let restarted_store = StateBackedFlowControlStore::new(state);
        let retried_lease = granted_lease(
            restarted_store
                .admit(&context, first_request)
                .await
                .expect("idempotent invocation retry"),
        );
        let third_request = request(
            execution.clone(),
            FlowControlDirective::Concurrency {
                limit: 2,
                scope: "external_invocation".into(),
            },
            Some("python:resource"),
            DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
            None,
            Some("invocation-3"),
        );
        let at_capacity = restarted_store
            .admit(&context, third_request.clone())
            .await
            .expect("capacity check");
        restarted_store
            .release(&context, first_lease)
            .await
            .expect("release first invocation");
        let after_release = restarted_store
            .admit(&context, third_request)
            .await
            .expect("admit after independent release");
        restarted_store
            .release_execution(&context, execution.clone())
            .await
            .expect("terminal execution cleanup");
        let after_terminal_cleanup = restarted_store
            .admit(
                &context,
                request(
                    execution,
                    FlowControlDirective::Concurrency {
                        limit: 2,
                        scope: "external_invocation".into(),
                    },
                    Some("python:resource"),
                    DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
                    None,
                    Some("invocation-4"),
                ),
            )
            .await
            .expect("capacity after terminal cleanup");

        // Assert
        assert_ne!(first_lease_id, second_lease_id);
        assert_eq!(first_lease_id, retried_lease.lease_id);
        assert!(matches!(at_capacity, FlowControlAdmission::Rejected { .. }));
        assert!(matches!(
            after_release,
            FlowControlAdmission::Granted { .. }
        ));
        assert!(matches!(
            after_terminal_cleanup,
            FlowControlAdmission::Granted { .. }
        ));
    }

    #[tokio::test]
    async fn flow_control_scans_fetch_each_page_with_get_many() {
        let state = Arc::new(SharedState::default());
        let store = StateBackedFlowControlStore::new(state.clone());
        let execution_ref = execution(50);
        let context = context(&execution_ref);
        let now = DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp");
        let admission = store
            .admit(
                &context,
                request(
                    execution_ref.clone(),
                    FlowControlDirective::Concurrency {
                        limit: 1,
                        scope: "workflow".into(),
                    },
                    Some("scan"),
                    now,
                    None,
                    None,
                ),
            )
            .await
            .expect("concurrency admission");
        assert!(matches!(admission, FlowControlAdmission::Granted { .. }));

        state.reset_scan_counts();
        store
            .release_execution(&context, execution_ref)
            .await
            .expect("execution cleanup");
        assert_eq!(state.get_calls.load(Ordering::Relaxed), 0);
        assert_eq!(state.get_many_calls.load(Ordering::Relaxed), 1);
        assert_eq!(state.list_keys_calls.load(Ordering::Relaxed), 1);

        let debounce = store
            .admit(
                &context,
                request(
                    execution(51),
                    FlowControlDirective::Debounce {
                        period_ms: 30_000,
                        timeout_ms: 10_000,
                    },
                    None,
                    now,
                    Some(json!({"scan": true})),
                    Some("scan-debounce"),
                ),
            )
            .await
            .expect("debounce admission");
        let (token, due_at) = match debounce {
            FlowControlAdmission::Deferred { token, due_at, .. } => (token, due_at),
            other => panic!("unexpected debounce admission: {other:?}"),
        };

        state.reset_scan_counts();
        store
            .flush_debounce(&context, &token, due_at)
            .await
            .expect("flush debounce");
        assert_eq!(state.get_calls.load(Ordering::Relaxed), 0);
        assert_eq!(state.get_many_calls.load(Ordering::Relaxed), 1);
        assert_eq!(state.list_keys_calls.load(Ordering::Relaxed), 1);
    }

    fn granted_lease(admission: FlowControlAdmission) -> FlowControlLease {
        match admission {
            FlowControlAdmission::Granted { lease, .. } => lease,
            other => panic!("expected a flow-control lease, received {other:?}"),
        }
    }

    #[tokio::test]
    async fn throttle_and_rate_limit_use_durable_windows_and_independent_keys() {
        let state = Arc::new(SharedState::default());
        let store = StateBackedFlowControlStore::new(state);
        let context = context(&execution(0));
        let throttle = FlowControlDirective::Throttle {
            limit: 2,
            period_ms: 1000,
            burst: 1,
        };
        let start = DateTime::<Utc>::from_timestamp_millis(1000).expect("timestamp");
        let mut grants = 0;
        for index in 0..4 {
            let admission = store
                .admit(
                    &context,
                    request(
                        execution(index),
                        throttle.clone(),
                        Some("customer-1"),
                        start,
                        None,
                        None,
                    ),
                )
                .await
                .expect("throttle admission");
            grants += usize::from(matches!(admission, FlowControlAdmission::Granted { .. }));
        }
        let next_window = store
            .admit(
                &context,
                request(
                    execution(4),
                    throttle,
                    Some("customer-1"),
                    start + chrono::Duration::seconds(1),
                    None,
                    None,
                ),
            )
            .await
            .expect("next window");
        let rate_a = store
            .admit(
                &context,
                request(
                    execution(5),
                    FlowControlDirective::RateLimit {
                        limit: 1,
                        period_ms: 1000,
                    },
                    Some("customer-a"),
                    start,
                    None,
                    None,
                ),
            )
            .await
            .expect("rate a");
        let rate_b = store
            .admit(
                &context,
                request(
                    execution(6),
                    FlowControlDirective::RateLimit {
                        limit: 1,
                        period_ms: 1000,
                    },
                    Some("customer-b"),
                    start,
                    None,
                    None,
                ),
            )
            .await
            .expect("rate b");

        assert_eq!(grants, 3);
        assert!(matches!(next_window, FlowControlAdmission::Granted { .. }));
        assert!(matches!(rate_a, FlowControlAdmission::Granted { .. }));
        assert!(matches!(rate_b, FlowControlAdmission::Granted { .. }));
    }

    #[tokio::test]
    async fn debounce_coalesces_latest_payload_and_honors_timeout() {
        let state = Arc::new(SharedState::default());
        let store = StateBackedFlowControlStore::new(state);
        let context = context(&execution(0));
        let directive = FlowControlDirective::Debounce {
            period_ms: 30_000,
            timeout_ms: 90_000,
        };
        let start = DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp");
        let mut token = None;
        let mut due_at = None;
        for index in 0..5 {
            let admission = store
                .admit(
                    &context,
                    request(
                        execution(index),
                        directive.clone(),
                        None,
                        start
                            + chrono::Duration::seconds(
                                i64::try_from(index).expect("test index fits in i64"),
                            ),
                        Some(json!({"latest": index})),
                        Some(&format!("event-{index}")),
                    ),
                )
                .await
                .expect("debounce admission");
            if let FlowControlAdmission::Deferred {
                token: received,
                due_at: received_due,
                ..
            } = admission
            {
                token.get_or_insert(received);
                due_at = Some(received_due);
            } else {
                panic!("debounce must defer");
            }
        }
        let token = token.expect("token");
        let due_at = due_at.expect("due at");
        let before_due = store
            .flush_debounce(&context, &token, due_at - chrono::Duration::milliseconds(1))
            .await
            .expect("before due");
        let flushed = store
            .flush_debounce(&context, &token, due_at)
            .await
            .expect("flush");
        let timeout_state = store
            .admit(
                &context,
                request(
                    execution(10),
                    FlowControlDirective::Debounce {
                        period_ms: 30_000,
                        timeout_ms: 10_000,
                    },
                    None,
                    start + chrono::Duration::seconds(60),
                    Some(json!({"latest": "timeout"})),
                    Some("timeout-event"),
                ),
            )
            .await
            .expect("timeout admission");

        assert!(matches!(
            before_due,
            Some(FlowControlAdmission::Deferred { .. })
        ));
        assert!(matches!(
            flushed,
            Some(FlowControlAdmission::Granted {
                payload: Some(Value::Object(_)),
                ..
            })
        ));
        let flushed_payload = match flushed {
            Some(FlowControlAdmission::Granted {
                payload: Some(Value::Object(payload)),
                ..
            }) => payload,
            other => panic!("unexpected debounce flush: {other:?}"),
        };
        assert_eq!(flushed_payload.get("latest"), Some(&json!(4)));
        let timeout_due = match timeout_state {
            FlowControlAdmission::Deferred { due_at, .. } => due_at,
            other => panic!("unexpected timeout admission: {other:?}"),
        };
        assert_eq!(
            timeout_due,
            start + chrono::Duration::seconds(60) + chrono::Duration::seconds(10)
        );
    }

    #[tokio::test]
    async fn singleton_skip_and_cancel_have_distinct_durable_lifecycle() {
        let state = Arc::new(SharedState::default());
        let store = StateBackedFlowControlStore::new(state);
        let first = execution(20);
        let second = execution(21);
        let context = context(&first);
        let skip = FlowControlDirective::Singleton {
            mode: FlowControlSingletonMode::Skip,
        };
        let first_skip = store
            .admit(
                &context,
                request(
                    first.clone(),
                    skip.clone(),
                    Some("key"),
                    DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
                    None,
                    None,
                ),
            )
            .await
            .expect("first singleton");
        let second_skip = store
            .admit(
                &context,
                request(
                    second.clone(),
                    skip,
                    Some("key"),
                    DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
                    None,
                    None,
                ),
            )
            .await
            .expect("skip singleton");
        let cancel = FlowControlDirective::Singleton {
            mode: FlowControlSingletonMode::Cancel,
        };
        let first_cancel = store
            .admit(
                &context,
                request(
                    first.clone(),
                    cancel.clone(),
                    Some("cancel"),
                    DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
                    None,
                    None,
                ),
            )
            .await
            .expect("first cancel singleton");
        let replacement = store
            .admit(
                &context,
                request(
                    second.clone(),
                    cancel.clone(),
                    Some("cancel"),
                    DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
                    None,
                    None,
                ),
            )
            .await
            .expect("cancel singleton");
        let lease = match replacement {
            FlowControlAdmission::Granted {
                lease, replaced, ..
            } => {
                assert_eq!(replaced, Some(first.clone()));
                lease
            }
            other => panic!("unexpected replacement: {other:?}"),
        };
        store
            .confirm(&context, lease.clone())
            .await
            .expect("confirm");
        store.release(&context, lease).await.expect("release");
        let after_release = store
            .admit(
                &context,
                request(
                    execution(22),
                    cancel,
                    Some("cancel"),
                    DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp"),
                    None,
                    None,
                ),
            )
            .await
            .expect("after release");

        assert!(matches!(first_skip, FlowControlAdmission::Granted { .. }));
        assert_eq!(second_skip, FlowControlAdmission::Skipped);
        assert!(matches!(first_cancel, FlowControlAdmission::Granted { .. }));
        assert!(matches!(
            after_release,
            FlowControlAdmission::Granted { .. }
        ));
    }
}

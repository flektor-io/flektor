use crate::contracts::ports::{
    RuntimeEvent, RuntimeEventSink, WorkflowCircuitBreakerSnapshot, WorkflowCircuitBreakerState,
    WorkflowCircuitBreakerStore,
};
use crate::domain::context::{
    ExecutionContext, ExecutionRef, NodeContext, Principal, ProductScope,
};
use crate::domain::error::{CoreError, StructuredError};
use crate::domain::utils::{Component, Version};
use crate::domain::workflow::EventKind;
use crate::engine_core::host::product::FlektorRuntime;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

const MAX_KEY_DISCRIMINATOR_BYTES: usize = 1_024;

/// Operator controls for one workflow circuit-breaker scope.
#[derive(Clone)]
pub struct WorkflowCircuitBreakerControl {
    scope: ProductScope,
    store: Option<Arc<dyn WorkflowCircuitBreakerStore>>,
    event_sink: Option<Arc<dyn RuntimeEventSink>>,
}

impl WorkflowCircuitBreakerControl {
    pub(super) fn new(
        scope: ProductScope,
        store: Option<Arc<dyn WorkflowCircuitBreakerStore>>,
        event_sink: Option<Arc<dyn RuntimeEventSink>>,
    ) -> Self {
        Self {
            scope,
            store,
            event_sink,
        }
    }

    /// Reads breaker state and counters for a workflow version.
    pub async fn get(
        &self,
        workflow_id: &str,
        version: &str,
        key: Option<&str>,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        let (context, key_hash) = self.context_and_key(workflow_id, version, key, None)?;
        self.store()?
            .snapshot(&context, &key_hash)
            .await
            .map_err(store_error)
    }

    /// Enables the workflow version and resumes failure counting.
    pub async fn enable(
        &self,
        workflow_id: &str,
        version: &str,
        key: Option<&str>,
        principal: &Principal,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        self.set_state(
            workflow_id,
            version,
            key,
            principal,
            "enable",
            WorkflowCircuitBreakerState::Closed,
            None,
        )
        .await
    }

    /// Partially enables the workflow version and resumes recovery success counting.
    pub async fn partially_enable(
        &self,
        workflow_id: &str,
        version: &str,
        key: Option<&str>,
        principal: &Principal,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        self.set_state(
            workflow_id,
            version,
            key,
            principal,
            "partially_enable",
            WorkflowCircuitBreakerState::Recovering,
            None,
        )
        .await
    }

    /// Disables the workflow version until the optional Unix-millisecond deadline.
    pub async fn disable(
        &self,
        workflow_id: &str,
        version: &str,
        key: Option<&str>,
        until_ms: Option<i64>,
        principal: &Principal,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        self.set_state(
            workflow_id,
            version,
            key,
            principal,
            "disable",
            WorkflowCircuitBreakerState::Open,
            until_ms,
        )
        .await
    }

    /// Clears the workflow version's failure counter.
    pub async fn reset_failures(
        &self,
        workflow_id: &str,
        version: &str,
        key: Option<&str>,
        principal: &Principal,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        self.reset_counters(
            workflow_id,
            version,
            key,
            principal,
            "reset_failures",
            true,
            false,
        )
        .await
    }

    /// Clears the workflow version's recovery success counter.
    pub async fn reset_successes(
        &self,
        workflow_id: &str,
        version: &str,
        key: Option<&str>,
        principal: &Principal,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        self.reset_counters(
            workflow_id,
            version,
            key,
            principal,
            "reset_successes",
            false,
            true,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Operator circuit-breaker commands keep the target, key, principal, and audit inputs explicit."
    )]
    async fn set_state(
        &self,
        workflow_id: &str,
        version: &str,
        key: Option<&str>,
        principal: &Principal,
        operation: &'static str,
        state: WorkflowCircuitBreakerState,
        open_until_ms: Option<i64>,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        let sink = self.event_sink()?;
        let (context, key_hash) =
            self.context_and_key(workflow_id, version, key, Some(principal))?;
        let snapshot = self
            .store()?
            .set_state(&context, &key_hash, state, open_until_ms)
            .await
            .map_err(store_error)?;
        self.emit_change(
            sink.as_ref(),
            &context,
            principal,
            operation,
            workflow_id,
            version,
            &key_hash,
            snapshot,
        )
        .await?;
        Ok(snapshot)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Operator circuit-breaker commands keep the target, key, principal, and audit inputs explicit."
    )]
    async fn reset_counters(
        &self,
        workflow_id: &str,
        version: &str,
        key: Option<&str>,
        principal: &Principal,
        operation: &'static str,
        failures: bool,
        successes: bool,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        let sink = self.event_sink()?;
        let (context, key_hash) =
            self.context_and_key(workflow_id, version, key, Some(principal))?;
        let snapshot = self
            .store()?
            .reset_counters(&context, &key_hash, failures, successes)
            .await
            .map_err(store_error)?;
        self.emit_change(
            sink.as_ref(),
            &context,
            principal,
            operation,
            workflow_id,
            version,
            &key_hash,
            snapshot,
        )
        .await?;
        Ok(snapshot)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Operator circuit-breaker commands keep the target, key, principal, and audit inputs explicit."
    )]
    async fn emit_change(
        &self,
        sink: &dyn RuntimeEventSink,
        context: &NodeContext,
        principal: &Principal,
        operation: &str,
        workflow_id: &str,
        version: &str,
        key_hash: &str,
        snapshot: WorkflowCircuitBreakerSnapshot,
    ) -> Result<(), CoreError> {
        let principal = serde_json::to_value(principal).map_err(|_| CoreError::InvalidCommand {
            reason: "workflow circuit breaker principal could not be serialized".into(),
        })?;
        let mut attributes = Map::<String, Value>::new();
        attributes.insert("operation".into(), Value::String(operation.into()));
        attributes.insert("workflowId".into(), Value::String(workflow_id.into()));
        attributes.insert("version".into(), Value::String(version.into()));
        attributes.insert("keyHash".into(), Value::String(key_hash.into()));
        attributes.insert(
            "state".into(),
            Value::String(snapshot.state.as_str().into()),
        );
        attributes.insert("openUntilMs".into(), json!(snapshot.open_until_ms));
        attributes.insert("failures".into(), json!(snapshot.failures));
        attributes.insert("successes".into(), json!(snapshot.successes));
        attributes.insert("principal".into(), principal);
        sink.emit(
            context,
            RuntimeEvent {
                event_id: format!("wcb-{}", Uuid::new_v4()),
                event_type: EventKind::WorkflowCircuitBreakerChanged,
                execution: ExecutionRef::unassigned(),
                occurred_at: context.authority_now(),
                attributes,
                ..RuntimeEvent::default()
            },
        )
        .await
    }

    fn context_and_key(
        &self,
        workflow_id: &str,
        version: &str,
        key: Option<&str>,
        principal: Option<&Principal>,
    ) -> Result<(NodeContext, String), CoreError> {
        self.scope.validate()?;
        Component::validate(workflow_id, "workflow id")?;
        let version = Version::parse(version).map_err(|_| CoreError::InvalidCommand {
            reason: "workflow circuit breaker version is invalid".into(),
        })?;
        if let Some(key) = key
            && (key.is_empty() || key.len() > MAX_KEY_DISCRIMINATOR_BYTES)
        {
            return Err(CoreError::InvalidCommand {
                reason: "workflow circuit breaker key is empty or exceeds its size limit".into(),
            });
        }
        if let Some(principal) = principal
            && (principal.subject.trim().is_empty()
                || principal.subject.len() > 256
                || principal.subject.chars().any(char::is_control)
                || principal.on_behalf_of.as_ref().is_some_and(|value| {
                    value.trim().is_empty()
                        || value.len() > 256
                        || value.chars().any(char::is_control)
                }))
        {
            return Err(CoreError::InvalidCommand {
                reason: "workflow circuit breaker principal is invalid".into(),
            });
        }
        let version = version.to_string();
        let key_hash = control_key_hash(&self.scope, workflow_id, &version.to_string(), key)?;
        let metadata = ExecutionContext {
            scope: self.scope.clone(),
            namespace: self.scope.project_id.clone(),
            environment: self.scope.environment.clone(),
            principal: principal.cloned().unwrap_or_default(),
            workflow_id: workflow_id.into(),
            version,
            ..ExecutionContext::default()
        };
        let context = NodeContext::new().with_execution(&ExecutionRef::unassigned(), "", &metadata);
        Ok((context, key_hash))
    }

    fn store(&self) -> Result<&Arc<dyn WorkflowCircuitBreakerStore>, CoreError> {
        self.store
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "workflow circuit breaker store".into(),
            })
    }

    fn event_sink(&self) -> Result<&Arc<dyn RuntimeEventSink>, CoreError> {
        self.event_sink
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "runtime event sink".into(),
            })
    }
}

fn control_key_hash(
    scope: &ProductScope,
    workflow_id: &str,
    version: &str,
    key: Option<&str>,
) -> Result<String, CoreError> {
    scope.validate()?;
    Component::validate(workflow_id, "workflow id")?;
    let version = Version::parse(version).map_err(|_| CoreError::InvalidCommand {
        reason: "workflow circuit breaker version is invalid".into(),
    })?;
    if let Some(key) = key
        && (key.is_empty() || key.len() > MAX_KEY_DISCRIMINATOR_BYTES)
    {
        return Err(CoreError::InvalidCommand {
            reason: "workflow circuit breaker key is empty or exceeds its size limit".into(),
        });
    }
    let mut logical_key = format!(
        "flektor:wfcb:v1:{}:{workflow_id}:{version}",
        scope.canonical_key()
    );
    if let Some(key) = key {
        logical_key.push(':');
        logical_key.push_str(key);
    }
    Ok(format!(
        "sha256:{}",
        hex::encode(Sha256::digest(logical_key))
    ))
}

fn store_error(_error: CoreError) -> CoreError {
    CoreError::Structured(Box::new(StructuredError::new(
        "FLEKTOR.WORKFLOW.CIRCUIT_STORE",
        "workflow circuit breaker store is unavailable",
    )))
}

impl FlektorRuntime {
    /// Returns manual circuit-breaker operations for one product scope.
    pub fn workflow_circuit_breaker(&self, scope: ProductScope) -> WorkflowCircuitBreakerControl {
        WorkflowCircuitBreakerControl::new(
            scope,
            self.host.ports().workflow_circuit_breaker.clone(),
            self.host.ports().event_sink.clone(),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use serde_json::Value;

    use crate::contracts::ports::{
        RuntimeEvent, RuntimeEventSink, WorkflowCircuitBreakerState, WorkflowCircuitBreakerStore,
    };
    use crate::core_runtime::internal::InMemoryWorkflowCircuitBreakerStore;
    use crate::domain::context::{NodeContext, Principal, PrincipalKind, ProductScope};
    use crate::domain::error::CoreError;
    use crate::domain::workflow::EventKind;

    use super::{WorkflowCircuitBreakerControl, control_key_hash};

    struct CollectEvents(Mutex<Vec<RuntimeEvent>>);

    #[async_trait]
    impl RuntimeEventSink for CollectEvents {
        async fn emit(&self, _context: &NodeContext, event: RuntimeEvent) -> Result<(), CoreError> {
            self.0
                .lock()
                .map_err(|_| CoreError::Store {
                    reason: "event collector lock poisoned".into(),
                })?
                .push(event);
            Ok(())
        }
    }

    #[tokio::test]
    async fn mutation_requires_a_sink_and_emits_the_supplied_principal() {
        let scope = ProductScope::new("org", "project", "test").unwrap();
        let store = InMemoryWorkflowCircuitBreakerStore::new();
        let control = WorkflowCircuitBreakerControl::new(scope.clone(), Some(store.clone()), None);
        let principal = Principal {
            subject: "operator@example.test".into(),
            kind: PrincipalKind::User,
            on_behalf_of: None,
        };

        let missing_sink = control
            .disable("orders", "1.2.3", None, None, &principal)
            .await
            .expect_err("mutations require an event sink");
        assert!(matches!(
            missing_sink,
            CoreError::AdapterNotConfigured { .. }
        ));
        let key_hash = control_key_hash(&scope, "orders", "1.2.3", None).unwrap();
        let before = store
            .snapshot(&NodeContext::new(), &key_hash)
            .await
            .unwrap();
        assert_eq!(before.state, WorkflowCircuitBreakerState::Closed);

        let events = Arc::new(CollectEvents(Mutex::new(Vec::new())));
        let control = WorkflowCircuitBreakerControl::new(scope, Some(store), Some(events.clone()));
        let disabled = control
            .disable("orders", "1.2.3", None, None, &principal)
            .await
            .unwrap();
        assert_eq!(disabled.state, WorkflowCircuitBreakerState::Open);
        let emitted = events.0.lock().unwrap();
        assert_eq!(emitted.len(), 1);
        assert_eq!(
            emitted[0].event_type,
            EventKind::WorkflowCircuitBreakerChanged
        );
        assert_eq!(
            emitted[0].attributes.get("principal"),
            Some(&serde_json::to_value(principal).unwrap())
        );
        assert_eq!(
            emitted[0].attributes.get("keyHash"),
            Some(&Value::String(key_hash))
        );
    }
}

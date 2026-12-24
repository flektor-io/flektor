use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::domain::context::{ExecutionRef, InvocationTarget};
use crate::domain::error::CoreError;
use crate::domain::utils::{Component, Version};

use crate::domain::state::ExecutionView;
use crate::durable_record::DurableExecution;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SignalConflict {
    #[default]
    Overwrite,
    Ignore,
    Enqueue,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalRequest {
    pub execution: ExecutionRef,
    pub request_id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handler_node: Option<String>,
    #[serde(default)]
    pub payload: Value,
    #[serde(default)]
    pub on_conflict: SignalConflict,
}

impl Default for SignalRequest {
    fn default() -> Self {
        Self {
            execution: ExecutionRef::unassigned(),
            request_id: Default::default(),
            name: Default::default(),
            handler_node: Default::default(),
            payload: Default::default(),
            on_conflict: Default::default(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryRequest {
    pub execution: ExecutionRef,
    pub operation: String,
    #[serde(default)]
    pub payload: Value,
}

impl Default for QueryRequest {
    fn default() -> Self {
        Self {
            execution: ExecutionRef::unassigned(),
            operation: Default::default(),
            payload: Default::default(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateRequest {
    pub execution: ExecutionRef,
    pub update_id: String,
    pub operation: String,
    #[serde(default)]
    pub payload: Value,
}

impl Default for UpdateRequest {
    fn default() -> Self {
        Self {
            execution: ExecutionRef::unassigned(),
            update_id: Default::default(),
            operation: Default::default(),
            payload: Default::default(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalReceipt {
    pub request_id: String,
    pub accepted: bool,
    pub duplicate: bool,
    pub sequence: u64,
    pub accepted_at: DateTime<Utc>,
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateStatus {
    Accepted,
    Completed,
    Failed,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateReceipt {
    pub update_id: String,
    pub status: UpdateStatus,
    pub duplicate: bool,
    pub accepted_at: DateTime<Utc>,
    pub revision: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
/// Durable update receipt and the snapshot against which its handler runs.
pub struct MessageUpdateAdmission {
    /// Receipt returned to the control caller.
    pub receipt: UpdateReceipt,
    /// Committed snapshot at this admission or lookup, so that a retry can commit.
    pub snapshot: ExecutionView,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateResult {
    pub update_id: String,
    pub status: UpdateStatus,
    #[serde(default)]
    pub result: Option<Value>,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalEnvelope {
    pub request_id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handler_node: Option<String>,
    pub payload: Value,
    pub sequence: u64,
    pub received_at: DateTime<Utc>,
    #[serde(default)]
    pub accepted_revision: u64,
    #[serde(default)]
    pub on_conflict: SignalConflict,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateRecord {
    pub update_id: String,
    pub operation: String,
    pub payload: Value,
    pub status: UpdateStatus,
    pub accepted_at: DateTime<Utc>,
    #[serde(default)]
    pub accepted_revision: u64,
    #[serde(default)]
    pub completed_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub result: Option<Value>,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateCompletion {
    pub result: Result<Value, String>,
    #[serde(default)]
    pub event: Option<Value>,
    #[serde(default)]
    pub context: Option<Value>,
    #[serde(default)]
    pub variables: Option<Value>,
    #[serde(default)]
    pub metadata: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryResult {
    pub value: Value,
    pub observed_revision: u64,
}

pub trait QueryHandler: Send + Sync {
    fn execute(&self, snapshot: &DurableExecution, payload: &Value) -> Result<Value, CoreError>;
}

pub trait UpdateHandler: Send + Sync {
    fn validate(&self, snapshot: &DurableExecution, payload: &Value) -> Result<(), CoreError>;
    fn execute(
        &self,
        snapshot: &DurableExecution,
        payload: &Value,
    ) -> Result<UpdateCompletion, CoreError>;
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd)]
pub struct HandlerKey {
    pub workflow_id: String,
    pub version: String,
    pub operation: String,
}

impl HandlerKey {
    pub fn new(
        workflow_id: impl Into<String>,
        version: impl Into<String>,
        operation: impl Into<String>,
    ) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            version: version.into(),
            operation: operation.into(),
        }
    }

    pub fn to_target(&self) -> Result<InvocationTarget, CoreError> {
        Ok(InvocationTarget::WorkflowHandler {
            workflow_id: self.workflow_id.clone(),
            version: Version::parse(&self.version).map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?,
            operation: self.operation.clone(),
            scope: None,
        })
    }
}

#[derive(Clone, Default)]
pub struct HandlerRegistry {
    signals: BTreeSet<HandlerKey>,
    queries: BTreeMap<HandlerKey, Arc<dyn QueryHandler>>,
    updates: BTreeMap<HandlerKey, Arc<dyn UpdateHandler>>,
}

impl HandlerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_query<H: QueryHandler + 'static>(&mut self, key: HandlerKey, handler: H) {
        self.queries.insert(key, Arc::new(handler));
    }

    pub fn register_signal(&mut self, key: HandlerKey) {
        self.signals.insert(key);
    }

    pub fn register_update<H: UpdateHandler + 'static>(&mut self, key: HandlerKey, handler: H) {
        self.updates.insert(key, Arc::new(handler));
    }

    pub fn query(&self, key: &HandlerKey) -> Option<Arc<dyn QueryHandler>> {
        self.queries.get(key).cloned()
    }

    pub fn signal_declared(&self, key: &HandlerKey) -> bool {
        self.signals.contains(key)
    }

    pub fn update(&self, key: &HandlerKey) -> Option<Arc<dyn UpdateHandler>> {
        self.updates.get(key).cloned()
    }
}

impl SignalRequest {
    pub fn validate_signal(request: &SignalRequest) -> Result<(), CoreError> {
        request.execution.validate()?;
        if request.request_id.trim().is_empty() || request.name.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "request_id and signal name are required".into(),
            });
        }
        if let Some(node) = &request.handler_node {
            Component::validate(node, "signal handler node")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::durable_signals::{
        CoreError, DurableExecution, ExecutionRef, HandlerKey, HandlerRegistry, InvocationTarget,
        QueryHandler, SignalRequest, UpdateCompletion, UpdateStatus, Value,
    };

    struct EchoQuery;

    impl QueryHandler for EchoQuery {
        fn execute(
            &self,
            _snapshot: &DurableExecution,
            payload: &Value,
        ) -> Result<Value, CoreError> {
            Ok(payload.clone())
        }
    }

    #[test]
    fn signal_validation_requires_execution_and_identifiers() {
        // Arrange
        let valid = SignalRequest {
            execution: ExecutionRef::new("execution", "run").unwrap(),
            request_id: "request-1".into(),
            name: "refresh".into(),
            payload: serde_json::json!({"force": true}),
            ..SignalRequest::default()
        };
        let missing_id = SignalRequest {
            execution: valid.execution.clone(),
            request_id: " ".into(),
            name: "refresh".into(),
            ..valid.clone()
        };

        // Act
        let valid_result = SignalRequest::validate_signal(&valid);
        let missing_execution = SignalRequest::validate_signal(&SignalRequest {
            execution: ExecutionRef::unassigned(),
            ..valid
        });
        let missing_identifier = SignalRequest::validate_signal(&missing_id);

        // Assert
        assert!(valid_result.is_ok());
        assert!(missing_execution.is_err());
        assert!(missing_identifier.is_err());
    }

    #[test]
    fn handler_keys_validate_versions_and_registry_retrieves_registered_handlers() {
        // Arrange
        let key = HandlerKey::new("workflow", "1.2.3", "lookup");
        let invalid = HandlerKey::new("workflow", "invalid", "lookup");
        let mut registry = HandlerRegistry::new();

        // Act
        let target = key.to_target().unwrap();
        let invalid_target = invalid.to_target();
        registry.register_query(key.clone(), EchoQuery);

        // Assert
        assert!(matches!(target, InvocationTarget::WorkflowHandler { .. }));
        assert!(invalid_target.is_err());
        assert!(registry.query(&key).is_some());
        assert!(
            registry
                .query(&HandlerKey::new("workflow", "1.2.3", "missing"))
                .is_none()
        );
    }

    #[test]
    fn update_status_and_completion_wire_shapes_round_trip() {
        // Arrange
        let completion = UpdateCompletion {
            result: Ok(serde_json::json!({"ok": true})),
            event: Some(serde_json::json!({"event": "done"})),
            context: None,
            variables: Some(serde_json::json!({"count": 1})),
            metadata: None,
        };

        // Act
        let status = serde_json::to_string(&UpdateStatus::Completed).unwrap();
        let round_trip: UpdateCompletion =
            serde_json::from_value(serde_json::to_value(&completion).unwrap()).unwrap();

        // Assert
        assert_eq!(status, "\"completed\"");
        assert_eq!(round_trip.result, completion.result);
        assert_eq!(round_trip.variables, completion.variables);
    }
}

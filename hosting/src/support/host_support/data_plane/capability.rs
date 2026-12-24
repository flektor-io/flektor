use crate::host_support::data_plane::{BatchIdentity, QualityGate};
use async_trait::async_trait;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::SchemaRef;
use flektor_plugin_sdk::{CapabilityInvoker, ConnectorErrorKind, Invocation, OperatorError};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

pub const DATA_PLANE_QUALITY_CAPABILITY: &str = "flektor.data_plane.quality.v1";
pub const DATA_PLANE_LOAD_CAPABILITY: &str = "flektor.data_plane.load.v1";
pub const DATA_PLANE_CDC_WINDOW_CAPABILITY: &str = "flektor.data_plane.cdc_window.v1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataPlaneInvocationContext {
    pub execution_id: String,
    pub invocation_id: String,
    pub node_id: String,
    pub attempt: i32,
    pub idempotency_key: String,
    pub metadata: BTreeMap<String, Value>,
    pub secret_handles: Vec<String>,
    pub resource_refs: Vec<String>,
}

impl From<&Invocation> for DataPlaneInvocationContext {
    fn from(invocation: &Invocation) -> Self {
        Self {
            execution_id: invocation.execution_id.clone(),
            invocation_id: invocation.invocation_id.clone(),
            node_id: invocation.node_id.clone(),
            attempt: invocation.attempt,
            idempotency_key: invocation.idempotency_key.clone(),
            metadata: invocation.metadata.clone(),
            secret_handles: invocation.secret_handles.clone(),
            resource_refs: invocation.resource_refs.clone(),
        }
    }
}

impl DataPlaneInvocationContext {
    pub fn node_context(&self) -> Result<NodeContext, CoreError> {
        let run_id = self
            .metadata
            .get("runId")
            .and_then(Value::as_str)
            .unwrap_or("run-0");
        let execution = ExecutionRef::new(self.execution_id.clone(), run_id)?;
        let mut context = NodeContext::new();
        context.execution.execution = execution;
        context
            .execution
            .invocation_id
            .clone_from(&self.invocation_id);
        context.execution.attempt = i64::from(self.attempt);
        context
            .execution
            .idempotency_key
            .clone_from(&self.idempotency_key);
        self.metadata
            .get("workflowId")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .clone_into(&mut context.execution.workflow_id);
        self.metadata
            .get("namespace")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .clone_into(&mut context.execution.namespace);
        self.metadata
            .get("environment")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .clone_into(&mut context.execution.environment);
        context.execution.scope = ProductScope::new(
            self.scope_value("organizationId").unwrap_or("local"),
            self.scope_value("projectId").unwrap_or("local"),
            self.scope_value("environment").unwrap_or("local"),
        )?;
        context.execution.metadata = self.metadata.clone().into_iter().collect();
        context
            .execution
            .metadata
            .insert("nodeId".into(), Value::String(self.node_id.clone()));
        Ok(context)
    }

    fn scope_value(&self, key: &str) -> Option<&str> {
        self.metadata.get(key).and_then(Value::as_str).or_else(|| {
            self.metadata
                .get("scope")
                .and_then(|scope| scope.get(key))
                .and_then(Value::as_str)
        })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DataPlaneQuarantine {
    pub profile: String,
    pub key: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QualityCapabilityRequest {
    pub source: Value,
    #[serde(default)]
    pub schema_ref: Option<Value>,
    #[serde(default)]
    pub schema: Option<Value>,
    #[serde(default)]
    pub quarantine: Option<DataPlaneQuarantine>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LoadCapabilityRequest {
    pub batch: BatchIdentity,
    pub artifact: Value,
    pub destination: LoadDestination,
    #[serde(default)]
    pub quality: Option<LoadQualityPolicy>,
    #[serde(default)]
    pub cdc: Option<CdcLoadMetadata>,
}

impl QualityCapabilityRequest {
    /// Validates that QUALITY has one schema source and a pinned schema reference when needed.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.source.is_null() {
            return Err(CoreError::Message {
                message: "QUALITY source is required".into(),
            });
        }
        if self.schema_ref.is_some() == self.schema.is_some()
            || self
                .schema_ref
                .as_ref()
                .is_some_and(|schema_ref| SchemaRef::parse_wire(schema_ref).is_err())
        {
            return Err(CoreError::Message {
                message: "QUALITY requires exactly one inline schema or pinned schemaRef".into(),
            });
        }
        if let Some(quarantine) = &self.quarantine
            && (quarantine.profile.trim().is_empty() || quarantine.key.trim().is_empty())
        {
            return Err(CoreError::Message {
                message: "QUALITY quarantine requires profile and key".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LoadDestination {
    pub profile: String,
    pub table: String,
    #[serde(default)]
    pub connection_string: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LoadQualityPolicy {
    pub invalid_rows: u64,
    pub gate: QualityGate,
    #[serde(default)]
    pub dead_letter_artifact: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CdcLoadMetadata {
    pub subscription_id: String,
    pub pipeline_id: String,
    pub shard: String,
    pub epoch: i64,
    pub end_position: Value,
    pub expected_state_revision: i64,
    #[serde(default)]
    pub lag_ms: u64,
    #[serde(default)]
    pub lag_bytes: u64,
    #[serde(default)]
    pub change_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty_window_outcome: Option<EmptyWindowOutcome>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmptyWindowOutcome {
    Suspend,
    Complete,
}

impl LoadCapabilityRequest {
    fn validate(&self) -> Result<(), CoreError> {
        self.batch.validate()?;
        if self.artifact.is_null() {
            return Err(CoreError::Message {
                message: "LOAD artifact is required".into(),
            });
        }
        if self.destination.profile.trim().is_empty() || self.destination.table.trim().is_empty() {
            return Err(CoreError::Message {
                message: "LOAD destination profile and table are required".into(),
            });
        }
        if let Some(quality) = &self.quality {
            quality.gate.validate(quality.invalid_rows)?;
            if quality
                .dead_letter_artifact
                .as_ref()
                .is_some_and(Value::is_null)
            {
                return Err(CoreError::Message {
                    message: "LOAD dead-letter artifact must not be null".into(),
                });
            }
        }
        if let Some(cdc) = &self.cdc
            && (cdc.subscription_id.trim().is_empty()
                || cdc.pipeline_id.trim().is_empty()
                || cdc.shard.trim().is_empty()
                || cdc.epoch <= 0
                || cdc.expected_state_revision < 0
                || cdc.end_position.is_null())
        {
            return Err(CoreError::Message {
                message: "LOAD CDC metadata has an invalid lease or end position".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetentionPolicy {
    #[default]
    Fail,
    ReseedFromSnapshot,
    SkipWithRecord,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmptyWindowPolicy {
    #[default]
    Suspend,
    Complete,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CdcWindowCapabilityRequest {
    pub subscription_id: String,
    pub pipeline_id: String,
    pub source_profile: String,
    pub shard: String,
    pub max_changes: u64,
    #[serde(default)]
    pub retention_policy: RetentionPolicy,
    #[serde(default)]
    pub empty_window: EmptyWindowPolicy,
}

impl CdcWindowCapabilityRequest {
    fn validate(&self) -> Result<(), CoreError> {
        if self.subscription_id.trim().is_empty()
            || self.pipeline_id.trim().is_empty()
            || self.source_profile.trim().is_empty()
            || self.shard.trim().is_empty()
            || self.max_changes == 0
        {
            return Err(CoreError::Message {
                message: "CDC_WINDOW requires non-empty identity and positive maxChanges".into(),
            });
        }
        Ok(())
    }
}

#[async_trait]
pub trait DataPlaneCapabilityBackend: Send + Sync {
    async fn quality(
        &self,
        context: &DataPlaneInvocationContext,
        request: QualityCapabilityRequest,
    ) -> Result<Value, CoreError>;

    async fn load(
        &self,
        context: &DataPlaneInvocationContext,
        request: LoadCapabilityRequest,
    ) -> Result<Value, CoreError>;

    async fn cdc_window(
        &self,
        context: &DataPlaneInvocationContext,
        request: CdcWindowCapabilityRequest,
    ) -> Result<Value, CoreError>;
}

pub struct DataPlaneCapabilityInvoker {
    backend: Arc<dyn DataPlaneCapabilityBackend>,
    context: DataPlaneInvocationContext,
}

impl DataPlaneCapabilityInvoker {
    pub fn new(
        backend: Arc<dyn DataPlaneCapabilityBackend>,
        context: DataPlaneInvocationContext,
    ) -> Self {
        Self { backend, context }
    }

    pub fn for_invocation(
        backend: Arc<dyn DataPlaneCapabilityBackend>,
        invocation: &Invocation,
    ) -> Self {
        Self::new(backend, invocation.into())
    }
}

#[async_trait]
impl CapabilityInvoker for DataPlaneCapabilityInvoker {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        let result = match capability {
            DATA_PLANE_QUALITY_CAPABILITY => {
                let request = serde_json::from_value::<QualityCapabilityRequest>(input).map_err(
                    |_error| {
                        OperatorError::invalid(format!(
                            "invalid QUALITY request: {error}",
                            error = "<redacted>"
                        ))
                    },
                )?;
                request.validate().map_err(core_error_to_operator_error)?;
                self.backend.quality(&self.context, request).await
            }
            DATA_PLANE_LOAD_CAPABILITY => {
                let request =
                    serde_json::from_value::<LoadCapabilityRequest>(input).map_err(|_error| {
                        OperatorError::invalid(format!(
                            "invalid LOAD request: {error}",
                            error = "<redacted>"
                        ))
                    })?;
                if request
                    .destination
                    .connection_string
                    .as_deref()
                    .is_some_and(|reference| !reference.starts_with("@secret."))
                {
                    return Err(OperatorError::invalid(
                        "LOAD connectionString must be a @secret.NAME reference",
                    ));
                }
                request.validate().map_err(core_error_to_operator_error)?;
                self.backend.load(&self.context, request).await
            }
            DATA_PLANE_CDC_WINDOW_CAPABILITY => {
                let request = serde_json::from_value::<CdcWindowCapabilityRequest>(input).map_err(
                    |_error| {
                        OperatorError::invalid(format!(
                            "invalid CDC_WINDOW request: {error}",
                            error = "<redacted>"
                        ))
                    },
                )?;
                request.validate().map_err(core_error_to_operator_error)?;
                self.backend.cdc_window(&self.context, request).await
            }
            other => {
                return Err(OperatorError::new(
                    "CAPABILITY_UNAVAILABLE",
                    format!("data-plane capability is not supported: {other}"),
                ));
            }
        };

        result.map_err(core_error_to_operator_error)
    }
}

fn core_error_to_operator_error(error: CoreError) -> OperatorError {
    match error {
        CoreError::Structured(structured) => {
            let mut details = BTreeMap::new();
            if !structured.details.is_empty() {
                details.insert("items".into(), Value::Array(structured.details));
            }
            OperatorError {
                code: if structured.code.is_empty() {
                    "FLEKTOR.DATA_PLANE.FAILED".into()
                } else {
                    structured.code
                },
                message: structured.message,
                kind: if structured.retryable.unwrap_or(false) {
                    ConnectorErrorKind::Transient
                } else {
                    ConnectorErrorKind::Terminal
                },
                retry_after_seconds: None,
                details,
            }
        }
        other => OperatorError::new("FLEKTOR.DATA_PLANE.FAILED", other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::super::QualityAction;
    use crate::host_support::data_plane::QualityGate;
    use crate::host_support::data_plane::capability::{
        CdcWindowCapabilityRequest, DATA_PLANE_CDC_WINDOW_CAPABILITY, DATA_PLANE_LOAD_CAPABILITY,
        DATA_PLANE_QUALITY_CAPABILITY, DataPlaneCapabilityBackend, DataPlaneCapabilityInvoker,
        DataPlaneInvocationContext, LoadCapabilityRequest, LoadQualityPolicy,
        QualityCapabilityRequest, core_error_to_operator_error,
    };
    use async_trait::async_trait;
    use flektor_contracts::domain::error::{CoreError, StructuredError};
    use flektor_plugin_sdk::{CapabilityInvoker, Invocation};

    use serde_json::Value;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    fn schema_ref_value() -> Value {
        json!({
            "id": "orders.v1",
            "version": 1,
            "digest": format!("sha256:{}", "a".repeat(64))
        })
    }

    struct EchoBackend;

    #[async_trait]
    impl DataPlaneCapabilityBackend for EchoBackend {
        async fn quality(
            &self,
            context: &DataPlaneInvocationContext,
            request: QualityCapabilityRequest,
        ) -> Result<Value, CoreError> {
            Ok(json!({
                "nodeId": context.node_id,
                "schemaRef": request.schema_ref,
            }))
        }

        async fn load(
            &self,
            _context: &DataPlaneInvocationContext,
            request: LoadCapabilityRequest,
        ) -> Result<Value, CoreError> {
            Ok(json!({"batchKey": request.batch.batch_key()?}))
        }

        async fn cdc_window(
            &self,
            _context: &DataPlaneInvocationContext,
            request: CdcWindowCapabilityRequest,
        ) -> Result<Value, CoreError> {
            Ok(json!({"shard": request.shard}))
        }
    }

    fn invocation(input: Value) -> Invocation {
        Invocation {
            node_id: "quality".into(),
            input,
            ..Invocation::default()
        }
    }

    fn valid_load_input() -> Value {
        json!({
            "batch": {
                "pipelineId": "orders",
                "logicalPartition": "0",
                "sourceSnapshot": {"kind": "snapshot", "id": "s", "taken_at": "t"},
                "startPosition": {"watermark": "1", "tieBreaker": "1", "sourceVersion": "v1"},
                "endPosition": {"watermark": "2", "tieBreaker": "2", "sourceVersion": "v1"},
                "destinationProfile": "warehouse"
            },
            "artifact": {"digest": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
            "destination": {"profile": "warehouse", "table": "orders"}
        })
    }

    struct FailingBackend;

    #[async_trait]
    impl DataPlaneCapabilityBackend for FailingBackend {
        async fn quality(
            &self,
            _context: &DataPlaneInvocationContext,
            _request: QualityCapabilityRequest,
        ) -> Result<Value, CoreError> {
            Err(StructuredError {
                code: "FLEKTOR.DATA_PLANE.QUALITY_FAILED".into(),
                message: "quality failed".into(),
                retryable: Some(true),
                details: vec![json!({"field": "email"})],
                ..StructuredError::new("", "")
            }
            .into_error())
        }

        async fn load(
            &self,
            _context: &DataPlaneInvocationContext,
            _request: LoadCapabilityRequest,
        ) -> Result<Value, CoreError> {
            Err(CoreError::Message {
                message: "load failed".into(),
            })
        }

        async fn cdc_window(
            &self,
            _context: &DataPlaneInvocationContext,
            _request: CdcWindowCapabilityRequest,
        ) -> Result<Value, CoreError> {
            Ok(json!({"ok": true}))
        }
    }

    #[tokio::test]
    async fn routes_versioned_capabilities_with_invocation_context() {
        let invocation = invocation(json!({
            "source": {"rows": 1},
            "schemaRef": schema_ref_value()
        }));
        let bridge = DataPlaneCapabilityInvoker::for_invocation(Arc::new(EchoBackend), &invocation);

        let result = bridge
            .invoke(DATA_PLANE_QUALITY_CAPABILITY, invocation.input)
            .await
            .expect("quality result");

        assert_eq!(result["nodeId"], "quality");
        assert_eq!(result["schemaRef"]["id"], "orders.v1");
    }

    #[tokio::test]
    async fn rejects_unknown_capability_and_plaintext_secret_reference() {
        let bridge = DataPlaneCapabilityInvoker::new(
            Arc::new(EchoBackend),
            DataPlaneInvocationContext {
                execution_id: "execution".into(),
                invocation_id: "invocation".into(),
                node_id: "load".into(),
                attempt: 1,
                idempotency_key: "idempotency".into(),
                metadata: BTreeMap::new(),
                secret_handles: Vec::new(),
                resource_refs: Vec::new(),
            },
        );

        let unknown = bridge
            .invoke("flektor.data_plane.unknown.v1", Value::Null)
            .await;
        assert_eq!(
            unknown.expect_err("unsupported").code,
            "CAPABILITY_UNAVAILABLE"
        );

        let invalid = bridge
            .invoke(
                DATA_PLANE_LOAD_CAPABILITY,
                json!({
                    "batch": {
                        "pipelineId": "orders",
                        "logicalPartition": "0",
                        "sourceSnapshot": {"kind": "snapshot", "id": "s", "takenAt": "t"},
                        "startPosition": {"watermark": "1", "tieBreaker": "1", "sourceVersion": "v1"},
                        "endPosition": {"watermark": "2", "tieBreaker": "2", "sourceVersion": "v1"},
                        "destinationProfile": "postgres.orders"
                    },
                    "artifact": {},
                    "destination": {
                        "profile": "postgres.orders",
                        "table": "public.orders",
                        "connectionString": "postgres://plaintext"
                    }
                }),
            )
            .await;
        assert_eq!(
            invalid.expect_err("plaintext secret must be rejected").code,
            "FLEKTOR.OPERATOR.INVALID_INVOCATION"
        );
    }

    #[tokio::test]
    async fn routes_load_and_cdc_window_after_validating_their_contracts() {
        // Arrange
        let invocation = invocation(Value::Null);
        let bridge = DataPlaneCapabilityInvoker::for_invocation(Arc::new(EchoBackend), &invocation);

        // Act
        let load = bridge
            .invoke(DATA_PLANE_LOAD_CAPABILITY, valid_load_input())
            .await
            .expect("load result");
        let cdc = bridge
            .invoke(
                DATA_PLANE_CDC_WINDOW_CAPABILITY,
                json!({
                    "subscriptionId": "subscription",
                    "pipelineId": "orders",
                    "sourceProfile": "postgres",
                    "shard": "0",
                    "maxChanges": 10
                }),
            )
            .await
            .expect("cdc result");

        // Assert
        assert_eq!(load["batchKey"].as_str().map(|value| value.len()), Some(70));
        assert_eq!(cdc["shard"], "0");
    }

    #[tokio::test]
    async fn rejects_invalid_quality_load_and_cdc_requests_before_backend_access() {
        // Arrange
        let bridge = DataPlaneCapabilityInvoker::new(
            Arc::new(EchoBackend),
            DataPlaneInvocationContext {
                execution_id: "execution".into(),
                invocation_id: "invocation".into(),
                node_id: "node".into(),
                attempt: 1,
                idempotency_key: "idempotency".into(),
                metadata: BTreeMap::new(),
                secret_handles: Vec::new(),
                resource_refs: Vec::new(),
            },
        );

        // Act
        let quality = bridge
            .invoke(
                DATA_PLANE_QUALITY_CAPABILITY,
                json!({"source": {}, "schemaRef": "", "schema": {}}),
            )
            .await;
        let load = bridge
            .invoke(
                DATA_PLANE_LOAD_CAPABILITY,
                json!({
                    "batch": {},
                    "artifact": null,
                    "destination": {"profile": "", "table": ""},
                    "quality": {"invalidRows": 1, "gate": {"name": "", "action": "fail"}, "deadLetterArtifact": null},
                    "cdc": {"subscriptionId": "", "pipelineId": "", "shard": "", "epoch": 0, "endPosition": null, "expectedStateRevision": -1}
                }),
            )
            .await;
        let cdc = bridge
            .invoke(
                DATA_PLANE_CDC_WINDOW_CAPABILITY,
                json!({"subscriptionId": "", "pipelineId": "p", "sourceProfile": "s", "shard": "0", "maxChanges": 0}),
            )
            .await;

        // Assert
        assert_eq!(
            quality.expect_err("schema must be exclusive").code,
            "FLEKTOR.DATA_PLANE.FAILED"
        );
        assert_eq!(
            load.expect_err("invalid load").code,
            "FLEKTOR.OPERATOR.INVALID_INVOCATION"
        );
        assert_eq!(
            cdc.expect_err("invalid cdc").code,
            "FLEKTOR.DATA_PLANE.FAILED"
        );
    }

    #[tokio::test]
    async fn preserves_structured_backend_errors_and_maps_plain_errors() {
        // Arrange
        let bridge = DataPlaneCapabilityInvoker::new(
            Arc::new(FailingBackend),
            DataPlaneInvocationContext {
                execution_id: "execution".into(),
                invocation_id: "invocation".into(),
                node_id: "node".into(),
                attempt: 1,
                idempotency_key: "idempotency".into(),
                metadata: BTreeMap::new(),
                secret_handles: Vec::new(),
                resource_refs: Vec::new(),
            },
        );

        // Act
        let quality = bridge
            .invoke(
                DATA_PLANE_QUALITY_CAPABILITY,
                json!({"source": {}, "schemaRef": schema_ref_value()}),
            )
            .await;
        let load = bridge
            .invoke(DATA_PLANE_LOAD_CAPABILITY, valid_load_input())
            .await;

        // Assert
        let quality = quality.expect_err("quality failure");
        assert_eq!(quality.code, "FLEKTOR.DATA_PLANE.QUALITY_FAILED");
        assert!(quality.retryable());
        assert_eq!(quality.details["items"][0]["field"], "email");
        assert_eq!(
            load.expect_err("load failure").code,
            "FLEKTOR.DATA_PLANE.FAILED"
        );
    }

    #[test]
    fn invocation_context_builds_a_node_context_from_metadata_and_defaults() {
        // Arrange
        let mut metadata = BTreeMap::new();
        metadata.insert("runId".into(), json!("run-7"));
        metadata.insert("workflowId".into(), json!("orders"));
        metadata.insert("namespace".into(), json!("tenant"));
        metadata.insert("environment".into(), json!("test"));
        metadata.insert(
            "scope".into(),
            json!({
                "organizationId": "org-7",
                "projectId": "project-7",
                "environment": "production"
            }),
        );
        let context = DataPlaneInvocationContext {
            execution_id: "execution".into(),
            invocation_id: "invocation".into(),
            node_id: "node".into(),
            attempt: 3,
            idempotency_key: "idempotency".into(),
            metadata,
            secret_handles: vec!["PG_URL".into()],
            resource_refs: vec!["profile".into()],
        };

        // Act
        let node = context.node_context().expect("node context");
        let default_context = DataPlaneInvocationContext {
            execution_id: "execution".into(),
            invocation_id: "invocation".into(),
            node_id: "node".into(),
            attempt: 1,
            idempotency_key: "idempotency".into(),
            metadata: BTreeMap::new(),
            secret_handles: Vec::new(),
            resource_refs: Vec::new(),
        }
        .node_context()
        .expect("default node context");

        // Assert
        assert_eq!(node.execution.execution.execution_id, "execution");
        assert_eq!(node.execution.invocation_id, "invocation");
        assert_eq!(node.execution.attempt, 3);
        assert_eq!(node.execution.workflow_id, "orders");
        assert_eq!(node.execution.namespace, "tenant");
        assert_eq!(node.execution.scope.organization_id, "org-7");
        assert_eq!(node.execution.scope.project_id, "project-7");
        assert_eq!(node.execution.scope.environment, "test");
        assert_eq!(node.execution.metadata["nodeId"], "node");
        assert_eq!(
            default_context.execution.execution.execution_id,
            "execution"
        );
    }

    #[tokio::test]
    async fn validates_optional_payloads_and_maps_each_invocation_failure() {
        // Arrange
        let mut complete_invocation = invocation(Value::Null);
        complete_invocation.execution_id = "execution".into();
        complete_invocation.invocation_id = "invocation".into();
        complete_invocation.attempt = 2;
        complete_invocation.idempotency_key = "idempotency".into();
        complete_invocation.secret_handles = vec!["PG".into()];
        complete_invocation.resource_refs = vec!["warehouse".into()];
        complete_invocation
            .metadata
            .insert("runId".into(), json!(42));
        let bridge =
            DataPlaneCapabilityInvoker::for_invocation(Arc::new(EchoBackend), &complete_invocation);
        let mut load_with_secret = valid_load_input();
        load_with_secret["destination"]["connectionString"] = json!("@secret.PG");
        let mut null_artifact = valid_load_input();
        null_artifact["artifact"] = Value::Null;
        let mut empty_destination = valid_load_input();
        empty_destination["destination"]["profile"] = json!(" ");
        let mut null_dead_letter = valid_load_input();
        null_dead_letter["quality"] = json!({
            "invalidRows": 1,
            "gate": {"name": "orders", "action": "warn", "maxInvalidRows": 0},
            "deadLetterArtifact": null
        });
        let mut invalid_cdc = valid_load_input();
        invalid_cdc["cdc"] = json!({
            "subscriptionId": "subscription",
            "pipelineId": "orders",
            "shard": "0",
            "epoch": 0,
            "endPosition": null,
            "expectedStateRevision": 0
        });
        let mut null_dead_letter_request: LoadCapabilityRequest =
            serde_json::from_value(valid_load_input()).expect("load request");
        null_dead_letter_request.quality = Some(LoadQualityPolicy {
            invalid_rows: 1,
            gate: QualityGate {
                name: "orders".into(),
                action: QualityAction::Warn,
                max_invalid_rows: Some(0),
            },
            dead_letter_artifact: Some(Value::Null),
        });

        // Act
        let converted = DataPlaneInvocationContext::from(&complete_invocation);
        let malformed_quality = bridge
            .invoke(DATA_PLANE_QUALITY_CAPABILITY, Value::Null)
            .await;
        let missing_source = bridge
            .invoke(
                DATA_PLANE_QUALITY_CAPABILITY,
                json!({"source": null, "schemaRef": schema_ref_value()}),
            )
            .await;
        let missing_schema = bridge
            .invoke(
                DATA_PLANE_QUALITY_CAPABILITY,
                json!({"source": {}, "schema": null}),
            )
            .await;
        let empty_schema_ref = bridge
            .invoke(
                DATA_PLANE_QUALITY_CAPABILITY,
                json!({"source": {}, "schemaRef": " "}),
            )
            .await;
        let empty_quarantine = bridge
            .invoke(
                DATA_PLANE_QUALITY_CAPABILITY,
                json!({
                    "source": {},
                    "schemaRef": schema_ref_value(),
                    "quarantine": {"profile": "", "key": "dead-letter"}
                }),
            )
            .await;
        let malformed_load = bridge.invoke(DATA_PLANE_LOAD_CAPABILITY, Value::Null).await;
        let artifact_error = bridge
            .invoke(DATA_PLANE_LOAD_CAPABILITY, null_artifact)
            .await;
        let destination_error = bridge
            .invoke(DATA_PLANE_LOAD_CAPABILITY, empty_destination)
            .await;
        let dead_letter_error = bridge
            .invoke(DATA_PLANE_LOAD_CAPABILITY, null_dead_letter)
            .await;
        let dead_letter_validation = null_dead_letter_request.validate();
        let cdc_error = bridge.invoke(DATA_PLANE_LOAD_CAPABILITY, invalid_cdc).await;
        let secret_load = bridge
            .invoke(DATA_PLANE_LOAD_CAPABILITY, load_with_secret)
            .await;
        let malformed_cdc = bridge
            .invoke(DATA_PLANE_CDC_WINDOW_CAPABILITY, Value::Null)
            .await;
        let failing_bridge =
            DataPlaneCapabilityInvoker::new(Arc::new(FailingBackend), converted.clone());
        let failing_cdc = failing_bridge
            .invoke(
                DATA_PLANE_CDC_WINDOW_CAPABILITY,
                json!({
                    "subscriptionId": "subscription",
                    "pipelineId": "orders",
                    "sourceProfile": "postgres",
                    "shard": "0",
                    "maxChanges": 1
                }),
            )
            .await;
        let default_error =
            core_error_to_operator_error(StructuredError::new("", "failed").into_error());

        // Assert
        assert_eq!(converted.resource_refs, vec!["warehouse"]);
        assert_eq!(converted.secret_handles, vec!["PG"]);
        assert!(malformed_quality.is_err());
        assert!(missing_source.is_err());
        assert!(missing_schema.is_err());
        assert!(empty_schema_ref.is_err());
        assert!(empty_quarantine.is_err());
        assert!(malformed_load.is_err());
        assert!(artifact_error.is_err());
        assert!(destination_error.is_err());
        assert!(dead_letter_error.is_ok());
        assert!(dead_letter_validation.is_err());
        assert!(cdc_error.is_err());
        assert!(secret_load.is_ok());
        assert!(malformed_cdc.is_err());
        assert_eq!(failing_cdc.expect("failing backend"), json!({"ok": true}));
        assert_eq!(default_error.code, "FLEKTOR.DATA_PLANE.FAILED");
        assert!(!default_error.retryable());
    }
}

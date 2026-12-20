use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::ports::{BlobInput, BlobRef, DURABLE_ACTIVATION_CAPABILITIES_V1};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as EngineGeneralPurposeURLSAFENOPAD;
use chrono::{DateTime, Utc};
use futures::Stream;
use serde_json::Value;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::pin::Pin;

#[derive(Clone, Debug)]
pub struct PortBridgeCallContext {
    pub request_id: String,
    pub correlation_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub attempt: u32,
    pub deadline_at: Option<DateTime<Utc>>,
    pub trace_context: Option<Value>,
    pub principal: Option<Value>,
    pub baggage: Option<Value>,
    pub metadata: Option<Value>,
}

impl PortBridgeCallContext {
    pub fn from_node(context: &NodeContext) -> Self {
        let mut metadata = context.execution.metadata.clone();
        let namespace = context.execution.scope.project_id.clone();
        let (organization_id, project_id) =
            decoded_product_scope(&namespace).unwrap_or_else(|| {
                (
                    context.execution.scope.organization_id.clone(),
                    context.execution.scope.project_id.clone(),
                )
            });
        metadata.insert("organizationId".into(), Value::String(organization_id));
        metadata.insert("projectId".into(), Value::String(project_id));
        metadata.insert(
            "environment".into(),
            Value::String(context.execution.scope.environment.clone()),
        );
        Self {
            request_id: format!(
                "{}:{}",
                context.execution.execution.execution_id, context.execution.invocation_id
            ),
            correlation_id: non_empty(context.execution.trace_id.clone()),
            idempotency_key: non_empty(context.execution.idempotency_key.clone()),
            attempt: context.execution.attempt.max(0) as u32,
            deadline_at: context.execution.deadline_at,
            trace_context: Some(serde_json::json!({
                "traceId": context.execution.trace_id,
                "spanId": context.execution.span_id,
                "tracestate": context.execution.tracestate,
            })),
            principal: serde_json::to_value(&context.execution.principal).ok(),
            baggage: serde_json::to_value(&context.execution.baggage).ok(),
            metadata: Some(Value::Object(metadata)),
        }
    }
}

#[derive(Clone, Debug)]
pub struct PortBridgeRequest {
    pub version: String,
    pub call_id: String,
    pub port: String,
    pub operation: String,
    pub args: Value,
    pub context: PortBridgeCallContext,
}

impl PortBridgeRequest {
    pub fn new(
        context: &NodeContext,
        port: impl Into<String>,
        operation: impl Into<String>,
        args: Value,
    ) -> Self {
        let port = port.into();
        let operation = operation.into();
        let metadata = PortBridgeCallContext::from_node(context);
        let call_id = format!("{}:{}:{}", metadata.request_id, port, operation);
        Self {
            version: "1".into(),
            call_id,
            port,
            operation,
            args,
            context: metadata,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct PortBridgeHealth {
    pub ok: bool,
    pub status: String,
    pub reason: Option<String>,
}

pub const PORT_BRIDGE_CAPABILITY_ATOMIC_COMMIT_V1: &str = "executionStore.atomic_commit.v1";
pub const PORT_BRIDGE_CAPABILITY_IDEMPOTENT_COMMIT_V1: &str = "executionStore.idempotent_commit.v1";
pub const PORT_BRIDGE_CAPABILITY_REPLAY_V1: &str = "executionStore.replay.v1";
pub const PORT_BRIDGE_CAPABILITY_LEASES_V1: &str = "executionStore.leases.v1";
pub const PORT_BRIDGE_CAPABILITY_OUTBOX_V1: &str = "executionStore.outbox.v1";
pub const PORT_BRIDGE_CAPABILITY_QUEUE_DELIVERY_V1: &str = "jobQueue.durable_delivery.v1";
pub const PORT_BRIDGE_CAPABILITY_QUEUE_REDELIVERY_V1: &str = "jobConsumer.redelivery.v1";
pub const PORT_BRIDGE_CAPABILITY_QUEUE_ACK_V1: &str = "jobConsumer.fenced_acknowledgement.v1";
pub const PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_SCOPE_V1: &str =
    "executionStore.control_receipts.scoped.v1";
pub const PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FINGERPRINT_V1: &str =
    "executionStore.control_receipts.fingerprint.v1";
pub const PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FENCING_V1: &str =
    "executionStore.control_receipts.fencing.v1";
pub const PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_RENEWAL_V1: &str =
    "executionStore.control_receipts.lease_renewal.v1";
pub const PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_ATOMIC_JOURNAL_V1: &str =
    "executionStore.control_receipts.atomic_journal_commit.v1";

const REQUIRED_DURABLE_PORTS: &[&str] =
    &["executionStore", "stateStore", "jobQueue", "jobConsumer"];
const REQUIRED_DURABLE_CAPABILITIES: &[&str] = &[
    PORT_BRIDGE_CAPABILITY_ATOMIC_COMMIT_V1,
    PORT_BRIDGE_CAPABILITY_IDEMPOTENT_COMMIT_V1,
    PORT_BRIDGE_CAPABILITY_REPLAY_V1,
    PORT_BRIDGE_CAPABILITY_LEASES_V1,
    PORT_BRIDGE_CAPABILITY_OUTBOX_V1,
    PORT_BRIDGE_CAPABILITY_QUEUE_DELIVERY_V1,
    PORT_BRIDGE_CAPABILITY_QUEUE_REDELIVERY_V1,
    PORT_BRIDGE_CAPABILITY_QUEUE_ACK_V1,
    PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_SCOPE_V1,
    PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FINGERPRINT_V1,
    PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FENCING_V1,
    PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_RENEWAL_V1,
    PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_ATOMIC_JOURNAL_V1,
];

/// Checks the minimum durable port and guarantee declarations before selecting a remote bridge.
pub async fn validate_durable_port_bridge(
    transport: &dyn PortBridgeTransport,
    engine_membership: bool,
) -> Result<Vec<String>, CoreError> {
    validate_durable_port_bridge_with_activation(transport, engine_membership, false).await
}

/// Checks durable Host ports and, when Worker activations are enabled, the exact activation v1
/// operations and guarantees before a Host starts admitting work.
pub async fn validate_durable_port_bridge_with_activation(
    transport: &dyn PortBridgeTransport,
    engine_membership: bool,
    durable_activation: bool,
) -> Result<Vec<String>, CoreError> {
    let health = transport.health().await?;
    if !health.ok {
        return Err(CoreError::Store {
            reason: format!(
                "port bridge is not healthy ({}): {}",
                health.status, "<redacted>"
            ),
        });
    }
    let capabilities = transport.capabilities_detailed().await?;
    let missing = missing_durable_port_bridge_capabilities(
        &capabilities,
        engine_membership,
        durable_activation,
    );
    if !missing.is_empty() {
        return Err(CoreError::Store {
            reason: format!(
                "port bridge is missing required durable capabilities: {}",
                missing.join(", ")
            ),
        });
    }
    Ok(capabilities)
}

fn missing_durable_port_bridge_capabilities(
    capabilities: &[String],
    engine_membership: bool,
    durable_activation: bool,
) -> Vec<&'static str> {
    let available = capabilities
        .iter()
        .map(String::as_str)
        .collect::<CollectionsBTreeSet<_>>();
    let activation_capabilities: &[&str] = if durable_activation {
        DURABLE_ACTIVATION_CAPABILITIES_V1
    } else {
        &[]
    };
    REQUIRED_DURABLE_PORTS
        .iter()
        .chain(REQUIRED_DURABLE_CAPABILITIES.iter())
        .copied()
        .chain(engine_membership.then_some("engineMembership"))
        .chain(durable_activation.then_some("durableActivation"))
        .chain(activation_capabilities.iter().copied())
        .filter(|required| !available.contains(required))
        .collect()
}

#[derive(Debug)]
pub enum PortBridgeStreamEvent {
    Opened { stream_id: String },
    Item { sequence: u64, payload: Value },
    Completed { sequence: u64 },
    Error(CoreError),
}

pub type PortBridgeStream =
    Pin<Box<dyn Stream<Item = Result<PortBridgeStreamEvent, CoreError>> + Send>>;

#[async_trait]
pub trait PortBridgeTransport: Send + Sync {
    async fn invoke(&self, request: PortBridgeRequest) -> Result<Value, CoreError>;

    async fn put_blob(
        &self,
        _context: &NodeContext,
        _blob: BlobInput,
    ) -> Result<BlobRef, CoreError> {
        Err(CoreError::Message {
            message: "chunked blob upload is not supported".into(),
        })
    }

    async fn get_blob(
        &self,
        _context: &NodeContext,
        _reference: &BlobRef,
    ) -> Result<Vec<u8>, CoreError> {
        Err(CoreError::Message {
            message: "chunked blob download is not supported".into(),
        })
    }

    async fn capabilities(&self) -> Result<Vec<String>, CoreError>;

    async fn capabilities_detailed(&self) -> Result<Vec<String>, CoreError> {
        self.capabilities().await
    }

    async fn health(&self) -> Result<PortBridgeHealth, CoreError>;

    async fn open_stream(
        &self,
        _request: PortBridgeRequest,
        _initial_credit: u32,
    ) -> Result<PortBridgeStream, CoreError> {
        Err(CoreError::Message {
            message: "streaming is not supported".into(),
        })
    }

    async fn close(&self) -> Result<(), CoreError> {
        Ok(())
    }
}

fn non_empty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

fn decoded_product_scope(namespace: &str) -> Option<(String, String)> {
    let mut parts = namespace.split('.');
    if parts.next()? != "ps1" {
        return None;
    }
    let organization = EngineGeneralPurposeURLSAFENOPAD
        .decode(parts.next()?)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())?;
    let project = EngineGeneralPurposeURLSAFENOPAD
        .decode(parts.next()?)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())?;
    parts.next().is_none().then_some((organization, project))
}

#[cfg(test)]
mod tests {
    use super::REQUIRED_DURABLE_CAPABILITIES;
    use crate::port_bridge::{
        PORT_BRIDGE_CAPABILITY_ATOMIC_COMMIT_V1,
        PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_ATOMIC_JOURNAL_V1,
        PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FENCING_V1,
        PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FINGERPRINT_V1,
        PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_RENEWAL_V1,
        PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_SCOPE_V1,
        PORT_BRIDGE_CAPABILITY_IDEMPOTENT_COMMIT_V1, PORT_BRIDGE_CAPABILITY_LEASES_V1,
        PORT_BRIDGE_CAPABILITY_OUTBOX_V1, PORT_BRIDGE_CAPABILITY_QUEUE_ACK_V1,
        PORT_BRIDGE_CAPABILITY_QUEUE_DELIVERY_V1, PORT_BRIDGE_CAPABILITY_QUEUE_REDELIVERY_V1,
        PORT_BRIDGE_CAPABILITY_REPLAY_V1, decoded_product_scope,
        missing_durable_port_bridge_capabilities,
    };
    use crate::ports::DURABLE_ACTIVATION_CAPABILITIES_V1;

    #[test]
    fn decodes_product_scope_namespace() {
        // Arrange
        let namespace = "ps1.YmVuY2htYXJrLW9yZw.YmVuY2htYXJrLXByb2plY3Q";

        // Act
        let scope = decoded_product_scope(namespace);

        // Assert
        assert_eq!(
            scope,
            Some(("benchmark-org".into(), "benchmark-project".into()))
        );
    }

    #[test]
    fn rejects_non_product_scope_namespace() {
        // Arrange
        let namespace = "benchmark-org";

        // Act
        let scope = decoded_product_scope(namespace);

        // Assert
        assert_eq!(scope, None);
    }

    #[test]
    fn durable_bridge_capabilities_require_atomic_journal_receipts_and_fenced_queue_guarantees() {
        let mut capabilities = vec![
            "executionStore".to_owned(),
            "stateStore".to_owned(),
            "jobQueue".to_owned(),
            "jobConsumer".to_owned(),
            "engineMembership".to_owned(),
            PORT_BRIDGE_CAPABILITY_ATOMIC_COMMIT_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_IDEMPOTENT_COMMIT_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_REPLAY_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_LEASES_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_OUTBOX_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_QUEUE_DELIVERY_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_QUEUE_REDELIVERY_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_QUEUE_ACK_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_SCOPE_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FINGERPRINT_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_FENCING_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_RENEWAL_V1.to_owned(),
            PORT_BRIDGE_CAPABILITY_CONTROL_RECEIPT_ATOMIC_JOURNAL_V1.to_owned(),
        ];

        assert!(missing_durable_port_bridge_capabilities(&capabilities, true, false).is_empty());
        capabilities.retain(|capability| capability != PORT_BRIDGE_CAPABILITY_LEASES_V1);
        assert_eq!(
            missing_durable_port_bridge_capabilities(&capabilities, true, false),
            vec![PORT_BRIDGE_CAPABILITY_LEASES_V1]
        );
        assert!(
            missing_durable_port_bridge_capabilities(&capabilities, false, false)
                .contains(&PORT_BRIDGE_CAPABILITY_LEASES_V1)
        );
    }

    #[test]
    fn durable_bridge_requires_exact_activation_v1_only_when_workers_are_enabled() {
        // Arrange
        let mut capabilities = vec![
            "executionStore".to_owned(),
            "stateStore".to_owned(),
            "jobQueue".to_owned(),
            "jobConsumer".to_owned(),
        ];
        capabilities.extend(
            REQUIRED_DURABLE_CAPABILITIES
                .iter()
                .map(|value| (*value).into()),
        );

        // Act
        let optional_missing =
            missing_durable_port_bridge_capabilities(&capabilities, false, false);
        capabilities.push("durableActivation".into());
        capabilities.extend(
            DURABLE_ACTIVATION_CAPABILITIES_V1
                .iter()
                .map(|capability| (*capability).into()),
        );
        let complete = missing_durable_port_bridge_capabilities(&capabilities, false, true);
        capabilities.retain(|capability| capability != "durableActivation.recoverExpired.v1");
        let incompatible = missing_durable_port_bridge_capabilities(&capabilities, false, true);

        // Assert
        assert!(optional_missing.is_empty());
        assert!(complete.is_empty());
        assert_eq!(incompatible, vec!["durableActivation.recoverExpired.v1"]);
    }
}

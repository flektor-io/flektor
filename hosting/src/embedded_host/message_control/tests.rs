#[cfg(feature = "code")]
use super::CodeSignalDelivery;
use super::{
    EmbeddedControlHost, GraphQueryEvaluation, GraphSignalDelivery, MAX_MESSAGE_DEADLINE_MS,
};
use std::collections::BTreeMap;
use std::future::pending;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::advance as TimeAdvance;

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::contracts::ports::{
    AuthorizationDecision, AuthorizationDenyReason, AuthorizationPort, AuthorizationRequest,
    OpenWait,
};
use crate::domain::context::{DefinitionHash, ExecutionContext};
use crate::domain::error::{CoreError, ErrorCode, FlektorError};
use crate::domain::node::{NodeDefinition, Operation, SubscriptionState};
use crate::domain::state::{ExecutionView, FeatureDecisionSnapshot, Timeline};
use crate::domain::workflow::{
    ExecutionProgramRef, MessageHandlerDefinition, ValueExpression, WorkflowDocument,
    WorkflowStatus,
};
use crate::engine_api::service::protocol::DEFAULT_MAX_PAYLOAD_BYTES;
use crate::engine_core::host::HostBuilder;
use crate::engine_core::internal::{ExecutionRef, FlektorRuntime};
use crate::protocol_impl::control::{ControlErrorCode, ControlRequestContext};
use crate::protocol_impl::flektor_control_v1 as pb;

struct DenyAuthorization;

struct PendingAuthorization;

pub(super) fn graph_view(owner_key: &str) -> ExecutionView {
    let mut document = WorkflowDocument::default();
    document.workflow.id = "workflow".into();
    document.handlers.push(MessageHandlerDefinition::Signal {
        name: "refresh".into(),
        node: "wait".into(),
        payload: ValueExpression::Path("$.payload.event".into()),
    });
    document.nodes.push(NodeDefinition {
        id: "wait".into(),
        operation: Operation::WaitEvent,
        input: json!({
            "eventName": "workflow.refresh",
            "correlationKey": "order-17"
        })
        .as_object()
        .cloned()
        .expect("wait input"),
        ..Default::default()
    });
    ExecutionView {
        schema_version: 1,
        engine_semantics: Default::default(),
        pinned_protocol: None,
        program: Some(ExecutionProgramRef {
            owner_key: owner_key.into(),
            workflow_revision: "revision".into(),
            protocol: None,
        }),
        random_seed: None,
        generation: 0,
        execution: ExecutionRef::new("execution", "run").expect("execution"),
        target: Default::default(),
        definition: Arc::new(document),
        definition_hash: DefinitionHash::legacy_empty(),
        event: Default::default(),
        context: Default::default(),
        config: Default::default(),
        feature_decision_catalog_digest: Default::default(),
        runtime_config_revision: None,
        runtime_config_fingerprint: None,
        feature_decision_snapshot: FeatureDecisionSnapshot::empty(),
        extensions_state: Default::default(),
        workflow_extension_state: Default::default(),
        workflow_circuit_admission: None,
        workflow_extension_journal_changes: Default::default(),
        extension_versions: Default::default(),
        variables: Default::default(),
        state: Default::default(),
        kv_state: Default::default(),
        status: WorkflowStatus::Running,
        revision: 7,
        pending_invocations: Default::default(),
        metadata: ExecutionContext::default(),
        started_at: None,
        finished_at: None,
        termination_error: None,
        retention: None,
        timeline: Timeline::default().into(),
        timeline_boundary: None,
        incidents: Vec::new(),
        nodes: BTreeMap::new().into(),
        hook_results: Vec::new(),
        control: Default::default(),
        pins: Default::default(),
    }
}

#[async_trait]
impl AuthorizationPort for DenyAuthorization {
    async fn authorize(
        &self,
        _request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        Ok(AuthorizationDecision::Deny {
            decision_id: "message-denied".into(),
            reason: AuthorizationDenyReason::PermissionDenied,
        })
    }
}

#[async_trait]
impl AuthorizationPort for PendingAuthorization {
    async fn authorize(
        &self,
        _request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        pending().await
    }
}

#[test]
fn deadline_is_bounded_and_zero_selects_the_default() {
    // Arrange
    let maximum = MAX_MESSAGE_DEADLINE_MS;

    // Act
    let default = EmbeddedControlHost::message_deadline(0);
    let at_maximum = EmbeddedControlHost::message_deadline(maximum);
    let above_maximum = EmbeddedControlHost::message_deadline(maximum + 1);

    // Assert
    assert_eq!(
        default.expect("default deadline").as_millis(),
        u128::from(maximum)
    );
    assert_eq!(
        at_maximum.expect("maximum deadline").as_millis(),
        u128::from(maximum)
    );
    assert!(above_maximum.is_err());
}

#[test]
fn payload_requires_json_and_rejects_invalid_json() {
    // Arrange
    let payload = br#"{"ok":true}"#;

    // Act
    let parsed = EmbeddedControlHost::parse_payload(payload, "application/json");
    let unsupported = EmbeddedControlHost::parse_payload(payload, "application/cbor");
    let invalid = EmbeddedControlHost::parse_payload(b"{", "application/json");

    // Assert
    assert_eq!(parsed.expect("valid JSON payload")["ok"], true);
    assert!(unsupported.is_err());
    assert!(invalid.is_err());
}

#[test]
fn payload_and_idempotency_limits_return_typed_errors() {
    // Arrange
    let oversized = vec![b' '; DEFAULT_MAX_PAYLOAD_BYTES + 1];
    let accepted_key = "k".repeat(256);
    let oversized_key = "k".repeat(257);

    // Act
    let payload_error = EmbeddedControlHost::parse_payload(&oversized, "application/json")
        .expect_err("oversized payload is rejected");
    let accepted = EmbeddedControlHost::validate_idempotency_key(&accepted_key);
    let key_error = EmbeddedControlHost::validate_idempotency_key(&oversized_key);

    // Assert
    assert_eq!(
        payload_error.envelope.code,
        ErrorCode::MessagePayloadTooLarge
    );
    assert!(accepted.is_ok());
    assert!(key_error.is_err());
}

#[tokio::test]
async fn denied_control_identity_is_rejected_before_durable_routing() {
    // Arrange
    let token = "a".repeat(64);
    let runtime = FlektorRuntime::from_host(
        HostBuilder::in_memory()
            .authorization(Arc::new(DenyAuthorization))
            .build()
            .expect("Host builds"),
    )
    .expect("runtime builds");
    let host =
        EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host builds");
    let request = pb::SendSignalRequest {
        scope: Some(pb::Scope {
            organization: "test-org".into(),
            project: "tenant".into(),
            environment: "test".into(),
        }),
        execution: Some(pb::ExecutionRef {
            execution_id: "execution-1".into(),
            run_id: "run-1".into(),
        }),
        idempotency_key: "signal-1".into(),
        name: "refresh".into(),
        payload: br#"{}"#.to_vec(),
        content_type: "application/json".into(),
        deadline_ms: 1_000,
    };

    // Act
    let result = host
        .handle_send_signal(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            request,
        )
        .await;

    // Assert
    let error = result.expect_err("authorization policy denies before routing");
    assert_eq!(error.code, ControlErrorCode::PermissionDenied);
    assert_eq!(error.envelope.code, ErrorCode::AuthorizationDenied);
}

#[tokio::test]
async fn signal_requires_durable_authority_before_acceptance() {
    // Arrange
    let token = "a".repeat(64);
    let runtime = FlektorRuntime::from_host(HostBuilder::in_memory().build().expect("Host builds"))
        .expect("runtime builds");
    let host =
        EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host builds");
    host.grant_test_organization(&token, "test-org");
    let request = pb::SendSignalRequest {
        scope: Some(pb::Scope {
            organization: "test-org".into(),
            project: "tenant".into(),
            environment: "test".into(),
        }),
        execution: Some(pb::ExecutionRef {
            execution_id: "execution-1".into(),
            run_id: "run-1".into(),
        }),
        idempotency_key: "signal-1".into(),
        name: "refresh".into(),
        payload: br#"{}"#.to_vec(),
        content_type: "application/json".into(),
        deadline_ms: 1_000,
    };

    // Act
    let result = host
        .handle_send_signal(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            request,
        )
        .await;

    // Assert
    let error = result.expect_err("signal cannot be accepted without durable authority");
    assert_eq!(error.envelope.code, ErrorCode::DurableAuthorityRequired);
}

#[test]
fn graph_signal_delivery_resolves_the_declared_wait_node_and_payload() {
    // Arrange
    let view = graph_view("graph");

    // Act
    let delivery = GraphSignalDelivery::resolve(
        &view,
        "refresh",
        &json!({"event": {"orderId": "o-17"}}),
        &[],
    )
    .expect("declared signal resolves")
    .expect("Graph delivery is available");

    // Assert
    assert_eq!(delivery.node, "wait");
    assert_eq!(delivery.event_name, "workflow.refresh");
    assert_eq!(delivery.correlation_key, "order-17");
    assert_eq!(Value::Object(delivery.payload), json!({"orderId": "o-17"}));
}

#[test]
fn graph_query_reads_the_committed_snapshot_and_reports_its_revision() {
    // Arrange
    let mut view = graph_view("graph");
    view.variables = json!({"count": 17})
        .as_object()
        .cloned()
        .expect("variables")
        .into();
    view.definition = Arc::new({
        let mut definition = (*view.definition).clone();
        definition.handlers.push(MessageHandlerDefinition::Query {
            name: "count".into(),
            result: ValueExpression::Path("$.snapshot.variables.count".into()),
        });
        definition
    });

    // Act
    let result = GraphQueryEvaluation::resolve(&view, "count", &json!({}))
        .expect("declared query evaluates")
        .expect("Graph query is available");

    // Assert
    assert_eq!(result.value, json!(17));
    assert_eq!(result.observed_revision, 7);
}

#[test]
fn graph_query_rejects_an_undeclared_handler() {
    // Arrange
    let view = graph_view("graph");

    // Act
    let result = GraphQueryEvaluation::resolve(&view, "missing", &json!({}));

    // Assert
    assert!(matches!(result, Err(CoreError::MessageHandlerUnavailable)));
}

#[test]
fn graph_signal_delivery_uses_the_active_wait_correlation() {
    // Arrange
    let view = graph_view("graph");
    let open_waits = [OpenWait {
        node: "wait".into(),
        event: "workflow.refresh.active".into(),
        correlation: "active-order".into(),
        expires_at: None,
        state: SubscriptionState::Pending,
        registered_at: Default::default(),
    }];

    // Act
    let delivery = GraphSignalDelivery::resolve(
        &view,
        "refresh",
        &json!({"event": {"orderId": "o-17"}}),
        &open_waits,
    )
    .expect("active signal resolves")
    .expect("Graph delivery is available");

    // Assert
    assert_eq!(delivery.event_name, "workflow.refresh.active");
    assert_eq!(delivery.correlation_key, "active-order");
}

#[test]
fn graph_signal_event_id_is_stable_and_scoped_to_execution() {
    // Arrange
    let execution = ExecutionRef::new("execution", "run").expect("execution");
    let other_execution = ExecutionRef::new("other", "run").expect("execution");

    // Act
    let first = GraphSignalDelivery::event_id(&execution, "request-1");
    let retry = GraphSignalDelivery::event_id(&execution, "request-1");
    let other = GraphSignalDelivery::event_id(&other_execution, "request-1");

    // Assert
    assert_eq!(first, retry);
    assert_ne!(first, other);
}

#[cfg(feature = "code")]
#[test]
fn code_signal_delivery_is_left_to_the_code_handler_route() {
    // Arrange
    let view = graph_view("code");

    // Act
    let delivery = GraphSignalDelivery::resolve(&view, "refresh", &json!({}), &[]);

    // Assert
    assert!(delivery.expect("Code route remains valid").is_none());
}

#[cfg(feature = "code")]
#[test]
fn undeclared_code_signal_is_rejected_before_ingress() {
    // Arrange
    let view = graph_view("code");

    // Act
    let result = CodeSignalDelivery::resolve(&view, "refresh", &json!({}), false);

    // Assert
    assert!(matches!(result, Err(CoreError::MessageHandlerUnavailable)));
}

#[cfg(feature = "code")]
#[test]
fn declared_code_signal_routes_the_original_json_payload() {
    // Arrange
    let mut view = graph_view("code");
    Arc::make_mut(&mut view.definition).workflow.entry = vec!["wait".into()];
    let payload = json!({"event": {"orderId": "o-17"}});

    // Act
    let delivery = CodeSignalDelivery::resolve(&view, "refresh", &payload, true)
        .expect("Code signal resolves")
        .expect("Code delivery is available");

    // Assert
    assert_eq!(Value::Object(delivery.payload), payload);
}

#[test]
fn graph_signal_payload_must_be_an_object_before_acceptance() {
    // Arrange
    let view = graph_view("graph");

    // Act
    let result = GraphSignalDelivery::resolve(&view, "refresh", &json!({"event": "bad"}), &[]);

    // Assert
    assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
}

#[tokio::test(start_paused = true)]
async fn request_deadline_cancels_a_pending_authorization() {
    // Arrange
    let token = "a".repeat(64);
    let runtime = FlektorRuntime::from_host(
        HostBuilder::in_memory()
            .authorization(Arc::new(PendingAuthorization))
            .build()
            .expect("Host builds"),
    )
    .expect("runtime builds");
    let host =
        EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host builds");
    let request = pb::SendSignalRequest {
        scope: Some(pb::Scope {
            organization: "test-org".into(),
            project: "tenant".into(),
            environment: "test".into(),
        }),
        execution: Some(pb::ExecutionRef {
            execution_id: "execution-1".into(),
            run_id: "run-1".into(),
        }),
        idempotency_key: "signal-1".into(),
        name: "refresh".into(),
        payload: br#"{}"#.to_vec(),
        content_type: "application/json".into(),
        deadline_ms: 1,
    };
    let host_for_call = Arc::clone(&host);
    let call = tokio::spawn(async move {
        host_for_call
            .handle_send_signal(
                ControlRequestContext {
                    authorization: Some(format!("Bearer {token}")),
                },
                request,
            )
            .await
    });

    // Act
    TaskYieldNow().await;
    TimeAdvance(Duration::from_millis(1)).await;
    let result = call.await.expect("control call completes");

    // Assert
    assert_eq!(
        result
            .expect_err("deadline cancels pending authorization")
            .code,
        ControlErrorCode::DeadlineExceeded
    );
}

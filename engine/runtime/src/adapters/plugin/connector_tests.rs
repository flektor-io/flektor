use super::{
    CapabilityConnectorKey, EgressAuthorizerConnectorKey, EgressAwareCapabilityInvoker,
    InvocationCancellationBridge, bounded_download_stream, egress_request,
    map_capability_operator_error, resolve_invocation_egress, transfer_limit_exceeded,
};
use crate::adapters::plugin::connector::{RuntimeInvocationReservation, invocation_from_native};
use crate::adapters::tenant_egress_policy::VolatileTenantEgressPolicy;
use crate::contracts::ports::{
    AUDIT_APPEND_CAPABILITY, AUDIT_TRUSTED_CONTEXT_METADATA_KEY, EgressAuthorizer, EgressError,
    EgressPolicy, EgressRequest, EgressResolver, Error, ExternalExecutionLease,
    ExternalExecutionReservationConnectorKey, ExternalExecutionReservationError,
    ExternalExecutionReservationPort, ExternalExecutionReservationRequest,
    HostConnectorExecutionCatalog, HostConnectorExecutionCatalogConnectorKey,
    HostJournaledOperation, NodeRuntime, OriginRule, PinnedAddresses, PolicyEgressAuthorizer,
    SwappableEgressAuthorizer, TenantEgressPolicyPort,
};
use crate::domain::context::{
    Baggage, ExecutionId, NodeContext, Principal, PrincipalKind, ProductScope, RunId,
};
use crate::domain::error::{ErrorCode, FailureBehavior, RetryHint};
use crate::domain::node::{NodeDefinition, ResolvedInput};
use crate::domain::runtime::TraceContext;
use async_trait::async_trait;
use flektor_plugin_sdk as connector;
use flektor_plugin_sdk::{
    ArtifactReadStream, CAPABILITY_PROVIDER_CONTRACT_VERSION, CancellationContext,
    CapabilityDescriptor, CapabilityInvocationContext, CapabilityInvocationRequest,
    CapabilityInvoker, CapabilitySecretMode, ConnectorErrorKind, ConnectorHostContext,
    EGRESS_DENIED, EGRESS_UNAVAILABLE, InvocationReservation, OperatorError,
};
use futures::{StreamExt, stream};
use serde_json::{Value, json, to_vec};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Mutex as SyncMutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration as TimeDuration;
use tokio::time::timeout as TimeTimeout;
use url::Url;

#[derive(Default)]
struct ReservationTestCounts {
    releases: AtomicUsize,
    drops: AtomicUsize,
    uncertain: AtomicUsize,
    requests: Mutex<Vec<ExternalExecutionReservationRequest>>,
}

struct ReservationTestLease(Arc<ReservationTestCounts>);

impl Drop for ReservationTestLease {
    fn drop(&mut self) {
        self.0.drops.fetch_add(1, Ordering::Relaxed);
    }
}

#[async_trait]
impl ExternalExecutionLease for ReservationTestLease {
    async fn release(self: Box<Self>) -> Result<(), ExternalExecutionReservationError> {
        self.0.releases.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn retain_on_uncertain(self: Box<Self>) -> Result<(), ExternalExecutionReservationError> {
        self.0.uncertain.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct ReservationTestPort(Arc<ReservationTestCounts>);

struct ReservationTestExecutionCatalog;

impl HostConnectorExecutionCatalog for ReservationTestExecutionCatalog {
    fn journaled_operation(&self, operation: &str) -> Option<HostJournaledOperation> {
        let connector = match operation {
            "FLEKTOR.KUBERNETES:RUN" => "kubernetes",
            "FLEKTOR.SSH:RUN" | "FLEKTOR.SSH:SFTP" => "ssh",
            _ => return None,
        };
        Some(HostJournaledOperation { connector })
    }
}

#[async_trait]
impl ExternalExecutionReservationPort for ReservationTestPort {
    async fn acquire(
        &self,
        _context: &NodeContext,
        request: ExternalExecutionReservationRequest,
    ) -> Result<Box<dyn ExternalExecutionLease>, ExternalExecutionReservationError> {
        self.0
            .requests
            .lock()
            .expect("reservation request lock")
            .push(request);
        Ok(Box::new(ReservationTestLease(Arc::clone(&self.0))))
    }
}

struct ContextCaptureCapability {
    received: SyncMutex<Option<CapabilityInvocationContext>>,
    descriptor: connector::CapabilityDescriptor,
}

impl Default for ContextCaptureCapability {
    fn default() -> Self {
        Self {
            received: SyncMutex::new(None),
            descriptor: capability_descriptor(AUDIT_APPEND_CAPABILITY, false),
        }
    }
}

#[async_trait]
impl CapabilityInvoker for ContextCaptureCapability {
    async fn invoke(&self, _capability: &str, _input: Value) -> Result<Value, OperatorError> {
        Err(OperatorError::invalid("context is required"))
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        *self.received.lock().expect("capture lock") = Some(request.context);
        Ok(json!({"accepted": true}))
    }

    fn capability_descriptor(&self, capability: &str) -> Option<&connector::CapabilityDescriptor> {
        (self.descriptor.name == capability).then_some(&self.descriptor)
    }
}

struct PassthroughCapability;

struct DescriptorCapability {
    descriptor: CapabilityDescriptor,
}

#[async_trait]
impl CapabilityInvoker for PassthroughCapability {
    async fn invoke(&self, _capability: &str, _input: Value) -> Result<Value, OperatorError> {
        Ok(json!({"accepted": true}))
    }
}

#[async_trait]
impl CapabilityInvoker for DescriptorCapability {
    async fn invoke(&self, _capability: &str, _input: Value) -> Result<Value, OperatorError> {
        Ok(json!({"accepted": true}))
    }

    fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
        (self.descriptor.name == capability).then_some(&self.descriptor)
    }
}

fn capability_descriptor(name: &str, egress: bool) -> CapabilityDescriptor {
    CapabilityDescriptor {
        name: name.into(),
        operation: "invoke".into(),
        descriptor_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        label: "test".into(),
        description: "test descriptor".into(),
        owner: "test".into(),
        package_id: "test-provider".into(),
        request_schema: "request.json".into(),
        response_schema: "response.json".into(),
        request_schema_digest:
            "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
        response_schema_digest:
            "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
        secrets: CapabilitySecretMode::None,
        egress,
        awaits_external: false,
        retryable: false,
        cancellable: true,
        max_payload_bytes: 1024,
        digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000".into(),
        permissions: Default::default(),
        idempotency: "none".into(),
        redaction: "none".into(),
        persistence: "none".into(),
    }
}

struct PublicResolver;

#[async_trait]
impl EgressResolver for PublicResolver {
    async fn resolve(&self, _host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        Ok(vec![IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))])
    }
}

#[test]
fn native_connector_invocations_forward_a_child_trace_and_baggage() {
    let mut context = NodeContext::default();
    context.execution.execution.execution_id = ExecutionId::new("execution").expect("execution id");
    context.execution.invocation_id = "invocation".into();
    context.execution.workflow_id = "orders".into();
    context
        .execution
        .set_trace_context(&TraceContext::adopt_or_start(
            Some("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"),
            Some("vendor=value"),
            "execution",
        ));
    context.execution.baggage = Baggage::bounded([("tenant", "orders")]).0;
    let spec = NodeDefinition {
        id: "charge".into(),
        ..NodeDefinition::default()
    };

    let invocation = invocation_from_native(
        &spec,
        &context,
        &ResolvedInput::default(),
        &NodeRuntime::default(),
    );

    let child = TraceContext::adopt_or_start(
        Some(&invocation.traceparent),
        Some(&invocation.tracestate),
        "child",
    );
    assert_eq!(
        child.traceparent.trace_id(),
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    );
    assert_ne!(child.traceparent.span_id(), "bbbbbbbbbbbbbbbb");
    assert_eq!(invocation.tracestate, "vendor=value");
    assert_eq!(invocation.baggage, "tenant=orders");
}

#[tokio::test]
async fn configured_external_connectors_receive_the_host_reservation_port() {
    // Arrange
    let counts = Arc::new(ReservationTestCounts::default());
    let mut runtime = NodeRuntime::default();
    runtime
        .ports
        .insert_connector::<HostConnectorExecutionCatalogConnectorKey>(Arc::new(
            ReservationTestExecutionCatalog,
        ));
    runtime
        .ports
        .insert_connector::<ExternalExecutionReservationConnectorKey>(Arc::new(
            ReservationTestPort(Arc::clone(&counts)),
        ));
    let mut context = NodeContext::default();
    context.execution.invocation_id = "invocation-1".into();
    context.execution.scope = ProductScope::new("org", "shop", "prod").expect("scope");
    let operations = [
        ("FLEKTOR.KUBERNETES:RUN", "kubernetes"),
        ("FLEKTOR.SSH:RUN", "ssh"),
        ("FLEKTOR.SSH:SFTP", "ssh"),
    ];

    // Act
    for (operation, connector_name) in operations {
        let invocation = invocation_from_native(
            &NodeDefinition {
                id: operation.into(),
                ..NodeDefinition::default()
            },
            &context,
            &ResolvedInput::default(),
            &runtime,
        );
        let host_context = invocation
            .services
            .host_context
            .as_ref()
            .and_then(|context| context.downcast_ref::<ConnectorHostContext>())
            .expect("configured external connector has Host context");
        let reservation_provider = host_context
            .reservation_provider()
            .expect("Host context exposes reservation provider");
        let lease = reservation_provider
            .acquire(connector_name, connector_name, 1)
            .await
            .expect("external reservation acquired");
        lease
            .release()
            .await
            .expect("external reservation released");
    }
    let unrelated = invocation_from_native(
        &NodeDefinition {
            id: "FLEKTOR.HTTP:REQUEST".into(),
            ..NodeDefinition::default()
        },
        &context,
        &ResolvedInput::default(),
        &runtime,
    );

    // Assert
    assert!(unrelated.services.host_context.is_none());
    let requests = counts.requests.lock().expect("reservation request lock");
    assert_eq!(requests.len(), 3);
    assert_eq!(
        requests
            .iter()
            .map(|request| request.connector.as_str())
            .collect::<Vec<_>>(),
        ["kubernetes", "ssh", "ssh"]
    );
    assert!(
        requests
            .iter()
            .all(|request| request.invocation_id == "invocation-1")
    );
    assert_eq!(counts.releases.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn uncertain_reservation_delegates_retention_to_the_host_lease() {
    // Arrange
    let counts = Arc::new(ReservationTestCounts::default());
    let reservation = Box::new(RuntimeInvocationReservation {
        lease: Some(Box::new(ReservationTestLease(Arc::clone(&counts)))),
    });

    // Act
    reservation
        .retain_on_uncertain()
        .await
        .expect("uncertain lease retention succeeds");

    // Assert
    assert_eq!(counts.uncertain.load(Ordering::Relaxed), 1);
    assert_eq!(counts.releases.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn audit_capability_context_overwrites_workflow_metadata_with_persisted_identity() {
    // Arrange
    let capture = Arc::new(ContextCaptureCapability::default());
    let mut context = NodeContext::default();
    context.execution.execution.execution_id = ExecutionId::new("exec-1").expect("execution id");
    context.execution.execution.run_id = RunId::new("run-4").expect("run id");
    context.execution.scope = ProductScope::new("org", "shop", "prod").expect("scope");
    context.execution.principal = Principal {
        subject: "user-1".into(),
        kind: PrincipalKind::User,
        on_behalf_of: None,
    };
    context.execution.metadata.insert(
        AUDIT_TRUSTED_CONTEXT_METADATA_KEY.into(),
        json!({"tenantId":"attacker","actor":{"type":"system","id":"forged"}}),
    );
    let mut runtime = NodeRuntime::default();
    runtime
        .ports
        .insert_connector::<CapabilityConnectorKey>(capture.clone());
    let invocation = invocation_from_native(
        &NodeDefinition {
            id: "charge-payment".into(),
            ..NodeDefinition::default()
        },
        &context,
        &ResolvedInput::default(),
        &runtime,
    );
    let mut untrusted_context = CapabilityInvocationContext {
        request_id: "untrusted-request".into(),
        ..Default::default()
    };
    untrusted_context.metadata.insert(
        AUDIT_TRUSTED_CONTEXT_METADATA_KEY.into(),
        json!({"tenantId":"untrusted","actor":{"type":"system","id":"untrusted"}}),
    );

    // Act
    let result = invocation
        .services
        .capabilities
        .invoke_with_context(CapabilityInvocationRequest {
            capability: AUDIT_APPEND_CAPABILITY.into(),
            operation: "append".into(),
            descriptor_digest: String::new(),
            request_schema_digest: String::new(),
            response_schema_digest: String::new(),
            input: json!({"eventKey":"payment:1"}),
            context: untrusted_context,
        })
        .await;
    let received = capture
        .received
        .lock()
        .expect("capture lock")
        .clone()
        .expect("provider received context");

    // Assert
    assert_eq!(result.expect("invocation"), json!({"accepted":true}));
    assert_eq!(received.request_id, "untrusted-request");
    assert_eq!(
        received.metadata[AUDIT_TRUSTED_CONTEXT_METADATA_KEY]["tenantId"],
        "org/shop/prod"
    );
    assert_eq!(
        received.metadata[AUDIT_TRUSTED_CONTEXT_METADATA_KEY]["actor"]["id"],
        "user-1"
    );
    assert_eq!(
        received.metadata[AUDIT_TRUSTED_CONTEXT_METADATA_KEY]["executionRef"]["runId"],
        "run-4"
    );
    assert_eq!(
        received.metadata[AUDIT_TRUSTED_CONTEXT_METADATA_KEY]["nodeId"],
        "charge-payment"
    );
}

#[tokio::test]
async fn audit_capability_is_missing_without_an_explicit_provider() {
    // Arrange
    let services = connector::ConnectorServices::default();

    // Act
    let error = services
        .capabilities
        .invoke(AUDIT_APPEND_CAPABILITY, serde_json::Value::Null)
        .await
        .expect_err("audit capability must not have an implicit provider");

    // Assert
    assert_eq!(error.code, connector::CAPABILITY_MISSING);
    assert!(matches!(
        map_capability_operator_error(error),
        Error::Classified(failure)
            if failure.code == ErrorCode::CapabilityUnavailable
    ));
}

#[test]
fn cache_egress_is_checked_by_the_configured_provider() {
    let cache = egress_request(
        "flektor.cache.operation.v1",
        &json!({"operation": "get", "key": "test"}),
    )
    .expect("provider-managed egress");
    assert!(cache.is_none());
    assert!(egress_request("flektor.http.request.v1", &json!({})).is_err());
}

#[tokio::test]
async fn cache_egress_uses_the_host_policy_not_a_caller_supplied_policy() {
    let capture = Arc::new(ContextCaptureCapability {
        descriptor: capability_descriptor("flektor.cache.operation.v1", true),
        ..Default::default()
    });
    let trusted_policy = to_vec(&EgressPolicy {
        deny_by_default: true,
        ..Default::default()
    })
    .expect("trusted policy");
    let mut invoker = EgressAwareCapabilityInvoker {
        inner: capture.clone(),
        authorizer: Some(Arc::new(PolicyEgressAuthorizer::new(
            EgressPolicy::default(),
            PublicResolver,
        ))),
        hermetic: false,
        invocation_context: CapabilityInvocationContext {
            egress_policy_json: trusted_policy.clone(),
            ..Default::default()
        },
        cancellation: Arc::new(CancellationContext::default()),
    };
    invoker
        .invoke_with_context(CapabilityInvocationRequest {
            capability: "flektor.cache.operation.v1".into(),
            operation: String::new(),
            descriptor_digest: String::new(),
            request_schema_digest: String::new(),
            response_schema_digest: String::new(),
            input: json!({"operation": "get", "key": "test"}),
            context: CapabilityInvocationContext {
                request_id: "caller".into(),
                egress_policy_json: b"caller-controlled".to_vec(),
                ..Default::default()
            },
        })
        .await
        .expect("delegated invocation");
    let received_policy = {
        let received = capture.received.lock().expect("capture lock");
        received
            .as_ref()
            .expect("captured context")
            .egress_policy_json
            .clone()
    };
    assert_eq!(received_policy, trusted_policy);
    invoker.invocation_context.egress_policy_json.clear();
    let missing = invoker
        .invoke(
            "flektor.cache.operation.v1",
            json!({"operation": "get", "key": "test"}),
        )
        .await;
    assert_eq!(
        missing.expect_err("missing Host policy").code,
        EGRESS_UNAVAILABLE
    );
}

#[tokio::test]
async fn hermetic_native_invocations_deny_network_capabilities_without_a_provider() {
    let mut context = NodeContext::default();
    context.execution.hermetic = true;
    let mut runtime = NodeRuntime::default();
    runtime
        .ports
        .insert_connector::<CapabilityConnectorKey>(Arc::new(PassthroughCapability));

    let invocation = invocation_from_native(
        &NodeDefinition::default(),
        &context,
        &ResolvedInput::default(),
        &runtime,
    );
    let result = invocation
        .services
        .capabilities
        .invoke(
            "flektor.http.request.v1",
            json!({"method": "GET", "url": "https://allowed.test"}),
        )
        .await;

    assert_eq!(
        result.expect_err("egress denied").code,
        "FLEKTOR.EGRESS.DENIED"
    );
    let cache = invocation
        .services
        .capabilities
        .invoke(
            "flektor.cache.operation.v1",
            json!({"operation": "get", "key": "test"}),
        )
        .await;
    assert_eq!(
        cache.expect_err("hermetic cache egress denied").code,
        "FLEKTOR.EGRESS.DENIED"
    );
}

#[tokio::test]
async fn invocation_cancellation_bridge_propagates_in_both_directions() {
    let core_to_plugin = NodeContext::default();
    let plugin_signal = Arc::new(CancellationContext::default());
    let bridge = InvocationCancellationBridge::new(&core_to_plugin, Arc::clone(&plugin_signal));
    core_to_plugin.cancellation.cancel();
    TimeTimeout(TimeDuration::from_secs(1), plugin_signal.cancelled())
        .await
        .expect("core cancellation reaches plugin invocation");
    drop(bridge);

    let plugin_to_core = NodeContext::default();
    let plugin_signal = Arc::new(CancellationContext::default());
    let bridge = InvocationCancellationBridge::new(&plugin_to_core, Arc::clone(&plugin_signal));
    plugin_signal.cancel();
    TimeTimeout(
        TimeDuration::from_secs(1),
        plugin_to_core.cancellation.cancelled(),
    )
    .await
    .expect("plugin cancellation reaches core node");
    drop(bridge);
}

#[tokio::test]
async fn artifact_download_limit_counts_streamed_bytes_including_exact_boundary() {
    let source: ArtifactReadStream = Box::pin(stream::iter([Ok(vec![1, 2]), Ok(vec![3, 4])]));
    let mut at_limit = bounded_download_stream(source, 4);
    assert_eq!(at_limit.next().await.expect("first chunk").unwrap(), [1, 2]);
    assert_eq!(
        at_limit.next().await.expect("second chunk").unwrap(),
        [3, 4]
    );
    assert!(at_limit.next().await.is_none());

    let source: ArtifactReadStream = Box::pin(stream::iter([Ok(vec![1, 2]), Ok(vec![3, 4])]));
    let mut over_limit = bounded_download_stream(source, 3);
    assert!(over_limit.next().await.expect("first chunk").is_ok());
    let error = over_limit
        .next()
        .await
        .expect("overflow is reported at the chunk boundary")
        .expect_err("download limit is enforced");
    assert_eq!(error.kind, ConnectorErrorKind::Validation);
    assert!(transfer_limit_exceeded(2, 2, 3));
    assert!(!transfer_limit_exceeded(2, 2, 4));
}

#[tokio::test]
async fn capability_egress_requires_explicit_provider_metadata() {
    let custom_egress: Arc<dyn CapabilityInvoker> = Arc::new(DescriptorCapability {
        descriptor: capability_descriptor("custom.lookup.v1", true),
    });
    let mut runtime = NodeRuntime::default();
    runtime
        .ports
        .insert_connector::<CapabilityConnectorKey>(custom_egress);
    let mut context = NodeContext::default();
    context.execution.hermetic = true;
    let invocation = invocation_from_native(
        &NodeDefinition::default(),
        &context,
        &ResolvedInput::default(),
        &runtime,
    );
    assert_eq!(
        invocation
            .services
            .capabilities
            .invoke(
                "custom.lookup.v1",
                json!({"endpoint":"https://example.test"})
            )
            .await
            .expect_err("descriptor marks custom capability as egress")
            .code,
        "FLEKTOR.EGRESS.DENIED"
    );

    let explicitly_local: Arc<dyn CapabilityInvoker> = Arc::new(DescriptorCapability {
        descriptor: capability_descriptor("flektor.http.request.v1", false),
    });
    let mut runtime = NodeRuntime::default();
    runtime
        .ports
        .insert_connector::<CapabilityConnectorKey>(explicitly_local);
    let invocation = invocation_from_native(
        &NodeDefinition::default(),
        &context,
        &ResolvedInput::default(),
        &runtime,
    );
    assert_eq!(
        invocation
            .services
            .capabilities
            .invoke("flektor.http.request.v1", json!({}))
            .await
            .expect("explicit local descriptor is honored"),
        json!({"accepted": true})
    );
}

#[tokio::test]
async fn non_hermetic_native_invocations_fail_closed_without_an_egress_provider() {
    let mut context = NodeContext::default();
    context.execution.hermetic = false;
    let mut runtime = NodeRuntime::default();
    runtime
        .ports
        .insert_connector::<CapabilityConnectorKey>(Arc::new(PassthroughCapability));

    let invocation = invocation_from_native(
        &NodeDefinition::default(),
        &context,
        &ResolvedInput::default(),
        &runtime,
    );
    let result = invocation
        .services
        .capabilities
        .invoke(
            "flektor.http.request.v1",
            json!({"method": "GET", "url": "https://allowed.test"}),
        )
        .await;

    assert_eq!(
        result.expect_err("egress policy unavailable").code,
        "FLEKTOR.EGRESS.UNAVAILABLE"
    );
}

#[tokio::test]
async fn non_hermetic_native_invocations_use_the_host_egress_authorizer() {
    let mut context = NodeContext::default();
    context.execution.hermetic = false;
    let mut runtime = NodeRuntime::default();
    runtime
        .ports
        .insert_connector::<CapabilityConnectorKey>(Arc::new(PassthroughCapability));
    let policy = EgressPolicy {
        allowed_origins: [OriginRule::new("https", "allowed.test", None)]
            .into_iter()
            .collect(),
        ..EgressPolicy::default()
    };
    let authorizer: Arc<dyn EgressAuthorizer> =
        Arc::new(PolicyEgressAuthorizer::new(policy, PublicResolver));
    runtime
        .ports
        .insert_connector::<EgressAuthorizerConnectorKey>(authorizer);

    let invocation = invocation_from_native(
        &NodeDefinition::default(),
        &context,
        &ResolvedInput::default(),
        &runtime,
    );
    let accepted = invocation
        .services
        .capabilities
        .invoke(
            "flektor.http.request.v1",
            json!({"method": "GET", "url": "https://allowed.test"}),
        )
        .await;
    let rejected = invocation
        .services
        .capabilities
        .invoke(
            "flektor.http.request.v1",
            json!({"method": "GET", "url": "https://blocked.test"}),
        )
        .await;

    assert_eq!(accepted.expect("allowed egress"), json!({"accepted": true}));
    assert_eq!(
        rejected.expect_err("blocked egress").code,
        "FLEKTOR.EGRESS.DENIED"
    );

    let accepted_graphql = invocation
        .services
        .capabilities
        .invoke(
            "flektor.http.graphql.v1",
            json!({"endpoint": "https://allowed.test/graphql", "operationType": "query"}),
        )
        .await;
    let rejected_graphql = invocation
        .services
        .capabilities
        .invoke(
            "flektor.http.graphql.v1",
            json!({"endpoint": "https://blocked.test/graphql", "operationType": "query"}),
        )
        .await;
    let accepted_s3 = invocation
        .services
        .capabilities
        .invoke(
            "flektor.s3.transfer.v1",
            json!({
                "bucket": "bucket",
                "key": "object.txt",
                "endpoint": "https://allowed.test"
            }),
        )
        .await;
    let rejected_s3 = invocation
        .services
        .capabilities
        .invoke(
            "flektor.s3.transfer.v1",
            json!({
                "bucket": "bucket",
                "key": "object.txt",
                "region": "us-east-1"
            }),
        )
        .await;

    assert_eq!(
        accepted_graphql.expect("allowed GraphQL egress"),
        json!({"accepted": true})
    );
    assert_eq!(
        rejected_graphql.expect_err("blocked GraphQL egress").code,
        "FLEKTOR.EGRESS.DENIED"
    );
    assert_eq!(
        accepted_s3.expect("allowed S3 egress"),
        json!({"accepted": true})
    );
    assert_eq!(
        rejected_s3.expect_err("blocked S3 default endpoint").code,
        "FLEKTOR.EGRESS.DENIED"
    );
}

#[tokio::test]
async fn scoped_egress_selects_trusted_organization_policy_and_pins_attempt_snapshot() {
    let tenant_policy = Arc::new(
        VolatileTenantEgressPolicy::new(Some("local".into())).expect("tenant policy port"),
    );
    let tenant_grant = EgressPolicy {
        allowed_origins: [OriginRule::new("https", "tenant.test", None)]
            .into_iter()
            .collect(),
        deny_by_default: true,
        ..EgressPolicy::default()
    };
    tenant_policy
        .compare_and_set_policy("acme", 0, tenant_grant)
        .await
        .expect("tenant policy update");

    let mut runtime = NodeRuntime::default();
    let host_policy = EgressPolicy {
        allowed_origins: [OriginRule::new("https", "host.test", None)]
            .into_iter()
            .collect(),
        ..EgressPolicy::default()
    };
    runtime
        .ports
        .insert_connector::<EgressAuthorizerConnectorKey>(Arc::new(
            SwappableEgressAuthorizer::new(host_policy, PublicResolver),
        ));
    runtime.ports.tenant_egress_policy = Some(tenant_policy.clone());

    let mut acme_context = NodeContext::default();
    acme_context.execution.scope =
        ProductScope::new("acme", "orders", "prod").expect("product scope");
    let first = resolve_invocation_egress(&acme_context, &runtime)
        .await
        .expect("resolve acme egress");
    let first_authorizer = first.authorizer.as_ref().expect("scoped authorizer");
    let allow_tenant = EgressRequest::new(
        Url::parse("https://tenant.test/resource").expect("tenant URL"),
        "GET",
    );
    let deny_host = EgressRequest::new(
        Url::parse("https://host.test/resource").expect("host URL"),
        "GET",
    );
    assert!(
        first_authorizer
            .authorize(allow_tenant.clone())
            .await
            .is_ok()
    );
    assert!(first_authorizer.authorize(deny_host).await.is_err());
    assert_eq!(first.revision, Some(1));

    tenant_policy
        .compare_and_set_policy(
            "acme",
            1,
            EgressPolicy {
                allowed_origins: [OriginRule::new("https", "rotated.test", None)]
                    .into_iter()
                    .collect(),
                deny_by_default: true,
                ..EgressPolicy::default()
            },
        )
        .await
        .expect("rotate tenant policy");
    assert!(first_authorizer.authorize(allow_tenant).await.is_ok());
    let updated = resolve_invocation_egress(&acme_context, &runtime)
        .await
        .expect("resolve updated acme egress");
    assert_eq!(updated.revision, Some(2));
    assert!(
        updated
            .authorizer
            .as_ref()
            .expect("updated authorizer")
            .authorize(EgressRequest::new(
                Url::parse("https://tenant.test/resource").expect("tenant URL"),
                "GET",
            ))
            .await
            .is_err()
    );

    let mut beta_context = NodeContext::default();
    beta_context.execution.scope =
        ProductScope::new("beta", "billing", "prod").expect("product scope");
    let beta = resolve_invocation_egress(&beta_context, &runtime)
        .await
        .expect("resolve beta egress");
    let beta_policy: EgressPolicy =
        serde_json::from_slice(&beta.policy_json).expect("deny policy bytes");
    assert!(beta_policy.deny_by_default);
    assert_eq!(beta.revision, Some(0));
}

#[tokio::test]
async fn invoker_writes_pinned_addresses_for_endpoint_and_token_url() {
    // Arrange
    let capture = Arc::new(ContextCaptureCapability::default());
    let mut context = NodeContext::default();
    context.execution.hermetic = false;
    let mut runtime = NodeRuntime::default();
    runtime
        .ports
        .insert_connector::<CapabilityConnectorKey>(capture.clone());
    runtime
        .ports
        .insert_connector::<EgressAuthorizerConnectorKey>(Arc::new(PolicyEgressAuthorizer::new(
            EgressPolicy::default(),
            PublicResolver,
        )));
    let invocation = invocation_from_native(
        &NodeDefinition::default(),
        &context,
        &ResolvedInput::default(),
        &runtime,
    );

    // Act
    let result = invocation
        .services
        .capabilities
        .invoke(
            "flektor.http.request.v1",
            json!({
                "url": "https://api.example.test/orders",
                "auth": {
                    "grantType": "client_credentials",
                    "tokenUrl": "https://auth.example.test/token"
                }
            }),
        )
        .await;
    let received = capture
        .received
        .lock()
        .expect("capture lock")
        .clone()
        .expect("provider received context");
    let pinned = PinnedAddresses::from_metadata(&received.metadata).expect("pins");

    // Assert
    assert_eq!(result.expect("invocation"), json!({"accepted":true}));
    assert_eq!(
        pinned.lookup("api.example.test", 443),
        Some(&[IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))][..])
    );
    assert_eq!(
        pinned.lookup("auth.example.test", 443),
        Some(&[IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))][..])
    );
}

#[test]
fn capability_and_egress_errors_map_to_engine_codes() {
    // Arrange
    let missing = OperatorError::capability_missing("flektor.http.request.v1");
    let unauthorized = OperatorError::capability_unauthorized("flektor.http.request.v1");
    let incompatible = OperatorError::capability_schema_incompatible("flektor.http.request.v1");
    let failed = OperatorError::capability_provider_failed("provider");
    let denied = OperatorError::new(EGRESS_DENIED, "denied");
    let unavailable = OperatorError::new(EGRESS_UNAVAILABLE, "missing");

    // Act / Assert
    assert!(matches!(
        map_capability_operator_error(missing),
        Error::Classified(failure)
            if failure.code == ErrorCode::CapabilityUnavailable
    ));
    assert!(matches!(
        map_capability_operator_error(unauthorized),
        Error::Classified(failure)
            if failure.code == ErrorCode::AuthorizationDenied
    ));
    assert!(matches!(
        map_capability_operator_error(incompatible),
        Error::Classified(failure)
            if failure.code == ErrorCode::CapabilityIncompatible
    ));
    assert!(matches!(
        map_capability_operator_error(failed),
        Error::Classified(failure)
            if failure.code == ErrorCode::AdapterFailed
    ));
    assert!(matches!(
        map_capability_operator_error(denied),
        Error::Classified(failure)
            if failure.code == ErrorCode::PolicyRejected
    ));
    assert!(matches!(
        map_capability_operator_error(unavailable),
        Error::Classified(failure)
            if failure.code == ErrorCode::AuthorizationUnavailable
    ));
}

#[test]
fn application_operator_errors_keep_their_code_and_retry_classification() {
    // Arrange
    let terminal = OperatorError::new("APP.SDK10.UNAVAILABLE", "service unavailable");
    let retryable = OperatorError::new("APP.SDK10.BUSY", "service busy")
        .with_kind(ConnectorErrorKind::Transient)
        .with_retry_after_seconds(3);

    // Act
    let terminal = map_capability_operator_error(terminal);
    let retryable = map_capability_operator_error(retryable);

    // Assert
    assert!(matches!(
        terminal,
        Error::Classified(failure)
            if failure.code == ErrorCode::NodeFailed
                && failure.details["applicationCode"] == "APP.SDK10.UNAVAILABLE"
                && failure.behavior == FailureBehavior::Fail
                && failure.retry_hint.is_none()
    ));
    assert!(matches!(
        retryable,
        Error::Classified(failure)
            if failure.code == ErrorCode::NodeFailed
                && failure.details["applicationCode"] == "APP.SDK10.BUSY"
                && matches!(failure.behavior, FailureBehavior::Retry { .. })
                && failure.retry_hint == Some(RetryHint::RetryAfter { delay_ms: 3_000 })
    ));
}

#[test]
fn non_application_operator_codes_do_not_enter_the_application_code_contract() {
    // Arrange
    let error = OperatorError::new("user provided code", "provider failed");

    // Act
    let mapped = map_capability_operator_error(error);

    // Assert
    let Error::Classified(failure) = mapped else {
        panic!("operator errors keep their classification");
    };
    assert_eq!(failure.code, ErrorCode::NodeFailed);
    assert_eq!(failure.message, "provider failed");
    assert_eq!(failure.operation_code(), None);
}

#[test]
fn a_connector_error_keeps_its_message_status_and_retry_guidance() {
    // Arrange
    let mut error = OperatorError::new("FLEKTOR.HTTP.STATUS", "HTTP response status 503")
        .with_kind(ConnectorErrorKind::Transient)
        .with_retry_after_seconds(2);
    error.details.insert("statusCode".into(), json!(503));
    error
        .details
        .insert("body".into(), json!("private response"));

    // Act
    let mapped = map_capability_operator_error(error);

    // Assert
    let Error::Classified(failure) = mapped else {
        panic!("operator errors keep their classification");
    };
    assert_eq!(failure.message, "HTTP response status 503");
    assert_eq!(failure.behavior, FailureBehavior::retry());
    assert_eq!(failure.operation_code(), Some("FLEKTOR.HTTP.STATUS"));
    assert_eq!(failure.http_status(), Some(503));
    assert_eq!(failure.transport_kind(), Some("transient"));
    assert_eq!(
        failure.retry_hint,
        Some(RetryHint::RetryAfter { delay_ms: 2_000 })
    );
    assert!(!failure.details.contains_key("body"));
}

#[tokio::test]
async fn uncertain_invocation_retains_the_external_execution_lease() {
    // Arrange
    let counts = Arc::new(ReservationTestCounts::default());
    let reservation: Box<dyn InvocationReservation> = Box::new(RuntimeInvocationReservation {
        lease: Some(Box::new(ReservationTestLease(Arc::clone(&counts)))),
    });

    // Act
    let result = reservation.retain_on_uncertain().await;

    // Assert
    assert!(result.is_ok());
    assert_eq!(counts.releases.load(Ordering::Relaxed), 0);
    assert_eq!(counts.drops.load(Ordering::Relaxed), 1);
}

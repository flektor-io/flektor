//! Typed remote implementations for contracts carried over a port bridge.
//!
//! The bridge composes capability-specific adapters while retaining the
//! contract layer as the owner of behavior and error semantics.

use crate::contracts::port_bridge::PortBridgeTransport;
use crate::domain::workflow::WorkflowDocument;
use std::collections::BTreeMap;
use std::sync::Arc;

pub(crate) mod activation;
mod artifacts;
mod blob;
mod bridge;
mod bundle;
mod cache;
mod clock;
mod commands;
mod config;
mod deployment;
mod entities;
mod execution;
mod expression_functions;
mod jobs_events;
mod membership;
mod router;
mod secrets;
mod services;
mod state;
mod wire;
mod workflow;
#[cfg(test)]
use wire::*;

pub use activation::RemoteDurableActivationPort;
pub use blob::RemoteBlobStorePort;
pub use bridge::{RemotePortAdapter, RemotePortCatalog};
pub use clock::RemoteClock;
pub use config::{RemotePortBridgeConfig, RemotePortBridgeLifecycle};
pub use deployment::RemoteDeploymentRegistryPort;
pub use execution::RemoteExecutionStore;
pub use expression_functions::RemoteExpressionFunctionPort;
pub use jobs_events::{RemoteEventIngressPort, RemoteEventPort, RemoteJobPort};
pub use router::{
    MAX_ADAPTER_SERVICES, MAX_PORT_BINDINGS, PortBridgeAdapterDescriptor, PortBridgeAdapterService,
    PortBridgeRouter, PortBridgeRouterError,
};
pub use services::{
    RemoteAssetResolver, RemoteCacheProvider, RemoteCircuitBreakerStore, RemoteConfigProvider,
    RemoteDecisionTracePort, RemoteLogSink, RemoteMetricsSink, RemotePlacementPort,
    RemoteQueueObservation, RemoteRuntimeEventSink, RemoteSchemaResolver, RemoteSecretProvider,
};
pub use state::RemoteStateStore;

const DEFAULT_CLOCK_REFRESH_MS: u64 = 1_000;
const REMOTE_BLOB_UNARY_LIMIT_BYTES: usize = 256 * 1024;

#[derive(Clone)]
pub(super) struct CachedWorkflowDefinition {
    pub(super) document: Arc<WorkflowDocument>,
    pub(super) definition_hash: String,
}

type DefinitionRegistry = BTreeMap<(String, String), CachedWorkflowDefinition>;

pub const REMOTE_PORT_NAMES: &[&str] = &[
    "clock",
    "executionStore",
    "durableActivation",
    "stateStore",
    "flowControlStore",
    "jobQueue",
    "jobConsumer",
    "jobControl",
    "eventPort",
    "lockPort",
    "executionCommandPort",
    "invocationPort",
    "workflowCallPort",
    "timerPort",
    "schedulerAdapter",
    "durablePromisePort",
    "humanTaskPort",
    "runtimeProfilePort",
    "placementPort",
    "authorizationPort",
    "definitionTrustRootPort",
    "secretProvider",
    "secretStorePort",
    "configProvider",
    "requestIdentitySigner",
    "requestIdentityVerifier",
    "blobStorePort",
    "artifactStorePort",
    "cacheProvider",
    "cacheControlPort",
    "circuitBreakerStore",
    "schemaResolverPort",
    "assetResolverPort",
    "entityStorePort",
    "entityInboxPort",
    "entityInvocationPort",
    "entityDefinitionRegistryPort",
    "entityCommandOutboxPort",
    "entityHandlerPort",
    "logSink",
    "metricsSink",
    "runtimeEventSink",
    "decisionTracePort",
    "queueObservation",
    "vQueuePort",
    "limitPort",
    "snapshotRepositoryPort",
    "egressResolver",
    "egressAuthorizer",
    "engineMembership",
    "expressionFunctions",
    "deploymentRegistry",
];

pub use bundle::RemotePortBundle;

macro_rules! remote_typed_port {
    ($name:ident) => {
        pub struct $name {
            transport: Arc<dyn PortBridgeTransport>,
        }

        impl $name {
            pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
                Self { transport }
            }
        }
    };
}

remote_typed_port!(RemoteExecutionCommandPort);
remote_typed_port!(RemoteInvocationPort);
remote_typed_port!(RemoteLockPort);
remote_typed_port!(RemoteWorkflowCallPort);
remote_typed_port!(RemoteTimerPort);
remote_typed_port!(RemoteSchedulerAdapter);
remote_typed_port!(RemoteDurablePromisePort);
remote_typed_port!(RemoteHumanTaskPort);
remote_typed_port!(RemoteSecretStorePort);
remote_typed_port!(RemoteRuntimeProfilePort);
remote_typed_port!(RemoteArtifactStorePort);
remote_typed_port!(RemoteCacheControlPort);
remote_typed_port!(RemoteEntityStorePort);
remote_typed_port!(RemoteEntityInboxPort);
remote_typed_port!(RemoteEntityInvocationPort);
remote_typed_port!(RemoteEntityCommandOutboxPort);
remote_typed_port!(RemoteEntityHandlerPort);

remote_typed_port!(RemoteEngineMembershipPort);
remote_typed_port!(RemoteFlowControlStore);

#[cfg(test)]
mod tests {
    use super::{
        REMOTE_BLOB_UNARY_LIMIT_BYTES, REMOTE_PORT_NAMES, RemoteBlobStorePort,
        RemoteExecutionStore, RemotePortBridgeConfig, decode_claim, decode_execution_event,
        decode_execution_event_page, decode_execution_events, decode_execution_view,
        decode_resolved_secrets, decode_state_entries, decode_state_lookup,
        decode_worker_descriptors, event_wait_wire, hydration_wire, idempotency_string,
        job_control_wire, map_engine_membership_error, metric_wire, millis_date, parse_state_key,
        scope_wire, selector_wire, serialize_error, worker_descriptor_from_wire,
        worker_descriptor_wire, worker_hello_wire_for_engine,
    };
    use crate::adapters::remote::{
        PortBridgeTransport, RemoteClock, RemoteEngineMembershipPort, RemotePortBundle,
        RemotePortCatalog,
    };
    use crate::contracts::durable::ExecutionCommandPort;
    use crate::contracts::durable_signals::{QueryRequest, SignalRequest, UpdateRequest};
    use crate::contracts::durable_types::{ContinueAsNewRequest, HeartbeatRequest};
    use crate::contracts::entity::{
        CommandCompletion, EntityInboxPort, EntityLockRenewal, EntityLockRequest, EntityMutation,
        EntityOutboxDeliveryToken, LockHolder, RetryDecision,
    };
    use crate::contracts::entity::{EntityCommand, EntityCommandOutboxPort};
    use crate::contracts::port_bridge::{PortBridgeHealth, PortBridgeRequest as ContractRequest};
    use crate::contracts::ports::{
        ArtifactManifest, ArtifactOwner, ArtifactRef, ArtifactScope, ArtifactStorePort,
        ArtifactWriteHandle, ArtifactWriteMetadata, AssetResolverPort, BlobInput, BlobRef,
        BlobStorePort, BlobTransferConfig, CacheControlPort, CacheProvider, CircuitBreakerStore,
        DecisionTracePort, DeploymentRegistryConnectorKey, ENGINE_CONTRACT_DIGEST,
        EngineActivation, EngineDrainRequest, EngineHeartbeat, EngineMembershipPort,
        EngineMembershipQuery, EngineMembershipState, EngineRegistration, EngineTermination,
        EntityHandlerPort, EntityInvocationPort, EntityInvocationRequest, EventEnvelope,
        EventIngressPort, EventIngressRequest, EventIngressScope, EventPort, EventWaitRequest,
        ExecutionClaimsAndGatesStore, ExecutionFlowControlStore, ExecutionJournalStore,
        ExecutionRetentionStore, ExecutionWorkflowRegistryStore, FlowControlAdmissionRequest,
        FlowControlDirective, FlowControlLease, FlowControlSingletonMode, FlowControlStorePort,
        HumanTaskPort, JobConsumer, JobControl, JobQueue, LockAcquireRequest, LockPort, LogLevel,
        LogRecord, LogSink, MetricRecord, MetricsSink, NodeClaimRelease, NodeClaimRenewal,
        NodeClaimRequest, NormalizedTransition, PendingGateHoldRequest, PendingGateReleaseRequest,
        PlacementPort, ProfileResolution, PurgeScope, QueueControlAction, QueueControlRequest,
        QueueObservationPort, RuntimeEvent, RuntimeEventSink, RuntimePorts, ScheduleRequest,
        SchedulerAdapter, SchemaRef, SchemaResolverPort, SecretRef, SecretStorePort, StartRequest,
        TimerPort, WorkerHello, WorkflowCallPort, WorkflowCallRequest,
    };
    use crate::contracts::ports::{
        ConfigProvider, DurablePromisePort, EntityStorePort, RuntimeProfilePort, SecretProvider,
        StateStorePort,
    };
    use crate::domain::context::{
        Clock, DefinitionHash, EntityAccess, EntityKey, EntityRef, ExecutionContext, ExecutionRef,
        InvocationId, InvocationTarget, NodeContext, ProductScope, RuntimeProfileBinding,
        RuntimeProfileRef, TransitionId, WorkerDescriptor, WorkerSelector, WorkerState,
    };
    use crate::domain::entity::{
        EntityDefinition, EntityHandlerDefinition, EntityRegistration, EntityRegistryRecord,
    };
    use crate::domain::error::{CoreError, ErrorCode, ErrorPhase};
    use crate::domain::node::{CircuitBreakerPolicy, PromiseCombinator, PromiseRef};
    use crate::domain::runtime::{Idempotency, IdempotencyKey, SecretString};
    use crate::domain::state::{
        AssetRef, ErrorEvent, ExecutionView, FEATURE_DECISION_CATALOG_DIGEST,
        FeatureDecisionSnapshot, FencingToken, HumanTaskCompletion, HumanTaskSpec, Job, JobNodeRef,
        NamespaceStateScope, PendingGateScope, PromiseToken, SafePoint, StateHydration, StateKey,
        StateMutation, StateScope, WorkflowStateScope,
    };
    use crate::domain::utils::{Version, VersionRange};
    use crate::domain::workflow::{
        DefinitionArtifact, DefinitionProvenance, DocumentHash, VersionSelector, WorkflowDocument,
        WorkflowProgram, WorkflowRegistration, WorkflowRegistryRecord,
    };
    use async_trait::async_trait;
    use serde_json::{Value, json};
    use std::collections::BTreeSet;
    use std::slice::from_ref as SliceFromRef;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize as SyncAtomicAtomicUsize;
    use std::sync::atomic::Ordering as SyncAtomicOrdering;
    use std::time::Duration as TimeDuration;

    struct ClockTransport;

    #[async_trait]
    impl PortBridgeTransport for ClockTransport {
        async fn invoke(&self, request: ContractRequest) -> Result<Value, CoreError> {
            assert_eq!(request.port, "clock");
            assert_eq!(request.operation, "now");
            Ok(json!(1_700_000_000_000_i64))
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            Ok(vec!["clock".into()])
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            Ok(PortBridgeHealth {
                ok: true,
                status: "ready".into(),
                reason: None,
            })
        }
    }

    struct MembershipTransport;

    #[async_trait]
    impl PortBridgeTransport for MembershipTransport {
        async fn invoke(&self, request: ContractRequest) -> Result<Value, CoreError> {
            assert_eq!(request.port, "engineMembership");
            assert_eq!(request.operation, "register");
            Ok(json!({
                "clusterId": "cluster",
                "instanceId": "host/boot",
                "epoch": 7,
                "revision": 1,
                "state": "active",
                "authorityNow": "1970-01-01T00:00:00Z",
                "expiresAt": "1970-01-01T00:00:04Z"
            }))
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            Ok(vec!["engineMembership".into()])
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            Ok(PortBridgeHealth {
                ok: true,
                status: "ready".into(),
                reason: None,
            })
        }
    }

    #[tokio::test]
    async fn remote_clock_refreshes_from_the_bridge() {
        let transport: Arc<dyn PortBridgeTransport> = Arc::new(ClockTransport);
        let clock = RemoteClock::remote(transport.clone(), TimeDuration::from_millis(100));
        clock.refresh_once(&transport).await;
        assert!((clock.now().timestamp_millis() - 1_700_000_000_000).abs() < 1_000);
    }

    #[tokio::test]
    async fn remote_engine_membership_decodes_the_provider_neutral_wire() {
        let port = RemoteEngineMembershipPort::new(Arc::new(MembershipTransport));
        let registration = EngineRegistration {
            cluster_id: "cluster".into(),
            instance_id: "host/boot".into(),
            pod_uid: None,
            process_boot_id: "boot".into(),
            engine_version: "1.0.0".into(),
            contract_digest: ENGINE_CONTRACT_DIGEST.into(),
            capabilities: Default::default(),
            claim_capacity: 1,
            registration_nonce: "nonce".into(),
        };

        let lease = port
            .register(&NodeContext::new(), registration)
            .await
            .expect("membership lease");

        assert_eq!(lease.epoch, 7);
        assert_eq!(lease.state, EngineMembershipState::Active);
    }

    #[test]
    fn remote_bundle_can_keep_engine_membership_host_owned() {
        let bundle = RemotePortBundle::new(Arc::new(MembershipTransport));
        let mut host_owned = RuntimePorts::default();
        bundle.install_runtime_ports_with_engine_membership(&mut host_owned, false, false);
        assert!(host_owned.engine_membership().is_none());
        assert!(
            host_owned
                .connector::<DeploymentRegistryConnectorKey>()
                .is_err()
        );

        let mut bridged = RuntimePorts::default();
        bundle.install_runtime_ports_with_engine_membership(&mut bridged, true, false);
        assert!(bridged.engine_membership().is_some());

        let mut deployment_registry = RuntimePorts::default();
        bundle.install_runtime_ports_with_options(&mut deployment_registry, true, false, true);
        assert!(
            deployment_registry
                .connector::<DeploymentRegistryConnectorKey>()
                .is_ok()
        );
    }

    #[tokio::test]
    async fn remote_catalog_exposes_generic_proxies_for_bridgeable_ports() {
        let arrange = RemotePortCatalog::new(Arc::new(ClockTransport));

        let act = {
            let clock = arrange.get("clock").expect("clock proxy");
            let value = clock
                .invoke(&NodeContext::new(), "now", json!([]))
                .await
                .expect("clock value");
            (arrange.names().count(), value, arrange.get("idGenerator"))
        };

        assert_eq!(act.0, 52);
        assert_eq!(act.1, json!(1_700_000_000_000_i64));
        assert!(act.2.is_none());
        assert!(arrange.get("durableActivation").is_some());
    }

    #[test]
    fn remote_bundle_installs_every_runtime_port_without_local_fallbacks() {
        let arrange = RemotePortBundle::new(Arc::new(ClockTransport));
        let mut ports = RuntimePorts::default();

        let act = {
            arrange.install_runtime_ports(&mut ports);
            (
                ports.control.is_some(),
                ports.invocations.is_some(),
                ports.lock.is_some(),
                ports.workflow.is_some(),
                ports.timer.is_some(),
                ports.scheduler.is_some(),
                ports.state.is_some(),
                ports.events.is_some(),
                ports.event_ingress.is_some(),
                ports.promises.is_some(),
                ports.human_tasks.is_some(),
                ports.secrets.is_some(),
                ports.secret_store.is_some(),
                ports.runtime_profiles.is_some(),
                ports.blob_store.is_some(),
                ports.artifact_store.is_some(),
                ports.cache_control.is_some(),
                ports.entity_store.is_some(),
                ports.entity_inbox.is_some(),
                ports.entity_invocation.is_some(),
                ports.entity_command_outbox.is_some(),
                ports.entity_handler.is_some(),
                ports.engine_membership().is_some(),
            )
        };

        let assert = [
            act.0, act.1, act.2, act.3, act.4, act.5, act.6, act.7, act.8, act.9, act.10, act.11,
            act.12, act.13, act.14, act.15, act.16, act.17, act.18, act.19, act.20, act.21, act.22,
        ];

        assert!(assert.into_iter().all(|installed| installed));
    }

    #[test]
    fn local_clock_starts_with_a_current_value() {
        let clock = RemoteClock::new();
        let now = chrono::Utc::now().timestamp_millis();
        assert!((clock.now().timestamp_millis() - now).abs() < 1_000);
    }

    #[test]
    fn remote_bridge_configuration_applies_optional_values_and_bounds() {
        // Arrange
        let blob_transfer = BlobTransferConfig::default();

        // Act
        let config = RemotePortBridgeConfig::new("http://localhost", 250)
            .with_authorization("token")
            .with_optional_authorization(Some("next-token".into()))
            .with_clock_refresh_ms(1)
            .with_blob_transfer_config(blob_transfer.clone());
        let without_authorization = RemotePortBridgeConfig::new("http://localhost", 250)
            .with_optional_authorization(Some("  ".into()));

        // Assert
        assert_eq!(config.endpoint, "http://localhost");
        assert_eq!(config.timeout_ms, 250);
        assert_eq!(config.clock_refresh_ms, 100);
        assert_eq!(config.authorization.as_deref(), Some("next-token"));
        assert_eq!(config.blob_transfer, blob_transfer);
        assert!(without_authorization.authorization.is_none());
    }

    struct NullTransport;

    #[async_trait]
    impl PortBridgeTransport for NullTransport {
        async fn invoke(&self, _request: ContractRequest) -> Result<Value, CoreError> {
            Ok(Value::Null)
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            Ok(Vec::new())
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            Ok(PortBridgeHealth {
                ok: true,
                status: "ready".into(),
                reason: None,
            })
        }
    }

    struct WorkflowLookupTransport {
        record: Value,
        calls: SyncAtomicAtomicUsize,
    }

    #[async_trait]
    impl PortBridgeTransport for WorkflowLookupTransport {
        async fn invoke(&self, request: ContractRequest) -> Result<Value, CoreError> {
            assert_eq!(request.port, "executionStore");
            assert_eq!(request.operation, "lookupWorkflow");
            self.calls.fetch_add(1, SyncAtomicOrdering::Relaxed);
            Ok(self.record.clone())
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            Ok(vec!["executionStore".into()])
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            Ok(PortBridgeHealth {
                ok: true,
                status: "ready".into(),
                reason: None,
            })
        }
    }

    #[tokio::test]
    async fn remote_execution_store_rehydrates_definitions_from_the_workflow_registry() {
        let scope = ProductScope::new("test-org", "default", "default").expect("scope");
        let document = WorkflowDocument::from_test_value(json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [{"id": "start", "operation": "mapping", "input": {"ok": true}}]
        }));
        let registration = WorkflowRegistration {
            scope: scope.clone(),
            definition_id: "orders".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph {
                document: document.clone(),
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        };
        let definition_hash = DocumentHash::definition_hash(&document).expect("hash");
        assert_eq!(
            registration.artifact.digest.as_str(),
            format!("sha256:{definition_hash}")
        );
        let record = serde_json::to_value(WorkflowRegistryRecord::new(registration))
            .expect("workflow record");
        let execution_hashes = [definition_hash.clone(), format!("sha256:{definition_hash}")];

        for execution_hash in execution_hashes {
            let transport = Arc::new(WorkflowLookupTransport {
                record: record.clone(),
                calls: SyncAtomicAtomicUsize::new(0),
            });
            let store = RemoteExecutionStore::new(transport.clone());
            let execution = ExecutionRef::new("execution", "run-0").expect("execution");
            let metadata = ExecutionContext {
                workflow_id: "orders".into(),
                version: "1.0.0".into(),
                scope: scope.clone(),
                namespace: "default".into(),
                environment: "default".into(),
                ..Default::default()
            };
            let view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
                "execution": serde_json::to_value(&execution).expect("execution wire"),
                "event": {},
                "context": {},
                "definition_hash": execution_hash,
                "feature_decision_catalog_digest": serde_json::to_value(
                    FEATURE_DECISION_CATALOG_DIGEST,
                )
                .expect("catalog digest"),
                "feature_decision_snapshot": serde_json::to_value(
                    FeatureDecisionSnapshot::empty(),
                )
                .expect("feature snapshot"),
                "metadata": serde_json::to_value(metadata).expect("metadata"),
                "state": {},
                "status": "running",
                "revision": 0,
                "pending_invocations": {}
            }))
            .expect("execution view");

            let hydrated = store
                .hydrate_definition(&NodeContext::new(), view)
                .await
                .expect("rehydrated execution view");
            let cached = store
                .hydrate_definition(&NodeContext::new(), hydrated.clone())
                .await
                .expect("cached execution view");
            let mut mismatched = hydrated.clone();
            mismatched.definition_hash =
                DefinitionHash::new(format!("sha256:{}", "0".repeat(64))).expect("definition hash");
            let mismatch_result = store
                .hydrate_definition(&NodeContext::new(), mismatched)
                .await;

            assert_eq!(hydrated.definition.workflow.id, "orders");
            assert_eq!(cached.definition, hydrated.definition);
            assert!(mismatch_result.is_err());
            assert_eq!(transport.calls.load(SyncAtomicOrdering::Relaxed), 1);
        }
    }

    #[tokio::test]
    async fn remote_ports_forward_basic_operations_to_the_bridge() {
        // Arrange
        let transport: Arc<dyn PortBridgeTransport> = Arc::new(NullTransport);
        let bundle =
            RemotePortBundle::with_clock_refresh(transport, TimeDuration::from_millis(100));
        let context = NodeContext::new();
        let execution = ExecutionRef::new("workflow", "run").expect("execution");
        let entity = EntityRef::new(
            "org",
            "project",
            "namespace",
            "environment",
            "service",
            EntityKey::new("key").expect("entity key"),
        )
        .expect("entity");
        let state_scope = StateScope::Execution(execution.clone());
        let state_key = StateKey::user("key").expect("state key");
        let promise = PromiseRef::new(execution.clone(), "promise").expect("promise");
        let target = InvocationTarget::WorkflowRun {
            workflow_id: "workflow".into(),
            version: Version::init(),
            scope: None,
        };
        let _ = bundle
            .engine_membership
            .activate(
                &context,
                EngineActivation {
                    instance_id: "instance".into(),
                    epoch: 1,
                    expected_revision: 0,
                },
            )
            .await;
        let _ = bundle
            .engine_membership
            .heartbeat(
                &context,
                EngineHeartbeat {
                    instance_id: "instance".into(),
                    epoch: 1,
                    available_capacity: 1,
                    in_flight: 0,
                },
            )
            .await;
        let _ = bundle
            .engine_membership
            .begin_drain(
                &context,
                EngineDrainRequest {
                    instance_id: "instance".into(),
                    epoch: 1,
                    expected_revision: 0,
                    deadline_at: None,
                    idempotency_key: "drain".into(),
                },
            )
            .await;
        let _ = bundle
            .engine_membership
            .terminate(
                &context,
                EngineTermination {
                    instance_id: "instance".into(),
                    epoch: 1,
                    expected_revision: 0,
                },
            )
            .await;
        let _ = bundle
            .engine_membership
            .list(&context, EngineMembershipQuery::default())
            .await;
        let _ = bundle.engine_membership.recover_stale(&context, 10).await;

        // Act
        let _ = bundle.control.signal(SignalRequest::default()).await;
        let _ = bundle.control.query(QueryRequest::default()).await;
        let _ = bundle.control.update(UpdateRequest::default()).await;
        let _ = bundle
            .control
            .record_heartbeat(HeartbeatRequest {
                execution: execution.clone(),
                invocation_id: "invocation".into(),
                owner_id: "owner".into(),
                fencing_token: FencingToken::INITIAL,
                attempt: 1,
                checkpoint: None,
                recorded_at: chrono::Utc::now(),
            })
            .await;
        let _ = bundle.control.update_result(&execution, "update").await;
        let _ = bundle.control.checkpoint(&execution, "invocation").await;
        let _ = bundle.control.drain_control_outbox(&execution).await;
        let _ = bundle.control.control_events(&execution).await;
        let _ = bundle
            .control
            .continue_as_new(ContinueAsNewRequest {
                current: execution.clone(),
                next_run_id: "next".into(),
                event: Value::Null,
                context: Value::Null,
                variables: Value::Null,
                feature_decision_catalog_digest: Default::default(),
                feature_decision_snapshot: Default::default(),
                metadata: Value::Null,
            })
            .await;
        let _ = bundle
            .lock
            .release(&context, "lock", "owner", &FencingToken::INITIAL)
            .await;
        let _ = bundle
            .lock
            .acquire_or_wait(
                &context,
                LockAcquireRequest {
                    execution: execution.clone(),
                    invocation_id: "invocation".into(),
                    node: Default::default(),
                    lock_key: "lock".into(),
                    owner_token: "owner".into(),
                    ttl: None,
                    wait: None,
                    expected_revision: None,
                },
            )
            .await;
        let _ = bundle.lock.release_owner(&context, &execution).await;
        let _ = bundle.lock.cancel_wait(&context, "wait").await;
        let _ = bundle
            .workflow
            .call(&context, None, WorkflowCallRequest::default())
            .await;
        let _ = bundle.timer.wait(&context, None, TimeDuration::ZERO).await;
        let _ = bundle.scheduler.cancel(&context, None, "schedule").await;
        let _ = bundle
            .scheduler
            .schedule(
                &context,
                None,
                ScheduleRequest {
                    execution: execution.clone(),
                    invocation_id: "invocation".into(),
                    node_id: "node".into(),
                    node: Default::default(),
                    wake_at: chrono::Utc::now(),
                    payload: Default::default(),
                },
            )
            .await;
        let _ = bundle
            .promises
            .await_promise(&context, &promise, None)
            .await;
        let _ = bundle.promises.peek(&context, &promise).await;
        let _ = bundle.promises.cancel(&context, &promise, "test").await;
        let token = PromiseToken::generate();
        let _ = bundle.promises.resolve(&context, &token, Value::Null).await;
        let _ = bundle
            .promises
            .resolve_external(&context, &token, Value::Null)
            .await;
        let _ = bundle
            .promises
            .reject(
                &context,
                &token,
                ErrorEvent {
                    code: ErrorCode::InvalidInput,
                    phase: ErrorPhase::Validation,
                    message: "test".into(),
                    attempt: 1,
                    behavior: None,
                    next_attempt_at: None,
                    details: Default::default(),
                },
            )
            .await;
        let _ = bundle
            .promises
            .reject_external(
                &context,
                &token,
                ErrorEvent {
                    code: ErrorCode::InvalidInput,
                    phase: ErrorPhase::Validation,
                    message: "test".into(),
                    attempt: 1,
                    behavior: None,
                    next_attempt_at: None,
                    details: Default::default(),
                },
            )
            .await;
        let _ = bundle
            .promises
            .await_composition(&context, PromiseCombinator::Promise(promise.clone()))
            .await;
        let composition = PromiseCombinator::Promise(promise.clone());
        let _ = bundle
            .promises
            .peek_composition(&context, &composition)
            .await;
        let _ = bundle
            .human_tasks
            .await_task(&context, &execution, "task")
            .await;
        let _ = bundle
            .human_tasks
            .expire_task(&context, &execution, "task")
            .await;
        let _ = bundle
            .human_tasks
            .cancel_task(&context, &execution, "task", "test")
            .await;
        let spec = HumanTaskSpec::default();
        let _ = bundle
            .human_tasks
            .create_task(&context, execution.clone(), "node", &spec)
            .await;
        let _ = bundle
            .human_tasks
            .complete_task(&context, &execution, "task", HumanTaskCompletion::default())
            .await;
        let _ = bundle
            .human_tasks
            .reject_task(&context, &execution, "task", HumanTaskCompletion::default())
            .await;
        let _ = bundle
            .human_tasks
            .peek_task(&context, &execution, "task")
            .await;
        let _ = bundle.human_tasks.list_tasks(&context, &execution).await;
        let _ = bundle
            .secret_store
            .put(&context, "secret", SecretString::new("value"))
            .await;
        let secret_ref = SecretRef::new("secret");
        let _ = bundle.secret_store.resolve(&context, &secret_ref).await;
        let _ = bundle
            .runtime_profiles
            .resolve(&context, ProfileResolution::default())
            .await;
        let profile_ref = RuntimeProfileRef::default();
        let _ = bundle.runtime_profiles.config(&context, &profile_ref).await;
        let binding = RuntimeProfileBinding {
            requested: Default::default(),
            effective: profile_ref,
            config_fingerprint: String::new(),
            secret_refs: Vec::new(),
            capabilities: Default::default(),
            provenance: Vec::new(),
            resolved_at: chrono::Utc::now(),
        };
        let _ = bundle
            .runtime_profiles
            .open_secrets(&context, &binding)
            .await;
        let _ = bundle
            .blob_store
            .put_if_absent(&context, BlobInput::json(vec![1]))
            .await;
        let blob_ref = BlobRef {
            hash: format!("sha256:{}", "0".repeat(64)),
            size: 1,
            location: "memory".into(),
            content_type: "application/octet-stream".into(),
            schema_version: 1,
        };
        let _ = bundle.blob_store.get(&context, &blob_ref).await;
        let _ = bundle.blob_store.delete(&context, &blob_ref).await;
        let _ = bundle
            .blob_store
            .sweep_unreferenced(&context, &BTreeSet::new(), TimeDuration::ZERO)
            .await;
        let _ = bundle
            .state_store
            .load_state(&context, &state_scope, StateHydration::Eager)
            .await;
        let _ = bundle
            .state_store
            .fetch(&context, &state_scope, &state_key, 0)
            .await;
        let _ = bundle
            .state_store
            .get(&context, &state_scope, &state_key)
            .await;
        let _ = bundle
            .state_store
            .diff(&context, &state_scope, &state_key, &Value::Null)
            .await;
        let _ = bundle
            .state_store
            .get_many(&context, &state_scope, SliceFromRef(&state_key))
            .await;
        let _ = bundle
            .state_store
            .list_keys(&context, &state_scope, None, 10)
            .await;
        let handle = ArtifactWriteHandle {
            handle_id: "handle".into(),
            scope: ArtifactScope::default(),
        };
        let _ = bundle.artifact_store.cancel_write(&context, &handle).await;
        let _ = bundle
            .cache_control
            .generation(&context, "generation")
            .await;
        let _ = bundle.cache_control.is_disabled(&context, "node").await;
        let _ = bundle.cache_control.is_soft_miss(&context, "key").await;
        let _ = bundle
            .cache_control
            .add_member(&context, "index", "key")
            .await;
        let _ = bundle.cache.get(&context, "key").await;
        let _ = bundle
            .cache
            .set(&context, "key", vec![1], chrono::Duration::zero())
            .await;
        let _ = bundle.cache.delete(&context, "key").await;
        let _ = bundle.cache.exists(&context, "key").await;
        let _ = bundle.config.load(&context, "workflow").await;
        let _ = bundle.entity_store.load(&context, &entity).await;
        let _ = bundle
            .entity_store
            .release(&context, &entity, &FencingToken::INITIAL)
            .await;
        let _ = bundle.entity_store.read(&context, &entity).await;
        let command = EntityCommand::new(entity.clone(), "handler", Value::Null);
        let _ = bundle.entity_inbox.enqueue(&context, command).await;
        let _ = bundle
            .entity_inbox
            .lookup(&context, &entity, "command")
            .await;
        let _ = bundle
            .entity_inbox
            .claim(&context, &entity, "command", "holder", TimeDuration::ZERO)
            .await;
        let _ = bundle
            .entity_inbox
            .next(&context, &entity, "holder", TimeDuration::ZERO)
            .await;
        let _ = bundle
            .entity_inbox
            .cancel(&context, "command", "test")
            .await;
        let _ = bundle.entity_inbox.stats(&context, &entity).await;
        let _ = bundle
            .entity_invocation
            .invoke(
                &context,
                &target,
                Value::Null,
                execution.clone(),
                "invocation".into(),
            )
            .await;
        let _ = bundle
            .entity_handler
            .invoke(
                &context,
                EntityInvocationRequest {
                    entity,
                    handler: "handler".into(),
                    access: EntityAccess::Exclusive,
                    input: Value::Null,
                    execution: execution.clone(),
                    invocation_id: "invocation".into(),
                    revision: 0,
                    state: Default::default(),
                },
            )
            .await;
        let job = Job {
            schema_version: 1,
            execution: execution.clone(),
            invocation_id: InvocationId::new("invocation").expect("invocation id"),
            namespace: "namespace".into(),
            environment: "environment".into(),
            enqueued_at: Some(chrono::Utc::now()),
            generation: 0,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new("transition").expect("transition id"),
            node: JobNodeRef::named("node").expect("job node ref"),
            kind: Default::default(),
        };
        let _ = bundle.jobs.enqueue(&context, job.clone()).await;
        let _ = bundle
            .jobs
            .enqueue_after(&context, job, TimeDuration::ZERO)
            .await;
        let _ = bundle
            .jobs
            .control(
                &context,
                QueueControlRequest {
                    item_id: "item".into(),
                    expected_revision: 0,
                    reason: "test".into(),
                    actor: "test".into(),
                    idempotency_key: "idempotency".into(),
                    action: QueueControlAction::Dequeue,
                },
            )
            .await;
        let _ = bundle.jobs.receive_batch(&context, 1).await;
        let _ = bundle.jobs.ack(&context).await;
        let _ = bundle
            .jobs
            .retry(
                &context,
                &CoreError::Message {
                    message: "test".into(),
                },
                TimeDuration::ZERO,
            )
            .await;
        let _ = bundle
            .events
            .wait(&context, None, "event", "correlation", TimeDuration::ZERO)
            .await;
        let _ = bundle
            .events
            .register_wait(
                &context,
                None,
                EventWaitRequest {
                    execution: execution.clone(),
                    invocation_id: "invocation".into(),
                    node_id: "node".into(),
                    node: Default::default(),
                    event_name: "event".into(),
                    correlation_key: "correlation".into(),
                    timeout: TimeDuration::ZERO,
                    match_expression: None,
                    payload: Default::default(),
                },
            )
            .await;
        let _ = bundle.events.cancel_wait(&context, None, "wait").await;
        let _ = bundle
            .event_ingress
            .publish(
                &context,
                EventIngressRequest {
                    scope: EventIngressScope::default(),
                    event: EventEnvelope::default(),
                    target_execution: None,
                    target_node: None,
                    source_identity: None,
                    event_catalog_digest: None,
                },
            )
            .await;
        let _ = bundle.event_ingress.recover(&context).await;
        let _ = bundle
            .placement
            .observe(&context, "worker", chrono::Utc::now())
            .await;
        let _ = bundle
            .placement
            .observe_capacity(&context, "worker", 1, 0, false, chrono::Utc::now())
            .await;
        let _ = bundle
            .placement
            .set_draining(&context, "worker", false)
            .await;
        let selector = WorkerSelector::default();
        let _ = bundle.placement.candidates(&context, &selector).await;
        let _ = bundle.placement.descriptor(&context, "worker").await;
        let _ = bundle.placement.workers(&context).await;
        let _ = bundle
            .placement
            .scan_stale(&context, chrono::Utc::now(), TimeDuration::ZERO)
            .await;
        let _ = bundle
            .placement
            .recover_stale(&context, "worker", 1, chrono::Utc::now())
            .await;
        let _ = bundle
            .placement
            .notify_on_compatible(&context, &selector.fingerprint(), &selector)
            .await;
        let _ = bundle
            .placement
            .admit_stream_worker(
                &context,
                &WorkerHello {
                    worker_id: "worker".into(),
                    build_id: "build".into(),
                    deployment: None,
                    worker_instance_id: String::new(),
                    session_id: String::new(),
                    contract_digest: String::new(),
                    capabilities: Default::default(),
                    available_slots: 1,
                    queues: Default::default(),
                    protocol_min: 1,
                    protocol_max: 1,
                    operator_manifests: Vec::new(),
                    workflow_manifests: Vec::new(),
                    ports: Default::default(),
                    draining: false,
                    reconnect_manifest: Vec::new(),
                },
                &selector,
                "queue",
            )
            .await;
        let store = RemoteExecutionStore::new(Arc::new(NullTransport));
        let _ = store.capabilities();
        let _ = store
            .lookup_workflow(
                &ProductScope::default(),
                "workflow",
                VersionSelector::Latest,
            )
            .await;
        let _ = store
            .lookup_entity(&ProductScope::default(), "entity", VersionSelector::Latest)
            .await;
        let _ = store.load(&context, &execution).await;
        let _ = store.list_executions(&context, None, &[], 10).await;
        let _ = store
            .last_successful_execution("workflow", chrono::Utc::now(), chrono::Utc::now())
            .await;
        let _ = store.replay_events(&context, &execution).await;
        let _ = store
            .replay_events_page(&context, &execution, None, 10)
            .await;
        let _ = store.commit_batch(&context, Vec::new()).await;
        let _ = store.pending_gate(&context, &execution).await;
        let _ = store.sweep_outbox(&context).await;
        let _ = store.retention_marks(&context, &execution).await;
        let _ = store
            .compact_journal(
                &context,
                &execution,
                &SafePoint {
                    compactable_below: 0,
                    capabilities_lost: Vec::new(),
                    blocked_by: None,
                },
            )
            .await;
        let _ = store
            .purge_execution(&context, &execution, PurgeScope::Everything)
            .await;

        // Assert
        assert_eq!(
            bundle
                .invocations
                .transport()
                .capabilities()
                .await
                .expect("capabilities"),
            Vec::<String>::new()
        );
    }

    #[tokio::test]
    async fn remote_remaining_ports_forward_validation_and_lifecycle_operations() {
        // Arrange
        let transport: Arc<dyn PortBridgeTransport> = Arc::new(NullTransport);
        let bundle = RemotePortBundle::new(transport.clone());
        let context = NodeContext::new();
        let execution = ExecutionRef::new("workflow", "run").expect("execution");
        let entity = EntityRef::new(
            "org",
            "project",
            "namespace",
            "environment",
            "service",
            EntityKey::new("key").expect("entity key"),
        )
        .expect("entity");
        let promise = PromiseRef::new(execution.clone(), "promise").expect("promise");
        let token = PromiseToken::generate();
        let lock_holder = LockHolder::Invocation {
            execution: execution.clone(),
            invocation_id: "invocation".into(),
        };
        let artifact_digest = format!("sha256:{}", "0".repeat(64));
        let artifact_metadata: ArtifactWriteMetadata = serde_json::from_value(json!({
            "scope": {"tenant": "tenant", "namespace": "namespace"},
            "contentType": "application/vnd.apache.parquet",
            "format": "parquet",
            "schemaFingerprint": artifact_digest,
            "producer": {
                "workflowId": "workflow",
                "version": "1.0.0",
                "executionId": "run",
                "nodeId": "node",
                "attempt": 1
            },
            "retention": {"class": "default"},
            "idempotencyKey": "artifact",
            "maxBytes": 1024,
            "maxParts": 1
        }))
        .expect("artifact metadata");
        let artifact_manifest: ArtifactManifest = serde_json::from_value(json!({
            "schemaVersion": 1,
            "contentType": "application/vnd.apache.parquet",
            "format": "parquet",
            "schemaFingerprint": format!("sha256:{}", "0".repeat(64)),
            "partitions": [{
                "digest": format!("sha256:{}", "0".repeat(64)),
                "byteSize": 1,
                "format": "parquet"
            }]
        }))
        .expect("artifact manifest");
        let artifact_ref: ArtifactRef = serde_json::from_value(json!({
            "schemaVersion": 1,
            "artifactId": "art_test",
            "scope": {"tenant": "tenant", "namespace": "namespace"},
            "digest": format!("sha256:{}", "0".repeat(64)),
            "byteSize": 1,
            "contentType": "application/vnd.apache.parquet",
            "format": "parquet",
            "schemaFingerprint": format!("sha256:{}", "0".repeat(64)),
            "partitions": {"count": 1, "manifestDigest": format!("sha256:{}", "0".repeat(64))},
            "producer": {
                "workflowId": "workflow",
                "version": "1.0.0",
                "executionId": "run",
                "nodeId": "node",
                "attempt": 1
            },
            "retention": {"class": "default"}
        }))
        .expect("artifact reference");
        let artifact_owner = ArtifactOwner::new("execution", "run").expect("owner");

        // Act
        let config = RemotePortBridgeConfig::new("endpoint", 1).with_transport(transport);
        assert!(config.transport.is_some());
        assert_eq!(bundle.port("clock").expect("clock port").name(), "clock");
        let adapter = bundle.port("clock").expect("clock port");
        let _ = adapter.invoke(&context, "now", Value::Null).await;
        let _ = adapter
            .open_stream(&context, "events", Value::Null, 1)
            .await;
        let _ = RemoteBlobStorePort::new(Arc::new(NullTransport));
        let _ = bundle
            .blob_store
            .put_if_absent(
                &context,
                BlobInput {
                    bytes: vec![0; REMOTE_BLOB_UNARY_LIMIT_BYTES + 1],
                    content_type: "application/octet-stream".into(),
                    schema_version: 1,
                },
            )
            .await;
        let large_ref = BlobRef {
            hash: format!("sha256:{}", "0".repeat(64)),
            size: (REMOTE_BLOB_UNARY_LIMIT_BYTES + 1) as u64,
            location: "remote".into(),
            content_type: "application/octet-stream".into(),
            schema_version: 1,
        };
        let _ = bundle.blob_store.get(&context, &large_ref).await;
        let registration = EngineRegistration {
            cluster_id: "cluster".into(),
            instance_id: "instance".into(),
            pod_uid: None,
            process_boot_id: "boot".into(),
            engine_version: "1.0.0".into(),
            contract_digest: ENGINE_CONTRACT_DIGEST.into(),
            capabilities: Default::default(),
            claim_capacity: 1,
            registration_nonce: "nonce".into(),
        };
        let _ = bundle
            .engine_membership
            .register(&context, registration)
            .await;
        let _ = map_engine_membership_error(CoreError::ExecutionConflict);
        let _ = map_engine_membership_error(CoreError::InvalidFencing);
        let _ = map_engine_membership_error(CoreError::Message {
            message: "stale epoch".into(),
        });
        let _ = map_engine_membership_error(CoreError::Store {
            reason: "conflict".into(),
        });
        let _ = map_engine_membership_error(CoreError::AdapterNotConfigured {
            adapter: "port".into(),
        });
        let _ = bundle.promises.create(&context, promise, None).await;
        let _ = bundle.secrets.resolve("secret").await;
        let flow_lease = FlowControlLease {
            lease_id: "lease".into(),
            execution: execution.clone(),
            scope_key: "scope".into(),
            release_on_terminal: true,
            previous: None,
            idempotency_key: None,
        };
        let _ = bundle
            .flow_control_store
            .admit(
                &context,
                FlowControlAdmissionRequest {
                    namespace: "namespace".into(),
                    environment: "environment".into(),
                    workflow_id: "workflow".into(),
                    directive: FlowControlDirective::Singleton {
                        mode: FlowControlSingletonMode::Skip,
                    },
                    key: Some("key".into()),
                    execution: execution.clone(),
                    now: chrono::Utc::now(),
                    payload: None,
                    idempotency_key: Some("idempotency".into()),
                },
            )
            .await;
        let _ = bundle
            .flow_control_store
            .release(&context, flow_lease.clone())
            .await;
        let _ = bundle
            .flow_control_store
            .confirm(&context, flow_lease)
            .await;
        let _ = bundle
            .flow_control_store
            .release_execution(&context, execution.clone())
            .await;
        let _ = bundle
            .flow_control_store
            .flush_debounce(&context, "token", chrono::Utc::now())
            .await;
        let log_record = LogRecord {
            level: LogLevel::Info,
            message: "message".into(),
            fields: Default::default(),
            execution: execution.clone(),
            node_id: Some("node".into()),
            invocation_id: Some("invocation".into()),
            attempt: 1,
            trace_id: "trace".into(),
            occurred_at: chrono::Utc::now(),
            emitted_during_replay: false,
        };
        let _ = bundle.logs.emit(&context, log_record).await;
        let _ = bundle.metrics.emit(&context, MetricRecord::default()).await;
        let _ = bundle
            .runtime_events
            .emit(&context, RuntimeEvent::default())
            .await;
        let _ = bundle
            .queue_observation
            .observe_queue(&context, "queue")
            .await;
        let _ = bundle
            .queue_observation
            .deep_health(&context, "queue")
            .await;
        let policy = CircuitBreakerPolicy {
            group: "group".into(),
            threshold: 1,
            open_for_ms: 1,
            key: None,
        };
        let _ = bundle.circuit_breaker.allow(&context, "key", &policy).await;
        let _ = bundle
            .circuit_breaker
            .record(&context, "key", true, &policy)
            .await;
        let _ = bundle
            .schema_registry
            .resolve(
                &context,
                &SchemaRef {
                    id: "schema".into(),
                    version: 1,
                    digest: None,
                },
            )
            .await;
        let _ = bundle
            .asset_registry
            .resolve(
                &context,
                &AssetRef {
                    id: "asset".into(),
                    version: 1,
                    digest: None,
                },
            )
            .await;
        let _ = bundle
            .decision_trace
            .emit(
                &context,
                serde_json::from_value(json!({
                    "eventType": "decision",
                    "executionId": "run"
                }))
                .expect("decision event"),
            )
            .await;
        let _ = bundle
            .artifact_store
            .begin_write(&context, artifact_metadata)
            .await;
        let handle = ArtifactWriteHandle {
            handle_id: "handle".into(),
            scope: ArtifactScope {
                tenant: "tenant".into(),
                namespace: "namespace".into(),
            },
        };
        let _ = bundle
            .artifact_store
            .write_part(&context, &handle, vec![1])
            .await;
        let _ = bundle
            .artifact_store
            .finish_write(&context, &handle, artifact_manifest)
            .await;
        let _ = bundle
            .artifact_store
            .open_read(&context, &artifact_ref)
            .await;
        let _ = bundle
            .artifact_store
            .describe(&context, &artifact_ref)
            .await;
        let _ = bundle
            .artifact_store
            .pin(&context, &artifact_ref, artifact_owner.clone())
            .await;
        let _ = bundle
            .artifact_store
            .release(&context, &artifact_ref, artifact_owner)
            .await;
        let _ = bundle.artifact_store.collect_garbage(&context, "now").await;
        let entity_lock = EntityLockRequest {
            entity: entity.clone(),
            holder: lock_holder.clone(),
            now: chrono::Utc::now(),
            lease: TimeDuration::ZERO,
            fencing_token: Some(FencingToken::INITIAL),
        };
        let _ = bundle.entity_store.acquire(&context, entity_lock).await;
        let _ = bundle
            .entity_store
            .renew(
                &context,
                EntityLockRenewal {
                    entity: entity.clone(),
                    holder: lock_holder,
                    fencing_token: FencingToken::INITIAL,
                    now: chrono::Utc::now(),
                    lease: TimeDuration::ZERO,
                },
            )
            .await;
        let mutation = EntityMutation {
            entity: entity.clone(),
            expected_revision: 0,
            fencing_token: FencingToken::INITIAL,
            state: Default::default(),
        };
        let _ = bundle.entity_store.commit(&context, mutation.clone()).await;
        let completion = CommandCompletion {
            command_id: "command".into(),
            fencing_token: FencingToken::INITIAL,
            mutation,
            result: Value::Null,
            release_lock: true,
        };
        let _ = bundle.entity_inbox.complete(&context, completion).await;
        let _ = bundle
            .entity_inbox
            .fail(
                &context,
                "command",
                ErrorEvent {
                    code: ErrorCode::InvalidInput,
                    phase: ErrorPhase::Validation,
                    message: "error".into(),
                    attempt: 1,
                    behavior: None,
                    next_attempt_at: None,
                    details: Default::default(),
                },
                RetryDecision::Fail,
            )
            .await;
        let _ = bundle
            .entity_command_outbox
            .lease_outbox(&context, "consumer", TimeDuration::ZERO, 1)
            .await;
        let _ = bundle
            .entity_command_outbox
            .ack_outbox(&context, "event", EntityOutboxDeliveryToken(1))
            .await;
        let state_mutation = StateMutation {
            scope: StateScope::Execution(execution.clone()),
            operations: Vec::new(),
            fencing_token: None,
        };
        let _ = bundle.state_store.apply(&context, state_mutation).await;
        let store = RemoteExecutionStore::new(Arc::new(NullTransport));
        let definition = Arc::new(WorkflowDocument::default());
        store.register_definition(definition.clone(), "1.0.0");
        let registered_view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
            "execution": serde_json::to_value(&execution).expect("execution"),
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": serde_json::to_value(
                FEATURE_DECISION_CATALOG_DIGEST,
            )
            .expect("catalog digest"),
            "feature_decision_snapshot": serde_json::to_value(
                FeatureDecisionSnapshot::empty(),
            )
            .expect("feature snapshot"),
            "metadata": serde_json::to_value(ExecutionContext {
                workflow_id: String::new(),
                version: String::new(),
                ..Default::default()
            })
            .expect("metadata"),
            "state": {},
            "status": "running",
            "revision": 0,
            "pending_invocations": {}
        }))
        .expect("execution view");
        let _ = store
            .hydrate_definition(&context, registered_view.clone())
            .await;
        let workflow_registration = WorkflowRegistration {
            scope: ProductScope::new("org", "project", "environment").expect("scope"),
            definition_id: "workflow".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &definition,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph {
                document: (*definition).clone(),
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        };
        let _ = store
            .register_workflow(WorkflowRegistryRecord::new(workflow_registration))
            .await;
        let entity_definition = EntityDefinition::new("entity", Version::init())
            .handler(EntityHandlerDefinition::command("handle"));
        let entity_registration = EntityRegistration {
            scope: ProductScope::new("org", "project", "environment").expect("scope"),
            definition_id: "entity".into(),
            version: Version::init(),
            artifact: entity_definition
                .artifact(DefinitionProvenance::local())
                .expect("entity artifact"),
            lifecycle: Default::default(),
            definition: entity_definition,
        };
        let _ = store
            .register_entity(EntityRegistryRecord::new(entity_registration))
            .await;
        let _ = store
            .start(
                &context,
                StartRequest::new(registered_view.clone(), Vec::new()),
            )
            .await;
        let transition = NormalizedTransition {
            transition_id: "transition".into(),
            execution: execution.clone(),
            invocation_id: Some("invocation".into()),
            fencing_token: Some(FencingToken::INITIAL),
            engine_instance_id: Some("instance".into()),
            engine_epoch: Some(1),
            expected_revision: 0,
            view: registered_view.clone(),
            jobs: Vec::new(),
            events: Vec::new(),
            state_mutation: None,
            value: (),
        };
        let _ = store.commit(&context, transition).await;
        let gate_scope = PendingGateScope::new("namespace", "environment");
        let _ = store
            .hold_pending_gate(
                &context,
                PendingGateHoldRequest {
                    execution: execution.clone(),
                    scope: gate_scope.clone(),
                    gate_id: "gate".into(),
                    reason: "test".into(),
                    expected_revision: 0,
                    idempotency_key: "gate".into(),
                    now: chrono::Utc::now(),
                },
            )
            .await;
        let _ = store
            .release_pending_gate(
                &context,
                PendingGateReleaseRequest {
                    execution: execution.clone(),
                    scope: gate_scope,
                    gate_id: "gate".into(),
                    expected_revision: 0,
                    idempotency_key: "gate".into(),
                    now: chrono::Utc::now(),
                },
            )
            .await;
        let _ = store
            .claim(
                &context,
                NodeClaimRequest {
                    execution: execution.clone(),
                    node: "node".into(),
                    invocation_id: "invocation".into(),
                    generation: 0,
                    owner_id: "owner".into(),
                    engine_instance_id: None,
                    engine_epoch: None,
                    fencing_token: None,
                    now: chrono::Utc::now(),
                    lease_duration: TimeDuration::ZERO,
                },
            )
            .await;
        let _ = store
            .renew_claim(
                &context,
                NodeClaimRenewal {
                    execution: execution.clone(),
                    invocation_id: "invocation".into(),
                    owner_id: "owner".into(),
                    engine_instance_id: None,
                    engine_epoch: None,
                    fencing_token: FencingToken::INITIAL,
                    now: chrono::Utc::now(),
                    lease_duration: TimeDuration::ZERO,
                },
            )
            .await;
        let _ = store
            .release_claim(
                &context,
                NodeClaimRelease {
                    execution,
                    invocation_id: "invocation".into(),
                    owner_id: "owner".into(),
                    engine_instance_id: None,
                    engine_epoch: None,
                    fencing_token: FencingToken::INITIAL,
                },
            )
            .await;

        // Assert
        assert_eq!(bundle.catalog.names().count(), REMOTE_PORT_NAMES.len());
        assert!(!token.as_str().is_empty());
    }

    #[test]
    fn remote_wire_helpers_cover_supported_shapes_and_reject_malformed_values() {
        // Arrange
        let context = NodeContext::new();
        let execution = ExecutionRef::new("workflow", "run").expect("execution");
        let descriptor = WorkerDescriptor {
            worker_id: "worker".into(),
            generation: 2,
            build_id: "build-2".into(),
            available_slots: 1,
            active_leases: 0,
            labels: Default::default(),
            capabilities: Default::default(),
            ports: Default::default(),
            protocol_range: VersionRange::new(Version::init(), Version::new(2, 0, 0)),
            scopes: Default::default(),
            capacity_class: "default".into(),
            engine_instance_id: Some("engine-1/boot-1".into()),
            engine_epoch: Some(7),
            last_observed_at: chrono::Utc::now(),
            state: WorkerState::Draining,
        };
        let hello = WorkerHello {
            worker_id: "worker".into(),
            build_id: "build".into(),
            deployment: None,
            worker_instance_id: String::new(),
            session_id: String::new(),
            contract_digest: String::new(),
            capabilities: Default::default(),
            available_slots: 1,
            queues: Default::default(),
            protocol_min: 1,
            protocol_max: 1,
            operator_manifests: Vec::new(),
            workflow_manifests: Vec::new(),
            ports: Default::default(),
            draining: false,
            reconnect_manifest: Vec::new(),
        };
        let event_request = EventWaitRequest {
            execution: execution.clone(),
            invocation_id: "invocation".into(),
            node_id: "node".into(),
            node: Default::default(),
            event_name: "event".into(),
            correlation_key: "correlation".into(),
            timeout: TimeDuration::from_millis(10),
            match_expression: None,
            payload: Default::default(),
        };

        // Act
        let descriptor_value = worker_descriptor_wire(&descriptor);
        let hello_value =
            worker_hello_wire_for_engine(&hello, &Default::default(), "engine-1/boot-1", 7);
        let parsed = worker_descriptor_from_wire(json!({
            "worker_id": "worker",
            "protocol_range": {"min": {"major": 1}, "max": {"major": 2}},
            "capabilities": ["blob.reference.v1"],
            "ports": ["blobStorePort"],
            "state": "stale",
            "last_observed_at": 0,
            "generation": 3,
            "capacityClass": "small",
            "engineInstanceId": "engine-1/boot-1",
            "engineEpoch": 7
        }))
        .expect("descriptor");
        let _ = selector_wire(&Default::default());
        let _ = decode_worker_descriptors(Value::Null).expect_err("array required");
        let _ = decode_resolved_secrets(json!([{
            "targetName": "api",
            "value": "secret"
        }]))
        .expect("secrets");
        let _ = decode_resolved_secrets(Value::Null).expect_err("array required");
        let _ = decode_execution_view(Value::Null).expect_err("view required");
        let _ = decode_execution_events(Value::Array(Vec::new())).expect("empty events");
        let _ = decode_execution_event_page(json!({})).expect("empty page");
        let _ = decode_execution_event(&json!({})).expect_err("event required");
        let _ = idempotency_string(&Idempotency::None);
        let key = IdempotencyKey::new("request").expect("key");
        let _ = idempotency_string(&Idempotency::Key(key));
        let _ = decode_claim(json!({
            "execution": serde_json::to_value(&execution).expect("execution"),
            "expiresAt": 0
        }))
        .expect("claim");
        let _ = scope_wire(&StateScope::Execution(execution.clone()));
        let _ = scope_wire(&StateScope::RootExecution(execution.clone()));
        let _ = scope_wire(&StateScope::Workflow(WorkflowStateScope {
            namespace: "namespace".into(),
            environment: "environment".into(),
            workflow_id: "workflow".into(),
        }));
        let _ = scope_wire(&StateScope::Namespace(NamespaceStateScope {
            namespace: "namespace".into(),
            environment: "environment".into(),
            name: "name".into(),
        }));
        let _ = hydration_wire(StateHydration::Eager);
        let _ = hydration_wire(StateHydration::Bounded { bytes: 1 });
        let _ = hydration_wire(StateHydration::KeysOnly);
        let _ = decode_state_entries(
            json!([{"key": "user:key", "value": 1, "revision": 2}]),
            &context,
        )
        .expect("state entries");
        let _ = decode_state_lookup(json!({"value": 1, "revision": 2}), &context)
            .expect("state lookup");
        let _ = decode_state_lookup(Value::Null, &context).expect("missing state");
        let _ = parse_state_key("user:key").expect("user key");
        let _ = parse_state_key("engine:key").expect("engine key");
        let _ = parse_state_key("extension:one/key").expect("extension key");
        let _ = parse_state_key("key").expect("default key");
        let _ = parse_state_key("extension:invalid").expect_err("invalid extension key");
        let _ = job_control_wire("delivery".into());
        let _ = event_wait_wire(&event_request);
        let _ = metric_wire(&MetricRecord::default());
        let _ = millis_date(0).expect("timestamp");
        let _ = millis_date(i64::MAX).expect_err("invalid timestamp");
        let serialized_error = serde_json::from_str::<Value>("[").expect_err("invalid json");
        let _ = serialize_error(serialized_error);

        // Assert
        assert_eq!(descriptor_value["workerId"], "worker");
        assert_eq!(descriptor_value["engineInstanceId"], "engine-1/boot-1");
        assert_eq!(descriptor_value["engineEpoch"], 7);
        assert_eq!(hello_value["workerId"], "worker");
        assert_eq!(hello_value["engineInstanceId"], "engine-1/boot-1");
        assert_eq!(hello_value["engineEpoch"], 7);
        assert_eq!(parsed.worker_id, "worker");
        assert_eq!(parsed.state, WorkerState::Stale);
        assert_eq!(
            parsed.engine_instance_id.as_deref(),
            Some("engine-1/boot-1")
        );
        assert_eq!(parsed.engine_epoch, Some(7));
    }
}

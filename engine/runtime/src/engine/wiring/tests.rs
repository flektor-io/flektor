#![expect(
    clippy::disallowed_methods,
    reason = "Ignored benchmark tests read their documented tuning environment variables."
)]

use crate::adapters::engine_membership::InMemoryEngineMembership;
use crate::clock::SystemClock;
use crate::contracts::ports::EngineMembershipConfig;
use futures::future::join_all as FutureJoinAll;
use futures::stream::iter as StreamIter;
use std::env;
use std::io::stdout as IoStdout;
use std::ptr::eq as PtrEq;
use std::slice::from_ref as SliceFromRef;
use std::sync::Mutex as SyncMutex;
use std::time::Duration as TimeDuration;
use std::time::Instant as TimeInstant;
use tokio::sync::Notify;
use tokio::sync::RwLock as SyncRwLock;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::timeout as TimeTimeout;

use crate::application::plan::{ScheduledNode, SkippedNode};
use crate::contracts::ports::{
    EngineActivation, EngineDescriptor, EngineDrainRequest, EngineHeartbeat, EngineLease,
    EngineMembershipConnectorKey, EngineMembershipError, EngineMembershipPort,
    EngineMembershipQuery, EngineMembershipState, EngineRegistration, EngineTermination,
    EventEnvelope, EventIngressPort, EventIngressRequest, EventIngressScope, ExecutionAuditBegin,
    ExecutionAuditCompletion, ExecutionAuditConnectorKey, ExecutionAuditError, ExecutionAuditPort,
    ExecutionAuditReceipt, ExpiredEngineLease, InvocationOutcome, JobConsumer, ProfileResolution,
    ResourceLifecycle, RuntimePortSet, TenantOperatorAllowSet, TenantOperatorAuthorizationPort,
    TenantOperatorGrant,
};
use crate::contracts::ports::{ExecutionJournalStore, ExecutionWorkflowRegistryStore};
use crate::contracts::ports::{WorkflowCircuitBreakerState, WorkflowCircuitBreakerStore};
use crate::domain::context::{
    Clock, DefinitionHash, InvocationId, ProductScope, ProfileScope, ProfileSelector,
    ProfileVersionSelector, RuntimeProfileRef, TransitionId,
};
use crate::domain::node::{CancelOn, LifecycleHooks, NodePolicies, OnFailure, RetryPolicy};
use crate::domain::state::{
    ControlStepPhase, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, OperatorPinOrigin,
    PackagePin, PinProvenance, STATE_SAGA, STATE_STATUSES, SagaStack,
};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{
    CancelPrevious, DEFER_DEPTH_METADATA_KEY, DeferReceiptStatus, DeferRunOn, DeferSpec,
    DefinitionArtifact, Edge, Endpoint, InvocationTrigger, MAX_TIMER_MS, NodeStatus, SkipReason,
    TriggerSource, ValueExpression, WorkflowProgram, WorkflowRegistration, WorkflowRegistryRecord,
    defer_receipts,
};
use crate::engine::EngineIdentityOptions;
use crate::engine::membership::MembershipLeaseGuard;
use crate::engine::wiring::{
    Arc, BTreeSet, BlobHydrationMode, BlobInput, BlobOffloadConfig, BlobRef, CancellationToken,
    CoreError, DateTime, Duration, Engine, EventKind, ExecutionPinCache, ExecutionPinPlanner,
    ExecutionPins, ExecutionRef, ExecutionView, HookMoment, HydrationSession, Idempotency,
    IdempotencyKey, InvocationTarget, Job, JobKind, NORMALIZED_SCHEMA_VERSION, NodeContext,
    REDACTION_PLAN_CACHE_CAPACITY, Registry, RuntimePorts, RuntimeProfileBinding, SchemaMode,
    StartMetadataContext, SubscriptionKind, TestIdGen, Utc, WorkflowDocument, WorkflowStatus,
    artifact_refs_in_snapshot, attach_artifact_provenance, blob_ref_from_map, build_start_timeline,
    collect_artifact_refs, collect_artifact_refs_in_map, derive_keyless_execution_id,
    derive_start_identity, invalid_input_error, json_depth, materialize_output_value,
    materialize_output_value_cached, offload_output_value, redaction_plan_for,
    referenced_blob_nodes, schema_mode, subscription_from, validate_hydration_policy,
    validate_keys_only_hydration, view_has_blob_refs,
};
use flektor_contracts::domain::deployment::{
    DeploymentBuild, DeploymentId, RolloutDecision, RolloutPolicyRecord, SetRolloutPolicyRequest,
};

use super::TimelineEntry;
use crate::application::operators::BuiltinOperators;
use crate::contracts::configuration::{DecisionBudgetConfig, ResolvedSecret};
use crate::contracts::ports::{
    ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactPartitions, ArtifactProducer,
    ArtifactRef, ArtifactRetention, ArtifactScope, ArtifactStream, ArtifactWriteHandle,
    ArtifactWriteMetadata, CatalogEntry, ConnectorPackageRegistration, DeploymentBuildPage,
    DeploymentBuildPageRequest, DeploymentMutationIdentity, DeploymentRegistryConnectorKey,
    DeploymentRegistryPort, ImplementationState, OperatorDescriptor, OperatorRegistration,
};
use crate::contracts::ports::{
    ArtifactStorePort, BlobStorePort, BuiltinRegistry, ConfigProvider, RuntimeProfilePort,
};
use crate::contracts::ports::{EffectClass, EffectDeclaration};
use crate::contracts::telemetry::Metrics;
use crate::domain::context::ExecutionContext;
use crate::domain::error::{ErrorCode, ErrorPhase};
use crate::domain::node::WakeReason;
use crate::domain::node::{
    ConcurrencyControl, FlowControl, NodeDefinition, Operation, Precondition,
};
use crate::domain::state::NodeState;
use crate::domain::state::WakePayload;
use crate::domain::utils::Version;
use crate::domain::workflow::DefinitionProvenance;
use crate::domain::workflow::DocumentHash;
use crate::domain::workflow::SchemaViolation;
use crate::domain::workflow::{
    Workflow, WorkflowCircuitBreakerFailurePolicy, WorkflowCircuitBreakerOpenPolicy,
    WorkflowCircuitBreakerPolicy, WorkflowCircuitBreakerRecoveryPolicy, WorkflowPolicies,
};
use crate::engine::completion::CompletionInput;
use crate::engine::lanes::LaneRegistry;
use crate::engine::{Options, StartOptions, TxnMutation, TxnOutcome, WriteMode};
use crate::engine_api::WorkflowExtensionRegistry;
use crate::event_ingress::DurableEventBroker;
use crate::local::volatile::VolatileScheduler;
use crate::local::volatile::{
    VolatileBlobStore, VolatileClock, VolatileExecutionStore, VolatileJobQueue,
};
use crate::operator_fixtures::OperatorFixtures;
use crate::workflow_circuit_breaker::InMemoryWorkflowCircuitBreakerStore;
use chrono::Duration as ChronoDuration;
use hashlink::LruCache;
use serde::Deserialize;
use serde_json::json;
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};

struct CampaignTenantOperatorAuthorization {
    allow_set: Arc<TenantOperatorAllowSet>,
}

#[async_trait::async_trait]
impl TenantOperatorAuthorizationPort for CampaignTenantOperatorAuthorization {
    async fn load_allow_set(
        &self,
        _organization: &str,
    ) -> Result<Arc<TenantOperatorAllowSet>, CoreError> {
        Ok(Arc::clone(&self.allow_set))
    }

    async fn compare_and_set_allow_set(
        &self,
        _organization: &str,
        _expected_revision: u64,
        _operators: BTreeSet<TenantOperatorGrant>,
    ) -> Result<TenantOperatorAllowSet, CoreError> {
        Err(CoreError::AdminUnavailable)
    }
}

mod package_pins;

fn engine_with_ports(ports: RuntimePorts) -> (Engine, Arc<VolatileJobQueue>) {
    let queue = VolatileJobQueue::new(16);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "wiring-helpers".into(),
        planner: Default::default(),
    })
    .unwrap();
    (engine, queue)
}

struct UnhealthyProfileResource {
    capability: &'static str,
    ports: &'static [&'static str],
}

#[async_trait::async_trait]
impl ResourceLifecycle for UnhealthyProfileResource {
    fn name(&self) -> &str {
        "unhealthy-profile-provider"
    }

    fn quiesce(&self) {}

    async fn health(&self) -> Result<(), CoreError> {
        Err(CoreError::Message {
            message: "provider unavailable".into(),
        })
    }

    fn profile_capability(&self) -> Option<&'static str> {
        Some(self.capability)
    }

    fn profile_admission_capability(&self, required: &RuntimePortSet) -> Option<&'static str> {
        required
            .iter()
            .any(|port| self.ports.contains(&port.as_str()))
            .then_some(self.capability)
    }
}

struct UnavailableEngineMembership;

#[async_trait::async_trait]
impl EngineMembershipPort for UnavailableEngineMembership {
    async fn register(
        &self,
        _context: &NodeContext,
        _registration: EngineRegistration,
    ) -> Result<EngineLease, EngineMembershipError> {
        Err(EngineMembershipError::Unavailable)
    }

    async fn activate(
        &self,
        _context: &NodeContext,
        _activation: EngineActivation,
    ) -> Result<EngineLease, EngineMembershipError> {
        Err(EngineMembershipError::Unavailable)
    }

    async fn heartbeat(
        &self,
        _context: &NodeContext,
        _heartbeat: EngineHeartbeat,
    ) -> Result<EngineLease, EngineMembershipError> {
        Err(EngineMembershipError::Unavailable)
    }

    async fn begin_drain(
        &self,
        _context: &NodeContext,
        _request: EngineDrainRequest,
    ) -> Result<EngineLease, EngineMembershipError> {
        Err(EngineMembershipError::Unavailable)
    }

    async fn terminate(
        &self,
        _context: &NodeContext,
        _termination: EngineTermination,
    ) -> Result<EngineLease, EngineMembershipError> {
        Err(EngineMembershipError::Unavailable)
    }

    async fn list(
        &self,
        _context: &NodeContext,
        _query: EngineMembershipQuery,
    ) -> Result<Vec<EngineDescriptor>, EngineMembershipError> {
        Err(EngineMembershipError::Unavailable)
    }

    async fn recover_stale(
        &self,
        _context: &NodeContext,
        _limit: usize,
    ) -> Result<Vec<ExpiredEngineLease>, EngineMembershipError> {
        Err(EngineMembershipError::Unavailable)
    }
}

/// Applies heartbeats at once and returns their answer only when the test allows it.
struct LateHeartbeatMembership {
    inner: InMemoryEngineMembership,
    applied: Notify,
    answer: Notify,
}

#[async_trait::async_trait]
impl EngineMembershipPort for LateHeartbeatMembership {
    async fn register(
        &self,
        context: &NodeContext,
        registration: EngineRegistration,
    ) -> Result<EngineLease, EngineMembershipError> {
        self.inner.register(context, registration).await
    }

    async fn activate(
        &self,
        context: &NodeContext,
        activation: EngineActivation,
    ) -> Result<EngineLease, EngineMembershipError> {
        self.inner.activate(context, activation).await
    }

    async fn heartbeat(
        &self,
        context: &NodeContext,
        heartbeat: EngineHeartbeat,
    ) -> Result<EngineLease, EngineMembershipError> {
        let lease = self.inner.heartbeat(context, heartbeat).await;
        self.applied.notify_one();
        self.answer.notified().await;
        lease
    }

    async fn begin_drain(
        &self,
        context: &NodeContext,
        request: EngineDrainRequest,
    ) -> Result<EngineLease, EngineMembershipError> {
        self.inner.begin_drain(context, request).await
    }

    async fn terminate(
        &self,
        context: &NodeContext,
        termination: EngineTermination,
    ) -> Result<EngineLease, EngineMembershipError> {
        self.inner.terminate(context, termination).await
    }

    async fn list(
        &self,
        context: &NodeContext,
        query: EngineMembershipQuery,
    ) -> Result<Vec<EngineDescriptor>, EngineMembershipError> {
        self.inner.list(context, query).await
    }

    async fn recover_stale(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<ExpiredEngineLease>, EngineMembershipError> {
        self.inner.recover_stale(context, limit).await
    }
}

fn defer_engine_with_store() -> (Engine, Arc<VolatileExecutionStore>) {
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let engine = Engine::new(Options {
        store: store.clone(),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().expect("builtins")),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "defer-test".into(),
        planner: Default::default(),
    })
    .expect("engine");
    (engine, store)
}

#[tokio::test]
async fn unhealthy_profile_provider_stops_dependent_starts_but_not_independent_ones() {
    // Arrange
    let (engine, _) = engine_with_ports(RuntimePorts {
        resources: vec![Arc::new(UnhealthyProfileResource {
            capability: "durable_state",
            ports: &["scheduler"],
        })],
        ..RuntimePorts::default()
    });
    let document = |workflow_id: &str, operation: Operation| {
        WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: workflow_id.into(),
                entry: vec!["start".into()],
                event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "start".into(),
                operation,
                input: json!({"durationMs": 10}).as_object().cloned().unwrap(),
                ..NodeDefinition::default()
            }],
        )
    };

    // Act
    let dependent = engine
        .start(
            &NodeContext::new(),
            document("scheduler-dependent", Operation::Delay),
            JsonMap::new(),
        )
        .await;
    let independent = engine
        .start(
            &NodeContext::new(),
            document("scheduler-independent", Operation::Mapping),
            JsonMap::new(),
        )
        .await;

    // Assert
    assert!(matches!(
        dependent,
        Err(CoreError::ProfileProviderUnavailable { capability })
            if capability == "durable_state"
    ));
    assert!(independent.is_ok());
}

#[tokio::test]
async fn unhealthy_provider_never_widens_quotas() {
    // Arrange
    let (engine, queue) = engine_with_ports(RuntimePorts {
        resources: vec![Arc::new(UnhealthyProfileResource {
            capability: "distributed_control",
            ports: &["flow_control"],
        })],
        ..RuntimePorts::default()
    });
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "quota-dependent".into(),
            entry: vec!["limited".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "limited".into(),
            operation: Operation::Mapping,
            flow_control: Some(FlowControl {
                concurrency: Some(ConcurrencyControl {
                    key: json!("global"),
                    limit: 1,
                    scope: Default::default(),
                }),
                ..FlowControl::default()
            }),
            ..NodeDefinition::default()
        }],
    );

    // Act
    let result = engine
        .start(&NodeContext::new(), document, JsonMap::new())
        .await;

    // Assert
    assert!(matches!(
        result,
        Err(CoreError::ProfileProviderUnavailable { capability })
            if capability == "distributed_control"
    ));
    assert_eq!(queue.len(), 0);
}

struct CountingBlobStore {
    inner: Arc<VolatileBlobStore>,
    reads: Arc<AtomicUsize>,
}

struct ProvenanceArtifactStore {
    content: Vec<u8>,
    reads: Arc<AtomicUsize>,
    promotions: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl ArtifactStorePort for ProvenanceArtifactStore {
    async fn begin_write(
        &self,
        _context: &NodeContext,
        _metadata: ArtifactWriteMetadata,
    ) -> Result<ArtifactWriteHandle, CoreError> {
        Err(CoreError::Message {
            message: "write is not used by this test".into(),
        })
    }

    async fn write_part(
        &self,
        _context: &NodeContext,
        _handle: &ArtifactWriteHandle,
        _bytes: Vec<u8>,
    ) -> Result<ArtifactPart, CoreError> {
        Err(CoreError::Message {
            message: "write is not used by this test".into(),
        })
    }

    async fn finish_write(
        &self,
        _context: &NodeContext,
        _handle: &ArtifactWriteHandle,
        _manifest: ArtifactManifest,
    ) -> Result<ArtifactRef, CoreError> {
        Err(CoreError::Message {
            message: "write is not used by this test".into(),
        })
    }

    async fn cancel_write(
        &self,
        _context: &NodeContext,
        _handle: &ArtifactWriteHandle,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn open_read(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
    ) -> Result<ArtifactStream, CoreError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(StreamIter([Ok(self.content.clone())])))
    }

    async fn describe(
        &self,
        _context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactRef, CoreError> {
        Ok(reference.clone())
    }

    async fn pin(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
        _owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn release(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
        _owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn promote_pin(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
        _write_owner: ArtifactOwner,
        _execution_owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        self.promotions.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn collect_garbage(
        &self,
        _context: &NodeContext,
        _now: &str,
    ) -> Result<usize, CoreError> {
        Ok(0)
    }
}

#[async_trait::async_trait]
impl BlobStorePort for CountingBlobStore {
    async fn put_if_absent(
        &self,
        context: &NodeContext,
        blob: BlobInput,
    ) -> Result<BlobRef, CoreError> {
        self.inner.put_if_absent(context, blob).await
    }

    async fn get(&self, context: &NodeContext, reference: &BlobRef) -> Result<Vec<u8>, CoreError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.get(context, reference).await
    }

    async fn delete(&self, context: &NodeContext, reference: &BlobRef) -> Result<(), CoreError> {
        self.inner.delete(context, reference).await
    }
}

#[tokio::test]
async fn offload_and_materialize_are_content_addressed_and_lossless() {
    let store = VolatileBlobStore::new();
    let context = NodeContext::new();
    let config = BlobOffloadConfig::enabled_with_threshold(1);
    let value = json!({"payload": "large enough for the configured threshold"});

    let reference = offload_output_value(&*store, &context, &value, &config)
        .await
        .expect("offload");
    assert!(BlobRef::from_value(&reference).expect("marker").is_some());
    assert_eq!(store.len(), 1);

    let mut hydrated_bytes = 0;
    let restored =
        materialize_output_value(&*store, &context, &reference, &config, &mut hydrated_bytes)
            .await
            .expect("materialize");
    assert_eq!(restored, value);

    let second = offload_output_value(&*store, &context, &reference, &config)
        .await
        .expect("idempotent offload");
    assert_eq!(second, reference);
    assert_eq!(store.len(), 1);

    let inline_config = BlobOffloadConfig {
        threshold_bytes: 1_000_000,
        ..config.clone()
    };
    let inline = offload_output_value(&*store, &context, &value, &inline_config)
        .await
        .expect("inline fallback");
    assert_eq!(inline, value);
    let mut inline_hydrated_bytes = 0;
    assert_eq!(
        materialize_output_value(
            &*store,
            &context,
            &inline,
            &inline_config,
            &mut inline_hydrated_bytes
        )
        .await
        .expect("inline materialization"),
        value
    );
}

#[tokio::test]
async fn a_cas_retry_reuses_the_same_transition_timestamp() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    store.fail_next_commits(1);
    let first_now = DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
        .expect("timestamp")
        .with_timezone(&Utc);
    let later_now = DateTime::parse_from_rfc3339("2026-01-02T03:04:06Z")
        .expect("timestamp")
        .with_timezone(&Utc);
    let clock = Arc::new(VolatileClock::at(first_now));
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: Some(clock.clone()),
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "durable-time-test".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let execution = engine
        .start(
            &NodeContext::new(),
            WorkflowDocument::new(
                Version::new(1, 0, 0),
                Workflow {
                    id: "timestamp-retry".into(),
                    entry: vec!["start".into()],
                    event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
                    ..Default::default()
                },
                vec![NodeDefinition {
                    id: "start".into(),
                    operation: Operation::Mapping,
                    ..Default::default()
                }],
            ),
            JsonMap::new(),
        )
        .await
        .expect("start");
    let execution = ExecutionRef::new(execution, "run-0").expect("execution");
    let mut observed = Vec::new();
    let context = NodeContext::new();

    // Act
    let result = engine
        .commit_with_lane(&context, &execution, |mut current| {
            observed.push(current.metadata.now);
            clock.set(later_now);
            current.revision += 1;
            current.timeline_mut().push(Default::default());
            async move {
                Ok(TxnOutcome::commit(TxnMutation {
                    expected_revision: current.revision - 1,
                    snapshot: current,
                    jobs: Vec::new(),
                    write: WriteMode::Lifecycle,
                    state_mutation: None,
                    value: (),
                }))
            }
        })
        .await;

    // Assert
    assert!(result.is_ok());
    assert_eq!(observed, vec![Some(first_now), Some(first_now)]);
    assert_eq!(
        store
            .load(&NodeContext::new(), &execution)
            .await
            .unwrap()
            .unwrap()
            .metadata
            .now,
        Some(first_now)
    );
}

#[tokio::test]
async fn malformed_or_missing_blob_references_fail_closed() {
    let store = VolatileBlobStore::new();
    let context = NodeContext::new();
    let config = BlobOffloadConfig::enabled_with_threshold(1);
    let reference = BlobRef {
        hash: format!("sha256:{}", "a".repeat(64)),
        size: 1,
        location: "memory://missing".into(),
        content_type: "application/json".into(),
        schema_version: 1,
    }
    .to_value()
    .expect("reference");
    let mut hydrated_bytes = 0;
    let error =
        materialize_output_value(&*store, &context, &reference, &config, &mut hydrated_bytes)
            .await
            .expect_err("missing blob must fail");
    assert!(error.to_string().contains("<redacted>"));
}

#[tokio::test]
async fn materialization_deduplicates_duplicate_snapshot_references() {
    let inner = VolatileBlobStore::new();
    let reads = Arc::new(AtomicUsize::new(0));
    let store = CountingBlobStore {
        inner: inner.clone(),
        reads: reads.clone(),
    };
    let context = NodeContext::new();
    let config = BlobOffloadConfig::enabled_with_threshold(1);
    let reference = offload_output_value(&store, &context, &json!({"payload": "shared"}), &config)
        .await
        .expect("offload");
    let mut session = HydrationSession::default();
    let first =
        materialize_output_value_cached(&store, &context, &reference, &config, &mut session)
            .await
            .expect("first materialization");
    let second =
        materialize_output_value_cached(&store, &context, &reference, &config, &mut session)
            .await
            .expect("second materialization");

    assert_eq!(first, second);
    assert_eq!(reads.load(Ordering::SeqCst), 1);
}

#[test]
fn bounded_hydration_enforces_output_count_and_keys_only_skips_fetch() {
    let bounded = BlobOffloadConfig {
        enabled: true,
        hydration_mode: BlobHydrationMode::Bounded,
        max_outputs: 1,
        ..BlobOffloadConfig::default()
    };
    assert!(validate_hydration_policy(&bounded, 1).is_ok());
    assert!(matches!(
        validate_hydration_policy(&bounded, 2),
        Err(CoreError::Blob { reason: message }) if message.contains("output limit")
    ));

    let keys_only = BlobOffloadConfig {
        enabled: true,
        hydration_mode: BlobHydrationMode::KeysOnly,
        max_outputs: 1,
        ..BlobOffloadConfig::default()
    };
    assert!(validate_hydration_policy(&keys_only, 2).is_ok());
}

#[test]
fn keys_only_hydration_rejects_a_referenced_blob_without_fetching() {
    let reference = BlobRef {
        hash: format!("sha256:{}", "b".repeat(64)),
        size: 4,
        location: "memory://blob".into(),
        content_type: "application/json".into(),
        schema_version: 1,
    };
    let mut raw_view = json!({
        "schema_version": 1,
        "execution": {"executionId": "keys-only", "runId": "run-0"},
        "definition": {
            "api_version": "1.0.0",
            "workflow": {"id": "keys-only", "event_schema": {"type": "object"}},
            "nodes": []
        },
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {}
    });
    let mut view: ExecutionView = serde_json::from_value(raw_view.take()).expect("keys-only view");
    view.nodes_mut().insert(
        "upstream".into(),
        NodeState {
            name: "upstream".into(),
            status: NodeStatus::Succeeded,
            output: reference
                .to_value()
                .expect("blob reference")
                .as_object()
                .cloned()
                .expect("la referencia es un objeto")
                .into(),
            ..Default::default()
        },
    );
    let referenced = ["upstream".to_string()].into_iter().collect();

    assert!(matches!(
        validate_keys_only_hydration(&view, &referenced),
        Err(CoreError::Blob { reason: message }) if message.contains("keys_only")
    ));
}

#[test]
fn redaction_plan_cache_reuses_the_compiled_definition_map() {
    let view: ExecutionView = serde_json::from_value(json!({
        "schema_version": 1,
        "execution": {"executionId": "redaction-cache", "runId": "run-0"},
        "definition": {
            "api_version": "1.0.0",
            "workflow": {"id": "redaction-cache", "event_schema": {"type": "object"}},
            "nodes": []
        },
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {}
    }))
    .expect("redaction view");

    let first = redaction_plan_for(&view);
    let second = redaction_plan_for(&view);
    assert!(Arc::ptr_eq(&first, &second));
}

#[test]
fn redaction_cache_promotes_recent_entries_before_eviction() {
    // Arrange
    let mut cache = LruCache::new(2);
    cache.insert("first".to_string(), Arc::new(JsonMap::new()));
    cache.insert("second".to_string(), Arc::new(JsonMap::new()));

    // Act
    let first = cache.get("first").cloned();
    cache.insert("third".to_string(), Arc::new(JsonMap::new()));

    // Assert
    assert!(first.is_some());
    assert!(cache.contains_key("first"));
    assert!(!cache.contains_key("second"));
    assert!(cache.contains_key("third"));
    assert_eq!(REDACTION_PLAN_CACHE_CAPACITY, 256);
}

#[test]
fn schema_mode_defaults_to_observe_and_accepts_enforce_case_insensitively() {
    // Arrange
    let mut metadata = ExecutionContext::default();
    metadata
        .metadata
        .insert("schemaMode".into(), json!("EnFoRcE"));

    // Act
    let enforced = schema_mode(&metadata);
    metadata
        .metadata
        .insert("schemaMode".into(), json!("other"));
    let observed = schema_mode(&metadata);

    // Assert
    assert_eq!(enforced, SchemaMode::Enforce);
    assert_eq!(observed, SchemaMode::Observe);
    assert_eq!(
        schema_mode(&ExecutionContext::default()),
        SchemaMode::Observe
    );
}

#[test]
fn invalid_input_error_preserves_pointer_rule_and_detail() {
    // Arrange
    let violation = SchemaViolation {
        pointer: "/customer/id".into(),
        rule: "required",
        detail: "missing property".into(),
    };

    // Act
    let error = invalid_input_error(&violation);

    // Assert
    let details = match error {
        CoreError::Structured(structured) => {
            assert_eq!(structured.code, "INVALID_INPUT");
            assert!(structured.message.contains("/customer/id"));
            assert!(structured.message.contains("required"));
            assert_eq!(structured.phase, Some(ErrorPhase::InputResolution));
            assert_eq!(structured.retryable, Some(false));
            assert_eq!(structured.terminal, Some(false));
            structured.details
        }
        other => panic!("unexpected error: {other:?}"),
    };
    assert_eq!(
        details,
        vec![json!({
            "pointer": "/customer/id",
            "rule": "required",
            "detail": "missing property"
        })]
    );
}

#[test]
fn json_depth_counts_nested_arrays_and_objects_without_counting_scalars() {
    // Arrange
    let nested = json!({"items": [{"value": true}]});

    // Act
    let depth = json_depth(&nested);
    let scalar_depth = json_depth(&json!("value"));

    // Assert
    assert_eq!(depth, 3);
    assert_eq!(scalar_depth, 0);
}

#[test]
fn artifact_refs_in_snapshot_discovers_only_valid_nested_references() {
    // Arrange
    let reference = ArtifactRef {
        schema_version: 1,
        artifact_id: "art_orders".into(),
        scope: ArtifactScope::new("tenant", "namespace").expect("scope"),
        digest: format!("sha256:{}", "a".repeat(64)),
        byte_size: 1,
        content_type: "application/vnd.apache.parquet".into(),
        format: "parquet".into(),
        schema_fingerprint: format!("sha256:{}", "b".repeat(64)),
        partitions: ArtifactPartitions {
            count: 1,
            manifest_digest: format!("sha256:{}", "c".repeat(64)),
        },
        producer: ArtifactProducer::default(),
        retention: ArtifactRetention::default(),
    };
    let mut snapshot: ExecutionView = serde_json::from_value(json!({
        "schema_version": 1,
        "execution": {"executionId": "artifact-scan", "runId": "run-0"},
        "definition": {
            "api_version": "1.0.0",
            "workflow": {"id": "artifact-scan", "event_schema": {"type": "object"}},
            "nodes": []
        },
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {}
    }))
    .expect("snapshot");
    snapshot.nodes_mut().insert(
        "producer".into(),
        NodeState {
            output: JsonMap::from_iter([("artifact".into(), json!({"nested": reference}))]).into(),
            ..NodeState::default()
        },
    );

    // Act
    let references = artifact_refs_in_snapshot(&snapshot);

    // Assert
    assert_eq!(references, vec![reference]);
}

#[test]
fn artifact_reference_scanning_matches_the_clone_based_reference_at_depth_fifty() {
    let reference = ArtifactRef {
        schema_version: 1,
        artifact_id: "art_deep_scan".into(),
        scope: ArtifactScope::new("tenant", "namespace").expect("scope"),
        digest: format!("sha256:{}", "a".repeat(64)),
        byte_size: 1,
        content_type: "application/vnd.apache.parquet".into(),
        format: "parquet".into(),
        schema_fingerprint: format!("sha256:{}", "b".repeat(64)),
        partitions: ArtifactPartitions {
            count: 1,
            manifest_digest: format!("sha256:{}", "c".repeat(64)),
        },
        producer: ArtifactProducer::default(),
        retention: ArtifactRetention::default(),
    };
    let mut nested = serde_json::to_value(reference.clone()).expect("serialize reference");
    for _ in 0..50 {
        nested = json!({"nested": nested});
    }

    fn collect_with_clone(value: &serde_json::Value, references: &mut Vec<ArtifactRef>) {
        if let Ok(reference) = serde_json::from_value::<ArtifactRef>(value.clone())
            && reference.validate().is_ok()
        {
            references.push(reference);
            return;
        }
        match value {
            serde_json::Value::Array(values) => {
                for value in values {
                    collect_with_clone(value, references);
                }
            }
            serde_json::Value::Object(values) => {
                for value in values.values() {
                    collect_with_clone(value, references);
                }
            }
            serde_json::Value::Null
            | serde_json::Value::Bool(_)
            | serde_json::Value::Number(_)
            | serde_json::Value::String(_) => {}
        }
    }

    let mut expected = Vec::new();
    collect_with_clone(&nested, &mut expected);
    let mut recursive = Vec::new();
    collect_artifact_refs(&nested, &mut recursive);
    let mut direct_map = Vec::new();
    collect_artifact_refs_in_map(nested.as_object().expect("outer object"), &mut direct_map);

    assert_eq!(recursive, expected);
    assert_eq!(direct_map, expected);
    assert_eq!(expected, vec![reference]);
}

#[test]
fn blob_reference_map_probe_matches_value_decoding() {
    let reference = BlobRef {
        hash: format!("sha256:{}", "a".repeat(64)),
        size: 1,
        location: "blob/test".into(),
        content_type: "application/json".into(),
        schema_version: 1,
    };
    let encoded = reference.to_value().expect("encode blob reference");
    let values = encoded.as_object().expect("blob reference object");

    assert_eq!(
        blob_ref_from_map(values).expect("decode borrowed object"),
        BlobRef::from_value(&encoded).expect("decode value")
    );
    assert_eq!(blob_ref_from_map(&JsonMap::new()).expect("no marker"), None);
    let invalid = JsonMap::from_iter([("__flektor_blob__".into(), json!("invalid"))]);
    let value_error = BlobRef::from_value(&serde_json::Value::Object(invalid.clone()))
        .expect_err("invalid marker");
    let map_error = blob_ref_from_map(&invalid).expect_err("invalid marker");
    assert_eq!(map_error.to_string(), value_error.to_string());
}

#[tokio::test]
async fn recovery_repromotes_artifacts_from_committed_snapshots() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let execution_store = VolatileExecutionStore::new(Some(queue.clone()));
    let promotions = Arc::new(AtomicUsize::new(0));
    let artifact_store = Arc::new(ProvenanceArtifactStore {
        content: b"payload".to_vec(),
        reads: Arc::new(AtomicUsize::new(0)),
        promotions: promotions.clone(),
    });
    let engine = Engine::new(Options {
        store: execution_store.clone(),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            artifact_store: Some(artifact_store),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "artifact-recovery-test".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let reference = ArtifactRef {
        schema_version: 1,
        artifact_id: "art_recovery".into(),
        scope: ArtifactScope::new("tenant", "namespace").expect("scope"),
        digest: format!("sha256:{}", "a".repeat(64)),
        byte_size: 7,
        content_type: "application/vnd.apache.parquet".into(),
        format: "parquet".into(),
        schema_fingerprint: format!("sha256:{}", "b".repeat(64)),
        partitions: ArtifactPartitions {
            count: 1,
            manifest_digest: format!("sha256:{}", "c".repeat(64)),
        },
        producer: ArtifactProducer::default(),
        retention: ArtifactRetention::default(),
    };
    let view: ExecutionView = serde_json::from_value(json!({
        "schema_version": 1,
        "execution": {"executionId": "artifact-recovery", "runId": "run-0"},
        "definition": {
            "api_version": "1.0.0",
            "workflow": {"id": "artifact-recovery", "event_schema": {"type": "object"}},
            "nodes": []
        },
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
        "state": {},
        "status": "running",
        "revision": 2,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {
            "producer": {
                "name": "producer",
                "status": "succeeded",
                "output": {"artifact": reference},
                "error": "",
                "attempts": 1,
                "started_at": "2026-01-01T00:00:00Z",
                "finished_at": "2026-01-01T00:00:01Z"
            }
        }
    }))
    .expect("snapshot");
    let execution = view.execution.clone();
    execution_store
        .restore_view(view)
        .expect("restore snapshot");
    let context = NodeContext::new();

    // Act
    let first = engine
        .recover_artifact_promotions(&context)
        .await
        .expect("first recovery");
    let second = engine
        .recover_artifact_promotions(&context)
        .await
        .expect("second recovery");

    // Assert
    assert_eq!(first, 1);
    assert_eq!(second, 1);
    assert_eq!(promotions.load(Ordering::SeqCst), 2);
    assert_eq!(execution.execution_id.as_ref(), "artifact-recovery");
}

#[tokio::test]
async fn artifact_provenance_is_recorded_once_and_replayed_without_payload_bytes() {
    let reference = ArtifactRef {
        schema_version: 1,
        artifact_id: "art_provenance".into(),
        scope: ArtifactScope::new("tenant", "namespace").expect("scope"),
        digest: format!("sha256:{}", "a".repeat(64)),
        byte_size: 7,
        content_type: "application/vnd.apache.parquet".into(),
        format: "parquet".into(),
        schema_fingerprint: format!("sha256:{}", "b".repeat(64)),
        partitions: ArtifactPartitions {
            count: 1,
            manifest_digest: format!("sha256:{}", "c".repeat(64)),
        },
        producer: ArtifactProducer::default(),
        retention: ArtifactRetention::default(),
    };
    let mut snapshot: ExecutionView = serde_json::from_value(json!({
        "schema_version": 1,
        "execution": {"executionId": "artifact-provenance", "runId": "run-0"},
        "definition": {
            "api_version": "1.0.0",
            "workflow": {"id": "artifact-provenance", "event_schema": {"type": "object"}},
            "nodes": []
        },
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {
            "producer": {
                "name": "producer",
                "status": "succeeded",
                "output": {"artifact": reference},
                "error": "",
                "attempts": 1,
                "started_at": "2026-01-01T00:00:00Z",
                "finished_at": "2026-01-01T00:00:01Z"
            }
        }
    }))
    .expect("snapshot");
    snapshot.pins.definition_provenance = Some(DefinitionProvenance {
        source: "registry".into(),
        source_ref: Some("registry://definitions/artifact-provenance".into()),
        ..DefinitionProvenance::local()
    });
    let reads = Arc::new(AtomicUsize::new(0));
    let store = ProvenanceArtifactStore {
        content: b"payload".to_vec(),
        reads: Arc::clone(&reads),
        promotions: Arc::new(AtomicUsize::new(0)),
    };
    let context = NodeContext::new();

    attach_artifact_provenance(&store, &context, &mut snapshot)
        .await
        .expect("first provenance");
    let first_state = snapshot
        .state
        .get("artifact_provenance")
        .cloned()
        .expect("provenance state");
    attach_artifact_provenance(&store, &context, &mut snapshot)
        .await
        .expect("replay provenance");

    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(
        snapshot.state.get("artifact_provenance"),
        Some(&first_state)
    );
    assert_eq!(
        first_state[0]["digest"],
        ArtifactScope::content_hash(b"payload")
    );
    assert_eq!(first_state[0]["activity"]["nodeId"], "producer");
    assert_eq!(first_state[0]["definitionProvenance"]["source"], "registry");
    assert!(
        !serde_json::to_string(&snapshot.state)
            .expect("state serialization")
            .contains("payload")
    );
}

#[test]
fn referenced_blob_nodes_include_response_and_end_nodes() {
    // Arrange
    let document = WorkflowDocument {
        workflow: Workflow {
            response_node: Some("response".into()),
            ..Workflow::default()
        },
        nodes: vec![NodeDefinition {
            id: "end".into(),
            operation: Operation::End,
            ..NodeDefinition::default()
        }],
        ..WorkflowDocument::default()
    };
    let mut snapshot: ExecutionView = serde_json::from_value(json!({
        "schema_version": 1,
        "execution": {"executionId": "blob-refs", "runId": "run-0"},
        "definition": WorkflowDocument::default(),
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {}
    }))
    .expect("snapshot");
    snapshot.definition = document.into();

    // Act
    let references = referenced_blob_nodes(&snapshot);

    // Assert
    assert!(references.contains("response"));
    assert!(references.contains("end"));
}

#[test]
fn start_timeline_distinguishes_init_hooks_skips_and_initial_node_starts() {
    // Arrange
    let started_at = DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
        .expect("timestamp")
        .with_timezone(&Utc);
    let scheduled = ScheduledNode {
        spec: Arc::new(NodeDefinition {
            id: "mapping".into(),
            ..NodeDefinition::default()
        }),
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
    };
    let skipped = SkippedNode {
        name: "guarded".into(),
        reason: SkipReason::Precondition {
            id: "condition".into(),
            index: 0,
        },
    };
    let plain_definition = WorkflowDocument::default();
    let mut hook_definition = plain_definition.clone();
    hook_definition.hooks.init = Some(Box::new(NodeDefinition {
        id: "init".into(),
        ..NodeDefinition::default()
    }));

    // Act
    let plain = build_start_timeline(
        SliceFromRef(&scheduled),
        SliceFromRef(&skipped),
        started_at,
        &plain_definition,
    );
    let hooked = build_start_timeline(SliceFromRef(&scheduled), &[], started_at, &hook_definition);

    // Assert
    assert_eq!(plain[0].kind, EventKind::WorkflowStarted);
    assert_eq!(plain[1].kind, EventKind::NodeSkipped);
    assert_eq!(plain[2].kind, EventKind::NodeStarted);
    assert_eq!(plain[2].node_id, "mapping");
    assert_eq!(hooked[1].kind, EventKind::NodeStarted);
    assert_eq!(hooked[1].node_id, "__flektor_hook:init:init");
}

#[tokio::test]
async fn execution_lanes_serialize_same_execution_and_release_after_guards_drop() {
    // Arrange
    let registry = LaneRegistry::new();

    // Act
    let first = registry.acquire("execution").await.expect("first lane");
    let second_registry = registry.clone();
    let waiting = tokio::spawn(async move { second_registry.acquire("execution").await });
    TaskYieldNow().await;
    let waiting_ready = !waiting.is_finished();
    drop(first);
    let second = waiting
        .await
        .expect("second lane task")
        .expect("second lane");
    drop(second);

    // Assert
    assert!(waiting_ready);
    assert!(registry.lanes.drain_all().unwrap().is_empty());
}

#[test]
fn subscriptions_decode_all_runtime_registration_kinds_and_expiration() {
    // Arrange
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new("subscription", "run-0").expect("execution"),
        invocation_id: InvocationId::new("invocation").expect("invocation id"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("transition").expect("transition id"),
        node: NodeDefinition {
            id: "node".into(),
            ..NodeDefinition::default()
        }
        .try_into()
        .expect("node reference"),
        kind: JobKind::Run,
    };
    let now = DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
        .expect("timestamp")
        .with_timezone(&Utc);
    let registrations = [
        (
            json!({"kind": "event", "eventName": "orders", "correlationKey": "id", "expiresAt": "2024-01-01T00:01:00Z"}),
            "event",
        ),
        (
            json!({"kind": "promise", "promiseRef": {"execution": {"executionId": "subscription", "runId": "run-0"}, "name": "result"}}),
            "promise",
        ),
        (
            json!({"kind": "promise_composition", "compositionDigest": "digest"}),
            "composition",
        ),
        (
            json!({"kind": "lock", "lockKey": "key", "waitId": "wait"}),
            "lock",
        ),
        (json!({"kind": "control", "controlId": "try"}), "control"),
        (json!({"kind": "human_task", "taskId": "task"}), "human"),
        (
            json!({"kind": "timer", "wakeAt": "2024-01-01T00:02:00Z"}),
            "timer",
        ),
    ];

    // Act
    let subscriptions = registrations
        .iter()
        .map(|(registration, _)| subscription_from(&job, registration, now))
        .collect::<Vec<_>>();

    // Assert
    assert!(matches!(
        subscriptions[0].kind,
        SubscriptionKind::Event { .. }
    ));
    assert!(matches!(
        subscriptions[1].kind,
        SubscriptionKind::Promise { .. }
    ));
    assert!(matches!(
        subscriptions[2].kind,
        SubscriptionKind::PromiseComposition { .. }
    ));
    assert!(matches!(
        subscriptions[3].kind,
        SubscriptionKind::Lock { .. }
    ));
    assert!(matches!(
        subscriptions[4].kind,
        SubscriptionKind::Control { .. }
    ));
    assert!(matches!(
        subscriptions[5].kind,
        SubscriptionKind::HumanTask { .. }
    ));
    assert!(matches!(subscriptions[6].kind, SubscriptionKind::Timer));
    assert!(subscriptions[0].expires_at.is_some());
    assert!(subscriptions[0].registration.get("kind").is_some());
}

#[tokio::test]
async fn starting_a_workflow_persists_metadata_and_enqueues_initial_node() {
    // Arrange
    let queue = VolatileJobQueue::new(8);
    let start_now = DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
        .expect("timestamp")
        .with_timezone(&Utc);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: Some(Arc::new(VolatileClock::at(start_now))),
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "engine-start-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "engine-start".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );

    // Act
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::from_iter([("request".into(), json!(true))]),
            StartOptions::default(),
        )
        .await
        .expect("start view");

    // Assert
    assert_eq!(view.metadata.workflow_id, "engine-start");
    assert_eq!(view.status, WorkflowStatus::Running);
    assert_eq!(view.metadata.now, Some(start_now));
    assert_eq!(view.pending_invocations.len(), 1);
    assert!(view.pending_invocations.contains_key("mapping"));
    assert_eq!(queue.pending(), 1);

    let mut hooked_document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            entry: vec!["mapping".into()],
            id: "engine-start-hook".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    hooked_document.hooks.init = Some(Box::new(NodeDefinition {
        id: "init-hook".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    }));
    let hooked_view = engine
        .start_view_with_options(
            &NodeContext::new(),
            hooked_document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions {
                metadata: ExecutionContext {
                    workflow_id: "caller-workflow".into(),
                    now: Some(
                        DateTime::parse_from_rfc3339("2026-01-02T03:04:06Z")
                            .expect("timestamp")
                            .with_timezone(&Utc),
                    ),
                    ..ExecutionContext::default()
                },
                ..StartOptions::default()
            },
        )
        .await
        .expect("hooked start view");

    // Assert
    assert_eq!(hooked_view.metadata.workflow_id, "caller-workflow");
    assert_eq!(hooked_view.metadata.now, Some(start_now));
    assert!(
        hooked_view
            .pending_invocations
            .contains_key("__flektor_hook:init")
    );
    assert_eq!(queue.pending(), 2);
}

#[tokio::test]
async fn workflow_circuit_open_output_short_circuits_without_scheduling_nodes() {
    let queue = VolatileJobQueue::new(8);
    let breaker = InMemoryWorkflowCircuitBreakerStore::new();
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: Some(Arc::new(VolatileClock::default()) as Arc<dyn Clock>),
        id_gen: None,
        ports: RuntimePorts {
            workflow_circuit_breaker: Some(breaker.clone()),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "workflow-circuit-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "workflow-circuit-open-output".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    document.workflow.policies = WorkflowPolicies {
        circuit_breaker: Some(WorkflowCircuitBreakerPolicy {
            failure: WorkflowCircuitBreakerFailurePolicy {
                threshold: 1,
                counter_window_ms: 1_000,
                open_for_ms: 2_000,
            },
            recovery: WorkflowCircuitBreakerRecoveryPolicy {
                threshold: 1,
                counter_window_ms: 1_000,
            },
            on_open: Some(WorkflowCircuitBreakerOpenPolicy {
                output: Some(json!({"statusCode": 409, "body": {"error": "disabled"}})),
            }),
            ..WorkflowCircuitBreakerPolicy::default()
        }),
    };

    let first = engine
        .start_view_with_options(
            &NodeContext::new(),
            document.clone(),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions {
                execution: Some(ExecutionRef::new("workflow-circuit-first", "run-0").unwrap()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("initial admission");
    assert_eq!(first.status, WorkflowStatus::Running);
    assert_eq!(queue.pending(), 1);
    let key_hash = first
        .workflow_circuit_admission
        .as_ref()
        .expect("admission record")
        .key_hash
        .clone();
    breaker
        .set_state(
            &NodeContext::new(),
            &key_hash,
            WorkflowCircuitBreakerState::Open,
            None,
        )
        .await
        .expect("manual open");

    let short_circuited = engine
        .start_view_with_options(
            &NodeContext::new(),
            document.clone(),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions {
                execution: Some(ExecutionRef::new("workflow-circuit-second", "run-0").unwrap()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("short-circuit start");
    assert_eq!(short_circuited.status, WorkflowStatus::ShortCircuited);
    assert!(short_circuited.nodes.is_empty());
    assert!(short_circuited.pending_invocations.is_empty());
    assert_eq!(
        short_circuited
            .workflow_circuit_admission
            .as_ref()
            .and_then(|record| record.short_circuited_output.as_ref()),
        Some(&json!({"statusCode": 409, "body": {"error": "disabled"}}))
    );
    assert_eq!(queue.pending(), 1, "short-circuit does not schedule nodes");

    document
        .workflow
        .policies
        .circuit_breaker
        .as_mut()
        .expect("breaker policy")
        .on_open = None;
    let rejected = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions {
                execution: Some(ExecutionRef::new("workflow-circuit-third", "run-0").unwrap()),
                ..StartOptions::default()
            },
        )
        .await
        .expect_err("open breaker rejects without an output");
    assert!(matches!(
        rejected,
        CoreError::Structured(error) if error.code == "FLEKTOR.WORKFLOW.CIRCUIT_OPEN"
    ));
    assert_eq!(queue.pending(), 1, "rejected start does not schedule nodes");
}

#[tokio::test]
async fn workflow_circuit_replayed_start_uses_its_persisted_admission() {
    let queue = VolatileJobQueue::new(8);
    let breaker = InMemoryWorkflowCircuitBreakerStore::new();
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            workflow_circuit_breaker: Some(breaker.clone()),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "workflow-circuit-replay-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "workflow-circuit-replay".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            policies: WorkflowPolicies {
                circuit_breaker: Some(WorkflowCircuitBreakerPolicy::default()),
            },
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let execution = ExecutionRef::new("workflow-circuit-replay", "run-0").unwrap();
    let first = engine
        .start_view_with_options(
            &NodeContext::new(),
            document.clone(),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions {
                execution: Some(execution.clone()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("initial admission");
    let saved_admission = first
        .workflow_circuit_admission
        .clone()
        .expect("persisted admission");
    breaker
        .set_state(
            &NodeContext::new(),
            &saved_admission.key_hash,
            WorkflowCircuitBreakerState::Open,
            None,
        )
        .await
        .expect("open after initial admission");

    let replayed = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions {
                execution: Some(execution),
                ..StartOptions::default()
            },
        )
        .await
        .expect("replay uses saved decision");

    assert_eq!(replayed.workflow_circuit_admission, Some(saved_admission));
    assert_eq!(replayed.status, WorkflowStatus::Running);
}

#[tokio::test]
async fn cancel_on_event_uses_the_canonical_cancellation_transition() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let clock = Arc::new(VolatileClock::default());
    let broker = DurableEventBroker::new(
        store.clone(),
        queue.clone(),
        clock.clone(),
        Default::default(),
    );
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: Some(clock.clone()),
        id_gen: None,
        ports: RuntimePorts {
            events: Some(broker.clone()),
            event_ingress: Some(broker.clone()),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "cancel-on-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "cancel-on-workflow".into(),
            entry: vec!["start".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "start".into(),
            operation: Operation::Mapping,
            policies: NodePolicies {
                retries: Some(RetryPolicy {
                    max_attempts: 2,
                    backoff_ms: 1,
                    max_backoff_ms: None,
                    backoff_multiplier: None,
                    retry_on: None,
                    on_max_attempts: Default::default(),
                    max_next_delay_ms: None,
                    expiration_ms: None,
                    non_retryable: None,
                    retry_if: None,
                }),
                on_failure: Some(OnFailure::Continue),
                ..NodePolicies::default()
            },
            cancel_on: Some(CancelOn {
                event: "order.cancelled".into(),
                match_expression: Some(
                    json!({"$eq": ["@event.state", "cancelled"]})
                        .as_object()
                        .expect("match")
                        .clone(),
                ),
                timeout_ms: 60_000,
            }),
            ..NodeDefinition::default()
        }],
    );
    let execution_id = engine
        .start_with_options(
            &NodeContext::new(),
            document.clone(),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions {
                metadata: ExecutionContext {
                    namespace: "test".into(),
                    environment: "local".into(),
                    ..ExecutionContext::default()
                },
                ..StartOptions::default()
            },
        )
        .await
        .expect("start");
    let execution = ExecutionRef::new(execution_id, "run-0").expect("execution");
    let mut request = EventIngressRequest {
        scope: EventIngressScope {
            namespace: "test".into(),
            environment: "local".into(),
        },
        event: EventEnvelope {
            event_type: "order.cancelled".into(),
            event_id: "cancel-on-event-1".into(),
            payload: JsonMap::from_iter([("state".into(), json!("pending"))]),
            ..EventEnvelope::default()
        },
        target_execution: None,
        target_node: None,
        source_identity: None,
        event_catalog_digest: None,
    };

    // Act
    let first_receipt = broker
        .publish(&NodeContext::new(), request.clone())
        .await
        .expect("first publish");
    let first_jobs = queue
        .receive_batch(&NodeContext::new(), 16)
        .await
        .expect("first jobs");
    let first_cancel = first_jobs
        .into_iter()
        .find(|delivery| matches!(delivery.job.kind, JobKind::CancelOn { .. }))
        .expect("cancel job");
    engine
        .handle_job(&NodeContext::new(), first_cancel.job)
        .await
        .expect("mismatched event");
    let running = store
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load running")
        .expect("running view");
    request.event.event_id = "cancel-on-event-2".into();
    request.event.payload = JsonMap::from_iter([("state".into(), json!("cancelled"))]);
    let second_receipt = broker
        .publish(&NodeContext::new(), request)
        .await
        .expect("second publish");
    let second_jobs = queue
        .receive_batch(&NodeContext::new(), 16)
        .await
        .expect("second jobs");
    let second_cancel = second_jobs
        .into_iter()
        .find(|delivery| matches!(delivery.job.kind, JobKind::CancelOn { .. }))
        .expect("matching cancel job");
    let matching_cancel_job = second_cancel.job.clone();
    engine
        .handle_job(&NodeContext::new(), second_cancel.job)
        .await
        .expect("cancel");

    // Act
    let final_view = store
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load cancelled")
        .expect("cancelled view");

    let manual_execution = ExecutionRef::new("manual-cancel", "run-0").expect("execution");
    engine
        .start_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions {
                execution: Some(manual_execution.clone()),
                metadata: ExecutionContext {
                    namespace: "test".into(),
                    environment: "local".into(),
                    ..ExecutionContext::default()
                },
                ..StartOptions::default()
            },
        )
        .await
        .expect("manual start");
    queue
        .receive_batch(&NodeContext::new(), 16)
        .await
        .expect("clear manual start");
    engine
        .cancel(&NodeContext::new(), &manual_execution, "cancelled manually")
        .await
        .expect("manual cancel");
    let manual_view = store
        .load(&NodeContext::new(), &manual_execution)
        .await
        .expect("load manual cancellation")
        .expect("manual cancelled view");
    let event_timeline = final_view
        .timeline
        .iter()
        .map(|entry| entry.kind)
        .collect::<Vec<_>>();
    let manual_timeline = manual_view
        .timeline
        .iter()
        .map(|entry| entry.kind)
        .collect::<Vec<_>>();
    engine
        .handle_job(&NodeContext::new(), matching_cancel_job)
        .await
        .expect("replayed cancel");
    let replayed_view = store
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load replayed cancellation")
        .expect("replayed cancelled view");

    // Assert
    assert_eq!(first_receipt.delivered_waits, 1);
    assert_eq!(second_receipt.delivered_waits, 1);
    assert_eq!(running.status, WorkflowStatus::Running);
    assert_eq!(final_view.status, WorkflowStatus::Cancelled);
    assert!(
        final_view
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::ExecutionCancelled)
    );
    assert!(
        !final_view
            .timeline
            .iter()
            .any(|entry| entry.kind == EventKind::NodeRetrying)
    );
    assert_eq!(manual_view.status, WorkflowStatus::Cancelled);
    assert_eq!(event_timeline, manual_timeline);
    assert_eq!(replayed_view.revision, final_view.revision);
    assert_eq!(replayed_view.timeline, final_view.timeline);
}

#[tokio::test]
async fn cancel_on_timeout_filters_expired_events_without_cancelling() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let clock = Arc::new(VolatileClock::default());
    let broker = DurableEventBroker::new(
        store.clone(),
        queue.clone(),
        clock.clone(),
        Default::default(),
    );
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: Some(clock.clone()),
        id_gen: None,
        ports: RuntimePorts {
            events: Some(broker.clone()),
            event_ingress: Some(broker.clone()),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "cancel-on-timeout-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let execution_id = engine
        .start_with_options(
            &NodeContext::new(),
            WorkflowDocument::new(
                Version::new(1, 0, 0),
                Workflow {
                    id: "cancel-on-timeout".into(),
                    entry: vec!["start".into()],
                    event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                    ..Workflow::default()
                },
                vec![NodeDefinition {
                    id: "start".into(),
                    operation: Operation::Mapping,
                    cancel_on: Some(CancelOn {
                        event: "order.cancelled".into(),
                        match_expression: None,
                        timeout_ms: 100,
                    }),
                    ..NodeDefinition::default()
                }],
            ),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions {
                metadata: ExecutionContext {
                    namespace: "test".into(),
                    environment: "local".into(),
                    ..ExecutionContext::default()
                },
                ..StartOptions::default()
            },
        )
        .await
        .expect("start");
    let execution = ExecutionRef::new(execution_id, "run-0").expect("execution");
    clock.set(clock.now() + chrono::Duration::milliseconds(101));

    // Act
    let receipt = broker
        .publish(
            &NodeContext::new(),
            EventIngressRequest {
                scope: EventIngressScope {
                    namespace: "test".into(),
                    environment: "local".into(),
                },
                event: EventEnvelope {
                    event_type: "order.cancelled".into(),
                    event_id: "expired-cancel-on-event".into(),
                    payload: JsonMap::new(),
                    ..EventEnvelope::default()
                },
                target_execution: None,
                target_node: None,
                source_identity: None,
                event_catalog_digest: None,
            },
        )
        .await
        .expect("publish");
    let view = store
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load")
        .expect("view");

    // Assert
    assert_eq!(receipt.delivered_waits, 0);
    assert_eq!(view.status, WorkflowStatus::Running);
    assert_eq!(queue.len(), 1);
}

#[tokio::test]
async fn cancellation_unwinds_the_saga_once_before_running_cancel_hooks() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let clock = Arc::new(VolatileClock::default());
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: Some(clock.clone()),
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "cancellation-saga-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "cancellation-saga".into(),
            entry: vec!["start".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "start".into(),
                operation: Operation::Mapping,
                policies: NodePolicies {
                    compensate_with: Some("undo".into()),
                    ..NodePolicies::default()
                },
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "undo".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            },
        ],
    );
    let mut document = document;
    document.hooks = LifecycleHooks {
        cancelled: Some(Box::new(NodeDefinition {
            id: "cancel-hook".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        exit: Some(Box::new(NodeDefinition {
            id: "exit-hook".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        })),
        ..LifecycleHooks::default()
    };
    let mut view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start");
    queue
        .receive_batch(&NodeContext::new(), 16)
        .await
        .expect("clear initial job");
    let now = view.metadata.now.expect("transition time");
    let mut saga = SagaStack::default();
    saga.push("start".into(), "undo".into(), now);
    view.nodes_mut().insert(
        "start".into(),
        NodeState {
            name: "start".into(),
            status: NodeStatus::Succeeded,
            output: JsonMap::from_iter([("charged".into(), json!(true))]).into(),
            ..NodeState::default()
        },
    );
    view.nodes_mut().insert(
        "undo".into(),
        NodeState {
            name: "undo".into(),
            status: NodeStatus::Pending,
            ..NodeState::default()
        },
    );
    view.state.insert(
        STATE_STATUSES.into(),
        json!({"start": "succeeded", "undo": "pending"}),
    );
    view.state
        .insert(STATE_SAGA.into(), serde_json::to_value(saga).expect("saga"));
    let execution = view.execution.clone();
    store.restore_view(view).expect("restore view");

    // Act
    let cancelling = engine
        .cancel(&NodeContext::new(), &execution, "cancelled by event")
        .await
        .expect("cancel");
    let compensation_job = queue
        .receive_batch(&NodeContext::new(), 16)
        .await
        .expect("compensation job")
        .into_iter()
        .find_map(|delivery| {
            matches!(delivery.job.kind, JobKind::Compensate { .. }).then_some(delivery.job)
        })
        .expect("compensation");
    let during_compensation = store
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load compensating")
        .expect("compensating view");
    engine
        .claim(&NodeContext::new(), &compensation_job)
        .await
        .expect("claim compensation")
        .expect("compensation claim");
    let compensation_context = NodeContext::new().with_execution(
        &execution,
        &compensation_job.invocation_id,
        &during_compensation.metadata,
    );
    engine
        .persist_complete(CompletionInput {
            context: &compensation_context,
            job: &compensation_job,
            output: JsonMap::new(),
            variables: Default::default(),
            extension_state: Default::default(),
            expression_function_results: Vec::new(),
            state_mutation: None,
            run_err: None,
            attempts: 1,
            max_attempts: 1,
            attempt_history: &[],
            failure: None,
            finished_at: now,
            skip_reason: None,
        })
        .await
        .expect("run compensation");
    let cancelled_hook = queue
        .receive_batch(&NodeContext::new(), 16)
        .await
        .expect("cancel hook")
        .into_iter()
        .find_map(|delivery| {
            matches!(
                delivery.job.kind,
                JobKind::Hook {
                    moment: HookMoment::Cancelled
                }
            )
            .then_some(delivery.job)
        })
        .expect("cancelled hook");
    engine
        .handle_job(&NodeContext::new(), cancelled_hook)
        .await
        .expect("run cancelled hook");
    let exit_hook = queue
        .receive_batch(&NodeContext::new(), 16)
        .await
        .expect("exit hook")
        .into_iter()
        .find_map(|delivery| {
            matches!(
                delivery.job.kind,
                JobKind::Hook {
                    moment: HookMoment::Exit
                }
            )
            .then_some(delivery.job)
        })
        .expect("exit hook");
    engine
        .handle_job(&NodeContext::new(), exit_hook)
        .await
        .expect("run exit hook");
    let final_view = store
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load final")
        .expect("final view");
    let repeated_cancel = engine
        .cancel(&NodeContext::new(), &execution, "duplicate cancellation")
        .await
        .expect("duplicate cancel");

    // Assert
    assert_eq!(cancelling.status, WorkflowStatus::Compensating);
    assert_eq!(during_compensation.status, WorkflowStatus::Compensating);
    assert_eq!(final_view.status, WorkflowStatus::Cancelled);
    assert_eq!(repeated_cancel.revision, final_view.revision);
    assert_eq!(
        final_view
            .timeline
            .iter()
            .filter(|entry| entry.kind == EventKind::NodeCompensated)
            .count(),
        1
    );
    assert_eq!(
        final_view
            .hook_results()
            .iter()
            .filter(|result| result.moment == HookMoment::Cancelled)
            .count(),
        1
    );
    assert_eq!(
        final_view
            .hook_results()
            .iter()
            .filter(|result| result.moment == HookMoment::Exit)
            .count(),
        1
    );
    assert!(queue.is_empty());
}

#[tokio::test]
async fn concurrent_trigger_admissions_cancel_the_previous_execution_once() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let clock = Arc::new(VolatileClock::default());
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: Some(clock.clone()),
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "trigger-admission-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let trigger = InvocationTrigger {
        id: "orders".into(),
        source: TriggerSource::Event {
            name: "order.created".into(),
            predicate: None,
        },
        target: InvocationTarget::WorkflowRun {
            workflow_id: "trigger-workflow".into(),
            version: Version::new(1, 0, 0),
            scope: None,
        },
        key: None,
        input: ValueExpression::Path("$.payload".into()),
        idempotency: ValueExpression::Path("$.request_id".into()),
        cancel_on: None,
        cancel_previous: Some(CancelPrevious {
            scope: Some("orders".into()),
            grace_ms: 0,
        }),
        flow_control: None,
        batch: None,
    };
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "trigger-workflow".into(),
            entry: vec!["start".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            invocation_triggers: vec![trigger],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "start".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let metadata = ExecutionContext {
        namespace: "test".into(),
        environment: "local".into(),
        ..ExecutionContext::default()
    };
    let first_event = json!({
        "event": "order.created",
        "request_id": "request-1",
        "payload": {"order": 1}
    });
    let second_event = json!({
        "event": "order.created",
        "request_id": "request-2",
        "payload": {"order": 2}
    });
    let third_event = json!({
        "event": "order.created",
        "request_id": "request-3",
        "payload": {"order": 3}
    });
    let third_metadata = metadata.clone();
    let durable_document = document.clone();
    let first_context = NodeContext::new();
    let second_context = NodeContext::new();

    // Act
    let first = engine.start_trigger_with_options(
        &first_context,
        document.clone(),
        "orders",
        first_event,
        JsonMap::new(),
        StartOptions {
            metadata: metadata.clone(),
            ..StartOptions::default()
        },
    );
    let second = engine.start_trigger_with_options(
        &second_context,
        document,
        "orders",
        second_event,
        JsonMap::new(),
        StartOptions {
            metadata,
            ..StartOptions::default()
        },
    );
    let (first, second) = tokio::join!(first, second);
    let first = first.expect("first admission");
    let second = second.expect("second admission");
    let first_view = store
        .load(&NodeContext::new(), &first.execution)
        .await
        .expect("first view")
        .expect("first execution");
    let second_view = store
        .load(&NodeContext::new(), &second.execution)
        .await
        .expect("second view")
        .expect("second execution");

    let restarted_engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: Some(clock),
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "trigger-admission-restarted-tests".into(),
        planner: Default::default(),
    })
    .expect("restarted engine");
    let running = [first.clone(), second.clone()]
        .into_iter()
        .find(|receipt| {
            [first_view.clone(), second_view.clone()]
                .into_iter()
                .any(|view| {
                    view.execution == receipt.execution && view.status == WorkflowStatus::Running
                })
        })
        .expect("active receipt");
    let cancellation = CancellationToken::new();
    restarted_engine
        .active_cancellations
        .with_str(&running.execution.execution_id, |active| {
            active
                .entry(running.execution.execution_id.to_string())
                .or_default()
                .insert("grace-test".into(), cancellation.clone());
        })
        .expect("register active cancellation");
    let mut restarted_document = durable_document;
    restarted_document
        .workflow
        .invocation_triggers
        .first_mut()
        .expect("trigger")
        .cancel_previous
        .as_mut()
        .expect("cancel previous")
        .grace_ms = 50;
    let restarted_context = NodeContext::new();
    let third_future = restarted_engine.start_trigger_with_options(
        &restarted_context,
        restarted_document,
        "orders",
        third_event,
        JsonMap::new(),
        StartOptions {
            metadata: third_metadata,
            ..StartOptions::default()
        },
    );
    tokio::pin!(third_future);
    let mut completed_third = None;
    let cancellation_observed = tokio::select! {
        () = cancellation.cancelled() => true,
        result = &mut third_future => {
            completed_third = Some(result.expect("restarted admission"));
            false
        },
    };
    let active_at_fence = if cancellation_observed {
        restarted_engine
            .store
            .list_executions(
                &NodeContext::new(),
                Some("trigger-workflow"),
                &[
                    WorkflowStatus::Running.to_string(),
                    WorkflowStatus::Pausing.to_string(),
                    WorkflowStatus::Compensating.to_string(),
                ],
                256,
            )
            .await
            .expect("active executions at fence")
    } else {
        Vec::new()
    };
    let third = if cancellation_observed {
        third_future.await.expect("restarted admission")
    } else {
        completed_third.expect("completed admission")
    };
    let previous_after_restart = store
        .load(&NodeContext::new(), &running.execution)
        .await
        .expect("load previous after restart")
        .expect("previous after restart");

    // Assert
    assert_ne!(first.execution, second.execution);
    assert_eq!(
        [first_view.status, second_view.status]
            .into_iter()
            .filter(|status| *status == WorkflowStatus::Running)
            .count(),
        1
    );
    assert_eq!(
        [first_view.status, second_view.status]
            .into_iter()
            .filter(|status| *status == WorkflowStatus::Cancelled)
            .count(),
        1
    );
    assert!(first.replaced.is_some() || second.replaced.is_some());
    assert!(
        first_view
            .control
            .cancellation_reason
            .contains("cancel_previous")
            || second_view
                .control
                .cancellation_reason
                .contains("cancel_previous")
    );
    assert!(cancellation_observed);
    assert_eq!(active_at_fence.len(), 1);
    assert_eq!(third.replaced, Some(running.execution));
    assert_eq!(previous_after_restart.status, WorkflowStatus::Cancelled);
}

#[tokio::test]
async fn starting_a_workflow_evaluates_trigger_time_from_the_transition() {
    // Arrange
    let start_now = DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
        .expect("timestamp")
        .with_timezone(&Utc);
    let queue = VolatileJobQueue::new(8);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: Some(Arc::new(VolatileClock::at(start_now))),
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "engine-start-time-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "engine-start-time".into(),
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            entry: vec!["mapping".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            preconditions: vec![Precondition {
                id: Some("current-time".into()),
                condition: json!({"$eq": ["@execution.now", start_now.to_rfc3339()]})
                    .as_object()
                    .unwrap()
                    .clone(),
                negate: false,
            }],
            ..NodeDefinition::default()
        }],
    );

    // Act
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start view");

    // Assert
    assert_eq!(view.metadata.now, Some(start_now));
    assert!(view.pending_invocations.contains_key("mapping"));
}

#[tokio::test]
async fn handling_each_job_kind_reports_a_missing_execution() {
    // Arrange
    let queue = VolatileJobQueue::new(4);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "engine-dispatch-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let execution = ExecutionRef::new("missing", "run-0").expect("execution");
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution,
        invocation_id: InvocationId::new("invocation").expect("invocation id"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("transition").expect("transition id"),
        node: NodeDefinition {
            id: "node".into(),
            ..NodeDefinition::default()
        }
        .try_into()
        .expect("node reference"),
        kind: JobKind::Run,
    };
    let kinds = [
        JobKind::Wake {
            reason: WakeReason::Timer,
            payload: WakePayload::default(),
        },
        JobKind::ExtensionWake {
            extension_id: "extension".into(),
            extension_version: Version::new(1, 0, 0),
            reason: WakeReason::Timer,
            payload: Default::default(),
        },
        JobKind::ControlStep {
            control_id: "control".into(),
            parent_node: "node".into(),
            phase: ControlStepPhase::Body,
            index: 0,
        },
        JobKind::Hook {
            moment: HookMoment::Init,
        },
        JobKind::Run,
        JobKind::Compensate {
            for_node: "node".into(),
        },
        JobKind::CancelOn {
            payload: WakePayload::default(),
        },
        JobKind::StreamCoordinator {
            control_id: "control".into(),
        },
        JobKind::StreamWindow {
            control_id: "control".into(),
            delivery_id: "delivery".into(),
        },
        JobKind::WorkflowCallCancellation,
        JobKind::PublishEvent,
    ];

    // Act
    let context = NodeContext::new();
    let errors = FutureJoinAll(kinds.into_iter().map(|kind| {
        let mut job = job.clone();
        job.kind = kind;
        engine.handle_job(&context, job)
    }))
    .await;

    // Assert
    assert_eq!(errors.len(), 11);
    for result in &errors[..6] {
        assert!(matches!(result, Err(CoreError::ExecutionNotFound)));
    }
    assert!(matches!(errors[6], Err(CoreError::ExecutionNotFound)));
    assert!(matches!(errors[7], Err(CoreError::ExecutionNotFound)));
    assert!(matches!(errors[8], Err(CoreError::ExecutionNotFound)));
    assert!(matches!(errors[9], Err(CoreError::ExecutionNotFound)));
    assert!(matches!(errors[10], Err(CoreError::InvalidCommand { .. })));
}

#[tokio::test]
async fn engine_blob_offload_and_materialization_round_trip_node_outputs() {
    // Arrange
    let queue = VolatileJobQueue::new(4);
    let blob_store = VolatileBlobStore::new();
    let ports = RuntimePorts {
        blob_store: Some(blob_store.clone()),
        blob_offload: BlobOffloadConfig::enabled_with_threshold(1),
        ..RuntimePorts::default()
    };
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "engine-blob-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let mut snapshot: ExecutionView = serde_json::from_value(json!({
        "schema_version": 1,
        "execution": {"executionId": "blob-engine", "runId": "run-0"},
        "definition": {
            "api_version": "1.0.0",
            "workflow": {"id": "blob-engine", "event_schema": {"type": "object"}},
            "nodes": []
        },
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {}
    }))
    .expect("snapshot");
    snapshot.nodes_mut().insert(
        "mapping".into(),
        NodeState {
            name: "mapping".into(),
            output: JsonMap::from_iter([("payload".into(), json!("large payload"))]).into(),
            ..NodeState::default()
        },
    );
    let original = snapshot.nodes["mapping"].output.clone();
    let context = NodeContext::new();

    // Act
    engine
        .offload_snapshot(&context, &mut snapshot)
        .await
        .expect("offload snapshot");
    let offloaded = snapshot.nodes["mapping"].output.clone();
    let materialized = engine
        .materialize_view_outputs_for_references(
            &context,
            &snapshot,
            &BTreeSet::from(["mapping".to_string()]),
        )
        .await
        .expect("materialize snapshot");

    // Assert
    assert_ne!(offloaded, original);
    assert_eq!(blob_store.len(), 1);
    assert_eq!(materialized.nodes["mapping"].output, original);
}

#[test]
fn execution_pins_mark_known_operators_as_native_without_package_pins() {
    // Arrange
    let registry: Arc<dyn Registry> = {
        let registry = BuiltinOperators::with_builtins().expect("registry");
        OperatorFixtures::install_decision_table(registry.as_operator_registry());
        Arc::new(registry)
    };
    let mapping_factory = registry.lookup("MAPPING").expect("mapping factory");
    registry
        .register("ACME.DATA:RUN", mapping_factory)
        .expect("custom operator");
    let definition = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "pins".into(),
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Custom("ACME.DATA:RUN".into()),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "control".into(),
                operation: Operation::Try,
                ..NodeDefinition::default()
            },
        ],
    );

    // Act
    let pins = ExecutionPinPlanner::new(registry.as_ref(), None)
        .for_definition(&definition)
        .expect("pins");

    // Assert
    assert!(pins.operators.contains_key("ACME.DATA:RUN"));
    assert!(pins.packages.is_empty());
    let operator = pins.operators.get("ACME.DATA:RUN").expect("operator pin");
    assert_eq!(operator.origin, Some(OperatorPinOrigin::Native));
    assert_eq!(operator.package_id, None);
}

#[test]
fn execution_pin_cache_reuses_the_same_key_and_recomputes_after_registry_change() {
    let cache = ExecutionPinCache::new(2);
    let computations = AtomicUsize::new(0);
    let compute = || {
        computations.fetch_add(1, Ordering::Relaxed);
        Ok(ExecutionPins::default())
    };

    let first = cache
        .get_or_compute("definition-a", "catalog-a", compute)
        .expect("first pins");
    let second = cache
        .get_or_compute("definition-a", "catalog-a", || {
            computations.fetch_add(1, Ordering::Relaxed);
            Ok(ExecutionPins::default())
        })
        .expect("cached pins");
    let changed_catalog = cache
        .get_or_compute("definition-a", "catalog-b", || {
            computations.fetch_add(1, Ordering::Relaxed);
            Ok(ExecutionPins::default())
        })
        .expect("pins after catalog change");

    assert!(Arc::ptr_eq(&first, &second));
    assert!(!Arc::ptr_eq(&first, &changed_catalog));
    assert_eq!(computations.load(Ordering::Relaxed), 2);
}

#[test]
fn memoized_execution_pins_match_recomputed_fixture_definitions() {
    let registry: Arc<dyn Registry> =
        Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    let definitions = [
        WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "pin-fixture-mapping".into(),
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            }],
        ),
        WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "pin-fixture-control".into(),
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "control".into(),
                operation: Operation::Try,
                ..NodeDefinition::default()
            }],
        ),
        WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "pin-fixture-mapping-end".into(),
                ..Workflow::default()
            },
            vec![
                NodeDefinition {
                    id: "mapping".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "end".into(),
                    operation: Operation::End,
                    ..NodeDefinition::default()
                },
            ],
        ),
    ];
    let fingerprint = registry.as_operator_registry().catalog_fingerprint();
    let cache = ExecutionPinCache::new(definitions.len());

    for definition in definitions {
        let digest = DocumentHash::definition_hash(&definition).expect("definition digest");
        let recomputed = ExecutionPinPlanner::new(registry.as_ref(), None)
            .for_definition(&definition)
            .expect("recomputed fixture pins");
        let memoized = cache
            .get_or_compute(&digest, &fingerprint, || {
                ExecutionPinPlanner::new(registry.as_ref(), None).for_definition(&definition)
            })
            .expect("memoized fixture pins");

        assert_eq!(memoized.as_ref(), &recomputed);
    }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct NativeOperatorIdentityFixtureEntry {
    schema_version: i32,
    identity_digest: String,
}

#[derive(Debug, Deserialize)]
struct NativeOperatorIdentityFixture {
    operators: BTreeMap<String, NativeOperatorIdentityFixtureEntry>,
}

#[test]
fn native_operator_identity_fixture_matches_registered_operators() {
    // Arrange
    let registry = BuiltinOperators::with_builtins().expect("registry");
    let current = registry
        .as_operator_registry()
        .list_task_descriptors()
        .into_iter()
        .filter(|descriptor| {
            registry
                .as_operator_registry()
                .package_pin_for(&descriptor.kind)
                .is_none()
        })
        .map(|descriptor| {
            let entry = NativeOperatorIdentityFixtureEntry {
                schema_version: descriptor.schema_version,
                identity_digest: descriptor
                    .execution_identity_digest()
                    .expect("operator identity digest"),
            };
            (descriptor.kind, entry)
        })
        .collect::<BTreeMap<_, _>>();
    let expected: NativeOperatorIdentityFixture = serde_json::from_str(include_str!(
        "../../../../../contracts/1.0.0/fixtures/native-operator-identities.json"
    ))
    .expect("native operator identity fixture");
    // Assert
    assert_eq!(current.len(), expected.operators.len());
    for (kind, actual) in &current {
        let expected = expected
            .operators
            .get(kind)
            .unwrap_or_else(|| panic!("native identity fixture omits {kind}"));
        assert_eq!(expected.schema_version, actual.schema_version, "{kind}");
        assert_eq!(
            actual.identity_digest.len(),
            100,
            "{kind} identity digest shape"
        );
        assert_eq!(
            expected.identity_digest, actual.identity_digest,
            "native identity for {kind} changed; bump schema_version and update the fixture"
        );
    }
}

fn registry_with_native_operator_description(description: &str) -> Arc<dyn Registry> {
    registry_with_native_operator_schema(description, None)
}

fn registry_with_native_operator_schema(
    description: &str,
    config_schema: Option<JsonMap>,
) -> Arc<dyn Registry> {
    let registry = BuiltinOperators::with_builtins().expect("registry");
    let factory = registry.lookup("MAPPING").expect("mapping factory");
    let mut descriptor = registry
        .as_operator_registry()
        .descriptor_for("MAPPING")
        .expect("mapping descriptor")
        .as_ref()
        .clone();
    descriptor.kind = "ACME.DATA:RUN".into();
    descriptor.description = description.into();
    if let Some(config_schema) = config_schema {
        descriptor.config_schema = config_schema;
    }
    registry
        .as_operator_registry()
        .register_task(OperatorRegistration {
            descriptor,
            factory,
        })
        .expect("register native operator");
    Arc::new(registry)
}

#[tokio::test]
async fn description_only_registry_change_does_not_pause_a_waiting_execution() {
    // Arrange
    let context = NodeContext::new();
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let base_registry = registry_with_native_operator_description("Initial description");
    let changed_registry = registry_with_native_operator_description("Reworded description");
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: base_registry,
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "presentation-pin-baseline".into(),
        planner: Default::default(),
    })
    .expect("base engine");
    let mut workflow = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "presentation-pin-baseline".into(),
            entry: vec!["delay".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Custom("ACME.DATA:RUN".into()),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "delay".into(),
                operation: Operation::Delay,
                input: json!({"durationMs": 60_000}).as_object().unwrap().clone(),
                ..NodeDefinition::default()
            },
        ],
    );
    workflow.edges.push(Edge {
        from: Endpoint::node("delay"),
        to: Endpoint::node("mapping"),
        on: None,
        when: None,
        error: None,
    });
    let started = engine
        .start_view_with_options(
            &context,
            workflow,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start waiting execution");

    // Act
    let mut initial = queue
        .receive_batch(&context, 1)
        .await
        .expect("initial jobs");
    assert_eq!(initial.len(), 1);
    let delay_job = initial.remove(0).job;
    engine
        .handle_job(&context, delay_job.clone())
        .await
        .expect("suspend on delay");
    let waiting = engine
        .load(&context, &started.execution)
        .await
        .expect("load waiting execution")
        .expect("waiting execution exists");
    assert_eq!(waiting.nodes["delay"].status, NodeStatus::Waiting);
    let wake = Job {
        kind: JobKind::Wake {
            reason: WakeReason::Timer,
            payload: WakePayload::default(),
        },
        transition_id: TransitionId::new("presentation-pin-wake").expect("transition id"),
        ..delay_job
    };
    let changed_engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: changed_registry,
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            scheduler: Some(VolatileScheduler::new(queue, None)),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "presentation-pin-upgrade".into(),
        planner: Default::default(),
    })
    .expect("changed engine");
    changed_engine
        .handle_job(&context, wake)
        .await
        .expect("deliver wake after presentation-only change");
    let after_wake = store
        .load(&context, &started.execution)
        .await
        .expect("load upgraded execution")
        .expect("upgraded execution exists");

    // Assert
    assert_ne!(
        after_wake.status,
        WorkflowStatus::Paused,
        "a description-only change must not pause the execution"
    );
}

#[tokio::test]
async fn compatible_operator_schema_change_refreshes_the_pin_in_the_transition() {
    // Arrange
    let context = NodeContext::new();
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let pinned_schema = json!({
        "type": "object",
        "properties": {"name": {"type": "string"}},
        "required": ["name"],
        "additionalProperties": false
    });
    let live_schema = json!({
        "type": "object",
        "properties": {
            "name": {"type": "string"},
            "region": {"type": "string"}
        },
        "required": ["name"],
        "additionalProperties": false
    });
    let base_registry = registry_with_native_operator_schema(
        "Initial description",
        Some(pinned_schema.as_object().expect("pinned schema").clone()),
    );
    let changed_registry = registry_with_native_operator_schema(
        "Initial description",
        Some(live_schema.as_object().expect("live schema").clone()),
    );
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: base_registry,
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "compatible-pin-baseline".into(),
        planner: Default::default(),
    })
    .expect("base engine");
    let mut workflow = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "compatible-pin-baseline".into(),
            entry: vec!["delay".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Custom("ACME.DATA:RUN".into()),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "delay".into(),
                operation: Operation::Delay,
                input: json!({"durationMs": 60_000}).as_object().unwrap().clone(),
                ..NodeDefinition::default()
            },
        ],
    );
    workflow.edges.push(Edge {
        from: Endpoint::node("delay"),
        to: Endpoint::node("mapping"),
        on: None,
        when: None,
        error: None,
    });
    let started = engine
        .start_view_with_options(
            &context,
            workflow,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start waiting execution");
    let mut initial = queue
        .receive_batch(&context, 1)
        .await
        .expect("initial jobs");
    let delay_job = initial.remove(0).job;
    engine
        .handle_job(&context, delay_job.clone())
        .await
        .expect("suspend on delay");
    let waiting = engine
        .load(&context, &started.execution)
        .await
        .expect("load waiting execution")
        .expect("waiting execution exists");
    let old_digest = waiting.pins.operators["ACME.DATA:RUN"]
        .identity_digest
        .clone();
    let wake = Job {
        kind: JobKind::Wake {
            reason: WakeReason::Timer,
            payload: WakePayload::default(),
        },
        transition_id: TransitionId::new("compatible-pin-wake").expect("transition id"),
        ..delay_job
    };
    let changed_engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: changed_registry,
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            scheduler: Some(VolatileScheduler::new(queue, None)),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "compatible-pin-upgrade".into(),
        planner: Default::default(),
    })
    .expect("changed engine");

    // Act
    changed_engine
        .handle_job(&context, wake)
        .await
        .expect("deliver wake after compatible schema change");
    let refreshed = store
        .load(&context, &started.execution)
        .await
        .expect("load refreshed execution")
        .expect("refreshed execution exists");

    // Assert
    let refreshed_pin = &refreshed.pins.operators["ACME.DATA:RUN"];
    assert_ne!(old_digest, refreshed_pin.identity_digest);
    assert_eq!(
        refreshed_pin.config_schema,
        *live_schema.as_object().unwrap()
    );
    assert_ne!(refreshed.status, WorkflowStatus::Paused);
    let event = refreshed
        .timeline
        .iter()
        .find(|entry| entry.kind == EventKind::PinsRefreshed)
        .expect("pin refresh event");
    assert_eq!(event.pin_digests["operator:ACME.DATA:RUN"].old, old_digest);
    assert_eq!(
        event.pin_digests["operator:ACME.DATA:RUN"].new,
        refreshed_pin.identity_digest
    );
}

#[tokio::test]
async fn repin_requires_the_pinned_dependency_pause_and_keeps_the_execution_paused() {
    let context = NodeContext::new();
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let pinned_schema = json!({
        "type": "object",
        "properties": {"name": {"type": "string"}},
        "required": ["name"],
        "additionalProperties": false
    });
    let live_schema = json!({
        "type": "object",
        "properties": {
            "name": {"type": "string"},
            "region": {"type": "string"}
        },
        "required": ["name", "region"],
        "additionalProperties": false
    });
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: registry_with_native_operator_schema(
            "Initial description",
            Some(pinned_schema.as_object().expect("pinned schema").clone()),
        ),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "repin-pin-baseline".into(),
        planner: Default::default(),
    })
    .expect("base engine");
    let mut workflow = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "repin-pin-baseline".into(),
            entry: vec!["delay".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![
            NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Custom("ACME.DATA:RUN".into()),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "delay".into(),
                operation: Operation::Delay,
                input: json!({"durationMs": 60_000}).as_object().unwrap().clone(),
                ..NodeDefinition::default()
            },
        ],
    );
    workflow.edges.push(Edge {
        from: Endpoint::node("delay"),
        to: Endpoint::node("mapping"),
        on: None,
        when: None,
        error: None,
    });
    let started = engine
        .start_view_with_options(
            &context,
            workflow,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start waiting execution");
    let mut initial = queue
        .receive_batch(&context, 1)
        .await
        .expect("initial jobs");
    let delay_job = initial.remove(0).job;
    engine
        .handle_job(&context, delay_job.clone())
        .await
        .expect("suspend on delay");
    let old_pins = store
        .load(&context, &started.execution)
        .await
        .expect("load pinned execution")
        .expect("pinned execution exists")
        .pins;
    let changed_engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: registry_with_native_operator_schema(
            "Initial description",
            Some(live_schema.as_object().expect("live schema").clone()),
        ),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            scheduler: Some(VolatileScheduler::new(queue.clone(), None)),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "repin-pin-upgrade".into(),
        planner: Default::default(),
    })
    .expect("changed engine");
    let wake = Job {
        kind: JobKind::Wake {
            reason: WakeReason::Timer,
            payload: WakePayload::default(),
        },
        transition_id: TransitionId::new("repin-pin-wake").expect("transition id"),
        ..delay_job
    };
    changed_engine
        .handle_job(&context, wake)
        .await
        .expect("pause on incompatible pin");
    let paused = store
        .load(&context, &started.execution)
        .await
        .expect("load paused execution")
        .expect("paused execution exists");
    assert_eq!(paused.status, WorkflowStatus::Paused);
    assert!(matches!(
        paused
            .timeline
            .last()
            .and_then(|entry| entry.error.as_ref())
            .map(|error| error.code),
        Some(ErrorCode::PinnedDependencyMismatch)
    ));
    assert!(matches!(
        changed_engine
            .repin_execution(&context, &started.execution, paused.revision - 1)
            .await,
        Err(CoreError::ExecutionConflict)
    ));

    let repinned = changed_engine
        .repin_execution(&context, &started.execution, paused.revision)
        .await
        .expect("repin paused execution");
    assert_eq!(repinned.status, WorkflowStatus::Paused);
    assert_eq!(repinned.revision, paused.revision + 1);
    assert_ne!(repinned.pins, old_pins);
    assert_eq!(
        repinned.timeline.last().map(|entry| entry.kind),
        Some(EventKind::PinsRefreshed)
    );
    assert!(
        repinned
            .timeline
            .last()
            .is_some_and(|entry| entry.pin_digests.contains_key("operator:ACME.DATA:RUN"))
    );
}

#[test]
fn execution_pin_planner_rejects_unknown_operator_metadata() {
    // Arrange
    let registry: Arc<dyn Registry> =
        Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    let unknown = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "unknown".into(),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "unknown".into(),
            operation: Operation::Custom("VENDOR.UNKNOWN:RUN".into()),
            ..NodeDefinition::default()
        }],
    );

    // Act
    let result = ExecutionPinPlanner::new(registry.as_ref(), None).for_definition(&unknown);
    let (_, blockers) = ExecutionPinPlanner::new(registry.as_ref(), None)
        .for_migration_target(&unknown)
        .expect("migration target pins");

    // Assert
    assert!(matches!(
        result,
        Err(CoreError::PinnedDependencyUnavailable { .. })
    ));
    assert_eq!(blockers.len(), 1);
    assert_eq!(blockers[0].code, "target_operator_unavailable");
    assert_eq!(blockers[0].node.as_deref(), Some("unknown"));
}

#[tokio::test]
async fn engine_wiring_validates_pins_builds_planners_and_handles_inline_outputs() {
    let queue = VolatileJobQueue::new(8);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "wiring-planner-tests".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            WorkflowDocument::new(
                Version::new(1, 0, 0),
                Workflow {
                    id: "wiring-planner".into(),
                    entry: vec!["mapping".into()],
                    event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                    ..Workflow::default()
                },
                vec![NodeDefinition {
                    id: "mapping".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                }],
            ),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start");
    engine
        .validate_execution_pins(&view)
        .await
        .expect("valid pins");
    let planner = engine.new_planner_for_view(&view).expect("planner");
    assert!(planner.nodes().iter().any(|node| node.spec.id == "mapping"));
    engine
        .compiled_workflow_for_view(&view)
        .expect("compiled workflow");
    let inline = engine
        .materialize_view_outputs_for_references(&NodeContext::new(), &view, &BTreeSet::new())
        .await
        .expect("inline view");
    assert!(PtrEq(inline.as_ref(), &view));
    assert_eq!(inline.execution, view.execution);
    let mut unchanged = view.clone();
    engine
        .offload_snapshot(&NodeContext::new(), &mut unchanged)
        .await
        .expect("disabled offload");
    assert_eq!(unchanged.nodes, view.nodes);

    let mut invalid = view;
    invalid
        .pins
        .definition
        .as_mut()
        .expect("definition binding")
        .digest = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
        .parse()
        .expect("digest");
    assert!(matches!(
        engine.validate_execution_pins(&invalid).await,
        Err(CoreError::PolicyRejected { .. }) | Err(CoreError::ExecutionConflict)
    ));
}

#[tokio::test]
#[ignore = "manual execution pin validation measurement"]
async fn execution_pin_validation_campaign_reports_instrumented_cost() {
    let iterations = env::var("FLEKTOR_BENCH_ITERATIONS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(1_000);
    let node_count = env::var("FLEKTOR_BENCH_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(256);
    let registry = BuiltinOperators::with_builtins().expect("builtin registry");
    let mapping_factory = registry.lookup("MAPPING").expect("mapping factory");
    registry
        .register("ACME.DATA:RUN", mapping_factory)
        .expect("campaign operator");
    let registry: Arc<dyn Registry> = Arc::new(registry);
    let allow_set = TenantOperatorAllowSet {
        revision: 1,
        operators: Some(BTreeSet::from([TenantOperatorGrant {
            kind: "ACME.DATA:RUN".into(),
            package_id: None,
        }])),
    };
    let ports = RuntimePorts {
        tenant_operator_authorization: Some(Arc::new(CampaignTenantOperatorAuthorization {
            allow_set: Arc::new(allow_set),
        })),
        ..RuntimePorts::default()
    };
    let queue = VolatileJobQueue::new(16);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry,
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "pin-validation-measurement".into(),
        planner: Default::default(),
    })
    .expect("campaign engine");
    let nodes = (0..node_count)
        .map(|index| NodeDefinition {
            id: format!("mapping-{index:03}"),
            operation: Operation::Custom("ACME.DATA:RUN".into()),
            ..NodeDefinition::default()
        })
        .collect();
    let view = engine
        .start_view_with_options(
            &NodeContext::new(),
            WorkflowDocument::new(
                Version::new(1, 0, 0),
                Workflow {
                    id: "pin-validation-measurement".into(),
                    entry: vec!["mapping-000".into()],
                    ..Workflow::default()
                },
                nodes,
            ),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start pin validation measurement execution");

    Metrics::reset_campaign_metrics();
    let started = TimeInstant::now();
    let batch_size = 50;
    let mut samples = Vec::with_capacity(iterations.div_ceil(batch_size));
    let mut completed = 0;
    while completed < iterations {
        let batch_iterations = (iterations - completed).min(batch_size);
        let before = Metrics::campaign_metrics().pins_validation_nanos;
        for _ in 0..batch_iterations {
            engine
                .validate_execution_pins(&view)
                .await
                .expect("execution pins remain valid");
        }
        let after = Metrics::campaign_metrics().pins_validation_nanos;
        samples.push(u128::from(after.saturating_sub(before)) / batch_iterations as u128);
        completed += batch_iterations;
    }
    let wall_nanos = started.elapsed().as_nanos();
    let pins_validation_nanos = Metrics::campaign_metrics().pins_validation_nanos;
    let metric_nanos_per_call = u128::from(pins_validation_nanos) / iterations as u128;
    samples.sort_unstable();
    let p50_nanos = samples[(samples.len() - 1) * 50 / 100];
    let p95_nanos = samples[(samples.len() * 95).div_ceil(100) - 1];
    let output = serde_json::to_string(&json!({
        "phase": env::var("FLEKTOR_BENCH_PHASE").unwrap_or_else(|_| "unspecified".into()),
        "iterations": iterations,
        "nodeCount": node_count,
        "pinsValidationNanos": pins_validation_nanos,
        "metricNanosPerCall": metric_nanos_per_call,
        "p50MetricNanosPerCall": p50_nanos,
        "p95MetricNanosPerCall": p95_nanos,
        "wallNanos": wall_nanos,
    }))
    .expect("encode pin validation measurement");
    let _ = writeln!(IoStdout().lock(), "{output}");
    assert!(pins_validation_nanos > 0);
}

#[test]
fn start_identity_and_metadata_cover_idempotent_explicit_and_budgeted_starts() {
    // Arrange
    let target = InvocationTarget::WorkflowRun {
        workflow_id: "workflow".into(),
        version: Version::new(1, 0, 0),
        scope: None,
    };
    let id_gen = TestIdGen::default();
    let explicit = ExecutionRef::new("explicit", "run-7").expect("execution");
    let definition = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "workflow".into(),
            decision_budget_ms: Some(100),
            ..Workflow::default()
        },
        Vec::new(),
    );

    // Act
    let (_, generated) = derive_start_identity(
        &id_gen,
        &StartOptions::default(),
        &target,
        &json!({}),
        "definition",
        &None,
    )
    .expect("generated identity");
    let (_, selected) = derive_start_identity(
        &id_gen,
        &StartOptions {
            execution: Some(explicit.clone()),
            ..StartOptions::default()
        },
        &target,
        &json!({}),
        "definition",
        &None,
    )
    .expect("explicit identity");
    let (fingerprint, idempotent) = derive_start_identity(
        &id_gen,
        &StartOptions {
            idempotency: Idempotency::Key(IdempotencyKey::new("request-1").expect("key")),
            ..StartOptions::default()
        },
        &target,
        &json!({"amount": 1}),
        "definition",
        &None,
    )
    .expect("idempotent identity");
    let (metadata, metadata_execution) = Engine::finalize_start_metadata(&StartMetadataContext {
        options: &StartOptions::default(),
        id: "generated",
        definition: &definition,
        profile_binding: None,
        context: &NodeContext::new(),
        budget: &DecisionBudgetConfig::default(),
        max_timer_ms: MAX_TIMER_MS,
        start_at: &Utc::now(),
    })
    .expect("metadata");
    let (idempotent_metadata, _) = Engine::finalize_start_metadata(&StartMetadataContext {
        options: &StartOptions {
            execution: Some(explicit.clone()),
            idempotency: Idempotency::Key(IdempotencyKey::new("request-1").expect("key")),
            ..StartOptions::default()
        },
        id: &idempotent,
        definition: &definition,
        profile_binding: None,
        context: &NodeContext::new(),
        budget: &DecisionBudgetConfig::default(),
        max_timer_ms: MAX_TIMER_MS,
        start_at: &Utc::now(),
    })
    .expect("idempotent metadata");

    // Assert
    assert!(generated.starts_with("fanout_"));
    assert_eq!(selected, explicit.execution_id.as_ref());
    assert!(fingerprint.is_some());
    assert!(!idempotent.is_empty());
    assert_eq!(metadata.workflow_id, "workflow");
    assert_eq!(metadata_execution, metadata.execution);
    assert_eq!(
        idempotent_metadata.execution.execution_id.as_ref(),
        idempotent
    );
    assert_eq!(idempotent_metadata.execution.run_id, explicit.run_id);
    assert!(metadata.deadline_at.is_some());
    assert!(metadata.budget_reserve_ms.is_some());
}

#[test]
fn start_timeout_can_only_shorten_the_declared_workflow_timeout() {
    let start_at = Utc::now();
    let definition = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "workflow".into(),
            entry: vec!["start".into()],
            timeout_ms: Some(60_000),
            ..Workflow::default()
        },
        Vec::new(),
    );
    let shortened = StartOptions {
        timeout_ms: Some(30_000),
        ..StartOptions::default()
    };

    let (metadata, _) = Engine::finalize_start_metadata(&StartMetadataContext {
        options: &shortened,
        id: "execution",
        definition: &definition,
        profile_binding: None,
        context: &NodeContext::new(),
        budget: &DecisionBudgetConfig::default(),
        max_timer_ms: MAX_TIMER_MS,
        start_at: &start_at,
    })
    .expect("shortened workflow timeout");
    assert_eq!(
        metadata.workflow_timeout_at,
        Some(start_at + ChronoDuration::milliseconds(30_000))
    );

    let extended = StartOptions {
        timeout_ms: Some(60_001),
        ..StartOptions::default()
    };
    assert!(matches!(
        Engine::finalize_start_metadata(&StartMetadataContext {
            options: &extended,
            id: "execution",
            definition: &definition,
            profile_binding: None,
            context: &NodeContext::new(),
            budget: &DecisionBudgetConfig::default(),
            max_timer_ms: MAX_TIMER_MS,
            start_at: &start_at,
        }),
        Err(CoreError::InvalidCommand { .. })
    ));

    assert!(matches!(
        Engine::finalize_start_metadata(&StartMetadataContext {
            options: &StartOptions::default(),
            id: "execution",
            definition: &definition,
            profile_binding: None,
            context: &NodeContext::new(),
            budget: &DecisionBudgetConfig::default(),
            max_timer_ms: 30_000,
            start_at: &start_at,
        }),
        Err(CoreError::InvalidCommand { .. })
    ));
}

#[test]
fn keyless_start_identity_deduplicates_by_input_and_supports_declared_buckets() {
    // Arrange
    let target = InvocationTarget::WorkflowRun {
        workflow_id: "workflow".into(),
        version: Version::new(1, 0, 0),
        scope: None,
    };
    let id_gen = TestIdGen::default();
    let options = StartOptions {
        keyless_bucket_count: Some(32),
        ..StartOptions::default()
    };

    // Act
    let first = derive_start_identity(
        &id_gen,
        &options,
        &target,
        &json!({"input": {"a": 1, "b": 2}, "variables": {"v": 1}}),
        "definition",
        &None,
    )
    .expect("first identity");
    let preview = derive_keyless_execution_id(
        &target,
        &options.metadata.namespace,
        &json!({"input": {"a": 1, "b": 2}}),
        options.feature_decision_catalog_digest.as_str(),
        &options.feature_decision_snapshot.fingerprint,
        options.keyless_bucket_count,
        options.keyless_bucket,
    )
    .expect("preview identity");
    let second = derive_start_identity(
        &id_gen,
        &options,
        &target,
        &json!({"variables": {"v": 9}, "input": {"b": 2, "a": 1}}),
        "definition",
        &None,
    )
    .expect("second identity");
    let explicit_bucket = derive_start_identity(
        &id_gen,
        &StartOptions {
            keyless_bucket_count: Some(32),
            keyless_bucket: Some(7),
            ..StartOptions::default()
        },
        &target,
        &json!({"input": {"a": 1, "b": 2}}),
        "definition",
        &None,
    )
    .expect("explicit bucket identity");

    // Assert
    assert_eq!(first.1, second.1);
    assert_eq!(first.1, preview);
    assert_ne!(first.1, explicit_bucket.1);
    assert!(first.1.starts_with("fanout_"));
    assert!(first.0.is_some());
}

struct ChangingDeploymentRegistry {
    selections: AtomicUsize,
}

#[async_trait::async_trait]
impl DeploymentRegistryPort for ChangingDeploymentRegistry {
    async fn register_worker_build(
        &self,
        _context: &NodeContext,
        _build: DeploymentBuild,
        _worker_id: &str,
        _session_id: &str,
        _identity: &DeploymentMutationIdentity,
    ) -> Result<DeploymentBuild, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn list_builds(
        &self,
        _context: &NodeContext,
        _scope: &ProductScope,
        _limit: usize,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn list_builds_page(
        &self,
        _context: &NodeContext,
        _request: &DeploymentBuildPageRequest,
    ) -> Result<DeploymentBuildPage, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn list_all_builds(
        &self,
        _context: &NodeContext,
        _organization_id: Option<&str>,
        _limit: usize,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn get_builds(
        &self,
        _context: &NodeContext,
        _deployment: &DeploymentId,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn get_rollout_policy(
        &self,
        _context: &NodeContext,
        _scope: &ProductScope,
        _workflow_id: &str,
    ) -> Result<Option<RolloutPolicyRecord>, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn set_rollout_policy(
        &self,
        _context: &NodeContext,
        _request: &SetRolloutPolicyRequest,
        _identity: &DeploymentMutationIdentity,
    ) -> Result<RolloutPolicyRecord, CoreError> {
        Err(CoreError::DeploymentRegistryUnavailable)
    }

    async fn select_build(
        &self,
        _context: &NodeContext,
        scope: &ProductScope,
        _workflow_id: &str,
        _key: &str,
    ) -> Result<Option<RolloutDecision>, CoreError> {
        let selection = self.selections.fetch_add(1, Ordering::SeqCst);
        Ok(Some(RolloutDecision {
            deployment: DeploymentId::new(scope.clone(), "default")?,
            build_id: if selection == 0 { "build-a" } else { "build-b" }.into(),
            policy_revision: u64::try_from(selection + 1).unwrap_or(u64::MAX),
            bucket: 0,
        }))
    }
}

#[tokio::test]
async fn deduplicated_start_returns_its_original_pinned_deployment_after_reselection() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let deployment_registry = Arc::new(ChangingDeploymentRegistry {
        selections: AtomicUsize::new(0),
    });
    let mut ports = RuntimePorts::default();
    ports.insert_connector::<DeploymentRegistryConnectorKey>(deployment_registry.clone());
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "deployment-deduplication-test".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "deployment-pinned-start".into(),
            entry: vec!["start".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "start".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let input = JsonMap::from_iter([(String::from("value"), json!(42))]);
    let options = || StartOptions {
        idempotency: Idempotency::Key(IdempotencyKey::new("deployment-request-1").unwrap()),
        ..StartOptions::default()
    };

    // Act
    let first = engine
        .start_receipt_with_options(
            &NodeContext::new(),
            document.clone(),
            input.clone(),
            JsonMap::new(),
            options(),
        )
        .await
        .expect("first start");
    let repeated = engine
        .start_receipt_with_options(
            &NodeContext::new(),
            document,
            input,
            JsonMap::new(),
            options(),
        )
        .await
        .expect("deduplicated start");

    // Assert
    assert_eq!(first.outcome, InvocationOutcome::Created);
    assert_eq!(repeated.outcome, InvocationOutcome::Deduplicated);
    assert_eq!(first.view.pins.deployment, repeated.view.pins.deployment);
    assert_eq!(
        first
            .view
            .pins
            .deployment
            .as_ref()
            .expect("deployment decision")
            .build_id,
        "build-a"
    );
    assert_eq!(deployment_registry.selections.load(Ordering::SeqCst), 2);
    assert_eq!(queue.len(), 1);
}

struct RejectExecutionAuditBegin {
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl ExecutionAuditPort for RejectExecutionAuditBegin {
    async fn begin(
        &self,
        _context: &NodeContext,
        _record: ExecutionAuditBegin,
    ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(ExecutionAuditError::retryable("AUDIT_UNAVAILABLE"))
    }

    async fn complete(
        &self,
        _context: &NodeContext,
        _record: ExecutionAuditCompletion,
    ) -> Result<ExecutionAuditReceipt, ExecutionAuditError> {
        unreachable!("a rejected begin never reaches completion")
    }
}

#[tokio::test]
async fn rejected_audit_begin_does_not_persist_or_enqueue_the_execution() {
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let audit = Arc::new(RejectExecutionAuditBegin {
        calls: AtomicUsize::new(0),
    });
    let mut ports = RuntimePorts::default();
    ports.insert_connector::<ExecutionAuditConnectorKey>(audit.clone());
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "execution-audit-test".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "execution-audit-rejection".into(),
            entry: vec!["start".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "start".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let execution = ExecutionRef::new("audit-start-fail", "run-0").expect("execution ref");
    let context = NodeContext::new();

    let error = engine
        .start_receipt_with_options(
            &context,
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions {
                execution: Some(execution.clone()),
                ..StartOptions::default()
            },
        )
        .await
        .expect_err("audit is required before the execution starts");

    assert_eq!(ErrorCode::from(&error).as_str(), "AUDIT_UNAVAILABLE");
    assert_eq!(audit.calls.load(Ordering::SeqCst), 1);
    assert_eq!(queue.len(), 0);
    assert!(
        store
            .load(&context, &execution)
            .await
            .expect("read execution")
            .is_none()
    );
}

#[tokio::test]
async fn keyless_engine_starts_reuse_the_deterministic_execution_and_queue_once() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "keyless-start-test".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "keyless-start".into(),
            entry: vec!["start".into()],
            event_schema: Some(json!({"type": "object"}).as_object().cloned().unwrap()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "start".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let input = JsonMap::from_iter([(String::from("value"), json!(42))]);
    let preview = engine
        .preview_keyless_start_execution_id(
            &document,
            input.clone(),
            &JsonMap::new(),
            &Default::default(),
        )
        .expect("preview keyless identity");
    // Act
    let first = engine
        .start(&NodeContext::new(), document.clone(), input.clone())
        .await
        .expect("first start");
    let second = engine
        .start(&NodeContext::new(), document, input)
        .await
        .expect("second start");

    // Assert
    assert_eq!(preview, first);
    assert_eq!(first, second);
    assert!(first.starts_with("fanout_"));
    assert_eq!(queue.len(), 1);
    assert!(
        store
            .load(
                &NodeContext::new(),
                &ExecutionRef::new(first, "run-0").expect("execution")
            )
            .await
            .expect("load")
            .is_some()
    );
}

#[test]
fn execution_pins_validate_decision_assets_and_unknown_asset_shapes() {
    // Arrange
    let registry: Arc<dyn Registry> = {
        let registry = BuiltinOperators::with_builtins().expect("registry");
        OperatorFixtures::install_decision_table(registry.as_operator_registry());
        Arc::new(registry)
    };
    let valid_asset = json!({
        "id": "rules",
        "version": 3,
        "digest": format!("sha256:{}", "a".repeat(64))
    });
    let make_definition = |input: JsonMap| {
        WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "asset-pins".into(),
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "decision".into(),
                operation: Operation::Custom("FLEKTOR.ASSET:DECISION_TABLE".into()),
                input,
                ..NodeDefinition::default()
            }],
        )
    };

    // Act
    let planner = ExecutionPinPlanner::new(registry.as_ref(), None);
    let valid = planner.for_definition(&make_definition(JsonMap::from_iter([(
        "asset".into(),
        valid_asset,
    )])));
    let missing = planner.for_definition(&make_definition(JsonMap::new()));
    let malformed = planner.for_definition(&make_definition(JsonMap::from_iter([(
        "asset".into(),
        json!("bad"),
    )])));
    let (_, migration_blockers) = planner
        .for_migration_target(&make_definition(JsonMap::new()))
        .expect("migration target pins");

    // Assert
    assert!(valid.expect("valid asset").assets.contains_key("rules"));
    assert!(
        matches!(missing, Err(CoreError::InvalidCommand { reason: message }) if message.contains("asset pin"))
    );
    assert!(
        matches!(malformed, Err(CoreError::InvalidCommand { reason: message }) if message.contains("invalid asset pin"))
    );
    assert_eq!(migration_blockers.len(), 1);
    assert_eq!(migration_blockers[0].code, "target_asset_unavailable");
    assert_eq!(migration_blockers[0].node.as_deref(), Some("decision"));
}

struct MismatchedBlobStore;

#[async_trait::async_trait]
impl BlobStorePort for MismatchedBlobStore {
    async fn put_if_absent(
        &self,
        _context: &NodeContext,
        _blob: BlobInput,
    ) -> Result<BlobRef, CoreError> {
        Ok(BlobRef {
            hash: format!("sha256:{}", "a".repeat(64)),
            size: 0,
            location: "memory://wrong".into(),
            content_type: "application/json".into(),
            schema_version: 1,
        })
    }

    async fn get(
        &self,
        _context: &NodeContext,
        _reference: &BlobRef,
    ) -> Result<Vec<u8>, CoreError> {
        Err(CoreError::Blob {
            reason: "unexpected read".into(),
        })
    }

    async fn delete(&self, _context: &NodeContext, _reference: &BlobRef) -> Result<(), CoreError> {
        Ok(())
    }
}

#[tokio::test]
async fn blob_limits_and_integrity_failures_are_rejected() {
    // Arrange
    let context = NodeContext::new();
    let value = json!({"nested": {"payload": "value"}});
    let store = MismatchedBlobStore;

    // Act
    let too_deep = offload_output_value(
        &store,
        &context,
        &value,
        &BlobOffloadConfig {
            enabled: true,
            threshold_bytes: 1,
            max_depth: 1,
            ..BlobOffloadConfig::default()
        },
    )
    .await;
    let too_large = offload_output_value(
        &store,
        &context,
        &value,
        &BlobOffloadConfig {
            enabled: true,
            threshold_bytes: 1,
            max_bytes: 1,
            ..BlobOffloadConfig::default()
        },
    )
    .await;
    let wrong_reference = offload_output_value(
        &store,
        &context,
        &value,
        &BlobOffloadConfig {
            enabled: true,
            threshold_bytes: 1,
            ..BlobOffloadConfig::default()
        },
    )
    .await;

    // Assert
    assert!(
        matches!(too_deep, Err(CoreError::Blob { reason: message }) if message.contains("depth limit"))
    );
    assert!(
        matches!(too_large, Err(CoreError::Blob { reason: message }) if message.contains("byte blob limit"))
    );
    assert!(
        matches!(wrong_reference, Err(CoreError::Blob { reason: message }) if message.contains("does not match"))
    );
}

struct ProfileProbe {
    binding: SyncRwLock<RuntimeProfileBinding>,
}

#[async_trait::async_trait]
impl RuntimeProfilePort for ProfileProbe {
    async fn resolve(
        &self,
        _context: &NodeContext,
        _request: ProfileResolution,
    ) -> Result<RuntimeProfileBinding, CoreError> {
        Ok(self.binding.read().await.clone())
    }

    async fn config(
        &self,
        _context: &NodeContext,
        _effective: &RuntimeProfileRef,
    ) -> Result<JsonMap, CoreError> {
        Ok(JsonMap::from_iter([("profile".into(), json!(true))]))
    }

    async fn open_secrets(
        &self,
        _context: &NodeContext,
        _binding: &RuntimeProfileBinding,
    ) -> Result<Vec<ResolvedSecret>, CoreError> {
        Ok(Vec::new())
    }
}

struct TenantProfileProbe {
    bindings: SyncRwLock<BTreeMap<String, RuntimeProfileBinding>>,
    configs: BTreeMap<(String, u64), JsonMap>,
}

#[async_trait::async_trait]
impl RuntimeProfilePort for TenantProfileProbe {
    async fn resolve(
        &self,
        _context: &NodeContext,
        request: ProfileResolution,
    ) -> Result<RuntimeProfileBinding, CoreError> {
        self.bindings
            .read()
            .await
            .get(&request.tenant)
            .cloned()
            .ok_or_else(|| CoreError::RuntimeProfileScopeDenied {
                profile: request.selector.profile_id,
                scope: request.tenant,
                reason: "tenant profile is unavailable".into(),
            })
    }

    async fn config(
        &self,
        _context: &NodeContext,
        effective: &RuntimeProfileRef,
    ) -> Result<JsonMap, CoreError> {
        self.configs
            .get(&(effective.scope.tenant.clone(), effective.version))
            .cloned()
            .ok_or_else(|| CoreError::RuntimeProfileConflict {
                reason: "profile configuration is unavailable".into(),
            })
    }

    async fn open_secrets(
        &self,
        _context: &NodeContext,
        _binding: &RuntimeProfileBinding,
    ) -> Result<Vec<ResolvedSecret>, CoreError> {
        Ok(Vec::new())
    }
}

struct ConfigProbe;

#[async_trait::async_trait]
impl ConfigProvider for ConfigProbe {
    async fn load(&self, _context: &NodeContext, _workflow_id: &str) -> Result<JsonMap, CoreError> {
        Ok(JsonMap::from_iter([("provider".into(), json!(true))]))
    }
}

#[tokio::test]
async fn runtime_profile_updates_affect_new_starts_and_preserve_existing_pins() {
    // Arrange
    let queue = VolatileJobQueue::new(4);
    let binding = RuntimeProfileBinding {
        requested: ProfileSelector::new("payments"),
        effective: RuntimeProfileRef {
            profile_id: "payments".into(),
            version: 1,
            scope: ProfileScope::new("tenant", Some("production".into())),
            fingerprint: "sha256:profile".into(),
        },
        config_fingerprint: "sha256:config".into(),
        resolved_at: Utc::now(),
        ..Default::default()
    };
    let profile = Arc::new(ProfileProbe {
        binding: SyncRwLock::new(binding.clone()),
    });
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            runtime_profiles: Some(profile.clone()),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "profile-provider".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let definition = WorkflowDocument {
        workflow: Workflow {
            id: "profile-workflow".into(),
            runtime_profile: Some(binding.requested.clone()),
            ..Default::default()
        },
        ..Default::default()
    };
    let metadata = ExecutionContext {
        namespace: "tenant".into(),
        environment: "production".into(),
        ..Default::default()
    };

    // Act
    let resolved = engine
        .resolve_runtime_profile(
            &NodeContext::new(),
            &definition,
            &metadata,
            None,
            &ExecutionPins::default(),
        )
        .await
        .expect("profile resolution")
        .expect("profile binding");
    let config = engine
        .load_start_config(&NodeContext::new(), &definition, &Some(resolved.clone()))
        .await
        .expect("profile config");
    let existing_pins = ExecutionPins {
        runtime_profile: Some(resolved.clone()),
        ..ExecutionPins::default()
    };
    let mut next_binding = binding;
    next_binding.effective.version = 2;
    next_binding.effective.fingerprint = "sha256:profile-v2".into();
    next_binding.config_fingerprint = "sha256:config-v2".into();
    *profile.binding.write().await = next_binding;
    let next_start = engine
        .resolve_runtime_profile(
            &NodeContext::new(),
            &definition,
            &metadata,
            None,
            &ExecutionPins::default(),
        )
        .await
        .expect("new start resolves current profile version")
        .expect("profile binding");

    let no_profile = engine
        .resolve_runtime_profile(
            &NodeContext::new(),
            &WorkflowDocument::default(),
            &metadata,
            None,
            &ExecutionPins::default(),
        )
        .await
        .expect("no profile");
    let config_engine = Engine::new(Options {
        store: VolatileExecutionStore::new(None),
        queue: VolatileJobQueue::new(4),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts {
            config: Some(Arc::new(ConfigProbe)),
            ..RuntimePorts::default()
        },
        claim_lease: Duration::from_secs(30),
        owner_id: "config-provider".into(),
        planner: Default::default(),
    })
    .expect("config engine");
    let provider_config = config_engine
        .load_start_config(&NodeContext::new(), &definition, &None)
        .await
        .expect("config provider");

    // Assert
    assert_eq!(resolved.effective.profile_id, "payments");
    assert_eq!(resolved.effective.version, 1);
    assert_eq!(config["profile"], true);
    assert_eq!(
        existing_pins
            .runtime_profile
            .as_ref()
            .map(|binding| binding.effective.version),
        Some(1)
    );
    assert_eq!(next_start.effective.version, 2);
    assert!(no_profile.is_none());
    assert_eq!(provider_config["provider"], true);
}

#[tokio::test]
async fn tenant_profile_override_affects_only_new_starts_of_that_tenant() {
    // Arrange
    let profile_binding = |tenant: &str, version: u64| RuntimeProfileBinding {
        requested: ProfileSelector::new("capacity"),
        effective: RuntimeProfileRef {
            profile_id: "capacity".into(),
            version,
            scope: ProfileScope::new(tenant, Some("prod".into())),
            fingerprint: format!("sha256:{tenant}-{version}"),
        },
        config_fingerprint: format!("sha256:config-{tenant}-{version}"),
        resolved_at: Utc::now(),
        ..Default::default()
    };
    let tenant_a_v1 = profile_binding("tenant-a", 1);
    let tenant_b_v1 = profile_binding("tenant-b", 1);
    let profile = Arc::new(TenantProfileProbe {
        bindings: SyncRwLock::new(BTreeMap::from([
            ("tenant-a".into(), tenant_a_v1.clone()),
            ("tenant-b".into(), tenant_b_v1),
        ])),
        configs: BTreeMap::from([
            (
                ("tenant-a".into(), 1),
                JsonMap::from_iter([("maxConcurrent".into(), json!(2))]),
            ),
            (
                ("tenant-a".into(), 2),
                JsonMap::from_iter([("maxConcurrent".into(), json!(4))]),
            ),
            (
                ("tenant-b".into(), 1),
                JsonMap::from_iter([("maxConcurrent".into(), json!(8))]),
            ),
        ]),
    });
    let (engine, _) = engine_with_ports(RuntimePorts {
        runtime_profiles: Some(profile.clone()),
        ..RuntimePorts::default()
    });
    let definition = WorkflowDocument {
        workflow: Workflow {
            id: "profile-workflow".into(),
            runtime_profile: Some(ProfileSelector::new("capacity")),
            ..Default::default()
        },
        ..Default::default()
    };
    let metadata = |tenant: &str| ExecutionContext {
        scope: ProductScope::new(tenant, "orders", "prod").expect("tenant workflow scope"),
        namespace: tenant.into(),
        environment: "prod".into(),
        ..Default::default()
    };
    let context = NodeContext::new();
    let pinned = engine
        .resolve_runtime_profile(
            &context,
            &definition,
            &metadata("tenant-a"),
            None,
            &ExecutionPins::default(),
        )
        .await
        .expect("first tenant A profile")
        .expect("tenant A binding");
    let pinned_config = engine
        .load_start_config(&context, &definition, &Some(pinned.clone()))
        .await
        .expect("tenant A profile config");
    let existing_execution = ExecutionPins {
        runtime_profile: Some(pinned),
        ..ExecutionPins::default()
    };
    let mut tenant_a_v2 = profile_binding("tenant-a", 2);
    tenant_a_v2.requested.version = ProfileVersionSelector::LatestAtAdmission;
    profile
        .bindings
        .write()
        .await
        .insert("tenant-a".into(), tenant_a_v2);

    // Act
    let new_tenant_a = engine
        .resolve_runtime_profile(
            &context,
            &definition,
            &metadata("tenant-a"),
            None,
            &ExecutionPins::default(),
        )
        .await
        .expect("updated tenant A profile")
        .expect("tenant A binding");
    let tenant_b = engine
        .resolve_runtime_profile(
            &context,
            &definition,
            &metadata("tenant-b"),
            None,
            &ExecutionPins::default(),
        )
        .await
        .expect("tenant B profile")
        .expect("tenant B binding");
    let new_config = engine
        .load_start_config(&context, &definition, &Some(new_tenant_a.clone()))
        .await
        .expect("new tenant A config");
    let tenant_b_config = engine
        .load_start_config(&context, &definition, &Some(tenant_b.clone()))
        .await
        .expect("tenant B config");
    let pinned_again = engine
        .load_start_config(&context, &definition, &existing_execution.runtime_profile)
        .await
        .expect("existing execution keeps the pinned config");

    // Assert
    assert_eq!(pinned_config["maxConcurrent"], 2);
    assert_eq!(new_tenant_a.effective.version, 2);
    assert_eq!(new_config["maxConcurrent"], 4);
    assert_eq!(tenant_b.effective.version, 1);
    assert_eq!(tenant_b_config["maxConcurrent"], 8);
    assert_eq!(pinned_again["maxConcurrent"], 2);
    assert_eq!(
        existing_execution
            .runtime_profile
            .as_ref()
            .map(|binding| binding.effective.version),
        Some(1)
    );
}

#[tokio::test]
async fn materialization_enforces_bytes_depth_integrity_and_distinct_output_limits() {
    let context = NodeContext::new();
    let store = VolatileBlobStore::new();
    let config = BlobOffloadConfig::enabled_with_threshold(1);
    let first = offload_output_value(&*store, &context, &json!({"a": 1}), &config)
        .await
        .expect("first blob");
    let second = offload_output_value(&*store, &context, &json!({"b": 2}), &config)
        .await
        .expect("second blob");

    let mut too_many = HydrationSession::default();
    let bounded = BlobOffloadConfig {
        hydration_mode: BlobHydrationMode::Bounded,
        max_outputs: 1,
        ..config.clone()
    };
    materialize_output_value_cached(&*store, &context, &first, &bounded, &mut too_many)
        .await
        .expect("first bounded output");
    assert!(
        materialize_output_value_cached(&*store, &context, &second, &bounded, &mut too_many)
            .await
            .is_err()
    );

    let reference = BlobRef::from_value(&first)
        .expect("reference shape")
        .expect("reference");
    let mut too_large = reference.clone();
    too_large.size += 1;
    assert!(
        materialize_output_value(
            &*store,
            &context,
            &too_large.to_value().expect("large ref"),
            &BlobOffloadConfig {
                max_bytes: reference.size as usize,
                ..config.clone()
            },
            &mut 0,
        )
        .await
        .is_err()
    );

    let mut too_deep = HydrationSession::default();
    assert!(
        materialize_output_value_cached(
            &*store,
            &context,
            &first,
            &BlobOffloadConfig {
                max_depth: 0,
                ..config
            },
            &mut too_deep
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn wiring_guards_reject_invalid_pins_profiles_and_blob_provider_states() {
    let (engine, _) = engine_with_ports(RuntimePorts::default());
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "wiring-guards".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let valid = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .unwrap();
    engine.validate_execution_pins(&valid).await.unwrap();

    let mut migrated_version = valid.clone();
    migrated_version.metadata.version = "2.0.0".into();
    migrated_version
        .pins
        .definition
        .as_mut()
        .expect("definition binding")
        .version = Version::new(2, 0, 0);
    engine
        .validate_execution_pins(&migrated_version)
        .await
        .expect("workflow release version is independent of document API version");

    let mut wrong_workflow_version = migrated_version.clone();
    wrong_workflow_version
        .pins
        .definition
        .as_mut()
        .expect("definition binding")
        .version = Version::new(3, 0, 0);
    assert!(matches!(
        engine.validate_execution_pins(&wrong_workflow_version).await,
        Err(CoreError::PolicyRejected { reason: message }) if message.contains("identity mismatch")
    ));

    let mut missing_binding = valid.clone();
    missing_binding.pins.definition = None;
    assert!(matches!(
        engine.validate_execution_pins(&missing_binding).await,
        Err(CoreError::PolicyRejected { reason: message }) if message.contains("no complete")
    ));

    let mut wrong_identity = valid.clone();
    wrong_identity
        .pins
        .definition
        .as_mut()
        .unwrap()
        .definition_id = "other-workflow".into();
    assert!(matches!(
        engine.validate_execution_pins(&wrong_identity).await,
        Err(CoreError::PolicyRejected { reason: message }) if message.contains("identity mismatch")
    ));

    let mut wrong_digest = valid.clone();
    wrong_digest.pins.definition.as_mut().unwrap().digest =
        format!("sha256:{}", "0".repeat(64)).parse().unwrap();
    assert!(matches!(
        engine.validate_execution_pins(&wrong_digest).await,
        Err(CoreError::PolicyRejected { reason: message }) if message.contains("digest mismatch")
    ));

    let mut mismatch = valid.clone();
    mismatch.pins.packages.insert(
        "unexpected".into(),
        PackagePin {
            package_id: "unexpected".into(),
            version: "1".into(),
            lane: "native".into(),
            target_triple: None,
            artifact_digest: "sha256:unexpected".into(),
            descriptor_digest: "sha256:unexpected".into(),
            executable_digest: None,
            protocol: None,
            permissions_hash: None,
            provenance: None,
        },
    );
    let mismatch_result = engine.validate_execution_pins(&mismatch).await;
    assert!(
        matches!(
            &mismatch_result,
            Err(CoreError::PinnedDependencyMismatch { .. })
        ),
        "{mismatch_result:?}"
    );

    let mut bad_hash = valid.clone();
    bad_hash.definition_hash = DefinitionHash::new("sha256:bad").expect("definition hash");
    assert!(matches!(
        engine.compiled_workflow_for_view(&bad_hash),
        Err(CoreError::ExecutionConflict)
    ));
    let runtime = engine.node_runtime_for("wiring-guards");
    assert!(runtime.registry.is_some());

    let profile_definition = WorkflowDocument {
        workflow: Workflow {
            id: "profile-missing".into(),
            runtime_profile: Some(ProfileSelector::new("missing")),
            ..Workflow::default()
        },
        ..WorkflowDocument::default()
    };
    assert!(matches!(
        engine
            .resolve_runtime_profile(
                &NodeContext::new(),
                &profile_definition,
                &ExecutionContext::default(),
                None,
                &ExecutionPins::default(),
            )
            .await,
        Err(CoreError::AdapterNotConfigured { adapter: message }) if message.contains("RuntimeProfilePort")
    ));
    assert!(
        engine
            .load_start_config(&NodeContext::new(), &WorkflowDocument::default(), &None)
            .await
            .unwrap()
            .is_empty()
    );

    let blob_ref = BlobRef {
        hash: format!("sha256:{}", "a".repeat(64)),
        size: 4,
        location: "memory://missing".into(),
        content_type: "application/json".into(),
        schema_version: 1,
    };
    let mut blob_view = valid.clone();
    blob_view.nodes_mut().insert(
        "mapping".into(),
        NodeState {
            name: "mapping".into(),
            output: blob_ref
                .to_value()
                .unwrap()
                .as_object()
                .unwrap()
                .clone()
                .into(),
            ..NodeState::default()
        },
    );
    assert!(matches!(
        engine
            .materialize_view_outputs_for_references(
                &NodeContext::new(),
                &blob_view,
                &BTreeSet::from(["mapping".to_string()]),
            )
            .await,
        Err(CoreError::AdapterNotConfigured { adapter: message }) if message.contains("BlobStorePort")
    ));

    let (offload_engine, _) = engine_with_ports(RuntimePorts {
        blob_offload: BlobOffloadConfig::enabled_with_threshold(1),
        ..RuntimePorts::default()
    });
    let mut offload_view = valid;
    assert!(matches!(
        offload_engine
            .offload_snapshot(&NodeContext::new(), &mut offload_view)
            .await,
        Err(CoreError::AdapterNotConfigured { adapter: message }) if message.contains("BlobStorePort")
    ));
}

#[tokio::test]
async fn extension_execution_pins_resolve_the_exact_registered_owner_and_artifact() {
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let engine = Engine::new(Options {
        store: store.clone(),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().expect("builtins")),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "extension-pin-test".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let document = WorkflowDocument::new(
        Version::init(),
        Workflow {
            id: "extension-pin-test".into(),
            entry: vec!["start".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "start".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    let registration = WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id: "extension-pin-test".into(),
        version: Version::init(),
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::stage(
            br#"{"workflow":"opaque"}"#.to_vec(),
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Extension {
            owner_key: "code".into(),
        },
        invocation_triggers: Vec::new(),
        migration_map: None,
    };
    store
        .register_workflow(WorkflowRegistryRecord::new(registration.clone()))
        .await
        .expect("register extension artifact");
    let mut view = engine
        .start_view_with_options(
            &NodeContext::new(),
            document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("graph-shaped execution fixture");
    view.program.as_mut().expect("program").owner_key = "code".into();
    view.program.as_mut().expect("program").workflow_revision =
        registration.artifact.digest.to_string();
    view.metadata.workflow_id = registration.definition_id.clone();
    view.metadata.version = registration.version.to_string();
    view.metadata.scope = registration.scope.clone();
    view.pins.definition = Some(registration.binding().expect("registration binding"));

    let mut wrong_artifact = view.clone();
    wrong_artifact
        .program
        .as_mut()
        .expect("program")
        .workflow_revision = "sha256:wrong".into();
    assert!(matches!(
        engine.validate_execution_pins(&wrong_artifact).await,
        Err(CoreError::PolicyRejected { reason: message }) if message.contains("does not match")
    ));
    assert!(matches!(
        engine.validate_execution_pins(&view).await,
        Err(CoreError::ExtensionUnavailable { owner_key }) if owner_key == "code"
    ));
}

#[test]
fn engine_construction_normalizes_empty_lease_and_owner() {
    let queue = VolatileJobQueue::new(1);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::ZERO,
        owner_id: "  ".into(),
        planner: Default::default(),
    })
    .unwrap();
    assert_eq!(engine.claim_lease, Duration::from_secs(30));
    assert_eq!(engine.owner_id, "worker");
}

#[test]
fn membership_engine_claim_lease_is_bounded_by_the_authority_lease() {
    let queue = VolatileJobQueue::new(1);
    let mut ports = RuntimePorts::default();
    let membership: Arc<dyn EngineMembershipPort> = Arc::new(UnavailableEngineMembership);
    ports.insert_connector::<EngineMembershipConnectorKey>(membership);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "bounded-lease".into(),
        planner: Default::default(),
    })
    .unwrap();

    assert_eq!(engine.claim_lease, Duration::from_secs(4));
}

#[test]
fn engine_membership_uses_each_composed_identity_options() {
    let build_engine = |identity| {
        let queue = VolatileJobQueue::new(1);
        let mut ports = RuntimePorts::default();
        let membership: Arc<dyn EngineMembershipPort> = Arc::new(UnavailableEngineMembership);
        ports.insert_connector::<EngineMembershipConnectorKey>(membership);
        Engine::new_with_workflow_extensions_and_identity(
            Options {
                store: VolatileExecutionStore::new(Some(queue.clone())),
                queue,
                registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
                cache: None,
                clock: None,
                id_gen: None,
                ports,
                claim_lease: Duration::from_secs(30),
                owner_id: "identity-test".into(),
                planner: Default::default(),
            },
            WorkflowExtensionRegistry::default(),
            &identity,
        )
        .unwrap()
    };

    let first = build_engine(EngineIdentityOptions::new(
        "cluster-a",
        Some("pod-a".into()),
        "digest-a",
        20,
    ));
    let second = build_engine(EngineIdentityOptions::new(
        "cluster-b",
        Some("pod-b".into()),
        "digest-b",
        30,
    ));

    let first_registration = first
        .membership
        .registration
        .as_ref()
        .expect("first engine registration");
    let second_registration = second
        .membership
        .registration
        .as_ref()
        .expect("second engine registration");
    assert_eq!(first_registration.cluster_id, "cluster-a");
    assert_eq!(first_registration.pod_uid.as_deref(), Some("pod-a"));
    assert_eq!(first_registration.contract_digest, "digest-a");
    assert_eq!(first.membership.safety_margin_percent, 20);
    assert_eq!(second_registration.cluster_id, "cluster-b");
    assert_eq!(second_registration.pod_uid.as_deref(), Some("pod-b"));
    assert_eq!(second_registration.contract_digest, "digest-b");
    assert_eq!(second.membership.safety_margin_percent, 30);
}

#[tokio::test]
async fn unavailable_membership_authority_fails_engine_start_closed() {
    let queue = VolatileJobQueue::new(1);
    let mut ports = RuntimePorts::default();
    let membership: Arc<dyn EngineMembershipPort> = Arc::new(UnavailableEngineMembership);
    ports.insert_connector::<EngineMembershipConnectorKey>(membership);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "unavailable-membership".into(),
        planner: Default::default(),
    })
    .unwrap();

    let error = engine
        .ensure_membership(&NodeContext::new())
        .await
        .expect_err("membership authority is unavailable");

    assert!(
        matches!(error, CoreError::Store { reason: message } if message == "engine membership: <redacted>")
    );
}

/// An engine whose heartbeats are applied at once and answered only when the test allows it.
fn engine_with_late_heartbeats(owner_id: &str) -> (Engine, Arc<LateHeartbeatMembership>) {
    let queue = VolatileJobQueue::new(1);
    let mut ports = RuntimePorts::default();
    let membership = Arc::new(LateHeartbeatMembership {
        inner: InMemoryEngineMembership::new(
            Arc::new(SystemClock),
            EngineMembershipConfig::default(),
        )
        .expect("membership"),
        applied: Notify::new(),
        answer: Notify::new(),
    });
    let port: Arc<dyn EngineMembershipPort> = membership.clone();
    ports.insert_connector::<EngineMembershipConnectorKey>(port);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: owner_id.into(),
        planner: Default::default(),
    })
    .unwrap();
    (engine, membership)
}

#[tokio::test]
async fn shutdown_waits_for_a_heartbeat_that_already_changed_the_membership_revision() {
    // Arrange
    let (engine, membership) = engine_with_late_heartbeats("late-heartbeat");
    let context = NodeContext::new();
    engine
        .ensure_membership(&context)
        .await
        .expect("active membership");
    membership.applied.notified().await;

    // Act
    let shutdown = async {
        engine.begin_membership_drain(&context, None).await?;
        engine.terminate_membership(&context).await
    };
    let answer = async {
        TaskYieldNow().await;
        membership.answer.notify_one();
    };
    let (outcome, ()) = tokio::join!(shutdown, answer);

    // Assert
    outcome.expect("the late answer must not fail the shutdown");
}

/// An engine with an active membership whose authority uses the returned clock.
async fn engine_with_expiring_membership(owner_id: &str) -> (Engine, Arc<VolatileClock>) {
    let queue = VolatileJobQueue::new(1);
    let clock = Arc::new(VolatileClock::at(Utc::now()));
    let port: Arc<dyn EngineMembershipPort> = Arc::new(
        InMemoryEngineMembership::new(clock.clone(), EngineMembershipConfig::default())
            .expect("membership"),
    );
    let mut ports = RuntimePorts::default();
    ports.insert_connector::<EngineMembershipConnectorKey>(port);
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: owner_id.into(),
        planner: Default::default(),
    })
    .unwrap();
    engine
        .ensure_membership(&NodeContext::new())
        .await
        .expect("active membership");
    (engine, clock)
}

#[tokio::test]
async fn an_idle_host_registers_again_after_its_lease_expired() {
    // Arrange
    let (engine, clock) = engine_with_expiring_membership("idle-host").await;
    let first_epoch = engine.engine_epoch().expect("first epoch");

    // Act: the authority expires the lease, and no start or job arrives afterwards.
    clock.set(Utc::now() + ChronoDuration::hours(1));
    let rejoined = TimeTimeout(Duration::from_secs(5), async {
        while engine.engine_epoch() == Some(first_epoch) || !engine.has_current_membership().await {
            TaskYieldNow().await;
        }
    })
    .await;

    // Assert
    rejoined.expect("the heartbeat registers the Host again");
    assert!(engine.engine_epoch().expect("second epoch") > first_epoch);
}

#[tokio::test]
async fn a_heartbeat_without_an_answer_does_not_stop_the_next_one() {
    // Arrange
    let (engine, membership) = engine_with_late_heartbeats("silent-authority");
    engine
        .ensure_membership(&NodeContext::new())
        .await
        .expect("active membership");
    membership.applied.notified().await;

    // Act: the first heartbeat never gets its answer.
    let next = TimeTimeout(Duration::from_secs(8), membership.applied.notified()).await;

    // Assert
    next.expect("a later heartbeat reaches the authority");
}

#[tokio::test]
async fn a_draining_host_does_not_register_again_after_its_lease_expired() {
    // Arrange
    let (engine, clock) = engine_with_expiring_membership("draining-host").await;
    let first_epoch = engine.engine_epoch().expect("first epoch");
    engine
        .begin_membership_drain(&NodeContext::new(), None)
        .await
        .expect("drain");

    // Act
    clock.set(Utc::now() + ChronoDuration::hours(1));
    let rejoined = TimeTimeout(Duration::from_millis(2_500), async {
        while engine.engine_epoch() == Some(first_epoch) {
            TaskYieldNow().await;
        }
    })
    .await;

    // Assert
    assert!(rejoined.is_err());
    assert!(!engine.has_current_membership().await);
}

#[tokio::test]
async fn failed_membership_renewal_marks_active_lease_unready_and_rejects_commits() {
    // Arrange
    let queue = VolatileJobQueue::new(1);
    let mut ports = RuntimePorts::default();
    ports.insert_connector::<EngineMembershipConnectorKey>(Arc::new(UnavailableEngineMembership));
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "membership-renewal-loss".into(),
        planner: Default::default(),
    })
    .unwrap();
    let authority_now = Utc::now();
    let lease = EngineLease {
        cluster_id: "cluster".into(),
        instance_id: "host/boot".into(),
        epoch: 4,
        revision: 2,
        state: EngineMembershipState::Active,
        authority_now,
        expires_at: authority_now + chrono::Duration::seconds(4),
        drain_deadline: None,
    };
    let guard = MembershipLeaseGuard::from_authority(lease, TimeInstant::now(), 20)
        .expect("current authority lease");
    engine.membership.epoch.store(4, Ordering::Release);
    engine.membership.lease.replace(Some(guard));
    engine.membership.ready.store(false, Ordering::Release);

    // Act
    let status = engine.membership_status().await;
    let current = engine.has_current_membership().await;
    let commit = engine.require_current_membership_for_commit().await;

    // Assert
    assert!(status.0);
    assert_eq!(status.1, Some(EngineMembershipState::Stale));
    assert_eq!(status.2, Some(4));
    assert!(!current);
    assert!(
        matches!(commit, Err(CoreError::Store { reason: message }) if message.contains("semantic commit rejected"))
    );
}

#[tokio::test]
async fn expired_membership_lease_marks_host_unready_and_rejects_commits() {
    // Arrange
    let queue = VolatileJobQueue::new(1);
    let mut ports = RuntimePorts::default();
    ports.insert_connector::<EngineMembershipConnectorKey>(Arc::new(UnavailableEngineMembership));
    let engine = Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
        cache: None,
        clock: None,
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "expired-membership-lease".into(),
        planner: Default::default(),
    })
    .unwrap();
    let authority_now = Utc::now();
    let lease = EngineLease {
        cluster_id: "cluster".into(),
        instance_id: "host/boot".into(),
        epoch: 5,
        revision: 3,
        state: EngineMembershipState::Active,
        authority_now,
        expires_at: authority_now + chrono::Duration::seconds(4),
        drain_deadline: None,
    };
    let guard = MembershipLeaseGuard::from_authority(
        lease,
        TimeInstant::now() - TimeDuration::from_secs(10),
        20,
    )
    .expect("expired local lease deadline");
    engine.membership.epoch.store(5, Ordering::Release);
    engine.membership.lease.replace(Some(guard));
    engine.membership.ready.store(true, Ordering::Release);

    // Act
    let status = engine.membership_status().await;
    let current = engine.has_current_membership().await;
    let commit = engine.require_current_membership_for_commit().await;

    // Assert
    assert_eq!(status.1, Some(EngineMembershipState::Stale));
    assert_eq!(status.2, Some(5));
    assert!(!current);
    assert!(
        matches!(commit, Err(CoreError::Store { reason: message }) if message.contains("semantic commit rejected"))
    );
}

#[test]
fn registration_and_hydration_helpers_fail_closed_on_malformed_optional_values() {
    let job = Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new("helper", "run-0").unwrap(),
        invocation_id: InvocationId::new("invocation").expect("invocation id"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("transition").expect("transition id"),
        node: NodeDefinition {
            id: "node".into(),
            ..NodeDefinition::default()
        }
        .try_into()
        .expect("node reference"),
        kind: JobKind::Run,
    };
    let now = Utc::now();
    let promise_fallback = subscription_from(
        &job,
        &json!({"kind": "promise", "promiseRef": {"invalid": true}}),
        now,
    );
    let composition_fallback =
        subscription_from(&job, &json!({"kind": "promise_composition"}), now);
    let unknown = subscription_from(&job, &json!({"kind": "unknown"}), now);
    assert!(matches!(promise_fallback.kind, SubscriptionKind::Timer));
    assert!(matches!(composition_fallback.kind, SubscriptionKind::Timer));
    assert!(matches!(unknown.kind, SubscriptionKind::Timer));
    assert!(
        subscription_from(&job, &json!({"kind": "event"}), now)
            .expires_at
            .is_none()
    );

    let view: ExecutionView = serde_json::from_value(json!({
        "schema_version": 1,
        "execution": {"executionId": "helper", "runId": "run-0"},
        "definition": {"api_version": "1.0.0", "workflow": {"id": "helper", "event_schema": {"type": "object"}}, "nodes": []},
        "event": {}, "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
        "state": {}, "status": "running", "revision": 1,
        "pending_invocations": {}, "timeline": [], "nodes": {}
    }))
    .unwrap();
    let referenced = BTreeSet::from(["missing".to_string()]);
    assert!(!view_has_blob_refs(&view, &referenced).unwrap());
    assert!(validate_keys_only_hydration(&view, &referenced).is_ok());
}

#[test]
fn hydration_policy_validates_configuration_before_count_limits() {
    let invalid = BlobOffloadConfig {
        enabled: true,
        threshold_bytes: 0,
        ..BlobOffloadConfig::default()
    };
    assert!(validate_hydration_policy(&invalid, 0).is_err());
    let unbounded = BlobOffloadConfig {
        enabled: true,
        hydration_mode: BlobHydrationMode::Eager,
        max_outputs: 1,
        ..BlobOffloadConfig::default()
    };
    assert!(validate_hydration_policy(&unbounded, usize::MAX).is_ok());
}

#[test]
fn execution_pins_include_required_capabilities_and_reject_changed_asset_pins() {
    let registry = BuiltinRegistry::new();
    registry
        .register_catalog(CatalogEntry::new(
            OperatorDescriptor {
                kind: "VENDOR.DATA:RUN".into(),
                schema_version: 1,
                required_ports: vec!["custom.port".into()],
                effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                ..Default::default()
            },
            ImplementationState::Available,
        ))
        .expect("catalog entry");
    let custom = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow::default(),
        vec![NodeDefinition {
            id: "custom".into(),
            operation: Operation::Custom("VENDOR.DATA:RUN".into()),
            ..NodeDefinition::default()
        }],
    );
    let custom_registry: Arc<dyn Registry> = Arc::new(registry);
    let custom_pins = ExecutionPinPlanner::new(custom_registry.as_ref(), None)
        .for_definition(&custom)
        .expect("custom pins");
    assert!(custom_pins.capabilities.contains_key("custom.port"));
    assert!(custom_pins.providers.contains_key("host"));

    let builtin_registry = BuiltinOperators::with_builtins().expect("builtins");
    OperatorFixtures::install_decision_table(builtin_registry.as_operator_registry());
    let builtin: Arc<dyn Registry> = Arc::new(builtin_registry);
    let asset = |version| {
        json!({
            "id": "rules",
            "version": version,
            "digest": format!("sha256:{}", "a".repeat(64))
        })
    };
    let changed = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow::default(),
        vec![
            NodeDefinition {
                id: "first".into(),
                operation: Operation::Custom("FLEKTOR.ASSET:DECISION_TABLE".into()),
                input: JsonMap::from_iter([("asset".into(), asset(1))]),
                ..NodeDefinition::default()
            },
            NodeDefinition {
                id: "second".into(),
                operation: Operation::Custom("FLEKTOR.ASSET:DECISION_TABLE".into()),
                input: JsonMap::from_iter([("asset".into(), asset(2))]),
                ..NodeDefinition::default()
            },
        ],
    );
    assert!(matches!(
        ExecutionPinPlanner::new(builtin.as_ref(), None).for_definition(&changed),
        Err(CoreError::InvalidCommand { reason: message }) if message.contains("asset pin changed")
    ));
}

#[tokio::test]
async fn start_event_emission_covers_initial_hook_and_skip_observations() {
    let (engine, _) = engine_with_ports(RuntimePorts::default());
    let snapshot = engine
        .start_view_with_options(
            &NodeContext::new(),
            WorkflowDocument::new(
                Version::new(1, 0, 0),
                Workflow {
                    id: "event-emission".into(),
                    entry: vec!["mapping".into()],
                    event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                    ..Workflow::default()
                },
                vec![NodeDefinition {
                    id: "mapping".into(),
                    operation: Operation::Mapping,
                    ..NodeDefinition::default()
                }],
            ),
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("start snapshot");
    let scheduled = ScheduledNode {
        spec: Arc::new(NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }),
        matched_trigger_rule_index: 0,
        matched_trigger: JsonMap::new(),
    };
    let skipped = SkippedNode {
        name: "guarded".into(),
        reason: SkipReason::Precondition {
            id: "guard".into(),
            index: 0,
        },
    };
    engine
        .emit_start_events(
            &NodeContext::new(),
            &snapshot,
            vec![scheduled],
            SliceFromRef(&skipped),
        )
        .await;

    let mut hooked = snapshot.clone();
    Arc::make_mut(&mut hooked.definition).hooks.init = Some(Box::new(NodeDefinition {
        id: "init".into(),
        operation: Operation::Mapping,
        ..NodeDefinition::default()
    }));
    hooked
        .pending_invocations
        .insert("__flektor_hook:init".into(), "hook-invocation".into());
    engine
        .emit_start_events(&NodeContext::new(), &hooked, Vec::new(), &[])
        .await;
}

struct RecordingBlobStore {
    received: SyncMutex<Vec<BlobInput>>,
}

#[async_trait::async_trait]
impl BlobStorePort for RecordingBlobStore {
    async fn put_if_absent(
        &self,
        _context: &NodeContext,
        blob: BlobInput,
    ) -> Result<BlobRef, CoreError> {
        let hash = BlobRef::content_hash(&blob.bytes);
        self.received.lock().expect("received lock").push(blob);
        Ok(BlobRef {
            hash,
            size: self
                .received
                .lock()
                .expect("received lock")
                .last()
                .expect("stored blob")
                .bytes
                .len() as u64,
            location: "memory://recording".into(),
            content_type: "application/json".into(),
            schema_version: 1,
        })
    }

    async fn get(
        &self,
        _context: &NodeContext,
        _reference: &BlobRef,
    ) -> Result<Vec<u8>, CoreError> {
        Err(CoreError::Blob {
            reason: "recording store does not read".into(),
        })
    }

    async fn delete(&self, _context: &NodeContext, _reference: &BlobRef) -> Result<(), CoreError> {
        Ok(())
    }
}

#[tokio::test]
async fn offload_transfers_the_exact_serialized_bytes_and_verifies_the_reference() {
    // Arrange
    let store = RecordingBlobStore {
        received: SyncMutex::new(Vec::new()),
    };
    let context = NodeContext::new();
    let config = BlobOffloadConfig::enabled_with_threshold(1);
    let value = json!({"payload": "the exact bytes must reach the store"});

    // Act
    let offloaded_value = offload_output_value(&store, &context, &value, &config)
        .await
        .expect("offload");
    let reference = BlobRef::from_value(&offloaded_value)
        .expect("marker")
        .expect("reference");

    // Assert
    let recorded = &store.received.lock().expect("received lock")[0];
    let decoded: serde_json::Value =
        serde_json::from_slice(&recorded.bytes).expect("recorded JSON");
    assert_eq!(decoded, value);
    assert_eq!(recorded.content_type, "application/json");
    assert_eq!(recorded.schema_version, 1);
    assert_eq!(reference.size, recorded.bytes.len() as u64);
    assert_eq!(reference.hash, BlobRef::content_hash(&recorded.bytes));
}

#[tokio::test]
async fn offload_boundaries_accept_exact_limits_and_reject_one_byte_over() {
    // Arrange
    let store = VolatileBlobStore::new();
    let context = NodeContext::new();
    let boundary = 20;
    let value_at_limit = json!({"payload": "x".repeat(boundary - 14)});
    let value_below_limit = json!({"payload": "x".repeat(boundary - 15)});
    let value_over_max = json!({"payload": "x".repeat(boundary - 13)});
    assert_eq!(
        serde_json::to_vec(&value_at_limit)
            .expect("serialize")
            .len(),
        boundary
    );

    // Act
    let inline = offload_output_value(
        &*store,
        &context,
        &value_below_limit,
        &BlobOffloadConfig {
            threshold_bytes: boundary,
            ..BlobOffloadConfig::default()
        },
    )
    .await
    .expect("inline value");
    let offloaded = offload_output_value(
        &*store,
        &context,
        &value_at_limit,
        &BlobOffloadConfig {
            threshold_bytes: boundary,
            ..BlobOffloadConfig::default()
        },
    )
    .await
    .expect("exact threshold offload");
    let accepted = offload_output_value(
        &*store,
        &context,
        &value_at_limit,
        &BlobOffloadConfig {
            threshold_bytes: 1,
            max_bytes: boundary,
            ..BlobOffloadConfig::default()
        },
    )
    .await
    .expect("exact max accepted");
    let rejected = offload_output_value(
        &*store,
        &context,
        &value_over_max,
        &BlobOffloadConfig {
            threshold_bytes: 1,
            max_bytes: boundary,
            ..BlobOffloadConfig::default()
        },
    )
    .await;

    // Assert
    assert_eq!(inline, value_below_limit);
    assert!(BlobRef::from_value(&offloaded).expect("marker").is_some());
    assert!(BlobRef::from_value(&accepted).expect("marker").is_some());
    assert!(
        matches!(rejected, Err(CoreError::Blob { reason: message }) if message.contains("byte blob limit"))
    );
}

#[tokio::test]
async fn terminal_defer_persists_a_receipt_and_starts_one_child() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let engine = Engine::new(Options {
        store: store.clone(),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("builtins")),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "defer-test".into(),
        planner: Default::default(),
    })
    .expect("engine");
    let child_document = WorkflowDocument::from_json_str(
        &json!({
        "api_version": "1.0.0",
        "workflow": {"id": "notifications", "entry": ["send"], "event_schema": {"type": "object"}},
        "nodes": [{"id": "send", "operation": "mapping"}]
        })
        .to_string(),
    )
    .expect("child document");
    store
        .register_workflow(WorkflowRegistryRecord::new(WorkflowRegistration {
            scope: ProductScope::default(),
            definition_id: "notifications".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &child_document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph {
                document: child_document,
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        }))
        .await
        .expect("registration");
    let mut parent_document = WorkflowDocument::from_json_str(
        &json!({
        "api_version": "1.0.0",
        "workflow": {"id": "orders", "entry": ["start"], "event_schema": {"type": "object"}},
        "nodes": [{"id": "start", "operation": "mapping"}]
        })
        .to_string(),
    )
    .expect("parent document");
    parent_document.defers.push(DeferSpec {
        id: "notify".into(),
        target: InvocationTarget::WorkflowRun {
            workflow_id: "notifications".into(),
            version: Version::init(),
            scope: None,
        },
        run_on: BTreeSet::from([DeferRunOn::Success]),
        input: ValueExpression::Path("$.execution".into()),
        idempotency: ValueExpression::Literal(json!("notify")),
        max_depth: 3,
    });
    let context = NodeContext::new();
    let mut parent_metadata = ExecutionContext::default();
    parent_metadata
        .visibility_attributes
        .insert("campaign".into(), json!("parent-only"));
    let parent = engine
        .start_view_with_options(
            &context,
            parent_document,
            JsonMap::from_iter([("order".into(), json!(7))]),
            JsonMap::new(),
            StartOptions {
                metadata: parent_metadata,
                ..StartOptions::default()
            },
        )
        .await
        .expect("parent start");
    let finished_at = DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
        .expect("timestamp")
        .with_timezone(&Utc);
    let terminal = engine
        .commit_with_lane(&context, &parent.execution, |mut current| async move {
            current.status = WorkflowStatus::Succeeded;
            current.finished_at = Some(finished_at);
            current.revision += 1;
            current.timeline_mut().push(TimelineEntry {
                kind: EventKind::WorkflowFinished,
                at: finished_at,
                ..super::TimelineEntry::default()
            });
            Ok(TxnOutcome::commit(TxnMutation {
                expected_revision: current.revision - 1,
                snapshot: current,
                jobs: Vec::new(),
                write: WriteMode::Lifecycle,
                state_mutation: None,
                value: (),
            }))
        })
        .await
        .expect("terminal transition")
        .snapshot;

    // Act
    let (first, second) = tokio::join!(
        engine.schedule_defers(&context, &terminal),
        engine.schedule_defers(&context, &terminal)
    );
    first.expect("first defer scheduling");
    second.expect("second defer scheduling");
    let after_first = store
        .load(&context, &parent.execution)
        .await
        .expect("parent load")
        .expect("parent snapshot");
    let receipts = defer_receipts(&after_first.state).expect("receipts");
    engine
        .schedule_defers(&context, &after_first)
        .await
        .expect("replayed defer scheduling");
    let after_replay = store
        .load(&context, &parent.execution)
        .await
        .expect("replayed parent load")
        .expect("replayed parent snapshot");

    // Assert
    assert_eq!(after_replay.status, WorkflowStatus::Succeeded);
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts["notify"].status, DeferReceiptStatus::Scheduled);
    assert_eq!(
        after_replay
            .timeline
            .iter()
            .filter(|entry| entry.node_id == "__flektor_defer:notify")
            .count(),
        2
    );
    let child = ExecutionRef::new(receipts["notify"].child_execution_id.clone(), "run-0")
        .expect("child reference");
    let child_view = store
        .load(&context, &child)
        .await
        .expect("child load")
        .expect("child snapshot");
    assert_eq!(
        child_view.event["id"],
        parent.execution.execution_id.to_string()
    );
    assert_eq!(child_view.event["status"], "succeeded");
    assert_eq!(
        child_view.metadata.parent_execution,
        Some(parent.execution.clone())
    );
    assert_eq!(
        child_view.metadata.root_execution,
        Some(parent.execution.clone())
    );
    assert!(child_view.metadata.visibility_attributes.is_empty());
}

#[tokio::test]
async fn missing_defer_target_records_failure_without_rewriting_the_parent_outcome() {
    let (engine, store) = defer_engine_with_store();
    let mut parent_document = WorkflowDocument::from_json_str(
        &json!({
        "api_version": "1.0.0",
        "workflow": {"id": "orders", "entry": ["start"], "event_schema": {"type": "object"}},
        "nodes": [{"id": "start", "operation": "mapping"}]
        })
        .to_string(),
    )
    .expect("parent document");
    parent_document.defers.push(DeferSpec {
        id: "notify".into(),
        target: InvocationTarget::WorkflowRun {
            workflow_id: "missing-notifications".into(),
            version: Version::init(),
            scope: None,
        },
        run_on: BTreeSet::from([DeferRunOn::Success]),
        input: ValueExpression::Literal(json!({"kind": "terminal"})),
        idempotency: ValueExpression::Literal(json!("notify")),
        max_depth: 3,
    });
    let context = NodeContext::new();
    let parent = engine
        .start_view_with_options(
            &context,
            parent_document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("parent start");
    let terminal = engine
        .commit_with_lane(&context, &parent.execution, |mut current| async move {
            current.status = WorkflowStatus::Succeeded;
            current.finished_at = Some(Utc::now());
            current.revision += 1;
            Ok(TxnOutcome::commit(TxnMutation {
                expected_revision: current.revision - 1,
                snapshot: current,
                jobs: Vec::new(),
                write: WriteMode::Lifecycle,
                state_mutation: None,
                value: (),
            }))
        })
        .await
        .expect("terminal transition")
        .snapshot;

    engine
        .schedule_defers(&context, &terminal)
        .await
        .expect("defer scheduling");
    let after = store
        .load(&context, &parent.execution)
        .await
        .expect("parent load")
        .expect("parent snapshot");
    let receipts = defer_receipts(&after.state).expect("receipts");

    assert_eq!(after.status, WorkflowStatus::Succeeded);
    assert_eq!(receipts["notify"].status, DeferReceiptStatus::Failed);
    assert_eq!(
        receipts["notify"].error_code.as_deref(),
        Some("DEFER_TARGET_NOT_FOUND")
    );
    assert_eq!(
        after
            .timeline
            .iter()
            .filter(|entry| entry.node_id == "__flektor_defer:notify")
            .count(),
        2
    );
}

#[tokio::test]
async fn invalid_defer_idempotency_records_failure_without_rewriting_the_parent_outcome() {
    // Arrange
    let (engine, store) = defer_engine_with_store();
    let mut parent_document = WorkflowDocument::from_json_str(
        &json!({
        "api_version": "1.0.0",
        "workflow": {"id": "orders", "entry": ["start"], "event_schema": {"type": "object"}},
        "nodes": [{"id": "start", "operation": "mapping"}]
        })
        .to_string(),
    )
    .expect("parent document");
    parent_document.defers.push(DeferSpec {
        id: "notify".into(),
        target: InvocationTarget::WorkflowRun {
            workflow_id: "notifications".into(),
            version: Version::init(),
            scope: None,
        },
        run_on: BTreeSet::from([DeferRunOn::Success]),
        input: ValueExpression::Literal(json!({"kind": "terminal"})),
        idempotency: ValueExpression::Path("$.execution.missing".into()),
        max_depth: 3,
    });
    let context = NodeContext::new();
    let parent = engine
        .start_view_with_options(
            &context,
            parent_document,
            JsonMap::new(),
            JsonMap::new(),
            StartOptions::default(),
        )
        .await
        .expect("parent start");
    let terminal = engine
        .commit_with_lane(&context, &parent.execution, |mut current| async move {
            current.status = WorkflowStatus::Succeeded;
            current.finished_at = Some(Utc::now());
            current.revision += 1;
            Ok(TxnOutcome::commit(TxnMutation {
                expected_revision: current.revision - 1,
                snapshot: current,
                jobs: Vec::new(),
                write: WriteMode::Lifecycle,
                state_mutation: None,
                value: (),
            }))
        })
        .await
        .expect("terminal transition")
        .snapshot;

    // Act
    engine
        .schedule_defers(&context, &terminal)
        .await
        .expect("defer scheduling");
    let after = store
        .load(&context, &parent.execution)
        .await
        .expect("parent load")
        .expect("parent snapshot");
    let receipts = defer_receipts(&after.state).expect("receipts");

    // Assert
    assert_eq!(after.status, WorkflowStatus::Succeeded);
    assert_eq!(
        receipts["notify"].error_code.as_deref(),
        Some("DEFER_IDEMPOTENCY_EVALUATION_FAILED")
    );
}

#[tokio::test]
async fn defer_depth_limit_records_failure_without_starting_an_extension_child() {
    // Arrange
    let (engine, store) = defer_engine_with_store();
    let code_registration = WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id: "code-child".into(),
        version: Version::init(),
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::stage(
            br#"{"entrypoint":"run"}"#.to_vec(),
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Extension {
            owner_key: "code".into(),
        },
        invocation_triggers: Vec::new(),
        migration_map: None,
    };
    store
        .register_workflow(WorkflowRegistryRecord::new(code_registration))
        .await
        .expect("register opaque Code workflow");
    let mut parent_document = WorkflowDocument::from_json_str(
        &json!({
            "api_version": "1.0.0",
            "workflow": {"id": "depth-parent", "entry": ["start"], "event_schema": {"type": "object"}},
            "nodes": [{"id": "start", "operation": "mapping"}]
        })
        .to_string(),
    )
    .expect("parent document");
    parent_document.defers.push(DeferSpec {
        id: "code-child".into(),
        target: InvocationTarget::WorkflowRun {
            workflow_id: "code-child".into(),
            version: Version::init(),
            scope: None,
        },
        run_on: BTreeSet::from([DeferRunOn::Success]),
        input: ValueExpression::Literal(json!({"from": "bounded-defer"})),
        idempotency: ValueExpression::Literal(json!("code-child")),
        max_depth: 1,
    });
    let context = NodeContext::new();
    let mut options = StartOptions::default();
    options
        .metadata
        .metadata
        .insert(DEFER_DEPTH_METADATA_KEY.into(), json!(1));
    let parent = engine
        .start_view_with_options(
            &context,
            parent_document,
            JsonMap::new(),
            JsonMap::new(),
            options,
        )
        .await
        .expect("parent start");
    let terminal = engine
        .commit_with_lane(&context, &parent.execution, |mut current| async move {
            current.status = WorkflowStatus::Succeeded;
            current.finished_at = Some(Utc::now());
            current.revision += 1;
            Ok(TxnOutcome::commit(TxnMutation {
                expected_revision: current.revision - 1,
                snapshot: current,
                jobs: Vec::new(),
                write: WriteMode::Lifecycle,
                state_mutation: None,
                value: (),
            }))
        })
        .await
        .expect("terminal parent transition")
        .snapshot;

    // Act
    engine
        .schedule_defers(&context, &terminal)
        .await
        .expect("schedule bounded defer");
    let after = store
        .load(&context, &parent.execution)
        .await
        .expect("parent load")
        .expect("parent snapshot");
    let receipts = defer_receipts(&after.state).expect("receipts");
    let child_ref = ExecutionRef::new(receipts["code-child"].child_execution_id.clone(), "run-0")
        .expect("deferred child reference");
    let child = store
        .load(&context, &child_ref)
        .await
        .expect("lookup bounded child");

    // Assert
    assert_eq!(after.status, WorkflowStatus::Succeeded);
    assert_eq!(receipts["code-child"].status, DeferReceiptStatus::Failed);
    assert_eq!(
        receipts["code-child"].error_code.as_deref(),
        Some("DEFER_DEPTH_EXCEEDED")
    );
    assert!(child.is_none());
}

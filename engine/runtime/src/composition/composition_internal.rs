#[doc(hidden)]
pub mod internal {
    pub use crate::adapters::plugin::{
        ExtensionError, ExtensionExecutionError, ExtensionExecutionMode, ExtensionManifest,
        ExtensionRegistry, ExtensionResult, ExtensionWait, FlektorExtension, InstalledExtension,
        StatePatch,
    };
    pub use crate::adapters::remote::{REMOTE_PORT_NAMES, RemotePortAdapter, RemotePortCatalog};
    pub use crate::adapters::replay::{ExecutionReplay, REPLAY_SCHEMA_VERSION, ReplayError};
    pub use crate::adapters::replay::{ReplayExecutionRef, ReplayHeader, ReplayState};
    pub use crate::adapters::service::{
        CdcControlAction, CdcControlRequest, CdcControlResponse, CdcPosition, CdcProtocolError,
    };
    pub use crate::adapters::snapshot::{
        SnapshotArtifactStore, SnapshotRepository, SnapshotSource, SnapshotSourceRecord,
    };
    pub use crate::application::operators::helpers::OperatorInput;
    pub use crate::application::operators::{
        BuiltinOperators, Delay, DelayConfig, End, EndConfig, Mapping, MappingConfig,
        OperatorCatalog, Set, SetConfig, State, WaitEvent, WaitEventConfig, WorkflowCall,
        WorkflowCallConfig,
    };
    pub use crate::application::plan::{
        CompiledWorkflowKey, ContinueAsNewPlan, ControlPlan, ControlPlanCompiler, ControlPlanError,
        ForEachErrorMode, ForEachPlan, HeadlessExecutor, HumanTaskPlan, KernelTransition, LockMode,
        LockPlan, Node, NodeCompletion, Options, PartialExecutionError, PartialExecutionLimits,
        PartialExecutionResult, PartialStopReason, PartialTransition, PlanGraph, PlanState,
        Planner, PlannerInspection, PlannerNodeInspection, PlannerResolutionError,
        PromiseCombinatorMode, PromiseCombinatorSpec, PromiseMode, PromisePlan, RepeatDecision,
        ScheduledNode, SignalPlan, SkippedNode, StatusCounts, TransitionInput, TransitionKernel,
        TryPlan, WorkflowCompiler, WorkflowCompilerStats,
    };
    pub use crate::application::semantic::{
        AUTHORING_API_VERSION, AppendResult, AuthoringConverter, AuthoringDiagnostic,
        AuthoringDiagnosticSeverity, AuthoringFragment, AuthoringNode, AuthoringWorkflow,
        CommandEnvelope, CompiledNode, CompiledWorkflow, Decision, DocumentInclude,
        EffectDispatcher, EffectIntent, ExecutionCommand, ExecutionJournal, Explain, ExplainLevel,
        ExplainNode, ExplainService, ExtensionExecutor, ExtensionFailure, ExtensionOutcome,
        ExtensionRequest, ExtensionResolver, Fact, FactEnvelope, InMemoryEffectDispatcher,
        InMemoryExtensionResolver, InMemoryJournal, IncludeSection, Kernel,
        KernelInvocationFailure, KernelRejection, LimitViolation, OperationCatalog, OperationEntry,
        OperationLimits, ResourceLimits, SemanticCompiler, Snapshot, WorkflowMetadata,
    };
    pub use crate::application::validate::{
        AffectedRegion, CanonicalWorkflowDocumentIntoValidatedExt, CollaborativeDocument,
        DefinitionValidator, DocumentOperation, DocumentOperationKind, IncrementalValidationResult,
        IncrementalValidator, MergeConflict, MergeConflictKind, ValidatedDocument,
        ValidatedDocumentCache, ValidationCacheStats, ValidationIssueView,
        WorkflowDocumentIntoValidatedExt, WorkflowDocumentValidationExt,
    };
    pub use crate::contracts::configuration::{
        DEFAULT_BUDGET_RESERVE_MS, DEFAULT_RUNTIME_CONFIG_POLL_INTERVAL_MS, DecisionBudgetConfig,
        ExecutionContextExt, RUNTIME_CONFIG_FINGERPRINT_ALGORITHM, RUNTIME_CONFIG_SCHEMA_VERSION,
        ResolvedSecret, RuntimeConfigContext, RuntimeConfigContractError, RuntimeConfigProvider,
        RuntimeConfigSnapshot, RuntimeConfigValues,
    };
    pub use crate::contracts::durable::{ExecutionCommandPort, InvocationPort};
    pub use crate::contracts::durable_record::{
        ChildLink, DurableExecution, DurableExecutionInput,
    };
    pub use crate::contracts::entity::{CommandReceipt, CommandStatus};
    pub use crate::contracts::operators::task_rules;
    pub use crate::contracts::ports::{
        Activation, ActivationCompletion, ActivationIntent, ActivationOutcome, ActivationReceipt,
        ArtifactPartitions, ArtifactProducer, ArtifactRef, ArtifactRetention, ArtifactScope,
        ArtifactWriteMetadata, AssetResolverPort, BLOB_REFERENCE_CAPABILITY,
        BLOB_TRANSFER_RESUME_CAPABILITY, BLOB_TRANSFER_STREAM_CAPABILITY,
        BLOB_TRANSFER_UNARY_CAPABILITY, BatchBufferAdmission, BatchBufferPort, BatchBufferRequest,
        BlobTransferChunkDisposition, BlobTransferChunkError, BlobTransferConfig,
        BlobTransferProgress, CoordinationMessage, DEFAULT_ACTIVATION_DIAGNOSTIC_RETENTION_MS,
        DEFAULT_ACTIVATION_LEASE_MS, DEFAULT_BLOB_TRANSFER_BYTES,
        DEFAULT_BLOB_TRANSFER_CHUNK_BYTES, DEFAULT_BLOB_TRANSFER_IN_FLIGHT_BYTES,
        DEFAULT_BLOB_TRANSFER_PARTIAL_BYTES, DEFAULT_BLOB_TRANSFER_PARTIAL_TTL,
        DEFAULT_BLOB_TRANSFER_RESUMPTIONS, DEFAULT_BLOB_TRANSFER_SESSIONS,
        DEFAULT_BLOB_TRANSFER_TIMEOUT, DURABLE_ACTIVATION_DEPLOYMENT_PIN_CAPABILITY,
        DURABLE_WORKER_ACTIVATION_CAPABILITY, DeploymentMutationIdentity,
        DeploymentRegistryConnectorKey, DeploymentRegistryPort, DurableActivationCancelRequest,
        DurableActivationClaimRequest, DurableActivationError, DurableActivationLease,
        DurableActivationPort, DurableActivationReconcileRequest, DurableActivationRecord,
        DurableActivationReleaseRequest, DurableActivationRenewal, DurableActivationState,
        DurableActivationStatus, EntityDefinitionRegistryPort, EntityHandlerPort,
        EntityInvocationPort, EntityInvocationRequest, EntityInvocationResult, Error,
        EventIngressPort, EventIngressReceipt, EventIngressRequest, EventIngressScope,
        EventIngressWake, ExternalResolution, FlowControl, GRAPH_NODE_ACTIVATION_CAPABILITY,
        GRAPH_NODE_CONTRACT_KIND, GraphNodeActivationConnectorKey, GraphNodeActivationPort,
        GraphNodeActivationRequest, GraphNodeActivationResponse, GraphNodeError, GraphNodeResult,
        GraphNodeTask, IngestReceipt, IngressEnvelope, IngressError, LimitPort, LogLevel,
        MAX_ACTIVATION_ID_BYTES, MAX_ACTIVATION_QUEUE_BYTES, MAX_ACTIVATION_REASON_BYTES,
        MAX_ACTIVATION_TASK_BYTES, MAX_ENGINE_INSTANCE_ID_BYTES, MAX_RECONNECT_MANIFEST_ENTRIES,
        MAX_SESSION_ID_BYTES, MAX_WORKER_INSTANCE_ID_BYTES, NodeFactory, NodeOperator, NodeRuntime,
        OperatorDescriptor, OperatorRegistration, PlacementPort, ProfileResolution, Reachability,
        RequestIdentityVerifier, ResolvedAsset, ResolvedSchema, RuntimeCapabilitySet,
        RuntimeEventSource, RuntimePortSet, RuntimeProfilePort, SCHEMA_MAX_ID_BYTES,
        STREAM_ACTIVATION_CAPABILITY, SchemaRef, SchemaResolverPort, SemanticCommitRequest,
        SourceBinding, SourceBindingRef, SourceBindingRegistryPort, SourceBindingTarget,
        SourceIngressIdentity, StateStorePort, StreamWorkerAdmission, TOOL_PROVISIONING_PORT_NAME,
        TelemetrySpanSink, ToolEnvironment, ToolProvisioningPort, VQueuePort, VerifiedIdentity,
        WorkerActivationConnectorKey, WorkerActivationPort, WorkerActivationReference,
        WorkerActivationResult, WorkerActivationSession, WorkerHello,
    };
    pub use crate::contracts::telemetry::metrics;
    pub use crate::core_package;
    pub use crate::domain::context::{
        Baggage, Capability, DurableRng, EntityAccess, EntityKey, EntityRef, ExecutionContext,
        ExecutionRef, InvocationTarget, NodeContext, Principal, PrincipalKind, ProductScope,
        ProfileSelector, Scope, SelectorFingerprint, TargetCapabilities, WorkerDescriptor,
        WorkerSelector, WorkerState,
    };
    pub use crate::domain::deployment::{
        BuildState, DeploymentBuild, DeploymentId, DeploymentRegistryLimits, RolloutBuildWeight,
        RolloutDecision, RolloutPolicy, RolloutPolicyRecord, SetBuildStateRequest,
        SetRolloutPolicyRequest, SupportedWorkflow,
    };
    pub use crate::domain::entity::{
        EntityDefinition, EntityDefinitionError, EntityHandlerDefinition, EntityHandlerKind,
        EntityRegistration, EntityRegistrationDecision, EntityRegistryError, EntityRegistryRecord,
        EntityRegistryState,
    };
    pub use crate::domain::error::{
        CoreError, ERROR_CONTRACT_VERSION, ErrorCode, ErrorOrigin, ErrorPhase, FlektorError,
        StructuredError, VirtualQueueError, VirtualQueueTransitionReason,
    };
    pub use crate::domain::node::{
        Breakpoint, BreakpointMode, CachePolicy, CircuitBreakerPolicy, ConcurrencyControl,
        ConcurrencyScope, ControlNode, DebounceControl, ExecutionSnapshot, ExtensionStatePatch,
        ExtensionStatePatches, FlowControl as AuthoringFlowControl, FlowControlKind,
        NodeDefinition, NodeDispatch, NodeDispatchMode, NodeEvent, NodeExecutionState,
        NodePolicies, NodeType, OnBudgetExhausted, OnFailure, OnMaxAttempts, OnRepeatLimit, OnSkip,
        Operation, Output, RateLimitControl, RepeatMode, RepeatPolicy, ResolvedInput, RetryOn,
        RetryPolicy, RunOutcome, SimulationConfig, SingletonControl, SingletonMode, SuspendRequest,
        ThrottleControl,
    };
    pub use crate::domain::runtime::{
        MAX_NEGOTIABLE, MIN_NEGOTIABLE, PinnedProtocol,
        ProtocolCapability as DomainProtocolCapability, ProtocolError as DomainProtocolError,
        ProtocolVersion as DomainProtocolVersion, ProtocolVersionRange, SecretString, TraceContext,
    };
    pub use crate::domain::state::{
        FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionCatalogDigest, FeatureDecisionError,
        FeatureDecisionSnapshot, FeatureDecisionType, Job, JobKind, NodeState, PrincipalRef,
        ResolvedFeatureDecision, SemanticDecisionCatalog, StateHydration, StateKey, StateMutation,
        StateOperation, StateScope,
    };
    pub use crate::domain::utils::JsonMap;
    pub use crate::domain::utils::{
        DEFAULT_TRANSPORT_BYTES, ENGINE_VERSION, Version, VersionRange,
    };
    pub use crate::domain::workflow::graph::{
        COMPATIBILITY_BREAKING, COMPATIBILITY_COMPATIBLE, COMPATIBILITY_RISKY, ComparisonOptions,
        DefinitionDiff, DefinitionDiffError, DefinitionPatch, DiffChange, DiffEdge,
        ThreeWayComparison, ThreeWayConflict,
    };
    pub use crate::domain::workflow::{
        AllEndpoints, AnyEndpoints, BatchAdmission, BatchControl, BatchInput, BatchWindow,
        CLOSED_BATCH_EVENT, ClosedBatch, CompletionPolicy, DEFAULT_MAX_DEFER_FAN_OUT, DeferRunOn,
        DeferSpec, DefinitionArtifact, DefinitionDigest, DefinitionProvenance, Edge, EdgeOutcome,
        EdgeSelection, Endpoint, EventCatalog, EventCatalogSnapshot, EventDefinition, EventSchema,
        EventSchemaChange, EventSchemaChangeClassification, LimitMode, LimitSet, NodeRef,
        NodeStatus, ObserveFilter, RemoteCacheMode, RemoteReference, RemoteReferenceType,
        RemoteResolutionClock, RemoteResolutionContext, RemoteResolutionPolicy, RemoteResolveError,
        RemoteResolverCache, RemoteResolverPort, RemoteRetryPolicy, ResolvedRemote, ToolPin,
        ValueExpression, WorkflowDocument, WorkflowProgram, WorkflowRegistration, WorkflowStatus,
        desugar,
    };
    pub use crate::internal::{
        BatchingModel, BatchingModelOptions, BatchingModelOutcome, BreakpointResumeMode,
        ConfigOrigin, ControlScope, DEFAULT_SERVER_BODY_READ_TIMEOUT_MS,
        DEFAULT_SERVER_CONCURRENCY_PER_CONNECTION, DEFAULT_SERVER_HEADER_READ_TIMEOUT_MS,
        DEFAULT_SERVER_HTTP2_KEEPALIVE_S, DEFAULT_SERVER_HTTP2_KEEPALIVE_TIMEOUT_S,
        DEFAULT_SERVER_HTTP2_MAX_CONCURRENT_STREAMS, DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES,
        DEFAULT_SERVER_TCP_KEEPALIVE_S, DurableEntityRegistry, DurableWorkflowRegistry,
        EffectiveConfigEntry, EffectiveConfigView, EngineCapabilities, EngineIdentityOptions,
        EngineRuntimeConfig, ExecutionControlRequest, FixtureConsumer,
        MAX_RUNTIME_WORKER_CONCURRENCY, PendingAdmissionState, PendingExecutionStatus,
        PreviewToken, RemoteControlAction, RestartAsNewSelector, RestartPreview, RestartReceipt,
        RestartReceiptOutcome, RuntimeConfigManager, RuntimeConfigObservation,
        RuntimeConfigReloadOptions, RuntimeConfigStatus, StartOptions, TelemetrySpansConfig,
        WorkerLifecycle, fixture_job, match_selector, materialize_output_value, negotiate,
        offload_output_value, redact_for_log,
    };
    pub use flektor_core::engine_api::service::protocol::InvocationTarget as ServiceInvocationTarget;
    pub use flektor_core::engine_api::service::{codec::*, protocol::*};
    pub use flektor_core::expressions::{
        AtReference, Env, ExpressionResolver, FunctionAnswer, FunctionCall, FunctionFailure,
        FunctionRegistry, FunctionResolver, Path, PathSegment, ReferenceKind,
        UnregisteredFunctionResolver, ValueExpr, ValueExprError,
    };

    pub use flektor_plugin_sdk::{
        BackendDescriptor, CancellationContext, CapabilityId, ConfigValidator, ConnectorError,
        ConnectorExecutionResult, ConnectorOperatorDefinition, ConnectorPackage,
        ConnectorPackageManifest, ConnectorPermissions, ConnectorResult, ConnectorServices,
        ExecutionMode, Namespace, PackageId, ResourceResolver, SecretHandleResolver,
        ServiceRequirement, StateCompatibility, StaticConnectorPackage, StreamingArtifactStore,
        TelemetrySink,
    };
}

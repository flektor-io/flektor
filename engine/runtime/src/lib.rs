//! Deterministic workflow execution and durable coordination.
//!
//! The runtime consumes application plans and contract ports to run executions, persist
//! transitions, schedule work, and coordinate workers. It owns lifecycle, replay, fencing,
//! admission, cancellation, and effect ordering; it does not select concrete storage or connector
//! implementations.

#![deny(clippy::disallowed_methods)]
#![deny(
    clippy::redundant_clone,
    clippy::needless_pass_by_value,
    clippy::implicit_clone,
    clippy::assigning_clones,
    clippy::unnecessary_to_owned,
    clippy::inefficient_to_string,
    clippy::large_types_passed_by_value,
    clippy::trivially_copy_pass_by_ref,
    clippy::needless_collect,
    clippy::redundant_allocation
)]

pub(crate) use flektor_contracts as contracts;
pub(crate) use flektor_core::application;
pub(crate) use flektor_core::engine_api;
pub(crate) use flektor_core::expressions as expression_engine;

pub mod adapters;
pub mod composition;

pub use composition::core_package;

pub(crate) mod domain {
    pub use flektor_contracts::domain::{
        context, deployment, entity, error, extension, node, runtime, state, utils, workflow,
    };

    pub mod expressions {
        pub use crate::expression_engine::*;
    }
}

// Deterministic workflow execution and durable coordination.
//
// The runtime consumes application plans and contract ports to run executions, persist
// transitions, schedule work, and coordinate workers. It owns lifecycle, replay, fencing,
// admission, cancellation, and effect ordering; it does not select concrete storage or connector
// implementations.

pub(crate) mod archive;
pub(crate) mod batch;
pub(crate) mod budget;
pub(crate) mod circuit_breaker;
pub(crate) mod clock;
pub(crate) mod config;
pub(crate) mod contract_engine;
pub(crate) mod control;
pub(crate) mod durable;
pub(crate) mod engine;
pub(crate) mod entity;
pub(crate) mod entity_registry;
pub mod event_ingress;
pub(crate) mod execute;
pub(crate) mod execution_platform;
#[cfg(test)]
pub(crate) mod explain;
pub mod flow_control_expressions;
#[cfg(any(test, feature = "testing", feature = "protocol"))]
pub(crate) mod in_memory_scheduler;
pub(crate) mod kernel;
pub mod local;
mod operational_limits_impl;
#[doc(hidden)]
pub mod operational_limits {
    pub use super::operational_limits_impl::{
        CloseTimeout, DEFAULT_SCHEDULE_BACKFILL_RANGE_MS,
        DEFAULT_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE, MAX_SCHEDULE_BACKFILL_RANGE_MS,
        MAX_SCHEDULE_CONCURRENT_BACKFILLS_PER_SCOPE, PromiseLimitsConfig, ScheduleLimitsConfig,
        ServerLimitsConfig, SessionLimitsConfig,
    };
}
pub(crate) mod placement;
pub(crate) mod policy;
pub(crate) mod profile;
pub(crate) mod queue;
pub mod restart;
pub(crate) mod results;
pub(crate) mod runtime_config;
pub(crate) mod runtime_config_registry;
pub(crate) mod scheduling;
pub(crate) mod simulation;
pub(crate) mod sinks;
pub mod source_ingress;
mod sync;
pub(crate) mod telemetry;
#[cfg(any(feature = "testing", feature = "bindings"))]
pub mod testing;
#[cfg(not(target_arch = "wasm32"))]
pub mod tools;
pub(crate) mod transition;
pub mod trigger_expressions;
pub(crate) mod worker;
pub(crate) mod workflow_circuit_breaker;
pub(crate) mod workflow_registry;

#[cfg(test)]
pub(crate) mod operator_fixtures;

pub mod execution {
    pub use crate::clock::{SystemClock, TestIdGen};
    pub use crate::entity_registry::DurableEntityRegistry;
    pub use crate::kernel::{
        ControlCommand, DurableOptions, ExecutionKernel, ExecutionResult, InProcessOptions,
        KernelContext, KernelError, Signal, StartOptions, Txn, TxnMutation, TxnOutcome, WakeReason,
        WriteMode,
    };
    pub use crate::scheduling::CronExpression;
    pub use crate::simulation::{
        SIMULATION_SUITE_API_VERSION, SimulationCaseV2, SimulationSuiteV2, WorkflowPin,
    };
    pub use crate::source_ingress::{
        DurableSourceBindingRegistry, ReferenceEventSource, SourceTriggerPort,
        source_trigger_context, source_trigger_event,
    };
    pub use crate::worker::{
        Options as WorkerOptions, Orchestrator, ShutdownOutcome, TerminalCallback, WorkerHandle,
    };
    pub use crate::workflow_registry::DurableWorkflowRegistry;
}

#[doc(hidden)]
pub mod schedule_api {
    pub use crate::durable::schedule::{
        OverlapDecision, ScheduleDefinition, ScheduleExpression, ScheduleOverlap, ScheduleSpec,
    };
}

pub mod queues {
    pub use crate::queue::{
        EnqueueReceipt, ItemKey, ItemStage, ItemStatus, ItemTransition, LeasedItem, QueueItem,
        VQueueId, VQueueStats, YieldReason,
    };
    pub use crate::queue::{backlog, scheduler, status};
}

mod context {
    pub use crate::domain::context::{
        MatchResult, ProfileLevel, ProfileProvenance, RuntimeProfileBinding, SecretVersionSelector,
        VersionedSecretRef, WorkerDescriptor, WorkerSelector,
    };
    pub use crate::domain::error::CoreError;
    pub use crate::expression_engine::{Env, ExprError, ExpressionResolver};

    pub use crate::domain::runtime::{SecretError, SecretScope};

    pub fn match_selector(selector: &WorkerSelector, worker: &WorkerDescriptor) -> MatchResult {
        WorkerSelector::match_selector(selector, worker)
    }
}
mod configuration {
    pub use crate::context::{
        ProfileLevel, ProfileProvenance, RuntimeProfileBinding, SecretVersionSelector,
        VersionedSecretRef,
    };
    pub use crate::contracts::configuration::DecisionBudgetConfig;
}

mod error {
    pub use crate::context::CoreError;
}

mod expressions {
    pub use crate::context::{Env, ExprError, ExpressionResolver};

    pub fn resolve_owned(
        value: &serde_json::Value,
        environment: &Env<'_>,
    ) -> Result<serde_json::Value, ExprError> {
        ExpressionResolver::resolve_owned(value, environment)
    }
}

mod secrets {
    pub use crate::context::{SecretError, SecretScope};
}

mod wire {
    pub use crate::domain::runtime::{
        NegotiatedProtocol, ProtocolCapability, ProtocolError, ProtocolVersion, VersionRange,
    };
    use std::collections::BTreeSet;

    pub fn pick(
        client: VersionRange,
        server: VersionRange,
    ) -> Result<ProtocolVersion, ProtocolError> {
        NegotiatedProtocol::pick(client, server)
    }

    pub fn negotiate(
        client: VersionRange,
        server: VersionRange,
        client_capabilities: &BTreeSet<ProtocolCapability>,
        server_capabilities: &BTreeSet<ProtocolCapability>,
    ) -> Result<NegotiatedProtocol, ProtocolError> {
        NegotiatedProtocol::negotiate(client, server, client_capabilities, server_capabilities)
    }
}

#[doc(hidden)]
pub mod internal {
    pub use crate::application::semantic::ExecutionState as ApplicationExecutionState;
    pub use crate::archive::RuntimeArchiveEventRedactor;
    pub use crate::batch::{
        BulkRunLimits, BulkRunSource, BulkRunStatus, DEFAULT_BULK_RUN_MODE, Progress, RowStatus,
        TransitionError,
    };
    pub use crate::budget::DecisionBudget;
    pub use crate::circuit_breaker::{CircuitBreakerState, InMemoryCircuitBreakerStore};
    pub use crate::clock::{SystemClock, TestIdGen};
    pub use crate::config::{
        CasRetryPolicyConfig, DEFAULT_AUDIT_MAX_ATTEMPTS, DEFAULT_AUDIT_MAX_IN_FLIGHT,
        DEFAULT_AUDIT_TIMEOUT_MS, DEFAULT_CAS_BASE_DELAY_MS, DEFAULT_CAS_MAX_ATTEMPTS,
        DEFAULT_CAS_MAX_DELAY_MS, DEFAULT_CLAIM_LEASE_MS, DEFAULT_DELIVERY_RETRY_DELAY_MS,
        DEFAULT_DEPENDENCY_ACQUIRE_TIMEOUT_MS, DEFAULT_EVENT_DISPATCH_LIMIT,
        DEFAULT_IDLE_RECEIVE_WAIT_MS, DEFAULT_MANAGED_RETAINED_PAYLOAD_BYTES,
        DEFAULT_OUTBOX_SWEEP_INTERVAL_MS, DEFAULT_QUEUE_CAPACITY, DEFAULT_RECEIVE_BATCH_SIZE,
        DEFAULT_REDACTION_PLAN_CAPACITY, DEFAULT_SHUTDOWN_GRACE_MS,
        DEFAULT_VALIDATED_DOCUMENT_CAPACITY, DEFAULT_WORKFLOW_COMPILER_CAPACITY,
        DependencyConcurrencyConfig, EngineRuntimeConfig, ExecutionAdmissionConfig,
        ExecutionAuditConfig, HOST_DEFAULT_OWNER_ID, MAX_DEPENDENCY_ACQUIRE_TIMEOUT_MS,
        MAX_DEPENDENCY_MAX_IN_FLIGHT, MAX_QUEUE_CAPACITY, QueueConfig, RuntimeConfigError,
        TelemetrySpansConfig, WorkerConfig,
    };
    pub use crate::context::match_selector;
    pub use crate::contract_engine::EngineCapabilities;
    pub use crate::control::{
        BreakpointResumeMode, ControlScope, ExecutionControlRequest, PendingAdmissionState,
        PendingExecutionStatus, RemoteControlAction,
    };
    pub use crate::domain::runtime::RuntimeConfigRejection;
    pub use crate::durable::{
        ExecutionCommandPort, ExecutionRef, InvocationPort, QueryRequest, SignalRequest,
        UpdateRequest, router, schedule, state, store,
    };
    pub use crate::engine::{EngineClusterMembershipStatus, EngineIdentityOptions};
    pub use crate::engine::{materialize_output_value, offload_output_value};
    pub use crate::engine::{stream_credits, validate_window_sequence};
    pub use crate::entity::{
        EntityCommandRunner, EntityInvocationResult, EntityInvocationStatus, EntityInvoker,
        InMemoryEntityInbox, InMemoryEntityStore,
    };
    pub use crate::entity_registry::DurableEntityRegistry;
    pub use crate::execute::{PanicPayload, guarded, panic, panic_strategy_is_unwind, retry};
    #[cfg(feature = "protocol")]
    pub use crate::execute::{
        SecretDelivery, TEST_NODE_DEFAULT_TIMEOUT_MS, TEST_NODE_MAX_TIMEOUT_MS,
        TEST_NODE_UNSUPPORTED_KINDS, TestNodeOptions, execute_with_resilience_resolving,
        lookup_factory, prepare_test_node, resolve_input_for_attempt,
    };
    pub use crate::expressions::resolve_owned;
    #[cfg(any(test, feature = "testing", feature = "protocol"))]
    pub use crate::in_memory_scheduler::InMemoryScheduler;
    pub use crate::kernel::{
        StartOptions, Txn, TxnMutation, TxnOutcome, WakeReason, WriteMode, complete, driver,
        lifecycle, saga, start, suspend,
    };
    pub use crate::local::Runner as LocalExecutionRunner;
    #[cfg(any(test, feature = "testing"))]
    pub use crate::local::VolatileRegistry;
    #[cfg(feature = "protocol")]
    pub use crate::local::volatile::VolatileStateStore;
    #[cfg(any(test, feature = "testing", feature = "protocol"))]
    pub use crate::local::volatile_cleanup::{
        CleanupReport, RuntimeEventDispatch, VolatileExecutionCleanup, VolatileExecutionInventory,
    };
    pub use crate::operational_limits_impl::{
        CloseTimeout, DEFAULT_DATAFRAME_MAX_THREADS, DEFAULT_MAX_BATCH_REQUESTS,
        DEFAULT_MAX_CONCURRENT_STREAMS, DEFAULT_MAX_CONTROL_PAGE_SIZE, DEFAULT_MAX_REQUEST_BYTES,
        DEFAULT_SERVER_BODY_READ_TIMEOUT_MS, DEFAULT_SERVER_CONCURRENCY_PER_CONNECTION,
        DEFAULT_SERVER_HEADER_READ_TIMEOUT_MS, DEFAULT_SERVER_HTTP2_KEEPALIVE_S,
        DEFAULT_SERVER_HTTP2_KEEPALIVE_TIMEOUT_S, DEFAULT_SERVER_HTTP2_MAX_CONCURRENT_STREAMS,
        DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES, DEFAULT_SERVER_TCP_KEEPALIVE_S,
        DEFAULT_WATCH_POLL_INTERVAL_MS, PromiseLimitsConfig, ScheduleLimitsConfig,
        ServerLimitsConfig, SessionLimitsConfig,
    };
    pub use crate::placement::{
        LimitSource, NamedQueue, PlacementConfig, PlacementEnforcement, QueueLimitDecision,
        combine_concurrency,
    };
    pub use crate::policy::redaction::{
        Policy, default_sensitive_field_names, definition_map, redact_for_api, redact_for_log,
        redact_for_persistence, redact_json, sensitive_field_names, sensitive_paths,
    };
    pub use crate::policy::{admission, breaker, experiments, redaction, rules, versioning};
    pub use crate::profile::{
        MAX_PROFILE_COMPONENT_BYTES, MAX_SECRET_REFS, ProfileContext, ProfileLevel,
        ProfileProvenance, ProfileScope, ProfileSelector, ProfileVersionSelector,
        RuntimeProfileBinding, RuntimeProfileRef, SecretVersionSelector, VersionedSecretRef,
        effective_selector, validate_binding,
    };
    pub use crate::queue::{backlog, scheduler, status};
    pub use crate::restart::{
        BoundaryFacts, DEFAULT_PREVIEW_TTL_SECONDS, DurableSeed, JournalRange, JournalSequence,
        MigrationDecision, MigrationEntry, MigrationPreview, MigrationState, Occurrence,
        PrefixRejection, PrefixVerdict, PreviewInputs, PreviewToken, REUSE_POLICY_VERSION,
        RestartAsNewSelector, RestartBlocker, RestartPreview, RestartReceipt,
        RestartReceiptOutcome, RestartRequest, RestartWarning, ReuseDecision, ReuseEntry,
        ReuseInputs, ReusePlan, ReuseReason, boundary, build_plan, derive_occurrences, issue_token,
        link, output_fingerprint, preview, preview_digest, preview_migration,
        preview_migration_state, restart_key, reuse, validate_prefix,
    };
    pub use crate::results::{
        AggregateStatus, Destination, DestinationOutcome, IncludeActivities, PolicyError,
        ResultStorePolicy, aggregate_status, compute_aggregate_status, project, validate_policy,
    };
    pub use crate::runtime_config::{
        ConfigOrigin, ConfigValueSources, EffectiveConfigEntry, EffectiveConfigView,
        ResolvedConfigValue, RuntimeConfigApplier, RuntimeConfigManager, RuntimeConfigObservation,
        RuntimeConfigReloadOptions, RuntimeConfigRevision, RuntimeConfigStatus,
        RuntimeConfigStatusView,
    };
    pub use crate::runtime_config_registry::{
        AdaptiveSpec, AutonomyLevel, ConfigRange, ConstantClass, DefaultSource, KeyKind,
        MAX_RUNTIME_CACHE_CAPACITY, MAX_RUNTIME_CAS_ATTEMPTS, MAX_RUNTIME_DURATION_MS,
        MAX_RUNTIME_WORKER_CONCURRENCY, Mutability, PerfType, RuntimeConfigKey,
        RuntimeConfigMetadata, RuntimeConfigRegistry,
    };
    pub use crate::scheduling::{
        CronExpression, ScheduleState, ScheduleStatus, next_after, next_after_with_offset,
        validate_expression,
    };
    pub use crate::simulation::{
        AssetPin, CaseResult, SIMULATION_SUITE_API_VERSION, SUITE_API_VERSION,
        SimulationCaseResultV2, SimulationCaseV2, SimulationErrorV2, SimulationSuiteResultV2,
        SimulationSuiteV2, SuiteResult, WorkflowPin, failed_case, matches_expected, run_suite,
        suite_json,
    };
    pub use crate::sinks::{
        Binding, SINK_EVENT_EXECUTION_SUMMARY, SINK_EVENT_NODE_COMPLETED, SINK_EVENT_NODE_FAILED,
        SinkConnector, SinkPayloadOptions, all_sink_connectors, is_retryable_delivery_status,
        is_sink_connector_kind, is_supported_sink_event_type, matches, normalize_string_slice,
        payload, supported_sink_event_types,
    };
    pub use crate::telemetry::{
        Metrics, QueueTiming, TraceContext, TraceError, TraceParent, decision, facts, metrics,
        trace,
    };
    pub use crate::transition::ExecutionState as RuntimeExecutionState;
    pub use crate::transition::{Command, CompletionCommand, ExecutionState, reduce};
    pub use crate::wire::{negotiate, pick};
    pub use crate::worker::{
        BatchingModel, BatchingModelOptions, BatchingModelOutcome, FixtureConsumer,
        Options as WorkerOptions, Orchestrator, ShutdownOutcome, TerminalCallback, WorkerHandle,
        WorkerLifecycle, WorkerResources, fixture_job,
    };
    pub use crate::workflow_circuit_breaker::InMemoryWorkflowCircuitBreakerStore;
    pub use crate::workflow_registry::DurableWorkflowRegistry;
}

#[cfg(test)]
mod facade_tests {
    use crate::domain::context::DurableRng;
    use crate::domain::workflow::{DocumentHash, WorkflowDocument};

    #[test]
    fn runtime_exposes_typed_owner_apis() {
        let document = WorkflowDocument::default();
        assert!(DocumentHash::definition_hash(&document).is_ok());
        assert_eq!(
            DurableRng::derive_node_seed(1, "node", 1),
            DurableRng::derive_node_seed(1, "node", 1)
        );
    }
}

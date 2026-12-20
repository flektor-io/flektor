#![allow(clippy::duplicate_mod, clippy::module_inception)]
#![deny(clippy::disallowed_methods)]
#![deny(clippy::disallowed_types)]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, warn(missing_docs))]

extern crate self as flektor_sdk;

#[allow(unused_imports)]
use crate::expression_engine::*;
// Keep contract modules scoped under the SDK facade while `flektor-contracts` remains their owner.
#[cfg(any(feature = "runtime", feature = "protocol"))]
#[allow(dead_code, unused_imports)]
pub(crate) mod domain_model {
    pub use crate::contracts::domain;
    pub use crate::contracts::domain::{
        context, deployment, entity, error, extension, node, runtime, state, utils, workflow,
    };
}
#[allow(dead_code, unused_imports)]
pub(crate) use flektor_core::expressions as expression_engine;

#[cfg(any(feature = "runtime", feature = "protocol"))]
/// Runtime adapters accepted by the local managed Host.
pub mod adapters;
#[allow(dead_code, unused_imports)]
pub(crate) use flektor_contracts as contracts;
#[allow(dead_code, unused_imports)]
pub(crate) use flektor_core::application;
#[cfg(feature = "kernel")]
#[cfg_attr(docsrs, doc(cfg(feature = "kernel")))]
/// Host-free workflow interpretation APIs under the opt-in `kernel` feature.
pub use flektor_core::kernel;
#[cfg(feature = "kernel-bindings")]
pub use flektor_core::kernel::wasm_binding as kernel_wasm_binding;
#[cfg(any(feature = "runtime", feature = "protocol", feature = "host"))]
#[allow(dead_code, unused_imports)]
pub(crate) use flektor_host as hosting;
#[cfg(feature = "runtime")]
#[cfg(feature = "testing")]
mod replay_check;
#[cfg(any(feature = "runtime", feature = "protocol"))]
#[allow(dead_code, unused_imports)]
pub(crate) use flektor_runtime as core_runtime;
#[cfg(any(feature = "runtime", feature = "protocol"))]
pub(crate) mod domain {
    pub use crate::domain_model::domain::{
        context, deployment, error, runtime, state, utils, workflow,
    };

    #[allow(dead_code, unused_imports)]
    pub(crate) mod expressions {
        pub use crate::expression_engine::*;
    }
}
#[allow(dead_code, unused_imports)]
pub(crate) use flektor_core::engine_api;
/// Expression planning, validation, and evaluation APIs.
pub mod expressions {
    pub use crate::application::domain_expressions::{
        BatchControlExpressionValidation, CancelOnExpressionValidation,
        FlowControlExpressionValidation, InvocationTriggerExpressionValidation,
        NodeTemplateExpressionExpansion, ValueExpressionEvaluation, WorkflowConstResolution,
        WorkflowTemplateExpansion,
    };
    #[cfg(any(feature = "runtime", feature = "protocol"))]
    pub use crate::core_runtime::flow_control_expressions::FlowControlKeyEvaluation;
    #[cfg(any(feature = "runtime", feature = "protocol"))]
    pub use crate::core_runtime::trigger_expressions::{
        BatchControlEvaluation, DeferIdempotencyEvaluation, InvocationTriggerEvaluation,
    };
    pub use crate::expression_engine::*;
}
#[cfg(feature = "plugin-host")]
#[allow(unused_imports)]
pub(crate) use flektor_host::plugin_host;
#[cfg(feature = "plugin-manager")]
#[allow(unused_imports)]
pub(crate) use flektor_host::plugin_manager;
#[cfg(feature = "plugin-host")]
#[allow(unused_imports)]
pub(crate) use flektor_host::plugin_runtime;
#[cfg(feature = "protocol")]
#[allow(unused_imports)]
pub(crate) use flektor_host::protocol_impl;
pub(crate) use flektor_plugin_sdk::json_schema;

pub mod authoring;
mod authoring_semantic;
/// Client APIs for starting and observing workflow executions.
#[cfg(feature = "protocol")]
pub mod client;
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub mod worker;
/// Versioned, transport-neutral business-audit contracts and opt-in providers.
#[cfg(feature = "runtime")]
pub mod audit {
    pub use crate::adapters::audit::InMemoryAuditStore;
    pub use flektor_contracts::ports::{
        AUDIT_APPEND_CAPABILITY, AUDIT_ATTRIBUTES_MAX_DEPTH, AUDIT_ATTRIBUTES_MAX_FIELDS,
        AUDIT_DEFAULT_PAGE_SIZE, AUDIT_EVENT_MAX_BYTES, AUDIT_MAX_PAGE_SIZE,
        AUDIT_QUERY_CAPABILITY, AuditActor, AuditAppendContext, AuditAttributesSchema,
        AuditCursorSigner, AuditDurability, AuditError, AuditEvent, AuditEventInput,
        AuditEventPage, AuditExecutionRef, AuditQuery, AuditQueryFilter,
        AuditReadAuthorizationPort, AuditReceipt, AuditResource, AuditStorePort,
    };
}
/// Host-owned stateless execution audit contracts and local adapters.
#[cfg(feature = "runtime")]
pub mod execution_audit {
    pub use crate::adapters::execution_audit::{InMemoryExecutionAudit, StdoutExecutionAudit};
    pub use flektor_contracts::ports::{
        EXECUTION_AUDIT_PORT_NAME, ExecutionAuditBegin, ExecutionAuditCompletion,
        ExecutionAuditConnectorKey, ExecutionAuditError, ExecutionAuditIdentity,
        ExecutionAuditPort, ExecutionAuditReceipt,
    };
}
pub use flektor_contracts::domain::workflow::WorkflowRef;
#[cfg(feature = "code")]
#[cfg_attr(docsrs, doc(cfg(feature = "code")))]
pub use flektor_host::code;
#[cfg(feature = "code")]
#[allow(unused_imports)]
pub(crate) use flektor_host::code::{host as code_host, runtime as code_runtime, shared_core};
#[cfg(all(feature = "code", feature = "protocol"))]
mod code_registration;
mod explain;
#[cfg(any(feature = "runtime", feature = "protocol"))]
pub mod host;
#[cfg(feature = "runtime")]
mod operator;
#[cfg(any(feature = "runtime", feature = "protocol"))]
pub mod runtime;
#[cfg(all(test, feature = "testing"))]
mod runtime_conformance_tests;
#[cfg(feature = "testing")]
mod test_session;
#[cfg(feature = "testing")]
mod testing_adapters;

#[cfg(feature = "protocol")]
pub use authoring::AuthoringProfileBuildOptions;
pub use authoring::{
    AuthoringEgressProfile, AuthoringMessagingProfile, AuthoringProfile,
    AuthoringProfileBuildError, AuthoringProfileBuilder, AuthoringProfileLimits,
    AuthoringValidationOptions, BuiltInFamily, CompactionSummary, Condition, CustomMetric,
    CustomMetricKind, DeferExpression, DeferRunOn, DeferSpec, DeferTarget, Diagnostic,
    DiagnosticOrigin, Dimension, EdgeErrorFilter, EntityCommandBindingBuilder,
    EntityDefinitionBuilder, EntityTargetBuilder, MetricsPolicy, NodeBuilder, NodeHandle,
    NodeMetricsPolicy, OpenDimension, Report, SourceBindingBuilder, Span, StatusKind, Trace,
    ValidationLevel, Workflow, WorkflowBuilder, all, any,
};
#[cfg(feature = "protocol")]
pub use client::Flektor;
#[cfg(all(feature = "protocol", feature = "egress"))]
#[cfg_attr(docsrs, doc(cfg(all(feature = "protocol", feature = "egress"))))]
pub use client::TenantEgressPolicySnapshot;
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use client::{
    Activations, ApplyBatchRequest, BatchAction, BatchCommandReceipt, BatchControlAction,
    BatchControlRequest, BatchItem, BatchItemOutcome, BatchOperations, BatchPage, BatchPreview,
    BatchReceipt, BatchSelector, BatchState, BatchTimeRange, BatchWarning, ControlAction,
    ControlReceipt, ControlRequest, DeploymentBuildPage, Diagnostics, Events,
    ExecutionDefinitionPin, ExecutionEventOptions, ExecutionHandle, ExecutionPage,
    ExecutionProfilePin, ExecutionResult, ExecutionSnapshot, ExecutionStatus, ExecutionSummary,
    Executions, FlektorError, FlektorTransportError, GetBatchRequest, HostAdmission,
    HostClusterStatus, HostConfigStatus, HostDrainOutcomeStatus, HostLifecycle,
    HostMembershipStatus, HostPackageStatus, HostPackageUsage, HostPanicStrategy,
    HostPluginPackageIdentity, HostPluginPackageStatus, HostPluginState, HostProfileIdentity,
    HostReadinessStatus, HostRegistryStatus, HostRetainedPayloadStatus, HostScheduleStatus,
    HostStatus, HostStatusObservation, HostStatusWithCluster, HostStatusWithExecutionAudit,
    HostStatusWithRuntimeSafety, HostWorkerStatus, HostWorkflowTag, HostWorkflowUsage,
    HumanPrincipal, MembershipState, MessageOptions, MigrationActivationSummary,
    MigrationApplyOptions, MigrationBlocker, MigrationPlan, MigrationPlanStep, MigrationReceipt,
    MigrationVersionDigest, MigrationWaitSummary, Migrations, NodeTestHandle, NodeTestOptions,
    NodeTestResult, PackageState, PendingGateReceipt, PendingStatus, Plugins, PreviewBatchRequest,
    QueryConsistency, QueryOptions, QueryResult, ReplayExport, ResponseLimits,
    RuntimeProfileSelector, ScheduleOccurrenceOutcome, ScheduleOccurrenceResult,
    ScheduleOccurrenceSkipCode, ScheduleOccurrenceSkipReason, ScheduleOccurrencesReceipt,
    SchedulePage, ScheduleRecord, ScheduleStatus, ScheduleWriteReceipt, Schedules, Scope,
    ScopedFlektor, SdkExecutionRef, SignalReceipt, StartOptions, TenantOperatorAllowSet,
    TenantOperatorGrant, TimelinePage, UpdateReceipt, UpdateResult, UpdateState, WorkerPage,
    WorkerSummary, WorkflowRegistration, WorkflowRegistrationRequest, WorkflowRegistrationSource,
    WorkflowTarget, Workflows,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use client::{
    AuditOptions, CacheOptions, HostOptions, HostOptionsBuilder, LimitOptions, ListenerOptions,
    NodeCachePolicyMode, PluginOptions, SecurityOptions, StorageOptions,
};
#[cfg(feature = "runtime")]
#[cfg_attr(docsrs, doc(cfg(feature = "runtime")))]
pub use client::{FlektorBuilder, Isolation, SessionTransport};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use client::{FlektorConnection, FlektorConnectionError, FlektorConnectionTokenProvider};
pub use explain::{Explain, ExplainLevel, ExplainNode, explain};
pub use flektor_contracts::domain::context::{
    DefinitionHash, EntityAccess, EntityKey, EntityRef, ExecutionId, ExecutionRef, InvocationId,
    InvocationTarget, NodeContext, NodeId, ProductScope, RunId, TransitionId,
};
pub use flektor_contracts::domain::entity::{
    EntityDefinition, EntityDefinitionError, EntityHandlerDefinition, EntityHandlerKind,
    EntityRegistration, EntityRegistryError, EntityRegistryRecord, EntityRegistryState,
};
pub use flektor_contracts::domain::error::{VirtualQueueError, VirtualQueueTransitionReason};
pub use flektor_contracts::domain::node::RetryPolicy;
pub use flektor_contracts::domain::state::{
    FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionCatalogDigest, FeatureDecisionError,
    FeatureDecisionSnapshot, FeatureDecisionType, ResolvedFeatureDecision, SemanticDecisionCatalog,
};
pub use flektor_contracts::domain::utils::Version;
pub use flektor_contracts::domain::workflow::{
    DefinitionProvenance, SourceBinding, SourceBindingTarget, ValueExpression,
    WorkflowCircuitBreakerFailurePolicy, WorkflowCircuitBreakerOpenPolicy,
    WorkflowCircuitBreakerPolicy, WorkflowCircuitBreakerRecoveryPolicy,
    WorkflowCircuitBreakerState, WorkflowCircuitBreakerStoreErrorPolicy, WorkflowPolicies,
};
pub use flektor_contracts::entity::{CommandReceipt, CommandStatus};
pub use flektor_contracts::ports::{
    AuthorizedUrl, EgressAuthorizer, EgressError, EgressPolicy, EgressPolicyApplyError,
    EgressPolicyChange, EgressRequest, EgressResolver, OriginRule, PINNED_ADDRESSES_METADATA_KEY,
    PinnedAddresses, PinnedAddressesError, PolicyEgressAuthorizer, RemoteOperatorPort,
    RemoteOperatorRequest, SwappableEgressAuthorizer,
};
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use flektor_contracts::ports::{
    IndexedExecutionSummary as ExecutionVisibilitySummary,
    VisibilityAttributeOperator as ExecutionVisibilityAttributeOperator,
    VisibilityAttributeTerm as ExecutionVisibilityAttributeTerm,
    VisibilityAttributeValue as ExecutionVisibilityAttributeValue,
    VisibilityConsistency as ExecutionVisibilityConsistency,
    VisibilityCount as ExecutionVisibilityCount, VisibilityFilter as ExecutionVisibilityFilter,
    VisibilityOrder as ExecutionVisibilityOrder,
    VisibilityOrderDirection as ExecutionVisibilityOrderDirection,
    VisibilityOrderKey as ExecutionVisibilityOrderKey, VisibilityQuery as ExecutionVisibilityQuery,
    VisibilityQueryError as ExecutionVisibilityQueryError,
    VisibilityQueryPage as ExecutionVisibilityPage,
    VisibilityTimeRange as ExecutionVisibilityTimeRange,
};
pub use flektor_core::application::semantic::{DocumentInclude, IncludeSection};
pub use flektor_core::expressions::ValueExpr;

pub use flektor_contracts::domain::runtime::VersionRange;
#[cfg(feature = "testing")]
#[cfg_attr(docsrs, doc(cfg(feature = "testing")))]
/// Test helpers and in-process adapters for SDK consumers.
pub mod testing {
    pub use crate::core_runtime::local::fault_injection::{
        FaultAction, FaultBarrier, FaultInjectionError, FaultInjector, FaultParkObserver,
        FaultyExecutionStore,
    };
    pub use crate::replay_check::{
        ReplayCheckError, ReplayCheckResult, ReplayCheckTarget, check_replay,
    };
    pub use crate::test_session::{
        Handler, TestClock, TestExecution, TestExecutionResult, TestHandlerDelivery, TestSession,
        TestSessionBuilder, TestWorkflowRegistration, TestkitError,
    };
    pub use flektor_contracts::domain::state::ExecutionView;
    pub use flektor_contracts::domain::workflow::WorkflowStatus;

    /// Shared fixtures used by conformance and integration tests.
    pub mod conformance {
        pub use crate::adapters::conformance::assert_durable_promise_conformance;
        pub use crate::adapters::conformance::assert_state_store_conformance;
        pub use crate::adapters::conformance::audit::assert_audit_store_conformance;
        pub use crate::adapters::conformance::{
            assert_control_receipt_commit_replay_conformance, assert_durable_activation_conformance,
        };
    }

    /// In-memory adapters suitable for isolated tests.
    pub mod adapters {
        pub use crate::testing_adapters::{
            ReferenceActivationAuthority, ReferenceJobQueue, ReferenceStateStore,
        };
    }
}

#[cfg(all(feature = "memory-diagnostics", feature = "protocol"))]
#[allow(dead_code)]
#[doc(hidden)]
pub(crate) mod memory_diagnostics {
    use crate::Flektor;
    use serde_json::Value;

    pub async fn snapshot(session: &Flektor) -> Option<Value> {
        session.memory_structure_snapshot().await
    }
}

/// Connector package and plugin APIs.
pub mod plugins;

/// Common SDK types intended for convenient imports.
pub mod prelude {
    #[cfg(feature = "runtime")]
    pub use crate::runtime::{
        EntityHandlerPort, EntityHandlerResult, EntityInvocationRequest, FlektorRuntime,
        RuntimeConfig,
    };
    #[cfg(feature = "testing")]
    #[cfg_attr(docsrs, doc(cfg(feature = "testing")))]
    pub use crate::testing::{Handler, TestSession};
    pub use crate::{
        Condition, DeferExpression, DeferRunOn, DeferSpec, DeferTarget,
        EntityCommandBindingBuilder, EntityDefinitionBuilder, EntityTargetBuilder, NodeBuilder,
        NodeHandle, Report, SourceBindingBuilder, StatusKind, Workflow, WorkflowBuilder, all, any,
        explain,
    };
    #[cfg(feature = "protocol")]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub use crate::{
        ExecutionResult, Flektor, FlektorError, StartOptions, WorkflowRegistration, WorkflowTarget,
    };
}

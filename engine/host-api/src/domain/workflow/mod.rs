//! Workflow documents, graphs, schemas, artifacts, registration, and terminality.
//!
//! Authoring values become executable definitions through canonicalization,
//! graph and schema validation, artifact digesting, trust verification, and
//! registry binding. These steps are separate because each establishes a
//! different invariant.

mod batch;
mod canonical_document;
mod circuit_breaker;
mod consts;
mod defer;
mod definition;
pub mod document;
mod event_catalog;
pub mod graph;
mod limits;
mod message_handler;
mod migration;
mod policy;
mod program;
mod receipt;
mod reference;
mod registration;
pub mod registry;
mod remote;
pub mod schema;
mod semantics;
mod source;
mod state;
mod status;
mod terminal;
mod tool;
mod trace_policy;
mod trigger;

pub use batch::{BatchAdmission, BatchInput, BatchWindow, CLOSED_BATCH_EVENT, ClosedBatch};
pub use canonical_document::CanonicalWorkflowDocument;
pub use circuit_breaker::{
    WorkflowCircuitAdmissionRecord, WorkflowCircuitBreakerAdmission,
    WorkflowCircuitBreakerFailurePolicy, WorkflowCircuitBreakerMode,
    WorkflowCircuitBreakerOpenPolicy, WorkflowCircuitBreakerPolicy,
    WorkflowCircuitBreakerPolicyError, WorkflowCircuitBreakerRecoveryPolicy,
    WorkflowCircuitBreakerSnapshot, WorkflowCircuitBreakerState,
    WorkflowCircuitBreakerStoreErrorPolicy, WorkflowCircuitBreakerTransition, WorkflowPolicies,
};
pub use consts::{ConstEntry, ResolvedConsts};
pub use defer::{
    DEFAULT_MAX_DEFER_FAN_OUT, DEFER_DEPTH_METADATA_KEY, DEFER_RECEIPTS_STATE_KEY, DeferReceipt,
    DeferReceiptStatus, DeferRunOn, DeferSpec, MAX_DEFER_DEPTH, defer_receipts,
    depth_from_metadata, store_defer_receipts, terminal_context,
};
pub use definition::{
    DEFINITION_ARTIFACT_SCHEMA_VERSION, DefinitionArtifact, DefinitionDigest, DefinitionError,
    DefinitionLifecycle, DefinitionProvenance, DefinitionSignature, DefinitionTrustPolicy,
    DefinitionTrustRootPort, ExecutionBinding, validate_version_tag,
};
pub use document::{
    AllEndpoints, AnyEndpoints, DecisionContract, DocumentHash, Edge, EdgeErrorFilter, EdgeOutcome,
    EdgeSelection, Endpoint, GuardrailSuppression, MAX_EXPRESSION_FUNCTION_ARGS, NodeRef,
    NullComparisonMode, SEMVER, Workflow, WorkflowDocument, WorkflowFunction, WorkflowGuardrails,
    desugar,
};
pub use event_catalog::{
    EVENT_CATALOG_DIGEST_PREFIX, EVENT_CATALOG_SCHEMA_VERSION, EventCatalog, EventCatalogError,
    EventCatalogSnapshot, EventDefinition, EventSchema, EventSchemaChange,
    EventSchemaChangeClassification, MAX_EVENT_DEFINITIONS,
};
pub use limits::{
    DEFAULT_BACKLOG_PAUSE_ADMISSION_AFTER_MS, DEFAULT_BACKLOG_WARN_AFTER_MS, DEFAULT_MAX_TIMER_MS,
    DepthError, LimitConfigError, LimitMode, LimitSet, MAX_TIMER_MS, Measured,
};
pub use message_handler::{
    MAX_MESSAGE_HANDLERS, MessageHandlerContext, MessageHandlerDefinition, MessageHandlerKind,
    MessageHandlerUpdate,
};
pub use migration::{
    MAX_MIGRATION_INPUT_BYTES, MAX_MIGRATION_MAP_BYTES, MAX_MIGRATION_MAP_ENTRIES,
    MAX_MIGRATION_PLAN_BYTES, MIGRATION_MAP_FORMAT, MigrationActivationSummary, MigrationBlocker,
    MigrationDataDefault, MigrationDataMapping, MigrationEvent, MigrationMap, MigrationMapError,
    MigrationNodeMapping, MigrationPlan, MigrationPlanClass, MigrationPlanStatus,
    MigrationPlanStep, MigrationPlanningError, MigrationReceipt, MigrationVersionDigest,
    MigrationWaitSummary,
};
pub use policy::CompletionPolicy;
pub use program::{ExecutionProgramRef, WorkflowProgram};
pub use receipt::{ReceiptOutcome, WorkflowReceipt};
pub use reference::WorkflowRef;
pub use registration::WorkflowRegistration;
pub use registry::{
    MAX_WORKFLOW_TAG_HISTORY, MAX_WORKFLOW_VERSION_PAGE_SIZE, RegistrationDecision,
    RegistryMutationContext, RegistryState, TagHistoryEntry, TagUpdate, VersionDisableUpdate,
    VersionSelector, VersionStatus, WORKFLOW_REGISTRY_SCHEMA_VERSION, WorkflowRegistryError,
    WorkflowRegistryPort, WorkflowRegistryRecord, WorkflowRegistryRecordError, WorkflowTagMutation,
    WorkflowVersionMutation, WorkflowVersionPage, WorkflowVersionSummary, WorkflowVersionsQuery,
};
pub use remote::{
    RemoteCacheMode, RemoteCanonicalizer, RemoteReference, RemoteReferenceType,
    RemoteResolutionClock, RemoteResolutionContext, RemoteResolutionPolicy, RemoteResolveError,
    RemoteResolverCache, RemoteResolverPort, RemoteRetryPolicy, ResolvedRemote,
};
pub use schema::{SchemaLimits, SchemaMode, SchemaValidator, SchemaViolation};
pub use semantics::Semantics;
pub use source::{
    SOURCE_BINDING_SCHEMA_VERSION, SourceBinding, SourceBindingRecord, SourceBindingRecordError,
    SourceBindingRef, SourceBindingStatus, SourceBindingTarget,
};
pub use state::WorkflowState;
pub use status::{
    AttemptStatus, CompositionMode, EventKind, NodeStatus, ObserveFilter, ObserveFilterError,
    SkipReason, SuspensionCause, WorkflowStatus,
};
pub use terminal::{
    HttpTerminalOutput, OutputSource, TASK_TYPE_END, TerminalOutputKind, UnreachableReason,
    UnreachableResponseNodeError, WorkflowTerminalResult,
};
pub use tool::{ToolPin, ToolPinParseError};
pub use trace_policy::{
    MAX_TRACE_CAPTURE_PATH_DEPTH, MAX_TRACE_CAPTURE_PATHS, NodeTracePolicy, TraceCaptureSelection,
    TraceValuePolicy, WorkflowTraceCapture, WorkflowTracePolicy,
};
pub use trigger::{
    BatchControl, CancelPrevious, InvocationTrigger, TriggerAdmissionOutcome,
    TriggerAdmissionReceipt, TriggerAdmissionState, TriggerInvocation, TriggerSource,
    ValueExpression,
};

#[cfg(test)]
pub(crate) use crate::domain::context::{InvocationTarget, ProductScope, Scope};
#[cfg(test)]
pub(crate) use crate::domain::error::CoreError;
#[cfg(test)]
pub(crate) use crate::domain::node::{
    NodeDefinition, NodeExecutionState, Operation, PromiseCombinator, PromiseRef, ReadinessFormula,
    Subscriptions, SuspendRequest,
};
#[cfg(test)]
pub(crate) use crate::domain::state::NodeState;
#[cfg(test)]
pub(crate) use crate::domain::utils::JsonMap;
#[cfg(test)]
pub(crate) use crate::domain::utils::{
    DEFAULT_TRACE_CAPTURE_BYTES, MAX_ARRAY_ITEMS, MAX_DEPTH, MAX_DOCUMENT_BYTES, MAX_EDGES,
    MAX_NODES, Version,
};
#[cfg(test)]
pub(crate) use chrono::{DateTime, Utc};
#[cfg(test)]
pub(crate) use graph::{
    COMPATIBILITY_BREAKING, COMPATIBILITY_COMPATIBLE, COMPATIBILITY_RISKY, ComparisonOptions,
    ConnectionRequest, ConnectionResult, DefinitionDiff, DefinitionDiffError, DefinitionPatch,
    DiffChange, DiffEdge, Direction, EdgeKind, ExportOptions, GraphProjection, HandleDirection,
    LayoutError, LayoutNode, LayoutPartition, NodeMeta, ROOT_NODE, ReadinessGraph, SCHEMA_VERSION,
};
#[cfg(test)]
pub(crate) use limits::{
    DEFAULT_TERMINAL_EXECUTION_RETENTION_COUNT, DEFAULT_TERMINAL_EXECUTION_RETENTION_MS,
};
#[cfg(test)]
pub(crate) use serde_json::Value;
#[cfg(test)]
pub(crate) use std::collections::{BTreeMap, BTreeSet, HashMap};
#[cfg(test)]
pub(crate) use std::fmt::Write;

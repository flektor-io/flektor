//! Durable state models, snapshots, deltas, promises, tasks, and incidents.
//!
//! State transitions in this module are explicit and replayable. Revision
//! checks, fencing, canonical ordering, idempotent receipts, and bounded
//! payloads protect the persistence and recovery contracts.

mod delta;
mod feature_decision;
mod human_task;
mod incident;
pub mod keys;
mod kv;
mod pending_gate;
mod pins;
mod promise;
mod saga;
mod snapshot;
mod trace;

pub use delta::DeltaOperation;
pub use feature_decision::{
    FEATURE_DECISION_CAPABILITY, FEATURE_DECISION_CATALOG_DIGEST,
    FEATURE_DECISION_CATALOG_SCHEMA_VERSION, FEATURE_DECISION_EMPTY_CONTEXT_FINGERPRINT,
    FEATURE_DECISION_MAX_COUNT, FEATURE_DECISION_MAX_DEPTH, FEATURE_DECISION_MAX_ITEMS,
    FEATURE_DECISION_MAX_KEY_BYTES, FEATURE_DECISION_MAX_OBJECT_BYTES,
    FEATURE_DECISION_MAX_PROVIDER_BYTES, FEATURE_DECISION_MAX_REASON_BYTES,
    FEATURE_DECISION_MAX_SAFE_INTEGER, FEATURE_DECISION_MAX_SNAPSHOT_BYTES,
    FEATURE_DECISION_MAX_SOURCE_REVISION_BYTES, FEATURE_DECISION_MAX_VARIANT_BYTES,
    FEATURE_DECISION_SCHEMA_VERSION, FeatureDecisionCatalogDigest, FeatureDecisionError,
    FeatureDecisionSnapshot, FeatureDecisionType, ResolvedFeatureDecision, SemanticDecisionCatalog,
};
pub use human_task::{
    CancelPolicy, DEFAULT_MAX_HUMAN_TASKS, ExpirePolicy, HUMAN_TASK_SCHEMA_VERSION, HeldResultRef,
    HumanScalarType, HumanTaskCompletion, HumanTaskMode, HumanTaskReceipt, HumanTaskRef,
    HumanTaskSpec, HumanTaskState, HumanTaskStep, HumanTaskView, HumanTasks, MAX_FORM_FIELDS,
    MAX_TASK_ID_BYTES, PrincipalRef, PrincipalSelector, RejectPolicy, ReminderPolicy, ScalarField,
};
pub use incident::{
    Incident, IncidentState, IncidentType, derive_from_timeline, reconcile as reconcile_incidents,
};

pub use kv::state_entries_serde;

pub use keys::{
    ExecutionStateFields, NodeStatesExt, STATE_ARTIFACT_PROVENANCE, STATE_BUDGET_CANCELLED_AT,
    STATE_CLAIMS, STATE_EXTENSIONS, STATE_HISTORY_LIMIT_WARNING, STATE_LIFECYCLE_FAILED_NODE,
    STATE_LIFECYCLE_OUTCOME_STATUS, STATE_LIFECYCLE_TERMINAL_ERROR,
    STATE_LIFECYCLE_TERMINAL_STATUS, STATE_OUTPUTS, STATE_PENDING_GATE,
    STATE_PENDING_GATE_COMMANDS, STATE_PROMISES, STATE_SAGA, STATE_STATUSES, STATE_SUBSCRIPTIONS,
    StateMapExt,
};
pub use kv::{
    HydratedState, NamespaceStateScope, ScopedStateKey, StateCommit, StateDiff, StateEntry,
    StateFetchRequest, StateHydration, StateKey, StateKeyPage, StateLookup, StateMutation,
    StateNamespace, StateOperation, StateScope, StateScopeSelector, StateTouched,
    WorkflowStateScope,
};
pub use pending_gate::{
    MAX_PENDING_GATE_ID_BYTES, MAX_PENDING_GATE_REASON_BYTES, PendingGate, PendingGateScope,
    PendingGateState,
};
pub use pins::{ASSET_MAX_ID_BYTES, AssetRef};
pub use promise::{
    CombinatorOutcome, CombinatorValue, DEFAULT_MAX_PROMISES, DurablePromise,
    PROMISE_SCHEMA_VERSION, PromiseComposition, PromiseReceipt, PromiseState, PromiseToken,
    PromiseView, Promises, SettleOutcome, SettledPromise, Waiter,
};
pub use saga::{CompensationStep, SagaOp, SagaStack, StepState};
pub use snapshot::{
    ArchiveRetentionConfig, AttemptRecord, CapabilityPin, CompactionBlocker, ControlFailure,
    ControlStepPhase, ControlWake, CopyOnWrite, DEFAULT_ARCHIVE_CHUNK_BYTES,
    DEFAULT_ARCHIVE_EXPORTS_PER_SCOPE_PER_MINUTE, DEFAULT_ARCHIVE_MAX_BYTES,
    DEFAULT_ARCHIVE_MAX_CONCURRENT, DEFAULT_ARCHIVE_MAX_CONCURRENT_PER_SCOPE,
    DEFAULT_CONNECTOR_IDEMPOTENCY_RETENTION_S, DEFAULT_PUBLICATION_TERMINAL_RETENTION_S,
    ErrorAttribution, ErrorEvent, ExecutionControl, ExecutionHeader, ExecutionPins, ExecutionView,
    ExpressionFunctionMemoEntry, ExtensionWakePayload, FencingToken, Job, JobKind, JobNodeRef,
    LostCapability, MAX_ARCHIVE_CHUNK_BYTES, NORMALIZED_SCHEMA_VERSION, NodeCacheReason,
    NodeCacheRecord, NodeCacheResult, NodeClaim, NodeProvenance, NodeState, OperatorPin,
    OperatorPinCompatibility, OperatorPinOrigin, PackagePin, PinDigestChange, PinProvenance,
    ProviderPin, RepeatState, RetentionConfigError, RetentionMarks, RetentionPolicy,
    RootCauseError, RunInput, RunResult, SafePoint, SagaState, ScopeRetentionPolicy,
    StreamDelivery, StreamPartitionCheckpoint, StreamRunPhase, StreamRunState, StreamWindowState,
    StreamWindowStatus, TIMELINE_BOUNDARY_VERSION, Timeline, TimelineBoundary, TimelineEntry,
    TryCompensationState, TryRunState, TryStepState, TryStepStatus, WaitState, WakePayload,
    root_cause_chain,
};
pub use trace::{EdgeTraversal, ExecutionTrace, NodeAttemptTrace, NodeTrace};

#[cfg(test)]
pub(crate) use crate::domain::context::{DurableRng, EntityRef, ExecutionContext, ExecutionRef};
#[cfg(test)]
pub(crate) use crate::domain::error::{
    CoreError, ErrorCode, ErrorPhase, FailureBehavior, NodeFailure,
};
#[cfg(test)]
pub(crate) use crate::domain::node::{
    CombinatorLeaf, CombinatorLimits, NodeDefinition, Operation, PromiseCombinator, PromiseRef,
    Subscriptions,
};
#[cfg(test)]
pub(crate) use crate::domain::runtime::{
    NegotiatedProtocol, PinnedProtocol, ResumePolicy, VersionRange,
};
#[cfg(test)]
pub(crate) use crate::domain::utils::{EVENT_SCHEMA_VERSION, JsonMap, MAX_DEPTH};
#[cfg(test)]
pub(crate) use crate::domain::workflow::{
    CompositionMode, EventKind, LimitMode, LimitSet, NodeStatus, Semantics, SkipReason,
    SuspensionCause, WorkflowStatus,
};
#[cfg(test)]
pub(crate) use chrono::{DateTime, Utc};
#[cfg(test)]
pub(crate) use serde_json::Value;
#[cfg(test)]
pub(crate) use std::collections::{BTreeMap, BTreeSet, HashMap};
#[cfg(test)]
pub(crate) use std::time::Duration;

//! Volatile stores, clocks, and registries for SDK tests and stateless protocol Hosts.
//!
//! Protocol-enabled SDK builds use these stores for the managed stateless Host. Test-only
//! instrumentation remains gated behind the test configuration or `testing` feature.
//! Mutex-backed collections do not invoke user code while locked, so a panic does not expose a
//! partial mutation and their guards recover poisoned state for subsequent test operations.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;

use crate::contracts::ports::{
    BatchCommitResult, BlobInput, BlobRef, BlobStorePort, CatalogEntry, ControlReceiptClaim,
    ControlReceiptClaimOutcome, ControlReceiptClaimRequest, ControlReceiptIdentity,
    ControlReceiptRecord, DurablePromisePort, Effects, Error, EventDelivery, EventDeliveryStatus,
    EventIngressPlan, EventIngressRequest, EventIngressWake, EventPort, EventWaitRequest,
    ExecutionClaimsAndGatesStore, ExecutionControlReceiptStore, ExecutionEvent,
    ExecutionEventIngressStore, ExecutionEventPage, ExecutionFlowControlStore,
    ExecutionJournalStore, ExecutionMessageUpdateStore, ExecutionRetentionStore,
    ExecutionWorkflowRegistryStore, FlowControlReleaseStats, HumanTaskPort, InvocationOutcome,
    InvocationReceipt, JobConsumer, JobControl, JobDelivery, JobQueue, LockAcquireRequest,
    LockAcquireResult, LockPort, NodeClaimRelease, NodeClaimRenewal, NodeClaimRequest, NodeFactory,
    NodeOperator, NodeRuntime, NormalizedTransition, OperatorDescriptor, OperatorRegistration,
    OperatorRegistry, OrganizationRegistrationRemoval, PendingGateHoldRequest, PendingGateReceipt,
    PendingGateReleaseRequest, PersistenceCapabilities, PurgeReport, PurgeScope, Registry,
    ReleaseFlowControl, RestartLink, RetainedObligation, RetainedPayloadUsage, ScheduleRequest,
    SchedulerAdapter, StartRequest, StateStorePort, SuccessfulExecutionRef, TransitionCommit,
    TransitionDelta,
};
use crate::domain::context::{
    Clock, DefinitionHash, ExecutionRef, InvocationId, NodeContext, TransitionId,
};
use crate::domain::entity::{EntityRegistryRecord, EntityRegistryState};
use crate::domain::error::CoreError;
use crate::domain::node::{
    EventSubscription, NodeDefinition, Operation, Output, PromiseCombinator, PromiseRef,
    ResolvedInput, RunOutcome, SubscriptionKind, WakeReason,
};
use crate::domain::runtime::RequestFingerprint;
use crate::domain::state::{
    DurablePromise, ErrorEvent, ExecutionView, FencingToken, HumanTaskCompletion, HumanTaskReceipt,
    HumanTaskRef, HumanTaskSpec, HumanTaskView, HydratedState, Job, JobKind, JobNodeRef,
    NORMALIZED_SCHEMA_VERSION, NodeClaim, PendingGate, PromiseComposition, PromiseReceipt,
    PromiseToken, PromiseView, RetentionMarks, STATE_CLAIMS, STATE_PENDING_GATE,
    STATE_PENDING_GATE_COMMANDS, SafePoint, StateCommit, StateEntry, StateHydration, StateKey,
    StateKeyPage, StateKeys, StateLookup, StateMutation, StateNamespace, StateOperation,
    StateScope, StateTouched, TimelineBoundary, TimelineEntry, WakePayload,
};
#[cfg(any(test, feature = "testing"))]
use crate::domain::utils::EVENT_SCHEMA_VERSION;
use crate::domain::utils::JsonMap;
use crate::domain::utils::{Component, Version};
use crate::domain::workflow::{
    EventKind, NodeStatus, RegistryState, SourceBindingRecord, SourceBindingRef,
    SourceBindingStatus, TagHistoryEntry, TagUpdate, VersionDisableUpdate, VersionSelector,
    WorkflowRegistryRecord, WorkflowStatus, WorkflowTagMutation, WorkflowVersionMutation,
    WorkflowVersionPage, WorkflowVersionsQuery,
};
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use serde::{Deserialize, Serialize};

const MAX_CONTROL_RECEIPT_RECORDS: usize = 4096;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

pub use crate::clock::SystemClock;

mod blob_store;
mod cache;
mod clock;
mod event_bus;
mod execution;
mod human_tasks;
mod job_queue;
mod locks;
mod node;
mod promise;
mod registry;
mod retained_payload;
mod scheduler;
mod state;

pub use blob_store::VolatileBlobStore;
pub use cache::VolatileCache;
pub use clock::VolatileClock;
pub use event_bus::VolatileEventBus;
pub use execution::VolatileExecutionStore;
pub use human_tasks::VolatileHumanTaskStore;
pub use job_queue::VolatileJobQueue;
pub use locks::VolatileLockPort;
pub use promise::VolatilePromiseStore;
pub use registry::VolatileRegistry;
pub use scheduler::VolatileScheduler;
pub use state::VolatileStateStore;

#[cfg(test)]
mod tests;

//! Durable engine coordination for workflow execution.
//!
//! Engine components compose application planning with persistence, queues,
//! lifecycle management, and control transitions while preserving replay and
//! fencing guarantees.

mod boxed;
mod chain;
mod claims;
mod commit;
mod completion;
mod control;
mod core;
mod defer;
mod events;
mod execution;
mod flow_control;
mod lanes;
mod lifecycle;
mod membership;
mod node_records;
mod options;
mod redaction;
mod sharded_map;
mod suspension;
pub(crate) mod transition;
mod wiring;

pub use membership::EngineClusterMembershipStatus;
pub use options::EngineIdentityOptions;

pub(crate) use std::collections::{BTreeMap, BTreeSet, HashMap};
pub(crate) use std::future::Future;
pub(crate) use std::sync::{Arc, OnceLock};
pub(crate) use std::time::Duration;

pub(crate) use chrono::{DateTime, Utc};
pub(crate) use serde_json::{Value, json};
pub(crate) use sha2::{Digest, Sha256};

pub(crate) use crate::application::plan as planner;
pub(crate) use crate::contracts::ports::ArtifactOwner;
pub(crate) use crate::contracts::ports::InvocationOutcome;
pub(crate) use crate::contracts::ports::ReleaseFlowControl;
pub(crate) use crate::contracts::ports::{Effects, NodeClaimRequest, TransitionDelta};
pub(crate) use crate::contracts::ports::{EventWaitRequest, RuntimeEvent, ScheduleRequest};
pub(crate) use crate::domain::context::ExecutionRef;
pub(crate) use crate::domain::context::NodeContext;
pub(crate) use crate::domain::error::CoreError;
pub(crate) use crate::domain::node::WakeReason;
pub(crate) use crate::domain::node::{EventSubscription, SubscriptionKind, SubscriptionState};
pub(crate) use crate::domain::node::{HookMoment, NodeDefinition, RunOutcome, SuspendRequest};
pub(crate) use crate::domain::runtime::IdempotencyKey;
pub(crate) use crate::domain::runtime::{Idempotency, RequestFingerprint};
pub(crate) use crate::domain::state::{
    ExecutionView, Job, JobKind, NORMALIZED_SCHEMA_VERSION, NodeState, TimelineEntry, WakePayload,
};
pub(crate) use crate::domain::state::{NodeStatesExt, StateMapExt};
pub(crate) use crate::domain::state::{
    STATE_CLAIMS, STATE_SAGA, STATE_STATUSES, STATE_SUBSCRIPTIONS,
};
pub(crate) use crate::domain::utils::ENGINE_SEMANTICS_VERSION;
pub(crate) use crate::domain::utils::JsonMap;
pub(crate) use crate::domain::utils::JsonOps;
pub(crate) use crate::domain::workflow::WorkflowDocument;
pub(crate) use crate::domain::workflow::{DefinitionDigest, ExecutionBinding, LimitSet};
pub(crate) use crate::domain::workflow::{EventKind, NodeStatus, WorkflowStatus};
pub(crate) use crate::execute as node_exec;
pub(crate) use crate::kernel::driver::{Txn, TxnMutation, TxnOutcome, WriteMode};
pub(crate) use crate::kernel::saga;
pub(crate) use crate::policy::redaction::redact_for_persistence;
pub(crate) use commit::configure_cas_retry_policy;
#[cfg(test)]
pub(crate) use commit::{CasRetryPolicy, cas_retry_policy};
pub use control::stream::{stream_credits, validate_window_sequence};
pub(crate) use execution::lifecycle_outcome_value;
pub(crate) use options::{Options, StartOptions};
#[cfg(any(feature = "testing", feature = "memory-diagnostics"))]
pub(crate) use redaction::cache_entry_counts;
pub(crate) use wiring::{
    CANCEL_ON_MARKER, CANCEL_ON_MATCH_MARKER, CompiledRedaction, Engine, put_subscriptions,
    redaction_plan_for, schema_mode, subscription_from,
};
pub use wiring::{materialize_output_value, offload_output_value};

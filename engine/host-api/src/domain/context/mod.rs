//! Execution identity, propagation, scopes, profiles, and worker placement.
//!
//! The types in this module carry the deterministic context required to
//! evaluate and schedule a durable workflow. They validate bounded identifiers,
//! tenant scope, capability requirements, and propagation data before values
//! cross an execution boundary.

mod capabilities;
mod entity;
mod execution;
mod execution_ref;
mod executor_slot;
mod identifiers;
mod node;
mod placement;
mod profile;
mod propagation;
mod random;
mod scope;
mod target;

pub const HOST_EXECUTION_AUTHORITY_METADATA_KEY: &str = "__flektor.host.executionAuthority";
pub const MAX_WORKFLOW_CALL_DEPTH: u16 = 64;

pub use capabilities::{ARTIFACT_PROFILE_ID, RuntimeCapability, RuntimeCapabilitySet};
pub use entity::{EntityKey, EntityRef};
pub use execution::{ExecutionContext, NODE_CACHE_METADATA_KEY};
pub use execution_ref::ExecutionRef;
pub use executor_slot::ExecutorSlot;
pub use identifiers::{DefinitionHash, ExecutionId, InvocationId, NodeId, RunId, TransitionId};
pub use node::{Clock, ControlReceiptContext, NodeContext};
pub use placement::{
    Capability, Locality, MAX_CAPABILITY_BYTES, MAX_CAPACITY_CLASS_BYTES,
    MAX_SELECTOR_CAPABILITIES, MAX_SELECTOR_LABELS, MAX_WORKER_CAPABILITIES, MAX_WORKER_ID_BYTES,
    MAX_WORKER_LABELS, MatchResult, NoMatchingWorker, RejectField, SelectorFingerprint,
    WorkerDescriptor, WorkerPage, WorkerSelector, WorkerState,
};
pub use profile::{
    ProfileLevel, ProfileProvenance, ProfileScope, ProfileSelector, ProfileVersionSelector,
    RuntimeProfileBinding, RuntimeProfileRef, SecretVersionSelector, VersionedSecretRef,
};
pub use propagation::{Baggage, HeaderAllowlist, Principal, PrincipalKind};
pub use random::DurableRng;
pub use scope::ProductScope;
pub use target::{EntityAccess, InvocationTarget, Scope, TargetCapabilities};

#[cfg(test)]
pub(crate) use crate::domain::error::CoreError;
#[cfg(test)]
pub(crate) use crate::domain::runtime::IdempotencyKey;
#[cfg(test)]
pub(crate) use crate::domain::utils::Version;
#[cfg(test)]
pub(crate) use chrono::{DateTime, Utc};
#[cfg(test)]
pub(crate) use std::collections::{BTreeMap, BTreeSet};

//! Concrete adapters for Flektor contract ports.
//!
//! This module translates between neutral core contracts and remote bridges,
//! plugins, local facilities, and replay or snapshot formats. Adapters
//! preserve typed errors, identity, limits, cancellation, and port semantics;
//! workflow rules remain owned by domain and runtime.

#[allow(unused_imports)]
pub(crate) use crate::domain::context::ExecutionRef;

#[doc(hidden)]
pub mod plugin;

#[doc(hidden)]
pub mod audit;

pub mod execution_audit;

#[doc(hidden)]
pub mod flow_control;

#[doc(hidden)]
pub mod tenant_operator_authorization;

#[doc(hidden)]
pub mod tenant_egress_policy;

#[doc(hidden)]
pub mod engine_membership;

#[doc(hidden)]
pub mod remote;

#[doc(hidden)]
pub mod replay;

#[doc(hidden)]
pub mod secret_store;

#[doc(hidden)]
pub mod snapshot;

#[doc(hidden)]
pub mod service;

pub mod stream;

pub mod activation;
pub mod queue;
pub mod state;

pub use crate::contracts::ports::{
    ActivationCompletion, ActivationIntent, ActivationOutcome, ActivationReceipt,
    DURABLE_ACTIVATION_CAPABILITIES_V1, DURABLE_ACTIVATION_PORT_NAME,
    DurableActivationCancelRequest, DurableActivationClaimRequest, DurableActivationError,
    DurableActivationLease, DurableActivationPort, DurableActivationRecord,
    DurableActivationReleaseRequest, DurableActivationRenewal, DurableActivationState,
    DurableActivationStatus, EngineMembershipConfig, EngineMembershipPort, ExecutionStore,
    JobConsumer, JobQueue, ResourceLifecycle, SemanticCommitRequest, StateStorePort,
    WorkerActivationReference,
};

#[cfg(test)]
mod test_support;

#[cfg(feature = "testing")]
pub mod conformance;

// The published facade exports a curated subset of the workspace adapters crate.
#[allow(dead_code, unused_imports)]
pub(crate) use flektor_runtime::adapters as implementation;

#[allow(dead_code, unused_imports)]
pub(crate) use implementation::{tenant_egress_policy, tenant_operator_authorization};

pub use implementation::{
    activation, audit, engine_membership, execution_audit, flow_control, plugin, queue, remote,
    replay, secret_store, snapshot, state, stream,
};

/// Public promise-authority contract and the domain types needed by external providers.
pub mod promise {
    pub use flektor_contracts::domain::context::{ExecutionRef, NodeContext, ProductScope};
    pub use flektor_contracts::domain::error::CoreError;
    pub use flektor_contracts::domain::node::{PromiseCombinator, PromiseRef};
    pub use flektor_contracts::domain::state::{
        DurablePromise, ErrorEvent, PromiseComposition, PromiseReceipt, PromiseToken, PromiseView,
    };
    pub use flektor_contracts::ports::{AwakeableTokenDeliveryKey, DurablePromisePort, NodeClaim};
}

#[cfg(feature = "testing")]
#[cfg_attr(docsrs, doc(cfg(feature = "testing")))]
pub use implementation::conformance;

#[allow(dead_code, unused_imports)]
pub(crate) mod service;

pub use implementation::{
    ActivationCompletion, ActivationIntent, ActivationOutcome, ActivationReceipt,
    DURABLE_ACTIVATION_CAPABILITIES_V1, DURABLE_ACTIVATION_PORT_NAME,
    DurableActivationCancelRequest, DurableActivationClaimRequest, DurableActivationError,
    DurableActivationLease, DurableActivationPort, DurableActivationRecord,
    DurableActivationReleaseRequest, DurableActivationRenewal, DurableActivationState,
    DurableActivationStatus, EngineMembershipConfig, EngineMembershipPort, ExecutionStore,
    JobConsumer, JobQueue, ResourceLifecycle, SemanticCommitRequest, StateStorePort,
    WorkerActivationReference,
};

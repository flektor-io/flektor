//! Durable worker activation leases and reconciliation records.
//!
//! These values persist activation ownership, renewals, and semantic commits
//! independently of the worker transport implementation.

use crate::domain::deployment::ROLLOUT_BUCKETS;
use crate::domain::deployment::RolloutDecision;
use crate::domain::utils::Component;
use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use thiserror::Error;

use crate::domain::error::CoreError;
use crate::ports::runtime::ConnectorKey;
use crate::ports::{
    ActivationCompletion, ActivationOutcome, ActivationReceipt, MAX_ACTIVATION_RESULT_BYTES,
    MAX_ACTIVATION_TASK_BYTES, MAX_LEASE_TOKEN_BYTES, WorkerActivationReference,
};

/// Legacy capability name required by the durable worker activation contract.
pub const DURABLE_WORKER_ACTIVATION_CAPABILITY: &str = "durable-worker-activation-v1";
/// Capability name that guarantees deployment pin fencing on activation.
pub const DURABLE_ACTIVATION_DEPLOYMENT_PIN_CAPABILITY: &str =
    "durableActivation.deploymentPinFence.v1";
/// Connector port name for the durable activation authority.
pub const DURABLE_ACTIVATION_PORT_NAME: &str = "durableActivation";

/// Exact v1 operations and guarantees required before the Host admits durable worker work.
///
/// The `durableActivation.*` identifiers are part of the PortBridge handshake. A bridge must
/// advertise each entry verbatim; a newer or similarly named capability does not imply v1.
pub const DURABLE_ACTIVATION_CAPABILITIES_V1: &[&str] = &[
    "durableActivation.enqueue.v1",
    "durableActivation.claimBatch.v1",
    "durableActivation.reconcile.v1",
    "durableActivation.accept.v1",
    "durableActivation.renew.v1",
    "durableActivation.complete.v1",
    "durableActivation.cancel.v1",
    "durableActivation.release.v1",
    "durableActivation.recoverExpired.v1",
    "durableActivation.markSemanticCommitted.v1",
    "durableActivation.purgeTerminal.v1",
    "durableActivation.idempotentIntent.v1",
    "durableActivation.fencedLease.v1",
    "durableActivation.recovery.v1",
    "durableActivation.semanticCommitRetention.v1",
    "durableActivation.durableReopen.v1",
];

/// Returns the exact activation capabilities absent from an adapter declaration.
pub fn missing_durable_activation_capabilities(capabilities: &[String]) -> Vec<&'static str> {
    let available = capabilities
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    DURABLE_ACTIVATION_CAPABILITIES_V1
        .iter()
        .copied()
        .filter(|required| !available.contains(required))
        .collect()
}

/// Runtime connector key for the durable activation authority.
pub struct DurableActivationConnectorKey;

impl ConnectorKey for DurableActivationConnectorKey {
    type Port = dyn DurableActivationPort;

    const NAME: &'static str = DURABLE_ACTIVATION_PORT_NAME;
}

/// Result returned to an extension after the common Worker stream has accepted a completion.
/// Lease credentials remain owned by the activation broker and are never exposed to extensions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerActivationResult {
    /// Stable identifier of the accepted activation.
    pub activation_id: String,
    /// Delivery attempt accepted by the Worker stream.
    pub delivery_attempt: u32,
    /// Fencing token associated with the accepted activation.
    pub fence: u64,
    /// Result accepted for the activation.
    pub outcome: ActivationOutcome,
}

#[async_trait]
/// In-process interface used by the common Worker stream to run activations.
pub trait WorkerActivationPort: Send + Sync {
    /// Executes one activation intent and returns the accepted terminal result.
    async fn activate(&self, intent: ActivationIntent)
    -> Result<WorkerActivationResult, CoreError>;

    /// Cancels work for an execution when cancellation is supported by the implementation.
    fn cancel_execution(&self, _execution_id: &str) {}
}

/// Connector key used to resolve the in-process activation implementation.
pub struct WorkerActivationConnectorKey;

impl ConnectorKey for WorkerActivationConnectorKey {
    type Port = dyn WorkerActivationPort;

    const NAME: &'static str = "worker_activation";
}
/// Maximum number of activation references accepted during worker reconnect.
pub const MAX_RECONNECT_MANIFEST_ENTRIES: usize = 256;
/// Maximum UTF-8 byte length for an activation identifier.
pub const MAX_ACTIVATION_ID_BYTES: usize = 256;
/// Maximum UTF-8 byte length for a worker instance identifier.
pub const MAX_WORKER_INSTANCE_ID_BYTES: usize = 256;
/// Maximum UTF-8 byte length for a worker session identifier.
pub const MAX_SESSION_ID_BYTES: usize = 256;
/// Maximum UTF-8 byte length for an engine instance identifier.
pub const MAX_ENGINE_INSTANCE_ID_BYTES: usize = 256;
/// Maximum UTF-8 byte length for an activation queue name.
pub const MAX_ACTIVATION_QUEUE_BYTES: usize = 128;
/// Maximum UTF-8 byte length for an activation cancellation reason.
pub const MAX_ACTIVATION_REASON_BYTES: usize = 4 * 1024;
/// Default lease duration for a claimed worker activation.
pub const DEFAULT_ACTIVATION_LEASE_MS: u64 = 30_000;
/// Default retention duration for completed activation diagnostics.
pub const DEFAULT_ACTIVATION_DIAGNOSTIC_RETENTION_MS: u64 = 24 * 60 * 60 * 1_000;
const INTENT_DIGEST_PREFIX: &[u8] = b"flektor.activation-intent.v1\0";
const TERMINAL_DIGEST_PREFIX: &[u8] = b"flektor.activation-terminal.v1\0";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Idempotent task and deployment requirements for a durable activation.
pub struct ActivationIntent {
    /// Stable activation identifier and enqueue idempotency key.
    pub activation_id: String,
    /// Idempotency key, required to equal the activation identifier.
    pub idempotency_key: String,
    /// Opaque task payload delivered to the worker.
    pub task: Vec<u8>,
    /// Queue from which the worker may claim this activation.
    pub queue: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Preferred worker identifier, when routing is constrained.
    pub worker_id: Option<String>,
    /// Absolute activation deadline in Unix milliseconds.
    pub deadline_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Correlation identifier propagated to worker diagnostics.
    pub correlation_id: Option<String>,
    /// Number of times this activation has been delivered.
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Digest of the worker manifest expected to execute this task.
    pub manifest_digest: Option<String>,
    #[serde(default)]
    /// Worker capabilities required to execute this activation.
    pub required_capabilities: BTreeSet<String>,
    #[serde(default)]
    /// Worker ports required to execute this activation.
    pub required_ports: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Deployment rollout identity pinned to this activation, when applicable.
    pub deployment_pin: Option<RolloutDecision>,
}

impl ActivationIntent {
    /// Validates identifiers, size limits, and any pinned deployment decision.
    pub fn validate(&self) -> Result<(), DurableActivationError> {
        for (name, value, limit) in [
            (
                "activation_id",
                self.activation_id.as_str(),
                MAX_ACTIVATION_ID_BYTES,
            ),
            (
                "idempotency_key",
                self.idempotency_key.as_str(),
                MAX_ACTIVATION_ID_BYTES,
            ),
            ("queue", self.queue.as_str(), MAX_ACTIVATION_QUEUE_BYTES),
        ] {
            Component::validate_bounded(value, name, limit)
                .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
        }
        if self.activation_id != self.idempotency_key {
            return Err(DurableActivationError::Validation(
                "activation_id and idempotency_key must be identical".into(),
            ));
        }
        if self.task.len() > MAX_ACTIVATION_TASK_BYTES {
            return Err(DurableActivationError::Validation(
                "activation task exceeds the durable activation limit".into(),
            ));
        }
        for (name, value) in [
            ("worker_id", self.worker_id.as_deref()),
            ("correlation_id", self.correlation_id.as_deref()),
            ("manifest_digest", self.manifest_digest.as_deref()),
        ] {
            if let Some(value) = value {
                Component::validate_bounded(value, name, MAX_ACTIVATION_ID_BYTES)
                    .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
            }
        }
        if self.required_capabilities.len() > 128 || self.required_ports.len() > 256 {
            return Err(DurableActivationError::Validation(
                "activation requirements exceed the durable limit".into(),
            ));
        }
        if let Some(pin) = &self.deployment_pin {
            pin.deployment.validate().map_err(|_| {
                DurableActivationError::Validation("activation deployment pin is invalid".into())
            })?;
            Component::validate_bounded(&pin.build_id, "deployment build id", 128)
                .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
            if pin.policy_revision == 0 || pin.bucket >= ROLLOUT_BUCKETS {
                return Err(DurableActivationError::Validation(
                    "activation deployment pin is invalid".into(),
                ));
            }
        }
        for value in self
            .required_capabilities
            .iter()
            .chain(self.required_ports.iter())
        {
            Component::validate_bounded(value, "activation requirement", 128)
                .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
        }
        Ok(())
    }

    /// Computes the canonical digest used to identify an idempotent intent.
    pub fn digest(&self) -> Result<String, DurableActivationError> {
        self.validate()?;
        let encoded = serde_json::to_vec(self).map_err(|_error| {
            DurableActivationError::Validation(format!(
                "activation intent is not serializable: {error}",
                error = "<redacted>"
            ))
        })?;
        Ok(digest(INTENT_DIGEST_PREFIX, &encoded))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Durable lifecycle state of a worker activation.
pub enum DurableActivationState {
    /// The activation is queued and has not been leased.
    Pending,
    /// The activation is leased to a worker but not accepted yet.
    Leased,
    /// The worker stream accepted the activation.
    Accepted,
    /// The activation completed successfully.
    Completed,
    /// The activation completed with a terminal failure.
    Failed,
    /// The activation was cancelled.
    Cancelled,
    /// The workflow semantic transition committed for this activation.
    SemanticCommitted,
}

impl DurableActivationState {
    /// Returns whether this activation state is terminal.
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Cancelled | Self::SemanticCommitted
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Durable intent, lease, worker ownership, and terminal outcome record.
pub struct DurableActivationRecord {
    /// Original task and worker requirements.
    pub intent: ActivationIntent,
    /// Canonical digest of the original activation intent.
    pub intent_digest: String,
    /// Current durable activation state.
    pub state: DurableActivationState,
    /// Number of deliveries attempted so far.
    pub delivery_attempt: u32,
    /// Monotonic fencing value for the current lease owner.
    pub fence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Secret lease token required to mutate the current lease.
    pub lease_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Expiration time of the current lease.
    pub lease_expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Worker identity that currently owns the activation.
    pub worker_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Concrete worker process instance that owns the lease.
    pub worker_instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Session identity associated with the current lease.
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Engine instance that issued the current lease.
    pub engine_instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Engine fencing epoch associated with the lease.
    pub engine_epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Terminal activation outcome, when one has been recorded.
    pub terminal_outcome: Option<ActivationOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Digest of the terminal outcome.
    pub terminal_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Workflow transition committed for this activation.
    pub transition_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Revision of the committed workflow transition.
    pub transition_revision: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Time at which the workflow semantic transition was committed.
    pub semantic_committed_at: Option<DateTime<Utc>>,
}

impl DurableActivationRecord {
    /// Checks the intent digest and state-dependent lease and terminal invariants.
    pub fn validate(&self) -> Result<(), DurableActivationError> {
        self.intent.validate()?;
        if self.intent_digest != self.intent.digest()? {
            return Err(DurableActivationError::Validation(
                "activation intent digest does not match the canonical intent".into(),
            ));
        }
        if self.delivery_attempt == 0 && self.state != DurableActivationState::Pending {
            return Err(DurableActivationError::Validation(
                "a non-pending activation must have a delivery attempt".into(),
            ));
        }
        if self.state == DurableActivationState::Pending
            && (self.lease_token.is_some() || self.lease_expires_at.is_some())
        {
            return Err(DurableActivationError::Validation(
                "pending activation cannot retain a lease".into(),
            ));
        }
        if matches!(
            self.state,
            DurableActivationState::Leased | DurableActivationState::Accepted
        ) && (self.lease_token.is_none() || self.lease_expires_at.is_none())
        {
            return Err(DurableActivationError::Validation(
                "leased activation requires a token and expiration".into(),
            ));
        }
        if let Some(token) = &self.lease_token {
            Component::validate_bounded(token, "lease_token", MAX_LEASE_TOKEN_BYTES)
                .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
        }
        if matches!(
            self.state,
            DurableActivationState::Completed | DurableActivationState::Failed
        ) && (self.terminal_outcome.is_none() || self.terminal_digest.is_none())
        {
            return Err(DurableActivationError::Validation(
                "terminal activation requires a terminal outcome and digest".into(),
            ));
        }
        if self.state == DurableActivationState::SemanticCommitted
            && (self.transition_id.is_none() || self.transition_revision.is_none())
        {
            return Err(DurableActivationError::Validation(
                "semantic committed activation requires transition identity".into(),
            ));
        }
        Ok(())
    }

    /// Computes the canonical digest for a terminal activation outcome.
    pub fn terminal_digest(outcome: &ActivationOutcome) -> Result<String, DurableActivationError> {
        let encoded = serde_json::to_vec(outcome).map_err(|_error| {
            DurableActivationError::Validation(format!(
                "activation outcome is not serializable: {error}",
                error = "<redacted>"
            ))
        })?;
        if encoded.len() > MAX_ACTIVATION_RESULT_BYTES {
            return Err(DurableActivationError::Validation(
                "activation outcome exceeds the durable activation limit".into(),
            ));
        }
        Ok(digest(TERMINAL_DIGEST_PREFIX, &encoded))
    }
}

/// The bounded status fields needed to observe a shared activation lease.
///
/// This projection deliberately omits the original task payload so Hosts can poll a shared
/// authority without copying large activation intents. Authorities that do not support this
/// optional read return `None`; callers can then use the idempotent enqueue operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DurableActivationStatus {
    /// Current durable lifecycle state.
    pub state: DurableActivationState,
    /// Number of delivery attempts made.
    pub delivery_attempt: u32,
    /// Fencing value associated with the lease.
    pub fence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Lease token required for worker mutations.
    pub lease_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Lease expiration time, when the activation is currently leased.
    pub lease_expires_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Worker session associated with the lease.
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Terminal outcome, when the activation has completed.
    pub terminal_outcome: Option<ActivationOutcome>,
}

impl From<&DurableActivationRecord> for DurableActivationStatus {
    fn from(record: &DurableActivationRecord) -> Self {
        Self {
            state: record.state,
            delivery_attempt: record.delivery_attempt,
            fence: record.fence,
            lease_token: record.lease_token.clone(),
            lease_expires_at: record.lease_expires_at,
            session_id: record.session_id.clone(),
            terminal_outcome: record.terminal_outcome.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Lease record returned when a durable activation is claimed.
pub struct DurableActivationLease {
    /// Complete durable record for the claimed activation.
    pub record: DurableActivationRecord,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Worker identity and capacity supplied when claiming activations.
pub struct DurableActivationClaimRequest {
    /// Logical worker identity.
    pub worker_id: String,
    /// Concrete process instance performing the claim.
    pub worker_instance_id: String,
    /// Session identity used to fence reconnects.
    pub session_id: String,
    /// Engine process serving the worker stream.
    pub engine_instance_id: String,
    /// Monotonic engine epoch used for lease fencing.
    pub engine_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional activation identifier to claim directly.
    pub activation_id: Option<String>,
    #[serde(default)]
    /// Queue to claim from; empty selects the default queue.
    pub queue: String,
    /// Number of additional activation slots available to this worker.
    pub available_slots: u32,
    #[serde(default = "default_lease_ms")]
    /// Requested lease duration in milliseconds.
    pub lease_duration_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Worker ownership and manifest submitted when reconnecting to activation state.
pub struct DurableActivationReconcileRequest {
    /// Logical worker identity.
    pub worker_id: String,
    /// Concrete process instance reconnecting.
    pub worker_instance_id: String,
    /// New session identity used to fence the prior connection.
    pub session_id: String,
    /// Engine process serving the worker stream.
    pub engine_instance_id: String,
    /// Monotonic engine epoch used for lease fencing.
    pub engine_epoch: u64,
    #[serde(default = "default_lease_ms")]
    /// Requested duration for leases recovered by reconciliation.
    pub lease_duration_ms: u64,
    #[serde(default)]
    /// Activations the worker reports as present in its local manifest.
    pub manifest: Vec<WorkerActivationReference>,
}

impl DurableActivationClaimRequest {
    /// Validates worker identity, available slots, epoch, and lease duration.
    pub fn validate(&self) -> Result<(), DurableActivationError> {
        for (name, value, limit) in [
            (
                "worker_id",
                self.worker_id.as_str(),
                MAX_WORKER_INSTANCE_ID_BYTES,
            ),
            (
                "worker_instance_id",
                self.worker_instance_id.as_str(),
                MAX_WORKER_INSTANCE_ID_BYTES,
            ),
            ("session_id", self.session_id.as_str(), MAX_SESSION_ID_BYTES),
            (
                "engine_instance_id",
                self.engine_instance_id.as_str(),
                MAX_ENGINE_INSTANCE_ID_BYTES,
            ),
            ("queue", self.queue.as_str(), MAX_ACTIVATION_QUEUE_BYTES),
        ] {
            Component::validate_bounded(value, name, limit)
                .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
        }
        if self.available_slots == 0 || self.lease_duration_ms == 0 {
            return Err(DurableActivationError::Validation(
                "activation claim requires slots and a positive lease".into(),
            ));
        }
        if self.engine_epoch == 0 {
            return Err(DurableActivationError::Validation(
                "activation claim requires a positive engine epoch".into(),
            ));
        }
        if let Some(activation_id) = &self.activation_id {
            Component::validate_bounded(activation_id, "activation_id", MAX_ACTIVATION_ID_BYTES)
                .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Request to renew a currently owned activation lease.
pub struct DurableActivationRenewal {
    /// Activation whose lease should be extended.
    pub activation_id: String,
    /// Worker process instance currently holding the lease.
    pub worker_instance_id: String,
    /// Session associated with the current lease.
    pub session_id: String,
    /// Secret lease token proving current ownership.
    pub lease_token: String,
    /// Fencing value proving current ownership.
    pub fence: u64,
    /// Requested additional lease duration in milliseconds.
    pub lease_duration_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Request to cancel an activation owned by the current worker session.
pub struct DurableActivationCancelRequest {
    /// Activation to cancel.
    pub activation_id: String,
    /// Session associated with the current lease.
    pub session_id: String,
    /// Secret lease token proving current ownership.
    pub lease_token: String,
    /// Fencing value proving current ownership.
    pub fence: u64,
    /// Safe reason for the cancellation.
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Request to release a lease so the activation can be claimed again.
pub struct DurableActivationReleaseRequest {
    /// Activation whose lease should be released.
    pub activation_id: String,
    /// Session associated with the current lease.
    pub session_id: String,
    /// Secret lease token proving current ownership.
    pub lease_token: String,
    /// Fencing value proving current ownership.
    pub fence: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Workflow transition that semantically commits an activation result.
pub struct SemanticCommitRequest {
    /// Activation whose result has been committed.
    pub activation_id: String,
    /// Stable identity of the workflow transition.
    pub transition_id: String,
    /// Revision of the workflow transition.
    pub transition_revision: i64,
}

#[derive(Clone, Debug, Error, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
/// Typed failures returned by the durable activation authority.
pub enum DurableActivationError {
    #[error("durable activation validation failed: <redacted>")]
    /// An activation record or transition request violates the contract.
    Validation(String),
    #[error("activation {activation_id} already exists with a different intent")]
    /// The identifier already belongs to a different canonical intent.
    DuplicateIntent {
        /// Activation identifier already associated with another intent.
        activation_id: String,
    },
    #[error("activation {activation_id} has a stale fence")]
    /// The operation's fencing value does not match the active lease.
    StaleFence {
        /// Activation identifier whose fencing value was rejected.
        activation_id: String,
    },
    #[error("activation {activation_id} has a stale session")]
    /// The operation came from a superseded worker session.
    StaleSession {
        /// Activation identifier whose worker session was superseded.
        activation_id: String,
    },
    #[error("activation {activation_id} has a conflicting terminal outcome")]
    /// The activation already has a different terminal result.
    TerminalConflict {
        /// Activation identifier with a conflicting terminal outcome.
        activation_id: String,
    },
    #[error("activation {activation_id} was not found")]
    /// No activation exists for the requested identifier.
    NotFound {
        /// Identifier for which no durable activation record exists.
        activation_id: String,
    },
    #[error("durable activation authority is unavailable: <redacted>")]
    /// The durable activation authority could not service the request.
    Unavailable(String),
}

#[async_trait]
/// Coordinates durable, leased worker activation delivery.
///
/// Each activation moves from an idempotent intent through a fenced lease to a
/// terminal receipt. A terminal record is retained until semantic execution
/// commit has been recorded and retention permits purging.
///
/// # Invariants
///
/// - Re-enqueuing the same activation intent is idempotent; a conflicting
///   intent for the same id is rejected.
/// - Lease token, session, and fence must match the currently owned lease.
/// - A stale worker cannot acknowledge, renew, complete, or cancel a newer
///   lease.
/// - Purging a terminal record before semantic commit is forbidden.
///
/// # Errors
///
/// Methods return [`DurableActivationError`] for invalid transitions,
/// conflicting intents, stale fences or sessions, missing activations, and
/// unavailable durable authority.
///
/// # Panics
///
/// Implementations must not panic on duplicate requests or stale lease data.
///
/// # Examples
///
/// ```no_run
/// use flektor_contracts::ports::DurableActivationPort;
///
/// async fn worker_port_is_injected(port: &dyn DurableActivationPort) {
///     // The host injects an implementation; runtime code never selects a store.
///     let _ = port;
/// }
/// ```
pub trait DurableActivationPort: Send + Sync {
    /// Versioned operations and guarantees this adapter declares.
    ///
    /// An empty declaration is intentionally treated as unavailable for durable worker
    /// composition. Implementations should advertise only guarantees their conformance suite
    /// passes. In particular, process-local memory must not claim `durableReopen.v1`.
    fn capabilities(&self) -> Vec<String> {
        Vec::new()
    }

    /// Adds an activation intent or returns the existing record for an identical intent.
    async fn enqueue(
        &self,
        intent: ActivationIntent,
    ) -> Result<DurableActivationRecord, DurableActivationError>;

    /// Reads lease and terminal fields without loading the stored task payload.
    ///
    /// Returns `Ok(None)` when the adapter does not support this optional projection.
    async fn activation_status(
        &self,
        _activation_id: &str,
    ) -> Result<Option<DurableActivationStatus>, DurableActivationError> {
        Ok(None)
    }

    /// Claims a bounded batch of pending or recoverable activations.
    async fn claim_batch(
        &self,
        request: DurableActivationClaimRequest,
    ) -> Result<Vec<DurableActivationLease>, DurableActivationError>;

    /// Reconciles durable leases against the worker's reconnect manifest.
    async fn reconcile(
        &self,
        request: DurableActivationReconcileRequest,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError>;

    /// Records that the worker stream accepted a claimed activation.
    async fn accept(
        &self,
        receipt: ActivationReceipt,
    ) -> Result<DurableActivationRecord, DurableActivationError>;

    /// Extends the current lease while verifying worker, session, token, and fence.
    async fn renew(
        &self,
        renewal: DurableActivationRenewal,
    ) -> Result<DurableActivationLease, DurableActivationError>;

    /// Records the terminal result of a currently owned activation.
    async fn complete(
        &self,
        completion: ActivationCompletion,
    ) -> Result<DurableActivationRecord, DurableActivationError>;

    /// Cancels an activation while verifying the current session and lease fence.
    async fn cancel(
        &self,
        request: DurableActivationCancelRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError>;

    /// Releases a current lease so another worker can claim the activation.
    async fn release(
        &self,
        request: DurableActivationReleaseRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError>;

    /// Requeues a bounded number of activations whose leases have expired.
    async fn recover_expired(
        &self,
        limit: usize,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError>;

    /// Marks the workflow state transition for an activation as committed.
    async fn mark_semantic_committed(
        &self,
        request: SemanticCommitRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError>;

    /// Purges retained terminal records that have exceeded the supplied retention.
    async fn purge_terminal(
        &self,
        retention: Duration,
        limit: usize,
    ) -> Result<u64, DurableActivationError>;
}

fn default_lease_ms() -> u64 {
    DEFAULT_ACTIVATION_LEASE_MS
}

fn digest(prefix: &[u8], payload: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(prefix);
    hasher.update(payload);
    format!("sha256:{}", hex::encode(hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ProductScope;
    use crate::domain::deployment::{DeploymentId, RolloutDecision};
    use crate::ports::worker_activation::{
        ActivationIntent, DurableActivationError, DurableActivationRecord, DurableActivationState,
        MAX_RECONNECT_MANIFEST_ENTRIES,
    };
    use std::collections::BTreeSet;

    fn intent() -> ActivationIntent {
        ActivationIntent {
            activation_id: "activation-1".into(),
            idempotency_key: "activation-1".into(),
            task: br#"{"kind":"operator"}"#.to_vec(),
            queue: "default".into(),
            worker_id: None,
            deadline_ms: 0,
            correlation_id: Some("correlation-1".into()),
            attempt: 1,
            manifest_digest: None,
            required_capabilities: BTreeSet::new(),
            required_ports: BTreeSet::new(),
            deployment_pin: None,
        }
    }

    #[test]
    fn intent_digest_is_stable_and_requires_matching_idempotency() {
        let first = intent();
        let mut reordered = first.clone();
        reordered.required_capabilities.insert("a".into());
        reordered.required_capabilities.insert("b".into());
        let mut differently_ordered = first.clone();
        differently_ordered.required_capabilities =
            ["b", "a"].into_iter().map(str::to_owned).collect();

        let first_digest = first.digest().expect("digest");
        let different_digest = reordered.digest().expect("digest");
        let stable_digest = differently_ordered.digest().expect("digest");

        assert_ne!(first_digest, different_digest);
        assert_eq!(different_digest, stable_digest);
        assert!(matches!(
            ActivationIntent {
                idempotency_key: "other".into(),
                ..first
            }
            .validate(),
            Err(DurableActivationError::Validation(message)) if message.contains("identical")
        ));
    }

    #[test]
    fn optional_deployment_pin_preserves_legacy_serialization_and_binds_new_intents() {
        // Arrange
        let legacy = intent();
        let legacy_json = serde_json::to_value(&legacy).expect("legacy intent serializes");
        let mut pinned = legacy.clone();
        pinned.deployment_pin = Some(RolloutDecision {
            deployment: DeploymentId::new(
                ProductScope::new("org", "project", "prod").expect("scope"),
                "default",
            )
            .expect("deployment"),
            build_id: "build-a".into(),
            policy_revision: 1,
            bucket: 42,
        });

        // Act
        let pinned_digest = pinned.digest().expect("pinned intent digest");
        let legacy_digest = legacy.digest().expect("legacy intent digest");

        // Assert
        assert!(legacy_json.get("deploymentPin").is_none());
        assert_ne!(pinned_digest, legacy_digest);
        assert!(pinned.validate().is_ok());
    }

    #[test]
    fn deployment_pin_rejects_invalid_rollout_identity() {
        // Arrange
        let mut pinned = intent();
        pinned.deployment_pin = Some(RolloutDecision {
            deployment: DeploymentId::new(
                ProductScope::new("org", "project", "prod").expect("scope"),
                "default",
            )
            .expect("deployment"),
            build_id: "build-a".into(),
            policy_revision: 0,
            bucket: 0,
        });

        // Act
        let result = pinned.validate();

        // Assert
        assert!(matches!(result, Err(DurableActivationError::Validation(_))));
    }

    #[test]
    fn record_validation_enforces_state_and_terminal_invariants() {
        let intent = intent();
        let record = DurableActivationRecord {
            intent_digest: intent.digest().expect("digest"),
            intent,
            state: DurableActivationState::Pending,
            delivery_attempt: 0,
            fence: 0,
            lease_token: None,
            lease_expires_at: None,
            worker_id: None,
            worker_instance_id: None,
            session_id: None,
            engine_instance_id: None,
            engine_epoch: None,
            terminal_outcome: None,
            terminal_digest: None,
            transition_id: None,
            transition_revision: None,
            semantic_committed_at: None,
        };

        assert!(record.validate().is_ok());
        assert_eq!(MAX_RECONNECT_MANIFEST_ENTRIES, 256);
    }
}

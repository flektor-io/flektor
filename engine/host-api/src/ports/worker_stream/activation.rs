//! Durable activation leases, outcomes, and stream flow-control records.

use crate::domain::error::{CoreError, FlektorError};
use crate::domain::utils::Component;
use crate::ports::worker_stream::handshake::{Reachability, WorkerActivationReference};
use crate::ports::worker_stream::{
    MAX_ACTIVATION_RESULT_BYTES, MAX_ACTIVATION_TASK_BYTES, MAX_LEASE_TOKEN_BYTES,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Worker selected to receive activations from a queue.
pub struct StreamWorkerAdmission {
    /// Stable identifier of the selected worker.
    pub worker_id: String,
    /// Build identifier advertised by the worker.
    pub build_id: String,
    /// Queues the worker is subscribed to.
    #[serde(default)]
    pub queues: BTreeSet<String>,
    /// Number of activations the worker can accept concurrently.
    pub available_slots: u32,
    /// Current reachability state of the worker.
    pub reachability: Reachability,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Fenced task and lease assigned to a worker for one delivery attempt.
pub struct Activation {
    /// Stable activation identifier across delivery retries.
    pub activation_id: String,
    /// One-based attempt number for this delivery.
    pub delivery_attempt: u32,
    /// Idempotency key for the activation; equal to its identifier.
    pub idempotency_key: String,
    /// Opaque token required to complete or renew the lease.
    pub lease_token: String,
    /// Serialized task payload delivered to the worker.
    pub task: Vec<u8>,
    /// Monotonically increasing fencing value for stale workers.
    pub fence: u64,
    /// Time at which the lease expires.
    pub lease_expires_at: DateTime<Utc>,
}

impl Activation {
    /// Validates activation identity, fencing, lease, and payload bounds.
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate_bounded(&self.activation_id, "activation_id", 256)?;
        Component::validate_bounded(&self.idempotency_key, "idempotency_key", 256)?;
        if self.activation_id.is_empty()
            || self.idempotency_key != self.activation_id
            || self.delivery_attempt == 0
            || self.fence == 0
            || self.lease_expires_at.timestamp_millis() <= 0
        {
            return Err(CoreError::InvalidCommand {
                reason: "activation identity, attempt, fence and lease expiration are required"
                    .into(),
            });
        }
        Component::validate_bounded(&self.lease_token, "lease_token", MAX_LEASE_TOKEN_BYTES)?;
        if self.task.len() > MAX_ACTIVATION_TASK_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "activation task exceeds the transport limit".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Result returned after an activation's work has finished.
pub enum ActivationOutcome {
    /// The task completed and returned its serialized result.
    Succeeded(Vec<u8>),
    // Error envelopes are much larger than successful payload handles. Keep the common enum
    // compact and allocate only when an activation fails; Box is transparent to Serde.
    /// The task failed with a structured engine error.
    Failed(Box<FlektorError>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Fenced completion submitted by a worker for a leased activation.
pub struct ActivationCompletion {
    /// Identifier of the activation being completed.
    pub activation_id: String,
    /// Worker session that owns the activation lease.
    pub session_id: String,
    /// Lease token issued with the activation.
    pub lease_token: String,
    /// Fencing value issued with the activation.
    pub fence: u64,
    /// Successful result or structured failure.
    pub outcome: ActivationOutcome,
}

impl ActivationCompletion {
    /// Validates lease identity and the encoded result size.
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate_bounded(&self.activation_id, "activation_id", 256)?;
        Component::validate_bounded(&self.session_id, "session_id", 256)?;
        if self.activation_id.is_empty() || self.session_id.is_empty() || self.fence == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "activation completion identity and fence are required".into(),
            });
        }
        Component::validate_bounded(&self.lease_token, "lease_token", MAX_LEASE_TOKEN_BYTES)?;
        match &self.outcome {
            ActivationOutcome::Succeeded(result) if result.len() > MAX_ACTIVATION_RESULT_BYTES => {
                return Err(CoreError::InvalidCommand {
                    reason: "activation result exceeds the transport limit".into(),
                });
            }
            ActivationOutcome::Failed(error) => {
                Component::validate_bounded(&error.message, "activation error message", 64 * 1024)?;
                let encoded = serde_json::to_vec(error).map_err(|_| CoreError::InvalidCommand {
                    reason: "activation error cannot be serialized".into(),
                })?;
                if encoded.len() > MAX_ACTIVATION_RESULT_BYTES {
                    return Err(CoreError::InvalidCommand {
                        reason: "activation error exceeds the transport limit".into(),
                    });
                }
            }
            ActivationOutcome::Succeeded(_) => {}
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Acknowledgement of a worker's activation completion submission.
pub struct ActivationReceipt {
    /// Identifier of the activation acknowledged by the engine.
    pub activation_id: String,
    /// Worker session that submitted the completion.
    pub session_id: String,
    /// Lease token used for the completion attempt.
    pub lease_token: String,
    /// Fencing value used for the completion attempt.
    pub fence: u64,
    /// Whether the completion was accepted by the engine.
    pub accepted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    // Receipts usually have no error. Store the uncommon error envelope indirectly so the
    // receipt and worker-event enums stay small on the success path.
    /// Structured error returned when the completion was rejected.
    pub error: Option<Box<FlektorError>>,
}

impl ActivationReceipt {
    /// Validates acknowledgement identity and accepted/error consistency.
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate_bounded(&self.activation_id, "activation_id", 256)?;
        Component::validate_bounded(&self.session_id, "session_id", 256)?;
        if self.activation_id.is_empty() || self.session_id.is_empty() || self.fence == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "activation receipt identity and fence are required".into(),
            });
        }
        Component::validate_bounded(&self.lease_token, "lease_token", MAX_LEASE_TOKEN_BYTES)?;
        if self.accepted && self.error.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "accepted activation receipt cannot contain an error".into(),
            });
        }
        if !self.accepted && self.error.is_none() {
            return Err(CoreError::InvalidCommand {
                reason: "rejected activation receipt must contain an error".into(),
            });
        }
        if let Some(error) = &self.error {
            let encoded = serde_json::to_vec(error).map_err(|_| CoreError::InvalidCommand {
                reason: "activation receipt error cannot be serialized".into(),
            })?;
            if encoded.len() > MAX_ACTIVATION_RESULT_BYTES {
                return Err(CoreError::InvalidCommand {
                    reason: "activation receipt error exceeds the transport limit".into(),
                });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::error::{ErrorCode, ErrorPhase};

    #[test]
    fn boxing_activation_errors_preserves_the_serialized_envelope_shape() {
        // Arrange
        let outcome = ActivationOutcome::Failed(Box::new(FlektorError::new(
            ErrorCode::NodeFailed,
            ErrorPhase::NodeRun,
            "entrypoint failed",
        )));

        // Act
        let serialized = serde_json::to_value(outcome).expect("outcome serializes");

        // Assert
        assert_eq!(serialized["failed"]["scope"], "engine");
        assert_eq!(serialized["failed"]["code"], "NODE_FAILED");
        assert_eq!(serialized.as_object().map(serde_json::Map::len), Some(1));
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Current worker credit available for new activation deliveries.
pub struct FlowControl {
    /// Number of additional activations the worker can accept.
    pub available_slots: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
/// Tracks worker capacity and the set of activations currently in flight.
pub struct ActivationWindow {
    available_slots: u32,
    in_flight: HashSet<String>,
}

impl ActivationWindow {
    /// Creates a window with the worker's initial available capacity.
    pub fn new(available_slots: u32) -> Self {
        Self {
            available_slots,
            in_flight: HashSet::new(),
        }
    }

    /// Returns the current available capacity as a flow-control record.
    pub fn flow_control(&self) -> FlowControl {
        FlowControl {
            available_slots: self.available_slots,
        }
    }

    /// Replaces the available capacity with a worker-reported snapshot.
    pub fn update(&mut self, flow_control: FlowControl) -> Result<(), CoreError> {
        // `available_slots` is a worker snapshot of free slots. Its active set already
        // includes activations admitted on this stream, so subtracting this window's in-flight
        // set again would double-count them and can starve capacity-one workers.
        self.available_slots = flow_control.available_slots;
        Ok(())
    }

    /// Records a newly delivered activation against worker capacity.
    pub fn admit(&mut self, activation: &Activation) -> Result<(), CoreError> {
        activation.validate()?;
        if self.in_flight.contains(&activation.activation_id) {
            return Err(CoreError::InvalidCommand {
                reason: "activation lease is already in flight on this stream".into(),
            });
        }
        if self.available_slots == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "worker has no available activation slot".into(),
            });
        }
        self.in_flight.insert(activation.activation_id.clone());
        self.available_slots -= 1;
        Ok(())
    }

    /// Reconciles in-flight activations with the worker's reconnect manifest.
    pub fn reconcile(&mut self, references: &[WorkerActivationReference]) -> Result<(), CoreError> {
        let mut activation_ids = HashSet::new();
        for reference in references {
            Component::validate_bounded(&reference.activation_id, "activation_id", 256)?;
            Component::validate_bounded(
                &reference.lease_token,
                "lease_token",
                MAX_LEASE_TOKEN_BYTES,
            )?;
            if reference.activation_id.trim().is_empty()
                || reference.lease_token.trim().is_empty()
                || reference.fence == 0
                || self.in_flight.contains(&reference.activation_id)
                || !activation_ids.insert(reference.activation_id.clone())
            {
                return Err(CoreError::InvalidCommand {
                    reason: "worker reconnect manifest contains an invalid or duplicate lease"
                        .into(),
                });
            }
        }
        self.in_flight.extend(activation_ids);
        Ok(())
    }

    /// Removes a completed activation and returns whether it was in flight.
    pub fn complete(&mut self, activation_id: &str) -> bool {
        let completed = self.in_flight.remove(activation_id);
        if completed {
            self.available_slots = self.available_slots.saturating_add(1);
        }
        completed
    }

    /// Returns the number of activations currently in flight.
    pub fn in_flight(&self) -> usize {
        self.in_flight.len()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Tracks activation leases and credit for one connected worker session.
pub struct WorkerActivationSession {
    admission: StreamWorkerAdmission,
    window: ActivationWindow,
    connected: bool,
}

impl WorkerActivationSession {
    /// Opens a session using the worker admission selected by the engine.
    pub fn open(admission: StreamWorkerAdmission) -> Result<Self, CoreError> {
        if !admission.reachability.can_receive_new_work() {
            return Err(CoreError::InvalidCommand {
                reason: "stream worker is not eligible to open an activation session".into(),
            });
        }
        Ok(Self {
            window: ActivationWindow::new(admission.available_slots),
            admission,
            connected: true,
        })
    }

    /// Returns the admission record associated with the session.
    pub fn admission(&self) -> &StreamWorkerAdmission {
        &self.admission
    }

    /// Returns the current flow-control credit for the session.
    pub fn flow_control(&self) -> FlowControl {
        self.window.flow_control()
    }

    /// Accepts an activation if session capacity and identity allow it.
    pub fn admit(&mut self, activation: &Activation) -> Result<(), CoreError> {
        if !self.connected {
            return Err(CoreError::InvalidCommand {
                reason: "activation session is disconnected".into(),
            });
        }
        self.window.admit(activation)
    }

    /// Reconciles active leases after the worker reconnects.
    pub fn reconcile(&mut self, references: &[WorkerActivationReference]) -> Result<(), CoreError> {
        if !self.connected {
            return Err(CoreError::InvalidCommand {
                reason: "activation session is disconnected".into(),
            });
        }
        self.window.reconcile(references)
    }

    /// Applies a new worker-reported flow-control snapshot.
    pub fn update_flow_control(&mut self, flow_control: FlowControl) -> Result<(), CoreError> {
        if !self.connected {
            return Err(CoreError::InvalidCommand {
                reason: "activation session is disconnected".into(),
            });
        }
        self.window.update(flow_control)
    }

    /// Completes an activation and releases its worker credit.
    pub fn complete(&mut self, activation_id: &str) -> bool {
        self.connected && self.window.complete(activation_id)
    }

    /// Marks the session disconnected while preserving its lease identities.
    pub fn disconnect(&mut self) {
        self.connected = false;
    }

    /// Returns whether the worker session is connected.
    pub const fn is_connected(&self) -> bool {
        self.connected
    }

    /// Returns the number of activation leases tracked by the session.
    pub fn in_flight(&self) -> usize {
        self.window.in_flight()
    }
}

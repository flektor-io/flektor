//! Worker hello and reachability declarations accepted at connection time.

use crate::domain::context::{
    Capability, ProductScope, WorkerDescriptor, WorkerSelector, WorkerState,
};
use crate::domain::deployment::{BuildState, DeploymentBuild, DeploymentId, SupportedWorkflow};
use crate::domain::error::CoreError;
use crate::domain::utils::{Component, Version, VersionRange};
use crate::ports::DEFAULT_DEPLOYMENT_NAME;
use crate::ports::OperatorManifest;
use crate::ports::worker_activation::{
    DURABLE_WORKER_ACTIVATION_CAPABILITY, MAX_RECONNECT_MANIFEST_ENTRIES,
};
use crate::ports::worker_stream::activation::StreamWorkerAdmission;
use crate::ports::worker_stream::{
    MAX_BUILD_ID_BYTES, MAX_LEASE_TOKEN_BYTES, MAX_QUEUE_NAME_BYTES, MAX_QUEUES,
    MAX_WORKER_CAPABILITIES, MAX_WORKER_PORTS, STREAM_ACTIVATION_CAPABILITY,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Reference to an activation lease that a worker still owns after reconnecting.
pub struct WorkerActivationReference {
    /// Stable identifier of the activation.
    pub activation_id: String,
    /// Opaque token used to complete or renew the lease.
    pub lease_token: String,
    /// Fencing value associated with the lease.
    pub fence: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Action to take when a worker cannot be reached for new work.
pub enum OnUnreachable {
    /// Fail the dispatch instead of retrying on another worker.
    Fail,
    /// Pause the workflow until a worker becomes reachable.
    Pause,
    /// Select another eligible worker for the work.
    Reroute,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Reachability state advertised by a worker activation session.
pub enum Reachability {
    /// Worker is available to accept new and existing work.
    #[default]
    Reachable,
    /// Worker accepts existing work while it drains active leases.
    Draining,
    /// Worker accepts completion of existing work but no new assignments.
    ClosedWorkOnly,
    /// Worker cannot currently receive or complete work.
    Unreachable,
}

impl Reachability {
    /// Returns whether the state permits dispatching new work.
    pub const fn can_receive_new_work(self) -> bool {
        matches!(self, Self::Reachable)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Worker capabilities, capacity, protocol range, and reconnect state.
pub struct WorkerHello {
    /// Stable identifier of the worker.
    pub worker_id: String,
    /// Identifier of the worker build.
    pub build_id: String,
    /// Optional deployment name advertised by the worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment: Option<String>,
    /// Stable identity of this worker process instance.
    #[serde(default)]
    pub worker_instance_id: String,
    /// Identifier of the current worker connection session.
    #[serde(default)]
    pub session_id: String,
    /// Digest identifying the worker's negotiated contract set.
    #[serde(default)]
    pub contract_digest: String,
    /// Capabilities supported by this worker.
    #[serde(default)]
    pub capabilities: BTreeSet<String>,
    /// Number of activations currently available for admission.
    pub available_slots: u32,
    /// Queues consumed by this worker.
    #[serde(default)]
    pub queues: BTreeSet<String>,
    /// Lowest protocol version supported by the worker.
    #[serde(default = "default_protocol_min")]
    pub protocol_min: u32,
    /// Highest protocol version supported by the worker.
    #[serde(default = "default_protocol_max")]
    pub protocol_max: u32,
    /// Operator manifests advertised for worker-side execution.
    #[serde(default)]
    pub operator_manifests: Vec<Value>,
    /// Workflow manifests advertised for worker-side execution.
    #[serde(default)]
    pub workflow_manifests: Vec<Value>,
    /// Runtime ports supported by the worker.
    #[serde(default)]
    pub ports: BTreeSet<String>,
    /// Whether the worker is draining and should not receive new work.
    #[serde(default)]
    pub draining: bool,
    /// Activation leases retained by the worker when it reconnects.
    #[serde(default)]
    pub reconnect_manifest: Vec<WorkerActivationReference>,
}

impl WorkerHello {
    /// Validates the identities, protocol range, manifests, and capacity metadata.
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate_bounded(&self.worker_id, "worker_id", 128)?;
        Component::validate_bounded(&self.build_id, "build_id", MAX_BUILD_ID_BYTES)?;
        if let Some(deployment) = &self.deployment {
            Component::validate_bounded(deployment, "deployment", 128)?;
        }
        let durable = self
            .capabilities
            .contains(DURABLE_WORKER_ACTIVATION_CAPABILITY);
        if durable {
            Component::validate_bounded(&self.worker_instance_id, "worker_instance_id", 256)?;
            Component::validate_bounded(&self.session_id, "session_id", 256)?;
            Component::validate_bounded(&self.contract_digest, "contract_digest", 128)?;
            if self.worker_instance_id.trim().is_empty()
                || self.session_id.trim().is_empty()
                || self.contract_digest.trim().is_empty()
            {
                return Err(CoreError::InvalidCommand { reason: "durable worker activation requires instance, session and contract identities"
                        .into(), });
            }
            if self.reconnect_manifest.len() > MAX_RECONNECT_MANIFEST_ENTRIES {
                return Err(CoreError::InvalidCommand {
                    reason: "worker reconnect manifest exceeds the durable activation limit".into(),
                });
            }
            let mut activation_ids = BTreeSet::new();
            for lease in &self.reconnect_manifest {
                Component::validate_bounded(&lease.activation_id, "activation_id", 256)?;
                Component::validate_bounded(
                    &lease.lease_token,
                    "lease_token",
                    MAX_LEASE_TOKEN_BYTES,
                )?;
                if lease.activation_id.trim().is_empty()
                    || lease.lease_token.trim().is_empty()
                    || lease.fence == 0
                    || !activation_ids.insert(&lease.activation_id)
                {
                    return Err(CoreError::InvalidCommand {
                        reason: "worker reconnect manifest contains an invalid or duplicate lease"
                            .into(),
                    });
                }
            }
        }
        if self.capabilities.len() > MAX_WORKER_CAPABILITIES {
            return Err(CoreError::InvalidCommand {
                reason: "worker has too many stream capabilities".into(),
            });
        }
        for capability in &self.capabilities {
            Component::validate_bounded(capability, "worker capability", 128)?;
        }
        if self.queues.len() > MAX_QUEUES {
            return Err(CoreError::InvalidCommand {
                reason: "worker advertises too many queues".into(),
            });
        }
        for queue in &self.queues {
            Component::validate_bounded(queue, "queue", MAX_QUEUE_NAME_BYTES)?;
        }
        if self.protocol_min == 0 || self.protocol_max < self.protocol_min {
            return Err(CoreError::InvalidCommand {
                reason: "worker protocol range is invalid".into(),
            });
        }
        for value in &self.operator_manifests {
            let manifest: OperatorManifest =
                serde_json::from_value(value.clone()).map_err(|_error| {
                    CoreError::InvalidCommand {
                        reason: format!(
                            "worker operator manifest is invalid: {error}",
                            error = "<redacted>"
                        ),
                    }
                })?;
            manifest.validate()?;
        }
        if self.ports.len() > MAX_WORKER_PORTS {
            return Err(CoreError::InvalidCommand {
                reason: "worker advertises too many ports".into(),
            });
        }
        for port in &self.ports {
            Component::validate_bounded(port, "worker port", 128)?;
        }
        Ok(())
    }

    /// Returns whether the worker advertises the stream activation capability.
    pub fn supports_stream_activation(&self) -> bool {
        self.capabilities.contains(STREAM_ACTIVATION_CAPABILITY)
    }

    /// Converts this hello into a registered deployment build in the supplied scope.
    pub fn deployment_build(
        &self,
        scope: ProductScope,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<DeploymentBuild, CoreError> {
        self.validate()?;
        let workflows =
            self.workflow_manifests
                .iter()
                .map(|value| {
                    let workflow: WorkflowManifest = serde_json::from_value(value.clone())
                        .map_err(|_| CoreError::InvalidCommand {
                            reason: "worker workflow manifest is invalid: <redacted>".into(),
                        })?;
                    Ok(SupportedWorkflow {
                        workflow_id: workflow.id,
                        version: workflow.version,
                        manifest_digest: workflow.manifest_digest,
                    })
                })
                .collect::<Result<Vec<_>, CoreError>>()?;
        let protocol_range = VersionRange::new(
            Version::new(self.protocol_min as u64, 0, 0),
            Version::new(self.protocol_max as u64 + 1, 0, 0),
        );
        let build = DeploymentBuild {
            deployment: DeploymentId::new(
                scope,
                self.deployment
                    .as_deref()
                    .unwrap_or(DEFAULT_DEPLOYMENT_NAME),
            )?,
            build_id: self.build_id.clone(),
            contract_digest: self.contract_digest.clone(),
            capabilities: self
                .capabilities
                .iter()
                .map(|value| Capability::new(value.clone()))
                .collect::<Result<_, _>>()?,
            workflows,
            protocol_range,
            state: BuildState::Registered,
            revision: 1,
            connected_workers: 0,
            created_at: now,
            updated_at: now,
        };
        build.validate()?;
        Ok(build)
    }

    /// Returns whether the worker supports durable activation leases.
    pub fn supports_durable_activation(&self) -> bool {
        self.capabilities
            .contains(DURABLE_WORKER_ACTIVATION_CAPABILITY)
    }

    /// Converts this hello into a validated worker descriptor at the supplied observation time.
    pub fn descriptor(
        &self,
        observed_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<WorkerDescriptor, CoreError> {
        let capabilities = self
            .capabilities
            .iter()
            .map(|value| Capability::new(value.clone()))
            .collect::<Result<_, _>>()?;
        let descriptor = WorkerDescriptor {
            worker_id: self.worker_id.clone(),
            generation: 1,
            build_id: self.build_id.clone(),
            available_slots: self.available_slots,
            active_leases: u32::try_from(self.reconnect_manifest.len()).unwrap_or(u32::MAX),
            labels: Default::default(),
            capabilities,
            ports: self.ports.clone(),
            protocol_range: VersionRange::new(
                Version::new(self.protocol_min as u64, 0, 0),
                Version::new(self.protocol_max as u64 + 1, 0, 0),
            ),
            scopes: Default::default(),
            capacity_class: "default".into(),
            engine_instance_id: None,
            engine_epoch: None,
            last_observed_at: observed_at,
            state: if self.draining {
                WorkerState::Draining
            } else {
                WorkerState::Active
            },
        };
        descriptor.validate()?;
        Ok(descriptor)
    }

    /// Returns an admission record when this worker matches the selector and queue.
    pub fn admit_against(
        &self,
        selector: &WorkerSelector,
        worker: &WorkerDescriptor,
        queue: &str,
    ) -> Result<Option<StreamWorkerAdmission>, CoreError> {
        self.validate()?;
        selector.validate()?;
        worker.validate()?;
        if !queue.is_empty() {
            Component::validate_bounded(queue, "queue", MAX_QUEUE_NAME_BYTES)?;
        }

        if !self.supports_stream_activation()
            || self.available_slots == 0 && self.reconnect_manifest.is_empty()
            || self.worker_id != worker.worker_id
            || !queue.is_empty() && !self.queues.contains(queue)
            || !WorkerSelector::match_selector(selector, worker).matched
        {
            return Ok(None);
        }

        let reachability = match worker.state {
            WorkerState::Active => Reachability::Reachable,
            WorkerState::Draining => Reachability::Draining,
            WorkerState::Unavailable | WorkerState::Stale => Reachability::Unreachable,
        };
        if !reachability.can_receive_new_work() {
            return Ok(None);
        }

        Ok(Some(StreamWorkerAdmission {
            worker_id: self.worker_id.clone(),
            build_id: self.build_id.clone(),
            queues: self.queues.clone(),
            available_slots: self.available_slots,
            reachability,
        }))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkflowManifest {
    id: String,
    version: String,
    manifest_digest: String,
}

fn default_protocol_min() -> u32 {
    1
}

fn default_protocol_max() -> u32 {
    1
}

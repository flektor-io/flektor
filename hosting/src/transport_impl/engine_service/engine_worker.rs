use crate::contracts::telemetry::Metrics;
use crate::engine_core::internal::{
    Activation, ActivationCompletion, ActivationReceipt, DeploymentBuild,
    DeploymentMutationIdentity, DeploymentRegistryPort, FlowControl, NodeContext, PlacementPort,
    ProductScope, Reachability, Scope, StreamWorkerAdmission, WorkerActivationReference,
    WorkerHello, WorkerSelector,
};
use async_trait::async_trait;
use futures::Stream;
use std::fmt::Display as FmtDisplay;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;
use std::{collections::BTreeSet, pin::Pin, sync::Arc};

use crate::transport_impl::engine_service::{
    EngineStreamCommand, EngineStreamEvent, EngineTraceContext,
};
use tracing::info;

#[derive(Debug, Clone)]
/// Request used to open a worker activation stream.
pub struct WorkerActivationStreamRequest {
    /// Worker identity, protocol capabilities, and reconnect state.
    pub hello: WorkerHello,
    /// Queue the worker is requesting to consume.
    pub queue: String,
    /// Placement constraints applied to this worker session.
    pub selector: WorkerSelector,
    /// Admission state used to register the worker with placement.
    pub admission: StreamWorkerAdmission,
    /// Optional trace context propagated from the stream request.
    pub trace_context: Option<EngineTraceContext>,
}

#[derive(Debug, Clone)]
/// Engine-selected placement and capacity bound for an admitted worker.
pub struct WorkerActivationBinding {
    /// Queue assigned to this worker session.
    pub queue: String,
    /// Placement selector accepted for this session.
    pub selector: WorkerSelector,
    /// Worker state registered with the placement service.
    pub admission: StreamWorkerAdmission,
    /// Maximum number of leases this worker may hold, including reconnects.
    pub max_worker_slots: u32,
    /// Deployment build pinned for this worker, when deployment pinning is enabled.
    pub deployment_build: Option<DeploymentBuild>,
}

/// Admission and lifecycle hooks used by the engine worker stream handler.
#[async_trait]
pub trait WorkerActivationAdmission: Send + Sync {
    /// Registers a worker hello and returns its stream binding when it is eligible.
    async fn admit(&self, hello: &WorkerHello) -> Result<Option<WorkerActivationBinding>, String>;

    /// Registers a worker against a specific engine identity and epoch.
    async fn admit_for_engine(
        &self,
        hello: &WorkerHello,
        _engine_instance_id: &str,
        _engine_epoch: u64,
    ) -> Result<Option<WorkerActivationBinding>, String> {
        self.admit(hello).await
    }

    /// Updates worker capacity and draining state after a heartbeat.
    async fn heartbeat(
        &self,
        _hello: &WorkerHello,
        _available_slots: u32,
        _active_leases: u32,
        _draining: bool,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Removes or marks the worker session as disconnected.
    async fn goodbye(&self, _hello: &WorkerHello) -> Result<(), String> {
        Ok(())
    }
}

pub struct PlacementWorkerAdmission {
    placement: Arc<dyn PlacementPort>,
    context: NodeContext,
    selector: WorkerSelector,
    queue: String,
    max_worker_slots: u32,
    scopes: BTreeSet<Scope>,
    deployment_registry: Option<Arc<dyn DeploymentRegistryPort>>,
    deployment_scope: ProductScope,
}

pub struct DirectWorkerAdmission {
    queue: String,
}

impl DirectWorkerAdmission {
    pub fn new(queue: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
        }
    }
}

#[async_trait]
impl WorkerActivationAdmission for DirectWorkerAdmission {
    async fn admit(&self, hello: &WorkerHello) -> Result<Option<WorkerActivationBinding>, String> {
        hello.validate().map_err(|error| error.to_string())?;
        if !hello.supports_stream_activation()
            || !hello.supports_durable_activation()
            || hello.available_slots == 0 && hello.reconnect_manifest.is_empty()
            || (!self.queue.is_empty() && !hello.queues.contains(&self.queue))
        {
            return Ok(None);
        }
        Ok(Some(WorkerActivationBinding {
            queue: self.queue.clone(),
            selector: WorkerSelector::default(),
            admission: StreamWorkerAdmission {
                worker_id: hello.worker_id.clone(),
                build_id: hello.build_id.clone(),
                queues: hello.queues.clone(),
                available_slots: hello.available_slots,
                reachability: Reachability::Reachable,
            },
            max_worker_slots: hello
                .available_slots
                .saturating_add(u32::try_from(hello.reconnect_manifest.len()).unwrap_or(u32::MAX)),
            deployment_build: None,
        }))
    }
}

impl PlacementWorkerAdmission {
    pub fn new(
        placement: Arc<dyn PlacementPort>,
        context: NodeContext,
        selector: WorkerSelector,
        queue: impl Into<String>,
    ) -> Self {
        Self {
            placement,
            context,
            selector,
            queue: queue.into(),
            max_worker_slots: u32::MAX,
            scopes: BTreeSet::new(),
            deployment_registry: None,
            deployment_scope: ProductScope::default(),
        }
    }

    pub fn with_capacity_policy(mut self, max_worker_slots: u32, scopes: BTreeSet<Scope>) -> Self {
        self.max_worker_slots = max_worker_slots.max(1);
        self.scopes = scopes;
        self
    }

    pub fn with_deployment_registry(
        mut self,
        registry: Arc<dyn DeploymentRegistryPort>,
        scope: ProductScope,
    ) -> Self {
        self.deployment_registry = Some(registry);
        self.deployment_scope = scope;
        self
    }

    async fn admit_with_engine_identity(
        &self,
        hello: &WorkerHello,
        engine_identity: Option<(&str, u64)>,
    ) -> Result<Option<WorkerActivationBinding>, String> {
        let mut effective_hello = hello.clone();
        let reconnecting = u32::try_from(hello.reconnect_manifest.len()).unwrap_or(u32::MAX);
        effective_hello.available_slots = hello
            .available_slots
            .min(self.max_worker_slots.saturating_sub(reconnecting));
        match engine_identity {
            Some((engine_instance_id, engine_epoch)) => {
                self.placement
                    .register_hello_for_engine(
                        &self.context,
                        &effective_hello,
                        &self.scopes,
                        engine_instance_id,
                        engine_epoch,
                    )
                    .await
            }
            None => {
                self.placement
                    .register_hello(&self.context, &effective_hello, &self.scopes)
                    .await
            }
        }
        .map_err(|error| error.to_string())?;
        let deployment_build = if let Some(registry) = &self.deployment_registry {
            let Some((engine_instance_id, engine_epoch)) = engine_identity else {
                return Err("deployment registration requires active engine membership".into());
            };
            let build = effective_hello
                .deployment_build(self.deployment_scope.clone(), chrono::Utc::now())
                .map_err(|error| error.to_string())?;
            let session_id = if effective_hello.session_id.is_empty() {
                if effective_hello.worker_instance_id.is_empty() {
                    &effective_hello.worker_id
                } else {
                    &effective_hello.worker_instance_id
                }
            } else {
                &effective_hello.session_id
            };
            Some(
                registry
                    .register_worker_build(
                        &self.context,
                        build,
                        &effective_hello.worker_id,
                        session_id,
                        &DeploymentMutationIdentity {
                            engine_instance_id: engine_instance_id.to_owned(),
                            engine_epoch,
                        },
                    )
                    .await
                    .map_err(|error| error.to_string())?,
            )
        } else {
            None
        };
        Metrics::placement_observed(&effective_hello.worker_id);
        info!(event = "placement_worker_registered");
        let admission = self
            .placement
            .admit_stream_worker(&self.context, &effective_hello, &self.selector, &self.queue)
            .await
            .map_err(|error| error.to_string())?;
        Ok(admission.map(|admission| WorkerActivationBinding {
            queue: self.queue.clone(),
            selector: self.selector.clone(),
            admission,
            max_worker_slots: self.max_worker_slots,
            deployment_build,
        }))
    }
}

#[async_trait]
impl WorkerActivationAdmission for PlacementWorkerAdmission {
    async fn admit(&self, hello: &WorkerHello) -> Result<Option<WorkerActivationBinding>, String> {
        self.admit_with_engine_identity(hello, None).await
    }

    async fn admit_for_engine(
        &self,
        hello: &WorkerHello,
        engine_instance_id: &str,
        engine_epoch: u64,
    ) -> Result<Option<WorkerActivationBinding>, String> {
        self.admit_with_engine_identity(hello, Some((engine_instance_id, engine_epoch)))
            .await
    }

    async fn heartbeat(
        &self,
        hello: &WorkerHello,
        available_slots: u32,
        active_leases: u32,
        draining: bool,
    ) -> Result<(), String> {
        self.placement
            .observe_capacity(
                &self.context,
                &hello.worker_id,
                available_slots.min(self.max_worker_slots),
                active_leases,
                draining,
                chrono::Utc::now(),
            )
            .await
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    async fn goodbye(&self, hello: &WorkerHello) -> Result<(), String> {
        self.placement
            .set_draining(&self.context, &hello.worker_id, true)
            .await
            .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex};
    use std::time::Duration as TimeDuration;

    use async_trait::async_trait;

    use super::{PlacementWorkerAdmission, WorkerActivationAdmission};
    use crate::engine_core::internal::{
        CoreError, DURABLE_WORKER_ACTIVATION_CAPABILITY, NodeContext, PlacementPort,
        STREAM_ACTIVATION_CAPABILITY, Scope, SelectorFingerprint, WorkerActivationReference,
        WorkerDescriptor, WorkerHello, WorkerSelector, WorkerState,
    };

    #[derive(Default)]
    struct PlacementProbe {
        descriptor: Mutex<Option<WorkerDescriptor>>,
        observed_capacity: Mutex<Option<(u32, u32, bool)>>,
    }

    #[async_trait]
    impl PlacementPort for PlacementProbe {
        async fn register(
            &self,
            _context: &NodeContext,
            descriptor: WorkerDescriptor,
        ) -> Result<(), CoreError> {
            *self.descriptor.lock().expect("descriptor lock") = Some(descriptor);
            Ok(())
        }

        async fn observe(
            &self,
            _context: &NodeContext,
            _worker_id: &str,
            _at: chrono::DateTime<chrono::Utc>,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn observe_capacity(
            &self,
            _context: &NodeContext,
            _worker_id: &str,
            available_slots: u32,
            active_leases: u32,
            draining: bool,
            _at: chrono::DateTime<chrono::Utc>,
        ) -> Result<(), CoreError> {
            *self.observed_capacity.lock().expect("capacity lock") =
                Some((available_slots, active_leases, draining));
            Ok(())
        }

        async fn set_draining(
            &self,
            _context: &NodeContext,
            _worker_id: &str,
            _draining: bool,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn candidates(
            &self,
            _context: &NodeContext,
            _selector: &WorkerSelector,
        ) -> Result<Vec<WorkerDescriptor>, CoreError> {
            Ok(self
                .descriptor
                .lock()
                .expect("descriptor lock")
                .clone()
                .into_iter()
                .collect())
        }

        async fn descriptor(
            &self,
            _context: &NodeContext,
            worker_id: &str,
        ) -> Result<Option<WorkerDescriptor>, CoreError> {
            Ok(self
                .descriptor
                .lock()
                .expect("descriptor lock")
                .clone()
                .filter(|descriptor| descriptor.worker_id == worker_id))
        }

        async fn workers(
            &self,
            _context: &NodeContext,
        ) -> Result<Vec<WorkerDescriptor>, CoreError> {
            Ok(self
                .descriptor
                .lock()
                .expect("descriptor lock")
                .clone()
                .into_iter()
                .collect())
        }

        async fn scan_stale(
            &self,
            _context: &NodeContext,
            _now: chrono::DateTime<chrono::Utc>,
            _threshold: TimeDuration,
        ) -> Result<Vec<WorkerDescriptor>, CoreError> {
            Ok(Vec::new())
        }

        async fn recover_stale(
            &self,
            context: &NodeContext,
            worker_id: &str,
            _expected_generation: u64,
            _at: chrono::DateTime<chrono::Utc>,
        ) -> Result<WorkerDescriptor, CoreError> {
            self.descriptor(context, worker_id)
                .await?
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "worker is not registered".into(),
                })
        }

        async fn notify_on_compatible(
            &self,
            _context: &NodeContext,
            _fingerprint: &SelectorFingerprint,
            _selector: &WorkerSelector,
        ) -> Result<(), CoreError> {
            Ok(())
        }
    }

    fn worker_hello() -> WorkerHello {
        WorkerHello {
            worker_id: "worker-1".into(),
            build_id: "build-1".into(),
            deployment: None,
            worker_instance_id: "instance-1".into(),
            session_id: "session-1".into(),
            contract_digest: "sha256:contract".into(),
            capabilities: [
                DURABLE_WORKER_ACTIVATION_CAPABILITY.into(),
                STREAM_ACTIVATION_CAPABILITY.into(),
            ]
            .into_iter()
            .collect(),
            available_slots: 12,
            queues: ["queue-1".into()].into_iter().collect(),
            protocol_min: 1,
            protocol_max: 1,
            operator_manifests: Vec::new(),
            workflow_manifests: Vec::new(),
            ports: BTreeSet::new(),
            draining: false,
            reconnect_manifest: Vec::<WorkerActivationReference>::new(),
        }
    }

    #[tokio::test]
    async fn declared_slots_above_the_cap_are_clamped_before_placement_admission() {
        // Arrange
        let placement = Arc::new(PlacementProbe::default());
        let scope = Scope::new("tenant-1").expect("scope");
        let admission = PlacementWorkerAdmission::new(
            placement.clone(),
            NodeContext::new(),
            WorkerSelector::default(),
            "queue-1",
        )
        .with_capacity_policy(3, [scope.clone()].into_iter().collect());

        // Act
        let binding = admission
            .admit(&worker_hello())
            .await
            .expect("admission result")
            .expect("worker admitted");
        let descriptor = placement
            .descriptor(&NodeContext::new(), "worker-1")
            .await
            .expect("descriptor result")
            .expect("registered descriptor");

        // Assert
        assert_eq!(binding.admission.available_slots, 3);
        assert_eq!(descriptor.available_slots, 3);
        assert!(descriptor.scopes.contains(&scope));
        assert_eq!(descriptor.state, WorkerState::Active);
    }

    #[tokio::test]
    async fn placement_admission_records_the_accepting_engine_epoch() {
        // Arrange
        let placement = Arc::new(PlacementProbe::default());
        let admission = PlacementWorkerAdmission::new(
            placement.clone(),
            NodeContext::new(),
            WorkerSelector::default(),
            "queue-1",
        );

        // Act
        let binding = admission
            .admit_for_engine(&worker_hello(), "engine-1/boot-1", 7)
            .await
            .expect("admission result");
        let descriptor = placement
            .descriptor(&NodeContext::new(), "worker-1")
            .await
            .expect("descriptor result")
            .expect("registered descriptor");

        // Assert
        assert!(binding.is_some());
        assert_eq!(
            descriptor.engine_instance_id.as_deref(),
            Some("engine-1/boot-1")
        );
        assert_eq!(descriptor.engine_epoch, Some(7));
    }

    #[tokio::test]
    async fn heartbeat_capacity_is_clamped_and_active_leases_are_observed() {
        // Arrange
        let placement = Arc::new(PlacementProbe::default());
        let admission = PlacementWorkerAdmission::new(
            placement.clone(),
            NodeContext::new(),
            WorkerSelector::default(),
            "queue-1",
        )
        .with_capacity_policy(3, BTreeSet::new());
        let hello = worker_hello();

        // Act
        admission
            .heartbeat(&hello, 12, 7, true)
            .await
            .expect("heartbeat");

        // Assert
        assert_eq!(
            *placement.observed_capacity.lock().expect("capacity lock"),
            Some((3, 7, true))
        );
    }
}

#[derive(Debug, Clone)]
/// Control commands sent over the worker activation stream.
pub enum WorkerActivationCommand {
    /// Grants or revokes activation credit for the worker stream.
    FlowControl(FlowControl),
    /// Acknowledges receipt of an activation or control frame.
    Receipt(ActivationReceipt),
    /// Reports the terminal outcome of an activation.
    Completion(ActivationCompletion),
    /// Reports current worker capacity and in-flight leases.
    Heartbeat {
        /// Stable worker identity.
        worker_id: String,
        /// Identity of this worker process instance.
        worker_instance_id: String,
        /// Identity of the current authenticated stream session.
        session_id: String,
        /// Number of additional activations this worker can accept.
        available_slots: u32,
        /// Whether the worker is draining and should receive no new work.
        draining: bool,
        /// Activations currently leased to the worker.
        active_leases: Vec<WorkerActivationReference>,
        /// Digest of the active lease manifest used for reconnect reconciliation.
        active_leases_digest: String,
    },
    /// Announces that this worker session is ending.
    Goodbye {
        /// Stable worker identity.
        worker_id: String,
        /// Identity of this worker process instance.
        worker_instance_id: String,
        /// Identity of the current authenticated stream session.
        session_id: String,
        /// Safe reason for closing the session.
        reason: String,
    },
    /// Cancels a previously issued activation lease.
    Cancel {
        /// Identifier of the cancelled activation.
        activation_id: String,
        /// Lease token associated with the activation.
        lease_token: String,
        /// Fencing value associated with the lease.
        fence: u64,
        /// Safe cancellation reason supplied by the engine.
        reason: String,
    },
}

#[derive(Debug, Clone)]
pub enum WorkerActivationEvent {
    Activation(Activation),
    Receipt(ActivationReceipt),
    FlowControl(FlowControl),
    Cancel {
        activation_id: String,
        lease_token: String,
        fence: u64,
        reason: String,
    },
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerStreamErrorKind {
    Transport,
    Decode,
    Protocol,
    Fencing,
    Transient,
    Internal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerStreamError {
    pub code: &'static str,
    pub kind: WorkerStreamErrorKind,
    pub retryable: bool,
    pub terminal: bool,
    pub message: String,
}

impl WorkerStreamError {
    pub fn transport(message: impl Into<String>) -> Self {
        Self {
            code: "worker_stream_transport",
            kind: WorkerStreamErrorKind::Transport,
            retryable: true,
            terminal: false,
            message: message.into(),
        }
    }

    pub fn decode(message: impl Into<String>) -> Self {
        Self {
            code: "worker_stream_decode",
            kind: WorkerStreamErrorKind::Decode,
            retryable: false,
            terminal: true,
            message: message.into(),
        }
    }

    pub fn protocol(message: impl Into<String>) -> Self {
        Self {
            code: "worker_stream_protocol",
            kind: WorkerStreamErrorKind::Protocol,
            retryable: false,
            terminal: true,
            message: message.into(),
        }
    }
}

impl FmtDisplay for WorkerStreamError {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
        write!(formatter, "{}: <redacted>", self.code)
    }
}

#[derive(Debug, Clone)]
pub struct EngineStreamChunk {
    pub stream_id: Option<String>,
    pub sequence: u64,
    pub payload: Vec<u8>,
    pub final_chunk: bool,
    pub checksum: Option<String>,
    pub error: Option<String>,
}

pub type EngineStream = Pin<Box<dyn Stream<Item = Result<EngineStreamChunk, String>> + Send>>;
pub type EngineDuplexCommands =
    Pin<Box<dyn Stream<Item = Result<EngineStreamCommand, String>> + Send>>;
pub type EngineDuplexEvents = Pin<Box<dyn Stream<Item = Result<EngineStreamEvent, String>> + Send>>;
pub type WorkerActivationStream = Pin<Box<dyn Stream<Item = Result<Activation, String>> + Send>>;
pub type WorkerActivationCommands =
    Pin<Box<dyn Stream<Item = Result<WorkerActivationCommand, WorkerStreamError>> + Send>>;
pub type WorkerActivationEvents =
    Pin<Box<dyn Stream<Item = Result<WorkerActivationEvent, String>> + Send>>;

mod broker;
pub(super) use broker::BrokerCommand;
pub use broker::BrokerSelectionFixture;
pub use broker::{GraphNodeActivationBroker, WorkerActivationBroker};

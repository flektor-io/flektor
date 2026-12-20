//! Durable worker activation broker and cancellation-safe delivery lifecycle.

use super::super::{error_envelope, remaining_duration};
use crate::contracts::ports;
use crate::contracts::ports::{RevocationList, RevocationSnapshot, WorkerSessionRevocationPort};
use crate::contracts::telemetry::Metrics;
#[cfg(not(test))]
use crate::engine_core::internal::DurableActivationLease;
use crate::engine_core::internal::{
    Activation, ActivationCompletion, ActivationIntent, ActivationOutcome, ActivationReceipt,
    CoreError, DEFAULT_ACTIVATION_LEASE_MS, DURABLE_ACTIVATION_DEPLOYMENT_PIN_CAPABILITY,
    DURABLE_WORKER_ACTIVATION_CAPABILITY, DeploymentBuild, DurableActivationCancelRequest,
    DurableActivationClaimRequest, DurableActivationError, DurableActivationPort,
    DurableActivationRecord, DurableActivationReleaseRequest, DurableActivationRenewal,
    DurableActivationState, DurableActivationStatus, GraphNodeActivationPort,
    GraphNodeActivationRequest, GraphNodeActivationResponse, GraphNodeResult,
    MAX_ACTIVATION_TASK_BYTES, SemanticCommitRequest, WorkerActivationPort,
    WorkerActivationReference, WorkerActivationResult, WorkerHello,
};
use crate::engine_core::internal::{DurableActivationReconcileRequest, RolloutDecision};
use crate::transport_impl::{engine_service, flektor_engine_v1};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flektor_runtime::local::VolatileDurableActivationStore;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::future::pending as FuturePending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::runtime::Handle as RuntimeHandle;
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use tokio::time::Instant as TimeInstant;
use tokio::time::Instant;
use tokio::time::interval as TimeInterval;
use tokio::time::sleep as TimeSleep;
use tokio::time::sleep_until as TimeSleepUntil;
use tonic::Status;
use tracing::warn;

const ACTIVATION_STATUS_POLL_INTERVAL: Duration = Duration::from_secs(1);

pub enum BrokerCommand {
    Activation(Activation),
    Cancel {
        activation_id: String,
        lease_token: String,
        fence: u64,
        reason: String,
    },
}

struct BrokerSession {
    sender: mpsc::Sender<BrokerCommand>,
    hello: WorkerHello,
    max_slots: u32,
    in_flight: u32,
    deployment_build: Option<DeploymentBuild>,
}

type CreditStallKey = (String, String, &'static str);

struct CreditStall {
    started_at: Instant,
    activation_ids: BTreeSet<String>,
}

struct PendingActivation {
    worker_id: String,
    session_id: String,
    lease_token: String,
    fence: u64,
    sender: oneshot::Sender<ActivationCompletion>,
}

enum ActivationWaitOutcome {
    Completed(ActivationCompletion),
    Terminal(Box<flektor_engine_v1::ActivateWorkloadResponse>),
}

struct ActivationWaitLease<'a> {
    worker_id: &'a str,
    session_id: &'a str,
    activation_id: &'a str,
    lease_token: &'a str,
    fence: u64,
    lease_expires_at: DateTime<Utc>,
    sender: &'a mpsc::Sender<BrokerCommand>,
}

struct ActivationWaitContext<'a> {
    request: &'a flektor_engine_v1::ActivateWorkloadRequest,
    intent: &'a ActivationIntent,
    lease: ActivationWaitLease<'a>,
    cancellation: &'a mut ActivationCancellation,
}

struct ActivationCancellation {
    broker: WorkerActivationBroker,
    worker_id: String,
    session_id: String,
    activation_id: String,
    lease_token: String,
    fence: u64,
    sender: mpsc::Sender<BrokerCommand>,
    active: bool,
}

impl ActivationCancellation {
    fn new(
        broker: WorkerActivationBroker,
        worker_id: String,
        session_id: String,
        activation_id: String,
        lease_token: String,
        fence: u64,
        sender: mpsc::Sender<BrokerCommand>,
    ) -> Self {
        Self {
            broker,
            worker_id,
            session_id,
            activation_id,
            lease_token,
            fence,
            sender,
            active: true,
        }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for ActivationCancellation {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let broker = self.broker.clone();
        let worker_id = self.worker_id.clone();
        let session_id = self.session_id.clone();
        let activation_id = self.activation_id.clone();
        let lease_token = self.lease_token.clone();
        let sender = self.sender.clone();
        let fence = self.fence;
        let future = async move {
            broker
                .cancel_pending(
                    &worker_id,
                    &sender,
                    DurableActivationCancelRequest {
                        activation_id,
                        session_id,
                        lease_token,
                        fence,
                        reason: "activation request was cancelled".into(),
                    },
                )
                .await;
        };
        if let Ok(handle) = RuntimeHandle::try_current() {
            handle.spawn(future);
        }
    }
}

struct CreditStallCancellation {
    broker: WorkerActivationBroker,
    activation_id: String,
}

impl CreditStallCancellation {
    fn new(broker: WorkerActivationBroker, activation_id: String) -> Self {
        Self {
            broker,
            activation_id,
        }
    }
}

impl Drop for CreditStallCancellation {
    fn drop(&mut self) {
        let broker = self.broker.clone();
        let activation_id = self.activation_id.clone();
        if let Ok(handle) = RuntimeHandle::try_current() {
            handle.spawn(async move {
                broker.clear_credit_stall_activation(&activation_id).await;
            });
        }
    }
}

#[cfg(not(test))]
struct UnavailableDurableActivationPort;

#[cfg(not(test))]
#[async_trait]
impl DurableActivationPort for UnavailableDurableActivationPort {
    async fn enqueue(
        &self,
        _intent: ActivationIntent,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "durable activation authority is not configured".into(),
        ))
    }

    async fn claim_batch(
        &self,
        _request: DurableActivationClaimRequest,
    ) -> Result<Vec<DurableActivationLease>, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "durable activation authority is not configured".into(),
        ))
    }

    async fn reconcile(
        &self,
        _request: DurableActivationReconcileRequest,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "durable activation authority is not configured".into(),
        ))
    }

    async fn accept(
        &self,
        _receipt: ActivationReceipt,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "durable activation authority is not configured".into(),
        ))
    }

    async fn renew(
        &self,
        _renewal: DurableActivationRenewal,
    ) -> Result<DurableActivationLease, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "durable activation authority is not configured".into(),
        ))
    }

    async fn complete(
        &self,
        _completion: ActivationCompletion,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "durable activation authority is not configured".into(),
        ))
    }

    async fn cancel(
        &self,
        _request: DurableActivationCancelRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "durable activation authority is not configured".into(),
        ))
    }

    async fn release(
        &self,
        _request: DurableActivationReleaseRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "durable activation authority is not configured".into(),
        ))
    }

    async fn recover_expired(
        &self,
        _limit: usize,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "durable activation authority is not configured".into(),
        ))
    }

    async fn mark_semantic_committed(
        &self,
        _request: SemanticCommitRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "durable activation authority is not configured".into(),
        ))
    }

    async fn purge_terminal(
        &self,
        _retention: chrono::Duration,
        _limit: usize,
    ) -> Result<u64, DurableActivationError> {
        Err(DurableActivationError::Unavailable(
            "durable activation authority is not configured".into(),
        ))
    }
}

#[derive(Clone)]
pub struct WorkerActivationBroker {
    sessions: Arc<Mutex<BTreeMap<String, BrokerSession>>>,
    sessions_revision: watch::Sender<u64>,
    pending: Arc<Mutex<BTreeMap<String, PendingActivation>>>,
    credit_stalls: Arc<Mutex<BTreeMap<CreditStallKey, CreditStall>>>,
    authority: Arc<dyn DurableActivationPort>,
    volatile_authority: Option<VolatileDurableActivationStore>,
    engine_instance_id: String,
    engine_epoch: u64,
    revocations: Arc<RevocationList>,
    admission_closed: Arc<AtomicBool>,
}

/// A deterministic in-memory fixture for measuring the worker-selection step.
#[doc(hidden)]
pub struct BrokerSelectionFixture {
    sessions: BTreeMap<String, BrokerSession>,
    request: flektor_engine_v1::ActivateWorkloadRequest,
}

impl BrokerSelectionFixture {
    /// Builds matching worker sessions and a valid task payload of the requested size.
    pub fn new(worker_count: usize, task_payload_bytes: usize) -> Result<Self, &'static str> {
        if worker_count == 0 {
            return Err("worker selection requires at least one worker");
        }
        let task_prefix = br#"{"operatorKind":"benchmark","pad":""#;
        let task_suffix = b"\"}";
        let padding_bytes = task_payload_bytes
            .checked_sub(task_prefix.len() + task_suffix.len())
            .ok_or("worker selection payload is too small")?;
        let mut task = Vec::with_capacity(task_payload_bytes);
        task.extend_from_slice(task_prefix);
        task.resize(task.len() + padding_bytes, b'x');
        task.extend_from_slice(task_suffix);
        if task.len() != task_payload_bytes {
            return Err("worker selection payload has an unexpected size");
        }
        if serde_json::from_slice::<serde_json::Value>(&task).is_err() {
            return Err("worker selection payload is not valid JSON");
        }

        let mut sessions = BTreeMap::new();
        for index in 0..worker_count {
            let worker_id = format!("worker-{index:04}");
            let (sender, _receiver) = mpsc::channel(1);
            sessions.insert(
                worker_id.clone(),
                BrokerSession {
                    sender,
                    hello: WorkerHello {
                        worker_id,
                        build_id: "benchmark-build".into(),
                        deployment: None,
                        worker_instance_id: "benchmark-instance".into(),
                        session_id: format!("session-{index:04}"),
                        contract_digest: "sha256:benchmark".into(),
                        capabilities: Default::default(),
                        available_slots: 1,
                        queues: Default::default(),
                        protocol_min: 1,
                        protocol_max: 1,
                        operator_manifests: vec![serde_json::json!({"kind": "benchmark"})],
                        workflow_manifests: vec![],
                        ports: Default::default(),
                        draining: false,
                        reconnect_manifest: vec![],
                    },
                    max_slots: 1,
                    in_flight: 0,
                    deployment_build: None,
                },
            );
        }

        Ok(Self {
            sessions,
            request: flektor_engine_v1::ActivateWorkloadRequest {
                task,
                queue: String::new(),
                worker_id: String::new(),
                deadline_ms: 0,
                request_id: "benchmark-activation".into(),
                correlation_id: String::new(),
                idempotency_key: "benchmark-activation".into(),
                attempt: 1,
                manifest_digest: String::new(),
                required_capabilities: vec![],
                required_ports: vec![],
                activation_id: "benchmark-activation".into(),
            },
        })
    }

    /// Runs the same candidate filter and load ordering as activation delivery.
    pub fn select(&mut self) -> Option<String> {
        let task = serde_json::from_slice::<Value>(&self.request.task).ok();
        select_worker_session(&mut self.sessions, &self.request, task.as_ref(), None)
            .map(|(worker_id, _session)| worker_id.clone())
    }
}

#[derive(Clone)]
pub struct GraphNodeActivationBroker {
    broker: Arc<WorkerActivationBroker>,
}

impl GraphNodeActivationBroker {
    pub fn new(broker: Arc<WorkerActivationBroker>) -> Self {
        Self { broker }
    }

    async fn activate_graph(
        &self,
        request: GraphNodeActivationRequest,
        deployment_pin: Option<RolloutDecision>,
    ) -> Result<GraphNodeActivationResponse, CoreError> {
        let task_contract = request.task;
        task_contract
            .validate()
            .map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        let task =
            serde_json::to_vec(&task_contract).map_err(|_error| CoreError::InvalidCommand {
                reason: format!("encode graph node task: {error}", error = "<redacted>"),
            })?;
        let activation_id = request.activation_id;
        let intent = ActivationIntent {
            activation_id: activation_id.clone(),
            idempotency_key: activation_id.clone(),
            task,
            queue: request.queue,
            worker_id: None,
            deadline_ms: request.deadline_ms,
            correlation_id: Some(task_contract.execution_id.clone()),
            attempt: task_contract.attempt,
            manifest_digest: None,
            required_capabilities: task_contract.required_capabilities.clone(),
            required_ports: request.required_ports,
            deployment_pin,
        };
        let response = self
            .broker
            .activate_pending(intent)
            .await
            .map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
        if let Some(error) = response.error {
            return Err(CoreError::Message {
                message: format!(
                    "remote graph node worker failed [{}]: {}",
                    error.code, "<redacted>"
                ),
            });
        }
        let result: GraphNodeResult =
            serde_json::from_slice(&response.result).map_err(|_error| {
                CoreError::InvalidCommand {
                    reason: format!(
                        "decode graph node completion: {error}",
                        error = "<redacted>"
                    ),
                }
            })?;
        if response.activation_id != activation_id || response.fence != result.fence {
            return Err(CoreError::InvalidCommand {
                reason: "graph node completion fence does not match the durable activation".into(),
            });
        }
        result.validate_for(&task_contract, &activation_id, response.fence)?;
        Ok(GraphNodeActivationResponse {
            result,
            delivery_attempt: response.delivery_attempt,
        })
    }
}

#[async_trait]
impl GraphNodeActivationPort for GraphNodeActivationBroker {
    async fn activate(
        &self,
        request: GraphNodeActivationRequest,
    ) -> Result<GraphNodeActivationResponse, CoreError> {
        self.activate_graph(request, None).await
    }

    async fn activate_with_deployment_pin(
        &self,
        request: GraphNodeActivationRequest,
        deployment_pin: Option<RolloutDecision>,
    ) -> Result<GraphNodeActivationResponse, CoreError> {
        self.activate_graph(request, deployment_pin).await
    }
}

#[async_trait]
impl WorkerActivationPort for WorkerActivationBroker {
    async fn activate(
        &self,
        intent: ActivationIntent,
    ) -> Result<WorkerActivationResult, CoreError> {
        intent
            .validate()
            .map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        let response = if intent.deployment_pin.is_some() {
            self.activate_pending(intent.clone()).await
        } else {
            self.activate(flektor_engine_v1::ActivateWorkloadRequest {
                task: intent.task.clone(),
                queue: intent.queue.clone(),
                worker_id: intent.worker_id.clone().unwrap_or_default(),
                deadline_ms: intent.deadline_ms,
                request_id: intent.activation_id.clone(),
                correlation_id: intent.correlation_id.clone().unwrap_or_default(),
                idempotency_key: intent.idempotency_key.clone(),
                attempt: intent.attempt,
                manifest_digest: intent.manifest_digest.clone().unwrap_or_default(),
                required_capabilities: intent.required_capabilities.iter().cloned().collect(),
                required_ports: intent.required_ports.iter().cloned().collect(),
                activation_id: intent.activation_id.clone(),
            })
            .await
        }
        .map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;
        if response.activation_id != intent.activation_id
            || response.idempotency_key != intent.idempotency_key
            || response.fence == 0
            || response.delivery_attempt == 0
        {
            return Err(CoreError::InvalidCommand {
                reason: "worker activation result does not match its durable intent".into(),
            });
        }
        let outcome = match response.error {
            Some(error) => {
                let envelope = engine_service::decode_worker_error(error).map_err(|error| {
                    CoreError::InvalidCommand {
                        reason: error.message().to_owned(),
                    }
                })?;
                ActivationOutcome::Failed(Box::new(envelope))
            }
            None => ActivationOutcome::Succeeded(response.result),
        };
        Ok(WorkerActivationResult {
            activation_id: response.activation_id,
            delivery_attempt: response.delivery_attempt,
            fence: response.fence,
            outcome,
        })
    }
}

impl WorkerActivationBroker {
    #[cfg(feature = "memory-diagnostics")]
    #[doc(hidden)]
    pub async fn memory_snapshot(&self) -> (usize, usize, usize) {
        let sessions = self.sessions.lock().await.len();
        let pending_activations = self.pending.lock().await.len();
        let credit_stalls = self.credit_stalls.lock().await.len();
        (sessions, pending_activations, credit_stalls)
    }

    pub fn new() -> Self {
        #[cfg(test)]
        {
            Self::with_port(Arc::new(VolatileDurableActivationStore::new()))
        }
        #[cfg(not(test))]
        {
            Self::with_port(Arc::new(UnavailableDurableActivationPort))
        }
    }

    /// Creates an explicitly volatile broker for stateless, single-process hosts.
    ///
    /// This authority does not declare durable recovery capabilities and must not be used by a
    /// production durable composition.
    pub fn volatile() -> Self {
        let authority = VolatileDurableActivationStore::new();
        Self {
            volatile_authority: Some(authority.clone()),
            ..Self::with_port(Arc::new(authority))
        }
    }

    pub fn with_port(authority: Arc<dyn DurableActivationPort>) -> Self {
        Self::with_port_and_revocations(authority, Arc::new(RevocationList::default()))
    }

    pub fn with_port_and_revocations(
        authority: Arc<dyn DurableActivationPort>,
        revocations: Arc<RevocationList>,
    ) -> Self {
        Self {
            sessions: Arc::new(Mutex::new(BTreeMap::new())),
            sessions_revision: watch::channel(0).0,
            pending: Arc::new(Mutex::new(BTreeMap::new())),
            credit_stalls: Arc::new(Mutex::new(BTreeMap::new())),
            authority,
            volatile_authority: None,
            engine_instance_id: "engine-local".into(),
            engine_epoch: 1,
            revocations,
            admission_closed: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn revocation_list(&self) -> Arc<RevocationList> {
        Arc::clone(&self.revocations)
    }

    pub async fn restore_revocations(&self, snapshot: RevocationSnapshot) -> Result<(), CoreError> {
        self.revocations
            .restore(snapshot, Utc::now())
            .map_err(|_| CoreError::AdminUnavailable)
    }

    /// Releases the committed activation records of a terminal execution in a volatile broker.
    ///
    /// Stateless Hosts keep no activation history after the execution's terminal cleanup. A
    /// durable authority owns its own retention, so this is a no-op for it.
    pub async fn release_execution_activations(&self, execution_id: &str) -> usize {
        match &self.volatile_authority {
            Some(authority) => {
                authority
                    .release_committed_for_execution(execution_id)
                    .await
            }
            None => 0,
        }
    }

    /// Reports whether the installed authority declares every durable activation v1 guarantee.
    pub fn has_durable_authority(&self) -> bool {
        ports::missing_durable_activation_capabilities(&self.authority.capabilities()).is_empty()
    }

    pub fn with_engine_identity(
        mut self,
        engine_instance_id: impl Into<String>,
        engine_epoch: u64,
    ) -> Result<Self, String> {
        let engine_instance_id = engine_instance_id.into();
        if engine_instance_id.trim().is_empty() || engine_epoch == 0 {
            return Err("engine activation identity must be non-empty and non-zero".into());
        }
        self.engine_instance_id = engine_instance_id;
        self.engine_epoch = engine_epoch;
        Ok(self)
    }

    pub fn engine_identity(&self) -> (&str, u64) {
        (&self.engine_instance_id, self.engine_epoch)
    }

    pub async fn credit_stalled_streams(&self) -> u64 {
        let stalls = self.credit_stalls.lock().await;
        let streams = stalls
            .keys()
            .map(|(worker_id, session_id, _)| (worker_id, session_id))
            .collect::<BTreeSet<_>>();
        u64::try_from(streams.len()).unwrap_or(u64::MAX)
    }

    async fn refresh_credit_stalls(
        &self,
        activation_id: &str,
        queue_class: &'static str,
        stalled_sessions: Vec<(String, String)>,
    ) {
        let desired = stalled_sessions.into_iter().collect::<BTreeSet<_>>();
        let mut finished = Vec::new();
        let mut stalls = self.credit_stalls.lock().await;
        let before = stalls
            .keys()
            .filter(|(_, _, class)| *class == queue_class)
            .count();
        let stale = stalls
            .iter()
            .filter(|(key, stall)| {
                key.2 == queue_class
                    && stall.activation_ids.contains(activation_id)
                    && !desired.contains(&(key.0.clone(), key.1.clone()))
            })
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in stale {
            if let Some(stall) = stalls.get_mut(&key) {
                stall.activation_ids.remove(activation_id);
                if stall.activation_ids.is_empty()
                    && let Some(stall) = stalls.remove(&key)
                {
                    finished.push(stall.started_at.elapsed().as_secs_f64());
                }
            }
        }
        for (worker_id, session_id) in desired {
            let key = (worker_id, session_id, queue_class);
            let stall = stalls.entry(key).or_insert_with(|| CreditStall {
                started_at: Instant::now(),
                activation_ids: BTreeSet::new(),
            });
            stall.activation_ids.insert(activation_id.to_owned());
        }
        let after = stalls
            .keys()
            .filter(|(_, _, class)| *class == queue_class)
            .count();
        drop(stalls);
        for seconds in finished {
            Metrics::worker_stream_credit_stall_seconds(queue_class, seconds);
        }
        if before != after {
            Metrics::worker_stream_credit_stalled(queue_class, after);
        }
    }

    async fn clear_credit_stall_activation(&self, activation_id: &str) {
        let mut finished_by_class = BTreeMap::<&'static str, Vec<f64>>::new();
        let mut stalls = self.credit_stalls.lock().await;
        let keys = stalls.keys().cloned().collect::<Vec<_>>();
        for key in keys {
            if let Some(stall) = stalls.get_mut(&key)
                && stall.activation_ids.remove(activation_id)
                && stall.activation_ids.is_empty()
                && let Some(stall) = stalls.remove(&key)
            {
                finished_by_class
                    .entry(key.2)
                    .or_default()
                    .push(stall.started_at.elapsed().as_secs_f64());
            }
        }
        let counts = finished_by_class
            .keys()
            .copied()
            .map(|class| {
                let count = stalls
                    .keys()
                    .filter(|(_, _, found)| *found == class)
                    .count();
                (class, count)
            })
            .collect::<Vec<_>>();
        drop(stalls);
        for (class, durations) in finished_by_class {
            for seconds in durations {
                Metrics::worker_stream_credit_stall_seconds(class, seconds);
            }
        }
        for (class, count) in counts {
            Metrics::worker_stream_credit_stalled(class, count);
        }
    }

    async fn clear_credit_stalls_for_session(&self, worker_id: &str, session_id: &str) {
        let mut finished_by_class = BTreeMap::<&'static str, Vec<f64>>::new();
        let mut stalls = self.credit_stalls.lock().await;
        let keys = stalls
            .keys()
            .filter(|(worker, session, _)| worker == worker_id && session == session_id)
            .cloned()
            .collect::<Vec<_>>();
        for key in keys {
            if let Some(stall) = stalls.remove(&key) {
                finished_by_class
                    .entry(key.2)
                    .or_default()
                    .push(stall.started_at.elapsed().as_secs_f64());
            }
        }
        let counts = finished_by_class
            .keys()
            .map(|class| {
                let count = stalls.keys().filter(|(_, _, found)| found == class).count();
                (*class, count)
            })
            .collect::<Vec<_>>();
        drop(stalls);
        for (class, durations) in finished_by_class {
            for seconds in durations {
                Metrics::worker_stream_credit_stall_seconds(class, seconds);
            }
        }
        for (class, count) in counts {
            Metrics::worker_stream_credit_stalled(class, count);
        }
    }

    #[cfg(test)]
    pub(in super::super) async fn register(
        &self,
        worker_id: String,
        hello: WorkerHello,
    ) -> Result<mpsc::Receiver<BrokerCommand>, String> {
        let max_slots = hello
            .available_slots
            .saturating_add(u32::try_from(hello.reconnect_manifest.len()).unwrap_or(u32::MAX));
        self.register_with_deployment_build(worker_id, hello, None, max_slots)
            .await
    }

    pub(in super::super) async fn register_with_deployment_build(
        &self,
        worker_id: String,
        hello: WorkerHello,
        deployment_build: Option<DeploymentBuild>,
        max_worker_slots: u32,
    ) -> Result<mpsc::Receiver<BrokerCommand>, String> {
        if self.admission_closed.load(Ordering::Acquire) {
            return Err("worker activation admission is closed".into());
        }
        if !hello.supports_durable_activation() {
            return Err(format!(
                "worker must advertise {DURABLE_WORKER_ACTIVATION_CAPABILITY}"
            ));
        }
        hello.validate().map_err(|error| error.to_string())?;
        if self
            .revocations
            .is_revoked(&hello.worker_id, &hello.session_id, Utc::now())
            .map_err(|_| "worker session revocation state is unavailable".to_owned())?
        {
            return Err("worker session has been revoked".into());
        }
        if worker_id != hello.worker_id {
            return Err("worker registration identity does not match the hello".into());
        }
        if !hello.reconnect_manifest.is_empty() {
            self.authority
                .reconcile(DurableActivationReconcileRequest {
                    worker_id: hello.worker_id.clone(),
                    worker_instance_id: hello.worker_instance_id.clone(),
                    session_id: hello.session_id.clone(),
                    engine_instance_id: self.engine_instance_id.clone(),
                    engine_epoch: self.engine_epoch,
                    lease_duration_ms: DEFAULT_ACTIVATION_LEASE_MS,
                    manifest: hello.reconnect_manifest.clone(),
                })
                .await
                .map_err(|error| error.to_string())?;
        }
        let (sender, receiver) = mpsc::channel(32);
        let max_slots = max_worker_slots;
        let in_flight = u32::try_from(hello.reconnect_manifest.len())
            .map_err(|_| "worker reconnect manifest exceeds its slot limit".to_owned())?;
        if in_flight > max_slots || hello.available_slots > max_slots.saturating_sub(in_flight) {
            return Err("worker free slots and reconnect manifest exceed its capacity".into());
        }
        let mut hello = hello;
        hello.available_slots = hello.available_slots.min(max_slots);
        let mut pending = self.pending.lock().await;
        let mut sessions = self.sessions.lock().await;
        if self.admission_closed.load(Ordering::Acquire) {
            return Err("worker activation admission is closed".into());
        }
        for lease in &hello.reconnect_manifest {
            if let Some(waiter) = pending.get_mut(&lease.activation_id)
                && waiter.worker_id == hello.worker_id
                && waiter.lease_token == lease.lease_token
                && waiter.fence == lease.fence
            {
                waiter.session_id.clone_from(&hello.session_id);
            }
        }
        sessions.insert(
            worker_id,
            BrokerSession {
                sender,
                hello,
                max_slots,
                in_flight,
                deployment_build,
            },
        );
        drop(sessions);
        self.sessions_revision
            .send_modify(|revision| *revision = revision.wrapping_add(1));
        Ok(receiver)
    }

    pub(in super::super) async fn unregister(&self, worker_id: &str, session_id: &str) {
        let mut sessions = self.sessions.lock().await;
        let removed = if sessions
            .get(worker_id)
            .is_some_and(|session| session.hello.session_id == session_id)
        {
            sessions.remove(worker_id);
            true
        } else {
            false
        };
        drop(sessions);
        if removed {
            self.clear_credit_stalls_for_session(worker_id, session_id)
                .await;
            self.sessions_revision
                .send_modify(|revision| *revision = revision.wrapping_add(1));
        }
    }

    /// Stops new worker sessions without disconnecting current activations.
    pub async fn close_admission(&self) {
        let _sessions = self.sessions.lock().await;
        self.admission_closed.store(true, Ordering::Release);
        self.sessions_revision
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }

    /// Closes all active worker sessions after the Host has drained its runtime.
    pub async fn close_sessions(&self) {
        self.close_admission().await;
        let sessions = {
            let mut sessions = self.sessions.lock().await;
            let active_sessions = sessions
                .iter()
                .map(|(worker_id, session)| (worker_id.clone(), session.hello.session_id.clone()))
                .collect::<Vec<_>>();
            sessions.clear();
            active_sessions
        };
        for (worker_id, session_id) in &sessions {
            self.clear_credit_stalls_for_session(worker_id, session_id)
                .await;
        }
        if !sessions.is_empty() {
            self.sessions_revision
                .send_modify(|revision| *revision = revision.wrapping_add(1));
        }
    }

    pub(in super::super) async fn is_current_session(
        &self,
        worker_id: &str,
        worker_instance_id: &str,
        session_id: &str,
    ) -> bool {
        self.sessions
            .lock()
            .await
            .get(worker_id)
            .is_some_and(|session| {
                session.hello.worker_instance_id == worker_instance_id
                    && session.hello.session_id == session_id
            })
    }

    pub(in super::super) async fn heartbeat(
        &self,
        worker_id: &str,
        worker_instance_id: &str,
        session_id: &str,
        available_slots: u32,
        draining: bool,
        active_leases: &[WorkerActivationReference],
    ) -> Result<(), DurableActivationError> {
        let session = self
            .sessions
            .lock()
            .await
            .get(worker_id)
            .map(|session| {
                (
                    session.hello.worker_instance_id.clone(),
                    session.hello.session_id.clone(),
                )
            })
            .ok_or_else(|| DurableActivationError::StaleSession {
                activation_id: worker_id.into(),
            })?;
        if session.0 != worker_instance_id || session.1 != session_id {
            return Err(DurableActivationError::StaleSession {
                activation_id: worker_id.into(),
            });
        }
        {
            let mut sessions = self.sessions.lock().await;
            if let Some(session) = sessions.get_mut(worker_id) {
                // A worker snapshot may have been produced before it received an
                // activation already sent on the opposite stream direction. Keep
                // server-side reservations charged until their completion releases
                // them, so a delayed snapshot cannot restore stale credit.
                let unreserved_capacity = session.max_slots.saturating_sub(session.in_flight);
                session.hello.available_slots = available_slots.min(unreserved_capacity);
                session.hello.draining = draining;
            }
        }
        self.sessions_revision
            .send_modify(|revision| *revision = revision.wrapping_add(1));
        for lease in active_leases {
            self.authority
                .renew(DurableActivationRenewal {
                    activation_id: lease.activation_id.clone(),
                    worker_instance_id: worker_instance_id.into(),
                    session_id: session_id.into(),
                    lease_token: lease.lease_token.clone(),
                    fence: lease.fence,
                    lease_duration_ms: DEFAULT_ACTIVATION_LEASE_MS,
                })
                .await?;
        }
        Ok(())
    }

    pub(in super::super) async fn accept(
        &self,
        receipt: ActivationReceipt,
    ) -> Result<(), DurableActivationError> {
        let pending = self
            .pending
            .lock()
            .await
            .get(&receipt.activation_id)
            .map(|pending| (pending.worker_id.clone(), pending.session_id.clone()));
        let record = self.authority.accept(receipt).await?;
        if record.state == DurableActivationState::Pending
            && let Some((worker_id, session_id)) = pending
        {
            self.pending
                .lock()
                .await
                .remove(&record.intent.activation_id);
            self.release(&worker_id, &session_id).await;
        }
        Ok(())
    }

    pub(in super::super) async fn complete(
        &self,
        completion: ActivationCompletion,
    ) -> Result<(), DurableActivationError> {
        let record = self.authority.complete(completion.clone()).await?;
        if let (Some(worker_id), Some(session_id)) =
            (record.worker_id.as_deref(), record.session_id.as_deref())
        {
            self.release(worker_id, session_id).await;
        }
        if let Some(pending) = self.pending.lock().await.remove(&completion.activation_id) {
            let _ = pending.sender.send(completion);
        }
        Ok(())
    }

    pub(crate) async fn activate(
        &self,
        request: flektor_engine_v1::ActivateWorkloadRequest,
    ) -> Result<flektor_engine_v1::ActivateWorkloadResponse, Status> {
        if request.task.len() > MAX_ACTIVATION_TASK_BYTES {
            return Err(Status::resource_exhausted(
                "activation task exceeds the 8 MiB activation limit",
            ));
        }
        let mut attempts = 0;
        loop {
            match self.activate_once(&request).await {
                Err(status)
                    if status.code() == tonic::Code::Unavailable
                        && (status.message() == "worker activation session is closed"
                            || status.message() == "no admitted worker satisfies the workload")
                        && attempts < 50 =>
                {
                    attempts += 1;
                    TimeSleep(Duration::from_millis(10)).await;
                }
                result => return result,
            }
        }
    }

    async fn activate_pending(
        &self,
        intent: ActivationIntent,
    ) -> Result<flektor_engine_v1::ActivateWorkloadResponse, Status> {
        intent.validate().map_err(durable_status)?;
        if intent.deployment_pin.is_some()
            && !self
                .authority
                .capabilities()
                .iter()
                .any(|capability| capability == DURABLE_ACTIVATION_DEPLOYMENT_PIN_CAPABILITY)
        {
            return Err(Status::failed_precondition(
                "durable activation authority does not enforce deployment pins",
            ));
        }
        let _credit_stall =
            CreditStallCancellation::new(self.clone(), intent.activation_id.clone());
        let mut request = activation_request_from_intent(&intent);
        let deadline = if intent.deadline_ms == 0 {
            None
        } else {
            Some(
                TimeInstant::now()
                    .checked_add(Duration::from_millis(intent.deadline_ms))
                    .ok_or_else(|| Status::invalid_argument("workload deadline is invalid"))?,
            )
        };
        let mut session_changes = self.sessions_revision.subscribe();
        let mut poll = TimeInterval(ACTIVATION_STATUS_POLL_INTERVAL);
        poll.tick().await;
        let mut signaled_pending = false;
        loop {
            if let Some(deadline) = deadline {
                let remaining = deadline.saturating_duration_since(TimeInstant::now());
                if remaining.is_zero() {
                    return Err(Status::deadline_exceeded("workload deadline exceeded"));
                }
                request.deadline_ms = u64::try_from(remaining.as_millis())
                    .unwrap_or(u64::MAX)
                    .max(1);
            }
            match self
                .activate_once_with_intent(&request, intent.clone())
                .await
            {
                Err(status) if activation_is_pending(&status) => {
                    if !signaled_pending {
                        Metrics::placement_delivery_blocked();
                        let reason = ActivationPendingReason::from_status(
                            &status,
                            intent.deployment_pin.is_some(),
                        );
                        let code = reason.as_str();
                        warn!(event = "worker_activation_pending", reason = code);
                        signaled_pending = true;
                    }
                    let mut observed_status = self
                        .authority
                        .activation_status(&intent.activation_id)
                        .await
                        .map_err(durable_status)?;
                    loop {
                        let should_retry = if let Some(deadline) = deadline {
                            tokio::select! {
                                result = session_changes.changed() => {
                                    result.map_err(|_| Status::unavailable("worker session updates are unavailable"))?;
                                    true
                                }
                                _ = poll.tick() => {
                                    match self.authority.activation_status(&intent.activation_id).await {
                                        Ok(Some(status)) => {
                                            let changed = activation_status_changed(
                                                observed_status.as_ref(),
                                                &status,
                                            );
                                            observed_status = Some(status);
                                            changed
                                        }
                                        Ok(None) => true,
                                        Err(error) => return Err(durable_status(error)),
                                    }
                                }
                                _ = TimeSleepUntil(deadline) => {
                                    return Err(Status::deadline_exceeded("workload deadline exceeded"));
                                }
                            }
                        } else {
                            tokio::select! {
                                result = session_changes.changed() => {
                                    result.map_err(|_| Status::unavailable("worker session updates are unavailable"))?;
                                    true
                                }
                                _ = poll.tick() => {
                                    match self.authority.activation_status(&intent.activation_id).await {
                                        Ok(Some(status)) => {
                                            let changed = activation_status_changed(
                                                observed_status.as_ref(),
                                                &status,
                                            );
                                            observed_status = Some(status);
                                            changed
                                        }
                                        Ok(None) => true,
                                        Err(error) => return Err(durable_status(error)),
                                    }
                                }
                            }
                        };
                        if should_retry {
                            break;
                        }
                    }
                }
                result => return result,
            }
        }
    }

    async fn activate_once(
        &self,
        request: &flektor_engine_v1::ActivateWorkloadRequest,
    ) -> Result<flektor_engine_v1::ActivateWorkloadResponse, Status> {
        let intent = intent_from_request(request).map_err(durable_status)?;
        let _credit_stall =
            CreditStallCancellation::new(self.clone(), intent.activation_id.clone());
        self.activate_once_with_intent(request, intent).await
    }

    async fn activate_once_with_intent(
        &self,
        request: &flektor_engine_v1::ActivateWorkloadRequest,
        intent: ActivationIntent,
    ) -> Result<flektor_engine_v1::ActivateWorkloadResponse, Status> {
        let task = serde_json::from_slice::<Value>(&request.task).ok();
        let mut record = self
            .authority
            .enqueue(intent.clone())
            .await
            .map_err(durable_status)?;
        if record.state.is_terminal() {
            return self.terminal_response(record, request).await;
        }
        let queue_class = credit_stall_queue_class(&intent.queue);
        let (selected, stalled_sessions) = {
            let mut sessions = self.sessions.lock().await;
            let stalled_sessions = sessions
                .iter()
                .filter(|(worker_id, session)| {
                    (request.worker_id.is_empty()
                        || request.worker_id.as_str() == worker_id.as_str())
                        && session.hello.available_slots == 0
                        && worker_matches_activation_without_credit(
                            session,
                            request,
                            task.as_ref(),
                            intent.deployment_pin.as_ref(),
                        )
                })
                .map(|(worker_id, session)| (worker_id.clone(), session.hello.session_id.clone()))
                .collect::<Vec<_>>();
            let candidate = select_worker_session(
                &mut sessions,
                request,
                task.as_ref(),
                intent.deployment_pin.as_ref(),
            );
            let selected = candidate.map(|candidate| {
                candidate.1.in_flight = candidate.1.in_flight.saturating_add(1);
                candidate.1.hello.available_slots =
                    candidate.1.hello.available_slots.saturating_sub(1);
                (
                    candidate.0.clone(),
                    candidate.1.hello.worker_instance_id.clone(),
                    candidate.1.hello.session_id.clone(),
                    candidate.1.sender.clone(),
                )
            });
            (selected, stalled_sessions)
        };
        let Some((worker_id, worker_instance_id, session_id, sender)) = selected else {
            self.refresh_credit_stalls(&intent.activation_id, queue_class, stalled_sessions)
                .await;
            return Err(Status::unavailable(
                "no admitted worker satisfies the workload",
            ));
        };
        self.refresh_credit_stalls(&intent.activation_id, queue_class, Vec::new())
            .await;
        let leases = match self
            .authority
            .claim_batch(DurableActivationClaimRequest {
                worker_id: worker_id.clone(),
                worker_instance_id: worker_instance_id.clone(),
                session_id: session_id.clone(),
                engine_instance_id: self.engine_instance_id.clone(),
                engine_epoch: self.engine_epoch,
                activation_id: Some(intent.activation_id.clone()),
                queue: intent.queue.clone(),
                available_slots: 1,
                lease_duration_ms: DEFAULT_ACTIVATION_LEASE_MS,
            })
            .await
        {
            Ok(leases) => leases,
            Err(error) => {
                self.release(&worker_id, &session_id).await;
                return Err(durable_status(error));
            }
        };
        let Some(lease) = leases.into_iter().next() else {
            self.release(&worker_id, &session_id).await;
            return Err(Status::unavailable(
                "activation is already owned by another delivery attempt",
            ));
        };
        record = lease.record;
        let lease_token = record
            .lease_token
            .clone()
            .ok_or_else(|| Status::internal("durable activation claim returned no lease token"))?;
        let fence = record.fence;
        let lease_expires_at = record.lease_expires_at.ok_or_else(|| {
            Status::internal("durable activation claim returned no lease expiration")
        })?;
        let (completion_sender, completion_receiver) = oneshot::channel();
        let registered = self
            .register_pending(
                intent.activation_id.clone(),
                PendingActivation {
                    worker_id: worker_id.clone(),
                    session_id: session_id.clone(),
                    lease_token: lease_token.clone(),
                    fence,
                    sender: completion_sender,
                },
            )
            .await;
        if !registered {
            let _ = self
                .authority
                .release(DurableActivationReleaseRequest {
                    activation_id: intent.activation_id.clone(),
                    session_id: session_id.clone(),
                    lease_token: lease_token.clone(),
                    fence,
                })
                .await;
            self.release(&worker_id, &session_id).await;
            return Err(Status::already_exists(
                "activation already has a local completion waiter",
            ));
        }
        let mut cancellation = ActivationCancellation::new(
            self.clone(),
            worker_id.clone(),
            session_id.clone(),
            intent.activation_id.clone(),
            lease_token.clone(),
            fence,
            sender.clone(),
        );
        let send_result = sender
            .send(BrokerCommand::Activation(Activation {
                activation_id: intent.activation_id.clone(),
                delivery_attempt: record.delivery_attempt,
                idempotency_key: intent.idempotency_key.clone(),
                lease_token: lease_token.clone(),
                task: request.task.clone(),
                fence,
                lease_expires_at,
            }))
            .await;
        if send_result.is_err() {
            self.pending.lock().await.remove(&intent.activation_id);
            let _ = self
                .authority
                .release(DurableActivationReleaseRequest {
                    activation_id: intent.activation_id.clone(),
                    session_id: session_id.clone(),
                    lease_token: lease_token.clone(),
                    fence,
                })
                .await;
            cancellation.disarm();
            self.release(&worker_id, &session_id).await;
            return Err(Status::unavailable("worker activation session is closed"));
        }
        let completion = match self
            .wait_for_activation_completion(
                ActivationWaitContext {
                    request,
                    intent: &intent,
                    lease: ActivationWaitLease {
                        worker_id: &worker_id,
                        session_id: &session_id,
                        activation_id: &intent.activation_id,
                        lease_token: &lease_token,
                        fence,
                        lease_expires_at,
                        sender: &sender,
                    },
                    cancellation: &mut cancellation,
                },
                completion_receiver,
            )
            .await?
        {
            ActivationWaitOutcome::Completed(completion) => completion,
            ActivationWaitOutcome::Terminal(response) => return Ok(*response),
        };
        cancellation.disarm();
        if completion.activation_id != intent.activation_id
            || completion.fence != fence
            || completion.lease_token != lease_token
        {
            return Err(Status::aborted("worker activation fencing mismatch"));
        }
        let record = self
            .authority
            .mark_semantic_committed(SemanticCommitRequest {
                activation_id: intent.activation_id,
                transition_id: Self::activation_response_transition_id(request),
                transition_revision: 0,
            })
            .await
            .map_err(durable_status)?;
        self.response_from_record(record)
    }

    async fn register_pending(&self, activation_id: String, activation: PendingActivation) -> bool {
        let mut pending = self.pending.lock().await;
        if pending.contains_key(&activation_id) {
            return false;
        }
        pending.insert(activation_id, activation);
        true
    }

    async fn terminal_response(
        &self,
        record: DurableActivationRecord,
        request: &flektor_engine_v1::ActivateWorkloadRequest,
    ) -> Result<flektor_engine_v1::ActivateWorkloadResponse, Status> {
        if record.state == DurableActivationState::Cancelled {
            return Err(Status::aborted("activation was cancelled"));
        }
        let record = if record.state == DurableActivationState::SemanticCommitted {
            record
        } else {
            self.authority
                .mark_semantic_committed(SemanticCommitRequest {
                    activation_id: record.intent.activation_id.clone(),
                    transition_id: if request.request_id.is_empty() {
                        format!("activation-response:{}", record.intent.activation_id)
                    } else {
                        request.request_id.clone()
                    },
                    transition_revision: 0,
                })
                .await
                .map_err(durable_status)?
        };
        self.response_from_record(record)
    }

    async fn terminal_response_from_status(
        &self,
        status: DurableActivationStatus,
        request: &flektor_engine_v1::ActivateWorkloadRequest,
    ) -> Result<flektor_engine_v1::ActivateWorkloadResponse, Status> {
        if status.state == DurableActivationState::Cancelled {
            return Err(Status::aborted("activation was cancelled"));
        }
        if status.state != DurableActivationState::SemanticCommitted {
            return self
                .authority
                .mark_semantic_committed(SemanticCommitRequest {
                    activation_id: request.activation_id.clone(),
                    transition_id: Self::activation_response_transition_id(request),
                    transition_revision: 0,
                })
                .await
                .map_err(durable_status)
                .and_then(|record| self.response_from_record(record));
        }
        self.response_from_status(status, request)
    }

    fn response_from_status(
        &self,
        status: DurableActivationStatus,
        request: &flektor_engine_v1::ActivateWorkloadRequest,
    ) -> Result<flektor_engine_v1::ActivateWorkloadResponse, Status> {
        let (result, error) = match status
            .terminal_outcome
            .ok_or_else(|| Status::internal("durable activation terminal record has no outcome"))?
        {
            ActivationOutcome::Succeeded(result) => (result, None),
            ActivationOutcome::Failed(error) => (Vec::new(), Some(error_envelope(*error))),
        };
        Ok(flektor_engine_v1::ActivateWorkloadResponse {
            activation_id: request.activation_id.clone(),
            delivery_attempt: status.delivery_attempt,
            idempotency_key: request.idempotency_key.clone(),
            lease_token: status.lease_token.unwrap_or_default(),
            fence: status.fence,
            result,
            error,
        })
    }

    fn activation_response_transition_id(
        request: &flektor_engine_v1::ActivateWorkloadRequest,
    ) -> String {
        if request.request_id.is_empty() {
            format!("activation-response:{}", request.activation_id)
        } else {
            request.request_id.clone()
        }
    }

    async fn wait_for_activation_completion(
        &self,
        context: ActivationWaitContext<'_>,
        mut completion_receiver: oneshot::Receiver<ActivationCompletion>,
    ) -> Result<ActivationWaitOutcome, Status> {
        let ActivationWaitContext {
            request,
            intent,
            lease,
            cancellation,
        } = context;
        let ActivationWaitLease {
            worker_id,
            session_id,
            lease_token,
            fence,
            lease_expires_at,
            sender,
            ..
        } = lease;
        let deadline = if request.deadline_ms == 0 {
            None
        } else {
            let duration = remaining_duration(request.deadline_ms)
                .map_err(|_| Status::deadline_exceeded("workload deadline exceeded"))?;
            Some(
                TimeInstant::now()
                    .checked_add(duration)
                    .ok_or_else(|| Status::invalid_argument("workload deadline is invalid"))?,
            )
        };
        let mut lease_deadline = activation_lease_deadline(lease_expires_at);
        let mut status_supported = false;
        if let Some(status) = self
            .authority
            .activation_status(&intent.activation_id)
            .await
            .map_err(durable_status)?
        {
            status_supported = true;
            if status.state.is_terminal() {
                self.retire_local_attempt(
                    &lease,
                    "activation lease was completed by another delivery attempt",
                )
                .await;
                cancellation.disarm();
                return self
                    .terminal_response_from_status(status, request)
                    .await
                    .map(Box::new)
                    .map(ActivationWaitOutcome::Terminal);
            }
            if !activation_status_matches_lease(&status, lease_token, fence) {
                self.retire_local_attempt(
                    &lease,
                    "activation lease was reclaimed by another delivery attempt",
                )
                .await;
                cancellation.disarm();
                return Err(Status::unavailable(
                    "activation is already owned by another delivery attempt",
                ));
            }
            if let Some(expires_at) = status.lease_expires_at {
                lease_deadline = activation_lease_deadline(expires_at);
            }
            if lease_deadline <= TimeInstant::now() {
                self.retire_local_attempt(&lease, "activation lease expired")
                    .await;
                cancellation.disarm();
                return Err(Status::unavailable(
                    "activation is already owned by another delivery attempt",
                ));
            }
        }

        let mut poll = TimeInterval(ACTIVATION_STATUS_POLL_INTERVAL);
        poll.tick().await;
        let deadline_wait = async {
            match deadline {
                Some(deadline) => TimeSleepUntil(deadline).await,
                None => FuturePending().await,
            }
        };
        tokio::pin!(deadline_wait);
        loop {
            let (completion, should_check, expired) = if status_supported {
                tokio::select! {
                    completion = &mut completion_receiver => (Some(completion), false, false),
                    _ = poll.tick() => (None, true, false),
                    _ = &mut deadline_wait => (None, false, true),
                }
            } else {
                tokio::select! {
                    completion = &mut completion_receiver => (Some(completion), false, false),
                    _ = TimeSleepUntil(lease_deadline) => (None, true, false),
                    _ = &mut deadline_wait => (None, false, true),
                }
            };
            if expired {
                self.cancel_pending(
                    worker_id,
                    sender,
                    DurableActivationCancelRequest {
                        activation_id: intent.activation_id.clone(),
                        session_id: session_id.to_owned(),
                        lease_token: lease_token.to_owned(),
                        fence,
                        reason: "workload deadline exceeded".into(),
                    },
                )
                .await;
                self.retire_local_attempt(&lease, "workload deadline exceeded")
                    .await;
                cancellation.disarm();
                return Err(Status::deadline_exceeded("workload deadline exceeded"));
            }
            if let Some(completion) = completion {
                return completion
                    .map(ActivationWaitOutcome::Completed)
                    .map_err(|_| Status::unavailable("worker activation session is closed"));
            }
            if !should_check {
                continue;
            }
            if status_supported {
                match self
                    .authority
                    .activation_status(&intent.activation_id)
                    .await
                    .map_err(durable_status)?
                {
                    Some(status) if status.state.is_terminal() => {
                        self.retire_local_attempt(
                            &lease,
                            "activation lease was completed by another delivery attempt",
                        )
                        .await;
                        cancellation.disarm();
                        return self
                            .terminal_response_from_status(status, request)
                            .await
                            .map(Box::new)
                            .map(ActivationWaitOutcome::Terminal);
                    }
                    Some(status)
                        if activation_status_matches_lease(&status, lease_token, fence) =>
                    {
                        if let Some(expires_at) = status.lease_expires_at {
                            lease_deadline = activation_lease_deadline(expires_at);
                        }
                        if lease_deadline <= TimeInstant::now() {
                            self.retire_local_attempt(&lease, "activation lease expired")
                                .await;
                            cancellation.disarm();
                            return Err(Status::unavailable(
                                "activation is already owned by another delivery attempt",
                            ));
                        }
                    }
                    Some(_) => {
                        self.retire_local_attempt(
                            &lease,
                            "activation lease was reclaimed by another delivery attempt",
                        )
                        .await;
                        cancellation.disarm();
                        return Err(Status::unavailable(
                            "activation is already owned by another delivery attempt",
                        ));
                    }
                    None => status_supported = false,
                }
            } else {
                let record = self
                    .authority
                    .enqueue(intent.clone())
                    .await
                    .map_err(durable_status)?;
                if record.state.is_terminal() {
                    self.retire_local_attempt(
                        &lease,
                        "activation lease was completed by another delivery attempt",
                    )
                    .await;
                    cancellation.disarm();
                    return self
                        .terminal_response(record, request)
                        .await
                        .map(Box::new)
                        .map(ActivationWaitOutcome::Terminal);
                }
                if record.lease_token.as_deref() == Some(lease_token)
                    && record.fence == fence
                    && matches!(
                        record.state,
                        DurableActivationState::Leased | DurableActivationState::Accepted
                    )
                    && let Some(expires_at) = record.lease_expires_at
                {
                    lease_deadline = activation_lease_deadline(expires_at);
                    if lease_deadline > TimeInstant::now() {
                        continue;
                    }
                }
                self.retire_local_attempt(
                    &lease,
                    "activation lease was reclaimed by another delivery attempt",
                )
                .await;
                cancellation.disarm();
                return Err(Status::unavailable(
                    "activation is already owned by another delivery attempt",
                ));
            }
        }
    }

    fn response_from_record(
        &self,
        record: DurableActivationRecord,
    ) -> Result<flektor_engine_v1::ActivateWorkloadResponse, Status> {
        let (result, error) = match record
            .terminal_outcome
            .ok_or_else(|| Status::internal("durable activation terminal record has no outcome"))?
        {
            ActivationOutcome::Succeeded(result) => (result, None),
            ActivationOutcome::Failed(error) => (Vec::new(), Some(error_envelope(*error))),
        };
        Ok(flektor_engine_v1::ActivateWorkloadResponse {
            activation_id: record.intent.activation_id.clone(),
            delivery_attempt: record.delivery_attempt,
            idempotency_key: record.intent.idempotency_key,
            lease_token: record.lease_token.unwrap_or_default(),
            fence: record.fence,
            result,
            error,
        })
    }

    async fn release(&self, worker_id: &str, session_id: &str) {
        let changed = {
            let mut sessions = self.sessions.lock().await;
            if let Some(session) = sessions.get_mut(worker_id) {
                if !session_id.is_empty() && session.hello.session_id != session_id {
                    return;
                }
                session.in_flight = session.in_flight.saturating_sub(1);
                session.hello.available_slots = session
                    .hello
                    .available_slots
                    .saturating_add(1)
                    .min(session.max_slots);
                true
            } else {
                false
            }
        };
        if changed {
            self.sessions_revision
                .send_modify(|revision| *revision = revision.wrapping_add(1));
        }
    }

    async fn retire_local_attempt(&self, lease: &ActivationWaitLease<'_>, reason: &str) {
        let removed = {
            let mut pending = self.pending.lock().await;
            if pending.get(lease.activation_id).is_some_and(|pending| {
                pending.worker_id == lease.worker_id
                    && pending.lease_token == lease.lease_token
                    && pending.fence == lease.fence
            }) {
                pending.remove(lease.activation_id)
            } else {
                None
            }
        };
        let Some(removed) = removed else {
            return;
        };
        let current_sender = self
            .sessions
            .lock()
            .await
            .get(lease.worker_id)
            .filter(|session| session.hello.session_id == removed.session_id)
            .map(|session| session.sender.clone());
        let _ = current_sender
            .as_ref()
            .unwrap_or(lease.sender)
            .send(BrokerCommand::Cancel {
                activation_id: lease.activation_id.to_owned(),
                lease_token: lease.lease_token.to_owned(),
                fence: lease.fence,
                reason: reason.to_owned(),
            })
            .await;
        self.release(lease.worker_id, &removed.session_id).await;
    }

    async fn cancel_pending(
        &self,
        worker_id: &str,
        sender: &mpsc::Sender<BrokerCommand>,
        mut request: DurableActivationCancelRequest,
    ) {
        if let Some(session_id) = self
            .pending
            .lock()
            .await
            .get(&request.activation_id)
            .filter(|pending| {
                pending.worker_id == worker_id
                    && pending.lease_token == request.lease_token
                    && pending.fence == request.fence
            })
            .map(|pending| pending.session_id.clone())
        {
            request.session_id = session_id;
        }
        let current_sender = self
            .sessions
            .lock()
            .await
            .get(worker_id)
            .filter(|session| session.hello.session_id == request.session_id)
            .map(|session| session.sender.clone());
        let sender = current_sender.as_ref().unwrap_or(sender);
        let session_id = request.session_id.clone();
        let activation_id = request.activation_id.clone();
        let lease_token = request.lease_token.clone();
        let fence = request.fence;
        let reason = request.reason.clone();
        let cancelled = self.authority.cancel(request).await;
        if cancelled.is_ok() {
            self.pending.lock().await.remove(&activation_id);
            let _ = sender
                .send(BrokerCommand::Cancel {
                    activation_id,
                    lease_token,
                    fence,
                    reason,
                })
                .await;
            self.release(worker_id, &session_id).await;
        }
    }
}

fn select_worker_session<'a>(
    sessions: &'a mut BTreeMap<String, BrokerSession>,
    request: &flektor_engine_v1::ActivateWorkloadRequest,
    task: Option<&Value>,
    deployment_pin: Option<&RolloutDecision>,
) -> Option<(&'a String, &'a mut BrokerSession)> {
    sessions
        .iter_mut()
        .filter(|(worker_id, session)| {
            (request.worker_id.is_empty() || request.worker_id == **worker_id)
                && worker_matches_activation(session, request, task, deployment_pin)
        })
        .min_by(|(left_id, left), (right_id, right)| {
            let left_load = left.max_slots.saturating_sub(left.hello.available_slots);
            let right_load = right.max_slots.saturating_sub(right.hello.available_slots);
            left_load
                .cmp(&right_load)
                .then_with(|| left_id.cmp(right_id))
        })
}

#[async_trait]
impl WorkerSessionRevocationPort for WorkerActivationBroker {
    async fn invalidate_session(&self, worker_id: &str, session_id: &str) -> Result<(), CoreError> {
        self.unregister(worker_id, session_id).await;
        Ok(())
    }
}

impl Default for WorkerActivationBroker {
    fn default() -> Self {
        Self::new()
    }
}

fn intent_from_request(
    request: &flektor_engine_v1::ActivateWorkloadRequest,
) -> Result<ActivationIntent, DurableActivationError> {
    let activation_id = if request.activation_id.is_empty() {
        request.idempotency_key.clone()
    } else {
        request.activation_id.clone()
    };
    let intent = ActivationIntent {
        activation_id,
        idempotency_key: request.idempotency_key.clone(),
        task: request.task.clone(),
        queue: request.queue.clone(),
        worker_id: (!request.worker_id.is_empty()).then(|| request.worker_id.clone()),
        deadline_ms: request.deadline_ms,
        correlation_id: (!request.correlation_id.is_empty())
            .then(|| request.correlation_id.clone()),
        attempt: request.attempt,
        manifest_digest: (!request.manifest_digest.is_empty())
            .then(|| request.manifest_digest.clone()),
        required_capabilities: request.required_capabilities.iter().cloned().collect(),
        required_ports: request.required_ports.iter().cloned().collect(),
        deployment_pin: None,
    };
    if !request.activation_id.is_empty()
        && !request.idempotency_key.is_empty()
        && request.activation_id != request.idempotency_key
    {
        return Err(DurableActivationError::Validation(
            "activation_id and idempotency_key must be identical".into(),
        ));
    }
    if intent.idempotency_key.is_empty() {
        return Err(DurableActivationError::Validation(
            "idempotency_key is required for durable worker activation".into(),
        ));
    }
    intent.validate()?;
    Ok(intent)
}

fn durable_status(error: DurableActivationError) -> Status {
    match error {
        DurableActivationError::Validation(message) => Status::invalid_argument(message),
        DurableActivationError::DuplicateIntent { .. }
        | DurableActivationError::TerminalConflict { .. } => {
            Status::already_exists(error.to_string())
        }
        DurableActivationError::StaleFence { .. } | DurableActivationError::StaleSession { .. } => {
            Status::aborted(error.to_string())
        }
        DurableActivationError::NotFound { .. } => Status::not_found(error.to_string()),
        DurableActivationError::Unavailable(message) => Status::unavailable(message),
    }
}

fn activation_is_pending(status: &Status) -> bool {
    status.code() == tonic::Code::Unavailable
        && matches!(
            status.message(),
            "worker activation session is closed"
                | "no admitted worker satisfies the workload"
                | "activation is already owned by another delivery attempt"
                | "durable activation claim returned no work"
        )
}

fn activation_status_changed(
    previous: Option<&DurableActivationStatus>,
    current: &DurableActivationStatus,
) -> bool {
    previous.is_none_or(|previous| {
        previous.state != current.state
            || previous.delivery_attempt != current.delivery_attempt
            || previous.fence != current.fence
            || previous.lease_token != current.lease_token
            || previous.lease_expires_at != current.lease_expires_at
            || previous.session_id != current.session_id
            || previous.terminal_outcome != current.terminal_outcome
    })
}

fn activation_status_matches_lease(
    status: &DurableActivationStatus,
    lease_token: &str,
    fence: u64,
) -> bool {
    matches!(
        status.state,
        DurableActivationState::Leased | DurableActivationState::Accepted
    ) && status.lease_token.as_deref() == Some(lease_token)
        && status.fence == fence
}

fn activation_lease_deadline(expires_at: DateTime<Utc>) -> TimeInstant {
    let remaining = (expires_at - Utc::now()).to_std().unwrap_or(Duration::ZERO);
    TimeInstant::now() + remaining
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ActivationPendingReason {
    NoCompatibleBuild,
    NoEligibleWorker,
    RemoteDeliveryInProgress,
    WorkerSessionClosed,
    ClaimRaced,
}

impl ActivationPendingReason {
    fn from_status(status: &Status, deployment_pinned: bool) -> Self {
        match status.message() {
            "activation is already owned by another delivery attempt" => {
                Self::RemoteDeliveryInProgress
            }
            "worker activation session is closed" => Self::WorkerSessionClosed,
            "durable activation claim returned no work" => Self::ClaimRaced,
            _ if deployment_pinned => Self::NoCompatibleBuild,
            _ => Self::NoEligibleWorker,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::NoCompatibleBuild => "no_compatible_build",
            Self::NoEligibleWorker => "no_eligible_worker",
            Self::RemoteDeliveryInProgress => "remote_delivery_in_progress",
            Self::WorkerSessionClosed => "worker_session_closed",
            Self::ClaimRaced => "claim_raced",
        }
    }
}

fn worker_matches_activation(
    session: &BrokerSession,
    request: &flektor_engine_v1::ActivateWorkloadRequest,
    task: Option<&Value>,
    deployment_pin: Option<&RolloutDecision>,
) -> bool {
    worker_matches_activation_with_credit(session, request, task, deployment_pin, true)
}

fn worker_matches_activation_without_credit(
    session: &BrokerSession,
    request: &flektor_engine_v1::ActivateWorkloadRequest,
    task: Option<&Value>,
    deployment_pin: Option<&RolloutDecision>,
) -> bool {
    worker_matches_activation_with_credit(session, request, task, deployment_pin, false)
}

fn worker_matches_activation_with_credit(
    session: &BrokerSession,
    request: &flektor_engine_v1::ActivateWorkloadRequest,
    task: Option<&Value>,
    deployment_pin: Option<&RolloutDecision>,
    require_credit: bool,
) -> bool {
    if session.hello.draining
        || require_credit && session.hello.available_slots == 0
        || (!request.queue.is_empty() && !session.hello.queues.contains(&request.queue))
        || !request
            .required_capabilities
            .iter()
            .all(|capability| session.hello.capabilities.contains(capability))
        || !request
            .required_ports
            .iter()
            .all(|port| session.hello.ports.contains(port))
    {
        return false;
    }
    if let Some(pin) = deployment_pin {
        let Some(build) = session.deployment_build.as_ref() else {
            return false;
        };
        if build.deployment != pin.deployment || build.build_id != pin.build_id {
            return false;
        }
        let Ok(advertised_build) = session
            .hello
            .deployment_build(build.deployment.scope.clone(), build.updated_at)
        else {
            return false;
        };
        if !build.immutable_matches(&advertised_build) {
            return false;
        }
    }
    let manifests = match task
        .and_then(|value| {
            value
                .get("operatorKind")
                .or_else(|| value.get("operator_kind"))
                .or_else(|| value.get("operation"))
        })
        .and_then(serde_json::Value::as_str)
    {
        Some(kind) => session
            .hello
            .operator_manifests
            .iter()
            .filter(|manifest| {
                manifest
                    .get("kind")
                    .or_else(|| manifest.get("name"))
                    .and_then(serde_json::Value::as_str)
                    == Some(kind)
            })
            .collect::<Vec<_>>(),
        None => match task
            .and_then(|value| value.get("workflowId").or_else(|| value.get("workflow_id")))
            .and_then(serde_json::Value::as_str)
        {
            Some(workflow_id) => session
                .hello
                .workflow_manifests
                .iter()
                .filter(|manifest| {
                    manifest.get("id").and_then(serde_json::Value::as_str) == Some(workflow_id)
                })
                .collect::<Vec<_>>(),
            None => session
                .hello
                .operator_manifests
                .iter()
                .chain(session.hello.workflow_manifests.iter())
                .collect::<Vec<_>>(),
        },
    };
    if manifests.is_empty() {
        return false;
    }
    let version_matches = |manifest: &&serde_json::Value| {
        let requested = task
            .and_then(|value| {
                let operation_task = value.get("operation").is_some();
                let operator_version = value
                    .get("operatorVersion")
                    .or_else(|| value.get("operator_version"));
                if operation_task {
                    operator_version
                } else {
                    operator_version
                        .or_else(|| value.get("workflowVersion"))
                        .or_else(|| value.get("workflow_version"))
                }
            })
            .and_then(serde_json::Value::as_str);
        requested.is_none()
            || manifest.get("version").and_then(serde_json::Value::as_str) == requested
    };
    let digest_matches = |manifest: &&serde_json::Value| {
        request.manifest_digest.is_empty()
            || manifest
                .get("manifestDigest")
                .or_else(|| manifest.get("digest"))
                .and_then(serde_json::Value::as_str)
                == Some(request.manifest_digest.as_str())
    };
    manifests
        .iter()
        .any(|manifest| version_matches(manifest) && digest_matches(manifest))
}

fn credit_stall_queue_class(queue: &str) -> &'static str {
    match queue {
        "interactive" => "interactive",
        "send" => "send",
        "continuation" => "continuation",
        "batch" => "batch",
        _ => "batch",
    }
}

fn activation_request_from_intent(
    intent: &ActivationIntent,
) -> flektor_engine_v1::ActivateWorkloadRequest {
    flektor_engine_v1::ActivateWorkloadRequest {
        task: intent.task.clone(),
        queue: intent.queue.clone(),
        worker_id: intent.worker_id.clone().unwrap_or_default(),
        deadline_ms: intent.deadline_ms,
        request_id: intent.activation_id.clone(),
        correlation_id: intent.correlation_id.clone().unwrap_or_default(),
        idempotency_key: intent.idempotency_key.clone(),
        attempt: intent.attempt,
        manifest_digest: intent.manifest_digest.clone().unwrap_or_default(),
        required_capabilities: intent.required_capabilities.iter().cloned().collect(),
        required_ports: intent.required_ports.iter().cloned().collect(),
        activation_id: intent.activation_id.clone(),
    }
}

#[cfg(test)]
#[path = "broker_tests.rs"]
mod tests;

use serde::Deserialize;
#[cfg(test)]
use std::array::from_fn as array_from_fn;

#[cfg(any(test, feature = "testing"))]
use super::super::fault_injection::FaultInjector;
use super::*;
use crate::domain::context::ProductScope;
use crate::domain::workflow::{RegistrationDecision, WorkflowRegistryError};

mod claims_and_gates;
mod control_receipts;
mod entry_map;
mod event_ingress;
mod flow_control;
mod journal;
mod message_updates;
mod retention;
mod workflow_registry;

use super::retained_payload::{RetainedPayloadBudget, execution_payload_bytes};
use entry_map::{ShardedExecutionClaims, ShardedExecutionViews};

pub struct VolatileExecutionStore {
    views: ShardedExecutionViews,
    #[cfg(any(test, feature = "testing"))]
    pub(super) events: Mutex<BTreeMap<ExecutionRef, Vec<ExecutionEvent>>>,
    pub(super) deliveries: Mutex<BTreeMap<ExecutionRef, BTreeMap<String, EventDelivery>>>,
    claims: ShardedExecutionClaims,
    pub(super) fencing_counter: AtomicU64,
    pub(super) restart_links: Mutex<BTreeMap<(ExecutionRef, i64), RestartLink>>,
    pub(super) restart_links_by_restarted:
        Mutex<BTreeMap<ExecutionRef, BTreeSet<(ExecutionRef, i64)>>>,
    pub(super) queue: Option<Arc<VolatileJobQueue>>,
    retained_payloads: Arc<RetainedPayloadBudget>,
    pub(super) state_store: Mutex<Option<Arc<VolatileStateStore>>>,
    pub(super) loads: AtomicUsize,
    pub(super) commit_conflicts: AtomicUsize,
    pub(super) commit_attempts: AtomicUsize,
    pub(super) successful_commits: AtomicUsize,
    pub(super) observed_commit_conflicts: AtomicUsize,
    pub(super) event_delivery_enabled: AtomicBool,
    pub(super) event_delivery_fails: AtomicBool,
    pub(super) capabilities: Mutex<PersistenceCapabilities>,
    event_ingress: Mutex<VolatileEventIngressState>,
    pub(super) source_bindings: Mutex<BTreeMap<(ProductScope, String), SourceBindingRecord>>,
    pub(super) workflow_registry: Mutex<RegistryState>,
    pub(super) entity_registry: Mutex<EntityRegistryState>,
    pub(super) idempotency: Mutex<BTreeMap<String, VolatileIdempotencyReceipt>>,
    pub(super) idempotency_by_execution: Mutex<BTreeMap<ExecutionRef, BTreeSet<String>>>,
    #[cfg(any(test, feature = "testing"))]
    pub(super) premeasured_start_view_bytes_wasted: AtomicUsize,
    #[cfg(test)]
    pub(super) start_admission_lock_samples: StartAdmissionLockSamples,
    control_receipts: Mutex<
        BTreeMap<ExecutionRef, BTreeMap<ControlReceiptIdentity, VolatileControlReceiptEntry>>,
    >,
    pub(super) control_receipt_fence: AtomicU64,
    pub(super) flow_control_releases:
        Mutex<BTreeMap<(ExecutionRef, String), VolatileFlowControlRelease>>,
    #[cfg(any(test, feature = "testing"))]
    pub(super) fault_injector: Mutex<Option<FaultInjector>>,
    #[cfg(any(test, feature = "testing"))]
    pub(super) injected_load_failures: Mutex<BTreeMap<ExecutionRef, usize>>,
    #[cfg(any(test, feature = "testing"))]
    pub(super) injected_load_failure_count: AtomicUsize,
}

#[derive(Clone)]
pub(super) struct VolatileIdempotencyReceipt {
    pub(super) execution: ExecutionRef,
    pub(super) fingerprint: RequestFingerprint,
}

#[cfg(test)]
pub(super) struct StartAdmissionLockSamples {
    pub(super) wait_ns: [AtomicU64; 11],
    pub(super) hold_ns: [AtomicU64; 11],
}

#[cfg(test)]
impl StartAdmissionLockSamples {
    const BUCKETS_NS: [u64; 10] = [
        1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000,
    ];

    fn new() -> Self {
        Self {
            wait_ns: array_from_fn(|_| AtomicU64::new(0)),
            hold_ns: array_from_fn(|_| AtomicU64::new(0)),
        }
    }

    pub(super) fn record(&self, wait: Duration, hold: Duration) {
        Self::record_duration(&self.wait_ns, wait);
        Self::record_duration(&self.hold_ns, hold);
    }

    fn record_duration(buckets: &[AtomicU64; 11], elapsed: Duration) {
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        let bucket = Self::BUCKETS_NS
            .iter()
            .position(|upper| nanos <= *upper)
            .unwrap_or(Self::BUCKETS_NS.len());
        buckets[bucket].fetch_add(1, Ordering::Relaxed);
    }
}

enum VolatileControlReceiptEntry {
    Claim(ControlReceiptClaim),
    Receipt(ControlReceiptRecord),
}

pub(super) struct VolatileFlowControlRelease {
    pub(super) created_at: DateTime<Utc>,
    pub(super) leased_until: Option<DateTime<Utc>>,
    pub(super) acknowledged: bool,
}

#[derive(Default)]
struct VolatileEventIngressState {
    /// Keyed by namespace, environment, publishing organization, and event ID.
    events: BTreeMap<(String, String, Option<String>, String), VolatileEventIngressEvent>,
    source_keys: BTreeSet<(String, String, String, String, Option<String>, u64)>,
    wakes: BTreeMap<String, VolatileEventIngressWake>,
}

struct VolatileEventIngressEvent {
    request: EventIngressRequest,
    expires_at: DateTime<Utc>,
    buffered: bool,
}

struct VolatileEventIngressWake {
    wake: EventIngressWake,
    state: VolatileEventIngressWakeState,
}

enum VolatileEventIngressWakeState {
    Pending,
    Leased(DateTime<Utc>),
    Delivered,
}

impl VolatileExecutionStore {
    pub fn new(queue: Option<Arc<VolatileJobQueue>>) -> Arc<Self> {
        let retained_payloads = queue.as_ref().map_or_else(
            || RetainedPayloadBudget::new(None),
            |queue| queue.retained_payload_budget(),
        );
        Arc::new(Self {
            views: ShardedExecutionViews::new(),
            #[cfg(any(test, feature = "testing"))]
            events: Mutex::new(BTreeMap::new()),
            deliveries: Mutex::new(BTreeMap::new()),
            claims: ShardedExecutionClaims::new(),
            fencing_counter: AtomicU64::new(0),
            restart_links: Mutex::new(BTreeMap::new()),
            restart_links_by_restarted: Mutex::new(BTreeMap::new()),
            queue,
            retained_payloads,
            state_store: Mutex::new(None),
            loads: AtomicUsize::new(0),
            commit_conflicts: AtomicUsize::new(0),
            commit_attempts: AtomicUsize::new(0),
            successful_commits: AtomicUsize::new(0),
            observed_commit_conflicts: AtomicUsize::new(0),
            event_delivery_enabled: AtomicBool::new(true),
            event_delivery_fails: AtomicBool::new(false),
            capabilities: Mutex::new(PersistenceCapabilities::default()),
            event_ingress: Mutex::new(VolatileEventIngressState::default()),
            source_bindings: Mutex::new(BTreeMap::new()),
            workflow_registry: Mutex::new(RegistryState::default()),
            entity_registry: Mutex::new(EntityRegistryState::default()),
            idempotency: Mutex::new(BTreeMap::new()),
            idempotency_by_execution: Mutex::new(BTreeMap::new()),
            #[cfg(any(test, feature = "testing"))]
            premeasured_start_view_bytes_wasted: AtomicUsize::new(0),
            #[cfg(test)]
            start_admission_lock_samples: StartAdmissionLockSamples::new(),
            control_receipts: Mutex::new(BTreeMap::new()),
            control_receipt_fence: AtomicU64::new(0),
            flow_control_releases: Mutex::new(BTreeMap::new()),
            #[cfg(any(test, feature = "testing"))]
            fault_injector: Mutex::new(None),
            #[cfg(any(test, feature = "testing"))]
            injected_load_failures: Mutex::new(BTreeMap::new()),
            #[cfg(any(test, feature = "testing"))]
            injected_load_failure_count: AtomicUsize::new(0),
        })
    }

    /// Registers a workflow in the in-memory registry without entering an async runtime.
    pub fn register_workflow_immediate(
        &self,
        record: WorkflowRegistryRecord,
    ) -> Result<RegistrationDecision, CoreError> {
        record.validate().map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })?;
        self.workflow_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .register(record.registration)
            .map_err(WorkflowRegistryError::into_core_error)
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn set_fault_injector(&self, injector: FaultInjector) {
        *self
            .fault_injector
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(injector);
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn fail_execution_loads(&self, execution: ExecutionRef, occurrences: usize) {
        if occurrences == 0 {
            return;
        }
        self.injected_load_failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(execution, occurrences);
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn injected_load_failure_count(&self) -> usize {
        self.injected_load_failure_count.load(Ordering::Relaxed)
    }

    pub fn set_capabilities(&self, capabilities: PersistenceCapabilities) {
        *self
            .capabilities
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = capabilities;
    }

    pub fn attach_state_store(&self, state_store: Arc<VolatileStateStore>) {
        *self
            .state_store
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(state_store);
    }

    pub(super) fn with_active_claim<T>(
        &self,
        expected: &NodeClaim,
        now: impl FnOnce() -> DateTime<Utc>,
        operation: impl FnOnce(DateTime<Utc>) -> Result<T, CoreError>,
    ) -> Result<T, CoreError> {
        self.claims
            .with_execution(&expected.execution, false, |claims| {
                let Some(active) = claims.get(&expected.invocation_id) else {
                    return Err(CoreError::ExecutionConflict);
                };
                if active.execution != expected.execution
                    || active.node != expected.node
                    || active.invocation_id != expected.invocation_id
                    || active.generation != expected.generation
                    || active.owner_id != expected.owner_id
                    || active.engine_instance_id != expected.engine_instance_id
                    || active.engine_epoch != expected.engine_epoch
                    || active.fencing_token != expected.fencing_token
                    || active.expires_at <= now()
                {
                    return Err(CoreError::ExecutionConflict);
                }
                operation(active.expires_at)
            })
            .ok_or(CoreError::ExecutionConflict)?
    }

    pub fn disable_event_delivery(&self) {
        self.event_delivery_enabled.store(false, Ordering::Relaxed);
    }

    pub fn fail_event_delivery(&self) {
        self.event_delivery_fails.store(true, Ordering::Relaxed);
    }

    pub fn restore_view(&self, view: ExecutionView) -> Result<(), CoreError> {
        let bytes = execution_payload_bytes(&view);
        let previous = self.views.insert(view, bytes);
        self.retained_payloads.replace(previous, bytes);
        Ok(())
    }

    pub fn retained_payload_bytes(&self) -> usize {
        self.retained_payloads.current()
    }

    #[cfg(test)]
    pub(super) fn accounted_view_payload_bytes(
        &self,
        execution: &ExecutionRef,
    ) -> Option<(ExecutionView, usize)> {
        self.views
            .with_accounted_entry(execution, false, |stored, accounted| {
                stored.clone().map(|view| (view, accounted.bytes()))
            })
            .flatten()
    }

    pub fn retained_payload_limit(&self) -> Option<usize> {
        self.retained_payloads.limit()
    }

    pub fn set_retained_payload_limit(&self, limit: Option<usize>) {
        self.retained_payloads.set_limit(limit);
    }

    #[cfg(feature = "testing")]
    pub fn restore_events_for_testing(
        &self,
        execution: ExecutionRef,
        events: Vec<ExecutionEvent>,
    ) -> Result<(), CoreError> {
        if events
            .windows(2)
            .any(|pair| pair[0].sequence >= pair[1].sequence)
            || events.iter().any(|event| event.execution != execution)
        {
            return Err(CoreError::InvalidCommand {
                reason: "volatile event fixture must be ordered and match its execution".into(),
            });
        }
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(execution, events);
        Ok(())
    }

    pub fn load_calls(&self) -> usize {
        self.loads.load(Ordering::Relaxed)
    }

    pub fn fail_next_commits(&self, count: usize) {
        self.commit_conflicts.store(count, Ordering::Relaxed);
    }

    pub fn commit_attempts(&self) -> usize {
        self.commit_attempts.load(Ordering::Relaxed)
    }

    pub fn successful_commits(&self) -> usize {
        self.successful_commits.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn insert_claim_for_testing(&self, claim: NodeClaim) {
        let execution = claim.execution.clone();
        let invocation = claim.invocation_id.clone();
        self.claims.with_execution(&execution, true, move |claims| {
            claims.insert(invocation, claim);
        });
    }

    #[cfg(test)]
    pub(super) fn claims_empty_for_testing(&self) -> bool {
        self.claims.len() == 0
    }

    pub fn active_claim_count(&self) -> usize {
        self.claims.len()
    }

    #[cfg(test)]
    pub(crate) fn claim_expiries_for_testing(&self) -> Vec<DateTime<Utc>> {
        self.claims.expiries()
    }

    pub fn execution_count(&self) -> usize {
        self.views.len()
    }

    #[cfg(any(feature = "testing", feature = "memory-diagnostics"))]
    pub fn memory_structure_counts(&self) -> BTreeMap<&'static str, usize> {
        let mut counts = BTreeMap::new();
        counts.insert("executionViews", self.views.len());
        counts.insert(
            "idempotencyReceipts",
            self.idempotency
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
        );
        counts.insert(
            "idempotencyExecutionIndexes",
            self.idempotency_by_execution
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
        );
        counts.insert(
            "volatileControlReceipts",
            self.control_receipts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .values()
                .map(BTreeMap::len)
                .sum(),
        );
        let deliveries = self
            .deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        counts.insert(
            "eventDeliveries",
            deliveries.values().map(BTreeMap::len).sum(),
        );
        for status in [
            EventDeliveryStatus::Pending,
            EventDeliveryStatus::Leased,
            EventDeliveryStatus::Delivered,
            EventDeliveryStatus::DeadLettered,
        ] {
            let name = match status {
                EventDeliveryStatus::Pending => "eventDeliveriesPending",
                EventDeliveryStatus::Leased => "eventDeliveriesLeased",
                EventDeliveryStatus::Delivered => "eventDeliveriesDelivered",
                EventDeliveryStatus::DeadLettered => "eventDeliveriesDeadLettered",
            };
            counts.insert(
                name,
                deliveries
                    .values()
                    .flat_map(BTreeMap::values)
                    .filter(|delivery| delivery.status == status)
                    .count(),
            );
        }
        counts.insert(
            "restartLinks",
            self.restart_links
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
        );
        counts.insert(
            "flowControlReleases",
            self.flow_control_releases
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
        );
        let ingress = self
            .event_ingress
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        counts.insert("eventIngressEvents", ingress.events.len());
        counts.insert("eventIngressSourceKeys", ingress.source_keys.len());
        counts.insert("eventIngressWakes", ingress.wakes.len());
        counts.insert("retainedPayloadBytes", self.retained_payloads.current());
        #[cfg(feature = "memory-diagnostics")]
        if let Some(queue) = &self.queue {
            counts.extend(queue.memory_diagnostic_counts());
        }
        counts
    }

    pub fn event_count(&self) -> usize {
        #[cfg(any(test, feature = "testing"))]
        {
            self.events
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .values()
                .map(Vec::len)
                .sum()
        }
        #[cfg(not(any(test, feature = "testing")))]
        {
            0
        }
    }

    pub fn observed_commit_conflicts(&self) -> usize {
        self.observed_commit_conflicts.load(Ordering::Relaxed)
    }

    pub fn pending_outbox(&self) -> usize {
        self.deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .flat_map(BTreeMap::values)
            .filter(|delivery| delivery.status == EventDeliveryStatus::Pending)
            .count()
    }

    pub fn pending_flow_control_releases(&self) -> usize {
        self.flow_control_releases
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .filter(|release| !release.acknowledged)
            .count()
    }

    /// Drops the execution's pending event deliveries and returns how many were removed.
    pub fn discard_pending_event_deliveries(&self, execution: &ExecutionRef) -> usize {
        let mut deliveries = self
            .deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(records) = deliveries.get_mut(execution) else {
            return 0;
        };
        let before = records.len();
        records.retain(|_, delivery| delivery.status != EventDeliveryStatus::Pending);
        let removed = before - records.len();
        if records.is_empty() {
            deliveries.remove(execution);
        }
        removed
    }

    /// Records an unacknowledged flow-control release owned by the execution.
    pub fn track_flow_control_release(
        &self,
        execution: &ExecutionRef,
        transition_id: &str,
        created_at: DateTime<Utc>,
    ) {
        self.flow_control_releases
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                (execution.clone(), transition_id.to_owned()),
                VolatileFlowControlRelease {
                    created_at,
                    leased_until: None,
                    acknowledged: false,
                },
            );
    }

    /// Applies `inspect` to the retained view, if any, without cloning it.
    pub fn inspect_view<T>(
        &self,
        execution: &ExecutionRef,
        inspect: impl FnOnce(&ExecutionView) -> T,
    ) -> Option<T> {
        self.views.inspect(execution, inspect)
    }

    /// Reports whether the root or any execution sharing its root scope is still running.
    #[must_use]
    pub fn has_active_root_consumers(&self, root: &ExecutionRef) -> bool {
        let mut active = false;
        self.views.for_each(|view| {
            active |= !view.status.is_terminal()
                && (&view.execution == root || view.metadata.root_execution.as_ref() == Some(root));
        });
        active
    }

    #[must_use]
    pub fn holds_execution_view(&self, execution: &ExecutionRef) -> bool {
        self.views.contains_key(execution)
    }

    /// Lists the live obligation classes that still reference the execution.
    #[must_use]
    pub fn retained_obligations(&self, execution: &ExecutionRef) -> Vec<RetainedObligation> {
        let publish_jobs = self.queue.as_ref().is_some_and(|queue| {
            queue
                .jobs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .any(|job| job.execution == *execution && matches!(job.kind, JobKind::PublishEvent))
        });
        let undelivered = self
            .deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .flat_map(BTreeMap::values)
            .any(|delivery| {
                &delivery.event.execution == execution
                    && delivery.status != EventDeliveryStatus::Delivered
            });
        let unacknowledged = self
            .flow_control_releases
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|((release_execution, _), release)| {
                release_execution == execution && !release.acknowledged
            });
        [
            (RetainedObligation::PublishEventJobs, publish_jobs),
            (RetainedObligation::UndeliveredEventDeliveries, undelivered),
            (
                RetainedObligation::UnacknowledgedFlowControlReleases,
                unacknowledged,
            ),
        ]
        .into_iter()
        .filter_map(|(obligation, retained)| retained.then_some(obligation))
        .collect()
    }

    pub fn restart_link(&self, execution: &ExecutionRef, generation: i64) -> Option<RestartLink> {
        self.restart_links
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(execution.clone(), generation))
            .cloned()
    }

    async fn enqueue_jobs(&self, context: &NodeContext, jobs: Vec<Job>) -> Result<(), CoreError> {
        if let Some(queue) = &self.queue {
            for job in jobs {
                queue.enqueue(context, job).await?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct PendingGateCommandRecord {
    kind: String,
    gate_id: String,
    receipt: PendingGateReceipt,
}

impl VolatileExecutionStore {
    fn pending_gate_command(
        view: &ExecutionView,
        kind: &str,
        gate_id: &str,
        idempotency_key: &str,
    ) -> Result<Option<PendingGateReceipt>, CoreError> {
        if idempotency_key.trim().is_empty() {
            return Err(CoreError::IdempotencyRequired);
        }
        let Some(record) = view
            .state
            .get(STATE_PENDING_GATE_COMMANDS)
            .and_then(Value::as_object)
            .and_then(|commands| commands.get(idempotency_key))
        else {
            return Ok(None);
        };
        let record: PendingGateCommandRecord = PendingGateCommandRecord::deserialize(record)
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?;
        if record.kind != kind || record.gate_id != gate_id {
            return Err(CoreError::ExecutionConflict);
        }
        let mut receipt = record.receipt;
        receipt.duplicate = true;
        Ok(Some(receipt))
    }

    fn record_pending_gate_command(
        view: &mut ExecutionView,
        kind: &str,
        gate_id: &str,
        idempotency_key: &str,
        receipt: PendingGateReceipt,
    ) -> Result<(), CoreError> {
        let commands = view
            .state
            .entry(STATE_PENDING_GATE_COMMANDS)
            .or_insert_with(|| Value::Object(JsonMap::new()))
            .as_object_mut()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "pending gate command history is invalid".into(),
            })?;
        let record = PendingGateCommandRecord {
            kind: kind.into(),
            gate_id: gate_id.into(),
            receipt,
        };
        commands.insert(
            idempotency_key.into(),
            serde_json::to_value(record).map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?,
        );
        Ok(())
    }

    #[cfg(any(test, feature = "testing"))]
    fn append_pending_gate_event(
        &self,
        before: ExecutionView,
        after: ExecutionView,
        kind: EventKind,
        at: DateTime<Utc>,
    ) {
        let sequence = self
            .events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&after.execution)
            .map_or(0, |events| events.len() as u64);
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(after.execution.clone())
            .or_default()
            .push(ExecutionEvent {
                event_schema_version: EVENT_SCHEMA_VERSION,
                sequence,
                transition_id: ExecutionView::transition_id(
                    &after.execution.execution_id,
                    after.generation,
                    "",
                    kind.as_str(),
                ),
                execution: after.execution.clone(),
                generation: after.generation,
                revision: after.revision,
                kind: kind.as_str().into(),
                at,
                before: Some(Arc::new(before)),
                after: Arc::new(after),
                cause: None,
                error: None,
                migration: None,
            });
    }
}

fn ingress_delivery_id(
    scope: &EventIngressRequest,
    event_id: &str,
    execution: &ExecutionRef,
    wait_id: &str,
    expires_at: DateTime<Utc>,
) -> String {
    let canonical = format!(
        "{}\0{}\0{}\0{}\0{}\0{}",
        scope.scope.namespace,
        scope.scope.environment,
        event_id,
        execution,
        wait_id,
        expires_at.timestamp_millis()
    );
    format!(
        "event-wake-{}",
        hex::encode(Sha256::digest(canonical.as_bytes()))
    )
}

fn subscription_wait_id(subscription: &EventSubscription) -> String {
    subscription
        .registration
        .get("waitId")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or(&subscription.invocation_id)
        .to_owned()
}

fn matching_subscription(
    subscription: &EventSubscription,
    event_name: &str,
    correlation_key: Option<&str>,
    now: DateTime<Utc>,
) -> Option<(String, String, bool)> {
    if !subscription.state.is_active() || subscription.is_expired_at(now) {
        return None;
    }
    let SubscriptionKind::Event {
        event_name: registered_name,
        ..
    } = &subscription.kind
    else {
        return None;
    };
    let matches = match correlation_key {
        Some(key) => subscription.kind.matches_event(event_name, key),
        None => registered_name == event_name,
    };
    if !matches {
        return None;
    }
    let cancel_on = subscription
        .registration
        .get("kind")
        .and_then(Value::as_str)
        == Some("cancel_on");
    let node_id = subscription
        .registration
        .get("nodeId")
        .and_then(Value::as_str)
        .unwrap_or(&subscription.node)
        .to_owned();
    Some((node_id, subscription_wait_id(subscription), cancel_on))
}

struct IngressWakeInput<'a> {
    request: &'a EventIngressRequest,
    event_id: &'a str,
    execution: &'a ExecutionRef,
    invocation_id: &'a str,
    node: &'a NodeDefinition,
    wait_id: &'a str,
    definition_hash: &'a str,
    generation: i64,
    now: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    cancel_on: bool,
}

fn ingress_wake(input: &IngressWakeInput<'_>) -> Result<EventIngressWake, CoreError> {
    let IngressWakeInput {
        request,
        event_id,
        execution,
        invocation_id,
        node,
        wait_id,
        definition_hash,
        generation,
        now,
        expires_at,
        cancel_on,
    } = input;
    let delivery_id = ingress_delivery_id(request, event_id, execution, wait_id, *expires_at);
    Ok(EventIngressWake {
        delivery_id: delivery_id.clone(),
        job: Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: (**execution).clone(),
            invocation_id: InvocationId::new(invocation_id)?,
            namespace: request.scope.namespace.clone(),
            environment: request.scope.environment.clone(),
            enqueued_at: Some(*now),
            generation: *generation,
            definition_hash: if definition_hash.is_empty() {
                DefinitionHash::legacy_empty()
            } else {
                DefinitionHash::new(definition_hash)?
            },
            transition_id: TransitionId::new(delivery_id)?,
            node: JobNodeRef::try_from(*node)?,
            kind: if *cancel_on {
                JobKind::CancelOn {
                    payload: WakePayload {
                        event_name: Some(request.event.event_type.clone()),
                        correlation_digest: Some(SubscriptionKind::correlation_digest(
                            &request.event.correlation_key,
                        )),
                        event: request.event.payload.clone(),
                        ..WakePayload::default()
                    },
                }
            } else {
                JobKind::Wake {
                    reason: WakeReason::Event,
                    payload: WakePayload {
                        event_name: Some(request.event.event_type.clone()),
                        correlation_digest: Some(SubscriptionKind::correlation_digest(
                            &request.event.correlation_key,
                        )),
                        event: request.event.payload.clone(),
                        ..WakePayload::default()
                    },
                }
            },
        },
    })
}

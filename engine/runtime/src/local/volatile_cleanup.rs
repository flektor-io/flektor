//! Execution cleanup coordinator for the volatile (stateless) Host profile.
//!
//! `HostBuilder::in_memory` composes several independent in-memory stores. Each of them keeps
//! execution-owned entries: the execution store holds the view, journal, receipts, and queue jobs;
//! the state store holds `Execution` and `RootExecution` scopes; the promise store holds promises
//! and awakeable escrow; the scheduler holds pending wakes. [`VolatileExecutionCleanup`] keeps
//! concrete references to those stores so one call releases every exclusive index of a terminal
//! execution without widening the `ExecutionStore` port.
//!
//! Shared state (`Workflow`, `Namespace`, and `Entity` scopes), registered definitions, source
//! bindings, and handlers are never released here. Live obligations that must still drain
//! (publication jobs, undelivered event deliveries, and unacknowledged flow-control releases) are
//! kept and reported through [`PurgeReport::retained`]. When the Host has no runtime event sink,
//! nothing ever dispatches pending event deliveries, so they are not live obligations: cleanup
//! discards them instead of keeping them forever.

#[cfg(any(feature = "testing", feature = "memory-diagnostics"))]
use std::collections::BTreeMap;
use std::ptr;
use std::sync::Arc;

#[cfg(any(feature = "testing", feature = "memory-diagnostics"))]
use crate::application::plan::WorkflowCompiler;
use crate::contracts::ports::{
    ExecutionRetentionStore, ExecutionStore, PurgeReport, PurgeScope, RetainedObligation,
    RuntimePorts, SchedulerAdapter,
};
use crate::control::ControlScope;
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::state::{ExecutionView, StateScope};
#[cfg(any(feature = "testing", feature = "memory-diagnostics"))]
use crate::engine::cache_entry_counts;
use crate::in_memory_scheduler::InMemoryScheduler;
use crate::local::volatile::{VolatileExecutionStore, VolatilePromiseStore, VolatileStateStore};

/// Releases the exclusive in-memory indexes of one terminal execution.
///
/// # Invariants
///
/// - Every step is idempotent: a second call for the same execution releases nothing and reports
///   zero removed entries.
/// - A retained view must be terminal and belong to the requested scope.
/// - `RootExecution` state is released only when no running execution still shares the root.
pub struct VolatileExecutionCleanup {
    store: Arc<VolatileExecutionStore>,
    state: Arc<VolatileStateStore>,
    promises: Arc<VolatilePromiseStore>,
    scheduler: Arc<InMemoryScheduler>,
    event_dispatch: RuntimeEventDispatch,
}

/// Whether a runtime event sink dispatches the store's pending event deliveries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RuntimeEventDispatch {
    #[default]
    Dispatched,
    Undispatched,
}

impl RuntimeEventDispatch {
    #[must_use]
    pub const fn from_sink_configured(configured: bool) -> Self {
        if configured {
            Self::Dispatched
        } else {
            Self::Undispatched
        }
    }
}

/// Entries released by one [`VolatileExecutionCleanup::cleanup_execution`] call.
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use]
pub struct CleanupReport {
    pub purge: PurgeReport,
    pub state_entries_removed: usize,
    pub promises_removed: usize,
    pub timers_removed: usize,
    pub undispatched_events_removed: usize,
}

impl CleanupReport {
    #[must_use]
    pub fn released_nothing(&self) -> bool {
        self.purge.already_absent
            && self.purge.journal_events_removed == 0
            && self.purge.receipts_removed == 0
            && self.state_entries_removed == 0
            && self.promises_removed == 0
            && self.timers_removed == 0
            && self.undispatched_events_removed == 0
    }
}

/// Entries that still reference one execution in the volatile stores.
///
/// Cardinality checks use this snapshot to prove that cleanup left no execution-owned index
/// behind, apart from the reported live obligations.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VolatileExecutionInventory {
    pub execution_view: bool,
    pub execution_state_entries: usize,
    pub root_state_entries: usize,
    pub promises: usize,
    pub timers: usize,
    pub retained: Vec<RetainedObligation>,
}

impl VolatileExecutionInventory {
    #[must_use]
    pub fn is_released(&self) -> bool {
        !self.execution_view
            && self.execution_state_entries == 0
            && self.root_state_entries == 0
            && self.promises == 0
            && self.timers == 0
            && self.retained.is_empty()
    }
}

impl VolatileExecutionCleanup {
    pub fn new(
        store: Arc<VolatileExecutionStore>,
        state: Arc<VolatileStateStore>,
        promises: Arc<VolatilePromiseStore>,
        scheduler: Arc<InMemoryScheduler>,
    ) -> Self {
        Self {
            store,
            state,
            promises,
            scheduler,
            event_dispatch: RuntimeEventDispatch::default(),
        }
    }

    #[must_use]
    pub fn with_event_dispatch(self, event_dispatch: RuntimeEventDispatch) -> Self {
        Self {
            event_dispatch,
            ..self
        }
    }

    /// Purges the execution and releases its state scopes, promises, escrow, and timers.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::InvalidCommand`] for an invalid scope or a running execution,
    /// [`CoreError::ExecutionNotFound`] when the retained view belongs to another scope, and the
    /// store or scheduler error when a release step fails.
    pub async fn cleanup_execution(
        &self,
        context: &NodeContext,
        scope: &ControlScope,
        execution: &ExecutionRef,
    ) -> Result<CleanupReport, CoreError> {
        scope.validate()?;
        let root = self
            .store
            .inspect_view(execution, |view| Self::admit(view, scope))
            .transpose()?
            .flatten()
            .unwrap_or_else(|| execution.clone());
        let undispatched_events_removed = match self.event_dispatch {
            RuntimeEventDispatch::Dispatched => 0,
            RuntimeEventDispatch::Undispatched => {
                self.store.discard_pending_event_deliveries(execution)
            }
        };
        let purge = self
            .store
            .purge_execution(context, execution, PurgeScope::Everything)
            .await?;
        let mut state_entries_removed = self
            .state
            .remove_scope(&StateScope::Execution(execution.clone()));
        if !self.store.has_active_root_consumers(&root) {
            state_entries_removed += self.state.remove_scope(&StateScope::RootExecution(root));
        }
        let promises_removed = self.promises.remove_execution(execution);
        let timers_removed = self.scheduler.cancel_execution(execution)?;
        Ok(CleanupReport {
            purge,
            state_entries_removed,
            promises_removed,
            timers_removed,
            undispatched_events_removed,
        })
    }

    /// Counts the entries that still reference `execution` in every volatile store.
    ///
    /// # Errors
    ///
    /// Returns a [`CoreError`] when the scheduler state cannot be read.
    pub fn inventory(
        &self,
        execution: &ExecutionRef,
    ) -> Result<VolatileExecutionInventory, CoreError> {
        Ok(VolatileExecutionInventory {
            execution_view: self.store.holds_execution_view(execution),
            execution_state_entries: self
                .state
                .scope_len(&StateScope::Execution(execution.clone())),
            root_state_entries: self
                .state
                .scope_len(&StateScope::RootExecution(execution.clone())),
            promises: self.promises.execution_len(execution),
            timers: self.scheduler.pending_for(execution)?,
            retained: self.store.retained_obligations(execution),
        })
    }

    pub fn store(&self) -> &Arc<VolatileExecutionStore> {
        &self.store
    }

    pub fn state(&self) -> &Arc<VolatileStateStore> {
        &self.state
    }

    pub fn promises(&self) -> &Arc<VolatilePromiseStore> {
        &self.promises
    }

    #[must_use]
    pub fn scheduler(&self) -> Arc<dyn SchedulerAdapter> {
        Arc::clone(&self.scheduler) as Arc<dyn SchedulerAdapter>
    }

    /// Counts volatile indexes and global plan caches for sustained-load diagnostics.
    #[cfg(any(feature = "testing", feature = "memory-diagnostics"))]
    pub fn memory_structure_counts(&self) -> BTreeMap<&'static str, usize> {
        let mut counts = self.store.memory_structure_counts();
        let compiler = WorkflowCompiler::global().stats();
        let (redaction_definitions, redaction_plans) = cache_entry_counts();
        counts.insert("compiledWorkflowCacheEntries", compiler.entries);
        counts.insert("redactionDefinitionCacheEntries", redaction_definitions);
        counts.insert("compiledRedactionPlanCacheEntries", redaction_plans);
        counts
    }

    /// Reports whether the Host still routes every port this coordinator cleans.
    ///
    /// A builder override of the store, state, promise, or scheduler port would otherwise leave
    /// the coordinator releasing entries from stores the runtime no longer uses.
    #[must_use]
    pub fn is_bound_to(
        &self,
        store: Option<&Arc<dyn ExecutionStore>>,
        ports: &RuntimePorts,
    ) -> bool {
        Self::shares(store, &self.store)
            && Self::shares(ports.state.as_ref(), &self.state)
            && Self::shares(ports.promises.as_ref(), &self.promises)
            && Self::shares(ports.scheduler.as_ref(), &self.scheduler)
    }

    fn shares<P: ?Sized, C>(port: Option<&Arc<P>>, concrete: &Arc<C>) -> bool {
        port.is_some_and(|port| ptr::addr_eq(Arc::as_ptr(port), Arc::as_ptr(concrete)))
    }

    fn admit(
        view: &ExecutionView,
        scope: &ControlScope,
    ) -> Result<Option<ExecutionRef>, CoreError> {
        if view.metadata.namespace != scope.namespace
            || view.metadata.environment != scope.environment
        {
            return Err(CoreError::ExecutionNotFound);
        }
        if !view.status.is_terminal() {
            return Err(CoreError::InvalidCommand {
                reason: "volatile cleanup requires a terminal execution".into(),
            });
        }
        Ok(view.metadata.root_execution.clone())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use std::time::Duration;

    use chrono::{Duration as ChronoDuration, Utc};
    use serde_json::json;

    use super::CleanupReport;
    use crate::contracts::ports::{
        DurablePromisePort, EventDelivery, EventDeliveryStatus, ExecutionEventIngressStore,
        ExecutionFlowControlStore, ExecutionStore, JobConsumer, JobQueue, ReleaseFlowControl,
        RetainedObligation, RuntimeEvent, RuntimePorts, ScheduleRequest, StateStorePort,
    };
    use crate::control::ControlScope;
    use crate::domain::context::{
        DefinitionHash, ExecutionRef, InvocationId, NodeContext, TransitionId,
    };
    use crate::domain::error::CoreError;
    use crate::domain::node::{NodeDefinition, PromiseRef};
    use crate::domain::state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, Job, JobKind,
        JobNodeRef, NORMALIZED_SCHEMA_VERSION, NamespaceStateScope, StateKey, StateMutation,
        StateOperation, StateScope, WorkflowStateScope,
    };
    use crate::domain::utils::JsonMap;
    use crate::in_memory_scheduler::InMemoryScheduler;
    use crate::local::volatile::{
        VolatileExecutionStore, VolatileJobQueue, VolatilePromiseStore, VolatileStateStore,
    };
    use crate::local::volatile_cleanup::{RuntimeEventDispatch, VolatileExecutionCleanup};

    struct Fixture {
        queue: Arc<VolatileJobQueue>,
        cleanup: VolatileExecutionCleanup,
    }

    impl Fixture {
        fn new() -> Self {
            let queue = VolatileJobQueue::new(64);
            let store = VolatileExecutionStore::new(Some(Arc::clone(&queue)));
            let promises = VolatilePromiseStore::new_with_claim_store(Arc::clone(&store));
            let cleanup = VolatileExecutionCleanup::new(
                store,
                VolatileStateStore::new(),
                promises,
                InMemoryScheduler::new(Arc::clone(&queue) as Arc<dyn JobQueue>),
            );
            Self { queue, cleanup }
        }

        fn scope() -> ControlScope {
            ControlScope {
                organization: "test-org".into(),
                namespace: "test".into(),
                environment: "local".into(),
            }
        }

        fn execution(id: &str) -> ExecutionRef {
            ExecutionRef::new(id, "run-0").expect("execution reference")
        }

        fn context() -> NodeContext {
            NodeContext::new()
        }

        fn restore(&self, execution: &ExecutionRef, status: &str, root: Option<&ExecutionRef>) {
            let snapshot =
                serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot");
            let mut metadata = json!({
                "now": "2026-01-02T03:04:05Z",
                "namespace": "test",
                "environment": "local",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": snapshot,
            });
            if let Some(root) = root {
                metadata["rootExecution"] = serde_json::to_value(root).expect("root reference");
            }
            let view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
                "execution": execution,
                "definition": {
                    "api_version": "1.0.0",
                    "workflow": {"id": "cleanup", "event_schema": {"type": "object"}},
                    "nodes": []
                },
                "event": {},
                "context": {},
                "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
                "feature_decision_snapshot": snapshot,
                "state": {},
                "metadata": metadata,
                "status": status,
                "revision": 1,
                "pending_invocations": {},
                "timeline": [],
                "nodes": {}
            }))
            .expect("execution view");
            self.cleanup
                .store()
                .restore_view(view)
                .expect("restore execution view");
        }

        async fn put_state(&self, scope: StateScope, key: &str) {
            self.cleanup
                .state()
                .apply(
                    &Self::context(),
                    StateMutation {
                        scope,
                        operations: vec![StateOperation::Set {
                            key: StateKey::user(key).expect("state key"),
                            value: json!(1),
                            expected_revision: Some(0),
                        }],
                        fencing_token: None,
                    },
                )
                .await
                .expect("write state");
        }

        fn publication(execution: &ExecutionRef) -> Job {
            Job {
                schema_version: NORMALIZED_SCHEMA_VERSION,
                execution: execution.clone(),
                invocation_id: InvocationId::new("publication").expect("invocation id"),
                namespace: "test".into(),
                environment: "local".into(),
                enqueued_at: None,
                generation: 0,
                definition_hash: DefinitionHash::legacy_empty(),
                transition_id: TransitionId::new("publication").expect("transition id"),
                node: JobNodeRef::named("publish").expect("node id"),
                kind: JobKind::PublishEvent,
            }
        }

        async fn put_promise(&self, execution: &ExecutionRef) {
            self.cleanup
                .promises()
                .create(
                    &Self::context(),
                    PromiseRef::new(execution.clone(), "approval").expect("promise"),
                    None,
                )
                .await
                .expect("create promise");
        }

        async fn put_timer(&self, execution: &ExecutionRef) {
            self.cleanup
                .scheduler()
                .schedule(
                    &Self::context(),
                    None,
                    ScheduleRequest {
                        execution: execution.clone(),
                        invocation_id: "invocation".into(),
                        node_id: "timer".into(),
                        node: NodeDefinition {
                            id: "timer".into(),
                            ..NodeDefinition::default()
                        },
                        wake_at: Utc::now() + ChronoDuration::hours(1),
                        payload: JsonMap::new(),
                    },
                )
                .await
                .expect("schedule timer");
        }

        async fn cleanup(&self, execution: &ExecutionRef) -> CleanupReport {
            self.cleanup
                .cleanup_execution(&Self::context(), &Self::scope(), execution)
                .await
                .expect("cleanup execution")
        }
    }

    #[tokio::test]
    async fn cleanup_releases_execution_state_promises_and_timers() {
        // Arrange
        let fixture = Fixture::new();
        let execution = Fixture::execution("cleanup-owned");
        fixture.restore(&execution, "succeeded", None);
        fixture
            .put_state(StateScope::Execution(execution.clone()), "local")
            .await;
        fixture
            .put_state(StateScope::RootExecution(execution.clone()), "root")
            .await;
        fixture.put_promise(&execution).await;
        fixture.put_timer(&execution).await;

        // Act
        let report = fixture.cleanup(&execution).await;

        // Assert
        assert!(report.purge.result_removed);
        assert_eq!(report.state_entries_removed, 2);
        assert_eq!(report.promises_removed, 1);
        assert_eq!(report.timers_removed, 1);
        assert!(
            fixture
                .cleanup
                .inventory(&execution)
                .expect("inventory")
                .is_released()
        );
    }

    #[cfg(feature = "memory-diagnostics")]
    #[tokio::test]
    async fn memory_structure_counts_return_to_baseline_after_many_terminal_cleanups() {
        let mut fixture = Fixture::new();
        fixture.cleanup = fixture
            .cleanup
            .with_event_dispatch(RuntimeEventDispatch::Undispatched);
        let baseline = fixture.cleanup.memory_structure_counts();

        for index in 0..256 {
            let execution = Fixture::execution(&format!("sustained-{index}"));
            fixture.restore(&execution, "succeeded", None);
            fixture
                .cleanup
                .store()
                .enqueue_event_deliveries(
                    &Fixture::context(),
                    vec![EventDelivery {
                        delivery_id: format!("sustained-delivery-{index}"),
                        event: RuntimeEvent {
                            execution: execution.clone(),
                            ..RuntimeEvent::default()
                        },
                        status: EventDeliveryStatus::Pending,
                        ..EventDelivery::default()
                    }],
                )
                .await
                .expect("enqueue event delivery");
            let during = fixture.cleanup.memory_structure_counts();
            assert_eq!(during.get("executionViews"), Some(&1));
            assert_eq!(during.get("eventDeliveries"), Some(&1));
            assert!(
                during
                    .get("retainedPayloadBytes")
                    .copied()
                    .unwrap_or_default()
                    > 0
            );
            let _ = fixture.cleanup(&execution).await;
        }

        let after = fixture.cleanup.memory_structure_counts();
        for name in [
            "executionViews",
            "idempotencyReceipts",
            "idempotencyExecutionIndexes",
            "volatileControlReceipts",
            "eventDeliveries",
            "restartLinks",
            "flowControlReleases",
            "eventIngressEvents",
            "eventIngressSourceKeys",
            "eventIngressWakes",
            "retainedPayloadBytes",
        ] {
            assert_eq!(
                after.get(name),
                baseline.get(name),
                "{name} did not return to baseline"
            );
        }
    }

    #[tokio::test]
    async fn cleanup_keeps_workflow_and_namespace_state() {
        // Arrange
        let fixture = Fixture::new();
        let execution = Fixture::execution("cleanup-shared");
        fixture.restore(&execution, "succeeded", None);
        let workflow = StateScope::Workflow(WorkflowStateScope {
            namespace: "test".into(),
            environment: "local".into(),
            workflow_id: "shared".into(),
        });
        let namespace = StateScope::Namespace(NamespaceStateScope {
            namespace: "test".into(),
            environment: "local".into(),
            name: "shared".into(),
        });
        fixture.put_state(workflow.clone(), "workflow").await;
        fixture.put_state(namespace.clone(), "namespace").await;

        // Act
        let report = fixture.cleanup(&execution).await;

        // Assert
        assert_eq!(report.state_entries_removed, 0);
        assert_eq!(fixture.cleanup.state().scope_len(&workflow), 1);
        assert_eq!(fixture.cleanup.state().scope_len(&namespace), 1);
    }

    #[tokio::test]
    async fn root_state_survives_while_a_child_sharing_the_root_is_running() {
        // Arrange
        let fixture = Fixture::new();
        let root = Fixture::execution("cleanup-root");
        let child = Fixture::execution("cleanup-child");
        fixture.restore(&root, "succeeded", None);
        fixture.restore(&child, "running", Some(&root));
        fixture
            .put_state(StateScope::RootExecution(root.clone()), "root")
            .await;

        // Act
        let report = fixture.cleanup(&root).await;

        // Assert
        assert_eq!(report.state_entries_removed, 0);
        assert_eq!(
            fixture
                .cleanup
                .state()
                .scope_len(&StateScope::RootExecution(root)),
            1
        );
    }

    #[tokio::test]
    async fn root_state_is_released_by_the_last_execution_sharing_the_root() {
        // Arrange
        let fixture = Fixture::new();
        let root = Fixture::execution("cleanup-last-root");
        let child = Fixture::execution("cleanup-last-child");
        fixture.restore(&root, "succeeded", None);
        fixture.restore(&child, "running", Some(&root));
        fixture
            .put_state(StateScope::RootExecution(root.clone()), "root")
            .await;
        let _ = fixture.cleanup(&root).await;
        fixture.restore(&child, "succeeded", Some(&root));

        // Act
        let report = fixture.cleanup(&child).await;

        // Assert
        assert_eq!(report.state_entries_removed, 1);
        assert_eq!(
            fixture
                .cleanup
                .state()
                .scope_len(&StateScope::RootExecution(root)),
            0
        );
    }

    #[tokio::test]
    async fn cleanup_is_idempotent_and_releases_nothing_on_the_second_call() {
        // Arrange
        let fixture = Fixture::new();
        let execution = Fixture::execution("cleanup-idempotent");
        fixture.restore(&execution, "failed", None);
        fixture
            .put_state(StateScope::Execution(execution.clone()), "local")
            .await;
        fixture.put_timer(&execution).await;
        let first = fixture.cleanup(&execution).await;

        // Act
        let second = fixture.cleanup(&execution).await;

        // Assert
        assert!(!first.released_nothing());
        assert!(second.released_nothing());
    }

    #[tokio::test]
    async fn cleanup_rejects_a_running_execution_without_releasing_it() {
        // Arrange
        let fixture = Fixture::new();
        let execution = Fixture::execution("cleanup-running");
        fixture.restore(&execution, "running", None);

        // Act
        let error = fixture
            .cleanup
            .cleanup_execution(&Fixture::context(), &Fixture::scope(), &execution)
            .await
            .expect_err("a running execution is not cleaned");

        // Assert
        assert!(matches!(error, CoreError::InvalidCommand { .. }));
        assert!(fixture.cleanup.store().holds_execution_view(&execution));
    }

    #[tokio::test]
    async fn cleanup_rejects_an_execution_from_another_scope() {
        // Arrange
        let fixture = Fixture::new();
        let execution = Fixture::execution("cleanup-foreign");
        fixture.restore(&execution, "succeeded", None);
        let foreign = ControlScope {
            organization: "test-org".into(),
            namespace: "other".into(),
            environment: "local".into(),
        };

        // Act
        let error = fixture
            .cleanup
            .cleanup_execution(&Fixture::context(), &foreign, &execution)
            .await
            .expect_err("a foreign scope does not clean the execution");

        // Assert
        assert!(matches!(error, CoreError::ExecutionNotFound));
        assert!(fixture.cleanup.store().holds_execution_view(&execution));
    }

    #[tokio::test]
    async fn purge_reports_and_then_drains_every_retained_obligation_class() {
        // Arrange
        let fixture = Fixture::new();
        let execution = Fixture::execution("cleanup-obligations");
        fixture.restore(&execution, "succeeded", None);
        let store = Arc::clone(fixture.cleanup.store());
        fixture
            .queue
            .enqueue(&Fixture::context(), Fixture::publication(&execution))
            .await
            .expect("enqueue publication");
        store
            .enqueue_event_deliveries(
                &Fixture::context(),
                vec![EventDelivery {
                    delivery_id: "pending-delivery".into(),
                    event: RuntimeEvent {
                        execution: execution.clone(),
                        ..RuntimeEvent::default()
                    },
                    status: EventDeliveryStatus::Pending,
                    ..EventDelivery::default()
                }],
            )
            .await
            .expect("record delivery");
        store.track_flow_control_release(&execution, "release-1", Utc::now());
        let reported = fixture.cleanup(&execution).await;

        // Act
        let delivery = fixture
            .queue
            .receive(&Fixture::context())
            .await
            .expect("receive publication");
        delivery
            .control
            .ack(&Fixture::context())
            .await
            .expect("ack publication");
        let mut leased = store
            .lease_event_deliveries(&Fixture::context(), Utc::now(), Duration::from_secs(30), 8)
            .await
            .expect("lease delivery");
        let mut settled = leased.pop().expect("leased delivery");
        settled.status = EventDeliveryStatus::Delivered;
        store
            .settle_event_delivery(&Fixture::context(), settled)
            .await
            .expect("settle delivery");
        store
            .ack_flow_control_release(
                &Fixture::context(),
                &ReleaseFlowControl {
                    execution: execution.clone(),
                    transition_id: "release-1".into(),
                },
            )
            .await
            .expect("ack release");
        let drained = fixture.cleanup(&execution).await;

        // Assert
        assert!(
            RetainedObligation::ALL
                .into_iter()
                .all(|obligation| reported.purge.retains(obligation))
        );
        assert!(drained.purge.retained.is_empty());
        assert!(
            fixture
                .cleanup
                .inventory(&execution)
                .expect("inventory")
                .is_released()
        );
    }

    #[tokio::test]
    async fn cleanup_discards_pending_events_when_no_sink_dispatches_them() {
        // Arrange
        let mut fixture = Fixture::new();
        fixture.cleanup = fixture
            .cleanup
            .with_event_dispatch(RuntimeEventDispatch::Undispatched);
        let execution = Fixture::execution("cleanup-undispatched");
        fixture.restore(&execution, "succeeded", None);
        fixture
            .cleanup
            .store()
            .enqueue_event_deliveries(
                &Fixture::context(),
                vec![EventDelivery {
                    delivery_id: "undispatched-delivery".into(),
                    event: RuntimeEvent {
                        execution: execution.clone(),
                        ..RuntimeEvent::default()
                    },
                    status: EventDeliveryStatus::Pending,
                    ..EventDelivery::default()
                }],
            )
            .await
            .expect("record delivery");

        // Act
        let report = fixture.cleanup(&execution).await;

        // Assert
        assert_eq!(report.undispatched_events_removed, 1);
        assert!(report.purge.retained.is_empty());
    }

    #[test]
    fn the_coordinator_is_bound_only_to_the_ports_it_cleans() {
        // Arrange
        let fixture = Fixture::new();
        let store: Arc<dyn ExecutionStore> = Arc::clone(fixture.cleanup.store()) as _;
        let ports = RuntimePorts {
            state: Some(Arc::clone(fixture.cleanup.state()) as Arc<dyn StateStorePort>),
            promises: Some(Arc::clone(fixture.cleanup.promises()) as Arc<dyn DurablePromisePort>),
            scheduler: Some(fixture.cleanup.scheduler()),
            ..RuntimePorts::default()
        };
        let replaced_store: Arc<dyn ExecutionStore> = VolatileExecutionStore::new(None);

        // Act
        let bound = fixture.cleanup.is_bound_to(Some(&store), &ports);
        let rebound = fixture.cleanup.is_bound_to(Some(&replaced_store), &ports);

        // Assert
        assert!(bound);
        assert!(!rebound);
    }
}

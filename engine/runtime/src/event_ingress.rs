use crate::contracts::durable_signals::SignalReceipt;
use crate::contracts::ports::{
    EventDeliveryPolicy, EventIngressPort, EventIngressReceipt, EventIngressRequest,
    EventIngressWake, EventPort, EventWaitRequest, ExecutionStore, JobQueue, SignalIngressRequest,
};
use crate::domain::context::{Clock, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::utils::JsonMap;
use async_trait::async_trait;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

pub struct DurableEventBroker {
    store: Arc<dyn ExecutionStore>,
    queue: Arc<dyn JobQueue>,
    clock: Arc<dyn Clock>,
    policy: EventDeliveryPolicy,
    ids: AtomicU64,
}

impl DurableEventBroker {
    pub fn new(
        store: Arc<dyn ExecutionStore>,
        queue: Arc<dyn JobQueue>,
        clock: Arc<dyn Clock>,
        policy: EventDeliveryPolicy,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            queue,
            clock,
            policy,
            ids: AtomicU64::new(0),
        })
    }

    async fn enqueue_wakes(
        &self,
        context: &NodeContext,
        wakes: Vec<EventIngressWake>,
    ) -> Result<usize, CoreError> {
        let mut delivered = 0;
        for wake in wakes {
            self.queue.enqueue(context, wake.job).await?;
            self.store
                .settle_event_ingress_wake(context, &wake.delivery_id)
                .await?;
            delivered += 1;
        }
        Ok(delivered)
    }

    fn next_wait_id(&self) -> String {
        format!("event-wait-{}", self.ids.fetch_add(1, Ordering::Relaxed))
    }
}

#[async_trait]
impl EventIngressPort for DurableEventBroker {
    async fn publish(
        &self,
        context: &NodeContext,
        request: EventIngressRequest,
    ) -> Result<EventIngressReceipt, CoreError> {
        if !self.store.supports_event_ingress() {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "durable event ingress store".into(),
            });
        }
        self.store.validate_event_ingress(context, &request).await?;
        let now = self.clock.now();
        let expires_at = now
            + chrono::Duration::from_std(Duration::from_millis(self.policy.buffer_ttl_ms))
                .map_err(|_| CoreError::InvalidCommand {
                    reason: "event buffer TTL is too large".into(),
                })?;
        let event_id = request.event.event_id.clone();
        let plan = self
            .store
            .persist_event_ingress(context, request, now, expires_at)
            .await?;
        let delivered_waits = if plan.duplicate {
            0
        } else {
            self.enqueue_wakes(context, plan.wakes).await? as u64
        };
        Ok(EventIngressReceipt {
            event_id,
            delivered_waits,
            duplicate: plan.duplicate,
        })
    }

    async fn publish_signal(
        &self,
        context: &NodeContext,
        request: SignalIngressRequest,
    ) -> Result<SignalReceipt, CoreError> {
        request.validate()?;
        if !self.store.supports_event_ingress() {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "durable event ingress store".into(),
            });
        }
        self.store
            .validate_event_ingress(context, &request.ingress)
            .await?;
        let now = self.clock.now();
        let expires_at = now
            + chrono::Duration::from_std(Duration::from_millis(self.policy.buffer_ttl_ms))
                .map_err(|_| CoreError::InvalidCommand {
                    reason: "event buffer TTL is too large".into(),
                })?;
        let plan = self
            .store
            .persist_signal_ingress(context, request, now, expires_at)
            .await?;
        self.enqueue_wakes(context, plan.wakes).await?;
        Ok(plan.receipt)
    }

    async fn recover(&self, context: &NodeContext) -> Result<usize, CoreError> {
        if !self.store.supports_event_ingress() {
            return Ok(0);
        }
        let now = self.clock.now();
        self.store.expire_event_ingress(context, now).await?;
        let wakes = self
            .store
            .lease_event_ingress_wakes(
                context,
                now,
                Duration::from_millis(self.policy.lease_ms),
                usize::MAX,
            )
            .await?;
        self.enqueue_wakes(context, wakes).await
    }
}

#[async_trait]
impl EventPort for DurableEventBroker {
    async fn wait(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        _name: &str,
        _correlation_id: &str,
        _timeout: Duration,
    ) -> Result<JsonMap, CoreError> {
        Err(CoreError::Message {
            message: "durable event ingress requires a registered workflow wait".into(),
        })
    }

    async fn register_wait(
        &self,
        context: &NodeContext,
        _resource: Option<&str>,
        request: EventWaitRequest,
    ) -> Result<String, CoreError> {
        if !self.store.supports_event_ingress() {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "durable event ingress store".into(),
            });
        }
        let wait_id = self.next_wait_id();
        let wakes = self
            .store
            .register_event_ingress_wait(context, request, &wait_id, self.clock.now())
            .await?;
        self.enqueue_wakes(context, wakes).await?;
        Ok(wait_id)
    }

    async fn cancel_wait(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        _wait_id: &str,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{
        EventDeliveryPolicy, EventEnvelope, EventIngressPort, EventIngressRequest,
        EventIngressScope, EventPort, EventWaitRequest, ExecutionEventIngressStore,
        SourceIngressIdentity,
    };
    use crate::domain::context::{
        Clock, ExecutionContext, ExecutionRef, NodeContext, ProductScope,
    };
    use crate::domain::node::{
        EventSubscription, NodeDefinition, Operation, SubscriptionKind, SubscriptionState,
    };
    use crate::domain::state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
    };
    use crate::domain::utils::JsonMap;
    use crate::domain::utils::Version;
    use crate::domain::workflow::{
        EventCatalog, EventSchema, Workflow, WorkflowDocument, WorkflowStatus,
    };
    use crate::event_ingress::DurableEventBroker;
    use crate::local::volatile::{VolatileClock, VolatileExecutionStore, VolatileJobQueue};
    use futures::future::join_all as FutureJoinAll;
    use serde_json::json;
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::time::Duration;

    fn request(id: &str) -> EventIngressRequest {
        EventIngressRequest {
            scope: EventIngressScope {
                namespace: "test".into(),
                environment: "local".into(),
            },
            event: EventEnvelope {
                event_type: "order.created".into(),
                payload: JsonMap::from_iter([(String::from("order"), json!(1))]),
                event_id: id.into(),
                correlation_key: "order-1".into(),
                ..Default::default()
            },
            target_execution: None,
            target_node: None,
            source_identity: None,
            event_catalog_digest: None,
        }
    }

    fn context() -> NodeContext {
        let metadata = ExecutionContext {
            namespace: "test".into(),
            environment: "local".into(),
            ..Default::default()
        };
        NodeContext::new().with_execution(
            &ExecutionRef::new("event-ingress", "run-0").expect("execution"),
            "invocation-0",
            &metadata,
        )
    }

    fn view(execution_id: &str) -> ExecutionView {
        let subscription = EventSubscription {
            node: "wait".into(),
            invocation_id: format!("{execution_id}-invocation"),
            kind: SubscriptionKind::event("order.created", "order-1"),
            registered_at: Default::default(),
            expires_at: None,
            state: SubscriptionState::Pending,
            registration: json!({
                "waitId": format!("{execution_id}-wait"),
                "eventName": "order.created",
                "correlationKey": "order-1"
            }),
            requested_wake: None,
        };
        let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": execution_id, "runId": "run-0"},
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
            "state": {
                "subscriptions": serde_json::to_value([subscription]).expect("subscription")
            },
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "metadata": {
                "namespace": "test",
                "environment": "local",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot")
            }
        }))
        .expect("view");
        view.definition = Arc::new(WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "event-workflow".into(),
                entry: vec!["wait".into()],
                ..Default::default()
            },
            vec![NodeDefinition {
                id: "wait".into(),
                operation: Operation::Mapping,
                ..Default::default()
            }],
        ));
        view
    }

    fn typed_view(execution_id: &str) -> ExecutionView {
        let mut view = view(execution_id);
        let mut catalog = EventCatalog::new("1");
        catalog
            .insert(
                "order.created",
                EventSchema::new(json!({
                    "type": "object",
                    "properties": {"order": {"type": "integer"}},
                    "required": ["order"],
                    "additionalProperties": false
                }))
                .expect("schema"),
            )
            .expect("event");
        Arc::make_mut(&mut view.definition).event_catalog =
            Some(catalog.snapshot().expect("snapshot"));
        view
    }

    /// An event addressed to one step of one execution, as a signal is, whose correlation key was
    /// never evaluated because the step was not waiting yet.
    fn addressed_request(id: &str, execution: &ExecutionRef) -> EventIngressRequest {
        let mut addressed = request(id);
        addressed.event.correlation_key = "@event.orderId".into();
        addressed.target_execution = Some(execution.clone());
        addressed.target_node = Some("wait".into());
        addressed
    }

    #[tokio::test]
    async fn an_addressed_event_is_delivered_when_its_step_starts_waiting_later() {
        // Arrange
        let queue = VolatileJobQueue::new(64);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let broker = DurableEventBroker::new(
            store,
            queue.clone(),
            Arc::new(VolatileClock::default()),
            EventDeliveryPolicy::default(),
        );
        let context = context();
        broker
            .publish(
                &context,
                addressed_request("early", &context.execution.execution),
            )
            .await
            .expect("publish");

        // Act
        broker
            .register_wait(
                &context,
                None,
                EventWaitRequest {
                    execution: context.execution.execution.clone(),
                    invocation_id: context.execution.invocation_id.clone(),
                    node_id: "wait".into(),
                    node: NodeDefinition {
                        id: "wait".into(),
                        ..NodeDefinition::default()
                    },
                    event_name: "order.created".into(),
                    correlation_key: "order-1".into(),
                    timeout: Duration::from_secs(5),
                    match_expression: None,
                    payload: JsonMap::new(),
                },
            )
            .await
            .expect("register");

        // Assert
        assert_eq!(queue.len(), 1);
    }

    #[tokio::test]
    async fn an_addressed_event_reaches_its_waiting_step_under_any_correlation_key() {
        // Arrange
        let queue = VolatileJobQueue::new(64);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        store.restore_view(view("execution-1")).expect("view");
        store.restore_view(view("execution-2")).expect("view");
        let broker = DurableEventBroker::new(
            store,
            queue.clone(),
            Arc::new(VolatileClock::default()),
            EventDeliveryPolicy::default(),
        );
        let execution = ExecutionRef::new("execution-1", "run-0").expect("execution");

        // Act
        let receipt = broker
            .publish(&context(), addressed_request("open", &execution))
            .await
            .expect("publish");

        // Assert
        assert_eq!(receipt.delivered_waits, 1);
        assert_eq!(queue.len(), 1);
    }

    #[tokio::test]
    async fn concurrent_publishes_persist_one_event_and_report_duplicates() {
        let queue = VolatileJobQueue::new(256);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let clock = Arc::new(VolatileClock::default());
        let broker = DurableEventBroker::new(
            store.clone(),
            queue.clone(),
            clock,
            EventDeliveryPolicy::default(),
        );
        let context = context();

        let results = FutureJoinAll((0..100).map(|_| {
            let broker = broker.clone();
            let context = context.clone();
            async move { broker.publish(&context, request("event-1")).await }
        }))
        .await;

        let duplicates = results
            .iter()
            .filter(|result| result.as_ref().expect("publish").duplicate)
            .count();
        assert_eq!(duplicates, 99);
        assert_eq!(queue.len(), 0);
    }

    #[tokio::test]
    async fn buffered_event_is_delivered_when_a_wait_registers_before_ttl() {
        let queue = VolatileJobQueue::new(64);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let clock = Arc::new(VolatileClock::default());
        let broker = DurableEventBroker::new(
            store.clone(),
            queue.clone(),
            clock.clone(),
            EventDeliveryPolicy {
                buffer_ttl_ms: 1_000,
                ..EventDeliveryPolicy::default()
            },
        );
        let context = context();
        broker
            .publish(&context, request("event-before-wait"))
            .await
            .expect("publish");

        broker
            .register_wait(
                &context,
                None,
                EventWaitRequest {
                    execution: context.execution.execution.clone(),
                    invocation_id: context.execution.invocation_id.clone(),
                    node_id: "wait".into(),
                    node: NodeDefinition {
                        id: "wait".into(),
                        ..NodeDefinition::default()
                    },
                    event_name: "order.created".into(),
                    correlation_key: "order-1".into(),
                    timeout: Duration::from_secs(5),
                    match_expression: None,
                    payload: JsonMap::new(),
                },
            )
            .await
            .expect("register");

        assert_eq!(queue.len(), 1);
        let duplicate = broker
            .publish(&context, request("event-before-wait"))
            .await
            .expect("duplicate");
        assert!(duplicate.duplicate);
    }

    #[tokio::test]
    async fn one_event_fans_out_to_every_active_matching_wait() {
        let queue = VolatileJobQueue::new(64);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        for id in ["execution-1", "execution-2", "execution-3"] {
            store.restore_view(view(id)).expect("view");
        }
        let broker = DurableEventBroker::new(
            store,
            queue.clone(),
            Arc::new(VolatileClock::default()),
            EventDeliveryPolicy::default(),
        );

        let receipt = broker
            .publish(&context(), request("fanout-event"))
            .await
            .expect("publish");

        assert_eq!(receipt.delivered_waits, 3);
        assert_eq!(queue.len(), 3);
    }

    #[tokio::test]
    async fn events_wake_every_open_execution_and_no_terminal_one() {
        // Arrange
        let store = VolatileExecutionStore::new(Some(VolatileJobQueue::new(64)));
        let statuses = [
            WorkflowStatus::Running,
            WorkflowStatus::Pausing,
            WorkflowStatus::Paused,
            WorkflowStatus::Compensating,
            WorkflowStatus::Compensated,
            WorkflowStatus::Succeeded,
            WorkflowStatus::Failed,
            WorkflowStatus::Cancelled,
            WorkflowStatus::ShortCircuited,
        ];
        for status in statuses {
            let mut view = view(status.as_str());
            view.status = status;
            store.restore_view(view).expect("view");
        }
        let now = VolatileClock::default().now();

        // Act
        let plan = store
            .persist_event_ingress(
                &context(),
                request("terminal-event"),
                now,
                now + chrono::Duration::seconds(30),
            )
            .await
            .expect("persist event");

        // Assert
        let woken = plan
            .wakes
            .iter()
            .map(|wake| wake.job.execution.execution_id.to_string())
            .collect::<BTreeSet<_>>();
        let open = statuses
            .into_iter()
            .filter(|status| !status.is_terminal())
            .map(|status| status.to_string())
            .collect::<BTreeSet<_>>();
        assert_eq!(woken, open);
    }

    #[tokio::test]
    async fn events_reach_only_the_organization_that_published_them() {
        // Arrange
        let store = VolatileExecutionStore::new(Some(VolatileJobQueue::new(64)));
        let scope = |organization: &str| {
            ProductScope::new(organization, "test", "local").expect("product scope")
        };
        for organization in ["org-a", "org-b"] {
            let mut view = view(organization);
            view.metadata.scope = scope(organization);
            store.restore_view(view).expect("view");
        }
        let now = VolatileClock::default().now();
        let expires_at = now + chrono::Duration::seconds(30);
        let mut direct = request("direct");
        direct.event.scope = Some(scope("org-a"));
        let mut paid = request("buffered");
        paid.event.event_type = "order.paid".into();
        paid.event.scope = Some(scope("org-a"));

        // Act
        let plan = store
            .persist_event_ingress(&context(), direct, now, expires_at)
            .await
            .expect("publish to a pending wait");
        store
            .persist_event_ingress(&context(), paid, now, expires_at)
            .await
            .expect("buffer an event without a wait");
        let mut buffered = Vec::new();
        for organization in ["org-b", "org-a"] {
            let wakes = store
                .register_event_ingress_wait(
                    &context(),
                    EventWaitRequest {
                        execution: ExecutionRef::new(organization, "run-0").expect("execution"),
                        invocation_id: "paid-invocation".into(),
                        node_id: "wait".into(),
                        node: NodeDefinition {
                            id: "wait".into(),
                            ..NodeDefinition::default()
                        },
                        event_name: "order.paid".into(),
                        correlation_key: "order-1".into(),
                        timeout: Duration::from_secs(5),
                        match_expression: None,
                        payload: JsonMap::new(),
                    },
                    "paid-wait",
                    now,
                )
                .await
                .expect("register event wait");
            buffered.push(wakes.len());
        }

        // Assert
        let woken = plan
            .wakes
            .iter()
            .map(|wake| wake.job.execution.execution_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(woken, ["org-a"]);
        assert_eq!(buffered, [0, 1]);
    }

    #[tokio::test]
    async fn each_organization_deduplicates_its_own_events() {
        // Arrange
        let store = VolatileExecutionStore::new(Some(VolatileJobQueue::new(64)));
        let now = VolatileClock::default().now();
        let expires_at = now + chrono::Duration::seconds(30);
        let publish = |organization: Option<&str>| {
            let mut request = request("shared-event");
            request.source_identity = Some(SourceIngressIdentity {
                source_id: "source".into(),
                partition_key: "partition".into(),
                sequence: 1,
            });
            request.event.scope = organization.map(|organization| {
                ProductScope::new(organization, "test", "local").expect("product scope")
            });
            let store = store.clone();
            async move {
                store
                    .persist_event_ingress(&context(), request, now, expires_at)
                    .await
                    .expect("persist event")
                    .duplicate
            }
        };

        // Act
        let mut first = Vec::new();
        let mut repeated = Vec::new();
        for organization in [Some("org-a"), Some("org-b"), None] {
            first.push(publish(organization).await);
            repeated.push(publish(organization).await);
        }

        // Assert
        assert_eq!(first, [false; 3]);
        assert_eq!(repeated, [true; 3]);
    }

    #[tokio::test]
    async fn targeted_signal_only_wakes_its_declared_execution_and_node() {
        // Arrange
        let queue = VolatileJobQueue::new(64);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        for id in ["execution-1", "execution-2", "execution-3"] {
            store.restore_view(view(id)).expect("view");
        }
        let broker = DurableEventBroker::new(
            store,
            queue.clone(),
            Arc::new(VolatileClock::default()),
            EventDeliveryPolicy::default(),
        );
        let mut signal = request("targeted-signal");
        signal.target_execution =
            Some(ExecutionRef::new("execution-2", "run-0").expect("target execution"));
        signal.target_node = Some("wait".into());

        // Act
        let receipt = broker
            .publish(&context(), signal)
            .await
            .expect("publish targeted signal");

        // Assert
        assert_eq!(receipt.delivered_waits, 1);
        assert_eq!(queue.len(), 1);
    }

    #[tokio::test]
    async fn invalid_payload_is_rejected_before_durable_ingress() {
        let queue = VolatileJobQueue::new(64);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        store
            .restore_view(typed_view("typed-execution"))
            .expect("view");
        let broker = DurableEventBroker::new(
            store,
            queue.clone(),
            Arc::new(VolatileClock::default()),
            EventDeliveryPolicy::default(),
        );
        let mut invalid = request("invalid-event");
        invalid.event.payload = JsonMap::new();

        let result = broker.publish(&context(), invalid).await;

        assert!(result.is_err());
        assert_eq!(queue.len(), 0);
    }

    #[tokio::test]
    async fn a_source_catalog_digest_mismatch_is_rejected_before_durable_ingress() {
        let queue = VolatileJobQueue::new(64);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let view = typed_view("typed-execution");
        let expected_digest = view
            .definition
            .event_catalog
            .as_ref()
            .expect("event catalog")
            .digest
            .clone();
        store.restore_view(view).expect("view");
        let broker = DurableEventBroker::new(
            store,
            queue.clone(),
            Arc::new(VolatileClock::default()),
            EventDeliveryPolicy::default(),
        );
        let mut invalid = request("source-digest-mismatch");
        invalid.event_catalog_digest = Some(format!("sha256:{}", "b".repeat(64)));

        let mismatch = broker.publish(&context(), invalid).await;

        assert!(mismatch.is_err());
        assert_eq!(queue.len(), 0);

        let mut valid = request("source-digest-match");
        valid.event_catalog_digest = Some(expected_digest);
        let receipt = broker.publish(&context(), valid).await.expect("publish");
        assert!(!receipt.duplicate);
    }

    #[tokio::test]
    async fn event_id_can_be_reused_after_buffer_ttl_expires() {
        let queue = VolatileJobQueue::new(64);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let clock = Arc::new(VolatileClock::default());
        let broker = DurableEventBroker::new(
            store,
            queue.clone(),
            clock.clone(),
            EventDeliveryPolicy {
                buffer_ttl_ms: 1_000,
                ..EventDeliveryPolicy::default()
            },
        );
        let context = context();
        broker
            .publish(&context, request("expired-event"))
            .await
            .expect("publish");
        clock.set(clock.now() + chrono::Duration::seconds(2));
        broker.recover(&context).await.expect("expire");

        broker
            .register_wait(
                &context,
                None,
                EventWaitRequest {
                    execution: context.execution.execution.clone(),
                    invocation_id: context.execution.invocation_id.clone(),
                    node_id: "wait".into(),
                    node: NodeDefinition {
                        id: "wait".into(),
                        ..NodeDefinition::default()
                    },
                    event_name: "order.created".into(),
                    correlation_key: "order-1".into(),
                    timeout: Duration::from_secs(5),
                    match_expression: None,
                    payload: JsonMap::new(),
                },
            )
            .await
            .expect("register");
        let admitted_again = broker
            .publish(&context, request("expired-event"))
            .await
            .expect("event id is reusable after TTL");
        let duplicate = broker
            .publish(&context, request("expired-event"))
            .await
            .expect("duplicate within new TTL");

        assert_eq!(queue.len(), 0);
        assert!(!admitted_again.duplicate);
        assert!(duplicate.duplicate);
    }

    #[tokio::test]
    async fn recovery_requeues_a_correlated_wake_after_a_publish_crash() {
        let original_queue = VolatileJobQueue::new(64);
        let store = VolatileExecutionStore::new(Some(original_queue));
        let clock = Arc::new(VolatileClock::default());
        let context = context();
        let now = clock.now();
        let plan = store
            .persist_event_ingress(
                &context,
                request("recover-event"),
                now,
                now + chrono::Duration::seconds(30),
            )
            .await
            .expect("persist");
        assert_eq!(plan.wakes.len(), 0);

        store
            .restore_view(view("execution-recovery"))
            .expect("view");
        let plan = store
            .persist_event_ingress(
                &context,
                request("recover-event-2"),
                now,
                now + chrono::Duration::seconds(30),
            )
            .await
            .expect("persist correlated event");
        assert_eq!(plan.wakes.len(), 1);

        let recovered_queue = VolatileJobQueue::new(64);
        let broker = DurableEventBroker::new(
            store,
            recovered_queue.clone(),
            clock,
            EventDeliveryPolicy::default(),
        );
        let recovered = broker.recover(&context).await.expect("recover");
        let second_recovery = broker.recover(&context).await.expect("recover again");

        assert_eq!(recovered, 1);
        assert_eq!(second_recovery, 0);
        assert_eq!(recovered_queue.len(), 1);
    }
}

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::sync::Arc;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use flektor_contracts::domain::context::{Clock, ExecutionRef, NodeContext, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::node::{NodeDefinition, Operation};
use flektor_contracts::domain::state::{ExecutionView, JobKind};
use flektor_contracts::domain::workflow::{ExecutionProgramRef, WorkflowStatus};
use flektor_contracts::durable_signals::{
    MessageUpdateAdmission, SignalConflict, SignalRequest, UpdateCompletion, UpdateRequest,
    UpdateStatus,
};
use flektor_contracts::ports::{
    Effects, EventEnvelope, EventIngressRequest, EventIngressScope, EventWaitRequest,
    ExecutionEventIngressStore, ExecutionJournalStore, ExecutionMessageUpdateStore,
    ExecutionRetentionStore, MessageUpdateCompletionCommit, PurgeScope, SignalIngressRequest,
    StartRequest, TransitionDelta,
};
use flektor_host::storage_postgres_implementation::PostgresStorage;
use serde_json::{Value, json};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::ContainerAsync;

use crate::postgres_ingress::{context, execution_view, pending_order_wait};
use crate::postgres_terminal_wakeups::{connect, start_database};
use crate::service_lane::record_completion;

const LEASE: StdDuration = StdDuration::from_secs(30);

#[derive(Debug)]
struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

struct Fixture {
    _container: ContainerAsync<Postgres>,
    storage: PostgresStorage,
    scope: ProductScope,
    now: DateTime<Utc>,
}

impl Fixture {
    async fn start() -> Option<Self> {
        let (container, dsn) = start_database().await?;
        Some(Self {
            storage: connect(&dsn).await,
            _container: container,
            scope: ProductScope::new("org-messages", "test-project", "integration").expect("scope"),
            now: Utc::now(),
        })
    }

    fn context_at(at: DateTime<Utc>) -> NodeContext {
        NodeContext {
            clock: Arc::new(FixedClock(at)),
            ..NodeContext::new()
        }
    }

    async fn execution(&self, id: &str, change: impl FnOnce(&mut ExecutionView)) -> ExecutionRef {
        let execution = ExecutionRef::new(id, "run-0").expect("execution");
        let mut view = execution_view(&execution, self.scope.clone());
        change(&mut view);
        self.storage
            .start(
                &context(&self.scope, &execution),
                StartRequest::new(view, Vec::new()),
            )
            .await
            .expect("start execution");
        execution
    }

    fn signal(&self, execution: &ExecutionRef, id: &str, payload: Value) -> SignalIngressRequest {
        SignalIngressRequest {
            signal: SignalRequest {
                execution: execution.clone(),
                request_id: id.into(),
                name: "refresh".into(),
                handler_node: Some("wait".into()),
                payload: payload.clone(),
                on_conflict: SignalConflict::Enqueue,
            },
            ingress: EventIngressRequest {
                scope: EventIngressScope {
                    namespace: self.scope.project_id.clone(),
                    environment: self.scope.environment.clone(),
                },
                event: EventEnvelope {
                    event_type: "order.created".into(),
                    event_id: format!("signal-{}-{id}", execution.execution_id),
                    correlation_key: "order-7".into(),
                    payload: serde_json::from_value(payload).expect("signal payload object"),
                    scope: Some(self.scope.clone()),
                    ..EventEnvelope::default()
                },
                target_execution: Some(execution.clone()),
                target_node: Some("wait".into()),
                source_identity: None,
                event_catalog_digest: None,
            },
        }
    }

    async fn send(
        &self,
        request: SignalIngressRequest,
    ) -> Result<(u64, bool, Vec<JobKind>), CoreError> {
        let plan = self
            .storage
            .persist_signal_ingress(
                &NodeContext::new(),
                request,
                self.now,
                self.now + Duration::hours(1),
            )
            .await?;
        let jobs = plan.wakes.into_iter().map(|wake| wake.job.kind).collect();
        Ok((plan.receipt.sequence, plan.receipt.duplicate, jobs))
    }

    fn update(execution: &ExecutionRef, id: &str, payload: Value) -> UpdateRequest {
        UpdateRequest {
            execution: execution.clone(),
            update_id: id.into(),
            operation: "setStatus".into(),
            payload,
        }
    }

    async fn admit(
        &self,
        request: UpdateRequest,
        at: DateTime<Utc>,
        limits: (u64, u64),
    ) -> Result<MessageUpdateAdmission, CoreError> {
        self.storage
            .admit_message_update(
                &Self::context_at(at),
                &self.scope,
                request,
                limits.0,
                limits.1,
            )
            .await
    }

    async fn claim(&self, execution: &ExecutionRef, id: &str, at: DateTime<Utc>) -> bool {
        self.storage
            .claim_message_update(&Self::context_at(at), &self.scope, execution, id, LEASE)
            .await
            .expect("claim update")
    }

    /// Commits a transition from `before`. It completes the update when `update_id` is given.
    async fn transition(
        &self,
        before: &ExecutionView,
        transition_id: &str,
        update_id: Option<&str>,
    ) -> Result<(), CoreError> {
        let mut after = before.clone();
        after.revision += 1;
        after.metadata.now = Some(self.now);
        let mut delta = TransitionDelta::from_transition(
            before,
            &after,
            transition_id.to_owned(),
            before.execution.clone(),
            None,
            None,
            None,
        )?;
        delta.message_update = update_id.map(|update_id| MessageUpdateCompletionCommit {
            update_id: update_id.into(),
            completion: UpdateCompletion {
                result: Ok(Value::Null),
                event: None,
                context: None,
                variables: None,
                metadata: None,
            },
        });
        self.storage
            .commit_delta(
                &context(&self.scope, &before.execution),
                delta,
                Effects::default(),
            )
            .await
            .map(|_| ())
    }

    async fn stored_messages(&self) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM flektor_execution_messages")
            .fetch_one(self.storage.pool())
            .await
            .expect("count messages")
    }
}

#[tokio::test]
async fn signal_receipts_are_idempotent_ordered_and_scoped() {
    // Arrange
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let execution = fixture.execution("signal-target", |_| {}).await;
    let other = fixture.execution("signal-other", |_| {}).await;
    let finished = fixture
        .execution("signal-finished", |view| {
            view.status = WorkflowStatus::Succeeded;
        })
        .await;
    let missing = ExecutionRef::new("signal-missing", "run-0").expect("execution");
    let mut foreign = fixture.signal(&execution, "foreign", json!({}));
    foreign.ingress.event.scope =
        Some(ProductScope::new("org-other", "test-project", "integration").expect("scope"));

    // Act
    let first = fixture
        .send(fixture.signal(&execution, "one", json!({"order": 1})))
        .await;
    let duplicate = fixture
        .send(fixture.signal(&execution, "one", json!({"order": 1})))
        .await;
    let conflict = fixture
        .send(fixture.signal(&execution, "one", json!({"order": 2})))
        .await;
    let second = fixture
        .send(fixture.signal(&execution, "two", json!({"order": 2})))
        .await;
    let elsewhere = fixture
        .send(fixture.signal(&other, "one", json!({"order": 3})))
        .await;
    let terminal = fixture
        .send(fixture.signal(&finished, "one", json!({})))
        .await;
    let absent = fixture
        .send(fixture.signal(&missing, "one", json!({})))
        .await;
    let wrong_scope = fixture.send(foreign).await;

    // Assert
    let receipt = |sent: Result<(u64, bool, Vec<JobKind>), CoreError>| {
        let (sequence, duplicate, _) = sent.expect("signal receipt");
        (sequence, duplicate)
    };
    assert_eq!(receipt(first), (1, false));
    assert_eq!(receipt(duplicate), (1, true));
    assert!(matches!(
        conflict,
        Err(CoreError::MessageIdempotencyConflict)
    ));
    assert_eq!(receipt(second), (2, false));
    assert_eq!(receipt(elsewhere), (1, false));
    assert!(matches!(terminal, Err(CoreError::MessageTargetTerminal)));
    assert!(matches!(absent, Err(CoreError::MessageTargetNotFound)));
    assert!(matches!(wrong_scope, Err(CoreError::MessageTargetNotFound)));
    assert_eq!(fixture.stored_messages().await, 3);
    record_completion("scoped-receipt", &fixture.storage).await;
}

/// A signal whose correlation key was never evaluated because its step was not waiting yet.
fn unevaluated(mut request: SignalIngressRequest) -> SignalIngressRequest {
    request.ingress.event.correlation_key = "@event.orderId".into();
    request
}

#[tokio::test]
async fn a_signal_sent_before_its_step_waits_is_delivered_when_the_wait_registers() {
    // Arrange
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let execution = fixture.execution("signal-early", |_| {}).await;
    fixture
        .send(unevaluated(fixture.signal(
            &execution,
            "one",
            json!({"order": 1}),
        )))
        .await
        .expect("accept the signal");
    let wait = EventWaitRequest {
        execution: execution.clone(),
        invocation_id: "wait-invocation".into(),
        node_id: "wait".into(),
        node: NodeDefinition {
            id: "wait".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        },
        event_name: "order.created".into(),
        correlation_key: "order-7".into(),
        timeout: LEASE,
        match_expression: None,
        payload: Default::default(),
    };

    // Act
    let wakes = fixture
        .storage
        .register_event_ingress_wait(
            &context(&fixture.scope, &execution),
            wait,
            "wait-1",
            fixture.now,
        )
        .await
        .expect("register event wait");

    // Assert
    assert_eq!(wakes.len(), 1);
    assert_eq!(wakes[0].job.execution, execution);
}

#[tokio::test]
async fn a_signal_reaches_its_waiting_step_under_any_correlation_key() {
    // Arrange
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let execution = fixture
        .execution("signal-open", |view| {
            view.state
                .insert("subscriptions".into(), pending_order_wait());
        })
        .await;

    // Act
    let (_, _, wakes) = fixture
        .send(unevaluated(fixture.signal(
            &execution,
            "one",
            json!({"order": 1}),
        )))
        .await
        .expect("accept the signal");

    // Assert
    assert_eq!(wakes.len(), 1);
}

#[tokio::test]
async fn a_signal_stores_its_receipt_and_event_together() {
    // Arrange
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let execution = fixture.execution("signal-atomic", |_| {}).await;
    let request = fixture.signal(&execution, "one", json!({"order": 1}));
    let mut colliding_event = request.ingress.clone();
    colliding_event.event.payload.clear();
    fixture
        .storage
        .persist_event_ingress(
            &NodeContext::new(),
            colliding_event,
            fixture.now,
            fixture.now + Duration::hours(1),
        )
        .await
        .expect("store another event with the same ID");

    // Act
    let refused = fixture.send(request).await;
    let stored = fixture.stored_messages().await;

    // Assert
    assert!(matches!(refused, Err(CoreError::ExecutionConflict)));
    assert_eq!(stored, 0);
}

#[tokio::test]
async fn concurrent_copies_of_an_extension_signal_give_one_wake() {
    // Arrange
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let extension = |view: &mut ExecutionView| {
        view.program = Some(ExecutionProgramRef {
            owner_key: "code".into(),
            workflow_revision: "revision".into(),
            protocol: None,
        });
        view.metadata.version = "1.0.0".into();
    };
    let execution = fixture.execution("signal-code", extension).await;
    let idle = fixture
        .execution("signal-code-idle", |view| {
            extension(view);
            view.pending_invocations.clear();
        })
        .await;
    let request = fixture.signal(&execution, "one", json!({"order": 1}));

    // Act
    let (left, right) = tokio::join!(fixture.send(request.clone()), fixture.send(request));
    let without_activation = fixture.send(fixture.signal(&idle, "one", json!({}))).await;
    let recovered = fixture
        .storage
        .lease_event_ingress_wakes(&NodeContext::new(), fixture.now, LEASE, 10)
        .await
        .expect("lease pending wakes");

    // Assert
    let (left, right) = (left.expect("left signal"), right.expect("right signal"));
    assert_eq!((left.0, right.0), (1, 1));
    assert_ne!(left.1, right.1);
    let wakes: Vec<_> = left.2.into_iter().chain(right.2).collect();
    let [
        JobKind::ExtensionWake {
            extension_id,
            payload,
            ..
        },
    ] = wakes.as_slice()
    else {
        panic!("expected one extension wake");
    };
    assert_eq!(extension_id, "code");
    assert_eq!(
        payload.payload.get("__flektorMessage"),
        Some(&json!({"kind": "signal", "name": "refresh", "payload": {"order": 1}}))
    );
    assert!(matches!(
        without_activation,
        Err(CoreError::ExecutionConflict)
    ));
    assert_eq!(recovered.len(), 1);
}

#[tokio::test]
async fn update_admission_enforces_identity_and_in_flight_limits() {
    // Arrange
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let execution = fixture.execution("update-limits", |_| {}).await;
    let other = fixture.execution("update-limits-other", |_| {}).await;
    let now = fixture.now;
    let later = now + Duration::minutes(6);
    let update = |execution: &ExecutionRef, id: &str| Fixture::update(execution, id, json!(1));

    // Act
    let first = fixture.admit(update(&execution, "one"), now, (1, 2)).await;
    let duplicate = fixture.admit(update(&execution, "one"), now, (1, 2)).await;
    let conflict = fixture
        .admit(Fixture::update(&execution, "one", json!(2)), now, (1, 2))
        .await;
    let execution_full = fixture.admit(update(&execution, "two"), now, (1, 2)).await;
    let second = fixture.admit(update(&other, "one"), now, (1, 2)).await;
    let scope_full = fixture.admit(update(&other, "two"), now, (9, 2)).await;
    let after_abandoned = fixture
        .admit(update(&execution, "two"), later, (1, 2))
        .await;

    // Assert
    assert!(!first.expect("first update").receipt.duplicate);
    assert!(duplicate.expect("duplicate update").receipt.duplicate);
    assert!(matches!(
        conflict,
        Err(CoreError::MessageIdempotencyConflict)
    ));
    assert!(matches!(
        execution_full,
        Err(CoreError::MessageInflightLimitExceeded { limit: 1 })
    ));
    assert!(second.is_ok());
    assert!(matches!(
        scope_full,
        Err(CoreError::MessageInflightLimitExceeded { limit: 2 })
    ));
    assert!(after_abandoned.is_ok());
}

#[tokio::test]
async fn an_update_claim_is_exclusive_until_release_or_expiry() {
    // Arrange
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let execution = fixture.execution("update-claim", |_| {}).await;
    let now = fixture.now;
    let expired = now + Duration::seconds(31);
    fixture
        .admit(Fixture::update(&execution, "one", json!(1)), now, (1, 1))
        .await
        .expect("admit update");

    // Act
    let first = fixture.claim(&execution, "one", now).await;
    let held = fixture.claim(&execution, "one", now).await;
    let taken_over = fixture.claim(&execution, "one", expired).await;
    fixture
        .storage
        .release_message_update_claim(&fixture.scope, &execution, "one")
        .await
        .expect("release claim");
    let after_release = fixture.claim(&execution, "one", now).await;
    let unknown = fixture.claim(&execution, "missing", now).await;

    // Assert
    assert_eq!(
        [first, held, taken_over, after_release, unknown],
        [true, false, true, true, false]
    );
}

#[tokio::test]
async fn an_update_that_lost_a_race_commits_on_retry_and_only_once() {
    // Arrange
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let execution = fixture.execution("update-retry", |_| {}).await;
    let request = Fixture::update(&execution, "one", json!(1));
    let admitted = fixture
        .admit(request.clone(), fixture.now, (1, 1))
        .await
        .expect("admit update");
    fixture
        .transition(&admitted.snapshot, "other-transition", None)
        .await
        .expect("move the execution on");

    // Act
    let stale = fixture
        .transition(&admitted.snapshot, "update-transition", Some("one"))
        .await;
    let pending = fixture
        .storage
        .message_update_result(&fixture.scope, &execution, "one")
        .await
        .expect("read pending update")
        .expect("pending update exists");
    let retried = fixture
        .storage
        .lookup_message_update(&fixture.scope, &request)
        .await
        .expect("look up update")
        .expect("update exists");
    let committed = fixture
        .transition(&retried.snapshot, "update-transition", Some("one"))
        .await;
    let result = fixture
        .storage
        .message_update_result(&fixture.scope, &execution, "one")
        .await
        .expect("read completed update")
        .expect("completed update exists");
    let completed = fixture
        .storage
        .lookup_message_update(&fixture.scope, &request)
        .await
        .expect("look up completed update")
        .expect("completed update exists");
    let repeated = fixture
        .transition(&completed.snapshot, "second-completion", Some("one"))
        .await;

    // Assert
    assert!(matches!(stale, Err(CoreError::ExecutionConflict)));
    assert!(matches!(pending.status, UpdateStatus::Accepted));
    assert!(committed.is_ok());
    assert!(matches!(result.status, UpdateStatus::Completed));
    assert_eq!(result.result, Some(Value::Null));
    assert!(matches!(completed.receipt.status, UpdateStatus::Completed));
    assert!(matches!(repeated, Err(CoreError::MessageUpdateNotFound)));
}

#[tokio::test]
async fn purging_an_execution_removes_its_messages() {
    // Arrange
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let mut removed = Vec::new();

    // Act
    for (id, scope) in [
        ("purge-result", PurgeScope::ResultAndJournal),
        ("purge-all", PurgeScope::Everything),
    ] {
        let execution = fixture.execution(id, |_| {}).await;
        fixture
            .send(fixture.signal(&execution, "one", json!({"order": 1})))
            .await
            .expect("send signal");
        let view = fixture
            .storage
            .load(&context(&fixture.scope, &execution), &execution)
            .await
            .expect("load execution")
            .expect("execution exists");
        let mut finished = view.clone();
        finished.status = WorkflowStatus::Succeeded;
        finished.revision += 1;
        finished.metadata.now = Some(fixture.now);
        let delta = TransitionDelta::from_transition(
            &view,
            &finished,
            "finish".to_owned(),
            execution.clone(),
            None,
            None,
            None,
        )
        .expect("finish transition");
        fixture
            .storage
            .commit_delta(
                &context(&fixture.scope, &execution),
                delta,
                Effects::default(),
            )
            .await
            .expect("finish execution");
        let report = fixture
            .storage
            .purge_execution(&context(&fixture.scope, &execution), &execution, scope)
            .await
            .expect("purge execution");
        removed.push((report.receipts_removed, fixture.stored_messages().await));
    }

    // Assert
    assert_eq!(removed, [(1, 0), (1, 0)]);
}

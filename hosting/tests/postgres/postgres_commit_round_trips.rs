#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{
    ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
    NORMALIZED_SCHEMA_VERSION, SafePoint, StateKey, StateMutation, StateOperation, StateScope,
};
use flektor_contracts::domain::workflow::WorkflowDocument;
use flektor_contracts::ports::{
    Effects, ExecutionJournalStore, ExecutionRetentionStore, StartRequest, StateStorePort,
    TransitionCommit, TransitionDelta,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresModule, PostgresModuleSet, PostgresStateStore, PostgresStorage,
};
use serde_json::{Value, json};
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};
use tokio::task::{JoinHandle, yield_now};
use tokio::time::timeout as TimeTimeout;

use crate::postgres_terminal_wakeups::{connect_with, start_database};

/// A started execution and the store that holds it.
struct Run {
    _container: ContainerAsync<Postgres>,
    storage: PostgresStorage,
    context: NodeContext,
    before: ExecutionView,
}

impl Run {
    async fn start() -> Option<Self> {
        Self::start_with(PostgresBase::Standard.modules()).await
    }

    async fn start_with(modules: PostgresModuleSet) -> Option<Self> {
        let (container, dsn) = start_database().await?;
        let storage = connect_with(&dsn, modules).await;
        storage.migrate_schema().await.expect("install the modules");
        let execution = ExecutionRef::new("commit", "run-0").expect("execution");
        let snapshot = FeatureDecisionSnapshot::empty();
        let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": NORMALIZED_SCHEMA_VERSION,
            "execution": execution,
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": snapshot,
            "state": {},
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "metadata": {
                "namespace": "orders",
                "environment": "staging",
                "workflowId": "commit",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": snapshot
            }
        }))
        .expect("execution view");
        view.definition = Arc::new(WorkflowDocument::default());
        view.metadata.execution = execution.clone();
        view.metadata.scope = ProductScope::new("acme", "orders", "staging").expect("scope");
        view.metadata.now = Some(Utc::now());
        let mut context = NodeContext::new();
        context.execution.scope = view.metadata.scope.clone();
        context.execution.execution = execution;
        let before = storage
            .start(&context, StartRequest::new(view, Vec::new()))
            .await
            .expect("start execution")
            .view;
        Some(Self {
            _container: container,
            storage,
            context,
            before,
        })
    }

    fn delta(before: &ExecutionView, transition_id: &str) -> TransitionDelta {
        let mut after = before.clone();
        after.revision += 1;
        after.metadata.now = Some(Utc::now());
        TransitionDelta::from_transition(
            before,
            &after,
            transition_id,
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("delta")
    }

    async fn commit(&self, delta: TransitionDelta) -> Result<TransitionCommit, CoreError> {
        self.storage
            .commit_delta(&self.context, delta, Effects::default())
            .await
    }

    fn spawn_commit(
        &self,
        delta: TransitionDelta,
    ) -> JoinHandle<Result<TransitionCommit, CoreError>> {
        let storage = self.storage.clone();
        let context = self.context.clone();
        tokio::spawn(async move {
            storage
                .commit_delta(&context, delta, Effects::default())
                .await
        })
    }

    /// Commits both deltas while another transaction holds the execution row, so that both writers
    /// have started before either can commit.
    async fn race(
        &self,
        first: TransitionDelta,
        second: TransitionDelta,
    ) -> [Result<TransitionCommit, CoreError>; 2] {
        let mut holder = self.storage.pool().begin().await.expect("begin holder");
        sqlx::query("SELECT 1 FROM flektor_executions WHERE execution_id = 'commit' FOR UPDATE")
            .execute(&mut *holder)
            .await
            .expect("hold the execution row");
        let writers = [self.spawn_commit(first), self.spawn_commit(second)];
        TimeTimeout(Duration::from_secs(10), async {
            while sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'",
            )
            .fetch_one(self.storage.pool())
            .await
            .expect("read lock waits")
                < 2
            {
                yield_now().await;
            }
        })
        .await
        .expect("both writers must wait for the execution row");
        holder.rollback().await.expect("release the execution row");
        let [first, second] = writers;
        [
            first.await.expect("first writer"),
            second.await.expect("second writer"),
        ]
    }

    /// The stored revision, and the sequence and transition of every stored event.
    async fn stored(&self) -> (i64, Vec<(i64, String)>) {
        let revision = sqlx::query_scalar("SELECT revision FROM flektor_executions")
            .fetch_one(self.storage.pool())
            .await
            .expect("stored revision");
        let events = sqlx::query_as(
            "SELECT sequence, transition_id FROM flektor_execution_events ORDER BY sequence",
        )
        .fetch_all(self.storage.pool())
        .await
        .expect("stored events");
        (revision, events)
    }
}

fn tree(view: &ExecutionView) -> Value {
    serde_json::to_value(view).expect("JSON tree")
}

#[tokio::test]
async fn two_writers_of_one_transition_commit_it_once_and_return_the_same_view() {
    // Arrange
    let Some(run) = Run::start().await else {
        return;
    };
    let delta = Run::delta(&run.before, "same");

    // Act
    let [first, second] = run.race(delta.clone(), delta).await;
    let (revision, events) = run.stored().await;

    // Assert
    let (first, second) = (first.expect("first"), second.expect("second"));
    assert!(first.committed != second.committed);
    assert_eq!(tree(&first.view), tree(&second.view));
    assert_eq!(first.view.definition, second.view.definition);
    assert_eq!(revision, run.before.revision + 1);
    assert_eq!(events.len(), 2);
    assert_eq!(events[1], (1, "same".to_owned()));
}

#[tokio::test]
async fn two_writers_of_one_revision_commit_one_transition_and_reject_the_other() {
    // Arrange
    let Some(run) = Run::start().await else {
        return;
    };

    // Act
    let results = run
        .race(
            Run::delta(&run.before, "left"),
            Run::delta(&run.before, "right"),
        )
        .await;
    let (revision, events) = run.stored().await;

    // Assert
    let committed = results
        .iter()
        .filter(|result| result.as_ref().is_ok_and(|commit| commit.committed))
        .count();
    let rejected = results
        .iter()
        .filter(|result| matches!(result, Err(CoreError::ExecutionConflict)))
        .count();
    assert_eq!((committed, rejected), (1, 1));
    assert_eq!(revision, run.before.revision + 1);
    assert_eq!(events.len(), 2);
}

#[tokio::test]
async fn a_repeated_transition_returns_its_own_view_after_later_commits() {
    // Arrange
    let Some(run) = Run::start().await else {
        return;
    };
    let first = Run::delta(&run.before, "first");
    let committed = run.commit(first.clone()).await.expect("first commit");
    let reused = Run::delta(&committed.view, "first");
    let second = run
        .commit(Run::delta(&committed.view, "second"))
        .await
        .expect("second commit");

    // Act
    let repeated = run.commit(first).await.expect("repeat the first commit");
    let conflicting = run.commit(reused).await;
    let (revision, events) = run.stored().await;

    // Assert
    assert!(!repeated.committed);
    assert_eq!(tree(&repeated.view), tree(&committed.view));
    assert!(matches!(conflicting, Err(CoreError::ExecutionConflict)));
    assert_eq!(revision, second.view.revision);
    assert_eq!(events.len(), 3);
}

#[tokio::test]
async fn the_sequence_continues_after_a_compaction() {
    // Arrange
    let Some(run) = Run::start().await else {
        return;
    };
    let first = run
        .commit(Run::delta(&run.before, "first"))
        .await
        .expect("first commit");
    let second = run
        .commit(Run::delta(&first.view, "second"))
        .await
        .expect("second commit");
    let safe_point = SafePoint {
        compactable_below: 2,
        capabilities_lost: Vec::new(),
        blocked_by: None,
    };
    let removed = run
        .storage
        .compact_journal(&run.context, &run.before.execution, &safe_point)
        .await
        .expect("compact");

    // Act
    run.commit(Run::delta(&second.view, "third"))
        .await
        .expect("third commit");
    let (_, events) = run.stored().await;

    // Assert
    assert_eq!(removed, 2);
    assert_eq!(events, [(2, "second".to_owned()), (3, "third".to_owned())]);
}

#[tokio::test]
async fn a_failure_while_the_event_is_written_leaves_no_trace_and_can_be_retried() {
    // Arrange
    let Some(run) = Run::start().await else {
        return;
    };
    let delta = Run::delta(&run.before, "retried");
    let start = run.stored().await;
    sqlx::raw_sql(
        "CREATE FUNCTION fail_event() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'injected'; END $$;
         CREATE TRIGGER fail_event AFTER INSERT ON flektor_execution_events
             FOR EACH ROW EXECUTE PROCEDURE fail_event();",
    )
    .execute(run.storage.pool())
    .await
    .expect("install the failure");

    // Act
    let failed = run.commit(delta.clone()).await;
    let after_failure = run.stored().await;
    sqlx::raw_sql("DROP TRIGGER fail_event ON flektor_execution_events")
        .execute(run.storage.pool())
        .await
        .expect("remove the failure");
    let retried = run.commit(delta).await.expect("retry");
    let (_, events) = run.stored().await;

    // Assert
    assert!(matches!(failed, Err(CoreError::StorageFailure(_))));
    assert_eq!(after_failure, start);
    assert!(retried.committed);
    assert_eq!(events.len(), 2);
}

#[tokio::test]
async fn a_commit_to_a_missing_execution_is_not_found() {
    // Arrange
    let Some(run) = Run::start().await else {
        return;
    };
    let mut delta = Run::delta(&run.before, "missing");
    delta.execution = ExecutionRef::new("missing", "run-0").expect("execution");

    // Act
    let result = run.commit(delta).await;

    // Assert
    assert!(matches!(result, Err(CoreError::ExecutionNotFound)));
}

#[tokio::test]
async fn a_transition_and_its_state_are_stored_together_or_not_at_all() {
    // Arrange
    let Some(run) = Run::start().await else {
        return;
    };
    let scope = StateScope::Execution(run.before.execution.clone());
    let key = StateKey::user("total").expect("state key");
    let write = |value: i64, expected_revision| StateMutation {
        scope: scope.clone(),
        operations: vec![StateOperation::Set {
            key: key.clone(),
            value: json!(value),
            expected_revision: Some(expected_revision),
        }],
        fencing_token: None,
    };
    let mut first = Run::delta(&run.before, "first");
    first.state_mutation = Some(write(1, 0));

    // Act
    let committed = run.commit(first.clone()).await.expect("commit with state");
    let repeated = run.commit(first).await.expect("repeat the same transition");
    let mut stale = Run::delta(&committed.view, "stale");
    stale.state_mutation = Some(write(2, 9));
    let rejected = run.commit(stale).await;
    let stored = PostgresStateStore::new(run.storage.clone())
        .get(&run.context, &scope, &key)
        .await
        .expect("read state")
        .expect("stored state");
    let after = run
        .storage
        .load(&run.context, &run.before.execution)
        .await
        .expect("load execution")
        .expect("stored execution");

    // Assert
    assert!(!repeated.committed);
    assert!(matches!(rejected, Err(CoreError::StateConflict { .. })));
    assert_eq!((stored.value, stored.revision), (json!(1), 1));
    assert_eq!(after.revision, committed.view.revision);
}

#[tokio::test]
#[ignore = "measurement: set FLEKTOR_TEST_SERVICES=1 and run with --ignored --nocapture"]
async fn measure_commits_with_and_without_the_visibility_module() {
    // Arrange
    let standard = PostgresBase::Standard.modules();
    let (Some(without), Some(with)) = (
        Run::start_with(standard).await,
        Run::start_with(standard.with(PostgresModule::Visibility)).await,
    ) else {
        return;
    };
    let runs = [&without, &with];
    let mut views = runs.map(|run| run.before.clone());
    let mut samples = [Vec::new(), Vec::new()];

    // Act
    for round in 0..40_usize {
        for position in 0..2 {
            let index = (round + position) % 2;
            for step in 0..25 {
                let delta = Run::delta(&views[index], &format!("step-{round}-{step}"));
                let started = Instant::now();
                let commit = runs[index].commit(delta).await.expect("commit");
                samples[index].push(started.elapsed().as_micros());
                views[index] = commit.view;
            }
        }
    }

    // Assert
    for (name, values) in ["without", "with"].iter().zip(&mut samples) {
        values.sort_unstable();
        println!(
            "visibility={name} commits={} p50_us={} p95_us={}",
            values.len(),
            values[values.len() / 2],
            values[values.len() * 95 / 100]
        );
    }
    assert!(samples.iter().all(|values| values.len() == 1_000));
}

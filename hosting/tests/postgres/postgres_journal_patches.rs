#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::domain::error::{CoreError, StorageFailureKind};
use flektor_contracts::domain::state::{ExecutionView, SafePoint};
use flektor_contracts::ports::{
    Effects, ExecutionEvent, ExecutionJournalStore, ExecutionRetentionStore, TransitionCommit,
    TransitionDelta,
};
use flektor_host::storage_postgres_implementation::PostgresStorage;
use serde_json::{Value, json};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::ContainerAsync;

use crate::postgres_json_documents::{context, execution, start, tree, view};
use crate::postgres_terminal_wakeups::{connect, start_database};
use crate::service_lane::record_completion;

/// An execution with one stored event for each of `views`.
struct Journal {
    _container: ContainerAsync<Postgres>,
    storage: PostgresStorage,
    context: NodeContext,
    execution: ExecutionRef,
    views: Vec<ExecutionView>,
}

impl Journal {
    /// Commits transitions that add, change, and remove values of different sizes.
    async fn new(name: &str, transitions: usize) -> Option<Self> {
        let (container, dsn) = start_database().await?;
        let storage = connect(&dsn).await;
        let execution = execution(name);
        let started = view(&execution);
        start(&storage, &started).await;
        let mut journal = Self {
            _container: container,
            storage,
            context: context(&started),
            execution,
            views: vec![started],
        };
        for step in 0..transitions {
            journal.commit(step).await;
        }
        Some(journal)
    }

    fn last(&self) -> &ExecutionView {
        self.views.last().expect("last view")
    }

    fn delta(before: &ExecutionView, step: usize) -> TransitionDelta {
        let mut after = before.clone();
        after.revision += 1;
        after.metadata.now = Some(Utc::now());
        after
            .variables
            .insert(format!("step-{step}"), json!("x".repeat(step * 97 % 1_500)));
        after.variables.insert(
            "items".into(),
            json!((0..step % 7).map(|item| item * step).collect::<Vec<_>>()),
        );
        if step % 3 == 2 {
            after.variables.remove(&format!("step-{}", step - 1));
        }
        TransitionDelta::from_transition(
            before,
            &after,
            format!("step-{step}"),
            before.execution.clone(),
            None,
            None,
            None,
        )
        .expect("delta")
    }

    async fn commit(&mut self, step: usize) {
        let commit = self
            .try_commit(Self::delta(self.last(), step))
            .await
            .expect("commit");
        assert!(commit.committed);
        self.views.push(commit.view);
    }

    async fn try_commit(&self, delta: TransitionDelta) -> Result<TransitionCommit, CoreError> {
        self.storage
            .commit_delta(&self.context, delta, Effects::default())
            .await
    }

    async fn replay(&self) -> Result<Vec<ExecutionEvent>, CoreError> {
        self.storage
            .replay_events(&self.context, &self.execution)
            .await
    }

    async fn compact(&self, below: usize) -> usize {
        let safe_point = SafePoint {
            compactable_below: below as u64,
            capabilities_lost: Vec::new(),
            blocked_by: None,
        };
        self.storage
            .compact_journal(&self.context, &self.execution, &safe_point)
            .await
            .expect("compact")
    }

    /// Sequence and `patched_bytes` of every row.
    async fn rows(&self) -> Vec<(i64, i64)> {
        sqlx::query_as(
            "SELECT sequence, patched_bytes FROM flektor_execution_events
             WHERE execution_id = $1 ORDER BY sequence",
        )
        .bind(self.execution.execution_id.as_str())
        .fetch_all(self.storage.pool())
        .await
        .expect("journal rows")
    }

    /// Checks that the journal holds exactly the views from `first` on.
    async fn assert_holds_views_from(&self, first: usize) {
        let events = self.replay().await.expect("replay");
        assert_eq!(views(&events), trees(&self.views[first..]));
        let sequences: Vec<u64> = events.iter().map(|event| event.sequence).collect();
        let expected: Vec<u64> = (first as u64..self.views.len() as u64).collect();
        assert_eq!(sequences, expected);
    }
}

fn views(events: &[ExecutionEvent]) -> Vec<Value> {
    events.iter().map(|event| tree(&*event.after)).collect()
}

fn trees(views: &[ExecutionView]) -> Vec<Value> {
    views.iter().map(tree).collect()
}

#[tokio::test]
async fn every_event_and_page_restores_the_committed_view() {
    // Arrange
    let Some(journal) = Journal::new("pages", 60).await else {
        return;
    };
    let rows = journal.rows().await;

    // Act and assert
    let complete = rows.iter().filter(|(_, patched)| *patched == 0).count();
    assert!(
        (2..=20).contains(&complete),
        "{complete} complete events of {}",
        rows.len()
    );
    journal.assert_holds_views_from(0).await;
    for after in 0..rows.len() {
        for limit in [1, 7, 256] {
            let page = journal
                .storage
                .replay_events_page(
                    &journal.context,
                    &journal.execution,
                    Some(after as u64),
                    limit,
                )
                .await
                .expect("page");
            let first = after + 1;
            let last = (first + limit).min(rows.len());
            assert_eq!(views(&page.events), trees(&journal.views[first..last]));
            assert_eq!(page.available_from, Some(0));
        }
    }
}

#[tokio::test]
async fn the_journal_grows_with_the_changes_and_not_with_the_view() {
    // Arrange
    let Some(mut journal) = Journal::new("growth", 0).await else {
        return;
    };

    // Act
    for step in 0..80 {
        let mut after = journal.last().clone();
        after.revision += 1;
        after
            .variables
            .insert(format!("value-{step}"), json!("y".repeat(1_000)));
        let delta = TransitionDelta::from_transition(
            journal.last(),
            &after,
            format!("value-{step}"),
            journal.execution.clone(),
            None,
            None,
            None,
        )
        .expect("delta");
        let view = journal.try_commit(delta).await.expect("commit").view;
        journal.views.push(view);
    }
    let stored: i64 = sqlx::query_scalar(
        "SELECT SUM(octet_length(event_json::text))::bigint FROM flektor_execution_events",
    )
    .fetch_one(journal.storage.pool())
    .await
    .expect("journal text");

    // Assert
    let last_view = tree(journal.last()).to_string().len();
    assert!(
        stored < 5 * i64::try_from(last_view).expect("view size"),
        "{stored} bytes of journal for a view of {last_view} bytes"
    );
    journal.assert_holds_views_from(0).await;
}

#[tokio::test]
async fn a_repeated_transition_returns_the_view_of_its_patched_event() {
    // Arrange
    let Some(journal) = Journal::new("repeated", 12).await else {
        return;
    };
    let rows = journal.rows().await;
    assert!(rows.iter().any(|(_, patched)| *patched > 0));

    for (step, before) in journal.views[..12].iter().enumerate() {
        // Act
        let repeated = journal
            .try_commit(Journal::delta(before, step))
            .await
            .expect("repeat the commit");

        // Assert
        assert!(!repeated.committed);
        assert_eq!(tree(&repeated.view), tree(&journal.views[step + 1]));
    }
    assert_eq!(journal.rows().await, rows);
}

#[tokio::test]
async fn compaction_keeps_the_events_after_any_cut_readable() {
    // Arrange
    let Some(mut journal) = Journal::new("compacted", 20).await else {
        return;
    };
    let mut first = 0;

    for (step, cut) in (20..).zip([1, 2, 5, 5, 11, 19, 23]) {
        // Act
        let removed = journal.compact(cut).await;

        // Assert
        assert_eq!(removed, cut - first);
        first = cut;
        assert_eq!(
            journal.rows().await.first().copied(),
            Some((i64::try_from(cut).expect("sequence"), 0))
        );
        journal.assert_holds_views_from(first).await;
        journal.commit(step).await;
        journal.assert_holds_views_from(first).await;
    }
}

#[tokio::test]
async fn commits_during_a_compaction_keep_the_journal_readable() {
    // Arrange
    let Some(mut journal) = Journal::new("concurrent", 10).await else {
        return;
    };
    let mut verified = 0;

    for step in 10..40 {
        // Act
        let delta = Journal::delta(journal.last(), step);
        let (_, commit) = tokio::join!(journal.compact(step), journal.try_commit(delta));
        journal.views.push(commit.expect("commit").view);

        // Assert
        journal.assert_holds_views_from(step).await;
        verified += 1;
    }
    assert_eq!(verified, 30, "interleavings that reached the retained view");
    record_completion("compaction-race", &journal.storage).await;
}

#[tokio::test]
async fn complete_events_of_an_earlier_version_accept_patches() {
    // Arrange
    let Some(mut journal) = Journal::new("earlier", 6).await else {
        return;
    };
    for event in journal.replay().await.expect("replay") {
        sqlx::query(
            "UPDATE flektor_execution_events SET event_json = $1, patched_bytes = DEFAULT
             WHERE sequence = $2",
        )
        .bind(tree(&event))
        .bind(i64::try_from(event.sequence).expect("sequence"))
        .execute(journal.storage.pool())
        .await
        .expect("store the complete event");
    }

    // Act
    for step in 6..12 {
        journal.commit(step).await;
    }

    // Assert
    assert!(
        journal.rows().await[7..]
            .iter()
            .any(|(_, patched)| *patched > 0)
    );
    journal.assert_holds_views_from(0).await;
}

#[tokio::test]
async fn a_patch_never_follows_a_missing_or_different_event() {
    // Arrange
    let Some(mut journal) = Journal::new("missing", 4).await else {
        return;
    };

    // Act
    sqlx::query("DELETE FROM flektor_execution_events WHERE sequence = 4")
        .execute(journal.storage.pool())
        .await
        .expect("remove the last event");
    journal.commit(4).await;
    let after_a_gap = journal.rows().await;
    sqlx::query("DELETE FROM flektor_execution_events")
        .execute(journal.storage.pool())
        .await
        .expect("remove every event");
    journal.commit(5).await;

    // Assert
    assert_eq!(after_a_gap.last(), Some(&(4, 0)));
    assert_eq!(journal.rows().await, [(0, 0)]);
    let events = journal.replay().await.expect("replay");
    assert_eq!(views(&events), trees(&journal.views[6..]));
}

#[tokio::test]
async fn a_patch_without_its_base_fails_the_replay() {
    // Arrange
    let Some(journal) = Journal::new("damaged", 8).await else {
        return;
    };
    let rows = journal.rows().await;
    let base = rows
        .windows(2)
        .find(|pair| pair[0].1 == 0 && pair[1].1 > 0)
        .expect("a patched event after a complete one")[0]
        .0;
    sqlx::query("DELETE FROM flektor_execution_events WHERE sequence <= $1")
        .bind(base)
        .execute(journal.storage.pool())
        .await
        .expect("remove the base");

    // Act
    let result = journal.replay().await;

    // Assert
    assert!(matches!(
        result,
        Err(CoreError::StorageFailure(StorageFailureKind::Permanent))
    ));
}

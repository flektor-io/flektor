#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::sync::Arc;

use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext, ProductScope};
use flektor_contracts::domain::error::{CoreError, StorageFailureKind};
use flektor_contracts::domain::state::{
    ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
    NORMALIZED_SCHEMA_VERSION,
};
use flektor_contracts::domain::workflow::WorkflowDocument;
use flektor_contracts::ports::{
    Effects, ExecutionEvent, ExecutionJournalStore, StartRequest, TransitionDelta,
};
use flektor_host::storage_postgres_implementation::PostgresStorage;
use serde_json::{Value, json};
use sqlx::types::Json;

use crate::postgres_terminal_wakeups::{connect, start_database};

pub(crate) fn execution(name: &str) -> ExecutionRef {
    ExecutionRef::new(name, "run-0").expect("execution")
}

/// A view whose values are easy to change by mistake on the way to JSONB and back.
pub(crate) fn view(execution: &ExecutionRef) -> ExecutionView {
    let snapshot = FeatureDecisionSnapshot::empty();
    let values = json!({
        "null": null,
        "empty": {"object": {}, "array": [], "string": ""},
        "escaped \"key\" \\ / \n \u{1f980}": "line\r\n\ttab \u{8} \u{7f} \u{2028} ñ 日本 \u{1f980}",
        "integers": [0, -1, i64::MIN, i64::MAX, u64::MAX, 9_007_199_254_740_993_i64],
        "decimals": [0.1, -0.0, 1.0, 1e21, 1e-7, 5e-324, 1e300, f64::MIN_POSITIVE, 0.1 + 0.2],
        "nested": [[[{"b": 1, "a": [true, false, null]}]]],
    });
    let mut view: ExecutionView = serde_json::from_value(json!({
        "schema_version": NORMALIZED_SCHEMA_VERSION,
        "execution": execution,
        "event": values,
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": snapshot,
        "state": {"kept": values},
        "status": "running",
        "revision": 1,
        "pending_invocations": {},
        "nodes": {"first \"node\"": {
            "name": "first \"node\"", "status": "succeeded", "output": values, "error": "",
            "attempts": 1, "started_at": "2026-01-01T00:00:00.123456789Z",
            "finished_at": "2026-01-01T00:00:01Z"
        }},
        "metadata": {
            "namespace": "orders",
            "environment": "staging",
            "workflowId": "documents",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("execution view");
    view.definition = Arc::new(WorkflowDocument::default());
    view.metadata.execution = execution.clone();
    view.metadata.scope = ProductScope::new("acme", "orders", "staging").expect("scope");
    view.metadata.now = Some(Utc::now());
    view
}

pub(crate) fn context(view: &ExecutionView) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope = view.metadata.scope.clone();
    context.execution.execution = view.execution.clone();
    context
}

pub(crate) async fn start(storage: &PostgresStorage, view: &ExecutionView) {
    storage
        .start(&context(view), StartRequest::new(view.clone(), Vec::new()))
        .await
        .expect("start execution");
}

/// Reports whether PostgreSQL holds the document that a JSON tree of `expected` would store.
async fn stores(
    storage: &PostgresStorage,
    column: &str,
    execution: &ExecutionRef,
    expected: Value,
) -> bool {
    sqlx::query_scalar(match column {
        "view" => "SELECT view_json = $2 FROM flektor_executions WHERE execution_id = $1",
        "definition" => {
            "SELECT definition_json = $2 FROM flektor_executions WHERE execution_id = $1"
        }
        _ => {
            "SELECT event_json -> 'after' = $2 FROM flektor_execution_events
             WHERE execution_id = $1 ORDER BY sequence DESC LIMIT 1"
        }
    })
    .bind(execution.execution_id.as_str())
    .bind(Json(expected))
    .fetch_one(storage.pool())
    .await
    .expect("compare stored document")
}

pub(crate) fn tree(value: &impl serde::Serialize) -> Value {
    serde_json::to_value(value).expect("JSON tree")
}

#[tokio::test]
async fn stored_documents_equal_the_ones_written_from_a_json_tree() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let execution = execution("written");
    let before = view(&execution);
    let mut after = before.clone();
    after.revision += 1;
    after.metadata.now = Some(Utc::now());
    let delta = || {
        TransitionDelta::from_transition(
            &before,
            &after,
            "transition",
            execution.clone(),
            None,
            None,
            None,
        )
        .expect("delta")
    };

    // Act
    start(&storage, &before).await;
    let started = [
        stores(&storage, "view", &execution, tree(&before)).await,
        stores(
            &storage,
            "definition",
            &execution,
            tree(&*before.definition),
        )
        .await,
        stores(&storage, "event", &execution, tree(&before)).await,
    ];
    let committed = storage
        .commit_delta(&context(&before), delta(), Effects::default())
        .await
        .expect("commit");
    let stored = stores(&storage, "view", &execution, tree(&committed.view)).await;
    let events = storage
        .replay_events(&context(&before), &execution)
        .await
        .expect("replay");
    let duplicate = storage
        .commit_delta(&context(&before), delta(), Effects::default())
        .await
        .expect("repeat the commit");

    // Assert
    assert_eq!(started, [true; 3]);
    assert!(stored);
    assert_eq!(tree(&*events[1].after), tree(&committed.view));
    assert!(committed.committed && !duplicate.committed);
    assert_eq!(tree(&duplicate.view), tree(&committed.view));
}

#[tokio::test]
async fn views_and_events_read_the_same_as_through_a_json_tree() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let execution = execution("read");
    let started = view(&execution);
    start(&storage, &started).await;
    let (Json(view_json), Json(events_json)): (Json<Value>, Json<Value>) = sqlx::query_as(
        "SELECT view_json, (SELECT jsonb_agg(event_json ORDER BY sequence)
                            FROM flektor_execution_events WHERE execution_id = 'read')
         FROM flektor_executions WHERE execution_id = 'read'",
    )
    .fetch_one(storage.pool())
    .await
    .expect("read stored documents");
    let old_view: ExecutionView = serde_json::from_value(view_json).expect("view from a tree");
    let old_events: Vec<ExecutionEvent> =
        serde_json::from_value(events_json).expect("events from a tree");

    // Act
    let view = storage
        .load(&context(&started), &execution)
        .await
        .expect("load view")
        .expect("stored view");
    let events = storage
        .replay_events(&context(&started), &execution)
        .await
        .expect("replay events");

    // Assert
    assert_eq!(tree(&view), tree(&old_view));
    assert_eq!(view.definition, started.definition);
    assert_eq!(tree(&events), tree(&old_events));
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].after.definition, started.definition);
}

#[tokio::test]
async fn malformed_views_keep_their_error_classes() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let changes = [
        (
            "unknown-node-status",
            "{nodes,first \"node\",status}",
            "\"bogus\"",
        ),
        ("null-node-status", "{nodes,first \"node\",status}", "null"),
        ("wrong-type", "{revision}", "\"one\""),
        ("fractional-integer", "{revision}", "1.5"),
        ("null-map", "{pending_invocations}", "null"),
        ("nodes-not-an-object", "{nodes}", "[]"),
    ];
    for (name, path, value) in changes {
        start(&storage, &view(&execution(name))).await;
        sqlx::query(
            "UPDATE flektor_executions
             SET view_json = jsonb_set(view_json, $2::text::text[], $3::text::jsonb)
             WHERE execution_id = $1",
        )
        .bind(name)
        .bind(path.replace("first \"node\"", "\"first \\\"node\\\"\""))
        .bind(value)
        .execute(storage.pool())
        .await
        .expect("damage the stored view");
    }

    // Act
    let mut errors = Vec::new();
    for (name, ..) in changes {
        let execution = execution(name);
        let error = storage
            .load(&context(&view(&execution)), &execution)
            .await
            .expect_err("a malformed view is rejected");
        errors.push((name, error));
    }

    // Assert
    for (name, error) in errors {
        if name.ends_with("node-status") {
            assert!(matches!(error, CoreError::ExecutionStateInvalid), "{name}");
        } else {
            assert!(
                matches!(
                    error,
                    CoreError::StorageFailure(StorageFailureKind::Permanent)
                ),
                "{name}"
            );
        }
    }
}

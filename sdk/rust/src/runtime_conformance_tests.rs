use std::error::Error as ErrorError;
use std::io::Error as IoError;

use crate::adapters::conformance::assert_control_receipt_commit_replay_conformance;
use crate::contracts::domain::{
    context::NodeContext,
    state::ExecutionView,
    state::{FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot},
};
use crate::contracts::ports::ExecutionJournalStore;
use crate::core_runtime::local::volatile::{VolatileExecutionStore, VolatileJobQueue};
use serde_json::json;

struct ExecutionViewFixture;

impl ExecutionViewFixture {
    fn build() -> Result<ExecutionView, serde_json::Error> {
        let snapshot = serde_json::to_value(FeatureDecisionSnapshot::empty())?;
        serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "runtime-conformance", "runId": "run-0"},
            "definition": {
                "api_version": "1.0.0",
                "workflow": {"id": "runtime-conformance", "event_schema": {"type": "object"}},
                "nodes": []
            },
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": snapshot,
            "state": {},
            "metadata": {
                "now": "2026-01-02T03:04:05Z",
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": snapshot
            },
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {}
        }))
    }
}

#[tokio::test]
async fn in_process_execution_store_passes_shared_control_receipt_conformance()
-> Result<(), Box<dyn ErrorError>> {
    // Arrange
    let initial = ExecutionViewFixture::build()?;
    let execution = initial.execution.clone();
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    store.restore_view(initial.clone())?;

    // Act
    assert_control_receipt_commit_replay_conformance(
        store.as_ref(),
        queue.as_ref(),
        queue.as_ref(),
        &execution,
        initial.revision,
    )
    .await;

    // Assert
    let loaded = store
        .load(&NodeContext::new(), &execution)
        .await?
        .ok_or_else(|| IoError::other("conformance execution is missing"))?;
    assert_eq!(loaded.revision, initial.revision + 2);
    Ok(())
}

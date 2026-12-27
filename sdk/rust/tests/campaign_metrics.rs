use std::error::Error;
use std::io::{Error as IoError, ErrorKind};
use std::time::{Duration, Instant};

use flektor_contracts::domain::workflow::WorkflowStatus;
use flektor_contracts::telemetry::{CampaignMetricsSnapshot, Metrics};
use flektor_host::host::{FlektorRuntime, WorkflowSource};
use serde_json::json;
use tokio::task::yield_now;

struct CampaignExecution {
    status: WorkflowStatus,
    counters: CampaignMetricsSnapshot,
}

struct CampaignFixture;

impl CampaignFixture {
    async fn execute() -> Result<CampaignExecution, Box<dyn Error>> {
        let mut runtime = FlektorRuntime::in_memory()?;
        let document = json!({
            "api_version": "1.0.0",
            "workflow": {"id": "campaign-metrics-smoke", "entry": ["prepare"]},
            "nodes": [
                {"id": "prepare", "operation": "mapping", "input": {"answer": 42}},
                {"id": "finish", "operation": "end", "input": {"answer": "@node.prepare.output.answer"}}
            ],
            "edges": [{"from": "prepare", "to": "finish"}]
        });
        runtime.register(WorkflowSource::Json(document.to_string()))?;
        runtime.serve()?;
        Metrics::reset_campaign_metrics();
        let handle = runtime
            .start_durable("campaign-metrics-smoke", json!({}), json!({}))
            .await?;
        let execution = handle
            .execution
            .ok_or_else(|| IoError::other("durable start returned no execution"))?;
        let deadline = Instant::now() + Duration::from_secs(10);
        let reader = runtime.read_handle();
        let status = loop {
            if let Some(view) = reader.load_execution(&execution).await?
                && view.status.is_terminal()
            {
                break view.status;
            }
            if Instant::now() >= deadline {
                return Err(IoError::new(
                    ErrorKind::TimedOut,
                    "campaign metrics workflow did not finish",
                )
                .into());
            }
            yield_now().await;
        };
        let counters = Metrics::campaign_metrics();
        runtime.shutdown(Duration::from_secs(5)).await?;
        Ok(CampaignExecution { status, counters })
    }
}

#[cfg(not(feature = "campaign-metrics"))]
#[tokio::test]
async fn campaign_counters_are_noop_without_the_feature() {
    // Arrange
    let execution = Box::pin(CampaignFixture::execute())
        .await
        .expect("workflow executes");

    // Act
    let counters = execution.counters;

    // Assert
    assert_eq!(execution.status, WorkflowStatus::Succeeded);
    assert_eq!(counters.state_projection_nanos, 0);
    assert_eq!(counters.node_spec_nanos, 0);
    assert_eq!(counters.planner_restore_nanos, 0);
    assert_eq!(counters.persist_nanos, 0);
}

#[cfg(feature = "campaign-metrics")]
#[tokio::test]
async fn campaign_counters_record_snapshot_phases_with_the_feature() {
    // Arrange
    let execution = Box::pin(CampaignFixture::execute())
        .await
        .expect("workflow executes");

    // Act
    let counters = execution.counters;

    // Assert
    assert_eq!(execution.status, WorkflowStatus::Succeeded);
    assert!(counters.state_projection_nanos > 0);
    assert!(counters.node_spec_nanos > 0, "{counters:?}");
    assert!(counters.planner_restore_nanos > 0);
    assert!(counters.persist_nanos > 0);
}

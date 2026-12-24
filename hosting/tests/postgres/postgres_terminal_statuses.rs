#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::collections::BTreeSet;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, SubsecRound, Utc};
use flektor_contracts::domain::context::ProductScope;
use flektor_contracts::domain::workflow::{
    WorkflowRegistryRecord, WorkflowStatus, WorkflowVersionsQuery,
};
use flektor_contracts::ports::{
    ExecutionWorkflowRegistryStore, ScheduleMutation, ScheduleStorePort, ScheduleTarget,
    ScheduleWriteRequest,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresModule, PostgresScheduleControlStore, PostgresStorage,
};
use serde_json::json;
use sqlx::types::Json;

use crate::postgres_terminal_wakeups::{SharedHost, connect, connect_with, start_database};

const STATUSES: [WorkflowStatus; 9] = [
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

/// Names of the statuses that are terminal, or of those that are not.
fn statuses(terminal: bool) -> BTreeSet<String> {
    STATUSES
        .into_iter()
        .filter(|status| status.is_terminal() == terminal)
        .map(|status| status.to_string())
        .collect()
}

/// Stores one execution per status, named after it and pinned to `version`.
async fn insert_executions(
    storage: &PostgresStorage,
    scope: &ProductScope,
    workflow_id: &str,
    version: &str,
) {
    for status in STATUSES {
        sqlx::query(
            "INSERT INTO flektor_executions
             (execution_id, run_id, organization_id, project_id, environment, workflow_id,
              status, revision, view_json, definition_json, updated_at)
             VALUES ($1, 'run-0', $2, $3, $4, $5, $1, 1, $6, '{}', now())",
        )
        .bind(status.as_str())
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(workflow_id)
        .bind(Json(json!({"pins": {"definition": {"version": version}}})))
        .execute(storage.pool())
        .await
        .expect("insert execution");
    }
}

async fn insert_occurrence(
    storage: &PostgresStorage,
    scope: &ProductScope,
    schedule_id: &str,
    status: &str,
    execution_id: Option<&str>,
    occurrence_at: DateTime<Utc>,
) {
    sqlx::query(
        "INSERT INTO flektor_workflow_schedule_occurrences
         (organization_id, project_id, environment, schedule_id, occurrence_at, status,
          execution_id, run_id, created_at, updated_at, schedule_revision, workflow_id,
          target_kind, target_value, spec_json)
         SELECT organization_id, project_id, environment, schedule_id, $5, $6,
                $7, CASE WHEN $7::text IS NULL THEN NULL ELSE 'run-0' END, $5, $5,
                revision, workflow_id, 'version', '1.0.0', spec_json
         FROM flektor_workflow_schedules
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND schedule_id = $4",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(schedule_id)
    .bind(occurrence_at)
    .bind(status)
    .bind(execution_id)
    .execute(storage.pool())
    .await
    .expect("insert schedule occurrence");
}

#[tokio::test]
async fn a_version_counts_only_its_open_executions_as_active() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let registration = SharedHost::node_registration(
        "counted",
        &json!({"operation": "mapping", "input": {"value": 1}}),
    );
    let scope = registration.scope.clone();
    let version = registration.version.to_string();
    storage
        .register_workflow(WorkflowRegistryRecord::new(registration))
        .await
        .expect("register workflow");
    insert_executions(&storage, &scope, "counted", &version).await;

    // Act
    let page = storage
        .list_workflow_versions(
            &scope,
            WorkflowVersionsQuery {
                workflow_id: "counted".into(),
                after: None,
                limit: 10,
            },
        )
        .await
        .expect("list workflow versions");

    // Assert
    let active = page
        .items
        .iter()
        .map(|version| version.active_executions)
        .collect::<Vec<_>>();
    assert_eq!(active, [statuses(false).len() as u64]);
}

#[tokio::test]
async fn a_schedule_waits_only_for_its_open_executions() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect_with(
        &dsn,
        PostgresBase::Standard
            .modules()
            .with(PostgresModule::Schedules),
    )
    .await;
    storage.migrate_schema().await.expect("add schedules");
    let store = PostgresScheduleControlStore::new(storage.clone()).expect("selected schema module");
    let dispatch = store.dispatch_port().expect("durable dispatch");
    let scope = ProductScope::new("tenant-a", "orders", "prod").expect("scope");
    let now = Utc::now().trunc_subsecs(6);
    insert_executions(&storage, &scope, "orders", "1.0.0").await;
    for status in STATUSES {
        let schedule_id = status.as_str();
        store
            .apply_schedule_write(
                ScheduleWriteRequest {
                    scope: scope.clone(),
                    schedule_id: schedule_id.into(),
                    command_id: format!("create-{schedule_id}"),
                    fingerprint: format!("fingerprint-{schedule_id}"),
                    expected_revision: 0,
                    principal: "schedule-test-operator".into(),
                    mutation: ScheduleMutation::Create {
                        workflow_id: "orders".into(),
                        target: ScheduleTarget::Version {
                            version: "1.0.0".into(),
                        },
                        spec: json!({
                            "expression": {"kind": "interval", "everyMs": 60000},
                            "timezone": "UTC"
                        }),
                        next_run_at: now + Duration::hours(1),
                    },
                },
                now,
            )
            .await
            .expect("create schedule");
        let started_at = now - Duration::minutes(2);
        insert_occurrence(
            &storage,
            &scope,
            schedule_id,
            "started",
            Some(schedule_id),
            started_at,
        )
        .await;
        insert_occurrence(
            &storage,
            &scope,
            schedule_id,
            "buffered",
            None,
            now - Duration::minutes(1),
        )
        .await;
    }

    // Act
    let mut running = BTreeSet::new();
    for status in STATUSES {
        let executions = dispatch
            .running_schedule_executions(&scope, status.as_str())
            .await
            .expect("list running schedule executions");
        running.extend(
            executions
                .into_iter()
                .map(|execution| execution.execution_id.to_string()),
        );
    }
    let claimed = dispatch
        .claim_due_schedule_occurrences(now, "host-a", StdDuration::from_secs(30), STATUSES.len())
        .await
        .expect("claim buffered occurrences")
        .into_iter()
        .map(|lease| lease.schedule.schedule_id)
        .collect::<BTreeSet<_>>();

    // Assert
    assert_eq!(running, statuses(false));
    assert_eq!(claimed, statuses(true));
}

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use chrono::{SubsecRound, Utc};
use flektor_contracts::domain::context::ProductScope;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{
    RegistryMutationContext, VersionSelector, VersionStatus, WorkflowRegistryRecord,
    WorkflowTagMutation, WorkflowVersionMutation, WorkflowVersionPage, WorkflowVersionsQuery,
};
use flektor_contracts::ports::ExecutionWorkflowRegistryStore;
use flektor_host::storage_postgres_implementation::PostgresStorage;
use serde_json::{Value, json};
use sqlx::types::Json;

use crate::postgres_terminal_wakeups::{SharedHost, connect, start_database};

const WORKFLOW: &str = "versioned";

fn context(command_id: &str) -> RegistryMutationContext {
    RegistryMutationContext {
        actor: "release-operator".into(),
        reason: "faulty release".into(),
        command_id: command_id.into(),
        // PostgreSQL keeps microseconds.
        at: Utc::now().trunc_subsecs(6),
    }
}

async fn versions(storage: &PostgresStorage, scope: &ProductScope) -> WorkflowVersionPage {
    storage
        .list_workflow_versions(
            scope,
            WorkflowVersionsQuery {
                workflow_id: WORKFLOW.into(),
                after: None,
                limit: 10,
            },
        )
        .await
        .expect("list workflow versions")
}

async fn record_json(storage: &PostgresStorage) -> Value {
    sqlx::query_scalar::<_, Json<Value>>(
        "SELECT record_json FROM flektor_workflow_registry WHERE definition_id = $1",
    )
    .bind(WORKFLOW)
    .fetch_one(storage.pool())
    .await
    .expect("read registered artifact")
    .0
}

#[tokio::test]
async fn a_disabled_version_rejects_starts_until_it_is_enabled() {
    // Arrange
    let Some((_container, dsn)) = start_database().await else {
        return;
    };
    let storage = connect(&dsn).await;
    let mut registration = SharedHost::node_registration(
        WORKFLOW,
        &json!({"operation": "mapping", "input": {"value": 1}}),
    );
    registration.version_tag = None;
    let scope = registration.scope.clone();
    let version = registration.version;
    storage
        .register_workflow(WorkflowRegistryRecord::new(registration))
        .await
        .expect("register workflow");
    let artifact = record_json(&storage).await;
    let initial = versions(&storage, &scope).await;
    let disable = WorkflowVersionMutation {
        workflow_id: WORKFLOW.into(),
        version,
        disabled: true,
        expected_revision: initial.revision,
        context: context("disable-1"),
    };
    let selector = || VersionSelector::Version(version);

    // Act
    let disabled = storage
        .set_workflow_version_disabled(&scope, disable.clone())
        .await
        .expect("disable version");
    let disabled_page = versions(&storage, &scope).await;
    let rejected_start = storage
        .lookup_workflow_for_start(&scope, WORKFLOW, selector())
        .await;
    let rejected_tag = storage
        .update_workflow_tag(
            &scope,
            WorkflowTagMutation {
                workflow_id: WORKFLOW.into(),
                tag: "production".into(),
                expected_version: None,
                target_version: version,
                expected_revision: disabled.revision,
                context: context("tag-1"),
            },
        )
        .await;
    let repeated = storage
        .set_workflow_version_disabled(
            &scope,
            WorkflowVersionMutation {
                expected_revision: disabled.revision,
                context: RegistryMutationContext {
                    reason: "another reason".into(),
                    ..context("disable-2")
                },
                ..disable.clone()
            },
        )
        .await
        .expect("repeat disable");
    let artifact_while_disabled = record_json(&storage).await;
    let partial_state = sqlx::query(
        "UPDATE flektor_workflow_registry SET disabled_reason = NULL WHERE definition_id = $1",
    )
    .bind(WORKFLOW)
    .execute(storage.pool())
    .await;
    let missing = storage
        .set_workflow_version_disabled(
            &scope,
            WorkflowVersionMutation {
                version: Version::new(9, 9, 9),
                expected_revision: disabled.revision,
                ..disable.clone()
            },
        )
        .await;
    let enabled = storage
        .set_workflow_version_disabled(
            &scope,
            WorkflowVersionMutation {
                disabled: false,
                expected_revision: disabled.revision,
                ..disable.clone()
            },
        )
        .await
        .expect("enable version");
    let enabled_page = versions(&storage, &scope).await;
    let accepted_start = storage
        .lookup_workflow_for_start(&scope, WORKFLOW, selector())
        .await
        .expect("look up enabled version");

    // Assert
    let expected_status = VersionStatus::Disabled {
        reason: disable.context.reason,
        actor: disable.context.actor,
        changed_at: disable.context.at,
    };
    assert_eq!(initial.items[0].status, VersionStatus::Active);
    assert_eq!(disabled.status, expected_status);
    assert_eq!(disabled.revision, initial.revision + 1);
    assert_eq!(disabled_page.items[0].status, expected_status);
    assert!(matches!(
        rejected_start,
        Err(CoreError::WorkflowVersionDisabled { .. })
    ));
    assert!(matches!(
        rejected_tag,
        Err(CoreError::WorkflowVersionDisabled { .. })
    ));
    assert_eq!(repeated, disabled);
    assert_eq!(artifact_while_disabled, artifact);
    let constraint = partial_state
        .expect_err("a partial disabled state")
        .into_database_error()
        .and_then(|error| error.constraint().map(str::to_owned));
    assert_eq!(
        constraint.as_deref(),
        Some("flektor_workflow_registry_disabled_check")
    );
    assert!(matches!(missing, Err(CoreError::CommandNotFound { .. })));
    assert_eq!(enabled.status, VersionStatus::Active);
    assert_eq!(enabled.revision, disabled.revision + 1);
    assert_eq!(enabled_page.items[0].status, VersionStatus::Active);
    assert!(accepted_start.is_some());
}

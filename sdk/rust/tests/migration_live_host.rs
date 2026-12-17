use flektor_sdk::{Flektor, FlektorConnection, MigrationApplyOptions, Scope, SdkExecutionRef};
use std::env::var as EnvVar;

fn apply_options(command_id: &str) -> MigrationApplyOptions {
    let mut options = MigrationApplyOptions::default();
    options.command_id = Some(command_id.into());
    options
}

#[tokio::test]
#[ignore = "requires a durable Host and response-loss proxy"]
async fn migration_lifecycle_uses_the_durable_live_host() {
    // Arrange
    let endpoint = EnvVar("FLEKTOR_MIGRATION_LIVE_ENDPOINT").expect("live endpoint");
    let organization = EnvVar("FLEKTOR_MIGRATION_LIVE_ORGANIZATION").expect("live organization");
    let project = EnvVar("FLEKTOR_MIGRATION_LIVE_PROJECT").expect("live project");
    let environment = EnvVar("FLEKTOR_MIGRATION_LIVE_ENVIRONMENT").expect("live environment");
    let token = EnvVar("FLEKTOR_MIGRATION_LIVE_TOKEN").expect("live token");
    let session = Flektor::connect(
        FlektorConnection::new(endpoint, Scope::new(organization, project, environment))
            .expect("connection")
            .with_token(token),
    )
    .await
    .expect("connect to durable Host");
    let migrations = session.executions().migrations();
    let execution = SdkExecutionRef::new("migration-rust-stale", "run-0");

    // Act
    let blocked = migrations
        .plan(
            &SdkExecutionRef::new("migration-rust-leased", "run-0"),
            "2.0.0",
            None,
        )
        .await
        .expect("lease plan");
    let plan = migrations
        .plan(&execution, "2.0.0", None)
        .await
        .expect("compatible plan");
    let command_id = "migration-rust-live-apply-1";
    let lost = migrations
        .apply(&execution, &plan, apply_options(command_id))
        .await
        .expect_err("proxy must drop the first Apply response");
    let lost_envelope = lost.to_envelope();
    let recovered = migrations
        .receipt(&execution, command_id)
        .await
        .expect("receipt recovery");
    let duplicate = migrations
        .apply(&execution, &plan, apply_options(command_id))
        .await
        .expect("duplicate Apply");
    let mut altered = plan.clone();
    altered.target.as_mut().expect("target").version = "1.0.0".into();
    let conflict = migrations
        .apply(&execution, &altered, apply_options(command_id))
        .await
        .expect_err("changed content must conflict");
    let stale = migrations
        .apply(
            &execution,
            &plan,
            apply_options("migration-rust-stale-apply"),
        )
        .await
        .expect_err("stale plan must be rejected");

    // Assert
    assert!(
        blocked
            .blockers
            .iter()
            .any(|blocker| blocker.code == "active_lease")
    );
    assert_eq!(plan.classification, "compatible");
    assert_eq!(
        lost_envelope
            .details
            .get("commandId")
            .and_then(serde_json::Value::as_str),
        Some(command_id),
    );
    assert_eq!(
        lost_envelope
            .details
            .get("deliveryState")
            .and_then(serde_json::Value::as_str),
        Some("outcome_unknown"),
    );
    assert_eq!(recovered.applied_revision, 2);
    assert!(duplicate.duplicate);
    assert_eq!(
        format!("{:?}", conflict.to_envelope().code),
        "MigrationCommandConflict"
    );
    assert_eq!(
        format!("{:?}", stale.to_envelope().code),
        "MigrationPlanStale"
    );
    session.close().await.expect("close SDK session");
}

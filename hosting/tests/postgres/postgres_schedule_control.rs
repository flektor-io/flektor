#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use chrono::{DateTime, Duration, TimeZone, Utc};
use flektor_contracts::domain::context::{ExecutionRef, Principal, PrincipalKind, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::runtime::{AdminCommandId, AdminScope, AdminSelector, AdminState};
use flektor_contracts::ports::{
    AdminAuditEvent, AdminAuditKind, AdminAuditPolicy, AuthorizationPermission, ScheduleCatchUp,
    ScheduleMutation, ScheduleOccurrenceCommandKind, ScheduleOccurrenceCommandRequest,
    ScheduleOccurrenceDisposition, ScheduleOccurrenceOutcome, ScheduleOccurrenceSkipReason,
    SchedulePageRequest, ScheduleStatus, ScheduleStorePort, ScheduleTarget, ScheduleWriteRequest,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresModule, PostgresOptions, PostgresScheduleControlStore, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::json;
use sqlx::types::Json;
use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
use std::time::Duration as StdDuration;
use testcontainers_modules::postgres::Postgres;

struct TestSecretResolver(String);

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != "postgres/test-dsn" {
            return Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            ));
        }
        Ok(self.0.as_bytes().to_vec())
    }
}

#[tokio::test]
async fn schedule_control_is_scoped_idempotent_and_revisioned() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL schedule control: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL schedule control: Docker is unavailable");
        return;
    }

    // Arrange
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::Schedules),
        )
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL schema");
    let store = PostgresScheduleControlStore::new(storage.clone()).expect("selected schema module");
    let scope = ProductScope::new("tenant-a", "orders", "prod").expect("scope");
    let catch_up_scope =
        ProductScope::new("tenant-a", "catch-up-orders", "prod").expect("catch-up scope");
    let other_scope = ProductScope::new("tenant-b", "orders", "prod").expect("other scope");
    let now = Utc
        .with_ymd_and_hms(2026, 10, 20, 12, 0, 0)
        .single()
        .expect("fixture time");
    let catch_up_schedule = ScheduleWriteRequest {
        scope: catch_up_scope.clone(),
        schedule_id: "catch-up".into(),
        command_id: "create-catch-up".into(),
        fingerprint: "fingerprint-create-catch-up".into(),
        expected_revision: 0,
        principal: "schedule-test-operator".into(),
        mutation: ScheduleMutation::Create {
            workflow_id: "orders".into(),
            target: ScheduleTarget::Version {
                version: "1.0.0".into(),
            },
            spec: json!({"expression":{"kind":"interval","everyMs":60000},"timezone":"UTC"}),
            next_run_at: now - Duration::minutes(4),
        },
    };
    store
        .apply_schedule_write(catch_up_schedule.clone(), now)
        .await
        .expect("create paused catch-up schedule");
    store
        .apply_schedule_write(
            ScheduleWriteRequest {
                command_id: "pause-catch-up".into(),
                fingerprint: "fingerprint-pause-catch-up".into(),
                expected_revision: 1,
                principal: "schedule-test-operator".into(),
                mutation: ScheduleMutation::Pause,
                ..catch_up_schedule.clone()
            },
            now,
        )
        .await
        .expect("pause catch-up schedule");
    let resume_catch_up = ScheduleWriteRequest {
        command_id: "resume-catch-up".into(),
        fingerprint: "fingerprint-resume-catch-up".into(),
        expected_revision: 2,
        principal: "schedule-test-operator".into(),
        mutation: ScheduleMutation::Resume {
            next_run_at: now + Duration::minutes(1),
            catch_up: ScheduleCatchUp::Bounded(2),
            missed_occurrences: vec![now - Duration::minutes(4), now - Duration::minutes(3)],
        },
        ..catch_up_schedule.clone()
    };
    let resumed_catch_up = store
        .apply_schedule_write(resume_catch_up.clone(), now)
        .await
        .expect("resume with bounded catch-up");
    let replayed_catch_up = store
        .apply_schedule_write(resume_catch_up, now)
        .await
        .expect("recover bounded catch-up receipt");
    let persisted_catch_up: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_workflow_schedule_occurrences
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND schedule_id = $4 AND source_command_id = $5 AND explicit_backfill = TRUE",
    )
    .bind(&catch_up_scope.organization_id)
    .bind(&catch_up_scope.project_id)
    .bind(&catch_up_scope.environment)
    .bind("catch-up")
    .bind("resume-catch-up")
    .fetch_one(storage.pool())
    .await
    .expect("count persisted bounded catch-up occurrences");
    let create = ScheduleWriteRequest {
        scope: scope.clone(),
        schedule_id: "nightly".into(),
        command_id: "create-nightly".into(),
        fingerprint: "fingerprint-create-nightly".into(),
        expected_revision: 0,
        principal: "schedule-test-operator".into(),
        mutation: ScheduleMutation::Create {
            workflow_id: "orders".into(),
            target: ScheduleTarget::Version {
                version: "1.0.0".into(),
            },
            spec: json!({"expression":{"kind":"interval","everyMs":60000},"timezone":"UTC"}),
            next_run_at: now,
        },
    };

    // Act
    let first = store
        .apply_schedule_write(create.clone(), now)
        .await
        .expect("create schedule");
    let recovered_write_receipt = store
        .schedule_write_command_receipt(&scope, "create-nightly")
        .await
        .expect("lookup schedule write receipt")
        .expect("schedule write receipt exists");
    assert_eq!(first.expected_revision, Some(0));
    assert_eq!(first.principal.as_deref(), Some("schedule-test-operator"));
    assert_eq!(recovered_write_receipt.expected_revision, Some(0));
    assert_eq!(recovered_write_receipt.principal, first.principal);
    let dispatcher = store
        .dispatch_port()
        .expect("PostgreSQL schedule store exposes durable dispatch");
    // Drain the earlier bounded backfill before asserting on the nightly schedule below.
    for _ in 0..2 {
        let catch_up_claim = dispatcher
            .claim_due_schedule_occurrences(now, "host-catch-up", StdDuration::from_secs(30), 1)
            .await
            .expect("claim bounded catch-up occurrence");
        let catch_up_lease = catch_up_claim.first().expect("bounded catch-up lease");
        assert_eq!(catch_up_lease.schedule.schedule_id, "catch-up");
        dispatcher
            .settle_schedule_occurrence(
                catch_up_lease,
                now,
                Some(now + Duration::minutes(1)),
                ScheduleOccurrenceDisposition::Skipped {
                    reason: ScheduleOccurrenceSkipReason::SkippedByAdmission,
                    resolved_version: None,
                },
            )
            .await
            .expect("settle bounded catch-up occurrence");
    }
    let first_claim = dispatcher
        .claim_due_schedule_occurrences(now, "host-a", StdDuration::from_secs(30), 1)
        .await
        .expect("claim due schedule");
    let competing_claim = dispatcher
        .claim_due_schedule_occurrences(now, "host-b", StdDuration::from_secs(30), 1)
        .await
        .expect("competing host claim");
    store
        .apply_schedule_write(
            ScheduleWriteRequest {
                command_id: "update-during-lease".into(),
                fingerprint: "fingerprint-update-during-lease".into(),
                expected_revision: 1,
                principal: "schedule-test-operator".into(),
                mutation: ScheduleMutation::Update {
                    workflow_id: "orders-v2".into(),
                    target: ScheduleTarget::Version {
                        version: "2.0.0".into(),
                    },
                    spec: json!({
                        "expression":{"kind":"interval","everyMs":120000},
                        "timezone":"UTC"
                    }),
                    next_run_at: now + Duration::minutes(2),
                },
                ..create.clone()
            },
            now,
        )
        .await
        .expect("update schedule while occurrence is reserved");
    let recovered_claim = dispatcher
        .claim_due_schedule_occurrences(
            now + Duration::seconds(31),
            "host-b",
            StdDuration::from_secs(30),
            1,
        )
        .await
        .expect("recover expired schedule lease");
    let recovered_lease = recovered_claim.first().expect("recovered lease");
    let current_after_recovery = store
        .get_schedule(&scope, "nightly")
        .await
        .expect("get updated schedule")
        .expect("updated schedule");
    let first_defer = dispatcher
        .defer_schedule_occurrence_for_admission(recovered_lease, now + Duration::seconds(31))
        .await
        .expect("defer while admission is paused");
    let retried_claim = dispatcher
        .claim_due_schedule_occurrences(
            now + Duration::seconds(32),
            "host-a",
            StdDuration::from_secs(30),
            1,
        )
        .await
        .expect("retry deferred schedule occurrence");
    let deferred_lease = retried_claim.first().expect("deferred lease");
    dispatcher
        .settle_schedule_occurrence(
            deferred_lease,
            now + Duration::seconds(32),
            Some(now + Duration::seconds(60)),
            ScheduleOccurrenceDisposition::Skipped {
                reason: ScheduleOccurrenceSkipReason::SkippedByAdmission,
                resolved_version: None,
            },
        )
        .await
        .expect("settle recovered occurrence");
    let persisted_skip_reason: String = sqlx::query_scalar(
        "SELECT skip_reason FROM flektor_workflow_schedule_occurrences
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND schedule_id = $4 AND occurrence_at = $5",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind("nightly")
    .bind(now)
    .fetch_one(storage.pool())
    .await
    .expect("read persisted occurrence skip reason");
    let duplicate = store
        .apply_schedule_write(create.clone(), now)
        .await
        .expect("repeat command");
    let conflicting_replay = store
        .apply_schedule_write(
            ScheduleWriteRequest {
                fingerprint: "different-body".into(),
                principal: "schedule-test-operator".into(),
                ..create.clone()
            },
            now,
        )
        .await;
    let concurrent_create = ScheduleWriteRequest {
        schedule_id: "concurrent-create".into(),
        command_id: "create-concurrent".into(),
        fingerprint: "fingerprint-create-concurrent".into(),
        principal: "schedule-test-operator".into(),
        ..create.clone()
    };
    let (concurrent_first, concurrent_second) = tokio::join!(
        store.apply_schedule_write(concurrent_create.clone(), now),
        store.apply_schedule_write(concurrent_create, now),
    );
    let second_create = ScheduleWriteRequest {
        schedule_id: "weekly".into(),
        command_id: "create-weekly".into(),
        fingerprint: "fingerprint-create-weekly".into(),
        principal: "schedule-test-operator".into(),
        mutation: ScheduleMutation::Create {
            workflow_id: "orders".into(),
            target: ScheduleTarget::Version {
                version: "1.0.0".into(),
            },
            spec: json!({"expression":{"kind":"interval","everyMs":120000},"timezone":"UTC"}),
            next_run_at: now,
        },
        ..create.clone()
    };
    store
        .apply_schedule_write(second_create, now)
        .await
        .expect("create second schedule");
    let other_create = ScheduleWriteRequest {
        scope: other_scope.clone(),
        schedule_id: "private".into(),
        command_id: "create-private".into(),
        fingerprint: "fingerprint-create-private".into(),
        principal: "schedule-test-operator".into(),
        ..create.clone()
    };
    store
        .apply_schedule_write(other_create, now)
        .await
        .expect("create schedule in other scope");
    let first_page = store
        .list_schedules(SchedulePageRequest {
            scope: scope.clone(),
            page_size: 1,
            cursor: None,
            status: None,
        })
        .await
        .expect("first page");
    let second_page = store
        .list_schedules(SchedulePageRequest {
            scope: scope.clone(),
            page_size: 1,
            cursor: first_page.next_cursor.clone(),
            status: None,
        })
        .await
        .expect("second page");
    let third_page = store
        .list_schedules(SchedulePageRequest {
            scope: scope.clone(),
            page_size: 1,
            cursor: second_page.next_cursor.clone(),
            status: None,
        })
        .await
        .expect("third page");
    let other_page = store
        .list_schedules(SchedulePageRequest {
            scope: other_scope,
            page_size: 10,
            cursor: None,
            status: None,
        })
        .await
        .expect("other scope page");
    let revision_one = ScheduleWriteRequest {
        scope: scope.clone(),
        schedule_id: "nightly".into(),
        command_id: "update-a".into(),
        fingerprint: "fingerprint-update-a".into(),
        expected_revision: 2,
        principal: "schedule-test-operator".into(),
        mutation: ScheduleMutation::Pause,
    };
    let revision_one_other = ScheduleWriteRequest {
        command_id: "update-b".into(),
        fingerprint: "fingerprint-update-b".into(),
        principal: "schedule-test-operator".into(),
        ..revision_one.clone()
    };
    let (update_a, update_b) = tokio::join!(
        store.apply_schedule_write(revision_one, now),
        store.apply_schedule_write(revision_one_other, now),
    );
    let (updated_revision, conflict) = match (update_a, update_b) {
        (Ok(receipt), Err(error)) | (Err(error), Ok(receipt)) => (receipt, error),
        _ => panic!("exactly one concurrent update must win"),
    };
    let deleted = store
        .apply_schedule_write(
            ScheduleWriteRequest {
                command_id: "delete-nightly".into(),
                fingerprint: "fingerprint-delete-nightly".into(),
                expected_revision: updated_revision.revision,
                principal: "schedule-test-operator".into(),
                mutation: ScheduleMutation::Delete,
                ..create.clone()
            },
            now,
        )
        .await
        .expect("delete schedule");
    let after_delete = store
        .get_schedule(&scope, "nightly")
        .await
        .expect("get deleted");
    let replayed_create = store.apply_schedule_write(create, now).await;

    // Assert
    assert_eq!(first.revision, 1);
    assert_eq!(resumed_catch_up.revision, 3);
    assert!(replayed_catch_up.duplicate);
    assert_eq!(persisted_catch_up, 2);
    assert_eq!(first.status, ScheduleStatus::Active);
    assert!(!first.duplicate);
    assert_eq!(first_claim.len(), 1);
    assert!(competing_claim.is_empty());
    assert_eq!(recovered_claim.len(), 1);
    assert!(first_defer);
    assert_eq!(retried_claim.len(), 1);
    assert!(deferred_lease.admission_deferred);
    assert_eq!(
        recovered_lease.fencing_token,
        first_claim[0].fencing_token + 1
    );
    assert_eq!(recovered_lease.schedule.revision, 1);
    assert_eq!(recovered_lease.schedule.workflow_id, "orders");
    assert_eq!(current_after_recovery.revision, 2);
    assert_eq!(current_after_recovery.workflow_id, "orders-v2");
    assert_eq!(
        current_after_recovery.next_run_at,
        Some(now + Duration::minutes(2))
    );
    assert!(matches!(
        serde_json::from_str::<ScheduleOccurrenceSkipReason>(&persisted_skip_reason)
            .expect("decode persisted skip reason"),
        ScheduleOccurrenceSkipReason::SkippedByAdmission
    ));
    assert!(duplicate.duplicate);
    assert_eq!(conflicting_replay, Err(CoreError::AdminCommandConflict));
    let concurrent_receipts = [
        concurrent_first.expect("first concurrent create"),
        concurrent_second.expect("second concurrent create"),
    ];
    assert!(
        concurrent_receipts
            .iter()
            .all(|receipt| receipt.revision == 1)
    );
    assert_eq!(
        concurrent_receipts
            .iter()
            .filter(|receipt| receipt.duplicate)
            .count(),
        1
    );
    assert_eq!(first_page.schedules.len(), 1);
    assert!(first_page.next_cursor.is_some());
    assert_eq!(second_page.schedules.len(), 1);
    assert!(second_page.next_cursor.is_some());
    assert_eq!(third_page.schedules.len(), 1);
    assert!(third_page.next_cursor.is_none());
    assert_eq!(other_page.schedules.len(), 1);
    assert!(matches!(
        conflict,
        CoreError::ScheduleRevisionConflict { .. }
    ));
    assert_eq!(deleted.status, ScheduleStatus::Deleted);
    assert_eq!(
        after_delete
            .expect("deleted schedule remains as a tombstone")
            .status,
        ScheduleStatus::Deleted
    );
    let replayed_create = replayed_create.expect("original create command receipt");
    assert!(replayed_create.duplicate);
    assert_eq!(replayed_create.revision, 1);
    drop(container);
}

#[tokio::test]
async fn occurrence_commands_are_idempotent_bounded_and_resumable() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL schedule occurrence commands: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL schedule occurrence commands: Docker is unavailable");
        return;
    }

    // Arrange
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = container.get_host().await.expect("container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("mapped PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::Schedules),
        )
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL schema");
    let store = PostgresScheduleControlStore::new(storage.clone()).expect("selected schema module");
    let dispatch = store
        .dispatch_port()
        .expect("PostgreSQL schedule store exposes durable dispatch");
    let scope = ProductScope::new("tenant-a", "orders", "prod").expect("scope");
    let now = Utc
        .with_ymd_and_hms(2026, 10, 20, 12, 0, 0)
        .single()
        .expect("fixture time");
    let next_run_at = now + Duration::hours(1);
    store
        .apply_schedule_write(
            ScheduleWriteRequest {
                scope: scope.clone(),
                schedule_id: "nightly".into(),
                command_id: "create-nightly".into(),
                fingerprint: "fingerprint-create-nightly".into(),
                expected_revision: 0,
                principal: "schedule-test-operator".into(),
                mutation: ScheduleMutation::Create {
                    workflow_id: "orders".into(),
                    target: ScheduleTarget::Version {
                        version: "1.0.0".into(),
                    },
                    spec: json!({
                        "expression":{"kind":"interval","everyMs":60000},
                        "timezone":"UTC",
                        "overlap":"skip",
                        "catchupWindowMs":3600000,
                        "maxBackfill":3
                    }),
                    next_run_at,
                },
            },
            now,
        )
        .await
        .expect("create schedule");
    let trigger_request = ScheduleOccurrenceCommandRequest {
        scope: scope.clone(),
        schedule_id: "nightly".into(),
        command_id: "trigger-first".into(),
        fingerprint: "fingerprint-trigger".into(),
        expected_revision: Some(1),
        principal: "schedule-test-operator".into(),
        kind: ScheduleOccurrenceCommandKind::Trigger {
            trigger_id: "manual-1".into(),
        },
        occurrence_times: vec![now],
    };

    // Act
    let trigger_receipt = store
        .apply_schedule_occurrence_command(trigger_request.clone(), now, 1)
        .await
        .expect("reserve manual trigger");
    let trigger_replay = store
        .apply_schedule_occurrence_command(trigger_request, now, 1)
        .await
        .expect("recover the original trigger receipt");
    let trigger_after_lost_response = store
        .apply_schedule_occurrence_command(
            ScheduleOccurrenceCommandRequest {
                command_id: "trigger-retry".into(),
                ..ScheduleOccurrenceCommandRequest {
                    scope: scope.clone(),
                    schedule_id: "nightly".into(),
                    command_id: "ignored".into(),
                    fingerprint: "fingerprint-trigger".into(),
                    expected_revision: Some(1),
                    principal: "schedule-test-operator".into(),
                    kind: ScheduleOccurrenceCommandKind::Trigger {
                        trigger_id: "manual-1".into(),
                    },
                    occurrence_times: vec![now],
                }
            },
            now,
            1,
        )
        .await
        .expect("recover by the caller-provided trigger identity");
    let conflicting_trigger = store
        .apply_schedule_occurrence_command(
            ScheduleOccurrenceCommandRequest {
                command_id: "trigger-conflict".into(),
                fingerprint: "different-trigger-body".into(),
                principal: "schedule-test-operator".into(),
                ..ScheduleOccurrenceCommandRequest {
                    scope: scope.clone(),
                    schedule_id: "nightly".into(),
                    command_id: "ignored".into(),
                    fingerprint: "fingerprint-trigger".into(),
                    expected_revision: Some(1),
                    principal: "schedule-test-operator".into(),
                    kind: ScheduleOccurrenceCommandKind::Trigger {
                        trigger_id: "manual-1".into(),
                    },
                    occurrence_times: vec![now],
                }
            },
            now,
            1,
        )
        .await;
    let trigger_lease = dispatch
        .claim_schedule_occurrence(
            &scope,
            "nightly",
            now,
            now,
            "host-a",
            StdDuration::from_secs(30),
        )
        .await
        .expect("claim manual trigger")
        .expect("manual trigger is pending");
    dispatch
        .settle_schedule_occurrence(
            &trigger_lease,
            now + Duration::seconds(1),
            None,
            ScheduleOccurrenceDisposition::Skipped {
                reason: ScheduleOccurrenceSkipReason::Overlap {
                    running: ExecutionRef::new("manual-execution", "run-1")
                        .expect("execution reference"),
                },
                resolved_version: None,
            },
        )
        .await
        .expect("settle manual trigger without advancing the schedule");
    let settled_trigger_receipt = store
        .schedule_occurrence_command_receipt(&scope, "trigger-first")
        .await
        .expect("read settled trigger receipt")
        .expect("trigger receipt exists");
    assert_eq!(settled_trigger_receipt.expected_revision, Some(1));
    assert_eq!(
        settled_trigger_receipt.principal.as_deref(),
        Some("schedule-test-operator")
    );
    let backfill_request = ScheduleOccurrenceCommandRequest {
        scope: scope.clone(),
        schedule_id: "nightly".into(),
        command_id: "backfill-one".into(),
        fingerprint: "fingerprint-backfill-one".into(),
        expected_revision: Some(1),
        principal: "schedule-test-operator".into(),
        kind: ScheduleOccurrenceCommandKind::Backfill,
        occurrence_times: vec![now, now + Duration::minutes(1), now + Duration::minutes(2)],
    };
    let backfill_receipt = store
        .apply_schedule_occurrence_command(backfill_request.clone(), now, 1)
        .await
        .expect("reserve bounded backfill");
    let explicit_backfill: bool = sqlx::query_scalar(
        "SELECT explicit_backfill FROM flektor_workflow_schedule_occurrences
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND schedule_id = $4 AND occurrence_at = $5",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind("nightly")
    .bind(now + Duration::minutes(1))
    .fetch_one(storage.pool())
    .await
    .expect("read explicit backfill origin");
    let conflicting_backfill = store
        .apply_schedule_occurrence_command(
            ScheduleOccurrenceCommandRequest {
                fingerprint: "different-backfill-body".into(),
                principal: "schedule-test-operator".into(),
                ..backfill_request.clone()
            },
            now,
            1,
        )
        .await;
    let competing_backfill = store
        .apply_schedule_occurrence_command(
            ScheduleOccurrenceCommandRequest {
                command_id: "backfill-two".into(),
                fingerprint: "fingerprint-backfill-two".into(),
                principal: "schedule-test-operator".into(),
                occurrence_times: vec![now + Duration::minutes(3)],
                ..backfill_request.clone()
            },
            now,
            1,
        )
        .await;
    let first_backfill_lease = dispatch
        .claim_schedule_occurrence(
            &scope,
            "nightly",
            now + Duration::minutes(1),
            now + Duration::seconds(2),
            "host-a",
            StdDuration::from_secs(30),
        )
        .await
        .expect("claim first backfill occurrence")
        .expect("first backfill occurrence is pending");
    dispatch
        .settle_schedule_occurrence(
            &first_backfill_lease,
            now + Duration::seconds(3),
            None,
            ScheduleOccurrenceDisposition::Started {
                execution: ExecutionRef::new("backfill-execution-1", "run-1")
                    .expect("execution reference"),
                resolved_version: "1.0.0".into(),
            },
        )
        .await
        .expect("settle first backfill occurrence");
    let resumed_backfill = store
        .apply_schedule_occurrence_command(backfill_request.clone(), now, 1)
        .await
        .expect("resume from the command receipt after partial dispatch");
    let second_backfill_lease = dispatch
        .claim_schedule_occurrence(
            &scope,
            "nightly",
            now + Duration::minutes(2),
            now + Duration::seconds(4),
            "host-a",
            StdDuration::from_secs(30),
        )
        .await
        .expect("claim remaining backfill occurrence")
        .expect("remaining backfill occurrence is pending");
    dispatch
        .settle_schedule_occurrence(
            &second_backfill_lease,
            now + Duration::seconds(5),
            None,
            ScheduleOccurrenceDisposition::Started {
                execution: ExecutionRef::new("backfill-execution-2", "run-1")
                    .expect("execution reference"),
                resolved_version: "1.0.0".into(),
            },
        )
        .await
        .expect("settle remaining backfill occurrence");
    let completed_backfill = store
        .schedule_occurrence_command_receipt(&scope, "backfill-one")
        .await
        .expect("read completed backfill receipt")
        .expect("backfill receipt exists");
    let accepted_after_completion = store
        .apply_schedule_occurrence_command(
            ScheduleOccurrenceCommandRequest {
                command_id: "backfill-two".into(),
                fingerprint: "fingerprint-backfill-two".into(),
                principal: "schedule-test-operator".into(),
                occurrence_times: vec![now + Duration::minutes(3)],
                ..backfill_request
            },
            now + Duration::seconds(6),
            1,
        )
        .await;
    let schedule_after_commands = store
        .get_schedule(&scope, "nightly")
        .await
        .expect("read schedule after manual operations")
        .expect("schedule still exists");
    let manual_occurrences: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_workflow_schedule_occurrences
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND schedule_id = $4 AND manual_trigger_id = $5",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind("nightly")
    .bind("manual-1")
    .fetch_one(storage.pool())
    .await
    .expect("count manual trigger occurrences");

    // Assert
    assert_eq!(trigger_receipt.occurrences.len(), 1);
    assert!(!trigger_receipt.duplicate);
    assert!(trigger_replay.duplicate);
    assert!(trigger_after_lost_response.duplicate);
    assert_eq!(trigger_after_lost_response.command_id, "trigger-first");
    assert!(matches!(
        &settled_trigger_receipt.occurrences[0].outcome,
        ScheduleOccurrenceOutcome::Skipped {
            reason: ScheduleOccurrenceSkipReason::Overlap { .. }
        }
    ));
    assert_eq!(conflicting_trigger, Err(CoreError::ScheduleTriggerConflict));
    assert_eq!(manual_occurrences, 1);
    assert_eq!(backfill_receipt.occurrences.len(), 3);
    assert!(matches!(
        backfill_receipt.occurrences[0].outcome,
        ScheduleOccurrenceOutcome::Duplicate
    ));
    assert!(matches!(
        backfill_receipt.occurrences[1].outcome,
        ScheduleOccurrenceOutcome::Pending
    ));
    assert!(explicit_backfill);
    assert_eq!(conflicting_backfill, Err(CoreError::AdminCommandConflict));
    assert_eq!(competing_backfill, Err(CoreError::ScheduleBackfillBusy));
    assert!(resumed_backfill.duplicate);
    assert!(matches!(
        resumed_backfill.occurrences[1].outcome,
        ScheduleOccurrenceOutcome::Created
    ));
    assert!(matches!(
        resumed_backfill.occurrences[2].outcome,
        ScheduleOccurrenceOutcome::Pending
    ));
    assert!(matches!(
        completed_backfill.occurrences[1].outcome,
        ScheduleOccurrenceOutcome::Created
    ));
    assert!(matches!(
        completed_backfill.occurrences[2].outcome,
        ScheduleOccurrenceOutcome::Created
    ));
    assert!(accepted_after_completion.is_ok());
    assert_eq!(schedule_after_commands.next_run_at, Some(next_run_at));
    assert_schedule_audit_is_stored_by_scope(&storage, &store, &scope).await;
    assert_only_a_trigger_can_omit_the_revision(&store, &scope, now + Duration::days(1)).await;
    drop(container);
}

async fn assert_only_a_trigger_can_omit_the_revision(
    store: &PostgresScheduleControlStore,
    scope: &ProductScope,
    occurrence_at: DateTime<Utc>,
) {
    // Arrange
    let trigger = ScheduleOccurrenceCommandRequest {
        scope: scope.clone(),
        schedule_id: "nightly".into(),
        command_id: "trigger-current".into(),
        fingerprint: "fingerprint-trigger-current".into(),
        expected_revision: None,
        principal: "schedule-test-operator".into(),
        kind: ScheduleOccurrenceCommandKind::Trigger {
            trigger_id: "manual-current".into(),
        },
        occurrence_times: vec![occurrence_at],
    };
    let backfill = ScheduleOccurrenceCommandRequest {
        command_id: "backfill-current".into(),
        fingerprint: "fingerprint-backfill-current".into(),
        kind: ScheduleOccurrenceCommandKind::Backfill,
        ..trigger.clone()
    };

    // Act
    let triggered = store
        .apply_schedule_occurrence_command(trigger, occurrence_at, 1)
        .await
        .expect("trigger the schedule as it is now");
    let rejected = store
        .apply_schedule_occurrence_command(backfill, occurrence_at, 1)
        .await;

    // Assert
    assert_eq!(triggered.expected_revision, None);
    assert_eq!(triggered.occurrences.len(), 1);
    assert_eq!(
        rejected,
        Err(CoreError::InvalidCommand {
            reason: "schedule revision is invalid".into(),
        })
    );
}

async fn assert_schedule_audit_is_stored_by_scope(
    storage: &PostgresStorage,
    store: &PostgresScheduleControlStore,
    scope: &ProductScope,
) {
    // Arrange
    let event = AdminAuditEvent {
        kind: AdminAuditKind::Requested,
        scope: AdminScope::tenant(scope.project_id.clone()).expect("audit scope"),
        command_id: AdminCommandId::new("pause-orders").expect("command id"),
        actor: Principal {
            subject: "schedule-test-operator".into(),
            kind: PrincipalKind::User,
            on_behalf_of: None,
        },
        permission: AuthorizationPermission::ScheduleControl,
        selector: AdminSelector::Tenant {
            tenant_id: scope.project_id.clone(),
        },
        expected_revision: Some(1),
        applied_revision: None,
        state: AdminState::Requested,
    };
    let audit = store.audit_port(scope).expect("the store keeps an audit");

    // Act
    audit
        .record(event.clone(), AdminAuditPolicy::Required)
        .await
        .expect("record the audit event");
    let stored: Vec<(String, String, String, String, Json<AdminAuditEvent>)> = sqlx::query_as(
        "SELECT organization_id, project_id, environment, command_id, event_json
         FROM flektor_workflow_schedule_audit",
    )
    .fetch_all(storage.pool())
    .await
    .expect("read the audit");

    // Assert
    assert_eq!(
        stored,
        [(
            scope.organization_id.clone(),
            scope.project_id.clone(),
            scope.environment.clone(),
            "pause-orders".into(),
            Json(event)
        )]
    );
}

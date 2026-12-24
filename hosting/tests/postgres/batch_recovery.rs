#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use chrono::{Duration, Utc};
use flektor_contracts::domain::context::{ExecutionRef, Principal, PrincipalKind, ProductScope};
use flektor_contracts::domain::state::{RetentionPolicy, ScopeRetentionPolicy};
use flektor_contracts::ports::{
    BatchAction, BatchControlAction, BatchControlCommand, BatchExecutionAction,
    BatchItemCompletion, BatchItemOutcome, BatchItemResult, BatchLedgerPort,
    BatchPreviewCompletion, BatchPreviewItem, BatchPreviewPort, BatchPreviewSummary, BatchSelector,
    BatchStartOutcome, BatchStartRequest, BatchState, BatchStoreError, BatchWarning,
    VisibilityConsistency,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresBatchLedgerStore, PostgresBatchPreviewStore, PostgresModule,
    PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use sqlx::Row;
use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
use std::time::Duration as TimeDuration;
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

async fn postgres_is_available() -> bool {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL batch recovery: set FLEKTOR_TEST_SERVICES=1");
        return false;
    }
    if !ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL batch recovery: Docker is unavailable");
        return false;
    }
    true
}

async fn create_preview(
    store: &PostgresBatchPreviewStore,
    scope: &ProductScope,
    preview_id: &str,
    item_count: usize,
    action: BatchAction,
    item_action: BatchExecutionAction,
    now: chrono::DateTime<Utc>,
) -> BatchPreviewSummary {
    let selector = BatchSelector::default();
    let total = u64::try_from(item_count).expect("item count fits u64");
    let expires_at = now + Duration::minutes(5);
    store
        .begin_preview(scope, preview_id, action, &selector, expires_at, 10)
        .await
        .expect("begin preview");
    let items = (0..item_count)
        .map(|ordinal| BatchPreviewItem {
            execution: ExecutionRef::new(format!("execution-{preview_id}-{ordinal}"), "run-0")
                .expect("execution ref"),
            observed_revision: 10 + i64::try_from(ordinal).expect("ordinal fits i64"),
            eligible: true,
            reason: None,
            action: Some(item_action.clone()),
            warnings: Vec::<BatchWarning>::new(),
            plan_class: None,
            blocker_codes: Vec::new(),
            unblocks_at: None,
        })
        .collect::<Vec<_>>();
    store
        .append_preview_items(scope, preview_id, &items, 10)
        .await
        .expect("append preview items");
    let consistency = VisibilityConsistency {
        indexed_through: 12,
        read_at: now,
        lag_ms: 0,
    };
    store
        .complete_preview(BatchPreviewCompletion {
            scope,
            preview_id,
            digest: &format!("sha256:{}", "a".repeat(64)),
            total,
            eligible: total,
            ineligible: 0,
            consistency: &consistency,
        })
        .await
        .expect("complete preview");
    store
        .load_preview(scope, preview_id, now)
        .await
        .expect("load preview")
        .expect("completed preview exists")
}

fn start_request(
    scope: &ProductScope,
    batch_id: &str,
    command_id: &str,
    fingerprint_byte: char,
    preview: BatchPreviewSummary,
    now: chrono::DateTime<Utc>,
) -> BatchStartRequest {
    BatchStartRequest {
        scope: scope.clone(),
        principal: Principal {
            subject: "operator@example.test".into(),
            kind: PrincipalKind::User,
            on_behalf_of: None,
        },
        batch_id: batch_id.into(),
        command_id: command_id.into(),
        fingerprint: format!("sha256:{}", fingerprint_byte.to_string().repeat(64)),
        selector: BatchSelector::default(),
        expires_at: preview.expires_at,
        preview,
        created_at: now,
    }
}

#[tokio::test]
async fn batch_recovery_ledger_persists_idempotent_receipts_controls_and_expired_claim_recovery() {
    if !postgres_is_available().await {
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
        .with_modules(PostgresBase::Minimal.modules().with(PostgresModule::Batch))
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
    storage.migrate_schema().await.expect("migrate PostgreSQL");
    let preview_store =
        PostgresBatchPreviewStore::new(storage.clone()).expect("selected schema module");
    let ledger = PostgresBatchLedgerStore::new(storage.clone()).expect("selected schema module");
    let scope = ProductScope::new("batch-ledger-test", "orders", "prod").expect("scope");
    let now = Utc::now();
    let invalid_digest_preview = create_preview(
        &preview_store,
        &scope,
        "preview-invalid-digest",
        1,
        BatchAction::RestartAsNew,
        BatchExecutionAction::RestartAsNew,
        now,
    )
    .await;
    let expired_preview = create_preview(
        &preview_store,
        &scope,
        "preview-expired",
        1,
        BatchAction::RestartAsNew,
        BatchExecutionAction::RestartAsNew,
        now,
    )
    .await;
    let breaker_preview = create_preview(
        &preview_store,
        &scope,
        "preview-breaker",
        3,
        BatchAction::RestartAsNew,
        BatchExecutionAction::RestartAsNew,
        now,
    )
    .await;
    let lifecycle_preview = create_preview(
        &preview_store,
        &scope,
        "preview-lifecycle",
        2,
        BatchAction::RestartAsNew,
        BatchExecutionAction::RestartAsNew,
        now,
    )
    .await;
    let recovery_preview = create_preview(
        &preview_store,
        &scope,
        "preview-recovery",
        1,
        BatchAction::Migrate {
            target_version: "2.0.0".into(),
        },
        BatchExecutionAction::Migrate {
            target_version: "2.0.0".into(),
        },
        now,
    )
    .await;

    // Act
    let mut mismatched_digest = invalid_digest_preview;
    mismatched_digest.digest = format!("sha256:{}", "c".repeat(64));
    let invalid_digest_start = ledger
        .begin_batch(start_request(
            &scope,
            "batch-invalid-digest",
            "apply-invalid-digest",
            '9',
            mismatched_digest,
            now,
        ))
        .await;
    let invalid_digest_receipt = ledger
        .load_batch_by_command(&scope, "apply-invalid-digest", now)
        .await
        .expect("query invalid-digest command");
    let expired_start = ledger
        .begin_batch(start_request(
            &scope,
            "batch-expired-preview",
            "apply-expired-preview",
            '8',
            expired_preview,
            now + Duration::minutes(6),
        ))
        .await;
    let expired_receipt = ledger
        .load_batch_by_command(&scope, "apply-expired-preview", now)
        .await
        .expect("query expired-preview command");
    let started = ledger
        .begin_batch(start_request(
            &scope,
            "batch-lifecycle",
            "apply-lifecycle",
            'b',
            lifecycle_preview.clone(),
            now,
        ))
        .await
        .expect("start lifecycle batch");
    let duplicate_start = ledger
        .begin_batch(start_request(
            &scope,
            "batch-unreturned",
            "apply-lifecycle",
            'b',
            lifecycle_preview.clone(),
            now + Duration::seconds(1),
        ))
        .await
        .expect("load idempotent start");
    let loaded_by_command = ledger
        .load_batch_by_command(&scope, "apply-lifecycle", now)
        .await
        .expect("load by apply command")
        .expect("batch exists for apply command");
    let mismatched_start = ledger
        .begin_batch(start_request(
            &scope,
            "batch-conflicting",
            "apply-lifecycle",
            'c',
            lifecycle_preview,
            now + Duration::seconds(1),
        ))
        .await;
    let (started_receipt, lifecycle_page) = ledger
        .load_batch_page(&scope, "batch-lifecycle", 0, 1, now)
        .await
        .map(|(receipt, items, next)| (receipt, (items, next)))
        .expect("load lifecycle page");
    let pause = ledger
        .control_batch(BatchControlCommand {
            scope: &scope,
            batch_id: "batch-lifecycle",
            command_id: "pause-1",
            principal: "operator@example.test",
            fingerprint: &format!("sha256:{}", "d".repeat(64)),
            expected_revision: 1,
            action: BatchControlAction::Pause,
            now: now + Duration::seconds(2),
        })
        .await
        .expect("pause lifecycle batch");
    let recovered_pause_receipt = ledger
        .load_control_receipt(&scope, "pause-1", now + Duration::seconds(2))
        .await
        .expect("query exact pause command receipt")
        .expect("pause command receipt exists");
    let control_reusing_batch_command = ledger
        .control_batch(BatchControlCommand {
            scope: &scope,
            batch_id: "batch-lifecycle",
            command_id: "apply-lifecycle",
            principal: "operator@example.test",
            fingerprint: &format!("sha256:{}", "d".repeat(64)),
            expected_revision: 1,
            action: BatchControlAction::Pause,
            now: now + Duration::seconds(2),
        })
        .await;
    let paused_candidates = ledger
        .list_recoverable_batches(now + Duration::seconds(2), None, 16)
        .await
        .expect("list startup candidates while batch is paused");
    let pause_duplicate = ledger
        .control_batch(BatchControlCommand {
            scope: &scope,
            batch_id: "batch-lifecycle",
            command_id: "pause-1",
            principal: "operator@example.test",
            fingerprint: &format!("sha256:{}", "d".repeat(64)),
            expected_revision: 1,
            action: BatchControlAction::Pause,
            now: now + Duration::seconds(3),
        })
        .await
        .expect("repeat pause command");
    let pause_conflict = ledger
        .control_batch(BatchControlCommand {
            scope: &scope,
            batch_id: "batch-lifecycle",
            command_id: "pause-1",
            principal: "operator@example.test",
            fingerprint: &format!("sha256:{}", "0".repeat(64)),
            expected_revision: 1,
            action: BatchControlAction::Pause,
            now: now + Duration::seconds(3),
        })
        .await;
    let resume = ledger
        .control_batch(BatchControlCommand {
            scope: &scope,
            batch_id: "batch-lifecycle",
            command_id: "resume-1",
            principal: "operator@example.test",
            fingerprint: &format!("sha256:{}", "e".repeat(64)),
            expected_revision: 2,
            action: BatchControlAction::Resume,
            now: now + Duration::seconds(4),
        })
        .await
        .expect("resume lifecycle batch");
    let resume_duplicate = ledger
        .control_batch(BatchControlCommand {
            scope: &scope,
            batch_id: "batch-lifecycle",
            command_id: "resume-1",
            principal: "operator@example.test",
            fingerprint: &format!("sha256:{}", "e".repeat(64)),
            expected_revision: 2,
            action: BatchControlAction::Resume,
            now: now + Duration::seconds(4),
        })
        .await
        .expect("repeat resume command");
    let cancel = ledger
        .control_batch(BatchControlCommand {
            scope: &scope,
            batch_id: "batch-lifecycle",
            command_id: "cancel-1",
            principal: "operator@example.test",
            fingerprint: &format!("sha256:{}", "f".repeat(64)),
            expected_revision: 3,
            action: BatchControlAction::Cancel,
            now: now + Duration::seconds(5),
        })
        .await
        .expect("cancel lifecycle batch");
    let cancel_duplicate = ledger
        .control_batch(BatchControlCommand {
            scope: &scope,
            batch_id: "batch-lifecycle",
            command_id: "cancel-1",
            principal: "operator@example.test",
            fingerprint: &format!("sha256:{}", "f".repeat(64)),
            expected_revision: 3,
            action: BatchControlAction::Cancel,
            now: now + Duration::seconds(6),
        })
        .await
        .expect("repeat cancel command");
    let (cancelled_receipt, cancelled_items, cancelled_next) = ledger
        .load_batch_page(&scope, "batch-lifecycle", 0, 10, now)
        .await
        .expect("load cancelled batch");

    let recovery_start = ledger
        .begin_batch(start_request(
            &scope,
            "batch-recovery",
            "apply-recovery",
            '1',
            recovery_preview,
            now,
        ))
        .await
        .expect("start recovery batch");
    let old_claim = ledger
        .claim_batch(&scope, "batch-recovery", "host-before-crash", 1_000, now)
        .await
        .expect("claim before simulated crash")
        .expect("first host claims running batch");
    ledger
        .mark_batch_items_processing(
            &scope,
            "batch-recovery",
            "host-before-crash",
            old_claim.fence,
            &[0],
            now,
        )
        .await
        .expect("mark item processing before simulated crash");
    let candidates_while_claim_live = ledger
        .list_recoverable_batches(now, None, 16)
        .await
        .expect("list startup candidates while lease is live");
    let (processing_page, processing_cursor) = ledger
        .load_batch_page(&scope, "batch-recovery", 0, 10, now)
        .await
        .map(|(_, items, next)| (items, next))
        .expect("load processing item");
    let candidates_after_lease_expiry = ledger
        .list_recoverable_batches(now + Duration::milliseconds(1_001), None, 16)
        .await
        .expect("list startup candidates after lease expiry");
    let new_claim = ledger
        .claim_batch(
            &scope,
            "batch-recovery",
            "host-after-crash",
            1_000,
            now + Duration::milliseconds(1_001),
        )
        .await
        .expect("reclaim expired batch after simulated crash")
        .expect("second host reclaims expired batch");
    let requeued = ledger
        .load_pending_batch_items(
            &scope,
            "batch-recovery",
            10,
            now + Duration::milliseconds(1_001),
        )
        .await
        .expect("load recovered pending item");
    let stale_completion = ledger
        .complete_batch_item(BatchItemCompletion {
            scope: &scope,
            batch_id: "batch-recovery",
            owner_id: "host-before-crash",
            fence: old_claim.fence,
            ordinal: 0,
            result: BatchItemResult {
                outcome: BatchItemOutcome::Restarted,
                error_code: None,
                migration_receipt_id: None,
                blocker_codes: Vec::new(),
                unblocks_at: None,
            },
            failure_threshold: 20,
            now: now + Duration::milliseconds(1_002),
        })
        .await;
    let completed = ledger
        .complete_batch_item(BatchItemCompletion {
            scope: &scope,
            batch_id: "batch-recovery",
            owner_id: "host-after-crash",
            fence: new_claim.fence,
            ordinal: 0,
            result: BatchItemResult {
                outcome: BatchItemOutcome::Migrated,
                error_code: None,
                migration_receipt_id: Some("migration-receipt-1".into()),
                blocker_codes: Vec::new(),
                unblocks_at: None,
            },
            failure_threshold: 20,
            now: now + Duration::milliseconds(1_003),
        })
        .await
        .expect("complete recovered item");
    let (completed_receipt, completed_items, _) = ledger
        .load_batch_page(&scope, "batch-recovery", 0, 10, now)
        .await
        .expect("load completed recovery batch");
    let breaker_start = ledger
        .begin_batch(start_request(
            &scope,
            "batch-breaker",
            "apply-breaker",
            '7',
            breaker_preview.clone(),
            now,
        ))
        .await
        .expect("start breaker batch");
    let breaker_claim = ledger
        .claim_batch(&scope, "batch-breaker", "breaker-host", 60_000, now)
        .await
        .expect("claim breaker batch")
        .expect("breaker batch has a claim");
    ledger
        .mark_batch_items_processing(
            &scope,
            "batch-breaker",
            "breaker-host",
            breaker_claim.fence,
            &[0, 1],
            now,
        )
        .await
        .expect("mark breaker items processing");
    let first_failure = ledger
        .complete_batch_item(BatchItemCompletion {
            scope: &scope,
            batch_id: "batch-breaker",
            owner_id: "breaker-host",
            fence: breaker_claim.fence,
            ordinal: 0,
            result: BatchItemResult {
                outcome: BatchItemOutcome::Failed,
                error_code: Some("PROVIDER_UNAVAILABLE".into()),
                migration_receipt_id: None,
                blocker_codes: Vec::new(),
                unblocks_at: None,
            },
            failure_threshold: 2,
            now: now + Duration::seconds(2),
        })
        .await
        .expect("record first provider failure");
    let tripped = ledger
        .complete_batch_item(BatchItemCompletion {
            scope: &scope,
            batch_id: "batch-breaker",
            owner_id: "breaker-host",
            fence: breaker_claim.fence,
            ordinal: 1,
            result: BatchItemResult {
                outcome: BatchItemOutcome::Failed,
                error_code: Some("PROVIDER_UNAVAILABLE".into()),
                migration_receipt_id: None,
                blocker_codes: Vec::new(),
                unblocks_at: None,
            },
            failure_threshold: 2,
            now: now + Duration::seconds(3),
        })
        .await
        .expect("trip breaker after consecutive provider failures");
    assert!(
        ledger
            .release_batch_claim(&scope, "batch-breaker", "breaker-host", breaker_claim.fence,)
            .await
            .expect("release tripped batch claim")
    );
    let tripped_candidates = ledger
        .list_recoverable_batches(now + Duration::seconds(3), None, 16)
        .await
        .expect("list startup candidates while batch is tripped");
    let breaker_resumed = ledger
        .control_batch(BatchControlCommand {
            scope: &scope,
            batch_id: "batch-breaker",
            command_id: "resume-breaker",
            principal: "operator@example.test",
            fingerprint: &format!("sha256:{}", "6".repeat(64)),
            expected_revision: tripped.revision,
            action: BatchControlAction::Resume,
            now: now + Duration::seconds(4),
        })
        .await
        .expect("explicitly resume tripped batch");
    let resumed_candidates = ledger
        .list_recoverable_batches(now + Duration::seconds(4), None, 16)
        .await
        .expect("list startup candidates after explicit resume");
    let pending_after_breaker = ledger
        .load_pending_batch_items(&scope, "batch-breaker", 10, now + Duration::seconds(4))
        .await
        .expect("load pending work after breaker resume");
    let audit = sqlx::query(
        "SELECT event_kind, execution_id, run_id, outcome
         FROM flektor_batch_recovery_audit_events
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
         ORDER BY event_id",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_all(storage.pool())
    .await
    .expect("load batch audit events before receipt retention");
    let no_expiry_policy = ScopeRetentionPolicy {
        scope: scope.clone(),
        base: RetentionPolicy::default(),
        archive_after: None,
        archive_keep: None,
        receipts: None,
        index: None,
        artifacts: None,
    };
    sqlx::query(
        "INSERT INTO flektor_scope_retention_policies (
             organization_id, project_id, environment, revision, policy_json, updated_at)
         VALUES ($1, $2, $3, 1, $4, $5)",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(serde_json::to_value(&no_expiry_policy).expect("serialize no-expiry policy"))
    .bind(now)
    .execute(storage.pool())
    .await
    .expect("persist explicit no-expiry receipt policy");
    let retained_without_ttl = ledger
        .load_batch(&scope, "batch-lifecycle", now + Duration::days(365))
        .await
        .expect("read batch without receipt TTL");
    let ttl_policy = ScopeRetentionPolicy {
        receipts: Some(TimeDuration::from_secs(60)),
        ..no_expiry_policy
    };
    sqlx::query(
        "UPDATE flektor_scope_retention_policies
         SET revision = 2, policy_json = $4, updated_at = $5
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(serde_json::to_value(&ttl_policy).expect("serialize receipt TTL policy"))
    .bind(now)
    .execute(storage.pool())
    .await
    .expect("configure scoped receipt TTL");
    let expired_terminal_batch = ledger
        .load_batch(&scope, "batch-lifecycle", now + Duration::seconds(120))
        .await
        .expect("prune terminal batch after receipt TTL");
    let retention_trip_start = ledger
        .begin_batch(start_request(
            &scope,
            "batch-retention-trip",
            "apply-retention-trip",
            '4',
            breaker_preview.clone(),
            now + Duration::seconds(10),
        ))
        .await
        .expect("start a tripped batch under receipt TTL");
    let retention_trip_claim = ledger
        .claim_batch(
            &scope,
            "batch-retention-trip",
            "retention-breaker-host",
            60_000,
            now + Duration::seconds(10),
        )
        .await
        .expect("claim tripped retention batch")
        .expect("retention batch has a claim");
    ledger
        .mark_batch_items_processing(
            &scope,
            "batch-retention-trip",
            "retention-breaker-host",
            retention_trip_claim.fence,
            &[0],
            now + Duration::seconds(10),
        )
        .await
        .expect("mark retention batch item processing");
    let retention_trip = ledger
        .complete_batch_item(BatchItemCompletion {
            scope: &scope,
            batch_id: "batch-retention-trip",
            owner_id: "retention-breaker-host",
            fence: retention_trip_claim.fence,
            ordinal: 0,
            result: BatchItemResult {
                outcome: BatchItemOutcome::Failed,
                error_code: Some("PROVIDER_UNAVAILABLE".into()),
                migration_receipt_id: None,
                blocker_codes: Vec::new(),
                unblocks_at: None,
            },
            failure_threshold: 1,
            now: now + Duration::seconds(11),
        })
        .await
        .expect("trip retention batch before receipt TTL pruning");
    let retained_tripped_batch = ledger
        .load_batch(&scope, "batch-retention-trip", now + Duration::seconds(120))
        .await
        .expect("retain a tripped batch under receipt TTL");
    let retained_running_batch = ledger
        .load_batch(&scope, "batch-breaker", now + Duration::seconds(120))
        .await
        .expect("retain running batch despite receipt TTL");
    let expired_command_receipt = ledger
        .load_batch_by_command(&scope, "cancel-1", now + Duration::seconds(120))
        .await
        .expect("read expired command receipt");
    let expired_audit_events: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM flektor_batch_recovery_audit_events
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND batch_id = 'batch-lifecycle'",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_one(storage.pool())
    .await
    .expect("count cascaded audit events");
    let expired_recovery_audit_events: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM flektor_batch_recovery_audit_events
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND batch_id = 'batch-recovery'",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_one(storage.pool())
    .await
    .expect("count completed batch audit events removed by retention");

    // Assert
    assert_eq!(invalid_digest_start, Err(BatchStoreError::Conflict));
    assert_eq!(invalid_digest_receipt, None);
    assert_eq!(expired_start, Err(BatchStoreError::Conflict));
    assert_eq!(expired_receipt, None);
    assert!(matches!(started, BatchStartOutcome::Started(_)));
    assert!(matches!(duplicate_start, BatchStartOutcome::Existing(_)));
    assert_eq!(loaded_by_command.batch_id, "batch-lifecycle");
    assert_eq!(mismatched_start, Err(BatchStoreError::Conflict));
    assert_eq!(started_receipt.state, BatchState::Running);
    assert_eq!(lifecycle_page.0.len(), 1);
    assert_eq!(lifecycle_page.0[0].command_id, "batch-batch-lifecycle-0");
    assert_eq!(lifecycle_page.1, Some(1));
    assert_eq!(pause.batch.state, BatchState::Paused);
    assert!(
        !paused_candidates
            .iter()
            .any(|candidate| candidate.batch_id == "batch-lifecycle")
    );
    assert!(!pause.duplicate);
    assert_eq!(recovered_pause_receipt.command_id, "pause-1");
    assert_eq!(recovered_pause_receipt.batch, pause.batch);
    assert!(!recovered_pause_receipt.duplicate);
    assert_eq!(
        control_reusing_batch_command,
        Err(BatchStoreError::Conflict)
    );
    assert!(pause_duplicate.duplicate);
    assert_eq!(pause_duplicate.batch, pause.batch);
    assert_eq!(pause_conflict, Err(BatchStoreError::Conflict));
    assert_eq!(resume.batch.state, BatchState::Running);
    assert!(resume_duplicate.duplicate);
    assert_eq!(resume_duplicate.batch, resume.batch);
    assert_eq!(cancel.batch.state, BatchState::Cancelled);
    assert!(cancel_duplicate.duplicate);
    assert_eq!(cancel_duplicate.batch, cancel.batch);
    assert_eq!(cancelled_receipt.skipped, 2);
    assert_eq!(cancelled_items.len(), 2);
    assert!(cancelled_items.iter().all(|item| {
        item.outcome == BatchItemOutcome::Skipped
            && item.error_code.as_deref() == Some("BATCH_CANCELLED")
    }));
    assert_eq!(cancelled_next, None);
    assert!(matches!(recovery_start, BatchStartOutcome::Started(_)));
    assert_eq!(old_claim.fence, 1);
    assert_eq!(processing_page[0].outcome, BatchItemOutcome::Processing);
    assert_eq!(processing_page[0].command_id, "batch-batch-recovery-0");
    assert_eq!(processing_cursor, None);
    assert!(
        !candidates_while_claim_live
            .iter()
            .any(|candidate| candidate.batch_id == "batch-recovery")
    );
    let recovered_candidate = candidates_after_lease_expiry
        .iter()
        .find(|candidate| candidate.batch_id == "batch-recovery")
        .expect("expired running batch is a startup candidate");
    assert_eq!(
        recovered_candidate.principal.subject,
        "operator@example.test"
    );
    assert_eq!(recovered_candidate.principal.kind, PrincipalKind::User);
    assert_eq!(new_claim.fence, old_claim.fence + 1);
    assert_eq!(requeued.len(), 1);
    assert_eq!(requeued[0].outcome, BatchItemOutcome::Pending);
    assert_eq!(requeued[0].command_id, processing_page[0].command_id);
    assert_eq!(stale_completion, Err(BatchStoreError::Conflict));
    assert_eq!(completed.state, BatchState::Completed);
    assert_eq!(completed.restarted, 0);
    assert_eq!(completed_receipt.restarted, 0);
    assert_eq!(
        completed_receipt.action,
        BatchAction::Migrate {
            target_version: "2.0.0".into()
        }
    );
    assert_eq!(completed_items[0].outcome, BatchItemOutcome::Migrated);
    assert_eq!(
        completed_items[0].migration_receipt_id.as_deref(),
        Some("migration-receipt-1")
    );
    assert!(matches!(breaker_start, BatchStartOutcome::Started(_)));
    assert!(matches!(
        retention_trip_start,
        BatchStartOutcome::Started(_)
    ));
    assert_eq!(retention_trip.state, BatchState::Tripped);
    assert_eq!(first_failure.state, BatchState::Running);
    assert_eq!(first_failure.consecutive_failures, 1);
    assert_eq!(tripped.state, BatchState::Tripped);
    assert!(
        !tripped_candidates
            .iter()
            .any(|candidate| candidate.batch_id == "batch-breaker")
    );
    assert_eq!(tripped.failed, 2);
    assert_eq!(breaker_resumed.batch.state, BatchState::Running);
    assert!(
        resumed_candidates
            .iter()
            .any(|candidate| candidate.batch_id == "batch-breaker")
    );
    assert_eq!(breaker_resumed.batch.consecutive_failures, 0);
    assert_eq!(pending_after_breaker.len(), 1);
    assert_eq!(pending_after_breaker[0].ordinal, 2);
    assert_eq!(audit.len(), 12);
    assert_eq!(
        audit[0].try_get::<String, _>("event_kind").unwrap(),
        "batch_started"
    );
    assert_eq!(
        audit[1].try_get::<String, _>("event_kind").unwrap(),
        "batch_paused"
    );
    assert_eq!(
        audit[2].try_get::<String, _>("event_kind").unwrap(),
        "batch_resumed"
    );
    assert_eq!(
        audit[3].try_get::<String, _>("event_kind").unwrap(),
        "batch_cancelled"
    );
    assert_eq!(
        audit[4].try_get::<String, _>("event_kind").unwrap(),
        "batch_started"
    );
    assert_eq!(
        audit[5].try_get::<String, _>("event_kind").unwrap(),
        "item_completed"
    );
    assert_eq!(
        audit[5].try_get::<String, _>("execution_id").unwrap(),
        "execution-preview-recovery-0"
    );
    assert_eq!(audit[5].try_get::<String, _>("run_id").unwrap(), "run-0");
    assert_eq!(
        audit[5].try_get::<String, _>("outcome").unwrap(),
        "migrated"
    );
    assert_eq!(
        audit[6].try_get::<String, _>("event_kind").unwrap(),
        "batch_completed"
    );
    assert_eq!(
        audit[7].try_get::<String, _>("event_kind").unwrap(),
        "batch_started"
    );
    assert_eq!(
        audit[8].try_get::<String, _>("event_kind").unwrap(),
        "item_completed"
    );
    assert_eq!(
        audit[9].try_get::<String, _>("event_kind").unwrap(),
        "item_completed"
    );
    assert_eq!(
        audit[10].try_get::<String, _>("event_kind").unwrap(),
        "batch_tripped"
    );
    assert_eq!(
        audit[11].try_get::<String, _>("event_kind").unwrap(),
        "batch_resumed"
    );
    assert_eq!(
        retained_without_ttl
            .expect("no receipt policy must retain the batch")
            .state,
        BatchState::Cancelled
    );
    assert_eq!(expired_terminal_batch, None);
    assert_eq!(expired_command_receipt, None);
    assert_eq!(expired_audit_events, 0);
    assert_eq!(expired_recovery_audit_events, 0);
    assert_eq!(
        retained_tripped_batch
            .expect("tripped batches remain resumable despite receipt TTL")
            .state,
        BatchState::Tripped
    );
    assert_eq!(
        retained_running_batch
            .expect("running batches remain resumable despite receipt TTL")
            .state,
        BatchState::Running
    );
}

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::iter::once as IterOnce;
use std::process::Command as ProcessCommand;
use std::sync::Arc;
use std::time::Duration;

use chrono::{Duration as ChronoDuration, SubsecRound, Utc};
use flektor_contracts::domain::{
    context::{
        DefinitionHash, ExecutionContext, ExecutionRef, InvocationId, NodeContext, ProductScope,
        TransitionId,
    },
    error::{CoreError, StorageFailureKind},
    state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, Job, JobKind,
        JobNodeRef, NORMALIZED_SCHEMA_VERSION, RetentionPolicy, ScopeRetentionPolicy,
    },
    utils::Version,
    workflow::{
        DefinitionArtifact, DefinitionProvenance, ExecutionBinding, Workflow, WorkflowDocument,
        WorkflowStatus,
    },
};
use flektor_contracts::ports;
use flektor_contracts::ports::{
    ARCHIVE_MANIFEST_FORMAT, ARCHIVE_MANIFEST_VERSION, ArchiveManifest, ArchiveObject,
    ArchiveStoreError, ArchiveStorePort, ArtifactPartitions, ArtifactProducer, ArtifactRef,
    ArtifactRetention, ArtifactScope, Effects, ExecutionClaimsAndGatesStore, ExecutionJournalStore,
    ExecutionRetentionStore, ExternalExecutionJournalClaimOutcome, ExternalExecutionJournalRequest,
    PurgeBlocker, PurgeScope, RetainedObligation, SNAPSHOT_JSON_CONTENT_TYPE, SNAPSHOT_JSON_FORMAT,
    StartRequest, TransitionDelta,
};
use flektor_host::storage_postgres_implementation::{
    ArchiveBlockReason, ArchiveClaim, ArchiveClaimRequest, ArchiveLease, ArchivePolicyWrite,
    ArchivePurgeRequest, PostgresArchiveError, PostgresArchiveStore, PostgresJobOutbox,
    PostgresMigrator, PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::json;
use sqlx::{Row, types::Json};
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};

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

async fn start_store() -> Option<(ContainerAsync<Postgres>, PostgresStorage)> {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL archive integration: set FLEKTOR_TEST_SERVICES=1");
        return None;
    }
    if !ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL archive integration: Docker is unavailable");
        return None;
    }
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
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply migrations");
    Some((container, storage))
}

fn policy(scope: ProductScope) -> ScopeRetentionPolicy {
    ScopeRetentionPolicy {
        scope,
        base: RetentionPolicy::default(),
        archive_after: Some(Duration::from_secs(1800)),
        archive_keep: Some(Duration::from_secs(86_400)),
        receipts: None,
        index: None,
        artifacts: None,
    }
}

fn claim_request<'a>(
    scope: &'a ProductScope,
    execution: &'a ExecutionRef,
    owner_id: &'a str,
    expected_policy_revision: u64,
    now: chrono::DateTime<Utc>,
) -> ArchiveClaimRequest<'a> {
    ArchiveClaimRequest {
        scope,
        execution,
        owner_id,
        lease_duration: Duration::from_secs(30),
        max_concurrent_per_scope: 4,
        max_exports_per_minute: 60,
        expected_policy_revision,
        now,
    }
}

async fn seed_execution(
    storage: &PostgresStorage,
    scope: &ProductScope,
    execution: &ExecutionRef,
    status: &str,
    journal_sequences: &[i64],
) {
    let now = Utc::now();
    let finished_at = (status != "running").then_some(now);
    let revision = 2_i64;
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, started_at, finished_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, 'archive-test-workflow', $6, $7, $8, $9, $10, $11, $12)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(status)
    .bind(revision)
    .bind(Json(json!({"status": status})))
    .bind(Json(json!({"workflowId": "archive-test-workflow"})))
    .bind(now)
    .bind(finished_at)
    .bind(now)
    .execute(storage.pool())
    .await
    .expect("seed archive execution");
    sqlx::query(
        "INSERT INTO flektor_execution_index
         (organization_id, project_id, environment, execution_id, run_id, workflow_id,
          workflow_version, pinned_workflow_version, workflow_digest, status, source_revision,
          started_at, updated_at, finished_at, schema_version, indexed_at)
         VALUES ($1, $2, $3, $4, $5, 'archive-test-workflow', '1.0.0', '1.0.0', $6, $7, $8,
                 $9, $10, $11, 1, $10)",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(format!("sha256:{}", "a".repeat(64)))
    .bind(status)
    .bind(revision)
    .bind(now)
    .bind(now)
    .bind(finished_at)
    .execute(storage.pool())
    .await
    .expect("seed archive visibility index");
    for sequence in journal_sequences {
        sqlx::query(
            "INSERT INTO flektor_execution_events
             (execution_id, run_id, sequence, transition_id, revision, event_json, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(sequence)
        .bind(format!(
            "archive-test-{}-{sequence}",
            execution.execution_id
        ))
        .bind(revision)
        .bind(Json(json!({"sequence": sequence})))
        .bind(now)
        .execute(storage.pool())
        .await
        .expect("seed archive journal event");
    }
}

async fn seed_pending_job_outbox(
    storage: &PostgresStorage,
    scope: &ProductScope,
    execution: &ExecutionRef,
    job_id: &str,
    transition_id: &str,
    created_at: chrono::DateTime<Utc>,
) {
    sqlx::query(
        "INSERT INTO flektor_internal_job_outbox
         (job_id, execution_id, run_id, organization_id, project_id, environment,
          transition_id, item_index, job_json, available_at, created_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, 0, '{}'::jsonb, $8, $8)",
    )
    .bind(job_id)
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(transition_id)
    .bind(created_at)
    .execute(storage.pool())
    .await
    .expect("seed pending job outbox row");
}

fn workflow_execution_view(execution: &ExecutionRef, scope: ProductScope) -> ExecutionView {
    let snapshot = FeatureDecisionSnapshot::empty();
    let mut view: ExecutionView = serde_json::from_value(json!({
        "schema_version": 1,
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
            "namespace": "archive-test",
            "environment": scope.environment,
            "workflowId": "archive-job-outbox",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("execution view");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "archive-job-outbox".into(),
            ..Workflow::default()
        },
        Vec::new(),
    );
    let artifact =
        DefinitionArtifact::from_workflow_document(&document, DefinitionProvenance::local());
    view.definition = Arc::new(document);
    view.definition_hash =
        DefinitionHash::new(artifact.digest.as_str()).expect("definition artifact hash");
    view.pins.definition = Some(
        ExecutionBinding::new(
            scope.clone(),
            "archive-job-outbox",
            Version::new(1, 0, 0),
            artifact.digest,
        )
        .expect("source definition pin"),
    );
    view.metadata.execution = view.execution.clone();
    view.metadata.scope = scope;
    view.metadata.now = Some(Utc::now());
    view
}

fn outbox_test_job(
    execution: &ExecutionRef,
    scope: &ProductScope,
    invocation_id: &str,
    transition_id: &str,
) -> Job {
    Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: execution.clone(),
        invocation_id: InvocationId::new(invocation_id).expect("job invocation id"),
        namespace: "archive-test".into(),
        environment: scope.environment.clone(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new(transition_id).expect("job transition id"),
        node: JobNodeRef::named("root").expect("job node reference"),
        kind: JobKind::WorkflowCallCancellation,
    }
}

fn archive_artifact(artifact_id: &str, byte_size: u64) -> ArtifactRef {
    let digest = format!("sha256:{}", "b".repeat(64));
    ArtifactRef {
        schema_version: 1,
        artifact_id: format!("art_{artifact_id}"),
        scope: ArtifactScope::new("acme", "orders").expect("artifact scope"),
        digest: digest.clone(),
        byte_size,
        content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
        format: SNAPSHOT_JSON_FORMAT.into(),
        schema_fingerprint: digest.clone(),
        partitions: ArtifactPartitions {
            count: 1,
            manifest_digest: digest,
        },
        producer: ArtifactProducer {
            workflow_id: "archive-test-workflow".into(),
            version: "1.0.0".into(),
            execution_id: "archive-test-execution".into(),
            node_id: "archive".into(),
            attempt: 1,
        },
        retention: ArtifactRetention {
            class: "archive".into(),
            expires_at: None,
        },
    }
}

fn archive_manifest(lease: &ArchiveLease) -> ArchiveManifest {
    let digest = format!("sha256:{}", "c".repeat(64));
    let chunk = archive_artifact("chunk", 128);
    let mut manifest = ArchiveManifest {
        format: ARCHIVE_MANIFEST_FORMAT.into(),
        version: ARCHIVE_MANIFEST_VERSION,
        archive_id: lease.archive_id.clone(),
        scope: lease.scope.clone(),
        execution: lease.execution.clone(),
        terminal_status: WorkflowStatus::Succeeded,
        definition_id: "archive-test-workflow".into(),
        definition_version: "1.0.0".into(),
        definition_digest: digest.clone(),
        redaction_version: None,
        journal_start: lease.first_sequence,
        journal_end: lease.last_sequence,
        schema_version: 1,
        engine_version: Version::new(1, 0, 0),
        engine_semantics: Version::new(1, 0, 0),
        created_at: lease.created_at,
        objects: vec![ArchiveObject {
            ordinal: 0,
            artifact: chunk,
            bytes: 128,
            sha256: digest,
            first_sequence: lease.first_sequence,
            last_sequence: lease.last_sequence,
        }],
        checksum: String::new(),
    };
    manifest.seal().expect("seal archive manifest");
    manifest
}

#[tokio::test]
async fn scope_policy_uses_cas_and_idempotent_receipts() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let store = PostgresArchiveStore::new(storage);
    let scope = ProductScope::new("acme", "orders", "prod").expect("scope");
    let policy = ScopeRetentionPolicy {
        scope: scope.clone(),
        base: RetentionPolicy {
            journal: Some(Duration::from_secs(3600)),
            ..RetentionPolicy::default()
        },
        archive_after: Some(Duration::from_secs(1800)),
        archive_keep: Some(Duration::from_secs(86_400)),
        receipts: None,
        index: None,
        artifacts: None,
    };
    let request = ArchivePolicyWrite {
        policy,
        expected_revision: None,
        command_id: "policy-create".into(),
    };

    // Act
    let created = store
        .write_scope_policy(request.clone(), Utc::now())
        .await
        .expect("create policy");
    let repeated = store
        .write_scope_policy(request, Utc::now())
        .await
        .expect("repeat policy command");
    let stale = store
        .write_scope_policy(
            ArchivePolicyWrite {
                policy: ScopeRetentionPolicy {
                    scope: scope.clone(),
                    base: RetentionPolicy::default(),
                    archive_after: None,
                    archive_keep: None,
                    receipts: None,
                    index: None,
                    artifacts: None,
                },
                expected_revision: Some(0),
                command_id: "policy-stale".into(),
            },
            Utc::now(),
        )
        .await;
    let current = store.scope_policy(&scope).await.expect("load policy");

    // Assert
    assert_eq!(created.revision, 1);
    assert_eq!(created.command_id, "policy-create");
    assert_eq!(created.policy.scope, scope);
    assert_eq!(repeated, created);
    assert!(matches!(stale, Err(PostgresArchiveError::RevisionConflict)));
    let current = current.expect("stored policy");
    assert_eq!(current.revision, 1);
    assert_eq!(current.policy.scope, scope);
}

#[tokio::test]
async fn archive_export_records_the_manifest_before_visibility_and_is_idempotent() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let store = PostgresArchiveStore::new(storage.clone());
    let scope = ProductScope::new("acme", "orders", "prod").expect("scope");
    let execution = ExecutionRef::new("archive-lifecycle", "run-1").expect("execution");
    seed_execution(&storage, &scope, &execution, "succeeded", &[0, 1]).await;
    // PostgreSQL keeps microseconds.
    let now = Utc::now().trunc_subsecs(6);
    store
        .write_scope_policy(
            ArchivePolicyWrite {
                policy: policy(scope.clone()),
                expected_revision: None,
                command_id: "lifecycle-policy-create".into(),
            },
            now,
        )
        .await
        .expect("create scope policy");

    // Act
    let first = store
        .claim_archive(claim_request(&scope, &execution, "exporter-a", 1, now))
        .await
        .expect("claim archive");
    let ArchiveClaim::Lease(first_lease) = first else {
        panic!("first claim must create a lease");
    };
    let busy = store
        .claim_archive(claim_request(
            &scope,
            &execution,
            "exporter-b",
            1,
            now + ChronoDuration::seconds(1),
        ))
        .await;
    store
        .release_archive_lease(&first_lease, now + ChronoDuration::seconds(1))
        .await
        .expect("release first lease");
    let reclaimed = store
        .claim_archive(claim_request(
            &scope,
            &execution,
            "exporter-b",
            1,
            now + ChronoDuration::seconds(2),
        ))
        .await
        .expect("reclaim released archive");
    let ArchiveClaim::Lease(reclaimed_lease) = reclaimed else {
        panic!("reclaimed claim must be a lease");
    };
    let updated_policy = store
        .write_scope_policy(
            ArchivePolicyWrite {
                policy: ScopeRetentionPolicy {
                    archive_keep: Some(Duration::from_secs(172_800)),
                    ..policy(scope.clone())
                },
                expected_revision: Some(1),
                command_id: "lifecycle-policy-update".into(),
            },
            now + ChronoDuration::seconds(3),
        )
        .await
        .expect("update scope policy");
    let stale_policy = store
        .record_archive(
            &reclaimed_lease,
            archive_manifest(&reclaimed_lease),
            archive_artifact("manifest-stale", 256),
            Some(Duration::from_secs(86_400)),
            now + ChronoDuration::seconds(4),
        )
        .await;
    let refreshed = store
        .claim_archive(claim_request(
            &scope,
            &execution,
            "exporter-b",
            updated_policy.revision,
            now + ChronoDuration::seconds(5),
        ))
        .await
        .expect("refresh lease for current policy");
    let ArchiveClaim::Lease(refreshed_lease) = refreshed else {
        panic!("refreshed claim must be a lease");
    };
    store
        .release_archive_lease(&reclaimed_lease, now + ChronoDuration::seconds(6))
        .await
        .expect("stale lease release is harmless");
    let manifest = archive_manifest(&refreshed_lease);
    let artifact = archive_artifact("manifest-final", 256);
    let archived = store
        .record_archive(
            &refreshed_lease,
            manifest.clone(),
            artifact.clone(),
            Some(Duration::from_secs(86_400)),
            now + ChronoDuration::seconds(7),
        )
        .await
        .expect("record verified archive");
    let archived_at = sqlx::query_scalar::<_, Option<chrono::DateTime<Utc>>>(
        "SELECT archived_at FROM flektor_execution_index
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read archive visibility marker");
    let duplicate = store
        .claim_archive(claim_request(
            &scope,
            &execution,
            "exporter-c",
            updated_policy.revision,
            now + ChronoDuration::seconds(8),
        ))
        .await
        .expect("read existing archive");

    // Assert
    assert!(matches!(busy, Err(PostgresArchiveError::LeaseBusy)));
    assert_eq!(first_lease.fence, 1);
    assert_eq!(reclaimed_lease.fence, 2);
    assert_eq!(refreshed_lease.fence, 3);
    assert!(matches!(
        stale_policy,
        Err(PostgresArchiveError::StalePolicy)
    ));
    assert_eq!(archived.archive_id, refreshed_lease.archive_id);
    assert_eq!(archived.manifest_digest, manifest.checksum);
    assert_eq!(archived.read_point, 1);
    assert_eq!(archived.manifest_artifact, artifact);
    assert_eq!(archived_at, Some(now + ChronoDuration::seconds(7)));
    let ArchiveClaim::Archived(duplicate) = duplicate else {
        panic!("repeated export must return the registered archive");
    };
    assert_eq!(duplicate.as_ref(), &archived);
}

#[tokio::test]
async fn job_outbox_obligations_block_archive_until_acknowledged() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let store = PostgresArchiveStore::new(storage.clone());
    let scope = ProductScope::new("acme", "orders", "prod").expect("scope");
    let execution = ExecutionRef::new("archive-job-outbox-obligation", "run-1").expect("execution");
    seed_execution(&storage, &scope, &execution, "succeeded", &[0]).await;
    let now = Utc::now();
    store
        .write_scope_policy(
            ArchivePolicyWrite {
                policy: policy(scope.clone()),
                expected_revision: None,
                command_id: "job-outbox-policy-create".into(),
            },
            now,
        )
        .await
        .expect("create archive policy");
    let claimed = store
        .claim_archive(claim_request(
            &scope,
            &execution,
            "job-outbox-exporter",
            1,
            now,
        ))
        .await
        .expect("claim archive");
    let ArchiveClaim::Lease(lease) = claimed else {
        panic!("new archive must create a lease");
    };
    let metadata = ExecutionContext {
        execution: execution.clone(),
        scope: scope.clone(),
        invocation_id: "archive-pending-job".into(),
        ..ExecutionContext::default()
    };
    let context = NodeContext::new().with_execution(&execution, "archive-pending-job", &metadata);
    let outbox = PostgresJobOutbox::new(storage.clone());
    let job_id = outbox
        .enqueue(
            &context,
            outbox_test_job(
                &execution,
                &scope,
                "archive-published-job",
                "archive-published-transition",
            ),
            Duration::ZERO,
        )
        .await
        .expect("enqueue real archive obligation");
    let leased = outbox
        .lease_pending("archive-relay", Duration::from_secs(5), 1)
        .await
        .expect("lease archive obligation");
    assert_eq!(leased.len(), 1);
    outbox
        .confirm_published(&job_id, &leased[0].lease_token, "flektor.jobs", 0, 1)
        .await
        .expect("record publication while leaving obligation unacknowledged");
    let leased_job_id = outbox
        .enqueue(
            &context,
            outbox_test_job(
                &execution,
                &scope,
                "archive-leased-job",
                "archive-leased-transition",
            ),
            Duration::ZERO,
        )
        .await
        .expect("enqueue leased archive obligation");
    let leased_jobs = outbox
        .lease_pending("archive-relay", Duration::from_secs(5), 1)
        .await
        .expect("lease second archive obligation");
    assert_eq!(leased_jobs.len(), 1);
    assert_eq!(leased_jobs[0].job_id, leased_job_id);
    let quarantined_job_id = outbox
        .enqueue(
            &context,
            outbox_test_job(
                &execution,
                &scope,
                "archive-quarantined-job",
                "archive-quarantined-transition",
            ),
            Duration::ZERO,
        )
        .await
        .expect("enqueue quarantined archive obligation");
    let quarantined_jobs = outbox
        .lease_pending("archive-relay", Duration::from_secs(5), 1)
        .await
        .expect("lease third archive obligation");
    assert_eq!(quarantined_jobs.len(), 1);
    assert_eq!(quarantined_jobs[0].job_id, quarantined_job_id);
    outbox
        .enqueue_retry_leased(
            &context,
            &quarantined_job_id,
            &quarantined_jobs[0].lease_token,
            &CoreError::StorageFailure(StorageFailureKind::Permanent),
            Duration::ZERO,
        )
        .await
        .expect("quarantine permanently failed archive obligation");
    let pending_job_id = outbox
        .enqueue(
            &context,
            outbox_test_job(
                &execution,
                &scope,
                "archive-pending-job",
                "archive-pending-transition",
            ),
            Duration::ZERO,
        )
        .await
        .expect("enqueue pending archive obligation");
    let manifest = archive_manifest(&lease);
    let artifact = archive_artifact("pending-job-manifest", 256);

    let blocked = store
        .record_archive(
            &lease,
            manifest.clone(),
            artifact.clone(),
            None,
            now + ChronoDuration::seconds(1),
        )
        .await;
    assert!(matches!(
        blocked,
        Err(PostgresArchiveError::Blocked(
            ArchiveBlockReason::PendingOutbox
        ))
    ));

    for job_id in [job_id, leased_job_id, quarantined_job_id, pending_job_id] {
        outbox
            .acknowledge(&job_id)
            .await
            .expect("acknowledge archive obligation");
    }
    let archived = store
        .record_archive(
            &lease,
            manifest,
            artifact,
            None,
            now + ChronoDuration::seconds(2),
        )
        .await
        .expect("acknowledged job no longer blocks archive");
    assert_eq!(archived.archive_id, lease.archive_id);
}

#[tokio::test]
async fn acknowledged_transition_jobs_allow_terminal_execution_purge() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("acme", "orders", "prod").expect("scope");
    let execution =
        ExecutionRef::new("purge-acknowledged-transition-jobs", "run-1").expect("execution");
    let mut context = NodeContext::new();
    context.execution.scope = scope.clone();
    context.execution.execution = execution.clone();
    let started = storage
        .start(
            &context,
            StartRequest::new(
                workflow_execution_view(&execution, scope.clone()),
                vec![outbox_test_job(
                    &execution,
                    &scope,
                    "purge-start-job",
                    "purge-start-transition",
                )],
            ),
        )
        .await
        .expect("start execution with a job");
    let mut running = started.view.clone();
    running.revision += 1;
    running.metadata.now = Some(Utc::now());
    let running_delta = TransitionDelta::from_transition(
        &started.view,
        &running,
        "purge-running-transition",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("build running transition");
    let committed = storage
        .commit_delta(
            &context,
            running_delta,
            Effects::with_jobs(vec![outbox_test_job(
                &execution,
                &scope,
                "purge-transition-job",
                "purge-running-transition",
            )]),
        )
        .await
        .expect("commit transition with a job");
    let legacy_rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_outbox
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count legacy execution outbox rows");
    assert_eq!(legacy_rows, 0);

    let mut terminal = committed.view.clone();
    terminal.revision += 1;
    terminal.status = WorkflowStatus::Succeeded;
    terminal.finished_at = Some(Utc::now());
    terminal.metadata.now = terminal.finished_at;
    let terminal_delta = TransitionDelta::from_transition(
        &committed.view,
        &terminal,
        "purge-terminal-transition",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("build terminal transition");
    storage
        .commit_delta(&context, terminal_delta, Effects::default())
        .await
        .expect("commit terminal transition");
    let retained_report = storage
        .purge_execution(&context, &execution, PurgeScope::Everything)
        .await
        .expect("retain terminal execution with pending jobs");
    assert!(retained_report.retains(RetainedObligation::PublishEventJobs));

    let outbox = PostgresJobOutbox::new(storage.clone());
    let leased = outbox
        .lease_pending("purge-test-relay", Duration::from_secs(30), 2)
        .await
        .expect("lease start and transition jobs");
    assert_eq!(leased.len(), 2);
    for job in leased {
        assert_eq!(job.job.execution, execution);
        outbox
            .acknowledge_leased(&job.job_id, &job.lease_token)
            .await
            .expect("acknowledge delivered job");
    }
    let pending_jobs: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count pending internal jobs");
    assert_eq!(pending_jobs, 0);

    let report = storage
        .purge_execution(&context, &execution, PurgeScope::Everything)
        .await
        .expect("purge delivered terminal execution");

    assert!(!report.already_absent);
    assert!(report.retained.is_empty());
    let execution_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check purged execution");
    assert!(!execution_exists);
}

#[tokio::test]
async fn concurrent_job_acknowledgement_and_purge_preserve_delivery_obligations() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("acme", "orders", "prod").expect("scope");
    let execution = ExecutionRef::new("purge-ack-race", "run-1").expect("execution");
    let mut context = NodeContext::new();
    context.execution.scope = scope.clone();
    context.execution.execution = execution.clone();
    let started = storage
        .start(
            &context,
            StartRequest::new(
                workflow_execution_view(&execution, scope.clone()),
                vec![outbox_test_job(
                    &execution,
                    &scope,
                    "purge-ack-race-job",
                    "purge-ack-race-start",
                )],
            ),
        )
        .await
        .expect("start execution with pending job");
    let mut terminal = started.view.clone();
    terminal.revision += 1;
    terminal.status = WorkflowStatus::Succeeded;
    terminal.finished_at = Some(Utc::now());
    terminal.metadata.now = terminal.finished_at;
    let delta = TransitionDelta::from_transition(
        &started.view,
        &terminal,
        "purge-ack-race-terminal",
        execution.clone(),
        None,
        None,
        None,
    )
    .expect("build terminal transition");
    storage
        .commit_delta(&context, delta, Effects::default())
        .await
        .expect("commit terminal transition");
    let outbox = PostgresJobOutbox::new(storage.clone());
    let leased = outbox
        .lease_pending("purge-ack-race-relay", Duration::from_secs(30), 1)
        .await
        .expect("lease final job");
    assert_eq!(leased.len(), 1);

    let (purge, acknowledgement) = tokio::join!(
        storage.purge_execution(&context, &execution, PurgeScope::Everything),
        outbox.acknowledge_leased(&leased[0].job_id, &leased[0].lease_token),
    );
    acknowledgement.expect("acknowledge final job");
    let report = purge.expect("purge races safely with final acknowledgement");
    if report.retains(RetainedObligation::PublishEventJobs) {
        assert_eq!(report.retained.len(), 1);
        let retained_execution: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_executions
             WHERE execution_id = $1 AND run_id = $2)",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(storage.pool())
        .await
        .expect("check retained execution");
        assert!(retained_execution);
        let retry = storage
            .purge_execution(&context, &execution, PurgeScope::Everything)
            .await
            .expect("retry purge after acknowledgement");
        assert!(retry.retained.is_empty());
    } else {
        assert!(report.retained.is_empty());
    }
    let execution_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check final execution state");
    assert!(!execution_exists);
}

#[tokio::test]
async fn execution_outbox_cleanup_migration_records_deleted_row_count() {
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("acme", "orders", "prod").expect("scope");
    let execution =
        ExecutionRef::new("execution-outbox-migration-cleanup", "run-1").expect("execution");
    seed_execution(&storage, &scope, &execution, "succeeded", &[]).await;
    let migration_0020_at: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT applied_at FROM flektor_schema_migrations WHERE version = 20")
            .fetch_one(storage.pool())
            .await
            .expect("read internal job outbox migration timestamp");
    let now = Utc::now();
    seed_pending_job_outbox(
        &storage,
        &scope,
        &execution,
        "cleanup-pending-job",
        "pending-job",
        now,
    )
    .await;
    for (transition_id, payload, created_at) in [
        ("acked-job", json!({"kind": "job"}), now),
        ("pending-job", json!({"kind": "job"}), now),
        (
            "pre-job-outbox-migration",
            json!({"kind": "job"}),
            migration_0020_at - ChronoDuration::seconds(1),
        ),
        (
            "runtime-event",
            json!({"kind": "runtimeEvent", "event": {}}),
            now,
        ),
        (
            "acked-release",
            json!({
                "kind": "flowControlRelease",
                "release": {"transitionId": "acked-release"}
            }),
            now,
        ),
        (
            "pending-release",
            json!({
                "kind": "flowControlRelease",
                "release": {"transitionId": "pending-release"}
            }),
            now,
        ),
    ] {
        sqlx::query(
            "INSERT INTO flektor_execution_outbox
             (execution_id, run_id, transition_id, item_index, payload, created_at)
             VALUES ($1, $2, $3, 0, $4, $5)",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(transition_id)
        .bind(Json(payload))
        .bind(created_at)
        .execute(storage.pool())
        .await
        .expect("seed legacy execution outbox row");
    }
    for (transition_id, acknowledged_at) in
        [("acked-release", Some(now)), ("pending-release", None)]
    {
        sqlx::query(
            "INSERT INTO flektor_flow_control_releases
             (execution_id, run_id, transition_id, created_at, acknowledged_at)
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(transition_id)
        .bind(now)
        .bind(acknowledged_at)
        .execute(storage.pool())
        .await
        .expect("seed flow-control release state");
    }
    let before: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_outbox
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count legacy rows before migration");
    assert_eq!(before, 6);
    sqlx::query("DELETE FROM flektor_schema_migrations WHERE version >= 50")
        .execute(storage.pool())
        .await
        .expect("simulate a schema before migration 50");

    let mut interrupted = storage
        .pool()
        .begin()
        .await
        .expect("begin migration attempt");
    let interrupted_id: i64 = sqlx::query_scalar("SELECT flektor_reconcile_execution_outbox(500)")
        .fetch_one(&mut *interrupted)
        .await
        .expect("run reconciliation before simulated interruption");
    interrupted
        .rollback()
        .await
        .expect("roll back interrupted migration");
    let after_interruption: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_outbox
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count rows after interrupted migration");
    let interrupted_log_rows: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_outbox_reconciliation_log
         WHERE reconciliation_id = $1",
    )
    .bind(interrupted_id)
    .fetch_one(storage.pool())
    .await
    .expect("check rolled-back reconciliation log");
    assert_eq!(after_interruption, before);
    assert_eq!(interrupted_log_rows, 0);

    let report = PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply execution outbox cleanup migration");
    let after: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_outbox
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count legacy rows after migration");
    let deleted_rows = before - after;
    let migration_reconciliation_id: i64 = sqlx::query_scalar(
        "SELECT MAX(reconciliation_id) FROM flektor_execution_outbox_reconciliation_log",
    )
    .fetch_one(storage.pool())
    .await
    .expect("read migration reconciliation id");
    let migration_log: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT row_kind, deleted_rows, kept_rows
         FROM flektor_execution_outbox_reconciliation_log
         WHERE reconciliation_id = $1 ORDER BY row_kind",
    )
    .bind(migration_reconciliation_id)
    .fetch_all(storage.pool())
    .await
    .expect("read per-kind migration counts");

    assert_eq!(report.previous_version, 49);
    assert_eq!(report.current_version, 52);
    assert_eq!(report.applied_versions, vec![50, 51, 52]);
    assert_eq!(deleted_rows, 2);
    assert_eq!(after, 4);
    assert_eq!(
        migration_log,
        vec![
            ("flow_control_release".into(), 1, 1),
            ("job_or_outbox_message".into(), 1, 2),
            ("runtime_event".into(), 0, 1),
        ]
    );
    eprintln!("Migration 50 deleted {deleted_rows} rows; per-kind counts: {migration_log:?}");

    sqlx::query(
        "INSERT INTO flektor_execution_outbox
         (execution_id, run_id, transition_id, item_index, payload, created_at)
         VALUES ($1, $2, 'rolling-upgrade-late-job', 0, '{\"kind\":\"job\"}'::jsonb, $3)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(Utc::now())
    .execute(storage.pool())
    .await
    .expect("simulate an old instance writing after migration 50");
    let maintenance_id: i64 = sqlx::query_scalar("SELECT flektor_reconcile_execution_outbox(500)")
        .fetch_one(storage.pool())
        .await
        .expect("run the repeatable reconciliation command");
    let after_maintenance: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_execution_outbox
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count rows after repeatable reconciliation");
    let maintenance_log: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT row_kind, deleted_rows, kept_rows
         FROM flektor_execution_outbox_reconciliation_log
         WHERE reconciliation_id = $1 ORDER BY row_kind",
    )
    .bind(maintenance_id)
    .fetch_all(storage.pool())
    .await
    .expect("read repeatable reconciliation counts");
    assert_eq!(after_maintenance, 4);
    assert_eq!(
        maintenance_log,
        vec![
            ("flow_control_release".into(), 0, 1),
            ("job_or_outbox_message".into(), 1, 2),
            ("runtime_event".into(), 0, 1),
        ]
    );
}

#[tokio::test]
async fn archive_claim_rejects_invalid_incomplete_stale_and_over_quota_requests() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let store = PostgresArchiveStore::new(storage.clone());
    let scope = ProductScope::new("acme", "orders", "prod").expect("scope");
    let running = ExecutionRef::new("archive-running", "run-1").expect("running execution");
    let missing_journal = ExecutionRef::new("archive-no-journal", "run-1").expect("execution");
    let first = ExecutionRef::new("archive-quota-first", "run-1").expect("execution");
    let second = ExecutionRef::new("archive-quota-second", "run-1").expect("execution");
    seed_execution(&storage, &scope, &running, "running", &[0]).await;
    seed_execution(&storage, &scope, &missing_journal, "succeeded", &[]).await;
    seed_execution(&storage, &scope, &first, "succeeded", &[0]).await;
    seed_execution(&storage, &scope, &second, "succeeded", &[0]).await;
    let now = Utc::now();
    store
        .write_scope_policy(
            ArchivePolicyWrite {
                policy: policy(scope.clone()),
                expected_revision: None,
                command_id: "claim-policy-create".into(),
            },
            now,
        )
        .await
        .expect("create policy");

    // Act
    let missing = store
        .claim_archive(claim_request(
            &scope,
            &ExecutionRef::new("archive-absent", "run-1").expect("execution"),
            "exporter",
            1,
            now,
        ))
        .await;
    let nonterminal = store
        .claim_archive(claim_request(&scope, &running, "exporter", 1, now))
        .await;
    let incomplete = store
        .claim_archive(claim_request(&scope, &missing_journal, "exporter", 1, now))
        .await;
    let stale_policy = store
        .claim_archive(claim_request(&scope, &first, "exporter", 0, now))
        .await;
    let invalid_owner = store
        .claim_archive(claim_request(&scope, &first, "  ", 1, now))
        .await;
    let mut zero_lease = claim_request(&scope, &first, "exporter", 1, now);
    zero_lease.lease_duration = Duration::ZERO;
    let invalid_lease = store.claim_archive(zero_lease).await;
    let mut long_lease = claim_request(&scope, &first, "exporter", 1, now);
    long_lease.lease_duration = Duration::from_secs(301);
    let excessive_lease = store.claim_archive(long_lease).await;
    let mut zero_concurrency = claim_request(&scope, &first, "exporter", 1, now);
    zero_concurrency.max_concurrent_per_scope = 0;
    let invalid_concurrency = store.claim_archive(zero_concurrency).await;
    let mut zero_rate = claim_request(&scope, &first, "exporter", 1, now);
    zero_rate.max_exports_per_minute = 0;
    let invalid_rate = store.claim_archive(zero_rate).await;
    let claimed = store
        .claim_archive(ArchiveClaimRequest {
            max_concurrent_per_scope: 1,
            ..claim_request(&scope, &first, "exporter", 1, now)
        })
        .await
        .expect("claim first quota slot");
    let ArchiveClaim::Lease(lease) = claimed else {
        panic!("quota claim must create a lease");
    };
    let concurrent_quota = store
        .claim_archive(ArchiveClaimRequest {
            max_concurrent_per_scope: 1,
            ..claim_request(
                &scope,
                &second,
                "exporter",
                1,
                now + ChronoDuration::seconds(1),
            )
        })
        .await;
    store
        .release_archive_lease(&lease, now + ChronoDuration::seconds(2))
        .await
        .expect("release quota lease");
    let rate_quota = store
        .claim_archive(ArchiveClaimRequest {
            max_exports_per_minute: 1,
            ..claim_request(
                &scope,
                &second,
                "exporter",
                1,
                now + ChronoDuration::seconds(3),
            )
        })
        .await;

    // Assert
    assert!(matches!(
        missing,
        Err(PostgresArchiveError::Blocked(
            ArchiveBlockReason::ExecutionNotFound
        ))
    ));
    assert!(matches!(
        nonterminal,
        Err(PostgresArchiveError::Blocked(
            ArchiveBlockReason::ExecutionNotTerminal
        ))
    ));
    assert!(matches!(
        incomplete,
        Err(PostgresArchiveError::Blocked(
            ArchiveBlockReason::IncompleteJournal
        ))
    ));
    assert!(matches!(
        stale_policy,
        Err(PostgresArchiveError::StalePolicy)
    ));
    assert!(matches!(
        invalid_owner,
        Err(PostgresArchiveError::InvalidRequest)
    ));
    assert!(matches!(
        invalid_lease,
        Err(PostgresArchiveError::InvalidRequest)
    ));
    assert!(matches!(
        excessive_lease,
        Err(PostgresArchiveError::InvalidRequest)
    ));
    assert!(matches!(
        invalid_concurrency,
        Err(PostgresArchiveError::InvalidRequest)
    ));
    assert!(matches!(
        invalid_rate,
        Err(PostgresArchiveError::InvalidRequest)
    ));
    assert!(matches!(
        concurrent_quota,
        Err(PostgresArchiveError::QuotaExceeded)
    ));
    assert!(matches!(
        rate_quota,
        Err(PostgresArchiveError::QuotaExceeded)
    ));
}

#[tokio::test]
async fn archived_purge_is_blocked_without_mutation_then_removes_only_active_history() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let store = PostgresArchiveStore::new(storage.clone());
    let scope = ProductScope::new("acme", "orders", "prod").expect("scope");
    let execution = ExecutionRef::new("archive-purge-lifecycle", "run-1").expect("execution");
    seed_execution(&storage, &scope, &execution, "succeeded", &[0, 1]).await;
    let mut journal_context = NodeContext::new();
    journal_context.execution = ExecutionContext {
        scope: scope.clone(),
        execution: execution.clone(),
        ..ExecutionContext::default()
    };
    let journal_claim = storage
        .claim_external_execution(
            &journal_context,
            ExternalExecutionJournalRequest {
                connector: "docker".into(),
                invocation_id: "archive-purge-invocation".into(),
                fingerprint: format!("sha256:{}", "9".repeat(64)),
            },
        )
        .await
        .expect("claim archived external execution");
    let ExternalExecutionJournalClaimOutcome::Claimed { claim } = journal_claim else {
        panic!("new archived execution must acquire an external claim");
    };
    storage
        .complete_external_execution(&journal_context, &claim, b"archived provider receipt")
        .await
        .expect("persist archived external receipt");
    let external_receipts_before_archive: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_external_execution_journal
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("count external receipts before archive");
    assert_eq!(external_receipts_before_archive, 1);
    let now = Utc::now();
    store
        .write_scope_policy(
            ArchivePolicyWrite {
                policy: policy(scope.clone()),
                expected_revision: None,
                command_id: "purge-policy-create".into(),
            },
            now,
        )
        .await
        .expect("create policy");
    let claimed = store
        .claim_archive(claim_request(&scope, &execution, "purge-exporter", 1, now))
        .await
        .expect("claim archive");
    let ArchiveClaim::Lease(lease) = claimed else {
        panic!("archive claim must create a lease");
    };
    let manifest = archive_manifest(&lease);
    let manifest_digest = manifest.checksum.clone();
    store
        .record_archive(
            &lease,
            manifest,
            archive_artifact("purge-manifest", 256),
            None,
            now,
        )
        .await
        .expect("record verified archive");
    let job_context = NodeContext::new().with_execution(
        &execution,
        "pending-purge-job",
        &journal_context.execution,
    );
    let job_outbox = PostgresJobOutbox::new(storage.clone());
    let pending_job_id = job_outbox
        .enqueue(
            &job_context,
            outbox_test_job(
                &execution,
                &scope,
                "pending-purge-job",
                "pending-purge-transition",
            ),
            Duration::ZERO,
        )
        .await
        .expect("enqueue pending job obligation");
    let request = ArchivePurgeRequest {
        scope: scope.clone(),
        execution: execution.clone(),
        command_id: "archive-purge-1".into(),
        manifest_digest,
        verified_at: now,
        verified_within: Duration::from_secs(3600),
        now: now + ChronoDuration::seconds(1),
    };

    // Act
    let blockers = store
        .purge_blockers(&scope, &execution, request.now)
        .await
        .expect("inspect blockers");
    let blocked = store
        .purge_archived(request.clone())
        .await
        .expect("check blocked purge");
    let active_while_blocked: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check active execution");
    let receipt_after_blocked_purge: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_external_execution_journal
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check receipt after blocked archive purge");
    job_outbox
        .acknowledge(&pending_job_id)
        .await
        .expect("acknowledge pending job outbox row");
    sqlx::query(
        "CREATE FUNCTION flektor_fail_archive_purge_delete() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'injected archive purge delete failure';
         END;
         $$",
    )
    .execute(storage.pool())
    .await
    .expect("create archive purge fault");
    sqlx::query(
        "CREATE TRIGGER flektor_fail_archive_purge_delete
         BEFORE DELETE ON flektor_executions
         FOR EACH ROW WHEN (OLD.execution_id = 'archive-purge-lifecycle')
         EXECUTE FUNCTION flektor_fail_archive_purge_delete()",
    )
    .execute(storage.pool())
    .await
    .expect("install archive purge fault");
    let interrupted = store
        .purge_archived(ArchivePurgeRequest {
            command_id: "archive-purge-cut-1".into(),
            ..request.clone()
        })
        .await;
    let state_after_interrupted_purge: String = sqlx::query_scalar(
        "SELECT state FROM flektor_archives WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read archive state after interrupted purge");
    let active_after_interrupted_purge: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check active execution after interrupted purge");
    let receipt_after_interrupted_purge: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_external_execution_journal
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check receipt after rolled-back archive purge");
    sqlx::query("DROP TRIGGER flektor_fail_archive_purge_delete ON flektor_executions")
        .execute(storage.pool())
        .await
        .expect("remove archive purge fault");
    sqlx::query("DROP FUNCTION flektor_fail_archive_purge_delete()")
        .execute(storage.pool())
        .await
        .expect("drop archive purge fault");
    let purged = store
        .purge_archived(request.clone())
        .await
        .expect("purge verified archive");
    let retry = ports::ArchivePurgeRequest {
        verified_at: request.verified_at + chrono::Duration::seconds(1),
        now: request.now + chrono::Duration::seconds(1),
        ..request
    };
    let duplicate = store
        .purge_archived(retry)
        .await
        .expect("repeat purge command");
    let active_after_purge: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check purged execution");
    let archive = sqlx::query(
        "SELECT state, manifest_json, manifest_artifact_json
         FROM flektor_archives WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("read retained archive");

    // Assert
    assert_eq!(blockers, vec![PurgeBlocker::OutboxUnconfirmed]);
    assert!(matches!(
        blocked,
        Err(blockers) if blockers == vec![PurgeBlocker::OutboxUnconfirmed]
    ));
    assert!(active_while_blocked);
    assert_eq!(receipt_after_blocked_purge, 1);
    assert!(matches!(interrupted, Err(ArchiveStoreError::Storage)));
    assert_eq!(receipt_after_interrupted_purge, 1);
    assert_eq!(state_after_interrupted_purge, "archived");
    assert!(active_after_interrupted_purge);
    let receipt = purged.expect("purge receipt");
    assert_eq!(receipt.command_id, "archive-purge-1");
    assert!(!receipt.duplicate);
    assert!(duplicate.expect("duplicate receipt").duplicate);
    assert!(!active_after_purge);
    let receipts_after_purge: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_external_execution_journal
         WHERE execution_id = $1 AND run_id = $2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("check external receipts after archive purge");
    assert_eq!(receipts_after_purge, 0);
    assert_eq!(
        archive.try_get::<String, _>("state").expect("state"),
        "purged"
    );
    assert!(
        archive
            .try_get::<Json<serde_json::Value>, _>("manifest_json")
            .is_ok()
    );
    assert!(
        archive
            .try_get::<Json<serde_json::Value>, _>("manifest_artifact_json")
            .is_ok()
    );
}

#[tokio::test]
async fn archive_claim_blocks_pending_obligations_but_ignores_other_execution_activations() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let store = PostgresArchiveStore::new(storage.clone());
    let scope = ProductScope::new("acme", "orders", "prod").expect("scope");
    let cases = [
        ("outbox", ArchiveBlockReason::PendingOutbox),
        ("receipt", ArchiveBlockReason::PendingControlReceipt),
        ("activation", ArchiveBlockReason::PendingActivation),
        ("release", ArchiveBlockReason::PendingFlowControlRelease),
        ("node-claim", ArchiveBlockReason::ActiveNodeClaim),
        ("legacy-activation", ArchiveBlockReason::PendingActivation),
    ];
    let executions: Vec<_> = cases
        .iter()
        .map(|(name, _)| ExecutionRef::new(format!("archive-obligation-{name}"), "run-1"))
        .collect::<Result<_, _>>()
        .expect("execution refs");
    let unrelated = ExecutionRef::new("archive-unrelated-activation", "run-1").expect("execution");
    for execution in executions.iter().chain(IterOnce(&unrelated)) {
        seed_execution(&storage, &scope, execution, "succeeded", &[0]).await;
    }
    let now = Utc::now();
    store
        .write_scope_policy(
            ArchivePolicyWrite {
                policy: policy(scope.clone()),
                expected_revision: None,
                command_id: "obligation-policy-create".into(),
            },
            now,
        )
        .await
        .expect("create policy");
    sqlx::query(
        "INSERT INTO flektor_durable_activations
         (activation_id, idempotency_key, intent_digest, queue, state, fence,
          delivery_attempt, updated_at, record_json)
         VALUES ('unrelated-activation', 'unrelated-key', 'digest', 'default', 'pending',
                 0, 0, $1, $2)",
    )
    .bind(now)
    .bind(Json(
        json!({"intent": {"correlationId": "different-execution"}}),
    ))
    .execute(storage.pool())
    .await
    .expect("seed unrelated pending activation");

    // Act
    let unrelated_claim = store
        .claim_archive(claim_request(&scope, &unrelated, "exporter", 1, now))
        .await
        .expect("unrelated activation must not block this execution");
    let ArchiveClaim::Lease(unrelated_lease) = unrelated_claim else {
        panic!("unrelated execution must be claimable");
    };
    store
        .release_archive_lease(&unrelated_lease, now)
        .await
        .expect("release unrelated activation claim");
    for (index, ((name, _), execution)) in cases.iter().zip(executions.iter()).enumerate() {
        if *name == "legacy-activation" {
            continue;
        }
        match *name {
            "outbox" => {
                seed_pending_job_outbox(
                    &storage,
                    &scope,
                    execution,
                    &format!("pending-job-{index}"),
                    "pending-publish",
                    now,
                )
                .await;
            }
            "receipt" => {
                sqlx::query(
                    "INSERT INTO flektor_scoped_control_receipts
                     (organization_id, project_id, environment, execution_id, run_id,
                      command_id, fingerprint, owner_id, fence, expires_at)
                     VALUES ($1, $2, $3, $4, $5, $6, 'fingerprint', 'owner', 1, $7)",
                )
                .bind(&scope.organization_id)
                .bind(&scope.project_id)
                .bind(&scope.environment)
                .bind(execution.execution_id.as_str())
                .bind(execution.run_id.as_str())
                .bind(format!("pending-receipt-{index}"))
                .bind(now + ChronoDuration::seconds(30))
                .execute(storage.pool())
                .await
                .expect("seed pending control receipt");
            }
            "activation" => {
                sqlx::query(
                    "INSERT INTO flektor_durable_activations
                     (activation_id, idempotency_key, intent_digest, queue, state, fence,
                      delivery_attempt, updated_at, record_json)
                     VALUES ($1, $2, 'digest', 'default', 'pending', 0, 0, $3, $4)",
                )
                .bind(format!("activation-{index}"))
                .bind(format!("activation-key-{index}"))
                .bind(now)
                .bind(Json(
                    json!({"intent": {"correlationId": execution.execution_id}}),
                ))
                .execute(storage.pool())
                .await
                .expect("seed pending activation");
            }
            "release" => {
                sqlx::query(
                    "INSERT INTO flektor_flow_control_releases
                     (execution_id, run_id, transition_id, created_at)
                     VALUES ($1, $2, 'pending-release', $3)",
                )
                .bind(execution.execution_id.as_str())
                .bind(execution.run_id.as_str())
                .bind(now)
                .execute(storage.pool())
                .await
                .expect("seed pending flow-control release");
            }
            "node-claim" => {
                sqlx::query(
                    "INSERT INTO flektor_node_claims
                     (execution_id, run_id, invocation_id, node, generation, owner_id,
                      fencing_token, expires_at)
                     VALUES ($1, $2, 'invocation', 'node', 1, 'owner', 1, $3)",
                )
                .bind(execution.execution_id.as_str())
                .bind(execution.run_id.as_str())
                .bind(now + ChronoDuration::seconds(30))
                .execute(storage.pool())
                .await
                .expect("seed active node claim");
            }
            _ => unreachable!(),
        }
    }
    let blocked: Vec<_> = cases
        .iter()
        .zip(executions.iter())
        .filter(|((name, _), _)| *name != "legacy-activation")
        .map(|(_, execution)| claim_request(&scope, execution, "exporter", 1, now))
        .collect();
    let mut outcomes = Vec::with_capacity(blocked.len());
    for request in blocked {
        outcomes.push(store.claim_archive(request).await);
    }
    let legacy_index = cases
        .iter()
        .position(|(name, _)| *name == "legacy-activation")
        .expect("legacy activation case");
    sqlx::query(
        "INSERT INTO flektor_durable_activations
         (activation_id, idempotency_key, intent_digest, queue, state, fence,
          delivery_attempt, updated_at, record_json)
         VALUES ('legacy-activation', 'legacy-activation-key', 'digest', 'default',
                 'pending', 0, 0, $1, $2)",
    )
    .bind(now)
    .bind(Json(json!({"intent": {"workflowId": "legacy"}})))
    .execute(storage.pool())
    .await
    .expect("seed unlinked legacy activation");
    outcomes.push(
        store
            .claim_archive(claim_request(
                &scope,
                &executions[legacy_index],
                "exporter",
                1,
                now,
            ))
            .await,
    );

    // Assert
    for ((name, reason), outcome) in cases.iter().zip(outcomes) {
        assert!(
            matches!(
                outcome,
                Err(PostgresArchiveError::Blocked(found)) if found == *reason
            ),
            "{name}: expected {reason:?}, received {outcome:?}"
        );
    }
}

#[tokio::test]
async fn archive_registration_rejects_manifest_mismatches_and_stale_fences() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let store = PostgresArchiveStore::new(storage.clone());
    let scope = ProductScope::new("acme", "orders", "prod").expect("scope");
    let execution = ExecutionRef::new("archive-invalid-registration", "run-1").expect("execution");
    seed_execution(&storage, &scope, &execution, "succeeded", &[0, 1]).await;
    let now = Utc::now();
    store
        .write_scope_policy(
            ArchivePolicyWrite {
                policy: policy(scope.clone()),
                expected_revision: None,
                command_id: "registration-policy-create".into(),
            },
            now,
        )
        .await
        .expect("create policy");
    let claim = store
        .claim_archive(claim_request(&scope, &execution, "exporter", 1, now))
        .await
        .expect("claim archive");
    let ArchiveClaim::Lease(lease) = claim else {
        panic!("new archive claim must be a lease");
    };
    let artifact = archive_artifact("registration", 256);

    // Act
    let mut wrong_id = archive_manifest(&lease);
    wrong_id.archive_id.push_str("-different");
    wrong_id.seal().expect("seal mismatched id manifest");
    let wrong_id_result = store
        .record_archive(
            &lease,
            wrong_id,
            artifact.clone(),
            None,
            now + ChronoDuration::seconds(1),
        )
        .await;
    let invalid_artifact = store
        .record_archive(
            &lease,
            archive_manifest(&lease),
            archive_artifact("zero-size", 0),
            None,
            now + ChronoDuration::seconds(1),
        )
        .await;
    let mut wrong_range = archive_manifest(&lease);
    wrong_range.journal_end += 1;
    wrong_range.objects[0].last_sequence += 1;
    wrong_range.seal().expect("seal mismatched range manifest");
    let wrong_range_result = store
        .record_archive(
            &lease,
            wrong_range,
            artifact.clone(),
            None,
            now + ChronoDuration::seconds(1),
        )
        .await;
    let overflow_retention = store
        .record_archive(
            &lease,
            archive_manifest(&lease),
            artifact.clone(),
            Some(Duration::MAX),
            now + ChronoDuration::seconds(1),
        )
        .await;
    let mut stale_lease = lease.clone();
    stale_lease.fence += 1;
    let stale_fence = store
        .record_archive(
            &stale_lease,
            archive_manifest(&stale_lease),
            artifact,
            None,
            now + ChronoDuration::seconds(1),
        )
        .await;

    // Assert
    assert!(matches!(
        wrong_id_result,
        Err(PostgresArchiveError::InvalidRequest)
    ));
    assert!(matches!(
        invalid_artifact,
        Err(PostgresArchiveError::InvalidRequest)
    ));
    assert!(matches!(
        wrong_range_result,
        Err(PostgresArchiveError::InvalidRequest)
    ));
    assert!(matches!(
        overflow_retention,
        Err(PostgresArchiveError::InvalidRequest)
    ));
    assert!(matches!(stale_fence, Err(PostgresArchiveError::StaleLease)));
}

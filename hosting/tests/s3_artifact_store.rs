#![cfg(feature = "testing")]
#![expect(
    clippy::expect_used,
    reason = "Integration fixtures use expect messages to identify setup and operation failures."
)]

use std::env::var as EnvVar;
use std::{
    collections::BTreeSet,
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use flektor_contracts::domain::error::FlektorError;
use flektor_contracts::domain::{
    context::{
        Clock, DefinitionHash, ExecutionRef, NodeContext, Principal, PrincipalKind, ProductScope,
        ProfileScope, ProfileSelector, RuntimeProfileBinding, RuntimeProfileRef,
    },
    error::CoreError,
    state::{AssetRef, ExecutionView, RetentionPolicy},
    utils::{CanonicalJson, Component, EVENT_SCHEMA_VERSION},
    workflow::WorkflowStatus,
};
use flektor_contracts::ports::ExecutionJournalStore;
use flektor_contracts::ports::{
    ARTIFACT_SCHEMA_VERSION, ArtifactAvailability, ArtifactManifest, ArtifactOwner,
    ArtifactPartition, ArtifactProducer, ArtifactRetention, ArtifactScope, ArtifactStorePort,
    ArtifactWriteMetadata, AssetResolverPort, AuditAppendContext, AuditDurability, AuditError,
    AuditEventInput, AuditEventPage, AuditQuery, AuditReceipt, AuditStorePort,
    AuthorizationDecision, AuthorizationPort, AuthorizationRequest, BLOB_SCHEMA_VERSION, BlobInput,
    BlobRef, BlobStorePort, ConfigProvider, ExecutionEvent, ExecutionVisibilityQueryPort,
    PARQUET_CONTENT_TYPE, PARQUET_FORMAT, ProfileResolution, ResolvedAsset, RuntimeProfilePort,
    SchemaRef, SchemaResolverPort, SnapshotFilter, SnapshotRepositoryPort, SnapshotSelection,
    VisibilityFilter, VisibilityOrder, VisibilityQuery,
};
use flektor_contracts::telemetry::names::S3_UPLOAD_OBLIGATIONS_PENDING;
use flektor_core::application::archive::{ArchiveExportError, ArchiveOptions};
use flektor_host::objects_s3::{
    BlobUploadRelay, PostgresAssetRegistry, PostgresCatalogStore, PostgresConfigProvider,
    PostgresRuntimeProfileStore, PostgresSchemaRegistry, S3ArtifactCleanupRelay, S3ArtifactStore,
    S3BlobStore, S3Client, S3CredentialHandles, S3Options, S3ServerSideEncryption, S3SnapshotStore,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresBlobReferenceRegistry, PostgresModule, PostgresOptions, PostgresStorage,
    PostgresTls, PostgresVisibilityIndexer, PostgresVisibilityQuery, TlsMode, VisibilityCursorKeys,
    VisibilityOptions,
};
use flektor_host::{S3ArchiveExporter, S3SnapshotArtifactStore};
use flektor_hosting_testkit::FixturePort;
use flektor_hosting_testkit::{FixtureS3Server, S3FixtureCredentials};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_runtime::adapters::snapshot::{
    SnapshotRepository, SnapshotSource, SnapshotSourceRecord,
};
use futures::StreamExt;
use metrics::{
    Counter, Gauge, GaugeFn, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
    with_local_recorder,
};
use sqlx::{query, types::Json};
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};
use tokio::runtime::Builder;
use url::Url;

struct TestSecretResolver(String);

struct FixedClock(DateTime<Utc>);

#[derive(Default)]
struct PendingBlobUploadGaugeRecorder(Arc<Mutex<Vec<f64>>>);

struct PendingBlobUploadGauge(Arc<Mutex<Vec<f64>>>);

struct AllowArchiveAuthorization;

struct TestArchiveAudit;

#[async_trait::async_trait]
impl AuditStorePort for TestArchiveAudit {
    fn durability(&self) -> AuditDurability {
        AuditDurability::Durable
    }

    async fn append(
        &self,
        _context: AuditAppendContext,
        _input: AuditEventInput,
    ) -> Result<AuditReceipt, AuditError> {
        Ok(AuditReceipt {
            event_id: "archive-audit-test".into(),
            sequence: 1,
        })
    }

    async fn query(
        &self,
        _tenant_id: &str,
        _query: AuditQuery,
    ) -> Result<AuditEventPage, AuditError> {
        Ok(AuditEventPage {
            events: Vec::new(),
            next_cursor: None,
        })
    }
}

struct FixtureSnapshotSource {
    view: ExecutionView,
}

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

impl GaugeFn for PendingBlobUploadGauge {
    fn increment(&self, value: f64) {
        let mut samples = self.0.lock().expect("pending gauge samples");
        let current = samples.last().copied().unwrap_or_default();
        samples.push(current + value);
    }

    fn decrement(&self, value: f64) {
        let mut samples = self.0.lock().expect("pending gauge samples");
        let current = samples.last().copied().unwrap_or_default();
        samples.push(current - value);
    }

    fn set(&self, value: f64) {
        self.0.lock().expect("pending gauge samples").push(value);
    }
}

impl Recorder for PendingBlobUploadGaugeRecorder {
    fn describe_counter(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_gauge(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_histogram(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn register_counter(&self, _key: &Key, _metadata: &Metadata<'_>) -> Counter {
        Counter::noop()
    }

    fn register_gauge(&self, key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        if key.name() == S3_UPLOAD_OBLIGATIONS_PENDING {
            Gauge::from_arc(Arc::new(PendingBlobUploadGauge(Arc::clone(&self.0))))
        } else {
            Gauge::noop()
        }
    }

    fn register_histogram(&self, _key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

impl PendingBlobUploadGaugeRecorder {
    fn samples(&self) -> Vec<f64> {
        self.0.lock().expect("pending gauge samples").clone()
    }
}

#[async_trait::async_trait]
impl AuthorizationPort for AllowArchiveAuthorization {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        Ok(AuthorizationDecision::Allow {
            decision_id: request.correlation_id,
            policy_revision: "archive-test-policy".into(),
            granting_permission: request.permission,
        })
    }
}

#[async_trait::async_trait]
impl SnapshotSource for FixtureSnapshotSource {
    async fn load(
        &self,
        _context: &NodeContext,
        _execution: &ExecutionRef,
    ) -> Result<Option<SnapshotSourceRecord>, CoreError> {
        Ok(Some(SnapshotSourceRecord {
            view: self.view.clone(),
            last_event_sequence: Some(4),
        }))
    }
}

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "postgres/test-dsn" => Ok(self.0.as_bytes().to_vec()),
            "fixture/access" => Ok(b"fixture-access".to_vec()),
            "fixture/secret" => Ok(b"fixture-secret".to_vec()),
            _ => Err(OperatorError::new(
                "secret.not_found",
                "unknown test secret handle",
            )),
        }
    }
}

async fn start_storage() -> Option<(ContainerAsync<Postgres>, PostgresStorage)> {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP S3 artifact integration: set FLEKTOR_TEST_SERVICES=1 to run services");
        return None;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP S3 artifact integration: Docker is unavailable");
        return None;
    }
    let container = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL test container");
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
                .with(PostgresModule::Retention)
                .with(PostgresModule::Artifacts)
                .with(PostgresModule::Visibility),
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
        .expect("connect PostgreSQL test storage");
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL schema");
    Some((container, storage))
}

async fn start_store(storage: PostgresStorage) -> (FixtureS3Server, S3Client, S3ArtifactStore) {
    let fixture = FixtureS3Server::start(
        S3FixtureCredentials::new("fixture-access", "fixture-secret").expect("fixture credentials"),
    )
    .await
    .expect("start S3 fixture");
    let mut options = S3Options::new(
        Url::parse(&fixture.endpoint()).expect("fixture endpoint"),
        "us-east-1",
        "flektor-test",
    );
    options.prefix = "test".into();
    options.max_retries = 0;
    options.part_size = 5 * 1024 * 1024;
    let resolver = Arc::new(TestSecretResolver(String::new()));
    let client = S3Client::new(
        options,
        S3CredentialHandles {
            access_key: "fixture/access".into(),
            secret_key: "fixture/secret".into(),
        },
        resolver,
    )
    .expect("S3 client");
    (
        fixture,
        client.clone(),
        S3ArtifactStore::new(client, storage).expect("selected schema module"),
    )
}

async fn start_archive_store(storage: PostgresStorage) -> (FixtureS3Server, S3ArtifactStore) {
    let fixture = FixtureS3Server::start(
        S3FixtureCredentials::new("fixture-access", "fixture-secret").expect("fixture credentials"),
    )
    .await
    .expect("start S3 fixture");
    let options = S3Options::new(
        Url::parse(&fixture.endpoint()).expect("fixture endpoint"),
        "us-east-1",
        "flektor-test",
    )
    .with_server_side_encryption(S3ServerSideEncryption::Aes256);
    let resolver = Arc::new(TestSecretResolver(String::new()));
    let client = S3Client::new(
        options,
        S3CredentialHandles {
            access_key: "fixture/access".into(),
            secret_key: "fixture/secret".into(),
        },
        resolver,
    )
    .expect("S3 archive client");
    (
        fixture,
        S3ArtifactStore::new(client, storage).expect("selected schema module"),
    )
}

fn write_metadata(idempotency_key: &str) -> ArtifactWriteMetadata {
    ArtifactWriteMetadata {
        scope: ArtifactScope::new("acme", "analytics").expect("artifact scope"),
        content_type: PARQUET_CONTENT_TYPE.into(),
        format: PARQUET_FORMAT.into(),
        schema_fingerprint: ArtifactScope::content_hash(b"schema"),
        producer: ArtifactProducer {
            workflow_id: "orders".into(),
            version: "1.0.0".into(),
            execution_id: "execution".into(),
            node_id: "export".into(),
            attempt: 1,
        },
        retention: ArtifactRetention {
            class: "standard".into(),
            expires_at: None,
        },
        idempotency_key: idempotency_key.into(),
        max_bytes: 1_024,
        max_parts: 4,
    }
}

fn manifest(bytes: &[u8]) -> ArtifactManifest {
    ArtifactManifest {
        schema_version: ARTIFACT_SCHEMA_VERSION,
        content_type: PARQUET_CONTENT_TYPE.into(),
        format: PARQUET_FORMAT.into(),
        schema_fingerprint: ArtifactScope::content_hash(b"schema"),
        partitions: vec![ArtifactPartition {
            digest: ArtifactScope::content_hash(bytes),
            byte_size: bytes.len() as u64,
            format: PARQUET_FORMAT.into(),
            statistics: Default::default(),
        }],
    }
}

fn snapshot_view() -> ExecutionView {
    serde_json::from_str(include_str!("../resources/fixtures/snapshot-view.json"))
        .expect("snapshot execution view")
}

fn archive_context(
    scope: &ProductScope,
    execution: &ExecutionRef,
    now: DateTime<Utc>,
) -> NodeContext {
    let mut context = NodeContext::new();
    context.clock = Arc::new(FixedClock(now));
    context.execution.execution = execution.clone();
    context.execution.scope = scope.clone();
    context.execution.workflow_id = "snapshot-test".into();
    context.execution.version = "1.0.0".into();
    context.execution.invocation_id = "archive-integration".into();
    context.execution.principal = Principal {
        subject: "archive-operator".into(),
        kind: PrincipalKind::User,
        on_behalf_of: None,
    };
    context
}

async fn seed_archive_execution(
    storage: &PostgresStorage,
    scope: &ProductScope,
    execution: &ExecutionRef,
    now: DateTime<Utc>,
) {
    let mut view = snapshot_view();
    view.execution = execution.clone();
    view.status = WorkflowStatus::Succeeded;
    view.revision = 2;
    view.definition_hash =
        DefinitionHash::new(format!("sha256:{}", "a".repeat(64))).expect("archive definition hash");
    view.started_at = Some(now - chrono::Duration::seconds(1));
    view.finished_at = Some(now);
    view.metadata.execution = execution.clone();
    view.metadata.scope = scope.clone();
    view.metadata.workflow_id = "snapshot-test".into();
    view.metadata.version = "1.0.0".into();
    view.metadata.namespace = scope.project_id.clone();
    view.metadata.environment = scope.environment.clone();
    let view_json = serde_json::to_value(&view).expect("serialize archive execution view");
    let definition_json =
        serde_json::to_value(view.definition.as_ref()).expect("serialize archive definition");
    let definition_digest = format!("sha256:{}", "a".repeat(64));
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, started_at, finished_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind("snapshot-test")
    .bind("succeeded")
    .bind(view.revision)
    .bind(Json(view_json))
    .bind(Json(definition_json))
    .bind(view.started_at)
    .bind(view.finished_at)
    .bind(now)
    .execute(storage.pool())
    .await
    .expect("seed archive execution");
    sqlx::query(
        "INSERT INTO flektor_execution_index
         (organization_id, project_id, environment, execution_id, run_id, workflow_id,
          workflow_version, pinned_workflow_version, workflow_digest, status, source_revision,
          started_at, updated_at, finished_at, schema_version, indexed_at)
         VALUES ($1, $2, $3, $4, $5, $6, '1.0.0', '1.0.0', $7, 'succeeded', $8, $9, $10, $11, $12, $10)",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind("snapshot-test")
    .bind(definition_digest)
    .bind(view.revision)
    .bind(view.started_at)
    .bind(now)
    .bind(view.finished_at)
    .bind(view.schema_version)
    .execute(storage.pool())
    .await
    .expect("seed archive visibility index");
    let event = ExecutionEvent {
        event_schema_version: EVENT_SCHEMA_VERSION,
        sequence: 0,
        transition_id: "archive-integration-transition".into(),
        execution: execution.clone(),
        generation: view.generation,
        revision: view.revision,
        kind: "execution_succeeded".into(),
        at: now,
        before: None,
        after: Arc::new(view),
        cause: None,
        error: None,
        migration: None,
    };
    sqlx::query(
        "INSERT INTO flektor_execution_events
         (execution_id, run_id, sequence, transition_id, revision, event_json, created_at)
         VALUES ($1, $2, 0, $3, $4, $5, $6)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&event.transition_id)
    .bind(event.revision)
    .bind(Json(
        serde_json::to_value(event).expect("serialize archive event"),
    ))
    .bind(now)
    .execute(storage.pool())
    .await
    .expect("seed archive journal event");
}

#[tokio::test]
async fn artifact_upload_stream_round_trip_is_persisted_and_idempotent() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, _, store) = start_store(storage).await;
    let context = NodeContext::new();
    let first_bytes = vec![b'x'; 5 * 1024 * 1024];
    let final_bytes = vec![b'y'; 123];
    let mut bytes = Vec::with_capacity(first_bytes.len() + final_bytes.len());
    bytes.extend_from_slice(&first_bytes);
    bytes.extend_from_slice(&final_bytes);
    let mut metadata = write_metadata("artifact-key-1");
    metadata.max_bytes = 6 * 1024 * 1024;
    let handle = store
        .begin_write(&context, metadata.clone())
        .await
        .expect("begin artifact upload");
    let first_part = store
        .write_part(&context, &handle, first_bytes.clone())
        .await
        .expect("write first artifact partition");
    let final_part = store
        .write_part(&context, &handle, final_bytes.clone())
        .await
        .expect("write final artifact partition");
    let mut artifact_manifest = manifest(&first_bytes);
    artifact_manifest.partitions.push(ArtifactPartition {
        digest: ArtifactScope::content_hash(&final_bytes),
        byte_size: final_bytes.len() as u64,
        format: PARQUET_FORMAT.into(),
        statistics: Default::default(),
    });

    // Act
    let reference = store
        .finish_write(&context, &handle, artifact_manifest)
        .await
        .expect("finish artifact upload");
    let mut stream = store
        .open_read(&context, &reference)
        .await
        .expect("open artifact stream");
    let mut downloaded = Vec::new();
    while let Some(chunk) = stream.next().await {
        downloaded.extend(chunk.expect("artifact stream chunk"));
    }
    let resolved = store
        .resolve(&context, &reference)
        .await
        .expect("resolve artifact");
    store
        .pin(
            &context,
            &reference,
            ArtifactOwner::new("execution", "execution/run").expect("artifact owner"),
        )
        .await
        .expect("pin artifact");

    // Assert
    assert_eq!(first_part.digest, ArtifactScope::content_hash(&first_bytes));
    assert_eq!(final_part.digest, ArtifactScope::content_hash(&final_bytes));
    assert_eq!(downloaded, bytes);
    assert_eq!(resolved.availability, ArtifactAvailability::Available);
    assert_eq!(fixture.active_multipart_uploads(), 0);
    assert_eq!(fixture.objects().len(), 1);
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn cancel_write_aborts_the_s3_multipart_session() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, _, store) = start_store(storage).await;
    let context = NodeContext::new();
    let handle = store
        .begin_write(&context, write_metadata("cancel-key-1"))
        .await
        .expect("begin artifact upload");
    assert_eq!(fixture.active_multipart_uploads(), 1);

    // Act
    store
        .cancel_write(&context, &handle)
        .await
        .expect("cancel artifact upload");

    // Assert
    assert_eq!(fixture.active_multipart_uploads(), 0);
    assert!(fixture.objects().is_empty());
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn stale_multipart_sessions_are_reconciled_after_store_recreation() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, client, store) = start_store(storage.clone()).await;
    let mut upload_context = NodeContext::new();
    upload_context.clock = Arc::new(FixedClock(
        DateTime::from_timestamp(1_700_000_000, 0).expect("upload timestamp"),
    ));
    store
        .begin_write(&upload_context, write_metadata("stale-session-key"))
        .await
        .expect("begin artifact upload");
    assert_eq!(fixture.active_multipart_uploads(), 1);
    drop(store);

    // Act
    let restarted_store = S3ArtifactStore::new(client, storage).expect("selected schema module");
    let relay = S3ArtifactCleanupRelay::new(restarted_store, Duration::from_secs(3600), 10)
        .expect("cleanup relay options");
    let mut recovery_context = NodeContext::new();
    recovery_context.clock = Arc::new(FixedClock(
        DateTime::from_timestamp(1_800_000_000, 0).expect("recovery timestamp"),
    ));
    let cleaned = relay
        .run_once(&recovery_context)
        .await
        .expect("reconcile stale multipart session");

    // Assert
    assert_eq!(cleaned, 1);
    assert_eq!(fixture.active_multipart_uploads(), 0);
    assert!(fixture.objects().is_empty());
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn cancel_write_aborts_a_persisted_session_after_store_recreation() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, client, store) = start_store(storage.clone()).await;
    let context = NodeContext::new();
    let handle = store
        .begin_write(&context, write_metadata("restarted-cancel-key"))
        .await
        .expect("begin artifact upload");
    drop(store);
    let restarted_store = S3ArtifactStore::new(client, storage).expect("selected schema module");

    // Act
    restarted_store
        .cancel_write(&context, &handle)
        .await
        .expect("cancel persisted artifact upload");

    // Assert
    assert_eq!(fixture.active_multipart_uploads(), 0);
    assert!(fixture.objects().is_empty());
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn artifact_manifest_mismatch_fails_before_exposing_an_artifact() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, _, store) = start_store(storage).await;
    let context = NodeContext::new();
    let bytes = b"parquet content".to_vec();
    let handle = store
        .begin_write(&context, write_metadata("manifest-key-1"))
        .await
        .expect("begin artifact upload");
    store
        .write_part(&context, &handle, bytes.clone())
        .await
        .expect("write artifact partition");
    let mut invalid = manifest(&bytes);
    invalid.partitions[0].digest = ArtifactScope::content_hash(b"different content");

    // Act
    let result = store.finish_write(&context, &handle, invalid).await;

    // Assert
    assert!(matches!(result, Err(CoreError::Blob { .. })));
    store
        .cancel_write(&context, &handle)
        .await
        .expect("cancel failed artifact upload");
    assert_eq!(fixture.active_multipart_uploads(), 0);
    assert!(fixture.objects().is_empty());
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn snapshot_repository_validates_s3_archive_and_detects_corruption() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, client, _) = start_store(storage.clone()).await;
    let artifacts = Arc::new(S3SnapshotArtifactStore::new(
        S3SnapshotStore::new(client, storage).expect("selected schema module"),
    ));
    let context = NodeContext::new();
    let execution = ExecutionRef::new("snapshot-1", "run-0").expect("execution reference");
    let repository = SnapshotRepository::new(
        Arc::new(FixtureSnapshotSource {
            view: snapshot_view(),
        }),
        artifacts,
    );

    // Act
    let reference = repository
        .export(&context, SnapshotSelection::executions(vec![execution]))
        .await
        .expect("export snapshot through the S3 artifact adapter");
    let validation = repository
        .validate(&context, &reference)
        .await
        .expect("validate snapshot through SnapshotRepository");
    let listed = repository
        .list(
            &context,
            SnapshotFilter {
                snapshot_id: Some(reference.manifest.snapshot_id.clone()),
            },
        )
        .await
        .expect("list snapshot");
    let object_path = fixture
        .objects()
        .into_keys()
        .next()
        .expect("stored snapshot object");
    let object_key = object_path
        .strip_prefix("/flektor-test/")
        .expect("bucket-prefixed fixture key");
    fixture
        .set_object(
            "flektor-test",
            object_key,
            b"corrupt snapshot bytes".to_vec(),
        )
        .expect("corrupt stored snapshot object");
    let corrupt_validation = repository.validate(&context, &reference).await;

    // Assert
    assert!(validation.issues.is_empty());
    assert_eq!(listed, vec![reference]);
    assert!(matches!(
        corrupt_validation,
        Err(CoreError::SnapshotIncomplete { .. })
    ));
    assert_eq!(fixture.active_multipart_uploads(), 0);
    assert_eq!(fixture.objects().len(), 1);
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn blob_put_is_idempotent_reads_verify_digest_and_delete_is_idempotent() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, client, _) = start_store(storage.clone()).await;
    let store = S3BlobStore::new(
        client,
        PostgresBlobReferenceRegistry::new(storage).expect("selected schema module"),
    );
    let context = NodeContext::new();
    let bytes = b"content-addressed blob".to_vec();
    let blob = BlobInput {
        bytes: bytes.clone(),
        content_type: "application/octet-stream".into(),
        schema_version: BLOB_SCHEMA_VERSION,
    };

    // Act
    let first = store
        .put_if_absent(&context, blob.clone())
        .await
        .expect("put blob");
    let repeated = store
        .put_if_absent(&context, blob)
        .await
        .expect("repeat blob put");
    let downloaded = store.get(&context, &first).await.expect("get blob");
    store.delete(&context, &first).await.expect("delete blob");
    store
        .delete(&context, &first)
        .await
        .expect("repeat blob delete");

    // Assert
    assert_eq!(first, repeated);
    assert_eq!(first.hash, BlobRef::content_hash(&bytes));
    assert_eq!(downloaded, bytes);
    assert!(fixture.objects().is_empty());
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn blob_reads_reject_corruption_without_removing_the_registered_object() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, client, _) = start_store(storage.clone()).await;
    let store = S3BlobStore::new(
        client,
        PostgresBlobReferenceRegistry::new(storage).expect("selected schema module"),
    );
    let context = NodeContext::new();
    let reference = store
        .put_if_absent(
            &context,
            BlobInput {
                bytes: b"trusted bytes".to_vec(),
                content_type: "application/octet-stream".into(),
                schema_version: BLOB_SCHEMA_VERSION,
            },
        )
        .await
        .expect("put blob");
    let key = reference
        .location
        .strip_prefix("s3://flektor-test/")
        .expect("S3 object location");
    fixture
        .set_object("flektor-test", key, b"corrupt bytes".to_vec())
        .expect("corrupt stored object");

    // Act
    let result = store.get(&context, &reference).await;

    // Assert
    assert!(matches!(
        result,
        Err(CoreError::Blob { reason: message }) if message.contains("integrity verification")
    ));
    assert_eq!(fixture.objects().len(), 1);
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn lost_blob_put_response_keeps_a_recoverable_obligation() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, client, _) = start_store(storage.clone()).await;
    let references = PostgresBlobReferenceRegistry::new(storage).expect("selected schema module");
    let store = S3BlobStore::new(client, references.clone());
    let mut upload_context = NodeContext::new();
    let started_at = DateTime::from_timestamp(1_800_000_000, 0).expect("start time");
    upload_context.clock = Arc::new(FixedClock(started_at));
    let payload = b"response-lost blob payload".to_vec();
    fixture.lose_next_put_response();

    // Act
    let put_result = store
        .put_if_absent(
            &upload_context,
            BlobInput {
                bytes: payload.clone(),
                content_type: "application/octet-stream".into(),
                schema_version: BLOB_SCHEMA_VERSION,
            },
        )
        .await;
    let pending_after_lost_response = references
        .pending_upload_count()
        .await
        .expect("count pending upload obligation");
    let mut recovery_context = NodeContext::new();
    recovery_context.clock = Arc::new(FixedClock(started_at + chrono::Duration::seconds(61)));
    let relay =
        BlobUploadRelay::new(store.clone(), "recovery-relay", 10).expect("blob relay options");
    let recovered = relay
        .run_once(&recovery_context)
        .await
        .expect("reconcile pending upload");
    let pending_after_recovery = references
        .pending_upload_count()
        .await
        .expect("count pending upload obligation");
    let reference = store
        .put_if_absent(
            &recovery_context,
            BlobInput {
                bytes: payload.clone(),
                content_type: "application/octet-stream".into(),
                schema_version: BLOB_SCHEMA_VERSION,
            },
        )
        .await
        .expect("the recovered reference is visible");
    let downloaded = store
        .get(&recovery_context, &reference)
        .await
        .expect("read recovered blob");

    // Assert
    assert!(put_result.is_err());
    assert_eq!(pending_after_lost_response, 1);
    assert_eq!(recovered, 1);
    assert_eq!(pending_after_recovery, 0);
    assert_eq!(downloaded, payload);
    assert_eq!(fixture.objects().len(), 1);
    assert_eq!(fixture.active_multipart_uploads(), 0);
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[test]
fn failed_blob_put_keeps_a_recoverable_obligation() {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let recorder = PendingBlobUploadGaugeRecorder::default();

    with_local_recorder(&recorder, || {
        runtime.block_on(async {
            // Arrange
            let Some((_container, storage)) = start_storage().await else {
                return;
            };
            let (fixture, client, _) = start_store(storage.clone()).await;
            let references =
                PostgresBlobReferenceRegistry::new(storage).expect("selected schema module");
            let store = S3BlobStore::new(client, references.clone());
            let mut upload_context = NodeContext::new();
            let started_at = DateTime::from_timestamp(1_800_000_000, 0).expect("start time");
            upload_context.clock = Arc::new(FixedClock(started_at));
            let payload = b"failed-put blob payload".to_vec();
            fixture.fail_next_put();

            // Act
            let put_result = store
                .put_if_absent(
                    &upload_context,
                    BlobInput {
                        bytes: payload.clone(),
                        content_type: "application/octet-stream".into(),
                        schema_version: BLOB_SCHEMA_VERSION,
                    },
                )
                .await;
            let pending_after_failure = references
                .pending_upload_count()
                .await
                .expect("count pending upload obligation");
            let objects_after_failure = fixture.objects();
            let gauge_after_failure = recorder.samples();
            let mut recovery_context = NodeContext::new();
            recovery_context.clock =
                Arc::new(FixedClock(started_at + chrono::Duration::seconds(61)));
            let relay = BlobUploadRelay::new(store.clone(), "recovery-relay", 10)
                .expect("blob relay options");
            let recovered = relay
                .run_once(&recovery_context)
                .await
                .expect("reconcile pending upload");
            let pending_after_recovery = references
                .pending_upload_count()
                .await
                .expect("count pending upload obligation");
            let gauge_after_recovery = recorder.samples();
            let reference = store
                .put_if_absent(
                    &recovery_context,
                    BlobInput {
                        bytes: payload.clone(),
                        content_type: "application/octet-stream".into(),
                        schema_version: BLOB_SCHEMA_VERSION,
                    },
                )
                .await
                .expect("the recovered reference is visible");
            let downloaded = store
                .get(&recovery_context, &reference)
                .await
                .expect("read recovered blob");

            // Assert
            assert!(put_result.is_err());
            assert_eq!(pending_after_failure, 1);
            assert!(objects_after_failure.is_empty());
            assert!(gauge_after_failure.contains(&1.0));
            assert_eq!(recovered, 1);
            assert_eq!(pending_after_recovery, 0);
            assert_eq!(gauge_after_recovery.last(), Some(&0.0));
            assert_eq!(downloaded, payload);
            assert_eq!(fixture.objects().len(), 1);
            fixture.shutdown().await.expect("fixture stops");
        });
    });
}

#[tokio::test]
async fn failed_blob_reference_completion_keeps_a_recoverable_obligation() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, client, _) = start_store(storage.clone()).await;
    let references =
        PostgresBlobReferenceRegistry::new(storage.clone()).expect("selected schema module");
    let store = S3BlobStore::new(client, references.clone());
    query(
        "CREATE FUNCTION flektor_test_fail_blob_completion() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
           IF OLD.state = 'upload_pending' AND NEW.state = 'available' THEN
             RAISE EXCEPTION 'injected PostgreSQL completion failure';
           END IF;
           RETURN NEW;
         END;
         $$",
    )
    .execute(storage.pool())
    .await
    .expect("create completion failure trigger function");
    query(
        "CREATE TRIGGER flektor_test_fail_blob_completion
         BEFORE UPDATE OF state ON flektor_blob_refs
         FOR EACH ROW EXECUTE FUNCTION flektor_test_fail_blob_completion()",
    )
    .execute(storage.pool())
    .await
    .expect("create completion failure trigger");
    let mut upload_context = NodeContext::new();
    let started_at = DateTime::from_timestamp(1_800_000_000, 0).expect("start time");
    upload_context.clock = Arc::new(FixedClock(started_at));
    let payload = b"failed-completion blob payload".to_vec();

    // Act
    let put_result = store
        .put_if_absent(
            &upload_context,
            BlobInput {
                bytes: payload.clone(),
                content_type: "application/octet-stream".into(),
                schema_version: BLOB_SCHEMA_VERSION,
            },
        )
        .await;
    let pending_after_failure = references
        .pending_upload_count()
        .await
        .expect("count pending upload obligation");
    query("DROP TRIGGER flektor_test_fail_blob_completion ON flektor_blob_refs")
        .execute(storage.pool())
        .await
        .expect("drop completion failure trigger");
    query("DROP FUNCTION flektor_test_fail_blob_completion()")
        .execute(storage.pool())
        .await
        .expect("drop completion failure trigger function");
    let mut recovery_context = NodeContext::new();
    recovery_context.clock = Arc::new(FixedClock(started_at + chrono::Duration::seconds(61)));
    let relay =
        BlobUploadRelay::new(store.clone(), "recovery-relay", 10).expect("blob relay options");
    let recovered = relay
        .run_once(&recovery_context)
        .await
        .expect("reconcile pending upload");
    let pending_after_recovery = references
        .pending_upload_count()
        .await
        .expect("count pending upload obligation");
    let reference = store
        .put_if_absent(
            &recovery_context,
            BlobInput {
                bytes: payload.clone(),
                content_type: "application/octet-stream".into(),
                schema_version: BLOB_SCHEMA_VERSION,
            },
        )
        .await
        .expect("the recovered reference is visible");
    let downloaded = store
        .get(&recovery_context, &reference)
        .await
        .expect("read recovered blob");

    // Assert
    assert!(put_result.is_err());
    assert_eq!(pending_after_failure, 1);
    assert_eq!(fixture.objects().len(), 1);
    assert_eq!(recovered, 1);
    assert_eq!(pending_after_recovery, 0);
    assert_eq!(downloaded, payload);
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn postgres_s3_catalogs_resolve_profiles_config_schemas_and_assets() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, client, _) = start_store(storage.clone()).await;
    let catalog =
        PostgresCatalogStore::new(storage.clone(), client.clone()).expect("selected schema module");
    let asset_registry = PostgresAssetRegistry::new(catalog.clone());
    let mut context = NodeContext::new();
    context.execution.scope =
        ProductScope::new("acme", "analytics", "production").expect("product scope");
    context.execution.namespace = "production".into();
    let config = serde_json::json!({"maxBatch": 32, "mode": "safe"})
        .as_object()
        .cloned()
        .expect("config object");
    let schema = serde_json::json!({"type": "object", "required": ["id"]})
        .as_object()
        .cloned()
        .expect("schema object");
    let schema_bytes = serde_json::to_vec(&CanonicalJson::canonicalize(
        &serde_json::Value::Object(schema.clone()),
    ))
    .expect("canonical schema bytes");
    let schema_reference = SchemaRef {
        id: "orders-v1".into(),
        version: 1,
        digest: Some(BlobRef::content_hash(&schema_bytes)),
    };
    let asset_payload = serde_json::json!({"tiers": ["standard", "priority"]});
    let asset_reference = AssetRef {
        id: "routing-tiers".into(),
        version: 3,
        digest: Some(ResolvedAsset::payload_digest(&asset_payload).expect("asset digest")),
    };
    let resolution = ProfileResolution {
        selector: ProfileSelector::pinned("http-production", 2),
        tenant: "acme".into(),
        namespace: "production".into(),
        workflow_id: "orders".into(),
    };
    let profile_binding = RuntimeProfileBinding {
        requested: resolution.selector.clone(),
        effective: RuntimeProfileRef {
            profile_id: "http-production".into(),
            version: 2,
            scope: ProfileScope::new("acme", Some("production".into())),
            fingerprint: "profile-fingerprint".into(),
        },
        config_fingerprint: Component::fingerprint(&config).expect("config fingerprint"),
        resolved_at: Utc::now(),
        ..RuntimeProfileBinding::default()
    };

    // Act
    catalog
        .publish_config(&context, "orders", config.clone())
        .await
        .expect("publish workflow config");
    catalog
        .publish_schema(&context, &schema_reference, schema.clone())
        .await
        .expect("publish schema");
    catalog
        .publish_asset(&context, &asset_reference, asset_payload.clone())
        .await
        .expect("publish asset");
    catalog
        .publish_profile(&context, &resolution, profile_binding, config.clone())
        .await
        .expect("publish runtime profile");
    let loaded_config = PostgresConfigProvider::new(catalog.clone())
        .load(&context, "orders")
        .await
        .expect("resolve workflow config");
    let resolved_schema = PostgresSchemaRegistry::new(catalog.clone())
        .resolve(&context, &schema_reference)
        .await
        .expect("resolve schema");
    let resolved_asset = asset_registry
        .resolve(&context, &asset_reference)
        .await
        .expect("resolve asset");
    let profile_store = PostgresRuntimeProfileStore::new(catalog.clone(), None);
    let resolved_profile = profile_store
        .resolve(&context, resolution)
        .await
        .expect("resolve runtime profile");
    let profile_config = profile_store
        .config(&context, &resolved_profile.effective)
        .await
        .expect("resolve runtime profile config");
    let resolved_secrets = profile_store
        .open_secrets(&context, &resolved_profile)
        .await
        .expect("resolve empty profile secret set");
    let objects = fixture.objects();
    let asset_object_key = objects
        .keys()
        .find_map(|path| {
            path.strip_prefix("/flektor-test/")
                .filter(|key| key.contains("/catalogs/asset/"))
        })
        .expect("asset payload object")
        .to_owned();
    fixture
        .set_object(
            "flektor-test",
            &asset_object_key,
            b"private-corrupt-payload".to_vec(),
        )
        .expect("corrupt asset object");
    let corrupt_asset_result = asset_registry.resolve(&context, &asset_reference).await;

    // Assert
    assert_eq!(loaded_config, config);
    assert_eq!(resolved_schema.schema, schema);
    assert_eq!(resolved_schema.reference, schema_reference);
    assert_eq!(resolved_asset.payload, asset_payload);
    assert_eq!(resolved_asset.reference, asset_reference);
    assert_eq!(profile_config, config);
    assert_eq!(resolved_profile.effective.profile_id, "http-production");
    assert!(resolved_secrets.is_empty());
    assert_eq!(fixture.active_multipart_uploads(), 0);
    assert!(matches!(
        corrupt_asset_result,
        Err(CoreError::Store { reason: message }) if message.contains("integrity verification")
    ));
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn blob_sweep_keeps_live_objects_and_removes_unreferenced_objects() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, client, _) = start_store(storage.clone()).await;
    let store = S3BlobStore::new(
        client,
        PostgresBlobReferenceRegistry::new(storage).expect("selected schema module"),
    );
    let context = NodeContext::new();
    let live = store
        .put_if_absent(
            &context,
            BlobInput {
                bytes: b"live object".to_vec(),
                content_type: "application/octet-stream".into(),
                schema_version: BLOB_SCHEMA_VERSION,
            },
        )
        .await
        .expect("put live blob");
    store
        .put_if_absent(
            &context,
            BlobInput {
                bytes: b"unreferenced object".to_vec(),
                content_type: "application/octet-stream".into(),
                schema_version: BLOB_SCHEMA_VERSION,
            },
        )
        .await
        .expect("put unreferenced blob");

    // Act
    let deleted = store
        .sweep_unreferenced(
            &context,
            &BTreeSet::from([live.hash.clone()]),
            Duration::ZERO,
        )
        .await
        .expect("sweep unreferenced blobs");
    let live_content = store.get(&context, &live).await.expect("get live blob");

    // Assert
    assert_eq!(deleted, 1);
    assert_eq!(live_content, b"live object");
    assert_eq!(fixture.objects().len(), 1);
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn stale_upload_cleanup_removes_a_completed_unregistered_object() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, client, store) = start_store(storage.clone()).await;
    let context = NodeContext::new();
    let object_key = client
        .object_key("artifacts/orphaned-complete-upload")
        .expect("opaque object key");
    let upload_id = client
        .create_multipart_upload(&context, &object_key, "application/octet-stream")
        .await
        .expect("create multipart upload");
    let part = client
        .upload_part(
            &context,
            &object_key,
            &upload_id,
            1,
            Bytes::from_static(b"completed but unregistered"),
            true,
        )
        .await
        .expect("upload final part");
    client
        .complete_multipart_upload(&context, &object_key, &upload_id, &[part])
        .await
        .expect("complete multipart upload");
    let stale_at = Utc::now() - chrono::Duration::hours(2);
    sqlx::query(
        "INSERT INTO flektor_s3_artifact_uploads
         (handle_id, scope_tenant, scope_namespace, object_key, upload_id, created_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $6)",
    )
    .bind("orphaned-upload")
    .bind("scope_hash")
    .bind("archives-v1")
    .bind(&object_key)
    .bind(&upload_id)
    .bind(stale_at)
    .execute(storage.pool())
    .await
    .expect("register stale upload");
    let relay =
        S3ArtifactCleanupRelay::new(store, Duration::from_secs(3600), 10).expect("cleanup relay");

    // Act
    let removed = relay
        .run_once(&context)
        .await
        .expect("reconcile stale object");
    let exists = client
        .head_object(&context, &object_key)
        .await
        .expect("check reconciled object");

    // Assert
    assert_eq!(removed, 1);
    assert!(!exists);
    assert!(fixture.objects().is_empty());
    fixture.shutdown().await.expect("stop S3 fixture");
}

#[tokio::test]
async fn archive_export_verifies_s3_objects_before_committing_archived_visibility() {
    // Arrange
    let Some((_container, storage)) = start_storage().await else {
        return;
    };
    let (fixture, artifacts) = start_archive_store(storage.clone()).await;
    let scope = ProductScope::new("acme", "orders", "test").expect("archive scope");
    let execution = ExecutionRef::new("archive-s3-integration", "run-1").expect("execution");
    let now = Utc::now();
    let context = archive_context(&scope, &execution, now);
    let indexer = PostgresVisibilityIndexer::new(storage.clone(), VisibilityOptions::default())
        .expect("visibility indexer");
    indexer
        .set_scope_enabled(&scope, true, now)
        .await
        .expect("enable visibility scope");
    seed_archive_execution(&storage, &scope, &execution, now).await;
    storage
        .load(&context, &execution)
        .await
        .expect("load seeded archive execution")
        .expect("seeded archive execution exists");
    storage
        .replay_events_page(&context, &execution, None, 64)
        .await
        .expect("read seeded archive journal");
    let exporter = S3ArchiveExporter::new(
        storage.clone(),
        artifacts,
        Arc::new(AllowArchiveAuthorization),
        Arc::new(TestArchiveAudit),
        RetentionPolicy::default(),
        ArchiveOptions {
            enabled: true,
            chunk_bytes: 1024 * 1024,
            ..ArchiveOptions::default()
        },
    )
    .expect("archive exporter");

    sqlx::query(
        "CREATE FUNCTION flektor_fail_archive_claim() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'injected archive claim failure';
         END;
         $$",
    )
    .execute(storage.pool())
    .await
    .expect("create archive claim fault");
    sqlx::query(
        "CREATE TRIGGER flektor_fail_archive_claim
         BEFORE INSERT ON flektor_archives
         FOR EACH ROW EXECUTE FUNCTION flektor_fail_archive_claim()",
    )
    .execute(storage.pool())
    .await
    .expect("install archive claim fault");

    // Act
    let failed_before_upload = exporter.export(&context, &execution).await;
    let objects_before_upload = fixture.objects();
    sqlx::query("DROP TRIGGER flektor_fail_archive_claim ON flektor_archives")
        .execute(storage.pool())
        .await
        .expect("remove archive claim fault");
    sqlx::query("DROP FUNCTION flektor_fail_archive_claim()")
        .execute(storage.pool())
        .await
        .expect("drop archive claim fault");
    sqlx::query(
        "CREATE FUNCTION flektor_fail_archive_transition() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'injected archive transition failure';
         END;
         $$",
    )
    .execute(storage.pool())
    .await
    .expect("create archive transition fault");
    sqlx::query(
        "CREATE TRIGGER flektor_fail_archive_transition
         BEFORE UPDATE ON flektor_archives
         FOR EACH ROW WHEN (NEW.state = 'archived' AND OLD.state <> 'archived')
         EXECUTE FUNCTION flektor_fail_archive_transition()",
    )
    .execute(storage.pool())
    .await
    .expect("install archive transition fault");
    let failed_export = exporter.export(&context, &execution).await;
    let objects_after_failed_transition = fixture.objects();
    sqlx::query("DROP TRIGGER flektor_fail_archive_transition ON flektor_archives")
        .execute(storage.pool())
        .await
        .expect("remove archive transition fault");
    sqlx::query("DROP FUNCTION flektor_fail_archive_transition()")
        .execute(storage.pool())
        .await
        .expect("drop archive transition fault");
    let archived = exporter
        .export(&context, &execution)
        .await
        .expect("export terminal execution");
    let archived_at = sqlx::query_scalar::<_, Option<DateTime<Utc>>>(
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
    .expect("read archived visibility marker");
    let live_visibility =
        PostgresVisibilityQuery::new(storage.clone(), VisibilityCursorKeys::new([7; 32], None))
            .expect("selected schema module")
            .query(
                &scope,
                VisibilityQuery {
                    filter: VisibilityFilter::default(),
                    order: VisibilityOrder::default(),
                    page_size: 10,
                    cursor: None,
                },
            )
            .await
            .expect("query live visibility after archive");
    let objects_before_retry = fixture.objects();
    let repeated = exporter
        .export(&context, &execution)
        .await
        .expect("repeat archive export");
    let detail_before_purge = exporter
        .get_archived_execution(&context, &execution)
        .await
        .expect("read S3 history before purge");
    let purge_receipt = exporter
        .purge(&context, &execution, "s3-archive-purge-1".into())
        .await
        .expect("purge active S3 archive history");
    let detail_after_purge = exporter
        .get_archived_execution(&context, &execution)
        .await
        .expect("read S3 history after purge");
    let restored = exporter
        .restore_archived_execution(&context, &execution, "s3-archive-restore-1".into())
        .await
        .expect("record terminal restore from S3");
    let active_after_purge: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM flektor_executions
         WHERE execution_id = $1 AND run_id = $2)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(storage.pool())
    .await
    .expect("confirm S3 purge keeps active execution removed");
    let requests = fixture.requests();

    // Assert
    assert!(archived.manifest.validate().is_ok());
    assert_eq!(archived.read_point, 0);
    assert!(matches!(
        failed_before_upload,
        Err(ArchiveExportError::Dependency)
    ));
    assert!(objects_before_upload.is_empty());
    assert!(matches!(failed_export, Err(ArchiveExportError::Dependency)));
    assert_eq!(objects_after_failed_transition.len(), 2);
    assert!(archived_at.is_some());
    assert!(live_visibility.executions.is_empty());
    assert_eq!(objects_before_retry, objects_after_failed_transition);
    assert_eq!(repeated.manifest_digest, archived.manifest_digest);
    assert_eq!(detail_before_purge.events, detail_after_purge.events);
    assert_eq!(purge_receipt.command_id, "s3-archive-purge-1");
    assert_eq!(restored.execution.source, "archive");
    assert!(!active_after_purge);
    assert_eq!(fixture.objects(), objects_before_retry);
    assert!(requests.iter().any(|request| request.method() == "GET"));
    assert_eq!(fixture.active_multipart_uploads(), 0);
    fixture.shutdown().await.expect("stop S3 fixture");
}

#![cfg(feature = "data-plane-postgres")]

use std::collections::BTreeMap;
use std::env::var;
use std::future::pending;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Barrier as SyncBarrier;

use async_trait::async_trait;
use flektor_connector_data_plane_provider::DataPlaneProvider;
use flektor_connector_data_plane_provider::postgres::{
    PostgresCdcSource, PostgresDataPlaneSettings, PostgresSqlDataPlane,
};
use flektor_connector_data_plane_provider::quality::JsonSchemaDataPlaneQualityPort;
use flektor_contracts::ports::{
    ARTIFACT_SCHEMA_VERSION, ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactPartitions,
    ArtifactProducer, ArtifactRef, ArtifactRetention, ArtifactScope, ArtifactStorePort,
    ArtifactStream, ArtifactWriteHandle, ArtifactWriteMetadata, CoreError, EgressAuthorizer,
    EgressError, EgressPolicy, EgressResolver, NodeContext, OriginRule, PolicyEgressAuthorizer,
    ResolvedSchema, SNAPSHOT_JSON_CONTENT_TYPE, SNAPSHOT_JSON_FORMAT, SchemaRef,
    SchemaResolverPort,
};
use flektor_data_plane::{CDC_WINDOW_KIND, LOAD_KIND, QUALITY_KIND};
use flektor_host::host_support::data_plane::{
    CdcWindowCapabilityRequest, DataPlaneCdcPort, DataPlaneQualityPort, DataPlaneQuarantine,
    DataPlaneSecretPort, EmptyWindowOutcome, EmptyWindowPolicy, QualityCapabilityRequest,
    RetentionPolicy,
};
use flektor_host::host_support::ports::{
    LoadReceipt, LoadStatus, SqlDataPlanePort, SqlLoadRequest, SqlQueryRequest,
};
use flektor_hosting_testkit::{MassCancellationHarness, RedactionProbe};
use flektor_plugin_sdk::{CancellationContext, OperatorError};
use futures::{TryStreamExt, stream};
use serde_json::{Value, json};
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{query, query_scalar};
use testcontainers_modules::testcontainers::core::{ContainerRequest, IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::{
    ContainerAsync, CopyTargetOptions, GenericImage, ImageExt, runners::AsyncRunner,
};

const MIGRATION: &str = include_str!("../migrations/postgres/001_data_plane.sql");
const SECRET_SOURCE: &str = "@secret.SOURCE";
const SECRET_DESTINATION: &str = "@secret.DESTINATION";
const TEST_PASSWORD: &str = "postgres";

#[test]
fn promotion_registers_every_v1_data_plane_operation() {
    // Arrange
    let expected = [
        "FLEKTOR.DATA_PLANE:QUALITY",
        "FLEKTOR.DATA_PLANE:LOAD",
        "FLEKTOR.DATA_PLANE:CDC_WINDOW",
    ];
    let actions = ["QUALITY", "LOAD", "CDC_WINDOW"];
    let registrations = DataPlaneProvider::registration();

    // Act
    let registered = registrations
        .iter()
        .map(|registration| registration.descriptor.kind.as_str())
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(registered, expected);
    assert_eq!(registered, [QUALITY_KIND, LOAD_KIND, CDC_WINDOW_KIND]);
    assert_eq!(
        expected.map(|operation| operation.split(':').nth(1).expect("operation action")),
        actions
    );
}

struct PostgresFixture {
    _container: ContainerAsync<GenericImage>,
    port: u16,
    dsn: String,
    observer: PgPool,
}

impl PostgresFixture {
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn start() -> Option<Self> {
        if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            eprintln!("SKIP data-plane conformance: set FLEKTOR_TEST_SERVICES=1");
            return None;
        }
        if !Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            eprintln!("SKIP data-plane conformance: Docker is unavailable");
            return None;
        }
        let container = Self::image()
            .start()
            .await
            .expect("start PostgreSQL 17 with logical replication and TLS");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("mapped PostgreSQL port");
        let dsn = Self::dsn(port);
        let observer = PgPoolOptions::new()
            .max_connections(4)
            .connect(&dsn)
            .await
            .expect("connect PostgreSQL observer using verified TLS");
        Some(Self {
            _container: container,
            port,
            dsn,
            observer,
        })
    }

    fn image() -> ContainerRequest<GenericImage> {
        GenericImage::new("postgres", "17-alpine")
            .with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept connections",
            ))
            .with_entrypoint("/bin/sh")
            .with_exposed_port(5432.tcp())
            .with_env_var("POSTGRES_USER", "postgres")
            .with_env_var("POSTGRES_PASSWORD", TEST_PASSWORD)
            .with_env_var("POSTGRES_DB", "postgres")
            .with_cmd([
                "-ec",
                r#"
                    mkdir -p /var/lib/postgresql/data
                    chown postgres:postgres /var/lib/postgresql/data
                    chown postgres:postgres /tmp/server-cert.pem /tmp/server-key.pem
                    chmod 600 /tmp/server-key.pem
                    printf '%s' "$POSTGRES_PASSWORD" > /tmp/pg-password
                    chown postgres:postgres /tmp/pg-password
                    gosu postgres initdb -D /var/lib/postgresql/data --username=postgres --pwfile=/tmp/pg-password --auth-host=scram-sha-256
                    rm /tmp/pg-password
                    printf '\nhostssl all all all scram-sha-256\n' >> /var/lib/postgresql/data/pg_hba.conf
                    exec gosu postgres postgres -D /var/lib/postgresql/data -c listen_addresses='*' -c wal_level=logical -c max_replication_slots=10 -c max_wal_senders=10 -c ssl=on -c ssl_cert_file=/tmp/server-cert.pem -c ssl_key_file=/tmp/server-key.pem
                "#,
            ])
            .with_copy_to(
                CopyTargetOptions::new("/tmp/server-cert.pem").with_mode(0o644),
                include_bytes!("../../../sql/provider/tests/fixtures/postgres-tls/server-cert.pem")
                    .to_vec(),
            )
            .with_copy_to(
                CopyTargetOptions::new("/tmp/server-key.pem").with_mode(0o600),
                include_bytes!("../../../sql/provider/tests/fixtures/postgres-tls/server-key.pem")
                    .to_vec(),
            )
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn dsn(port: u16) -> String {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../sql/provider/tests/fixtures/postgres-tls/ca-cert.pem");
        let root = root
            .canonicalize()
            .expect("PostgreSQL test CA certificate exists");
        format!(
            "postgres://postgres:{TEST_PASSWORD}@127.0.0.1:{port}/postgres?sslmode=verify-full&sslrootcert={}&application_name=flektor-data_plane-conformance",
            root.display()
        )
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn install_migration(&self) {
        for statement in MIGRATION
            .split(';')
            .map(str::trim)
            .filter(|part| !part.is_empty())
        {
            query(statement)
                .execute(&self.observer)
                .await
                .expect("install PostgreSQL data-plane migration");
        }
    }

    fn egress(&self) -> Arc<dyn EgressAuthorizer> {
        let mut policy = EgressPolicy {
            allow_private_networks: true,
            ..EgressPolicy::default()
        };
        policy
            .allowed_origins
            .insert(OriginRule::new("postgres", "127.0.0.1", Some(self.port)));
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver))
    }

    fn provider(&self, artifacts: Arc<MemoryArtifactStore>) -> PostgresSqlDataPlane {
        self.configured_provider(artifacts, self.dsn.clone(), self.egress())
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn configured_provider(
        &self,
        artifacts: Arc<MemoryArtifactStore>,
        dsn: String,
        egress: Arc<dyn EgressAuthorizer>,
    ) -> PostgresSqlDataPlane {
        let settings: PostgresDataPlaneSettings = serde_json::from_value(json!({
            "connectionProfiles": {
                "source": {
                    "dsnSecretHandle": SECRET_SOURCE,
                    "maxConnections": 4,
                    "acquireTimeoutMs": 500,
                    "statementTimeoutMs": 5000
                },
                "destination": {
                    "dsnSecretHandle": SECRET_DESTINATION,
                    "maxConnections": 4,
                    "acquireTimeoutMs": 500,
                    "statementTimeoutMs": 5000
                }
            },
            "cdcProfiles": {
                "source": {
                    "slotName": "flektor_data_plane_slot",
                    "publicationName": "flektor_data_plane_publication",
                    "destinationProfile": "destination",
                    "destinationTable": "public.cdc_events",
                    "snapshotQuery": "SELECT id, value FROM public.data_plane_source ORDER BY id",
                    "maxChanges": 100,
                    "maxWindowMs": 5000,
                    "maxLagSeconds": 300,
                    "lagPolicy": "warn"
                }
            }
        }))
        .expect("parse provider settings");
        PostgresSqlDataPlane::new(settings, Arc::new(TestSecrets { dsn }), egress, artifacts)
            .expect("construct PostgreSQL data-plane provider")
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn prepare(&self) {
        query("CREATE TABLE public.data_plane_source (id BIGINT PRIMARY KEY, value TEXT NOT NULL)")
            .execute(&self.observer)
            .await
            .expect("create source table");
        query("CREATE TABLE public.data_plane_target (id BIGINT PRIMARY KEY, value TEXT NOT NULL)")
            .execute(&self.observer)
            .await
            .expect("create load destination table");
        query("CREATE TABLE public.cdc_events (operation TEXT, relationId BIGINT, relation JSONB, new JSONB, old JSONB, relationIds JSONB, relations JSONB, cascade BOOLEAN, restartIdentity BOOLEAN)")
            .execute(&self.observer)
            .await
            .expect("create CDC event destination table");
        query(
            "CREATE PUBLICATION flektor_data_plane_publication FOR TABLE public.data_plane_source",
        )
        .execute(&self.observer)
        .await
        .expect("create logical replication publication");
        query_scalar::<_, String>("SELECT lsn::text FROM pg_catalog.pg_create_logical_replication_slot('flektor_data_plane_slot', 'pgoutput')")
            .fetch_one(&self.observer)
            .await
            .expect("create logical replication slot");
        self.install_migration().await;
    }
}

struct TestSecrets {
    dsn: String,
}

impl DataPlaneSecretPort for TestSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, CoreError> {
        if matches!(handle, SECRET_SOURCE | SECRET_DESTINATION) {
            Ok(self.dsn.as_bytes().to_vec())
        } else {
            Err(CoreError::Message {
                message: "test secret is missing".into(),
            })
        }
    }
}

struct LoopbackResolver;

#[async_trait]
impl EgressResolver for LoopbackResolver {
    async fn resolve(&self, host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        if host == "127.0.0.1" {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        } else {
            Err(EgressError::MissingHost)
        }
    }
}

#[derive(Default)]
struct MemoryArtifactStore {
    next_id: AtomicUsize,
    uploads: Mutex<BTreeMap<String, (ArtifactWriteMetadata, Vec<u8>)>>,
    artifacts: Mutex<BTreeMap<String, (ArtifactRef, Vec<u8>)>>,
}

#[async_trait]
impl ArtifactStorePort for MemoryArtifactStore {
    fn supports_bounded_stream_reads(&self) -> bool {
        true
    }

    async fn begin_write(
        &self,
        _context: &NodeContext,
        metadata: ArtifactWriteMetadata,
    ) -> Result<ArtifactWriteHandle, CoreError> {
        metadata.validate()?;
        let handle_id = format!(
            "data_plane-upload-{}",
            self.next_id.fetch_add(1, Ordering::Relaxed)
        );
        self.uploads
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "artifact lock failed".into(),
            })?
            .insert(handle_id.clone(), (metadata.clone(), Vec::new()));
        Ok(ArtifactWriteHandle {
            handle_id,
            scope: metadata.scope,
        })
    }

    async fn write_part(
        &self,
        _context: &NodeContext,
        handle: &ArtifactWriteHandle,
        bytes: Vec<u8>,
    ) -> Result<ArtifactPart, CoreError> {
        let mut uploads = self.uploads.lock().map_err(|_| CoreError::Store {
            reason: "artifact lock failed".into(),
        })?;
        let (_, data) = uploads
            .get_mut(&handle.handle_id)
            .ok_or_else(|| CoreError::Store {
                reason: "upload is missing".into(),
            })?;
        let part = ArtifactPart {
            digest: ArtifactScope::content_hash(&bytes),
            byte_size: bytes.len() as u64,
            ordinal: 0,
        };
        data.extend_from_slice(&bytes);
        Ok(part)
    }

    async fn finish_write(
        &self,
        _context: &NodeContext,
        handle: &ArtifactWriteHandle,
        manifest: ArtifactManifest,
    ) -> Result<ArtifactRef, CoreError> {
        manifest.validate()?;
        let (metadata, bytes) = self
            .uploads
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "artifact lock failed".into(),
            })?
            .remove(&handle.handle_id)
            .ok_or_else(|| CoreError::Store {
                reason: "upload is missing".into(),
            })?;
        let manifest_digest = manifest.digest()?;
        let artifact = ArtifactRef {
            schema_version: ARTIFACT_SCHEMA_VERSION,
            artifact_id: ArtifactScope::stable_artifact_id(
                &metadata.scope,
                &manifest_digest,
                &metadata.idempotency_key,
            )?,
            scope: metadata.scope,
            digest: ArtifactScope::content_hash(&bytes),
            byte_size: bytes.len() as u64,
            content_type: manifest.content_type,
            format: manifest.format,
            schema_fingerprint: manifest.schema_fingerprint,
            partitions: ArtifactPartitions {
                count: manifest.partitions.len() as u32,
                manifest_digest,
            },
            producer: metadata.producer,
            retention: metadata.retention,
        };
        artifact.validate()?;
        self.artifacts
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "artifact lock failed".into(),
            })?
            .insert(artifact.artifact_id.clone(), (artifact.clone(), bytes));
        Ok(artifact)
    }

    async fn cancel_write(
        &self,
        _context: &NodeContext,
        handle: &ArtifactWriteHandle,
    ) -> Result<(), CoreError> {
        self.uploads
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "artifact lock failed".into(),
            })?
            .remove(&handle.handle_id);
        Ok(())
    }

    async fn open_read(
        &self,
        _context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactStream, CoreError> {
        let bytes = self
            .artifacts
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "artifact lock failed".into(),
            })?
            .get(&reference.artifact_id)
            .map(|(_, bytes)| bytes.clone())
            .ok_or_else(|| CoreError::Store {
                reason: "artifact is missing".into(),
            })?;
        Ok(Box::pin(stream::once(async move { Ok(bytes) })))
    }

    async fn open_read_bounded(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        max_chunk_bytes: usize,
    ) -> Result<ArtifactStream, CoreError> {
        if max_chunk_bytes == 0 {
            return Err(CoreError::Message {
                message: "chunk bound must be positive".into(),
            });
        }
        let source = self.open_read(context, reference).await?;
        let bytes = source.try_concat().await.map_err(|_| CoreError::Store {
            reason: "artifact read failed".into(),
        })?;
        let chunks = bytes
            .chunks(max_chunk_bytes)
            .map(|chunk| Ok(chunk.to_vec()))
            .collect::<Vec<_>>();
        Ok(Box::pin(stream::iter(chunks)))
    }

    async fn describe(
        &self,
        _context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactRef, CoreError> {
        reference.validate()?;
        Ok(reference.clone())
    }

    async fn pin(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
        _owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn release(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
        _owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn collect_garbage(
        &self,
        _context: &NodeContext,
        _now: &str,
    ) -> Result<usize, CoreError> {
        Ok(0)
    }
}

impl MemoryArtifactStore {
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn rows(&self, context: &NodeContext, reference: &ArtifactRef) -> Vec<Value> {
        let source = self
            .open_read(context, reference)
            .await
            .expect("artifact opens");
        let bytes = source.try_concat().await.expect("artifact bytes");
        serde_json::from_slice(&bytes).expect("artifact contains rows")
    }
}

struct BlockingSchemaResolver {
    entered: Arc<SyncBarrier>,
}

#[async_trait]
impl SchemaResolverPort for BlockingSchemaResolver {
    async fn resolve(
        &self,
        _context: &NodeContext,
        _reference: &SchemaRef,
    ) -> Result<ResolvedSchema, CoreError> {
        self.entered.wait().await;
        pending::<Result<ResolvedSchema, CoreError>>().await
    }
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn sql_request(resource: &str, statement: &str, schema_fingerprint: &str) -> SqlQueryRequest {
    SqlQueryRequest {
        resource: resource.into(),
        query: statement.into(),
        parameters: Vec::new(),
        max_rows: 100,
        max_bytes: 1_048_576,
        timeout_ms: 5_000,
        artifact: Some(ArtifactWriteMetadata {
            scope: ArtifactScope::new("data_plane", "conformance").expect("artifact scope"),
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            schema_fingerprint: schema_fingerprint.into(),
            producer: ArtifactProducer {
                workflow_id: "data_plane".into(),
                version: "1.0.0".into(),
                execution_id: "conformance".into(),
                node_id: "sql-extract".into(),
                attempt: 1,
            },
            retention: ArtifactRetention {
                class: "conformance".into(),
                expires_at: None,
            },
            idempotency_key: statement.into(),
            max_bytes: 1_048_576,
            max_parts: 16,
        }),
    }
}

fn load_request(
    batch_key: &str,
    table: &str,
    schema_fingerprint: &str,
    fencing_token: i64,
) -> SqlLoadRequest {
    SqlLoadRequest {
        batch_key: batch_key.into(),
        destination: "destination".into(),
        table: table.into(),
        fencing_token,
        schema_fingerprint: schema_fingerprint.into(),
        quarantined_rows: 0,
        dead_letter_artifact: None,
        connection_string: None,
    }
}

#[tokio::test]
async fn postgres_load_and_finite_cdc_window_are_durable_and_idempotent() {
    // Arrange
    let Some(fixture) = PostgresFixture::start().await else {
        return;
    };
    fixture.prepare().await;
    query("INSERT INTO public.data_plane_source (id, value) VALUES (1, 'first')")
        .execute(&fixture.observer)
        .await
        .expect("insert source row");
    let artifacts = Arc::new(MemoryArtifactStore::default());
    let provider = Arc::new(fixture.provider(Arc::clone(&artifacts)));
    let context = NodeContext::new();
    let schema_fingerprint = format!("sha256:{}", "a".repeat(64));
    let extracted = provider
        .extract_with_context(
            &context,
            sql_request(
                "source",
                "SELECT id, value FROM public.data_plane_source ORDER BY id",
                &schema_fingerprint,
            ),
        )
        .await
        .expect("bounded source extraction creates artifact");
    let load = load_request(
        "data_plane-batch-1",
        "public.data_plane_target",
        &schema_fingerprint,
        1,
    );

    // Act
    provider
        .begin_load_with_context(&context, load.clone())
        .await
        .expect("begin staged load");
    provider
        .write_load_with_context(&context, load.clone(), extracted)
        .await
        .expect("write artifact rows to staging");
    let committed = provider
        .commit_load_with_context(&context, load.clone())
        .await
        .expect("commit rows and receipt atomically");
    provider.shutdown().await;
    let provider = Arc::new(fixture.provider(Arc::clone(&artifacts)));
    let repeated = provider
        .commit_load_with_context(&context, load.clone())
        .await
        .expect("retry after provider restart returns durable destination receipt");
    let count: i64 = query_scalar("SELECT count(*) FROM public.data_plane_target")
        .fetch_one(&fixture.observer)
        .await
        .expect("read destination row count");

    // Assert
    assert_eq!(committed.status, LoadStatus::Committed);
    assert_eq!(repeated.status, LoadStatus::AlreadyCommitted);
    assert_eq!(count, 1);

    // Arrange
    let cdc = PostgresCdcSource::new(Arc::clone(&provider));
    let request = CdcWindowCapabilityRequest {
        subscription_id: "subscription-1".into(),
        pipeline_id: "pipeline-1".into(),
        source_profile: "source".into(),
        shard: "shard-1".into(),
        max_changes: 50,
        retention_policy: RetentionPolicy::Fail,
        empty_window: EmptyWindowPolicy::Complete,
    };
    let slot_before: String = query_scalar("SELECT COALESCE(confirmed_flush_lsn, restart_lsn, pg_current_wal_lsn())::text FROM pg_catalog.pg_replication_slots WHERE slot_name = 'flektor_data_plane_slot'")
        .fetch_one(&fixture.observer)
        .await
        .expect("read slot position before window");
    let direct_window = query("SELECT lsn::text AS lsn, data FROM pg_catalog.pg_logical_slot_peek_binary_changes($1::name, NULL, $2::integer, 'proto_version', '1', 'publication_names', $3)")
        .bind("flektor_data_plane_slot")
        .bind(50_i32)
        .bind("flektor_data_plane_publication")
        .fetch_all(&fixture.observer)
        .await
        .expect("read raw logical replication messages");
    assert!(!direct_window.is_empty());

    // Act
    let window = cdc
        .read_window(&context, request.clone())
        .await
        .expect("read a finite logical replication window");
    let repeated_window = cdc
        .read_window(&context, request.clone())
        .await
        .expect("read retries return the persisted window");
    provider.shutdown().await;
    drop(cdc);
    let provider = Arc::new(fixture.provider(Arc::clone(&artifacts)));
    let cdc = PostgresCdcSource::new(Arc::clone(&provider));
    let resumed_window = cdc
        .read_window(&context, request.clone())
        .await
        .expect("provider restart resumes the same uncheckpointed window");
    let uncommitted_receipt = LoadReceipt {
        batch_key: window.batch_key.clone(),
        status: LoadStatus::Committed,
        rows_written: window.cdc.change_count,
        bytes_written: window.artifact.byte_size,
        destination: "destination".into(),
        schema_fingerprint: window.artifact.schema_fingerprint.clone(),
        fencing_token: 2,
        quarantined_rows: 0,
        dead_letter_artifact: None,
    };
    let checkpoint_without_receipt = cdc
        .checkpoint(&context, &window.cdc, &uncommitted_receipt)
        .await
        .expect_err("checkpoint rejects a receipt not committed to the destination");
    let slot_after_rejected_checkpoint: String = query_scalar("SELECT COALESCE(confirmed_flush_lsn, restart_lsn, pg_current_wal_lsn())::text FROM pg_catalog.pg_replication_slots WHERE slot_name = 'flektor_data_plane_slot'")
        .fetch_one(&fixture.observer)
        .await
        .expect("read slot position after rejected checkpoint");
    let mut artifact_stream = artifacts
        .open_read(&context, &window.artifact)
        .await
        .expect("read CDC artifact");
    let mut bytes = Vec::new();
    while let Some(chunk) = artifact_stream
        .try_next()
        .await
        .expect("read CDC artifact chunk")
    {
        bytes.extend_from_slice(&chunk);
    }
    let cdc_rows: Vec<Value> = serde_json::from_slice(&bytes).expect("decode CDC artifact");
    let cdc_load = load_request(
        &window.batch_key,
        "public.cdc_events",
        &window.artifact.schema_fingerprint,
        2,
    );
    provider
        .begin_load_with_context(&context, cdc_load.clone())
        .await
        .expect("begin CDC destination load");
    provider
        .write_load_with_context(&context, cdc_load.clone(), window.artifact.clone())
        .await
        .expect("stage CDC changes");
    let cdc_receipt = provider
        .commit_load_with_context(&context, cdc_load)
        .await
        .expect("commit CDC change receipt");
    let revision = cdc
        .checkpoint(&context, &window.cdc, &cdc_receipt)
        .await
        .expect("checkpoint only after destination receipt");
    let repeated_revision = cdc
        .checkpoint(&context, &window.cdc, &cdc_receipt)
        .await
        .expect("checkpoint retry is idempotent");
    let slot_after: String = query_scalar("SELECT confirmed_flush_lsn::text FROM pg_catalog.pg_replication_slots WHERE slot_name = 'flektor_data_plane_slot'")
        .fetch_one(&fixture.observer)
        .await
        .expect("read slot position after checkpoint");
    let event_count: i64 = query_scalar("SELECT count(*) FROM public.cdc_events")
        .fetch_one(&fixture.observer)
        .await
        .expect("read committed CDC event count");
    let empty = cdc
        .read_window(&context, request.clone())
        .await
        .expect("read configured empty window after checkpoint");

    // Assert
    assert_eq!(repeated_window, window);
    assert_eq!(resumed_window, window);
    assert!(
        matches!(checkpoint_without_receipt, CoreError::Structured(error) if error.code == "DATA_CONFLICT")
    );
    assert_eq!(
        slot_after_rejected_checkpoint,
        window.batch.start_position.watermark
    );
    assert_eq!(window.cdc.change_count, 1);
    assert!(window.cdc.lag_bytes > 0);
    assert_eq!(
        window.cdc.end_position["watermark"],
        json!(window.batch.end_position.watermark)
    );
    assert_eq!(cdc_rows.len(), 1);
    assert_eq!(cdc_rows[0]["operation"], "insert");
    assert_eq!(cdc_rows[0]["relation"]["name"], "data_plane_source");
    assert_eq!(slot_before, window.batch.start_position.watermark);
    assert_eq!(revision, 1);
    assert_eq!(repeated_revision, revision);
    let slot_reached_window: bool = query_scalar("SELECT $1::pg_lsn >= $2::pg_lsn")
        .bind(&slot_after)
        .bind(&window.batch.end_position.watermark)
        .fetch_one(&fixture.observer)
        .await
        .expect("compare slot and window LSNs");
    assert!(slot_reached_window);
    assert_eq!(event_count, 1);
    assert_eq!(empty.cdc.change_count, 0);
    assert_eq!(
        empty.cdc.empty_window_outcome,
        Some(EmptyWindowOutcome::Complete)
    );
}

#[tokio::test]
async fn postgres_snapshot_quality_writes_valid_and_quarantine_artifacts() {
    // Arrange
    let Some(fixture) = PostgresFixture::start().await else {
        return;
    };
    fixture.prepare().await;
    query("INSERT INTO public.data_plane_source (id, value) VALUES (1, 'valid')")
        .execute(&fixture.observer)
        .await
        .expect("insert source row");
    let artifacts = Arc::new(MemoryArtifactStore::default());
    let provider = fixture.provider(Arc::clone(&artifacts));
    let context = NodeContext::new();
    let source = provider
        .extract_with_context(
            &context,
            sql_request(
                "source",
                "SELECT id, value FROM public.data_plane_source UNION ALL SELECT NULL::BIGINT AS id, 'invalid'::TEXT AS value",
                &format!("sha256:{}", "a".repeat(64)),
            ),
        )
        .await
        .expect("PostgreSQL extraction writes a source artifact");
    let quality = JsonSchemaDataPlaneQualityPort::new(artifacts.clone(), None);
    let request = QualityCapabilityRequest {
        source: json!({"kind": "artifact", "ref": source}),
        schema_ref: None,
        schema: Some(json!({
            "type": "object",
            "properties": {"id": {"type": "integer"}},
            "required": ["id"]
        })),
        quarantine: Some(DataPlaneQuarantine {
            profile: "dead-letter".into(),
            key: "orders".into(),
        }),
    };

    // Act
    let result = quality
        .evaluate(&context, request)
        .await
        .expect("quality evaluates PostgreSQL snapshot rows");
    let valid_rows = artifacts.rows(&context, &result.artifact).await;
    let quarantine_rows = artifacts
        .rows(
            &context,
            result
                .quarantine_artifact
                .as_ref()
                .expect("invalid row artifact"),
        )
        .await;

    // Assert
    assert_eq!(result.row_count, 2);
    assert_eq!(result.valid_rows, 1);
    assert_eq!(result.invalid_rows, 1);
    assert_eq!(valid_rows, vec![json!({"id": 1, "value": "valid"})]);
    assert_eq!(
        quarantine_rows,
        vec![json!({"id": null, "value": "invalid"})]
    );
    assert_eq!(
        result.schema_fingerprint,
        result.artifact.schema_fingerprint
    );
    assert!(result.report_digest.starts_with("sha256:"));
}

#[tokio::test]
async fn cancellation_mass_cancellation_drops_quality_schema_resolution() {
    // Arrange
    const INVOCATIONS: usize = 256;
    let entered = Arc::new(SyncBarrier::new(INVOCATIONS));
    let quality = Arc::new(JsonSchemaDataPlaneQualityPort::new(
        Arc::new(MemoryArtifactStore::default()),
        Some(Arc::new(BlockingSchemaResolver {
            entered: Arc::clone(&entered),
        })),
    ));
    let request = QualityCapabilityRequest {
        source: json!({"kind": "inline", "rows": []}),
        schema_ref: Some(json!({
            "id": "orders",
            "version": 1,
            "digest": format!("sha256:{}", "a".repeat(64))
        })),
        schema: None,
        quarantine: None,
    };
    let harness = MassCancellationHarness::new(INVOCATIONS, 0x38_173)
        .expect("supports 256 concurrent invocations");
    let quality_for_calls = Arc::clone(&quality);

    // Act
    let report = harness
        .run(move |_, cancellation: CancellationContext| {
            let quality = Arc::clone(&quality_for_calls);
            let request = request.clone();
            async move {
                let context = NodeContext::new();
                let operation_context = context.clone();
                let mut operation = tokio::spawn(async move {
                    quality
                        .evaluate(&operation_context, request)
                        .await
                        .map(|_| ())
                        .map_err(|_| OperatorError::new("QUALITY_TEST", "quality failed"))
                });
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => {
                        context.cancellation.cancel();
                        operation.abort();
                        let _ = operation.await;
                        Err(OperatorError::cancelled())
                    }
                    result = &mut operation => match result {
                        Ok(result) => result,
                        Err(_) => Err(OperatorError::cancelled()),
                    }
                }
            }
        })
        .await;

    // Assert
    assert_eq!(report.started, INVOCATIONS);
    assert_eq!(report.cancelled, INVOCATIONS, "{report:?}");
    assert_eq!(report.failed, 0, "{report:?}");
    assert!(report.is_clean(), "{report:?}");
}

#[tokio::test]
async fn load_digest_conflict_stale_fence_and_abort_preserve_destination() {
    // Arrange
    let Some(fixture) = PostgresFixture::start().await else {
        return;
    };
    fixture.prepare().await;
    query("INSERT INTO public.data_plane_source (id, value) VALUES (1, 'first')")
        .execute(&fixture.observer)
        .await
        .expect("insert source row");
    let artifacts = Arc::new(MemoryArtifactStore::default());
    let provider = fixture.provider(Arc::clone(&artifacts));
    let context = NodeContext::new();
    let schema_fingerprint = format!("sha256:{}", "a".repeat(64));
    let initial_artifact = provider
        .extract_with_context(
            &context,
            sql_request(
                "source",
                "SELECT id, value FROM public.data_plane_source ORDER BY id",
                &schema_fingerprint,
            ),
        )
        .await
        .expect("extract initial artifact");
    let different_artifact = provider
        .extract_with_context(
            &context,
            sql_request(
                "source",
                "SELECT 2::BIGINT AS id, 'different'::TEXT AS value",
                &schema_fingerprint,
            ),
        )
        .await
        .expect("extract artifact with different digest");
    let initial = load_request(
        "data_plane-conflict-base",
        "public.data_plane_target",
        &schema_fingerprint,
        1,
    );
    provider
        .begin_load_with_context(&context, initial.clone())
        .await
        .expect("begin initial load");
    provider
        .write_load_with_context(&context, initial.clone(), initial_artifact)
        .await
        .expect("stage initial load");
    provider
        .commit_load_with_context(&context, initial.clone())
        .await
        .expect("commit initial load");

    // Act
    provider
        .begin_load_with_context(&context, initial.clone())
        .await
        .expect("begin repeated batch with a different digest");
    provider
        .write_load_with_context(&context, initial.clone(), different_artifact.clone())
        .await
        .expect("stage conflicting digest");
    let digest_conflict = provider
        .commit_load_with_context(&context, initial)
        .await
        .expect_err("same batch key with another digest conflicts");

    let stale = load_request(
        "data_plane-stale-owner",
        "public.data_plane_target",
        &schema_fingerprint,
        1,
    );
    provider
        .begin_load_with_context(&context, stale.clone())
        .await
        .expect("register stale owner's token before reclaim");
    provider
        .write_load_with_context(&context, stale.clone(), different_artifact.clone())
        .await
        .expect("stage stale owner's batch");
    let reclaimed = load_request(
        "data_plane-reclaimed-owner",
        "public.data_plane_target",
        &schema_fingerprint,
        2,
    );
    provider
        .begin_load_with_context(&context, reclaimed.clone())
        .await
        .expect("reclaim destination with a newer fencing token");
    provider
        .write_load_with_context(&context, reclaimed.clone(), different_artifact)
        .await
        .expect("stage reclaimed owner's batch");
    let stale_fence = provider
        .commit_load_with_context(&context, stale)
        .await
        .expect_err("stale owner cannot commit after reclaim");
    provider
        .abort_load_with_context(&context, reclaimed.clone())
        .await
        .expect("abort reclaimed owner's staged batch");
    let destination_rows: i64 = query_scalar("SELECT count(*) FROM public.data_plane_target")
        .fetch_one(&fixture.observer)
        .await
        .expect("read destination rows after conflict and abort");
    let aborted_staging_rows: i64 =
        query_scalar("SELECT count(*) FROM public.flektor_load_staging_rows WHERE batch_key = $1")
            .bind(&reclaimed.batch_key)
            .fetch_one(&fixture.observer)
            .await
            .expect("check aborted staging rows");
    let aborted_staging_batches: i64 = query_scalar(
        "SELECT count(*) FROM public.flektor_load_staging_batches WHERE batch_key = $1",
    )
    .bind(&reclaimed.batch_key)
    .fetch_one(&fixture.observer)
    .await
    .expect("check aborted staging batch");
    query("INSERT INTO public.flektor_load_staging_batches (batch_key, destination, target_table, fencing_token, schema_fingerprint, content_digest, bytes_written, rows_written, staged_at) VALUES ('data_plane-orphaned-staging', 'destination', 'public.data_plane_target', 2, $1, 'sha256:orphaned', 32, 1, now() - interval '2 days')")
        .bind(&schema_fingerprint)
        .execute(&fixture.observer)
        .await
        .expect("seed expired staging batch");
    query("INSERT INTO public.flektor_load_staging_rows (batch_key, row_ordinal, row_data) VALUES ('data_plane-orphaned-staging', 0, '{\"id\": 9, \"value\": \"orphan\"}'::jsonb)")
        .execute(&fixture.observer)
        .await
        .expect("seed expired staging row");
    provider
        .begin_load_with_context(
            &context,
            load_request(
                "data_plane-trigger-staging-cleanup",
                "public.data_plane_target",
                &schema_fingerprint,
                2,
            ),
        )
        .await
        .expect("load begin removes expired staging batches");
    let expired_staging_count: i64 = query_scalar("SELECT count(*) FROM public.flektor_load_staging_batches WHERE batch_key = 'data_plane-orphaned-staging'")
        .fetch_one(&fixture.observer)
        .await
        .expect("check expired staging cleanup");

    // Assert
    assert!(
        matches!(digest_conflict, CoreError::Structured(error) if error.code == "DATA_CONFLICT")
    );
    assert!(matches!(stale_fence, CoreError::Structured(error) if error.code == "DATA_CONFLICT"));
    assert_eq!(destination_rows, 1);
    assert_eq!(aborted_staging_rows, 0);
    assert_eq!(aborted_staging_batches, 0);
    assert_eq!(expired_staging_count, 0);
}

#[tokio::test]
async fn denied_egress_and_invalid_credentials_fail_without_disclosure() {
    // Arrange
    let Some(fixture) = PostgresFixture::start().await else {
        return;
    };
    fixture.prepare().await;
    let artifacts = Arc::new(MemoryArtifactStore::default());
    let context = NodeContext::new();
    let schema_fingerprint = format!("sha256:{}", "a".repeat(64));
    let denied_policy = Arc::new(PolicyEgressAuthorizer::new(
        EgressPolicy::default(),
        LoopbackResolver,
    ));
    let denied_provider =
        fixture.configured_provider(Arc::clone(&artifacts), fixture.dsn.clone(), denied_policy);
    let request = sql_request(
        "source",
        "SELECT id, value FROM public.data_plane_source ORDER BY id",
        &schema_fingerprint,
    );

    // Act
    let denied = denied_provider
        .extract_with_context(&context, request.clone())
        .await
        .expect_err("egress denial prevents a database connection");
    let secret_sentinel = "data_plane-invalid-password-sentinel";
    let wrong_dsn = fixture.dsn.replace(
        "postgres:postgres@",
        &format!("postgres:{secret_sentinel}@"),
    );
    let credential_provider = fixture.configured_provider(artifacts, wrong_dsn, fixture.egress());
    let credential_error = credential_provider
        .extract_with_context(&context, request)
        .await
        .expect_err("invalid database credentials fail without connecting successfully");
    let denied_debug = format!("{denied:?}");
    let credential_debug = format!("{credential_error:?}");
    let redaction_probe = RedactionProbe::new([TEST_PASSWORD, secret_sentinel, "SELECT id, value"]);

    // Assert
    assert!(matches!(denied, CoreError::Structured(error) if error.code == "EGRESS_DENIED"));
    assert!(matches!(credential_error, CoreError::Structured(_)));
    redaction_probe
        .assert_absent(&denied_debug)
        .expect("egress failures omit credentials and queries");
    redaction_probe
        .assert_absent(&credential_debug)
        .expect("credential failures omit credentials and queries");
}

#[tokio::test]
async fn empty_window_suspend_and_fail_retention_follow_configured_policies() {
    // Arrange
    let Some(fixture) = PostgresFixture::start().await else {
        return;
    };
    fixture.prepare().await;
    let artifacts = Arc::new(MemoryArtifactStore::default());
    let provider = Arc::new(fixture.provider(artifacts));
    let cdc = PostgresCdcSource::new(Arc::clone(&provider));
    let context = NodeContext::new();
    let empty_request = CdcWindowCapabilityRequest {
        subscription_id: "subscription-empty".into(),
        pipeline_id: "pipeline-empty".into(),
        source_profile: "source".into(),
        shard: "shard-empty".into(),
        max_changes: 50,
        retention_policy: RetentionPolicy::Fail,
        empty_window: EmptyWindowPolicy::Suspend,
    };

    // Act
    let empty = cdc
        .read_window(&context, empty_request)
        .await
        .expect("empty window follows suspend policy");
    query("SELECT pg_catalog.pg_drop_replication_slot('flektor_data_plane_slot')")
        .execute(&fixture.observer)
        .await
        .expect("remove slot to simulate unavailable retained position");
    let retention_error = cdc
        .read_window(
            &context,
            CdcWindowCapabilityRequest {
                subscription_id: "subscription-retention-fail".into(),
                pipeline_id: "pipeline-retention-fail".into(),
                source_profile: "source".into(),
                shard: "shard-retention-fail".into(),
                max_changes: 50,
                retention_policy: RetentionPolicy::Fail,
                empty_window: EmptyWindowPolicy::Complete,
            },
        )
        .await
        .expect_err("fail policy surfaces lost retention without recreating the slot");
    let slot_exists: bool = query_scalar("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = 'flektor_data_plane_slot')")
        .fetch_one(&fixture.observer)
        .await
        .expect("check slot after fail policy");
    let pending_gap_count: i64 = query_scalar("SELECT count(*) FROM public.flektor_cdc_retention_gaps WHERE subscription_id = 'subscription-retention-fail' AND pending_recovery")
        .fetch_one(&fixture.observer)
        .await
        .expect("check fail-policy gap record");

    // Assert
    assert_eq!(empty.cdc.change_count, 0);
    assert_eq!(
        empty.cdc.empty_window_outcome,
        Some(EmptyWindowOutcome::Suspend)
    );
    assert!(
        matches!(retention_error, CoreError::Structured(error) if error.code == "DATA_CONFLICT")
    );
    assert!(!slot_exists);
    assert_eq!(pending_gap_count, 0);
}

#[tokio::test]
async fn missing_logical_slot_is_recorded_and_recreated_by_skip_policy() {
    // Arrange
    let Some(fixture) = PostgresFixture::start().await else {
        return;
    };
    fixture.prepare().await;
    let artifacts = Arc::new(MemoryArtifactStore::default());
    let provider = Arc::new(fixture.provider(Arc::clone(&artifacts)));
    let cdc = PostgresCdcSource::new(Arc::clone(&provider));
    let context = NodeContext::new();
    let request = CdcWindowCapabilityRequest {
        subscription_id: "subscription-gap".into(),
        pipeline_id: "pipeline-gap".into(),
        source_profile: "source".into(),
        shard: "shard-gap".into(),
        max_changes: 50,
        retention_policy: RetentionPolicy::SkipWithRecord,
        empty_window: EmptyWindowPolicy::Suspend,
    };
    query("SELECT pg_catalog.pg_drop_replication_slot('flektor_data_plane_slot')")
        .execute(&fixture.observer)
        .await
        .expect("remove slot to simulate retention gap");

    // Act
    let recovered = cdc
        .read_window(&context, request)
        .await
        .expect("skip policy records gap and installs a fresh slot");
    let gap_count: i64 = query_scalar("SELECT count(*) FROM public.flektor_cdc_retention_gaps WHERE subscription_id = 'subscription-gap' AND pending_recovery")
        .fetch_one(&fixture.observer)
        .await
        .expect("read pending retention-gap count");
    let slot_exists: bool = query_scalar("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = 'flektor_data_plane_slot' AND plugin = 'pgoutput')")
        .fetch_one(&fixture.observer)
        .await
        .expect("check recreated logical slot");

    // Assert
    assert_eq!(recovered.cdc.change_count, 0);
    assert_eq!(gap_count, 1);
    assert!(slot_exists);
}

#[tokio::test]
async fn snapshot_reseed_aligns_snapshot_with_a_new_slot_boundary() {
    // Arrange
    let Some(fixture) = PostgresFixture::start().await else {
        return;
    };
    fixture.prepare().await;
    query("INSERT INTO public.data_plane_source (id, value) VALUES (7, 'snapshot')")
        .execute(&fixture.observer)
        .await
        .expect("seed snapshot row");
    let artifacts = Arc::new(MemoryArtifactStore::default());
    let provider = Arc::new(fixture.provider(Arc::clone(&artifacts)));
    let cdc = PostgresCdcSource::new(Arc::clone(&provider));
    let context = NodeContext::new();
    let request = CdcWindowCapabilityRequest {
        subscription_id: "subscription-reseed".into(),
        pipeline_id: "pipeline-reseed".into(),
        source_profile: "source".into(),
        shard: "shard-reseed".into(),
        max_changes: 50,
        retention_policy: RetentionPolicy::ReseedFromSnapshot,
        empty_window: EmptyWindowPolicy::Complete,
    };
    query("SELECT pg_catalog.pg_drop_replication_slot('flektor_data_plane_slot')")
        .execute(&fixture.observer)
        .await
        .expect("remove slot to simulate retention gap");

    // Act
    let reseed = cdc
        .read_window(&context, request)
        .await
        .expect("snapshot reseed creates a consistent new slot boundary");
    let mut artifact_stream = artifacts
        .open_read(&context, &reseed.artifact)
        .await
        .expect("read reseed artifact");
    let mut bytes = Vec::new();
    while let Some(chunk) = artifact_stream
        .try_next()
        .await
        .expect("read reseed artifact chunk")
    {
        bytes.extend_from_slice(&chunk);
    }
    let rows: Vec<Value> = serde_json::from_slice(&bytes).expect("decode reseed artifact");
    let slot_confirmed: String = query_scalar("SELECT confirmed_flush_lsn::text FROM pg_catalog.pg_replication_slots WHERE slot_name = 'flektor_data_plane_slot'")
        .fetch_one(&fixture.observer)
        .await
        .expect("read recreated slot boundary");

    // Assert
    assert_eq!(rows, vec![json!({"id": 7, "value": "snapshot"})]);
    assert_eq!(slot_confirmed, reseed.batch.end_position.watermark);
    assert!(reseed.batch.start_position.watermark <= reseed.batch.end_position.watermark);
}

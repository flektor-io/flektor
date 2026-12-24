#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{process::Command, time::Duration};

use flektor_contracts::domain::{context::NodeContext, error::CoreError};
use flektor_contracts::ports::{BLOB_SCHEMA_VERSION, BlobRef};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresBlobReferenceRegistry, PostgresModule, PostgresOptions, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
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
        eprintln!(
            "SKIP PostgreSQL blob-reference tests: set FLEKTOR_TEST_SERVICES=1 to run services"
        );
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL blob-reference tests: Docker is unavailable");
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
                .with(PostgresModule::Artifacts),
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

#[tokio::test]
async fn blob_upload_payload_is_recovered_before_the_reference_is_exposed() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let ready = storage
        .verify_ready()
        .await
        .expect("verify migration checksums");
    let catalog_table_present: bool = sqlx::query_scalar(
        "SELECT to_regclass('public.flektor_object_catalog_entries') IS NOT NULL",
    )
    .fetch_one(storage.pool())
    .await
    .expect("check catalog table");
    let artifact_tables_present: bool = sqlx::query_scalar(
        "SELECT to_regclass('public.flektor_s3_artifacts') IS NOT NULL
            AND to_regclass('public.flektor_s3_artifact_pins') IS NOT NULL
            AND to_regclass('public.flektor_s3_snapshots') IS NOT NULL
            AND to_regclass('public.flektor_s3_artifact_uploads') IS NOT NULL",
    )
    .fetch_one(storage.pool())
    .await
    .expect("check artifact tables");
    let context = NodeContext::new();
    let registry = PostgresBlobReferenceRegistry::new(storage).expect("selected schema module");
    let bytes = b"durable object payload";
    let reference = BlobRef {
        hash: BlobRef::content_hash(bytes),
        size: bytes.len() as u64,
        location: "s3://bucket/objects/sha256-content".into(),
        content_type: "application/octet-stream".into(),
        schema_version: BLOB_SCHEMA_VERSION,
    };

    // Act
    registry
        .register_pending_with_payload(&context, &reference, Some(bytes))
        .await
        .expect("stage payload with the upload obligation");
    registry
        .register_pending_with_payload(&context, &reference, Some(bytes))
        .await
        .expect("repeat reference registration idempotently");
    let hidden_before_upload = registry
        .lookup_available(&context, &reference.hash)
        .await
        .expect("check pending reference");
    let interrupted_upload = registry
        .lease_uploads(&context, "object-relay-a", Duration::ZERO, 4)
        .await
        .expect("claim first upload obligation");
    let recovered_upload = registry
        .lease_uploads(&context, "object-relay-b", Duration::from_secs(30), 4)
        .await
        .expect("recover obligation after worker interruption");
    let confirmed_upload = BlobRef {
        hash: BlobRef::content_hash(bytes),
        size: u64::try_from(bytes.len()).expect("blob size fits u64"),
        location: recovered_upload[0].reference.location.clone(),
        content_type: recovered_upload[0].reference.content_type.clone(),
        schema_version: BLOB_SCHEMA_VERSION,
    };
    let stale_completion = registry
        .complete_upload(
            &context,
            &reference.hash,
            &interrupted_upload[0].delivery_token,
            &confirmed_upload,
        )
        .await;
    registry
        .complete_upload(
            &context,
            &reference.hash,
            &recovered_upload[0].delivery_token,
            &confirmed_upload,
        )
        .await
        .expect("confirm object upload");
    let exposed = registry
        .lookup_available(&context, &reference.hash)
        .await
        .expect("look up uploaded reference")
        .expect("uploaded reference is available");
    registry
        .complete_upload(
            &context,
            &reference.hash,
            &interrupted_upload[0].delivery_token,
            &confirmed_upload,
        )
        .await
        .expect("retry uncertain successful completion");
    let no_remaining_obligations = registry
        .lease_uploads(&context, "object-relay-c", Duration::from_secs(30), 4)
        .await
        .expect("check completed upload queue");

    // Assert
    assert!(hidden_before_upload.is_none());
    assert!(
        ready
            .installed
            .iter()
            .any(|installed| installed.module == PostgresModule::Artifacts)
    );
    assert!(ready.checksums_valid && ready.privileges_valid);
    assert!(catalog_table_present);
    assert!(artifact_tables_present);
    assert_eq!(interrupted_upload.len(), 1);
    assert_eq!(recovered_upload.len(), 1);
    assert_eq!(interrupted_upload[0].reference, reference);
    assert_eq!(recovered_upload[0].reference, reference);
    assert_eq!(
        recovered_upload[0].payload.as_deref(),
        Some(bytes.as_slice())
    );
    assert_eq!(recovered_upload[0].attempt, 2);
    assert!(recovered_upload[0].delivery_token.0 > interrupted_upload[0].delivery_token.0);
    assert!(matches!(stale_completion, Err(CoreError::InvalidFencing)));
    assert_eq!(exposed, reference);
    assert!(no_remaining_obligations.is_empty());
}

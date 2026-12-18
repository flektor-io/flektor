use flektor_host::storage_postgres_implementation::{
    PostgresDurableActivationStore, PostgresMigrator, PostgresOptions, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_sdk::testing::conformance::assert_durable_activation_conformance;
use testcontainers_modules::{postgres::Postgres, testcontainers::runners::AsyncRunner};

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
async fn postgres_activation_authority_passes_shared_external_conformance() {
    if std::env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL activation conformance: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !std::process::Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL activation conformance: Docker is unavailable");
        return;
    }

    // Arrange
    let container = Postgres::default().start().await.expect("start PostgreSQL");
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
        .expect("apply PostgreSQL schema");
    let authority = PostgresDurableActivationStore::new(storage.pool().clone());

    // Act
    assert_durable_activation_conformance(&authority).await;

    // Assert
    let activation_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM flektor_durable_activations
         WHERE activation_id LIKE 'adapter-conformance-%'",
    )
    .fetch_one(storage.pool())
    .await
    .expect("read conformance activations");
    assert!(activation_count > 0);
    storage.pool().close().await;
}

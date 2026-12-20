use flektor_host::storage_postgres_implementation::{
    PostgresMigrator, PostgresOptions, PostgresStateStore, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_sdk::adapters::state::{
    ExecutionRef, NodeContext, StateKey, StateMutation, StateOperation, StateScope,
    StateStorePort,
};
use flektor_sdk::host::ports::CoreError;
use flektor_sdk::plugins::api::{OperatorError, SecretHandleResolver};
use flektor_sdk::testing::conformance::assert_state_store_conformance;
use serde_json::{Map, json};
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
async fn postgres_state_store_passes_shared_state_conformance() {
    if std::env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL state conformance: set FLEKTOR_TEST_SERVICES=1");
        return;
    }
    if !std::process::Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL state conformance: Docker is unavailable");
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
    let pool = storage.pool().clone();
    PostgresMigrator::new(pool.clone())
        .migrate()
        .await
        .expect("apply PostgreSQL schema");
    let store = PostgresStateStore::new(storage);

    // Act
    assert_state_store_conformance(&store).await;
    let context = NodeContext::new();
    let scope = StateScope::Execution(
        ExecutionRef::new("postgres-state-revision", "run-0").expect("state scope"),
    );
    let key = StateKey::user("durable-revision").expect("state key");
    let first = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value: json!({"version": 1}),
                    expected_revision: Some(0),
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("write initial state");
    let cleared = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Clear {
                    key: key.clone(),
                    expected_revision: Some(first.revision),
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("clear state");
    let stale_recreation = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value: json!({"version": "stale"}),
                    expected_revision: Some(0),
                }],
                fencing_token: None,
            },
        )
        .await;
    let recreation = store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key,
                    value: json!({"version": 2}),
                    expected_revision: Some(cleared.revision),
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("recreate using the retained revision");
    let scalar_key = StateKey::user("scalar").expect("state key");
    store
        .apply(
            &context,
            StateMutation {
                scope: scope.clone(),
                operations: vec![StateOperation::Set {
                    key: scalar_key.clone(),
                    value: json!(5),
                    expected_revision: Some(0),
                }],
                fencing_token: None,
            },
        )
        .await
        .expect("write scalar state");
    let scalar_patch = store
        .apply(
            &context,
            StateMutation {
                scope,
                operations: vec![StateOperation::Patch {
                    key: scalar_key,
                    patch: Map::from_iter([("nested".into(), json!(true))]),
                    expected_revision: None,
                }],
                fencing_token: None,
            },
        )
        .await;

    // Assert
    assert!(matches!(
        stale_recreation,
        Err(CoreError::ExecutionConflict)
    ));
    assert!(recreation.revision > cleared.revision);
    assert!(matches!(
        scalar_patch,
        Err(CoreError::InvalidCommand { .. })
    ));
    pool.close().await;
}

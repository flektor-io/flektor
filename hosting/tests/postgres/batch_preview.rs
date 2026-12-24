#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use chrono::{Duration, SubsecRound, Utc};
use flektor_contracts::domain::context::{ExecutionRef, ProductScope};
use flektor_contracts::ports::{
    BatchAction, BatchExecutionAction, BatchPreviewCompletion, BatchPreviewItem, BatchPreviewPort,
    BatchSelector, BatchStoreError, VisibilityConsistency,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresBatchPreviewStore, PostgresModule, PostgresOptions, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use sqlx::query as SqlxQuery;
use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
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
        eprintln!("SKIP PostgreSQL batch preview: set FLEKTOR_TEST_SERVICES=1");
        return false;
    }
    if !ProcessCommand::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL batch preview: Docker is unavailable");
        return false;
    }
    true
}

#[tokio::test]
async fn batch_preview_store_persists_scope_revision_digest_expiry_and_pages() {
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
    let pool = storage.pool().clone();
    let store = PostgresBatchPreviewStore::new(storage).expect("selected schema module");
    let scope = ProductScope::new("batch-test", "orders", "prod").expect("scope");
    let expires_at = Utc::now() + Duration::minutes(5);
    // PostgreSQL keeps microseconds.
    let unblocks_at = Utc::now().trunc_subsecs(6) + Duration::seconds(30);
    let preview_id = "preview-one";
    store
        .begin_preview(
            &scope,
            preview_id,
            BatchAction::Migrate {
                target_version: "2.0.0".into(),
            },
            &BatchSelector::default(),
            expires_at,
            1,
        )
        .await
        .expect("begin preview");
    let items = [
        BatchPreviewItem {
            execution: ExecutionRef::new("execution-a", "run-0").expect("execution ref"),
            observed_revision: 7,
            eligible: true,
            reason: None,
            action: Some(BatchExecutionAction::Migrate {
                target_version: "2.0.0".into(),
            }),
            warnings: Vec::new(),
            plan_class: Some("requires_transform".into()),
            blocker_codes: Vec::new(),
            unblocks_at: None,
        },
        BatchPreviewItem {
            execution: ExecutionRef::new("execution-b", "run-0").expect("execution ref"),
            observed_revision: 3,
            eligible: true,
            reason: None,
            action: Some(BatchExecutionAction::Migrate {
                target_version: "2.0.0".into(),
            }),
            warnings: Vec::new(),
            plan_class: Some("blocked".into()),
            blocker_codes: vec!["active_lease".into()],
            unblocks_at: Some(unblocks_at),
        },
    ];
    store
        .append_preview_items(&scope, preview_id, &items, 2)
        .await
        .expect("append preview items");
    let consistency = VisibilityConsistency {
        indexed_through: 9,
        read_at: Utc::now(),
        lag_ms: 4,
    };

    // Act
    store
        .complete_preview(BatchPreviewCompletion {
            scope: &scope,
            preview_id,
            digest: &format!("sha256:{}", "a".repeat(64)),
            total: 2,
            eligible: 2,
            ineligible: 0,
            consistency: &consistency,
        })
        .await
        .expect("complete preview");
    SqlxQuery(
        "UPDATE flektor_batch_recovery_preview_items SET ordinal = 2
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND preview_id = $4 AND ordinal = 1",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(preview_id)
    .execute(&pool)
    .await
    .expect("create a sparse ordinal fixture");
    let first_page = store
        .load_preview_page(&scope, preview_id, 0, 1, Utc::now())
        .await
        .expect("load first page");
    let second_page = store
        .load_preview_page(&scope, preview_id, 1, 1, Utc::now())
        .await
        .expect("load second page");
    let beyond_sparse_rows = store
        .load_preview_page(&scope, preview_id, 2, 1, Utc::now())
        .await
        .expect("load page beyond sparse rows");
    let expired = store
        .load_preview(&scope, preview_id, expires_at + Duration::seconds(1))
        .await
        .expect("load expired preview");
    let capacity = store
        .begin_preview(
            &scope,
            "preview-two",
            BatchAction::RestartAsNew,
            &BatchSelector::default(),
            expires_at,
            1,
        )
        .await;

    // Assert
    assert_eq!(
        first_page.summary.digest,
        format!("sha256:{}", "a".repeat(64))
    );
    assert_eq!(
        first_page.summary.consistency.indexed_through,
        consistency.indexed_through
    );
    assert_eq!(
        first_page.summary.consistency.read_at.timestamp_micros(),
        consistency.read_at.timestamp_micros()
    );
    assert_eq!(first_page.summary.consistency.lag_ms, consistency.lag_ms);
    assert_eq!(
        first_page.summary.by_plan_class.get("requires_transform"),
        Some(&1)
    );
    assert_eq!(first_page.summary.by_plan_class.get("blocked"), Some(&1));
    assert_eq!(first_page.items[0].observed_revision, 7);
    assert_eq!(
        first_page.items[0].plan_class.as_deref(),
        Some("requires_transform")
    );
    assert_eq!(first_page.next_offset, Some(1));
    assert_eq!(second_page.items[0].plan_class.as_deref(), Some("blocked"));
    assert_eq!(second_page.items[0].observed_revision, 3);
    assert_eq!(second_page.items[0].blocker_codes, ["active_lease"]);
    assert_eq!(second_page.items[0].unblocks_at, Some(unblocks_at));
    assert_eq!(second_page.next_offset, None);
    assert!(beyond_sparse_rows.items.is_empty());
    assert_eq!(beyond_sparse_rows.next_offset, None);
    assert_eq!(expired, None);
    assert_eq!(capacity, Err(BatchStoreError::Capacity));
}

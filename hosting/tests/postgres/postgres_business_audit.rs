#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_contracts::ports::{
    AuditActor, AuditAppendContext, AuditDurability, AuditError, AuditEventInput, AuditQuery,
    AuditResource, AuditStorePort,
};
use flektor_host::storage_postgres_implementation::{
    PostgresAuditStore, PostgresBase, PostgresModule, PostgresOptions, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_runtime::adapters::conformance::audit::assert_audit_store_conformance;
use futures::future::join_all;
use serde_json::json;
use sqlx::query as SqlxQuery;
use std::collections::BTreeSet;
use std::env::var as EnvVar;
use std::process::Command as ProcessCommand;
use testcontainers_modules::postgres::Postgres;

const CURSOR_KEY: &[u8] = b"audit cursor key of the service test 01";

struct TestSecretResolver(String);

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Ok(self.0.as_bytes().to_vec())
    }
}

fn context(tenant_id: &str) -> AuditAppendContext {
    AuditAppendContext {
        tenant_id: tenant_id.into(),
        producer_id: "payments".into(),
        actor: AuditActor {
            r#type: "service".into(),
            id: "worker".into(),
        },
    }
}

fn event(key: &str, result: &str) -> AuditEventInput {
    AuditEventInput {
        event_key: key.into(),
        event_type: "payment.authorization".into(),
        occurred_at: "2026-09-27T14:20:03Z".into(),
        execution_ref: None,
        node_id: None,
        resource: AuditResource {
            r#type: "payment".into(),
            id: "payment-1".into(),
        },
        action: "authorize".into(),
        result: result.into(),
        attributes: json!({}),
    }
}

#[tokio::test]
async fn postgres_audit_store_appends_once_pages_and_rejects_mutation() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1")
        || !ProcessCommand::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP PostgreSQL business audit: set FLEKTOR_TEST_SERVICES=1 with Docker");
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
        .with_modules(PostgresBase::Minimal.modules().with(PostgresModule::Audit))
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
    let store = PostgresAuditStore::new(storage.clone(), CURSOR_KEY).expect("audit store");

    // Act
    assert_audit_store_conformance(&store, context("acme/conformance/test"), "case").await;
    let receipts = join_all((0..24).map(|index| {
        let key = format!("event-{}", index % 8);
        store.append(context("acme/billing/prod"), event(&key, "succeeded"))
    }))
    .await;
    let conflict = store
        .append(context("acme/billing/prod"), event("event-0", "failed"))
        .await;
    let first = store
        .query(
            "acme/billing/prod",
            AuditQuery {
                page_size: Some(5),
                ..AuditQuery::default()
            },
        )
        .await
        .expect("first page");
    store
        .append(context("acme/billing/prod"), event("late", "succeeded"))
        .await
        .expect("append while paging");
    let next = AuditQuery {
        page_size: Some(5),
        cursor: first.next_cursor.clone(),
        ..AuditQuery::default()
    };
    let second = store
        .query("acme/billing/prod", next.clone())
        .await
        .expect("second page");
    let other_tenant = store.query("acme/billing/stage", next.clone()).await;
    let other_key = PostgresAuditStore::new(storage, b"another audit cursor key of the test 02")
        .expect("audit store")
        .query("acme/billing/prod", next)
        .await;
    let mut mutations = Vec::new();
    for statement in [
        "UPDATE flektor_audit_events SET event_type = 'changed'",
        "DELETE FROM flektor_audit_events",
        "TRUNCATE flektor_audit_events",
        "DELETE FROM flektor_audit_keys",
    ] {
        mutations.push(SqlxQuery(statement).execute(&pool).await.is_err());
    }

    // Assert
    assert_eq!(store.durability(), AuditDurability::Durable);
    let sequences = receipts
        .into_iter()
        .map(|receipt| receipt.expect("append").sequence)
        .collect::<BTreeSet<_>>();
    assert_eq!(sequences, (1..=8).collect());
    assert_eq!(conflict, Err(AuditError::EventConflict));
    let paged = first
        .events
        .iter()
        .chain(&second.events)
        .map(|event| event.sequence)
        .collect::<Vec<_>>();
    assert_eq!(paged, (1..=8).collect::<Vec<_>>());
    assert_eq!(second.next_cursor, None);
    assert_eq!(other_tenant, Err(AuditError::CursorInvalid));
    assert_eq!(other_key, Err(AuditError::CursorInvalid));
    assert_eq!(mutations, [true; 4]);
}

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::env::var as EnvVar;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use flektor_contracts::domain::{
    context::{NodeContext, Principal, ProductScope},
    runtime::{AdminCommandId, QuarantineState},
    workflow::SourceBindingRef,
};
use flektor_contracts::ports::{
    EventEnvelope, IngestReceipt, IngressEnvelope, IngressError, IngressPoisonCode,
    QuarantineListRequest, QuarantinePort, QuarantineReprocessPort, QuarantineReprocessRequest,
    QuarantineStorePort, QuarantinedIngress, RuntimeEventSource,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresModule, PostgresOptions, PostgresQuarantineStore, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use sha2::Digest;
use sqlx::Row;
use testcontainers_modules::postgres::Postgres;

struct TestSecretResolver {
    dsn: String,
}

#[derive(Default)]
struct ReprocessingEventSource {
    calls: AtomicUsize,
    identities: Mutex<Vec<(String, String, u64, String)>>,
}

#[async_trait]
impl RuntimeEventSource for ReprocessingEventSource {
    async fn ingest(
        &self,
        context: &NodeContext,
        binding: SourceBindingRef,
        envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        let delivery_id = envelope.effective_delivery_id()?;
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.identities.lock().expect("identity lock").push((
            binding.binding_id,
            envelope.partition_key,
            envelope.sequence,
            context.execution.principal.subject.clone(),
        ));
        if call == 0 {
            return Err(IngressError::Invalid);
        }
        Ok(IngestReceipt {
            delivery_id,
            duplicate: false,
            delivered_waits: 1,
        })
    }
}

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != "postgres/test-dsn" {
            return Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            ));
        }
        Ok(self.dsn.as_bytes().to_vec())
    }
}

#[tokio::test]
async fn quarantine_receipts_are_idempotent_and_payload_retention_is_bounded() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP PostgreSQL quarantine conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = postgres.get_host().await.expect("PostgreSQL host");
    let port = postgres
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let resolver = TestSecretResolver {
        dsn: format!("postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"),
    };
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::Quarantine),
        )
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS options");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage.migrate_schema().await.expect("migrate PostgreSQL");
    let store = PostgresQuarantineStore::new(storage.clone(), Duration::from_secs(60))
        .expect("configure quarantine retention");
    let request = QuarantinedIngress {
        binding: SourceBindingRef {
            scope: ProductScope::new("org-a", "project-a", "production").expect("scope"),
            binding_id: "source-a".into(),
            revision: 1,
        },
        topic: "flektor-ingress-test".into(),
        partition: 2,
        offset: 41,
        code: IngressPoisonCode::Undecodable,
        payload: b"{invalid".to_vec(),
    };

    // Act
    let first = store
        .quarantine(request.clone())
        .await
        .expect("persist quarantine receipt");
    let duplicate = store
        .quarantine(request.clone())
        .await
        .expect("reuse quarantine receipt");
    let mut changed = request;
    changed.payload = b"different".to_vec();
    let conflict = store.quarantine(changed).await;
    sqlx::query(
        "UPDATE flektor_quarantined_ingress
         SET payload_expires_at = now() - interval '1 second'
         WHERE quarantine_id = $1",
    )
    .bind(&first.quarantine_id)
    .execute(storage.pool())
    .await
    .expect("expire payload in test fixture");
    let expired = store
        .expire_payloads(10)
        .await
        .expect("expire payload bytes");
    let row = sqlx::query(
        "SELECT payload, payload_reference, payload_digest, payload_size, poison_code
         FROM flektor_quarantined_ingress WHERE quarantine_id = $1",
    )
    .bind(&first.quarantine_id)
    .fetch_one(storage.pool())
    .await
    .expect("load quarantine record");

    // Assert
    assert!(!first.duplicate);
    assert!(duplicate.duplicate);
    assert_eq!(first.quarantine_id, duplicate.quarantine_id);
    assert!(conflict.is_err());
    assert_eq!(expired, 1);
    assert!(
        row.try_get::<Option<Vec<u8>>, _>("payload")
            .expect("payload column")
            .is_none()
    );
    assert_eq!(
        row.try_get::<String, _>("payload_reference")
            .expect("payload reference"),
        first.quarantine_id
    );
    assert_eq!(
        row.try_get::<String, _>("payload_digest")
            .expect("payload digest"),
        format!("sha256:{}", hex::encode(sha2::Sha256::digest(b"{invalid")))
    );
    assert_eq!(
        row.try_get::<i64, _>("payload_size").expect("payload size"),
        8
    );
    assert_eq!(
        row.try_get::<String, _>("poison_code")
            .expect("poison code"),
        "UNDECODABLE"
    );
}

#[tokio::test]
async fn quarantine_reprocessing_keeps_original_identity_and_does_not_repeat_completed_commands() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP PostgreSQL quarantine reprocess conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let host = postgres.get_host().await.expect("PostgreSQL host");
    let port = postgres
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let resolver = TestSecretResolver {
        dsn: format!("postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"),
    };
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::Quarantine),
        )
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS options");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage.migrate_schema().await.expect("migrate PostgreSQL");
    let event_source = Arc::new(ReprocessingEventSource::default());
    let store = PostgresQuarantineStore::new(storage.clone(), Duration::from_secs(60))
        .expect("configure quarantine retention")
        .with_event_source(event_source.clone());
    let event = EventEnvelope::new("order.created", Default::default());
    let payload = serde_json::to_vec(&event).expect("serialize event envelope");
    let binding = SourceBindingRef {
        scope: ProductScope::new("org-a", "project-a", "production").expect("scope"),
        binding_id: "source-a".into(),
        revision: 3,
    };
    let first = store
        .quarantine(QuarantinedIngress {
            binding: binding.clone(),
            topic: "flektor-ingress-test".into(),
            partition: 2,
            offset: 41,
            code: IngressPoisonCode::Undecodable,
            payload: payload.clone(),
        })
        .await
        .expect("persist first quarantine record");
    let second = store
        .quarantine(QuarantinedIngress {
            binding,
            topic: "flektor-ingress-test".into(),
            partition: 2,
            offset: 42,
            code: IngressPoisonCode::Undecodable,
            payload,
        })
        .await
        .expect("persist second quarantine record");
    let request = QuarantineReprocessRequest {
        tenant_id: "org-a".into(),
        quarantine_ids: vec![first.quarantine_id, second.quarantine_id],
        command_id: AdminCommandId::new("reprocess-ingress-1").expect("command id"),
        expected_state: QuarantineState::Quarantined,
        expected_revision: 0,
        actor: Principal {
            subject: "operator-1".into(),
            ..Principal::default()
        },
    };

    // Act
    let receipt = store
        .reprocess(request.clone())
        .await
        .expect("reprocess quarantined records");
    let repeated = store
        .reprocess(request)
        .await
        .expect("reuse durable reprocess result");
    let identities = event_source
        .identities
        .lock()
        .expect("identity lock")
        .clone();

    // Assert
    assert_eq!(receipt.revision, 1);
    assert_eq!(receipt.items.len(), 2);
    assert!(
        receipt.items.iter().any(|item| {
            item.state == QuarantineState::Reprocessed && item.failure_code.is_none()
        })
    );
    assert!(receipt.items.iter().any(|item| {
        item.state == QuarantineState::Failed
            && item.failure_code.as_deref() == Some("SCHEMA_MISMATCH")
    }));
    assert_eq!(repeated.items, receipt.items);
    let list = |tenant: &str, state, page_size, after| QuarantineListRequest {
        tenant_id: tenant.into(),
        state,
        page_size,
        after,
    };
    let page = store
        .list(list("org-a", None, 1, None))
        .await
        .expect("list first page");
    let rest = store
        .list(list("org-a", None, 1, page.next_after.clone()))
        .await
        .expect("list second page");
    let failed = store
        .list(list("org-a", Some(QuarantineState::Failed), 100, None))
        .await
        .expect("list failed records");
    let other_tenant = store
        .list(list("org-b", None, 100, None))
        .await
        .expect("list another tenant");
    assert_eq!((page.items.len(), rest.items.len()), (1, 1));
    assert!(rest.next_after.is_none());
    assert_ne!(page.items[0].quarantine_id, rest.items[0].quarantine_id);
    assert_eq!(failed.items.len(), 1);
    assert_eq!(failed.items[0].revision, 1);
    assert!(failed.items[0].payload_available);
    assert!(other_tenant.items.is_empty());
    assert_eq!(event_source.calls.load(Ordering::SeqCst), 2);
    assert_eq!(identities.len(), 2);
    assert!(identities.iter().all(|identity| {
        identity.0 == "source-a"
            && identity.1 == "flektor-ingress-test:2"
            && (identity.2 == 41 || identity.2 == 42)
            && identity.3 == "operator-1"
    }));
}

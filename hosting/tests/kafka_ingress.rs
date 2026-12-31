#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use flektor_contracts::domain::{
    context::{NodeContext, ProductScope},
    error::CoreError,
    workflow::{SourceBinding, SourceBindingRef, SourceBindingTarget},
};
use flektor_contracts::ports::{
    IngestReceipt, IngressEnvelope, IngressError, QuarantinePort, QuarantineReceipt,
    QuarantinedIngress, RuntimeEventSource, SourceBindingRegistryPort,
};
use flektor_host::queue_kafka::{IngestOutcome, KafkaEventSource, KafkaOptions};
use flektor_host::storage_postgres_implementation::{
    DEFAULT_INGRESS_QUARANTINE_RETENTION, PostgresBase, PostgresModule, PostgresOptions,
    PostgresQuarantineStore, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use rdkafka::{
    ClientConfig,
    producer::{FutureProducer, FutureRecord},
};
use sha2::{Digest, Sha256};
use sqlx::Row;
use testcontainers_modules::{kafka::apache::Kafka, postgres::Postgres};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

struct TestSecretResolver {
    dsn: String,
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

struct ActiveBindingRegistry {
    binding: SourceBinding,
    enabled: AtomicBool,
    revision: AtomicUsize,
}

#[async_trait]
impl SourceBindingRegistryPort for ActiveBindingRegistry {
    async fn register(
        &self,
        _context: &NodeContext,
        binding: SourceBinding,
    ) -> Result<SourceBinding, CoreError> {
        Ok(binding)
    }

    async fn lookup(
        &self,
        _context: &NodeContext,
        binding: &SourceBindingRef,
    ) -> Result<Option<SourceBinding>, CoreError> {
        let mut current = self.binding.clone();
        current.enabled = self.enabled.load(Ordering::SeqCst);
        current.revision = self.revision.load(Ordering::SeqCst) as u64;
        Ok((current.reference() == *binding).then_some(current))
    }

    async fn active_bindings(
        &self,
        _context: &NodeContext,
    ) -> Result<Vec<SourceBinding>, CoreError> {
        if !self.enabled.load(Ordering::SeqCst) {
            return Ok(Vec::new());
        }
        let mut binding = self.binding.clone();
        binding.revision = self.revision.load(Ordering::SeqCst) as u64;
        Ok(vec![binding])
    }
}

struct RetryOnceEventSource {
    pool: sqlx::PgPool,
    calls: AtomicUsize,
    persisted: Mutex<BTreeSet<String>>,
    binding_revisions: Mutex<Vec<u64>>,
    cancel_after_durable: AtomicBool,
    hold_after_durable: AtomicBool,
    durable_notify: Notify,
    release_ingest: Notify,
}

#[async_trait]
impl RuntimeEventSource for RetryOnceEventSource {
    async fn ingest(
        &self,
        context: &NodeContext,
        binding: SourceBindingRef,
        envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        self.binding_revisions
            .lock()
            .expect("binding revisions lock")
            .push(binding.revision);
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(IngressError::Unavailable);
        }
        let delivery_id = envelope.derived_delivery_id().expect("delivery identity");
        let serialized_event =
            serde_json::to_vec(&envelope.event).map_err(|_| IngressError::Invalid)?;
        let event_digest = format!("sha256:{}", hex::encode(Sha256::digest(serialized_event)));
        let inserted = sqlx::query(
            "INSERT INTO test_durable_ingress_receipts
                (source_id, partition_key, source_sequence, event_digest, activation_count)
             VALUES ($1, $2, $3, $4, 1)
             ON CONFLICT (source_id, partition_key, source_sequence) DO NOTHING",
        )
        .bind(&envelope.source_id)
        .bind(&envelope.partition_key)
        .bind(i64::try_from(envelope.sequence).map_err(|_| IngressError::Invalid)?)
        .bind(&event_digest)
        .execute(&self.pool)
        .await
        .map_err(|_| IngressError::Unavailable)?
        .rows_affected()
            == 1;
        let duplicate = !inserted;
        if duplicate {
            let stored_digest = sqlx::query_scalar::<_, String>(
                "SELECT event_digest FROM test_durable_ingress_receipts
                 WHERE source_id = $1 AND partition_key = $2 AND source_sequence = $3",
            )
            .bind(&envelope.source_id)
            .bind(&envelope.partition_key)
            .bind(i64::try_from(envelope.sequence).map_err(|_| IngressError::Invalid)?)
            .fetch_one(&self.pool)
            .await
            .map_err(|_| IngressError::Unavailable)?;
            if stored_digest != event_digest {
                return Err(IngressError::DigestConflict);
            }
        }
        if inserted {
            self.persisted
                .lock()
                .expect("persisted lock")
                .insert(delivery_id.clone());
            if self.hold_after_durable.swap(false, Ordering::SeqCst) {
                self.durable_notify.notify_one();
                self.release_ingest.notified().await;
            }
            if self.cancel_after_durable.swap(false, Ordering::SeqCst) {
                context.cancellation.cancel();
            }
        }
        Ok(IngestReceipt {
            delivery_id,
            duplicate,
            delivered_waits: 1,
        })
    }
}

struct RecordingQuarantine {
    inner: PostgresQuarantineStore,
    calls: AtomicUsize,
    fail_next: AtomicBool,
    cancel_after_durable: Mutex<Option<CancellationToken>>,
    expiry_calls: AtomicUsize,
    expiry_notify: Notify,
}

#[async_trait]
impl QuarantinePort for RecordingQuarantine {
    async fn quarantine(
        &self,
        request: QuarantinedIngress,
    ) -> Result<QuarantineReceipt, CoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err(CoreError::ExecutionConflict);
        }
        let receipt = self.inner.quarantine(request).await?;
        if let Some(cancellation) = self
            .cancel_after_durable
            .lock()
            .expect("quarantine cancellation lock")
            .take()
        {
            cancellation.cancel();
        }
        Ok(receipt)
    }

    async fn expire_payloads(&self, limit: usize) -> Result<u64, CoreError> {
        let expired = self.inner.expire_payloads(limit).await?;
        self.expiry_calls.fetch_add(1, Ordering::SeqCst);
        self.expiry_notify.notify_one();
        Ok(expired)
    }
}

#[tokio::test]
async fn kafka_ingress_retries_before_ack_and_quarantines_before_committing() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka ingress conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let kafka_host = kafka.get_host().await.expect("Kafka host");
    let kafka_port = kafka.get_host_port_ipv4(9092).await.expect("Kafka port");
    let postgres = Postgres::default().start().await.expect("start PostgreSQL");
    let postgres_host = postgres.get_host().await.expect("PostgreSQL host");
    let postgres_port = postgres
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let resolver = TestSecretResolver {
        dsn: format!(
            "postgres://postgres:postgres@{postgres_host}:{postgres_port}/postgres?sslmode=disable"
        ),
    };
    let postgres_options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(
            PostgresBase::Standard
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
    let storage = PostgresStorage::connect(postgres_options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage.migrate_schema().await.expect("migrate PostgreSQL");
    sqlx::query(
        "CREATE TABLE test_durable_ingress_receipts (
            source_id TEXT NOT NULL,
            partition_key TEXT NOT NULL,
            source_sequence BIGINT NOT NULL,
            event_digest TEXT NOT NULL,
            PRIMARY KEY (source_id, partition_key, source_sequence),
            activation_count INTEGER NOT NULL
         )",
    )
    .execute(storage.pool())
    .await
    .expect("create durable test receipt table");
    let scope = ProductScope::new("org-a", "project-a", "production").expect("scope");
    let binding = SourceBinding {
        scope,
        binding_id: "source-a".into(),
        source_kind: "kafka".into(),
        topic: "flektor-ingress-test".into(),
        revision: 1,
        target: SourceBindingTarget::EventWait {
            event_name: "order.created".into(),
            correlation_key: "order_id".into(),
            catalog_digest: format!("sha256:{}", "a".repeat(64)),
        },
        enabled: true,
    };
    let binding_ref = binding.reference();
    let event_source = Arc::new(RetryOnceEventSource {
        pool: storage.pool().clone(),
        calls: AtomicUsize::new(0),
        persisted: Mutex::new(BTreeSet::new()),
        binding_revisions: Mutex::new(Vec::new()),
        cancel_after_durable: AtomicBool::new(false),
        hold_after_durable: AtomicBool::new(false),
        durable_notify: Notify::new(),
        release_ingest: Notify::new(),
    });
    let quarantine = Arc::new(RecordingQuarantine {
        inner: PostgresQuarantineStore::new(storage.clone(), DEFAULT_INGRESS_QUARANTINE_RETENTION)
            .expect("configure quarantine retention"),
        calls: AtomicUsize::new(0),
        fail_next: AtomicBool::new(true),
        cancel_after_durable: Mutex::new(None),
        expiry_calls: AtomicUsize::new(0),
        expiry_notify: Notify::new(),
    });
    let ingress_topic = "flektor-ingress-test";
    let options = KafkaOptions::new(
        format!("{kafka_host}:{kafka_port}"),
        ingress_topic,
        "flektor-ingress-consumers-test",
    );
    let binding_registry = Arc::new(ActiveBindingRegistry {
        binding,
        enabled: AtomicBool::new(true),
        revision: AtomicUsize::new(1),
    });
    let ingress = Arc::new(
        KafkaEventSource::connect(
            options.clone(),
            Some("flektor-internal-jobs-test"),
            event_source.clone(),
            binding_registry.clone(),
            quarantine.clone(),
            &resolver,
        )
        .await
        .expect("connect Kafka event source"),
    );
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", format!("{kafka_host}:{kafka_port}"))
        .create()
        .expect("create Kafka producer");
    let valid_payload =
        r#"{"eventType":"order.created","eventId":"event-1","payload":{"order_id":"o-1"}}"#;
    producer
        .send(
            FutureRecord::to(ingress_topic)
                .payload(valid_payload)
                .key("order-1"),
            Duration::ZERO,
        )
        .await
        .expect("publish valid ingress event");

    // Act
    let context = NodeContext::default();
    let mut first = Vec::new();
    for _attempt in 0..100 {
        first = ingress
            .run_once(&context, &binding_ref, 1)
            .await
            .expect("poll first ingress event");
        if !first.is_empty() {
            break;
        }
    }
    let mut retried = Vec::new();
    for _attempt in 0..100 {
        retried = ingress
            .run_once(&context, &binding_ref, 1)
            .await
            .expect("retry first ingress event");
        if matches!(
            retried.as_slice(),
            [IngestOutcome::Accepted(_) | IngestOutcome::Duplicate(_)]
        ) {
            break;
        }
    }
    producer
        .send(
            FutureRecord::to(ingress_topic)
                .payload("not-json")
                .key("poison"),
            Duration::ZERO,
        )
        .await
        .expect("publish poison ingress event");
    let disabled_payload =
        r#"{"eventType":"order.created","eventId":"event-2","payload":{"order_id":"o-2"}}"#;
    producer
        .send(
            FutureRecord::to(ingress_topic)
                .payload(disabled_payload)
                .key("order-2"),
            Duration::ZERO,
        )
        .await
        .expect("publish event for disabled source");
    let mut quarantine_failure = None;
    for _attempt in 0..100 {
        let result = ingress.run_once(&context, &binding_ref, 1).await;
        if result.is_err() {
            quarantine_failure = Some(result);
            break;
        }
    }
    let mut poison = Vec::new();
    for _attempt in 0..100 {
        poison = ingress
            .run_once(&context, &binding_ref, 1)
            .await
            .expect("poll poison ingress event");
        if !poison.is_empty() {
            break;
        }
    }
    assert!(
        matches!(poison.as_slice(), [IngestOutcome::Quarantined(_)]),
        "poison poll returned {poison:?}"
    );
    binding_registry.enabled.store(false, Ordering::SeqCst);
    let paused = ingress
        .run_once(&context, &binding_ref, 1)
        .await
        .expect("pause disabled binding");
    binding_registry.revision.store(2, Ordering::SeqCst);
    binding_registry.enabled.store(true, Ordering::SeqCst);
    let mut resumed = Vec::new();
    for _attempt in 0..100 {
        resumed = ingress
            .run_once(&context, &binding_ref, 1)
            .await
            .expect("resume reactivated binding");
        if !resumed.is_empty() {
            break;
        }
    }
    let digest_conflict_payload = r#"{"eventType":"order.created","eventId":"event-conflict","payload":{"order_id":"o-conflict"}}"#;
    let digest_conflict_delivery = producer
        .send(
            FutureRecord::to(ingress_topic)
                .payload(digest_conflict_payload)
                .key("order-conflict"),
            Duration::ZERO,
        )
        .await
        .expect("publish event with a reused identity digest");
    sqlx::query(
        "INSERT INTO test_durable_ingress_receipts
            (source_id, partition_key, source_sequence, event_digest, activation_count)
         VALUES ($1, $2, $3, $4, 1)",
    )
    .bind("source-a")
    .bind(format!(
        "{ingress_topic}:{}",
        digest_conflict_delivery.partition
    ))
    .bind(digest_conflict_delivery.offset)
    .bind(format!("sha256:{}", "f".repeat(64)))
    .execute(storage.pool())
    .await
    .expect("seed the same ingress identity with a different digest");
    let mut digest_conflict = Vec::new();
    for _attempt in 0..100 {
        digest_conflict = ingress
            .run_once(&NodeContext::default(), &binding_ref, 1)
            .await
            .expect("quarantine digest conflict");
        if !digest_conflict.is_empty() {
            break;
        }
    }
    let durable_cut_payload =
        r#"{"eventType":"order.created","eventId":"event-3","payload":{"order_id":"o-3"}}"#;
    event_source
        .cancel_after_durable
        .store(true, Ordering::SeqCst);
    producer
        .send(
            FutureRecord::to(ingress_topic)
                .payload(durable_cut_payload)
                .key("order-3"),
            Duration::ZERO,
        )
        .await
        .expect("publish event for receipt/offset cut");
    let cut_context = NodeContext::default();
    let mut receipt_before_ack = None;
    for _attempt in 0..100 {
        let result = ingress.run_once(&cut_context, &binding_ref, 1).await;
        if result.is_err() {
            receipt_before_ack = Some(result);
            break;
        }
    }
    let mut cut_redelivery = Vec::new();
    for _attempt in 0..100 {
        cut_redelivery = ingress
            .run_once(&NodeContext::default(), &binding_ref, 1)
            .await
            .expect("redeliver the durable receipt before offset commit");
        if !cut_redelivery.is_empty() {
            break;
        }
    }
    producer
        .send(
            FutureRecord::to(ingress_topic)
                .payload("not-json-cut")
                .key("poison-cut"),
            Duration::ZERO,
        )
        .await
        .expect("publish poison event for quarantine/offset cut");
    let quarantine_cut_context = NodeContext::default();
    *quarantine
        .cancel_after_durable
        .lock()
        .expect("quarantine cancellation lock") = Some(quarantine_cut_context.cancellation.clone());
    let mut quarantine_before_ack = None;
    for _attempt in 0..100 {
        let result = ingress
            .run_once(&quarantine_cut_context, &binding_ref, 1)
            .await;
        if result.is_err() {
            quarantine_before_ack = Some(result);
            break;
        }
    }
    let mut quarantine_redelivery = Vec::new();
    for _attempt in 0..100 {
        quarantine_redelivery = ingress
            .run_once(&NodeContext::default(), &binding_ref, 1)
            .await
            .expect("redeliver durable quarantine before offset commit");
        if !quarantine_redelivery.is_empty() {
            break;
        }
    }
    let stored = sqlx::query(
        "SELECT poison_code, payload_size, payload_reference, payload_digest
         FROM flektor_quarantined_ingress WHERE poison_code = 'UNDECODABLE'",
    )
    .fetch_one(storage.pool())
    .await
    .expect("read quarantine receipt");
    let digest_conflict_record = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM flektor_quarantined_ingress
         WHERE poison_code = 'DIGEST_CONFLICT'",
    )
    .fetch_one(storage.pool())
    .await
    .expect("read digest conflict quarantine receipt");
    let undecodable_receipts = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM flektor_quarantined_ingress
         WHERE poison_code = 'UNDECODABLE'",
    )
    .fetch_one(storage.pool())
    .await
    .expect("read undecodable quarantine receipts");
    let receipt_rows = sqlx::query(
        "SELECT COUNT(*) AS receipts, SUM(activation_count) AS activations
         FROM test_durable_ingress_receipts",
    )
    .fetch_one(storage.pool())
    .await
    .expect("read durable ingress receipt count");

    sqlx::query(
        "UPDATE flektor_quarantined_ingress
         SET payload_expires_at = now() - interval '1 second'
         WHERE poison_code = 'UNDECODABLE' AND payload_size = 8",
    )
    .execute(storage.pool())
    .await
    .expect("expire the first poison payload for the lifecycle sweep");
    let expiry_swept = quarantine.expiry_notify.notified();
    tokio::pin!(expiry_swept);
    let lifecycle_context = NodeContext::default();
    event_source
        .hold_after_durable
        .store(true, Ordering::SeqCst);
    let lifecycle = ingress.managed_resource(lifecycle_context, binding_ref.clone(), 1);
    lifecycle.start().expect("start managed Kafka ingress");
    TimeTimeout(Duration::from_secs(10), &mut expiry_swept)
        .await
        .expect("run the managed quarantine retention sweep");
    lifecycle
        .health()
        .await
        .expect("managed Kafka ingress is healthy");
    let lifecycle_payload =
        r#"{"eventType":"order.created","eventId":"event-4","payload":{"order_id":"o-4"}}"#;
    let durable_lifecycle_receipt = event_source.durable_notify.notified();
    tokio::pin!(durable_lifecycle_receipt);
    producer
        .send(
            FutureRecord::to(ingress_topic)
                .payload(lifecycle_payload)
                .key("order-4"),
            Duration::ZERO,
        )
        .await
        .expect("publish event for managed lifecycle shutdown");
    TimeTimeout(Duration::from_secs(10), &mut durable_lifecycle_receipt)
        .await
        .expect("persist the in-flight Host ingress receipt");
    lifecycle.quiesce();
    let shutdown_resource = Arc::clone(&lifecycle);
    let shutdown =
        tokio::spawn(async move { shutdown_resource.shutdown(Duration::from_secs(10)).await });
    TaskYieldNow().await;
    assert!(
        !shutdown.is_finished(),
        "shutdown returned before the in-flight receipt completed"
    );
    event_source.release_ingest.notify_one();
    TimeTimeout(Duration::from_secs(10), shutdown)
        .await
        .expect("managed ingress shutdown deadline")
        .expect("managed ingress shutdown task")
        .expect("wait for the confirmed ingress receipt");
    let expired_payload = sqlx::query_scalar::<_, Option<Vec<u8>>>(
        "SELECT payload FROM flektor_quarantined_ingress
         WHERE poison_code = 'UNDECODABLE' AND payload_size = 8",
    )
    .fetch_one(storage.pool())
    .await
    .expect("read expired quarantine payload");
    let final_receipt_count =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM test_durable_ingress_receipts")
            .fetch_one(storage.pool())
            .await
            .expect("read receipts after Host shutdown");

    // Assert
    assert!(matches!(first.as_slice(), [IngestOutcome::Retry(_)]));
    assert!(
        matches!(retried.as_slice(), [IngestOutcome::Accepted(_)]),
        "retry polling returned {retried:?} after first poll {first:?}"
    );
    assert!(quarantine_failure.is_some_and(|result| result.is_err()));
    assert!(matches!(poison.as_slice(), [IngestOutcome::Quarantined(_)]));
    assert!(matches!(paused.as_slice(), [IngestOutcome::Paused]));
    assert!(matches!(resumed.as_slice(), [IngestOutcome::Accepted(_)]));
    assert_eq!(event_source.calls.load(Ordering::SeqCst), 7);
    assert_eq!(
        event_source.persisted.lock().expect("persisted lock").len(),
        4
    );
    assert_eq!(
        event_source
            .binding_revisions
            .lock()
            .expect("binding revisions lock")
            .as_slice(),
        [1, 1, 2, 2, 2, 2, 2]
    );
    assert!(matches!(
        digest_conflict.as_slice(),
        [IngestOutcome::Quarantined(_)]
    ));
    assert_eq!(digest_conflict_record, 1);
    assert!(receipt_before_ack.is_some_and(|result| result.is_err()));
    assert!(matches!(
        cut_redelivery.as_slice(),
        [IngestOutcome::Duplicate(_)]
    ));
    assert!(quarantine_before_ack.is_some_and(|result| result.is_err()));
    assert!(matches!(
        quarantine_redelivery.as_slice(),
        [IngestOutcome::Quarantined(receipt)] if receipt.duplicate
    ));
    assert_eq!(
        receipt_rows
            .try_get::<i64, _>("receipts")
            .expect("receipt count"),
        4
    );
    assert_eq!(
        receipt_rows
            .try_get::<i64, _>("activations")
            .expect("activation count"),
        4
    );
    assert_eq!(quarantine.calls.load(Ordering::SeqCst), 5);
    assert_eq!(undecodable_receipts, 2);
    assert!(expired_payload.is_none());
    assert_eq!(quarantine.expiry_calls.load(Ordering::SeqCst), 1);
    assert_eq!(final_receipt_count, 5);
    assert_eq!(
        stored.try_get::<String, _>("poison_code").expect("code"),
        "UNDECODABLE"
    );
    assert_eq!(stored.try_get::<i64, _>("payload_size").expect("size"), 8);
    assert!(
        stored
            .try_get::<String, _>("payload_reference")
            .expect("reference")
            .starts_with("sha256:")
    );
    assert!(
        stored
            .try_get::<String, _>("payload_digest")
            .expect("digest")
            .starts_with("sha256:")
    );
}

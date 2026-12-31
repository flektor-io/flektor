//! The `jobQueue` and `eventSources` sections of the Host options against real services.

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env;
use std::sync::Arc;
use std::time::Duration;

use flektor_contracts::domain::context::{NodeContext, ProductScope};
use flektor_contracts::domain::workflow::{SourceBinding, SourceBindingTarget};
use flektor_contracts::ports::SourceBindingRegistryPort;
use flektor_host::storage_postgres_implementation::{PostgresOptions, PostgresStorage};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_runtime::source_ingress::DurableSourceBindingRegistry;
use flektor_sdk::client::{Flektor, HostOptions, Scope};
use flektor_sdk::host::{HostDurabilityOptions, HostStorage};
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde_json::json;
use sqlx::Row;
use testcontainers_modules::kafka::apache::Kafka;
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{
    ContainerRequest, CopyTargetOptions, GenericImage, ImageExt,
};
use tokio::time::{interval, timeout};

fn postgres_tls_image() -> ContainerRequest<GenericImage> {
    GenericImage::new("postgres", "17-alpine")
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_entrypoint("/bin/sh")
        .with_exposed_port(5432.tcp())
        .with_env_var("POSTGRES_USER", "postgres")
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "postgres")
        .with_cmd([
            "-ec",
            r#"
                mkdir -p /var/lib/postgresql/data
                chown postgres:postgres /var/lib/postgresql/data
                chmod 700 /var/lib/postgresql/data
                chown postgres:postgres /tmp/flektor-server-cert.pem /tmp/flektor-server-key.pem
                chmod 600 /tmp/flektor-server-key.pem
                printf '%s' "$POSTGRES_PASSWORD" > /tmp/flektor-pg-password
                chown postgres:postgres /tmp/flektor-pg-password
                gosu postgres initdb -D /var/lib/postgresql/data --username=postgres --pwfile=/tmp/flektor-pg-password --auth-host=scram-sha-256
                rm /tmp/flektor-pg-password
                printf '\nhostssl all all all scram-sha-256\n' >> /var/lib/postgresql/data/pg_hba.conf
                exec gosu postgres postgres -D /var/lib/postgresql/data -c listen_addresses='*' -c ssl=on -c ssl_cert_file=/tmp/flektor-server-cert.pem -c ssl_key_file=/tmp/flektor-server-key.pem
            "#,
        ])
        .with_copy_to(
            CopyTargetOptions::new("/tmp/flektor-server-cert.pem").with_mode(0o644),
            include_bytes!("../../../connectors/sql/provider/tests/fixtures/postgres-tls/server-cert.pem")
                .to_vec(),
        )
        .with_copy_to(
            CopyTargetOptions::new("/tmp/flektor-server-key.pem").with_mode(0o600),
            include_bytes!("../../../connectors/sql/provider/tests/fixtures/postgres-tls/server-key.pem")
                .to_vec(),
        )
}

struct Dsn(String);

impl SecretHandleResolver for Dsn {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Ok(self.0.clone().into_bytes())
    }
}

#[tokio::test]
async fn host_options_run_jobs_and_quarantine_poison_events_through_kafka() {
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP Kafka Host sections: set FLEKTOR_TEST_SERVICES=1 to run services");
        return;
    }
    // Arrange
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let brokers = format!(
        "127.0.0.1:{}",
        kafka.get_host_port_ipv4(9092).await.expect("Kafka port")
    );
    let postgres = postgres_tls_image()
        .start()
        .await
        .expect("start PostgreSQL");
    let port = postgres
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let certificate = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../connectors/sql/provider/tests/fixtures/postgres-tls/ca-cert.pem"
    );
    let dsn = format!(
        "postgres://postgres:postgres@127.0.0.1:{port}/postgres?sslmode=verify-full&sslrootcert={certificate}"
    );
    let resolver: Arc<dyn SecretHandleResolver> = Arc::new(Dsn(dsn.clone()));
    let durability: HostDurabilityOptions = serde_json::from_value(json!({
        "backend": "postgres",
        "connection": { "type": "secret_ref", "ref": "postgres/test-dsn" },
        "modules": ["quarantine"]
    }))
    .expect("durability options");
    HostStorage::migrate(&durability, Some(resolver.as_ref()))
        .await
        .expect("apply migrations");
    let scope = json!({ "organization": "acme", "project": "orders", "environment": "test" });
    let options: HostOptions = serde_json::from_value(json!({
        "durability": durability,
        "jobQueue": {
            "backend": "kafka", "bootstrapServers": brokers, "topic": "flektor.jobs",
            "groupId": "flektor-test"
        },
        "eventSources": [{
            "backend": "kafka", "name": "orders", "bootstrapServers": brokers,
            "topic": "orders.events", "groupId": "flektor-orders", "scope": scope,
            "topology": { "partitions": 1, "replicationFactor": 1, "retentionMs": 3_600_000 }
        }]
    }))
    .expect("Host options");

    // Act
    let host = Flektor::builder(Scope::new("acme", "orders", "test"))
        .options(options)
        .secret_handle_resolver(Arc::clone(&resolver))
        .build()
        .await
        .expect("compose the Kafka sections");
    let registration = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "kafka-sections", "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "core.end", "input": {"answer": 42}}]
        }))
        .await
        .expect("register workflow");
    let result = timeout(
        Duration::from_secs(60),
        host.run(registration.workflow_id, json!({})),
    )
    .await
    .expect("the job arrives through Kafka");
    let storage =
        PostgresStorage::connect(PostgresOptions::new("postgres/test-dsn"), resolver.as_ref())
            .await
            .expect("connect to storage");
    DurableSourceBindingRegistry::new(Arc::new(storage))
        .register(
            &NodeContext::new(),
            SourceBinding {
                scope: ProductScope::new("acme", "orders", "test").expect("scope"),
                binding_id: "orders".into(),
                source_kind: "kafka".into(),
                topic: "orders.events".into(),
                revision: 1,
                target: SourceBindingTarget::WorkflowTrigger {
                    trigger_id: "orders".into(),
                },
                enabled: true,
            },
        )
        .await
        .expect("register source binding");
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .expect("producer");
    producer
        .send(
            FutureRecord::<(), str>::to("orders.events").payload("not an event"),
            Duration::from_secs(10),
        )
        .await
        .expect("publish poison record");
    let pool = sqlx::PgPool::connect(&dsn).await.expect("pool");
    let quarantined = timeout(Duration::from_secs(60), async {
        let mut poll = interval(Duration::from_millis(200));
        loop {
            poll.tick().await;
            let count: i64 = sqlx::query("SELECT COUNT(*) FROM flektor_quarantined_ingress")
                .fetch_one(&pool)
                .await
                .expect("count quarantined")
                .get(0);
            if count > 0 {
                break count;
            }
        }
    })
    .await;

    // Assert
    assert!(result.is_ok(), "workflow failed: {:?}", result.err());
    assert_eq!(quarantined.expect("the poison record is quarantined"), 1);
    host.close().await.expect("close Host");
}

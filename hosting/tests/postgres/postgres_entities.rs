#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{process::Command, time::Duration};

use flektor_contracts::domain::{
    context::{EntityKey, EntityRef, NodeContext},
    error::CoreError,
    state::FencingToken,
};
use flektor_contracts::{
    entity::{
        CommandCompletion, CommandStatus, EntityCommand, EntityCommandOutboxPort, EntityInboxPort,
        EntityLockRequest, EntityMutation, LockHolder,
    },
    ports::EntityStorePort,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresEntityCommandOutbox, PostgresEntityInbox, PostgresEntityStore,
    PostgresModule, PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::json;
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
        eprintln!("SKIP PostgreSQL entity tests: set FLEKTOR_TEST_SERVICES=1 to run services");
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL entity tests: Docker is unavailable");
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
                .with(PostgresModule::Entities),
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

fn entity() -> EntityRef {
    EntityRef::new(
        "org",
        "project",
        "checkout",
        "production",
        "cart",
        EntityKey::new("cart-42").expect("entity key"),
    )
    .expect("entity")
}

#[tokio::test]
async fn entity_inbox_and_outbox_deliver_at_least_once_with_idempotent_receipts() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let context = NodeContext::new();
    let entity = entity();
    let store = PostgresEntityStore::new(storage.clone()).expect("selected schema module");
    let inbox = PostgresEntityInbox::new(storage.clone()).expect("selected schema module");
    let outbox = PostgresEntityCommandOutbox::new(storage).expect("selected schema module");
    let holder = LockHolder::StateMutation {
        mutation_id: "entity-mutation-1".into(),
    };
    let lock = store
        .acquire(
            &context,
            EntityLockRequest {
                entity: entity.clone(),
                holder: holder.clone(),
                now: context.authority_now(),
                lease: Duration::from_secs(60),
                fencing_token: None,
            },
        )
        .await
        .expect("acquire entity lock")
        .expect("lock acquired");
    let command = EntityCommand::new(entity.clone(), "increment", json!({"by": 1}))
        .with_command_id("command-1");

    // Act
    let accepted = inbox
        .enqueue(&context, command.clone())
        .await
        .expect("enqueue command");
    let repeated = inbox
        .enqueue(&context, command)
        .await
        .expect("repeat enqueue");
    let leased_command = inbox
        .claim(
            &context,
            &entity,
            "command-1",
            &holder.describe(),
            Duration::from_secs(30),
        )
        .await
        .expect("claim command")
        .expect("command claimed");
    let commit = inbox
        .complete(
            &context,
            CommandCompletion {
                command_id: "command-1".into(),
                fencing_token: leased_command.fencing_token.clone(),
                mutation: EntityMutation {
                    entity: entity.clone(),
                    expected_revision: 0,
                    fencing_token: lock.fencing_token.clone(),
                    state: serde_json::Map::from_iter([("count".into(), json!(1))]),
                },
                result: json!({"ok": true}),
                release_lock: false,
            },
        )
        .await
        .expect("commit command and state");
    let first_delivery = outbox
        .lease_outbox(&context, "relay-a", Duration::ZERO, 8)
        .await
        .expect("lease first outbox delivery");
    let redelivery = outbox
        .lease_outbox(&context, "relay-b", Duration::from_secs(30), 8)
        .await
        .expect("lease expired event again");
    let stale_ack = outbox
        .ack_outbox(
            &context,
            &first_delivery[0].event.event_id,
            first_delivery[0].delivery_token.clone(),
        )
        .await;
    outbox
        .ack_outbox(
            &context,
            &redelivery[0].event.event_id,
            redelivery[0].delivery_token.clone(),
        )
        .await
        .expect("ack redelivered event");
    let saved = store
        .load(&context, &entity)
        .await
        .expect("load persisted entity")
        .expect("entity exists");
    let receipt = inbox
        .lookup(&context, &entity, "command-1")
        .await
        .expect("lookup command")
        .expect("command receipt exists");
    let stats = inbox
        .stats(&context, &entity)
        .await
        .expect("read inbox stats");

    // Assert
    assert_eq!(accepted.seq, 1);
    assert!(repeated.duplicate);
    assert_eq!(repeated.seq, accepted.seq);
    assert_eq!(commit.revision, 1);
    assert_eq!(first_delivery.len(), 1);
    assert_eq!(redelivery.len(), 1);
    assert_eq!(
        redelivery[0].event.event_id,
        first_delivery[0].event.event_id
    );
    assert!(redelivery[0].delivery_token.0 > first_delivery[0].delivery_token.0);
    assert!(matches!(stale_ack, Err(CoreError::InvalidFencing)));
    assert_eq!(saved.revision, 1);
    assert_eq!(saved.state["count"], json!(1));
    assert!(saved.command_outbox.is_empty());
    assert!(matches!(
        saved.inbox.get("command-1").map(|command| &command.status),
        Some(CommandStatus::Succeeded { .. })
    ));
    assert_eq!(receipt.result, Some(json!({"ok": true})));
    assert_eq!(stats.outbox_pending, 0);
    assert!(stats.terminal > 0);
    assert_eq!(lock.fencing_token, leased_command.fencing_token);
    assert_ne!(lock.fencing_token, FencingToken::INITIAL);
}

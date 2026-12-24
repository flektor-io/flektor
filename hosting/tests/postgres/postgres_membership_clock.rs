use flektor_hosting_testkit::FixturePort;
use std::collections::BTreeSet;
use std::env::var as EnvVar;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use flektor_contracts::domain::context::{Clock, NodeContext};
use flektor_contracts::ports::{
    ACTIVE_ACTIVE_ENGINE_CAPABILITY, ENGINE_CONTRACT_DIGEST, EngineActivation,
    EngineMembershipConfig, EngineMembershipPort, EngineMembershipState, EngineRegistration,
    MAX_ENGINE_LIST_LIMIT,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresMembership, PostgresModule, PostgresOptions, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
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

struct OffsetClock(Duration);

impl Clock for OffsetClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now() + self.0
    }
}

fn skewed_context(offset: Duration) -> NodeContext {
    let mut context = NodeContext::new();
    context.clock = Arc::new(OffsetClock(offset));
    context
}

#[tokio::test]
async fn membership_expiry_uses_postgres_time_and_stale_rejoin_allocates_a_new_epoch() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL membership clock: set FLEKTOR_TEST_SERVICES=1");
        return;
    }

    // Arrange
    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL");
    let postgres_host = postgres.get_host().await.expect("PostgreSQL host");
    let postgres_port = postgres
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{postgres_host}:{postgres_port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::Cluster),
        )
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("configure test TLS");
    let storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("connect PostgreSQL");
    storage
        .migrate_schema()
        .await
        .expect("apply PostgreSQL schema");
    let membership = PostgresMembership::new(storage.clone(), EngineMembershipConfig::default())
        .expect("membership config");
    let registration = EngineRegistration {
        cluster_id: "membership-clock".into(),
        instance_id: "host/boot".into(),
        pod_uid: None,
        process_boot_id: "boot".into(),
        engine_version: "test".into(),
        contract_digest: ENGINE_CONTRACT_DIGEST.into(),
        capabilities: BTreeSet::from([ACTIVE_ACTIVE_ENGINE_CAPABILITY.into()]),
        claim_capacity: 1,
        registration_nonce: "nonce".into(),
    };

    // Act
    let future_context = skewed_context(Duration::hours(24));
    let starting = membership
        .register(&future_context, registration.clone())
        .await
        .expect("register engine");
    let active = membership
        .activate(
            &skewed_context(Duration::hours(-24)),
            EngineActivation {
                instance_id: starting.instance_id.clone(),
                epoch: starting.epoch,
                expected_revision: starting.revision,
            },
        )
        .await
        .expect("activate engine");
    sqlx::query(
        "UPDATE flektor_engine_membership
         SET expires_at = clock_timestamp() - interval '1 second'
         WHERE instance_id = $1",
    )
    .bind(&active.instance_id)
    .execute(storage.pool())
    .await
    .expect("expire the fixture lease");
    let recovered = membership
        .recover_stale(&skewed_context(Duration::hours(-24)), MAX_ENGINE_LIST_LIMIT)
        .await
        .expect("recover stale lease");
    let rejoined = membership
        .register(&future_context, registration)
        .await
        .expect("register a fresh epoch");
    let database_now = sqlx::query_scalar::<_, DateTime<Utc>>("SELECT clock_timestamp()")
        .fetch_one(storage.pool())
        .await
        .expect("read PostgreSQL time");

    // Assert
    assert_eq!(starting.state, EngineMembershipState::Starting);
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].epoch, active.epoch);
    assert_eq!(rejoined.state, EngineMembershipState::Starting);
    assert!(rejoined.epoch > active.epoch);
    assert!((rejoined.authority_now - database_now).num_seconds().abs() <= 5);
    assert!((rejoined.expires_at - rejoined.authority_now).num_seconds() >= 3);
    assert!((rejoined.expires_at - rejoined.authority_now).num_seconds() <= 4);
}

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::process::Command;
use std::sync::Arc;
use std::time::Instant;

use chrono::{Duration, Utc};
use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::runtime::{TenantQuotaLimits, TenantUsageWindow};
use flektor_contracts::domain::state::{
    StateHydration, StateKey, StateMutation, StateNamespace, StateOperation, StateScope,
};
use flektor_contracts::domain::utils::JsonMap;
use flektor_contracts::ports::{FlowControlStorePort, StateStorePort};
use flektor_host::storage_postgres_implementation::{
    PostgresMigrator, PostgresOptions, PostgresStateStore, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_runtime::adapters::conformance::assert_state_store_conformance;
use flektor_runtime::adapters::flow_control::StateBackedFlowControlStore;
use futures::future::join_all;
use serde_json::{Value, json};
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
        eprintln!("SKIP PostgreSQL state conformance: set FLEKTOR_TEST_SERVICES=1 to run services");
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL state conformance: Docker is unavailable");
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
    PostgresMigrator::new(storage.pool().clone())
        .migrate()
        .await
        .expect("apply PostgreSQL schema");
    Some((container, storage))
}

#[tokio::test]
async fn postgres_state_store_passes_shared_state_conformance() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let state = PostgresStateStore::new(storage);

    // Act and assert
    assert_state_store_conformance(&state).await;
}

/// The store keeps the revision of a removed key, so a repeated write cannot expect revision 0.
#[tokio::test]
async fn tenant_quotas_can_repeat_an_execution_and_change_their_limits() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let quotas = StateBackedFlowControlStore::new(Arc::new(PostgresStateStore::new(storage)));
    let context = NodeContext::new();
    let execution = ExecutionRef::new("repeated", "run-0").expect("execution");
    let limits = TenantQuotaLimits {
        max_concurrent_executions: Some(1),
        ..TenantQuotaLimits::default()
    };
    let first = Utc::now();
    let repeated = first + Duration::seconds(1);

    // Act
    let mut admitted = Vec::new();
    for (revision, started_at) in [(0, first), (1, repeated)] {
        quotas
            .configure_tenant_quota(&context, "acme", revision, &limits)
            .await
            .expect("configure limits");
        admitted.push(
            quotas
                .admit_tenant_execution(&context, "acme", &execution, &limits, started_at)
                .await
                .expect("admission"),
        );
        // A start that did not create the execution releases only its own reservation.
        quotas
            .abort_tenant_execution(&context, "acme", &execution, first - Duration::seconds(1))
            .await
            .expect("abort another start");
        quotas
            .release_tenant_execution(&context, "acme", &execution, true, started_at)
            .await
            .expect("release");
    }
    let usage = quotas
        .get_tenant_usage(&context, "acme", TenantUsageWindow::Hour, &limits, repeated)
        .await
        .expect("usage");

    // Assert
    assert_eq!(admitted, [None, None]);
    assert_eq!(usage.executions_running, 0);
}

fn key(name: &str) -> StateKey {
    StateKey {
        namespace: StateNamespace::User,
        name: name.into(),
    }
}

fn set(name: &str, value: Value, expected_revision: Option<i64>) -> StateOperation {
    StateOperation::Set {
        key: key(name),
        value,
        expected_revision,
    }
}

fn patch(name: &str, field: &str, value: Value, expected_revision: Option<i64>) -> StateOperation {
    StateOperation::Patch {
        key: key(name),
        patch: JsonMap::from_iter([(field.to_owned(), value)]),
        expected_revision,
    }
}

fn clear(name: &str, expected_revision: Option<i64>) -> StateOperation {
    StateOperation::Clear {
        key: key(name),
        expected_revision,
    }
}

fn mutation(operations: Vec<StateOperation>) -> StateMutation {
    StateMutation {
        scope: StateScope::Execution(ExecutionRef::new("shared", "run-0").expect("execution")),
        operations,
        fencing_token: None,
    }
}

#[tokio::test]
async fn concurrent_writers_get_consecutive_revisions_and_one_guarded_write_wins() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let state = PostgresStateStore::new(storage);
    let context = NodeContext::new();

    // Act
    let writes = join_all((0..12).map(|index| {
        state.apply_touched(
            &context,
            mutation(vec![set(&format!("key-{}", index % 3), json!(index), None)]),
        )
    }))
    .await;
    let current = state
        .get(&context, &mutation(Vec::new()).scope, &key("key-0"))
        .await
        .expect("read the key")
        .expect("stored key")
        .revision;
    let guarded = join_all((0..6).map(|index| {
        state.apply_touched(
            &context,
            mutation(vec![set("key-0", json!({"winner": index}), Some(current))]),
        )
    }))
    .await;

    // Assert
    let mut revisions = writes
        .into_iter()
        .map(|write| {
            let write = write.expect("unguarded write");
            assert_eq!(write.written.len(), 1);
            assert!(
                write
                    .written
                    .values()
                    .all(|entry| entry.revision == write.revision)
            );
            write.revision
        })
        .collect::<Vec<_>>();
    revisions.sort_unstable();
    assert_eq!(revisions, (1..=12).collect::<Vec<_>>());
    assert_eq!(guarded.iter().filter(|write| write.is_ok()).count(), 1);
    assert!(
        guarded
            .iter()
            .filter_map(|write| write.as_ref().err())
            .all(|error| matches!(error, CoreError::ExecutionConflict))
    );
}

#[tokio::test]
async fn one_mutation_applies_its_operations_in_order_and_returns_what_it_stored() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let state = PostgresStateStore::new(storage);
    let context = NodeContext::new();
    let scope = mutation(Vec::new()).scope;

    // Act
    let touched = state
        .apply_touched(
            &context,
            mutation(vec![
                set("kept", json!({"a": 1.0, "text": "ñ \"quoted\""}), Some(0)),
                patch("kept", "b", json!([null, true]), Some(1)),
                set("removed", json!(1), None),
                clear("removed", Some(3)),
                clear("absent", Some(0)),
            ]),
        )
        .await
        .expect("apply operations");
    let stored = state
        .load_state(&context, &scope, StateHydration::Eager)
        .await
        .expect("load state");
    let recreated_at_zero = state
        .apply_touched(&context, mutation(vec![set("removed", json!(2), Some(0))]))
        .await;
    let recreated = state
        .apply_touched(&context, mutation(vec![set("removed", json!(2), Some(4))]))
        .await
        .expect("a cleared key keeps its revision");

    // Assert
    assert_eq!(touched.revision, 5);
    assert_eq!(
        touched.written.keys().cloned().collect::<Vec<_>>(),
        [key("kept")]
    );
    assert_eq!(touched.written[&key("kept")].revision, 2);
    assert_eq!(
        touched.written[&key("kept")].value,
        json!({"a": 1.0, "text": "ñ \"quoted\"", "b": [null, true]})
    );
    assert_eq!(&touched.written, stored.values());
    assert!(touched.removed.contains(&key("removed")));
    assert!(matches!(
        recreated_at_zero,
        Err(CoreError::ExecutionConflict)
    ));
    assert_eq!(recreated.revision, 6);
}

#[tokio::test]
async fn a_rejected_operation_undoes_the_whole_mutation() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let state = PostgresStateStore::new(storage);
    let context = NodeContext::new();
    let scope = mutation(Vec::new()).scope;
    state
        .apply(&context, mutation(vec![set("kept", json!(1), None)]))
        .await
        .expect("first write");
    let before = state
        .load_state(&context, &scope, StateHydration::Eager)
        .await
        .expect("state before");

    // Act
    let mut rejected = Vec::new();
    for guarded in [
        set("kept", json!(3), Some(9)),
        patch("other", "field", json!(3), Some(9)),
        clear("kept", Some(9)),
    ] {
        rejected.push(
            state
                .apply_touched(
                    &context,
                    mutation(vec![set("kept", json!(2), Some(1)), guarded]),
                )
                .await,
        );
    }
    let after = state
        .load_state(&context, &scope, StateHydration::Eager)
        .await
        .expect("state after");

    // Assert
    assert!(
        rejected
            .iter()
            .all(|result| matches!(result, Err(CoreError::ExecutionConflict)))
    );
    assert_eq!(after.values(), before.values());
    assert_eq!(after.revision(), before.revision());
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "measurement: set FLEKTOR_TEST_SERVICES=1 and run with --ignored --nocapture"]
async fn measure_concurrent_writes_to_one_scope() {
    const WRITES: usize = 640;
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let state = PostgresStateStore::new(storage);
    let context = NodeContext::new();
    for writers in [1, 8, 32] {
        for _round in 0..3 {
            // Act
            let started = Instant::now();
            let mut waits = join_all((0..writers).map(|writer| {
                let (state, context) = (&state, &context);
                async move {
                    let mut waits = Vec::with_capacity(WRITES / writers);
                    for index in 0..WRITES / writers {
                        let write_started = Instant::now();
                        state
                            .apply_touched(
                                context,
                                mutation(vec![set(
                                    &format!("writer-{writer}"),
                                    json!(index),
                                    None,
                                )]),
                            )
                            .await
                            .expect("write");
                        waits.push(write_started.elapsed());
                    }
                    waits
                }
            }))
            .await
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
            waits.sort_unstable();

            // Assert
            assert_eq!(waits.len(), WRITES);
            println!(
                "{writers} writers: {:.0} writes/s, p50 {:.1} ms, p99 {:.1} ms",
                WRITES as f64 / started.elapsed().as_secs_f64(),
                waits[WRITES / 2].as_secs_f64() * 1e3,
                waits[WRITES * 99 / 100].as_secs_f64() * 1e3,
            );
        }
    }
}

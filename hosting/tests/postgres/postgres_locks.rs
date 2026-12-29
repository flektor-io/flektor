#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::var as EnvVar;
use std::{process::Command, time::Duration};

use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext},
    error::CoreError,
    node::NodeDefinition,
    state::FencingToken,
};
use flektor_contracts::ports::{LockAcquireRequest, LockAcquireResult, LockPort};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresLockPort, PostgresModule, PostgresOptions, PostgresStorage, PostgresTls,
    TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use testcontainers_modules::{postgres::Postgres, testcontainers::ContainerAsync};
use tokio::time::timeout;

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
        eprintln!("SKIP PostgreSQL lock tests: set FLEKTOR_TEST_SERVICES=1 to run services");
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL lock tests: Docker is unavailable");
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
        .with_modules(PostgresBase::Minimal.modules().with(PostgresModule::Locks))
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

fn context(execution: &ExecutionRef) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.execution = execution.clone();
    context
}

fn request(
    execution: &ExecutionRef,
    invocation_id: &str,
    lock_key: &str,
    owner: &str,
) -> LockAcquireRequest {
    LockAcquireRequest {
        execution: execution.clone(),
        invocation_id: invocation_id.into(),
        node: NodeDefinition::default(),
        lock_key: lock_key.into(),
        owner_token: owner.into(),
        ttl: Some(Duration::from_secs(30)),
        wait: Some(Duration::from_secs(60)),
        expected_revision: None,
    }
}

#[tokio::test]
async fn postgres_lock_fences_are_monotonic_and_stale_release_is_rejected() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let locks = PostgresLockPort::new(storage).expect("selected schema module");
    let execution_a = ExecutionRef::new("lock-owner-a", "run-0").expect("execution A");
    let execution_b = ExecutionRef::new("lock-owner-b", "run-0").expect("execution B");
    let context_a = context(&execution_a);
    let context_b = context(&execution_b);

    // Act
    let acquired = locks
        .acquire_or_wait(
            &context_a,
            request(&execution_a, "invocation-a", "shared-resource", "owner-a"),
        )
        .await
        .expect("acquire lock");
    let (first_fence, first_revision) = match acquired {
        LockAcquireResult::Acquired {
            fencing_token,
            revision,
            ..
        } => (fencing_token, revision),
        LockAcquireResult::Waiting { .. } => panic!("first acquisition must win"),
    };
    let waiting = locks
        .acquire_or_wait(
            &context_b,
            request(&execution_b, "invocation-b", "shared-resource", "owner-b"),
        )
        .await
        .expect("wait for held lock");
    let wait_id = match waiting {
        LockAcquireResult::Waiting {
            wait_id,
            expires_at: Some(_),
        } => wait_id,
        LockAcquireResult::Waiting { .. } => panic!("bounded wait must have an expiry"),
        LockAcquireResult::Acquired { .. } => panic!("held lock cannot be acquired twice"),
    };
    locks
        .cancel_wait(&context_b, &wait_id)
        .await
        .expect("cancel durable wait");
    let stale_release = locks
        .release(
            &context_a,
            "shared-resource",
            "owner-a",
            &FencingToken(first_fence.0 + 1),
        )
        .await;
    locks
        .release(&context_a, "shared-resource", "owner-a", &first_fence)
        .await
        .expect("release with current fence");
    let reacquired = locks
        .acquire_or_wait(
            &context_b,
            request(&execution_b, "invocation-b", "shared-resource", "owner-b"),
        )
        .await
        .expect("reacquire released lock");
    let (next_fence, next_revision) = match reacquired {
        LockAcquireResult::Acquired {
            fencing_token,
            revision,
            ..
        } => (fencing_token, revision),
        LockAcquireResult::Waiting { .. } => panic!("released lock must be available"),
    };

    // Assert
    assert!(matches!(stale_release, Err(CoreError::InvalidFencing)));
    assert!(next_fence.0 > first_fence.0);
    assert!(next_revision > first_revision);
}

#[tokio::test]
async fn postgres_unbounded_wait_returns_waiting_without_blocking() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let locks = PostgresLockPort::new(storage).expect("selected schema module");
    let owner_execution = ExecutionRef::new("lock-wait-owner", "run-0").expect("owner execution");
    let waiting_execution =
        ExecutionRef::new("lock-wait-contender", "run-0").expect("waiting execution");
    let owner_context = context(&owner_execution);
    let waiting_context = context(&waiting_execution);
    let acquired = locks
        .acquire_or_wait(
            &owner_context,
            request(
                &owner_execution,
                "owner-invocation",
                "unbounded-wait",
                "owner",
            ),
        )
        .await
        .expect("acquire lock for the owner");
    let owner_fence = match acquired {
        LockAcquireResult::Acquired { fencing_token, .. } => fencing_token,
        LockAcquireResult::Waiting { .. } => panic!("first lock acquisition must win"),
    };
    let mut contender = request(
        &waiting_execution,
        "contender-invocation",
        "unbounded-wait",
        "contender",
    );
    contender.wait = None;

    // Act
    let waiting = timeout(
        Duration::from_secs(1),
        locks.acquire_or_wait(&waiting_context, contender),
    )
    .await
    .expect("wait=None must not block")
    .expect("waiting response");
    let (wait_id, expires_at) = match waiting {
        LockAcquireResult::Waiting {
            wait_id,
            expires_at,
        } => (wait_id, expires_at),
        LockAcquireResult::Acquired { .. } => panic!("held lock cannot be acquired twice"),
    };
    locks
        .cancel_wait(&waiting_context, &wait_id)
        .await
        .expect("cancel durable waiter");
    locks
        .release(&owner_context, "unbounded-wait", "owner", &owner_fence)
        .await
        .expect("release owner lock");

    // Assert
    assert!(expires_at.is_none());
}

#[tokio::test]
async fn postgres_release_owner_frees_every_execution_lock() {
    // Arrange
    let Some((_container, storage)) = start_store().await else {
        return;
    };
    let locks = PostgresLockPort::new(storage).expect("selected schema module");
    let execution = ExecutionRef::new("lock-owner-release", "run-0").expect("execution");
    let context = context(&execution);
    for (invocation, key) in [
        ("invocation-a", "resource-a"),
        ("invocation-b", "resource-b"),
    ] {
        let acquired = locks
            .acquire_or_wait(&context, request(&execution, invocation, key, "owner"))
            .await
            .expect("acquire execution lock");
        assert!(matches!(acquired, LockAcquireResult::Acquired { .. }));
    }

    // Act
    let released = locks
        .release_owner(&context, &execution)
        .await
        .expect("release all execution locks");

    // Assert
    assert_eq!(released, 2);
}

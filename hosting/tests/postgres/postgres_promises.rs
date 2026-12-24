#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use sqlx::types::Json as TypesJson;
use std::env::var as EnvVar;
use std::{process::Command, time::Duration};

use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::domain::node::WakeReason;
use flektor_contracts::domain::state::FEATURE_DECISION_CATALOG_DIGEST;
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext, ProductScope},
    error::{CoreError, ErrorCode, ErrorPhase},
    node::{NodeDefinition, PromiseCombinator, PromiseRef},
    state::{
        CombinatorOutcome, DurablePromise, ErrorEvent, ExecutionView, FeatureDecisionSnapshot,
        FencingToken, Job, JobKind, NodeClaim, PromiseState, PromiseToken,
    },
    workflow::WorkflowDocument,
};
use flektor_contracts::ports::{AwakeableTokenDeliveryKey, DurablePromisePort};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresModule, PostgresOptions, PostgresPromiseStore,
    PostgresPromiseWakeResource, PostgresStorage, PostgresTls, PromiseEscrowKey, TlsMode,
};
use flektor_hosting_testkit::FixturePort;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::{Value, json};
use sqlx::Row;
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

pub async fn start_store() -> Option<(
    ContainerAsync<Postgres>,
    PostgresStorage,
    PostgresPromiseStore,
)> {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP PostgreSQL promise tests: set FLEKTOR_TEST_SERVICES=1 to run services");
        return None;
    }
    let docker_available = Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success());
    if !docker_available {
        eprintln!("SKIP PostgreSQL promise tests: Docker is unavailable");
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
                .with(PostgresModule::Promises),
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
    let promises = PostgresPromiseStore::new(storage.clone(), PromiseEscrowKey::new([9; 32]))
        .expect("selected schema module");
    Some((container, storage, promises))
}

pub fn context(scope: &ProductScope, execution: &ExecutionRef, invocation: &str) -> NodeContext {
    let mut context = NodeContext::new();
    context.execution.scope.clone_from(scope);
    context.execution.execution = execution.clone();
    context.execution.invocation_id = invocation.into();
    context
}

pub async fn insert_execution(
    storage: &PostgresStorage,
    scope: &ProductScope,
    execution: &ExecutionRef,
) {
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, updated_at)
         VALUES ($1, $2, $3, $4, $5, 'promise-test', 'running', 0,
                 '{}'::jsonb, '{}'::jsonb, now())",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .execute(storage.pool())
    .await
    .expect("insert execution fixture");
}

async fn insert_execution_with_waiter(
    storage: &PostgresStorage,
    scope: &ProductScope,
    execution: &ExecutionRef,
    node_id: &str,
    invocation_id: &str,
) {
    let snapshot = FeatureDecisionSnapshot::empty();
    let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
        "execution": execution,
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": snapshot,
        "state": {},
        "status": "running",
        "revision": 1,
        "pending_invocations": {(node_id): invocation_id},
        "metadata": {
            "namespace": "promise-test",
            "environment": "integration",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("execution view fixture");
    view.metadata.execution = execution.clone();
    view.metadata.scope = scope.clone();
    view.metadata.namespace = "promise-test".into();
    view.metadata.environment = "integration".into();
    let mut definition = WorkflowDocument::default();
    definition.nodes.push(NodeDefinition {
        id: node_id.into(),
        ..NodeDefinition::default()
    });
    let view_json = serde_json::to_value(&view).expect("serialize execution view");
    let definition_json = serde_json::to_value(&definition).expect("serialize workflow definition");
    sqlx::query(
        "INSERT INTO flektor_executions
         (execution_id, run_id, organization_id, project_id, environment, workflow_id,
          status, revision, view_json, definition_json, updated_at)
         VALUES ($1, $2, $3, $4, $5, 'promise-test', 'running', 1, $6, $7, now())",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(TypesJson(view_json))
    .bind(TypesJson(definition_json))
    .execute(storage.pool())
    .await
    .expect("insert waiting execution fixture");
}

async fn force_promise_expired(
    storage: &PostgresStorage,
    scope: &ProductScope,
    promise: &PromiseRef,
) {
    let row = sqlx::query(
        "SELECT promise_json FROM flektor_promises
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5 AND promise_name = $6",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(promise.execution.execution_id.as_str())
    .bind(promise.execution.run_id.as_str())
    .bind(&promise.name)
    .fetch_one(storage.pool())
    .await
    .expect("read promise before forcing expiry");
    let stored: Value = row.try_get("promise_json").expect("promise JSON");
    let mut durable: DurablePromise = serde_json::from_value(stored).expect("decode promise");
    let expires_at = Utc::now() - ChronoDuration::seconds(1);
    durable.expires_at = Some(expires_at);
    sqlx::query(
        "UPDATE flektor_promises SET expires_at = $1, promise_json = $2
         WHERE organization_id = $3 AND project_id = $4 AND environment = $5
           AND execution_id = $6 AND run_id = $7 AND promise_name = $8",
    )
    .bind(expires_at)
    .bind(serde_json::to_value(durable).expect("encode expired promise"))
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(promise.execution.execution_id.as_str())
    .bind(promise.execution.run_id.as_str())
    .bind(&promise.name)
    .execute(storage.pool())
    .await
    .expect("force promise expiry");
}

fn test_error(message: &str) -> ErrorEvent {
    ErrorEvent {
        code: ErrorCode::AdapterFailed,
        phase: ErrorPhase::NodeRun,
        message: message.into(),
        attempt: 1,
        behavior: None,
        next_attempt_at: None,
        details: Default::default(),
    }
}

#[tokio::test]
async fn promise_settlement_is_scoped_idempotent_and_creates_a_wake_obligation_atomically() {
    // Arrange
    let Some((_container, storage, promises)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("promise-org", "project", "production").expect("scope");
    let execution = ExecutionRef::new("promise-owner", "run-0").expect("execution");
    let owner = context(&scope, &execution, "owner-invocation");
    let waiter = context(&scope, &execution, "waiter-invocation");
    insert_execution(&storage, &scope, &execution).await;
    let promise = PromiseRef::new(execution.clone(), "approval").expect("promise");
    let (created, token) = promises
        .create(&owner, promise.clone(), Some(Duration::from_secs(60)))
        .await
        .expect("create promise");
    let token = token.expect("initial bearer is returned once");
    let (duplicate_create, duplicate_token) = promises
        .create(&owner, promise.clone(), Some(Duration::from_secs(60)))
        .await
        .expect("idempotent create");
    promises
        .await_promise(&waiter, &promise, None)
        .await
        .expect("register waiter");

    // Act
    let first = promises
        .resolve_external(&owner, &token, json!({"approved": true}))
        .await
        .expect("settle promise");
    let duplicate = promises
        .resolve_external(&owner, &token, json!({"approved": true}))
        .await
        .expect("retry settlement");
    let conflict = promises
        .resolve_external(&owner, &token, json!({"approved": false}))
        .await;
    let row = sqlx::query(
        "SELECT token_digest, promise_json, receipt_json FROM flektor_promises
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
           AND execution_id = $4 AND run_id = $5 AND promise_name = $6",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&promise.name)
    .fetch_one(storage.pool())
    .await
    .expect("read persisted promise");
    let token_digest: String = row.try_get("token_digest").expect("digest");
    let durable: Value = row.try_get("promise_json").expect("promise JSON");
    let receipt: Value = row.try_get("receipt_json").expect("receipt JSON");
    let wake_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM flektor_promise_wake_outbox
         WHERE promise_execution_id = $1 AND promise_run_id = $2 AND promise_name = $3",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&promise.name)
    .fetch_one(storage.pool())
    .await
    .expect("wake count");

    // Assert
    assert_eq!(duplicate_create, created);
    assert!(duplicate_token.is_none());
    assert!(!first.duplicate);
    assert!(duplicate.duplicate);
    assert_eq!(conflict, Err(CoreError::PromiseConflict));
    assert_eq!(token_digest, token.digest());
    assert!(!durable.to_string().contains(token.as_str()));
    assert!(receipt.to_string().contains("waiter-invocation"));
    assert!(durable.to_string().contains("approved"));
    assert_eq!(wake_count, 1);
}

#[tokio::test]
async fn pending_promise_wake_survives_restart_and_enters_the_job_outbox_once() {
    // Arrange
    let Some((container, storage, promises)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("promise-recovery-org", "project", "production").expect("scope");
    let execution = ExecutionRef::new("promise-recovery", "run-0").expect("execution");
    let owner = context(&scope, &execution, "promise-owner");
    let waiter = context(&scope, &execution, "promise-waiter");
    insert_execution_with_waiter(
        &storage,
        &scope,
        &execution,
        "promise-wait",
        "promise-waiter",
    )
    .await;
    let promise = PromiseRef::new(execution.clone(), "approval").expect("promise");
    let (_, token) = promises
        .create(&owner, promise.clone(), Some(Duration::from_secs(60)))
        .await
        .expect("create promise");
    let token = token.expect("initial settlement token");
    promises
        .await_promise(&waiter, &promise, None)
        .await
        .expect("register promise waiter");
    promises
        .resolve_external(&owner, &token, json!({"approved": true}))
        .await
        .expect("settle promise and persist wake obligation");

    // Act
    storage.pool().close().await;
    drop(promises);
    let host = container.get_host().await.expect("PostgreSQL host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let resolver = TestSecretResolver(format!(
        "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
    ));
    let options = PostgresOptions::new("postgres/test-dsn")
        .with_modules(
            PostgresBase::Minimal
                .modules()
                .with(PostgresModule::Promises),
        )
        .with_tls(PostgresTls {
            mode: TlsMode::Disable,
            root_certificate: None,
            client_certificate: None,
            client_key: None,
        })
        .expect("test TLS configuration");
    let restarted_storage = PostgresStorage::connect(options, &resolver)
        .await
        .expect("reconnect PostgreSQL after process restart");
    let wake_resource = PostgresPromiseWakeResource::new(restarted_storage.clone())
        .expect("selected schema module");
    let dispatched = wake_resource
        .dispatch_pending(16)
        .await
        .expect("dispatch durable promise wake");
    let job_json: TypesJson<Value> = sqlx::query_scalar(
        "SELECT job_json FROM flektor_internal_job_outbox
         WHERE execution_id = $1 AND run_id = $2
           AND transition_id LIKE 'promise-wake-%'",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .fetch_one(restarted_storage.pool())
    .await
    .expect("read durable wake job");
    let job: Job = serde_json::from_value(job_json.0).expect("decode durable wake job");
    let pending_wakes: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM flektor_promise_wake_outbox WHERE delivered_at IS NULL",
    )
    .fetch_one(restarted_storage.pool())
    .await
    .expect("count pending wakes");
    let duplicate_dispatch = wake_resource
        .dispatch_pending(16)
        .await
        .expect("retry empty wake page");

    // Assert
    assert_eq!(dispatched, 1);
    assert_eq!(duplicate_dispatch, 0);
    assert_eq!(pending_wakes, 0);
    assert_eq!(job.execution, execution);
    assert_eq!(job.invocation_id, "promise-waiter");
    assert_eq!(job.node.id, "promise-wait");
    assert!(matches!(
        job.kind,
        JobKind::Wake {
            reason: WakeReason::Promise,
            ..
        }
    ));
}

#[tokio::test]
async fn lost_callback_response_replays_receipt_and_rejects_key_reuse() {
    // Arrange
    let Some((_container, storage, promises)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("callback-org", "project", "production").expect("scope");
    let execution = ExecutionRef::new("callback-owner", "run-0").expect("execution");
    let owner = context(&scope, &execution, "callback-owner-invocation");
    insert_execution(&storage, &scope, &execution).await;
    let promise = PromiseRef::new(execution.clone(), "approval").expect("promise");
    let (_, token) = promises
        .create(&owner, promise.clone(), Some(Duration::from_secs(60)))
        .await
        .expect("create promise");
    let token = token.expect("initial bearer is returned once");
    let key = "callback-request-1";
    let digest = format!("sha256:{}", "a".repeat(64));

    // Act
    let _lost_response = promises
        .resolve_external_idempotent(&owner, &token, key, &digest, json!({"approved": true}))
        .await
        .expect("settle promise before the callback response is lost");
    let duplicate = promises
        .resolve_external_idempotent(&owner, &token, key, &digest, json!({"approved": true}))
        .await
        .expect("replay identical callback");
    let conflict_digest = format!("sha256:{}", "b".repeat(64));
    let conflict = promises
        .resolve_external_idempotent(
            &owner,
            &token,
            key,
            &conflict_digest,
            json!({"approved": false}),
        )
        .await;
    let invalid_token = PromiseToken::generate();
    let invalid_token_result = promises
        .resolve_external_idempotent(
            &owner,
            &invalid_token,
            key,
            &digest,
            json!({"approved": true}),
        )
        .await;
    let foreign_scope =
        ProductScope::new("other-org", "project", "production").expect("foreign scope");
    let foreign_context = context(&foreign_scope, &execution, "foreign-callback");
    let foreign_scope_result = promises
        .resolve_external_idempotent(
            &foreign_context,
            &token,
            key,
            &digest,
            json!({"approved": true}),
        )
        .await;
    let callback_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM flektor_promise_callback_receipts
         WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
    )
    .bind(&scope.organization_id)
    .bind(&scope.project_id)
    .bind(&scope.environment)
    .fetch_one(storage.pool())
    .await
    .expect("count persisted callback receipts");

    // Assert
    assert!(duplicate.duplicate);
    assert_eq!(conflict, Err(CoreError::PromiseConflict));
    assert_eq!(invalid_token_result, Err(CoreError::PromiseUnauthorized));
    assert_eq!(foreign_scope_result, Err(CoreError::PromiseUnauthorized));
    assert_eq!(callback_count, 1);
}

#[tokio::test]
async fn awakeable_tokens_are_recovered_from_authenticated_encrypted_escrow() {
    // Arrange
    let Some((_container, storage, promises)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("awakeable-org", "project", "production").expect("scope");
    let execution = ExecutionRef::new("awakeable-owner", "run-0").expect("execution");
    let invocation_id = "awakeable-invocation";
    let context = context(&scope, &execution, invocation_id);
    insert_execution(&storage, &scope, &execution).await;
    let claim = NodeClaim {
        execution: execution.clone(),
        node: "wake-node".into(),
        invocation_id: invocation_id.into(),
        generation: 1,
        owner_id: "worker-1".into(),
        engine_instance_id: None,
        engine_epoch: None,
        fencing_token: FencingToken(1),
        expires_at: Utc::now() + ChronoDuration::hours(1),
    };
    sqlx::query(
        "INSERT INTO flektor_node_claims
         (execution_id, run_id, invocation_id, node, generation, owner_id, engine_instance_id,
          engine_epoch, fencing_token, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6, NULL, NULL, 1, $7)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(invocation_id)
    .bind(&claim.node)
    .bind(claim.generation)
    .bind(&claim.owner_id)
    .bind(claim.expires_at)
    .execute(storage.pool())
    .await
    .expect("insert active claim");
    let key = AwakeableTokenDeliveryKey {
        execution: execution.clone(),
        invocation_id: invocation_id.into(),
        command_index: 2,
    };
    let promise = PromiseRef::new(execution.clone(), "awakeable-result").expect("promise");

    // Act
    promises
        .create_awakeable_owned(
            &context,
            &claim,
            &key,
            promise.clone(),
            Some(Duration::from_secs(60)),
        )
        .await
        .expect("create awakeable");
    promises
        .create_awakeable_owned(
            &context,
            &claim,
            &key,
            promise.clone(),
            Some(Duration::from_secs(60)),
        )
        .await
        .expect("replay awakeable creation with the same delivery key");
    let recovered = promises
        .recover_awakeable_token_owned(&context, &claim, &key)
        .await
        .expect("recover escrow token");
    let row = sqlx::query(
        "SELECT token_ciphertext FROM flektor_awakeable_token_escrow
         WHERE execution_id = $1 AND run_id = $2 AND invocation_id = $3 AND command_index = 2",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(invocation_id)
    .fetch_one(storage.pool())
    .await
    .expect("read ciphertext");
    let ciphertext: Vec<u8> = row.try_get("token_ciphertext").expect("ciphertext");

    // Assert
    assert_eq!(recovered.as_str().len(), PromiseToken::BYTES * 2);
    assert!(
        !ciphertext
            .windows(recovered.as_str().len())
            .any(|window| window == recovered.as_str().as_bytes())
    );
    promises
        .acknowledge_awakeable_delivery(&context, &key)
        .await
        .expect("acknowledge delivery");
    assert_eq!(
        promises
            .recover_awakeable_token_owned(&context, &claim, &key)
            .await
            .expect("acknowledged escrow remains replay recoverable"),
        recovered
    );
    force_promise_expired(&storage, &scope, &promise).await;
    assert_eq!(promises.expire_due().await.expect("expire awakeable"), 1);
    assert_eq!(
        promises
            .recover_awakeable_token_owned(&context, &claim, &key)
            .await
            .expect("the replay after the expiry recovers the token"),
        recovered
    );
    sqlx::query("DELETE FROM flektor_promises WHERE execution_id = $1 AND run_id = $2")
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .execute(storage.pool())
        .await
        .expect("delete the promise");
    let escrow_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM flektor_awakeable_token_escrow
         WHERE execution_id = $1 AND run_id = $2 AND promise_name = $3",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&promise.name)
    .fetch_one(storage.pool())
    .await
    .expect("count the escrow of the deleted promise");
    assert_eq!(escrow_count, 0);
}

#[tokio::test]
async fn expiration_and_cancellation_remain_distinct_terminal_states() {
    // Arrange
    let Some((_container, storage, promises)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("terminal-org", "project", "production").expect("scope");
    let execution = ExecutionRef::new("terminal-owner", "run-0").expect("execution");
    let context = context(&scope, &execution, "terminal-invocation");
    insert_execution(&storage, &scope, &execution).await;
    let expiring = PromiseRef::new(execution.clone(), "expiring").expect("promise");
    let cancelled = PromiseRef::new(execution.clone(), "cancelled").expect("promise");
    promises
        .create(&context, expiring.clone(), Some(Duration::from_secs(60)))
        .await
        .expect("create expiring promise");
    promises
        .create(&context, cancelled.clone(), None)
        .await
        .expect("create cancellable promise");
    promises
        .await_promise(&context, &expiring, None)
        .await
        .expect("register expiration waiter");

    // Act
    force_promise_expired(&storage, &scope, &expiring).await;
    let expired = promises.expire_due().await.expect("expire due promise");
    let cancelled_result = promises
        .cancel(&context, &cancelled, "operator request")
        .await
        .expect("cancel promise");
    let expired_view = promises
        .peek(&context, &expiring)
        .await
        .expect("peek expired")
        .expect("expired record");
    let cancelled_view = promises
        .peek(&context, &cancelled)
        .await
        .expect("peek cancelled")
        .expect("cancelled record");

    // Assert
    assert_eq!(expired, 1);
    assert!(cancelled_result);
    assert!(matches!(expired_view.state, PromiseState::Expired { .. }));
    assert!(matches!(
        cancelled_view.state,
        PromiseState::Cancelled { .. }
    ));
}

#[tokio::test]
async fn composition_settlement_creates_one_wake_after_all_leaves_settle() {
    // Arrange
    let Some((_container, storage, promises)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("composition-org", "project", "production").expect("scope");
    let execution = ExecutionRef::new("composition-owner", "run-0").expect("execution");
    let waiter = context(&scope, &execution, "composition-invocation");
    let owner = context(&scope, &execution, "owner-invocation");
    insert_execution(&storage, &scope, &execution).await;
    let first_ref = PromiseRef::new(execution.clone(), "first").expect("first promise");
    let second_ref = PromiseRef::new(execution.clone(), "second").expect("second promise");
    let (_, first_token) = promises
        .create(&owner, first_ref.clone(), None)
        .await
        .expect("create first promise");
    let (_, second_token) = promises
        .create(&owner, second_ref.clone(), None)
        .await
        .expect("create second promise");
    let first_token = first_token.expect("first bearer");
    let second_token = second_token.expect("second bearer");
    let composition = PromiseCombinator::All(vec![
        PromiseCombinator::Promise(first_ref),
        PromiseCombinator::Promise(second_ref),
    ]);
    promises
        .await_composition(&waiter, composition.clone())
        .await
        .expect("register composition waiter");

    // Act
    promises
        .resolve_external(&owner, &first_token, json!("first"))
        .await
        .expect("settle first leaf");
    let early_wakes: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM flektor_promise_wake_outbox
         WHERE waiter_execution_id = $1 AND waiter_run_id = $2
           AND waiter_invocation_id = $3 AND promise_name LIKE 'composition:%'",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&waiter.execution.invocation_id)
    .fetch_one(storage.pool())
    .await
    .expect("early composition wake count");
    promises
        .resolve_external(&owner, &second_token, json!("second"))
        .await
        .expect("settle second leaf");
    let final_wakes: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM flektor_promise_wake_outbox
         WHERE waiter_execution_id = $1 AND waiter_run_id = $2
           AND waiter_invocation_id = $3 AND promise_name LIKE 'composition:%'",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&waiter.execution.invocation_id)
    .fetch_one(storage.pool())
    .await
    .expect("final composition wake count");
    let view = promises
        .peek_composition(&waiter, &composition)
        .await
        .expect("peek composition")
        .expect("composition record");

    // Assert
    assert_eq!(early_wakes, 0);
    assert_eq!(final_wakes, 1);
    assert!(matches!(view.outcome, CombinatorOutcome::Resolved { .. }));
}

#[tokio::test]
async fn external_token_failures_are_redacted_and_indistinguishable() {
    // Arrange
    let Some((_container, storage, promises)) = start_store().await else {
        return;
    };
    let scope_a = ProductScope::new("scope-a", "project", "production").expect("scope A");
    let scope_b = ProductScope::new("scope-b", "project", "production").expect("scope B");
    let execution = ExecutionRef::new("scope-owner", "run-0").expect("execution");
    let owner = context(&scope_a, &execution, "owner-invocation");
    insert_execution(&storage, &scope_a, &execution).await;
    let promise = PromiseRef::new(execution.clone(), "secret-promise-name").expect("promise");
    let (_, token) = promises
        .create(&owner, promise, Some(Duration::from_secs(60)))
        .await
        .expect("create promise");
    let token = token.expect("new token");
    let expired_promise = PromiseRef::new(execution.clone(), "expired-promise").expect("promise");
    let (_, expired_token) = promises
        .create(
            &owner,
            expired_promise.clone(),
            Some(Duration::from_secs(60)),
        )
        .await
        .expect("create expiring promise");
    let expired_token = expired_token.expect("expired promise token");
    force_promise_expired(&storage, &scope_a, &expired_promise).await;
    let foreign = context(&scope_b, &execution, "foreign-invocation");
    let invalid = PromiseToken::generate();
    let sensitive_value = json!({"callback": "sensitive-callback-payload"});

    // Act
    let invalid_result = promises
        .resolve_external(&owner, &invalid, sensitive_value.clone())
        .await;
    let foreign_result = promises
        .resolve_external(&foreign, &token, sensitive_value.clone())
        .await;
    let expired_result = promises
        .resolve_external(&owner, &expired_token, sensitive_value)
        .await;
    let audit_rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT operation, outcome FROM flektor_promise_audit
         WHERE organization_id = $1 ORDER BY audit_id",
    )
    .bind(&scope_a.organization_id)
    .fetch_all(storage.pool())
    .await
    .expect("read redacted promise audit");
    let error_texts = [
        invalid_result.as_ref().expect_err("invalid token rejected"),
        foreign_result.as_ref().expect_err("foreign scope rejected"),
        expired_result.as_ref().expect_err("expired token rejected"),
    ]
    .map(|error| format!("{error:?} {error}"));

    // Assert
    assert_eq!(invalid_result, Err(CoreError::PromiseUnauthorized));
    assert_eq!(foreign_result, Err(CoreError::PromiseUnauthorized));
    assert_eq!(expired_result, Err(CoreError::PromiseUnauthorized));
    assert!(format!("{invalid:?}").contains("*****"));
    assert!(!format!("{invalid:?}").contains(invalid.as_str()));
    assert!(error_texts.iter().all(|error| {
        !error.contains(token.as_str())
            && !error.contains(expired_token.as_str())
            && !error.contains(invalid.as_str())
            && !error.contains("secret-promise-name")
            && !error.contains("sensitive-callback-payload")
    }));
    assert!(!audit_rows.is_empty());
    assert!(audit_rows.iter().all(|(operation, outcome)| {
        matches!(operation.as_str(), "resolve" | "reject")
            && matches!(outcome.as_str(), "denied" | "expired")
    }));
}

#[tokio::test]
async fn owned_settlement_rejects_a_stale_claim_fence() {
    // Arrange
    let Some((_container, storage, promises)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("fenced-org", "project", "production").expect("scope");
    let execution = ExecutionRef::new("fenced-owner", "run-0").expect("execution");
    let invocation_id = "fenced-invocation";
    let context = context(&scope, &execution, invocation_id);
    insert_execution(&storage, &scope, &execution).await;
    let promise = PromiseRef::new(execution.clone(), "fenced-promise").expect("promise");
    promises
        .create(&context, promise.clone(), None)
        .await
        .expect("create promise");
    let claim = NodeClaim {
        execution: execution.clone(),
        node: "fenced-node".into(),
        invocation_id: invocation_id.into(),
        generation: 1,
        owner_id: "worker-1".into(),
        engine_instance_id: None,
        engine_epoch: None,
        fencing_token: FencingToken(1),
        expires_at: Utc::now() + ChronoDuration::hours(1),
    };
    sqlx::query(
        "INSERT INTO flektor_node_claims
         (execution_id, run_id, invocation_id, node, generation, owner_id, engine_instance_id,
          engine_epoch, fencing_token, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6, NULL, NULL, 2, $7)",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(invocation_id)
    .bind(&claim.node)
    .bind(claim.generation)
    .bind(&claim.owner_id)
    .bind(claim.expires_at)
    .execute(storage.pool())
    .await
    .expect("insert newer active claim fence");

    // Act
    let result = promises
        .resolve_owned(&context, &claim, &promise, json!({"approved": true}))
        .await;
    let view = promises
        .peek(&context, &promise)
        .await
        .expect("peek promise")
        .expect("promise remains stored");

    // Assert
    assert_eq!(result, Err(CoreError::ExecutionConflict));
    assert!(matches!(view.state, PromiseState::Pending { .. }));
}

#[tokio::test]
async fn rejection_and_terminal_receipts_are_persisted_without_overwriting() {
    // Arrange
    let Some((_container, storage, promises)) = start_store().await else {
        return;
    };
    let scope = ProductScope::new("reject-org", "project", "production").expect("scope");
    let execution = ExecutionRef::new("reject-owner", "run-0").expect("execution");
    let context = context(&scope, &execution, "reject-invocation");
    insert_execution(&storage, &scope, &execution).await;
    let promise = PromiseRef::new(execution.clone(), "rejected").expect("promise");
    let (_, token) = promises
        .create(&context, promise.clone(), None)
        .await
        .expect("create promise");
    let token = token.expect("new token");
    let error = test_error("redacted failure");

    // Act
    let first = promises
        .reject_external(&context, &token, error.clone())
        .await
        .expect("reject");
    let duplicate = promises
        .reject_external(&context, &token, error)
        .await
        .expect("retry rejection");
    let conflict = promises
        .reject_external(&context, &token, test_error("different failure"))
        .await;
    let row = sqlx::query(
        "SELECT status, promise_json FROM flektor_promises
         WHERE execution_id = $1 AND run_id = $2 AND promise_name = $3",
    )
    .bind(execution.execution_id.as_str())
    .bind(execution.run_id.as_str())
    .bind(&promise.name)
    .fetch_one(storage.pool())
    .await
    .expect("persisted rejected promise");
    let status: String = row.try_get("status").expect("status");
    let receipt: Value = row.try_get("promise_json").expect("promise state");

    // Assert
    assert!(!first.duplicate);
    assert!(duplicate.duplicate);
    assert_eq!(conflict, Err(CoreError::PromiseConflict));
    assert_eq!(status, "rejected");
    assert!(receipt.to_string().contains("redacted failure"));
}

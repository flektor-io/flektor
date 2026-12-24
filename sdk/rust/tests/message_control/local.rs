#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::sync::Arc;
use std::{env, process::Command};
use testcontainers_modules::testcontainers::runners::AsyncRunner;

use chrono::Utc;
use flektor_contracts::domain::context::{DefinitionHash, ExecutionRef, NodeContext, ProductScope};
use flektor_contracts::domain::error::FlektorError;
use flektor_contracts::domain::node::{
    EventSubscription, NodeDefinition, Operation, SubscriptionKind, SubscriptionState,
};
use flektor_contracts::domain::state::{
    ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, JobKind, NodeState,
};
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{
    DocumentHash, ExecutionProgramRef, MessageHandlerDefinition, MessageHandlerKind, NodeStatus,
    ValueExpression, Workflow, WorkflowDocument,
};
use flektor_contracts::ports::{
    AuthorizationDecision, AuthorizationPort, AuthorizationRequest, ExecutionJournalStore,
    ExecutionStore, JobConsumer, JobQueue, StartRequest,
};
use flektor_host::embedded_host::EmbeddedControlHost;
use flektor_host::host::{FlektorRuntime, HostBuilder};
use flektor_host::protocol_impl::control::{ControlHost, ControlRequestContext};
use flektor_host::protocol_impl::flektor_control_v1 as pb;
use flektor_host::storage_postgres_implementation::{
    PostgresMigrator, PostgresOptions, PostgresStorage, PostgresTls, TlsMode,
};
use flektor_runtime::local::volatile::VolatileJobQueue;
use flektor_sdk::code::host::{
    CodeEntrypointFuture, CodeMessageContext, CodeMessageUpdate, CodeUpdateHandler,
    CodeWorkerRegistry, CodeWorkflowDefinition, workflow_extension,
};
use flektor_sdk::code::runtime::{CodeContext, CodeError, ResolveError};
use flektor_sdk::plugins::api::{OperatorError, SecretHandleResolver};
use serde_json::json;
use testcontainers_modules::postgres::Postgres;

struct AllowAuthorization;

#[async_trait::async_trait]
impl AuthorizationPort for AllowAuthorization {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        Ok(AuthorizationDecision::Allow {
            decision_id: "local-allow".into(),
            policy_revision: "test-v1".into(),
            granting_permission: request.permission,
        })
    }
}

trait ContainerGuard: Send + Sync {}
impl<T: Send + Sync> ContainerGuard for T {}

pub(super) struct PostgresDatabase {
    _container: Box<dyn ContainerGuard>,
    connection: String,
}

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

impl PostgresDatabase {
    pub(super) async fn start() -> Option<Self> {
        if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            eprintln!("SKIP message-control PostgreSQL tests: set FLEKTOR_TEST_SERVICES=1");
            return None;
        }
        if !Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            eprintln!("SKIP message-control PostgreSQL tests: Docker is unavailable");
            return None;
        }
        let container = Postgres::default().start().await.expect("start PostgreSQL");
        let host = container.get_host().await.expect("PostgreSQL host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("mapped PostgreSQL port");
        Some(Self {
            _container: Box::new(container),
            connection: format!(
                "postgres://postgres:postgres@{host}:{port}/postgres?sslmode=disable"
            ),
        })
    }

    pub(super) async fn connect(&self) -> Arc<PostgresStorage> {
        let resolver = TestSecretResolver(self.connection.clone());
        let options = PostgresOptions::new("postgres/test-dsn")
            .with_tls(PostgresTls {
                mode: TlsMode::Disable,
                root_certificate: None,
                client_certificate: None,
                client_key: None,
            })
            .expect("configure PostgreSQL TLS");
        let storage = PostgresStorage::connect(options, &resolver)
            .await
            .expect("connect PostgreSQL storage");
        PostgresMigrator::new(storage.pool().clone())
            .migrate()
            .await
            .expect("apply PostgreSQL migrations");
        Arc::new(storage)
    }
}

fn active_wait(now: chrono::DateTime<Utc>) -> EventSubscription {
    EventSubscription {
        node: "wait".into(),
        invocation_id: "invocation-1".into(),
        kind: SubscriptionKind::event("order.created", "order-1"),
        registered_at: now,
        expires_at: None,
        state: SubscriptionState::Pending,
        registration: json!({"waitId": "wait-1", "correlationKey": "order-1"}),
        requested_wake: None,
    }
}

pub(super) fn graph_view(execution: &ExecutionRef, now: chrono::DateTime<Utc>) -> ExecutionView {
    let snapshot = FeatureDecisionSnapshot::empty();
    let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
        "execution": execution,
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": snapshot,
        "state": {"subscriptions": [active_wait(now)]},
        "status": "running",
        "revision": 4,
        "pending_invocations": {},
        "metadata": {
            "namespace": "tenant",
            "environment": "test",
            "workflowId": "events",
            "version": "1.0.0",
            "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
            "featureDecisionSnapshot": snapshot
        }
    }))
    .expect("execution view");
    let mut document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "events".into(),
            entry: vec!["wait".into()],
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "wait".into(),
            operation: Operation::WaitEvent,
            input: json!({
                "eventName": "order.created",
                "correlationKey": "order-1"
            })
            .as_object()
            .cloned()
            .expect("wait input"),
            ..NodeDefinition::default()
        }],
    );
    document.handlers.push(MessageHandlerDefinition::Signal {
        name: "refresh".into(),
        node: "wait".into(),
        payload: ValueExpression::Path("$.payload.event".into()),
    });
    view.definition = Arc::new(document);
    view.definition_hash = DefinitionHash::new(
        DocumentHash::definition_hash(&view.definition).expect("definition hash"),
    )
    .expect("definition hash identifier");
    view.program = Some(ExecutionProgramRef {
        owner_key: "graph".into(),
        workflow_revision: "revision".into(),
        protocol: None,
    });
    view.metadata.execution = view.execution.clone();
    view.metadata.scope = ProductScope::new("test-org", "tenant", "test").expect("scope");
    view.metadata.now = Some(now);
    view
}

pub(super) fn signal_request(execution: &ExecutionRef) -> pb::SendSignalRequest {
    pb::SendSignalRequest {
        scope: Some(pb::Scope {
            organization: "test-org".into(),
            project: "tenant".into(),
            environment: "test".into(),
        }),
        execution: Some(pb::ExecutionRef {
            execution_id: execution.execution_id.to_string(),
            run_id: execution.run_id.to_string(),
        }),
        idempotency_key: "signal-1".into(),
        name: "refresh".into(),
        payload: br#"{"event":{"orderId":"o-17"}}"#.to_vec(),
        content_type: "application/json".into(),
        deadline_ms: 1_000,
    }
}

#[tokio::test]
async fn graph_signal_through_host_commits_receipt_and_wakes_wait_once() {
    // Arrange
    let Some(database) = PostgresDatabase::start().await else {
        return;
    };
    let storage = database.connect().await;
    let execution = ExecutionRef::new("graph-message", "run-0").expect("execution");
    let context = NodeContext::new();
    storage
        .start(
            &context,
            StartRequest::new(graph_view(&execution.clone(), Utc::now()), Vec::new()),
        )
        .await
        .expect("start Graph execution");
    let persisted = storage
        .load(&context, &execution)
        .await
        .expect("load persisted view")
        .expect("execution exists");
    assert_eq!(
        persisted
            .program
            .as_ref()
            .map(|program| program.owner_key.as_str()),
        Some("graph")
    );
    assert!(
        persisted
            .definition
            .handler("refresh", MessageHandlerKind::Signal)
            .is_some()
    );

    let queue = VolatileJobQueue::new(16);
    let store_port: Arc<dyn ExecutionStore> = storage;
    let job_queue: Arc<dyn JobQueue> = queue.clone();
    let job_consumer: Arc<dyn JobConsumer> = queue.clone();
    let runtime = FlektorRuntime::from_host(
        HostBuilder::new()
            .store(store_port)
            .queue(job_queue, job_consumer)
            .authorization(Arc::new(AllowAuthorization))
            .build()
            .expect("compose Host with durable event ingress"),
    )
    .expect("runtime");
    let token = "a".repeat(64);
    let host = EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host");
    let request = signal_request(&execution);

    // Act
    let first = host
        .send_signal(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            request.clone(),
        )
        .await
        .expect("accept signal");
    let duplicate = host
        .send_signal(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            request,
        )
        .await
        .expect("recover duplicate receipt");
    let jobs = queue
        .receive_batch(&context, 16)
        .await
        .expect("receive wake job");

    // Assert
    assert!(first.accepted);
    assert!(!first.duplicate);
    assert!(duplicate.duplicate);
    assert_eq!(first.signal_id, duplicate.signal_id);
    assert_eq!(first.sequence, duplicate.sequence);
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].job.execution, execution);
    let JobKind::Wake { payload, .. } = &jobs[0].job.kind else {
        panic!("expected a wait wake job");
    };
    assert_eq!(
        payload.event,
        json!({"orderId": "o-17"})
            .as_object()
            .cloned()
            .expect("event map")
    );
}

pub(super) fn code_signal_view(
    execution: &ExecutionRef,
    now: chrono::DateTime<Utc>,
) -> ExecutionView {
    let mut view = graph_view(execution, now);
    let node = "__flektor_workflow_extension".to_owned();
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "code-orders".into(),
            entry: vec![node.clone()],
            response_node: Some(node.clone()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: node.clone(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    );
    view.definition = Arc::new(document);
    view.definition_hash =
        DefinitionHash::new("sha256:code-artifact-digest").expect("code artifact definition hash");
    view.program = Some(ExecutionProgramRef {
        owner_key: "code".into(),
        workflow_revision: "code-artifact-digest".into(),
        protocol: None,
    });
    view.nodes_mut().clear();
    view.nodes_mut().insert(
        node.clone(),
        NodeState {
            name: node.clone(),
            status: NodeStatus::Waiting,
            ..NodeState::default()
        },
    );
    view.pending_invocations.insert(node, "activation-1".into());
    view.state.remove("subscriptions");
    view.metadata.workflow_id = "code-orders".into();
    view.metadata.version = "1.0.0".into();
    view
}

pub(super) fn code_signal_run<'a>(
    _context: &'a mut CodeContext,
    input: serde_json::Value,
) -> CodeEntrypointFuture<'a> {
    Box::pin(async move { Ok::<_, CodeError>(input) })
}

pub(super) fn code_status_query(
    context: CodeMessageContext<'_>,
) -> Result<serde_json::Value, CodeError> {
    Ok(context.variables()["status"].clone())
}

pub(super) fn validate_code_status_update(
    _context: CodeMessageContext<'_>,
) -> Result<(), CodeError> {
    if _context
        .payload()
        .get("status")
        .and_then(serde_json::Value::as_str)
        .is_some()
    {
        Ok(())
    } else {
        Err(ResolveError::Pending.into())
    }
}

pub(super) fn execute_code_status_update(
    context: CodeMessageContext<'_>,
) -> Result<CodeMessageUpdate, CodeError> {
    Ok(CodeMessageUpdate {
        result: context.payload().clone(),
        variables: Some(context.payload().clone()),
        ..CodeMessageUpdate::default()
    })
}

pub(super) fn fail_code_status_update(
    _context: CodeMessageContext<'_>,
) -> Result<CodeMessageUpdate, CodeError> {
    Err(ResolveError::Pending.into())
}

pub(super) fn submit_update_request(
    execution: &ExecutionRef,
    update_id: &str,
    operation: &str,
    payload: &serde_json::Value,
) -> pb::SubmitUpdateRequest {
    pb::SubmitUpdateRequest {
        scope: Some(pb::Scope {
            organization: "test-org".into(),
            project: "tenant".into(),
            environment: "test".into(),
        }),
        execution: Some(pb::ExecutionRef {
            execution_id: execution.execution_id.to_string(),
            run_id: execution.run_id.to_string(),
        }),
        idempotency_key: update_id.into(),
        operation: operation.into(),
        payload: serde_json::to_vec(&payload).expect("serialize payload"),
        content_type: "application/json".into(),
        deadline_ms: 1_000,
    }
}

pub(super) fn get_update_result_request(
    execution: &ExecutionRef,
    update_id: &str,
) -> pb::GetUpdateResultRequest {
    pb::GetUpdateResultRequest {
        scope: Some(pb::Scope {
            organization: "test-org".into(),
            project: "tenant".into(),
            environment: "test".into(),
        }),
        execution: Some(pb::ExecutionRef {
            execution_id: execution.execution_id.to_string(),
            run_id: execution.run_id.to_string(),
        }),
        update_id: update_id.into(),
        deadline_ms: 1_000,
    }
}

pub(super) fn query_request(
    execution: &ExecutionRef,
    operation: &str,
) -> pb::QueryExecutionRequest {
    pb::QueryExecutionRequest {
        scope: Some(pb::Scope {
            organization: "test-org".into(),
            project: "tenant".into(),
            environment: "test".into(),
        }),
        execution: Some(pb::ExecutionRef {
            execution_id: execution.execution_id.to_string(),
            run_id: execution.run_id.to_string(),
        }),
        operation: operation.into(),
        payload: b"{}".to_vec(),
        content_type: "application/json".into(),
        deadline_ms: 1_000,
    }
}

pub(super) fn durable_runtime(storage: Arc<PostgresStorage>) -> FlektorRuntime {
    let queue = VolatileJobQueue::new(16);
    let store_port: Arc<dyn ExecutionStore> = storage;
    let job_queue: Arc<dyn JobQueue> = queue.clone();
    let job_consumer: Arc<dyn JobConsumer> = queue;
    FlektorRuntime::from_host(
        HostBuilder::new()
            .store(store_port)
            .queue(job_queue, job_consumer)
            .authorization(Arc::new(AllowAuthorization))
            .build()
            .expect("compose durable Host"),
    )
    .expect("runtime")
}

#[tokio::test]
async fn code_signal_through_host_targets_the_declared_extension_activation() {
    // Arrange
    let Some(database) = PostgresDatabase::start().await else {
        return;
    };
    let storage = database.connect().await;
    let execution = ExecutionRef::new("code-message", "run-0").expect("execution");
    let context = NodeContext::new();
    storage
        .start(
            &context,
            StartRequest::new(code_signal_view(&execution.clone(), Utc::now()), Vec::new()),
        )
        .await
        .expect("start Code execution");

    let definition = CodeWorkflowDefinition::builder("code-orders", "1.0.0")
        .signal_handler("refresh")
        .entrypoint("run", code_signal_run)
        .expect("Code workflow definition");
    let mut workers = CodeWorkerRegistry::default();
    workers
        .register_workflow(definition)
        .expect("register Code message handler");

    let queue = VolatileJobQueue::new(16);
    let store_port: Arc<dyn ExecutionStore> = storage;
    let job_queue: Arc<dyn JobQueue> = queue.clone();
    let job_consumer: Arc<dyn JobConsumer> = queue.clone();
    let mut runtime = FlektorRuntime::from_host(
        HostBuilder::new()
            .store(store_port)
            .queue(job_queue, job_consumer)
            .authorization(Arc::new(AllowAuthorization))
            .build()
            .expect("compose Host with durable event ingress"),
    )
    .expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(workers)).expect("mount Code workflow extension"),
        )
        .expect("mount workflow extension");
    let token = "b".repeat(64);
    let host = EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host");
    let request = signal_request(&execution);

    // Act
    let first = host
        .send_signal(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            request.clone(),
        )
        .await
        .expect("accept Code signal");
    let duplicate = host
        .send_signal(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            request,
        )
        .await
        .expect("recover duplicate Code signal receipt");
    let jobs = queue
        .receive_batch(&context, 16)
        .await
        .expect("receive Code activation wake");

    // Assert
    assert!(first.accepted);
    assert!(duplicate.duplicate);
    assert_eq!(first.sequence, duplicate.sequence);
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].job.execution, execution);
    let JobKind::ExtensionWake {
        extension_id,
        payload,
        ..
    } = &jobs[0].job.kind
    else {
        panic!("expected a Code extension wake");
    };
    assert_eq!(extension_id, "code");
    assert_eq!(
        payload.payload.get("__flektorMessage"),
        Some(&json!({
            "kind": "signal",
            "name": "refresh",
            "payload": {"event": {"orderId": "o-17"}}
        }))
    );
}

#[tokio::test]
async fn graph_update_commits_result_and_mutated_snapshot_through_host() {
    // Arrange
    let Some(database) = PostgresDatabase::start().await else {
        return;
    };
    let storage = database.connect().await;
    let execution = ExecutionRef::new("graph-update", "run-0").expect("execution");
    let mut view = graph_view(&execution.clone(), Utc::now());
    view.variables = json!({"status": "pending"})
        .as_object()
        .cloned()
        .expect("variables")
        .into();
    let mut definition = (*view.definition).clone();
    definition.handlers.push(MessageHandlerDefinition::Query {
        name: "status".into(),
        result: ValueExpression::Path("$.snapshot.variables.status".into()),
    });
    definition.handlers.push(MessageHandlerDefinition::Update {
        name: "setStatus".into(),
        result: ValueExpression::Path("$.payload.status".into()),
        event: None,
        context: None,
        variables: Some(ValueExpression::Path("$.payload".into())),
        metadata: None,
    });
    view.definition = Arc::new(definition);
    let context = NodeContext::new();
    storage
        .start(&context, StartRequest::new(view, Vec::new()))
        .await
        .expect("start Graph execution");
    let runtime = durable_runtime(storage.clone());
    let token = "c".repeat(64);
    let host = EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host");
    let request = submit_update_request(
        &execution,
        "approve-order",
        "setStatus",
        &json!({"status": "approved"}),
    );
    let update_id = request.idempotency_key.clone();

    // Act
    let accepted = host
        .submit_update(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            request.clone(),
        )
        .await
        .expect("submit Graph update");
    drop(accepted);
    drop(host);
    drop(storage);

    let reopened_storage = database.connect().await;
    let reopened_runtime = durable_runtime(reopened_storage);
    let host = EmbeddedControlHost::from_runtime(token.clone(), reopened_runtime)
        .expect("reopen control Host");
    let result = host
        .get_update_result(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            get_update_result_request(&execution, &update_id),
        )
        .await
        .expect("read Graph update result");
    let query = host
        .query_execution(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            query_request(&execution, "status"),
        )
        .await
        .expect("query Graph after update");
    let duplicate = host
        .submit_update(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            request,
        )
        .await
        .expect("recover duplicate update receipt");

    // Assert
    assert_eq!(result.state, pb::UpdateState::Completed as i32);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&result.payload).expect("result JSON"),
        json!("approved")
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&query.payload).expect("query JSON"),
        json!("approved")
    );
    assert!(duplicate.duplicate);
    assert_eq!(duplicate.update_id, update_id);
    assert_eq!(duplicate.state, pb::UpdateState::Completed as i32);
}

#[tokio::test]
async fn code_query_and_update_use_mounted_handlers_and_durable_execution_store() {
    // Arrange
    let Some(database) = PostgresDatabase::start().await else {
        return;
    };
    let storage = database.connect().await;
    let execution = ExecutionRef::new("code-update", "run-0").expect("execution");
    let mut view = code_signal_view(&execution.clone(), Utc::now());
    view.variables = json!({"status": "pending"})
        .as_object()
        .cloned()
        .expect("variables")
        .into();
    let context = NodeContext::new();
    storage
        .start(&context, StartRequest::new(view, Vec::new()))
        .await
        .expect("start Code execution");

    let definition = CodeWorkflowDefinition::builder("code-orders", "1.0.0")
        .query_handler("status", code_status_query)
        .update_handler(
            "setStatus",
            CodeUpdateHandler::new(validate_code_status_update, execute_code_status_update),
        )
        .update_handler(
            "fail",
            CodeUpdateHandler::new(validate_code_status_update, fail_code_status_update),
        )
        .entrypoint("run", code_signal_run)
        .expect("Code workflow definition");
    let mut workers = CodeWorkerRegistry::default();
    workers
        .register_workflow(definition)
        .expect("register Code message handlers");
    let mut runtime = durable_runtime(storage.clone());
    runtime
        .mount_workflow_extension(workflow_extension(Arc::new(workers)).expect("Code extension"))
        .expect("mount Code extension");
    let token = "d".repeat(64);
    let host = EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host");

    // Act
    let rejected = host
        .submit_update(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            submit_update_request(&execution, "approve-code-order", "setStatus", &json!({})),
        )
        .await;
    let missing_result = host
        .get_update_result(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            get_update_result_request(&execution, "approve-code-order"),
        )
        .await;
    let before_query = storage
        .load(&context, &execution)
        .await
        .expect("load Code execution before query")
        .expect("Code execution exists");
    let journal_before = serde_json::to_value(
        storage
            .replay_events(&context, &execution)
            .await
            .expect("load Code journal before query"),
    )
    .expect("serialize Code journal before query");
    let initial_query = host
        .query_execution(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            query_request(&execution, "status"),
        )
        .await
        .expect("query Code snapshot");
    let after_query = storage
        .load(&context, &execution)
        .await
        .expect("load Code execution after query")
        .expect("Code execution remains");
    let journal_after = serde_json::to_value(
        storage
            .replay_events(&context, &execution)
            .await
            .expect("load Code journal after query"),
    )
    .expect("serialize Code journal after query");
    let accepted = host
        .submit_update(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            submit_update_request(
                &execution,
                "approve-code-order",
                "setStatus",
                &json!({"status": "approved"}),
            ),
        )
        .await
        .expect("submit Code update");
    let result = host
        .get_update_result(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            get_update_result_request(&execution, "approve-code-order"),
        )
        .await
        .expect("read Code update result");
    let failed_receipt = host
        .submit_update(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            submit_update_request(
                &execution,
                "fail-code-update",
                "fail",
                &json!({"status": "fail"}),
            ),
        )
        .await
        .expect("admit Code update that will fail");
    let failed_result = host
        .get_update_result(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            get_update_result_request(&execution, "fail-code-update"),
        )
        .await
        .expect("read failed Code update");
    let updated_query = host
        .query_execution(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            query_request(&execution, "status"),
        )
        .await
        .expect("query Code after update");

    // Assert
    assert!(rejected.is_err());
    assert!(missing_result.is_err());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&initial_query.payload).expect("initial JSON"),
        json!("pending")
    );
    assert_eq!(
        initial_query.observed_revision,
        u64::try_from(before_query.revision).expect("observed revision")
    );
    assert_eq!(after_query.revision, before_query.revision);
    assert_eq!(journal_after, journal_before);
    assert_eq!(accepted.state, pb::UpdateState::Accepted as i32);
    assert_eq!(result.state, pb::UpdateState::Completed as i32);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&result.payload).expect("result JSON"),
        json!({"status": "approved"})
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&updated_query.payload)
            .expect("updated query JSON"),
        json!("approved")
    );
    assert_eq!(failed_receipt.state, pb::UpdateState::Accepted as i32);
    assert_eq!(failed_result.state, pb::UpdateState::Failed as i32);
    assert!(!failed_result.error.is_empty());
}

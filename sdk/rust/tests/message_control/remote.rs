#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::future::pending as FuturePending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::task::JoinHandle as TaskJoinHandle;
use tonic::transport::Channel as TransportChannel;

use chrono::Utc;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::domain::error::FlektorError;
use flektor_contracts::domain::state::JobKind;
use flektor_contracts::domain::workflow::{MessageHandlerDefinition, ValueExpression};
use flektor_contracts::ports::{
    AuthorizationDecision, AuthorizationDenyReason, AuthorizationPort, AuthorizationRequest,
    ExecutionJournalStore, ExecutionStore, JobConsumer, JobQueue, StartRequest,
};
use flektor_host::embedded_host::EmbeddedControlHost;
use flektor_host::host::{FlektorRuntime, HostBuilder};
use flektor_host::protocol_impl::control::{ControlGrpcService, ControlHost};
use flektor_host::protocol_impl::flektor_control_v1 as pb;
use flektor_host::storage_postgres_implementation::PostgresStorage;
use flektor_runtime::local::volatile::VolatileJobQueue;
use flektor_sdk::code::host::{
    CodeUpdateHandler, CodeWorkerRegistry, CodeWorkflowDefinition, workflow_extension,
};
use tokio::net::TcpListener;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, transport::Server};

use super::local;

type ControlClient = pb::control_service_client::ControlServiceClient<TransportChannel>;

struct SwitchAuthorization {
    denied: AtomicBool,
    pending: AtomicBool,
    pending_started: UnboundedSender<()>,
    pending_cancelled: UnboundedSender<()>,
}

impl SwitchAuthorization {
    fn new() -> (Self, UnboundedReceiver<()>, UnboundedReceiver<()>) {
        let (started_tx, started_rx) = unbounded_channel();
        let (cancelled_tx, cancelled_rx) = unbounded_channel();
        (
            Self {
                denied: AtomicBool::default(),
                pending: AtomicBool::default(),
                pending_started: started_tx,
                pending_cancelled: cancelled_tx,
            },
            started_rx,
            cancelled_rx,
        )
    }
}

struct PendingAuthorization(UnboundedSender<()>);

impl Drop for PendingAuthorization {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

#[async_trait::async_trait]
impl AuthorizationPort for SwitchAuthorization {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        if self.pending.load(Ordering::SeqCst) {
            let _ = self.pending_started.send(());
            let _pending = PendingAuthorization(self.pending_cancelled.clone());
            FuturePending::<()>().await;
        }
        if self.denied.load(Ordering::SeqCst) {
            return Ok(AuthorizationDecision::Deny {
                decision_id: "remote-deny".into(),
                reason: AuthorizationDenyReason::PermissionDenied,
            });
        }
        Ok(AuthorizationDecision::Allow {
            decision_id: "remote-allow".into(),
            policy_revision: "test-v1".into(),
            granting_permission: request.permission,
        })
    }
}

async fn control_client(host: Arc<EmbeddedControlHost>) -> (ControlClient, TaskJoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind control listener");
    let address = listener.local_addr().expect("control address");
    let service = pb::control_service_server::ControlServiceServer::new(ControlGrpcService::new(
        host as Arc<dyn ControlHost>,
    ));
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("serve control service");
    });
    let client = ControlClient::connect(format!("http://{address}"))
        .await
        .expect("connect control client");
    (client, server)
}

fn authenticated<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}").parse().expect("bearer metadata"),
    );
    request
}

fn runtime_with_queue(
    storage: Arc<PostgresStorage>,
    queue: Arc<VolatileJobQueue>,
    authorization: Arc<SwitchAuthorization>,
) -> FlektorRuntime {
    let store: Arc<dyn ExecutionStore> = storage;
    let producer: Arc<dyn JobQueue> = queue.clone();
    let consumer: Arc<dyn JobConsumer> = queue;
    FlektorRuntime::from_host(
        HostBuilder::new()
            .store(store)
            .queue(producer, consumer)
            .authorization(authorization)
            .build()
            .expect("compose durable Host"),
    )
    .expect("runtime")
}

async fn assert_remote_message_edges(
    client: &ControlClient,
    execution: &ExecutionRef,
    token: &str,
    authorization: &SwitchAuthorization,
    pending_started: &mut UnboundedReceiver<()>,
    pending_cancelled: &mut UnboundedReceiver<()>,
) {
    // Arrange
    let mut client = client.clone();
    let signal = local::signal_request(execution);
    let mut expired_query = local::query_request(execution, "status");
    expired_query.deadline_ms = 1;
    let missing = ExecutionRef::new("missing-remote-target", "run-0").expect("missing target");

    // Act
    authorization.denied.store(true, Ordering::SeqCst);
    let denied_signal = client
        .send_signal(authenticated(signal, token))
        .await
        .expect_err("deny signal before routing");
    authorization.denied.store(false, Ordering::SeqCst);

    authorization.pending.store(true, Ordering::SeqCst);
    let deadline_error = client
        .query_execution(authenticated(expired_query, token))
        .await
        .expect_err("expire authorization");
    timeout(Duration::from_secs(3), pending_started.recv())
        .await
        .expect("server entered authorization before deadline")
        .expect("authorization start notification");
    timeout(Duration::from_secs(3), pending_cancelled.recv())
        .await
        .expect("deadline cancels authorization")
        .expect("cancellation notification");

    authorization.pending.store(false, Ordering::SeqCst);
    let missing_target = client
        .query_execution(authenticated(
            local::query_request(&missing, "status"),
            token,
        ))
        .await
        .expect_err("reject missing target");
    let undeclared_handler = client
        .query_execution(authenticated(
            local::query_request(execution, "missing-handler"),
            token,
        ))
        .await
        .expect_err("reject undeclared handler");

    authorization.pending.store(true, Ordering::SeqCst);
    let cancellation_request = local::query_request(execution, "status");
    let cancellation_token = token.to_owned();
    let cancellation_call = tokio::spawn(async move {
        client
            .query_execution(authenticated(cancellation_request, &cancellation_token))
            .await
    });
    timeout(Duration::from_secs(3), pending_started.recv())
        .await
        .expect("server entered authorization")
        .expect("authorization start notification");
    cancellation_call.abort();
    let _ = cancellation_call.await;
    timeout(Duration::from_secs(3), pending_cancelled.recv())
        .await
        .expect("client cancellation reaches authorization")
        .expect("cancellation notification");
    authorization.pending.store(false, Ordering::SeqCst);

    // Assert
    assert_eq!(denied_signal.code(), tonic::Code::PermissionDenied);
    assert_eq!(deadline_error.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(missing_target.code(), tonic::Code::NotFound);
    assert_eq!(undeclared_handler.code(), tonic::Code::Unavailable);
}

#[tokio::test]
async fn graph_message_semantics_survive_remote_grpc_transport() {
    // Arrange
    let Some(database) = local::PostgresDatabase::start().await else {
        return;
    };
    let storage = database.connect().await;
    let execution = ExecutionRef::new("graph-remote", "run-0").expect("execution");
    let mut view = local::graph_view(&execution.clone(), Utc::now());
    view.variables = serde_json::json!({"status": "pending"})
        .as_object()
        .cloned()
        .expect("variables")
        .into();
    let mut document = (*view.definition).clone();
    document.handlers.extend([
        MessageHandlerDefinition::Query {
            name: "status".into(),
            result: ValueExpression::Path("$.snapshot.variables.status".into()),
        },
        MessageHandlerDefinition::Update {
            name: "setStatus".into(),
            result: ValueExpression::Path("$.payload.status".into()),
            event: None,
            context: None,
            variables: Some(ValueExpression::Path("$.payload".into())),
            metadata: None,
        },
    ]);
    view.definition = Arc::new(document);
    storage
        .start(&NodeContext::new(), StartRequest::new(view, Vec::new()))
        .await
        .expect("start Graph execution");

    let queue = VolatileJobQueue::new(16);
    let (authorization, mut pending_started, mut pending_cancelled) = SwitchAuthorization::new();
    let authorization = Arc::new(authorization);
    let store: Arc<dyn ExecutionStore> = storage;
    let producer: Arc<dyn JobQueue> = queue.clone();
    let consumer: Arc<dyn JobConsumer> = queue.clone();
    let runtime = FlektorRuntime::from_host(
        HostBuilder::new()
            .store(store)
            .queue(producer, consumer)
            .authorization(authorization.clone())
            .build()
            .expect("compose authorized Host"),
    )
    .expect("runtime");
    let token = "e".repeat(64);
    let host = EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host");
    let (mut client, server) = control_client(host).await;

    // Act
    assert_remote_message_edges(
        &client,
        &execution,
        &token,
        &authorization,
        &mut pending_started,
        &mut pending_cancelled,
    )
    .await;

    let signal = local::signal_request(&execution);
    let initial_query = client
        .query_execution(authenticated(
            local::query_request(&execution, "status"),
            &token,
        ))
        .await
        .expect("query Graph execution remotely")
        .into_inner();
    let signal_receipt = client
        .send_signal(authenticated(signal.clone(), &token))
        .await
        .expect("send Graph signal remotely")
        .into_inner();
    let duplicate_signal = client
        .send_signal(authenticated(signal, &token))
        .await
        .expect("recover Graph signal receipt remotely")
        .into_inner();
    let update = local::submit_update_request(
        &execution,
        "remote-approve-order",
        "setStatus",
        &serde_json::json!({"status": "approved"}),
    );
    let accepted = client
        .submit_update(authenticated(update.clone(), &token))
        .await
        .expect("submit Graph update remotely")
        .into_inner();
    let result = client
        .get_update_result(authenticated(
            local::get_update_result_request(&execution, "remote-approve-order"),
            &token,
        ))
        .await
        .expect("recover Graph update result remotely")
        .into_inner();
    let duplicate_update = client
        .submit_update(authenticated(update, &token))
        .await
        .expect("recover duplicate Graph update remotely")
        .into_inner();
    let updated_query = client
        .query_execution(authenticated(
            local::query_request(&execution, "status"),
            &token,
        ))
        .await
        .expect("query updated Graph execution remotely")
        .into_inner();
    let jobs = queue
        .receive_batch(&NodeContext::new(), 16)
        .await
        .expect("receive Graph wake job");

    // Assert
    assert_eq!(initial_query.observed_revision, 4);
    assert_eq!(
        initial_query.consistency,
        pb::QueryConsistency::SnapshotCommitted as i32
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&initial_query.payload).expect("initial JSON"),
        serde_json::json!("pending")
    );
    assert!(signal_receipt.accepted);
    assert!(duplicate_signal.duplicate);
    assert_eq!(signal_receipt.signal_id, duplicate_signal.signal_id);
    assert_eq!(accepted.state, pb::UpdateState::Accepted as i32);
    assert_eq!(result.state, pb::UpdateState::Completed as i32);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&result.payload).expect("result JSON"),
        serde_json::json!("approved")
    );
    assert!(duplicate_update.duplicate);
    assert_eq!(duplicate_update.update_id, accepted.update_id);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&updated_query.payload)
            .expect("updated query JSON"),
        serde_json::json!("approved")
    );
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].job.execution, execution);

    server.abort();
}

#[tokio::test]
async fn code_message_semantics_survive_remote_grpc_transport() {
    // Arrange
    let Some(database) = local::PostgresDatabase::start().await else {
        return;
    };
    let storage = database.connect().await;
    let execution = ExecutionRef::new("code-remote", "run-0").expect("execution");
    let mut view = local::code_signal_view(&execution.clone(), Utc::now());
    view.variables = serde_json::json!({"status": "pending"})
        .as_object()
        .cloned()
        .expect("variables")
        .into();
    storage
        .start(&NodeContext::new(), StartRequest::new(view, Vec::new()))
        .await
        .expect("start Code execution");

    let definition = CodeWorkflowDefinition::builder("code-orders", "1.0.0")
        .signal_handler("refresh")
        .query_handler("status", local::code_status_query)
        .update_handler(
            "setStatus",
            CodeUpdateHandler::new(
                local::validate_code_status_update,
                local::execute_code_status_update,
            ),
        )
        .entrypoint("run", local::code_signal_run)
        .expect("Code workflow definition");
    let mut workers = CodeWorkerRegistry::default();
    workers
        .register_workflow(definition)
        .expect("register Code handlers");
    let queue = VolatileJobQueue::new(16);
    let (authorization, mut pending_started, mut pending_cancelled) = SwitchAuthorization::new();
    let authorization = Arc::new(authorization);
    let mut runtime = runtime_with_queue(storage, Arc::clone(&queue), authorization.clone());
    runtime
        .mount_workflow_extension(workflow_extension(Arc::new(workers)).expect("Code extension"))
        .expect("mount Code extension");
    let token = "f".repeat(64);
    let host = EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host");
    let (mut client, server) = control_client(host).await;

    // Act
    assert_remote_message_edges(
        &client,
        &execution,
        &token,
        &authorization,
        &mut pending_started,
        &mut pending_cancelled,
    )
    .await;

    let initial_query = client
        .query_execution(authenticated(
            local::query_request(&execution, "status"),
            &token,
        ))
        .await
        .expect("query Code execution remotely")
        .into_inner();
    let signal = local::signal_request(&execution);
    let signal_receipt = client
        .send_signal(authenticated(signal.clone(), &token))
        .await
        .expect("send Code signal remotely")
        .into_inner();
    let duplicate_signal = client
        .send_signal(authenticated(signal, &token))
        .await
        .expect("recover Code signal receipt remotely")
        .into_inner();
    let update = local::submit_update_request(
        &execution,
        "remote-code-approve",
        "setStatus",
        &serde_json::json!({"status": "approved"}),
    );
    let accepted = client
        .submit_update(authenticated(update.clone(), &token))
        .await
        .expect("submit Code update remotely")
        .into_inner();
    let result = client
        .get_update_result(authenticated(
            local::get_update_result_request(&execution, "remote-code-approve"),
            &token,
        ))
        .await
        .expect("recover Code update result remotely")
        .into_inner();
    let duplicate_update = client
        .submit_update(authenticated(update, &token))
        .await
        .expect("recover duplicate Code update remotely")
        .into_inner();
    let updated_query = client
        .query_execution(authenticated(
            local::query_request(&execution, "status"),
            &token,
        ))
        .await
        .expect("query updated Code execution remotely")
        .into_inner();
    let jobs = queue
        .receive_batch(&NodeContext::new(), 16)
        .await
        .expect("receive Code extension wake");

    // Assert
    assert_eq!(initial_query.observed_revision, 4);
    assert_eq!(
        initial_query.consistency,
        pb::QueryConsistency::SnapshotCommitted as i32
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&initial_query.payload).expect("initial JSON"),
        serde_json::json!("pending")
    );
    assert!(signal_receipt.accepted);
    assert!(duplicate_signal.duplicate);
    assert_eq!(signal_receipt.signal_id, duplicate_signal.signal_id);
    assert_eq!(accepted.state, pb::UpdateState::Accepted as i32);
    assert_eq!(result.state, pb::UpdateState::Completed as i32);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&result.payload).expect("result JSON"),
        serde_json::json!({"status": "approved"})
    );
    assert!(duplicate_update.duplicate);
    assert_eq!(duplicate_update.update_id, accepted.update_id);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&updated_query.payload)
            .expect("updated query JSON"),
        serde_json::json!("approved")
    );
    assert_eq!(jobs.len(), 1);
    let JobKind::ExtensionWake {
        extension_id,
        payload,
        ..
    } = &jobs[0].job.kind
    else {
        panic!("expected Code extension wake");
    };
    assert_eq!(extension_id, "code");
    assert_eq!(
        payload.payload.get("__flektorMessage"),
        Some(&serde_json::json!({
            "kind": "signal",
            "name": "refresh",
            "payload": {"event": {"orderId": "o-17"}}
        }))
    );

    server.abort();
}

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::json;

use super::tests::graph_view;
use super::{EmbeddedControlHost, GraphSignalDelivery};
use crate::contracts::durable::ExecutionCommandPort;
use crate::contracts::durable_signals::{
    QueryRequest, QueryResult, SignalReceipt, SignalRequest, UpdateReceipt, UpdateRequest,
    UpdateResult,
};
use crate::contracts::durable_types::{
    ContinueAsNewRequest, DurableCheckpoint, DurableControlEvent, DurableControlMessage,
    HeartbeatReceipt, HeartbeatRequest,
};
use crate::contracts::ports::ExecutionJournalStore;
use crate::contracts::ports::{
    EventIngressPort, EventIngressReceipt, EventIngressRequest, JobConsumer, JobQueue,
    SignalIngressRequest, StartRequest,
};
use crate::core_runtime::local::volatile::{VolatileExecutionStore, VolatileJobQueue};
use crate::domain::context::{ExecutionRef, NodeContext, ProductScope};
use crate::domain::error::{CoreError, ErrorCode};
use crate::domain::workflow::{MessageHandlerDefinition, ValueExpression, WorkflowStatus};
use crate::engine_core::host::HostBuilder;
use crate::engine_core::internal::{
    ControlScope, ExecutionRef as CoreExecutionRef, FlektorRuntime,
};
use crate::protocol_impl::control::ControlRequestContext;
use crate::protocol_impl::flektor_control_v1 as pb;

#[derive(Default)]
struct RecordingExecutionCommandPort {
    signals: Mutex<Vec<SignalRequest>>,
}

#[derive(Default)]
struct RecordingEventIngressPort {
    requests: Mutex<Vec<EventIngressRequest>>,
    signals: Mutex<Vec<SignalIngressRequest>>,
}

#[async_trait]
impl ExecutionCommandPort for RecordingExecutionCommandPort {
    async fn signal(&self, request: SignalRequest) -> Result<SignalReceipt, CoreError> {
        let receipt = SignalReceipt {
            request_id: request.request_id.clone(),
            accepted: true,
            duplicate: false,
            sequence: 1,
            accepted_at: chrono::Utc::now(),
            revision: 8,
            value: None,
        };
        self.signals
            .lock()
            .expect("signal requests lock")
            .push(request);
        Ok(receipt)
    }

    async fn query(&self, _request: QueryRequest) -> Result<QueryResult, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "query test port".into(),
        })
    }

    async fn update(&self, _request: UpdateRequest) -> Result<UpdateReceipt, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "update test port".into(),
        })
    }

    async fn update_result(
        &self,
        _execution: &ExecutionRef,
        _update_id: &str,
    ) -> Result<Option<UpdateResult>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "update result test port".into(),
        })
    }

    async fn checkpoint(
        &self,
        _execution: &ExecutionRef,
        _invocation_id: &str,
    ) -> Result<Option<DurableCheckpoint>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "checkpoint test port".into(),
        })
    }

    async fn drain_control_outbox(
        &self,
        _execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlMessage>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "outbox test port".into(),
        })
    }

    async fn control_events(
        &self,
        _execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlEvent>, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "events test port".into(),
        })
    }

    async fn record_heartbeat(
        &self,
        _request: HeartbeatRequest,
    ) -> Result<HeartbeatReceipt, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "heartbeat test port".into(),
        })
    }

    async fn continue_as_new(
        &self,
        _request: ContinueAsNewRequest,
    ) -> Result<ExecutionRef, CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "continue test port".into(),
        })
    }
}

#[async_trait]
impl EventIngressPort for RecordingEventIngressPort {
    async fn publish(
        &self,
        _context: &NodeContext,
        request: EventIngressRequest,
    ) -> Result<EventIngressReceipt, CoreError> {
        let receipt = EventIngressReceipt {
            event_id: request.event.event_id.clone(),
            delivered_waits: 0,
            duplicate: false,
        };
        self.requests
            .lock()
            .expect("event ingress requests lock")
            .push(request);
        Ok(receipt)
    }

    async fn publish_signal(
        &self,
        _context: &NodeContext,
        request: SignalIngressRequest,
    ) -> Result<SignalReceipt, CoreError> {
        let receipt = SignalReceipt {
            request_id: request.signal.request_id.clone(),
            accepted: true,
            duplicate: false,
            sequence: 1,
            accepted_at: chrono::Utc::now(),
            revision: 8,
            value: None,
        };
        self.requests
            .lock()
            .expect("event ingress requests lock")
            .push(request.ingress.clone());
        self.signals
            .lock()
            .expect("signal ingress requests lock")
            .push(request);
        Ok(receipt)
    }

    async fn recover(&self, _context: &NodeContext) -> Result<usize, CoreError> {
        Ok(0)
    }
}

#[tokio::test]
async fn graph_signal_is_sent_to_its_declared_wait_through_event_ingress() {
    // Arrange
    let token = "a".repeat(64);
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(Arc::clone(&queue)));
    let job_queue: Arc<dyn JobQueue> = queue.clone();
    let job_consumer: Arc<dyn JobConsumer> = queue;
    let mut view = graph_view("graph");
    view.metadata.scope = ProductScope::new("test-org", "tenant", "test").expect("product scope");
    view.metadata.namespace = "tenant".into();
    view.metadata.environment = "test".into();
    view.metadata.execution = view.execution.clone();
    view.metadata.workflow_id = "workflow".into();
    view.metadata.version = "1.0.0".into();
    let execution = view.execution.clone();
    store
        .start(&NodeContext::new(), StartRequest::new(view, Vec::new()))
        .await
        .expect("persist target execution");
    let control = Arc::new(RecordingExecutionCommandPort::default());
    let control_port: Arc<dyn ExecutionCommandPort> = control.clone();
    let ingress = Arc::new(RecordingEventIngressPort::default());
    let runtime_host = HostBuilder::new()
        .store(store)
        .queue(job_queue, job_consumer)
        .event_ingress(ingress.clone())
        .port("control", control_port)
        .expect("install durable control port")
        .build()
        .expect("Host builds");
    let runtime = FlektorRuntime::from_host(runtime_host).expect("runtime builds");
    let host =
        EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host builds");
    host.grant_test_organization(&token, "test-org");
    let request = pb::SendSignalRequest {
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
    };

    // Act
    let receipt = host
        .handle_send_signal(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
            request,
        )
        .await
        .expect("signal is accepted");

    // Assert
    let signals = control.signals.lock().expect("signal requests lock");
    assert!(signals.is_empty());
    drop(signals);
    assert!(receipt.accepted);
    let signal_requests = ingress
        .signals
        .lock()
        .expect("signal ingress requests lock");
    assert_eq!(signal_requests.len(), 1);
    assert_eq!(
        signal_requests[0].signal.handler_node.as_deref(),
        Some("wait")
    );
    assert_eq!(
        signal_requests[0].signal.payload,
        json!({"event": {"orderId": "o-17"}})
    );
    drop(signal_requests);
    let requests = ingress
        .requests
        .lock()
        .expect("event ingress requests lock");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].target_execution.as_ref(), Some(&execution));
    assert_eq!(requests[0].target_node.as_deref(), Some("wait"));
    assert_eq!(requests[0].event.event_type, "workflow.refresh");
    assert_eq!(requests[0].event.payload["orderId"], json!("o-17"));
    assert_eq!(requests[0].event.correlation_key, "order-17");
    assert_eq!(
        requests[0].event.event_id,
        GraphSignalDelivery::event_id(&execution, "signal-1")
    );
}

#[tokio::test]
async fn graph_query_returns_a_committed_snapshot_without_mutating_execution_or_journal() {
    // Arrange
    let token = "b".repeat(64);
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(Arc::clone(&queue)));
    let job_queue: Arc<dyn JobQueue> = queue.clone();
    let job_consumer: Arc<dyn JobConsumer> = queue;
    let mut view = graph_view("graph");
    view.metadata.scope = ProductScope::new("test-org", "tenant", "test").expect("scope");
    view.metadata.namespace = "tenant".into();
    view.metadata.environment = "test".into();
    view.metadata.execution = view.execution.clone();
    view.metadata.workflow_id = "workflow".into();
    view.metadata.version = "1.0.0".into();
    view.variables = json!({"count": 17})
        .as_object()
        .cloned()
        .expect("variables")
        .into();
    view.definition = Arc::new({
        let mut definition = (*view.definition).clone();
        definition.handlers.push(MessageHandlerDefinition::Query {
            name: "count".into(),
            result: ValueExpression::Path("$.snapshot.variables.count".into()),
        });
        definition
    });
    let execution = view.execution.clone();
    let store_context = NodeContext::new();
    store
        .start(&store_context, StartRequest::new(view, Vec::new()))
        .await
        .expect("persist target execution");
    let before = store
        .load(&store_context, &execution)
        .await
        .expect("load before query")
        .expect("target execution exists");
    let journal_before = serde_json::to_value(
        store
            .replay_events(&store_context, &execution)
            .await
            .expect("load journal before query"),
    )
    .expect("serialize journal before query");
    let runtime_host = HostBuilder::new()
        .store(store.clone())
        .queue(job_queue, job_consumer)
        .build()
        .expect("Host builds");
    let runtime = FlektorRuntime::from_host(runtime_host).expect("runtime builds");
    let host =
        EmbeddedControlHost::from_runtime(token.clone(), runtime).expect("control Host builds");
    host.grant_test_organization(&token, "test-org");

    // Act
    let response = host
        .handle_query_execution(
            ControlRequestContext {
                authorization: Some(format!("Bearer {token}")),
            },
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
                operation: "count".into(),
                payload: b"{}".to_vec(),
                content_type: "application/json".into(),
                deadline_ms: 1_000,
            },
        )
        .await
        .expect("Graph query succeeds");
    let after = store
        .load(&store_context, &execution)
        .await
        .expect("load after query")
        .expect("target execution remains");
    let journal_after = serde_json::to_value(
        store
            .replay_events(&store_context, &execution)
            .await
            .expect("load journal after query"),
    )
    .expect("serialize journal after query");

    // Assert
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&response.payload).expect("JSON"),
        json!(17)
    );
    assert_eq!(
        response.observed_revision,
        u64::try_from(before.revision).expect("revision")
    );
    assert_eq!(after.revision, before.revision);
    assert_eq!(journal_after, journal_before);
}

#[tokio::test]
async fn message_target_rejects_terminal_executions_with_a_typed_error() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(Arc::clone(&queue)));
    let mut view = graph_view("graph");
    view.status = WorkflowStatus::Succeeded;
    view.metadata.scope = ProductScope::new("test-org", "tenant", "test").expect("scope");
    view.metadata.namespace = "tenant".into();
    view.metadata.environment = "test".into();
    let execution = view.execution.clone();
    store
        .start(&NodeContext::new(), StartRequest::new(view, Vec::new()))
        .await
        .expect("persist terminal execution");
    let job_queue: Arc<dyn JobQueue> = queue.clone();
    let job_consumer: Arc<dyn JobConsumer> = queue;
    let runtime = FlektorRuntime::from_host(
        HostBuilder::new()
            .store(store)
            .queue(job_queue, job_consumer)
            .build()
            .expect("Host builds"),
    )
    .expect("runtime builds");
    let host =
        EmbeddedControlHost::from_runtime("t".repeat(64), runtime).expect("control Host builds");
    let scope = ControlScope {
        organization: "test-org".into(),
        namespace: "tenant".into(),
        environment: "test".into(),
    };
    let execution = CoreExecutionRef::new(execution.execution_id, execution.run_id)
        .expect("execution reference");

    // Act
    let result = host.message_target_view(&scope, &execution).await;

    // Assert
    let error = result.expect_err("terminal target is rejected");
    assert_eq!(error.envelope.code, ErrorCode::MessageTargetTerminal);
}

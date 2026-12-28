use flektor_sdk::{
    ExecutionStatus, Flektor, FlektorConnection, FlektorError, Scope, SessionTransport,
    StartOptions, Workflow, WorkflowRef,
};
use flektor_sdk::code::host::{
    CodeEntrypointFuture, CodeWorkerRegistry, CodeWorkflowDefinition, workflow_extension,
};
use flektor_sdk::code::runtime::{CodeContext, CodeError};
use flektor_sdk::host::HostComposition;
use serde_json::{Value, json};
use std::future::{poll_fn, Future};
use std::sync::Arc;

struct SessionSmoke;

impl SessionSmoke {
    fn graph(id: &str, input: Value) -> Value {
        json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": id, "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "core.end", "input": input}]
        })
    }

    fn yaml_graph() -> &'static [u8] {
        br#"
apiVersion: "1.0.0"
workflow:
  id: external-yaml-session
  entry:
    - finish
nodes:
  - id: finish
    operation: core.end
    input:
      format: yaml
"#
    }

    fn failing_graph() -> Value {
        json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "external-failing-session", "entry": ["call"]},
            "nodes": [{
                "id": "call",
                "operation": "core.workflow_call",
                "input": {"workflowId": "external-missing-child", "version": "1.0.0"}
            }]
        })
    }

    fn waiting_graph() -> Value {
        json!({
            "apiVersion": "1.0.0",
            "eventCatalog": {
                "revision": "1",
                "events": {
                    "external.never-published": {
                        "name": "external.never-published",
                        "schema": {"type": "object"}
                    }
                }
            },
            "workflow": {"id": "external-waiting-session", "entry": ["wait"]},
            "nodes": [{
                "id": "wait",
                "operation": "core.wait_event",
                "input": {
                    "eventName": "external.never-published",
                    "correlationKey": "smoke",
                    "timeoutMs": 60000,
                    "onTimeout": "fail"
                }
            }]
        })
    }

    fn code_definition(id: &'static str, entrypoint: &'static str) -> CodeWorkflowDefinition {
        CodeWorkflowDefinition::builder(id, "1.0.0")
            .entrypoint(entrypoint, Self::code_identity)
            .expect("valid Code workflow definition")
    }

    fn code_identity<'a>(
        context: &'a mut CodeContext,
        input: Value,
    ) -> CodeEntrypointFuture<'a> {
        Box::pin(async move {
            let _ = context;
            Ok::<_, CodeError>(input)
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn managed_session_registers_json_and_preserves_start_identifiers() {
    // Arrange
    let session = Flektor::create(Scope::new("test-org", "test-project", "test")).await.expect("create default session");
    let registration = session
        .register(SessionSmoke::graph(
            "external-json-session",
            json!({"format": "json"}),
        ))
        .await
        .expect("register JSON workflow");
    let options = StartOptions {
        request_id: Some("external-request-1".into()),
        idempotency_key: Some("external-idempotency-1".into()),
        ..StartOptions::default()
    };

    // Act
    let result = session
        .run_with_options(&registration, json!({}), options)
        .await
        .expect("run registered workflow");

    // Assert
    assert_eq!(registration.reference.version.as_deref(), Some("1.0.0"));
    assert_eq!(result.status, ExecutionStatus::Succeeded);
    assert_eq!(result.output, Some(json!({"format": "json"})));
    assert_eq!(result.request_id, "external-request-1");
    assert_eq!(result.idempotency_key, "external-idempotency-1");
    let serialized_result = serde_json::to_value(&result).expect("serialize result");
    assert_eq!(serialized_result["requestId"], "external-request-1");
    assert_eq!(serialized_result["idempotencyKey"], "external-idempotency-1");
    session.close().await.expect("close managed session");
}

#[tokio::test(flavor = "current_thread")]
async fn managed_session_registers_yaml_document() {
    // Arrange
    let session = Flektor::create(Scope::new("test-org", "test-project", "test")).await.expect("create default session");
    let document = Workflow::parse(SessionSmoke::yaml_graph()).expect("parse YAML workflow");

    // Act
    let registration = session.register(document).await.expect("register YAML workflow");
    let result = session
        .run(&registration, json!({}))
        .await
        .expect("run YAML workflow");

    // Assert
    assert_eq!(result.status, ExecutionStatus::Succeeded);
    assert_eq!(result.output, Some(json!({"format": "yaml"})));
    session.close().await.expect("close managed session");
}

#[tokio::test(flavor = "current_thread")]
async fn closing_remote_session_keeps_managed_server_available() {
    // Arrange
    let managed = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .transport(SessionTransport::Loopback)
        .build()
        .await
        .expect("create managed session");
    let connection: FlektorConnection = managed.connection().expect("managed connection");
    let remote = Flektor::connect(connection)
        .await
        .expect("connect remote session");
    let registration = remote
        .register(SessionSmoke::graph(
            "external-remote-session",
            json!({"owner": "managed"}),
        ))
        .await
        .expect("register through remote session");

    // Act
    let remote_result = remote
        .run(&registration, json!({}))
        .await
        .expect("remote execution completes");
    remote.close().await.expect("close remote session");
    let managed_result = managed
        .run(&registration, json!({}))
        .await
        .expect("managed server remains available");

    // Assert
    assert_eq!(remote_result.status, ExecutionStatus::Succeeded);
    assert_eq!(managed_result.status, ExecutionStatus::Succeeded);
    managed.close().await.expect("close managed session");
}

#[tokio::test(flavor = "current_thread")]
async fn conflicting_reference_and_start_scope_returns_a_typed_error() {
    // Arrange
    let session = Flektor::create(Scope::new("test-org", "test-project", "test")).await.expect("create default session");
    let reference = WorkflowRef::in_scope("orders", "production", "checkout", "1.0.0");
    let options = StartOptions {
        scope: Some(Scope::new("test-org", "orders", "staging")),
        ..StartOptions::default()
    };

    // Act
    let error = match session
        .start_with_options(reference, json!({}), options)
        .await
    {
        Ok(_) => panic!("conflicting scope must fail before start"),
        Err(error) => error,
    };

    // Assert
    assert!(matches!(error, FlektorError::InvalidWorkflowDefinition(_)));
    session.close().await.expect("close managed session");
}

#[tokio::test(flavor = "current_thread")]
async fn run_returns_terminal_workflow_failure_as_an_outcome() {
    // Arrange
    let session = Flektor::create(Scope::new("test-org", "test-project", "test")).await.expect("create managed session");
    let registration = session
        .register(SessionSmoke::failing_graph())
        .await
        .expect("register workflow with missing child");

    // Act
    let result = session
        .run(&registration, json!({}))
        .await
        .expect("workflow failure is an execution outcome");

    // Assert
    assert_eq!(result.status, ExecutionStatus::Failed);
    assert!(result.error.is_some());
    session.close().await.expect("close managed session");
}

#[tokio::test(flavor = "current_thread")]
async fn activation_family_exposes_managed_connection_settings() {
    // Arrange
    let session = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .transport(SessionTransport::Loopback)
        .build()
        .await
        .expect("create managed session");
    let expected = session.connection().expect("managed connection");

    // Act
    let actual = session
        .activations()
        .connection()
        .expect("activation connection");

    // Assert
    assert_eq!(actual, expected);
    session.close().await.expect("close managed session");
}

#[tokio::test(flavor = "current_thread")]
async fn default_session_serves_its_host_without_a_listener() {
    // Arrange
    let session = Flektor::create(Scope::new("test-org", "test-project", "test")).await.expect("create managed session");

    // Act
    let endpoint = session.endpoint().map(str::to_owned);
    let token = session.token().map(str::to_owned);
    let connection = session.connection();
    let activation_connection = session.activations().connection();

    // Assert
    assert_eq!(endpoint, None);
    assert_eq!(token, None);
    assert_eq!(connection, None);
    assert_eq!(activation_connection, None);
    session.close().await.expect("close managed session");
}

#[tokio::test(flavor = "current_thread")]
async fn cancelling_result_wait_leaves_the_workflow_running() {
    // Arrange
    let session = Flektor::create(Scope::new("test-org", "test-project", "test")).await.expect("create managed session");
    let registration = session
        .register(SessionSmoke::waiting_graph())
        .await
        .expect("register waiting workflow");
    let handle = session
        .start_with_options(
            &registration,
            json!({}),
            StartOptions {
                execution_id: Some("external-cancelled-wait".into()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start waiting workflow");
    let execution = handle
        .snapshot_typed()
        .await
        .expect("started workflow is queryable")
        .execution;
    let (started, ready) = tokio::sync::oneshot::channel();
    let wait = tokio::spawn(async move {
        let mut started = Some(started);
        let mut result = Box::pin(handle.result());
        poll_fn(move |context| {
            let result = result.as_mut().poll(context);
            if result.is_pending() {
                if let Some(started) = started.take() {
                    let _ = started.send(());
                }
            }
            result
        })
        .await
    });
    ready.await.expect("result wait started");

    // Act
    wait.abort();
    let wait_result = wait.await;
    let snapshot = session
        .executions()
        .get(execution)
        .await
        .expect("workflow remains queryable");

    // Assert
    assert!(wait_result.expect_err("result wait was cancelled").is_cancelled());
    assert!(!matches!(snapshot.status.as_str(), "cancelled" | "terminated"));
    session.close().await.expect("close managed session");
}

#[tokio::test(flavor = "current_thread")]
async fn repeated_start_delivery_preserves_request_and_idempotency_identifiers() {
    // Arrange
    let session = Flektor::create(Scope::new("test-org", "test-project", "test")).await.expect("create managed session");
    let registration = session
        .register(SessionSmoke::graph(
            "external-retry-session",
            json!({"delivery": "retry"}),
        ))
        .await
        .expect("register retry workflow");
    let options = StartOptions {
        request_id: Some("external-retry-request".into()),
        idempotency_key: Some("external-retry-key".into()),
        execution_id: Some("external-retry-execution".into()),
        run_id: Some("external-retry-run".into()),
        ..StartOptions::default()
    };
    let first = session
        .start_with_options(&registration, json!({}), options.clone())
        .await
        .expect("deliver first start request");
    let first_metadata = (
        first.id().to_owned(),
        first.request_id().to_owned(),
        first.idempotency_key().to_owned(),
    );

    // Act
    let retry = session
        .start_with_options(&registration, json!({}), options)
        .await
        .expect("redeliver identical start request");
    let retry_metadata = (
        retry.id().to_owned(),
        retry.request_id().to_owned(),
        retry.idempotency_key().to_owned(),
    );
    retry.close().await.expect("release retry result wait");
    first.close().await.expect("release first result wait");

    // Assert
    assert_eq!(retry_metadata, first_metadata);
    assert!(!retry_metadata.0.is_empty());
    assert_eq!(retry_metadata.1, "external-retry-request");
    assert_eq!(retry_metadata.2, "external-retry-key");
    session.close().await.expect("close managed session");
}

#[tokio::test(flavor = "current_thread")]
async fn failed_code_registration_keeps_the_existing_callback_runnable() {
    // Arrange
    let definition = SessionSmoke::code_definition("external-code-session", "identity");
    let conflicting = SessionSmoke::code_definition("external-code-session", "replacement");
    let mut workers = CodeWorkerRegistry::default();
    workers
        .register_workflow(definition.clone())
        .expect("register Code callback");
    let extension = workflow_extension(Arc::new(workers)).expect("create Code extension");
    let session = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .composition(HostComposition::stateless().mount_workflow_extension(extension))
        .build()
        .await
        .expect("build Code session");
    let registration = session
        .register(definition)
        .await
        .expect("register Code workflow");

    // Act
    let rejected = session.register(conflicting).await;
    let result = session
        .run(&registration, json!({"value": "retained"}))
        .await
        .expect("run registered Code callback");

    // Assert
    assert!(rejected.is_err());
    assert_eq!(result.status, ExecutionStatus::Succeeded);
    assert_eq!(result.output, Some(json!({"value": "retained"})));
    session.close().await.expect("close Code session");
}

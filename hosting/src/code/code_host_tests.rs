use super::{
    BorrowedCodeNotifications, BorrowedCodeReplayCommands, CodeWorkerErrorCategory,
    invalid_worker_error,
};
use crate::code::code_contracts::{ActivationCodeExt, ActivationCompletionCodeExt};
use crate::code::code_contracts::{
    CodeBoundaryOutcome, CodeCommand, CodeCommandBatch, CodeInvocationIdentity,
    CodeInvocationRequest, CodeNotification, CodeNotificationResult, CodePayload, CodeProgress,
    CodeProgressState, CodeVersionDecision,
};
use crate::code::code_host;
use crate::code::code_host::{
    CodeEntrypointFuture, CodeMessageContext, CodeMessageUpdate, CodeUpdateHandler,
    CodeWorkerAdapter, CodeWorkerError, CodeWorkerRegistry, CodeWorkflowBuilder,
    CodeWorkflowDefinition, CodeWorkflowDescriptor, CodeWorkflowEntryPoint,
    CodeWorkflowRegistration, code_worker_activation_id,
};
use crate::code::code_runtime::ResolveError;
use crate::code::code_runtime::{CodeContext, CodeError, ValueOrFailure};
use crate::code::manifest::HandlerKind;
use crate::code::shared_core::VmError;
use flektor_contracts::domain::context::{ExecutionRef, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::extension::{
    AppendOnlyHistory, ValueOrFailure as ServiceValueOrFailure,
};
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{DefinitionArtifact, WorkflowRef};
use flektor_contracts::durable_record::DurableExecution;
use flektor_contracts::durable_signals::HandlerKey;
use flektor_contracts::ports::{
    Activation, ActivationIntent, ActivationOutcome, WorkerActivationPort, WorkerActivationResult,
};
use flektor_core::engine_api::service::{
    Command, CommandMessage, Failure, InvocationTarget, NotificationMessage,
};
use flektor_core::engine_api::{
    WorkflowCommandBatch, WorkflowExecutionContext, WorkflowExecutionOutcome,
    WorkflowExtensionRegistry,
};
use serde_json::Value;
use std::future::Future as FutureFuture;
use std::pin::Pin as PinPin;
use std::sync::Arc as SyncArc;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

static BOUNDARY_CALLS: AtomicUsize = AtomicUsize::new(0);

#[test]
fn borrowed_replay_serialization_matches_owned_code_protocol_values() {
    let command = Command::End;
    let commands = AppendOnlyHistory::from_vec(vec![CommandMessage {
        index: 0,
        fingerprint: command.fingerprint(),
        command: command.clone(),
    }]);
    let notifications = AppendOnlyHistory::from_vec(vec![
        NotificationMessage {
            completion_id: 1,
            result: ServiceValueOrFailure::Value {
                bytes: vec![0, 255],
                content_type: "application/octet-stream".into(),
            },
        },
        NotificationMessage {
            completion_id: 2,
            result: ServiceValueOrFailure::Void,
        },
        NotificationMessage {
            completion_id: 3,
            result: ServiceValueOrFailure::Failure(Failure {
                code: "failed".into(),
                message: "redacted".into(),
                retryable: true,
            }),
        },
    ]);

    let borrowed_commands = serde_json::to_value(BorrowedCodeReplayCommands(&commands))
        .expect("borrowed commands serialize");
    let borrowed_notifications = serde_json::to_value(BorrowedCodeNotifications(&notifications))
        .expect("borrowed notifications serialize");
    let owned_commands = vec![CodeCommand {
        index: 0,
        name: "End".into(),
        boundary_id: None,
        payload: serde_json::to_value(command).expect("command serializes"),
        required_capabilities: Default::default(),
    }];
    let owned_notifications = notifications
        .iter()
        .cloned()
        .map(CodeNotification::from)
        .collect::<Vec<_>>();

    assert_eq!(
        borrowed_commands,
        serde_json::to_value(owned_commands).expect("owned commands serialize")
    );
    assert_eq!(
        borrowed_notifications,
        serde_json::to_value(owned_notifications).expect("owned notifications serialize")
    );
}

#[test]
fn code_manifest_diagnostics_keep_the_stable_code_without_source_values() {
    // Arrange
    let expected_code = "CODE_WORKER_INVALID";
    let user_value = "USER_VALUE_SENTINEL";

    // Act
    let error = invalid_worker_error(CodeWorkerError::InvalidManifest(user_value.into()));

    // Assert
    assert_eq!(error.code, expected_code);
    assert_eq!(error.category, CodeWorkerErrorCategory::Invalid);
    assert!(!error.retryable);
    assert!(error.terminal);
    assert!(!error.message.contains(user_value));
}

struct CapturingWorkerActivationPort {
    intents: Mutex<Vec<ActivationIntent>>,
}

#[async_trait::async_trait]
impl WorkerActivationPort for CapturingWorkerActivationPort {
    async fn activate(
        &self,
        intent: ActivationIntent,
    ) -> Result<WorkerActivationResult, CoreError> {
        self.intents
            .lock()
            .expect("intent lock")
            .push(intent.clone());
        let request: CodeInvocationRequest =
            serde_json::from_slice(&intent.task).expect("Code task");
        let result = serde_json::to_vec(
            &CodeCommandBatch::new(
                request.replay_commands.len() as u32,
                Vec::new(),
                Vec::new(),
                CodeProgress::completed(
                    CodePayload::inline_json(&serde_json::json!({"done": true}))
                        .expect("output payload"),
                ),
                request.observed_cursor,
            )
            .expect("command batch"),
        )
        .expect("encode command batch");
        Ok(WorkerActivationResult {
            activation_id: intent.activation_id,
            delivery_attempt: 1,
            fence: 17,
            outcome: ActivationOutcome::Succeeded(result),
        })
    }
}

macro_rules! test_workflow {
    ($ty:ident, $function:ident, $id:literal, $boundaries:expr, $capabilities:expr) => {
        struct $ty;

        impl CodeWorkflowRegistration for $ty {
            fn descriptor() -> CodeWorkflowDescriptor {
                CodeWorkflowDescriptor::new(
                    $id,
                    "1.0.0",
                    stringify!($function),
                    $boundaries,
                    $capabilities,
                )
            }
        }

        impl CodeWorkflowEntryPoint for $ty {
            fn invoke(
                context: &mut CodeContext,
                input: Value,
            ) -> std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<Value, CodeError>> + Send + '_>,
            > {
                Box::pin($function(context, input))
            }
        }
    };
}

test_workflow!(
    OrdersWorkflow,
    orders,
    "orders",
    &["charge-card"],
    &["network"]
);

async fn orders(ctx: &mut CodeContext, input: Value) -> Result<Value, CodeError> {
    let _ = ctx;
    Ok(input)
}

test_workflow!(
    VersionedOrdersWorkflow,
    versioned_orders,
    "orders",
    &[],
    &[]
);

async fn versioned_orders(ctx: &mut CodeContext, _input: Value) -> Result<Value, CodeError> {
    let version = ctx.version("fraud-check", 1, 2).await?;
    Ok(serde_json::json!({"version": version}))
}

async fn versioned_orders_v2(ctx: &mut CodeContext, _input: Value) -> Result<Value, CodeError> {
    let version = ctx.version("fraud-check", 2, 2).await?;
    Ok(serde_json::json!({"version": version}))
}

fn versioned_orders_entrypoint<'a>(
    context: &'a mut CodeContext,
    input: Value,
) -> CodeEntrypointFuture<'a> {
    Box::pin(versioned_orders(context, input))
}

fn versioned_orders_v2_entrypoint<'a>(
    context: &'a mut CodeContext,
    input: Value,
) -> CodeEntrypointFuture<'a> {
    Box::pin(versioned_orders_v2(context, input))
}

test_workflow!(
    BoundaryOrdersWorkflow,
    boundary_orders,
    "boundary-orders",
    &["charge-card"],
    &["network"]
);

async fn boundary_orders(ctx: &mut CodeContext, input: Value) -> Result<Value, CodeError> {
    let _ = ctx
        .boundary("charge-card", input.clone(), |value| async move {
            BOUNDARY_CALLS.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .await?;
    Ok(input)
}

test_workflow!(AwaitedCallWorkflow, awaited_call, "awaited-call", &[], &[]);

async fn awaited_call(ctx: &mut CodeContext, input: Value) -> Result<Value, CodeError> {
    let payload = serde_json::to_vec(&input)
        .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
    let future = ctx
        .workflow_ref(WorkflowRef::in_namespace("local", "graph-child", "1.0.0"))
        .run(payload, "application/json")?;
    let resolved = ctx.resolve(&future)?;
    let [ValueOrFailure::Value { bytes, .. }] = resolved.as_slice() else {
        return Ok(Value::Null);
    };
    serde_json::from_slice(bytes)
        .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))
}

struct ConflictingOrdersWorkflow;

impl CodeWorkflowRegistration for ConflictingOrdersWorkflow {
    fn descriptor() -> CodeWorkflowDescriptor {
        OrdersWorkflow::descriptor()
    }
}

impl CodeWorkflowEntryPoint for ConflictingOrdersWorkflow {
    fn invoke(
        _context: &mut CodeContext,
        input: Value,
    ) -> PinPin<Box<dyn FutureFuture<Output = Result<Value, CodeError>> + Send + '_>> {
        Box::pin(async move { Ok(input) })
    }
}

fn request(
    adapter: &CodeWorkerAdapter,
    identity: CodeInvocationIdentity,
    replay_commands: Vec<CodeCommand>,
    boundary_history: Vec<CodeBoundaryOutcome>,
) -> CodeInvocationRequest {
    let activation_id = identity.invocation_id.clone();
    CodeInvocationRequest {
        identity,
        activation_id,
        workflow_id: "orders".into(),
        workflow_version: "1.0.0".into(),
        document_digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000"
            .into(),
        manifest_digest: adapter.descriptor().digest().to_string(),
        entrypoint: adapter.descriptor().entrypoint().into(),
        language: "rust".into(),
        now: chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("timestamp"),
        input: CodePayload::inline_json(&serde_json::json!({"order": 7})).expect("input"),
        replay_commands,
        notifications: Vec::new(),
        boundary_history,
        version_history: Vec::new(),
        observed_cursor: 0,
        deadline_at: None,
        trace_context: None,
        cancellation_requested: false,
    }
}

#[tokio::test]
async fn rust_worker_replays_version_choices_across_revisions() {
    let adapter = CodeWorkerAdapter::from_registration::<VersionedOrdersWorkflow>();
    let identity = CodeInvocationIdentity::new(
        ProductScope::default(),
        ExecutionRef::new("execution", "run").expect("execution"),
        "__main__",
        1,
    )
    .expect("identity");
    let first_request = request(&adapter, identity.clone(), Vec::new(), Vec::new());

    let first = adapter
        .execute_with(first_request, versioned_orders_entrypoint)
        .await
        .expect("first execution");
    let mut replay_request = request(&adapter, identity.clone(), Vec::new(), Vec::new());
    replay_request.version_history = first.version_decisions.clone();
    let replayed = adapter
        .execute_with(replay_request, versioned_orders_entrypoint)
        .await
        .expect("replayed execution");

    assert_eq!(first.version_decisions[0].version, 2);
    assert_eq!(replayed.version_decisions, Vec::new());
    assert_eq!(
        first
            .progress
            .output
            .as_ref()
            .expect("first output")
            .inline_value()
            .expect("JSON output"),
        serde_json::json!({"version": 2})
    );
    assert_eq!(
        replayed
            .progress
            .output
            .as_ref()
            .expect("replayed output")
            .inline_value()
            .expect("JSON output"),
        serde_json::json!({"version": 2})
    );

    let mut unsupported_request = request(&adapter, identity, Vec::new(), Vec::new());
    unsupported_request.version_history = vec![CodeVersionDecision {
        change_id: "fraud-check".into(),
        version: 1,
        command_index: 0,
    }];
    let unsupported = adapter
        .execute_with(unsupported_request, versioned_orders_v2_entrypoint)
        .await
        .expect("unsupported range becomes a failed progress result");

    let error = unsupported.progress.error.expect("version failure");
    assert_eq!(error.code, "CODE_VERSION_UNSUPPORTED");
    assert_eq!(error.category, CodeWorkerErrorCategory::Pausable);
    assert_eq!(error.details["journaled"], 1);
}

#[test]
fn descriptor_digest_and_registration_are_stable() {
    // Arrange
    let mut registry = CodeWorkerRegistry::default();
    let descriptor = OrdersWorkflow::descriptor();
    let _ = orders;

    // Act
    registry
        .register_descriptor(descriptor.clone())
        .expect("registration");
    let adapter = CodeWorkerAdapter::from_registration::<OrdersWorkflow>();
    let workflow = adapter
        .registration(ProductScope::default())
        .expect("workflow registration");

    // Assert
    let descriptor = registry.get("orders", "1.0.0").expect("descriptor");
    assert_eq!(descriptor.entrypoint(), "orders");
    assert_eq!(descriptor.workflow_id(), "orders");
    assert_eq!(descriptor.boundaries(), &["charge-card"]);
    assert_eq!(descriptor.manifest().capabilities.len(), 1);
    assert!(descriptor.digest().as_str().starts_with("sha256:"));
    assert_eq!(workflow.definition_id, "orders");
    assert_eq!(workflow.program.owner_key(), "code");
    assert_eq!(workflow.artifact.digest, descriptor.digest());
    assert_eq!(workflow.version.to_string(), "1.0.0");
}

fn orders_entrypoint<'a>(context: &'a mut CodeContext, input: Value) -> CodeEntrypointFuture<'a> {
    Box::pin(orders(context, input))
}

fn other_entrypoint<'a>(_context: &'a mut CodeContext, input: Value) -> CodeEntrypointFuture<'a> {
    Box::pin(async move { Ok(input) })
}

fn echo_message(context: CodeMessageContext<'_>) -> Result<Value, CodeError> {
    Ok(context.payload().clone())
}

fn inspect_message(context: CodeMessageContext<'_>) -> Result<Value, CodeError> {
    Ok(serde_json::json!({
        "payload": context.payload(),
        "event": context.event(),
        "context": context.context(),
        "variables": context.variables(),
        "metadata": context.metadata(),
    }))
}

fn fail_message(_context: CodeMessageContext<'_>) -> Result<Value, CodeError> {
    Err(ResolveError::Pending.into())
}

fn fail_update(_context: CodeMessageContext<'_>) -> Result<CodeMessageUpdate, CodeError> {
    Err(ResolveError::Pending.into())
}

fn update_variables(context: CodeMessageContext<'_>) -> Result<CodeMessageUpdate, CodeError> {
    Ok(CodeMessageUpdate {
        result: context.payload().clone(),
        variables: Some(serde_json::json!({"updated": true})),
        ..CodeMessageUpdate::default()
    })
}

fn accept_update(_context: CodeMessageContext<'_>) -> Result<(), CodeError> {
    Ok(())
}

fn reject_update(_context: CodeMessageContext<'_>) -> Result<(), CodeError> {
    Err(ResolveError::Pending.into())
}

fn constant_message(_context: CodeMessageContext<'_>) -> Result<Value, CodeError> {
    Ok(serde_json::json!("constant"))
}

fn orders_builder() -> CodeWorkflowBuilder {
    CodeWorkflowDefinition::builder("orders", "1.0.0")
        .boundaries(&["charge-card"])
        .capabilities(&["network"])
}

#[test]
fn builder_definition_has_the_same_digest_as_the_trait_registration() {
    // Arrange
    let expected = OrdersWorkflow::descriptor();

    // Act
    let definition = orders_builder()
        .entrypoint("orders", orders_entrypoint)
        .expect("valid definition");

    // Assert
    assert_eq!(definition.descriptor(), &expected);
    assert_eq!(definition.descriptor().digest(), expected.digest());
    assert_eq!(
        definition.into_descriptor().digest().as_str(),
        "sha256:7023136963162e219ee0de3f67fc4a7a60945da3cdf406809cfbf74017c05cd3"
    );
}

#[test]
fn builder_rejects_invalid_identity_entrypoints_and_names() {
    // Arrange
    let cases = [
        orders_builder().entrypoint("", orders_entrypoint),
        orders_builder().entrypoint(" orders", orders_entrypoint),
        orders_builder()
            .capabilities(&["a", "a"])
            .entrypoint("orders", orders_entrypoint),
        orders_builder()
            .capabilities(&[" a"])
            .entrypoint("orders", orders_entrypoint),
        orders_builder()
            .boundaries(&["a", "a"])
            .entrypoint("orders", orders_entrypoint),
        CodeWorkflowDefinition::builder(" ", "1.0.0").entrypoint("orders", orders_entrypoint),
        CodeWorkflowDefinition::builder("orders", "not-semver")
            .entrypoint("orders", orders_entrypoint),
    ];

    // Act
    let failures = cases.iter().filter(|case| case.is_err()).count();

    // Assert
    assert_eq!(failures, cases.len());
    assert!(matches!(
        &cases[0],
        Err(CodeWorkerError::InvalidManifest(_))
    ));
}

#[test]
fn builder_rejects_entrypoint_names_over_the_artifact_limit() {
    // Arrange
    let name: &'static str = Box::leak("e".repeat(257).into_boxed_str());

    // Act
    let result = orders_builder().entrypoint(name, orders_entrypoint);

    // Assert
    assert!(matches!(result, Err(CodeWorkerError::InvalidManifest(_))));
}

#[test]
fn registering_the_same_workflow_function_is_idempotent() {
    // Arrange
    let mut registry = CodeWorkerRegistry::default();
    let definition = orders_builder()
        .entrypoint("orders", orders_entrypoint)
        .expect("definition");

    // Act
    let first = registry.register_workflow(definition.clone());
    let second = registry.register_workflow(definition);

    // Assert
    assert_eq!(first, Ok(()));
    assert_eq!(second, Ok(()));
    assert_eq!(registry.descriptors().count(), 1);
}

#[test]
fn registering_a_different_function_for_the_same_digest_is_a_conflict() {
    // Arrange
    let mut registry = CodeWorkerRegistry::default();
    registry
        .register_workflow(
            orders_builder()
                .entrypoint("orders", orders_entrypoint)
                .expect("definition"),
        )
        .expect("first registration");
    let conflicting = orders_builder()
        .entrypoint("orders", other_entrypoint)
        .expect("definition");

    // Act
    let error = registry
        .register_workflow(conflicting)
        .expect_err("conflict");

    // Assert
    assert_eq!(
        error,
        CodeWorkerError::RegistrationConflict("orders@1.0.0".into())
    );
}

#[test]
fn builder_declares_and_registers_code_message_handlers() {
    // Arrange
    let definition = orders_builder()
        .signal_handler("refresh")
        .query_handler("lookup", inspect_message)
        .update_handler(
            "replace",
            CodeUpdateHandler::new(accept_update, update_variables),
        )
        .entrypoint("orders", orders_entrypoint)
        .expect("message handlers are valid");
    let mut registry = CodeWorkerRegistry::default();
    registry
        .register_workflow(definition.clone())
        .expect("register workflow");
    let control_handlers = registry.control_handlers();
    let query_key = HandlerKey::new("orders", "1.0.0", "lookup");
    let update_key = HandlerKey::new("orders", "1.0.0", "replace");
    let snapshot = DurableExecution::new(
        ExecutionRef::new("execution", "run").expect("execution"),
        "orders",
        "1.0.0",
        serde_json::json!({"state": "event"}),
        serde_json::json!({"state": "context"}),
        serde_json::json!({"state": "variables"}),
        serde_json::json!({"state": "metadata"}),
    )
    .expect("durable snapshot");

    // Act
    let query_result = control_handlers
        .query(&query_key)
        .expect("query is registered")
        .execute(&snapshot, &serde_json::json!({"id": 7}));
    let update_result = control_handlers
        .update(&update_key)
        .expect("update is registered")
        .execute(&snapshot, &serde_json::json!({"count": 2}));

    // Assert
    assert!(control_handlers.signal_declared(&HandlerKey::new("orders", "1.0.0", "refresh")));
    assert_eq!(
        query_result.expect("query result"),
        serde_json::json!({
            "payload": {"id": 7},
            "event": {"state": "event"},
            "context": {"state": "context"},
            "variables": {"state": "variables"},
            "metadata": {"state": "metadata"},
        })
    );
    let update = update_result.expect("update result");
    assert_eq!(update.result, Ok(serde_json::json!({"count": 2})));
    assert_eq!(update.variables, Some(serde_json::json!({"updated": true})));
    let handlers = definition.descriptor().manifest().handlers.as_slice();
    assert!(
        handlers
            .iter()
            .any(|handler| { handler.name == "refresh" && handler.kind == HandlerKind::Signal })
    );
    assert!(
        handlers
            .iter()
            .any(|handler| { handler.name == "lookup" && handler.kind == HandlerKind::Query })
    );
    assert!(
        handlers
            .iter()
            .any(|handler| { handler.name == "replace" && handler.kind == HandlerKind::Update })
    );
}

#[test]
fn code_message_handler_errors_remain_typed_at_the_registry_boundary() {
    // Arrange
    let mut registry = CodeWorkerRegistry::default();
    registry
        .register_workflow(
            orders_builder()
                .query_handler("lookup", fail_message)
                .update_handler(
                    "replace",
                    CodeUpdateHandler::new(reject_update, fail_update),
                )
                .entrypoint("orders", orders_entrypoint)
                .expect("definition"),
        )
        .expect("register workflow");
    let handlers = registry.control_handlers();
    let snapshot = DurableExecution::new(
        ExecutionRef::new("execution", "run").expect("execution"),
        "orders",
        "1.0.0",
        serde_json::json!({}),
        serde_json::json!({}),
        serde_json::json!({}),
        serde_json::json!({}),
    )
    .expect("durable snapshot");

    // Act
    let query = handlers
        .query(&HandlerKey::new("orders", "1.0.0", "lookup"))
        .expect("query handler")
        .execute(&snapshot, &Value::Null);
    let update_handler = handlers
        .update(&HandlerKey::new("orders", "1.0.0", "replace"))
        .expect("update handler");
    let validation = update_handler.validate(&snapshot, &Value::Null);
    let update = update_handler.execute(&snapshot, &Value::Null);

    // Assert
    assert_eq!(
        query,
        Err(CoreError::Message {
            message: "future_pending".into()
        })
    );
    assert_eq!(
        validation,
        Err(CoreError::Message {
            message: "future_pending".into()
        })
    );
    assert!(matches!(
        update,
        Err(CoreError::Message { message }) if message == "future_pending"
    ));
}

#[test]
fn registering_different_message_callbacks_for_the_same_manifest_conflicts() {
    // Arrange
    let mut registry = CodeWorkerRegistry::default();
    registry
        .register_workflow(
            orders_builder()
                .query_handler("lookup", echo_message)
                .entrypoint("orders", orders_entrypoint)
                .expect("first definition"),
        )
        .expect("register first handler");
    let conflicting = orders_builder()
        .query_handler("lookup", constant_message)
        .entrypoint("orders", orders_entrypoint)
        .expect("second definition");

    // Act
    let error = registry
        .register_workflow(conflicting)
        .expect_err("callback identity conflicts");

    // Assert
    assert_eq!(
        error,
        CodeWorkerError::RegistrationConflict("orders@1.0.0".into())
    );
}

#[tokio::test]
async fn builder_definitions_execute_through_registry_dispatch() {
    // Arrange
    let mut registry = CodeWorkerRegistry::default();
    let definition = orders_builder()
        .entrypoint("orders", orders_entrypoint)
        .expect("definition");
    registry
        .register_workflow(definition.clone())
        .expect("register");
    let adapter = CodeWorkerAdapter::from_descriptor(definition.into_descriptor());
    let identity = CodeInvocationIdentity::new(
        ProductScope::default(),
        ExecutionRef::new("execution", "run").expect("execution"),
        "__main__",
        1,
    )
    .expect("identity");
    let request = request(&adapter, identity, Vec::new(), Vec::new());
    let activation = Activation {
        activation_id: request.activation_id.clone(),
        delivery_attempt: 1,
        idempotency_key: request.activation_id.clone(),
        lease_token: "lease".into(),
        task: serde_json::to_vec(&request).expect("task"),
        fence: 3,
        lease_expires_at: request.now + chrono::Duration::seconds(30),
    };

    // Act
    let completion = registry
        .execute_activation(activation, "session")
        .await
        .expect("dispatch");

    // Assert
    assert_eq!(
        completion
            .code_batch()
            .expect("batch")
            .progress
            .output
            .expect("output")
            .inline_value()
            .expect("json"),
        serde_json::json!({"order": 7})
    );
}

#[test]
fn orders_descriptor_digest_matches_the_golden_value() {
    // Arrange
    let descriptor = OrdersWorkflow::descriptor();

    // Act
    let digest = descriptor.digest();

    // Assert
    assert_eq!(
        digest.as_str(),
        "sha256:7023136963162e219ee0de3f67fc4a7a60945da3cdf406809cfbf74017c05cd3"
    );
}

#[test]
fn registering_a_different_entrypoint_for_the_same_artifact_is_a_conflict() {
    let mut registry = CodeWorkerRegistry::default();
    registry
        .register_entrypoint::<OrdersWorkflow>()
        .expect("register first entrypoint");
    registry
        .register_entrypoint::<OrdersWorkflow>()
        .expect("re-registering the same entrypoint is idempotent");

    let error = registry
        .register_entrypoint::<ConflictingOrdersWorkflow>()
        .expect_err("the same artifact cannot replace its executable owner");

    assert!(matches!(
        error,
        CodeWorkerError::RegistrationConflict(identity) if identity == "orders@1.0.0"
    ));
}

#[tokio::test]
async fn code_execution_replays_boundaries_without_reinvoking_external_work() {
    // Arrange
    BOUNDARY_CALLS.store(0, Ordering::SeqCst);
    let adapter = CodeWorkerAdapter::from_registration::<BoundaryOrdersWorkflow>();
    let identity = CodeInvocationIdentity::new(
        ProductScope::default(),
        ExecutionRef::new("execution", "run").expect("execution"),
        "__main__",
        1,
    )
    .expect("identity");

    // Act
    let first = adapter
        .execute::<BoundaryOrdersWorkflow>(request(
            &adapter,
            identity.clone(),
            Vec::new(),
            Vec::new(),
        ))
        .await
        .expect("first execution");
    let second = adapter
        .execute::<BoundaryOrdersWorkflow>(request(
            &adapter,
            identity,
            first.commands.clone(),
            first.boundaries.clone(),
        ))
        .await
        .expect("replay execution");

    // Assert
    assert_eq!(BOUNDARY_CALLS.load(Ordering::SeqCst), 1);
    assert_eq!(first.boundaries.len(), 1);
    assert!(second.boundaries.is_empty());
    assert_eq!(second.progress.state, CodeProgressState::Completed);
    assert_eq!(
        second
            .progress
            .output
            .expect("replay output")
            .inline_value()
            .expect("replay json"),
        serde_json::json!({"order": 7})
    );
}

#[tokio::test]
async fn unresolved_workflow_calls_suspend_and_resume_from_the_durable_notification() {
    // Arrange
    let adapter = CodeWorkerAdapter::from_registration::<AwaitedCallWorkflow>();
    let identity = CodeInvocationIdentity::new(
        ProductScope::default(),
        ExecutionRef::new("execution-await", "run").expect("execution"),
        "__main__",
        1,
    )
    .expect("identity");

    // Act
    let first = adapter
        .execute::<AwaitedCallWorkflow>(request(&adapter, identity.clone(), Vec::new(), Vec::new()))
        .await
        .expect("first activation");
    assert_eq!(first.progress.state, CodeProgressState::Suspended);
    assert_eq!(first.commands.len(), 1);
    assert_eq!(first.commands[0].name, "Call");

    let mut resumed_request = request(&adapter, identity, first.commands.clone(), Vec::new());
    resumed_request.observed_cursor = 1;
    resumed_request.notifications = vec![CodeNotification {
        completion_id: 1,
        result: CodeNotificationResult::Value {
            bytes: serde_json::to_vec(&serde_json::json!({"answer": 42})).expect("child result"),
            content_type: "application/json".into(),
        },
    }];

    let resumed = adapter
        .execute::<AwaitedCallWorkflow>(resumed_request)
        .await
        .expect("resumed activation");

    // Assert
    assert_eq!(resumed.progress.state, CodeProgressState::Completed);
    assert!(resumed.commands.is_empty());
    assert_eq!(
        resumed
            .progress
            .output
            .expect("output")
            .inline_value()
            .expect("JSON output"),
        serde_json::json!({"answer": 42})
    );
}

#[tokio::test]
async fn code_activation_uses_the_common_worker_lease_and_completion_envelope() {
    // Arrange
    let adapter = CodeWorkerAdapter::from_registration::<OrdersWorkflow>();
    let identity = CodeInvocationIdentity::new(
        ProductScope::default(),
        ExecutionRef::new("execution", "run").expect("execution"),
        "__main__",
        1,
    )
    .expect("identity");
    let request = request(&adapter, identity, Vec::new(), Vec::new());
    let activation = Activation {
        activation_id: request.activation_id.clone(),
        delivery_attempt: 1,
        idempotency_key: request.activation_id.clone(),
        lease_token: "worker-lease-1".into(),
        task: serde_json::to_vec(&request).expect("activation task"),
        fence: 9,
        lease_expires_at: request.now + chrono::Duration::seconds(30),
    };

    // Act
    let completion = adapter
        .execute_activation::<OrdersWorkflow>(&activation, "session-1")
        .await
        .expect("completion");

    // Assert
    assert_eq!(completion.activation_id, activation.activation_id);
    assert_eq!(completion.session_id, "session-1");
    assert_eq!(completion.lease_token, activation.lease_token);
    assert_eq!(completion.fence, activation.fence);
    let batch = completion.code_batch().expect("code batch");
    assert_eq!(batch.progress.state, CodeProgressState::Completed);
    assert_eq!(
        batch
            .progress
            .output
            .unwrap()
            .inline_value()
            .expect("output"),
        serde_json::json!({"order": 7})
    );
}

#[tokio::test]
async fn registry_dispatches_common_activations_by_manifest_digest() {
    let mut registry = CodeWorkerRegistry::default();
    registry
        .register_entrypoint::<OrdersWorkflow>()
        .expect("register executable workflow");
    let adapter = CodeWorkerAdapter::from_registration::<OrdersWorkflow>();
    let identity = CodeInvocationIdentity::new(
        ProductScope::default(),
        ExecutionRef::new("execution", "run").expect("execution"),
        "__main__",
        1,
    )
    .expect("identity");
    let request = request(&adapter, identity, Vec::new(), Vec::new());
    let activation = Activation {
        activation_id: request.activation_id.clone(),
        delivery_attempt: 1,
        idempotency_key: request.activation_id.clone(),
        lease_token: "worker-lease-2".into(),
        task: serde_json::to_vec(&request).expect("activation task"),
        fence: 10,
        lease_expires_at: request.now + chrono::Duration::seconds(30),
    };

    let completion = registry
        .execute_activation(activation.clone(), "session-2")
        .await
        .expect("dispatch activation");

    assert_eq!(completion.activation_id, activation.activation_id);
    assert_eq!(completion.session_id, "session-2");
    assert_eq!(completion.lease_token, activation.lease_token);
    assert_eq!(completion.fence, activation.fence);
    assert_eq!(
        completion
            .code_batch()
            .expect("command batch")
            .progress
            .output
            .expect("workflow output")
            .inline_value()
            .expect("JSON output"),
        serde_json::json!({"order": 7})
    );
}

#[tokio::test]
async fn mounted_code_extension_validates_and_returns_a_neutral_batch() {
    let mut workers = CodeWorkerRegistry::default();
    workers
        .register_entrypoint::<OrdersWorkflow>()
        .expect("register entrypoint");
    let registration = OrdersWorkflow::descriptor()
        .registration(ProductScope::default())
        .expect("registration");
    let extension = code_host::workflow_extension(Arc::new(workers)).expect("extension");
    let mut extensions = WorkflowExtensionRegistry::default();
    extensions.mount(extension).expect("mount Code owner");

    let now = chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("now");
    let context = WorkflowExecutionContext {
        scope: ProductScope::default(),
        workflow_id: "orders".into(),
        version: Version::init(),
        execution: ExecutionRef::new("execution-extension", "run-0").expect("execution"),
        idempotency_key: "workflow-key".into(),
        input: serde_json::json!({"order": 7}),
        activation_id: "activation-extension".into(),
        session_id: "session-extension".into(),
        lease_token: "lease-extension".into(),
        fence: 1,
        delivery_attempt: 1,
        invocation_attempt: 1,
        lease_expires_at: now + chrono::Duration::seconds(30),
        deadline_at: None,
        trace_context: None,
        replay_commands: AppendOnlyHistory::default(),
        notifications: AppendOnlyHistory::default(),
        extension_state: SyncArc::new(Vec::new()),
        observed_cursor: 0,
        now,
        cancellation_requested: false,
    };

    let batch: WorkflowCommandBatch = extensions
        .execute_registration(&registration, context, None)
        .await
        .expect("dispatch through the mounted Code owner");

    assert!(batch.commands.is_empty());
    assert!(matches!(
        batch.outcome,
        WorkflowExecutionOutcome::Completed { output } if output == serde_json::json!({"order": 7})
    ));
    assert_eq!(
        batch.extension_state,
        br#"{"version":1,"boundaries":[],"versionDecisions":[]}"#
    );
}

#[tokio::test]
async fn code_extension_dispatches_manifest_tasks_through_the_worker_port() {
    // Arrange
    let scope = ProductScope::default();
    let mut registration = OrdersWorkflow::descriptor()
        .registration(scope.clone())
        .expect("registration");
    let mut manifest = OrdersWorkflow::descriptor().manifest().clone();
    manifest.sdk.language = "typescript".into();
    registration.artifact = DefinitionArtifact::stage(
        serde_json::to_vec(&manifest).expect("manifest bytes"),
        registration.artifact.provenance.clone(),
    );
    let port = CapturingWorkerActivationPort {
        intents: Mutex::new(Vec::new()),
    };
    let extension =
        code_host::workflow_extension(Arc::new(CodeWorkerRegistry::default())).expect("extension");
    let mut extensions = WorkflowExtensionRegistry::default();
    extensions.mount(extension).expect("mount Code owner");
    let now = chrono::DateTime::from_timestamp(1_767_262_080, 0).expect("now");
    let context = WorkflowExecutionContext {
        scope: scope.clone(),
        workflow_id: "orders".into(),
        version: Version::init(),
        execution: ExecutionRef::new("execution-worker-port", "run-0").expect("execution"),
        idempotency_key: "workflow-key".into(),
        input: serde_json::json!({"order": 7}),
        activation_id: "engine-activation".into(),
        session_id: "engine-session".into(),
        lease_token: "engine-lease".into(),
        fence: 4,
        delivery_attempt: 2,
        invocation_attempt: 1,
        lease_expires_at: now + chrono::Duration::seconds(30),
        deadline_at: None,
        trace_context: None,
        replay_commands: AppendOnlyHistory::default(),
        notifications: AppendOnlyHistory::default(),
        extension_state: SyncArc::new(Vec::new()),
        observed_cursor: 0,
        now,
        cancellation_requested: false,
    };

    let resumed_context = WorkflowExecutionContext {
        scope: scope.clone(),
        workflow_id: "orders".into(),
        version: Version::init(),
        execution: ExecutionRef::new("execution-worker-port", "run-0").expect("execution"),
        idempotency_key: "workflow-key".into(),
        input: serde_json::json!({"order": 7}),
        activation_id: "engine-activation-resumed".into(),
        session_id: "engine-session".into(),
        lease_token: "engine-lease-resumed".into(),
        fence: 5,
        delivery_attempt: 3,
        invocation_attempt: 1,
        lease_expires_at: now + chrono::Duration::seconds(30),
        deadline_at: None,
        trace_context: None,
        replay_commands: AppendOnlyHistory::from_vec({
            let command = Command::Call {
                target: InvocationTarget {
                    namespace: "default".into(),
                    environment: None,
                    workflow: "graph-child".into(),
                    version: "1.0.0".into(),
                    version_tag: None,
                    key: String::new(),
                    handler: "run".into(),
                },
                payload: b"{}".to_vec(),
                content_type: "application/json".into(),
                completion_id: 1,
            };
            vec![CommandMessage {
                index: 0,
                fingerprint: command.fingerprint(),
                command,
            }]
        }),
        notifications: AppendOnlyHistory::from_vec(vec![NotificationMessage {
            completion_id: 1,
            result: ValueOrFailure::Value {
                bytes: br#"{"child":true}"#.to_vec(),
                content_type: "application/json".into(),
            },
        }]),
        extension_state: SyncArc::new(Vec::new()),
        observed_cursor: 1,
        now,
        cancellation_requested: false,
    };
    // Act
    let batch = extensions
        .execute_registration(&registration, context, Some(&port))
        .await
        .expect("dispatch through common Worker port");
    let resumed_batch = extensions
        .execute_registration(&registration, resumed_context, Some(&port))
        .await
        .expect("resume through common Worker port");

    // Assert
    let intents = port.intents.lock().expect("intent lock");
    let intent = intents.first().expect("initial activation intent");
    let resumed_intent = intents.get(1).expect("resumed activation intent");
    let task: serde_json::Value = serde_json::from_slice(&intent.task).expect("Code task");
    let resumed_task: serde_json::Value =
        serde_json::from_slice(&resumed_intent.task).expect("resumed Code task");
    assert_ne!(intent.activation_id, task["activationId"]);
    assert_eq!(intent.activation_id, intent.idempotency_key);
    assert_eq!(
        intent.activation_id,
        code_worker_activation_id(&intent.task)
    );
    assert_ne!(intent.activation_id, resumed_intent.activation_id);
    assert_eq!(task["activationId"], resumed_task["activationId"]);
    assert_eq!(
        task["identity"]["invocationId"],
        resumed_task["identity"]["invocationId"]
    );
    let activation = Activation {
        activation_id: intent.activation_id.clone(),
        delivery_attempt: 1,
        idempotency_key: intent.idempotency_key.clone(),
        lease_token: "worker-lease".into(),
        task: intent.task.clone(),
        fence: 17,
        lease_expires_at: now + chrono::Duration::seconds(30),
    };
    assert_eq!(
        activation
            .code_invocation()
            .expect("outer and logical identities are independently valid")
            .activation_id,
        task["activationId"]
    );
    assert_eq!(
        intent.manifest_digest.as_deref(),
        Some(task["manifestDigest"].as_str().unwrap())
    );
    assert!(
        intent
            .required_capabilities
            .contains("durable-code-worker-v3")
    );
    assert_eq!(task["workflowId"], "orders");
    assert_eq!(task["workflowVersion"], "1.0.0");
    assert!(task.get("leaseToken").is_none());
    assert!(task.get("fence").is_none());
    assert!(matches!(
        batch.outcome,
        WorkflowExecutionOutcome::Completed { output } if output == serde_json::json!({"done": true})
    ));
    assert!(matches!(
        resumed_batch.outcome,
        WorkflowExecutionOutcome::Completed { output } if output == serde_json::json!({"done": true})
    ));
}

#[tokio::test]
async fn registry_rejects_activation_without_an_executable_owner() {
    let mut registry = CodeWorkerRegistry::default();
    registry
        .register_descriptor(OrdersWorkflow::descriptor())
        .expect("register descriptor");
    let adapter = CodeWorkerAdapter::from_registration::<OrdersWorkflow>();
    let identity = CodeInvocationIdentity::new(
        ProductScope::default(),
        ExecutionRef::new("execution", "run").expect("execution"),
        "__main__",
        1,
    )
    .expect("identity");
    let request = request(&adapter, identity, Vec::new(), Vec::new());
    let activation = Activation {
        activation_id: request.activation_id.clone(),
        delivery_attempt: 1,
        idempotency_key: request.activation_id.clone(),
        lease_token: "worker-lease-3".into(),
        task: serde_json::to_vec(&request).expect("activation task"),
        fence: 11,
        lease_expires_at: request.now + chrono::Duration::seconds(30),
    };

    let error = registry
        .execute_activation(activation, "session-2")
        .await
        .expect_err("descriptor-only registration must not execute");

    assert!(matches!(
        error,
        CodeWorkerError::ExecutorUnavailable(digest)
            if digest == adapter.descriptor().digest().to_string()
    ));
}

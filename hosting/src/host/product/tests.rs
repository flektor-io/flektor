use chrono::{DateTime, Utc};
use futures::future::join_all as FutureJoinAll;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::sync::atomic::AtomicUsize as SyncAtomicAtomicUsize;
use std::sync::atomic::Ordering as SyncAtomicOrdering;
use tokio::time::Instant as TokioInstant;
use tokio::time::advance as TokioAdvance;
use tokio::time::timeout as TimeTimeout;
#[path = "tests/reload_concurrency.rs"]
mod reload_concurrency;

#[cfg(feature = "code")]
use super::terminal_output;
#[cfg(feature = "code")]
use crate::WorkflowRef;
#[cfg(feature = "code")]
use crate::code::host::{
    CodeWorkerAdapter, CodeWorkerRegistry, CodeWorkflowDefinition, workflow_extension,
};
#[cfg(feature = "code")]
use crate::code::runtime::{CodeContext, CodeError, ValueOrFailure};
#[cfg(feature = "code")]
use crate::code::shared_core::VmError;
use crate::contracts::configuration::{
    RuntimeConfigContext, RuntimeConfigProvider, RuntimeConfigSnapshot,
};
use crate::contracts::entity::CommandStatus;
#[cfg(feature = "code")]
use crate::contracts::ports::AwakeableTokenDeliveryKey;
use crate::contracts::ports::{
    EntityHandlerPort, EntityInvocationRequest, EntityInvocationResult, EventEnvelope,
    IngressEnvelope, IngressError, RuntimeEvent, RuntimeEventSink, SourceBinding,
    WorkerActivationPort, WorkflowCallRequest, WorkflowCircuitBreakerStore,
};
use crate::core_runtime::internal::{
    BreakpointResumeMode, ControlScope, EngineRuntimeConfig, ExecutionControlRequest,
    InMemoryWorkflowCircuitBreakerStore, PendingAdmissionState, RemoteControlAction,
    RestartAsNewSelector, StartOptions, WorkerLifecycle,
};
use crate::core_runtime::local::settle::Settle;
use crate::core_runtime::restart::PreviewToken;
use crate::domain::context::{
    Clock, EntityAccess, EntityKey, EntityRef, ExecutionContext, ExecutionRef, InvocationTarget,
    NodeContext, Principal, PrincipalKind, ProductScope,
};
use crate::domain::entity::{EntityDefinition, EntityHandlerDefinition, EntityRegistration};
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase};
#[cfg(feature = "code")]
use crate::domain::node::PromiseRef;
use crate::domain::runtime::AdmissionSelector;
use crate::domain::state::ExecutionView;
#[cfg(feature = "code")]
use crate::domain::state::PromiseState;
use crate::domain::state::{ErrorEvent, PendingGateState};
use crate::domain::utils::Version;
use crate::domain::workflow;
use crate::domain::workflow::{
    DeferReceiptStatus, DeferRunOn, DeferSpec, DefinitionArtifact, DefinitionLifecycle,
    DefinitionProvenance, DocumentHash, EventCatalog, EventKind, EventSchema, InvocationTrigger,
    ReceiptOutcome, SourceBindingTarget, TriggerSource, ValueExpression, WorkflowDocument,
    WorkflowProgram, WorkflowRegistration, WorkflowRegistryError, WorkflowStatus,
};
use crate::engine_api::service::{Command, CommandMessage};
use crate::engine_api::{
    WorkflowArtifactRef, WorkflowCommandBatch, WorkflowExecutionContext, WorkflowExecutionOutcome,
    WorkflowExecutor, WorkflowExtension, WorkflowOwnerKey, WorkflowRegistrer, service,
};
use crate::engine_core::host;
use crate::engine_core::host::builder::HostBuilder;
use crate::engine_core::host::config::HostConfig;
use crate::engine_core::host::host_state::HostLifecycleState;
use crate::engine_core::host::product::{
    FlektorRuntime, RuntimeConfig, RuntimeProfile, WorkflowSource,
};
use crate::engine_core::host::status::{
    AdmissionStatus, HOST_STATUS_ENTRY_LIMIT, PackageCompositionState,
};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

fn code_journal(view: &ExecutionView) -> Value {
    serde_json::to_value(
        view.workflow_extension_state
            .get("code")
            .expect("code workflow journal"),
    )
    .expect("serialize code workflow journal")
}

#[cfg(feature = "code")]
fn called_code_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("called-code", "1.0.0")
        .entrypoint("called_code", |ctx, input| {
            Box::pin(called_code(ctx, input))
        })
        .expect("valid Code definition")
}

#[cfg(feature = "code")]
async fn called_code(
    ctx: &mut CodeContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, CodeError> {
    let _ = ctx;
    Ok(input)
}

#[cfg(feature = "code")]
fn code_long_replay_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("code-long-replay", "1.0.0")
        .entrypoint("code_long_replay", |ctx, input| {
            Box::pin(code_long_replay(ctx, input))
        })
        .expect("valid Code definition")
}

#[cfg(feature = "code")]
async fn code_long_replay(
    ctx: &mut CodeContext,
    _input: serde_json::Value,
) -> Result<serde_json::Value, CodeError> {
    for _ in 0..301 {
        let timer = ctx.sleep(0, None)?;
        let _ = ctx.resolve(&timer)?;
    }
    Ok(json!({"completedSteps": 301}))
}

#[cfg(feature = "code")]
fn called_code_delayed_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("called-code-delayed", "1.0.0")
        .entrypoint("called_code_delayed", |ctx, input| {
            Box::pin(called_code_delayed(ctx, input))
        })
        .expect("valid Code definition")
}

#[cfg(feature = "code")]
async fn called_code_delayed(
    ctx: &mut CodeContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, CodeError> {
    let delay = ctx.sleep(1_000, Some("attach-output-test"))?;
    let _ = ctx.resolve(&delay)?;
    Ok(input)
}

#[cfg(feature = "code")]
fn code_attach_and_output_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("code-attach-and-output", "1.0.0")
        .entrypoint("code_attach_and_output", |ctx, input| {
            Box::pin(code_attach_and_output(ctx, input))
        })
        .expect("valid Code definition")
}

#[cfg(feature = "code")]
async fn code_attach_and_output(
    ctx: &mut CodeContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, CodeError> {
    let execution: ExecutionRef = serde_json::from_value(input["execution"].clone())
        .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
    execution
        .validate()
        .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
    let attached = ctx.attach(execution.clone())?;
    let attached = decode_code_json(ctx.resolve(&attached)?.into_iter().next())?;
    let output = ctx.output_of(execution)?;
    let output = decode_code_json(ctx.resolve(&output)?.into_iter().next())?;
    Ok(json!({"attached": attached, "output": output}))
}

#[cfg(feature = "code")]
fn decode_code_json(value: Option<ValueOrFailure>) -> Result<serde_json::Value, CodeError> {
    match value {
        Some(ValueOrFailure::Value { bytes, .. }) => serde_json::from_slice(&bytes)
            .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string()))),
        Some(ValueOrFailure::Void) => Ok(serde_json::Value::Null),
        Some(ValueOrFailure::Failure(failure)) => Err(CodeError::Vm(VmError::ProtocolViolation(
            format!("{}: {}", failure.code, failure.message),
        ))),
        None => Err(CodeError::Vm(VmError::ProtocolViolation(
            "durable execution notification is missing".into(),
        ))),
    }
}

#[cfg(feature = "code")]
static DURABLE_RUN_CALLBACKS: SyncAtomicAtomicUsize = SyncAtomicAtomicUsize::new(0);

#[cfg(feature = "code")]
fn code_cancel_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("code-cancel", "1.0.0")
        .entrypoint("code_cancel", |ctx, input| {
            Box::pin(code_cancel(ctx, input))
        })
        .expect("valid Code definition")
}

#[cfg(feature = "code")]
async fn code_cancel(
    ctx: &mut CodeContext,
    _input: serde_json::Value,
) -> Result<serde_json::Value, CodeError> {
    ctx.cancel("requested by Code".into())?;
    Ok(json!({"shouldNotComplete": true}))
}

#[cfg(feature = "code")]
fn code_create_awakeable_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("code-create-awakeable", "1.0.0")
        .entrypoint("code_create_awakeable", |ctx, input| {
            Box::pin(code_create_awakeable(ctx, input))
        })
        .expect("valid Code definition")
}

#[cfg(feature = "code")]
async fn code_create_awakeable(
    ctx: &mut CodeContext,
    _input: serde_json::Value,
) -> Result<serde_json::Value, CodeError> {
    let future = ctx.promise_create_awakeable("approval".into(), Some(60_000))?;
    let token = match ctx.resolve(&future)?.into_iter().next() {
        Some(ValueOrFailure::Value { bytes, .. }) => serde_json::from_slice::<String>(&bytes)
            .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?,
        _ => {
            return Err(CodeError::Vm(VmError::ProtocolViolation(
                "awakeable token was not delivered".into(),
            )));
        }
    };
    if token.len() != 64 {
        return Err(CodeError::Vm(VmError::ProtocolViolation(
            "awakeable token has an unexpected format".into(),
        )));
    }
    Ok(json!({"created": true}))
}

#[cfg(feature = "code")]
fn code_complete_promise_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("code-complete-promise", "1.0.0")
        .entrypoint("code_complete_promise", |ctx, input| {
            Box::pin(code_complete_promise(ctx, input))
        })
        .expect("valid Code definition")
}

#[cfg(feature = "code")]
async fn code_complete_promise(
    ctx: &mut CodeContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, CodeError> {
    let bytes = serde_json::to_vec(&input)
        .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
    ctx.promise_complete(
        "external".into(),
        ValueOrFailure::Value {
            bytes,
            content_type: "application/json".into(),
        },
    )?;
    Ok(json!({"settled": true}))
}

#[cfg(feature = "code")]
fn code_run_effect_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("code-run-effect", "1.0.0")
        .boundaries(&["record-result"])
        .entrypoint("code_run_effect", |ctx, input| {
            Box::pin(code_run_effect(ctx, input))
        })
        .expect("valid Code definition")
}

#[cfg(feature = "code")]
async fn code_run_effect(
    ctx: &mut CodeContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, CodeError> {
    ctx.boundary("record-result", input, |value| async move {
        DURABLE_RUN_CALLBACKS.fetch_add(1, SyncAtomicOrdering::SeqCst);
        Ok(json!({"recorded": value}))
    })
    .await
}

#[cfg(feature = "code")]
fn code_caller_real_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("code-caller-real", "1.0.0")
        .entrypoint("code_caller_real", |ctx, input| {
            Box::pin(code_caller_real(ctx, input))
        })
        .expect("valid Code definition")
}

#[cfg(feature = "code")]
async fn code_caller_real(
    ctx: &mut CodeContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, CodeError> {
    let payload = serde_json::to_vec(&input)
        .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
    let future = ctx
        .workflow_ref(WorkflowRef::in_scope(
            "local",
            "local",
            "graph-child-real",
            "1.0.0",
        ))
        .run(payload, "application/json")?;
    let resolved = ctx.resolve(&future)?;
    match resolved.into_iter().next() {
        Some(ValueOrFailure::Value { bytes, .. }) => serde_json::from_slice(&bytes)
            .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string()))),
        Some(ValueOrFailure::Void) => Ok(serde_json::Value::Null),
        Some(ValueOrFailure::Failure(failure)) => Ok(json!({"childFailure": failure.code})),
        None => Ok(serde_json::Value::Null),
    }
}

#[cfg(feature = "code")]
fn code_caller_code_real_definition() -> CodeWorkflowDefinition {
    CodeWorkflowDefinition::builder("code-caller-code-real", "1.0.0")
        .entrypoint("code_caller_code_real", |ctx, input| {
            Box::pin(code_caller_code_real(ctx, input))
        })
        .expect("valid Code definition")
}

#[cfg(feature = "code")]
async fn code_caller_code_real(
    ctx: &mut CodeContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, CodeError> {
    let payload = serde_json::to_vec(&input)
        .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
    let future = ctx
        .workflow_ref(WorkflowRef::in_scope(
            "local",
            "local",
            "called-code",
            "1.0.0",
        ))
        .run(payload, "application/json")?;
    let resolved = ctx.resolve(&future)?;
    match resolved.into_iter().next() {
        Some(ValueOrFailure::Value { bytes, .. }) => serde_json::from_slice(&bytes)
            .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string()))),
        Some(ValueOrFailure::Void) => Ok(serde_json::Value::Null),
        Some(ValueOrFailure::Failure(failure)) => Ok(json!({"childFailure": failure.code})),
        None => Ok(serde_json::Value::Null),
    }
}

struct SourceEntityHandler;

struct TestWorkflowExtension {
    owner: WorkflowOwnerKey,
    executions: Arc<SyncAtomicAtomicUsize>,
    sleep_once: bool,
    call_target: Option<String>,
}

impl WorkflowRegistrer for TestWorkflowExtension {
    fn owner_key(&self) -> &WorkflowOwnerKey {
        &self.owner
    }

    fn validate_registration(&self, registration: &WorkflowRegistration) -> Result<(), CoreError> {
        if registration.program.owner_key() != self.owner.as_str() {
            return Err(CoreError::InvalidCommand {
                reason: "wrong extension owner".into(),
            });
        }
        let artifact: serde_json::Value =
            serde_json::from_slice(&registration.artifact.canonical_bytes).map_err(|error| {
                CoreError::InvalidCommand {
                    reason: error.to_string(),
                }
            })?;
        if artifact["workflow"] == registration.definition_id {
            Ok(())
        } else {
            Err(CoreError::InvalidCommand {
                reason: "extension artifact identity does not match registration".into(),
            })
        }
    }
}

#[async_trait]
impl WorkflowExecutor for TestWorkflowExtension {
    fn owner_key(&self) -> &WorkflowOwnerKey {
        &self.owner
    }

    async fn execute(
        &self,
        _artifact: WorkflowArtifactRef,
        context: WorkflowExecutionContext,
        _worker_activation: Option<&dyn WorkerActivationPort>,
    ) -> Result<WorkflowCommandBatch, CoreError> {
        let attempt = self.executions.fetch_add(1, SyncAtomicOrdering::Relaxed);
        if context.workflow_id == "code-caller" {
            let target = self
                .call_target
                .as_deref()
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "test call target is missing".into(),
                })?;
            if context.replay_commands.is_empty() {
                let command = Command::Call {
                    target: service::InvocationTarget {
                        namespace: context.scope.project_id.clone(),
                        environment: None,
                        workflow: target.into(),
                        version: "1.0.0".into(),
                        version_tag: None,
                        key: "call-key".into(),
                        handler: "run".into(),
                    },
                    payload: br#"{"from":"code"}"#.to_vec(),
                    content_type: "application/json".into(),
                    completion_id: 1,
                };
                return Ok(WorkflowCommandBatch {
                    base_command_index: 0,
                    commands: vec![CommandMessage {
                        index: 0,
                        fingerprint: command.fingerprint(),
                        command,
                    }],
                    command_results: Vec::new(),
                    extension_state: Vec::new(),
                    observed_cursor: context.observed_cursor,
                    outcome: WorkflowExecutionOutcome::Suspended {
                        wait_key: Some("call:child".into()),
                    },
                });
            }
            assert_eq!(context.replay_commands.len(), 1);
            assert_eq!(context.observed_cursor, 1);
            assert_eq!(context.notifications.len(), 1);
            let notification = context.notifications.iter().next().expect("notification");
            assert_eq!(notification.completion_id, 1);
            return Ok(WorkflowCommandBatch {
                base_command_index: context.replay_commands.len() as u32,
                commands: Vec::new(),
                command_results: Vec::new(),
                extension_state: Vec::new(),
                observed_cursor: context.observed_cursor,
                outcome: WorkflowExecutionOutcome::Completed {
                    output: serde_json::json!({"child": notification.result}),
                },
            });
        }
        if self.sleep_once && attempt == 0 {
            let command = Command::Sleep {
                duration_ms: 1,
                completion_id: 1,
                name: Some("activation".into()),
            };
            return Ok(WorkflowCommandBatch {
                base_command_index: 0,
                commands: vec![CommandMessage {
                    index: 0,
                    fingerprint: command.fingerprint(),
                    command,
                }],
                command_results: Vec::new(),
                extension_state: Vec::new(),
                observed_cursor: context.observed_cursor,
                outcome: WorkflowExecutionOutcome::Suspended {
                    wait_key: Some("sleep:activation".into()),
                },
            });
        }
        if self.sleep_once {
            assert_eq!(context.replay_commands.len(), 1);
            assert_eq!(context.observed_cursor, 1);
            assert_eq!(context.notifications.len(), 1);
            let notification = context.notifications.iter().next().expect("notification");
            assert_eq!(notification.completion_id, 1);
            assert_eq!(notification.result, service::ValueOrFailure::Void);
        }
        Ok(WorkflowCommandBatch {
            base_command_index: context.replay_commands.len() as u32,
            commands: Vec::new(),
            command_results: Vec::new(),
            extension_state: Vec::new(),
            observed_cursor: context.observed_cursor,
            outcome: WorkflowExecutionOutcome::Completed {
                output: serde_json::Value::Null,
            },
        })
    }
}

fn test_workflow_extension(owner: &str) -> WorkflowExtension {
    test_workflow_extension_with_counter(owner).0
}

fn test_workflow_extension_with_counter(
    owner: &str,
) -> (WorkflowExtension, Arc<SyncAtomicAtomicUsize>) {
    test_workflow_extension_with_counter_and_sleep(owner, false)
}

fn test_workflow_extension_with_counter_and_sleep(
    owner: &str,
    sleep_once: bool,
) -> (WorkflowExtension, Arc<SyncAtomicAtomicUsize>) {
    let executions = Arc::new(SyncAtomicAtomicUsize::new(0));
    let implementation = Arc::new(TestWorkflowExtension {
        owner: WorkflowOwnerKey::new(owner).expect("owner key"),
        executions: executions.clone(),
        sleep_once,
        call_target: None,
    });
    (
        WorkflowExtension::new(implementation.clone(), implementation).expect("extension"),
        executions,
    )
}

fn test_workflow_extension_with_call(
    target: &str,
) -> (WorkflowExtension, Arc<SyncAtomicAtomicUsize>) {
    let executions = Arc::new(SyncAtomicAtomicUsize::new(0));
    let implementation = Arc::new(TestWorkflowExtension {
        owner: WorkflowOwnerKey::new("code").expect("owner key"),
        executions: executions.clone(),
        sleep_once: false,
        call_target: Some(target.into()),
    });
    (
        WorkflowExtension::new(implementation.clone(), implementation).expect("extension"),
        executions,
    )
}

#[async_trait]
impl EntityHandlerPort for SourceEntityHandler {
    async fn invoke(
        &self,
        _context: &NodeContext,
        request: EntityInvocationRequest,
    ) -> Result<EntityInvocationResult, CoreError> {
        Ok(EntityInvocationResult {
            state: request.state,
            output: Some(request.input),
        })
    }
}

fn test_document(value: &serde_json::Value) -> WorkflowDocument {
    let mut root = value
        .as_object()
        .cloned()
        .expect("workflow document object");
    root.insert("api_version".into(), json!("1.0.0"));
    WorkflowDocument::from_json_str(&serde_json::Value::Object(root).to_string()).expect("document")
}

struct NoopRuntimeEventSink;

#[async_trait]
impl RuntimeEventSink for NoopRuntimeEventSink {
    async fn emit(&self, _context: &NodeContext, _event: RuntimeEvent) -> Result<(), CoreError> {
        Ok(())
    }
}

fn document() -> WorkflowDocument {
    test_document(&json!({
        "workflow": {
            "id": "runtime-test",
            "entry": ["start"],
            "event_schema": {"type": "object"}
        },
        "nodes": [{"id": "start", "operation": "mapping"}]
    }))
}

#[test]
fn dynamic_workflow_unregistration_rejects_active_versions() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .register(WorkflowSource::Document(document()))
        .expect("static workflow");
    runtime
        .register_dynamic_versioned(WorkflowSource::Document(document()), "2.0.0")
        .expect("dynamic workflow");
    let scope = ProductScope::default();

    let static_error = runtime
        .unregister_workflow("runtime-test", "1.0.0", &scope)
        .expect_err("static workflow cannot be removed");
    assert!(matches!(
        static_error,
        CoreError::Structured(error) if error.code == "FLEKTOR.HOST.WORKFLOW_IN_USE"
    ));

    let key = (scope.clone(), "runtime-test".into(), "2.0.0".into());
    runtime
        .workflow_registry_ledger
        .lock()
        .expect("registry ledger")
        .start(&key, None);
    let active_error = runtime
        .unregister_workflow("runtime-test", "2.0.0", &scope)
        .expect_err("active workflow cannot be removed");
    assert!(matches!(
        active_error,
        CoreError::Structured(error) if error.code == "FLEKTOR.HOST.WORKFLOW_IN_USE"
    ));

    runtime
        .workflow_registry_ledger
        .lock()
        .expect("registry ledger")
        .finish(&key, None);
    assert!(
        runtime
            .unregister_workflow("runtime-test", "2.0.0", &scope)
            .expect("unregister dynamic workflow")
    );
    assert!(
        !runtime
            .unregister_workflow("runtime-test", "2.0.0", &scope)
            .expect("unregister missing workflow")
    );
}

#[test]
fn runtime_mounts_workflow_extensions_before_serving() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");

    runtime
        .mount_workflow_extension(test_workflow_extension("code"))
        .expect("mount before serving");
    let duplicate = runtime
        .mount_workflow_extension(test_workflow_extension("code"))
        .expect_err("duplicate owner");

    assert!(duplicate.to_string().contains("<redacted>"));
}

#[test]
fn workflow_promotion_requires_validated_live_catalog_compatibility() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let staged = registration();
    let mut valid = registration();
    valid.lifecycle = DefinitionLifecycle::Validated;
    let invalid_document = test_document(&json!({
        "workflow": {"id": "runtime-test", "entry": ["start"]},
        "nodes": [{"id": "start", "operation": "missing.operator", "input": {}}]
    }));
    let invalid = WorkflowRegistration {
        artifact: DefinitionArtifact::from_workflow_document(
            &invalid_document,
            DefinitionProvenance::local(),
        ),
        lifecycle: DefinitionLifecycle::Validated,
        program: WorkflowProgram::Graph {
            document: invalid_document,
        },
        ..registration()
    };

    // Act
    let staged_result = runtime.validate_workflow_promotion(&staged);
    let valid_result = runtime.validate_workflow_promotion(&valid);
    let invalid_result = runtime.validate_workflow_promotion(&invalid);

    // Assert
    assert!(matches!(
        staged_result,
        Err(CoreError::PolicyRejected { .. })
    ));
    assert!(valid_result.is_ok());
    let invalid_issues = match &invalid_result {
        Err(CoreError::Validation(report)) => &report.issues,
        other => panic!("expected a semantic validation report, received {other:?}"),
    };
    assert!(invalid_issues.iter().any(|issue| {
        issue.path == "nodes[0].operation" && issue.code == "extension_not_installed"
    }));
}

fn registration() -> WorkflowRegistration {
    let document = document();
    WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id: document.workflow.id.clone(),
        version: Version::init(),
        version_tag: Some("production".into()),
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Graph { document },
        invocation_triggers: Vec::new(),
        migration_map: None,
    }
}

#[tokio::test]
async fn workflow_registration_cache_is_scoped_by_product_scope() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let first = registration();
    let mut second = registration();
    second.scope = ProductScope::new("tenant-b", "orders", "production").expect("scope");
    let WorkflowProgram::Graph { document } = &mut second.program else {
        panic!("graph registration");
    };
    document.nodes[0]
        .input
        .insert("scope_marker".into(), json!("tenant-b"));
    second.artifact =
        DefinitionArtifact::from_workflow_document(document, DefinitionProvenance::local());

    runtime
        .register_workflow(first.clone())
        .await
        .expect("first scoped registration");
    runtime
        .register_workflow(second.clone())
        .await
        .expect("same workflow id and version in another scope");

    let first_loaded = runtime
        .lookup_workflow(
            &first.scope,
            &first.definition_id,
            &first.version.to_string(),
        )
        .await
        .expect("first lookup")
        .expect("first registration exists");
    let second_loaded = runtime
        .lookup_workflow(
            &second.scope,
            &second.definition_id,
            &second.version.to_string(),
        )
        .await
        .expect("second lookup")
        .expect("second registration exists");

    assert_ne!(
        first_loaded.artifact.digest, second_loaded.artifact.digest,
        "different scopes retain their independent workflow definitions"
    );
}

fn extension_registration(owner: &str) -> WorkflowRegistration {
    extension_registration_for(owner, "code-test")
}

fn extension_registration_for(owner: &str, workflow_id: &str) -> WorkflowRegistration {
    let artifact = serde_json::to_vec(&json!({"entrypoint":"run","workflow":workflow_id}))
        .expect("extension artifact");
    WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id: workflow_id.into(),
        version: Version::init(),
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::stage(artifact, DefinitionProvenance::local()),
        lifecycle: Default::default(),
        program: WorkflowProgram::Extension {
            owner_key: owner.into(),
        },
        invocation_triggers: Vec::new(),
        migration_map: None,
    }
}

fn graph_registration_for(workflow_id: &str) -> WorkflowRegistration {
    let document = test_document(&json!({
        "workflow": {"id": workflow_id, "entry": ["start"]},
        "nodes": [{"id": "start", "operation": "mapping"}]
    }));
    WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id: workflow_id.into(),
        version: Version::init(),
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Graph { document },
        invocation_triggers: Vec::new(),
        migration_map: None,
    }
}

fn graph_registration_for_document(
    document: WorkflowDocument,
    version: Version,
) -> WorkflowRegistration {
    let definition_id = document.workflow.id.clone();
    WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id,
        version,
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Graph { document },
        invocation_triggers: Vec::new(),
        migration_map: None,
    }
}

async fn wait_for_terminal(runtime: &FlektorRuntime, execution: &ExecutionRef) -> ExecutionView {
    TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(execution)
                .await
                .expect("load execution")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("workflow execution completes")
}

#[tokio::test]
async fn runtime_registration_uses_the_mounted_extension_validator() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(test_workflow_extension("code"))
        .expect("mount Code");

    runtime
        .register_workflow(extension_registration("code"))
        .await
        .expect("register through the mounted owner");
}

#[tokio::test]
async fn durable_extension_start_runs_in_the_shared_worker_and_pins_its_owner() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let (extension, executions) = test_workflow_extension_with_counter_and_sleep("code", true);
    runtime
        .mount_workflow_extension(extension)
        .expect("mount Code");
    runtime
        .register_workflow(extension_registration("code"))
        .await
        .expect("register Code");
    runtime.serve().expect("serve");

    // Act
    let handle = runtime
        .start_durable_versioned_with_options(
            "code-test",
            Some("1.0.0"),
            json!({ "value": 7 }),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start registered extension");
    let execution = handle.execution.expect("durable execution");
    let terminal = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&execution)
                .await
                .expect("load execution")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await;
    let view = match terminal {
        Ok(view) => view,
        Err(_) => {
            let current = runtime.load_execution(&execution).await.expect("load view");
            panic!(
                "extension activation did not complete: calls={} status={:?} nodes={:?} extensions={:?} timeline={:?}",
                executions.load(SyncAtomicOrdering::Relaxed),
                current.as_ref().map(|view| view.status),
                current.as_ref().map(|view| &view.nodes),
                current.as_ref().map(|view| &view.extensions_state),
                current.as_ref().map(|view| &view.timeline),
            );
        }
    };

    // Assert

    assert_eq!(view.status, WorkflowStatus::Succeeded);
    assert_eq!(executions.load(SyncAtomicOrdering::Relaxed), 2);
    assert_eq!(
        view.program
            .as_ref()
            .map(|program| program.owner_key.as_str()),
        Some("code")
    );
    assert_eq!(code_journal(&view)["observedCursor"], json!(1));
    assert_eq!(
        code_journal(&view)["commands"].as_array().map(Vec::len),
        Some(1)
    );
    assert_eq!(
        code_journal(&view)["notifications"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

async fn assert_code_call_to(target: &str, child: WorkflowRegistration) {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let (extension, executions) = test_workflow_extension_with_call(target);
    runtime
        .mount_workflow_extension(extension)
        .expect("mount Code");
    runtime
        .register_workflow(extension_registration_for("code", "code-caller"))
        .await
        .expect("register caller");
    runtime
        .register_workflow(child)
        .await
        .expect("register child");
    runtime.serve().expect("serve");

    let handle = runtime
        .start_durable_versioned_with_options(
            "code-caller",
            Some("1.0.0"),
            json!({"request": true}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start caller");
    let execution = handle.execution.expect("execution");
    let terminal = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&execution)
                .await
                .expect("load caller")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("code caller waits for child completion");
    assert_eq!(terminal.status, WorkflowStatus::Succeeded);
    assert!(executions.load(SyncAtomicOrdering::Relaxed) >= 2);
    let code = code_journal(&terminal);
    let journal = &code["commands"];
    assert_eq!(journal[0]["command"]["command"], "call");
    assert_eq!(
        code_journal(&terminal)["notifications"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn durable_code_call_starts_and_awaits_a_graph_child() {
    assert_code_call_to("graph-child", graph_registration_for("graph-child")).await;
}

#[tokio::test]
async fn durable_code_call_starts_and_awaits_a_code_child() {
    assert_code_call_to(
        "code-child",
        extension_registration_for("code", "code-child"),
    )
    .await;
}

fn trigger_registration() -> WorkflowRegistration {
    let mut document = document();
    let mut catalog = EventCatalog::new("1");
    catalog
        .insert(
            "order.created",
            EventSchema::new(json!({"type": "object"})).expect("event schema"),
        )
        .expect("event definition");
    document.event_catalog = Some(catalog.snapshot().expect("event catalog"));
    let trigger = InvocationTrigger {
        id: "orders-trigger".into(),
        source: TriggerSource::Event {
            name: "order.created".into(),
            predicate: None,
        },
        target: InvocationTarget::WorkflowRun {
            workflow_id: document.workflow.id.clone(),
            version: document.api_version,
            scope: None,
        },
        key: None,
        input: ValueExpression::Path("$.payload".into()),
        idempotency: ValueExpression::Literal(serde_json::json!("workflow-selected-key")),
        cancel_on: None,
        cancel_previous: None,
        flow_control: None,
        batch: None,
    };
    document.workflow.invocation_triggers = vec![trigger.clone()];
    WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id: document.workflow.id.clone(),
        version: Version::init(),
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Graph { document },
        invocation_triggers: vec![trigger],
        migration_map: None,
    }
}

#[test]
fn document_and_json_sources_normalize_to_the_same_digest() {
    let document = WorkflowSource::Document(document())
        .normalize()
        .expect("document");
    let json = serde_json::to_string(&document).expect("json");
    let parsed = WorkflowSource::Json(json).normalize().expect("document");
    assert_eq!(
        DocumentHash::definition_hash(&document).expect("document digest"),
        DocumentHash::definition_hash(&parsed).expect("document digest")
    );
}

#[tokio::test]
async fn local_workflow_call_resolves_the_registry_and_deduplicates() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let registration = registration();
    runtime
        .register_workflow(registration.clone())
        .await
        .expect("registration");
    runtime.serve().expect("serve");

    let parent = runtime
        .start_durable_with_options(
            &registration.definition_id,
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start parent workflow")
        .execution
        .expect("parent execution");
    let metadata = runtime
        .load_execution(&parent)
        .await
        .expect("load parent execution")
        .expect("parent exists")
        .metadata;
    let context = NodeContext::new().with_execution(&parent, "call-1", &metadata);
    let request = WorkflowCallRequest {
        parent: parent.clone(),
        workflow_id: registration.definition_id.clone(),
        version: registration.version.to_string(),
        context: Default::default(),
        event: Default::default(),
        ..WorkflowCallRequest::default()
    };
    let port = runtime
        .host()
        .ports()
        .workflow
        .clone()
        .expect("local workflow call port");

    let first = port
        .call(&context, Some("child"), request.clone())
        .await
        .expect("first call");
    let duplicate = port
        .call(&context, Some("child"), request.clone())
        .await
        .expect("duplicate call");

    assert_eq!(first.receipt_outcome, ReceiptOutcome::Created);
    assert_eq!(duplicate.receipt_outcome, ReceiptOutcome::Deduplicated);
    assert_eq!(first.execution, duplicate.execution);
    assert_eq!(first.workflow_status, "running");
    assert!(first.output.is_empty());
    let child_view = runtime
        .load_execution(&first.execution)
        .await
        .expect("load child execution")
        .expect("child execution exists");
    assert_eq!(child_view.metadata.parent_execution.as_ref(), Some(&parent));
    assert_eq!(child_view.metadata.workflow_call_depth, 1);
    let conflict = port
        .call(
            &context,
            Some("child"),
            WorkflowCallRequest {
                event: serde_json::Map::from_iter([("value".into(), json!(1))]),
                ..request
            },
        )
        .await
        .expect_err("conflicting call");
    assert!(conflict.to_string().contains("idempotency"));
    let other_context = NodeContext::new().with_execution(&parent, "call-2", &metadata);
    let other = port
        .call(
            &other_context,
            Some("child"),
            WorkflowCallRequest {
                parent,
                ..WorkflowCallRequest {
                    workflow_id: registration.definition_id.clone(),
                    version: registration.version.to_string(),
                    context: Default::default(),
                    event: Default::default(),
                    ..WorkflowCallRequest::default()
                }
            },
        )
        .await
        .expect("other call");

    assert_eq!(other.receipt_outcome, ReceiptOutcome::Created);
    assert_ne!(first.execution, other.execution);

    let deep_parent = runtime
        .start_durable_with_options(
            &registration.definition_id,
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start deep parent workflow")
        .execution
        .expect("deep parent execution");
    let mut deep_metadata = runtime
        .load_execution(&deep_parent)
        .await
        .expect("load deep parent execution")
        .expect("deep parent exists")
        .metadata;
    deep_metadata.workflow_call_depth = 63;
    let deep_context = NodeContext::new().with_execution(&deep_parent, "deep-call", &deep_metadata);
    let depth_64 = port
        .call(
            &deep_context,
            Some("depth-64"),
            WorkflowCallRequest {
                parent: deep_parent,
                workflow_id: registration.definition_id.clone(),
                version: registration.version.to_string(),
                ..WorkflowCallRequest::default()
            },
        )
        .await
        .expect("the 64th child edge is allowed");
    let depth_64_view = runtime
        .load_execution(&depth_64.execution)
        .await
        .expect("load depth-64 child")
        .expect("depth-64 child exists");
    assert_eq!(depth_64_view.metadata.workflow_call_depth, 64);

    let depth_64_context = NodeContext::new().with_execution(
        &depth_64.execution,
        "nested-call",
        &depth_64_view.metadata,
    );
    let too_deep = port
        .call(
            &depth_64_context,
            Some("depth-65"),
            WorkflowCallRequest {
                parent: depth_64.execution,
                workflow_id: registration.definition_id.clone(),
                version: registration.version.to_string(),
                ..WorkflowCallRequest::default()
            },
        )
        .await
        .expect_err("the 65th child edge must be rejected");
    assert_eq!(
        too_deep,
        CoreError::WorkflowCallDepthExceeded {
            depth: 65,
            limit: 64,
        }
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn local_workflow_call_starts_a_registered_extension_through_the_shared_worker() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(test_workflow_extension("code"))
        .expect("mount Code");
    let registration = extension_registration_for("code", "code-test");
    runtime
        .register_workflow(registration.clone())
        .await
        .expect("register extension");
    let parent_registration = graph_registration_for("graph-parent");
    runtime
        .register_workflow(parent_registration)
        .await
        .expect("register Graph parent");
    runtime.serve().expect("serve");

    let parent = runtime
        .start_durable_with_options(
            "graph-parent",
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Graph parent")
        .execution
        .expect("parent execution");
    let metadata = runtime
        .load_execution(&parent)
        .await
        .expect("load Graph parent")
        .expect("Graph parent exists")
        .metadata;
    let context = NodeContext::new().with_execution(&parent, "call-code", &metadata);
    let port = runtime
        .host()
        .ports()
        .workflow
        .clone()
        .expect("local workflow call port");
    let response = port
        .call(
            &context,
            Some("cross-kind"),
            WorkflowCallRequest {
                parent,
                workflow_id: registration.definition_id.clone(),
                version: registration.version.to_string(),
                event: serde_json::Map::from_iter([("value".into(), json!(7))]),
                ..WorkflowCallRequest::default()
            },
        )
        .await
        .expect("workflow call to Code");
    let view = runtime
        .load_execution(&response.execution)
        .await
        .expect("load Code child")
        .expect("Code child exists");

    assert_eq!(response.workflow_id, "code-test");
    assert_eq!(
        view.program
            .as_ref()
            .map(|program| program.owner_key.as_str()),
        Some("code")
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn graph_workflow_call_dispatches_to_code_and_persists_the_child_pin() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(test_workflow_extension("code"))
        .expect("mount Code");
    let child = extension_registration_for("code", "called-code");
    runtime
        .register_workflow(child.clone())
        .await
        .expect("register Code child");
    let parent_document = test_document(&json!({
        "workflow": {"id": "graph-caller", "entry": ["callCode"]},
        "nodes": [{
            "id": "callCode",
            "operation": "workflow_call",
            "input": {
                "workflowId": "called-code",
                "version": "1.0.0",
                "input": {"map": {"value": "@event.value"}},
                "async": true
            }
        }]
    }));
    let parent = WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id: "graph-caller".into(),
        version: Version::init(),
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &parent_document,
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Graph {
            document: parent_document,
        },
        invocation_triggers: Vec::new(),
        migration_map: None,
    };
    runtime
        .register_workflow(parent)
        .await
        .expect("register Graph parent");
    runtime.serve().expect("serve");

    // Act
    let handle = runtime
        .start_durable_versioned_with_options(
            "graph-caller",
            Some("1.0.0"),
            json!({"value": 7}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Graph parent");
    let parent_execution = handle.execution.expect("parent execution");
    let parent_view = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&parent_execution)
                .await
                .expect("load parent")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Graph workflow call completes");
    // Assert
    assert_eq!(
        parent_view.nodes["callCode"].output["workflowId"],
        "called-code"
    );
    let child_execution = ExecutionRef::new(
        parent_view.nodes["callCode"].output["executionId"]
            .as_str()
            .expect("child execution id"),
        parent_view.nodes["callCode"].output["runId"]
            .as_str()
            .expect("child run id"),
    )
    .expect("child ref");
    let child_view = runtime
        .load_execution(&child_execution)
        .await
        .expect("load child")
        .expect("child exists");
    assert_eq!(
        child_view
            .program
            .as_ref()
            .map(|program| program.owner_key.as_str()),
        Some("code")
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn direct_code_start_receives_and_returns_its_json_input() {
    // Arrange
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(called_code_definition())
        .expect("register Code worker");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    let code = CodeWorkerAdapter::from_descriptor(called_code_definition().into_descriptor());
    runtime
        .register_workflow(
            code.registration(ProductScope::default())
                .expect("Code registration"),
        )
        .await
        .expect("register Code workflow");
    runtime.serve().expect("serve");

    let input = json!({"value": 7});
    // Act
    let started = runtime
        .start_durable_versioned_with_options(
            "called-code",
            Some("1.0.0"),
            input.clone(),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Code workflow");
    let execution = started.execution.expect("execution ref");
    let terminal = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&execution)
                .await
                .expect("load Code execution")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Code workflow completes");
    // Assert
    assert_eq!(terminal.status, WorkflowStatus::Succeeded);
    assert_eq!(
        serde_json::Value::Object(
            terminal.nodes["__flektor_workflow_extension"]
                .output
                .as_ref()
                .clone(),
        ),
        json!({"value": 7})
    );
    assert_eq!(
        serde_json::Value::Object(terminal_output(&terminal).expect("Code terminal output"),),
        input
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn local_code_workflow_completes_more_than_300_replay_steps() {
    let definition = code_long_replay_definition();
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(definition.clone())
        .expect("register Code worker");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    let code = CodeWorkerAdapter::from_descriptor(definition.into_descriptor());
    runtime
        .register_workflow(
            code.registration(ProductScope::default())
                .expect("Code registration"),
        )
        .await
        .expect("register Code workflow");
    runtime.serve().expect("serve");

    let started = runtime
        .start_durable_versioned_with_options(
            "code-long-replay",
            Some("1.0.0"),
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Code workflow");
    let execution = started.execution.expect("execution ref");
    let terminal = TimeTimeout(Duration::from_secs(120), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&execution)
                .await
                .expect("load Code execution")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Code workflow completes beyond the old replay cap");

    assert_eq!(terminal.status, WorkflowStatus::Succeeded);
    assert_eq!(
        serde_json::Value::Object(terminal_output(&terminal).expect("terminal output")),
        json!({"completedSteps": 301})
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn cancel_command_uses_the_common_durable_execution_lifecycle() {
    // Arrange
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(code_cancel_definition())
        .expect("register Code workflow");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    let code = CodeWorkerAdapter::from_descriptor(code_cancel_definition().into_descriptor());
    runtime
        .register_workflow(
            code.registration(ProductScope::default())
                .expect("Code registration"),
        )
        .await
        .expect("register Code workflow");
    runtime.serve().expect("serve");

    let execution = ExecutionRef::new("code-cancel", "run-0").expect("execution ref");
    // Act
    runtime
        .start_durable_versioned_with_options(
            "code-cancel",
            Some("1.0.0"),
            json!({}),
            json!({}),
            StartOptions {
                execution: Some(execution.clone()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start Code workflow");
    let terminal = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&execution)
                .await
                .expect("load execution")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Code cancellation completes");

    // Assert

    assert_eq!(terminal.status, WorkflowStatus::Cancelled);
    assert_eq!(terminal.control.cancellation_reason, "requested by Code");
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn create_awakeable_recovers_token_without_persisting_it_in_notifications() {
    // Arrange
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(code_create_awakeable_definition())
        .expect("register Code workflow");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    let code =
        CodeWorkerAdapter::from_descriptor(code_create_awakeable_definition().into_descriptor());
    runtime
        .register_workflow(
            code.registration(ProductScope::default())
                .expect("Code registration"),
        )
        .await
        .expect("register Code workflow");
    runtime.serve().expect("serve");

    // Act
    let execution = runtime
        .start_durable_versioned_with_options(
            "code-create-awakeable",
            Some("1.0.0"),
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Code workflow")
        .execution
        .expect("execution ref");
    let terminal = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&execution)
                .await
                .expect("load execution")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("awakeable workflow completes");

    // Assert

    assert_eq!(terminal.status, WorkflowStatus::Succeeded);
    let code = code_journal(&terminal);
    let marker = &code["notifications"][0]["result"];
    assert_eq!(
        marker["content_type"],
        "application/vnd.flektor.awakeable-token-delivery+json"
    );
    let marker_bytes: Vec<u8> =
        serde_json::from_value(marker["bytes"].clone()).expect("durable marker bytes");
    let marker_key: AwakeableTokenDeliveryKey =
        serde_json::from_slice(&marker_bytes).expect("durable awakeable key");
    assert_eq!(marker_key.execution, execution);
    assert_eq!(marker_key.command_index, 0);
    assert_eq!(
        serde_json::Value::Object(terminal_output(&terminal).expect("output")),
        json!({"created": true})
    );
    assert!(
        !serde_json::to_string(&terminal)
            .expect("serialize execution snapshot")
            .contains("awakeable token")
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn complete_promise_is_owner_scoped_and_runs_in_the_shared_host() {
    // Arrange
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(code_complete_promise_definition())
        .expect("register Code workflow");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    let code =
        CodeWorkerAdapter::from_descriptor(code_complete_promise_definition().into_descriptor());
    runtime
        .register_workflow(
            code.registration(ProductScope::default())
                .expect("Code registration"),
        )
        .await
        .expect("register Code workflow");

    let execution = ExecutionRef::new("code-complete-promise", "run-0").expect("execution ref");
    let promise = PromiseRef::new(execution.clone(), "external").expect("promise ref");
    let context = NodeContext::new().with_execution(
        &execution,
        "setup",
        &ExecutionContext {
            execution: execution.clone(),
            ..Default::default()
        },
    );
    let (_, token) = runtime
        .host()
        .ports()
        .promises
        .as_deref()
        .expect("in-memory durable promises")
        .create(&context, promise.clone(), None)
        .await
        .expect("create promise before starting Code");
    let token = token.expect("new promise bearer").as_str().to_owned();
    runtime.serve().expect("serve");

    let input = json!({"approved": true});
    // Act
    runtime
        .start_durable_versioned_with_options(
            "code-complete-promise",
            Some("1.0.0"),
            input.clone(),
            json!({}),
            StartOptions {
                execution: Some(execution.clone()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start Code workflow");
    let terminal = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&execution)
                .await
                .expect("load execution")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Code workflow completes");

    // Assert

    assert_eq!(terminal.status, WorkflowStatus::Succeeded);
    assert!(
        !serde_json::to_string(&terminal)
            .expect("serialize execution snapshot")
            .contains(&token),
        "promise bearer must not enter the durable execution snapshot"
    );
    let promises = runtime
        .host()
        .ports()
        .promises
        .as_deref()
        .expect("durable promises");
    let view = promises
        .peek(&context, &promise)
        .await
        .expect("peek promise")
        .expect("promise exists");
    assert!(matches!(
        view.state,
        PromiseState::Resolved { value, .. }
            if value == input
    ));
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn run_command_commits_the_real_boundary_result_with_its_journal() {
    // Arrange
    DURABLE_RUN_CALLBACKS.store(0, SyncAtomicOrdering::SeqCst);
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(code_run_effect_definition())
        .expect("register Code workflow");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    let code = CodeWorkerAdapter::from_descriptor(code_run_effect_definition().into_descriptor());
    runtime
        .register_workflow(
            code.registration(ProductScope::default())
                .expect("Code registration"),
        )
        .await
        .expect("register Code workflow");
    runtime.serve().expect("serve");

    let input = json!({"order": 42});
    // Act
    let execution = runtime
        .start_durable_versioned_with_options(
            "code-run-effect",
            Some("1.0.0"),
            input,
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Code workflow")
        .execution
        .expect("execution ref");
    let terminal = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&execution)
                .await
                .expect("load execution")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Code workflow completes");

    // Assert

    assert_eq!(terminal.status, WorkflowStatus::Succeeded);
    assert_eq!(DURABLE_RUN_CALLBACKS.load(SyncAtomicOrdering::SeqCst), 1);
    assert_eq!(
        serde_json::Value::Object(terminal_output(&terminal).expect("output")),
        json!({"recorded": {"order": 42}})
    );
    assert_eq!(
        code_journal(&terminal)["commands"][0]["command"]["command"],
        "run"
    );
    let notification: ValueOrFailure =
        serde_json::from_value(code_journal(&terminal)["notifications"][0]["result"].clone())
            .expect("durable Run result");
    assert!(matches!(
        notification,
        ValueOrFailure::Value { bytes, content_type }
            if content_type == "application/json"
                && serde_json::from_slice::<serde_json::Value>(&bytes).expect("JSON result")
                    == json!({"recorded": {"order": 42}})
    ));
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn graph_workflow_call_executes_a_mounted_code_entrypoint() {
    // Arrange
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(called_code_delayed_definition())
        .expect("register Code worker");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    let code =
        CodeWorkerAdapter::from_descriptor(called_code_delayed_definition().into_descriptor());
    runtime
        .register_workflow(
            code.registration(ProductScope::default())
                .expect("Code registration"),
        )
        .await
        .expect("register Code workflow");
    let parent_document = test_document(&json!({
        "workflow": {"id": "graph-real-caller", "entry": ["callCode"]},
        "nodes": [{
            "id": "callCode",
            "operation": "workflow_call",
            "input": {
                "workflowId": "called-code-delayed",
                "version": "1.0.0",
                "input": {"map": {"value": "@event.value"}},
                "async": false
            }
        }]
    }));
    runtime
        .register_workflow(WorkflowRegistration {
            scope: ProductScope::default(),
            definition_id: "graph-real-caller".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &parent_document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph {
                document: parent_document,
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        })
        .await
        .expect("register Graph parent");
    runtime.serve().expect("serve");

    // Act
    let started = runtime
        .start_durable_versioned_with_options(
            "graph-real-caller",
            Some("1.0.0"),
            json!({"value": 7}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Graph parent");
    let parent_ref = started.execution.expect("parent ref");
    let parent = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&parent_ref)
                .await
                .expect("load Graph parent")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Graph parent completes");
    // Assert
    assert_eq!(parent.status, WorkflowStatus::Succeeded);
    assert_eq!(parent.nodes["callCode"].output["value"], 7);
    assert_eq!(
        parent.nodes["callCode"].output["workflowStatus"],
        "succeeded"
    );
    let child_ref = ExecutionRef::new(
        parent.nodes["callCode"].output["executionId"]
            .as_str()
            .expect("Code child execution id"),
        parent.nodes["callCode"].output["runId"]
            .as_str()
            .expect("Code child run id"),
    )
    .expect("Code child ref");
    let child = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&child_ref)
                .await
                .expect("load Code child")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Code child completes");
    assert_eq!(child.status, WorkflowStatus::Succeeded);
    assert_eq!(
        child
            .program
            .as_ref()
            .map(|program| program.owner_key.as_str()),
        Some("code")
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn graph_workflow_call_starts_a_registered_graph_child() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .register_workflow(graph_registration_for("graph-child-real"))
        .await
        .expect("register Graph child");
    let parent_document = test_document(&json!({
        "workflow": {"id": "graph-parent-real", "entry": ["callGraph"]},
        "nodes": [{
            "id": "callGraph",
            "operation": "workflow_call",
            "input": {
                "workflowId": "graph-child-real",
                "version": "1.0.0",
                "input": {"map": {"value": "@event.value"}},
                "async": true
            }
        }]
    }));
    runtime
        .register_workflow(WorkflowRegistration {
            scope: ProductScope::default(),
            definition_id: "graph-parent-real".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &parent_document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph {
                document: parent_document,
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        })
        .await
        .expect("register Graph parent");
    runtime.serve().expect("serve");

    // Act
    let started = runtime
        .start_durable_versioned_with_options(
            "graph-parent-real",
            Some("1.0.0"),
            json!({"value": 11}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Graph parent");
    let parent_ref = started.execution.expect("parent execution");
    let parent = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&parent_ref)
                .await
                .expect("load Graph parent")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Graph parent completes");
    assert_eq!(parent.status, WorkflowStatus::Succeeded);
    let child_ref = ExecutionRef::new(
        parent.nodes["callGraph"].output["executionId"]
            .as_str()
            .expect("Graph child execution id"),
        parent.nodes["callGraph"].output["runId"]
            .as_str()
            .expect("Graph child run id"),
    )
    .expect("Graph child reference");
    let child = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&child_ref)
                .await
                .expect("load Graph child")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Graph child completes");
    // Assert
    assert_eq!(child.status, WorkflowStatus::Succeeded);
    assert_eq!(
        child
            .program
            .as_ref()
            .map(|program| program.owner_key.as_str()),
        Some("graph")
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn graph_workflow_call_returns_the_stable_weighted_version_and_output() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let first = test_document(&json!({
        "workflow": {"id": "weighted-target", "entry": ["finish"], "response_node": "finish"},
        "nodes": [{"id": "finish", "operation": "end", "input": {"result": "first"}}]
    }));
    let second = test_document(&json!({
        "workflow": {"id": "weighted-target", "entry": ["finish"], "response_node": "finish"},
        "nodes": [{"id": "finish", "operation": "end", "input": {"result": "second"}}]
    }));
    runtime
        .register_workflow(graph_registration_for_document(
            first,
            Version::new(1, 0, 0),
        ))
        .await
        .expect("register first target version");
    runtime
        .register_workflow(graph_registration_for_document(
            second,
            Version::new(2, 0, 0),
        ))
        .await
        .expect("register second target version");
    let parent = test_document(&json!({
        "workflow": {"id": "weighted-router", "entry": ["route"], "response_node": "route"},
        "nodes": [{
            "id": "route",
            "operation": "workflow_call",
            "input": {
                "workflowId": "weighted-target",
                "version": {"$weightedPick": {
                    "value": "@event.routingKey",
                    "salt": "policy-7",
                    "choices": [["1.0.0", 1], ["2.0.0", 1]]
                }}
            }
        }]
    }));
    runtime
        .register_workflow(graph_registration_for_document(
            parent,
            Version::new(1, 0, 0),
        ))
        .await
        .expect("register weighted router after its candidates");
    runtime.serve().expect("serve");

    let run = || async {
        let started = runtime
            .start_durable_versioned_with_options(
                "weighted-router",
                Some("1.0.0"),
                json!({"routingKey": "customer-42"}),
                json!({}),
                StartOptions::default(),
            )
            .await
            .expect("start weighted router");
        wait_for_terminal(&runtime, &started.execution.expect("router execution")).await
    };
    let first_run = run().await;
    let second_run = run().await;

    assert_eq!(first_run.status, WorkflowStatus::Succeeded);
    assert_eq!(second_run.status, WorkflowStatus::Succeeded);
    let first_output = &first_run.nodes["route"].output;
    let second_output = &second_run.nodes["route"].output;
    let picked = first_output["version"].as_str().expect("picked version");
    assert!(matches!(picked, "1.0.0" | "2.0.0"));
    assert_eq!(second_output["version"], picked);
    assert_eq!(
        first_output["result"],
        if picked == "1.0.0" { "first" } else { "second" }
    );
    assert_eq!(second_output["result"], first_output["result"]);

    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn host_registration_rejects_unknown_weighted_workflow_versions() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let parent = test_document(&json!({
        "workflow": {"id": "unknown-weighted-router", "entry": ["route"]},
        "nodes": [{
            "id": "route",
            "operation": "workflow_call",
            "input": {
                "workflowId": "unknown-weighted-target",
                "version": {"$weightedPick": {
                    "value": "@event.routingKey",
                    "salt": "policy-7",
                    "choices": [["1.0.0", 1]]
                }}
            }
        }]
    }));

    let error = runtime
        .register_workflow(graph_registration_for_document(
            parent,
            Version::new(1, 0, 0),
        ))
        .await
        .expect_err("unknown weighted version is rejected at registration");
    assert!(matches!(
        error,
        WorkflowRegistryError::DefinitionValidation(report)
            if report.issues.iter().any(|issue| {
                issue.code == "WORKFLOW_CALL_VERSION_UNKNOWN"
                    && issue.path == "nodes[0].input.version.$weightedPick.choices[0][0]"
            })
    ));
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

/// Reads the time that Tokio reports, so that a paused runtime also pauses the Host.
struct TokioClock {
    started_at: DateTime<Utc>,
    started: TokioInstant,
}

impl Clock for TokioClock {
    fn now(&self) -> DateTime<Utc> {
        self.started_at + self.started.elapsed()
    }
}

// Paused time advances only while every task is idle: the measured latency holds the waits of the
// runtime, such as a poll interval, and none of the load of the machine.
#[tokio::test(start_paused = true)]
async fn synchronous_local_workflow_call_wakes_within_five_milliseconds() {
    let host = HostBuilder::in_memory()
        .builtins_all()
        .clock(Arc::new(TokioClock {
            started_at: Utc::now(),
            started: TokioInstant::now(),
        }))
        .build()
        .expect("compose Host");
    let mut runtime = FlektorRuntime::from_host(host).expect("runtime");
    let child = test_document(&json!({
        "workflow": {"id": "latency-child", "entry": ["pause"], "response_node": "result"},
        "nodes": [
            {"id": "pause", "operation": "delay", "input": {"durationMs": 25}},
            {"id": "result", "operation": "end", "input": {"result": "complete"}}
        ],
        "edges": [{"from": "pause", "to": "result"}]
    }));
    runtime
        .register_workflow(graph_registration_for_document(
            child,
            Version::new(1, 0, 0),
        ))
        .await
        .expect("register child");
    let parent = test_document(&json!({
        "workflow": {"id": "latency-parent", "entry": ["call"], "response_node": "call"},
        "nodes": [{
            "id": "call",
            "operation": "workflow_call",
            "input": {"workflowId": "latency-child", "version": "1.0.0"}
        }]
    }));
    runtime
        .register_workflow(graph_registration_for_document(
            parent,
            Version::new(1, 0, 0),
        ))
        .await
        .expect("register parent");
    runtime.serve().expect("serve");
    let started = runtime
        .start_durable_versioned_with_options(
            "latency-parent",
            Some("1.0.0"),
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start parent");
    let parent_ref = started.execution.expect("parent execution");
    // A loop that only yields keeps the runtime busy, so the paused time is advanced by hand.
    let completed = TimeTimeout(Duration::from_secs(3), async {
        loop {
            let view = runtime
                .load_execution(&parent_ref)
                .await
                .expect("load execution")
                .expect("parent execution exists");
            if view.status.is_terminal() {
                break view;
            }
            TokioAdvance(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("parent completes");
    assert_eq!(completed.status, WorkflowStatus::Succeeded);
    let child_ref = ExecutionRef::new(
        completed.nodes["call"].output["executionId"]
            .as_str()
            .expect("child execution id"),
        completed.nodes["call"].output["runId"]
            .as_str()
            .expect("child run id"),
    )
    .expect("child execution reference");
    let child_view = runtime
        .load_execution(&child_ref)
        .await
        .expect("load terminal child")
        .expect("child execution exists");
    let terminal_time = |view: &ExecutionView| {
        view.timeline
            .iter()
            .find(|entry| entry.kind == EventKind::WorkflowFinished)
            .expect("workflow finish timeline event")
            .at
    };
    let child_finished = terminal_time(&child_view);
    let parent_finished = terminal_time(&completed);
    let elapsed = (parent_finished - child_finished)
        .to_std()
        .expect("parent finish follows child finish");
    assert!(
        elapsed <= Duration::from_millis(5),
        "parent resumed in {elapsed:?} after child terminal event"
    );

    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn detached_workflow_call_reports_saturation_without_failing_parent() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let snapshot = RuntimeConfigSnapshot::new(
        "detached-saturation-test",
        serde_json::from_value(json!({"worker": {"concurrency": 1}}))
            .expect("runtime config values"),
    );
    runtime
        .runtime_config
        .apply(snapshot)
        .await
        .expect("configure one worker slot");
    runtime
        .register_workflow(graph_registration_for("saturated-child"))
        .await
        .expect("register child");
    let parent = test_document(&json!({
        "workflow": {"id": "saturated-parent", "entry": ["shadow"], "response_node": "shadow"},
        "nodes": [{
            "id": "shadow",
            "operation": "workflow_call",
            "input": {
                "workflowId": "saturated-child",
                "version": "1.0.0",
                "async": true,
                "detached": true
            }
        }]
    }));
    runtime
        .register_workflow(graph_registration_for_document(
            parent,
            Version::new(1, 0, 0),
        ))
        .await
        .expect("register detached caller");
    runtime.serve().expect("serve");
    let started = runtime
        .start_durable_versioned_with_options(
            "saturated-parent",
            Some("1.0.0"),
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start detached caller");
    let completed =
        wait_for_terminal(&runtime, &started.execution.expect("parent execution")).await;

    assert_eq!(completed.status, WorkflowStatus::Succeeded);
    assert_eq!(completed.nodes["shadow"].output["started"], false);
    assert_eq!(completed.nodes["shadow"].output["reason"], "HOST_SATURATED");
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn detached_child_failure_does_not_fail_the_caller() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let snapshot = RuntimeConfigSnapshot::new(
        "detached-child-test",
        serde_json::from_value(json!({"worker": {"concurrency": 4}}))
            .expect("runtime config values"),
    );
    runtime
        .runtime_config
        .apply(snapshot)
        .await
        .expect("configure four worker slots");
    let child = test_document(&json!({
        "workflow": {"id": "failing-shadow", "entry": ["check"]},
        "nodes": [{
            "id": "check",
            "operation": "assert",
            "input": {"condition": {"$eq": ["left", "right"]}}
        }]
    }));
    runtime
        .register_workflow(graph_registration_for_document(
            child,
            Version::new(1, 0, 0),
        ))
        .await
        .expect("register failing child");
    let parent = test_document(&json!({
        "workflow": {"id": "failing-shadow-parent", "entry": ["shadow"], "response_node": "shadow"},
        "nodes": [{
            "id": "shadow",
            "operation": "workflow_call",
            "input": {
                "workflowId": "failing-shadow",
                "version": "1.0.0",
                "async": true,
                "detached": true
            }
        }]
    }));
    runtime
        .register_workflow(graph_registration_for_document(
            parent,
            Version::new(1, 0, 0),
        ))
        .await
        .expect("register detached caller");
    runtime.serve().expect("serve");
    let started = runtime
        .start_durable_versioned_with_options(
            "failing-shadow-parent",
            Some("1.0.0"),
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start detached caller");
    let completed =
        wait_for_terminal(&runtime, &started.execution.expect("parent execution")).await;
    assert!(
        completed.nodes.contains_key("shadow"),
        "detached call node missing from parent snapshot: {:?}",
        completed.nodes.keys().collect::<Vec<_>>()
    );
    let shadow_output = &completed.nodes["shadow"].output;
    assert_eq!(
        shadow_output.get("started"),
        Some(&Value::Bool(true)),
        "detached call did not start: {shadow_output:?}"
    );
    let child_ref = ExecutionRef::new(
        shadow_output["executionId"]
            .as_str()
            .expect("detached child execution id"),
        shadow_output["runId"]
            .as_str()
            .expect("detached child run id"),
    )
    .expect("detached child execution reference");
    let failed_child = wait_for_terminal(&runtime, &child_ref).await;

    assert_eq!(completed.status, WorkflowStatus::Succeeded);
    assert_eq!(shadow_output["started"], true);
    assert_eq!(failed_child.status, WorkflowStatus::Failed);
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn graph_workflow_call_circuit_open_uses_the_existing_failure_route() {
    let breaker = InMemoryWorkflowCircuitBreakerStore::new();
    let breaker_port: Arc<dyn WorkflowCircuitBreakerStore> = breaker;
    let host = HostBuilder::in_memory()
        .builtins_all()
        .port("workflow_circuit_breaker", breaker_port)
        .expect("install workflow breaker store")
        .event_sink(Arc::new(NoopRuntimeEventSink))
        .build()
        .expect("compose Host");
    let mut runtime = FlektorRuntime::from_host(host).expect("runtime");
    let scope = ProductScope::default();
    let child_document = test_document(&json!({
        "workflow": {
            "id": "blocked-child",
            "entry": ["start"],
            "policies": {"circuitBreaker": {}}
        },
        "nodes": [{"id": "start", "operation": "mapping"}]
    }));
    runtime
        .register_workflow(WorkflowRegistration {
            scope: scope.clone(),
            definition_id: "blocked-child".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &child_document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph {
                document: child_document,
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        })
        .await
        .expect("register child workflow");
    let parent_document = test_document(&json!({
        "workflow": {"id": "breaker-router-parent", "entry": ["callChild"]},
        "nodes": [
            {
                "id": "callChild",
                "operation": "workflow_call",
                "policies": {"on_failure": "continue"},
                "input": {"workflowId": "blocked-child", "version": "1.0.0"}
            },
            {
                "id": "recover",
                "operation": "mapping",
                "input": {"reason": "@node.callChild.error.code"}
            }
        ],
        "edges": [{
            "from": {"node": "callChild", "on": "failed"},
            "to": "recover"
        }]
    }));
    runtime
        .register_workflow(WorkflowRegistration {
            scope: scope.clone(),
            definition_id: "breaker-router-parent".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &parent_document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph {
                document: parent_document,
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        })
        .await
        .expect("register parent workflow");
    let control = runtime.workflow_circuit_breaker(scope);
    control
        .disable(
            "blocked-child",
            "1.0.0",
            None,
            None,
            &Principal {
                subject: "test-operator".into(),
                kind: PrincipalKind::System,
                on_behalf_of: None,
            },
        )
        .await
        .expect("disable child version");
    runtime.serve().expect("serve runtime");

    let started = runtime
        .start_durable_versioned_with_options(
            "breaker-router-parent",
            Some("1.0.0"),
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start parent workflow");
    let execution = started.execution.expect("parent execution");
    let completed = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&execution)
                .await
                .expect("load parent workflow")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("parent workflow completes");

    assert_eq!(completed.status, WorkflowStatus::Failed);
    assert_eq!(
        completed.nodes["callChild"].attempt_history[0]
            .failure
            .as_ref()
            .map(|failure| failure.code),
        Some(ErrorCode::WorkflowCircuitOpen)
    );
    assert_eq!(
        completed.nodes["recover"].output["reason"],
        "FLEKTOR.WORKFLOW.CIRCUIT_OPEN"
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn code_workflow_call_suspends_and_replays_a_graph_child() {
    // Arrange
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(code_caller_real_definition())
        .expect("register Code caller");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    let code = CodeWorkerAdapter::from_descriptor(code_caller_real_definition().into_descriptor());
    runtime
        .register_workflow(
            code.registration(ProductScope::default())
                .expect("Code registration"),
        )
        .await
        .expect("register Code caller");
    runtime
        .register_workflow(graph_registration_for("graph-child-real"))
        .await
        .expect("register Graph child");
    runtime.serve().expect("serve");

    // Act
    let started = runtime
        .start_durable_versioned_with_options(
            "code-caller-real",
            Some("1.0.0"),
            json!({"value": 7}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Code parent");
    let parent_ref = started.execution.expect("parent ref");
    let parent = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&parent_ref)
                .await
                .expect("load Code parent")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await;
    let parent = match parent {
        Ok(parent) => parent,
        Err(_) => {
            let current = runtime
                .load_execution(&parent_ref)
                .await
                .expect("load Code parent after timeout");
            panic!("Code parent failed to resume: {current:#?}");
        }
    };
    // Assert
    assert_eq!(parent.status, WorkflowStatus::Succeeded);
    assert_eq!(code_journal(&parent)["observedCursor"], json!(1));
    assert_eq!(
        code_journal(&parent)["commands"][0]["command"]["command"],
        "call"
    );
    assert_eq!(
        code_journal(&parent)["notifications"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn graph_workflow_call_timeout_fails_while_code_child_is_still_running() {
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(called_code_delayed_definition())
        .expect("register Code worker");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    runtime
        .register_workflow(
            CodeWorkerAdapter::from_descriptor(called_code_delayed_definition().into_descriptor())
                .registration(ProductScope::default())
                .expect("Code registration"),
        )
        .await
        .expect("register Code workflow");
    let parent_document = test_document(&json!({
        "workflow": {"id": "graph-timeout-caller", "entry": ["callCode"]},
        "nodes": [{
            "id": "callCode",
            "operation": "workflow_call",
            "policies": {"timeout": 100},
            "input": {
                "workflowId": "called-code-delayed",
                "version": "1.0.0",
                "input": {"map": {"value": 7}},
                "async": false
            }
        }]
    }));
    runtime
        .register_workflow(WorkflowRegistration {
            scope: ProductScope::default(),
            definition_id: "graph-timeout-caller".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &parent_document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph {
                document: parent_document,
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        })
        .await
        .expect("register Graph parent");
    runtime.serve().expect("serve");

    let started = runtime
        .start_durable_versioned_with_options(
            "graph-timeout-caller",
            Some("1.0.0"),
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Graph parent");
    let parent_ref = started.execution.expect("parent ref");
    let started_at = TokioInstant::now();
    let parent = TimeTimeout(Duration::from_secs(2), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&parent_ref)
                .await
                .expect("load Graph parent")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Graph parent times out before the Code child completes");

    assert_eq!(parent.status, WorkflowStatus::Failed);
    assert!(started_at.elapsed() < Duration::from_millis(900));
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn code_workflow_call_suspends_and_replays_a_code_child() {
    // Arrange
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(called_code_definition())
        .expect("register Code child");
    code_workers
        .register_workflow(code_caller_code_real_definition())
        .expect("register Code parent");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    for registration in [
        CodeWorkerAdapter::from_descriptor(called_code_definition().into_descriptor())
            .registration(ProductScope::default())
            .expect("Code child registration"),
        CodeWorkerAdapter::from_descriptor(code_caller_code_real_definition().into_descriptor())
            .registration(ProductScope::default())
            .expect("Code parent registration"),
    ] {
        runtime
            .register_workflow(registration)
            .await
            .expect("register Code workflow");
    }
    runtime.serve().expect("serve");

    // Act
    let started = runtime
        .start_durable_versioned_with_options(
            "code-caller-code-real",
            Some("1.0.0"),
            json!({"value": 9}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Code parent");
    let parent_ref = started.execution.expect("parent execution");
    let parent = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&parent_ref)
                .await
                .expect("load Code parent")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Code parent resumes after its Code child");
    // Assert
    assert_eq!(parent.status, WorkflowStatus::Succeeded);
    assert_eq!(
        serde_json::Value::Object(
            parent.nodes["__flektor_workflow_extension"]
                .output
                .as_ref()
                .clone(),
        ),
        json!({"value": 9})
    );
    assert_eq!(
        code_journal(&parent)["commands"][0]["command"]["command"],
        "call"
    );
    assert_eq!(code_journal(&parent)["observedCursor"], json!(1));
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn code_attach_confirms_a_run_and_get_output_waits_for_its_result() {
    // Arrange
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(called_code_delayed_definition())
        .expect("register delayed Code child");
    code_workers
        .register_workflow(code_attach_and_output_definition())
        .expect("register attach/output Code parent");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    for registration in [
        CodeWorkerAdapter::from_descriptor(called_code_delayed_definition().into_descriptor())
            .registration(ProductScope::default())
            .expect("delayed Code child registration"),
        CodeWorkerAdapter::from_descriptor(code_attach_and_output_definition().into_descriptor())
            .registration(ProductScope::default())
            .expect("attach/output Code parent registration"),
    ] {
        runtime
            .register_workflow(registration)
            .await
            .expect("register Code workflow");
    }
    runtime.serve().expect("serve");

    // Act
    let child_started = runtime
        .start_durable_versioned_with_options(
            "called-code-delayed",
            Some("1.0.0"),
            json!({"answer": 42}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start delayed child");
    let child_ref = child_started.execution.expect("child execution");
    TimeTimeout(Duration::from_secs(2), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&child_ref)
                .await
                .expect("load delayed child")
                && view
                    .extensions_state
                    .get("code")
                    .is_some_and(|state| state.contains_key("__flektor_pending_sleep"))
            {
                break;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("child suspends before output is requested");

    let parent_started = runtime
        .start_durable_versioned_with_options(
            "code-attach-and-output",
            Some("1.0.0"),
            json!({"execution": child_ref}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start attach/output parent");
    let parent_ref = parent_started.execution.expect("parent execution");
    let parent = TimeTimeout(Duration::from_secs(5), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&parent_ref)
                .await
                .expect("load attach/output parent")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("parent resumes with the child output");

    // Assert

    assert_eq!(parent.status, WorkflowStatus::Succeeded);
    assert_eq!(
        serde_json::Value::Object(terminal_output(&parent).expect("parent output")),
        json!({
            "attached": {"executionId": child_ref.execution_id, "runId": child_ref.run_id},
            "output": {"answer": 42}
        })
    );
    assert_eq!(code_journal(&parent)["observedCursor"], json!(2));
    assert_eq!(
        code_journal(&parent)["commands"].as_array().map(Vec::len),
        Some(2)
    );
    assert_eq!(
        code_journal(&parent)["notifications"]
            .as_array()
            .map(Vec::len),
        Some(2)
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn graph_defer_starts_a_registered_code_workflow() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(test_workflow_extension("code"))
        .expect("mount Code");
    let child = extension_registration_for("code", "deferred-code");
    runtime
        .register_workflow(child.clone())
        .await
        .expect("register Code child");
    let mut parent_document = test_document(&json!({
        "workflow": {"id": "defer-parent", "entry": ["start"]},
        "nodes": [{"id": "start", "operation": "mapping"}]
    }));
    parent_document.defers.push(DeferSpec {
        id: "code-child".into(),
        target: InvocationTarget::WorkflowRun {
            workflow_id: child.definition_id.clone(),
            version: child.version,
            scope: None,
        },
        run_on: CollectionsBTreeSet::from([DeferRunOn::Success]),
        input: ValueExpression::Literal(json!({"from":"graph-defer"})),
        idempotency: ValueExpression::Literal(json!("deferred-code")),
        max_depth: 3,
    });
    let parent = WorkflowRegistration {
        scope: ProductScope::default(),
        definition_id: parent_document.workflow.id.clone(),
        version: Version::init(),
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &parent_document,
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Graph {
            document: parent_document,
        },
        invocation_triggers: Vec::new(),
        migration_map: None,
    };
    runtime
        .register_workflow(parent)
        .await
        .expect("register Graph parent");
    runtime.serve().expect("serve");

    // Act
    let parent = runtime
        .start_durable_versioned_with_options(
            "defer-parent",
            Some("1.0.0"),
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Graph parent")
        .execution
        .expect("parent execution");
    let deferred = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime.load_execution(&parent).await.expect("load parent")
                && let Ok(receipts) = workflow::defer_receipts(&view.state)
                && let Some(receipt) = receipts.get("code-child")
                && receipt.status == DeferReceiptStatus::Scheduled
            {
                break receipt.clone();
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Graph defer schedules the extension");
    let child_ref =
        ExecutionRef::new(deferred.child_execution_id, "run-0").expect("deferred child reference");
    let child_view = runtime
        .load_execution(&child_ref)
        .await
        .expect("load child")
        .expect("child exists");
    // Assert
    assert_eq!(
        child_view
            .program
            .as_ref()
            .map(|program| program.owner_key.as_str()),
        Some("code")
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[cfg(feature = "code")]
#[tokio::test]
async fn graph_defer_executes_and_pins_a_real_code_entrypoint() {
    // Arrange
    let mut code_workers = CodeWorkerRegistry::default();
    code_workers
        .register_workflow(called_code_definition())
        .expect("register Code worker");
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .mount_workflow_extension(
            workflow_extension(Arc::new(code_workers)).expect("Code extension"),
        )
        .expect("mount Code");
    let child_registration =
        CodeWorkerAdapter::from_descriptor(called_code_definition().into_descriptor())
            .registration(ProductScope::default())
            .expect("Code registration");
    runtime
        .register_workflow(child_registration.clone())
        .await
        .expect("register Code child");

    let mut parent_document = test_document(&json!({
        "workflow": {"id": "real-defer-parent", "entry": ["start"]},
        "nodes": [{"id": "start", "operation": "mapping"}]
    }));
    parent_document.defers.push(DeferSpec {
        id: "real-code-child".into(),
        target: InvocationTarget::WorkflowRun {
            workflow_id: child_registration.definition_id.clone(),
            version: child_registration.version,
            scope: None,
        },
        run_on: CollectionsBTreeSet::from([DeferRunOn::Success]),
        input: ValueExpression::Literal(json!({"from": "graph-defer"})),
        idempotency: ValueExpression::Literal(json!("real-deferred-code")),
        max_depth: 3,
    });
    runtime
        .register_workflow(WorkflowRegistration {
            scope: ProductScope::default(),
            definition_id: parent_document.workflow.id.clone(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &parent_document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph {
                document: parent_document,
            },
            invocation_triggers: Vec::new(),
            migration_map: None,
        })
        .await
        .expect("register Graph parent");
    runtime.serve().expect("serve");

    // Act
    let parent_ref = runtime
        .start_durable_versioned_with_options(
            "real-defer-parent",
            Some("1.0.0"),
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Graph parent")
        .execution
        .expect("parent execution");
    let deferred = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&parent_ref)
                .await
                .expect("load parent")
                && let Ok(receipts) = workflow::defer_receipts(&view.state)
                && let Some(receipt) = receipts.get("real-code-child")
                && receipt.status == DeferReceiptStatus::Scheduled
            {
                break receipt.clone();
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("Graph defer schedules Code child");
    let child_ref = ExecutionRef::new(deferred.child_execution_id, "run-0")
        .expect("deferred Code child reference");
    let child = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&child_ref)
                .await
                .expect("load Code child")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("deferred Code child completes");

    // Assert
    let parent = runtime
        .load_execution(&parent_ref)
        .await
        .expect("load Graph parent")
        .expect("Graph parent exists");
    let receipts = workflow::defer_receipts(&parent.state).expect("receipts");
    assert_eq!(parent.status, WorkflowStatus::Succeeded);
    assert_eq!(receipts.len(), 1);
    assert_eq!(
        receipts["real-code-child"].status,
        DeferReceiptStatus::Scheduled
    );
    assert_eq!(
        receipts["real-code-child"].child_execution_id,
        child_ref.execution_id.as_str()
    );
    assert_eq!(child.status, WorkflowStatus::Succeeded);
    let child_program = child.program.as_ref().expect("Code execution pin");
    assert_eq!(child_program.owner_key, "code");
    assert_eq!(
        child_program.workflow_revision,
        child_registration.artifact.digest.to_string()
    );
    assert_eq!(
        serde_json::Value::Object(
            child.nodes["__flektor_workflow_extension"]
                .output
                .as_ref()
                .clone(),
        ),
        json!({"from": "graph-defer"})
    );
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn source_trigger_starts_a_registered_workflow_and_deduplicates_redelivery() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let registration = trigger_registration();
    runtime
        .register_workflow(registration)
        .await
        .expect("registration");
    runtime.serve().expect("serve");
    let binding = runtime
        .register_source_binding(SourceBinding {
            scope: ProductScope::default(),
            binding_id: "orders-source".into(),
            source_kind: "queue".into(),
            topic: "orders.created".into(),
            revision: 1,
            target: SourceBindingTarget::WorkflowTrigger {
                trigger_id: "orders-trigger".into(),
            },
            enabled: true,
        })
        .await
        .expect("source binding");
    let first_delivery_id = format!("sha256:{}", "a".repeat(64));
    let event = IngressEnvelope::new(
        "orders",
        first_delivery_id.clone(),
        1,
        EventEnvelope {
            event_type: "order.created".into(),
            event_id: first_delivery_id.clone(),
            payload: serde_json::Map::from_iter([("order".into(), json!(1))]),
            ..EventEnvelope::default()
        },
    )
    .and_then(|event| event.with_delivery_id(first_delivery_id.clone()))
    .expect("external delivery identity");

    // Act
    let first = runtime
        .ingest_source(binding.reference(), event.clone())
        .await
        .expect("first source message");
    let duplicate = runtime
        .ingest_source(binding.reference(), event)
        .await
        .expect("duplicate source message");
    let changed_event = IngressEnvelope::new(
        "orders",
        first_delivery_id.clone(),
        1,
        EventEnvelope {
            event_type: "order.created".into(),
            event_id: first_delivery_id.clone(),
            payload: serde_json::Map::from_iter([("order".into(), json!(99))]),
            ..EventEnvelope::default()
        },
    )
    .and_then(|event| event.with_delivery_id(first_delivery_id))
    .expect("changed content with same external identity");
    let conflict = runtime
        .ingest_source(binding.reference(), changed_event)
        .await;
    let second_delivery_id = format!("sha256:{}", "b".repeat(64));
    let second_event = IngressEnvelope::new(
        "orders",
        second_delivery_id.clone(),
        1,
        EventEnvelope {
            event_type: "order.created".into(),
            event_id: second_delivery_id.clone(),
            payload: serde_json::Map::from_iter([("order".into(), json!(2))]),
            ..EventEnvelope::default()
        },
    )
    .and_then(|event| event.with_delivery_id(second_delivery_id))
    .expect("second external delivery identity");
    let second = runtime
        .ingest_source(binding.reference(), second_event)
        .await
        .expect("second source message");
    let executions = runtime
        .list_executions(Some("runtime-test"), &[], 10)
        .await
        .expect("executions");

    // Assert
    assert!(!first.duplicate);
    assert!(duplicate.duplicate);
    assert!(matches!(conflict, Err(IngressError::DigestConflict)));
    assert!(!second.duplicate);
    assert_eq!(executions.len(), 2);
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn source_trigger_starts_and_pins_the_registered_workflow_version() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let mut registration = trigger_registration();
    let mut document = match registration.program {
        WorkflowProgram::Graph { document } => document,
        WorkflowProgram::Extension { .. } => panic!("trigger registration is a graph"),
    };
    let mut trigger = registration.invocation_triggers[0].clone();
    trigger.id = "orders-trigger-v2".into();
    document.workflow.invocation_triggers = vec![trigger.clone()];
    registration.version = Version::new(2, 0, 0);
    registration.invocation_triggers = vec![trigger];
    registration.artifact =
        DefinitionArtifact::from_workflow_document(&document, DefinitionProvenance::local());
    registration.program = WorkflowProgram::Graph { document };
    runtime
        .register_workflow(registration)
        .await
        .expect("versioned registration");
    runtime.serve().expect("serve");
    let binding = runtime
        .register_source_binding(SourceBinding {
            scope: ProductScope::default(),
            binding_id: "orders-source-v2".into(),
            source_kind: "queue".into(),
            topic: "orders.created".into(),
            revision: 1,
            target: SourceBindingTarget::WorkflowTrigger {
                trigger_id: "orders-trigger-v2".into(),
            },
            enabled: true,
        })
        .await
        .expect("source binding");
    let delivery_id = format!("sha256:{}", "c".repeat(64));
    let event = IngressEnvelope::new(
        "orders",
        delivery_id.clone(),
        1,
        EventEnvelope {
            event_type: "order.created".into(),
            event_id: delivery_id.clone(),
            payload: serde_json::Map::from_iter([("order".into(), json!(3))]),
            ..EventEnvelope::default()
        },
    )
    .and_then(|event| event.with_delivery_id(delivery_id))
    .expect("external delivery identity");

    runtime
        .ingest_source(binding.reference(), event)
        .await
        .expect("source message");
    let executions = runtime
        .list_executions(Some("runtime-test"), &[], 10)
        .await
        .expect("executions");

    assert_eq!(executions.len(), 1);
    assert_eq!(executions[0].metadata.version, "2.0.0");
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn entity_source_binding_invokes_the_local_entity_runtime_and_deduplicates() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .set_entity_handler(Arc::new(SourceEntityHandler))
        .expect("entity handler");
    let binding = runtime
        .register_source_binding(SourceBinding {
            scope: ProductScope::default(),
            binding_id: "inventory-source".into(),
            source_kind: "reference".into(),
            topic: "inventory".into(),
            revision: 1,
            target: SourceBindingTarget::EntityCommand {
                organization_id: "org".into(),
                project_id: "commerce".into(),
                namespace: "default".into(),
                environment: "production".into(),
                service: "inventory".into(),
                handler: "reserve".into(),
                key: ValueExpression::Path("$.payload.sku".into()),
            },
            enabled: true,
        })
        .await
        .expect("source binding");
    let event = IngressEnvelope::new(
        "inventory-events",
        "sku-1",
        1,
        EventEnvelope {
            event_type: "inventory.reserve".into(),
            event_id: "inventory-event-1".into(),
            payload: serde_json::Map::from_iter([("sku".into(), json!("sku-1"))]),
            ..EventEnvelope::default()
        },
    )
    .expect("test ingress identity");
    let delivery_id = event.derived_delivery_id().expect("test delivery identity");
    let first = runtime
        .ingest_source(binding.reference(), event.clone())
        .await
        .expect("first entity source message");
    let duplicate = runtime
        .ingest_source(binding.reference(), event)
        .await
        .expect("duplicate entity source message");
    let entity = EntityRef::new(
        "org",
        "commerce",
        "default",
        "production",
        "inventory",
        EntityKey::new("sku-1").expect("entity key"),
    )
    .expect("entity");
    let status = runtime
        .entity_command_status(
            &NodeContext::default(),
            &entity,
            &format!("source-command:{delivery_id}"),
        )
        .await
        .expect("entity command status")
        .expect("entity command receipt");

    assert!(!first.duplicate);
    assert!(duplicate.duplicate);
    assert!(matches!(
        status.status,
        CommandStatus::Succeeded { revision: 1, .. }
    ));
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn local_workflow_call_rejects_an_unregistered_workflow() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime.serve().expect("serve");

    let parent = ExecutionRef::new("parent", "run-0").expect("parent");
    let metadata = ExecutionContext {
        execution: parent.clone(),
        namespace: "local".into(),
        environment: "local".into(),
        ..ExecutionContext::default()
    };
    let context = NodeContext::new().with_execution(&parent, "call-1", &metadata);
    let port = runtime
        .host()
        .ports()
        .workflow
        .clone()
        .expect("local workflow call port");
    let error = port
        .call(
            &context,
            None,
            WorkflowCallRequest {
                parent,
                workflow_id: "missing".into(),
                version: Version::init().to_string(),
                ..WorkflowCallRequest::default()
            },
        )
        .await
        .expect_err("missing registration");

    assert!(error.to_string().contains("<redacted>"));
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[tokio::test]
async fn local_workflow_call_rejects_a_missing_selector_instead_of_defaulting() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let registration = registration();
    runtime
        .register_workflow(registration.clone())
        .await
        .expect("registration");
    runtime.serve().expect("serve");
    let parent = ExecutionRef::new("selector-parent", "run-0").expect("parent");
    let metadata = ExecutionContext {
        execution: parent.clone(),
        namespace: "local".into(),
        environment: "local".into(),
        ..ExecutionContext::default()
    };
    let context = NodeContext::new().with_execution(&parent, "missing-selector", &metadata);
    let port = runtime
        .host()
        .ports()
        .workflow
        .clone()
        .expect("local workflow call port");

    // Act
    let error = port
        .call(
            &context,
            Some("missing-selector"),
            WorkflowCallRequest {
                parent,
                workflow_id: registration.definition_id,
                ..WorkflowCallRequest::default()
            },
        )
        .await
        .expect_err("a selector is required");

    // Assert
    assert!(matches!(
        error,
        CoreError::InvalidCommand { reason: message }
            if message == "workflow call requires version or versionTag"
    ));
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown");
}

#[test]
fn runtime_registers_before_starting_and_requires_serve_for_start() {
    let mut runtime = FlektorRuntime::create(RuntimeConfig::default()).expect("runtime");
    assert_eq!(
        runtime
            .register(WorkflowSource::Document(document()))
            .expect("registration"),
        "runtime-test"
    );
    assert!(runtime.has_registered_workflow("runtime-test", "1.0.0"));
    assert!(runtime.start("runtime-test", json!({})).is_err());
}

#[tokio::test]
async fn graph_registration_rejects_semantic_errors_with_paths() {
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let invalid_document = test_document(&json!({
        "workflow": {"id": "invalid-entry", "entry": ["nowhere"]},
        "nodes": [{"id": "start", "operation": "mapping", "input": {}}]
    }));

    let in_process_error = runtime
        .register(WorkflowSource::Document(invalid_document.clone()))
        .expect_err("in-process registration must validate the definition");
    let in_process_issues = match &in_process_error {
        CoreError::Validation(report) => &report.issues,
        other => panic!("expected a validation report, received {other:?}"),
    };
    assert!(
        in_process_issues
            .iter()
            .any(|issue| { issue.path == "workflow.entry[0]" && issue.code == "unknown_entry" }),
        "expected the stable entry diagnostic, received {in_process_issues:?}"
    );

    let invalid_registration = WorkflowRegistration {
        definition_id: invalid_document.workflow.id.clone(),
        artifact: DefinitionArtifact::from_workflow_document(
            &invalid_document,
            DefinitionProvenance::local(),
        ),
        program: WorkflowProgram::Graph {
            document: invalid_document,
        },
        ..registration()
    };
    let control_error = runtime
        .read_handle()
        .register_workflow(invalid_registration)
        .await
        .expect_err("ControlService registration must validate the definition");
    assert!(matches!(
        control_error,
        WorkflowRegistryError::DefinitionValidation(report)
            if report.issues.iter().any(|issue| {
                issue.path == "workflow.entry[0]" && issue.code == "unknown_entry"
            })
    ));

    let dangling_edge = test_document(&json!({
        "workflow": {"id": "dangling-edge", "entry": ["start"]},
        "nodes": [{"id": "start", "operation": "mapping", "input": {}}],
        "edges": [{"from": "start", "to": "missing"}]
    }));
    let dangling_error = runtime
        .register(WorkflowSource::Document(dangling_edge.clone()))
        .expect_err("in-process registration rejects dangling edge nodes");
    let dangling_issues = match &dangling_error {
        CoreError::Validation(report) => &report.issues,
        other => panic!("expected a validation report, received {other:?}"),
    };
    assert!(
        dangling_issues
            .iter()
            .any(|issue| { issue.path == "edges[0].to" && issue.code == "unknown_edge_node" })
    );

    let dangling_registration = WorkflowRegistration {
        definition_id: dangling_edge.workflow.id.clone(),
        artifact: DefinitionArtifact::from_workflow_document(
            &dangling_edge,
            DefinitionProvenance::local(),
        ),
        program: WorkflowProgram::Graph {
            document: dangling_edge,
        },
        ..registration()
    };
    let control_dangling_error = runtime
        .read_handle()
        .register_workflow(dangling_registration)
        .await
        .expect_err("ControlService registration rejects dangling edge nodes");
    assert!(matches!(
        control_dangling_error,
        WorkflowRegistryError::DefinitionValidation(report)
            if report.issues.iter().any(|issue| {
                issue.path == "edges[0].to" && issue.code == "unknown_edge_node"
            })
    ));

    let semantic_cases = [
        (
            "unreachable-node",
            json!({
                "workflow": {"id": "unreachable-node", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "mapping", "input": {}},
                    {"id": "orphan", "operation": "mapping", "input": {}},
                    {"id": "unreachable", "operation": "mapping", "input": {}}
                ],
                "edges": [{"from": "orphan", "to": "unreachable"}]
            }),
            "unreachable_node",
            Some("nodes[\"unreachable\"]"),
        ),
        (
            "cycle",
            json!({
                "workflow": {"id": "cycle", "entry": ["start"]},
                "nodes": [
                    {"id": "start", "operation": "mapping", "input": {}},
                    {"id": "cycle-a", "operation": "mapping", "input": {}},
                    {"id": "cycle-b", "operation": "mapping", "input": {}}
                ],
                "edges": [
                    {"from": "cycle-a", "to": "cycle-b"},
                    {"from": "cycle-b", "to": "cycle-a"}
                ]
            }),
            "cycle_detected",
            None,
        ),
        (
            "invalid-retry",
            json!({
                "workflow": {"id": "invalid-retry", "entry": ["start"]},
                "nodes": [{
                    "id": "start", "operation": "mapping", "input": {},
                    "policies": {"retries": {"max_attempts": 0, "backoff_ms": 1}}
                }]
            }),
            "invalid_retry_policy",
            Some("nodes[0].policies.retries.max_attempts"),
        ),
        (
            "retry-over-limit",
            json!({
                "workflow": {"id": "retry-over-limit", "entry": ["start"]},
                "nodes": [{
                    "id": "start", "operation": "mapping", "input": {},
                    "policies": {"retries": {"max_attempts": 11, "backoff_ms": 1}}
                }]
            }),
            "invalid_retry_policy",
            Some("nodes[0].policies.retries.max_attempts"),
        ),
        (
            "invalid-timeout",
            json!({
                "workflow": {"id": "invalid-timeout", "entry": ["start"]},
                "nodes": [{
                    "id": "start", "operation": "mapping", "input": {},
                    "policies": {"timeout": 600001}
                }]
            }),
            "invalid_timeout",
            Some("nodes[0].policies.timeout"),
        ),
        (
            "zero-timeout",
            json!({
                "workflow": {"id": "zero-timeout", "entry": ["start"]},
                "nodes": [{
                    "id": "start", "operation": "mapping", "input": {},
                    "policies": {"timeout": 0}
                }]
            }),
            "invalid_timeout",
            Some("nodes[0].policies.timeout"),
        ),
        (
            "invalid-weight",
            json!({
                "workflow": {"id": "invalid-weight", "entry": ["source"]},
                "nodes": [
                    {"id": "source", "operation": "mapping", "input": {}},
                    {"id": "canary", "operation": "mapping", "input": {}},
                    {"id": "standard", "operation": "mapping", "input": {}}
                ],
                "edges": [{
                    "from": "source",
                    "to": {"any": [
                        {"node": "canary", "weight": 0},
                        {"node": "standard", "weight": 90}
                    ], "select": "weighted"}
                }]
            }),
            "invalid_expression",
            Some("edges[canary].match"),
        ),
        (
            "for-each-concurrency",
            json!({
                "workflow": {"id": "for-each-concurrency", "entry": ["start"]},
                "nodes": [{
                    "id": "start", "operation": "for_each",
                    "input": {
                        "items": [], "as": "item", "maxConcurrency": 257,
                        "body": [{"id": "step", "operation": "mapping", "input": {}}]
                    }
                }]
            }),
            "invalid_control_input",
            Some("nodes[0].input.maxConcurrency"),
        ),
        (
            "for-each-zero-concurrency",
            json!({
                "workflow": {"id": "for-each-zero-concurrency", "entry": ["start"]},
                "nodes": [{
                    "id": "start", "operation": "for_each",
                    "input": {
                        "items": [], "as": "item", "maxConcurrency": 0,
                        "body": [{"id": "step", "operation": "mapping", "input": {}}]
                    }
                }]
            }),
            "invalid_control_input",
            Some("nodes[0].input.maxConcurrency"),
        ),
        (
            "nested-for-each-concurrency",
            json!({
                "workflow": {"id": "nested-for-each-concurrency", "entry": ["start"]},
                "nodes": [{
                    "id": "start", "operation": "for_each",
                    "input": {
                        "items": [], "as": "item", "maxConcurrency": 17,
                        "body": [{
                            "id": "inner", "operation": "for_each",
                            "input": {
                                "items": [], "as": "nested", "maxConcurrency": 17,
                                "body": [{"id": "step", "operation": "mapping", "input": {}}]
                            }
                        }]
                    }
                }]
            }),
            "nested_for_each_limit_exceeded",
            Some("nodes[0].input.body[0].input.maxConcurrency"),
        ),
    ];

    for (workflow_id, value, expected_code, expected_path) in semantic_cases {
        let path_matches = |actual: &str| {
            expected_path.map_or_else(
                || actual.starts_with("nodes[\"") && actual.ends_with("\"]"),
                |path| actual == path,
            )
        };
        let document = test_document(&value);
        let in_process_error = runtime
            .register(WorkflowSource::Document(document.clone()))
            .expect_err("in-process registration rejects invalid workflow semantics");
        let in_process_issues = match &in_process_error {
            CoreError::Validation(report) => &report.issues,
            other => panic!("expected a validation report for {workflow_id}, received {other:?}"),
        };
        assert!(
            in_process_issues
                .iter()
                .any(|issue| issue.code == expected_code && path_matches(&issue.path)),
            "in-process registration did not report {expected_code} at {expected_path:?} for {workflow_id}: {in_process_issues:?}"
        );

        let invalid_registration = WorkflowRegistration {
            definition_id: document.workflow.id.clone(),
            artifact: DefinitionArtifact::from_workflow_document(
                &document,
                DefinitionProvenance::local(),
            ),
            program: WorkflowProgram::Graph { document },
            ..registration()
        };
        let control_error = runtime
            .read_handle()
            .register_workflow(invalid_registration)
            .await
            .expect_err("ControlService registration rejects invalid workflow semantics");
        assert!(
            matches!(
                &control_error,
                WorkflowRegistryError::DefinitionValidation(report)
                    if report.issues.iter().any(|issue| {
                    issue.code == expected_code && path_matches(&issue.path)
                    })
            ),
            "ControlService registration did not report {expected_code} at {expected_path:?} for {workflow_id}: {control_error:?}"
        );
    }
}

#[test]
fn runtime_profiles_are_explicit() {
    assert_eq!(RuntimeConfig::test().profile, RuntimeProfile::Test);
    assert_eq!(
        RuntimeConfig::development().profile,
        RuntimeProfile::Development
    );
    assert_eq!(
        RuntimeConfig::production(Default::default()).profile,
        RuntimeProfile::Production
    );
    assert_eq!(
        RuntimeConfig::custom(Default::default()).profile,
        RuntimeProfile::Custom
    );
}

#[test]
fn production_host_does_not_discover_cli_watched_workflows() {
    // Arrange
    let runtime = FlektorRuntime::create(RuntimeConfig::production(HostConfig::default()))
        .expect("production runtime");

    // Act
    let registered_workflows = runtime.workflows.len() + runtime.versioned_workflows.len();
    let source_workflows = runtime
        .source_workflows
        .lock()
        .expect("source workflows")
        .len();

    // Assert
    assert_eq!(registered_workflows, 0);
    assert_eq!(source_workflows, 0);
}

struct StaticRuntimeConfigProvider;

#[async_trait]
impl RuntimeConfigProvider for StaticRuntimeConfigProvider {
    async fn load(
        &self,
        _context: &RuntimeConfigContext,
    ) -> Result<RuntimeConfigSnapshot, CoreError> {
        Ok(RuntimeConfigSnapshot::new("provider", Default::default()))
    }
}

#[tokio::test]
async fn runtime_constructors_and_entity_registry_cover_public_setup_paths() {
    // Arrange
    let mut configured = FlektorRuntime::create_with_engine_config(
        RuntimeConfig::test(),
        EngineRuntimeConfig::default(),
    )
    .expect("configured runtime");
    let mut runtime = FlektorRuntime::in_memory().expect("in-memory runtime");
    let provided = FlektorRuntime::create_with_provider(
        RuntimeConfig::test(),
        Arc::new(StaticRuntimeConfigProvider),
        RuntimeConfigContext::default(),
        Default::default(),
    )
    .await
    .expect("provider runtime");
    let host = HostBuilder::in_memory()
        .builtins_all()
        .build()
        .expect("host");
    let from_host = FlektorRuntime::from_host(host).expect("host runtime");
    let definition = EntityDefinition::new("inventory", Version::init())
        .handler(EntityHandlerDefinition::command("reserve"));
    let registration = EntityRegistration {
        scope: ProductScope::default(),
        definition_id: "inventory".into(),
        version: Version::init(),
        artifact: definition
            .artifact(DefinitionProvenance::local())
            .expect("entity artifact"),
        lifecycle: Default::default(),
        definition,
    };
    let entity = EntityRef::new(
        "org",
        "project",
        "default",
        "production",
        "inventory",
        EntityKey::new("item-1").expect("entity key"),
    )
    .expect("entity");

    // Act
    let registered = runtime
        .register_entity(registration.clone())
        .await
        .expect("entity registration");
    let looked_up = runtime
        .lookup_entity(&ProductScope::default(), "inventory", "1.0.0")
        .await
        .expect("entity lookup");
    let invalid_version = configured
        .lookup_entity(&ProductScope::default(), "inventory", "invalid")
        .await;
    let missing_entity = runtime
        .lookup_entity(&ProductScope::default(), "missing", "1.0.0")
        .await
        .expect("missing entity lookup");
    let command_status = from_host
        .entity_command_status(&NodeContext::default(), &entity, "command-1")
        .await;
    let drained = from_host
        .drain_entity_commands(&NodeContext::default(), &entity, "worker", 4)
        .await;
    let invocation = from_host
        .invoke_entity(
            &NodeContext::default(),
            &InvocationTarget::Entity {
                organization_id: "org".into(),
                project_id: "project".into(),
                environment: "production".into(),
                service: "inventory".into(),
                key: EntityKey::new("item-1").expect("entity key"),
                handler: "reserve".into(),
                access: EntityAccess::Exclusive,
                scope: None,
            },
            json!({"amount": 1}),
            ExecutionRef::new("entity-execution", "run-0").expect("execution"),
            "invocation-1".into(),
        )
        .await;

    // Assert
    assert!(matches!(
        registered.outcome,
        ReceiptOutcome::Created | ReceiptOutcome::Deduplicated
    ));
    assert!(looked_up.is_some());
    assert!(invalid_version.is_err());
    assert!(missing_entity.is_none());
    assert!(command_status.is_ok());
    assert!(drained.is_err());
    assert!(matches!(
        invocation,
        Err(CoreError::AdapterNotConfigured { .. })
    ));
    assert!(runtime.workflow_registry().is_some());
    assert!(runtime.entity_registry().is_some());
    assert!(
        configured
            .runtime_config()
            .snapshot()
            .await
            .loaded_at
            .is_some()
    );
    assert_eq!(
        provided.runtime_config().config().await.worker.concurrency,
        EngineRuntimeConfig::default().worker.concurrency
    );
}

#[tokio::test]
async fn runtime_api_exposes_lifecycle_and_rejects_invalid_operations() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let execution = ExecutionRef::new("missing", "run-0").expect("execution");
    let scope = ControlScope {
        organization: "test-org".into(),
        namespace: "local".into(),
        environment: "local".into(),
    };
    let invalid_token = "not-a-promise-token";
    let json_source = serde_json::to_string(&document()).expect("document JSON");

    // Act
    let health = runtime.resource_health().await;
    let workflow_before_registration = runtime.workflow("missing").is_none();
    let source_report = runtime
        .validate_source(WorkflowSource::Json(json_source))
        .expect("source validation");
    let start_before_serve = runtime.start("missing", json!({}));
    let load_missing = runtime.load_execution(&execution).await;
    let list = runtime.list_executions(None, &[], 10).await;
    let waits = runtime.list_open_waits(&execution).await;
    let replay = runtime.replay_execution(&execution).await;
    let pending = runtime.pending_execution_status(&scope, &execution).await;
    let hold = runtime
        .hold_pending_gate(
            &scope,
            &execution,
            "gate".into(),
            "reason".into(),
            0,
            "hold".into(),
        )
        .await;
    let release = runtime
        .release_pending_gate(&scope, &execution, "gate".into(), 0, "release".into())
        .await;
    let resolve = runtime.resolve_awakeable(invalid_token, json!({})).await;
    let reject = runtime
        .reject_awakeable(
            invalid_token,
            ErrorEvent {
                code: ErrorCode::InvalidInput,
                phase: ErrorPhase::Validation,
                message: "rejected".into(),
                attempt: 0,
                behavior: None,
                next_attempt_at: None,
                details: Default::default(),
            },
        )
        .await;
    runtime
        .register(WorkflowSource::Document(document()))
        .expect("default workflow registration");
    let registered = runtime
        .register_dynamic_versioned(WorkflowSource::Document(document()), "2.0.0")
        .expect("dynamic registration");
    runtime.serve().expect("serve");
    let started = runtime.start(&registered, json!({}));
    let durable = runtime
        .start_durable(
            &registered,
            json!({"event": true}),
            json!({"context": true}),
        )
        .await
        .expect("durable start");
    let versioned = runtime
        .start_durable_versioned_with_options(
            &registered,
            Some("2.0.0"),
            json!({"event": true}),
            json!({"context": true}),
            StartOptions {
                metadata: ExecutionContext {
                    namespace: "local".into(),
                    environment: "local".into(),
                    ..ExecutionContext::default()
                },
                ..StartOptions::default()
            },
        )
        .await
        .expect("versioned durable start");
    let durable_execution = durable.execution.clone().expect("durable execution");
    let loaded = runtime
        .load_execution(&durable_execution)
        .await
        .expect("loaded execution")
        .expect("durable view");
    let versioned_execution = versioned.execution.clone().expect("versioned execution");
    let versioned_loaded = runtime
        .load_execution(&versioned_execution)
        .await
        .expect("loaded versioned execution")
        .expect("versioned view");
    let durable_list = runtime
        .list_executions(Some(&registered), &[], 10)
        .await
        .expect("durable execution list");
    let durable_waits = runtime
        .list_open_waits(&durable_execution)
        .await
        .expect("durable waits");
    let durable_replay = runtime
        .replay_execution(&durable_execution)
        .await
        .expect("durable replay");
    let pending_status = runtime
        .pending_execution_status(&scope, &versioned_execution)
        .await
        .expect("pending status");
    let held = runtime
        .hold_pending_gate(
            &scope,
            &versioned_execution,
            "facade-gate".into(),
            "maintenance".into(),
            versioned_loaded.revision as u64,
            "facade-hold".into(),
        )
        .await
        .expect("hold gate");
    let held_status = runtime
        .pending_execution_status(&scope, &versioned_execution)
        .await
        .expect("held status");
    let released = runtime
        .release_pending_gate(
            &scope,
            &versioned_execution,
            "facade-gate".into(),
            held.gate.revision,
            "facade-release".into(),
        )
        .await
        .expect("release gate");
    let duplicate = runtime.register(WorkflowSource::Document(document()));
    let shutdown = runtime.shutdown(Duration::from_secs(1)).await;

    // Assert
    assert!(health.is_empty());
    assert!(workflow_before_registration);
    assert!(source_report.is_empty());
    assert!(start_before_serve.is_err());
    assert!(load_missing.expect("missing load").is_none());
    assert!(list.expect("execution list").is_empty());
    assert!(waits.expect("open waits").is_empty());
    assert!(replay.expect("replay").is_empty());
    assert!(pending.is_err());
    assert!(hold.is_err());
    assert!(release.is_err());
    assert!(resolve.is_err());
    assert!(reject.is_err());
    assert_eq!(registered, "runtime-test");
    assert!(started.is_ok());
    assert_eq!(durable.workflow_id, registered);
    assert_eq!(versioned.workflow_id, registered);
    assert_eq!(loaded.execution, durable_execution);
    assert_eq!(versioned_loaded.execution, versioned_execution);
    assert!(durable_list.len() >= 2);
    assert!(durable_waits.is_empty());
    assert!(!durable_replay.is_empty());
    assert!(matches!(
        pending_status.admission,
        PendingAdmissionState::Pending
            | PendingAdmissionState::Running
            | PendingAdmissionState::Terminal
    ));
    assert_eq!(
        held_status.gate.as_ref().expect("held gate").revision,
        held.gate.revision
    );
    assert!(held_status.blocked_reason.is_some());
    assert_eq!(released.gate.state, PendingGateState::Released);
    assert!(duplicate.is_err());
    assert!(shutdown.is_ok());
}

#[tokio::test]
async fn host_status_reports_lifecycle_config_and_process_scope() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    let initial_config = runtime.runtime_config.status_view().await;

    // Act
    let built = runtime
        .read_handle()
        .host_status()
        .await
        .expect("built status");
    runtime.serve().expect("serve runtime");
    Settle::turns(1).await;
    let started = runtime
        .read_handle()
        .host_status()
        .await
        .expect("started status");
    let active_config = runtime.runtime_config.status_view().await;

    // Assert
    assert_eq!(built.lifecycle, host::HostLifecycleState::Built);
    assert!(!built.readiness.ready);
    assert_eq!(started.lifecycle, host::HostLifecycleState::Started);
    assert_eq!(started.admission, AdmissionStatus::Open);
    assert!(started.readiness.ready);
    assert!(!started.config.fingerprint.is_empty());
    assert_eq!(built.config.revision, initial_config.revision);
    assert_eq!(built.config.fingerprint, initial_config.fingerprint);
    assert_eq!(started.config.revision, active_config.revision);
    assert_eq!(started.config.fingerprint, active_config.fingerprint);
    assert!(
        started
            .process_scoped_keys
            .contains(&"workflowCompilerCapacity".to_owned())
    );
    assert!(started.registry.workflow_tags.len() <= HOST_STATUS_ENTRY_LIMIT);
    assert!(started.registry.usage_approximate);
    assert_eq!(started.worker.lifecycle, Some(WorkerLifecycle::Running));
    assert_eq!(
        started.worker.concurrency_effective,
        runtime
            .worker
            .as_ref()
            .map(|worker| worker.effective_concurrency())
    );
    assert!(!started.membership.configured);
    assert!(started.membership.state.is_none());
    assert!(started.membership.epoch.is_none());
    assert_eq!(
        started.packages.len(),
        runtime.host.package_manifests().len()
    );
    for (status, manifest) in started
        .packages
        .iter()
        .zip(runtime.host.package_manifests())
    {
        assert_eq!(status.package_id, manifest.package_id);
        assert_eq!(status.version, manifest.version);
        assert_eq!(status.state, PackageCompositionState::ComposedInProcess);
    }
}

#[tokio::test]
async fn host_status_reports_draining_as_not_ready_but_live() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime.serve().expect("serve runtime");
    runtime.host.quiesce().expect("quiesce host");

    // Act
    let status = runtime
        .read_handle()
        .host_status()
        .await
        .expect("draining status");

    // Assert
    assert_eq!(status.lifecycle, HostLifecycleState::Draining);
    assert!(!status.readiness.ready);
    assert!(
        status
            .readiness
            .reasons
            .iter()
            .any(|reason| reason == "lifecycle_draining")
    );
}

#[tokio::test]
async fn host_status_reports_admission_pause_and_maintenance_readiness() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime.serve().expect("serve runtime");
    runtime
        .worker
        .as_ref()
        .expect("worker")
        .pause_admission(AdmissionSelector::Host, "maintenance", None, None)
        .await
        .expect("pause admission");

    // Act
    let status = runtime
        .read_handle()
        .host_status()
        .await
        .expect("paused status");

    // Assert
    assert_eq!(status.admission, AdmissionStatus::Paused);
    assert!(!status.readiness.ready);
    assert!(
        status
            .readiness
            .reasons
            .iter()
            .any(|reason| reason == "admission_paused")
    );
    assert!(
        status
            .readiness
            .reasons
            .iter()
            .any(|reason| reason == "maintenance")
    );
}

#[tokio::test]
async fn admission_commands_require_current_engine_membership() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime.serve().expect("serve runtime");

    // Act
    let result = runtime
        .pause_admission(AdmissionSelector::Host, "maintenance", None, None)
        .await;
    runtime
        .shutdown(Duration::from_secs(1))
        .await
        .expect("shutdown runtime");

    // Assert
    assert!(matches!(
        result,
        Err(CoreError::AdapterNotConfigured { .. })
    ));
}

#[tokio::test]
async fn two_hosts_report_distinct_configuration_fingerprints() {
    // Arrange
    let first = FlektorRuntime::in_memory().expect("first runtime");
    let second = FlektorRuntime::in_memory().expect("second runtime");
    let changed = RuntimeConfigSnapshot::new(
        "updated",
        serde_json::from_value(json!({
            "worker": {"concurrency": 5}
        }))
        .expect("runtime config values"),
    );
    second
        .runtime_config
        .apply(changed)
        .await
        .expect("apply second host config");

    // Act
    let first_status = first
        .read_handle()
        .host_status()
        .await
        .expect("first host status");
    let second_status = second
        .read_handle()
        .host_status()
        .await
        .expect("second host status");

    // Assert
    assert_ne!(
        first_status.config.fingerprint,
        second_status.config.fingerprint
    );
}

#[tokio::test]
async fn runtime_control_api_propagates_missing_execution_errors_for_each_action() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .register_dynamic_versioned(WorkflowSource::Document(document()), "1.0.0")
        .expect("registration");
    runtime.serve().expect("serve");
    let execution = ExecutionRef::new("missing-control", "run-0").expect("execution");
    let scope = ControlScope {
        organization: "test-org".into(),
        namespace: "local".into(),
        environment: "local".into(),
    };
    let actions = vec![
        RemoteControlAction::Pause,
        RemoteControlAction::Resume,
        RemoteControlAction::Cancel,
        RemoteControlAction::Terminate,
        RemoteControlAction::RerunFrom {
            node: "start".into(),
        },
        RemoteControlAction::ResumeFromBreakpoint {
            node: "start".into(),
            mode: BreakpointResumeMode::Prefix,
        },
        RemoteControlAction::ResumeSaga,
        RemoteControlAction::WakeWait {
            node: "start".into(),
            payload: serde_json::Map::new(),
        },
        RemoteControlAction::CompleteHumanTask {
            task_id: "task".into(),
            input: serde_json::Map::new(),
            principal: None,
            form_fingerprint: None,
        },
        RemoteControlAction::RejectHumanTask {
            task_id: "task".into(),
            input: serde_json::Map::new(),
            reason: Some("rejected".into()),
            principal: None,
        },
        RemoteControlAction::CancelHumanTask {
            task_id: "task".into(),
            reason: "cancelled".into(),
        },
        RemoteControlAction::RestartFromPrefix {
            up_to_sequence: 0,
            target_definition: None,
            target_version: None,
            preview_token: None,
        },
        RemoteControlAction::RestartAsNew {
            derive: RestartAsNewSelector::default(),
            target_definition: None,
            target_version: None,
        },
        RemoteControlAction::ResetToPoint {
            up_to_sequence: 0,
            preview_token: PreviewToken {
                digest: "digest".into(),
                expires_at: chrono::Utc::now() + chrono::Duration::minutes(1),
            },
        },
        RemoteControlAction::Reschedule {
            item_id: "item".into(),
            expected_revision: 0,
            run_at: chrono::Utc::now(),
            reason: "reschedule".into(),
            actor: "operator".into(),
            idempotency_key: "reschedule".into(),
        },
        RemoteControlAction::Dequeue {
            item_id: "item".into(),
            expected_revision: 0,
            reason: "dequeue".into(),
            actor: "operator".into(),
            idempotency_key: "dequeue".into(),
        },
    ];

    // Act
    let results = FutureJoinAll(actions.into_iter().enumerate().map(|(index, action)| {
        runtime.control_execution(ExecutionControlRequest {
            scope: scope.clone(),
            execution: execution.clone(),
            command_id: format!("control-{index}"),
            expected_revision: 0,
            reason: "operator request".into(),
            action,
        })
    }))
    .await;
    let shutdown = runtime.shutdown(Duration::from_secs(1)).await;

    // Assert
    assert!(results.into_iter().all(|result| result.is_err()));
    assert!(shutdown.is_ok());
}

#[tokio::test]
async fn terminal_reads_return_the_full_view_only_for_a_terminal_execution() {
    // Arrange
    let mut runtime = FlektorRuntime::in_memory().expect("runtime");
    runtime
        .register_workflow(graph_registration_for("terminal-read"))
        .await
        .expect("register Graph workflow");
    runtime.serve().expect("serve");
    let execution = runtime
        .start_durable_with_options(
            "terminal-read",
            json!({}),
            json!({}),
            StartOptions::default(),
        )
        .await
        .expect("start Graph workflow")
        .execution
        .expect("execution");
    let terminal = TimeTimeout(Duration::from_secs(3), async {
        loop {
            if let Some(view) = runtime
                .load_execution(&execution)
                .await
                .expect("load execution")
                && view.status.is_terminal()
            {
                break view;
            }
            Settle::turns(1).await;
        }
    })
    .await
    .expect("terminal execution");
    let missing = ExecutionRef::new("terminal-read-missing", "run-0").expect("missing execution");
    let handle = runtime.read_handle();

    // Act
    let loaded = handle
        .load_terminal_execution_with_invocation(&execution, "terminal-read")
        .await
        .expect("terminal read");
    let absent = handle
        .load_terminal_execution_with_invocation(&missing, "terminal-read")
        .await
        .expect("missing read");

    // Assert
    let loaded = loaded.expect("terminal view");
    assert_eq!(loaded.execution, terminal.execution);
    assert_eq!(loaded.revision, terminal.revision);
    assert_eq!(loaded.status, terminal.status);
    assert!(absent.is_none());
}

fn declared_limits() -> workflow::LimitSet {
    workflow::LimitSet {
        trace_capture_bytes: 1_234,
        ..workflow::LimitSet::default().with_mode(workflow::LimitMode::Enforce)
    }
}

async fn installed_trace_budget(mut runtime: FlektorRuntime) -> Option<usize> {
    runtime
        .register(WorkflowSource::Document(document()))
        .expect("workflow");
    runtime.serve().expect("serve");
    let execution = runtime
        .start_durable("runtime-test", json!({}), json!({}))
        .await
        .expect("start")
        .execution
        .expect("execution");
    runtime
        .load_execution(&execution)
        .await
        .expect("load")
        .expect("exists")
        .metadata
        .trace_capture_budget_bytes
}

#[tokio::test]
async fn a_runtime_executes_with_the_limits_declared_on_its_host() {
    // Arrange
    let host = HostBuilder::in_memory()
        .builtins_all()
        .limits(declared_limits())
        .build()
        .expect("host");

    // Act
    let installed = installed_trace_budget(FlektorRuntime::from_host(host).expect("runtime")).await;

    // Assert
    assert_eq!(installed, Some(1_234));
}

#[tokio::test]
async fn explicit_engine_limits_replace_the_limits_declared_on_the_host() {
    // Arrange
    let host = HostBuilder::in_memory()
        .builtins_all()
        .limits(declared_limits())
        .build()
        .expect("host");
    let mut engine = EngineRuntimeConfig::host_default();
    engine.limits.trace_capture_bytes = 4_321;

    // Act
    let runtime = FlektorRuntime::from_host_with_runtime_config(host, engine).expect("runtime");
    let installed = installed_trace_budget(runtime).await;

    // Assert
    assert_eq!(installed, Some(4_321));
}

#[test]
fn a_runtime_created_from_configuration_adopts_its_host_limits() {
    // Arrange
    let mut config = RuntimeConfig::test();
    config.host.limits = Some(declared_limits());

    // Act
    let runtime = FlektorRuntime::create(config).expect("runtime");

    // Assert
    let installed = runtime.runtime_config().try_config().expect("config");
    assert_eq!(installed.limits, declared_limits());
}

#[test]
fn a_runtime_rejects_contradictory_host_limits() {
    // Arrange
    let limits = workflow::LimitSet {
        event_bytes: 1,
        ..declared_limits()
    };
    let host = HostBuilder::in_memory()
        .limits(limits)
        .build()
        .expect("host");

    // Act
    let result = FlektorRuntime::from_host(host);

    // Assert
    assert!(result.is_err());
}

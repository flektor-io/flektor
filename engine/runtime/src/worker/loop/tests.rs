use futures::future::join_all as FutureJoinAll;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{TimeZone, Utc};
use serde_json::Value;
use tokio::sync::{Notify, mpsc};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::application::operators::BuiltinOperators;
use crate::application::plan::Options as PlannerOptions;
use crate::config::{CasRetryPolicyConfig, EngineRuntimeConfig};
use crate::contracts::ports::{
    AuthorizationDecision, AuthorizationDenyReason, AuthorizationMode, AuthorizationPermission,
    AuthorizationPort, AuthorizationRequest, JobConsumer, JobDelivery, JobQueue, NodeClaimRequest,
    PlacementPort, QueueControlAction, QueueControlRequest, Registry, ResourceLifecycle,
    RuntimePorts,
};
use crate::contracts::ports::{ExecutionClaimsAndGatesStore, ExecutionJournalStore};
use crate::contracts::telemetry::{MetricsOnExceed, OpenValues};
use crate::control::BreakpointResumeMode;
use crate::domain::context::{
    DefinitionHash, ExecutionContext, ExecutionRef, InvocationId, NodeContext, Principal,
    PrincipalKind, ProductScope, SelectorFingerprint, TransitionId, WorkerDescriptor,
    WorkerSelector,
};
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase, FlektorError};
use crate::domain::node::Operation;
use crate::domain::node::{NodeDefinition, WakeReason};
use crate::domain::runtime::AdmissionSelector;
use crate::domain::state::{
    HumanTaskCompletion, Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION,
};
use crate::domain::utils::{JsonMap, Version};
use crate::domain::workflow::{
    DefinitionArtifact, DefinitionProvenance, NodeStatus, Workflow, WorkflowDocument,
    WorkflowProgram, WorkflowRegistration, WorkflowStatus,
};
use crate::engine::StartOptions as EngineStartOptions;
use crate::engine::{CasRetryPolicy, cas_retry_policy};
use crate::kernel::StartOptions as KernelStartOptions;
use crate::local::settle::Settle;
use crate::local::volatile::{VolatileClock, VolatileExecutionStore, VolatileJobQueue};
use crate::policy::admission::ResourceRequest;
use crate::restart::{JournalSequence, PreviewToken, RestartAsNewSelector, RestartRequest};
use crate::runtime_config::RUNTIME_CONFIG_APPLY_TEST_LOCK;
use crate::worker::r#loop::{
    Options, Orchestrator, PlacementEnforcement, PlacementGate, SHUTDOWN_GRACE, ShutdownOutcome,
    WorkerHandle, WorkerLifecycle, process_delivery,
};
use flektor_contracts::domain::deployment::{DeploymentId, RolloutDecision};

#[path = "tests/concurrency.rs"]
mod concurrency;
#[path = "tests/slot_release.rs"]
mod slot_release;

struct TestAuthorizer {
    decision: Result<AuthorizationDecision, FlektorError>,
}

struct DeniedScopeAuthorizer {
    allowed_scope: ProductScope,
    requests: Arc<Mutex<Vec<AuthorizationRequest>>>,
}

#[derive(Clone, Copy)]
enum AuthorizedWorkerOperation {
    Start,
    StartWithContext,
    StartWithOptions,
    StartWithKernelOptions,
    StartWithKernelOptionsReceipt,
    StartRegisteredWithKernelOptions,
    StartRegisteredWithKernelOptionsReceipt,
    StartWithTriggerOptions,
    StartWithSourceDeliveryId,
    FlushDebouncedTriggerWithOptions,
    Cancel,
    Terminate,
    Pause,
    Resume,
    Rerun,
    ResumeFromBreakpoint,
    PreviewRestart,
    RestartFromPrefix,
    RestartAsNew,
    ResetToPoint,
    WakeWait,
    CompleteHumanTask,
    RejectHumanTask,
    CancelHumanTask,
    ListHumanTasks,
    ResumeSaga,
    ControlQueueItem,
    Load,
    LoadStatus,
    PreviewKeylessStartExecutionId,
    PreviewRegisteredKeylessStartExecutionId,
    LoadForRepin,
    RepinExecution,
}

#[derive(Clone, Copy)]
struct AuthorizedWorkerOperationFixture<'a> {
    orchestrator: &'a Orchestrator,
    context: &'a NodeContext,
    document: &'a WorkflowDocument,
    registration: &'a WorkflowRegistration,
    execution: &'a ExecutionRef,
    engine_options: &'a EngineStartOptions,
    kernel_options: &'a KernelStartOptions,
}

impl AuthorizedWorkerOperation {
    const ALL: [Self; 33] = [
        Self::Start,
        Self::StartWithContext,
        Self::StartWithOptions,
        Self::StartWithKernelOptions,
        Self::StartWithKernelOptionsReceipt,
        Self::StartRegisteredWithKernelOptions,
        Self::StartRegisteredWithKernelOptionsReceipt,
        Self::StartWithTriggerOptions,
        Self::StartWithSourceDeliveryId,
        Self::FlushDebouncedTriggerWithOptions,
        Self::Cancel,
        Self::Terminate,
        Self::Pause,
        Self::Resume,
        Self::Rerun,
        Self::ResumeFromBreakpoint,
        Self::PreviewRestart,
        Self::RestartFromPrefix,
        Self::RestartAsNew,
        Self::ResetToPoint,
        Self::WakeWait,
        Self::CompleteHumanTask,
        Self::RejectHumanTask,
        Self::CancelHumanTask,
        Self::ListHumanTasks,
        Self::ResumeSaga,
        Self::ControlQueueItem,
        Self::Load,
        Self::LoadStatus,
        Self::PreviewKeylessStartExecutionId,
        Self::PreviewRegisteredKeylessStartExecutionId,
        Self::LoadForRepin,
        Self::RepinExecution,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::StartWithContext => "start_with_context",
            Self::StartWithOptions => "start_with_options",
            Self::StartWithKernelOptions => "start_with_kernel_options",
            Self::StartWithKernelOptionsReceipt => "start_with_kernel_options_receipt",
            Self::StartRegisteredWithKernelOptions => "start_registered_with_kernel_options",
            Self::StartRegisteredWithKernelOptionsReceipt => {
                "start_registered_with_kernel_options_receipt"
            }
            Self::StartWithTriggerOptions => "start_with_trigger_options",
            Self::StartWithSourceDeliveryId => "start_with_source_delivery_id",
            Self::FlushDebouncedTriggerWithOptions => "flush_debounced_trigger_with_options",
            Self::Cancel => "cancel",
            Self::Terminate => "terminate",
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::Rerun => "rerun",
            Self::ResumeFromBreakpoint => "resume_from_breakpoint",
            Self::PreviewRestart => "preview_restart",
            Self::RestartFromPrefix => "restart_from_prefix",
            Self::RestartAsNew => "restart_as_new",
            Self::ResetToPoint => "reset_to_point",
            Self::WakeWait => "wake_wait",
            Self::CompleteHumanTask => "complete_human_task",
            Self::RejectHumanTask => "reject_human_task",
            Self::CancelHumanTask => "cancel_human_task",
            Self::ListHumanTasks => "list_human_tasks",
            Self::ResumeSaga => "resume_saga",
            Self::ControlQueueItem => "control_queue_item",
            Self::Load => "load",
            Self::LoadStatus => "load_status",
            Self::PreviewKeylessStartExecutionId => "preview_keyless_start_execution_id",
            Self::PreviewRegisteredKeylessStartExecutionId => {
                "preview_registered_keyless_start_execution_id"
            }
            Self::LoadForRepin => "load_for_repin",
            Self::RepinExecution => "repin_execution",
        }
    }

    async fn run(self, fixture: &AuthorizedWorkerOperationFixture<'_>) -> Result<(), CoreError> {
        let AuthorizedWorkerOperationFixture {
            orchestrator,
            context,
            document,
            registration,
            execution,
            engine_options,
            kernel_options,
        } = *fixture;
        match self {
            Self::Start => orchestrator
                .start(context, document.clone(), JsonMap::new())
                .await
                .map(|_| ()),
            Self::StartWithContext => orchestrator
                .start_with_context(context, document.clone(), JsonMap::new(), JsonMap::new())
                .await
                .map(|_| ()),
            Self::StartWithOptions => orchestrator
                .start_with_options(
                    context,
                    document.clone(),
                    JsonMap::new(),
                    JsonMap::new(),
                    engine_options.clone(),
                )
                .await
                .map(|_| ()),
            Self::StartWithKernelOptions => orchestrator
                .start_with_kernel_options(
                    context,
                    document.clone(),
                    JsonMap::new(),
                    JsonMap::new(),
                    kernel_options.clone(),
                )
                .await
                .map(|_| ()),
            Self::StartWithKernelOptionsReceipt => orchestrator
                .start_with_kernel_options_receipt(
                    context,
                    document.clone(),
                    JsonMap::new(),
                    JsonMap::new(),
                    kernel_options.clone(),
                )
                .await
                .map(|_| ()),
            Self::StartRegisteredWithKernelOptions => orchestrator
                .start_registered_with_kernel_options(
                    context,
                    registration.clone(),
                    JsonMap::new(),
                    JsonMap::new(),
                    kernel_options.clone(),
                )
                .await
                .map(|_| ()),
            Self::StartRegisteredWithKernelOptionsReceipt => orchestrator
                .start_registered_with_kernel_options_receipt(
                    context,
                    registration.clone(),
                    JsonMap::new(),
                    JsonMap::new(),
                    kernel_options.clone(),
                )
                .await
                .map(|_| ()),
            Self::StartWithTriggerOptions => orchestrator
                .start_with_trigger_options(
                    context,
                    document.clone(),
                    "trigger-1",
                    Value::Null,
                    JsonMap::new(),
                    kernel_options.clone(),
                )
                .await
                .map(|_| ()),
            Self::StartWithSourceDeliveryId => orchestrator
                .start_with_source_delivery_id(
                    context,
                    document.clone(),
                    "trigger-1",
                    Value::Null,
                    JsonMap::new(),
                    "delivery-1",
                    kernel_options.clone(),
                )
                .await
                .map(|_| ()),
            Self::FlushDebouncedTriggerWithOptions => orchestrator
                .flush_debounced_trigger_with_options(
                    context,
                    document.clone(),
                    "trigger-1",
                    "token-1",
                    JsonMap::new(),
                    kernel_options.clone(),
                )
                .await
                .map(|_| ()),
            Self::Cancel => orchestrator
                .cancel(context, execution, "reason")
                .await
                .map(|_| ()),
            Self::Terminate => orchestrator
                .terminate(context, execution, "reason")
                .await
                .map(|_| ()),
            Self::Pause => orchestrator
                .pause(context, execution, "reason")
                .await
                .map(|_| ()),
            Self::Resume => orchestrator.resume(context, execution).await.map(|_| ()),
            Self::Rerun => orchestrator
                .rerun(context, execution, "node-1")
                .await
                .map(|_| ()),
            Self::ResumeFromBreakpoint => orchestrator
                .resume_from_breakpoint(
                    context,
                    execution,
                    "node-1",
                    BreakpointResumeMode::Node,
                    "reason",
                )
                .await
                .map(|_| ()),
            Self::PreviewRestart => orchestrator
                .preview_restart(context, execution, 0, None, None, None)
                .await
                .map(|_| ()),
            Self::RestartFromPrefix => orchestrator
                .restart_from_prefix(
                    context,
                    execution,
                    RestartRequest {
                        up_to_sequence: JournalSequence(0),
                        target_definition: None,
                        target_version: None,
                        preview_token: None,
                        profile_override: None,
                        reason: "reason".into(),
                    },
                )
                .await
                .map(|_| ()),
            Self::RestartAsNew => orchestrator
                .restart_as_new(
                    context,
                    execution,
                    RestartAsNewSelector::default(),
                    None,
                    None,
                    "reason",
                )
                .await
                .map(|_| ()),
            Self::ResetToPoint => orchestrator
                .reset_to_point(
                    context,
                    execution,
                    0,
                    PreviewToken {
                        digest: "digest".into(),
                        expires_at: Utc.timestamp_opt(0, 0).single().expect("timestamp"),
                    },
                    "reason",
                )
                .await
                .map(|_| ()),
            Self::WakeWait => orchestrator
                .wake_wait(
                    context,
                    execution,
                    "node-1",
                    WakeReason::Timer,
                    JsonMap::new(),
                )
                .await
                .map(|_| ()),
            Self::CompleteHumanTask => orchestrator
                .complete_human_task(context, execution, "task-1", HumanTaskCompletion::default())
                .await
                .map(|_| ()),
            Self::RejectHumanTask => orchestrator
                .reject_human_task(context, execution, "task-1", HumanTaskCompletion::default())
                .await
                .map(|_| ()),
            Self::CancelHumanTask => orchestrator
                .cancel_human_task(context, execution, "task-1", "reason")
                .await
                .map(|_| ()),
            Self::ListHumanTasks => orchestrator
                .list_human_tasks(context, execution)
                .await
                .map(|_| ()),
            Self::ResumeSaga => orchestrator
                .resume_saga(context, execution)
                .await
                .map(|_| ()),
            Self::ControlQueueItem => orchestrator
                .control_queue_item(
                    context,
                    QueueControlRequest {
                        item_id: "item-1".into(),
                        expected_revision: 0,
                        reason: "reason".into(),
                        actor: "user-1".into(),
                        idempotency_key: "key-1".into(),
                        action: QueueControlAction::Dequeue,
                    },
                )
                .await
                .map(|_| ()),
            Self::Load => orchestrator.load(context, execution).await.map(|_| ()),
            Self::LoadStatus => orchestrator
                .load_status(context, execution)
                .await
                .map(|_| ()),
            Self::PreviewKeylessStartExecutionId => orchestrator
                .preview_keyless_start_execution_id(
                    document.clone(),
                    JsonMap::new(),
                    JsonMap::new(),
                    kernel_options.clone(),
                )
                .await
                .map(|_| ()),
            Self::PreviewRegisteredKeylessStartExecutionId => orchestrator
                .preview_registered_keyless_start_execution_id(
                    registration.clone(),
                    JsonMap::new(),
                    JsonMap::new(),
                    kernel_options.clone(),
                )
                .await
                .map(|_| ()),
            Self::LoadForRepin => orchestrator
                .load_for_repin(context, execution)
                .await
                .map(|_| ()),
            Self::RepinExecution => orchestrator
                .repin_execution(context, execution, 0)
                .await
                .map(|_| ()),
        }
    }
}

struct FailingConsumer;

#[async_trait::async_trait]
impl JobConsumer for FailingConsumer {
    async fn receive_batch(
        &self,
        _context: &NodeContext,
        _limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        Err(CoreError::Queue {
            reason: "consumer failed".into(),
        })
    }
}

#[async_trait::async_trait]
impl AuthorizationPort for TestAuthorizer {
    async fn authorize(
        &self,
        _request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        self.decision.clone()
    }
}

#[async_trait::async_trait]
impl AuthorizationPort for DeniedScopeAuthorizer {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        self.requests
            .lock()
            .expect("authorization requests lock")
            .push(request.clone());
        let reason = if request.scope == self.allowed_scope {
            return Ok(AuthorizationDecision::Allow {
                decision_id: "allowed-scope".into(),
                policy_revision: "policy-1".into(),
                granting_permission: request.permission,
            });
        } else {
            AuthorizationDenyReason::ScopeNotFound
        };
        Ok(AuthorizationDecision::Deny {
            decision_id: "cross-scope-denied".into(),
            reason,
        })
    }
}

fn protected_context() -> ExecutionContext {
    ExecutionContext {
        invocation_id: "correlation-1".into(),
        principal: Principal {
            subject: "user-1".into(),
            kind: PrincipalKind::User,
            on_behalf_of: None,
        },
        scope: ProductScope::new("org-1", "project-1", "prod").expect("scope"),
        ..ExecutionContext::default()
    }
}

fn due_context(queue: &VolatileJobQueue) -> NodeContext {
    let mut context = NodeContext::new();
    if let Some(due_at) = queue.next_due_at() {
        context.clock = Arc::new(VolatileClock::at(due_at));
    }
    context
}

fn options() -> Options {
    let queue = VolatileJobQueue::new(16);
    Options {
        queue: queue.clone(),
        consumer: queue.clone(),
        store: VolatileExecutionStore::new(Some(queue)),
        cache: None,
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        on_terminal: None,
        concurrency: 4,
        max_in_flight_activations: None,
        claim_lease: Duration::from_secs(30),
        owner_id: "worker-1".into(),
        delivery_retry_delay: Duration::from_millis(50),
        shutdown_grace: Duration::from_millis(100),
        idle_receive_wait: Duration::from_millis(10),
        receive_batch_size: 1,
        event_dispatch_limit: 64,
        outbox_sweep_interval: Duration::from_millis(500),
        authorization: AuthorizationMode::disabled(),
        placement: None,
        worker_descriptor: None,
        placement_enforcement: PlacementEnforcement::Off,
        planner: PlannerOptions::default(),
    }
}

fn mapping_document(id: &str) -> WorkflowDocument {
    WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: id.into(),
            entry: vec!["mapping".into()],
            event_schema: Some(
                serde_json::json!({"type": "object"})
                    .as_object()
                    .cloned()
                    .unwrap(),
            ),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    )
}

#[tokio::test]
async fn protected_host_authorizes_before_exposing_engine_operations() {
    let mut options = options();
    options.authorization = AuthorizationMode::protected(Some(Arc::new(TestAuthorizer {
        decision: Ok(AuthorizationDecision::Allow {
            decision_id: "decision-1".into(),
            policy_revision: "policy-1".into(),
            granting_permission: AuthorizationPermission::WorkflowRead,
        }),
    })))
    .expect("protected adapter");
    let orchestrator = Orchestrator::new(options).expect("orchestrator");
    orchestrator
        .authorize(
            &protected_context(),
            AuthorizationPermission::WorkflowRead,
            "execution",
            "execution-1",
        )
        .await
        .expect("allow reaches host facade");
}

#[tokio::test]
async fn workflow_start_authorization_uses_the_workflow_id_before_execution_exists() {
    // Arrange
    let scope = ProductScope::new("org-1", "project-1", "prod").expect("scope");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let authorizer = Arc::new(DeniedScopeAuthorizer {
        allowed_scope: scope.clone(),
        requests: Arc::clone(&requests),
    });
    let mut orchestrator_options = options();
    orchestrator_options.authorization =
        AuthorizationMode::protected(Some(authorizer)).expect("protected adapter");
    let orchestrator = Orchestrator::new(orchestrator_options).expect("orchestrator");
    let mut context = protected_context();
    context.invocation_id.clear();
    context.execution.execution_id = ExecutionContext::default().execution.execution_id;

    // Act
    let result = orchestrator
        .authorize(
            &context,
            AuthorizationPermission::WorkflowStart,
            "workflow",
            "orders",
        )
        .await;

    // Assert
    assert!(result.is_ok());
    assert_eq!(
        requests.lock().expect("authorization requests lock")[0].correlation_id,
        "orders"
    );
}

#[tokio::test]
async fn every_authorized_worker_operation_denies_cross_scope_access() {
    // Arrange
    let allowed_scope = ProductScope::new("org-allowed", "project", "prod").expect("scope");
    let requested_scope = ProductScope::new("org-denied", "project", "prod").expect("scope");
    let requests = Arc::new(Mutex::new(Vec::with_capacity(
        AuthorizedWorkerOperation::ALL.len(),
    )));
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let mut orchestrator_options = options();
    orchestrator_options.queue = queue.clone();
    orchestrator_options.consumer = queue.clone();
    orchestrator_options.store = store.clone();
    orchestrator_options.authorization =
        AuthorizationMode::protected(Some(Arc::new(DeniedScopeAuthorizer {
            allowed_scope,
            requests: Arc::clone(&requests),
        })))
        .expect("protected adapter");
    let orchestrator = Orchestrator::new(orchestrator_options).expect("orchestrator");
    let mut execution_context = protected_context();
    execution_context.scope = requested_scope.clone();
    let mut context = NodeContext::new();
    context.execution = execution_context.clone();
    let document = mapping_document("workflow-1");
    let registration = WorkflowRegistration {
        scope: requested_scope.clone(),
        definition_id: document.workflow.id.clone(),
        version: Version::init(),
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: Default::default(),
        program: WorkflowProgram::Graph {
            document: document.clone(),
        },
        invocation_triggers: Vec::new(),
        migration_map: None,
    };
    let execution = ExecutionRef::new("execution-1", "run-1").expect("execution reference");
    let engine_options = EngineStartOptions {
        metadata: execution_context.clone(),
        ..EngineStartOptions::default()
    };
    let kernel_options = KernelStartOptions {
        metadata: execution_context,
        ..KernelStartOptions::default()
    };
    let fixture = AuthorizedWorkerOperationFixture {
        orchestrator: &orchestrator,
        context: &context,
        document: &document,
        registration: &registration,
        execution: &execution,
        engine_options: &engine_options,
        kernel_options: &kernel_options,
    };

    // Act
    let mut errors = Vec::with_capacity(AuthorizedWorkerOperation::ALL.len());
    for operation in AuthorizedWorkerOperation::ALL {
        errors.push((
            operation.name(),
            operation
                .run(&fixture)
                .await
                .expect_err("cross-scope access must be denied"),
        ));
    }
    let requests = requests.lock().expect("authorization requests lock");

    // Assert
    assert_eq!(errors.len(), AuthorizedWorkerOperation::ALL.len());
    assert!(
        errors
            .iter()
            .all(|(_, error)| matches!(error, CoreError::ScopeNotFound))
    );
    assert_eq!(requests.len(), AuthorizedWorkerOperation::ALL.len());
    assert!(
        requests
            .iter()
            .all(|request| request.scope == requested_scope)
    );
    assert_eq!(store.successful_commits(), 0);
    assert_eq!(store.load_calls(), 0);
    assert!(queue.is_empty());
}

#[test]
fn authorized_worker_operation_inventory_matches_the_case_table() {
    // Arrange
    let sources = [
        include_str!("start.rs"),
        include_str!("control.rs"),
        include_str!("../loop.rs"),
    ];
    let authorization_call_count = sources
        .iter()
        .map(|source| source.matches("self.authorize(").count())
        .sum::<usize>();

    // Act
    let operation_methods_are_present = AuthorizedWorkerOperation::ALL.iter().all(|operation| {
        let signature = format!("pub async fn {}(", operation.name());
        sources.iter().any(|source| source.contains(&signature))
    });

    // Assert
    assert_eq!(
        authorization_call_count,
        AuthorizedWorkerOperation::ALL.len()
    );
    assert!(operation_methods_are_present);
}

#[tokio::test]
async fn protected_host_fails_closed_for_deny_and_provider_failure() {
    let deny = AuthorizationMode::protected(Some(Arc::new(TestAuthorizer {
        decision: Ok(AuthorizationDecision::Deny {
            decision_id: "decision-deny".into(),
            reason: AuthorizationDenyReason::PermissionDenied,
        }),
    })))
    .expect("protected adapter");
    let mut denied_options = options();
    denied_options.authorization = deny;
    let denied = Orchestrator::new(denied_options).expect("orchestrator");
    assert!(
        denied
            .authorize(
                &protected_context(),
                AuthorizationPermission::WorkflowRead,
                "execution",
                "execution-1",
            )
            .await
            .is_err()
    );

    let unavailable = AuthorizationMode::protected(Some(Arc::new(TestAuthorizer {
        decision: Err(FlektorError::new(
            ErrorCode::AdapterFailed,
            ErrorPhase::Dispatch,
            "provider unavailable",
        )),
    })))
    .expect("protected adapter");
    let mut unavailable_options = options();
    unavailable_options.authorization = unavailable;
    let unavailable = Orchestrator::new(unavailable_options).expect("orchestrator");
    assert!(
        unavailable
            .authorize(
                &protected_context(),
                AuthorizationPermission::WorkflowRead,
                "execution",
                "execution-1",
            )
            .await
            .is_err()
    );
}

#[test]
fn concurrency_is_never_zero() {
    let orchestrator = Orchestrator::new(Options {
        concurrency: 0,
        ..options()
    })
    .expect("orchestrator");
    assert_eq!(orchestrator.effective_concurrency(), 1);

    let orchestrator = Orchestrator::new(options()).expect("orchestrator");
    assert_eq!(orchestrator.effective_concurrency(), 4);
}

#[test]
fn worker_loop_tunables_keep_the_runtime_defaults() {
    // Arrange
    let orchestrator = Orchestrator::new(options()).expect("orchestrator");

    // Act
    let tunables = (
        orchestrator.idle_receive_wait,
        orchestrator.receive_batch_size,
        orchestrator.event_dispatch_limit,
        orchestrator.outbox_sweep_interval,
    );

    // Assert
    assert_eq!(
        tunables,
        (Duration::from_millis(10), 1, 64, Duration::from_millis(500),)
    );
}

#[test]
fn a_zero_delivery_retry_delay_falls_back_to_a_default() {
    let orchestrator = Orchestrator::new(Options {
        delivery_retry_delay: Duration::ZERO,
        ..options()
    })
    .expect("orchestrator");
    assert_eq!(
        orchestrator.delivery_retry_delay,
        Duration::from_millis(200)
    );

    let orchestrator = Orchestrator::new(options()).expect("orchestrator");
    assert_eq!(orchestrator.delivery_retry_delay, Duration::from_millis(50));
}

#[test]
fn a_zero_shutdown_grace_falls_back_to_the_historic_default() {
    let orchestrator = Orchestrator::new(Options {
        shutdown_grace: Duration::ZERO,
        ..options()
    })
    .expect("orchestrator");
    assert_eq!(orchestrator.shutdown_grace, SHUTDOWN_GRACE);

    let orchestrator = Orchestrator::new(Options {
        shutdown_grace: Duration::from_secs(90),
        ..options()
    })
    .expect("orchestrator");
    assert_eq!(orchestrator.shutdown_grace, Duration::from_secs(90));
}

#[test]
fn runtime_config_updates_worker_limits_and_descriptor() {
    // Arrange
    let _guard = RUNTIME_CONFIG_APPLY_TEST_LOCK.blocking_lock();
    let mut options = options();
    let mut config = EngineRuntimeConfig::default();
    config.observability.sink_timeout_ms = 250;
    config.worker.idle_receive_wait_ms = 25;
    config.worker.max_in_flight_activations = Some(9);
    config.worker.receive_batch_size = 3;
    config.worker.event_dispatch_limit = 12;
    config.worker.outbox_sweep_interval_ms = 750;

    // Act
    options
        .apply_runtime_config(&config)
        .expect("runtime config");

    // Assert
    assert_eq!(options.concurrency, config.worker.concurrency);
    assert_eq!(options.claim_lease, config.worker.claim_lease());
    assert_eq!(options.owner_id, config.worker.owner_id);
    assert_eq!(options.idle_receive_wait, Duration::from_millis(25));
    assert_eq!(options.max_in_flight_activations, Some(9));
    assert_eq!(options.receive_batch_size, 3);
    assert_eq!(options.event_dispatch_limit, 12);
    assert_eq!(options.outbox_sweep_interval, Duration::from_millis(750));
    assert_eq!(
        options.ports.telemetry_sink_timeout,
        Duration::from_millis(250)
    );
    assert!(options.worker_descriptor.is_some());
}

#[test]
fn runtime_config_reload_rotates_sampling_cache_generation() {
    // Arrange
    let _guard = RUNTIME_CONFIG_APPLY_TEST_LOCK.blocking_lock();
    let orchestrator = Orchestrator::new(options()).expect("orchestrator");
    let mut config = EngineRuntimeConfig::default();
    config.telemetry.spans.enabled = true;

    // Act
    orchestrator
        .apply_runtime_config(&config)
        .expect("first runtime config");
    orchestrator
        .apply_runtime_config(&config)
        .expect("second runtime config");

    // Assert
    assert_eq!(orchestrator.engine.telemetry_config_generation(), 2);
}

#[test]
fn runtime_config_reload_changes_max_in_flight_activations() {
    // Arrange
    let _guard = RUNTIME_CONFIG_APPLY_TEST_LOCK.blocking_lock();
    let orchestrator = Orchestrator::new(options()).expect("orchestrator");
    let initial = orchestrator.effective_max_in_flight_activations();
    let mut configured = EngineRuntimeConfig::default();
    configured.worker.concurrency = 2;
    configured.worker.max_in_flight_activations = Some(5);
    let mut derived = EngineRuntimeConfig::default();
    derived.worker.concurrency = 3;

    // Act
    orchestrator
        .apply_runtime_config(&configured)
        .expect("configured bound applies");
    let after_configured = orchestrator.effective_max_in_flight_activations();
    orchestrator
        .apply_runtime_config(&derived)
        .expect("derived bound applies");
    let after_derived = orchestrator.effective_max_in_flight_activations();

    // Assert
    assert_eq!(initial, 32);
    assert_eq!(after_configured, 5);
    assert_eq!(after_derived, 24);
    assert_eq!(orchestrator.effective_concurrency(), 3);
}

#[test]
fn runtime_config_reload_changes_process_scoped_settings_for_every_host() {
    // Arrange
    let _guard = RUNTIME_CONFIG_APPLY_TEST_LOCK.blocking_lock();
    let orchestrator = Orchestrator::new(options()).expect("first orchestrator");
    let observer = Orchestrator::new(options()).expect("second orchestrator");
    let previous_policy = cas_retry_policy();
    let config = EngineRuntimeConfig {
        workflow_compiler_capacity: 37,
        validated_document_capacity: 41,
        redaction_plan_capacity: 43,
        cas_retry_policy: CasRetryPolicyConfig {
            max_attempts: 2,
            base_delay_ms: 3,
            max_delay_ms: 7,
        },
        ..EngineRuntimeConfig::default()
    };

    // Act
    orchestrator
        .apply_runtime_config(&config)
        .expect("runtime config");
    let applied_policy = cas_retry_policy();
    let restore = EngineRuntimeConfig {
        cas_retry_policy: CasRetryPolicyConfig {
            max_attempts: previous_policy.max_attempts,
            base_delay_ms: previous_policy.base_delay.as_millis() as u64,
            max_delay_ms: previous_policy.max_delay.as_millis() as u64,
        },
        ..EngineRuntimeConfig::default()
    };
    observer
        .apply_runtime_config(&restore)
        .expect("second host restores the process-scoped policy");

    // Assert
    assert_eq!(
        applied_policy,
        CasRetryPolicy {
            max_attempts: 2,
            base_delay: Duration::from_millis(3),
            max_delay: Duration::from_millis(7),
        }
    );
    assert_eq!(cas_retry_policy(), previous_policy);
}

#[test]
fn the_orchestrator_builds_its_own_engine_from_the_same_ports() {
    let orchestrator = Orchestrator::new(options()).expect("orchestrator");
    assert!(Arc::strong_count(&orchestrator.engine) >= 1);
    assert!(orchestrator.on_terminal.is_none());
}

#[test]
fn worker_handle_exposes_runtime_state_and_quiesce_is_idempotent() {
    // Arrange
    let orchestrator = Orchestrator::new(options()).expect("orchestrator");
    let handle = orchestrator.handle();

    // Act
    let initial_failures = orchestrator.delivery_failures();
    let initial_recovered = orchestrator.outbox_recovered();
    let initial_ready = handle.ready();
    handle.quiesce();
    handle.quiesce();

    // Assert
    assert_eq!(initial_failures, 0);
    assert_eq!(initial_recovered, 0);
    assert!(!initial_ready);
    assert_eq!(handle.lifecycle(), WorkerLifecycle::Draining);
    assert!(handle.admission.is_cancelled());
}

#[tokio::test]
async fn drain_wakes_from_in_flight_notification() {
    // Arrange
    let in_flight = Arc::new(AtomicUsize::new(1));
    let drain_notify = Arc::new(Notify::new());
    let handle = WorkerHandle {
        admission: CancellationToken::new(),
        work: CancellationToken::new(),
        in_flight: in_flight.clone(),
        drain_notify: drain_notify.clone(),
        resources: Arc::new(Vec::new()),
        resources_quiesced: Arc::new(AtomicBool::new(false)),
        resources_shutdown: Arc::new(AtomicBool::new(false)),
        lifecycle: Arc::new(AtomicUsize::new(WorkerLifecycle::Starting as usize)),
    };

    // Act
    let task = tokio::spawn(async move {
        Settle::turns(1).await;
        in_flight.fetch_sub(1, Ordering::Release);
        drain_notify.notify_one();
    });

    // Assert
    assert!(handle.drain(Duration::from_secs(1)).await);
    task.await.expect("notification task");
    assert_eq!(handle.in_flight(), 0);
}

#[tokio::test]
async fn worker_handle_quiesce_cancel_and_shutdown_update_lifecycle_tokens() {
    // Arrange
    let handle = WorkerHandle {
        admission: CancellationToken::new(),
        work: CancellationToken::new(),
        in_flight: Arc::new(AtomicUsize::new(0)),
        drain_notify: Arc::new(Notify::new()),
        resources: Arc::new(Vec::new()),
        resources_quiesced: Arc::new(AtomicBool::new(false)),
        resources_shutdown: Arc::new(AtomicBool::new(false)),
        lifecycle: Arc::new(AtomicUsize::new(WorkerLifecycle::Running as usize)),
    };

    // Act
    handle.quiesce();
    handle.cancel();
    handle
        .shutdown(Duration::from_millis(10))
        .await
        .expect("shutdown");

    // Assert
    assert_eq!(handle.lifecycle(), WorkerLifecycle::Stopped);
    assert!(!handle.ready());
    assert!(handle.admission.is_cancelled());
    assert!(handle.work.is_cancelled());
    assert!(handle.resources_quiesced.load(Ordering::Acquire));
    assert!(handle.resources_shutdown.load(Ordering::Acquire));
}

#[tokio::test]
async fn authorization_denials_map_to_their_specific_core_errors() {
    // Arrange
    let reasons = [
        AuthorizationDenyReason::ScopeNotFound,
        AuthorizationDenyReason::Unavailable,
        AuthorizationDenyReason::InvalidRequest,
    ];

    // Act
    let errors = FutureJoinAll(reasons.iter().map(|reason| async move {
        let mut options = options();
        options.authorization = AuthorizationMode::protected(Some(Arc::new(TestAuthorizer {
            decision: Ok(AuthorizationDecision::Deny {
                decision_id: "decision".into(),
                reason: reason.clone(),
            }),
        })))
        .expect("protected adapter");
        let orchestrator = Orchestrator::new(options).expect("orchestrator");
        orchestrator
            .authorize(
                &protected_context(),
                AuthorizationPermission::WorkflowRead,
                "execution",
                "execution-1",
            )
            .await
            .expect_err("denial")
    }))
    .await;

    // Assert
    assert!(matches!(errors[0], CoreError::ScopeNotFound));
    assert!(matches!(
        errors[1],
        CoreError::AuthorizationUnavailable { .. }
    ));
    assert!(matches!(errors[2], CoreError::ScopeInvalid { .. }));
}

#[tokio::test]
async fn worker_handle_drain_timeout_and_repeated_shutdown_are_observable() {
    // Arrange
    let handle = WorkerHandle {
        admission: CancellationToken::new(),
        work: CancellationToken::new(),
        in_flight: Arc::new(AtomicUsize::new(1)),
        drain_notify: Arc::new(Notify::new()),
        resources: Arc::new(Vec::new()),
        resources_quiesced: Arc::new(AtomicBool::new(false)),
        resources_shutdown: Arc::new(AtomicBool::new(false)),
        lifecycle: Arc::new(AtomicUsize::new(WorkerLifecycle::Running as usize)),
    };

    // Act
    let drained = handle.drain(Duration::from_millis(1)).await;
    handle
        .shutdown(Duration::from_millis(1))
        .await
        .expect("shutdown");
    let repeated = handle.shutdown(Duration::from_millis(1)).await;

    // Assert
    assert!(!drained);
    assert!(repeated.is_ok());
    assert_eq!(handle.lifecycle(), WorkerLifecycle::Stopped);
    assert_eq!(handle.in_flight(), 1);
}

#[test]
fn worker_lifecycle_decodes_known_values_and_defaults_unknown_values_to_starting() {
    // Arrange
    let raw_values = [0, 1, 2, 3, 4, 99];

    // Act
    let lifecycles = raw_values
        .into_iter()
        .map(WorkerLifecycle::from_raw)
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(
        lifecycles,
        vec![
            WorkerLifecycle::Starting,
            WorkerLifecycle::Running,
            WorkerLifecycle::Draining,
            WorkerLifecycle::Stopped,
            WorkerLifecycle::Failed,
            WorkerLifecycle::Starting,
        ]
    );
}

#[tokio::test]
async fn worker_facade_exposes_control_and_task_operations_as_observable_errors() {
    // Arrange
    let orchestrator = Orchestrator::new(options()).expect("orchestrator");
    let context = NodeContext::default();
    let execution = ExecutionRef::new("missing", "run-0").expect("execution");
    let completion = HumanTaskCompletion::default();

    // Act
    let load = orchestrator.load(&context, &execution).await;
    let cancel = orchestrator.cancel(&context, &execution, "cancelled").await;
    let terminate = orchestrator
        .terminate(&context, &execution, "terminated")
        .await;
    let pause = orchestrator.pause(&context, &execution, "paused").await;
    let resume = orchestrator.resume(&context, &execution).await;
    let rerun = orchestrator.rerun(&context, &execution, "mapping").await;
    let preview = orchestrator
        .preview_restart(&context, &execution, 0, None, None, None)
        .await;
    let restart = orchestrator
        .restart_from_prefix(
            &context,
            &execution,
            RestartRequest {
                up_to_sequence: 0.into(),
                target_definition: None,
                target_version: None,
                preview_token: None,
                profile_override: None,
                reason: "test".into(),
            },
        )
        .await;
    let wake = orchestrator
        .wake_wait(
            &context,
            &execution,
            "wait",
            WakeReason::Timer,
            JsonMap::new(),
        )
        .await;
    let complete = orchestrator
        .complete_human_task(&context, &execution, "task", completion.clone())
        .await;
    let reject = orchestrator
        .reject_human_task(&context, &execution, "task", completion)
        .await;
    let cancel_task = orchestrator
        .cancel_human_task(&context, &execution, "task", "cancelled")
        .await;
    let tasks = orchestrator.list_human_tasks(&context, &execution).await;
    let saga = orchestrator.resume_saga(&context, &execution).await;
    let queue = orchestrator
        .control_queue_item(
            &context,
            QueueControlRequest {
                item_id: "missing".into(),
                expected_revision: 0,
                reason: "test".into(),
                actor: "test".into(),
                idempotency_key: "test".into(),
                action: QueueControlAction::Dequeue,
            },
        )
        .await;

    // Assert
    assert!(load.is_ok());
    assert!(cancel.is_err());
    assert!(terminate.is_err());
    assert!(pause.is_err());
    assert!(resume.is_err());
    assert!(rerun.is_err());
    assert!(preview.is_err());
    assert!(restart.is_err());
    assert!(wake.is_err());
    assert!(complete.is_err());
    assert!(reject.is_err());
    assert!(cancel_task.is_err());
    assert!(tasks.is_err());
    assert!(saga.is_err());
    assert!(queue.is_err());
}

#[tokio::test]
async fn worker_facade_starts_workflows_through_each_entrypoint() {
    // Arrange
    let orchestrator = Orchestrator::new(options()).expect("orchestrator");
    let context = NodeContext::default();

    // Act
    let direct = orchestrator
        .start(&context, mapping_document("worker-start"), JsonMap::new())
        .await;
    let contextual = orchestrator
        .start_with_context(
            &context,
            mapping_document("worker-context"),
            JsonMap::new(),
            JsonMap::from_iter([("tenant".into(), serde_json::json!("acme"))]),
        )
        .await;
    let configured = orchestrator
        .start_with_options(
            &context,
            mapping_document("worker-options"),
            JsonMap::new(),
            JsonMap::new(),
            EngineStartOptions::default(),
        )
        .await;
    let kernel = orchestrator
        .start_with_kernel_options(
            &context,
            mapping_document("worker-kernel"),
            JsonMap::new(),
            JsonMap::new(),
            KernelStartOptions::default(),
        )
        .await;

    // Assert
    assert!(direct.is_ok());
    assert!(contextual.is_ok());
    assert!(configured.is_ok());
    assert!(kernel.is_ok());
}

#[tokio::test]
async fn cancelled_worker_runs_shutdown_and_stops() {
    // Arrange
    let orchestrator = Orchestrator::new(options()).expect("orchestrator");
    let context = NodeContext::default();
    context.cancellation.cancel();

    // Act
    let outcome = orchestrator
        .run_worker(&context)
        .await
        .expect("worker shutdown");

    // Assert
    assert_eq!(outcome, ShutdownOutcome::default());
    assert_eq!(
        WorkerLifecycle::from_raw(orchestrator.lifecycle.load(Ordering::Acquire) as u8),
        WorkerLifecycle::Stopped
    );
}

#[tokio::test]
async fn paused_gate_keeps_the_worker_loop_consuming_inflight_work() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let mut worker_options = options();
    worker_options.queue = queue.clone();
    worker_options.consumer = queue.clone();
    worker_options.store = store.clone();
    let orchestrator = Arc::new(Orchestrator::new(worker_options).expect("orchestrator"));
    let execution_id = orchestrator
        .start(
            &NodeContext::new(),
            mapping_document("worker-loop"),
            JsonMap::new(),
        )
        .await
        .expect("start workflow");
    let context = NodeContext::new();
    let runner = {
        let orchestrator = orchestrator.clone();
        let context = context.clone();
        tokio::spawn(async move { orchestrator.run_worker(&context).await })
    };

    // Act
    orchestrator
        .engine
        .admission_gate()
        .pause(
            AdmissionSelector::Host,
            "maintenance".into(),
            None,
            None,
            Utc::now(),
        )
        .await
        .expect("pause host admission");
    let rejected = orchestrator
        .start(
            &NodeContext::new(),
            mapping_document("rejected-while-paused"),
            JsonMap::new(),
        )
        .await;
    let worker_permit = orchestrator
        .admission_controller
        .acquire(&CancellationToken::new(), ResourceRequest::default())
        .await;
    let worker_admission_remains_open = worker_permit.is_some();
    drop(worker_permit);
    let execution = ExecutionRef::new(execution_id, "run-0").expect("execution");
    timeout(
        Duration::from_secs(5),
        Settle::until_true(|| async {
            store
                .load(&NodeContext::new(), &execution)
                .await
                .ok()
                .flatten()
                .is_some_and(|view| view.status == WorkflowStatus::Succeeded)
        }),
    )
    .await
    .expect("the worker processes the delivery");
    context.cancellation.cancel();
    let outcome = runner.await.expect("worker task").expect("worker result");
    let snapshot = store
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load worker result")
        .expect("worker result exists");

    // Assert
    assert!(matches!(
        rejected,
        Err(CoreError::HostAdmissionPaused { .. })
    ));
    assert!(worker_admission_remains_open);
    assert!(outcome.drained <= 1);
    assert_eq!(snapshot.status, WorkflowStatus::Succeeded);
    assert_eq!(orchestrator.handle().lifecycle(), WorkerLifecycle::Stopped);
}

#[tokio::test]
async fn lowering_live_admission_while_host_paused_preserves_active_permits() {
    // Arrange
    let _guard = RUNTIME_CONFIG_APPLY_TEST_LOCK.lock().await;
    let orchestrator = Arc::new(
        Orchestrator::new(Options {
            concurrency: 3,
            ..options()
        })
        .expect("orchestrator"),
    );
    let controller = Arc::clone(&orchestrator.admission_controller);
    let mut active = Vec::with_capacity(3);
    for _ in 0..3 {
        active.push(
            controller
                .acquire(&CancellationToken::new(), ResourceRequest::default())
                .await
                .expect("admission permit"),
        );
    }

    // Act
    orchestrator
        .set_admission_pause(AdmissionSelector::Host, "maintenance", None, None)
        .await
        .expect("pause Host admission");
    let mut config = EngineRuntimeConfig::default();
    config.worker.concurrency = 2;
    orchestrator
        .apply_runtime_config(&config)
        .expect("lower live concurrency");
    let rejected = orchestrator
        .start(
            &NodeContext::new(),
            mapping_document("paused-admission-limit"),
            JsonMap::new(),
        )
        .await
        .expect_err("paused gate rejects a new start");
    drop(active.pop());
    drop(active.pop());
    let admitted = controller
        .acquire(&CancellationToken::new(), ResourceRequest::default())
        .await
        .expect("admission resumes as active work completes");

    // Assert
    assert!(matches!(rejected, CoreError::HostAdmissionPaused { .. }));
    assert_eq!(orchestrator.admission_controller.limit(), 2);
    assert_eq!(orchestrator.admission_controller.permits_in_use(), 2);
    assert!(
        orchestrator
            .admission_state(&AdmissionSelector::Host)
            .await
            .expect("paused state")
            .is_paused()
    );
    drop((active, admitted));
}

#[tokio::test]
async fn paused_admission_rejects_a_start_without_persisting_execution_or_events() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let mut worker_options = options();
    worker_options.queue = queue.clone();
    worker_options.consumer = queue.clone();
    worker_options.store = store.clone();
    let orchestrator = Orchestrator::new(worker_options).expect("orchestrator");
    orchestrator
        .set_admission_pause(AdmissionSelector::Host, "maintenance", None, None)
        .await
        .expect("pause Host admission");

    // Act
    let result = orchestrator
        .start(
            &NodeContext::new(),
            mapping_document("rejected-before-persistence"),
            JsonMap::new(),
        )
        .await;

    // Assert
    assert!(matches!(
        result,
        Err(CoreError::HostAdmissionPaused {
            retry_after_ms: None
        })
    ));
    assert_eq!(queue.pending(), 0);
    assert_eq!(store.execution_count(), 0);
    assert_eq!(store.event_count(), 0);
}

#[tokio::test]
async fn worker_loop_marks_failure_when_the_consumer_returns_an_error() {
    // Arrange
    let orchestrator = Orchestrator::new(Options {
        consumer: Arc::new(FailingConsumer),
        ..options()
    })
    .expect("orchestrator");

    // Act
    let error = orchestrator
        .run_worker(&NodeContext::new())
        .await
        .expect_err("consumer failure");

    // Assert
    assert!(matches!(error, CoreError::Queue { reason: message } if message == "consumer failed"));
    assert_eq!(
        WorkerLifecycle::from_raw(orchestrator.lifecycle.load(Ordering::Acquire) as u8),
        WorkerLifecycle::Failed
    );
}

/// Fails its first receives as a storage that is away does, and then delivers the queued jobs.
struct InterruptedConsumer {
    inner: Arc<VolatileJobQueue>,
    failures: AtomicUsize,
}

#[async_trait::async_trait]
impl JobConsumer for InterruptedConsumer {
    async fn receive_batch(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        let failed = self
            .failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        if failed.is_ok() {
            return Err(CoreError::Store {
                reason: "storage is away".into(),
            });
        }
        self.inner.receive_batch(context, limit).await
    }
}

#[tokio::test]
async fn worker_loop_receives_again_after_the_storage_was_away() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let mut worker_options = options();
    worker_options.queue = queue.clone();
    worker_options.store = store;
    worker_options.consumer = Arc::new(InterruptedConsumer {
        inner: queue,
        failures: AtomicUsize::new(3),
    });
    worker_options.delivery_retry_delay = Duration::from_millis(1);
    let (finished, mut completion) = mpsc::unbounded_channel();
    worker_options.on_terminal = Some(Arc::new(move |_, _| {
        let _ = finished.send(());
        Ok(())
    }));
    let orchestrator = Arc::new(Orchestrator::new(worker_options).expect("orchestrator"));
    orchestrator
        .start(
            &NodeContext::new(),
            mapping_document("after-outage"),
            JsonMap::new(),
        )
        .await
        .expect("start");
    let context = NodeContext::new();
    let shutdown = context.cancellation.clone();
    let worker = orchestrator.clone();
    let running = tokio::spawn(async move { worker.run_worker(&context).await });

    // Act
    let completed = timeout(Duration::from_secs(5), completion.recv()).await;
    shutdown.cancel();
    let outcome = running.await.expect("worker task");

    // Assert
    assert_eq!(completed.expect("the queued execution finishes"), Some(()));
    outcome.expect("the worker stops only when the Host asks");
}

#[tokio::test]
async fn process_delivery_completes_and_acknowledges_a_mapping_job() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let registry = BuiltinOperators::with_builtins().expect("registry");
    let mapping_factory = registry.lookup("MAPPING").expect("mapping factory");
    registry
        .register("ACME.DATA:RUN", mapping_factory)
        .expect("custom operator");
    let mut worker_options = options();
    worker_options.queue = queue.clone();
    worker_options.consumer = queue.clone();
    worker_options.store = VolatileExecutionStore::new(Some(queue.clone()));
    worker_options.registry = Arc::new(registry);
    let orchestrator = Orchestrator::new(worker_options).expect("orchestrator");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "worker-delivery".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(
                serde_json::json!({"type": "object"})
                    .as_object()
                    .cloned()
                    .unwrap(),
            ),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Custom("ACME.DATA:RUN".into()),
            ..NodeDefinition::default()
        }],
    );
    let execution_id = orchestrator
        .start(&NodeContext::new(), document, JsonMap::new())
        .await
        .expect("start workflow");
    let delivery = queue
        .receive(&NodeContext::new())
        .await
        .expect("mapping delivery");
    let execution = delivery.job.execution.clone();
    let gate = PlacementGate {
        placement: None,
        descriptor: None,
        enforcement: PlacementEnforcement::Off,
    };

    // Act
    process_delivery(
        &orchestrator.engine,
        &NodeContext::new(),
        delivery,
        None,
        Duration::from_millis(1),
        &gate,
    )
    .await
    .expect("process delivery");
    let result = orchestrator
        .engine
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load result")
        .expect("result view");

    // Assert
    assert_eq!(execution_id, execution.execution_id.as_ref());
    assert_eq!(result.status, WorkflowStatus::Succeeded);
    assert_eq!(result.nodes["mapping"].status, NodeStatus::Succeeded);
    assert_eq!(queue.pending(), 0);
}

#[tokio::test]
async fn process_delivery_retries_a_current_job_owned_by_another_worker() {
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let mut worker_options = options();
    worker_options.queue = queue.clone();
    worker_options.consumer = queue.clone();
    worker_options.store = store.clone();
    let orchestrator = Orchestrator::new(worker_options).expect("orchestrator");
    orchestrator
        .start(
            &NodeContext::new(),
            mapping_document("worker-busy-redelivery"),
            JsonMap::new(),
        )
        .await
        .expect("start workflow");
    let delivery = queue
        .receive(&NodeContext::new())
        .await
        .expect("mapping delivery");
    store
        .claim(
            &NodeContext::new(),
            NodeClaimRequest {
                execution: delivery.job.execution.clone(),
                node: delivery.job.node.id.to_string(),
                invocation_id: delivery.job.invocation_id.to_string(),
                generation: delivery.job.generation,
                owner_id: "another-worker".into(),
                engine_instance_id: None,
                engine_epoch: None,
                fencing_token: None,
                now: Utc::now(),
                lease_duration: Duration::from_secs(30),
            },
        )
        .await
        .expect("claim current job")
        .expect("claim acquired");
    let gate = PlacementGate {
        placement: None,
        descriptor: None,
        enforcement: PlacementEnforcement::Off,
    };

    process_delivery(
        &orchestrator.engine,
        &NodeContext::new(),
        delivery,
        None,
        Duration::from_millis(1),
        &gate,
    )
    .await
    .expect("busy delivery is retried");

    assert_eq!(queue.pending(), 1, "busy work must not be acknowledged");
}

#[tokio::test]
async fn process_delivery_pauses_and_acknowledges_a_pinned_dependency_mismatch() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let registry = BuiltinOperators::with_builtins().expect("registry");
    let mapping_factory = registry.lookup("MAPPING").expect("mapping factory");
    registry
        .register("ACME.DATA:RUN", mapping_factory)
        .expect("custom operator");
    let mut worker_options = options();
    worker_options.queue = queue.clone();
    worker_options.consumer = queue.clone();
    worker_options.store = store.clone();
    worker_options.registry = Arc::new(registry);
    let orchestrator = Orchestrator::new(worker_options).expect("orchestrator");
    let document = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "worker-pinned-dependency".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(
                serde_json::json!({"type": "object"})
                    .as_object()
                    .cloned()
                    .unwrap(),
            ),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Custom("ACME.DATA:RUN".into()),
            ..NodeDefinition::default()
        }],
    );
    let _execution_id = orchestrator
        .start(&NodeContext::new(), document, JsonMap::new())
        .await
        .expect("start workflow");
    let delivery = queue
        .receive(&NodeContext::new())
        .await
        .expect("mapping delivery");
    let execution = delivery.job.execution.clone();
    let mut view = store
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load execution")
        .expect("execution view");
    assert!(!view.pins.operators.is_empty(), "mapping must be pinned");
    view.pins.operators.clear();
    let validation = orchestrator.engine.validate_execution_pins(&view).await;
    assert!(
        matches!(validation, Err(CoreError::PinnedDependencyMismatch { .. })),
        "mutated view must be rejected: {validation:?}"
    );
    store.restore_view(view).expect("replace execution view");
    let gate = PlacementGate {
        placement: None,
        descriptor: None,
        enforcement: PlacementEnforcement::Off,
    };

    // Act
    process_delivery(
        &orchestrator.engine,
        &NodeContext::new(),
        delivery,
        None,
        Duration::from_millis(1),
        &gate,
    )
    .await
    .expect("mismatched dependency pauses the execution");
    let result = store
        .load(&NodeContext::new(), &execution)
        .await
        .expect("load paused execution")
        .expect("paused execution view");

    // Assert
    assert_eq!(result.status, WorkflowStatus::Paused);
    assert_eq!(queue.pending(), 0);
}

#[tokio::test]
async fn process_delivery_retries_when_the_execution_cannot_be_loaded() {
    let queue = VolatileJobQueue::new(4);
    let mut worker_options = options();
    worker_options.queue = queue.clone();
    worker_options.consumer = queue.clone();
    worker_options.store = VolatileExecutionStore::new(Some(queue.clone()));
    let orchestrator = Orchestrator::new(worker_options).expect("orchestrator");
    let execution = ExecutionRef::new("missing", "run-0").expect("execution");
    queue
        .enqueue(
            &NodeContext::new(),
            Job {
                schema_version: NORMALIZED_SCHEMA_VERSION,
                execution,
                invocation_id: InvocationId::new("missing:0:mapping").expect("invocation id"),
                namespace: String::new(),
                environment: String::new(),
                enqueued_at: Some(chrono::Utc::now()),
                generation: 0,
                definition_hash: DefinitionHash::legacy_empty(),
                transition_id: TransitionId::new("missing-transition").expect("transition id"),
                node: JobNodeRef::named("mapping").expect("node id"),
                kind: JobKind::Run,
            },
        )
        .await
        .expect("enqueue missing job");
    let delivery = queue
        .receive(&NodeContext::new())
        .await
        .expect("missing delivery");
    let gate = PlacementGate {
        placement: None,
        descriptor: None,
        enforcement: PlacementEnforcement::Off,
    };
    process_delivery(
        &orchestrator.engine,
        &NodeContext::new(),
        delivery,
        None,
        Duration::from_millis(1),
        &gate,
    )
    .await
    .expect("missing execution is retried");
    assert_eq!(queue.pending(), 1);
}

#[tokio::test]
async fn process_delivery_invokes_the_terminal_callback_after_acknowledging() {
    let queue = VolatileJobQueue::new(16);
    let called = Arc::new(AtomicUsize::new(0));
    let mut worker_options = options();
    worker_options.queue = queue.clone();
    worker_options.consumer = queue.clone();
    worker_options.store = VolatileExecutionStore::new(Some(queue.clone()));
    let callback_count = called.clone();
    worker_options.on_terminal = Some(Arc::new(move |_context, view| {
        assert_eq!(view.status, WorkflowStatus::Succeeded);
        callback_count.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }));
    let orchestrator = Orchestrator::new(worker_options).expect("orchestrator");
    orchestrator
        .start(
            &NodeContext::new(),
            mapping_document("worker-callback"),
            JsonMap::new(),
        )
        .await
        .expect("start workflow");
    let delivery = queue
        .receive(&NodeContext::new())
        .await
        .expect("mapping delivery");
    let gate = PlacementGate {
        placement: None,
        descriptor: None,
        enforcement: PlacementEnforcement::Off,
    };
    process_delivery(
        &orchestrator.engine,
        &NodeContext::new(),
        delivery,
        orchestrator.on_terminal.as_ref(),
        Duration::from_millis(1),
        &gate,
    )
    .await
    .expect("terminal delivery");
    assert_eq!(called.load(Ordering::Relaxed), 1);
}

struct PlacementProbe {
    registered: AtomicUsize,
    observed: AtomicUsize,
    draining: AtomicUsize,
}

#[async_trait::async_trait]
impl PlacementPort for PlacementProbe {
    async fn register(
        &self,
        _context: &NodeContext,
        _descriptor: WorkerDescriptor,
    ) -> Result<(), CoreError> {
        self.registered.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn observe(
        &self,
        _context: &NodeContext,
        _worker_id: &str,
        _at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), CoreError> {
        self.observed.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn set_draining(
        &self,
        _context: &NodeContext,
        _worker_id: &str,
        _draining: bool,
    ) -> Result<(), CoreError> {
        self.draining.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn candidates(
        &self,
        _context: &NodeContext,
        _selector: &WorkerSelector,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        Ok(Vec::new())
    }

    async fn descriptor(
        &self,
        _context: &NodeContext,
        _worker_id: &str,
    ) -> Result<Option<WorkerDescriptor>, CoreError> {
        Ok(None)
    }

    async fn workers(&self, _context: &NodeContext) -> Result<Vec<WorkerDescriptor>, CoreError> {
        Ok(Vec::new())
    }

    async fn scan_stale(
        &self,
        _context: &NodeContext,
        _now: chrono::DateTime<chrono::Utc>,
        _threshold: Duration,
    ) -> Result<Vec<WorkerDescriptor>, CoreError> {
        Ok(Vec::new())
    }

    async fn recover_stale(
        &self,
        _context: &NodeContext,
        _worker_id: &str,
        _expected_generation: u64,
        _at: chrono::DateTime<chrono::Utc>,
    ) -> Result<WorkerDescriptor, CoreError> {
        Err(CoreError::Message {
            message: "not used".into(),
        })
    }

    async fn notify_on_compatible(
        &self,
        _context: &NodeContext,
        _fingerprint: &SelectorFingerprint,
        _selector: &WorkerSelector,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

struct ResourceProbe {
    quiesced: AtomicUsize,
    shutdown: AtomicUsize,
}

#[async_trait::async_trait]
impl ResourceLifecycle for ResourceProbe {
    fn quiesce(&self) {
        self.quiesced.fetch_add(1, Ordering::Relaxed);
    }

    async fn shutdown(&self, _deadline: Duration) -> Result<(), CoreError> {
        self.shutdown.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[tokio::test]
async fn cancelled_worker_registers_drains_and_shuts_down_placement_resources() {
    // Arrange
    let placement = Arc::new(PlacementProbe {
        registered: AtomicUsize::new(0),
        observed: AtomicUsize::new(0),
        draining: AtomicUsize::new(0),
    });
    let resource = Arc::new(ResourceProbe {
        quiesced: AtomicUsize::new(0),
        shutdown: AtomicUsize::new(0),
    });
    let mut worker_options = options();
    worker_options.placement = Some(placement.clone());
    worker_options.worker_descriptor = Some(
        EngineRuntimeConfig::default()
            .worker
            .descriptor(chrono::Utc::now()),
    );
    worker_options.ports.resources.push(resource.clone());
    let orchestrator = Orchestrator::new(worker_options).expect("orchestrator");
    let context = NodeContext::new();
    context.cancellation.cancel();

    // Act
    orchestrator.run_worker(&context).await.expect("shutdown");

    // Assert
    assert_eq!(placement.registered.load(Ordering::Relaxed), 1);
    assert_eq!(placement.draining.load(Ordering::Relaxed), 1);
    assert_eq!(resource.quiesced.load(Ordering::Relaxed), 1);
    assert_eq!(resource.shutdown.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn process_delivery_observes_placement_and_retries_incompatible_workers() {
    // Arrange
    let queue = VolatileJobQueue::new(16);
    let placement = Arc::new(PlacementProbe {
        registered: AtomicUsize::new(0),
        observed: AtomicUsize::new(0),
        draining: AtomicUsize::new(0),
    });
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let mut worker_options = options();
    worker_options.queue = queue.clone();
    worker_options.consumer = queue.clone();
    worker_options.store = store.clone();
    let descriptor = EngineRuntimeConfig::default()
        .worker
        .descriptor(chrono::Utc::now());
    worker_options.placement = Some(placement.clone());
    worker_options.worker_descriptor = Some(descriptor.clone());
    let orchestrator = Orchestrator::new(worker_options).expect("orchestrator");
    let missing_execution = ExecutionRef::new("placement-missing", "run-0").unwrap();
    queue
        .enqueue(
            &NodeContext::new(),
            Job {
                schema_version: NORMALIZED_SCHEMA_VERSION,
                execution: missing_execution,
                invocation_id: InvocationId::new("missing-invocation").expect("invocation id"),
                namespace: String::new(),
                environment: String::new(),
                enqueued_at: Some(chrono::Utc::now()),
                generation: 0,
                definition_hash: DefinitionHash::legacy_empty(),
                transition_id: TransitionId::new("placement-missing-transition")
                    .expect("transition id"),
                node: JobNodeRef::named("mapping").expect("node id"),
                kind: JobKind::Run,
            },
        )
        .await
        .expect("missing job");
    let delivery = queue.receive(&NodeContext::new()).await.expect("delivery");
    let observed_gate = PlacementGate {
        placement: Some(placement.clone()),
        descriptor: Some(descriptor.clone()),
        enforcement: PlacementEnforcement::Off,
    };

    // Act
    process_delivery(
        &orchestrator.engine,
        &NodeContext::new(),
        delivery,
        None,
        Duration::from_millis(1),
        &observed_gate,
    )
    .await
    .expect("delivery");
    let _ = queue.receive(&due_context(&queue)).await.expect("retry");
    let pinned_execution = orchestrator
        .start(
            &NodeContext::new(),
            mapping_document("deployment-pin-mismatch"),
            JsonMap::new(),
        )
        .await
        .expect("deployment-pinned start");
    let pinned_ref = ExecutionRef::new(&pinned_execution, "run-0").unwrap();
    let mut pinned_view = store
        .load(&NodeContext::new(), &pinned_ref)
        .await
        .unwrap()
        .unwrap();
    pinned_view.pins.deployment = Some(RolloutDecision {
        deployment: DeploymentId::new(pinned_view.metadata.scope.clone(), "default")
            .expect("deployment"),
        build_id: "selected-build".into(),
        policy_revision: 1,
        bucket: 0,
    });
    store.restore_view(pinned_view).unwrap();
    let pinned_delivery = queue
        .receive(&NodeContext::new())
        .await
        .expect("pinned deployment delivery");
    process_delivery(
        &orchestrator.engine,
        &NodeContext::new(),
        pinned_delivery,
        None,
        Duration::from_millis(1),
        &PlacementGate {
            placement: Some(placement.clone()),
            descriptor: Some(
                EngineRuntimeConfig::default()
                    .worker
                    .descriptor(chrono::Utc::now()),
            ),
            enforcement: PlacementEnforcement::Enforce,
        },
    )
    .await
    .expect("mismatched build remains pending");
    assert_eq!(queue.pending(), 1);
    let _ = queue.receive(&due_context(&queue)).await.expect("retry");
    let restricted_execution = orchestrator
        .start(
            &NodeContext::new(),
            mapping_document("placement-reject"),
            JsonMap::new(),
        )
        .await
        .expect("restricted start");
    let restricted_ref = ExecutionRef::new(&restricted_execution, "run-0").unwrap();
    let mut restricted_view = store
        .load(&NodeContext::new(), &restricted_ref)
        .await
        .unwrap()
        .unwrap();
    let mut restricted_definition = (*restricted_view.definition).clone();
    restricted_definition.nodes[0].placement = Some(WorkerSelector {
        required_labels: BTreeMap::from([("region".into(), "eu".into())]),
        ..WorkerSelector::default()
    });
    restricted_view.definition = Arc::new(restricted_definition);
    store.restore_view(restricted_view).unwrap();
    let restricted = queue
        .receive(&NodeContext::new())
        .await
        .expect("restricted delivery");
    let enforcing_gate = PlacementGate {
        placement: Some(placement.clone()),
        descriptor: Some(descriptor),
        enforcement: PlacementEnforcement::Enforce,
    };
    process_delivery(
        &orchestrator.engine,
        &NodeContext::new(),
        restricted,
        None,
        Duration::from_millis(1),
        &enforcing_gate,
    )
    .await
    .expect("incompatible delivery is retried");

    // Assert
    assert_eq!(placement.observed.load(Ordering::Relaxed), 1);
    assert_eq!(queue.pending(), 1);
}

#[test]
fn runtime_config_reload_changes_workflow_metric_budgets() {
    let _guard = RUNTIME_CONFIG_APPLY_TEST_LOCK.blocking_lock();
    let options = options();
    let control = options.ports.workflow_metrics.clone();
    let orchestrator = Orchestrator::new(options).expect("orchestrator");
    let mut config = EngineRuntimeConfig::default();
    config.observability.metrics.workflow.enabled = false;
    config
        .observability
        .metrics
        .workflow
        .max_metrics_per_workflow = 7;
    config
        .observability
        .metrics
        .workflow
        .max_dimensions_per_metric = 2;
    config
        .observability
        .metrics
        .workflow
        .max_values_per_dimension = 8;
    config
        .observability
        .metrics
        .workflow
        .max_node_labels_per_workflow = 4;
    config.observability.metrics.workflow.max_bucket_boundaries = 3;
    config
        .observability
        .metrics
        .workflow
        .max_series_per_workflow = 100;
    config.observability.metrics.workflow.open_values = OpenValues::Denied;
    config.observability.metrics.workflow.on_exceed = MetricsOnExceed::Disable;
    orchestrator
        .apply_runtime_config(&config)
        .expect("apply budgets");
    assert_eq!(control.snapshot(), config.observability.metrics.workflow);
}

#[test]
fn worker_options_store_the_normalized_limits_and_keep_them_after_a_rejection() {
    // Arrange
    let _guard = RUNTIME_CONFIG_APPLY_TEST_LOCK.blocking_lock();
    let mut requested = EngineRuntimeConfig::default();
    requested.limits.transport_bytes = 1_000;
    requested.limits.view_bytes = 5_000;
    let mut contradictory = requested.clone();
    contradictory.limits.event_bytes = 100;
    let effective = requested.limits.clone().normalize().expect("limits");
    let mut options = options();

    // Act
    options.apply_runtime_config(&requested).expect("apply");
    let rejection = options.apply_runtime_config(&contradictory);

    // Assert
    assert!(rejection.is_err());
    assert_eq!(options.ports.limits, effective);
}

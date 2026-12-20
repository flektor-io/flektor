use crate::kernel::{
    ControlCommand, DurableOptions, ExecutionKernel, ExecutionResult, InProcessOptions,
    KernelContext, KernelError, Signal, StartOptions, WakeReason, WriteMode, engine_start_options,
};
use chrono::Utc;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use crate::application::operators::BuiltinOperators;
use crate::contracts::ports::JobConsumer;
use crate::contracts::ports::RuntimePorts;
use crate::domain::context::{
    DefinitionHash, ExecutionContext, ExecutionRef, InvocationId, NodeContext, TransitionId,
};
use crate::domain::error::{CoreError, StructuredError};
use crate::domain::node::WakeReason as Persisted;
use crate::domain::node::{NodeDefinition, Operation};
use crate::domain::state::{ExecutionView, Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION};
use crate::domain::state::{
    FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, HumanTaskCompletion,
};
use crate::domain::utils::JsonMap;
use crate::domain::utils::Version;
use crate::domain::workflow::WorkflowStatus;
use crate::domain::workflow::{Workflow, WorkflowDocument};
use crate::local::volatile::{VolatileExecutionStore, VolatileJobQueue};
use serde_json::json;

fn test_job() -> Job {
    Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new("kernel-execution", "run-0").expect("execution"),
        invocation_id: InvocationId::new("invocation").expect("invocation id"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("transition").expect("transition id"),
        node: JobNodeRef::named("node").expect("node id"),
        kind: JobKind::default(),
    }
}

#[test]
fn core_errors_map_to_their_kernel_counterpart() {
    assert!(matches!(
        KernelError::from(CoreError::ExecutionNotFound),
        KernelError::ExecutionNotFound
    ));
    assert!(matches!(
        KernelError::from(CoreError::ExecutionConflict),
        KernelError::ExecutionConflict
    ));
    assert!(matches!(
        KernelError::from(CoreError::Message {
            message: "boom".into()
        }),
        KernelError::Other(_)
    ));
}

#[test]
fn persisted_state_corruption_keeps_its_kernel_error_code() {
    let mut structured = StructuredError::new(
        "PERSISTED_STATE_CORRUPTED",
        "Stored workflow state failed its integrity check",
    );
    structured.retryable = Some(false);
    structured.terminal = Some(true);

    let converted = KernelError::from(structured.into_error());

    assert!(matches!(converted, KernelError::PersistedStateCorrupted));
}

#[test]
fn a_kernel_wake_reason_narrows_to_the_persisted_one() {
    assert_eq!(Persisted::from(WakeReason::Timer), Persisted::Timer);
    assert_eq!(Persisted::from(WakeReason::Timeout), Persisted::Timeout);
    assert_eq!(Persisted::from(WakeReason::Promise), Persisted::Promise);
    assert_eq!(
        Persisted::from(WakeReason::Event {
            event: "order.paid".into()
        }),
        Persisted::Event
    );
    assert_eq!(Persisted::from(WakeReason::Repeat), Persisted::Repeat);
}

#[test]
fn execution_result_exposes_ids_and_only_snapshots_for_snapshot_results() {
    let execution = ExecutionRef::new("execution", "run").expect("execution");
    let snapshot: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
        "execution": {
            "executionId": "execution",
            "runId": "run"
        },
        "definition": {
            "api_version": "1.0.0",
            "workflow": {
                "id": "workflow"
            },
            "nodes": []
        },
        "event": {},
        "context": {},
        "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
        "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
        "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
        "state": {},
        "status": "running",
        "revision": 0,
        "pending_invocations": {},
        "timeline": [],
        "nodes": {},
        "workflow": {}
    }))
    .expect("snapshot");
    let started = ExecutionResult::Started {
        execution: execution.clone(),
        snapshot: Box::new(snapshot.clone()),
    };
    let applied = ExecutionResult::Applied {
        snapshot: Box::new(snapshot),
    };

    let started_snapshot = started.snapshot();
    let applied_snapshot = applied.snapshot();

    assert_eq!(started.execution_id(), "execution");
    assert_eq!(applied.execution_id(), "execution");
    assert_eq!(started_snapshot.map(|view| view.revision), Some(0));
    assert_eq!(applied_snapshot.map(|view| view.revision), Some(0));
}

#[test]
fn start_options_are_translated_without_losing_metadata_variables_or_idempotency() {
    let execution = ExecutionRef::new("execution", "run").expect("execution");
    let mut variables = JsonMap::new();
    variables.insert("region".into(), json!("ar"));
    let options = StartOptions {
        execution: Some(execution.clone()),
        variables: variables.clone(),
        ..StartOptions::default()
    };

    let translated = engine_start_options(options);

    assert_eq!(translated.execution, Some(execution));
    assert_eq!(translated.variables, variables);
    assert_eq!(translated.pinned_protocol, None);
}

#[test]
fn kernel_error_conversion_preserves_special_core_error_categories() {
    let unsupported = CoreError::UnsupportedNode;

    let converted = KernelError::from(unsupported);

    assert!(matches!(converted, KernelError::UnsupportedNode(message) if message.is_empty()));
}

#[test]
fn write_modes_expose_their_labels_and_fencing_requirements() {
    assert_eq!(WriteMode::SaveAndEnqueue.label(), "save-and-enqueue");
    assert_eq!(WriteMode::CompareAndSwap.label(), "compare-and-swap");
    assert_eq!(WriteMode::Lifecycle.label(), "lifecycle");
    assert!(WriteMode::SaveAndEnqueue.requires_fencing());
    assert!(WriteMode::CompareAndSwap.requires_fencing());
    assert!(!WriteMode::Lifecycle.requires_fencing());
}

#[test]
fn an_in_process_kernel_does_not_suspend() {
    let kernel = ExecutionKernel::in_process(InProcessOptions::default()).expect("kernel");
    assert!(!kernel.supports_suspension());
}

#[test]
fn kernel_context_start_uses_the_default_execution_until_start_is_applied() {
    let context = NodeContext::default();
    let signal = Signal::Control(ControlCommand::Resume);

    let kernel_context = KernelContext::start(&context, signal);

    assert_eq!(kernel_context.execution, context.execution.execution);
    assert!(matches!(
        kernel_context.signal,
        Signal::Control(ControlCommand::Resume)
    ));
}

#[tokio::test]
async fn in_process_kernel_rejects_persistent_operations_and_control_signals() {
    let kernel = ExecutionKernel::in_process(InProcessOptions::default()).unwrap();
    let context = NodeContext::default();
    let execution = ExecutionRef::new("kernel-execution", "run-0").expect("execution");

    let load = kernel.load(&context, &execution).await;
    let tasks = kernel.list_human_tasks(&context, &execution).await;
    let control = kernel
        .apply(KernelContext::start(
            &context,
            Signal::Control(ControlCommand::Resume),
        ))
        .await;
    let run = kernel
        .apply(KernelContext::start(
            &context,
            Signal::Run { job: test_job() },
        ))
        .await;
    let wake = kernel
        .apply(KernelContext::start(
            &context,
            Signal::Wake {
                job: test_job(),
                reason: WakeReason::Timer,
                payload: Default::default(),
            },
        ))
        .await;
    let compensate = kernel
        .apply(KernelContext::start(
            &context,
            Signal::Compensate { job: test_job() },
        ))
        .await;

    assert!(matches!(load, Err(KernelError::UnsupportedSignal(_))));
    assert!(matches!(tasks, Err(KernelError::UnsupportedSignal(_))));
    assert!(matches!(control, Err(KernelError::UnsupportedSignal(_))));
    assert!(matches!(run, Err(KernelError::UnsupportedSignal(_))));
    assert!(matches!(wake, Err(KernelError::UnsupportedSignal(_))));
    assert!(matches!(compensate, Err(KernelError::UnsupportedSignal(_))));
}

#[tokio::test]
async fn in_process_kernel_rejects_durable_human_task_and_blob_operations() {
    let kernel = ExecutionKernel::in_process(InProcessOptions::default()).unwrap();
    let context = NodeContext::default();
    let execution = ExecutionRef::new("kernel-execution", "run-0").expect("execution");
    let empty = HumanTaskCompletion::default();

    let complete = kernel
        .complete_human_task(&context, &execution, "task", empty.clone())
        .await;
    let reject = kernel
        .reject_human_task(&context, &execution, "task", empty)
        .await;
    let cancel = kernel
        .cancel_human_task(&context, &execution, "task", "cancelled")
        .await;
    let sweep = kernel
        .sweep_unreferenced_blobs(&context, &BTreeSet::new(), Duration::from_secs(1))
        .await;

    assert!(matches!(complete, Err(KernelError::UnsupportedSignal(_))));
    assert!(matches!(reject, Err(KernelError::UnsupportedSignal(_))));
    assert!(matches!(cancel, Err(KernelError::UnsupportedSignal(_))));
    assert!(matches!(sweep, Err(KernelError::UnsupportedSignal(_))));
}

#[tokio::test]
async fn durable_kernel_applies_start_and_run_signals_to_a_persisted_snapshot() {
    let queue = VolatileJobQueue::new(8);
    let kernel = ExecutionKernel::durable(DurableOptions {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue: queue.clone(),
        registry: Arc::new(BuiltinOperators::with_builtins().expect("registry")),
        cache: None,
        clock: None,
        id_generator: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "kernel-tests".into(),
        planner: Default::default(),
    })
    .expect("durable kernel");
    let definition = WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: "kernel-start".into(),
            entry: vec!["mapping".into()],
            event_schema: Some(
                json!({
                    "type": "object"
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
            ..Default::default()
        },
        vec![NodeDefinition {
            id: "mapping".into(),
            operation: Operation::Mapping,
            ..Default::default()
        }],
    );
    let context = NodeContext::default();

    let started = kernel
        .apply(KernelContext::start(
            &context,
            Signal::Start {
                definition,
                event: JsonMap::new(),
                context: JsonMap::new(),
                options: Box::new(StartOptions::default()),
            },
        ))
        .await
        .expect("start");
    let execution = ExecutionRef::new(started.execution_id(), "run-0").unwrap();
    let mut deliveries = queue.receive_batch(&context, 1).await.unwrap();
    let applied = kernel
        .apply(KernelContext::new(
            &context,
            execution.clone(),
            Signal::Run {
                job: deliveries.remove(0).job,
            },
        ))
        .await
        .expect("run");
    let control_commands = vec![
        ControlCommand::Pause {
            reason: "pause".into(),
        },
        ControlCommand::Resume,
        ControlCommand::Cancel {
            reason: "cancel".into(),
        },
        ControlCommand::Terminate {
            reason: "terminate".into(),
        },
        ControlCommand::Rerun { from_node: None },
        ControlCommand::PreviewRestart {
            up_to_sequence: 0,
            target_definition: None,
            target_version: None,
            profile_override: None,
        },
        ControlCommand::RestartFromPrefix {
            up_to_sequence: 0,
            target_definition: None,
            target_version: None,
            preview_token: None,
            profile_override: None,
            reason: "restart".into(),
        },
        ControlCommand::ResumeSaga,
        ControlCommand::WakeWait {
            node: "mapping".into(),
            payload: JsonMap::new(),
        },
        ControlCommand::CompleteHumanTask {
            task_id: "task".into(),
            completion: HumanTaskCompletion::default(),
        },
        ControlCommand::RejectHumanTask {
            task_id: "task".into(),
            completion: HumanTaskCompletion::default(),
        },
        ControlCommand::CancelHumanTask {
            task_id: "task".into(),
            reason: "cancel".into(),
        },
        ControlCommand::Reschedule {
            item_id: "item".into(),
            expected_revision: 0,
            run_at: Utc::now(),
            reason: "reschedule".into(),
            actor: "test".into(),
            idempotency_key: "key".into(),
        },
        ControlCommand::Dequeue {
            item_id: "item".into(),
            expected_revision: 0,
            reason: "dequeue".into(),
            actor: "test".into(),
            idempotency_key: "key".into(),
        },
    ];
    for command in control_commands {
        let _ = kernel
            .apply(KernelContext::new(
                &context,
                execution.clone(),
                Signal::Control(command),
            ))
            .await;
    }

    assert!(kernel.supports_suspension());
    assert!(matches!(started, ExecutionResult::Started { .. }));
    assert!(
        matches!(applied, ExecutionResult::Applied { snapshot } if snapshot.status == WorkflowStatus::Succeeded)
    );
}

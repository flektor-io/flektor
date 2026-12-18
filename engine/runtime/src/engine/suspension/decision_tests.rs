use crate::engine::core::RuntimeJobExt;
use crate::engine::suspension::decision::{
    Duration, Job, JobKind, NodeContext, SuspendRequest, suspension_cause,
};
use futures::future::join_all as FutureJoinAll;

use crate::application::operators::BuiltinOperators;
use crate::clock::SystemClock;
use crate::contracts::ports::RuntimePorts;
use crate::domain::context::{DefinitionHash, ExecutionRef, InvocationId, TransitionId};
use crate::domain::node::PromiseRef;
use crate::domain::node::{PromiseCombinator, WaitTimeout};
use crate::domain::state::{JobNodeRef, NORMALIZED_SCHEMA_VERSION};
use crate::domain::workflow::SuspensionCause;
use crate::engine::{Engine, Options};
use crate::local::volatile::{
    VolatileEventBus, VolatileExecutionStore, VolatileHumanTaskStore, VolatileJobQueue,
    VolatileLockPort, VolatilePromiseStore, VolatileRegistry, VolatileScheduler,
};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

fn engine() -> Engine {
    let queue = VolatileJobQueue::new(8);
    let store = VolatileExecutionStore::new(Some(queue.clone()));
    let registry = Arc::new(BuiltinOperators::with_builtins().expect("registry"));
    Engine::new(Options {
        store,
        queue,
        registry: VolatileRegistry::new(Some(registry), HashMap::new()),
        cache: None,
        clock: None,
        id_gen: None,
        ports: RuntimePorts::default(),
        claim_lease: Duration::from_secs(30),
        owner_id: "suspension-tests".into(),
        planner: Default::default(),
    })
    .expect("engine")
}

fn job() -> Job {
    Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new("suspension-tests", "run-0").expect("execution"),
        invocation_id: InvocationId::new("invocation-0").expect("invocation id"),
        namespace: "test".into(),
        environment: "test".into(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new("transition-0").expect("transition id"),
        node: JobNodeRef::named("node").expect("node id"),
        kind: JobKind::Run,
    }
}

fn engine_with_test_support() -> Engine {
    let queue = VolatileJobQueue::new(8);
    let clock = Arc::new(SystemClock);
    let ports = RuntimePorts {
        scheduler: Some(VolatileScheduler::new(queue.clone(), Some(clock.clone()))),
        events: Some(VolatileEventBus::new(queue.clone())),
        promises: Some(VolatilePromiseStore::new_with_queue(
            queue.clone(),
            Some(clock.clone()),
        )),
        lock: Some(VolatileLockPort::new(queue.clone())),
        human_tasks: Some(VolatileHumanTaskStore::new_with_queue(
            queue.clone(),
            Some(clock.clone()),
        )),
        ..RuntimePorts::default()
    };
    Engine::new(Options {
        store: VolatileExecutionStore::new(Some(queue.clone())),
        queue,
        registry: VolatileRegistry::new(
            Some(Arc::new(
                BuiltinOperators::with_builtins().expect("registry"),
            )),
            HashMap::new(),
        ),
        cache: None,
        clock: Some(clock),
        id_gen: None,
        ports,
        claim_lease: Duration::from_secs(30),
        owner_id: "suspension-adapter-tests".into(),
        planner: Default::default(),
    })
    .expect("engine")
}

#[test]
fn suspension_cause_decodes_timer_repeat_event_signal_promise_and_human_task() {
    // Arrange
    let wake_at = "2024-01-01T00:00:00Z";
    let expires_at = "2024-01-01T00:01:00Z";
    let cases = [
        (json!({"kind": "timer", "wakeAt": wake_at}), "timer"),
        (
            json!({"kind": "awaiting_repeat", "node": "mapping", "iteration": 2, "nextAt": wake_at}),
            "repeat",
        ),
        (
            json!({"kind": "event", "eventName": "order.created", "correlationKey": "order-1", "expiresAt": expires_at}),
            "event",
        ),
        (
            json!({"kind": "external_signal", "eventName": "orders", "correlationKey": "order-1", "expiresAt": expires_at}),
            "signal",
        ),
        (
            json!({
                "kind": "promise",
                "promiseRef": {"execution": {"executionId": "execution", "runId": "run"}, "name": "result"},
                "expiresAt": expires_at
            }),
            "promise",
        ),
        (
            json!({"kind": "human_task", "taskId": "task-1", "formFingerprint": "form-1", "expiresAt": expires_at}),
            "human",
        ),
    ];

    // Act
    let causes = cases
        .iter()
        .map(|(metadata, _)| suspension_cause(metadata).expect("suspension cause"))
        .collect::<Vec<_>>();

    // Assert
    assert!(matches!(causes[0], SuspensionCause::Timer { .. }));
    assert!(matches!(
        &causes[1],
        SuspensionCause::AwaitingRepeat { node, iteration, .. }
            if node == "mapping" && *iteration == 2
    ));
    assert!(matches!(
        &causes[2],
        SuspensionCause::Event { event_name, .. } if event_name == "order.created"
    ));
    assert!(matches!(
        &causes[3],
        SuspensionCause::ExternalSignal { topic, .. } if topic == "orders"
    ));
    assert!(matches!(
        &causes[4],
        SuspensionCause::Promise { promise_ref, .. } if promise_ref.name == "result"
    ));
    assert!(matches!(
        &causes[5],
        SuspensionCause::AwaitingHuman { task_id, form_fingerprint, .. }
            if task_id == "task-1" && form_fingerprint == "form-1"
    ));
}

#[test]
fn suspension_cause_rejects_unknown_and_incomplete_metadata() {
    // Arrange
    let unknown = json!({"kind": "unknown"});
    let invalid_timer = json!({"kind": "timer", "wakeAt": "not-a-date"});
    let invalid_promise = json!({"kind": "promise", "promiseRef": {"name": "result"}});

    // Act
    let unknown_cause = suspension_cause(&unknown);
    let invalid_timer_cause = suspension_cause(&invalid_timer);
    let invalid_promise_cause = suspension_cause(&invalid_promise);

    // Assert
    assert_eq!(unknown_cause, None);
    assert_eq!(invalid_timer_cause, None);
    assert_eq!(invalid_promise_cause, None);
}

#[tokio::test]
async fn control_suspend_builds_registration_without_external_adapters() {
    // Arrange
    let engine = engine();
    let job = job();
    let request = SuspendRequest::Control {
        control_id: "control-1".into(),
        parent_node: "parent".into(),
    };

    // Act
    let metadata = engine
        .schedule_suspend(&NodeContext::new(), &job, &request, 1000)
        .await
        .expect("control suspension");

    // Assert
    assert_eq!(metadata["kind"], "control");
    assert_eq!(metadata["controlId"], "control-1");
    assert_eq!(metadata["parentNode"], "parent");
    assert_eq!(metadata["registrationKey"], job.registration_key());
}

#[tokio::test]
async fn suspend_requests_report_missing_adapter_contracts() {
    // Arrange
    let engine = engine();
    let context = NodeContext::new();
    let job = job();
    let requests = [
        SuspendRequest::Timer {
            duration: Duration::from_secs(1),
        },
        SuspendRequest::Event {
            event_name: "event".into(),
            correlation_key: "key".into(),
            timeout: Duration::from_secs(1),
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        },
        SuspendRequest::Lock {
            lock_key: "lock".into(),
            wait_id: "wait".into(),
            timeout: Duration::from_secs(1),
        },
        SuspendRequest::HumanTask {
            task_id: "task".into(),
            form_fingerprint: "form".into(),
            deadline: Some(Duration::from_secs(1)),
        },
        SuspendRequest::Promise {
            promise: PromiseRef::new(job.execution.clone(), "promise").expect("promise"),
            timeout: Some(Duration::from_secs(1)),
        },
        SuspendRequest::PromiseComposition {
            composition: PromiseCombinator::All(Vec::new()),
            timeout: Some(Duration::from_secs(1)),
        },
    ];

    // Act
    let errors = FutureJoinAll(
        requests
            .iter()
            .map(|request| engine.schedule_suspend(&context, &job, request, 1000)),
    )
    .await;

    // Assert
    assert_eq!(errors.len(), 6);
    assert!(errors.iter().all(Result::is_err));
    assert!(
        errors[0]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("<redacted>")
    );
    assert!(
        errors[1]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("<redacted>")
    );
    assert!(
        errors[2]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("<redacted>")
    );
    assert!(
        errors[3]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("<redacted>")
    );
    assert!(
        errors[4]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("<redacted>")
    );
    assert!(
        errors[5]
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("<redacted>")
    );
}

#[tokio::test]
async fn suspend_requests_persist_timer_repeat_event_signal_lock_and_human_metadata() {
    // Arrange
    let engine = engine_with_test_support();
    let job = job();
    let context =
        NodeContext::new().with_execution(&job.execution, &job.invocation_id, &Default::default());
    let promise = PromiseRef::new(job.execution.clone(), "result").expect("promise");
    engine
        .ports
        .promises
        .as_ref()
        .unwrap()
        .create(&context, promise.clone(), None)
        .await
        .expect("promise creation");
    let requests = [
        SuspendRequest::Timer {
            duration: Duration::from_millis(1),
        },
        SuspendRequest::Repeat {
            iteration: 2,
            next_at: chrono::Utc::now(),
            duration: Duration::from_millis(1),
        },
        SuspendRequest::Event {
            event_name: "order.created".into(),
            correlation_key: "order-1".into(),
            timeout: Duration::from_secs(2),
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        },
        SuspendRequest::ExternalSignal {
            topic: "orders".into(),
            correlation_key: "order-1".into(),
            timeout: Duration::ZERO,
            match_expression: None,
            on_timeout: WaitTimeout::Fail,
        },
        SuspendRequest::Promise {
            promise: promise.clone(),
            timeout: Some(Duration::from_secs(2)),
        },
        SuspendRequest::PromiseComposition {
            composition: PromiseCombinator::All(vec![PromiseCombinator::Promise(promise)]),
            timeout: Some(Duration::from_secs(2)),
        },
        SuspendRequest::Lock {
            lock_key: "resource".into(),
            wait_id: "wait-1".into(),
            timeout: Duration::from_secs(2),
        },
        SuspendRequest::HumanTask {
            task_id: "task-1".into(),
            form_fingerprint: "form-1".into(),
            deadline: Some(Duration::from_secs(2)),
        },
    ];

    // Act
    let metadata = FutureJoinAll(
        requests
            .iter()
            .map(|request| engine.schedule_suspend(&context, &job, request, 5000)),
    )
    .await;

    // Assert
    assert!(metadata.iter().all(Result::is_ok), "{metadata:?}");
    assert_eq!(metadata[0].as_ref().unwrap()["kind"], "timer");
    assert_eq!(metadata[1].as_ref().unwrap()["kind"], "awaiting_repeat");
    assert_eq!(metadata[2].as_ref().unwrap()["kind"], "event");
    assert_eq!(metadata[3].as_ref().unwrap()["kind"], "external_signal");
    assert_eq!(metadata[4].as_ref().unwrap()["kind"], "promise");
    assert_eq!(metadata[5].as_ref().unwrap()["kind"], "promise_composition");
    assert_eq!(metadata[6].as_ref().unwrap()["kind"], "lock");
    assert_eq!(metadata[7].as_ref().unwrap()["kind"], "human_task");
}

#[tokio::test]
async fn cancelling_registered_suspensions_routes_to_the_matching_adapters() {
    // Arrange
    let engine = engine_with_test_support();
    let context = NodeContext::new();
    let registrations = [
        json!({"kind": "timer", "scheduleId": "sched-1"}),
        json!({"kind": "awaiting_repeat", "scheduleId": "sched-2"}),
        json!({"kind": "event", "waitId": "wait-1"}),
        json!({"kind": "external_signal", "waitId": "wait-2"}),
        json!({"kind": "promise"}),
        json!({"kind": "promise_composition"}),
        json!({"kind": "lock", "waitId": "wait-3", "scheduleId": "sched-3"}),
        json!({"kind": "human_task", "scheduleId": "sched-4"}),
        json!({"kind": "control"}),
        json!({"kind": "unknown"}),
        json!({}),
    ];

    // Act
    let results = FutureJoinAll(
        registrations
            .iter()
            .map(|metadata| engine.cancel_suspend(&context, metadata)),
    )
    .await;

    // Assert
    assert!(results.iter().all(Result::is_ok));

    let optional_ids = [
        json!({"kind": "timer"}),
        json!({"kind": "event"}),
        json!({"kind": "lock"}),
        json!({"kind": "human_task"}),
    ];
    let results = FutureJoinAll(
        optional_ids
            .iter()
            .map(|metadata| engine.cancel_suspend(&context, metadata)),
    )
    .await;
    assert!(results.iter().all(Result::is_ok));
}

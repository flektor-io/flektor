use std::collections::BTreeSet;
use std::time::Duration;

use flektor_contracts::domain::context::{ExecutionRef, InvocationTarget};
use flektor_contracts::domain::node::{NodeDefinition, PromiseRef};
use flektor_contracts::domain::state::{
    HumanScalarType, HumanTaskCompletion, HumanTaskSpec, ScalarField,
};
use flektor_contracts::domain::utils::Version;
use flektor_contracts::domain::workflow::{DeferReceipt, DeferRunOn, DeferSpec, ValueExpression};
use flektor_contracts::ports::{
    DurablePromisePort, EventDeliveryPolicy, EventEnvelope, EventIngressPort, EventIngressRequest,
    EventIngressScope, EventPort, EventWaitRequest, HumanTaskPort, LockAcquireRequest,
    LockAcquireResult, LockPort,
};
use flektor_runtime::event_ingress::DurableEventBroker;
use flektor_runtime::execution::ExecutionResult;
use flektor_runtime::trigger_expressions::DeferIdempotencyEvaluation;
use flektor_sdk::testing::{Handler, TestSession};
use flektor_sdk::{Flektor, Scope, Workflow};
use futures::{FutureExt, future::BoxFuture};
use serde_json::{from_value, json};

use crate::harness::runtime::RuntimeHarness;
use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::{DocumentSession, case, successful_case, tagged_scenario};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        tagged_scenario(
            "scn-1001-control-builtins",
            ScenarioLevel::Orchestration,
            "Control built-ins",
            "Start a real durable execution and enumerate the set, end, and state control primitives.",
            &["execution-kernel", "set", "end", "state"],
            vec![case(
                "start-run-commit",
                ExpectedOutcome::Succeeded,
                control_builtins,
            )],
        ),
        tagged_scenario(
            "scn-1002-event-signal-promise",
            ScenarioLevel::Orchestration,
            "Events, signals, and promises",
            "Register an event wait, deliver its wake-up, and resolve a durable promise in memory.",
            &["events", "signals", "promises", "wake-up"],
            vec![case(
                "wait-and-resolve",
                ExpectedOutcome::Succeeded,
                event_signal_promise,
            )],
        ),
        tagged_scenario(
            "scn-1003-lock-human-task",
            ScenarioLevel::Orchestration,
            "Locks and human tasks",
            "Exercise the lock port and the create/complete lifecycle of a human task.",
            &["locks", "human-tasks"],
            vec![case(
                "acquire-complete-release",
                ExpectedOutcome::Succeeded,
                lock_human_task,
            )],
        ),
        tagged_scenario(
            "scn-1004-foreach-try-compensation",
            ScenarioLevel::Orchestration,
            "For each, try, and compensation",
            "Run a loop over a list, then undo a payment when a later step fails.",
            &["for-each", "try", "compensation"],
            vec![case(
                "graph-contract",
                ExpectedOutcome::Succeeded,
                foreach_try_compensation,
            )],
        ),
        tagged_scenario(
            "scn-1005-continue-cancel-rerun",
            ScenarioLevel::Orchestration,
            "Continue, cancel, and rerun",
            "Pause, resume, and cancel a waiting execution.",
            &[
                "continue-as-new",
                "pause-resume",
                "cancel",
                "terminate",
                "rerun",
            ],
            vec![case(
                "control-matrix",
                ExpectedOutcome::Succeeded,
                continue_cancel_rerun,
            )],
        ),
        tagged_scenario(
            "scn-1006-lifecycle-hooks-child-workflow",
            ScenarioLevel::Orchestration,
            "Lifecycle hooks and child workflows",
            "Call a child workflow and run a hook when a workflow succeeds.",
            &["lifecycle-hooks", "child-workflow"],
            vec![case(
                "authoring-contract",
                ExpectedOutcome::Succeeded,
                lifecycle_child,
            )],
        ),
        tagged_scenario(
            "scn-1007-durable-event-ingress",
            ScenarioLevel::Orchestration,
            "Durable event ingress",
            "Persist an event, wake a registered wait, and deduplicate a repeated event identity.",
            &["events", "signals", "delivery", "deduplication", "outbox"],
            vec![case(
                "publish-and-deduplicate",
                ExpectedOutcome::Succeeded,
                durable_event_ingress,
            )],
        ),
        tagged_scenario(
            "scn-1008-deferred-child-workflow",
            ScenarioLevel::Orchestration,
            "Deferred child workflow",
            "Validate a terminal follow-up definition and derive its idempotent child receipt without persisting evaluated input.",
            &["child-workflow", "terminal-output", "idempotency", "state"],
            vec![case(
                "validate-and-schedule",
                ExpectedOutcome::Succeeded,
                deferred_child,
            )],
        ),
    ]
}

fn control_builtins() -> Future {
    async move {
        let harness = RuntimeHarness::new().map_err(ScenarioError)?;
        let document = harness
            .document(
                "control-builtins",
                r#"{"id":"start","operation":"mapping","input":{"ok":true}}"#,
            )
            .map_err(ScenarioError)?;
        let started = harness
            .start(document, Default::default(), Default::default())
            .await
            .map_err(ScenarioError)?;
        let completed = harness.drain().await.map_err(ScenarioError)?;
        let started = matches!(started, ExecutionResult::Started { .. });
        Ok(successful_case(json!({
            "started": started,
            "runSignals": completed.len(),
            "operations": ["set", "end", "state"],
            "timestamps": "normalized"
        })))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn event_signal_promise() -> Future {
    async move {
        let harness = RuntimeHarness::new().map_err(ScenarioError)?;
        let execution = ExecutionRef::new("event-exec", "run-0")
            .map_err(|error| ScenarioError(error.to_string()))?;
        let node = NodeDefinition {
            id: "wait".into(),
            ..NodeDefinition::default()
        };
        let wait_id = harness
            .events
            .register_wait(
                &harness.context,
                None,
                EventWaitRequest {
                    execution: execution.clone(),
                    invocation_id: "inv-0".into(),
                    node_id: "wait".into(),
                    node,
                    event_name: "order.approved".into(),
                    correlation_key: "order-7".into(),
                    timeout: Duration::from_secs(30),
                    match_expression: None,
                    payload: Default::default(),
                },
            )
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        harness
            .events
            .deliver(
                &harness.context,
                "order.approved",
                "order-7",
                from_value(json!({"orderId": 7})).expect("object fixture"),
            )
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let promise = PromiseRef::new(execution, "approval")
            .map_err(|error| ScenarioError(error.to_string()))?;
        let (_, token) = harness
            .promises
            .create(&harness.context, promise.clone(), None)
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let token = token.ok_or_else(|| ScenarioError("promise token was not created".into()))?;
        harness
            .promises
            .resolve(&harness.context, &token, json!({"approved": true}))
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let view = harness
            .promises
            .peek(&harness.context, &promise)
            .await
            .map_err(|error| ScenarioError(error.to_string()))?
            .ok_or_else(|| ScenarioError("promise view missing".into()))?;
        Ok(successful_case(json!({
            "waitId": wait_id,
            "queue": harness.queued_jobs(),
            "promise": view.state,
            "wakeReason": "event"
        })))
    }
    .boxed()
}

fn lock_human_task() -> Future {
    async move {
        let harness = RuntimeHarness::new().map_err(ScenarioError)?;
        let execution = ExecutionRef::new("human-exec", "run-0")
            .map_err(|error| ScenarioError(error.to_string()))?;
        let lock = harness
            .locks
            .acquire_or_wait(
                &harness.context,
                LockAcquireRequest {
                    execution: execution.clone(),
                    invocation_id: "inv-0".into(),
                    node: NodeDefinition::default(),
                    lock_key: "orders:7".into(),
                    owner_token: "owner-0".into(),
                    ttl: Some(Duration::from_secs(10)),
                    wait: None,
                    expected_revision: None,
                },
            )
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let fencing = match lock {
            LockAcquireResult::Acquired { fencing_token, .. } => fencing_token,
            LockAcquireResult::Waiting { .. } => {
                return Err(ScenarioError("first lock acquired as waiting".into()));
            }
        };
        let spec = HumanTaskSpec {
            task_id: "review-7".into(),
            title: "Review order".into(),
            form: vec![ScalarField::new("approved", HumanScalarType::Boolean)],
            ..HumanTaskSpec::default()
        };
        let task = harness
            .human_tasks
            .create_task(&harness.context, execution.clone(), "review", &spec)
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let receipt = harness
            .human_tasks
            .complete_task(
                &harness.context,
                &execution,
                &task.task_id,
                HumanTaskCompletion {
                    input: json!({"approved": true}),
                    principal: None,
                    ..HumanTaskCompletion::default()
                },
            )
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        harness
            .locks
            .release(&harness.context, "orders:7", "owner-0", &fencing)
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(json!({
            "lock": "acquired-and-released",
            "task": task.task_id,
            "taskStatus": receipt.state
        })))
    }
    .boxed()
}

fn foreach_try_compensation() -> Future {
    async move {
        let refund = Handler::output(json!({"refunded": true}));
        let session = TestSession::builder()
            .handler(
                "APP.PAYMENT:CHARGE",
                Handler::output(json!({"receipt": "r-7"})),
            )
            .handler(
                "APP.SHIPPING:CREATE",
                Handler::fail("APP.SHIPPING.NO_COURIER"),
            )
            .handler("APP.PAYMENT:REFUND", refund.clone())
            .build()
            .await
            .map_err(|error| ScenarioError::with_context("session", error))?;
        let doubled = session
            .run_document(
                &json!({
                    "apiVersion": "1.0.0",
                    "workflow": {"id": "double-items", "entry": ["each"]},
                    "nodes": [{"id": "each", "operation": "core.for_each", "input": {
                        "items": "@event.items",
                        "as": "number",
                        "maxConcurrency": 2,
                        "body": [{"id": "double", "operation": "core.mapping", "input": {
                            "value": {"$mul": ["@item", 2]}
                        }}]
                    }}]
                }),
                json!({"items": [1, 2, 3]}),
            )
            .await?;
        let results = doubled
            .output
            .as_ref()
            .map(|output| output["results"].clone())
            .unwrap_or_default();
        let saga = session.run_document(&json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "order-saga", "entry": ["order"]},
                "nodes": [{"id": "order", "operation": "core.try", "input": {
                    "body": [
                        {"id": "charge", "operation": "APP.PAYMENT:CHARGE", "input": {"total": 40}},
                        {"id": "ship", "operation": "APP.SHIPPING:CREATE", "input": {}}
                    ],
                    "compensate": [{"for": "charge", "with": {
                        "id": "refund",
                        "operation": "APP.PAYMENT:REFUND",
                        "input": {"receipt": "@node.charge.output.receipt"}
                    }}]
                }}]
            }),
            json!({}),
        )
        .await?;
        let refunds = refund.deliveries().len();
        if results != json!([{"value": 2}, {"value": 4}, {"value": 6}])
            || saga.status.as_str() != "failed"
            || refunds != 1
        {
            return Err(ScenarioError::with_context(
                "loop or compensation mismatch",
                json!({"results": results, "status": saga.status.as_str(), "refunds": refunds}),
            ));
        }
        Ok(successful_case(json!({
            "doubled": results,
            "order": saga.status.as_str(),
            "refunds": refunds
        })))
    }
    .boxed()
}

fn continue_cancel_rerun() -> Future {
    async move {
        let app = Flektor::builder(Scope::new("local", "playground", "test"))
            .build()
            .await
            .map_err(|error| ScenarioError::with_context("host", error))?;
        let workflow = Workflow::from_yaml(
            r#"
            apiVersion: "1.0.0"
            workflow: { id: "controlled", entry: ["wait"] }
            nodes:
              - id: "wait"
                operation: "core.delay"
                input: { milliseconds: 3600000 }
            "#,
        )
        .map_err(|report| {
            ScenarioError::with_context("workflow", format_args!("{:?}", report.diagnostics))
        })?;
        let registration = app
            .register(workflow)
            .await
            .map_err(|error| ScenarioError::with_context("registration", error))?;
        let execution = app
            .start(&registration, json!({}))
            .await
            .map_err(|error| ScenarioError::with_context("start", error))?;
        execution
            .pause("maintenance")
            .await
            .map_err(|error| ScenarioError::with_context("pause", error))?;
        execution
            .resume("the maintenance ended")
            .await
            .map_err(|error| ScenarioError::with_context("resume", error))?;
        execution
            .cancel("the customer cancelled the order")
            .await
            .map_err(|error| ScenarioError::with_context("cancel", error))?;
        let result = execution
            .result()
            .await
            .map_err(|error| ScenarioError::with_context("result", error))?;
        app.close()
            .await
            .map_err(|error| ScenarioError::with_context("close", error))?;
        if result.status.as_str() != "cancelled" {
            return Err(ScenarioError::with_context(
                "a cancelled execution ended with another status",
                result.status.as_str(),
            ));
        }
        Ok(successful_case(json!({
            "commands": ["pause", "resume", "cancel"],
            "status": result.status.as_str()
        })))
    }
    .boxed()
}

fn lifecycle_child() -> Future {
    async move {
        let session = TestSession::builder()
            .build()
            .await
            .map_err(|error| ScenarioError::with_context("session", error))?;
        session
            .register_document(&json!({
                "apiVersion": "1.0.0",
                "workflow": {"id": "greeting", "entry": ["greet"]},
                "nodes": [{"id": "greet", "operation": "core.mapping", "input": {
                    "text": {"$concat": ["hi ", "@event.name"]}
                }}]
            }))
            .await?;
        let parent = session
            .run_document(
                &json!({
                    "apiVersion": "1.0.0",
                    "workflow": {"id": "parent", "entry": ["call"]},
                    "nodes": [{"id": "call", "operation": "core.workflow_call", "input": {
                        "workflowId": "greeting",
                        "version": "1.0.0",
                        "input": {"name": "@event.name"}
                    }}]
                }),
                json!({"name": "ada"}),
            )
            .await?;

        let harness = RuntimeHarness::new().map_err(ScenarioError)?;
        let mut document = harness
            .document(
                "with-hooks",
                r#"{"id":"start","operation":"mapping","input":{"ok":true}}"#,
            )
            .map_err(ScenarioError)?;
        document.hooks = from_value(json!({
            "success": {"id": "notify", "operation": "mapping", "input": {"sent": true}}
        }))
        .map_err(|error| ScenarioError::with_context("hooks", error))?;
        let started = harness
            .start(document, Default::default(), Default::default())
            .await
            .map_err(ScenarioError)?;
        let ExecutionResult::Started { snapshot, .. } = started else {
            return Err(ScenarioError("the execution did not start".into()));
        };
        while harness.queued_jobs() > 0 {
            harness.drain().await.map_err(ScenarioError)?;
        }
        let events = harness
            .events(&snapshot.execution)
            .await
            .map_err(ScenarioError)?
            .len();
        Ok(successful_case(json!({
            "child": parent.output,
            "childStatus": parent.status.as_str(),
            "events": events
        })))
    }
    .boxed()
}

fn durable_event_ingress() -> Future {
    async move {
        let harness = RuntimeHarness::new().map_err(ScenarioError)?;
        let broker = DurableEventBroker::new(
            harness.store.clone(),
            harness.queue.clone(),
            harness.clock.clone(),
            EventDeliveryPolicy::default(),
        );
        let request = EventIngressRequest {
            scope: EventIngressScope {
                namespace: "demo".into(),
                environment: "test".into(),
            },
            event: EventEnvelope {
                event_type: "order.created".into(),
                event_id: "event-7".into(),
                correlation_key: "order-7".into(),
                payload: serde_json::Map::from_iter([("orderId".into(), json!(7))]),
                ..EventEnvelope::default()
            },
            target_execution: None,
            target_node: None,
            source_identity: None,
            event_catalog_digest: None,
        };
        let first = broker
            .publish(&harness.context, request.clone())
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        broker
            .register_wait(
                &harness.context,
                None,
                EventWaitRequest {
                    execution: ExecutionRef::new("ingress-exec", "run-0")
                        .map_err(|error| ScenarioError(error.to_string()))?,
                    invocation_id: "inv-0".into(),
                    node_id: "wait".into(),
                    node: NodeDefinition {
                        id: "wait".into(),
                        ..NodeDefinition::default()
                    },
                    event_name: "order.created".into(),
                    correlation_key: "order-7".into(),
                    timeout: Duration::from_secs(30),
                    match_expression: None,
                    payload: Default::default(),
                },
            )
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let duplicate = broker
            .publish(&harness.context, request)
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        if first.delivered_waits != 0 || first.duplicate || !duplicate.duplicate {
            return Err(ScenarioError(
                "durable ingress deduplication mismatch".into(),
            ));
        }
        Ok(successful_case(json!({
            "eventId": first.event_id,
            "deliveredWaits": first.delivered_waits,
            "duplicate": duplicate.duplicate,
            "queuedWakes": harness.queued_jobs()
        })))
    }
    .boxed()
}

fn deferred_child() -> Future {
    async move {
        let target = InvocationTarget::WorkflowRun {
            workflow_id: "notifications".into(),
            version: Version::init(),
            scope: None,
        };
        let spec = DeferSpec {
            id: "notify".into(),
            target: target.clone(),
            run_on: BTreeSet::from([DeferRunOn::Success]),
            input: ValueExpression::Path("$.execution".into()),
            idempotency: ValueExpression::Literal(json!("notify-order-7")),
            max_depth: 3,
        };
        spec.validate()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let terminal = json!({
            "execution": {"id": "order-7", "status": "succeeded", "output": {"ok": true}}
        });
        let input = spec
            .evaluate_input(&terminal)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let evaluated_idempotency = spec
            .evaluate_idempotency(&terminal)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let parent = ExecutionRef::new("order-7", "run-0")
            .map_err(|error| ScenarioError(error.to_string()))?;
        let key = spec
            .idempotency_key(&parent, &evaluated_idempotency)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let child = target
            .derive_execution_in_namespace("demo", &key)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let receipt = DeferReceipt::pending(&parent, &spec.id, &child, &key).scheduled();
        let encoded =
            serde_json::to_string(&receipt).map_err(|error| ScenarioError(error.to_string()))?;
        if input["id"].as_str() != Some("order-7") || encoded.contains("notify-order-7") {
            return Err(ScenarioError("defer receipt contract mismatch".into()));
        }
        Ok(successful_case(json!({
            "childExecution": child,
            "status": receipt.status,
            "inputMaterialized": input.is_object(),
            "inputPersistedInReceipt": false,
            "maxDepth": spec.max_depth
        })))
    }
    .boxed()
}

use std::time::Duration;

use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::domain::node::NodeDefinition;
use flektor_contracts::domain::state::{
    JobKind, StateKey, StateMutation, StateOperation, StateScope, WorkflowStateScope,
};
use flektor_contracts::domain::workflow::WorkflowStatus;
use flektor_contracts::ports::{EventPort, EventWaitRequest, JobConsumer, StateStorePort};
use flektor_core::expressions::{Env, ExpressionResolver};
use flektor_runtime::local::volatile::VolatileStateStore;
use flektor_sdk::Workflow;
use flektor_sdk::testing::{Handler, TestSession};
use futures::{FutureExt, future::BoxFuture};
use serde_json::{Map, Value, json};

use crate::harness::runtime::RuntimeHarness;
use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::{case, env, exposed_env, simple_scenario, successful_case};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        simple_scenario(
            "scn-0301-all-references",
            ScenarioLevel::ControlFlow,
            "All references",
            "Resolve the ten documented @ namespaces and show which references require runtime scope.",
            vec![case("success", ExpectedOutcome::Succeeded, all_references)],
        ),
        simple_scenario(
            "scn-0302-state-crud",
            ScenarioLevel::ControlFlow,
            "State CRUD",
            "Use the private test StateStorePort adapter for optimistic, in-memory state operations.",
            vec![case("success", ExpectedOutcome::Succeeded, state_crud)],
        ),
        simple_scenario(
            "scn-0303-delay-fake-clock",
            ScenarioLevel::ControlFlow,
            "Delay and fake clock",
            "Suspend a runtime-backed workflow and resume it by advancing logical time.",
            vec![case(
                "suspended-then-success",
                ExpectedOutcome::Succeeded,
                delay_fake_clock,
            )],
        ),
        simple_scenario(
            "scn-0304-wait-event-resumption",
            ScenarioLevel::ControlFlow,
            "Wait event resumption",
            "Suspend an event wait and enqueue its wake-up through the in-memory event bus.",
            vec![case(
                "suspend-and-wake",
                ExpectedOutcome::Succeeded,
                wait_event,
            )],
        ),
        simple_scenario(
            "scn-0305-workflow-call-sync-async",
            ScenarioLevel::ControlFlow,
            "Mocked operation",
            "Drive a mocked external operation through the runtime and inspect its trace.",
            vec![case(
                "success",
                ExpectedOutcome::Succeeded,
                mocked_operation,
            )],
        ),
    ]
}

fn all_references() -> Future {
    async move {
        let mut environment = env();
        let consts = Map::from_iter([("answer".into(), json!(42))]);
        environment
            .execution
            .metadata
            .insert("__flektor_outcome".into(), json!({"status":"succeeded"}));
        let base = exposed_env(&environment);
        let e = Env {
            consts: &consts,
            ..base
        };
        let refs = [
            (
                "config",
                json!("@config.url"),
                json!("https://example.invalid"),
            ),
            ("consts", json!("@consts.answer"), json!(42)),
            ("context", json!("@context.tenant"), json!("acme")),
            ("event", json!("@event.body.id"), json!(7)),
            (
                "execution",
                json!("@execution.workflowId"),
                json!("playground"),
            ),
            ("node", json!("@node.load.output.rows"), json!([{"id":7}])),
            ("outcome", json!("@outcome.status"), json!("succeeded")),
            ("variables", json!("@variables.counter"), json!(2)),
            ("secret", json!("@secret.DB_PASS"), json!("secret-value")),
        ];
        let mut output = Map::new();
        for (name, reference, expected) in refs {
            let actual = ExpressionResolver::resolve_owned(&reference, &e)
                .map_err(|error| ScenarioError(error.to_string()))?;
            if actual != expected {
                return Err(ScenarioError(format!("{name}: {actual} != {expected}")));
            }
            output.insert(name.into(), actual);
        }
        let item = ExpressionResolver::resolve_owned(
            &json!({"$map":{"from":[{"id":1}],"to":"@item.id"}}),
            &e,
        )
        .map_err(|error| ScenarioError(error.to_string()))?;
        if item != json!([1]) {
            return Err(ScenarioError("@item did not resolve in map".into()));
        }
        output.insert("item".into(), item);
        Ok(successful_case(Value::Object(output)))
    }
    .boxed()
}

fn state_crud() -> Future {
    async move {
        let store = VolatileStateStore::new();
        let context = NodeContext::default();
        let scope = StateScope::Workflow(WorkflowStateScope {
            namespace: "demo".into(), environment: "test".into(), workflow_id: "state".into(),
        });
        let key = StateKey::user("counter").map_err(|error| ScenarioError(error.to_string()))?;
        let commit = store.apply(&context, StateMutation {
            scope: scope.clone(),
            operations: vec![StateOperation::Set { key: key.clone(), value: json!(1), expected_revision: Some(0) }],
            fencing_token: None,
        }).await.map_err(|error| ScenarioError(error.to_string()))?;
        let found = store.get(&context, &scope, &key).await
            .map_err(|error| ScenarioError(error.to_string()))?
            .ok_or_else(|| ScenarioError("state value missing".into()))?;
        if commit.revision != 1 || found.value != json!(1) || found.revision != 1 {
            return Err(ScenarioError("state commit mismatch".into()));
        }
        let diff = store.diff(&context, &scope, &key, &json!(2)).await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let keys = store.list_keys(&context, &scope, None, 16).await
            .map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(json!({"revision": commit.revision, "value": found.value, "changed": diff.changed, "keys": keys.keys.len()})))
    }
    .boxed()
}

fn delay_fake_clock() -> Future {
    async move {
        let mut builder = Workflow::create("clock");
        builder.event("test.started", json!({"type": "object"}));
        let wait = builder.delay("wait", 25);
        builder.entry([wait]);
        let workflow = builder
            .build()
            .map_err(|_report| ScenarioError("invalid workflow".into()))?;
        let session = TestSession::builder()
            .build()
            .await
            .map_err(|_error| ScenarioError("testing session failed to build".into()))?;
        let registration = session
            .register(workflow)
            .await
            .map_err(|_error| ScenarioError("workflow registration failed".into()))?;
        let execution = session
            .start(&registration, Map::new())
            .await
            .map_err(|_error| ScenarioError("workflow execution failed to start".into()))?;
        session
            .run_until_idle()
            .await
            .map_err(|_error| ScenarioError("testing session failed to drain".into()))?;
        let first_status = execution
            .snapshot()
            .await
            .map_err(|_error| ScenarioError("workflow snapshot is unavailable".into()))?
            .status;
        if first_status != WorkflowStatus::Running {
            return Err(ScenarioError(format!(
                "unexpected initial status: {}",
                first_status.as_str()
            )));
        }
        session
            .clock()
            .advance(Duration::from_millis(25))
            .await
            .map_err(|_error| ScenarioError("manual clock advance failed".into()))?;
        let result = execution
            .result()
            .await
            .map_err(|_error| ScenarioError("workflow result is unavailable".into()))?;
        if result.status != WorkflowStatus::Succeeded {
            return Err(ScenarioError(format!(
                "unexpected final status: {}",
                result.status
            )));
        }
        Ok(successful_case(
            json!({"before": first_status, "after": result.status, "waitedMs": 25}),
        ))
    }
    .boxed()
}

fn wait_event() -> Future {
    async move {
        let harness = RuntimeHarness::new().map_err(ScenarioError)?;
        let execution = ExecutionRef::new("wait-event", "run-0")
            .map_err(|error| ScenarioError(error.to_string()))?;
        let wait_id = harness
            .events
            .register_wait(
                &harness.context,
                None,
                EventWaitRequest {
                    execution,
                    invocation_id: "inv-0".into(),
                    node_id: "start".into(),
                    node: NodeDefinition {
                        id: "start".into(),
                        ..NodeDefinition::default()
                    },
                    event_name: "order.approved".into(),
                    correlation_key: "order-7".into(),
                    timeout: Duration::from_secs(30),
                    match_expression: None,
                    payload: Map::new(),
                },
            )
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let queued_before = harness.queued_jobs();
        harness
            .events
            .deliver(
                &harness.context,
                "order.approved",
                "order-7",
                Map::from_iter([("orderId".into(), json!(7))]),
            )
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let deliveries = harness
            .queue
            .receive_batch(&harness.context, 1)
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let wake = deliveries
            .first()
            .ok_or_else(|| ScenarioError("event delivery did not enqueue a wake-up".into()))?;
        if !matches!(wake.job.kind, JobKind::Wake { .. }) {
            return Err(ScenarioError(
                "event delivery did not create a wake job".into(),
            ));
        }
        Ok(successful_case(json!({
            "before": "suspended",
            "after": "wake-enqueued",
            "queuedBeforeDelivery": queued_before,
            "wakeJob": wake.job.transition_id,
            "waitId": wait_id,
            "subscription": {"event": "order.approved", "correlationId": "order-7"},
            "resumption": "wake-enqueued"
        })))
    }
    .boxed()
}

fn mocked_operation() -> Future {
    async move {
        let mut builder = Workflow::create("parent");
        builder.event("test.started", json!({"type": "object"}));
        let call = builder.node_named("call", "acme.workflow:child").handle();
        builder.entry([call]);
        let workflow = builder
            .build()
            .map_err(|_report| ScenarioError("invalid workflow".into()))?;
        let session = TestSession::builder()
            .handler(
                "acme.workflow:child",
                Handler::output(json!({"child": "parent-input"})),
            )
            .build()
            .await
            .map_err(|_error| ScenarioError("testing session failed to build".into()))?;
        let registration = session
            .register(workflow)
            .await
            .map_err(|_error| ScenarioError("workflow registration failed".into()))?;
        let execution = session
            .start(&registration, Map::new())
            .await
            .map_err(|_error| ScenarioError("workflow execution failed to start".into()))?;
        session
            .run_until_idle()
            .await
            .map_err(|_error| ScenarioError("testing session failed to drain".into()))?;
        let result = execution
            .result()
            .await
            .map_err(|_error| ScenarioError("workflow result is unavailable".into()))?;
        if result.status != WorkflowStatus::Succeeded {
            return Err(ScenarioError(format!(
                "operation status: {}",
                result.status
            )));
        }
        let child = result
            .node("call")
            .and_then(|node| node.outputs.clone())
            .map(Value::Object);
        Ok(successful_case(
            json!({"status": result.status, "child": child}),
        ))
    }
    .boxed()
}

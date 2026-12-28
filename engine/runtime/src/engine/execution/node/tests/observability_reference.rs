//! The reference Graph workload used by the observability contract test.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};

use crate::application::operators::BuiltinOperators;
use crate::contracts::ports::{
    EmitLogRequest, Error, JobConsumer, LogLevel, NodeOperator, NodeRuntime, OperatorDescriptor,
    OperatorRegistration, RuntimePorts,
};
use crate::domain::context::NodeContext;
use crate::domain::error::{ErrorCode, FailureBehavior, NodeFailure};
use crate::domain::node::{
    NodeDefinition, Operation, Output, ResolvedInput, RunOutcome, WakeReason,
};
use crate::domain::state::JobKind;
use crate::domain::utils::{JsonMap, Version};
use crate::domain::workflow::{
    Edge, Endpoint, NodeStatus, Workflow, WorkflowDocument, WorkflowStatus,
};
use crate::engine::{Engine, Options, StartOptions};
use crate::local::volatile::{
    VolatileClock, VolatileEventBus, VolatileExecutionStore, VolatileJobQueue, VolatileScheduler,
};

pub(super) struct ReferenceWorkflow;

impl ReferenceWorkflow {
    fn document() -> WorkflowDocument {
        let mut document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "observability-reference".into(),
                entry: vec!["charge".into()],
                event_schema: Some(json!({"type": "object"}).as_object().unwrap().clone()),
                ..Workflow::default()
            },
            vec![
                NodeDefinition {
                    id: "charge".into(),
                    operation: Operation::Mapping,
                    policies: serde_json::from_value(json!({"compensate_with": "refund"})).unwrap(),
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "retry".into(),
                    operation: Operation::from_kind("OBSERVABILITY.REFERENCE"),
                    policies: serde_json::from_value(json!({"retries": {
                        "max_attempts": 2, "backoff_ms": 1, "on_max_attempts": "fail"
                    }}))
                    .unwrap(),
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "wait".into(),
                    operation: Operation::WaitEvent,
                    input: json!({"eventName": "reference.ready", "correlationKey": "reference", "timeoutMs": 1000})
                        .as_object()
                        .unwrap()
                        .clone(),
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "finish".into(),
                    operation: Operation::from_kind("OBSERVABILITY.REFERENCE"),
                    ..NodeDefinition::default()
                },
                NodeDefinition {
                    id: "refund".into(),
                    operation: Operation::from_kind("OBSERVABILITY.REFERENCE"),
                    ..NodeDefinition::default()
                },
            ],
        );
        document.edges = [("charge", "retry"), ("retry", "wait"), ("wait", "finish")]
            .map(|(from, to)| Edge {
                from: Endpoint::node(from),
                to: Endpoint::node(to),
                on: None,
                when: None,
                error: None,
            })
            .into();
        document
    }

    pub(super) async fn exercise(ports: RuntimePorts, sentinel: &'static str) -> Vec<&'static str> {
        let mut outcomes = Vec::new();
        for (fail, refund_fails, expected) in [
            (false, false, WorkflowStatus::Succeeded),
            (true, true, WorkflowStatus::Failed),
            (true, false, WorkflowStatus::Compensated),
        ] {
            let queue = VolatileJobQueue::new(32);
            let event_bus = VolatileEventBus::new(queue.clone());
            let clock = Arc::new(VolatileClock::default());
            let store = VolatileExecutionStore::new(Some(queue.clone()));
            store.disable_event_delivery();
            let registry = BuiltinOperators::with_builtins().expect("reference operators");
            let mapping = registry
                .descriptor_for(Operation::Mapping.execution_kind().as_ref())
                .expect("mapping descriptor");
            let attempts = Arc::new(AtomicUsize::new(0));
            let node_attempts = Arc::clone(&attempts);
            registry
                .register_task(OperatorRegistration {
                    descriptor: OperatorDescriptor {
                        kind: "OBSERVABILITY.REFERENCE".into(),
                        ..mapping.as_ref().clone()
                    },
                    factory: Arc::new(move || {
                        Box::new(ReferenceNode {
                            spec: NodeDefinition::default(),
                            attempts: Arc::clone(&node_attempts),
                            sentinel,
                        })
                    }),
                })
                .expect("reference operator");
            let engine = Engine::new(Options {
                store,
                queue: queue.clone(),
                registry: Arc::new(registry),
                cache: None,
                clock: Some(clock.clone()),
                id_gen: None,
                ports: RuntimePorts {
                    scheduler: Some(VolatileScheduler::new(queue.clone(), Some(clock))),
                    events: Some(event_bus.clone()),
                    ..ports.clone()
                },
                claim_lease: Duration::from_secs(30),
                owner_id: "observability-reference".into(),
                planner: Default::default(),
            })
            .expect("reference engine");
            let document = Self::document();
            let started = engine
                .start_view_with_options(
                    &NodeContext::new(),
                    document,
                    JsonMap::from_iter([
                        ("sensitive".into(), Value::String(sentinel.into())),
                        ("fail".into(), Value::Bool(fail)),
                        ("refundFails".into(), Value::Bool(refund_fails)),
                    ]),
                    JsonMap::new(),
                    StartOptions::default(),
                )
                .await
                .expect("reference workflow starts");
            let mut observed_wait = false;
            for _ in 0..64 {
                let view = engine
                    .load(&NodeContext::new(), &started.execution)
                    .await
                    .unwrap()
                    .unwrap();
                if view.status.is_terminal() {
                    break;
                }
                if view
                    .nodes
                    .get("wait")
                    .is_some_and(|node| node.status == NodeStatus::Waiting)
                    && !observed_wait
                {
                    observed_wait = true;
                    event_bus
                        .deliver(
                            &NodeContext::new(),
                            "reference.ready",
                            "reference",
                            JsonMap::from_iter([(
                                "sensitive".into(),
                                Value::String(sentinel.into()),
                            )]),
                        )
                        .await
                        .expect("reference event");
                }
                let mut jobs = queue.receive_batch(&NodeContext::new(), 32).await.unwrap();
                jobs.sort_by_key(|delivery| {
                    matches!(
                        &delivery.job.kind,
                        JobKind::Wake {
                            reason: WakeReason::Timer,
                            ..
                        }
                    )
                });
                assert!(
                    !jobs.is_empty(),
                    "reference workflow stalled: {:?}",
                    view.status
                );
                for delivery in jobs {
                    engine
                        .handle_job(&NodeContext::new(), delivery.job)
                        .await
                        .unwrap();
                }
            }
            let finished = engine
                .load(&NodeContext::new(), &started.execution)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(finished.status, expected, "{:?}", finished.nodes);
            assert!(observed_wait);
            assert_eq!(attempts.load(Ordering::Relaxed), 2);
            assert_eq!(finished.nodes["retry"].attempts, 2);
            if expected == WorkflowStatus::Compensated {
                assert_eq!(finished.nodes["finish"].status, NodeStatus::Failed);
                assert_eq!(finished.nodes["charge"].status, NodeStatus::Compensated);
                assert_eq!(finished.nodes["refund"].status, NodeStatus::Succeeded);
            }
            let context = NodeContext::new().with_execution(
                &finished.execution,
                "reference-log",
                &Default::default(),
            );
            ports
                .emit_log(
                    &context,
                    EmitLogRequest {
                        level: LogLevel::Info,
                        message: "reference workflow finished".into(),
                        fields: JsonMap::from_iter([(
                            "code".into(),
                            Value::String(expected.as_str().into()),
                        )]),
                        node_id: None,
                        on_replay: false,
                        replaying: false,
                    },
                )
                .await;
            outcomes.push(expected.as_str());
        }
        outcomes
    }
}

struct ReferenceNode {
    spec: NodeDefinition,
    attempts: Arc<AtomicUsize>,
    sentinel: &'static str,
}

#[async_trait::async_trait]
impl NodeOperator for ReferenceNode {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        _context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        if input.node.id == "retry" && self.attempts.fetch_add(1, Ordering::Relaxed) == 0 {
            return Err(Error::Classified(Box::new(NodeFailure::new(
                ErrorCode::NodeFailed,
                self.sentinel,
                FailureBehavior::Retry {
                    next_delay_ms: Some(1),
                },
            ))));
        }
        if (input.node.id == "finish" && input.event().get("fail") == Some(&Value::Bool(true)))
            || (input.node.id == "refund"
                && input.event().get("refundFails") == Some(&Value::Bool(true)))
        {
            return Err(Error::Classified(Box::new(NodeFailure::new(
                ErrorCode::NodeFailed,
                self.sentinel,
                FailureBehavior::Fail,
            ))));
        }
        Ok(Output::default().into_outcome())
    }
}

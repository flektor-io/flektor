use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::application::operators::BuiltinOperators;
use crate::application::operators::schema::task_rules;
use crate::contracts::ports::{
    EffectClass, EffectDeclaration, Error as OperatorError, NodeFactory, NodeOperator, NodeRuntime,
    OperatorDescriptor, OperatorRegistration, Registry, RuntimePorts,
};
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::node::{NodeDefinition, Operation, ResolvedInput, RunOutcome};
use crate::execute::lookup_factory;
use crate::local::volatile::VolatileStateStore;
use crate::policy::admission::{AdmissionConfig, AdmissionController, ResourceRequest};
use crate::worker::slot::DeliverySlot;

const SLOT_PROBE: &str = "ACME.TEST:SLOT_PROBE";
const BOUNDED_WAIT: Duration = Duration::from_secs(5);

struct ParallelProbe {
    controller: Arc<AdmissionController>,
    external_waiting: Notify,
    external_gate: Notify,
    permits_seen_while_suspended: AtomicUsize,
    permits_seen_by_sibling: AtomicUsize,
}

struct SlotProbeOperator {
    spec: NodeDefinition,
    probe: Arc<ParallelProbe>,
}

#[async_trait]
impl NodeOperator for SlotProbeOperator {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, OperatorError> {
        let external = matches!(
            input.values.get("role"),
            Some(Value::String(role)) if role == "external"
        ) || input.values.get("role") == Some(&json!(0));
        if external {
            if let Some(slot) = &context.executor_slot {
                slot.suspend();
            }
            self.probe
                .permits_seen_while_suspended
                .store(self.probe.controller.permits_in_use(), Ordering::SeqCst);
            self.probe.external_waiting.notify_one();
            self.probe.external_gate.notified().await;
            if let Some(slot) = &context.executor_slot {
                slot.resume().await;
            }
        } else {
            self.probe.external_waiting.notified().await;
            self.probe
                .permits_seen_by_sibling
                .store(self.probe.controller.permits_in_use(), Ordering::SeqCst);
            self.probe.external_gate.notify_one();
        }
        Ok(RunOutcome::complete(input.values))
    }
}

struct ParallelHarness {
    controller: Arc<AdmissionController>,
    probe: Arc<ParallelProbe>,
    context: NodeContext,
    runtime: NodeRuntime,
}

impl ParallelHarness {
    async fn new() -> Self {
        let controller =
            AdmissionController::new(AdmissionConfig::fixed(1)).expect("admission controller");
        let permit = controller
            .acquire(&CancellationToken::new(), ResourceRequest::default())
            .await
            .expect("delivery permit");
        let probe = Arc::new(ParallelProbe {
            controller: Arc::clone(&controller),
            external_waiting: Notify::new(),
            external_gate: Notify::new(),
            permits_seen_while_suspended: AtomicUsize::new(usize::MAX),
            permits_seen_by_sibling: AtomicUsize::new(usize::MAX),
        });
        let mut context = NodeContext::new();
        context.execution.execution =
            ExecutionRef::new("parallel-slot", "run-0").expect("execution");
        context.execution.workflow_id = "parallel-slot".into();
        context.execution.namespace = "tests".into();
        context.execution.environment = "local".into();
        context.execution.invocation_id = "node:0:control".into();
        context.executor_slot = Some(DeliverySlot::new(Arc::clone(&controller), permit));
        let runtime = NodeRuntime {
            ports: RuntimePorts {
                state: Some(VolatileStateStore::new()),
                ..RuntimePorts::default()
            },
            registry: Some(Self::registry(Arc::clone(&probe))),
            ..NodeRuntime::default()
        };
        Self {
            controller,
            probe,
            context,
            runtime,
        }
    }

    fn registry(probe: Arc<ParallelProbe>) -> Arc<dyn Registry> {
        let registry = BuiltinOperators::with_builtins().expect("built-in registry");
        let spec = NodeDefinition {
            id: "probe".into(),
            operation: Operation::Custom(SLOT_PROBE.into()),
            ..NodeDefinition::default()
        };
        let factory: NodeFactory = Arc::new(move || {
            Box::new(SlotProbeOperator {
                spec: spec.clone(),
                probe: Arc::clone(&probe),
            })
        });
        let object_schema = json!({"type": "object"})
            .as_object()
            .cloned()
            .unwrap_or_default();
        registry
            .register_task(OperatorRegistration {
                descriptor: OperatorDescriptor {
                    kind: SLOT_PROBE.into(),
                    schema_version: 1,
                    label: "Slot probe test operator".into(),
                    description: "Test operator that suspends or observes the executor slot".into(),
                    category: "test".into(),
                    config_schema: object_schema.clone(),
                    output_schema: object_schema,
                    graph_rules: task_rules(false),
                    effect: Some(EffectDeclaration::fixed(EffectClass::Idempotent)),
                    ..OperatorDescriptor::default()
                },
                factory,
            })
            .expect("register slot probe operator");
        Arc::new(registry)
    }

    async fn run(&self, operation: Operation, input: Value) -> RunOutcome {
        let node = NodeDefinition {
            id: "control".into(),
            operation,
            input: input.as_object().cloned().unwrap_or_default(),
            ..NodeDefinition::default()
        };
        let factory = lookup_factory(self.runtime.registry.as_deref().expect("registry"), &node)
            .expect("control factory");
        let resolved = ResolvedInput {
            node: Arc::new(node.clone()),
            values: node.input.clone(),
            ..ResolvedInput::default()
        };
        timeout(
            BOUNDED_WAIT,
            factory().run(&self.context, resolved, &self.runtime),
        )
        .await
        .expect("parallel body completes")
        .expect("parallel body succeeds")
    }

    fn body(role: &str) -> Value {
        json!([{
            "id": "probe",
            "operation": SLOT_PROBE,
            "input": {"role": role}
        }])
    }
}

#[tokio::test]
async fn parallel_for_each_body_keeps_the_delivery_permit() {
    // Arrange
    let harness = ParallelHarness::new().await;
    let input = json!({
        "items": ["external", "sibling"],
        "as": "item",
        "max_concurrency": 2,
        "body": ParallelHarness::body("@item")
    });

    // Act
    let outcome = harness.run(Operation::ForEach, input).await;

    // Assert
    assert!(matches!(outcome, RunOutcome::Complete(_)));
    assert_eq!(
        harness.probe.permits_seen_by_sibling.load(Ordering::SeqCst),
        1
    );
    assert_eq!(harness.controller.permits_in_use(), 1);
}

#[tokio::test]
async fn parallel_batch_body_keeps_the_delivery_permit() {
    // Arrange
    let harness = ParallelHarness::new().await;
    let input = json!({
        "items": ["first", "second"],
        "batch_size": 1,
        "max_concurrency": 2,
        "body": ParallelHarness::body("@item.batch_index")
    });

    // Act
    let outcome = harness.run(Operation::Batch, input).await;

    // Assert
    assert!(matches!(outcome, RunOutcome::Complete(_)));
    assert_eq!(
        harness.probe.permits_seen_by_sibling.load(Ordering::SeqCst),
        1
    );
    assert_eq!(harness.controller.permits_in_use(), 1);
}

#[tokio::test]
async fn sequential_for_each_body_releases_the_delivery_permit() {
    // Arrange
    let harness = ParallelHarness::new().await;
    harness.probe.external_gate.notify_one();
    let input = json!({
        "items": ["external"],
        "as": "item",
        "max_concurrency": 1,
        "body": ParallelHarness::body("@item")
    });

    // Act
    let outcome = harness.run(Operation::ForEach, input).await;

    // Assert
    assert!(matches!(outcome, RunOutcome::Complete(_)));
    assert_eq!(
        harness
            .probe
            .permits_seen_while_suspended
            .load(Ordering::SeqCst),
        0
    );
    assert_eq!(harness.controller.permits_in_use(), 1);
}

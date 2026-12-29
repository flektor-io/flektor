use std::collections::HashMap;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;

use crate::application::plan::DeferredInput;
use crate::contracts::ports::NodeRuntime;
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::expressions::{
    Env, Environment, ExpressionResolver, ReferenceSet, StatusLookup,
};
use crate::domain::node::{
    ExecutionSnapshot, NodeDefinition, NodeExecutionState, Output, ResolvedInput, RunOutcome,
};
use crate::domain::utils::JsonMap;
use crate::execute::executor::{materialize_node_secrets, resolve_circuit_breaker_key};
use crate::execute::{execute_with_resilience, lookup_factory};

/// Steps that a control node runs inside its own attempt.
///
/// Every step resolves its input like a workflow node does. It also reads the element of each
/// enclosing loop and the outputs of the steps that ran before it in the same iteration.
pub(crate) struct InlineBody<'a> {
    runtime: &'a NodeRuntime,
    steps: &'a [Value],
    binding: &'a str,
    input: &'a ResolvedInput,
    environment: Environment,
}

/// Values that belong to one pass over the steps of a body.
pub(crate) struct Iteration {
    pub(crate) variables: JsonMap,
    pub(crate) outputs: HashMap<String, Value>,
    pub(crate) last: Value,
    item: Value,
}

impl Iteration {
    /// Moves to the next element and keeps the variables and outputs of the previous pass.
    pub(crate) fn start_at(&mut self, item: Value) {
        self.last.clone_from(&item);
        self.item = item;
    }
}

/// Outputs of the steps of the current iteration, in front of those of the workflow nodes.
struct StepOutputs<'a> {
    nodes: &'a HashMap<String, String>,
    steps: &'a HashMap<String, Value>,
}

impl StatusLookup for StepOutputs<'_> {
    fn status(&self, name: &str) -> String {
        if self.steps.contains_key(name) {
            return NodeExecutionState::Succeeded.to_string();
        }
        self.nodes.get(name).cloned().unwrap_or_default()
    }

    fn node_output(&self, name: &str) -> Option<&Value> {
        self.steps.get(name)
    }
}

/// Definition of a body step, next to the input of the node that declares it.
pub(crate) struct StepInput<'a> {
    pub(crate) step: &'a NodeDefinition,
    pub(crate) source: &'a ResolvedInput,
}

impl StepInput<'_> {
    /// Resolves the step input as the planner resolves the input of a workflow node.
    pub(crate) fn resolve(
        &self,
        context: &NodeContext,
        environment: &Env<'_>,
        snapshot: Arc<ExecutionSnapshot>,
    ) -> Result<ResolvedInput, CoreError> {
        let mut eager = match self.source.secret_scope.as_deref() {
            Some(scope) => materialize_node_secrets(self.step, scope),
            None => self.step.input.clone(),
        };
        let deferred = DeferredInput::take(&self.step.operation, &mut eager);
        let resolved = ExpressionResolver::resolve_owned(&Value::Object(eager), environment)
            .map_err(|error| CoreError::Message {
                message: error.detail(),
            })?;
        let Value::Object(mut values) = resolved else {
            return Err(CoreError::Message {
                message: "step input must resolve to an object".into(),
            });
        };
        deferred.restore(&mut values)?;
        let circuit_breaker_key = resolve_circuit_breaker_key(self.step, &snapshot, context)?;
        Ok(ResolvedInput {
            node: Arc::new(self.step.clone()),
            values,
            snapshot,
            cache_generation: self.source.cache_generation,
            expression_function_declarations: self.source.expression_function_declarations.clone(),
            circuit_breaker_key,
            secret_scope: self.source.secret_scope.clone(),
            ..ResolvedInput::default()
        })
    }
}

impl<'a> InlineBody<'a> {
    /// Prepares the steps of the node that `input` belongs to.
    ///
    /// `binding` is the name that the steps give to the current element.
    pub(crate) fn new(
        context: &NodeContext,
        runtime: &'a NodeRuntime,
        input: &'a ResolvedInput,
        steps: &'a [Value],
        binding: &'a str,
    ) -> Self {
        Self {
            runtime,
            steps,
            binding,
            input,
            environment: Environment::for_input(input, &context.execution),
        }
    }

    /// Starts an iteration over `item`.
    pub(crate) fn iteration(&self, item: Value) -> Iteration {
        Iteration {
            variables: self.environment.variables.clone(),
            outputs: HashMap::new(),
            last: item.clone(),
            item,
        }
    }

    /// Evaluates a condition with the values that a step of `iteration` reads.
    pub(crate) fn evaluate(
        &self,
        iteration: &Iteration,
        condition: &Value,
    ) -> Result<bool, String> {
        self.with_environment(iteration, |environment| {
            ExpressionResolver::evaluate(condition, environment)
        })
        .map_err(|error| error.detail())
    }

    /// Runs the steps in order and leaves the output of the last one in `iteration`.
    pub(crate) async fn run(
        &self,
        context: &NodeContext,
        iteration: &mut Iteration,
    ) -> Result<(), String> {
        for raw in self.steps {
            if context.cancellation.is_cancelled() {
                return Err("inline control body cancelled".into());
            }
            let step = NodeDefinition::deserialize(raw)
                .map_err(|_| "a body step must be a node with id, operation, and input")?;
            let id = step.id.clone();
            let output = self
                .run_step(&context.nested(&id), iteration, step)
                .await
                .map_err(|error| ["step \"", id.as_str(), "\": ", error.as_str()].concat())?;
            output.variables.apply_to(&mut iteration.variables);
            iteration.last = Value::Object(output.values);
            iteration.outputs.insert(id, iteration.last.clone());
        }
        Ok(())
    }

    async fn run_step(
        &self,
        context: &NodeContext,
        iteration: &Iteration,
        step: NodeDefinition,
    ) -> Result<Output, String> {
        let registry = self
            .runtime
            .registry
            .as_ref()
            .ok_or("inline control body requires a runtime registry")?;
        let factory = lookup_factory(registry.as_ref(), &step).map_err(|error| error.detail())?;
        let input = self.step_input(context, iteration, &step)?;
        let (outcome, _attempt, error) =
            execute_with_resilience(context, factory, &step, input, self.runtime).await;
        if let Some(error) = error {
            return Err(error);
        }
        match outcome {
            RunOutcome::Complete(output) => Ok(output),
            RunOutcome::CompleteWithState {
                output,
                state_mutation,
            } => {
                self.runtime
                    .durable_ports()
                    .map_err(|error| error.detail())?
                    .state()
                    .ok_or("StateStorePort is required to write state from a body")?
                    .apply(context, state_mutation)
                    .await
                    .map_err(|error| error.detail())?;
                Ok(output)
            }
            RunOutcome::ContinueAsNew(_) => {
                Err("inline control body cannot continue_as_new independently".into())
            }
            RunOutcome::Suspend(_) | RunOutcome::SuspendWithExtensionState { .. } => {
                Err("inline control body cannot suspend independently".into())
            }
            RunOutcome::Control(_) => Err("inline control body cannot start nested control".into()),
        }
    }

    fn step_input(
        &self,
        context: &NodeContext,
        iteration: &Iteration,
        step: &NodeDefinition,
    ) -> Result<ResolvedInput, String> {
        let snapshot = Arc::new(self.step_snapshot(iteration, step));
        self.with_environment(iteration, |environment| {
            StepInput {
                step,
                source: self.input,
            }
            .resolve(context, environment, snapshot)
        })
        .map_err(|error| error.detail())
    }

    /// Returns what the step can read, with the outputs and errors that its input refers to.
    fn step_snapshot(&self, iteration: &Iteration, step: &NodeDefinition) -> ExecutionSnapshot {
        let outer = &self.input.snapshot;
        let references = ReferenceSet::collect_node_output_refs_in_map(&step.input);
        let mut item_bindings = outer.item_bindings.clone();
        item_bindings.insert(self.binding.to_owned(), iteration.item.clone());
        let mut node_statuses = outer.node_statuses.clone();
        node_statuses.extend(
            iteration
                .outputs
                .keys()
                .map(|name| (name.clone(), NodeExecutionState::Succeeded)),
        );
        ExecutionSnapshot {
            strict_null_comparisons: outer.strict_null_comparisons,
            event: Arc::clone(&outer.event),
            context: Arc::clone(&outer.context),
            config: outer.config.clone(),
            consts: outer.consts.clone(),
            variables: iteration.variables.clone(),
            node_cache: outer.node_cache.clone(),
            extensions_state: outer.extensions_state.clone(),
            node_outputs: references
                .iter()
                .filter_map(|name| {
                    let output = match iteration.outputs.get(name) {
                        Some(output) => output.as_object(),
                        None => outer.node_outputs.get(name),
                    };
                    Some((name.clone(), output?.clone()))
                })
                .collect(),
            node_statuses,
            node_errors: references
                .iter()
                .filter_map(|name| Some((name.clone(), outer.node_errors.get(name)?.clone())))
                .collect(),
            item: Some(iteration.item.clone()),
            item_bindings,
        }
    }

    fn with_environment<T>(
        &self,
        iteration: &Iteration,
        evaluate: impl FnOnce(&Env<'_>) -> T,
    ) -> T {
        let statuses = StepOutputs {
            nodes: &self.environment.node_status,
            steps: &iteration.outputs,
        };
        let mut item_bindings = self.environment.item_bindings.clone();
        item_bindings.insert(self.binding.to_owned(), iteration.item.clone());
        evaluate(&Env {
            statuses: &statuses,
            variables: &iteration.variables,
            item: Some(&iteration.item),
            item_bindings: &item_bindings,
            ..self.environment.as_env()
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{BuiltinRegistry, OperatorRegistry};
    use crate::domain::node::{ContinueAsNew, ControlRequest};
    use std::slice::from_ref as SliceFromRef;
    use std::time::Duration as TimeDuration;

    use crate::application::operators::BuiltinOperators;
    use crate::contracts::ports::{Error, NodeFactory, NodeOperator, Registry};
    use crate::domain::error::CoreError;
    use crate::domain::node::ExecutionSnapshot;
    use crate::domain::node::{Operation, SuspendRequest};
    use crate::domain::runtime::{SecretScope, SecretString};
    use crate::domain::utils::JsonMap;
    use crate::execute::inline::{
        Arc, HashMap, InlineBody, NodeContext, NodeDefinition, NodeRuntime, ResolvedInput,
        RunOutcome, Value,
    };
    use async_trait::async_trait;
    use serde_json::json;
    use std::sync::OnceLock;

    struct OutcomeRegistry {
        base: BuiltinRegistry,
        outcome: RunOutcome,
    }

    impl Registry for OutcomeRegistry {
        fn register(&self, kind: &str, factory: NodeFactory) -> Result<(), CoreError> {
            self.base.register(kind, factory)
        }

        fn lookup(&self, _kind: &str) -> Option<NodeFactory> {
            let outcome = self.outcome.clone();
            Some(Arc::new(move || {
                Box::new(OutcomeNode {
                    outcome: outcome.clone(),
                })
            }))
        }

        fn as_operator_registry(&self) -> &dyn OperatorRegistry {
            &self.base
        }
    }

    struct OutcomeNode {
        outcome: RunOutcome,
    }

    #[async_trait]
    impl NodeOperator for OutcomeNode {
        fn spec(&self) -> &NodeDefinition {
            static SPEC: OnceLock<NodeDefinition> = OnceLock::new();
            SPEC.get_or_init(|| NodeDefinition {
                id: "inline".into(),
                operation: Operation::Mapping,
                ..NodeDefinition::default()
            })
        }

        async fn run(
            &self,
            _context: &NodeContext,
            _input: ResolvedInput,
            _runtime: &NodeRuntime,
        ) -> Result<RunOutcome, Error> {
            Ok(self.outcome.clone())
        }
    }

    fn mapping_runtime() -> NodeRuntime {
        let registry = BuiltinOperators::with_builtins().unwrap();
        NodeRuntime {
            registry: Some(Arc::new(registry)),
            ..NodeRuntime::default()
        }
    }

    fn outcome_runtime(outcome: RunOutcome) -> NodeRuntime {
        NodeRuntime {
            registry: Some(Arc::new(OutcomeRegistry {
                base: BuiltinOperators::with_builtins().unwrap(),
                outcome,
            })),
            ..NodeRuntime::default()
        }
    }

    fn raw_node() -> Value {
        json!({"id": "inline", "operation": "MAPPING"})
    }

    async fn run_inline_body(
        context: &NodeContext,
        runtime: &NodeRuntime,
        body: &[Value],
        binding: &str,
        item: &Value,
    ) -> Result<Value, String> {
        run_with(
            context,
            runtime,
            &ResolvedInput::default(),
            body,
            binding,
            item,
        )
        .await
    }

    async fn run_with(
        context: &NodeContext,
        runtime: &NodeRuntime,
        input: &ResolvedInput,
        body: &[Value],
        binding: &str,
        item: &Value,
    ) -> Result<Value, String> {
        let body = InlineBody::new(context, runtime, input, body, binding);
        let mut iteration = body.iteration(item.clone());
        body.run(context, &mut iteration).await?;
        Ok(iteration.last)
    }

    fn object(value: &Value) -> JsonMap {
        value.as_object().cloned().expect("object")
    }

    #[tokio::test]
    async fn a_step_reads_the_workflow_the_element_and_the_steps_before_it() {
        // Arrange
        let input = ResolvedInput {
            snapshot: Arc::new(ExecutionSnapshot {
                event: Arc::new(object(&json!({"tenant": "acme"}))),
                variables: object(&json!({"greeting": "hello"})),
                consts: object(&json!({"channel": "mail"})),
                node_outputs: HashMap::from([("load".into(), object(&json!({"rows": 2})))]),
                ..ExecutionSnapshot::default()
            }),
            ..ResolvedInput::default()
        };
        let body = [
            json!({"id": "first", "operation": "mapping", "input": {"to": "@item.address"}}),
            json!({"id": "second", "operation": "mapping", "input": {
                "to": "@node.first.output.to",
                "tenant": "@event.tenant",
                "greeting": "@variables.greeting",
                "channel": "@consts.channel",
                "rows": "@node.load.output.rows",
                "whole": "@item.entry"
            }}),
        ];
        let item = json!({"address": "notify@example.test"});

        // Act
        let output = run_with(
            &NodeContext::new(),
            &mapping_runtime(),
            &input,
            &body,
            "entry",
            &item,
        )
        .await
        .expect("body completes");

        // Assert
        assert_eq!(
            output,
            json!({
                "to": "notify@example.test", "tenant": "acme", "greeting": "hello",
                "channel": "mail", "rows": 2, "whole": item
            })
        );
    }

    #[tokio::test]
    async fn text_that_looks_like_a_reference_is_never_evaluated_twice() {
        // Arrange
        let input = ResolvedInput {
            snapshot: Arc::new(ExecutionSnapshot {
                event: Arc::new(object(&json!({"token": "private"}))),
                ..ExecutionSnapshot::default()
            }),
            ..ResolvedInput::default()
        };
        let body = [json!({"id": "copy", "operation": "mapping", "input": {"text": "@item.text"}})];

        // Act
        let output = run_with(
            &NodeContext::new(),
            &mapping_runtime(),
            &input,
            &body,
            "entry",
            &json!({"text": "@event.token"}),
        )
        .await
        .expect("body completes");

        // Assert
        assert_eq!(output["text"], "@event.token");
    }

    #[tokio::test]
    async fn a_step_receives_the_secret_and_its_output_hides_it() {
        // Arrange
        let scope = SecretScope::new(HashMap::from([(
            "token".to_string(),
            SecretString::new("s3cr3t-value"),
        )]));
        let input = ResolvedInput {
            secret_scope: Some(Arc::new(scope)),
            ..ResolvedInput::default()
        };
        let body =
            [json!({"id": "copy", "operation": "mapping", "input": {"token": "@secret.token"}})];

        // Act
        let output = run_with(
            &NodeContext::new(),
            &mapping_runtime(),
            &input,
            &body,
            "entry",
            &json!({}),
        )
        .await
        .expect("body completes");

        // Assert
        assert!(output["token"].is_string());
        assert_ne!(output["token"], "@secret.token");
        assert!(!output.to_string().contains("s3cr3t-value"));
    }

    #[tokio::test]
    async fn inline_execution_covers_empty_body_invalid_registry_and_outcome_boundaries() {
        let item = json!({"value": 4});
        let body = vec![json!({
            "id": "inline",
            "operation": "MAPPING",
            "input": {"value": "@item.value"}
        })];
        let output = run_inline_body(
            &NodeContext::new(),
            &mapping_runtime(),
            &body,
            "value",
            &item,
        )
        .await
        .unwrap();
        assert_eq!(output["value"]["value"], 4);
        assert_eq!(
            run_inline_body(&NodeContext::new(), &mapping_runtime(), &[], "value", &item)
                .await
                .unwrap(),
            item
        );
        assert!(
            run_inline_body(
                &NodeContext::new(),
                &NodeRuntime::default(),
                &body,
                "value",
                &item,
            )
            .await
            .unwrap_err()
            .contains("runtime registry")
        );
        assert!(
            run_inline_body(
                &NodeContext::new(),
                &mapping_runtime(),
                &[json!({"invalid": true})],
                "value",
                &item,
            )
            .await
            .unwrap_err()
            .contains("a body step must be a node")
        );

        let outcomes = [
            (
                RunOutcome::ContinueAsNew(ContinueAsNew {
                    next_run_id: "next".into(),
                    event: Value::Null,
                    context: Value::Null,
                    variables: Value::Null,
                    metadata: Value::Null,
                }),
                "continue_as_new",
            ),
            (
                RunOutcome::Suspend(SuspendRequest::Timer {
                    duration: TimeDuration::ZERO,
                }),
                "cannot suspend",
            ),
            (
                RunOutcome::SuspendWithExtensionState {
                    request: SuspendRequest::Timer {
                        duration: TimeDuration::ZERO,
                    },
                    state_patch: Default::default(),
                },
                "cannot suspend",
            ),
            (
                RunOutcome::Control(ControlRequest::StartTry {
                    control_id: "try".into(),
                    parent_node: "parent".into(),
                    body: Vec::new(),
                    compensate: Vec::new(),
                    finally: Vec::new(),
                }),
                "cannot start nested control",
            ),
        ];
        for (outcome, message) in outcomes {
            let error = run_inline_body(
                &NodeContext::new(),
                &outcome_runtime(outcome),
                SliceFromRef(&raw_node()),
                "value",
                &item,
            )
            .await
            .unwrap_err();
            assert!(error.contains(message), "{error}");
        }
    }
}

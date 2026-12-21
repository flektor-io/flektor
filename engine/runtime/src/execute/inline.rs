use std::sync::Arc;

use serde::Deserialize;
use serde_json::{Value, json};

use crate::contracts::ports::NodeRuntime;
use crate::domain::context::NodeContext;
use crate::domain::expressions::{Environment, ExpressionResolver};
use crate::domain::node::{NodeDefinition, ResolvedInput, RunOutcome};
use crate::execute::{execute_with_resilience, lookup_factory};

pub(crate) async fn run_inline_body(
    context: &NodeContext,
    runtime: &NodeRuntime,
    body: &[Value],
    binding: &str,
    item: &Value,
) -> Result<Value, String> {
    let mut last = item.clone();
    for raw in body {
        if context.cancellation.is_cancelled() {
            return Err("inline control body cancelled".into());
        }
        let substituted = substitute_item(raw, binding, item);
        let input = substituted
            .get("input")
            .cloned()
            .unwrap_or_else(|| json!({}));
        last = run_inline_node(context, runtime, &substituted, input).await?;
    }
    Ok(last)
}

pub(crate) async fn run_inline_body_with_environment(
    context: &NodeContext,
    runtime: &NodeRuntime,
    body: &[Value],
    binding: &str,
    item: &Value,
    environment: &mut Environment,
) -> Result<Value, String> {
    let mut last = item.clone();
    for raw in body {
        if context.cancellation.is_cancelled() {
            return Err("inline control body cancelled".into());
        }
        let substituted = substitute_item(raw, binding, item);
        let raw_input = substituted
            .get("input")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let resolved_input = ExpressionResolver::resolve_owned(&raw_input, &environment.as_env())
            .map_err(|error| error.to_string())?;
        let outcome =
            run_inline_node_outcome(context, runtime, &substituted, resolved_input).await?;
        let node_id = substituted
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| "inline node requires an id".to_string())?;
        match outcome {
            RunOutcome::Complete(output) | RunOutcome::CompleteWithState { output, .. } => {
                output.variables.apply_to(&mut environment.variables);
                let value = Value::Object(output.values);
                environment
                    .node_output
                    .insert(node_id.to_owned(), value.clone());
                environment
                    .node_status
                    .insert(node_id.to_owned(), "succeeded".into());
                last = value;
            }
            RunOutcome::ContinueAsNew(_) => {
                return Err("inline control body cannot continue_as_new independently".into());
            }
            RunOutcome::Suspend(_) | RunOutcome::SuspendWithExtensionState { .. } => {
                return Err("inline control body cannot suspend independently".into());
            }
            RunOutcome::Control(_) => {
                return Err("inline control body cannot start nested control".into());
            }
        }
    }
    Ok(last)
}

async fn run_inline_node(
    context: &NodeContext,
    runtime: &NodeRuntime,
    raw: &Value,
    input: Value,
) -> Result<Value, String> {
    match run_inline_node_outcome(context, runtime, raw, input).await? {
        RunOutcome::Complete(output) | RunOutcome::CompleteWithState { output, .. } => {
            Ok(Value::Object(output.values))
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

async fn run_inline_node_outcome(
    context: &NodeContext,
    runtime: &NodeRuntime,
    raw: &Value,
    input: Value,
) -> Result<RunOutcome, String> {
    let mut spec: NodeDefinition = NodeDefinition::deserialize(raw)
        .map_err(|_error| format!("invalid inline node: {error}", error = "<redacted>"))?;
    if let Value::Object(values) = input {
        spec.input = values;
    }
    let registry = runtime
        .registry
        .as_ref()
        .ok_or_else(|| "inline control body requires a runtime registry".to_string())?;
    let factory = lookup_factory(registry.as_ref(), &spec).map_err(|error| error.to_string())?;
    let resolved = ResolvedInput {
        node: Arc::new(spec.clone()),
        values: spec.input.clone(),
        ..ResolvedInput::default()
    };
    let (outcome, _attempt, error) =
        execute_with_resilience(context, factory, &spec, resolved, runtime).await;
    error.map_or(Ok(outcome), Err)
}

pub(crate) fn substitute_item(value: &Value, binding: &str, item: &Value) -> Value {
    match value {
        Value::String(path) if path == &format!("@item.{binding}") || path == "@item" => {
            item.clone()
        }
        Value::String(path) if path.starts_with("@item.") => {
            let mut current = item;
            for part in path.trim_start_matches("@item.").split('.') {
                let Some(next) = current.get(part) else {
                    return Value::Null;
                };
                current = next;
            }
            current.clone()
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|entry| substitute_item(entry, binding, item))
                .collect(),
        ),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| (key.clone(), substitute_item(value, binding, item)))
                .collect(),
        ),
        _ => value.clone(),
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
    use crate::domain::node::{Operation, SuspendRequest};
    use crate::execute::inline::{
        Arc, NodeContext, NodeDefinition, NodeRuntime, ResolvedInput, RunOutcome, Value, json,
        run_inline_body, substitute_item,
    };
    use async_trait::async_trait;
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

    #[test]
    fn item_substitution_handles_scalars_nested_values_missing_paths_and_literals() {
        let item = json!({"account": {"id": 7}, "tags": ["a"]});
        assert_eq!(substitute_item(&json!("@item"), "value", &item), item);
        assert_eq!(
            substitute_item(&json!("@item.value"), "value", &json!(3)),
            3
        );
        assert_eq!(
            substitute_item(&json!("@item.account.id"), "value", &item),
            7
        );
        assert_eq!(
            substitute_item(&json!("@item.account.missing"), "value", &item),
            Value::Null
        );
        assert_eq!(
            substitute_item(
                &json!({"value": "@item.account.id", "items": ["@item"]}),
                "value",
                &item
            ),
            json!({"value": 7, "items": [item]})
        );
        assert_eq!(substitute_item(&json!(true), "value", &item), true);
    }

    #[tokio::test]
    async fn inline_body_substitutes_its_item_binding_without_resolving_outer_references() {
        let item = json!({"address": "notify@example.test"});
        let body = vec![json!({
            "id": "render",
            "operation": "MAPPING",
            "input": {
                "to": "@item.address",
                "workflowValue": "@variables.workflowValue",
                "previousOutput": "@node.previous.output.value"
            }
        })];

        let output = run_inline_body(
            &NodeContext::new(),
            &mapping_runtime(),
            &body,
            "item",
            &item,
        )
        .await
        .expect("inline body completes");

        assert_eq!(output["to"], "notify@example.test");
        assert_eq!(output["workflowValue"], "@variables.workflowValue");
        assert_eq!(output["previousOutput"], "@node.previous.output.value");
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
            .contains("invalid inline node")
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

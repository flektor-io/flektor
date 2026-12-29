//! Validation of the steps declared inside control-node bodies.

use serde::Deserialize;

use crate::contracts::ports::OperatorRegistry;
use crate::domain::error::IssueCollector;
use crate::domain::node::{NodeDefinition, Operation};
use crate::expressions::ReferenceSet;
use crate::plan::ControlPlanCompiler;
use crate::validate::definition::DefinitionValidator;

impl DefinitionValidator<'_> {
    /// Reports body steps that could not run inside their control node.
    pub(super) fn collect_nested_step_issues(
        out: &mut IssueCollector,
        node: &NodeDefinition,
        path: &str,
        registry: &dyn OperatorRegistry,
    ) {
        for step in node.operation.nested_steps(&node.input) {
            let step_path = format!("{path}.{}", step.path);
            let Ok(child) = NodeDefinition::deserialize(step.value) else {
                out.error(
                    step_path,
                    "invalid_body_step",
                    "a body step must be a node with id, operation, and input",
                );
                continue;
            };
            if child.id.trim().is_empty() || !child.type_declared {
                out.error(
                    step_path,
                    "invalid_body_step",
                    "a body step requires a non-empty id and an operation",
                );
                continue;
            }
            let operation = Operation::from_kind(child.operation.kind());
            if !node.operation.runs_body_step(&operation) {
                out.error(
                    format!("{step_path}.operation"),
                    "unsupported_body_step",
                    format!(
                        "a {} body cannot run \"{operation}\"; move that step to a node of the workflow",
                        node.operation
                    ),
                );
                continue;
            }
            Self::check_node_kind(out, &child, &step_path, registry);
            if let Some(retries) = &child.policies.retries {
                Self::check_retry_policy(out, &step_path, retries);
            }
            Self::collect_control_node_issues(out, &child, &step_path);
            if child.operation.is_control_node()
                && let Err(error) = ControlPlanCompiler::compile(&child)
            {
                out.error(
                    format!("{step_path}.input"),
                    "invalid_control_input",
                    error.to_string(),
                );
            }
            Self::collect_nested_step_issues(out, &child, &step_path, registry);
        }
    }

    /// Returns the nodes that a node input reads from outside its own body.
    ///
    /// A body step can read the output of any step that shares its body, so those references do
    /// not name workflow nodes.
    pub(crate) fn external_node_references(node: &NodeDefinition) -> Vec<String> {
        let mut references = ReferenceSet::default();
        references.collect_from_map(&node.input);
        let steps = node.operation.nested_step_ids(&node.input);
        references
            .into_vec()
            .into_iter()
            .filter(|reference| !steps.contains(reference))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::domain::error::IssueCollector;
    use crate::domain::node::{NodeDefinition, Operation};
    use crate::operators::BuiltinOperators;
    use crate::validate::definition::DefinitionValidator;

    fn control(operation: Operation, input: &Value) -> NodeDefinition {
        NodeDefinition {
            id: "control".into(),
            operation,
            input: input.as_object().cloned().expect("input object"),
            ..NodeDefinition::default()
        }
    }

    #[test]
    fn a_step_that_cannot_run_in_a_body_is_reported_at_its_location() {
        // Arrange
        let registry = BuiltinOperators::with_builtins().expect("registry");
        let cases = [
            (Operation::While, "delay", "unsupported_body_step"),
            (Operation::ForEach, "workflow_call", "unsupported_body_step"),
            (Operation::Try, "try", "unsupported_body_step"),
            (
                Operation::Batch,
                "vendor.missing",
                "extension_not_installed",
            ),
        ];

        for (parent, step, code) in cases {
            let node = control(
                parent,
                &json!({"body": [{"id": "step", "operation": step}]}),
            );
            let mut out = IssueCollector::default();

            // Act
            DefinitionValidator::collect_nested_step_issues(&mut out, &node, "nodes[0]", &registry);

            // Assert
            assert!(
                out.contains("nodes[0].input.body[0].operation", code),
                "{step}"
            );
        }
    }

    #[test]
    fn a_try_body_can_wait() {
        // Arrange
        let registry = BuiltinOperators::with_builtins().expect("registry");
        let input =
            json!({"body": [{"id": "pause", "operation": "delay", "input": {"durationMs": 1}}]});
        let node = control(Operation::Try, &input);
        let mut out = IssueCollector::default();

        // Act
        DefinitionValidator::collect_nested_step_issues(&mut out, &node, "nodes[0]", &registry);

        // Assert
        assert!(out.is_empty());
    }

    #[test]
    fn references_between_body_steps_are_not_references_to_workflow_nodes() {
        // Arrange
        let node = control(
            Operation::ForEach,
            &json!({
                "items": "@node.list.output.items",
                "body": [
                    {"id": "first", "operation": "mapping"},
                    {"id": "second", "operation": "mapping", "input": {"value": "@node.first.output"}}
                ]
            }),
        );

        // Act
        let references = DefinitionValidator::external_node_references(&node);

        // Assert
        assert_eq!(references, ["list"]);
    }
}

//! Steps declared inside the input of a control node.

use std::collections::BTreeSet;

use serde::Deserialize;
use serde_json::Value;

use crate::domain::node::{NodeDefinition, Operation};
use crate::domain::utils::JsonMap;

#[derive(Debug, Clone, PartialEq)]
/// One step declared inside the input of a control node.
pub struct NestedStep<'a> {
    /// Location of the step relative to its node, such as `input.body[0]`.
    pub path: String,
    /// Input field that declares the step.
    pub field: &'static str,
    /// Step definition as written in the input.
    pub value: &'a Value,
}

impl Operation {
    /// Returns the input fields that hold steps run by this operation.
    pub fn nested_step_fields(&self) -> &'static [&'static str] {
        match self {
            Self::ForEach | Self::While | Self::Batch | Self::Stream => &["body"],
            Self::Try => &["body", "compensate", "finally"],
            _ => &[],
        }
    }

    /// Returns the input fields that this operation evaluates itself.
    ///
    /// Their references name values that do not exist while the node input is resolved, such as
    /// the current element of a loop or the event that ends a wait.
    pub fn deferred_input_fields(&self) -> &'static [&'static str] {
        match self {
            Self::WaitEvent => &["match"],
            Self::Assert => &["condition"],
            Self::While => &["condition", "body"],
            _ => self.nested_step_fields(),
        }
    }

    /// Returns the steps declared in the input of this operation, in authoring order.
    pub fn nested_steps<'a>(&self, input: &'a JsonMap) -> Vec<NestedStep<'a>> {
        self.nested_step_fields()
            .iter()
            .filter_map(|field| Some((*field, input.get(*field)?.as_array()?)))
            .flat_map(|(field, entries)| {
                entries
                    .iter()
                    .enumerate()
                    .filter_map(move |(index, entry)| {
                        let path = format!("input.{field}[{index}]");
                        if field == "compensate" {
                            return entry.get("with").map(|value| NestedStep {
                                path: format!("{path}.with"),
                                field,
                                value,
                            });
                        }
                        Some(NestedStep {
                            path,
                            field,
                            value: entry,
                        })
                    })
            })
            .collect()
    }

    /// Returns the ids of the steps declared in the input of this operation, at any depth.
    pub fn nested_step_ids(&self, input: &JsonMap) -> BTreeSet<String> {
        let mut ids = BTreeSet::new();
        for step in self.nested_steps(input) {
            let text = |field: &str| step.value.get(field).and_then(Value::as_str);
            ids.extend(text("id").map(str::to_owned));
            if let Some(kind) = text("operation")
                && let Some(input) = step.value.get("input").and_then(Value::as_object)
            {
                let operation = Self::from_kind(kind.strip_prefix("core.").unwrap_or(kind));
                ids.extend(operation.nested_step_ids(input));
            }
        }
        ids
    }

    /// Returns whether an input field of this operation can read the current element as `@item`.
    pub fn binds_item(&self, field: &str) -> bool {
        match self {
            Self::ForEach | Self::Batch | Self::Stream => field == "body",
            Self::While => matches!(field, "condition" | "body"),
            _ => false,
        }
    }

    /// Returns whether a body of this operation can run a step of kind `step`.
    ///
    /// A `try` persists every step, so its steps can wait. The other bodies run inside one
    /// attempt of their node and cannot suspend on their own.
    pub fn runs_body_step(&self, step: &Self) -> bool {
        match step {
            Self::Try | Self::Stream | Self::ContinueAsNew | Self::End => false,
            Self::WaitEvent
            | Self::Delay
            | Self::HumanTask
            | Self::WaitCallback
            | Self::WorkflowCall => *self == Self::Try,
            _ => true,
        }
    }

    /// Replaces every step declared in the input of this operation.
    ///
    /// # Errors
    ///
    /// Returns the first error reported by `rewrite`, which receives the step location relative to
    /// its node and the step definition.
    pub fn rewrite_nested_steps<E>(
        &self,
        input: &mut JsonMap,
        mut rewrite: impl FnMut(&str, &Value) -> Result<Value, E>,
    ) -> Result<(), E> {
        for field in self.nested_step_fields() {
            let Some(entries) = input.get_mut(*field).and_then(Value::as_array_mut) else {
                continue;
            };
            for (index, entry) in entries.iter_mut().enumerate() {
                let path = format!("input.{field}[{index}]");
                if *field == "compensate" {
                    if let Some(step) = entry.get_mut("with") {
                        *step = rewrite(&format!("{path}.with"), step)?;
                    }
                } else {
                    *entry = rewrite(&path, entry)?;
                }
            }
        }
        Ok(())
    }
}

impl NodeDefinition {
    /// Returns every step that runs inside this node, at any depth, with its relative location.
    ///
    /// Entries that are not valid step definitions are left out. Validation reports them.
    pub fn body_nodes(&self) -> Vec<(String, Self)> {
        let mut nodes = Vec::new();
        for step in self.operation.nested_steps(&self.input) {
            let Ok(node) = Self::deserialize(step.value) else {
                continue;
            };
            let children = node.body_nodes();
            let path = step.path;
            nodes.push((path.clone(), node));
            nodes.extend(
                children
                    .into_iter()
                    .map(|(child, node)| (format!("{path}.{child}"), node)),
            );
        }
        nodes
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::domain::node::{NodeDefinition, Operation};
    use crate::domain::utils::JsonMap;

    #[test]
    fn step_ids_include_the_steps_of_a_nested_loop() {
        // Arrange
        let input = json!({"body": [
            {"id": "outer", "operation": "core.for_each", "input": {
                "body": [{"id": "inner", "operation": "core.mapping"}]
            }},
            {"id": "last", "operation": "mapping"}
        ]});

        // Act
        let ids = Operation::Batch.nested_step_ids(input.as_object().expect("input"));

        // Assert
        assert_eq!(
            ids.into_iter().collect::<Vec<_>>(),
            ["inner", "last", "outer"]
        );
        assert!(Operation::While.binds_item("condition"));
        assert!(!Operation::ForEach.binds_item("items"));
    }

    #[test]
    fn body_nodes_include_the_steps_of_a_nested_loop_with_their_location() {
        // Arrange
        let node: NodeDefinition = serde_json::from_value(json!({
            "id": "guard", "operation": "try", "input": {"body": [
                {"id": "loop", "operation": "for_each", "input": {
                    "body": [{"id": "inner", "operation": "mapping"}]
                }}
            ]}
        }))
        .expect("node");

        // Act
        let nodes = node.body_nodes();

        // Assert
        let located = nodes
            .iter()
            .map(|(path, node)| (path.as_str(), node.id.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(
            located,
            [
                ("input.body[0]", "loop"),
                ("input.body[0].input.body[0]", "inner"),
            ]
        );
    }

    fn saga() -> JsonMap {
        json!({
            "body": [{"id": "charge"}],
            "compensate": [{"for": "charge", "with": {"id": "refund"}}, {"for": "other"}],
            "finally": [{"id": "audit"}]
        })
        .as_object()
        .cloned()
        .expect("input object")
    }

    #[test]
    fn a_try_node_lists_the_steps_of_each_phase_with_their_location() {
        // Arrange
        let input = saga();

        // Act
        let steps = Operation::Try.nested_steps(&input);

        // Assert
        let located = steps
            .iter()
            .map(|step| (step.path.as_str(), step.value["id"].as_str()))
            .collect::<Vec<_>>();
        assert_eq!(
            located,
            [
                ("input.body[0]", Some("charge")),
                ("input.compensate[0].with", Some("refund")),
                ("input.finally[0]", Some("audit")),
            ]
        );
    }

    #[test]
    fn a_rewrite_visits_the_same_steps_that_the_operation_lists() {
        // Arrange
        let mut input = saga();
        let listed = Operation::Try
            .nested_steps(&input)
            .into_iter()
            .map(|step| step.path)
            .collect::<Vec<_>>();
        let mut visited = Vec::new();

        // Act
        let result = Operation::Try.rewrite_nested_steps(&mut input, |path, _| {
            visited.push(path.to_owned());
            Ok::<Value, ()>(json!("step"))
        });

        // Assert
        assert_eq!(result, Ok(()));
        assert_eq!(visited, listed);
        assert_eq!(input["body"], json!(["step"]));
        assert_eq!(
            input["compensate"][0],
            json!({"for": "charge", "with": "step"})
        );
    }

    #[test]
    fn an_operation_without_steps_lists_none() {
        // Arrange
        let input = saga();

        // Act
        let steps = Operation::Mapping.nested_steps(&input);

        // Assert
        assert!(steps.is_empty());
        assert_eq!(Operation::WaitEvent.deferred_input_fields(), ["match"]);
    }
}

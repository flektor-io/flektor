use std::collections::BTreeSet;

use serde_json::Value;

use crate::domain::error::CoreError;
use crate::domain::node::Operation;
use crate::domain::utils::JsonMap;
use crate::expressions::{AtReference, ReferenceKind};

/// Input fields held back from input resolution because their operation evaluates them itself.
#[derive(Default)]
pub struct DeferredInput {
    fields: Vec<(&'static str, Value)>,
    output_map: Option<Value>,
}

impl DeferredInput {
    /// Moves the deferred fields of `operation` out of `input`.
    pub fn take(operation: &Operation, input: &mut JsonMap) -> Self {
        let fields = operation
            .deferred_input_fields()
            .iter()
            .filter_map(|field| input.remove(*field).map(|value| (*field, value)))
            .collect();
        // `output.map` reads the result of the call, so it is evaluated after WORKFLOW_CALL
        // returns and must not count as a scheduling dependency of the call node.
        let output_map = (*operation == Operation::WorkflowCall)
            .then(|| {
                let output = input.get_mut("output")?.as_object_mut()?;
                let map = output.remove("map")?;
                if output.is_empty() {
                    input.remove("output");
                }
                Some(map)
            })
            .flatten();
        Self { fields, output_map }
    }

    /// Returns the deferred values that the operation reads during its own execution.
    pub fn values(&self) -> impl Iterator<Item = &Value> {
        self.fields.iter().map(|(_, value)| value)
    }

    /// Puts the deferred fields back, unevaluated, next to the resolved values.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::Message`] when the resolved `output` of a workflow call is not an
    /// object.
    pub fn restore(self, values: &mut JsonMap) -> Result<(), CoreError> {
        for (field, value) in self.fields {
            values.insert(field.into(), value);
        }
        if let Some(map) = self.output_map {
            values
                .entry("output")
                .or_insert_with(|| Value::Object(JsonMap::new()))
                .as_object_mut()
                .ok_or_else(|| CoreError::Message {
                    message: "WORKFLOW_CALL output must resolve to an object".into(),
                })?
                .insert("map".into(), map);
        }
        Ok(())
    }
}

/// Names of the nodes whose data an input reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct InputDependencies {
    pub(crate) outputs: BTreeSet<String>,
    pub(crate) errors: BTreeSet<String>,
}

impl InputDependencies {
    /// Collects the nodes read by the eager fields and by the deferred fields of an input.
    pub(crate) fn of(eager: &JsonMap, deferred: &DeferredInput) -> Self {
        let mut dependencies = Self::default();
        eager
            .values()
            .chain(deferred.values())
            .for_each(|value| dependencies.collect(value));
        dependencies
    }

    fn collect(&mut self, value: &Value) {
        match value {
            Value::String(text) if text.trim_start().starts_with("@node.") => {
                let Ok(reference) = AtReference::parse(text) else {
                    return;
                };
                let names = match reference.kind {
                    ReferenceKind::NodeOutput => &mut self.outputs,
                    ReferenceKind::NodeError => &mut self.errors,
                    _ => return,
                };
                names.extend(reference.node.map(str::to_owned));
            }
            Value::Array(items) => items.iter().for_each(|item| self.collect(item)),
            Value::Object(fields) => fields.values().for_each(|field| self.collect(field)),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::domain::node::Operation;
    use crate::plan::deferred_input::{DeferredInput, InputDependencies};

    #[test]
    fn dependencies_cover_outputs_and_errors_of_eager_and_deferred_fields() {
        // Arrange
        let mut input = json!({
            "items": "@node.list.output.items",
            "body": [{"id": "a", "input": {"why": "@node.failed.error.code", "at": "@event.at"}}]
        })
        .as_object()
        .cloned()
        .expect("input object");
        let deferred = DeferredInput::take(&Operation::ForEach, &mut input);

        // Act
        let dependencies = InputDependencies::of(&input, &deferred);

        // Assert
        assert_eq!(dependencies.outputs, ["list".to_string()].into());
        assert_eq!(dependencies.errors, ["failed".to_string()].into());
    }

    #[test]
    fn deferred_fields_are_held_back_and_restored_unchanged() {
        // Arrange
        let cases = [
            (
                Operation::ForEach,
                json!({"items": [1], "body": [{"id": "a", "input": "@item"}]}),
                json!({"items": [1]}),
            ),
            (
                Operation::Try,
                json!({"body": [], "compensate": [], "finally": []}),
                json!({}),
            ),
            (
                Operation::WorkflowCall,
                json!({"workflow": "child", "output": {"map": {"a": "@node.call.output.b"}}}),
                json!({"workflow": "child"}),
            ),
            (
                Operation::Mapping,
                json!({"body": "@event.x"}),
                json!({"body": "@event.x"}),
            ),
        ];

        for (operation, input, expected) in cases {
            let mut values = input.as_object().cloned().expect("input object");

            // Act
            let deferred = DeferredInput::take(&operation, &mut values);
            let eager = Value::Object(values.clone());
            deferred.restore(&mut values).expect("restored input");

            // Assert
            assert_eq!(eager, expected, "{operation}");
            assert_eq!(Value::Object(values), input, "{operation}");
        }
    }
}

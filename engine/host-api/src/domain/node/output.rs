use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::domain::node::{ExtensionStatePatches, RunOutcome, VariablePatch};
use crate::domain::utils::JsonMap;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
/// Values and durable state updates produced by a completed node.
pub struct Output {
    /// Output object exposed to dependent nodes and workflow consumers.
    pub values: JsonMap,
    #[serde(default)]
    /// Workflow variable updates committed with the output.
    pub variables: VariablePatch,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    /// Extension state updates committed with the output.
    pub extension_state: ExtensionStatePatches,
}

impl Output {
    /// Wraps this output in a completed node outcome.
    pub fn into_outcome(self) -> RunOutcome {
        RunOutcome::from(self)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{JsonMap, Output};
    use serde_json::json;

    #[test]
    fn into_outcome_wraps_the_output_in_a_complete_run() {
        // Arrange
        let output = Output {
            values: JsonMap::from_iter([("answer".to_string(), json!(42))]),
            ..Output::default()
        };

        // Act
        let outcome = output.into_outcome();

        // Assert
        assert_eq!(
            outcome
                .as_complete()
                .map(|value| value.values["answer"].clone()),
            Some(json!(42))
        );
    }

    #[test]
    fn the_default_output_round_trips_through_json_without_empty_extension_state() {
        // Arrange
        let output = Output::default();

        // Act
        let encoded = serde_json::to_value(&output).expect("serialize");
        let decoded: Output = serde_json::from_value(encoded.clone()).expect("deserialize");

        // Assert
        assert!(encoded.get("extension_state").is_none());
        assert!(decoded.values.is_empty());
        assert!(decoded.extension_state.is_empty());
    }

    #[test]
    fn the_debug_and_clone_shapes_carry_every_field() {
        // Arrange
        let output = Output {
            values: JsonMap::from_iter([("k".to_string(), json!("v"))]),
            ..Output::default()
        };

        // Act
        let cloned = output.clone();
        let rendered = format!("{output:?}");

        // Assert
        assert_eq!(cloned.values, output.values);
        assert!(rendered.contains("Output"));
    }
}

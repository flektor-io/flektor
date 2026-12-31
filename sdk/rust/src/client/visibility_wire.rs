//! Reads the protocol JSON answers of typed execution searches.

use serde_json::{Map, Value, json};

use flektor_contracts::ports::{VisibilityCount, VisibilityQueryPage};

use super::FlektorError;

/// The protocol JSON answers of typed execution searches.
pub(super) struct VisibilityWire;

impl VisibilityWire {
    /// Reads a `QueryExecutions` response, where an absent value is an empty string.
    pub(super) fn page(mut response: Value) -> Result<VisibilityQueryPage, FlektorError> {
        if let Some(page) = response.as_object_mut() {
            page.retain(|name, value| name != "nextCursor" || value.as_str() != Some(""));
            page.entry("executions").or_insert_with(|| json!([]));
            Self::read_consistency(page);
            if let Some(executions) = page.get_mut("executions").and_then(Value::as_array_mut) {
                for execution in executions.iter_mut().filter_map(Value::as_object_mut) {
                    execution.retain(|name, value| {
                        !matches!(
                            name.as_str(),
                            "pinnedBuildId"
                                | "startedAt"
                                | "finishedAt"
                                | "errorClass"
                                | "errorCode"
                        ) || value.as_str() != Some("")
                    });
                    Self::read_integer(execution, "revision");
                    execution
                        .entry("redactedAttributesJson")
                        .or_insert_with(|| json!("{}"));
                }
            }
        }
        Ok(serde_json::from_value(response)?)
    }

    /// Reads a `CountExecutions` response.
    pub(super) fn count(mut response: Value) -> Result<VisibilityCount, FlektorError> {
        if let Some(count) = response.as_object_mut() {
            count.entry("count").or_insert_with(|| json!(0));
            count.entry("atLeast").or_insert_with(|| json!(false));
            Self::read_integer(count, "count");
            Self::read_consistency(count);
        }
        Ok(serde_json::from_value(response)?)
    }

    fn read_consistency(response: &mut Map<String, Value>) {
        if let Some(consistency) = response
            .get_mut("consistency")
            .and_then(Value::as_object_mut)
        {
            for name in ["indexedThrough", "lagMs"] {
                consistency.entry(name).or_insert_with(|| json!(0));
                Self::read_integer(consistency, name);
            }
        }
    }

    /// Protocol JSON writes a 64-bit integer as a string.
    fn read_integer(object: &mut Map<String, Value>, name: &str) {
        if let Some(value) = object.get_mut(name)
            && let Some(number) = value
                .as_str()
                .and_then(|text| text.parse::<serde_json::Number>().ok())
        {
            *value = Value::Number(number);
        }
    }
}

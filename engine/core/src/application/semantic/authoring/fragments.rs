//! Fragment substitution and endpoint prefixing used by authoring expansion.

use crate::domain::workflow::{AllEndpoints, AnyEndpoints, Endpoint};
use serde_json::Value;
use std::collections::BTreeSet;

pub(super) fn substitute_with(value: &Value, with: &serde_json::Map<String, Value>) -> Value {
    match value {
        Value::String(reference) => reference
            .strip_prefix("@with.")
            .and_then(|name| with.get(name).cloned())
            .unwrap_or_else(|| value.clone()),
        Value::Array(values) => Value::Array(
            values
                .iter()
                .map(|value| substitute_with(value, with))
                .collect(),
        ),
        Value::Object(object) => Value::Object(
            object
                .iter()
                .map(|(key, value)| (key.clone(), substitute_with(value, with)))
                .collect(),
        ),
        _ => value.clone(),
    }
}

pub(super) fn prefix_fragment_endpoint(
    endpoint: Endpoint,
    local_ids: &BTreeSet<&str>,
    prefix: &str,
) -> Endpoint {
    match endpoint {
        Endpoint::Node(node) => {
            if local_ids.contains(node.as_str()) {
                Endpoint::Node(format!("{prefix}${node}"))
            } else {
                Endpoint::Node(node)
            }
        }
        Endpoint::Reference(mut reference) => {
            if local_ids.contains(reference.node.as_str()) {
                reference.node = format!("{prefix}${}", reference.node);
            }
            Endpoint::Reference(reference)
        }
        Endpoint::All(group) => Endpoint::All(AllEndpoints {
            all: group
                .all
                .into_iter()
                .map(|endpoint| prefix_fragment_endpoint(endpoint, local_ids, prefix))
                .collect(),
        }),
        Endpoint::Any(group) => Endpoint::Any(AnyEndpoints {
            any: group
                .any
                .into_iter()
                .map(|endpoint| prefix_fragment_endpoint(endpoint, local_ids, prefix))
                .collect(),
            select: group.select,
        }),
    }
}

use crate::expressions::AtReference;
use serde_json::Value;

pub(super) fn contains_secret_reference(value: &Value) -> bool {
    match value {
        Value::String(text) => text.trim().starts_with("@secret."),
        Value::Array(items) => items.iter().any(contains_secret_reference),
        Value::Object(map) => map.values().any(contains_secret_reference),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}

pub(super) fn contains_expression(value: &Value) -> bool {
    match value {
        Value::Object(object) => {
            AtReference::is_expression_object(object) || object.values().any(contains_expression)
        }
        Value::Array(items) => items.iter().any(contains_expression),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => false,
    }
}

pub(crate) struct OutcomeValidator;

impl OutcomeValidator {
    pub(crate) fn contains_reference(value: &serde_json::Value) -> bool {
        match value {
            serde_json::Value::String(value) => value.trim().starts_with("@outcome."),
            serde_json::Value::Array(values) => values.iter().any(Self::contains_reference),
            serde_json::Value::Object(values) => values.values().any(Self::contains_reference),
            serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
                false
            }
        }
    }
}

use flektor_plugin_sdk::OperatorError;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidateConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_ref: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<Map<String, Value>>,
    pub value: Value,
    #[serde(default)]
    pub mode: ValidateMode,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ValidateMode {
    #[default]
    Throw,
    Return,
}

impl ValidateConfig {
    pub fn from_input(input: &Map<String, Value>) -> Result<Self, OperatorError> {
        serde_json::from_value(Value::Object(input.clone())).map_err(|_error| {
            OperatorError::invalid(format!(
                "invalid VALIDATE input: {error}",
                error = "<redacted>"
            ))
        })
    }

    pub fn validate(&self) -> Result<(), OperatorError> {
        if self.schema_ref.is_none() == self.schema.is_none() {
            return Err(OperatorError::invalid(
                "VALIDATE requires exactly one of schemaRef or schema",
            ));
        }
        Ok(())
    }
}

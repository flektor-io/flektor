use flektor_plugin_sdk::OperatorError;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::definition::KIND;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PythonConfig {
    pub function_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nodes: Option<Map<String, Value>>,
}

impl PythonConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        if self.function_id.trim().is_empty() {
            return Err(OperatorError::invalid(format!(
                "{KIND} functionId is required"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {

    use super::PythonConfig;

    #[test]
    fn validation_accepts_a_function_reference() {
        let config = PythonConfig {
            function_id: "add-one".into(),
            ..Default::default()
        };

        assert!(config.validate().is_ok());
    }

    #[test]
    fn validation_preserves_the_invalid_invocation_error() {
        let config = PythonConfig::default();

        assert_eq!(
            config.validate().expect_err("missing function").code,
            "FLEKTOR.OPERATOR.INVALID_INVOCATION"
        );
    }
}

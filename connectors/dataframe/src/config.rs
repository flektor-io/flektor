use flektor_plugin_sdk::OperatorError;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Clone, Debug, thiserror::Error)]
pub enum DataFrameError {
    #[error("dataframe input is invalid: <redacted>")]
    Invalid(String),
    #[error("dataframe source failed: <redacted>")]
    Source(String),
    #[error("dataframe limit exceeded: <redacted>")]
    Limit(String),
    #[error("dataframe blocked by policy: <redacted>")]
    Security(String),
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DataFrameConfig {
    pub source: Value,
    #[serde(default)]
    pub output: Value,
    #[serde(default)]
    pub transformations: Vec<Value>,
    #[serde(default)]
    pub limits: Map<String, Value>,
    #[serde(default)]
    pub on_limit: Option<String>,
}

impl DataFrameConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        let source = self
            .source
            .as_object()
            .ok_or_else(|| OperatorError::invalid("dataframe source must be an object"))?;
        if source.get("type").and_then(Value::as_str).is_none() {
            return Err(OperatorError::invalid("dataframe source type is required"));
        }
        if self.transformations.len() > 128 {
            return Err(OperatorError::invalid(
                "dataframe transformations exceed the limit",
            ));
        }
        if !self.output.is_object() {
            return Err(OperatorError::invalid(
                "dataframe output format must be declared",
            ));
        }
        if self.limits.len() > 16 {
            return Err(OperatorError::invalid("dataframe limits exceed the limit"));
        }
        if self
            .on_limit
            .as_deref()
            .is_some_and(|policy| policy != "error")
        {
            return Err(OperatorError::invalid(
                "dataframe onLimit must use the error policy",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::dataframe::config::DataFrameConfig;

    use serde_json::json;

    #[test]
    fn validation_accepts_a_declared_input_and_output_format() {
        let config = DataFrameConfig {
            source: json!({"type":"inline"}),
            output: json!({"format":"csv"}),
            ..Default::default()
        };

        assert!(config.validate().is_ok());
    }

    #[test]
    fn validation_rejects_untyped_sources() {
        let config = DataFrameConfig {
            source: json!({}),
            ..Default::default()
        };

        assert!(config.validate().is_err());
    }

    #[test]
    fn validation_rejects_limit_policies_that_can_truncate_results() {
        let config = DataFrameConfig {
            source: json!({"type":"inline"}),
            output: json!({"format":"csv"}),
            on_limit: Some("truncate".into()),
            ..Default::default()
        };

        assert!(config.validate().is_err());
    }

    #[test]
    fn deserialization_rejects_unknown_configuration_fields() {
        // Arrange
        let input = json!({
            "source":{"type":"inline"},
            "output":{"format":"csv"},
            "unboundedMode":true
        });

        // Act
        let result = serde_json::from_value::<DataFrameConfig>(input);

        // Assert
        assert!(result.is_err());
    }
}

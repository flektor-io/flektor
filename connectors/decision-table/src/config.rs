use flektor_plugin_sdk::{ConnectorError, OperatorError};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::decision_table::definition::{DECISION_TABLE_MAX_VALUES, KIND};
use crate::decision_table::evaluation::{DecisionError, DecisionTablePin};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionTableConfig {
    pub asset: Value,
    #[serde(default)]
    pub values: Map<String, Value>,
}

impl DecisionTableConfig {
    pub fn validate(&self) -> Result<(), OperatorError> {
        DecisionTablePin::parse(&self.asset).map_err(DecisionError::into_operator_error)?;
        if self.values.len() > DECISION_TABLE_MAX_VALUES {
            return Err(OperatorError::new(
                "FLEKTOR.DECISION.LIMIT_EXCEEDED",
                "decision table input exceeds a configured limit",
            ));
        }
        Ok(())
    }

    pub(crate) fn pin(&self) -> Result<DecisionTablePin, DecisionError> {
        DecisionTablePin::parse(&self.asset)
    }

    pub fn parse(input: &Map<String, Value>) -> Result<Self, ConnectorError> {
        serde_json::from_value(Value::Object(input.clone())).map_err(|_error| {
            ConnectorError::InvalidOperator(format!("{KIND} config: {error}", error = "<redacted>"))
        })
    }
}

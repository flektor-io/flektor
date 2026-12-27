use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::data_validation::config::ValidateMode;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidationRequest {
    pub value: Value,
    pub schema: Value,
    pub mode: ValidateMode,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValidationResult {
    Valid { value: Value },
    Invalid { message: String },
}

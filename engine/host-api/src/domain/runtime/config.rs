use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeConfigRejection {
    pub code: String,
    pub keys: Vec<String>,
}

impl RuntimeConfigRejection {
    #[must_use]
    pub fn new(code: impl Into<String>, keys: Vec<String>) -> Self {
        Self {
            code: code.into(),
            keys,
        }
    }
}

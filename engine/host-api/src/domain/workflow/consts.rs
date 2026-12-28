use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::sync::Arc;

use crate::domain::error::CoreError;
use crate::domain::utils::{JsonMap, MAX_CONST_ENTRIES, MAX_CONST_NAME_LEN};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ConstEntry(pub Map<String, Value>);

impl ConstEntry {
    pub const MAX_ENTRIES: usize = MAX_CONST_ENTRIES;
    pub const MAX_NAME_LEN: usize = MAX_CONST_NAME_LEN;

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: a single-key entry always yields its key."
    )]
    pub fn single(&self) -> Result<(&str, &Value), CoreError> {
        if self.0.len() != 1 {
            return Err(CoreError::Message {
                message: format!(
                    "constant entry must define exactly one key, got {}",
                    self.0.len()
                ),
            });
        }
        let (name, value) = self
            .0
            .iter()
            .next()
            .expect("a single-key entry always yields its key");
        Ok((name.as_str(), value))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedConsts(Arc<JsonMap>);

impl ResolvedConsts {
    #[doc(hidden)]
    pub fn from_map(values: JsonMap) -> Self {
        Self(Arc::new(values))
    }

    pub fn as_map(&self) -> &JsonMap {
        self.0.as_ref()
    }

    pub fn get(&self, name: &str) -> Option<&Value> {
        self.0.get(name)
    }

    pub fn shared_map(&self) -> Arc<JsonMap> {
        Arc::clone(&self.0)
    }
}

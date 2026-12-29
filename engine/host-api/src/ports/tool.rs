use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::workflow::ToolPin;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const TOOL_PATHS_METADATA_KEY: &str = "__flektor_tool_paths";
pub const TOOL_PROVISIONING_PORT_NAME: &str = "tool_provisioning";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ToolEnvironment {
    pub paths: BTreeMap<String, String>,
}

impl ToolEnvironment {
    pub fn validate(&self, pins: &BTreeMap<String, ToolPin>) -> Result<(), CoreError> {
        if self.paths.len() != pins.len() {
            return Err(CoreError::InvalidCommand {
                reason: "tool provisioning returned an incomplete environment".into(),
            });
        }
        for name in pins.keys() {
            let path = self
                .paths
                .get(name)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: format!("tool provisioning did not return a path for {name}"),
                })?;
            if path.trim().is_empty() || path.contains('\0') {
                return Err(CoreError::InvalidCommand {
                    reason: format!("tool provisioning returned an invalid path for {name}"),
                });
            }
        }
        Ok(())
    }
}

#[async_trait]
pub trait ToolProvisioningPort: Send + Sync {
    async fn provision(
        &self,
        context: &NodeContext,
        pins: &BTreeMap<String, ToolPin>,
    ) -> Result<ToolEnvironment, CoreError>;
}

#[cfg(test)]
mod tests {
    use crate::ports::tool::{BTreeMap, ToolEnvironment, ToolPin};

    fn pin() -> ToolPin {
        "jq@1.7.1#sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            .parse()
            .expect("pin")
    }

    #[test]
    fn tool_environment_requires_one_valid_path_per_pin() {
        let pins = BTreeMap::from([(String::from("jq"), pin())]);
        let valid = ToolEnvironment {
            paths: BTreeMap::from([(String::from("jq"), String::from("/tools/jq"))]),
        };
        let invalid = ToolEnvironment::default();

        let valid_result = valid.validate(&pins);
        let invalid_result = invalid.validate(&pins);

        assert!(valid_result.is_ok());
        assert!(invalid_result.is_err());
    }
}

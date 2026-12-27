use crate::domain::error::CoreError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeRole {
    Control,
    Worker,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionLocation {
    Local,
    Remote,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeOwnership {
    Local,
    Remote,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecurityMode {
    Disabled,
    Optional,
    Required,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeLifecycleOptions {
    pub mode: Option<String>,
    pub health_timeout_ms: Option<u64>,
    pub shutdown_timeout_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeSecurityOptions {
    #[serde(default = "default_security_mode")]
    pub mode: SecurityMode,
    pub node_id: Option<String>,
    pub principal: Option<String>,
}

impl Default for NodeSecurityOptions {
    fn default() -> Self {
        Self {
            mode: SecurityMode::Disabled,
            node_id: None,
            principal: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FlektorNodeOptions {
    pub role: NodeRole,
    pub execution: ExecutionLocation,
    #[serde(default)]
    pub ownership: Option<NodeOwnership>,
    #[serde(default)]
    pub ports: BTreeSet<String>,
    #[serde(default)]
    pub transport: Option<String>,
    #[serde(default)]
    pub lifecycle: NodeLifecycleOptions,
    #[serde(default)]
    pub security: NodeSecurityOptions,
}

impl FlektorNodeOptions {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.role == NodeRole::Worker && self.execution == ExecutionLocation::Local {
            return Err(CoreError::InvalidCommand {
                reason: "worker nodes cannot use local execution".into(),
            });
        }
        if self.execution == ExecutionLocation::Remote && self.transport.is_none() {
            return Err(CoreError::InvalidCommand {
                reason: "remote execution requires a transport".into(),
            });
        }
        for port in &self.ports {
            if port.trim().is_empty() {
                return Err(CoreError::InvalidCommand {
                    reason: "node port names cannot be empty".into(),
                });
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NodeManifest {
    pub role: NodeRole,
    pub execution: ExecutionLocation,
    pub ownership: Option<NodeOwnership>,
    pub protocol_version: String,
    pub node_id: Option<String>,
    #[serde(default)]
    pub capabilities: BTreeSet<String>,
    pub transport: Option<String>,
    #[serde(default = "default_security_mode")]
    pub authentication: SecurityMode,
}

fn default_security_mode() -> SecurityMode {
    SecurityMode::Disabled
}

impl NodeManifest {
    pub fn validate(&self) -> Result<(), CoreError> {
        FlektorNodeOptions {
            role: self.role,
            execution: self.execution,
            ownership: self.ownership,
            ports: BTreeSet::new(),
            transport: self.transport.clone(),
            lifecycle: NodeLifecycleOptions::default(),
            security: NodeSecurityOptions {
                mode: self.authentication,
                node_id: self.node_id.clone(),
                principal: None,
            },
        }
        .validate()?;
        if self.protocol_version.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "node protocol version is required".into(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::node::{
        ExecutionLocation, FlektorNodeOptions, NodeManifest, NodeRole, SecurityMode,
    };

    #[test]
    fn node_modes_validate_the_allowed_combinations() {
        let arrange = FlektorNodeOptions {
            role: NodeRole::Control,
            execution: ExecutionLocation::Remote,
            ownership: None,
            ports: Default::default(),
            transport: Some("connect".into()),
            lifecycle: Default::default(),
            security: Default::default(),
        };

        let act = {
            let valid = arrange.validate();
            let invalid = FlektorNodeOptions {
                role: NodeRole::Worker,
                execution: ExecutionLocation::Local,
                ..arrange
            }
            .validate();
            (valid, invalid)
        };

        assert!(act.0.is_ok());
        assert!(act.1.is_err());
    }

    #[test]
    fn shared_node_manifest_fixture_round_trips_and_rejects_unknown_fields() {
        let arrange = serde_json::from_str::<NodeManifest>(include_str!(
            "../../../contracts/1.0.0/fixtures/node-manifest.json"
        ))
        .expect("node manifest fixture");

        let act = {
            let mut unknown = serde_json::to_value(&arrange).expect("node manifest json");
            unknown["unexpected"] = serde_json::json!(true);
            (
                arrange.validate(),
                serde_json::from_value::<NodeManifest>(unknown),
            )
        };

        assert!(act.0.is_ok());
        assert_eq!(arrange.authentication, SecurityMode::Optional);
        assert!(act.1.is_err());
    }
}
